/*
 * Copyright 2026 The Strands Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.async.strands;

import static com.google.common.base.Preconditions.checkState;
import static java.lang.System.identityHashCode;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MINUTES;

import com.google.common.flogger.GoogleLogger;
import com.google.errorprone.annotations.ThreadSafe;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import org.jspecify.annotations.Nullable;

/**
 * Single-execution FIFO scheduler with an atomic Permit-Acquisition Gate coupled to an execution
 * tree's {@code Active -> Terminated} lifecycle.
 *
 * <p>Serializes both JVM virtual thread continuations ({@link #execute(Runnable)}) and conditional
 * permit-sharing callback turns ({@link #tryExecuteCallbackTurn(Runnable)}) on {@code delegate},
 * scrubbing carrier thread interrupt state between turns and before returning the carrier to {@code
 * delegate}.
 *
 * <p>Uses a non-unmounting {@link VarHandle} CAS spin-gate rather than a {@code ReentrantLock} or
 * {@code synchronized} monitor so a virtual thread mounted on this scheduler's carrier can never
 * unmount behind an external contender and deadlock its own carrier thread. The spin-gate is held
 * strictly for O(1) non-blocking state transitions; external drain waiters park via {@link
 * LockSupport} outside the gate.
 */
@ThreadSafe
final class SequentialExecutor implements Executor {

  private static final GoogleLogger logger = GoogleLogger.forEnclosingClass();

  private static final VarHandle GATE_LOCKED_HANDLE;

  static {
    try {
      GATE_LOCKED_HANDLE =
          MethodHandles.lookup()
              .findVarHandle(SequentialExecutor.class, "gateLocked", boolean.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private record CallbackTurn(Runnable turn) implements Runnable {
    @Override
    public void run() {
      turn.run();
    }
  }

  @ThreadSafe
  private final class Worker implements Runnable {
    @Override
    public void run() {
      drainQueue();
    }

    @Override
    public String toString() {
      return "SequentialExecutorWorker@" + identityHashCode(SequentialExecutor.this);
    }
  }

  private final Executor delegate;
  private final Worker worker = new Worker();

  @SuppressWarnings("ThreadSafe") // Non-unmounting VarHandle spin-gate.
  private volatile boolean gateLocked;

  @SuppressWarnings("ThreadSafe") // Guarded by gateLocked spin-gate.
  private final ArrayDeque<Runnable> queue = new ArrayDeque<>();

  @SuppressWarnings("ThreadSafe") // Guarded by gateLocked spin-gate.
  private final ArrayDeque<Thread> inFlightSubmitters = new ArrayDeque<>(2);

  @SuppressWarnings("ThreadSafe") // Guarded by gateLocked spin-gate; lazily allocated for drain waiters.
  private @Nullable ArrayList<Thread> drainWaiters;

  @SuppressWarnings("ThreadSafe") // Guarded by gateLocked spin-gate.
  private boolean terminated;

  @SuppressWarnings("ThreadSafe") // Guarded by gateLocked spin-gate.
  private boolean permitHeld;

  @SuppressWarnings("ThreadSafe") // Guarded by gateLocked spin-gate.
  private long nextSubmissionId;

  @SuppressWarnings("ThreadSafe") // Guarded by gateLocked spin-gate; 0 when no submission is pending.
  private long pendingSubmissionId;

  @SuppressWarnings("ThreadSafe") // Guarded by gateLocked spin-gate; lazily allocated for deferred closes.
  private @Nullable ArrayDeque<Runnable> deferredAttachmentCloses;

  // Guarded by gateLocked spin-gate; at most one exit hook per mounted turn (each exiting VT
  // registers at most one hook in ExecutionContext, so duplicate registration fails fast rather
  // than allocating a second queue).
  @SuppressWarnings("ThreadSafe") private @Nullable Runnable postContinuationHook;

  @SuppressWarnings("ThreadSafe") // Guarded by gateLocked spin-gate; set once before publishing handle.
  private @Nullable BooleanSupplier treeClosingCheck;

  SequentialExecutor(Executor delegate) {
    this.delegate = requireNonNull(delegate, "delegate");
  }

  /**
   * Registers a write-once, lock-free check indicating the owning {@link ExecutionContext} has
   * already transitioned {@code activeTopLevelScopes} to {@code 0}, linearizing {@link
   * #tryExecuteCallbackTurn(Runnable)} refusal with {@code tryStartIndependentTopLevelScope}.
   */
  void setTreeClosingCheck(BooleanSupplier check) {
    requireNonNull(check, "check");
    acquireGate();
    try {
      checkState(this.treeClosingCheck == null, "treeClosingCheck already set");
      this.treeClosingCheck = check;
    } finally {
      releaseGate();
    }
  }

  private void acquireGate() {
    while (!GATE_LOCKED_HANDLE.compareAndSet(this, false, true)) {
      Thread.onSpinWait();
    }
  }

  private void releaseGate() {
    GATE_LOCKED_HANDLE.setRelease(this, false);
  }

  /**
   * Enqueues a JVM virtual thread continuation (or general runnable) for sequential execution.
   *
   * <p>Once the execution tree is closing or has reached {@code Terminated}, discards {@code task}
   * silently as a no-op without submitting to {@code delegate} (never throwing {@code
   * RejectedExecutionException}).
   */
  @Override
  public void execute(Runnable task) {
    var _ = enqueue(requireNonNull(task, "task"));
  }

  /**
   * Conditionally enqueues an unscoped permit-sharing callback turn while the execution tree is
   * {@code Active}.
   *
   * @return {@code true} if accepted while {@code Active}, or {@code false} if the tree is already
   *     closing or {@code Terminated} (without submitting to {@code delegate})
   */
  boolean tryExecuteCallbackTurn(Runnable turn) {
    return enqueue(new CallbackTurn(requireNonNull(turn, "turn")));
  }

  private long beginSubmissionLocked(Thread submitter) {
    long id = ++nextSubmissionId;
    inFlightSubmitters.addLast(submitter);
    pendingSubmissionId = id;
    return id;
  }

  private boolean isClosedLocked() {
    return terminated || (treeClosingCheck != null && treeClosingCheck.getAsBoolean());
  }

  private void enqueueDeferredCloseLocked(Runnable attachmentClose) {
    if (deferredAttachmentCloses == null) {
      deferredAttachmentCloses = new ArrayDeque<>(2);
    }
    deferredAttachmentCloses.addLast(attachmentClose);
  }

  // Scans tail-to-head by reference identity (avoiding hostile or value-based equals() under the
  // spin-gate). Intentionally does not track per-enqueue indices to preserve FIFO across
  // concurrent duplicate-reference execute(Runnable) submissions during transient rejection:
  // tryExecuteCallbackTurn allocates a fresh CallbackTurn per call, and JDK virtual-thread
  // continuations are never concurrently double-scheduled.
  private void removeLastByIdentityLocked(Runnable target) {
    for (Iterator<Runnable> it = queue.descendingIterator(); it.hasNext(); ) {
      if (it.next() == target) {
        it.remove();
        return;
      }
    }
  }

  private boolean enqueue(Runnable entry) {
    long submissionId = 0;
    acquireGate();
    try {
      if (isClosedLocked()) {
        return false;
      }
      queue.addLast(entry);
      if (!permitHeld && pendingSubmissionId == 0) {
        submissionId = beginSubmissionLocked(Thread.currentThread());
      }
    } finally {
      releaseGate();
    }
    if (submissionId != 0) {
      Throwable submitError = submitToDelegate(submissionId, entry);
      if (submitError != null) {
        throw Exceptions.sneakyThrow(submitError);
      }
    }
    return true;
  }

  /**
   * Transitions the Permit-Acquisition Gate to {@code Terminated} from the last completing
   * top-level scope virtual thread ({@code V_last}), discarding unstarted queued callback turns
   * without submitting to {@code delegate}, and running {@code attachmentClose} (under the permit)
   * followed by {@code postHook} (after permit release) on the carrier platform thread immediately
   * after {@code V_last}'s continuation exits so lock contention inside {@code attachmentClose} can
   * never unmount or strand {@code V_last}.
   */
  void terminateFromLastVirtualThread(Runnable attachmentClose, Runnable postHook) {
    requireNonNull(attachmentClose, "attachmentClose");
    requireNonNull(postHook, "postHook");
    Thread self = Thread.currentThread();
    boolean runInline;
    acquireGate();
    try {
      if (!VirtualThreadSupport.ALLOW_UNSAFE && permitHeld) {
        checkState(postContinuationHook == null, "postContinuationHook already registered");
        terminated = true;
        queue.clear();
        enqueueDeferredCloseLocked(attachmentClose);
        postContinuationHook = postHook;
        runInline = false;
      } else {
        // Unsafe concurrent execution override or off-worker call (VTs are not mounted on this
        // SequentialExecutor).
        terminated = true;
        queue.clear();
        runInline = true;
      }
    } finally {
      releaseGate();
    }

    if (runInline) {
      awaitDrainUninterruptibly(self, /* waitForWorker= */ true);
      if (self.isVirtual()) {
        var _ = Thread.interrupted();
      }
      try {
        attachmentClose.run();
      } finally {
        if (self.isVirtual()) {
          var _ = Thread.interrupted();
        }
        runPostHook(postHook);
      }
    }
  }

  /**
   * Runs {@code hook} on the carrier thread immediately after the current virtual thread
   * continuation exits and releases the permit (or inline under {@link
   * VirtualThreadSupport#ALLOW_UNSAFE}).
   *
   * <p>Prevents a non-last top-level scope virtual thread that has already decremented {@code
   * activeTopLevelScopes} from unmounting during handle resolution onto a {@link
   * SequentialExecutor} that a racing last peer concurrently terminates, and releases the permit
   * before invoking {@code hook} so direct-executor listeners cannot deadlock sibling scopes
   * ([CORE-EXEC-6] #5).
   */
  void runAfterCurrentVirtualThread(Runnable hook) {
    requireNonNull(hook, "hook");
    boolean runInline;
    acquireGate();
    try {
      if (!VirtualThreadSupport.ALLOW_UNSAFE && permitHeld) {
        checkState(postContinuationHook == null, "postContinuationHook already registered");
        postContinuationHook = hook;
        runInline = false;
      } else {
        runInline = true;
      }
    } finally {
      releaseGate();
    }
    if (runInline) {
      if (Thread.currentThread().isVirtual()) {
        var _ = Thread.interrupted();
      }
      runPostHook(hook);
    }
  }

  private static void runPostHook(Runnable hook) {
    try {
      hook.run();
    } catch (Throwable t) {
      try {
        logger.atSevere().atMostEvery(1, MINUTES).withCause(t).log(
            "Unexpected exception in post-continuation hook");
      } catch (Throwable ignored) {
        // Isolate hostile Throwable/logging failures so carrier interrupt scrubbing and caller
        // failure propagation still execute.
      }
    }
  }

  private static void logTaskException(Runnable entry, Throwable t) {
    try {
      logger.atSevere().atMostEvery(1, MINUTES).withCause(t).log(
          "Exception while executing runnable %s", entry.getClass().getName());
    } catch (Throwable ignored) {
      // Isolate hostile Throwable/logging failures so drain cleanup and carrier interrupt
      // scrubbing still execute.
    }
  }

  /**
   * Transitions the Permit-Acquisition Gate to {@code Terminated} on a {@code 1 -> 0} synchronous
   * rollback from a non-VT thread without ever submitting a close barrier to {@code delegate}.
   *
   * <p>If any active worker currently holds this executor's permit, hands off {@code
   * attachmentClose} to run in that worker's {@code finally} under the permit immediately after the
   * current turn completes and before releasing the permit (avoiding cross-tree blocking and AB-BA
   * deadlocks). Otherwise drains any in-flight {@code delegate.execute(worker)} calls and runs
   * {@code attachmentClose} inline before returning.
   */
  void terminateFromRollback(Runnable attachmentClose) {
    requireNonNull(attachmentClose, "attachmentClose");
    Thread self = Thread.currentThread();
    boolean runInline;
    acquireGate();
    try {
      terminated = true;
      queue.clear();
      if (permitHeld) {
        // Target tree's permit is currently held (by self or by another active worker): hand off
        // attachmentClose to run in that worker's finally under the permit after its current turn
        // finishes and before releasing the permit.
        enqueueDeferredCloseLocked(attachmentClose);
        runInline = false;
      } else {
        runInline = true;
      }
    } finally {
      releaseGate();
    }

    if (runInline) {
      // Wait for any other thread's in-flight delegate.execute(worker) call to finish so every
      // submission happens-before rollback teardown completes ([ENV-SCHED-1]).
      awaitDrainUninterruptibly(self, /* waitForWorker= */ false);
      attachmentClose.run();
    }
  }

  private void awaitDrainUninterruptibly(Thread self, boolean waitForWorker) {
    boolean interrupted = false;
    boolean registered = false;
    try {
      while (true) {
        boolean done;
        acquireGate();
        try {
          if (registered && drainWaiters != null) {
            drainWaiters.remove(self);
            registered = false;
          }
          done = (!waitForWorker || !permitHeld) && !hasOtherInFlightSubmissionsLocked(self);
          if (!done) {
            if (drainWaiters == null) {
              drainWaiters = new ArrayList<>(2);
            }
            drainWaiters.add(self);
            registered = true;
          }
        } finally {
          releaseGate();
        }
        if (done) {
          return;
        }
        // Clear interrupt strictly around LockSupport.park() so park() does not busy-spin when
        // interrupted, preserving interrupt status in finally.
        if (Thread.interrupted()) {
          interrupted = true;
        }
        LockSupport.park();
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private boolean hasOtherInFlightSubmissionsLocked(Thread self) {
    for (Thread submitter : inFlightSubmitters) {
      if (submitter != self) {
        return true;
      }
    }
    return false;
  }

  private @Nullable List<Thread> takeDrainWaitersLocked() {
    List<Thread> waiters = drainWaiters;
    if (waiters == null || waiters.isEmpty()) {
      return null;
    }
    drainWaiters = null;
    return waiters;
  }

  private static void unparkAll(@Nullable List<Thread> waiters) {
    if (waiters != null) {
      for (Thread waiter : waiters) {
        LockSupport.unpark(waiter);
      }
    }
  }

  private @Nullable Throwable submitToDelegate(
      long submissionId, @Nullable Runnable rollbackEntry) {
    Thread self = Thread.currentThread();
    Throwable submitError = null;
    long retrySubmissionId = 0;
    try {
      delegate.execute(worker);
    } catch (Throwable t) {
      submitError = t;
    } finally {
      List<Thread> waitersToUnpark;
      acquireGate();
      try {
        inFlightSubmitters.removeLastOccurrence(self);
        // Only roll back if this exact submission was never claimed by drainQueue(). If delegate
        // ran worker.run() inline and a CallbackTurn threw after rescheduling (or another submitter
        // claimed the worker), pendingSubmissionId will no longer match submissionId.
        if (submitError != null && pendingSubmissionId == submissionId) {
          if (rollbackEntry != null) {
            removeLastByIdentityLocked(rollbackEntry);
          }
          if (rollbackEntry != null && !isClosedLocked() && !queue.isEmpty()) {
            // Another submitter appended accepted work while delegate.execute(worker) failed;
            // attempt one reschedule so that accepted work is not stranded.
            retrySubmissionId = beginSubmissionLocked(self);
          } else {
            pendingSubmissionId = 0;
          }
        }
        waitersToUnpark = takeDrainWaitersLocked();
      } finally {
        releaseGate();
      }
      unparkAll(waitersToUnpark);
    }
    if (retrySubmissionId != 0) {
      Throwable retryError = submitToDelegate(retrySubmissionId, /* rollbackEntry= */ null);
      if (retryError != null) {
        Exceptions.addSuppressedSafe(requireNonNull(submitError), retryError);
      }
    }
    return submitError;
  }

  private void drainQueue() {
    Thread carrier = Thread.currentThread();
    // Scrub any pre-existing carrier interrupt before running turns.
    var _ = Thread.interrupted();
    Throwable escapedFromCallbackTurn = null;

    Runnable entry;
    acquireGate();
    try {
      if (permitHeld) {
        return;
      }
      pendingSubmissionId = 0;
      if (isClosedLocked()) {
        queue.clear();
        return;
      }
      entry = queue.pollFirst();
      if (entry == null) {
        return;
      }
      permitHeld = true;
    } finally {
      releaseGate();
    }

    try {
      while (true) {
        // Scrub carrier interrupt bit before each task/turn so interrupts never leak across turns.
        var _ = Thread.interrupted();
        try {
          entry.run();
        } catch (Throwable t) {
          if (entry instanceof CallbackTurn) {
            // Preserve scheduler liveness for remaining queued permit holders in finally before
            // propagating the callback turn failure to the carrier scheduler / backing executor.
            escapedFromCallbackTurn = t;
            break;
          }
          logTaskException(entry, t);
        } finally {
          var _ = Thread.interrupted();
        }

        acquireGate();
        try {
          if (isClosedLocked() || postContinuationHook != null) {
            // Either the tree closed or a post-continuation hook was registered; exit the loop to
            // release the permit and reschedule remaining queued work in finally ([CORE-EXEC-6]
            // #5).
            break;
          }
          entry = queue.pollFirst();
          if (entry == null) {
            break;
          }
        } finally {
          releaseGate();
        }
      }
    } finally {
      // Drain any deferred attachment closes registered before permitHeld transitions to false
      // (re-checking under the same gate acquisition that clears permitHeld so a concurrent
      // terminateFromRollback handoff can never be missed).
      long rescheduleSubmissionId = 0;
      Runnable hookToRun;
      List<Thread> waitersToUnpark;
      while (true) {
        Runnable deferredClose;
        acquireGate();
        try {
          deferredClose =
              deferredAttachmentCloses != null ? deferredAttachmentCloses.pollFirst() : null;
          if (deferredClose == null) {
            deferredAttachmentCloses = null;
            hookToRun = postContinuationHook;
            postContinuationHook = null;
            permitHeld = false;
            if (isClosedLocked()) {
              queue.clear();
            } else if (!queue.isEmpty()) {
              // Keep scheduling active across the handoff to delegate.execute(worker).
              rescheduleSubmissionId = beginSubmissionLocked(carrier);
            }
            waitersToUnpark = takeDrainWaitersLocked();
            break;
          }
        } finally {
          releaseGate();
        }
        // Still holding permitHeld == true; ensure every other thread's in-flight
        // delegate.execute(worker) call finishes before deferredClose runs ([ENV-SCHED-1]).
        awaitDrainUninterruptibly(carrier, /* waitForWorker= */ false);
        var _ = Thread.interrupted();
        try {
          deferredClose.run();
        } catch (Throwable t) {
          escapedFromCallbackTurn = Exceptions.combineFailures(escapedFromCallbackTurn, t);
        } finally {
          var _ = Thread.interrupted();
        }
      }
      unparkAll(waitersToUnpark);

      if (rescheduleSubmissionId != 0) {
        Throwable submitError = submitToDelegate(rescheduleSubmissionId, /* rollbackEntry= */ null);
        if (submitError != null) {
          escapedFromCallbackTurn =
              Exceptions.combineFailures(escapedFromCallbackTurn, submitError);
        }
      }

      // Run the post-continuation hook on the carrier thread after the VT exited and the permit
      // was released (and remaining peer work rescheduled), so directExecutor() listeners never
      // run on an exiting VT or deadlock sibling scopes.
      if (hookToRun != null) {
        var _ = Thread.interrupted();
        runPostHook(hookToRun);
      }

      // Scrub carrier interrupt bit before returning the carrier thread to the backing executor.
      var _ = Thread.interrupted();
    }

    if (escapedFromCallbackTurn != null) {
      throw Exceptions.sneakyThrow(escapedFromCallbackTurn);
    }
  }

  @Override
  public String toString() {
    return "SequentialExecutor@" + identityHashCode(this) + "{" + delegate + "}";
  }
}
