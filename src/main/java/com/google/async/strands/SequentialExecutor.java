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
 * strictly for short, non-blocking in-memory state transitions (amortized O(1) on steady-state
 * enqueue/dequeue, O(1) queue release on close, linear in queue depth on rejection rollback, and
 * linear in active submitters during drain tracking); a drain waiter parks via {@link LockSupport}
 * outside the gate.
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

  @SuppressWarnings("ThreadSafe") // Guarded by gateLocked spin-gate; lazily allocated and nulled on close.
  private @Nullable ArrayDeque<Runnable> queue;

  @SuppressWarnings("ThreadSafe") // Guarded by gateLocked spin-gate.
  private final ArrayList<Thread> inFlightSubmitters = new ArrayList<>(2);

  // Guarded by gateLocked spin-gate. Single slot rather than a list: ExecutionContext performs the
  // irreversible activeTopLevelScopes 1 -> 0 termination transition at most once and both
  // terminate* entry points fail fast on duplicate calls, so either the single deferred carrier
  // (holding permitHeld) or the single inline terminator can await drain, never both.
  @SuppressWarnings("ThreadSafe") private @Nullable Thread drainWaiter;

  @SuppressWarnings("ThreadSafe") // Guarded by gateLocked spin-gate.
  private boolean terminated;

  @SuppressWarnings("ThreadSafe") // Guarded by gateLocked spin-gate.
  private boolean permitHeld;

  @SuppressWarnings("ThreadSafe") // Guarded by gateLocked spin-gate.
  private long nextSubmissionId;

  @SuppressWarnings("ThreadSafe") // Guarded by gateLocked spin-gate; 0 when no submission is pending.
  private long pendingSubmissionId;

  // Guarded by gateLocked spin-gate. Single slot rather than a queue: at most one termination
  // transition can succeed on an executor, so at most one deferred attachment close can ever be
  // handed off to drainQueue().
  @SuppressWarnings("ThreadSafe") private @Nullable Runnable deferredAttachmentClose;

  // Guarded by gateLocked spin-gate; at most one exit hook per mounted turn (each exiting VT
  // registers at most one hook in ExecutionContext, so duplicate registration fails fast rather
  // than allocating a second queue).
  @SuppressWarnings("ThreadSafe") private @Nullable Runnable postContinuationHook;

  @ThreadSafe
      .Suppress // Guarded by gateLocked spin-gate; set once before publishing handle, cleared on
  // terminate.
  private @Nullable BooleanSupplier treeClosingCheck;

  /**
   * Creates a sequential scheduler that submits single-worker drain turns to {@code delegate} (an
   * execution tree's backing executor, {@code [ENV-SCHED-1]}).
   */
  SequentialExecutor(Executor delegate) {
    this.delegate = requireNonNull(delegate, "delegate");
  }

  /**
   * Registers a write-once check indicating the owning {@link ExecutionContext} has already
   * transitioned {@code activeTopLevelScopes} to {@code 0}, closing the entire gate ({@link
   * #execute(Runnable)}, {@link #tryExecuteCallbackTurn(Runnable)}, active draining, and rejection
   * handling) and linearizing refusal with {@code tryStartIndependentTopLevelScope}.
   *
   * <p>{@code check} executes inside this executor's non-reentrant spin-gate and must be lock-free,
   * non-throwing, and non-reentrant. It may start {@code true} while the tree is pre-launch before
   * any work is accepted, transition {@code true -> false} once upon entering {@code Active}, and
   * thereafter transition monotonically {@code false -> true} on entering {@code Terminated} (never
   * {@code false -> true -> false}).
   *
   * @throws IllegalStateException if a closing check was already registered or this executor has
   *     already been terminated
   */
  void setTreeClosingCheck(BooleanSupplier check) {
    requireNonNull(check, "check");
    acquireGate();
    try {
      checkState(this.treeClosingCheck == null && !terminated, "treeClosingCheck already set");
      this.treeClosingCheck = check;
    } finally {
      releaseGate();
    }
  }

  /**
   * Enqueues a JVM virtual thread continuation (or general runnable) for sequential execution.
   *
   * <p>Once the execution tree is closing or has reached {@code Terminated}, discards {@code task}
   * silently as a no-op without submitting to {@code delegate} (never throwing {@code
   * RejectedExecutionException}); a task accepted while {@code Active} may still be discarded
   * unstarted if the tree closes before its turn begins.
   *
   * <p>Exceptions thrown by {@code task} are isolated and logged so subsequent turns and carrier
   * interrupt scrubbing continue. If {@code delegate.execute} throws while the tree is {@code
   * Active}, {@code task} is rolled back by reference identity and the failure propagates to the
   * caller.
   */
  @Override
  public void execute(Runnable task) {
    var _ = enqueue(requireNonNull(task, "task"));
  }

  /**
   * Conditionally enqueues an unscoped permit-sharing callback turn while the execution tree is
   * {@code Active}.
   *
   * <p>Unlike {@link #execute(Runnable)}, exceptions thrown by {@code turn} are not swallowed: the
   * worker preserves scheduler liveness (draining any deferred close, releasing the permit,
   * rescheduling remaining active work, running any post-continuation hook, and scrubbing carrier
   * interrupts) and propagates the failure to {@code delegate}'s carrier thread. If {@code
   * delegate.execute} throws while the tree is {@code Active}, {@code turn} is rolled back and the
   * failure propagates to the caller.
   *
   * @return {@code true} if accepted while {@code Active} (accepted turns may still be discarded
   *     unstarted if the tree closes before they run), or {@code false} if the tree is already
   *     closing or {@code Terminated} (without submitting to {@code delegate})
   */
  boolean tryExecuteCallbackTurn(Runnable turn) {
    return enqueue(new CallbackTurn(requireNonNull(turn, "turn")));
  }

  /**
   * Transitions the Permit-Acquisition Gate to {@code Terminated} from the last completing
   * top-level scope virtual thread ({@code V_last}), discarding all unstarted queued entries
   * without submitting to {@code delegate}. Must be called at most once per executor.
   *
   * <p>When a worker holds the permit and {@link VirtualThreadSupport#ALLOW_UNSAFE} is {@code
   * false}, registers {@code attachmentClose} (under the permit, after draining any other thread's
   * in-flight {@code delegate.execute} calls) followed by {@code postHook} (after permit release,
   * with failures isolated and logged) to run on the carrier platform thread when the current
   * continuation turn returns to {@code drainQueue()} so lock contention inside {@code
   * attachmentClose} can never unmount or strand {@code V_last}. When {@code !ALLOW_UNSAFE} and a
   * worker holds the permit, this method must only be called from the mounted virtual thread
   * currently executing on this executor's worker, and that virtual thread must not suspend after
   * invoking it. Any failure thrown by {@code attachmentClose} propagates to the carrier thread
   * after {@code postHook} runs and carrier interrupts are scrubbed.
   *
   * <p>Otherwise (under {@link VirtualThreadSupport#ALLOW_UNSAFE} — where callers must not invoke
   * this from inside an active worker turn of this executor — or when called off-worker with no
   * active permit holder), waits uninterruptibly for any active worker and other threads' in-flight
   * {@code delegate.execute} calls to finish, scrubs interrupt status if the caller is a virtual
   * thread (preserving it for platform threads), runs {@code attachmentClose} inline (propagating
   * any failure), and runs {@code postHook} inline (isolated) in {@code finally}.
   *
   * @throws IllegalStateException if this executor has already been terminated, or if a
   *     post-continuation hook is already registered for the current mounted turn (leaving gate
   *     state unchanged)
   */
  void terminateFromLastVirtualThread(Runnable attachmentClose, Runnable postHook) {
    requireNonNull(attachmentClose, "attachmentClose");
    requireNonNull(postHook, "postHook");
    boolean runInline;
    acquireGate();
    try {
      checkState(!terminated, "SequentialExecutor already terminated");
      if (!VirtualThreadSupport.ALLOW_UNSAFE && permitHeld) {
        checkState(postContinuationHook == null, "postContinuationHook already registered");
        deferredAttachmentClose = attachmentClose;
        postContinuationHook = postHook;
        runInline = false;
      } else {
        // Unsafe concurrent execution override or off-worker call (VTs are not mounted on this
        // SequentialExecutor).
        runInline = true;
      }
      terminated = true;
      treeClosingCheck = null;
      queue = null;
    } finally {
      releaseGate();
    }

    if (runInline) {
      Thread self = Thread.currentThread();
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
   * Registers {@code hook} to run on the carrier thread when the current virtual thread
   * continuation turn returns to {@code drainQueue()} and releases the permit (rescheduling any
   * remaining active queued work first), or runs {@code hook} inline under {@link
   * VirtualThreadSupport#ALLOW_UNSAFE} or when no worker holds the permit.
   *
   * <p>When {@code !ALLOW_UNSAFE} and a worker holds the permit, this method must only be called
   * from the mounted virtual thread currently executing on this executor's worker, and that virtual
   * thread must not suspend after invoking it. Failures thrown by {@code hook} are isolated and
   * logged; on the inline path, virtual-thread interrupt status is scrubbed beforehand while
   * platform-thread interrupt status is preserved.
   *
   * <p>Prevents a non-last top-level scope virtual thread that has already decremented {@code
   * activeTopLevelScopes} from unmounting during handle resolution onto a {@link
   * SequentialExecutor} that a racing last peer concurrently terminates, and releases the permit
   * before invoking {@code hook} so direct-executor listeners cannot deadlock sibling scopes
   * ({@code [CORE-EXEC-6]} #5).
   *
   * @throws IllegalStateException if a post-continuation hook is already registered for the current
   *     mounted turn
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

  /**
   * Transitions the Permit-Acquisition Gate to {@code Terminated} on a {@code 1 -> 0} synchronous
   * rollback without ever submitting a close barrier to {@code delegate}. May be called from any
   * thread (platform thread or virtual thread, including a virtual thread belonging to another
   * execution tree), and must be called at most once per executor.
   *
   * <p>If any active worker currently holds this executor's permit (either the calling thread or
   * another thread), hands off {@code attachmentClose} to run in that worker's drain teardown under
   * the permit (after its current turn completes and other threads' in-flight {@code
   * delegate.execute} calls drain, and before releasing the permit), avoiding cross-tree blocking
   * and AB-BA deadlocks; any failure thrown by {@code attachmentClose} propagates to that carrier
   * thread. Otherwise waits uninterruptibly for other threads' in-flight {@code
   * delegate.execute(worker)} calls to finish (preserving caller interrupt status, including for
   * foreign virtual threads) and runs {@code attachmentClose} inline (propagating any failure)
   * before returning.
   *
   * @throws IllegalStateException if this executor has already been terminated
   */
  void terminateFromRollback(Runnable attachmentClose) {
    requireNonNull(attachmentClose, "attachmentClose");
    boolean runInline;
    acquireGate();
    try {
      checkState(!terminated, "SequentialExecutor already terminated");
      terminated = true;
      treeClosingCheck = null;
      queue = null;
      if (permitHeld) {
        // Target tree's permit is currently held (by self or by another active worker): hand off
        // attachmentClose to run in that worker's drain teardown under the permit after its
        // current turn finishes and before releasing the permit.
        deferredAttachmentClose = attachmentClose;
        runInline = false;
      } else {
        runInline = true;
      }
    } finally {
      releaseGate();
    }

    if (runInline) {
      Thread self = Thread.currentThread();
      // Wait for any other thread's in-flight delegate.execute(worker) call to finish so every
      // submission happens-before rollback teardown completes ([ENV-SCHED-1]).
      // [INTEROP-SPI-TOPLEVEL-1]
      // mandates synchronous teardown before throwing whenever no Permit Holder holds the target
      // tree's permit, and [ENV-HOOK-1] forbids Backing Executor.execute() from blocking or
      // reaching a Suspension Point (and a non-pinned foreign VT unmounts during park()).
      awaitDrainUninterruptibly(self, /* waitForWorker= */ false);
      attachmentClose.run();
    }
  }

  // Visible for testing.
  boolean hasQueuedEntries() {
    acquireGate();
    try {
      return queue != null && !queue.isEmpty();
    } finally {
      releaseGate();
    }
  }

  // Visible for testing.
  boolean hasRetainedTreeClosingCheck() {
    acquireGate();
    try {
      return treeClosingCheck != null;
    } finally {
      releaseGate();
    }
  }

  // Visible for testing.
  boolean hasAllocatedQueue() {
    acquireGate();
    try {
      return queue != null;
    } finally {
      releaseGate();
    }
  }

  @Override
  public String toString() {
    return "SequentialExecutor@" + identityHashCode(this) + "{" + delegate + "}";
  }

  private boolean enqueue(Runnable entry) {
    long submissionId = 0;
    acquireGate();
    try {
      if (isClosedLocked()) {
        return false;
      }
      ArrayDeque<Runnable> q = queue;
      if (q == null) {
        q = new ArrayDeque<>();
        queue = q;
      }
      q.addLast(entry);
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

  private @Nullable Throwable submitToDelegate(
      long submissionId, @Nullable Runnable rollbackEntry) {
    Thread self = Thread.currentThread();
    Throwable submitError = null;
    try {
      delegate.execute(worker);
    } catch (Throwable t) {
      submitError = t;
    }
    Thread waiterToUnpark;
    acquireGate();
    try {
      removeLastSubmitterByIdentityLocked(self);
      // Only roll back if this exact submission was never claimed by drainQueue(). If delegate
      // ran worker.run() inline and a CallbackTurn threw after rescheduling (or a worker already
      // claimed the submission), pendingSubmissionId will no longer match submissionId.
      if (submitError != null && pendingSubmissionId == submissionId) {
        // Scope boundary: if another submitter appended accepted work while delegate.execute()
        // was rejecting on an active tree, reset pendingSubmissionId to 0 without synchronously
        // retrying on the failing thread. Queued peers may remain stranded if no later submission
        // arrives, which is acceptable because mid-tree Backing Executor rejection already
        // violates [ENV-SCHED-1] caller liveness.
        pendingSubmissionId = 0;
        if (isClosedLocked()) {
          queue = null;
        } else if (rollbackEntry != null) {
          removeLastByIdentityLocked(rollbackEntry);
        }
      }
      waiterToUnpark = takeDrainWaiterLocked();
    } finally {
      releaseGate();
    }
    unparkWaiter(waiterToUnpark);
    return submitError;
  }

  private void drainQueue() {
    Thread carrier = Thread.currentThread();
    // Scrub any pre-existing carrier interrupt before running turns.
    var _ = Thread.interrupted();
    Throwable escapedFailure = null;

    Runnable entry;
    acquireGate();
    try {
      if (permitHeld) {
        return;
      }
      pendingSubmissionId = 0;
      if (isClosedLocked()) {
        queue = null;
        return;
      }
      entry = queue != null ? queue.pollFirst() : null;
      if (entry == null) {
        return;
      }
      permitHeld = true;
    } finally {
      releaseGate();
    }

    long rescheduleSubmissionId = 0;
    @Nullable Runnable hookToRun = null;
    @Nullable Thread waiterToUnpark = null;
    try {
      boolean runTurn = true;
      while (true) {
        if (runTurn) {
          try {
            entry.run();
          } catch (Throwable t) {
            if (entry instanceof CallbackTurn) {
              // Preserve scheduler liveness for remaining queued permit holders before propagating
              // the callback turn failure to the carrier scheduler / backing executor.
              escapedFailure = t;
              runTurn = false;
            } else {
              logTaskException(entry, t);
            }
          } finally {
            var _ = Thread.interrupted();
          }
        }

        Runnable deferredClose;
        acquireGate();
        try {
          boolean closed = isClosedLocked();
          if (runTurn && !closed && postContinuationHook == null) {
            Runnable next = queue != null ? queue.pollFirst() : null;
            if (next != null) {
              entry = next;
              continue;
            }
          }
          deferredClose = deferredAttachmentClose;
          if (deferredClose != null) {
            deferredAttachmentClose = null;
            runTurn = false;
          } else {
            // Single permit-release transition: capture postContinuationHook, release permitHeld,
            // and take drainWaiter before clearing or rescheduling so fast and slow paths stay
            // unified. Scope boundary: full recovery from JVM heap exhaustion (OutOfMemoryError)
            // during internal JDK collection growth or failure-graph construction is intentionally
            // out of scope.
            hookToRun = postContinuationHook;
            postContinuationHook = null;
            permitHeld = false;
            waiterToUnpark = takeDrainWaiterLocked();
            if (closed) {
              queue = null;
            } else if (queue != null && !queue.isEmpty()) {
              // Keep scheduling active across the handoff to delegate.execute(worker).
              rescheduleSubmissionId = beginSubmissionLocked(carrier);
            }
            break;
          }
        } finally {
          releaseGate();
        }

        // Still holding permitHeld == true; ensure every other thread's in-flight
        // delegate.execute(worker) call finishes before deferredClose runs ([ENV-SCHED-1]).
        awaitDrainUninterruptibly(carrier, /* waitForWorker= */ false);
        var _ = Thread.interrupted();
        // No inner interrupt scrub needed: deferredClose != null implies terminated == true (no
        // further turns or reschedules run), and finally scrubs before hookToRun and carrier
        // return.
        try {
          deferredClose.run();
        } catch (Throwable t) {
          escapedFailure = Exceptions.combineFailures(escapedFailure, t);
        }
      }
    } finally {
      try {
        unparkWaiter(waiterToUnpark);

        if (rescheduleSubmissionId != 0) {
          Throwable submitError =
              submitToDelegate(rescheduleSubmissionId, /* rollbackEntry= */ null);
          if (submitError != null) {
            escapedFailure = Exceptions.combineFailures(escapedFailure, submitError);
          }
        }
      } finally {
        try {
          // Run the post-continuation hook on the carrier thread after the VT exited and the
          // permit was released (and remaining peer work rescheduled), so directExecutor()
          // listeners never run on an exiting VT or deadlock sibling scopes.
          if (hookToRun != null) {
            var _ = Thread.interrupted();
            runPostHook(hookToRun);
          }
        } finally {
          // Scrub carrier interrupt bit before returning the carrier thread to the backing
          // executor.
          var _ = Thread.interrupted();
        }
      }
    }

    if (escapedFailure != null) {
      throw Exceptions.sneakyThrow(escapedFailure);
    }
  }

  private void awaitDrainUninterruptibly(Thread self, boolean waitForWorker) {
    boolean interrupted = false;
    try {
      while (true) {
        boolean done;
        acquireGate();
        try {
          done = (!waitForWorker || !permitHeld) && !hasOtherInFlightSubmissionsLocked(self);
          if (!done) {
            drainWaiter = self;
          }
        } finally {
          releaseGate();
        }
        if (done) {
          return;
        }
        // Clear interrupt strictly around LockSupport.park(this) so park() does not busy-spin when
        // interrupted, preserving interrupt status in finally.
        if (Thread.interrupted()) {
          interrupted = true;
        }
        LockSupport.park(this);
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private void acquireGate() {
    while (!GATE_LOCKED_HANDLE.compareAndSet(this, false, true)) {
      while ((boolean) GATE_LOCKED_HANDLE.getOpaque(this)) {
        Thread.onSpinWait();
      }
    }
  }

  private void releaseGate() {
    GATE_LOCKED_HANDLE.setRelease(this, false);
  }

  private long beginSubmissionLocked(Thread submitter) {
    long id = ++nextSubmissionId;
    inFlightSubmitters.add(submitter);
    pendingSubmissionId = id;
    return id;
  }

  private boolean isClosedLocked() {
    return terminated || (treeClosingCheck != null && treeClosingCheck.getAsBoolean());
  }

  // Reference identity is intentional: scans tail-to-head by identity (avoiding hostile or
  // value-based equals() under the spin-gate). Scope boundary: does not track per-enqueue indices
  // to preserve FIFO across duplicate-reference execute(Runnable) submissions during rejection;
  // tryExecuteCallbackTurn allocates a fresh CallbackTurn per call, in OpenJDK 25 only diagnostic
  // VirtualThread.tryGetStackTrace() can resubmit an already-queued continuation, and
  // [CORE-EXEC-5] explicitly does not guarantee deterministic or strict FIFO continuation ordering.
  @SuppressWarnings("ReferenceEquality")
  private void removeLastByIdentityLocked(Runnable target) {
    if (queue == null) {
      return;
    }
    for (Iterator<Runnable> it = queue.descendingIterator(); it.hasNext(); ) {
      if (it.next() == target) {
        it.remove();
        return;
      }
    }
  }

  private void removeLastSubmitterByIdentityLocked(Thread self) {
    for (int i = inFlightSubmitters.size() - 1; i >= 0; i--) {
      if (inFlightSubmitters.get(i) == self) {
        inFlightSubmitters.remove(i);
        return;
      }
    }
  }

  private boolean hasOtherInFlightSubmissionsLocked(Thread self) {
    for (int i = 0; i < inFlightSubmitters.size(); i++) {
      if (inFlightSubmitters.get(i) != self) {
        return true;
      }
    }
    return false;
  }

  private @Nullable Thread takeDrainWaiterLocked() {
    Thread waiter = drainWaiter;
    drainWaiter = null;
    return waiter;
  }

  private static void unparkWaiter(@Nullable Thread waiter) {
    if (waiter != null) {
      Exceptions.runIsolated(
          () -> LockSupport.unpark(waiter), failure -> logUnparkFailure(waiter, failure));
    }
  }

  private static void runPostHook(Runnable hook) {
    Exceptions.runIsolated(hook, SequentialExecutor::logPostHookFailure);
  }

  private static void logPostHookFailure(Throwable failure) {
    logger.atSevere().atMostEvery(1, MINUTES).withCause(failure).log(
        "Unexpected exception in post-continuation hook");
  }

  // Logs thread name only: Thread.getName() is final, avoiding hostile Thread.toString() overrides.
  private static void logUnparkFailure(Thread waiter, Throwable failure) {
    logger.atSevere().atMostEvery(1, MINUTES).withCause(failure).log(
        "Unexpected exception unparking drain waiter %s", waiter.getName());
  }

  // Logs class name only: toString() on an arbitrary Runnable is untrusted code.
  private static void logTaskException(Runnable entry, Throwable t) {
    try {
      logger.atSevere().atMostEvery(1, MINUTES).withCause(t).log(
          "Exception while executing runnable %s", entry.getClass().getName());
    } catch (Throwable ignored) {
      // Isolate hostile Throwable/logging failures so drain cleanup and carrier interrupt
      // scrubbing still execute.
    }
  }
}
