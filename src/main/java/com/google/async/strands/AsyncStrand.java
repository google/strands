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
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MINUTES;

import com.google.common.flogger.GoogleLogger;
import com.google.common.util.concurrent.Uninterruptibles;
import com.google.errorprone.annotations.CanIgnoreReturnValue;
import com.google.errorprone.annotations.ThreadSafe;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.LockSupport;
import org.jspecify.annotations.Nullable;

/**
 * Managed-execution {@link Strand} backed by a virtual thread running the uniform 5-stage {@code
 * [CORE-EXEC-6]} envelope inside an implicit child {@link Scope}.
 */
@ThreadSafe
final class AsyncStrand<T extends @Nullable Object> extends AbstractStrand<T> {

  private static final GoogleLogger logger = GoogleLogger.forEnclosingClass();

  // Intentionally a class (not a record) so READY_SNAPSHOT, RUNNING_SNAPSHOT, and
  // FINISHING_SNAPSHOT have distinct reference identities even though RUNNING_SNAPSHOT and
  // FINISHING_SNAPSHOT carry identical component values.
  private static final class Snapshot<V extends @Nullable Object> {
    private final State state;
    private final @Nullable State promisedStopState;
    private final @Nullable Throwable promisedStopCause;
    private final @Nullable CancellableTask<?, ?> cancelHook;
    private final @Nullable CountDownLatch cancelHookDone;
    private final boolean cancelHookDeferred;
    private final @Nullable Result<V> result;
    private final boolean hasStopCleanupFailures;

    Snapshot(
        State state,
        @Nullable State promisedStopState,
        @Nullable Throwable promisedStopCause,
        @Nullable CancellableTask<?, ?> cancelHook,
        @Nullable CountDownLatch cancelHookDone,
        boolean cancelHookDeferred,
        @Nullable Result<V> result) {
      this.state = state;
      this.promisedStopState = promisedStopState;
      this.promisedStopCause = promisedStopCause;
      this.cancelHook = cancelHook;
      this.cancelHookDone = cancelHookDone;
      this.cancelHookDeferred = cancelHookDeferred;
      this.result = result;
      this.hasStopCleanupFailures = computeStopCleanupFailures(state, result);
    }

    State state() {
      return state;
    }

    @Nullable State promisedStopState() {
      return promisedStopState;
    }

    @Nullable Throwable promisedStopCause() {
      return promisedStopCause;
    }

    @Nullable CancellableTask<?, ?> cancelHook() {
      return cancelHook;
    }

    @Nullable CountDownLatch cancelHookDone() {
      return cancelHookDone;
    }

    boolean cancelHookDeferred() {
      return cancelHookDeferred;
    }

    @Nullable Result<V> result() {
      return result;
    }
  }

  private static final Snapshot<@Nullable Object> READY_SNAPSHOT =
      new Snapshot<>(State.READY, null, null, null, null, false, null);
  private static final Snapshot<@Nullable Object> RUNNING_SNAPSHOT =
      new Snapshot<>(State.RUNNING, null, null, null, null, false, null);
  private static final Snapshot<@Nullable Object> FINISHING_SNAPSHOT =
      new Snapshot<>(State.RUNNING, null, null, null, null, false, null);
  private static final Object THREAD_EXITED = new Object();
  private static final Object CANCEL_HOOK_DONE = new Object();
  private static final int INTERRUPT_SEALED_BIT = 1;
  private static final int INTERRUPT_IN_FLIGHT_INC = 2;

  private static final VarHandle SNAPSHOT_HANDLE;
  private static final VarHandle THREAD_STATE_HANDLE;
  private static final VarHandle CANCEL_HOOK_STATE_HANDLE;
  private static final VarHandle INTERRUPT_STATE_HANDLE;

  static {
    try {
      MethodHandles.Lookup lookup = MethodHandles.lookup();
      SNAPSHOT_HANDLE = lookup.findVarHandle(AsyncStrand.class, "snapshot", Snapshot.class);
      THREAD_STATE_HANDLE = lookup.findVarHandle(AsyncStrand.class, "threadState", Object.class);
      CANCEL_HOOK_STATE_HANDLE =
          lookup.findVarHandle(AsyncStrand.class, "cancelHookState", Object.class);
      INTERRUPT_STATE_HANDLE = lookup.findVarHandle(AsyncStrand.class, "interruptState", int.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  @SuppressWarnings("ThreadSafe") // Published in constructor; nulled after terminal state is committed.
  private volatile @Nullable Task<T, ? extends Throwable> task;

  @SuppressWarnings("ThreadSafe") // VarHandle guarded.
  private volatile Snapshot<T> snapshot;

  @SuppressWarnings("ThreadSafe") // VarHandle guarded: null -> Thread -> THREAD_EXITED (never retains exited).
  private volatile @Nullable Object threadState;

  @SuppressWarnings("ThreadSafe") // VarHandle once-gate: null -> claiming Thread -> CANCEL_HOOK_DONE.
  private volatile @Nullable Object cancelHookState;

  // VarHandle guarded: bit 0 = interrupts sealed before terminal publication; upper bits count
  // active cross-thread interruptThreadIsolated() calls so sealInterrupts() drains any late
  // vt.interrupt() before terminal listeners run.
  @SuppressWarnings("ThreadSafe") private volatile int interruptState;

  // Volatile waiter slot: parked strand VT awaiting in-flight interruptThreadIsolated() completion.
  @SuppressWarnings("ThreadSafe") private volatile @Nullable Thread interruptSealWaiter;

  // Envelope state published before vt.start() (happens-before VT execution).
  @SuppressWarnings("ThreadSafe") private @Nullable ContextPropagationOperator discardOperator;

  @SuppressWarnings("ThreadSafe") private @Nullable Runnable wrappedBody;

  // Written exclusively by the strand's VT during stages 2-4 before stage 5.
  @SuppressWarnings("ThreadSafe") private @Nullable Result<T> stage3Result;

  @SuppressWarnings("ThreadSafe") private @Nullable Throwable stage3Failure;

  private final @Nullable StrandEventTracker events;

  // READY_SNAPSHOT carries null result/cause and is safe to share across all type arguments.
  @SuppressWarnings("unchecked")
  AsyncStrand(
      Scope scope,
      Task<T, ? extends Throwable> task,
      ScopeExitPolicy initialPolicy,
      boolean uniformlyUndelivered) {
    super(scope, initialPolicy, uniformlyUndelivered, /* initiallyTerminal= */ false);
    this.task = requireNonNull(task);
    this.snapshot = (Snapshot<T>) READY_SNAPSHOT;
    this.events = StrandEventTracker.createIfEnabled(scope.context());
  }

  @Override
  public State state() {
    return snapshot.state();
  }

  @Override
  @Nullable Result<T> terminalResult() {
    return snapshot.result();
  }

  @Override
  boolean hasStopCleanupFailures() {
    return snapshot.hasStopCleanupFailures;
  }

  @Override
  boolean hasImplicitCancelAndDiscard() {
    // State.CANCELLED already applies Cancel and Discard before publishing CANCELLING; only
    // State.TIMED_OUT updates policy after winning the snapshot CAS.
    return snapshot.promisedStopState() == State.TIMED_OUT;
  }

  @Override
  EarlyTerminationResult initiateTimeoutFromTimer() {
    // Keep external CancellableTask.cancel() (e.g., Future.cancel(true) / BoundedComposer
    // candidate cancellation) off the single shared Strands-Deadline-Timer thread; the waiter
    // thread (or finalizeCancelling if it arrives first) executes the hook via runCancelHookOnce().
    // Intentional scope boundary: we do not spawn a framework virtual thread from the timer thread
    // for these transitional CancellableTask shims (FutureTask is replaced by off-permit
    // BridgedFutureStrand, and compute-bound CPU-hogging user code is a cooperative violation).
    return initiateEarlyTermination(
        State.TIMED_OUT, new TimeoutException(), /* deferCancelHook= */ true);
  }

  @Override
  void finishDeferredTimeoutOnWaiter(boolean waitIfClaimed) {
    Snapshot<T> current = snapshot;
    if (current.state() == State.CANCELLING && current.cancelHook() != null) {
      runCancelHookOnce(current, waitIfClaimed);
    }
  }

  @Override
  EarlyTerminationResult initiateEarlyTermination(State stopState, Throwable stopCause) {
    return initiateEarlyTermination(stopState, stopCause, /* deferCancelHook= */ false);
  }

  private EarlyTerminationResult initiateEarlyTermination(
      State stopState, Throwable stopCause, boolean deferCancelHook) {
    Snapshot<T> cancelling = null;
    CancellableTask<?, ?> cancellable = null;
    while (true) {
      Snapshot<T> current = snapshot;
      if (current != READY_SNAPSHOT && current != RUNNING_SNAPSHOT) {
        if (current.state() == State.CANCELLING) {
          if (stopState == State.TIMED_OUT) {
            applyCancelAndDiscardPolicy();
          }
          return EarlyTerminationResult.ALREADY_CANCELLING;
        }
        return EarlyTerminationResult.ALREADY_FINISHING_OR_TERMINAL;
      }
      if (cancelling == null) {
        Task<T, ? extends Throwable> currentTask = this.task;
        cancellable = currentTask instanceof CancellableTask<?, ?> ct ? ct : null;
        CountDownLatch hookDone = cancellable != null ? new CountDownLatch(1) : null;
        cancelling =
            new Snapshot<>(
                State.CANCELLING,
                stopState,
                stopCause,
                cancellable,
                hookDone,
                deferCancelHook,
                null);
      }
      if (SNAPSHOT_HANDLE.compareAndSet(this, current, cancelling)) {
        if (stopState == State.TIMED_OUT) {
          applyCancelAndDiscardPolicy();
        }
        if (cancellable != null && !deferCancelHook) {
          executeCancelHook(cancelling, cancellable, requireNonNull(cancelling.cancelHookDone()));
        }
        Object ts = this.threadState;
        if (ts instanceof Thread t) {
          interruptThreadIfUnsealed(t);
        }
        return EarlyTerminationResult.WON_INITIATION;
      }
    }
  }

  private void runCancelHookOnce(Snapshot<T> cancelling) {
    runCancelHookOnce(cancelling, /* waitIfClaimed= */ true);
  }

  private void runCancelHookOnce(Snapshot<T> cancelling, boolean waitIfClaimed) {
    CancellableTask<?, ?> cancellable = cancelling.cancelHook();
    CountDownLatch hookDone = cancelling.cancelHookDone();
    if (cancellable == null || hookDone == null) {
      return;
    }
    Thread currentThread = Thread.currentThread();
    if (cancelling.cancelHookDeferred()) {
      @SuppressWarnings("nullness") // VarHandle.compareAndSet accepts null expected value.
      boolean claimed = CANCEL_HOOK_STATE_HANDLE.compareAndSet(this, null, currentThread);
      if (claimed) {
        executeCancelHook(cancelling, cancellable, hookDone);
        return;
      }
    }
    if (waitIfClaimed && this.cancelHookState != currentThread) {
      // Wait for the winner/claimer executing cancellable.cancel() to finish before proceeding;
      // skip waiting on re-entrant callbacks (e.g., directExecutor() listeners) or non-suspending
      // Duration.ZERO calls to avoid self-deadlock or hidden permit yields.
      Uninterruptibles.awaitUninterruptibly(hookDone);
    }
  }

  private void executeCancelHook(
      Snapshot<T> cancelling, CancellableTask<?, ?> cancellable, CountDownLatch hookDone) {
    CANCEL_HOOK_STATE_HANDLE.setVolatile(this, Thread.currentThread());
    Throwable stopCause = requireNonNull(cancelling.promisedStopCause());
    try {
      try {
        cancellable.cancel(requireNonNull(cancelling.promisedStopState()));
      } catch (Throwable t) {
        Exceptions.attachUnwindingFailure(stopCause, t);
      }
    } finally {
      CANCEL_HOOK_STATE_HANDLE.setVolatile(this, CANCEL_HOOK_DONE);
      hookDone.countDown();
    }
  }

  private void interruptThreadIfUnsealed(Thread thread) {
    while (true) {
      int current = (int) INTERRUPT_STATE_HANDLE.getVolatile(this);
      if ((current & INTERRUPT_SEALED_BIT) != 0) {
        return;
      }
      if (INTERRUPT_STATE_HANDLE.compareAndSet(this, current, current + INTERRUPT_IN_FLIGHT_INC)) {
        break;
      }
    }
    try {
      interruptThreadIsolated(thread);
    } finally {
      int prev = (int) INTERRUPT_STATE_HANDLE.getAndAdd(this, -INTERRUPT_IN_FLIGHT_INC);
      if (prev == (INTERRUPT_SEALED_BIT | INTERRUPT_IN_FLIGHT_INC)) {
        Thread waiter = this.interruptSealWaiter;
        if (waiter != null) {
          Exceptions.runIsolated(
              () -> LockSupport.unpark(waiter), failure -> logInterruptFailure(waiter, failure));
        }
      }
    }
  }

  private void sealInterrupts() {
    THREAD_STATE_HANDLE.setVolatile(this, THREAD_EXITED);
    int prev = (int) INTERRUPT_STATE_HANDLE.getAndBitwiseOr(this, INTERRUPT_SEALED_BIT);
    if ((prev & ~INTERRUPT_SEALED_BIT) == 0) {
      return;
    }
    // Unmountably await in-flight cross-thread vt.interrupt() calls so a sibling VT that unmounts
    // inside blocker.postInterrupt() or logging can remount and release its slot without
    // deadlocking the single-execution permit. Preserve interrupt status around LockSupport.park so
    // internal strand listeners still observe restored InterruptedException state.
    Thread self = Thread.currentThread();
    this.interruptSealWaiter = self;
    boolean wasInterrupted = false;
    try {
      while (((int) INTERRUPT_STATE_HANDLE.getVolatile(this) & ~INTERRUPT_SEALED_BIT) != 0) {
        if (Thread.interrupted()) {
          wasInterrupted = true;
        }
        LockSupport.park(this);
      }
    } finally {
      this.interruptSealWaiter = null;
      if (wasInterrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  // Intentionally interrupting the strand's virtual thread under passive isolation.
  @SuppressWarnings("Interruption")
  private static void interruptThreadIsolated(Thread thread) {
    Exceptions.runIsolated(thread::interrupt, failure -> logInterruptFailure(thread, failure));
  }

  private static void logInterruptFailure(Thread thread, Throwable failure) {
    logger.atSevere().atMostEvery(1, MINUTES).withCause(failure).log(
        "Failed to interrupt strand virtual thread %s", thread.getName());
  }

  /**
   * Starts this strand in its {@code Open} owning scope using per-execution logical context
   * capture.
   */
  @CanIgnoreReturnValue
  Strand<T> start() {
    boolean started =
        tryStart(
            owningScope.context().contextPropagationOperator(), /* perExecutionCapture= */ true);
    checkState(started, "Cannot start a Strand in a Scope that is not Open.");
    return this;
  }

  /**
   * Conditionally starts this strand using a reusable pre-captured logical context snapshot (never
   * calling {@link ContextPropagationOperator#discard(Runnable)}), returning {@code false} if the
   * owning scope has already entered {@code Shutting Down}.
   */
  boolean tryStartWithSnapshot(@Nullable ContextPropagationOperator reusableSnapshot) {
    return tryStart(reusableSnapshot, /* perExecutionCapture= */ false);
  }

  private boolean tryStart(@Nullable ContextPropagationOperator op, boolean perExecutionCapture) {
    if (!owningScope.isOpen()) {
      this.task = null;
      return false;
    }
    if (this.task instanceof CancellableTask<?, ?> ct) {
      ct.bindOwner(this);
    }
    Runnable inner = this::runInnerBody;
    Runnable wrapped = op != null ? requireNonNull(op.apply(inner)) : inner;
    this.discardOperator = perExecutionCapture ? op : null;
    this.wrappedBody = wrapped;
    if (events != null) {
      events.recordCreateTime();
    }

    Thread started;
    try {
      started = owningScope.tryRegisterAndStartOwnedStrand(this, this::runOuterEnvelope);
      if (started == null) {
        checkState(!perExecutionCapture, "Cannot start a Strand in a Scope that is not Open.");
        this.task = null;
        this.wrappedBody = null;
        return false;
      }
    } catch (Throwable launchFailure) {
      abortUnstarted();
      if (perExecutionCapture && op != null) {
        try {
          op.discard(wrapped);
        } catch (Throwable discardFailure) {
          Exceptions.addSuppressedSafe(launchFailure, discardFailure);
        }
      }
      throw launchFailure;
    }
    // Post-start publication and events run strictly outside the launch-rollback try/catch once
    // vt.start() has committed so rollback/discard can never race against a live virtual thread.
    finishThreadStart(started);
    return true;
  }

  private void finishThreadStart(Thread started) {
    @SuppressWarnings("nullness") // VarHandle.compareAndSet accepts null expected value.
    boolean published = THREAD_STATE_HANDLE.compareAndSet(this, null, started);
    if (published && snapshot.state() == State.CANCELLING) {
      interruptThreadIfUnsealed(started);
    }
    if (events != null) {
      events.onCreated();
    }
  }

  private void abortUnstarted() {
    owningScope.unregisterOwnedStrand(this);
    markAbortedBeforeStart();
    while (true) {
      Snapshot<T> current = snapshot;
      if (current.state().isTerminal()) {
        break;
      }
      if (current.state() == State.CANCELLING) {
        if (current.cancelHook() != null) {
          runCancelHookOnce(current);
        }
        State stopState = requireNonNull(current.promisedStopState());
        Throwable stopCause = requireNonNull(current.promisedStopCause());
        Snapshot<T> terminal =
            new Snapshot<>(stopState, null, null, null, null, false, Result.ofFailure(stopCause));
        if (SNAPSHOT_HANDLE.compareAndSet(this, current, terminal)) {
          break;
        }
      } else {
        Snapshot<T> aborted =
            new Snapshot<>(
                State.SCOPE_SHUTDOWN,
                null,
                null,
                null,
                null,
                false,
                Result.ofFailure(new ScopeShutdownException()));
        if (SNAPSHOT_HANDLE.compareAndSet(this, current, aborted)) {
          break;
        }
      }
    }
    fireListenersOnTerminal();
    this.task = null;
    this.wrappedBody = null;
    this.discardOperator = null;
  }

  /**
   * Executes the uniform 5-stage {@code [CORE-EXEC-6]} envelope on this strand's virtual thread.
   */
  private void runOuterEnvelope() {
    try {
      // Stage 1: First Permit Turn Pre-Cancellation Check.
      if (Thread.currentThread().isInterrupted() && snapshot == READY_SNAPSHOT) {
        var _ = initiateScopeShutdown();
      }
      if (!SNAPSHOT_HANDLE.compareAndSet(this, READY_SNAPSHOT, RUNNING_SNAPSHOT)) {
        // Skipped stages 2-4: release per-execution captured logical context if applicable.
        Throwable discardFailure = null;
        ContextPropagationOperator op = this.discardOperator;
        Runnable wrapped = this.wrappedBody;
        if (op != null && wrapped != null) {
          try {
            op.discard(wrapped);
          } catch (Throwable t) {
            discardFailure = t;
          }
        }
        finalizeCancelling(discardFailure, null);
        return;
      }

      // Entered RUNNING: emit strandStart(delayNanos) before Stage 2 Logical Context Install.
      if (events != null) {
        events.onStarted();
      }

      // Stage 2 (Install) -> Stage 3 (Body + Implicit Child Scope) -> Stage 4 (Restore).
      Throwable stage2Or4Failure = null;
      try {
        requireNonNull(this.wrappedBody).run();
      } catch (Throwable t) {
        if (t instanceof InterruptedException) {
          Thread.currentThread().interrupt();
        }
        stage2Or4Failure = t;
      }

      Throwable stage3Fail = this.stage3Failure;
      if (stage2Or4Failure == null && stage3Fail == null && this.stage3Result == null) {
        stage2Or4Failure =
            new IllegalStateException(
                "ContextPropagationOperator returned without invoking the wrapped runnable.");
      }

      // Stage 5: Finalize (strictly after Stage 4 Logical Context Restore).
      if (SNAPSHOT_HANDLE.compareAndSet(this, RUNNING_SNAPSHOT, FINISHING_SNAPSHOT)) {
        Throwable combinedFailure = Exceptions.combineFailures(stage3Fail, stage2Or4Failure);
        if (combinedFailure == null) {
          publishTerminal(State.SUCCEEDED, requireNonNull(this.stage3Result));
        } else {
          publishTerminal(State.FAILED, Result.ofFailure(Exceptions.unwrap(combinedFailure)));
        }
      } else {
        // CANCELLING: keep stage3Fail and stage2Or4Failure separate so InterruptedException from
        // Stage 4 Restore is absorbed cleanly per [ENV-CTX-1] #3 / [CORE-FAIL-4] #2.
        finalizeCancelling(stage3Fail, stage2Or4Failure);
      }
    } finally {
      THREAD_STATE_HANDLE.setVolatile(this, THREAD_EXITED);
      this.task = null;
      this.wrappedBody = null;
      this.discardOperator = null;
      this.stage3Result = null;
      this.stage3Failure = null;
    }
  }

  private void runInnerBody() {
    Scope implicitChildScope = new Scope(owningScope.context(), owningScope);
    ScopedValue.where(Scope.CURRENT_SCOPE, implicitChildScope)
        .run(() -> {
          Throwable bodyFailure = null;
          try {
            this.stage3Result = Result.ofValue(requireNonNull(this.task).run());
          } catch (Throwable t) {
            if (t instanceof InterruptedException) {
              Thread.currentThread().interrupt();
            }
            bodyFailure = t;
          }
          Throwable exitFailure = implicitChildScope.closeOnExit(bodyFailure);
          if (exitFailure != null) {
            this.stage3Failure = exitFailure;
          }
        });
  }

  private void finalizeCancelling(
      @Nullable Throwable primaryUnwinding, @Nullable Throwable secondaryUnwinding) {
    Snapshot<T> current = snapshot;
    if (current.cancelHook() != null) {
      runCancelHookOnce(current);
    }
    State stopState = requireNonNull(current.promisedStopState());
    if (stopState == State.TIMED_OUT) {
      applyCancelAndDiscardPolicy();
    }
    Throwable stopCause = requireNonNull(current.promisedStopCause());
    if (primaryUnwinding != null) {
      Exceptions.attachUnwindingFailure(stopCause, primaryUnwinding);
    }
    if (secondaryUnwinding != null) {
      // Reference equality is intentional: skip attaching the exact same Throwable instance twice.
      @SuppressWarnings("ReferenceEquality")
      boolean isDistinctSecondary = secondaryUnwinding != primaryUnwinding;
      if (isDistinctSecondary) {
        Exceptions.attachUnwindingFailure(stopCause, secondaryUnwinding);
      }
    }
    publishTerminal(stopState, Result.ofFailure(stopCause));
  }

  private void publishTerminal(State finalState, Result<T> outcome) {
    // Seal and drain any in-flight cross-thread vt.interrupt() before terminal publication and
    // listener dispatch so listeners that scrub the VT interrupt bit (such as bridged
    // StrandsFutures) cannot be hit by a late Strands-internal interrupt ([CORE-SCOPE-7]).
    sealInterrupts();
    if (events != null) {
      events.onCompleted(finalState, /* guaranteeStartBeforeComplete= */ false);
    }
    Snapshot<T> terminal = new Snapshot<>(finalState, null, null, null, null, false, outcome);
    SNAPSHOT_HANDLE.setVolatile(this, terminal);
    fireListenersOnTerminal();
    maybeReleaseFromOwningScope();
  }

  /** Internal task interface with optional cooperative cancellation hook. */
  interface CancellableTask<T extends @Nullable Object, X extends Throwable> extends Task<T, X> {
    @Override
    T run() throws X;

    void cancel();

    default void cancel(Strand.State stopState) {
      cancel();
    }

    default void bindOwner(AsyncStrand<?> owner) {}
  }
}
