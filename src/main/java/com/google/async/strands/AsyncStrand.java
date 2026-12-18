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

import com.google.common.util.concurrent.Uninterruptibles;
import com.google.errorprone.annotations.CanIgnoreReturnValue;
import com.google.errorprone.annotations.ThreadSafe;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;
import org.jspecify.annotations.Nullable;

/**
 * Managed-execution {@link Strand} backed by a virtual thread running the uniform 5-stage {@code
 * [CORE-EXEC-6]} envelope inside an implicit child {@link Scope}.
 */
@ThreadSafe
final class AsyncStrand<T extends @Nullable Object> extends AbstractStrand<T> {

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
    private final boolean implicitCancelAndDiscard;
    private final @Nullable Result<V> result;
    private final boolean hasStopCleanupFailures;

    Snapshot(
        State state,
        @Nullable State promisedStopState,
        @Nullable Throwable promisedStopCause,
        @Nullable CancellableTask<?, ?> cancelHook,
        @Nullable CountDownLatch cancelHookDone,
        boolean cancelHookDeferred,
        boolean implicitCancelAndDiscard,
        @Nullable Result<V> result) {
      this.state = state;
      this.promisedStopState = promisedStopState;
      this.promisedStopCause = promisedStopCause;
      this.cancelHook = cancelHook;
      this.cancelHookDone = cancelHookDone;
      this.cancelHookDeferred = cancelHookDeferred;
      this.implicitCancelAndDiscard = implicitCancelAndDiscard;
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

    boolean implicitCancelAndDiscard() {
      return implicitCancelAndDiscard;
    }

    // Safe: FINISHING_TIMED_OUT_SNAPSHOT carries null result and is immutable across all type args.
    @SuppressWarnings("unchecked")
    Snapshot<V> withImplicitCancelAndDiscard() {
      if (this == FINISHING_SNAPSHOT) {
        return (Snapshot<V>) FINISHING_TIMED_OUT_SNAPSHOT;
      }
      return new Snapshot<>(
          state,
          promisedStopState,
          promisedStopCause,
          cancelHook,
          cancelHookDone,
          cancelHookDeferred,
          /* implicitCancelAndDiscard= */ true,
          result);
    }

    @Nullable Result<V> result() {
      return result;
    }
  }

  private static final Snapshot<@Nullable Object> READY_SNAPSHOT =
      new Snapshot<>(State.READY, null, null, null, null, false, false, null);
  private static final Snapshot<@Nullable Object> RUNNING_SNAPSHOT =
      new Snapshot<>(State.RUNNING, null, null, null, null, false, false, null);
  private static final Snapshot<@Nullable Object> FINISHING_SNAPSHOT =
      new Snapshot<>(State.RUNNING, null, null, null, null, false, false, null);
  private static final Snapshot<@Nullable Object> FINISHING_TIMED_OUT_SNAPSHOT =
      new Snapshot<>(State.RUNNING, null, null, null, null, false, true, null);
  private static final Object THREAD_EXITED = new Object();
  private static final Object CANCEL_HOOK_DONE = new Object();

  private static final VarHandle SNAPSHOT_HANDLE;
  private static final VarHandle THREAD_STATE_HANDLE;
  private static final VarHandle CANCEL_HOOK_STATE_HANDLE;

  static {
    try {
      MethodHandles.Lookup lookup = MethodHandles.lookup();
      SNAPSHOT_HANDLE = lookup.findVarHandle(AsyncStrand.class, "snapshot", Snapshot.class);
      THREAD_STATE_HANDLE = lookup.findVarHandle(AsyncStrand.class, "threadState", Object.class);
      CANCEL_HOOK_STATE_HANDLE =
          lookup.findVarHandle(AsyncStrand.class, "cancelHookState", Object.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  @ThreadSafe
      .Suppress // Published in constructor; nulled before body run (plain tasks) or on terminal.
  private volatile @Nullable Task<T, ? extends Throwable> task;

  @SuppressWarnings("ThreadSafe") // VarHandle guarded.
  private volatile Snapshot<T> snapshot;

  @SuppressWarnings("ThreadSafe") // VarHandle guarded: null -> Thread -> THREAD_EXITED (never retains exited).
  private volatile @Nullable Object threadState;

  @SuppressWarnings("ThreadSafe") // VarHandle once-gate: null -> claiming Thread -> CANCEL_HOOK_DONE.
  private volatile @Nullable Object cancelHookState;

  // Written exclusively by the strand's VT during stages 2-4 before stage 5.
  @SuppressWarnings("ThreadSafe") private @Nullable Result<T> stage3Result;

  @SuppressWarnings("ThreadSafe") private @Nullable Throwable stage3Failure;

  // Cleared after onCompleted() / launch refusal / abortUnstarted() so retained terminal strands
  // never pin ExecutionContext or creatorThread ([CORE-SCOPE-2]).
  @SuppressWarnings("ThreadSafe") private volatile @Nullable StrandEventTracker events;

  AsyncStrand(
      Scope scope,
      Task<T, ? extends Throwable> task,
      ScopeExitPolicy initialPolicy,
      boolean uniformlyUndelivered) {
    this(scope, scope.contextOrNull(), task, initialPolicy, uniformlyUndelivered);
  }

  // READY_SNAPSHOT carries null result/cause and is safe to share across all type arguments.
  @SuppressWarnings("unchecked")
  AsyncStrand(
      Scope scope,
      @Nullable ExecutionContext context,
      Task<T, ? extends Throwable> task,
      ScopeExitPolicy initialPolicy,
      boolean uniformlyUndelivered) {
    super(scope, initialPolicy, uniformlyUndelivered, /* initiallyTerminal= */ false);
    this.task = requireNonNull(task);
    this.snapshot = (Snapshot<T>) READY_SNAPSHOT;
    this.events = context != null ? StrandEventTracker.createIfEnabled(context) : null;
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
    // True once any non-terminal snapshot carries an implicit Cancel-and-Discard opt-out
    // (CANCELLING(CANCELLED/TIMED_OUT), FINISHING_TIMED_OUT_SNAPSHOT, or CANCELLING(SCOPE_SHUTDOWN)
    // stamped by a racing TIMED_OUT), closing the window before applyCancelAndDiscardPolicy().
    return snapshot.implicitCancelAndDiscard();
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
    runCancelHookOnce(snapshot, waitIfClaimed);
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
        if (!current.state().isTerminal()) {
          if (stopState == State.TIMED_OUT) {
            if (!current.implicitCancelAndDiscard()) {
              if (!SNAPSHOT_HANDLE.compareAndSet(
                  this, current, current.withImplicitCancelAndDiscard())) {
                continue;
              }
            }
            applyCancelAndDiscardPolicy();
          }
          return current.state() == State.CANCELLING
              ? EarlyTerminationResult.ALREADY_CANCELLING
              : EarlyTerminationResult.ALREADY_FINISHING;
        }
        return EarlyTerminationResult.ALREADY_TERMINAL;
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
                /* implicitCancelAndDiscard= */ stopState == State.TIMED_OUT
                    || stopState == State.CANCELLED,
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
          owningScope.interruptIfUnsealed(t);
        }
        return EarlyTerminationResult.WON_INITIATION;
      }
    }
  }

  private void runCancelHookOnce(Snapshot<T> cancelling, boolean waitIfClaimed) {
    CancellableTask<?, ?> cancellable = cancelling.cancelHook();
    if (cancellable == null) {
      return;
    }
    CountDownLatch hookDone = requireNonNull(cancelling.cancelHookDone());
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
    boolean deferred = cancelling.cancelHookDeferred();
    boolean preInterrupted = deferred && Thread.interrupted();
    try {
      cancellable.cancel(requireNonNull(cancelling.promisedStopState()));
    } catch (Throwable t) {
      Exceptions.attachUnwindingFailure(stopCause, t, /* restoreInterrupt= */ !deferred);
    } finally {
      if (preInterrupted) {
        Thread.currentThread().interrupt();
      }
      CANCEL_HOOK_STATE_HANDLE.setVolatile(this, CANCEL_HOOK_DONE);
      hookDone.countDown();
    }
  }

  /**
   * Starts this strand in its {@code Open} owning scope using per-execution logical context
   * capture.
   */
  @CanIgnoreReturnValue
  Strand<T> start() {
    ExecutionContext ctx = owningScope.contextOrNull();
    // Non-propagating internal bridging/coordination shims (CancellableTask) never capture or
    // install Logical Context ([ENV-CTX-1]).
    ContextPropagationOperator op =
        (ctx != null && !(this.task instanceof CancellableTask<?, ?>))
            ? ctx.contextPropagationOperator()
            : null;
    boolean started = tryStart(op, /* perExecutionCapture= */ true);
    checkState(started, "Cannot start a Strand in a Scope that is not Open.");
    return this;
  }

  /** Package-private whitebox hook verifying plain task references are released before run(). */
  boolean hasTaskForTesting() {
    return task != null;
  }

  /** Package-private whitebox hook verifying event tracker detachment on terminal/rollback. */
  boolean hasEventsForTesting() {
    return events != null;
  }

  /** Package-private whitebox hook for Stage 1 pre-interrupted READY virtual thread tests. */
  @SuppressWarnings("Interruption")
  void interruptThreadForTesting() {
    Object ts = this.threadState;
    if (ts instanceof Thread t) {
      t.interrupt();
    }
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
      StrandEventTracker tracker = this.events;
      if (tracker != null) {
        tracker.abortBeforeCreated();
      }
      this.task = null;
      this.events = null;
      return false;
    }
    if (this.task instanceof CancellableTask<?, ?> ct) {
      ct.bindOwner(this);
    }
    Runnable inner = this::runInnerBody;
    Runnable wrapped = op != null ? requireNonNull(op.apply(inner)) : inner;
    ContextPropagationOperator discardOp = perExecutionCapture ? op : null;
    StrandEventTracker tracker = this.events;
    if (tracker != null) {
      tracker.recordCreateTime();
    }

    Thread started;
    try {
      started =
          owningScope.tryRegisterAndStartOwnedStrand(
              this, () -> runOuterEnvelope(wrapped, discardOp));
      if (started == null) {
        checkState(!perExecutionCapture, "Cannot start a Strand in a Scope that is not Open.");
        if (tracker != null) {
          tracker.abortBeforeCreated();
        }
        this.task = null;
        this.events = null;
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
      owningScope.interruptIfUnsealed(started);
    }
    StrandEventTracker tracker = this.events;
    if (tracker != null) {
      tracker.onCreated();
    }
  }

  private void abortUnstarted() {
    markAbortedBeforeStart();
    while (true) {
      Snapshot<T> current = snapshot;
      if (current.state().isTerminal()) {
        break;
      }
      if (current.state() == State.CANCELLING) {
        runCancelHookOnce(current, /* waitIfClaimed= */ true);
        State stopState = requireNonNull(current.promisedStopState());
        Throwable stopCause = requireNonNull(current.promisedStopCause());
        Snapshot<T> terminal =
            new Snapshot<>(
                stopState, null, null, null, null, false, false, Result.ofFailure(stopCause));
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
                false,
                Result.ofFailure(new ScopeShutdownException()));
        if (SNAPSHOT_HANDLE.compareAndSet(this, current, aborted)) {
          break;
        }
      }
    }
    StrandEventTracker tracker = this.events;
    if (tracker != null) {
      tracker.abortBeforeCreated();
    }
    fireListenersOnTerminal();
    this.task = null;
    this.events = null;
  }

  /**
   * Executes the uniform 5-stage {@code [CORE-EXEC-6]} envelope on this strand's virtual thread.
   */
  private void runOuterEnvelope(
      Runnable wrappedBody, @Nullable ContextPropagationOperator discardOperator) {
    try {
      // Stage 1: First Permit Turn Pre-Cancellation Check.
      if (Thread.currentThread().isInterrupted() && snapshot == READY_SNAPSHOT) {
        var _ = initiateScopeShutdown();
      }
      if (!SNAPSHOT_HANDLE.compareAndSet(this, READY_SNAPSHOT, RUNNING_SNAPSHOT)) {
        // Skipped stages 2-4: release per-execution captured logical context if applicable.
        Throwable discardFailure = null;
        if (discardOperator != null) {
          try {
            discardOperator.discard(wrappedBody);
          } catch (Throwable t) {
            discardFailure = t;
          }
        }
        finalizeCancelling(discardFailure, null);
        return;
      }

      // Entered RUNNING: emit strandStart(delayNanos) before Stage 2 Logical Context Install.
      StrandEventTracker tracker = this.events;
      if (tracker != null) {
        tracker.onStarted();
      }

      // Stage 2 (Install) -> Stage 3 (Body + Implicit Child Scope) -> Stage 4 (Restore).
      Throwable stage2Or4Failure = null;
      try {
        wrappedBody.run();
      } catch (Throwable t) {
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
            Task<T, ? extends Throwable> currentTask = requireNonNull(this.task);
            if (!(currentTask instanceof CancellableTask<?, ?>)) {
              this.task = null;
            }
            this.stage3Result = Result.ofValue(currentTask.run());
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
    runCancelHookOnce(current, /* waitIfClaimed= */ true);
    State stopState = requireNonNull(current.promisedStopState());
    Throwable stopCause = requireNonNull(current.promisedStopCause());
    if (primaryUnwinding != null) {
      Exceptions.attachUnwindingFailure(stopCause, primaryUnwinding);
    }
    if (secondaryUnwinding != null) {
      Exceptions.attachUnwindingFailure(stopCause, secondaryUnwinding);
    }
    publishTerminal(stopState, Result.ofFailure(stopCause));
  }

  private void publishTerminal(State finalState, Result<T> outcome) {
    // Release the Thread reference, seal/drain any in-flight cross-thread vt.interrupt() (from both
    // AsyncStrand cancellation and ScopeThreadFlock.interruptAll()), and scrub any absorbed or
    // Strands-internal VT interruption before Stage 5 observability and completion listener
    // dispatch ([CORE-SCOPE-7] / [CORE-FAIL-4] #2).
    THREAD_STATE_HANDLE.setVolatile(this, THREAD_EXITED);
    owningScope.sealCurrentThreadInterrupts();
    var _ = Thread.interrupted();
    StrandEventTracker tracker = this.events;
    if (tracker != null) {
      tracker.onCompleted(finalState, StrandEventTracker.InterruptHandling.SCRUB_AND_DISCARD);
      // Clear events strictly after onCompleted() (which happens-after finishThreadStart()'s
      // onCreated()) so retained terminal strands never pin ExecutionContext ([CORE-SCOPE-2]).
      this.events = null;
      // Scrub any late interrupt restored by awaitInitDone() before firing listeners.
      var _ = Thread.interrupted();
    }
    // Snapshot is already FINISHING or CANCELLING (no further reads of task/stage3 fields are
    // possible); clear references strictly before the terminal CAS so any observer waking on
    // terminal publication or completion listeners never sees retained task/stage3 state.
    this.task = null;
    this.stage3Result = null;
    this.stage3Failure = null;
    Snapshot<T> terminal =
        new Snapshot<>(finalState, null, null, null, null, false, false, outcome);
    // CAS from the current non-terminal snapshot (max 2 iterations since implicitCancelAndDiscard
    // transitions monotonically false -> true) so any racing TIMED_OUT opt-out stamped onto
    // FINISHING or CANCELLING(SCOPE_SHUTDOWN) forces Cancel and Discard to commit before Terminal
    // becomes visible ([CORE-STRAND-6], [CORE-SCOPE-3]).
    while (true) {
      Snapshot<T> current = snapshot;
      if (current.implicitCancelAndDiscard()) {
        applyCancelAndDiscardPolicy();
      }
      if (SNAPSHOT_HANDLE.compareAndSet(this, current, terminal)) {
        break;
      }
    }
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
