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

import static java.util.Objects.requireNonNull;

import com.google.common.util.concurrent.Uninterruptibles;
import com.google.errorprone.annotations.ThreadSafe;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.ArrayDeque;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;
import org.jspecify.annotations.Nullable;

/**
 * Pure-coordination, lazy-delivery cancellation-shielded {@link Strand} ({@code [CORE-STRAND-5]}).
 *
 * <p>Mirrors a visible target strand's terminal outcome ({@link State#SUCCEEDED}, or general {@link
 * State#FAILED} with unwrapped cause) without spawning a virtual thread and marks the target's
 * outcome delivered strictly when this shield's own mirrored outcome becomes delivered. Early
 * termination or discarding of an undelivered shield detaches cleanly and leaves the target strand,
 * its scope-exit policy, and its outcome-delivered status untouched.
 */
@ThreadSafe
final class ShieldStrand<T extends @Nullable Object> extends AbstractStrand<T> {

  // Class (not record) so RUNNING_SNAPSHOT and FINISHING_SNAPSHOT have distinct object identities.
  private static final class Snapshot<V extends @Nullable Object> {
    final State state;
    final @Nullable State promisedStopState;
    final @Nullable Throwable promisedStopCause;
    final @Nullable CountDownLatch cancelTerminalLatch;
    final @Nullable Result<V> result;

    Snapshot(
        State state,
        @Nullable State promisedStopState,
        @Nullable Throwable promisedStopCause,
        @Nullable CountDownLatch cancelTerminalLatch,
        @Nullable Result<V> result) {
      this.state = state;
      this.promisedStopState = promisedStopState;
      this.promisedStopCause = promisedStopCause;
      this.cancelTerminalLatch = cancelTerminalLatch;
      this.result = result;
    }
  }

  private static final Snapshot<@Nullable Object> RUNNING_SNAPSHOT =
      new Snapshot<>(State.RUNNING, null, null, null, null);
  private static final Snapshot<@Nullable Object> FINISHING_SNAPSHOT =
      new Snapshot<>(State.RUNNING, null, null, null, null);
  private static final Snapshot<@Nullable Object> CANCELLING_SNAPSHOT =
      new Snapshot<>(State.CANCELLING, null, null, null, null);
  private static final Snapshot<@Nullable Object> CANCELLING_TIMED_OUT_SNAPSHOT =
      new Snapshot<>(State.CANCELLING, State.TIMED_OUT, null, null, null);
  private static final ListenerRegistration DETACHED = () -> {};
  private static final Object CANCEL_FINALIZE_DONE = new Object();
  private static final Object CASCADE_ACTIVE = new Object();

  // Thread-local trampoline scoped exclusively to ShieldStrand completion cascades so deep chains
  // run in O(1) stack space without allocating ThreadLocalMap on non-shield strands or deferring
  // non-shield listener unparks / StrandsInterop callbacks.
  private static final ThreadLocal<@Nullable Object> CASCADE_TRAMPOLINE = new ThreadLocal<>();

  private static final VarHandle SNAPSHOT_HANDLE;
  private static final VarHandle REGISTRATION_HANDLE;
  private static final VarHandle CANCEL_FINALIZE_STATE_HANDLE;

  static {
    try {
      MethodHandles.Lookup lookup = MethodHandles.lookup();
      SNAPSHOT_HANDLE = lookup.findVarHandle(ShieldStrand.class, "snapshot", Snapshot.class);
      REGISTRATION_HANDLE =
          lookup.findVarHandle(
              ShieldStrand.class, "targetRegistration", ListenerRegistration.class);
      CANCEL_FINALIZE_STATE_HANDLE =
          lookup.findVarHandle(ShieldStrand.class, "cancelFinalizeState", Object.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  // VarHandle-guarded lifecycle snapshot.
  @SuppressWarnings("ThreadSafe") private volatile Snapshot<T> snapshot;

  // Cleared monotonically on single-shot outcome delivery or shield early termination.
  @SuppressWarnings("ThreadSafe") private volatile @Nullable AbstractStrand<? extends T> targetRef;

  // VarHandle-guarded detachable target listener; ListenerRegistration.close is thread-safe.
  @SuppressWarnings("ThreadSafe") private volatile @Nullable ListenerRegistration targetRegistration;

  // VarHandle-guarded deferred timer finalization state: null -> Thread -> CANCEL_FINALIZE_DONE.
  @SuppressWarnings("ThreadSafe") private volatile @Nullable Object cancelFinalizeState;

  // Monotonic cache (false -> true only) once hasPendingDeliveryObligation() observes false.
  @SuppressWarnings("ThreadSafe") private volatile boolean noPendingDeliveryObligation;

  private final @Nullable StrandEventTracker events;

  static <T extends @Nullable Object> Strand<T> create(
      Scope owningScope, AbstractStrand<? extends T> target) {
    Result<? extends T> existing = target.terminalResult();
    if (existing != null) {
      Result<T> mirrored = mirrorResult(existing);
      State finalState = mirrored.isOk() ? State.SUCCEEDED : State.FAILED;
      ShieldStrand<T> shield = new ShieldStrand<>(owningScope, target, finalState, mirrored);
      owningScope.registerOwnedStrand(shield);
      ExecutionContext ctx = owningScope.context();
      ctx.fireStrandCreateEvent();
      ctx.fireStrandCompleteEvent(EventListener.UNTIMED_NANOS, finalState);
      return shield;
    }
    return new ShieldStrand<T>(owningScope, target).start(target);
  }

  private ShieldStrand(
      Scope owningScope,
      AbstractStrand<? extends T> target,
      State finalState,
      Result<T> mirroredTerminal) {
    super(
        owningScope,
        ScopeExitPolicy.UNASSIGNED,
        /* uniformlyUndelivered= */ false,
        /* initiallyTerminal= */ true);
    this.snapshot = new Snapshot<>(finalState, null, null, null, mirroredTerminal);
    this.targetRef = target;
    this.events = null;
  }

  // Safe: RUNNING_SNAPSHOT carries a null result and is strictly immutable across all type params.
  @SuppressWarnings("unchecked")
  private ShieldStrand(Scope owningScope, AbstractStrand<? extends T> target) {
    super(
        owningScope,
        ScopeExitPolicy.UNASSIGNED,
        /* uniformlyUndelivered= */ false,
        /* initiallyTerminal= */ false);
    this.snapshot = (Snapshot<T>) RUNNING_SNAPSHOT;
    this.targetRef = target;
    this.events = StrandEventTracker.createIfEnabled(owningScope.context());
  }

  private Strand<T> start(AbstractStrand<? extends T> target) {
    owningScope.registerOwnedStrand(this);
    ListenerRegistration reg = target.registerListener(() -> onTargetTerminal(target));
    if (reg == null) {
      onTargetTerminal(target);
    } else {
      @SuppressWarnings("nullness") // VarHandle.compareAndSet accepts null expected value.
      boolean installed = REGISTRATION_HANDLE.compareAndSet(this, null, reg);
      if (!installed) {
        reg.close();
      }
    }
    if (events != null) {
      events.onCreatedAndStarted();
    }
    return this;
  }

  @Override
  public State state() {
    return snapshot.state;
  }

  @Override
  @Nullable Result<T> terminalResult() {
    return snapshot.result;
  }

  @Override
  boolean hasImplicitCancelAndDiscard() {
    return snapshot.promisedStopState == State.TIMED_OUT;
  }

  @Override
  EarlyTerminationResult initiateTimeoutFromTimer() {
    return initiateEarlyTermination(State.TIMED_OUT, /* stopCause= */ null, /* fromTimer= */ true);
  }

  @Override
  EarlyTerminationResult initiateEarlyTermination(State stopState, Throwable stopCause) {
    return initiateEarlyTermination(stopState, stopCause, /* fromTimer= */ false);
  }

  // Safe: CANCELLING_SNAPSHOT / CANCELLING_TIMED_OUT_SNAPSHOT carry null result and are immutable.
  @SuppressWarnings("unchecked")
  private EarlyTerminationResult initiateEarlyTermination(
      State stopState, @Nullable Throwable stopCause, boolean fromTimer) {
    Snapshot<T> cur = snapshot;
    if (cur != RUNNING_SNAPSHOT) {
      return classifyLostEarlyTermination(cur.state, stopState);
    }
    Snapshot<T> cancelling =
        fromTimer
            ? new Snapshot<>(
                State.CANCELLING,
                State.TIMED_OUT,
                new TimeoutException(),
                new CountDownLatch(1),
                null)
            : (Snapshot<T>)
                (stopState == State.TIMED_OUT
                    ? CANCELLING_TIMED_OUT_SNAPSHOT
                    : CANCELLING_SNAPSHOT);
    if (!SNAPSHOT_HANDLE.compareAndSet(this, RUNNING_SNAPSHOT, cancelling)) {
      return classifyLostEarlyTermination(snapshot.state, stopState);
    }
    if (stopState == State.TIMED_OUT) {
      applyCancelAndDiscardPolicy();
    }
    if (fromTimer) {
      // Keep EventListener.strandComplete() and downstream shield cascades off the shared
      // Strands-Deadline-Timer thread ([CORE-EXEC-1]).
      try {
        VirtualThreadFactory.newFrameworkVirtualThread(
                () -> runDeferredTimeoutFinalization(cancelling, /* waitIfClaimed= */ false))
            .start();
      } catch (Throwable ignored) {
        // Waiter will finalize synchronously in finishDeferredTimeoutOnWaiter().
      }
      return EarlyTerminationResult.WON_INITIATION;
    }
    this.targetRef = null;
    detachTargetListenerOnly();
    publishTerminal(cancelling, stopState, Result.ofFailure(requireNonNull(stopCause)));
    return EarlyTerminationResult.WON_INITIATION;
  }

  private EarlyTerminationResult classifyLostEarlyTermination(
      State observedState, State stopState) {
    if (observedState == State.CANCELLING) {
      if (stopState == State.TIMED_OUT) {
        applyCancelAndDiscardPolicy();
      }
      return EarlyTerminationResult.ALREADY_CANCELLING;
    }
    return EarlyTerminationResult.ALREADY_FINISHING_OR_TERMINAL;
  }

  @Override
  void finishDeferredTimeoutOnWaiter(boolean waitIfClaimed) {
    Snapshot<T> cur = snapshot;
    if (cur.state == State.CANCELLING) {
      runDeferredTimeoutFinalization(cur, waitIfClaimed);
    }
  }

  private void runDeferredTimeoutFinalization(Snapshot<T> cancelling, boolean waitIfClaimed) {
    CountDownLatch latch = cancelling.cancelTerminalLatch;
    if (latch == null) {
      return;
    }
    Thread currentThread = Thread.currentThread();
    @SuppressWarnings("nullness") // VarHandle.compareAndSet accepts null expected value.
    boolean claimed = CANCEL_FINALIZE_STATE_HANDLE.compareAndSet(this, null, currentThread);
    if (claimed) {
      try {
        applyCancelAndDiscardPolicy();
        this.targetRef = null;
        detachTargetListenerOnly();
        publishTerminal(
            cancelling,
            State.TIMED_OUT,
            Result.ofFailure(requireNonNull(cancelling.promisedStopCause)));
      } finally {
        CANCEL_FINALIZE_STATE_HANDLE.setVolatile(this, CANCEL_FINALIZE_DONE);
        latch.countDown();
      }
      return;
    }
    if (waitIfClaimed && cancelFinalizeState != currentThread) {
      Uninterruptibles.awaitUninterruptibly(latch);
    }
  }

  @Override
  boolean hasPendingDeliveryObligation() {
    if (noPendingDeliveryObligation) {
      return false;
    }
    for (AbstractStrand<?> target = targetRef; target != null; ) {
      if (target.isOutcomeDelivered()) {
        break;
      }
      if (!target.canReleaseLocally()) {
        return true;
      }
      if (target instanceof ShieldStrand<?> nestedShield) {
        if (nestedShield.noPendingDeliveryObligation) {
          break;
        }
        target = nestedShield.targetRef;
      } else {
        break;
      }
    }
    noPendingDeliveryObligation = true;
    return false;
  }

  @Override
  @Nullable AbstractStrand<?> onOutcomeDelivered() {
    AbstractStrand<?> target = this.targetRef;
    this.targetRef = null;
    return target;
  }

  private void onTargetTerminal(AbstractStrand<? extends T> target) {
    Object active = CASCADE_TRAMPOLINE.get();
    if (active != null) {
      ArrayDeque<Runnable> queue;
      if (active == CASCADE_ACTIVE) {
        queue = new ArrayDeque<>();
        CASCADE_TRAMPOLINE.set(queue);
      } else {
        // Safe: only CASCADE_ACTIVE or ArrayDeque<Runnable> is stored here.
        @SuppressWarnings("unchecked")
        ArrayDeque<Runnable> existing = (ArrayDeque<Runnable>) active;
        queue = existing;
      }
      queue.addLast(() -> completeFromTarget(target));
      return;
    }
    CASCADE_TRAMPOLINE.set(CASCADE_ACTIVE);
    try {
      completeFromTarget(target);
      while (true) {
        Object state = CASCADE_TRAMPOLINE.get();
        if (state instanceof ArrayDeque<?> q) {
          Runnable next = (Runnable) q.pollFirst();
          if (next != null) {
            next.run();
            continue;
          }
        }
        break;
      }
    } finally {
      CASCADE_TRAMPOLINE.remove();
    }
  }

  private void completeFromTarget(AbstractStrand<? extends T> target) {
    if (owningScope.isShuttingDown()) {
      // Owning Scope Part 1 #2 shutdown may iterate a same-scope zero-VT target before this shield;
      // do not mirror the target's completion so Scope.closeOnExit() deterministically drives
      // CANCELLED (for normal-exit Cancel-and-Discard shields) or SCOPE_SHUTDOWN ([CORE-STRAND-5]).
      detachTargetListenerOnly();
      return;
    }
    if (!SNAPSHOT_HANDLE.compareAndSet(this, RUNNING_SNAPSHOT, FINISHING_SNAPSHOT)) {
      return;
    }
    detachTargetListenerOnly();
    Result<T> mirrored = mirrorResult(requireNonNull(target.terminalResult()));
    State finalState = mirrored.isOk() ? State.SUCCEEDED : State.FAILED;
    publishTerminal(FINISHING_SNAPSHOT, finalState, mirrored);
  }

  private void detachTargetListenerOnly() {
    ListenerRegistration reg = (ListenerRegistration) REGISTRATION_HANDLE.getAndSet(this, DETACHED);
    if (reg != null && reg != DETACHED) {
      reg.close();
    }
  }

  private void publishTerminal(
      Snapshot<?> expectedNonTerminal, State finalState, Result<T> outcome) {
    if (events != null) {
      events.onCompleted(finalState, /* guaranteeStartBeforeComplete= */ true);
    }
    Snapshot<T> terminal = new Snapshot<>(finalState, null, null, null, outcome);
    if (!SNAPSHOT_HANDLE.compareAndSet(this, expectedNonTerminal, terminal)) {
      return;
    }
    fireListenersOnTerminal();
    maybeReleaseFromOwningScope();
  }

  // Safe: sealed Result is immutable/covariant and all AbstractStrand terminal results are already
  // unwrapped per [CORE-FAIL-1].
  @SuppressWarnings("unchecked")
  private static <T extends @Nullable Object> Result<T> mirrorResult(Result<? extends T> source) {
    return (Result<T>) source;
  }
}
