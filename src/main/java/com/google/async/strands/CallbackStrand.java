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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

import com.google.common.util.concurrent.Uninterruptibles;
import com.google.errorprone.annotations.ThreadSafe;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;
import org.jspecify.annotations.Nullable;

/**
 * Shared base {@link Strand} for zero-queue, callback-driven strands (bridged futures, shields, and
 * compositions) that start directly in {@link State#RUNNING} without a managed-execution virtual
 * thread or logical context capture.
 *
 * <p>Centralizes the linearizable {@code RUNNING -> {FINISHING | CANCELLING} -> TERMINAL} snapshot
 * state machine, atomic {@code implicitCancelAndDiscard} opt-out stamping (enforced by {@link
 * #publishTerminal} before committing {@code Terminal} per {@code [CORE-STRAND-6]} / {@code
 * [CORE-SCOPE-3]}), off-timer-thread deferred timeout forwarding with single-execution once-gate
 * and re-entrancy self-deadlock avoidance, and causal {@link StrandEventTracker} publication.
 */
@ThreadSafe
abstract non-sealed class CallbackStrand<T extends @Nullable Object> extends AbstractStrand<T> {

  /**
   * Combined latch and detachable deferred-timeout task so a queued framework virtual thread in
   * {@code ForkJoinPool.commonPool()} never pins a dead {@link CallbackStrand} (or its {@link
   * Scope}) once a waking waiter wins forwarding.
   */
  @ThreadSafe
  static final class DeferredTimeout extends CountDownLatch implements Runnable {
    @SuppressWarnings("ThreadSafe") // Cleared to null as soon as forwarding is claimed in
    // runDeferredTimeoutFinalization().
    private volatile @Nullable CallbackStrand<?> owner;

    DeferredTimeout(CallbackStrand<?> owner) {
      super(1);
      this.owner = owner;
    }

    void detach() {
      this.owner = null;
    }

    // Visible for testing.
    @Nullable CallbackStrand<?> owner() {
      return owner;
    }

    @Override
    public void run() {
      CallbackStrand<?> strand = this.owner;
      if (strand != null) {
        strand.runDeferredTimeoutFinalization(this, /* waitIfClaimed= */ false);
      }
    }
  }

  // Class (not record) so static non-terminal sentinels carry distinct object identities.
  private static final class Snapshot<V extends @Nullable Object> {
    final State state;
    final @Nullable DeferredTimeout deferredTimeout;
    final boolean implicitCancelAndDiscard;
    final @Nullable Result<V> result;
    final boolean hasStopCleanupFailures;

    Snapshot(
        State state,
        @Nullable DeferredTimeout deferredTimeout,
        boolean implicitCancelAndDiscard,
        @Nullable Result<V> result) {
      this.state = state;
      this.deferredTimeout = deferredTimeout;
      this.implicitCancelAndDiscard = implicitCancelAndDiscard;
      this.result = result;
      this.hasStopCleanupFailures = computeStopCleanupFailures(state, result);
    }

    Snapshot<V> withImplicitCancelAndDiscard() {
      if (this == FINISHING_SNAPSHOT) {
        return castSentinel(FINISHING_TIMED_OUT_SNAPSHOT);
      }
      if (this == CANCELLING_SNAPSHOT) {
        return castSentinel(CANCELLING_OPTED_OUT_SNAPSHOT);
      }
      return this;
    }
  }

  private static final Snapshot<@Nullable Object> RUNNING_SNAPSHOT =
      new Snapshot<>(State.RUNNING, null, false, null);
  private static final Snapshot<@Nullable Object> FINISHING_SNAPSHOT =
      new Snapshot<>(State.RUNNING, null, false, null);
  private static final Snapshot<@Nullable Object> FINISHING_TIMED_OUT_SNAPSHOT =
      new Snapshot<>(State.RUNNING, null, true, null);
  // Used for non-opted-out SCOPE_SHUTDOWN initiation; stamped to CANCELLING_OPTED_OUT_SNAPSHOT if
  // a racing TIMED_OUT arrives before terminal publication.
  private static final Snapshot<@Nullable Object> CANCELLING_SNAPSHOT =
      new Snapshot<>(State.CANCELLING, null, false, null);
  // Used for non-timer CANCELLED/TIMED_OUT initiation and stamped SCOPE_SHUTDOWN.
  private static final Snapshot<@Nullable Object> CANCELLING_OPTED_OUT_SNAPSHOT =
      new Snapshot<>(State.CANCELLING, null, true, null);
  private static final Object CANCEL_FORWARD_DONE = new Object();

  private static final VarHandle SNAPSHOT_HANDLE;
  private static final VarHandle CANCEL_FORWARD_STATE_HANDLE;

  static {
    try {
      MethodHandles.Lookup lookup = MethodHandles.lookup();
      SNAPSHOT_HANDLE = lookup.findVarHandle(CallbackStrand.class, "snapshot", Snapshot.class);
      CANCEL_FORWARD_STATE_HANDLE =
          lookup.findVarHandle(CallbackStrand.class, "cancelForwardState", Object.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  // VarHandle-guarded lifecycle snapshot.
  @SuppressWarnings("ThreadSafe") private volatile Snapshot<T> snapshot;

  // VarHandle-guarded deferred timer forwarding state: null -> forwarding Thread -> DONE.
  @SuppressWarnings("ThreadSafe") private volatile @Nullable Object cancelForwardState;

  // Cleared after onCompleted() / deferred flush in completeStartupEvents() / abortUnstarted()
  // so retained terminal strands never pin ExecutionContext or creatorThread ([CORE-SCOPE-2]).
  @SuppressWarnings("ThreadSafe") private volatile @Nullable StrandEventTracker events;

  CallbackStrand(Scope owningScope) {
    super(
        owningScope,
        ScopeExitPolicy.UNASSIGNED,
        /* uniformlyUndelivered= */ false,
        /* initiallyTerminal= */ false);
    this.snapshot = castSentinel(RUNNING_SNAPSHOT);
    ExecutionContext ctx = owningScope.contextOrNull();
    this.events = ctx != null ? StrandEventTracker.createIfEnabled(ctx) : null;
  }

  /**
   * Initially-terminal constructor for callback strands whose target was already terminal at
   * construction time (caller handles Scope registration and untimed lifecycle events).
   */
  CallbackStrand(Scope owningScope, State finalState, Result<T> terminalResult) {
    super(
        owningScope,
        ScopeExitPolicy.UNASSIGNED,
        /* uniformlyUndelivered= */ false,
        /* initiallyTerminal= */ true);
    requireNonNull(finalState, "finalState");
    checkArgument(finalState.isTerminal(), "finalState must be terminal: %s", finalState);
    requireNonNull(terminalResult, "terminalResult");
    checkArgument(
        (finalState == State.SUCCEEDED) == terminalResult.isOk(),
        "finalState %s is incompatible with terminalResult %s",
        finalState,
        terminalResult);
    this.snapshot = new Snapshot<>(finalState, null, false, terminalResult);
    this.events = null;
  }

  @Override
  public final State state() {
    return snapshot.state;
  }

  @Override
  final @Nullable Result<T> terminalResult() {
    return snapshot.result;
  }

  @Override
  final boolean hasStopCleanupFailures() {
    return snapshot.hasStopCleanupFailures;
  }

  @Override
  final boolean hasImplicitCancelAndDiscard() {
    return snapshot.implicitCancelAndDiscard;
  }

  @Override
  final EarlyTerminationResult initiateTimeoutFromTimer() {
    return initiateEarlyTermination(State.TIMED_OUT, /* stopCause= */ null, /* fromTimer= */ true);
  }

  @Override
  final EarlyTerminationResult initiateEarlyTermination(State stopState, Throwable stopCause) {
    return initiateEarlyTermination(stopState, stopCause, /* fromTimer= */ false);
  }

  private EarlyTerminationResult initiateEarlyTermination(
      State stopState, @Nullable Throwable stopCause, boolean fromTimer) {
    while (true) {
      Snapshot<T> cur = snapshot;
      if (cur != RUNNING_SNAPSHOT) {
        if (!cur.state.isTerminal()) {
          if (stopState == State.TIMED_OUT) {
            if (!cur.implicitCancelAndDiscard) {
              if (!SNAPSHOT_HANDLE.compareAndSet(this, cur, cur.withImplicitCancelAndDiscard())) {
                continue;
              }
            }
            applyCancelAndDiscardPolicy();
          }
          return cur.state == State.CANCELLING
              ? EarlyTerminationResult.ALREADY_CANCELLING
              : EarlyTerminationResult.ALREADY_FINISHING;
        }
        return EarlyTerminationResult.ALREADY_TERMINAL;
      }
      DeferredTimeout deferred = fromTimer ? new DeferredTimeout(this) : null;
      Snapshot<T> cancelling =
          fromTimer
              ? new Snapshot<>(
                  State.CANCELLING, deferred, /* implicitCancelAndDiscard= */ true, null)
              : castSentinel(
                  stopState == State.TIMED_OUT || stopState == State.CANCELLED
                      ? CANCELLING_OPTED_OUT_SNAPSHOT
                      : CANCELLING_SNAPSHOT);
      if (!SNAPSHOT_HANDLE.compareAndSet(this, RUNNING_SNAPSHOT, cancelling)) {
        continue;
      }
      if (stopState == State.TIMED_OUT) {
        applyCancelAndDiscardPolicy();
      }
      if (fromTimer) {
        // Keep external cancellation hooks, downstream cascades, and EventListener.strandComplete
        // off the shared Strands-Deadline-Timer thread ([CORE-EXEC-1]).
        try {
          dispatchDeferredTimeout(requireNonNull(deferred));
        } catch (Throwable ignored) {
          // Waiter, cancel(), or Scope.closeOnExit will drive forwarding in
          // finishDeferredTimeoutOnWaiter().
        }
        return EarlyTerminationResult.WON_INITIATION;
      }
      completeEarlyTermination(
          stopState, requireNonNull(stopCause), /* restoreAbsorbedInterrupt= */ true);
      return EarlyTerminationResult.WON_INITIATION;
    }
  }

  @Override
  final void finishDeferredTimeoutOnWaiter(boolean waitIfClaimed) {
    Snapshot<T> cur = snapshot;
    if (cur.state == State.CANCELLING && cur.deferredTimeout != null) {
      runDeferredTimeoutFinalization(cur.deferredTimeout, waitIfClaimed);
    }
  }

  private void runDeferredTimeoutFinalization(DeferredTimeout deferred, boolean waitIfClaimed) {
    Thread currentThread = Thread.currentThread();
    @SuppressWarnings("nullness") // VarHandle.compareAndSet accepts null expected value.
    boolean claimed = CANCEL_FORWARD_STATE_HANDLE.compareAndSet(this, null, currentThread);
    if (claimed) {
      deferred.detach();
      try {
        if (!snapshot.state.isTerminal()) {
          completeEarlyTermination(
              State.TIMED_OUT, new TimeoutException(), /* restoreAbsorbedInterrupt= */ false);
        }
      } finally {
        CANCEL_FORWARD_STATE_HANDLE.setVolatile(this, CANCEL_FORWARD_DONE);
        deferred.countDown();
      }
      return;
    }
    if (waitIfClaimed && cancelForwardState != currentThread) {
      Uninterruptibles.awaitUninterruptibly(deferred);
    }
  }

  /**
   * Dispatches deferred timer early-termination off {@code Strands-Deadline-Timer}; overridable in
   * package-private tests to deterministically exercise dispatch failure or contention.
   */
  void dispatchDeferredTimeout(Runnable task) {
    VirtualThreadFactory.newFrameworkVirtualThread(task).start();
  }

  private void completeEarlyTermination(
      State stopState, Throwable stopCause, boolean restoreAbsorbedInterrupt) {
    boolean preInterrupted = Thread.interrupted();
    boolean hookInterrupted = false;
    try {
      try {
        onEarlyTermination(stopState, stopCause, restoreAbsorbedInterrupt);
      } catch (Throwable t) {
        Exceptions.attachUnwindingFailure(stopCause, t, restoreAbsorbedInterrupt);
      }
      // Scrub any concurrent thread interrupt (or synchronous hook-absorbed interrupt) before
      // publishTerminal() dispatches EventListener.strandComplete or completion listeners
      // ([CORE-FAIL-4] #2), then restore both pre-existing and concurrent interrupts in finally
      // so one-shot parent-Scope-Shutdown / cancellation interrupts are never swallowed while
      // deferred hook-absorbed InterruptedExceptions never spuriously interrupt a waking waiter.
      hookInterrupted = Thread.interrupted();
      publishTerminal(stopState, Result.ofFailure(stopCause));
    } finally {
      if (preInterrupted || hookInterrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * Executes subclass-specific early-termination cleanup and upstream/downstream cancellation
   * forwarding (attaching any unwinding cleanup failures onto {@code stopCause} via {@link
   * Exceptions#attachUnwindingFailure(Throwable, Throwable, boolean)} using {@code
   * restoreAbsorbedInterrupt}) strictly before {@link #publishTerminal} commits {@code stopState}.
   */
  abstract void onEarlyTermination(
      State stopState, Throwable stopCause, boolean restoreAbsorbedInterrupt);

  /**
   * Optional idempotent cleanup hook invoked strictly before a terminal snapshot commits in {@link
   * #publishTerminal} (and before terminal publication in {@link #abortUnstarted}) so released
   * references and detached upstream listeners happen-before waking waiters, completion listeners,
   * and {@link Scope} exit ({@code [CORE-SCOPE-2]}, {@code [CORE-EXEC-3]} #4).
   */
  void beforeTerminalPublish() {}

  /** Returns {@code true} if this strand is still in its initial {@code RUNNING_SNAPSHOT}. */
  final boolean isRunningSnapshot() {
    return snapshot == RUNNING_SNAPSHOT;
  }

  // Visible for testing.
  final boolean hasEventsForTesting() {
    return events != null;
  }

  /**
   * Atomically reserves natural pre-terminal finalization while keeping {@link #state()} visibly
   * {@link State#RUNNING} until {@link #publishTerminal} commits.
   */
  final boolean claimNaturalFinishing() {
    return SNAPSHOT_HANDLE.compareAndSet(this, RUNNING_SNAPSHOT, FINISHING_SNAPSHOT);
  }

  /**
   * Atomically transitions {@code RUNNING_SNAPSHOT -> CANCELLING_OPTED_OUT_SNAPSHOT} for iterative
   * inline {@link State#CANCELLED} propagation (caller must call {@link
   * #applyCancelAndDiscardPolicy()} before invoking and {@link #publishTerminal} after finishing
   * forwarding).
   */
  final boolean tryClaimInlineCancel() {
    if (SNAPSHOT_HANDLE.compareAndSet(this, RUNNING_SNAPSHOT, CANCELLING_OPTED_OUT_SNAPSHOT)) {
      return true;
    }
    finishDeferredTimeoutOnWaiter(/* waitIfClaimed= */ false);
    return false;
  }

  /**
   * Emits causal {@code strandCreate -> strandStart(UNTIMED_NANOS)} events and flushes any
   * synchronous creator-thread completion deferred before startup committed.
   */
  final void completeStartupEvents() {
    StrandEventTracker tracker = this.events;
    if (tracker != null && tracker.onCreatedAndStarted()) {
      this.events = null;
    }
  }

  /**
   * Emits causal {@code strandComplete}, invokes {@link #beforeTerminalPublish()}, atomically
   * commits {@code terminal} while enforcing any racing {@code implicitCancelAndDiscard} opt-out
   * before terminal visibility, fires completion listeners, and releases this strand from its
   * owning scope if eligible.
   *
   * <p>Precondition: the caller must already hold exclusive pre-terminal ownership via {@link
   * #claimNaturalFinishing()} (for {@link State#SUCCEEDED} / {@link State#FAILED}) or {@link
   * #tryClaimInlineCancel()} / {@link #initiateEarlyTermination} (for {@link State#CANCELLED} /
   * {@link State#TIMED_OUT} / {@link State#SCOPE_SHUTDOWN}).
   *
   * <p>For early-termination states ({@link State#CANCELLED}, {@link State#TIMED_OUT}, {@link
   * State#SCOPE_SHUTDOWN}), scrubs any pending interruption on the calling thread before emitting
   * {@code strandComplete} and firing completion listeners ({@code [CORE-FAIL-4]} #2), then
   * restores the calling thread's interrupt status in {@code finally}.
   */
  final void publishTerminal(State finalState, Result<T> outcome) {
    requireNonNull(finalState, "finalState");
    checkArgument(finalState.isTerminal(), "finalState must be terminal: %s", finalState);
    requireNonNull(outcome, "outcome");
    Snapshot<T> initial = snapshot;
    if (initial.state.isTerminal()) {
      return;
    }
    checkState(
        initial != RUNNING_SNAPSHOT,
        "publishTerminal() requires claiming FINISHING or CANCELLING first.");
    boolean scrubInterrupt = isEarlyTermination(finalState);
    checkState(
        scrubInterrupt == (initial.state == State.CANCELLING),
        "Incompatible terminal state %s for snapshot state %s.",
        finalState,
        initial.state);
    boolean savedInterrupt = scrubInterrupt && Thread.interrupted();
    try {
      StrandEventTracker tracker = this.events;
      if (tracker != null
          && tracker.onCompleted(
              finalState,
              scrubInterrupt
                  ? StrandEventTracker.InterruptHandling.SCRUB_AND_RESTORE
                  : StrandEventTracker.InterruptHandling.PRESERVE)) {
        this.events = null;
      }
      if (snapshot.state.isTerminal()) {
        return;
      }
      beforeTerminalPublish();
      Snapshot<T> terminal = new Snapshot<>(finalState, null, false, outcome);
      // Max 2 iterations since implicitCancelAndDiscard transitions monotonically false -> true.
      while (true) {
        Snapshot<T> cur = snapshot;
        if (cur.state.isTerminal()) {
          return;
        }
        if (cur.implicitCancelAndDiscard) {
          applyCancelAndDiscardPolicy();
        }
        if (SNAPSHOT_HANDLE.compareAndSet(this, cur, terminal)) {
          break;
        }
      }
      if (scrubInterrupt && Thread.interrupted()) {
        savedInterrupt = true;
      }
      fireListenersOnTerminal();
      maybeReleaseFromOwningScope();
    } finally {
      if (savedInterrupt) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * Rolls back a synchronous launch failure before Scope registration commits: unregisters from the
   * owning scope, neutralizes or drains any pending deferred timeout, invokes {@link
   * #beforeTerminalPublish()} and commits {@link State#SCOPE_SHUTDOWN} if not already terminal,
   * suppresses lifecycle events (unparking any off-thread completion waiter), and fires listeners.
   */
  final void abortUnstarted() {
    markAbortedBeforeStart();
    Snapshot<T> terminal =
        new Snapshot<>(
            State.SCOPE_SHUTDOWN, null, false, Result.ofFailure(new ScopeShutdownException()));
    boolean wonTerminal = false;
    boolean ranBeforeTerminal = false;
    while (true) {
      Snapshot<T> cur = snapshot;
      if (cur.state.isTerminal()) {
        break;
      }
      if (cur.deferredTimeout != null) {
        @SuppressWarnings("nullness") // VarHandle.compareAndSet accepts null expected value.
        boolean sealed = CANCEL_FORWARD_STATE_HANDLE.compareAndSet(this, null, CANCEL_FORWARD_DONE);
        if (sealed) {
          cur.deferredTimeout.detach();
          cur.deferredTimeout.countDown();
        } else {
          // Another thread already claimed deferred forwarding (and may be parked in
          // awaitInitDone() inside publishTerminal()): suppress/unpark events before awaiting
          // the forwarder so abortUnstarted() cannot deadlock against the creator thread.
          abortEvents();
          Object fwd = cancelForwardState;
          if (fwd != Thread.currentThread() && fwd != CANCEL_FORWARD_DONE) {
            Uninterruptibles.awaitUninterruptibly(cur.deferredTimeout);
            continue;
          }
          if (snapshot.state.isTerminal()) {
            break;
          }
        }
      }
      if (!ranBeforeTerminal) {
        beforeTerminalPublish();
        ranBeforeTerminal = true;
      }
      if (SNAPSHOT_HANDLE.compareAndSet(this, cur, terminal)) {
        wonTerminal = true;
        break;
      }
    }
    abortEvents();
    if (wonTerminal) {
      fireListenersOnTerminal();
    }
  }

  private void abortEvents() {
    StrandEventTracker tracker = this.events;
    if (tracker != null) {
      tracker.abortBeforeCreated();
      this.events = null;
    }
  }

  private static boolean isEarlyTermination(State state) {
    return state == State.CANCELLED || state == State.TIMED_OUT || state == State.SCOPE_SHUTDOWN;
  }

  // Safe: static non-terminal sentinels carry null result and are immutable across type params.
  @SuppressWarnings("unchecked")
  private static <V extends @Nullable Object> Snapshot<V> castSentinel(
      Snapshot<@Nullable Object> sentinel) {
    return (Snapshot<V>) sentinel;
  }
}
