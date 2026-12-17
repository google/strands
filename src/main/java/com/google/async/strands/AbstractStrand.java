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
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

import com.google.common.flogger.GoogleLogger;
import com.google.errorprone.annotations.CanIgnoreReturnValue;
import com.google.errorprone.annotations.ThreadSafe;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import org.jspecify.annotations.Nullable;

/**
 * Base {@link Strand} implementation providing shared scope-exit policy transitions, 1-bit outcome
 * delivery tracking, bounded retention, detachable completion listeners, and uniform outcome access
 * waits/observations.
 */
@ThreadSafe
abstract sealed class AbstractStrand<T extends @Nullable Object> implements Strand<T>
    permits AsyncStrand, ImmediateStrand, CallbackStrand {

  private static final GoogleLogger logger = GoogleLogger.forEnclosingClass();

  private static final Object LISTENERS_FIRED = new Object();

  private static final VarHandle POLICY_HANDLE;
  private static final VarHandle DELIVERED_HANDLE;
  private static final VarHandle LISTENER_STATE_HANDLE;

  static {
    try {
      MethodHandles.Lookup lookup = MethodHandles.lookup();
      POLICY_HANDLE =
          lookup.findVarHandle(AbstractStrand.class, "scopeExitPolicy", ScopeExitPolicy.class);
      DELIVERED_HANDLE =
          lookup.findVarHandle(AbstractStrand.class, "outcomeDelivered", boolean.class);
      LISTENER_STATE_HANDLE =
          lookup.findVarHandle(AbstractStrand.class, "listenerState", Object.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  /** Handle to an attached completion listener supporting O(1) idempotent detachment. */
  interface ListenerRegistration extends AutoCloseable {
    @Override
    void close();
  }

  @ThreadSafe
  private static final class ListenerList {
    private static final VarHandle GATE_LOCKED_HANDLE;

    static {
      try {
        GATE_LOCKED_HANDLE =
            MethodHandles.lookup().findVarHandle(ListenerList.class, "gateLocked", boolean.class);
      } catch (ReflectiveOperationException e) {
        throw new ExceptionInInitializerError(e);
      }
    }

    // Non-unmounting VarHandle spin-gate (matching Scope, ScopeThreadFlock, SequentialExecutor) so
    // external/foreign-tree completion or listener registration never triggers JEP 491 monitor
    // unmounting inside non-blocking Strands APIs ([CORE-EXEC-2]). Held strictly for O(1) pointer
    // updates; zero callbacks or blocking inside the gate.
    @SuppressWarnings("ThreadSafe") // Non-unmounting VarHandle spin-gate.
    private volatile boolean gateLocked;

    @SuppressWarnings("ThreadSafe") // Guarded by gateLocked.
    boolean fired;

    @SuppressWarnings("ThreadSafe") // Guarded by gateLocked.
    @Nullable ListenerNode head;

    @SuppressWarnings("ThreadSafe") // Guarded by gateLocked.
    @Nullable ListenerNode tail;

    void acquireGate() {
      while (!GATE_LOCKED_HANDLE.compareAndSet(this, false, true)) {
        while ((boolean) GATE_LOCKED_HANDLE.getOpaque(this)) {
          Thread.onSpinWait();
        }
      }
    }

    void releaseGate() {
      GATE_LOCKED_HANDLE.setRelease(this, false);
    }
  }

  @ThreadSafe
  static final class ListenerNode implements ListenerRegistration {
    @ThreadSafe
        .Suppress // Cleared once detached or fired so retained handles never pin ListenerList.
    private volatile @Nullable ListenerList owner;

    @ThreadSafe
        .Suppress // Guarded by owner.gateLocked until owner.fired == true; cleared on unlink/fire.
    @Nullable ThreadSafeRunnable callback;

    @SuppressWarnings("ThreadSafe") // Guarded by owner.gateLocked until owner.fired == true.
    @Nullable ListenerNode prev;

    @SuppressWarnings("ThreadSafe") // Guarded by owner.gateLocked until owner.fired == true.
    @Nullable ListenerNode next;

    private ListenerNode(ListenerList owner, ThreadSafeRunnable callback) {
      this.owner = owner;
      this.callback = callback;
    }

    boolean hasOwnerForTesting() {
      return owner != null;
    }

    @Override
    public void close() {
      ListenerList list = this.owner;
      if (list == null) {
        return;
      }
      list.acquireGate();
      try {
        if (this.owner == null) {
          return;
        }
        this.owner = null;
        if (!list.fired) {
          if (prev != null) {
            prev.next = next;
          } else {
            list.head = next;
          }
          if (next != null) {
            next.prev = prev;
          } else {
            list.tail = prev;
          }
          prev = null;
          next = null;
          callback = null;
        }
      } finally {
        list.releaseGate();
      }
    }
  }

  final Scope owningScope;
  private final boolean uniformlyUndelivered;

  @SuppressWarnings("ThreadSafe") // VarHandle guarded.
  private volatile ScopeExitPolicy scopeExitPolicy;

  @SuppressWarnings("ThreadSafe") // VarHandle guarded.
  private volatile boolean outcomeDelivered;

  @SuppressWarnings("ThreadSafe") // VarHandle guarded: null | ListenerList | LISTENERS_FIRED.
  private volatile @Nullable Object listenerState;

  AbstractStrand(
      Scope owningScope,
      ScopeExitPolicy initialPolicy,
      boolean uniformlyUndelivered,
      boolean initiallyTerminal) {
    this.owningScope = requireNonNull(owningScope);
    this.scopeExitPolicy = requireNonNull(initialPolicy);
    this.uniformlyUndelivered = uniformlyUndelivered;
    this.listenerState = initiallyTerminal ? LISTENERS_FIRED : null;
  }

  /** Returns the owning {@link Scope} of this strand. */
  final Scope scope() {
    return owningScope;
  }

  /** Returns the terminal {@link Result}, or {@code null} if this strand is non-terminal. */
  abstract @Nullable Result<T> terminalResult();

  /** Outcome of attempting {@code [CORE-STRAND-1]} early-termination initiation. */
  enum EarlyTerminationResult {
    /** This call won initiation on a non-terminal active strand. */
    WON_INITIATION,
    /** Another trigger already transitioned this strand into {@link State#CANCELLING}. */
    ALREADY_CANCELLING,
    /**
     * Natural pre-terminal finalization was already claimed, but the strand is still non-terminal.
     */
    ALREADY_FINISHING,
    /** This strand is already visibly terminal ({@link #terminalResult()} is non-null). */
    ALREADY_TERMINAL
  }

  /**
   * Attempts {@code [CORE-STRAND-1]} Early-Termination Initiation into {@code stopState} with
   * {@code stopCause}.
   */
  abstract EarlyTerminationResult initiateEarlyTermination(State stopState, Throwable stopCause);

  /**
   * Returns whether this strand has already entered an early-termination trigger ({@link
   * State#CANCELLED} or {@link State#TIMED_OUT}) that implies {@code Cancel and Discard}, closing
   * any window between atomic state transition and policy update.
   */
  boolean hasImplicitCancelAndDiscard() {
    return false;
  }

  /**
   * Initiates {@link State#TIMED_OUT} from the shared off-permit deadline timer thread. Subclasses
   * with external cancellation hooks override this to keep external {@code Future.cancel(true)} or
   * downstream cancellations off the shared timer thread.
   */
  EarlyTerminationResult initiateTimeoutFromTimer() {
    return initiateEarlyTermination(State.TIMED_OUT, new TimeoutException());
  }

  /**
   * Completes any deferred off-timer-thread cancellation forwarding on the waiter thread before
   * {@link #observeResultCancellingAfter(Duration)} returns {@link Optional#empty()}. {@code
   * waitIfClaimed} controls whether to wait if another thread has already claimed the cancellation
   * hook; zero-duration calls pass {@code false} so they remain strictly non-suspending ({@code
   * [CORE-STRAND-6]} / {@code [CORE-EXEC-2]}).
   */
  void finishDeferredTimeoutOnWaiter(boolean waitIfClaimed) {}

  final EarlyTerminationResult initiateTimeout() {
    return initiateEarlyTermination(State.TIMED_OUT, new TimeoutException());
  }

  final EarlyTerminationResult initiateScopeShutdown() {
    return initiateEarlyTermination(State.SCOPE_SHUTDOWN, new ScopeShutdownException());
  }

  @Override
  public final void cancel() {
    applyCancelAndDiscardPolicy();
    State st = state();
    if (st.isTerminal()) {
      return;
    }
    if (st == State.CANCELLING) {
      finishDeferredTimeoutOnWaiter(/* waitIfClaimed= */ false);
      return;
    }
    if (initiateEarlyTermination(State.CANCELLED, new CancellationException())
        == EarlyTerminationResult.ALREADY_CANCELLING) {
      finishDeferredTimeoutOnWaiter(/* waitIfClaimed= */ false);
    }
  }

  @Override
  @CanIgnoreReturnValue
  public final Strand<T> onScopeExitAwaitAndReport() {
    checkState(
        Scope.current() == owningScope,
        "Explicit Scope-Exit Policy assignment requires the exact Owning Scope.");
    owningScope.assignAwaitAndReport(this);
    maybeReleaseFromOwningScope();
    return this;
  }

  /**
   * Advances this strand's policy from {@code Unassigned} to {@code Await and Report} while holding
   * {@link #owningScope}'s spin-gate, returning {@code true} if this call won the transition and
   * must register the strand in the scope's {@code Await and Report} set before releasing the gate.
   */
  final boolean advancePolicyToAwaitAndReportLocked() {
    if (hasImplicitCancelAndDiscard()) {
      throw new IllegalStateException("Cannot assign Await and Report after Cancel and Discard.");
    }
    ScopeExitPolicy prev =
        (ScopeExitPolicy)
            POLICY_HANDLE.compareAndExchange(
                this, ScopeExitPolicy.UNASSIGNED, ScopeExitPolicy.AWAIT_AND_REPORT);
    if (prev == ScopeExitPolicy.UNASSIGNED) {
      return true;
    }
    if (prev == ScopeExitPolicy.AWAIT_AND_REPORT) {
      return false;
    }
    throw new IllegalStateException("Cannot assign Await and Report after Cancel and Discard.");
  }

  @Override
  @CanIgnoreReturnValue
  public final Strand<T> onScopeExitCancelAndDiscard() {
    checkState(
        Scope.current() == owningScope,
        "Explicit Scope-Exit Policy assignment requires the exact Owning Scope.");
    owningScope.assignCancelAndDiscard(this);
    maybeReleaseFromOwningScope();
    return this;
  }

  /**
   * Advances this strand's policy to {@code Cancel and Discard} while holding {@link
   * #owningScope}'s spin-gate, returning the previous policy.
   */
  final ScopeExitPolicy advancePolicyToCancelAndDiscardLocked() {
    return (ScopeExitPolicy) POLICY_HANDLE.getAndSet(this, ScopeExitPolicy.CANCEL_AND_DISCARD);
  }

  final ScopeExitPolicy scopeExitPolicy() {
    return scopeExitPolicy;
  }

  final boolean isOutcomeDelivered() {
    return outcomeDelivered;
  }

  /** Unconditionally advances policy to {@code Cancel and Discard} (monotonic top of lattice). */
  final void applyCancelAndDiscardPolicy() {
    ScopeExitPolicy prev =
        (ScopeExitPolicy) POLICY_HANDLE.getAndSet(this, ScopeExitPolicy.CANCEL_AND_DISCARD);
    boolean wasAwaitAndReport = prev == ScopeExitPolicy.AWAIT_AND_REPORT;
    boolean release = canReleaseFromOwningScope();
    if (wasAwaitAndReport || release) {
      owningScope.onStrandPrunedOrReleased(this, wasAwaitAndReport, release);
    }
  }

  /**
   * Marks an unstarted strand rolled back on synchronous launch failure so neither {@code
   * awaitAndReportAll()} nor {@code closeOnExit()} Part 2 treats it as an undelivered/failing
   * strand (even when {@code uniformlyUndelivered} is {@code true}).
   */
  final void markAbortedBeforeStart() {
    DELIVERED_HANDLE.setVolatile(this, true);
    ScopeExitPolicy prev =
        (ScopeExitPolicy) POLICY_HANDLE.getAndSet(this, ScopeExitPolicy.CANCEL_AND_DISCARD);
    owningScope.onStrandPrunedOrReleased(
        this, prev == ScopeExitPolicy.AWAIT_AND_REPORT, /* unregisterOwned= */ true);
  }

  /** Marks this strand's outcome delivered (unless configured uniformly undelivered). */
  final void markOutcomeDelivered() {
    if (uniformlyUndelivered) {
      return;
    }
    if (DELIVERED_HANDLE.compareAndSet(this, false, true)) {
      onOutcomeDelivered();
      boolean wasAwaitAndReport = scopeExitPolicy == ScopeExitPolicy.AWAIT_AND_REPORT;
      boolean release = canReleaseFromOwningScope();
      if (wasAwaitAndReport || release) {
        owningScope.onStrandPrunedOrReleased(this, wasAwaitAndReport, release);
      }
    }
  }

  /** Hook invoked at most once when this strand's outcome transitions to Delivered. */
  void onOutcomeDelivered() {}

  /**
   * Returns whether delivering this strand's outcome still carries a deferred delivery obligation
   * (for example, an undelivered cancellation-shield target that still has a Scope-exit
   * obligation). Must be monotonic ({@code true -> false} only).
   */
  boolean hasPendingDeliveryObligation() {
    return false;
  }

  /**
   * Returns whether this terminal stopped strand carries any suppressed unwinding/cancellation
   * cleanup failures (precomputed lock-free before terminal publication so {@link
   * #canReleaseFromOwningScope()} never calls {@code synchronized} {@link
   * Throwable#getSuppressed()} on non-blocking virtual-thread paths).
   */
  boolean hasStopCleanupFailures() {
    return false;
  }

  static boolean computeStopCleanupFailures(State state, @Nullable Result<?> outcome) {
    return (state == State.CANCELLED || state == State.TIMED_OUT || state == State.SCOPE_SHUTDOWN)
        && outcome != null
        && outcome.isFailed()
        && outcome.failure().getSuppressed().length > 0;
  }

  /**
   * Returns whether this strand is terminal and permanently free of any remaining Scope-exit
   * obligation (monotonic: {@code false -> true} only), so its owning Scope may release its strong
   * tracking reference before Scope close ({@code [CORE-SCOPE-2]}).
   */
  final boolean canReleaseFromOwningScope() {
    State st = state();
    if (!st.isTerminal()) {
      return false;
    }
    if (outcomeDelivered) {
      return true;
    }
    ScopeExitPolicy policy = scopeExitPolicy;
    if (policy == ScopeExitPolicy.AWAIT_AND_REPORT && st == State.SUCCEEDED) {
      return !hasPendingDeliveryObligation();
    }
    if (policy == ScopeExitPolicy.CANCEL_AND_DISCARD) {
      if (st == State.SUCCEEDED || st == State.FAILED) {
        return true;
      }
      return !hasStopCleanupFailures();
    }
    return false;
  }

  /**
   * Releases this strand's strong reference from its owning scope when {@link
   * #canReleaseFromOwningScope()} holds.
   */
  final void maybeReleaseFromOwningScope() {
    if (canReleaseFromOwningScope()) {
      owningScope.unregisterOwnedStrand(this);
    }
  }

  /**
   * Appends all reportable failures of this terminal strand to {@code out} under the snapshotted
   * {@code policy}.
   */
  final void collectReportableFailures(ScopeExitPolicy policy, List<Throwable> out) {
    Result<T> res = terminalResult();
    if (res == null || res.isOk()) {
      return;
    }
    State st = state();
    if (st == State.FAILED) {
      if (policy != ScopeExitPolicy.CANCEL_AND_DISCARD) {
        out.add(res.failure());
      }
    } else if (st == State.CANCELLED || st == State.TIMED_OUT || st == State.SCOPE_SHUTDOWN) {
      for (Throwable sup : res.failure().getSuppressed()) {
        out.add(sup);
      }
    }
  }

  // =========================================================================
  // Detachable Completion Listener Registry
  // =========================================================================

  /**
   * Registers a completion listener to run once this strand becomes terminal.
   *
   * @return a detachable {@link ListenerRegistration}, or {@code null} if this strand is already
   *     terminal (in which case {@link #terminalResult()} is guaranteed non-null)
   */
  final @Nullable ListenerRegistration registerListener(ThreadSafeRunnable callback) {
    requireNonNull(callback);
    ListenerList list;
    while (true) {
      Object state = listenerState;
      if (state == LISTENERS_FIRED) {
        return null;
      }
      if (state == null) {
        ListenerList created = new ListenerList();
        @SuppressWarnings("nullness") // VarHandle.compareAndSet accepts null expected value.
        boolean installed = LISTENER_STATE_HANDLE.compareAndSet(this, null, created);
        if (installed) {
          list = created;
          break;
        }
      } else {
        list = (ListenerList) state;
        break;
      }
    }
    list.acquireGate();
    try {
      if (list.fired) {
        return null;
      }
      ListenerNode node = new ListenerNode(list, callback);
      if (list.tail == null) {
        list.head = node;
        list.tail = node;
      } else {
        list.tail.next = node;
        node.prev = list.tail;
        list.tail = node;
      }
      return node;
    } finally {
      list.releaseGate();
    }
  }

  /** Fires all attached non-detached completion listeners after committing terminal state. */
  final void fireListenersOnTerminal() {
    Object prev = LISTENER_STATE_HANDLE.getAndSet(this, LISTENERS_FIRED);
    if (!(prev instanceof ListenerList list)) {
      return;
    }
    ListenerNode head;
    list.acquireGate();
    try {
      list.fired = true;
      head = list.head;
      list.head = null;
      list.tail = null;
    } finally {
      list.releaseGate();
    }
    for (ListenerNode node = head; node != null; ) {
      ListenerNode next = node.next;
      node.prev = null;
      node.next = null;
      ThreadSafeRunnable cb = node.callback;
      node.callback = null;
      boolean attached = node.owner != null;
      node.owner = null;
      if (attached && cb != null) {
        Exceptions.runIsolated(cb, AbstractStrand::logListenerFailure);
      }
      node = next;
    }
  }

  private static void logListenerFailure(Throwable failure) {
    logger.atWarning().atMostEvery(1, MINUTES).withCause(failure).log(
        "Caught an exception while running a strand completion listener.");
  }

  // =========================================================================
  // Uniform Outcome Access (Await & Observe)
  // =========================================================================

  @Override
  public final T await() throws InterruptedException {
    return awaitResult().get();
  }

  @Override
  public final Result<T> awaitResult() throws InterruptedException {
    checkState(
        Scope.current().isDescendantOf(owningScope),
        "Strand cannot be awaited from outside its scope.");
    Result<T> done = terminalResult();
    if (done != null) {
      markOutcomeDelivered();
      return done;
    }
    return requireNonNull(parkUntilTerminal(/* timeoutNanos= */ -1L));
  }

  @Override
  public final T awaitCancellingAfter(Duration timeout) throws InterruptedException {
    return awaitResultCancellingAfter(timeout).get();
  }

  @Override
  public final Result<T> awaitResultCancellingAfter(Duration timeout) throws InterruptedException {
    Optional<Result<T>> observed = observeResultCancellingAfter(timeout);
    if (observed.isPresent()) {
      return observed.get();
    }
    return awaitResult();
  }

  @Override
  public final Optional<Result<T>> observeResultNow() {
    checkState(
        Scope.current().isDescendantOf(owningScope),
        "Strand cannot be observed from outside its scope.");
    Result<T> done = terminalResult();
    if (done == null) {
      return Optional.empty();
    }
    markOutcomeDelivered();
    return Optional.of(done);
  }

  @Override
  public final Optional<Result<T>> observeResultFor(Duration timeout) throws InterruptedException {
    requireNonNull(timeout, "timeout");
    checkArgument(!timeout.isNegative(), "timeout must be non-negative: %s", timeout);
    checkState(
        Scope.current().isDescendantOf(owningScope),
        "Strand cannot be observed from outside its scope.");
    Result<T> done = terminalResult();
    if (done != null) {
      markOutcomeDelivered();
      return Optional.of(done);
    }
    if (timeout.isZero()) {
      return Optional.empty();
    }
    return Optional.ofNullable(parkUntilTerminal(NANOSECONDS.convert(timeout)));
  }

  private @Nullable Result<T> parkUntilTerminal(long timeoutNanos) throws InterruptedException {
    if (Thread.interrupted()) {
      throw new InterruptedException();
    }
    Thread waiter = Thread.currentThread();
    ListenerRegistration reg = registerListener(() -> LockSupport.unpark(waiter));
    if (reg == null) {
      Result<T> raced = requireNonNull(terminalResult());
      markOutcomeDelivered();
      return raced;
    }
    long deadlineNanos = timeoutNanos > 0L ? System.nanoTime() + timeoutNanos : 0L;
    try {
      while (true) {
        Result<T> cur = terminalResult();
        if (cur != null) {
          markOutcomeDelivered();
          return cur;
        }
        if (Thread.interrupted()) {
          // Clear interrupt bit per standard Java convention; detach cleanly without mutating.
          throw new InterruptedException();
        }
        if (timeoutNanos > 0L) {
          long remaining = deadlineNanos - System.nanoTime();
          if (remaining <= 0L) {
            return null;
          }
          LockSupport.parkNanos(this, remaining);
        } else {
          LockSupport.park(this);
        }
      }
    } finally {
      reg.close();
    }
  }

  @Override
  public final Optional<Result<T>> observeResultCancellingAfter(Duration timeout)
      throws InterruptedException {
    requireNonNull(timeout, "timeout");
    checkArgument(!timeout.isNegative(), "timeout must be non-negative: %s", timeout);
    checkState(
        Scope.current().isDescendantOf(owningScope),
        "Strand cannot be observed from outside its scope.");
    Result<T> done = terminalResult();
    if (done != null) {
      markOutcomeDelivered();
      return Optional.of(done);
    }
    if (Thread.interrupted()) {
      throw new InterruptedException();
    }
    if (timeout.isZero()) {
      return switch (initiateTimeout()) {
        case WON_INITIATION, ALREADY_FINISHING -> Optional.empty();
        case ALREADY_CANCELLING -> {
          finishDeferredTimeoutOnWaiter(/* waitIfClaimed= */ false);
          yield Optional.<Result<T>>empty();
        }
        case ALREADY_TERMINAL -> deliverTerminalResult();
      };
    }

    final int waiting = 0;
    final int completed = 1;
    final int expiring = 2;
    final int expired = 3;
    final int interrupted = 4;
    AtomicInteger claim = new AtomicInteger(waiting);
    @Nullable EarlyTerminationResult[] timerResult = new @Nullable EarlyTerminationResult[1];
    @Nullable Throwable[] timerFailure = new @Nullable Throwable[1];
    Thread waiter = Thread.currentThread();

    ListenerRegistration reg =
        registerListener(() -> {
          if (claim.compareAndSet(waiting, completed)) {
            LockSupport.unpark(waiter);
          }
        });
    if (reg == null) {
      return deliverTerminalResult();
    }

    long delayNanos = NANOSECONDS.convert(timeout);
    @Nullable ScheduledFuture<?> timer = null;
    boolean interruptedDuringExpiring = false;
    try {
      timer =
          DeadlineTimers.schedule(
              () -> {
                if (claim.compareAndSet(waiting, expiring)) {
                  try {
                    timerResult[0] = initiateTimeoutFromTimer();
                  } catch (Throwable t) {
                    timerFailure[0] = t;
                  } finally {
                    claim.set(expired);
                    LockSupport.unpark(waiter);
                  }
                }
              },
              delayNanos);
      int st;
      while ((st = claim.get()) == waiting || st == expiring) {
        if (st == waiting && Thread.currentThread().isInterrupted()) {
          if (claim.compareAndSet(waiting, interrupted)) {
            break;
          }
          continue;
        }
        if (st == expiring && Thread.interrupted()) {
          // Waiter was interrupted after timer already entered expiring; clear the interrupt bit
          // strictly around park(this) so the virtual thread unmounts cleanly and yields the
          // Single-Execution Permit rather than spinning, then restore in finally.
          interruptedDuringExpiring = true;
          continue;
        }
        LockSupport.park(this);
      }
    } finally {
      if (interruptedDuringExpiring) {
        Thread.currentThread().interrupt();
      }
      reg.close();
      if (timer != null) {
        var _ = timer.cancel(false);
      }
    }

    int outcome = claim.get();
    if (outcome == completed) {
      return deliverTerminalResult();
    }
    if (outcome == expired) {
      if (timerFailure[0] != null) {
        throw Exceptions.sneakyThrow(timerFailure[0]);
      }
      return switch (requireNonNull(timerResult[0])) {
        case WON_INITIATION, ALREADY_CANCELLING -> {
          finishDeferredTimeoutOnWaiter(/* waitIfClaimed= */ true);
          yield Optional.<Result<T>>empty();
        }
        case ALREADY_FINISHING -> Optional.empty();
        case ALREADY_TERMINAL -> deliverTerminalResult();
      };
    }
    // outcome == interrupted: clear interrupt status per standard Java convention; detached cleanly
    // without mutating.
    var _ = Thread.interrupted();
    throw new InterruptedException();
  }

  private Optional<Result<T>> deliverTerminalResult() {
    Result<T> finished = requireNonNull(terminalResult());
    markOutcomeDelivered();
    return Optional.of(finished);
  }

  /**
   * Uninterruptibly waits until this strand reaches a {@link State#isTerminal() terminal} state,
   * preserving and restoring the calling thread's interrupted status.
   *
   * <p>Used by {@link Scope#closeOnExit} Part 1.3 to drain in-flight zero-VT strands (e.g.,
   * callback-driven compositions or bridged {@code ListenableFuture}s in {@code finishing} or
   * deferred {@code CANCELLING}) that are not tracked by {@link ScopeThreadFlock}.
   */
  final void awaitTerminalUninterruptibly() {
    if (terminalResult() != null) {
      return;
    }
    if (state() == State.CANCELLING) {
      finishDeferredTimeoutOnWaiter(/* waitIfClaimed= */ true);
      if (terminalResult() != null) {
        return;
      }
    }
    Thread waiter = Thread.currentThread();
    ListenerRegistration reg = registerListener(() -> LockSupport.unpark(waiter));
    if (reg == null) {
      return;
    }
    boolean interrupted = false;
    try {
      while (terminalResult() == null) {
        if (state() == State.CANCELLING) {
          finishDeferredTimeoutOnWaiter(/* waitIfClaimed= */ true);
          if (terminalResult() != null) {
            break;
          }
        }
        if (Thread.interrupted()) {
          interrupted = true;
          continue;
        }
        LockSupport.park(this);
      }
    } finally {
      reg.close();
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
