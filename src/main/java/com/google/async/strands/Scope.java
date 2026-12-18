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
import com.google.errorprone.annotations.CanIgnoreReturnValue;
import com.google.errorprone.annotations.ThreadSafe;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.locks.LockSupport;
import org.jspecify.annotations.Nullable;

/**
 * Structured concurrency unit owning child scopes, strands, and managed execution virtual threads.
 *
 * <p>Uses a lazy open/closed {@code flockOrState} field and an inline {@link VarHandle} spin-gate
 * so child-free scopes (including every strand's implicit child scope) allocate zero {@link
 * ScopeThreadFlock} or collection state.
 */
@ThreadSafe
final class Scope {

  private static final GoogleLogger logger = GoogleLogger.forEnclosingClass();

  static final ScopedValue<Scope> CURRENT_SCOPE = ScopedValue.newInstance();

  private static final Object OPEN_NO_FLOCK = new Object();
  // Scope only gates admission (Open vs. Shutting Down / Terminated). External/semantic Shutting
  // Down vs. Terminated visibility is governed by ScopedValue.CURRENT_SCOPE unbinding (child
  // scopes) and StrandsFutureImpl termination (top-level scopes). While a flock exists during
  // Shutting Down, flockOrState continues pointing to the shut-down ScopeThreadFlock so active VTs
  // and cancellation callers can seal/deliver interrupts and unregister without storing flock refs
  // on strands; closeOnExit() overwrites flockOrState = CLOSED immediately after flock.close() so
  // retained ScopeHandles/Strands never pin the flock or its owner Thread.
  private static final Object CLOSED = new Object();

  private static final VarHandle GATE_LOCKED_HANDLE;

  static {
    try {
      GATE_LOCKED_HANDLE =
          MethodHandles.lookup().findVarHandle(Scope.class, "gateLocked", boolean.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private record ShutdownSnapshot(
      @Nullable ScopeThreadFlock flock, @Nullable Set<AbstractStrand<?>> strands) {}

  /**
   * Returns {@code true} if a Strands scope is bound to the current thread (Open or Shutting Down).
   */
  static boolean isBound() {
    return CURRENT_SCOPE.isBound();
  }

  /**
   * Returns the current {@link Scope} (Open or Shutting Down), or throws {@link
   * IllegalStateException}.
   */
  static Scope current() {
    checkState(
        CURRENT_SCOPE.isBound(),
        "No Strands scope available, did you call this from outside Strands.concurrent()?");
    return CURRENT_SCOPE.get();
  }

  /**
   * Returns the current {@link Scope} if it is {@code Open}, or throws {@link
   * IllegalStateException}.
   */
  static Scope currentOpen() {
    Scope current = current();
    checkState(current.isOpen(), "Current Strands scope is shutting down or terminated.");
    return current;
  }

  /**
   * Executes {@code task} synchronously in an explicit inline lexical child {@link Scope} of the
   * current {@code Open} scope.
   */
  // X is rethrown via Exceptions.sneakyThrow inside ScopedValue.Carrier.call.
  @SuppressWarnings("CheckedExceptionNotThrown")
  static <T extends @Nullable Object, X extends Throwable> T runInlineChild(Task<T, X> task)
      throws X {
    requireNonNull(task, "task");
    Scope parent = currentOpen();
    ExecutionContext ctx = parent.context();
    Scope child = new Scope(ctx, parent);
    ctx.fireScopeCreateEvent();
    boolean timed = ctx.shouldTime();
    long openNanos = timed ? System.nanoTime() : 0L;
    ctx.fireScopeOpenEvent(EventListener.UNTIMED_NANOS);

    try {
      @SuppressWarnings("nullness") // ScopedValue.Carrier.call JDK stub lacks @Nullable bound on R.
      T result =
          ScopedValue.where(CURRENT_SCOPE, child)
              .call(() -> {
                T value;
                try {
                  value = task.run();
                } catch (Throwable bodyFailure) {
                  Throwable exitFailure = child.closeOnExit(bodyFailure);
                  throw Exceptions.sneakyThrow(requireNonNull(exitFailure));
                }
                Throwable exitFailure = child.closeOnExit(/* bodyFailure= */ null);
                if (exitFailure != null) {
                  throw Exceptions.sneakyThrow(exitFailure);
                }
                return value;
              });
      return result;
    } finally {
      long runtimeNanos =
          timed ? Math.max(0L, System.nanoTime() - openNanos) : EventListener.UNTIMED_NANOS;
      ctx.fireScopeCloseEvent(runtimeNanos);
    }
  }

  // Cleared to null in closeOnExit() finally so retained Strands/ScopeHandles never pin
  // ExecutionContext or closed ancestor Scopes.
  @SuppressWarnings("ThreadSafe") // Volatile cleared once in closeOnExit() finally after flock.close().
  private volatile @Nullable ExecutionContext context;

  @SuppressWarnings("ThreadSafe") // Volatile cleared once in closeOnExit() finally after flock.close().
  private volatile @Nullable Scope parent;

  // Written on construction; read under gateLocked in getOrCreateOpenFlockLocked() and during
  // Part 1.1 unparking; cleared to null in closeOnExit() finally so exited VTs are never retained.
  @SuppressWarnings("ThreadSafe") // Volatile cleared once after Part 1.1 and Open -> Shutting Down.
  private volatile @Nullable Thread ownerThread;

  // Why an inline VarHandle spin-gate rather than synchronized(this) / ConcurrentHashMap (matching
  // SequentialExecutor and ScopeThreadFlock):
  //
  // 1. On JDK 25+ (JEP 491), contending on a Java monitor—including internal bucket monitors inside
  //    ConcurrentHashMap—unmounts a virtual thread and yields the Execution Tree's Single-Execution
  //    Permit. Because external threads (unscoped strand.cancel(), DeadlineTimers, interop
  //    callbacks) touch Scope concurrently with tree-managed virtual threads, monitor contention
  //    would turn non-blocking APIs (Strands.async/launch, onScopeExitAwaitAndReport) into hidden
  //    Suspension Points violating [CORE-EXEC-2].
  // 2. Keeping admission (isOpen + ownedStrands.add + awaitAndReportSet.add), explicit policy
  //    assignment, and the Open -> Shutting Down transition inside one atomic non-unmounting
  //    critical section eliminates transient-registration rollbacks, policy loser-visibility races,
  //    and the window between awaitAndReportAll() completing and admission closing.
  // 3. Keeping gateLocked directly on Scope avoids allocating a separate lock object per scope.
  //
  // Strict discipline: the gate is held ONLY for O(1) in-memory state/set updates (swapping out
  // ownedStrands on Shutting Down so closeOnExit() iterates outside the gate). Never invoke user
  // code, listeners, Thread.interrupt(), LockSupport.unpark(), or O(N) loops while holding gate.
  @SuppressWarnings("ThreadSafe") // Non-unmounting VarHandle spin-gate.
  private volatile boolean gateLocked;

  @SuppressWarnings("ThreadSafe") // Written under gateLocked on Open -> flock/CLOSED; cleared to CLOSED after
  // flock.close() completes (single-writer post-drain); volatile read.
  private volatile Object flockOrState = OPEN_NO_FLOCK;

  @SuppressWarnings("ThreadSafe") // Lazily allocated under gateLocked; swapped to null on Shutting Down.
  private @Nullable LinkedHashSet<AbstractStrand<?>> ownedStrands;

  @SuppressWarnings("ThreadSafe") // Lazily allocated under gateLocked; cleared on Shutting Down.
  private @Nullable LinkedHashSet<AbstractStrand<?>> awaitAndReportSet;

  @SuppressWarnings("ThreadSafe") // Active strictly during awaitAndReportAll(); cleared in finally.
  private volatile @Nullable ConcurrentLinkedQueue<AbstractStrand<?>> normalExitPruneQueue;

  Scope(ExecutionContext context, @Nullable Scope parent) {
    this.context = requireNonNull(context);
    this.parent = parent;
    this.ownerThread = Thread.currentThread();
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

  ExecutionContext context() {
    return requireNonNull(context);
  }

  @Nullable ExecutionContext contextOrNull() {
    return context;
  }

  // Visible for testing.
  @Nullable Scope parent() {
    return parent;
  }

  /** Returns {@code true} if this scope is {@code ancestor} or a nested descendant of it. */
  boolean isDescendantOf(Scope ancestor) {
    for (Scope s = this; s != null; s = s.parent) {
      if (s == ancestor) {
        return true;
      }
    }
    return false;
  }

  /** Returns {@code true} while this scope is in the {@code Open} state. */
  boolean isOpen() {
    Object s = flockOrState;
    return s == OPEN_NO_FLOCK || (s instanceof ScopeThreadFlock flock && !flock.isShutdown());
  }

  /** Returns {@code true} if this scope has begun shutting down or is terminated. */
  boolean isShuttingDown() {
    return !isOpen();
  }

  // =========================================================================
  // Owned Strand & Policy Tracking
  // =========================================================================

  void registerOwnedStrand(AbstractStrand<?> strand) {
    boolean addedAwaitAndReport;
    acquireGate();
    try {
      checkState(isOpen(), "Cannot register Strand: Scope is shutting down or terminated.");
      addedAwaitAndReport = registerOwnedStrandLocked(strand);
    } finally {
      releaseGate();
    }
    if (addedAwaitAndReport) {
      unparkNormalExitWaiter();
    }
  }

  private boolean registerOwnedStrandLocked(AbstractStrand<?> strand) {
    LinkedHashSet<AbstractStrand<?>> set = ownedStrands;
    if (set == null) {
      set = new LinkedHashSet<>();
      ownedStrands = set;
    }
    set.add(strand);
    return addToAwaitAndReportLocked(strand);
  }

  void unregisterOwnedStrand(AbstractStrand<?> strand) {
    onStrandPrunedOrReleased(
        strand, /* prunedFromNormalExit= */ false, /* unregisterOwned= */ true);
  }

  /** Package-private count of currently retained owned strands for bounded-retention tests. */
  int trackedOwnedStrandCount() {
    acquireGate();
    try {
      return ownedStrands == null ? 0 : ownedStrands.size();
    } finally {
      releaseGate();
    }
  }

  /**
   * Package-private count of currently retained {@code Await and Report} strands for
   * bounded-retention tests.
   */
  int trackedAwaitAndReportCount() {
    acquireGate();
    try {
      return awaitAndReportSet == null ? 0 : awaitAndReportSet.size();
    } finally {
      releaseGate();
    }
  }

  /**
   * Atomically verifies this scope is {@code Open}, advances {@code strand}'s policy to {@code
   * Await and Report}, and registers it in {@code awaitAndReportSet} under the non-unmounting
   * spin-gate.
   */
  void assignAwaitAndReport(AbstractStrand<?> strand) {
    boolean added = false;
    acquireGate();
    try {
      checkState(isOpen(), "Explicit Scope-Exit Policy assignment requires an Open Scope.");
      if (strand.advancePolicyToAwaitAndReportLocked()) {
        added = addToAwaitAndReportLocked(strand);
      }
    } finally {
      releaseGate();
    }
    if (added) {
      unparkNormalExitWaiter();
    }
  }

  /**
   * Atomically verifies this scope is {@code Open} and advances {@code strand}'s policy to {@code
   * Cancel and Discard} under the non-unmounting spin-gate (symmetric with {@link
   * #assignAwaitAndReport(AbstractStrand)}).
   */
  void assignCancelAndDiscard(AbstractStrand<?> strand) {
    boolean wasAwaitAndReport;
    acquireGate();
    try {
      checkState(isOpen(), "Explicit Scope-Exit Policy assignment requires an Open Scope.");
      wasAwaitAndReport =
          strand.advancePolicyToCancelAndDiscardLocked() == ScopeExitPolicy.AWAIT_AND_REPORT;
      if (wasAwaitAndReport && awaitAndReportSet != null) {
        awaitAndReportSet.remove(strand);
      }
    } finally {
      releaseGate();
    }
    if (wasAwaitAndReport) {
      enqueueNormalExitPrune(strand);
    }
  }

  private boolean addToAwaitAndReportLocked(AbstractStrand<?> strand) {
    if (strand.scopeExitPolicy() != ScopeExitPolicy.AWAIT_AND_REPORT
        || strand.isOutcomeDelivered()
        || (strand.state() == Strand.State.SUCCEEDED && !strand.hasPendingDeliveryObligation())) {
      return false;
    }
    LinkedHashSet<AbstractStrand<?>> set = awaitAndReportSet;
    if (set == null) {
      set = new LinkedHashSet<>();
      awaitAndReportSet = set;
    }
    return set.add(strand);
  }

  void onStrandPrunedOrReleased(
      AbstractStrand<?> strand, boolean prunedFromNormalExit, boolean unregisterOwned) {
    acquireGate();
    try {
      if (unregisterOwned && ownedStrands != null) {
        ownedStrands.remove(strand);
      }
      if (awaitAndReportSet != null) {
        awaitAndReportSet.remove(strand);
      }
    } finally {
      releaseGate();
    }
    if (prunedFromNormalExit) {
      enqueueNormalExitPrune(strand);
    }
  }

  private void enqueueNormalExitPrune(AbstractStrand<?> strand) {
    if (Thread.currentThread() != ownerThread) {
      ConcurrentLinkedQueue<AbstractStrand<?>> pruneQueue = normalExitPruneQueue;
      if (pruneQueue != null) {
        pruneQueue.add(strand);
        unparkOwner();
      }
    }
  }

  private void unparkNormalExitWaiter() {
    if (normalExitPruneQueue != null) {
      unparkOwner();
    }
  }

  private void unparkOwner() {
    Thread owner = ownerThread;
    if (owner != null) {
      Exceptions.runIsolated(
          () -> LockSupport.unpark(owner), failure -> logUnparkFailure(owner, failure));
    }
  }

  // Logs thread name only: Thread.getName() is final, avoiding hostile Thread.toString() overrides.
  private static void logUnparkFailure(Thread owner, Throwable failure) {
    logger.atSevere().atMostEvery(1, MINUTES).withCause(failure).log(
        "Unexpected exception unparking scope owner %s", owner.getName());
  }

  private @Nullable AbstractStrand<?> pollNextAwaitAndReport() {
    acquireGate();
    try {
      if (awaitAndReportSet == null || awaitAndReportSet.isEmpty()) {
        return null;
      }
      Iterator<AbstractStrand<?>> it = awaitAndReportSet.iterator();
      AbstractStrand<?> next = it.next();
      it.remove();
      return next;
    } finally {
      releaseGate();
    }
  }

  private boolean isAwaitAndReportEmpty() {
    acquireGate();
    try {
      return awaitAndReportSet == null || awaitAndReportSet.isEmpty();
    } finally {
      releaseGate();
    }
  }

  // =========================================================================
  // Two-Part Deterministic Scope Close ([CORE-SCOPE-4])
  // =========================================================================

  /**
   * Executes Part 1 (Normal-Exit Policy Actions, Scope Shutdown, Uninterruptible Exit Join) and
   * Part 2 (Post-Barrier Outcome Disposition) for this scope.
   *
   * <p>Closes admission ({@code Open -> CLOSED}) before joining children; child scopes enter {@code
   * Terminated} when the caller unbinds {@link #CURRENT_SCOPE} after Part 2 completes, and
   * top-level scopes become visibly {@code Terminated} at stage 5 when {@link StrandsFuture}
   * terminates.
   */
  @Nullable Throwable closeOnExit(@Nullable Throwable bodyFailure) {
    ExecutionContext ctx = requireNonNull(this.context);
    Throwable exitFailure = bodyFailure;

    // Part 1.1 & atomic Part 1.2 transition (Open -> Shutting Down).
    // On normal exit with no pending Await-and-Report strands, fast-path directly into Shutting
    // Down under the gate. Otherwise await all Await-and-Report strands in completion order and
    // transition Open -> Shutting Down atomically once empty so no racing strand can slip through.
    ShutdownSnapshot shutdown;
    if (exitFailure == null) {
      shutdown = tryTransitionToShuttingDownIfNoAwaitAndReport();
      if (shutdown == null) {
        @Nullable ShutdownSnapshot[] normalShutdown = new @Nullable ShutdownSnapshot[1];
        try {
          exitFailure = awaitAndReportAll(normalShutdown);
        } catch (Throwable t) {
          // Defensive barrier for unexpected JVM Errors/internal faults so shutdown, flock join,
          // and reference clearing still run.
          exitFailure = t;
        }
        shutdown = normalShutdown[0] != null ? normalShutdown[0] : transitionToShuttingDown();
      }
    } else {
      shutdown = transitionToShuttingDown();
    }

    ScopeThreadFlock flock = shutdown.flock();
    Set<AbstractStrand<?>> strands = shutdown.strands();

    // Part 1.2 + Part 1.3 (Exit Barrier) followed by Part 2 (Post-Barrier Outcome Disposition).
    // Child scopes enter Terminated when ScopedValue.CURRENT_SCOPE unbinds after Part 2 completes
    // ([CORE-SCOPE-4]), while guaranteeing ownerThread clearing in finally on any unexpected throw.
    try {
      try {
        if (exitFailure == null && strands != null) {
          for (AbstractStrand<?> strand : strands) {
            if (!strand.isOutcomeDelivered()
                && strand.scopeExitPolicy() == ScopeExitPolicy.CANCEL_AND_DISCARD) {
              strand.cancel();
            }
          }
        }

        // Invoke Early-Termination Initiation (SCOPE_SHUTDOWN) on every remaining Non-Terminal
        // Strand not already cancelling, and drive any deferred timer-initiated timeout hook
        // before blocking in the uninterruptible Exit Barrier.
        if (strands != null) {
          for (AbstractStrand<?> strand : strands) {
            Strand.State st = strand.state();
            if (st.isTerminal()) {
              continue;
            }
            if (st == Strand.State.CANCELLING
                || strand.initiateScopeShutdown()
                    == AbstractStrand.EarlyTerminationResult.ALREADY_CANCELLING) {
              strand.finishDeferredTimeoutOnWaiter(/* waitIfClaimed= */ false);
            }
          }
        }
      } finally {
        if (flock != null) {
          try {
            try {
              flock.interruptAll();
            } finally {
              flock.close();
            }
          } finally {
            flockOrState = CLOSED;
          }
        }
        // Part 1.3 (continued): Uninterruptibly join any remaining in-flight zero-VT Strands (e.g.,
        // callback-driven compositions or bridged ListenableFutures in finishing or CANCELLING on
        // external/framework threads not covered by ScopeThreadFlock).
        if (strands != null) {
          for (AbstractStrand<?> strand : strands) {
            if (!strand.state().isTerminal()) {
              strand.awaitTerminalUninterruptibly();
            }
          }
        }
      }

      // Part 2: Post-Barrier Outcome Disposition (all owned Strands are now Terminal).
      if (strands != null) {
        if (exitFailure != null) {
          // Exceptional Scope Exit: attach reportable failures of every remaining Undelivered
          // Strand.
          List<Throwable> reportable = new ArrayList<>();
          for (AbstractStrand<?> strand : strands) {
            if (strand.isOutcomeDelivered()) {
              continue;
            }
            ScopeExitPolicy finalPolicy = strand.scopeExitPolicy();
            strand.collectReportableFailures(finalPolicy, reportable);
          }
          Exceptions.addAllSuppressedSafe(exitFailure, reportable);
        } else {
          // Normal Scope Exit: escalate hidden failures without disturbing normal return value.
          int unassignedCount = 0;
          List<Throwable> unassignedReportable = null;
          List<Throwable> cancelDiscardCleanup = null;
          for (AbstractStrand<?> strand : strands) {
            if (strand.isOutcomeDelivered()) {
              continue;
            }
            ScopeExitPolicy finalPolicy = strand.scopeExitPolicy();
            if (finalPolicy == ScopeExitPolicy.UNASSIGNED) {
              unassignedCount++;
              if (unassignedReportable == null) {
                unassignedReportable = new ArrayList<>();
              }
              strand.collectReportableFailures(finalPolicy, unassignedReportable);
            } else if (finalPolicy == ScopeExitPolicy.CANCEL_AND_DISCARD) {
              if (cancelDiscardCleanup == null) {
                cancelDiscardCleanup = new ArrayList<>();
              }
              strand.collectReportableFailures(finalPolicy, cancelDiscardCleanup);
            }
          }
          if (unassignedCount > 0) {
            UndeliveredStrandOutcomeException aggregated =
                new UndeliveredStrandOutcomeException(
                    unassignedCount
                        + " strand(s) exited scope with undelivered outcome(s) under default"
                        + " Unassigned policy.");
            if (unassignedReportable != null) {
              Exceptions.addAllSuppressedSafe(aggregated, unassignedReportable);
            }
            ctx.reportUnhandledException(
                Environment.UnhandledSource.UNDELIVERED_STRAND_OUTCOME, aggregated);
          }
          if (cancelDiscardCleanup != null) {
            for (Throwable f : cancelDiscardCleanup) {
              ctx.reportUnhandledException(
                  Environment.UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE, f);
            }
          }
        }
      }
    } finally {
      this.ownerThread = null;
      this.context = null;
      this.parent = null;
    }

    return exitFailure;
  }

  private @Nullable Throwable awaitAndReportAll(@Nullable ShutdownSnapshot[] completedShutdownOut) {
    Map<AbstractStrand<?>, AbstractStrand.ListenerRegistration> pending = new HashMap<>();
    ConcurrentLinkedQueue<AbstractStrand<?>> completedOrder = new ConcurrentLinkedQueue<>();
    ConcurrentLinkedQueue<AbstractStrand<?>> pruneQueue = new ConcurrentLinkedQueue<>();
    Thread owner = requireNonNull(this.ownerThread);
    this.normalExitPruneQueue = pruneQueue;
    try {
      while (true) {
        // 1. Drain newly assigned Await-and-Report Strands in assignment order.
        AbstractStrand<?> next;
        while ((next = pollNextAwaitAndReport()) != null) {
          if (pending.containsKey(next)
              || next.isOutcomeDelivered()
              || next.scopeExitPolicy() != ScopeExitPolicy.AWAIT_AND_REPORT) {
            continue;
          }
          Result<?> alreadyDone = next.terminalResult();
          if (alreadyDone != null) {
            Throwable failure = deliverIfAwaited(next, alreadyDone);
            if (failure != null) {
              return failure;
            }
          } else {
            AbstractStrand<?> strand = next;
            AbstractStrand.ListenerRegistration reg =
                strand.registerListener(() -> {
                  completedOrder.add(strand);
                  LockSupport.unpark(owner);
                });
            if (reg == null) {
              Throwable failure = deliverIfAwaited(strand, requireNonNull(strand.terminalResult()));
              if (failure != null) {
                return failure;
              }
            } else {
              // Re-check after registering the listener (normalExitPruneQueue is already
              // published) so a concurrent delivery/policy change cannot leave a stale entry.
              if (strand.isOutcomeDelivered()
                  || strand.scopeExitPolicy() != ScopeExitPolicy.AWAIT_AND_REPORT) {
                reg.close();
              } else {
                pending.put(strand, reg);
              }
            }
          }
        }

        // 2. Process completions in completion order (fail-fast), detaching immediately.
        AbstractStrand<?> doneStrand;
        while ((doneStrand = completedOrder.poll()) != null) {
          AbstractStrand.ListenerRegistration reg = pending.remove(doneStrand);
          if (reg != null) {
            reg.close();
          }
          Throwable failure =
              deliverIfAwaited(doneStrand, requireNonNull(doneStrand.terminalResult()));
          if (failure != null) {
            return failure;
          }
        }

        // 3. Prune Strands that became Delivered or Cancel-and-Discard mid-wait, detaching
        // immediately so completed/pruned strands are never pinned until slower siblings finish.
        AbstractStrand<?> pruned;
        while ((pruned = pruneQueue.poll()) != null) {
          AbstractStrand.ListenerRegistration reg = pending.remove(pruned);
          if (reg != null) {
            reg.close();
          }
        }

        if (pending.isEmpty()) {
          ShutdownSnapshot done = tryTransitionToShuttingDownIfNoAwaitAndReport();
          if (done != null) {
            completedShutdownOut[0] = done;
            return null;
          }
          continue;
        }

        // 4. Check interruption before parking (restoring interrupt bit & wrapping per
        // [CORE-FAIL-1]).
        if (Thread.currentThread().isInterrupted()) {
          return FailedTaskException.wrap(new InterruptedException());
        }

        if (completedOrder.isEmpty() && pruneQueue.isEmpty() && isAwaitAndReportEmpty()) {
          LockSupport.park(this);
        }
      }
    } finally {
      this.normalExitPruneQueue = null;
      for (AbstractStrand.ListenerRegistration reg : pending.values()) {
        reg.close();
      }
    }
  }

  private static @Nullable Throwable deliverIfAwaited(AbstractStrand<?> strand, Result<?> result) {
    if (strand.isOutcomeDelivered()
        || strand.scopeExitPolicy() != ScopeExitPolicy.AWAIT_AND_REPORT) {
      return null;
    }
    strand.markOutcomeDelivered();
    return result.isFailed() ? FailedTaskException.wrap(result.failure()) : null;
  }

  private @Nullable ShutdownSnapshot tryTransitionToShuttingDownIfNoAwaitAndReport() {
    acquireGate();
    try {
      if (awaitAndReportSet != null && !awaitAndReportSet.isEmpty()) {
        return null;
      }
      return transitionToShuttingDownLocked();
    } finally {
      releaseGate();
    }
  }

  private ShutdownSnapshot transitionToShuttingDown() {
    acquireGate();
    try {
      return transitionToShuttingDownLocked();
    } finally {
      releaseGate();
    }
  }

  private ShutdownSnapshot transitionToShuttingDownLocked() {
    ScopeThreadFlock flock;
    Object s = flockOrState;
    if (s instanceof ScopeThreadFlock existing) {
      existing.shutdown();
      flock = existing;
    } else {
      flock = null;
      flockOrState = CLOSED;
    }
    Set<AbstractStrand<?>> strands =
        ownedStrands == null || ownedStrands.isEmpty() ? null : ownedStrands;
    ownedStrands = null;
    awaitAndReportSet = null;
    return new ShutdownSnapshot(flock, strands);
  }

  private @Nullable ScopeThreadFlock getOrCreateFlockLocked() {
    Object current = flockOrState;
    if (current == OPEN_NO_FLOCK) {
      ScopeThreadFlock created = new ScopeThreadFlock(requireNonNull(ownerThread));
      flockOrState = created;
      return created;
    }
    return current instanceof ScopeThreadFlock flock ? flock : null;
  }

  // =========================================================================
  // Virtual Thread Launching (Managed Execution, Outcome-Less, Internal)
  // =========================================================================

  /**
   * Interrupts {@code thread} if it is currently registered in this scope's flock and has not
   * sealed Strands-internal interrupts.
   */
  void interruptIfUnsealed(Thread thread) {
    if (flockOrState instanceof ScopeThreadFlock flock) {
      flock.interruptIfUnsealed(thread);
    }
  }

  /**
   * Seals Strands-internal virtual-thread interruption for the calling thread in this scope's flock
   * and uninterruptibly drains any already in-flight interrupts targeting it.
   */
  void sealCurrentThreadInterrupts() {
    if (flockOrState instanceof ScopeThreadFlock flock) {
      flock.sealCurrentThreadInterrupts();
    }
  }

  private void unregisterFlockThread(Thread thread) {
    if (flockOrState instanceof ScopeThreadFlock flock) {
      flock.unregister(thread);
    }
  }

  /**
   * Atomically admits {@code strand} into this {@code Open} scope's tracking sets and registers a
   * newly created virtual thread for {@code envelope} in this scope's flock under a single
   * non-unmounting spin-gate acquisition, then starts the virtual thread.
   *
   * <p>Returns {@code null} with zero mutation to scope or flock state if this scope is already
   * {@code Shutting Down} or {@code Terminated}.
   */
  @Nullable Thread tryRegisterAndStartOwnedStrand(AbstractStrand<?> strand, Runnable envelope) {
    ExecutionContext ctx = this.context;
    if (ctx == null) {
      return null;
    }
    return tryStartFlockThread(strand, ctx.taskThreadFactory(), envelope);
  }

  /**
   * Conditionally dispatches an outcome-less raw continuation slice ({@code [INTEROP-SPI-SCOPE-1]}
   * #2) into this scope using the reusable {@code capturedSnapshot}.
   */
  boolean tryDispatchSlice(Runnable slice, @Nullable ContextPropagationOperator capturedSnapshot) {
    requireNonNull(slice, "slice");
    ExecutionContext ctx = this.context;
    if (ctx == null || !isOpen()) {
      return false;
    }
    @Nullable Throwable[] sliceFailure = new @Nullable Throwable[1];
    boolean[] innerInvoked = new boolean[1];
    Runnable innerBody =
        () -> {
          innerInvoked[0] = true;
          ScopedValue.where(CURRENT_SCOPE, this)
              .run(() -> {
                try {
                  slice.run();
                } catch (Throwable t) {
                  if (t instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                  }
                  sliceFailure[0] = t;
                }
              });
        };
    Runnable wrapped =
        capturedSnapshot != null ? requireNonNull(capturedSnapshot.apply(innerBody)) : innerBody;
    Runnable envelope =
        () -> {
          // Stage 1: pre-cancel / pre-interrupt check (skip Stages 2-4; never discard snapshot).
          if (!isOpen() || Thread.currentThread().isInterrupted()) {
            return;
          }
          // Stage 2-4: Install -> Slice -> Restore.
          Throwable stage2Or4Failure = null;
          try {
            wrapped.run();
          } catch (Throwable t) {
            stage2Or4Failure = t;
          }
          if (stage2Or4Failure == null && !innerInvoked[0]) {
            stage2Or4Failure =
                new IllegalStateException(
                    "ContextPropagationOperator returned without invoking the wrapped runnable.");
          }
          // Stage 5: Seal Strands-internal interrupts before scrubbing absorbed or Strands-internal
          // VT interruption and invoking UEH ([CORE-SCOPE-7] / [CORE-FAIL-4] #2 /
          // [INTEROP-SPI-SCOPE-1] #2).
          sealCurrentThreadInterrupts();
          var _ = Thread.interrupted();
          if (!isOpen()) {
            ctx.escalateUnwindingFailures(
                Environment.UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE,
                sliceFailure[0],
                stage2Or4Failure);
          } else {
            Throwable combined = Exceptions.combineFailures(sliceFailure[0], stage2Or4Failure);
            if (combined != null) {
              // Scope is still Open: escalate EVERY escaping exception (including
              // InterruptedException) unwrapped per [INTEROP-SPI-SCOPE-1] #2.
              ctx.reportUnhandledException(
                  Environment.UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE, combined);
            }
          }
        };
    return tryStartFlockThread(/* strand= */ null, ctx.taskThreadFactory(), envelope) != null;
  }

  /**
   * Starts a context-free, scope-free internal adapter virtual thread (e.g., blocking {@link
   * java.util.concurrent.Future} adapter) drained by this scope's exit barrier.
   */
  @CanIgnoreReturnValue
  Thread startContextFreeInternalThread(Runnable task) {
    requireNonNull(task, "task");
    Thread thread = tryStartFlockThread(/* strand= */ null, /* factory= */ null, task);
    checkState(thread != null, "Scope is shutting down or terminated.");
    return thread;
  }

  private @Nullable Thread tryStartFlockThread(
      @Nullable AbstractStrand<?> strand, @Nullable VirtualThreadFactory factory, Runnable task) {
    if (!isOpen()) {
      return null;
    }
    Runnable wrapped =
        () -> {
          try {
            task.run();
          } finally {
            unregisterFlockThread(Thread.currentThread());
          }
        };
    Thread thread =
        factory != null
            ? factory.newVirtualThread(wrapped)
            : VirtualThreadFactory.newFrameworkVirtualThread(wrapped);

    boolean addedAwaitAndReport = false;
    @Nullable ScopeThreadFlock flock = null;
    boolean registeredInFlock = false;
    try {
      acquireGate();
      try {
        flock = getOrCreateFlockLocked();
        if (flock == null || !flock.tryRegister(thread)) {
          return null;
        }
        registeredInFlock = true;
        if (strand != null) {
          addedAwaitAndReport = registerOwnedStrandLocked(strand);
        }
      } finally {
        releaseGate();
      }
      thread.start();
    } catch (Throwable t) {
      if (registeredInFlock) {
        requireNonNull(flock).unregister(thread);
      }
      throw t;
    }
    if (addedAwaitAndReport) {
      unparkNormalExitWaiter();
    }
    return thread;
  }
}
