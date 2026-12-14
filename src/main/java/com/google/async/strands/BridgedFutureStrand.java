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

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MINUTES;

import com.google.common.flogger.GoogleLogger;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.Uninterruptibles;
import com.google.errorprone.annotations.ThreadSafe;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;
import org.jspecify.annotations.Nullable;

/**
 * {@link Strand} bridging an external running {@link Future}.
 *
 * <p>Both modes start directly in {@link State#RUNNING} because the bridged external execution is
 * already active outside Strands's single-execution permit ({@code [CORE-STRAND-1]}, {@code
 * [CORE-STRAND-3]}): running {@link ListenableFuture}s bridge purely via {@code directExecutor()}
 * callbacks with zero virtual threads allocated, while running plain {@link Future}s bridge via a
 * context-free, scope-free internal adapter virtual thread drained by the owning scope's exit
 * barrier.
 */
@ThreadSafe
final class BridgedFutureStrand<T extends @Nullable Object> extends AbstractStrand<T> {

  private static final GoogleLogger logger = GoogleLogger.forEnclosingClass();

  // Class (not record) so RUNNING_SNAPSHOT and FINISHING_SNAPSHOT have distinct object identities.
  private static final class Snapshot<V extends @Nullable Object> {
    final State state;
    final @Nullable State promisedStopState;
    final @Nullable Throwable promisedStopCause;
    final @Nullable CountDownLatch cancelTerminalLatch;
    final boolean cancelForwardDeferred;
    final @Nullable Result<V> result;
    final boolean hasStopCleanupFailures;

    Snapshot(
        State state,
        @Nullable State promisedStopState,
        @Nullable Throwable promisedStopCause,
        @Nullable CountDownLatch cancelTerminalLatch,
        boolean cancelForwardDeferred,
        @Nullable Result<V> result) {
      this.state = state;
      this.promisedStopState = promisedStopState;
      this.promisedStopCause = promisedStopCause;
      this.cancelTerminalLatch = cancelTerminalLatch;
      this.cancelForwardDeferred = cancelForwardDeferred;
      this.result = result;
      this.hasStopCleanupFailures = computeStopCleanupFailures(state, result);
    }
  }

  private static final Snapshot<@Nullable Object> RUNNING_SNAPSHOT =
      new Snapshot<>(State.RUNNING, null, null, null, false, null);
  private static final Snapshot<@Nullable Object> FINISHING_SNAPSHOT =
      new Snapshot<>(State.RUNNING, null, null, null, false, null);
  private static final Object ADAPTER_EXITED = new Object();
  private static final Object CANCEL_FORWARD_DONE = new Object();

  private static final VarHandle SNAPSHOT_HANDLE;
  private static final VarHandle ADAPTER_THREAD_HANDLE;
  private static final VarHandle CANCEL_FORWARD_STATE_HANDLE;

  static {
    try {
      MethodHandles.Lookup lookup = MethodHandles.lookup();
      SNAPSHOT_HANDLE = lookup.findVarHandle(BridgedFutureStrand.class, "snapshot", Snapshot.class);
      ADAPTER_THREAD_HANDLE =
          lookup.findVarHandle(BridgedFutureStrand.class, "adapterThreadState", Object.class);
      CANCEL_FORWARD_STATE_HANDLE =
          lookup.findVarHandle(BridgedFutureStrand.class, "cancelForwardState", Object.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  // Thread-safe Future cleared after terminal publication to avoid pinning external objects.
  @SuppressWarnings("ThreadSafe") private volatile @Nullable Future<? extends T> future;

  // VarHandle-guarded lifecycle snapshot.
  @SuppressWarnings("ThreadSafe") private volatile Snapshot<T> snapshot;

  // VarHandle-guarded adapter VT lifecycle: null -> Thread -> ADAPTER_EXITED.
  @SuppressWarnings("ThreadSafe") private volatile @Nullable Object adapterThreadState;

  // VarHandle-guarded cancel-forwarding state: null -> forwarding Thread -> CANCEL_FORWARD_DONE.
  @SuppressWarnings("ThreadSafe") private volatile @Nullable Object cancelForwardState;

  // Identity-only check on the launching thread during addListener() to defer inline EventListener
  // emission until owningScope.registerOwnedStrand(this) commits.
  @SuppressWarnings("ThreadSafe") private volatile @Nullable Thread registeringThread;

  // Thread-confined to registeringThread during addListener(); read immediately after registration.
  @SuppressWarnings("ThreadSafe") private @Nullable State deferredInlineCompleteState;

  private final @Nullable StrandEventTracker events;

  // Safe: RUNNING_SNAPSHOT carries a null result and is strictly immutable across all type params.
  @SuppressWarnings("unchecked")
  BridgedFutureStrand(Scope scope, Future<? extends T> future) {
    super(
        scope,
        ScopeExitPolicy.UNASSIGNED,
        /* uniformlyUndelivered= */ false,
        /* initiallyTerminal= */ false);
    this.future = requireNonNull(future);
    this.snapshot = (Snapshot<T>) RUNNING_SNAPSHOT;
    this.events = StrandEventTracker.createIfEnabled(scope.context());
  }

  Strand<T> start() {
    Future<? extends T> target = requireNonNull(this.future);
    if (target instanceof ListenableFuture<?> listenable) {
      // Register listener before adding this strand to owningScope so an addListener throw never
      // exposes an unstarted strand to Scope.closeOnExit(). Defer inline creator-thread
      // EventListener emission until registerOwnedStrand commits ([ENV-OBS-1]).
      this.registeringThread = Thread.currentThread();
      try {
        listenable.addListener(this::onFutureDone, directExecutor());
      } catch (Throwable t) {
        this.registeringThread = null;
        abortUnstarted();
        throw t;
      } finally {
        this.registeringThread = null;
      }
      try {
        owningScope.registerOwnedStrand(this);
      } catch (Throwable t) {
        abortUnstarted();
        throw t;
      }
      if (events != null) {
        events.onCreatedAndStarted();
        State deferredState = this.deferredInlineCompleteState;
        if (deferredState != null) {
          this.deferredInlineCompleteState = null;
          events.onCompleted(deferredState, /* guaranteeStartBeforeComplete= */ true);
        }
      }
      return this;
    }

    Thread started;
    try {
      started = owningScope.startContextFreeInternalThread(this, this::runAdapter);
    } catch (Throwable t) {
      abortUnstarted();
      throw t;
    }
    @SuppressWarnings("nullness") // VarHandle.compareAndSet accepts null expected value.
    boolean published = ADAPTER_THREAD_HANDLE.compareAndSet(this, null, started);
    if (published) {
      // If early termination raced before adapterThreadState was published, interrupt now.
      State cur = snapshot.state;
      if (cur == State.CANCELLING
          || cur == State.CANCELLED
          || cur == State.TIMED_OUT
          || cur == State.SCOPE_SHUTDOWN) {
        interruptAdapterIsolated(started);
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
  boolean hasStopCleanupFailures() {
    return snapshot.hasStopCleanupFailures;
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

  private EarlyTerminationResult initiateEarlyTermination(
      State stopState, @Nullable Throwable stopCause, boolean fromTimer) {
    Snapshot<T> cancelling = null;
    while (true) {
      Snapshot<T> cur = snapshot;
      if (cur != RUNNING_SNAPSHOT) {
        if (cur.state == State.CANCELLING) {
          if (stopState == State.TIMED_OUT) {
            applyCancelAndDiscardPolicy();
          }
          return EarlyTerminationResult.ALREADY_CANCELLING;
        }
        return EarlyTerminationResult.ALREADY_FINISHING_OR_TERMINAL;
      }
      if (cancelling == null) {
        Throwable cause = stopCause != null ? stopCause : new TimeoutException();
        cancelling =
            new Snapshot<>(
                State.CANCELLING, stopState, cause, new CountDownLatch(1), fromTimer, null);
      }
      if (SNAPSHOT_HANDLE.compareAndSet(this, cur, cancelling)) {
        if (stopState == State.TIMED_OUT) {
          applyCancelAndDiscardPolicy();
        }
        if (fromTimer) {
          Snapshot<T> deferred = cancelling;
          // Keep external future.cancel(true) off the shared deadline timer thread.
          try {
            VirtualThreadFactory.newFrameworkVirtualThread(
                    () -> runCancellationForwarding(deferred, /* waitIfClaimed= */ false))
                .start();
          } catch (Throwable ignored) {
            // Waiter will run forwarding synchronously in finishDeferredTimeoutOnWaiter().
          }
        } else {
          CANCEL_FORWARD_STATE_HANDLE.setVolatile(this, Thread.currentThread());
          completeEarlyTermination(cancelling);
        }
        return EarlyTerminationResult.WON_INITIATION;
      }
    }
  }

  @Override
  void finishDeferredTimeoutOnWaiter(boolean waitIfClaimed) {
    Snapshot<T> cur = snapshot;
    if (cur.state == State.CANCELLING) {
      runCancellationForwarding(cur, waitIfClaimed);
    }
  }

  private void runCancellationForwarding(Snapshot<T> cancelling, boolean waitIfClaimed) {
    if (!cancelling.cancelForwardDeferred) {
      return;
    }
    Thread currentThread = Thread.currentThread();
    @SuppressWarnings("nullness") // VarHandle.compareAndSet accepts null expected value.
    boolean claimed = CANCEL_FORWARD_STATE_HANDLE.compareAndSet(this, null, currentThread);
    if (claimed) {
      completeEarlyTermination(cancelling);
      return;
    }
    if (waitIfClaimed && cancelForwardState != currentThread) {
      Uninterruptibles.awaitUninterruptibly(requireNonNull(cancelling.cancelTerminalLatch));
    }
  }

  private void completeEarlyTermination(Snapshot<T> cancelling) {
    State stopState = requireNonNull(cancelling.promisedStopState);
    Throwable stopCause = requireNonNull(cancelling.promisedStopCause);
    CountDownLatch latch = requireNonNull(cancelling.cancelTerminalLatch);
    try {
      if (stopState == State.TIMED_OUT) {
        applyCancelAndDiscardPolicy();
      }
      Future<? extends T> target = this.future;
      if (target != null) {
        try {
          cancelFutureInterrupting(target);
        } catch (Throwable t) {
          Exceptions.attachUnwindingFailure(stopCause, t);
        }
      }
      Object at = this.adapterThreadState;
      if (at instanceof Thread t) {
        interruptAdapterIsolated(t);
      }
      publishTerminal(cancelling, stopState, Result.ofFailure(stopCause));
    } finally {
      CANCEL_FORWARD_STATE_HANDLE.setVolatile(this, CANCEL_FORWARD_DONE);
      latch.countDown();
    }
  }

  private void onFutureDone() {
    if (snapshot != RUNNING_SNAPSHOT) {
      return;
    }
    Future<? extends T> target = this.future;
    if (target == null) {
      return;
    }
    @Nullable Result<T> okResult = null;
    @Nullable Throwable failure = null;
    try {
      T value = Uninterruptibles.getUninterruptibly(target);
      if (target.isCancelled()) {
        failure = new CancellationException();
      } else {
        okResult = Result.ofValue(value);
      }
    } catch (Throwable t) {
      if (t instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      failure = t;
    }
    completeNaturally(okResult, failure);
  }

  private void runAdapter() {
    try {
      if (Thread.currentThread().isInterrupted()) {
        var _ = initiateScopeShutdown();
        return;
      }
      if (snapshot != RUNNING_SNAPSHOT) {
        return;
      }
      Future<? extends T> target = this.future;
      if (target == null) {
        return;
      }
      @Nullable Result<T> okResult = null;
      @Nullable Throwable failure = null;
      try {
        T value = target.get();
        if (target.isCancelled()) {
          failure = new CancellationException();
        } else {
          okResult = Result.ofValue(value);
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        failure = e;
      } catch (Throwable t) {
        failure = t;
      }
      completeNaturally(okResult, failure);
    } finally {
      ADAPTER_THREAD_HANDLE.setVolatile(this, ADAPTER_EXITED);
    }
  }

  private void completeNaturally(@Nullable Result<T> okResult, @Nullable Throwable rawFailure) {
    // Atomically reserve natural completion using a distinct RUNNING snapshot so external observers
    // keep seeing State.RUNNING until strandComplete() finishes while early-termination CAS fails.
    if (!SNAPSHOT_HANDLE.compareAndSet(this, RUNNING_SNAPSHOT, FINISHING_SNAPSHOT)) {
      return;
    }
    if (okResult != null) {
      publishTerminal(FINISHING_SNAPSHOT, State.SUCCEEDED, okResult);
    } else {
      publishTerminal(
          FINISHING_SNAPSHOT,
          State.FAILED,
          Result.ofFailure(Exceptions.unwrap(requireNonNull(rawFailure))));
    }
  }

  private void publishTerminal(
      Snapshot<?> expectedNonTerminal, State finalState, Result<T> outcome) {
    if (events != null) {
      if (Thread.currentThread() == registeringThread) {
        this.deferredInlineCompleteState = finalState;
      } else {
        events.onCompleted(finalState, /* guaranteeStartBeforeComplete= */ true);
      }
    }
    Snapshot<T> terminal = new Snapshot<>(finalState, null, null, null, false, outcome);
    if (!SNAPSHOT_HANDLE.compareAndSet(this, expectedNonTerminal, terminal)) {
      return;
    }
    fireListenersOnTerminal();
    maybeReleaseFromOwningScope();
    this.future = null;
  }

  private void abortUnstarted() {
    this.deferredInlineCompleteState = null;
    owningScope.unregisterOwnedStrand(this);
    markAbortedBeforeStart();
    if (events != null) {
      events.abortBeforeCreated();
    }
    while (true) {
      Snapshot<T> cur = snapshot;
      if (cur.state.isTerminal()) {
        break;
      }
      Snapshot<T> terminal =
          cur.state == State.CANCELLING
              ? new Snapshot<>(
                  requireNonNull(cur.promisedStopState),
                  null,
                  null,
                  null,
                  false,
                  Result.ofFailure(requireNonNull(cur.promisedStopCause)))
              : new Snapshot<>(
                  State.SCOPE_SHUTDOWN,
                  null,
                  null,
                  null,
                  false,
                  Result.ofFailure(new ScopeShutdownException()));
      if (SNAPSHOT_HANDLE.compareAndSet(this, cur, terminal)) {
        if (cur.cancelTerminalLatch != null) {
          cur.cancelTerminalLatch.countDown();
        }
        break;
      }
    }
    fireListenersOnTerminal();
    this.future = null;
  }

  // Forwarding cooperative interrupting cancellation upstream per [CORE-STRAND-3].
  @SuppressWarnings("Interruption")
  private static void cancelFutureInterrupting(Future<?> target) {
    var _ = target.cancel(true);
  }

  // Intentionally interrupting the plain-Future adapter virtual thread under passive isolation.
  @SuppressWarnings("Interruption")
  private static void interruptAdapterIsolated(Thread thread) {
    Exceptions.runIsolated(
        thread::interrupt,
        failure ->
            logger.atSevere().atMostEvery(1, MINUTES).withCause(failure).log(
                "Failed to interrupt bridged-future adapter virtual thread %s", thread.getName()));
  }
}
