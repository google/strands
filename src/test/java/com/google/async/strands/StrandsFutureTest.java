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

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import com.google.common.collect.ImmutableList;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import org.jspecify.annotations.Nullable;
import org.junit.After;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class StrandsFutureTest {

  @After
  public void assertInterruptFlagClean() {
    assertThat(Thread.interrupted()).isFalse();
  }

  @Test
  public void completeWithValue_releasesCancelActionAndRunsTerminationListenersFifo()
      throws Exception {
    StrandsFutureImpl<String> future = new StrandsFutureImpl<>();
    AtomicInteger cancelCalls = new AtomicInteger();
    future.setCancelAction(cancelCalls::incrementAndGet);
    assertThat(future.hasRetainedCancelAction()).isTrue();

    List<String> order = Collections.synchronizedList(new ArrayList<>());
    future.addTerminationListener(() -> order.add("first"), directExecutor());
    future.addTerminationListener(() -> order.add("second"), directExecutor());
    future.addTerminationListener(() -> order.add("third"), directExecutor());
    assertThat(future.hasRetainedTerminationState()).isTrue();

    assertThat(future.awaitTermination(Duration.ZERO)).isFalse();
    assertThat(future.completeWithValue("ok")).isTrue();
    assertThat(future.get()).isEqualTo("ok");
    assertThat(future.hasRetainedCancelAction()).isFalse();
    assertThat(future.hasRetainedTerminationState()).isFalse();
    assertThat(cancelCalls.get()).isEqualTo(0);
    assertThat(order).containsExactly("first", "second", "third").inOrder();

    // Subsequent cancellation attempts after value completion are no-ops.
    assertThat(future.cancel(false)).isFalse();
    assertThat(future.cancel(true)).isFalse();
    assertThat(future.isCancelled()).isFalse();
    assertThat(cancelCalls.get()).isEqualTo(0);
  }

  @Test
  public void addTerminationListener_dispatchesPreAndPostTerminationViaSuppliedExecutor() {
    StrandsFutureImpl<String> future = new StrandsFutureImpl<>();
    List<Runnable> queued = new ArrayList<>();
    Executor deferred = queued::add;
    List<String> executed = new ArrayList<>();

    future.addTerminationListener(() -> executed.add("pre-1"), deferred);
    future.addTerminationListener(() -> executed.add("pre-2"), deferred);
    assertThat(queued).isEmpty();

    assertThat(future.completeWithValue("ok")).isTrue();
    assertThat(executed).isEmpty();
    assertThat(queued).hasSize(2);

    future.addTerminationListener(() -> executed.add("post-1"), deferred);
    assertThat(executed).isEmpty();
    assertThat(queued).hasSize(3);

    for (Runnable task : queued) {
      task.run();
    }
    assertThat(executed).containsExactly("pre-1", "pre-2", "post-1").inOrder();
  }

  @Test
  public void completeWithValue_nullAndLateCancelActionDiscarded() throws Exception {
    StrandsFutureImpl<@Nullable String> nullFuture = new StrandsFutureImpl<>();
    assertThat(nullFuture.completeWithValue(null)).isTrue();
    assertThat(nullFuture.get()).isNull();
    assertThat(nullFuture.awaitTermination(Duration.ZERO)).isTrue();

    // Installing a cancelAction after non-cancelled completion does not invoke or retain it.
    AtomicInteger lateCancelCalls = new AtomicInteger();
    nullFuture.setCancelAction(lateCancelCalls::incrementAndGet);
    assertThat(lateCancelCalls.get()).isEqualTo(0);
    assertThat(nullFuture.hasRetainedCancelAction()).isFalse();
  }

  @Test
  public void alreadyTerminated_waitsReturnImmediatelyAndLateListenerPreservesInterrupt()
      throws Exception {
    StrandsFutureImpl<String> future = new StrandsFutureImpl<>();
    assertThat(future.completeWithValue("ok")).isTrue();

    // Already-terminated waits return immediately even when caller is interrupted.
    Thread.currentThread().interrupt();
    try {
      future.awaitTermination();
      assertThat(future.awaitTermination(Duration.ZERO)).isTrue();
      assertThat(future.awaitTermination(Duration.ofSeconds(1))).isTrue();
      future.cancelAndAwaitTermination();
      assertThat(future.cancelAndAwaitTermination(Duration.ZERO)).isTrue();
      assertThat(future.cancelAndAwaitTermination(Duration.ofSeconds(1))).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Late listener dispatches immediately once, observes pre-existing interrupt, and preserves it.
    AtomicInteger lateRuns = new AtomicInteger();
    AtomicBoolean listenerSawAndClearedInterrupt = new AtomicBoolean();
    Thread.currentThread().interrupt();
    try {
      future.addTerminationListener(
          () -> {
            listenerSawAndClearedInterrupt.set(Thread.interrupted());
            lateRuns.incrementAndGet();
          },
          directExecutor());
      assertThat(lateRuns.get()).isEqualTo(1);
      assertThat(listenerSawAndClearedInterrupt.get()).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  @Test
  public void completeWithException_unwrapsWrappersAndPreservesSuppressedAndErrors()
      throws Exception {
    // Direct exception propagates as-is, releases cancelAction, and runs termination listeners.
    StrandsFutureImpl<String> direct = new StrandsFutureImpl<>();
    AtomicInteger cancelCalls = new AtomicInteger();
    direct.setCancelAction(cancelCalls::incrementAndGet);
    AtomicInteger listenerRuns = new AtomicInteger();
    direct.addTerminationListener(listenerRuns::incrementAndGet, directExecutor());

    IOException boom = new IOException("io-boom");
    assertThat(direct.completeWithException(boom)).isTrue();
    ExecutionException directThrown = assertThrows(ExecutionException.class, direct::get);
    assertThat(directThrown).hasCauseThat().isSameInstanceAs(boom);
    assertThat(direct.hasRetainedCancelAction()).isFalse();
    assertThat(direct.hasRetainedTerminationState()).isFalse();
    assertThat(cancelCalls.get()).isEqualTo(0);
    assertThat(listenerRuns.get()).isEqualTo(1);
    assertThat(direct.awaitTermination(Duration.ZERO)).isTrue();
    assertThat(direct.cancel(false)).isFalse();
    assertThat(direct.cancel(true)).isFalse();

    // Conformance: [CORE-FAIL-1] #2 — outer FailedTaskException and ExecutionException wrappers are
    // stripped and wrapper-carried suppressed entries transfer flat onto the unwrapped cause.
    IOException root = new IOException("root");
    IOException wrapperSuppressed = new IOException("wrapper-suppressed");
    FailedTaskException fte = new FailedTaskException(root);
    fte.addSuppressed(wrapperSuppressed);
    ExecutionException outerEe = new ExecutionException("outer", fte);
    IOException eeSuppressed = new IOException("ee-suppressed");
    outerEe.addSuppressed(eeSuppressed);

    StrandsFutureImpl<String> unwrapped = new StrandsFutureImpl<>();
    assertThat(unwrapped.completeWithException(outerEe)).isTrue();
    ExecutionException thrown = assertThrows(ExecutionException.class, unwrapped::get);
    assertThat(thrown).hasCauseThat().isSameInstanceAs(root);
    assertThat(root.getSuppressed()).asList().containsExactly(eeSuppressed, wrapperSuppressed);

    // Causeless ExecutionException wrapper is preserved as-is.
    ExecutionException causelessEe = new ExecutionException(null);
    StrandsFutureImpl<String> causelessEeFuture = new StrandsFutureImpl<>();
    assertThat(causelessEeFuture.completeWithException(causelessEe)).isTrue();
    ExecutionException causelessThrown =
        assertThrows(ExecutionException.class, causelessEeFuture::get);
    assertThat(causelessThrown).hasCauseThat().isSameInstanceAs(causelessEe);

    // Errors propagate as ExecutionException causes.
    AssertionError fatal = new AssertionError("fatal-error");
    StrandsFutureImpl<String> errorFuture = new StrandsFutureImpl<>();
    assertThat(errorFuture.completeWithException(fatal)).isTrue();
    ExecutionException fatalThrown = assertThrows(ExecutionException.class, errorFuture::get);
    assertThat(fatalThrown).hasCauseThat().isSameInstanceAs(fatal);

    // Escaping CancellationException fails the future with ExecutionException, not isCancelled().
    StrandsFutureImpl<String> cancelledCauseFuture = new StrandsFutureImpl<>();
    CancellationException escapedCancel = new CancellationException("internal-cancel");
    assertThat(cancelledCauseFuture.completeWithException(escapedCancel)).isTrue();
    assertThat(cancelledCauseFuture.isDone()).isTrue();
    assertThat(cancelledCauseFuture.isCancelled()).isFalse();
    ExecutionException cancelThrown =
        assertThrows(ExecutionException.class, cancelledCauseFuture::get);
    assertThat(cancelThrown).hasCauseThat().isSameInstanceAs(escapedCancel);
    assertThat(cancelledCauseFuture.awaitTermination(Duration.ZERO)).isTrue();
  }

  @Test
  public void completeWithValue_listenableListenerErrorStillRunsPreRegisteredTerminationListeners()
      throws Exception {
    StrandsFutureImpl<String> future = new StrandsFutureImpl<>();
    List<String> events = Collections.synchronizedList(new ArrayList<>());
    AssertionError listenableBoom = new AssertionError("listenable listener boom");
    future.addTerminationListener(() -> events.add("term1"), directExecutor());
    future.addListener(
        () -> {
          events.add("listenable-error");
          throw listenableBoom;
        },
        directExecutor());
    future.addTerminationListener(() -> events.add("term2"), directExecutor());

    AssertionError thrownBoom =
        assertThrows(AssertionError.class, () -> future.completeWithValue("value"));
    assertThat(thrownBoom).isSameInstanceAs(listenableBoom);
    assertThat(events).containsExactly("term1", "term2", "listenable-error").inOrder();
    assertThat(future.awaitTermination(Duration.ZERO)).isTrue();
  }

  @Test
  public void
      cancel_unconditionallyInvokesCancelActionBeforeListenableListenersAndDefersTermination()
          throws Exception {
    StrandsFutureImpl<String> future = new StrandsFutureImpl<>();
    List<String> events = Collections.synchronizedList(new ArrayList<>());
    future.setCancelAction(() -> events.add("cancelAction"));
    future.addListener(() -> events.add("futureListener"), directExecutor());
    future.addTerminationListener(() -> events.add("terminationListener"), directExecutor());

    // Passing false still invokes cancelAction synchronously before ListenableFuture listeners,
    // and records wasInterrupted() == true because Strands always signals cooperative cancellation.
    assertThat(future.cancel(/* mayInterruptIfRunning= */ false)).isTrue();
    assertThat(future.isCancelled()).isTrue();
    assertThat(future.wasCancelInterrupted()).isTrue();
    assertThat(future.hasRetainedCancelAction()).isFalse();
    assertThat(events).containsExactly("cancelAction", "futureListener").inOrder();
    assertThat(future.awaitTermination(Duration.ZERO)).isFalse();

    // Termination listener registered while cancelled but unterminated is deferred until
    // markTerminated() rather than firing immediately on isDone().
    future.addTerminationListener(
        () -> events.add("postCancelTerminationListener"), directExecutor());
    assertThat(events).containsExactly("cancelAction", "futureListener").inOrder();

    // Repeat cancel returns false and does not re-run cancelAction.
    assertThat(future.cancel(true)).isFalse();
    assertThat(future.cancel(false)).isFalse();

    // Already cancelled: completeWithException returns false without marking terminated or
    // mutating wrapper-carried causes, leaving the caller to escalate before markTerminated().
    IOException lostRoot = new IOException("lost-root");
    IOException lostSuppressed = new IOException("lost-suppressed");
    FailedTaskException lostFte = new FailedTaskException(lostRoot);
    lostFte.addSuppressed(lostSuppressed);
    assertThat(future.completeWithException(lostFte)).isFalse();
    assertThat(lostRoot.getSuppressed()).isEmpty();
    assertThat(future.awaitTermination(Duration.ZERO)).isFalse();

    // markTerminated() unblocks termination and dispatches termination listeners once in FIFO
    // order (including listeners registered while cancelled and unterminated).
    future.markTerminated();
    future.markTerminated();
    assertThat(future.awaitTermination(Duration.ZERO)).isTrue();
    assertThat(future.hasRetainedTerminationState()).isFalse();
    assertThat(events)
        .containsExactly(
            "cancelAction",
            "futureListener",
            "terminationListener",
            "postCancelTerminationListener")
        .inOrder();

    // completeWithValue after cancel marks terminated, dispatches termination listeners, and
    // returns false.
    StrandsFutureImpl<String> valueRace = new StrandsFutureImpl<>();
    AtomicInteger valueRaceListenerRuns = new AtomicInteger();
    valueRace.addTerminationListener(valueRaceListenerRuns::incrementAndGet, directExecutor());
    assertThat(valueRace.cancel(true)).isTrue();
    assertThat(valueRace.wasCancelInterrupted()).isTrue();
    assertThat(valueRace.awaitTermination(Duration.ZERO)).isFalse();
    assertThat(valueRaceListenerRuns.get()).isEqualTo(0);
    assertThat(valueRace.completeWithValue("ignored")).isFalse();
    assertThat(valueRace.awaitTermination(Duration.ZERO)).isTrue();
    assertThat(valueRaceListenerRuns.get()).isEqualTo(1);
    assertThat(valueRace.hasRetainedTerminationState()).isFalse();
  }

  @Test
  public void immediateCancelled_isAlreadyCancelledAndTerminated() throws Exception {
    StrandsFuture<String> cancelled = StrandsFuture.immediateCancelled();
    assertThat(cancelled.isDone()).isTrue();
    assertThat(cancelled.isCancelled()).isTrue();
    assertThat(cancelled.cancel(false)).isFalse();
    assertThat(cancelled.cancel(true)).isFalse();
    assertThrows(CancellationException.class, cancelled::get);
    assertThat(cancelled.awaitTermination(Duration.ZERO)).isTrue();

    Thread.currentThread().interrupt();
    try {
      cancelled.awaitTermination();
      assertThat(cancelled.awaitTermination(Duration.ofSeconds(1))).isTrue();
      cancelled.cancelAndAwaitTermination();
      assertThat(cancelled.cancelAndAwaitTermination(Duration.ZERO)).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    AtomicInteger listenerRuns = new AtomicInteger();
    cancelled.addTerminationListener(listenerRuns::incrementAndGet, directExecutor());
    assertThat(listenerRuns.get()).isEqualTo(1);
  }

  @Test
  public void markTerminated_andSetCancelAction_preventPostTerminationRunsAndDuplicateInstall() {
    // Direct markTerminated() releases cancelAction, prevents subsequent cancel() from firing,
    // and stays terminated so a later setCancelAction() neither runs nor retains it.
    StrandsFutureImpl<String> directTerminated = new StrandsFutureImpl<>();
    AtomicInteger directCancelRuns = new AtomicInteger();
    directTerminated.setCancelAction(directCancelRuns::incrementAndGet);
    assertThat(directTerminated.hasRetainedCancelAction()).isTrue();
    directTerminated.markTerminated();
    assertThat(directTerminated.hasRetainedCancelAction()).isFalse();
    assertThat(directTerminated.cancel(false)).isTrue();
    assertThat(directCancelRuns.get()).isEqualTo(0);
    AtomicInteger afterCancelAfterTerminateRuns = new AtomicInteger();
    directTerminated.setCancelAction(afterCancelAfterTerminateRuns::incrementAndGet);
    assertThat(afterCancelAfterTerminateRuns.get()).isEqualTo(0);
    assertThat(directTerminated.hasRetainedCancelAction()).isFalse();

    // Late setCancelAction after cancel() + markTerminated() neither runs nor retains the action.
    StrandsFutureImpl<String> lateAfterTerminate = new StrandsFutureImpl<>();
    assertThat(lateAfterTerminate.cancel(false)).isTrue();
    lateAfterTerminate.markTerminated();
    AtomicInteger lateRuns = new AtomicInteger();
    lateAfterTerminate.setCancelAction(lateRuns::incrementAndGet);
    assertThat(lateRuns.get()).isEqualTo(0);
    assertThat(lateAfterTerminate.hasRetainedCancelAction()).isFalse();

    // Second setCancelAction on an active future fails fast while preserving the first action.
    StrandsFutureImpl<String> duplicate = new StrandsFutureImpl<>();
    AtomicInteger firstRuns = new AtomicInteger();
    AtomicInteger secondRuns = new AtomicInteger();
    duplicate.setCancelAction(firstRuns::incrementAndGet);
    IllegalStateException error =
        assertThrows(
            IllegalStateException.class,
            () -> duplicate.setCancelAction(secondRuns::incrementAndGet));
    assertThat(error).hasMessageThat().contains("cancelAction already installed");
    assertThat(duplicate.cancel(false)).isTrue();
    assertThat(firstRuns.get()).isEqualTo(1);
    assertThat(secondRuns.get()).isEqualTo(0);

    // Duplicate setCancelAction while cancelled (unterminated) fails fast without executing the
    // second action, whether the first action was installed before or after cancel().
    AtomicInteger postCancelDupRuns = new AtomicInteger();
    IllegalStateException afterPreInstallCancel =
        assertThrows(
            IllegalStateException.class,
            () -> duplicate.setCancelAction(postCancelDupRuns::incrementAndGet));
    assertThat(afterPreInstallCancel).hasMessageThat().contains("cancelAction already installed");
    assertThat(postCancelDupRuns.get()).isEqualTo(0);

    StrandsFutureImpl<String> cancelBeforeInstall = new StrandsFutureImpl<>();
    assertThat(cancelBeforeInstall.cancel(false)).isTrue();
    AtomicInteger firstLateRuns = new AtomicInteger();
    AtomicInteger secondLateRuns = new AtomicInteger();
    cancelBeforeInstall.setCancelAction(firstLateRuns::incrementAndGet);
    IllegalStateException secondLateError =
        assertThrows(
            IllegalStateException.class,
            () -> cancelBeforeInstall.setCancelAction(secondLateRuns::incrementAndGet));
    assertThat(secondLateError).hasMessageThat().contains("cancelAction already installed");
    assertThat(firstLateRuns.get()).isEqualTo(1);
    assertThat(secondLateRuns.get()).isEqualTo(0);

    // Termination takes precedence over an already-run action: once terminated, another
    // setCancelAction is discarded quietly instead of being rejected as a duplicate.
    for (StrandsFutureImpl<String> alreadyRan : ImmutableList.of(duplicate, cancelBeforeInstall)) {
      alreadyRan.markTerminated();
      AtomicInteger afterTerminationRuns = new AtomicInteger();
      alreadyRan.setCancelAction(afterTerminationRuns::incrementAndGet);
      assertThat(afterTerminationRuns.get()).isEqualTo(0);
      assertThat(alreadyRan.hasRetainedCancelAction()).isFalse();
    }
  }

  @Test
  public void cancelAction_runsOutsideListenerLock() {
    // The action is caller-supplied code and may block, so neither place that runs it may hold
    // the future's internal lock while it does: an action installed before cancel() runs from
    // cancel(), and one installed after cancel() runs from setCancelAction().
    for (boolean installBeforeCancel : new boolean[] {true, false}) {
      StrandsFutureImpl<String> future = new StrandsFutureImpl<>();
      CountDownLatch actionEntered = new CountDownLatch(1);
      CountDownLatch releaseAction = new CountDownLatch(1);
      AtomicReference<@Nullable Throwable> errorRef = new AtomicReference<>();
      Runnable blockingAction =
          () ->
              runCapturing(
                  errorRef,
                  () -> {
                    actionEntered.countDown();
                    assertThat(releaseAction.await(30, SECONDS)).isTrue();
                  });
      Thread canceller =
          startDaemon(
              errorRef,
              () -> {
                if (installBeforeCancel) {
                  future.setCancelAction(blockingAction);
                  assertThat(future.cancel(false)).isTrue();
                } else {
                  assertThat(future.cancel(false)).isTrue();
                  future.setCancelAction(blockingAction);
                }
              });
      Thread lockUser = null;
      try {
        long enteredDeadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (actionEntered.getCount() > 0
            && canceller.isAlive()
            && enteredDeadline - System.nanoTime() > 0) {
          LockSupport.parkNanos(100_000L);
        }
        rethrowIfPresent(errorRef);
        assertThat(actionEntered.getCount()).isEqualTo(0);
        // Both calls take the internal lock, so they finish only if the action is not holding it.
        // Keep the join timeout well below releaseAction.await(30s) so a lock-holding regression
        // fails here cleanly before canceller times out.
        lockUser =
            startDaemon(
                errorRef,
                () -> {
                  assertThat(future.hasRetainedCancelAction()).isFalse();
                  future.addTerminationListener(() -> {}, directExecutor());
                });
        joinQuietly(lockUser, Duration.ofSeconds(5));
        rethrowIfPresent(errorRef);
        assertTerminated(lockUser);
        assertThat(canceller.isAlive()).isTrue();
      } finally {
        releaseAction.countDown();
        joinQuietly(canceller, Duration.ofSeconds(5));
        if (lockUser != null) {
          joinQuietly(lockUser, Duration.ofSeconds(5));
        }
      }
      rethrowIfPresent(errorRef);
      assertTerminated(canceller);
      future.markTerminated();
    }
  }

  @Test
  public void cancel_preservesPreExistingInterruptAcrossDirectListenableFutureListener()
      throws Exception {
    // Direct ListenableFuture listener clearing Thread.interrupted() must not swallow caller
    // interruption during cancel() or cancelAndAwaitTermination().
    StrandsFutureImpl<String> directCancel = new StrandsFutureImpl<>();
    AtomicBoolean listenerSawAndClearedInterrupt = new AtomicBoolean();
    directCancel.addListener(
        () -> listenerSawAndClearedInterrupt.set(Thread.interrupted()), directExecutor());
    Thread.currentThread().interrupt();
    try {
      assertThat(directCancel.cancel(false)).isTrue();
      assertThat(listenerSawAndClearedInterrupt.get()).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Direct ListenableFuture listener clearing Thread.interrupted() and throwing an Error must
    // still restore caller interruption via cancel()'s try/finally.
    StrandsFutureImpl<String> directCancelError = new StrandsFutureImpl<>();
    AssertionError listenerBoom = new AssertionError("direct-listener-boom");
    directCancelError.addListener(
        () -> {
          var _ = Thread.interrupted();
          throw listenerBoom;
        },
        directExecutor());
    Thread.currentThread().interrupt();
    try {
      AssertionError thrownError =
          assertThrows(AssertionError.class, () -> directCancelError.cancel(false));
      assertThat(thrownError).isSameInstanceAs(listenerBoom);
      assertThat(directCancelError.isCancelled()).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    StrandsFutureImpl<String> unbounded = new StrandsFutureImpl<>();
    AtomicBoolean unboundedCancelActionRan = new AtomicBoolean();
    unbounded.setCancelAction(() -> unboundedCancelActionRan.set(true));
    unbounded.addListener(
        () -> {
          var _ = Thread.interrupted();
        },
        directExecutor());
    Thread.currentThread().interrupt();
    try {
      assertThrows(InterruptedException.class, unbounded::cancelAndAwaitTermination);
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
      assertThat(unbounded.isCancelled()).isTrue();
      assertThat(unboundedCancelActionRan.get()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Uninterrupted caller whose cancelAction self-interrupts must still observe the interrupt
    // across a directExecutor() listener that clears Thread.interrupted(), including when another
    // direct listener calls cancel() re-entrantly.
    StrandsFutureImpl<String> selfInterrupting = new StrandsFutureImpl<>();
    AtomicBoolean selfInterruptListenerWiped = new AtomicBoolean();
    selfInterrupting.setCancelAction(() -> Thread.currentThread().interrupt());
    selfInterrupting.addListener(
        () -> {
          selfInterrupting.cancel(/* mayInterruptIfRunning= */ false);
          selfInterruptListenerWiped.set(Thread.interrupted());
        },
        directExecutor());
    try {
      assertThrows(InterruptedException.class, selfInterrupting::cancelAndAwaitTermination);
      assertThat(selfInterruptListenerWiped.get()).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
      assertThat(selfInterrupting.isCancelled()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Sub-second 1ns timeout exercises the non-zero fast path (killing isZero() truncation
    // mutants).
    StrandsFutureImpl<String> bounded = new StrandsFutureImpl<>();
    AtomicBoolean boundedCancelActionRan = new AtomicBoolean();
    bounded.setCancelAction(() -> boundedCancelActionRan.set(true));
    bounded.addListener(
        () -> {
          var _ = Thread.interrupted();
        },
        directExecutor());
    Duration oneNano = Duration.ofNanos(1);
    Thread.currentThread().interrupt();
    try {
      assertThrows(InterruptedException.class, () -> bounded.cancelAndAwaitTermination(oneNano));
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
      assertThat(bounded.isCancelled()).isTrue();
      assertThat(boundedCancelActionRan.get()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    StrandsFutureImpl<String> zeroTimeout = new StrandsFutureImpl<>();
    AtomicBoolean zeroCancelActionRan = new AtomicBoolean();
    zeroTimeout.setCancelAction(() -> zeroCancelActionRan.set(true));
    zeroTimeout.addListener(
        () -> {
          var _ = Thread.interrupted();
        },
        directExecutor());
    Thread.currentThread().interrupt();
    try {
      assertThat(zeroTimeout.cancelAndAwaitTermination(Duration.ZERO)).isFalse();
      assertThat(zeroTimeout.isCancelled()).isTrue();
      assertThat(zeroCancelActionRan.get()).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  @Test
  public void
      cancelAction_andTerminationListeners_isolateRuntimeErrorsInterruptsAndHostileToString() {
    // Late setCancelAction isolates RuntimeException, Error, and restores sneaky interrupt.
    StrandsFutureImpl<String> lateRuntime = new StrandsFutureImpl<>();
    assertThat(lateRuntime.cancel(false)).isTrue();
    AtomicInteger lateRuntimeCalls = new AtomicInteger();
    lateRuntime.setCancelAction(() -> {
      lateRuntimeCalls.incrementAndGet();
      throw new IllegalStateException("late cancel runtime");
    });
    assertThat(lateRuntimeCalls.get()).isEqualTo(1);
    assertThat(lateRuntime.hasRetainedCancelAction()).isFalse();

    StrandsFutureImpl<String> lateError = new StrandsFutureImpl<>();
    assertThat(lateError.cancel(false)).isTrue();
    AtomicInteger lateErrorCalls = new AtomicInteger();
    lateError.setCancelAction(() -> {
      lateErrorCalls.incrementAndGet();
      throw new AssertionError("late cancel error");
    });
    assertThat(lateErrorCalls.get()).isEqualTo(1);
    assertThat(lateError.hasRetainedCancelAction()).isFalse();

    StrandsFutureImpl<String> lateInterrupt = new StrandsFutureImpl<>();
    assertThat(lateInterrupt.cancel(false)).isTrue();
    try {
      lateInterrupt.setCancelAction(() -> {
        throw Exceptions.sneakyThrow(new InterruptedException("cancel int"));
      });
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Late setCancelAction preserves pre-existing interrupt status even if the action clears it.
    StrandsFutureImpl<String> latePreInterrupted = new StrandsFutureImpl<>();
    assertThat(latePreInterrupted.cancel(false)).isTrue();
    AtomicBoolean lateCleared = new AtomicBoolean();
    Thread.currentThread().interrupt();
    try {
      latePreInterrupted.setCancelAction(() -> lateCleared.set(Thread.interrupted()));
      assertThat(lateCleared.get()).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Pre-installed throwing cancelAction (RuntimeException and Error) is isolated and preserves
    // caller's pre-existing interrupt status before ListenableFuture listeners run.
    for (Throwable toThrow :
        new Throwable[] {
          new IllegalStateException("pre-installed runtime"),
          new AssertionError("pre-installed error")
        }) {
      StrandsFutureImpl<String> future = new StrandsFutureImpl<>();
      AtomicBoolean listenableSawInterrupt = new AtomicBoolean();
      AtomicInteger calls = new AtomicInteger();
      future.setCancelAction(() -> {
        calls.incrementAndGet();
        var _ = Thread.interrupted();
        throw Exceptions.sneakyThrow(toThrow);
      });
      future.addListener(
          () -> listenableSawInterrupt.set(Thread.currentThread().isInterrupted()),
          directExecutor());
      Thread.currentThread().interrupt();
      try {
        assertThat(future.cancel(false)).isTrue();
        assertThat(calls.get()).isEqualTo(1);
        assertThat(listenableSawInterrupt.get()).isTrue();
        assertThat(Thread.currentThread().isInterrupted()).isTrue();
      } finally {
        var _ = Thread.interrupted();
      }
    }

    // Listener dispatch isolates executor RuntimeException, executor Error, listener Error,
    // hostile Throwable getMessage(), and sneaky InterruptedException without aborting later
    // listeners, and logs without calling toString() on the listener or executor.
    //
    // The toString() checks only mean something while the dispatch-failure log statement actually
    // formats its arguments, and that statement is rate-limited per JVM. This is therefore the
    // only place in this class that lets a dispatch failure reach the real logger, and the
    // hostile listener and executor are the first to do so; a dispatch failure logged earlier in
    // the same JVM by another test would trip the rate limit and fail the failureFormatted control
    // below.
    StrandsFutureImpl<String> dispatchFuture = new StrandsFutureImpl<>();
    List<String> dispatchOrder = new ArrayList<>();
    AtomicInteger hostileListenerCalls = new AtomicInteger();
    AtomicInteger hostileExecutorCalls = new AtomicInteger();
    AtomicInteger rejectingExecutorCalls = new AtomicInteger();
    AtomicInteger finalListenerRuns = new AtomicInteger();
    AtomicBoolean listenerToStringCalled = new AtomicBoolean();
    AtomicBoolean executorToStringCalled = new AtomicBoolean();
    AtomicBoolean failureFormatted = new AtomicBoolean();
    Runnable hostileToStringListener =
        new Runnable() {
          @Override
          public void run() {
            hostileListenerCalls.incrementAndGet();
            dispatchOrder.add("hostile-listener");
            throw new AssertionError("listener error");
          }

          @Override
          public String toString() {
            listenerToStringCalled.set(true);
            throw new AssertionError("hostile listener toString");
          }
        };
    Executor hostileToStringExecutor =
        new Executor() {
          @Override
          public void execute(Runnable command) {
            hostileExecutorCalls.incrementAndGet();
            dispatchOrder.add("hostile-executor");
            throw new AssertionError("executor error") {
              @Override
              public String getMessage() {
                failureFormatted.set(true);
                throw new AssertionError("hostile executor throwable getMessage");
              }
            };
          }

          @Override
          public String toString() {
            executorToStringCalled.set(true);
            throw new AssertionError("hostile executor toString");
          }
        };
    dispatchFuture.addTerminationListener(hostileToStringListener, hostileToStringExecutor);
    dispatchFuture.addTerminationListener(hostileToStringListener, directExecutor());
    dispatchFuture.addTerminationListener(
        () -> {},
        ignored -> {
          rejectingExecutorCalls.incrementAndGet();
          dispatchOrder.add("rejecting-executor");
          throw new IllegalStateException("executor rejected");
        });
    dispatchFuture.addTerminationListener(
        () -> {
          dispatchOrder.add("interrupting-listener");
          throw Exceptions.sneakyThrow(new InterruptedException("listener int"));
        },
        directExecutor());
    dispatchFuture.addTerminationListener(
        () -> {
          finalListenerRuns.incrementAndGet();
          dispatchOrder.add("final-listener");
        },
        directExecutor());
    try {
      assertThat(dispatchFuture.completeWithValue("done")).isTrue();
      assertThat(hostileExecutorCalls.get()).isEqualTo(1);
      assertThat(hostileListenerCalls.get()).isEqualTo(1);
      assertThat(rejectingExecutorCalls.get()).isEqualTo(1);
      assertThat(finalListenerRuns.get()).isEqualTo(1);
      // Positive control: the log statement really did format this failure, so the two
      // toString() checks below are checking something.
      assertThat(failureFormatted.get()).isTrue();
      assertThat(listenerToStringCalled.get()).isFalse();
      assertThat(executorToStringCalled.get()).isFalse();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
    // Failures do not disturb FIFO dispatch of the remaining listeners.
    assertThat(dispatchOrder)
        .containsExactly(
            "hostile-executor",
            "hostile-listener",
            "rejecting-executor",
            "interrupting-listener",
            "final-listener")
        .inOrder();

    // A listener added after termination is dispatched immediately under the same isolation.
    AtomicInteger lateListenerCalls = new AtomicInteger();
    dispatchFuture.addTerminationListener(
        () -> {
          lateListenerCalls.incrementAndGet();
          throw new IllegalStateException("late listener runtime");
        },
        directExecutor());
    dispatchFuture.addTerminationListener(
        () -> {
          lateListenerCalls.incrementAndGet();
          throw new AssertionError("late listener error");
        },
        directExecutor());
    AtomicInteger lateRejectingExecutorCalls = new AtomicInteger();
    dispatchFuture.addTerminationListener(
        () -> {},
        ignored -> {
          lateRejectingExecutorCalls.incrementAndGet();
          throw new IllegalStateException("late executor rejected");
        });
    assertThat(lateListenerCalls.get()).isEqualTo(2);
    assertThat(lateRejectingExecutorCalls.get()).isEqualTo(1);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
    try {
      dispatchFuture.addTerminationListener(
          () -> {
            throw Exceptions.sneakyThrow(new InterruptedException("late listener int"));
          },
          directExecutor());
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
    // A pre-existing interrupt survives a late listener that clears it and then throws.
    Thread.currentThread().interrupt();
    try {
      dispatchFuture.addTerminationListener(
          () -> {
            var _ = Thread.interrupted();
            throw new IllegalStateException("late listener clears interrupt");
          },
          directExecutor());
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  @Test
  public void runIsolated_isolatesActionAndLoggerFailuresAndPreservesInterrupt() {
    // These cases inject the logger, so they do not depend on the rate-limited real one.

    // The logger receives exactly what the action threw, and a normal return logs nothing.
    RuntimeException actionFailure = new RuntimeException("action failure");
    List<Throwable> logged = new ArrayList<>();
    StrandsFutureImpl.runIsolated(
        () -> {
          throw actionFailure;
        },
        logged::add);
    StrandsFutureImpl.runIsolated(() -> {}, logged::add);
    assertThat(logged).containsExactly(actionFailure);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    // Action sets interrupt then throws; hostile logger clears it and throws an Error.
    try {
      StrandsFutureImpl.runIsolated(
          () -> {
            Thread.currentThread().interrupt();
            throw new RuntimeException("set-int-then-throw");
          },
          failure -> {
            var _ = Thread.interrupted();
            throw new AssertionError("hostile logger");
          });
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Action throws on a clean thread; logger sneaky-throws InterruptedException.
    try {
      StrandsFutureImpl.runIsolated(
          () -> {
            throw new RuntimeException("throw");
          },
          failure -> {
            throw Exceptions.sneakyThrow(new InterruptedException("logger ie"));
          });
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Action sneaky-throws InterruptedException; the interrupt is restored after logging.
    try {
      StrandsFutureImpl.runIsolated(
          () -> {
            throw Exceptions.sneakyThrow(new InterruptedException("action ie"));
          },
          failure -> {});
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Nothing interrupts and the logger throws a non-interruption failure: the thread stays
    // uninterrupted whether that failure is an Error or a RuntimeException.
    StrandsFutureImpl.runIsolated(
        () -> {
          throw new RuntimeException("throw");
        },
        failure -> {
          throw new AssertionError("logger error");
        });
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
    StrandsFutureImpl.runIsolated(
        () -> {
          throw new RuntimeException("throw");
        },
        failure -> {
          throw new IllegalStateException("logger runtime failure");
        });
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
  }

  @Test
  public void
      validation_rejectsNullAndNegativeArgumentsWithParameterNamesBeforeAndAfterTermination() {
    StrandsFutureImpl<String> future = new StrandsFutureImpl<>();
    AtomicInteger cancelActionRuns = new AtomicInteger();
    future.setCancelAction(cancelActionRuns::incrementAndGet);
    Duration negative = Duration.ofNanos(-1);
    Executor direct = directExecutor();

    assertNullParam("timeout", () -> future.awaitTermination(null));
    IllegalArgumentException awaitNeg =
        assertThrows(IllegalArgumentException.class, () -> future.awaitTermination(negative));
    assertThat(awaitNeg).hasMessageThat().contains("non-negative");
    assertNullParam("timeout", () -> future.cancelAndAwaitTermination(null));
    IllegalArgumentException cancelNeg =
        assertThrows(
            IllegalArgumentException.class, () -> future.cancelAndAwaitTermination(negative));
    assertThat(cancelNeg).hasMessageThat().contains("non-negative");
    assertThat(future.isCancelled()).isFalse();
    assertThat(cancelActionRuns.get()).isEqualTo(0);

    // Pre-interrupted argument validation still fails synchronously with NPE/IAE without clearing
    // interrupt status or initiating cancellation ([CORE-SCOPE-7]).
    Thread.currentThread().interrupt();
    try {
      assertNullParam("timeout", () -> future.awaitTermination(null));
      assertThrows(IllegalArgumentException.class, () -> future.awaitTermination(negative));
      assertNullParam("timeout", () -> future.cancelAndAwaitTermination(null));
      assertThrows(
          IllegalArgumentException.class, () -> future.cancelAndAwaitTermination(negative));
      assertThat(future.isCancelled()).isFalse();
      assertThat(cancelActionRuns.get()).isEqualTo(0);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    assertNullParam("listener", () -> future.addTerminationListener(null, direct));
    assertNullParam("executor", () -> future.addTerminationListener(() -> {}, null));
    assertNullParam("action", () -> future.setCancelAction(null));
    assertNullParam("cause", () -> future.completeWithException(null));

    // Argument validation still rejects invalid args after termination ([CORE-SCOPE-7]).
    assertThat(future.completeWithValue("done")).isTrue();
    assertNullParam("timeout", () -> future.awaitTermination(null));
    assertThrows(IllegalArgumentException.class, () -> future.awaitTermination(negative));
    assertNullParam("timeout", () -> future.cancelAndAwaitTermination(null));
    assertThrows(IllegalArgumentException.class, () -> future.cancelAndAwaitTermination(negative));
    assertNullParam("listener", () -> future.addTerminationListener(null, direct));
    assertNullParam("executor", () -> future.addTerminationListener(() -> {}, null));
    assertNullParam("action", () -> future.setCancelAction(null));
    assertNullParam("cause", () -> future.completeWithException(null));

    // completeWithException after non-cancelled completion returns false without mutating cause.
    IOException postValueRoot = new IOException("post-value-root");
    IOException postValueSuppressed = new IOException("post-value-suppressed");
    FailedTaskException postValueFte = new FailedTaskException(postValueRoot);
    postValueFte.addSuppressed(postValueSuppressed);
    assertThat(future.completeWithException(postValueFte)).isFalse();
    assertThat(postValueRoot.getSuppressed()).isEmpty();
  }

  @Test
  public void awaitTermination_preInterruptedAndSubSecondTimeoutsBehaveCorrectly()
      throws Exception {
    StrandsFutureImpl<String> timedOut = new StrandsFutureImpl<>();
    AtomicInteger timedOutCancelCalls = new AtomicInteger();
    timedOut.setCancelAction(timedOutCancelCalls::incrementAndGet);
    assertThat(timedOut.awaitTermination(Duration.ofNanos(1))).isFalse();
    assertThat(timedOut.awaitTermination(Duration.ofMillis(5))).isFalse();
    assertThat(timedOut.isCancelled()).isFalse();
    assertThat(timedOutCancelCalls.get()).isEqualTo(0);

    // Pre-interrupted non-terminated Duration.ZERO returns false without clearing interrupt.
    Thread.currentThread().interrupt();
    try {
      assertThat(timedOut.awaitTermination(Duration.ZERO)).isFalse();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Pre-interrupted await clears interrupted status and throws InterruptedException without
    // initiating cancellation ([CORE-SCOPE-7]).
    Thread.currentThread().interrupt();
    try {
      assertThrows(InterruptedException.class, timedOut::awaitTermination);
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
      assertThat(timedOut.isCancelled()).isFalse();
      assertThat(timedOutCancelCalls.get()).isEqualTo(0);
    } finally {
      var _ = Thread.interrupted();
    }

    Duration oneNano = Duration.ofNanos(1);
    Thread.currentThread().interrupt();
    try {
      assertThrows(InterruptedException.class, () -> timedOut.awaitTermination(oneNano));
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
      assertThat(timedOut.isCancelled()).isFalse();
      assertThat(timedOutCancelCalls.get()).isEqualTo(0);
    } finally {
      var _ = Thread.interrupted();
    }

    // Positive-timeout cancelAndAwaitTermination returns false when termination does not arrive
    // in time, while leaving cancellation in effect, and returns true once terminated.
    StrandsFutureImpl<String> cancelTimedOut = new StrandsFutureImpl<>();
    AtomicInteger cancelTimedOutRuns = new AtomicInteger();
    cancelTimedOut.setCancelAction(cancelTimedOutRuns::incrementAndGet);
    assertThat(cancelTimedOut.cancelAndAwaitTermination(Duration.ofMillis(5))).isFalse();
    assertThat(cancelTimedOut.isCancelled()).isTrue();
    assertThat(cancelTimedOutRuns.get()).isEqualTo(1);
    cancelTimedOut.markTerminated();
    assertThat(cancelTimedOut.cancelAndAwaitTermination(Duration.ofMillis(5))).isTrue();
    assertThat(cancelTimedOutRuns.get()).isEqualTo(1);
  }

  @Test
  public void awaitTermination_midWaitInterruptionAndBoundedUnblock() throws Exception {
    // Mid-wait interruption on both unbounded and bounded waits clears interrupt and throws
    // without initiating cancellation ([CORE-SCOPE-7]).
    StrandsFutureImpl<String> interruptedFuture = new StrandsFutureImpl<>();
    AtomicInteger interruptedCancelCalls = new AtomicInteger();
    interruptedFuture.setCancelAction(interruptedCancelCalls::incrementAndGet);
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();
    AtomicBoolean unboundedInterrupted = new AtomicBoolean();
    AtomicBoolean boundedInterrupted = new AtomicBoolean();

    Thread unboundedWaiter =
        startDaemon(
            workerError,
            () -> {
              assertThrows(InterruptedException.class, interruptedFuture::awaitTermination);
              assertThat(Thread.currentThread().isInterrupted()).isFalse();
              unboundedInterrupted.set(true);
            });
    Thread boundedWaiter =
        startDaemon(
            workerError,
            () -> {
              assertThrows(
                  InterruptedException.class,
                  () -> interruptedFuture.awaitTermination(Duration.ofSeconds(30)));
              assertThat(Thread.currentThread().isInterrupted()).isFalse();
              boundedInterrupted.set(true);
            });
    try {
      awaitThreadState(unboundedWaiter, Thread.State.WAITING, workerError);
      awaitThreadState(boundedWaiter, Thread.State.TIMED_WAITING, workerError);
      assertThat(interruptedFuture.hasRetainedTerminationState()).isTrue();
      unboundedWaiter.interrupt();
      boundedWaiter.interrupt();
      // Join both waiters BEFORE markTerminated() so an uninterruptible wait cannot pass.
      joinQuietly(unboundedWaiter);
      joinQuietly(boundedWaiter);
      assertTerminated(unboundedWaiter);
      assertTerminated(boundedWaiter);
      assertThat(interruptedFuture.awaitTermination(Duration.ZERO)).isFalse();
      assertThat(interruptedFuture.isCancelled()).isFalse();
      assertThat(interruptedCancelCalls.get()).isEqualTo(0);
    } finally {
      interruptedFuture.markTerminated();
      unboundedWaiter.interrupt();
      boundedWaiter.interrupt();
      joinQuietly(unboundedWaiter);
      joinQuietly(boundedWaiter);
    }
    rethrowIfPresent(workerError);
    assertThat(unboundedInterrupted.get()).isTrue();
    assertThat(boundedInterrupted.get()).isTrue();
    assertThat(interruptedFuture.hasRetainedTerminationState()).isFalse();

    // Positive bounded awaitTermination parks in TIMED_WAITING, does not initiate cancellation,
    // and returns true promptly once markTerminated() runs.
    StrandsFutureImpl<String> unblockedFuture = new StrandsFutureImpl<>();
    AtomicInteger unblockedCancelCalls = new AtomicInteger();
    unblockedFuture.setCancelAction(unblockedCancelCalls::incrementAndGet);
    AtomicBoolean boundedResult = new AtomicBoolean();
    Thread boundedUnblockWaiter =
        startDaemon(
            workerError,
            () -> boundedResult.set(unblockedFuture.awaitTermination(Duration.ofSeconds(30))));
    try {
      awaitThreadState(boundedUnblockWaiter, Thread.State.TIMED_WAITING, workerError);
      assertThat(unblockedFuture.hasRetainedTerminationState()).isTrue();
      assertThat(unblockedFuture.isCancelled()).isFalse();
      assertThat(unblockedCancelCalls.get()).isEqualTo(0);
      unblockedFuture.markTerminated();
      joinQuietly(boundedUnblockWaiter);
      assertTerminated(boundedUnblockWaiter);
    } finally {
      unblockedFuture.markTerminated();
      joinQuietly(boundedUnblockWaiter);
    }
    rethrowIfPresent(workerError);
    assertThat(boundedResult.get()).isTrue();
    assertThat(unblockedFuture.isCancelled()).isFalse();
    assertThat(unblockedCancelCalls.get()).isEqualTo(0);
    assertThat(unblockedFuture.hasRetainedTerminationState()).isFalse();
  }

  @Test
  public void markTerminated_unblocksWaitersBeforeTerminationListenersFinish() throws Exception {
    StrandsFutureImpl<String> future = new StrandsFutureImpl<>();
    AtomicInteger cancelCalls = new AtomicInteger();
    future.setCancelAction(cancelCalls::incrementAndGet);
    CountDownLatch listenerEntered = new CountDownLatch(1);
    CountDownLatch allowListenerExit = new CountDownLatch(1);
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();

    future.addTerminationListener(
        () ->
            runCapturing(
                workerError,
                () -> {
                  listenerEntered.countDown();
                  assertThat(allowListenerExit.await(10, SECONDS)).isTrue();
                }),
        directExecutor());

    AtomicBoolean waiterReturned = new AtomicBoolean();
    Thread waiter =
        startDaemon(
            workerError,
            () -> {
              future.awaitTermination();
              waiterReturned.set(true);
            });
    Thread terminator = null;
    try {
      awaitThreadState(waiter, Thread.State.WAITING, workerError);
      terminator = startDaemon(workerError, future::markTerminated);
      if (!listenerEntered.await(5, SECONDS)) {
        rethrowIfPresent(workerError);
        throw new AssertionError("Termination listener did not start");
      }
      // Waiter must unblock before the blocking termination listener exits (using a strictly
      // shorter join bound than allowListenerExit so a listener-before-unblock regression fails
      // directly on assertTerminated(waiter)).
      joinQuietly(waiter, Duration.ofSeconds(2));
      assertTerminated(waiter);
      rethrowIfPresent(workerError);
      assertThat(waiterReturned.get()).isTrue();
    } finally {
      allowListenerExit.countDown();
      future.markTerminated();
      joinQuietly(waiter);
      if (terminator != null) {
        joinQuietly(terminator);
      }
    }
    if (terminator != null) {
      assertTerminated(terminator);
    }
    rethrowIfPresent(workerError);
    assertThat(future.isCancelled()).isFalse();
    assertThat(cancelCalls.get()).isEqualTo(0);
  }

  @Test
  public void cancelAndAwaitTermination_saturatingDurationAndConcurrentWaiterUnblock()
      throws Exception {
    // Saturating duration (> Long.MAX_VALUE nanos) and concurrent waiter unblock: gate
    // markTerminated() so both threads deterministically park on terminationLatch (exercising
    // NANOSECONDS.convert saturation and latch wakeup) and verify in-flight invariants.
    StrandsFutureImpl<String> concurrent = new StrandsFutureImpl<>();
    CountDownLatch cancelTriggered = new CountDownLatch(1);
    CountDownLatch allowTerminate = new CountDownLatch(1);
    AtomicReference<@Nullable Throwable> asyncError = new AtomicReference<>();
    AtomicReference<@Nullable Thread> terminatorThread = new AtomicReference<>();

    concurrent.setCancelAction(() -> {
      cancelTriggered.countDown();
      terminatorThread.set(
          startDaemon(
              asyncError,
              () -> {
                assertThat(allowTerminate.await(5, SECONDS)).isTrue();
                concurrent.markTerminated();
              }));
    });

    AtomicBoolean waiterDone = new AtomicBoolean();
    Thread waiter =
        startDaemon(
            asyncError,
            () -> {
              concurrent.awaitTermination();
              waiterDone.set(true);
            });

    AtomicBoolean saturatingResult = new AtomicBoolean();
    Thread saturatingCaller =
        startDaemon(
            asyncError,
            () ->
                saturatingResult.set(
                    concurrent.cancelAndAwaitTermination(Duration.ofSeconds(Long.MAX_VALUE))));

    try {
      if (!cancelTriggered.await(5, SECONDS)) {
        rethrowIfPresent(asyncError);
        throw new AssertionError("Timed out waiting for cancelTriggered");
      }
      awaitThreadState(waiter, Thread.State.WAITING, asyncError);
      awaitThreadState(saturatingCaller, Thread.State.TIMED_WAITING, asyncError);

      assertThat(concurrent.isCancelled()).isTrue();
      assertThat(concurrent.awaitTermination(Duration.ZERO)).isFalse();
      assertThat(waiterDone.get()).isFalse();

      // Release the terminator thread inside try so it performs the happy-path markTerminated().
      allowTerminate.countDown();
      joinQuietly(saturatingCaller);
      joinQuietly(waiter);
      Thread terminator = terminatorThread.get();
      assertThat(terminator).isNotNull();
      joinQuietly(terminator);
      assertTerminated(saturatingCaller);
      assertTerminated(waiter);
      assertTerminated(terminator);
    } finally {
      allowTerminate.countDown();
      concurrent.markTerminated();
      joinQuietly(saturatingCaller);
      joinQuietly(waiter);
      Thread terminator = terminatorThread.get();
      if (terminator != null) {
        joinQuietly(terminator);
      }
    }
    rethrowIfPresent(asyncError);
    assertThat(saturatingResult.get()).isTrue();
    assertThat(waiterDone.get()).isTrue();

    // Unbounded cancelAndAwaitTermination() blocks in WAITING until async markTerminated() runs.
    StrandsFutureImpl<String> unboundedAsync = new StrandsFutureImpl<>();
    CountDownLatch unboundedCancelTriggered = new CountDownLatch(1);
    CountDownLatch allowUnboundedTerminate = new CountDownLatch(1);
    AtomicReference<@Nullable Thread> unboundedTerminatorRef = new AtomicReference<>();
    unboundedAsync.setCancelAction(() -> {
      unboundedCancelTriggered.countDown();
      unboundedTerminatorRef.set(
          startDaemon(
              asyncError,
              () -> {
                assertThat(allowUnboundedTerminate.await(5, SECONDS)).isTrue();
                unboundedAsync.markTerminated();
              }));
    });
    AtomicBoolean unboundedDone = new AtomicBoolean();
    Thread unboundedCaller =
        startDaemon(
            asyncError,
            () -> {
              unboundedAsync.cancelAndAwaitTermination();
              unboundedDone.set(true);
            });
    try {
      if (!unboundedCancelTriggered.await(5, SECONDS)) {
        rethrowIfPresent(asyncError);
        throw new AssertionError("Timed out waiting for unboundedCancelTriggered");
      }
      awaitThreadState(unboundedCaller, Thread.State.WAITING, asyncError);
      assertThat(unboundedAsync.isCancelled()).isTrue();
      assertThat(unboundedAsync.awaitTermination(Duration.ZERO)).isFalse();
      assertThat(unboundedDone.get()).isFalse();

      allowUnboundedTerminate.countDown();
      joinQuietly(unboundedCaller);
      Thread unboundedTerminator = unboundedTerminatorRef.get();
      assertThat(unboundedTerminator).isNotNull();
      joinQuietly(unboundedTerminator);
      assertTerminated(unboundedCaller);
      assertTerminated(unboundedTerminator);
    } finally {
      allowUnboundedTerminate.countDown();
      unboundedAsync.markTerminated();
      joinQuietly(unboundedCaller);
      Thread unboundedTerminator = unboundedTerminatorRef.get();
      if (unboundedTerminator != null) {
        joinQuietly(unboundedTerminator);
      }
    }
    rethrowIfPresent(asyncError);
    assertThat(unboundedDone.get()).isTrue();
  }

  @Test
  public void concurrentRaces_cancelActionTerminationListenersAndWaiters() throws Exception {
    for (int round = 0; round < 30; round++) {
      // 1. cancel() vs setCancelAction(): action runs once and is not retained.
      StrandsFutureImpl<String> cancelRace = new StrandsFutureImpl<>();
      AtomicInteger cancelRuns = new AtomicInteger();
      runBarrierRace(
          () -> cancelRace.cancel(/* mayInterruptIfRunning= */ false),
          () -> cancelRace.setCancelAction(cancelRuns::incrementAndGet));
      assertThat(cancelRuns.get()).isEqualTo(1);
      assertThat(cancelRace.hasRetainedCancelAction()).isFalse();
      cancelRace.markTerminated();

      // 2. completeWithValue() vs setCancelAction(): action never runs and is not retained.
      StrandsFutureImpl<String> completeRace = new StrandsFutureImpl<>();
      AtomicInteger completeCancelRuns = new AtomicInteger();
      runBarrierRace(
          () -> completeRace.completeWithValue("done"),
          () -> completeRace.setCancelAction(completeCancelRuns::incrementAndGet));
      assertThat(completeCancelRuns.get()).isEqualTo(0);
      assertThat(completeRace.hasRetainedCancelAction()).isFalse();

      // 3. cancel() vs markTerminated() with pre-installed cancelAction: at most one run, never
      // retained, and late setCancelAction after completion never runs.
      StrandsFutureImpl<String> cancelVsTerminate = new StrandsFutureImpl<>();
      AtomicInteger cancelVsTerminateRuns = new AtomicInteger();
      cancelVsTerminate.setCancelAction(cancelVsTerminateRuns::incrementAndGet);
      runBarrierRace(
          () -> cancelVsTerminate.cancel(/* mayInterruptIfRunning= */ false),
          cancelVsTerminate::markTerminated);
      assertThat(cancelVsTerminateRuns.get()).isAtMost(1);
      assertThat(cancelVsTerminate.hasRetainedCancelAction()).isFalse();
      AtomicInteger postTerminateRuns = new AtomicInteger();
      cancelVsTerminate.setCancelAction(postTerminateRuns::incrementAndGet);
      assertThat(postTerminateRuns.get()).isEqualTo(0);

      // 4. markTerminated() vs addTerminationListener(): listener executes exactly once.
      StrandsFutureImpl<String> listenerRace = new StrandsFutureImpl<>();
      AtomicInteger listenerRuns = new AtomicInteger();
      runBarrierRace(
          listenerRace::markTerminated,
          () ->
              listenerRace.addTerminationListener(listenerRuns::incrementAndGet, directExecutor()));
      assertThat(listenerRuns.get()).isEqualTo(1);
      assertThat(listenerRace.hasRetainedTerminationState()).isFalse();

      // 5. markTerminated() vs unbounded and bounded awaitTermination(): waiters always unblock
      // (running unbounded await on the worker thread so a missed wakeup fails in 5s, not timeout).
      StrandsFutureImpl<String> awaitRace = new StrandsFutureImpl<>();
      AtomicBoolean awaitCompleted = new AtomicBoolean();
      runBarrierRace(
          () -> {
            awaitRace.awaitTermination();
            awaitCompleted.set(true);
          },
          awaitRace::markTerminated);
      assertThat(awaitCompleted.get()).isTrue();
      assertThat(awaitRace.hasRetainedTerminationState()).isFalse();

      StrandsFutureImpl<String> boundedAwaitRace = new StrandsFutureImpl<>();
      AtomicBoolean boundedAwaitResult = new AtomicBoolean();
      runBarrierRace(
          () -> boundedAwaitResult.set(boundedAwaitRace.awaitTermination(Duration.ofSeconds(5))),
          boundedAwaitRace::markTerminated);
      assertThat(boundedAwaitResult.get()).isTrue();
      assertThat(boundedAwaitRace.hasRetainedTerminationState()).isFalse();

      // 6. Already-cancelled setCancelAction() vs markTerminated(): never throws ISE, runs <= 1.
      StrandsFutureImpl<String> cancelledTerminateRace = new StrandsFutureImpl<>();
      assertThat(cancelledTerminateRace.cancel(false)).isTrue();
      AtomicInteger cancelledTerminateRuns = new AtomicInteger();
      runBarrierRace(
          cancelledTerminateRace::markTerminated,
          () -> cancelledTerminateRace.setCancelAction(cancelledTerminateRuns::incrementAndGet));
      assertThat(cancelledTerminateRuns.get()).isAtMost(1);
      assertThat(cancelledTerminateRace.hasRetainedCancelAction()).isFalse();

      // 7. Already-cancelled concurrent setCancelAction() vs setCancelAction(): exactly one runs
      // and the other throws IllegalStateException.
      StrandsFutureImpl<String> duplicateCancelledRace = new StrandsFutureImpl<>();
      assertThat(duplicateCancelledRace.cancel(false)).isTrue();
      AtomicInteger dupCancelledRuns = new AtomicInteger();
      AtomicInteger dupCancelledIse = new AtomicInteger();
      ThrowingRunnable installOnce =
          () -> {
            try {
              duplicateCancelledRace.setCancelAction(dupCancelledRuns::incrementAndGet);
            } catch (IllegalStateException expected) {
              assertThat(expected).hasMessageThat().contains("cancelAction already installed");
              dupCancelledIse.incrementAndGet();
            }
          };
      runBarrierRace(installOnce, installOnce);
      assertThat(dupCancelledRuns.get()).isEqualTo(1);
      assertThat(dupCancelledIse.get()).isEqualTo(1);
      duplicateCancelledRace.markTerminated();

      // 8. completeWithValue() vs get() -> awaitTermination(Duration.ZERO): closes the window
      // between AbstractFuture.releaseWaiters() and afterDone().
      StrandsFutureImpl<String> windowRace = new StrandsFutureImpl<>();
      AtomicBoolean zeroObservedTerminated = new AtomicBoolean();
      runBarrierRace(
          () -> {
            assertThat(windowRace.get(5, SECONDS)).isEqualTo("done");
            zeroObservedTerminated.set(windowRace.awaitTermination(Duration.ZERO));
          },
          () -> windowRace.completeWithValue("done"));
      assertThat(zeroObservedTerminated.get()).isTrue();
    }
  }

  @Test
  public void reentrantCancelActionAndTerminationListener_doNotDeadlockAndRunExactlyOnce()
      throws Exception {
    StrandsFutureImpl<String> cancelFuture = new StrandsFutureImpl<>();
    AtomicBoolean reentrantCancelReturnedFalse = new AtomicBoolean();
    cancelFuture.setCancelAction(() -> {
      reentrantCancelReturnedFalse.set(!cancelFuture.cancel(false));
      cancelFuture.markTerminated();
    });
    cancelFuture.cancelAndAwaitTermination();
    assertThat(reentrantCancelReturnedFalse.get()).isTrue();
    assertThat(cancelFuture.awaitTermination(Duration.ZERO)).isTrue();

    StrandsFutureImpl<String> listenerFuture = new StrandsFutureImpl<>();
    AtomicInteger nestedListenerRuns = new AtomicInteger();
    AtomicReference<@Nullable String> observedValue = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> listenerError = new AtomicReference<>();
    listenerFuture.addTerminationListener(
        () ->
            runCapturing(
                listenerError,
                () -> {
                  listenerFuture.awaitTermination();
                  observedValue.set(listenerFuture.get());
                  listenerFuture.addTerminationListener(
                      nestedListenerRuns::incrementAndGet, directExecutor());
                }),
        directExecutor());
    assertThat(listenerFuture.completeWithValue("reentrant-ok")).isTrue();
    rethrowIfPresent(listenerError);
    assertThat(observedValue.get()).isEqualTo("reentrant-ok");
    assertThat(nestedListenerRuns.get()).isEqualTo(1);

    // Reentrant termination listener on a cancelled + markTerminated() future observes
    // terminated == true immediately (does not deadlock on awaitTermination or drop nested
    // listeners).
    StrandsFutureImpl<String> cancelledListenerFuture = new StrandsFutureImpl<>();
    AtomicInteger cancelledNestedRuns = new AtomicInteger();
    AtomicBoolean observedZeroTerminated = new AtomicBoolean();
    AtomicReference<@Nullable Throwable> cancelledListenerError = new AtomicReference<>();
    cancelledListenerFuture.addTerminationListener(
        () ->
            runCapturing(
                cancelledListenerError,
                () -> {
                  observedZeroTerminated.set(
                      cancelledListenerFuture.awaitTermination(Duration.ZERO));
                  cancelledListenerFuture.awaitTermination();
                  cancelledListenerFuture.addTerminationListener(
                      cancelledNestedRuns::incrementAndGet, directExecutor());
                }),
        directExecutor());
    assertThat(cancelledListenerFuture.cancel(false)).isTrue();
    cancelledListenerFuture.markTerminated();
    rethrowIfPresent(cancelledListenerError);
    assertThat(observedZeroTerminated.get()).isTrue();
    assertThat(cancelledNestedRuns.get()).isEqualTo(1);
  }

  private static void assertNullParam(String paramName, ThrowingRunnable action) {
    NullPointerException npe = assertThrows(NullPointerException.class, action);
    assertThat(npe).hasMessageThat().isEqualTo(paramName);
  }

  private static void runCapturing(
      AtomicReference<@Nullable Throwable> errorRef, ThrowingRunnable action) {
    try {
      action.run();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      errorRef.compareAndSet(null, e);
    } catch (Throwable t) {
      errorRef.compareAndSet(null, t);
    }
  }

  private static Thread startDaemon(
      AtomicReference<@Nullable Throwable> errorRef, ThrowingRunnable action) {
    return Thread.ofPlatform().daemon(true).start(() -> runCapturing(errorRef, action));
  }

  private static void runBarrierRace(ThrowingRunnable workerAction, ThrowingRunnable mainAction)
      throws Exception {
    CyclicBarrier barrier = new CyclicBarrier(2);
    AtomicReference<@Nullable Throwable> errorRef = new AtomicReference<>();
    Thread worker =
        Thread.ofVirtual()
            .start(() ->
                runCapturing(
                    errorRef,
                    () -> {
                      barrier.await(5, SECONDS);
                      workerAction.run();
                    }));
    boolean interrupted = false;
    try {
      barrier.await(5, SECONDS);
      mainAction.run();
    } catch (Throwable t) {
      if (t instanceof InterruptedException) {
        interrupted = true;
      }
      errorRef.compareAndSet(null, t);
      worker.interrupt();
    } finally {
      joinQuietly(worker);
      if (worker.isAlive()) {
        worker.interrupt();
        joinQuietly(worker, Duration.ofSeconds(1));
      }
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
    rethrowIfPresent(errorRef);
    assertTerminated(worker);
  }

  private static void joinQuietly(Thread thread) {
    joinQuietly(thread, Duration.ofSeconds(5));
  }

  private static void joinQuietly(Thread thread, Duration timeout) {
    boolean interrupted = false;
    long deadline = System.nanoTime() + timeout.toNanos();
    try {
      while (true) {
        long remainingNanos = deadline - System.nanoTime();
        if (remainingNanos <= 0) {
          return;
        }
        try {
          if (thread.join(Duration.ofNanos(remainingNanos))) {
            return;
          }
        } catch (InterruptedException e) {
          interrupted = true;
        }
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private static void assertTerminated(Thread thread) {
    assertThat(thread.isAlive()).isFalse();
  }

  private static void rethrowIfPresent(AtomicReference<@Nullable Throwable> errorRef) {
    Throwable err = errorRef.get();
    if (err != null) {
      throw new AssertionError("Worker failed", err);
    }
  }

  private static void awaitThreadState(
      Thread thread, Thread.State expectedState, AtomicReference<@Nullable Throwable> errorRef) {
    long startNanos = System.nanoTime();
    long timeoutNanos = Duration.ofSeconds(5).toNanos();
    while (thread.isAlive() && (System.nanoTime() - startNanos) < timeoutNanos) {
      if (thread.getState() == expectedState) {
        return;
      }
      LockSupport.parkNanos(100_000L);
    }
    rethrowIfPresent(errorRef);
    assertThat(thread.getState()).isEqualTo(expectedState);
  }
}
