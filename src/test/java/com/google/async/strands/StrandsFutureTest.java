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
    future.addTerminationListener(
        () -> {
          order.add("throwing");
          throw new RuntimeException("listener failure") {
            @Override
            public String toString() {
              throw new AssertionError("hostile throwable toString");
            }
          };
        },
        directExecutor());
    future.addTerminationListener(() -> order.add("third"), directExecutor());
    assertThat(future.hasRetainedTerminationState()).isTrue();

    assertThat(future.awaitTermination(Duration.ZERO)).isFalse();
    assertThat(future.completeWithValue("ok")).isTrue();
    assertThat(future.get()).isEqualTo("ok");
    assertThat(future.hasRetainedCancelAction()).isFalse();
    assertThat(future.hasRetainedTerminationState()).isFalse();
    assertThat(cancelCalls.get()).isEqualTo(0);
    assertThat(order).containsExactly("first", "throwing", "third").inOrder();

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

    // Late listener dispatches immediately once and preserves pre-existing interrupt status.
    AtomicInteger lateRuns = new AtomicInteger();
    Thread.currentThread().interrupt();
    try {
      future.addTerminationListener(
          () -> {
            var _ = Thread.interrupted();
            lateRuns.incrementAndGet();
          },
          directExecutor());
      assertThat(lateRuns.get()).isEqualTo(1);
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
    assertThat(assertThrows(ExecutionException.class, direct::get))
        .hasCauseThat()
        .isSameInstanceAs(boom);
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
    assertThat(assertThrows(ExecutionException.class, causelessEeFuture::get))
        .hasCauseThat()
        .isSameInstanceAs(causelessEe);

    // Errors propagate as ExecutionException causes.
    AssertionError fatal = new AssertionError("fatal-error");
    StrandsFutureImpl<String> errorFuture = new StrandsFutureImpl<>();
    assertThat(errorFuture.completeWithException(fatal)).isTrue();
    assertThat(assertThrows(ExecutionException.class, errorFuture::get))
        .hasCauseThat()
        .isSameInstanceAs(fatal);

    // Escaping CancellationException fails the future with ExecutionException, not isCancelled().
    StrandsFutureImpl<String> cancelledCauseFuture = new StrandsFutureImpl<>();
    CancellationException escapedCancel = new CancellationException("internal-cancel");
    assertThat(cancelledCauseFuture.completeWithException(escapedCancel)).isTrue();
    assertThat(cancelledCauseFuture.isDone()).isTrue();
    assertThat(cancelledCauseFuture.isCancelled()).isFalse();
    assertThat(assertThrows(ExecutionException.class, cancelledCauseFuture::get))
        .hasCauseThat()
        .isSameInstanceAs(escapedCancel);
    assertThat(cancelledCauseFuture.awaitTermination(Duration.ZERO)).isTrue();

    // Null cause is rejected with parameter name "cause".
    StrandsFutureImpl<String> nullCauseFuture = new StrandsFutureImpl<>();
    NullPointerException npe =
        assertThrows(NullPointerException.class, () -> nullCauseFuture.completeWithException(null));
    assertThat(npe).hasMessageThat().contains("cause");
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

    assertThat(assertThrows(AssertionError.class, () -> future.completeWithValue("value")))
        .isSameInstanceAs(listenableBoom);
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

    // Passing false still invokes cancelAction synchronously before ListenableFuture listeners.
    assertThat(future.cancel(/* mayInterruptIfRunning= */ false)).isTrue();
    assertThat(future.isCancelled()).isTrue();
    assertThat(future.hasRetainedCancelAction()).isFalse();
    assertThat(events).containsExactly("cancelAction", "futureListener").inOrder();
    assertThat(future.awaitTermination(Duration.ZERO)).isFalse();

    // Repeat cancel returns false and does not re-run cancelAction.
    assertThat(future.cancel(true)).isFalse();
    assertThat(future.cancel(false)).isFalse();

    // Lost completion race after cancel: completeWithException returns false without marking
    // terminated or mutating wrapper-carried causes, leaving the caller to escalate before calling
    // markTerminated().
    IOException lostRoot = new IOException("lost-root");
    IOException lostSuppressed = new IOException("lost-suppressed");
    FailedTaskException lostFte = new FailedTaskException(lostRoot);
    lostFte.addSuppressed(lostSuppressed);
    assertThat(future.completeWithException(lostFte)).isFalse();
    assertThat(lostRoot.getSuppressed()).isEmpty();
    assertThat(future.awaitTermination(Duration.ZERO)).isFalse();

    // markTerminated() unblocks termination and dispatches termination listeners once.
    future.markTerminated();
    future.markTerminated();
    assertThat(future.awaitTermination(Duration.ZERO)).isTrue();
    assertThat(future.hasRetainedTerminationState()).isFalse();
    assertThat(events)
        .containsExactly("cancelAction", "futureListener", "terminationListener")
        .inOrder();

    // completeWithValue after cancel marks terminated and returns false.
    StrandsFutureImpl<String> valueRace = new StrandsFutureImpl<>();
    assertThat(valueRace.cancel(true)).isTrue();
    assertThat(valueRace.awaitTermination(Duration.ZERO)).isFalse();
    assertThat(valueRace.completeWithValue("ignored")).isFalse();
    assertThat(valueRace.awaitTermination(Duration.ZERO)).isTrue();
  }

  @Test
  public void markTerminated_andSetCancelAction_preventPostTerminationRunsAndDuplicateInstall() {
    // Direct markTerminated() releases cancelAction, prevents subsequent cancel() from firing,
    // and keeps DONE_SENTINEL intact so a later setCancelAction() neither runs nor retains it.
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
      assertThat(assertThrows(AssertionError.class, () -> directCancelError.cancel(false)))
          .isSameInstanceAs(listenerBoom);
      assertThat(directCancelError.isCancelled()).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    StrandsFutureImpl<String> unbounded = new StrandsFutureImpl<>();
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
    } finally {
      var _ = Thread.interrupted();
    }

    StrandsFutureImpl<String> bounded = new StrandsFutureImpl<>();
    bounded.addListener(
        () -> {
          var _ = Thread.interrupted();
        },
        directExecutor());
    Duration oneSecond = Duration.ofSeconds(1);
    Thread.currentThread().interrupt();
    try {
      assertThrows(InterruptedException.class, () -> bounded.cancelAndAwaitTermination(oneSecond));
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
      assertThat(bounded.isCancelled()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    StrandsFutureImpl<String> zeroTimeout = new StrandsFutureImpl<>();
    zeroTimeout.addListener(
        () -> {
          var _ = Thread.interrupted();
        },
        directExecutor());
    Thread.currentThread().interrupt();
    try {
      assertThat(zeroTimeout.cancelAndAwaitTermination(Duration.ZERO)).isFalse();
      assertThat(zeroTimeout.isCancelled()).isTrue();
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

    // dispatchSingle isolates executor RuntimeException, executor Error, listener Error, hostile
    // Throwable/listener/executor toString() Errors, and sneaky InterruptedException without
    // aborting later listeners. Every first-hit throwing listener/executor in this test class uses
    // a hostile-toString() Throwable so Flogger's atMostEvery(1, MINUTES) token cannot self-mask
    // the inner catch regardless of JUnit method execution order.
    StrandsFutureImpl<String> dispatchFuture = new StrandsFutureImpl<>();
    AtomicInteger hostileExecutorCalls = new AtomicInteger();
    AtomicInteger rejectingExecutorCalls = new AtomicInteger();
    AtomicInteger finalListenerRuns = new AtomicInteger();
    Runnable hostileToStringListener =
        new Runnable() {
          @Override
          public void run() {
            throw new AssertionError("listener error") {
              @Override
              public String toString() {
                throw new AssertionError("hostile throwable toString");
              }
            };
          }

          @Override
          public String toString() {
            throw new AssertionError("hostile listener toString");
          }
        };
    Executor hostileToStringExecutor =
        new Executor() {
          @Override
          public void execute(Runnable command) {
            hostileExecutorCalls.incrementAndGet();
            throw new AssertionError("executor error") {
              @Override
              public String toString() {
                throw new AssertionError("hostile executor throwable toString");
              }
            };
          }

          @Override
          public String toString() {
            throw new AssertionError("hostile executor toString");
          }
        };
    dispatchFuture.addTerminationListener(hostileToStringListener, hostileToStringExecutor);
    dispatchFuture.addTerminationListener(hostileToStringListener, directExecutor());
    dispatchFuture.addTerminationListener(
        () -> {},
        ignored -> {
          rejectingExecutorCalls.incrementAndGet();
          throw new IllegalStateException("executor rejected");
        });
    dispatchFuture.addTerminationListener(
        () -> {
          throw Exceptions.sneakyThrow(new InterruptedException("listener int"));
        },
        directExecutor());
    dispatchFuture.addTerminationListener(finalListenerRuns::incrementAndGet, directExecutor());
    try {
      assertThat(dispatchFuture.completeWithValue("done")).isTrue();
      assertThat(hostileExecutorCalls.get()).isEqualTo(1);
      assertThat(rejectingExecutorCalls.get()).isEqualTo(1);
      assertThat(finalListenerRuns.get()).isEqualTo(1);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  @Test
  public void
      validation_rejectsNullAndNegativeArgumentsWithParameterNamesBeforeAndAfterTermination() {
    StrandsFutureImpl<String> future = new StrandsFutureImpl<>();
    Duration negative = Duration.ofNanos(-1);
    Executor direct = directExecutor();

    assertNullParam("timeout", () -> future.awaitTermination(null));
    assertThrows(IllegalArgumentException.class, () -> future.awaitTermination(negative));
    assertNullParam("timeout", () -> future.cancelAndAwaitTermination(null));
    assertThrows(IllegalArgumentException.class, () -> future.cancelAndAwaitTermination(negative));
    assertThat(future.isCancelled()).isFalse();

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

    // Pre-interrupted cancelAndAwaitTermination(Duration.ZERO) cancels, returns false, and
    // preserves caller's interrupt flag.
    StrandsFutureImpl<String> cancelZero = new StrandsFutureImpl<>();
    AtomicBoolean cancelZeroRan = new AtomicBoolean();
    cancelZero.setCancelAction(() -> cancelZeroRan.set(true));
    Thread.currentThread().interrupt();
    try {
      assertThat(cancelZero.cancelAndAwaitTermination(Duration.ZERO)).isFalse();
      assertThat(cancelZero.isCancelled()).isTrue();
      assertThat(cancelZeroRan.get()).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Pre-interrupted unbounded and sub-second bounded cancelAndAwaitTermination still cancel
    // before throwing (sub-second 1ns also kills toMillis()/toSeconds() == 0 mutants).
    StrandsFutureImpl<String> cancelUnbounded = new StrandsFutureImpl<>();
    AtomicBoolean unboundedCancelled = new AtomicBoolean();
    cancelUnbounded.setCancelAction(() -> unboundedCancelled.set(true));
    Thread.currentThread().interrupt();
    try {
      assertThrows(InterruptedException.class, cancelUnbounded::cancelAndAwaitTermination);
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
      assertThat(cancelUnbounded.isCancelled()).isTrue();
      assertThat(unboundedCancelled.get()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    StrandsFutureImpl<String> cancelBounded = new StrandsFutureImpl<>();
    AtomicBoolean boundedCancelled = new AtomicBoolean();
    cancelBounded.setCancelAction(() -> boundedCancelled.set(true));
    Thread.currentThread().interrupt();
    try {
      assertThrows(
          InterruptedException.class, () -> cancelBounded.cancelAndAwaitTermination(oneNano));
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
      assertThat(cancelBounded.isCancelled()).isTrue();
      assertThat(boundedCancelled.get()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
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
                  () -> interruptedFuture.awaitTermination(Duration.ofSeconds(5)));
              assertThat(Thread.currentThread().isInterrupted()).isFalse();
              boundedInterrupted.set(true);
            });
    try {
      awaitThreadState(unboundedWaiter, Thread.State.WAITING);
      awaitThreadState(boundedWaiter, Thread.State.TIMED_WAITING);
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
    assertTerminated(unboundedWaiter);
    assertTerminated(boundedWaiter);
    rethrowIfPresent(workerError);
    assertThat(unboundedInterrupted.get()).isTrue();
    assertThat(boundedInterrupted.get()).isTrue();
    assertThat(interruptedFuture.hasRetainedTerminationState()).isFalse();

    // Sub-second positive bounded awaitTermination parks in TIMED_WAITING (killing SECONDS.convert
    // truncation mutants), does not initiate cancellation, and returns true when markTerminated()
    // runs.
    StrandsFutureImpl<String> unblockedFuture = new StrandsFutureImpl<>();
    AtomicInteger unblockedCancelCalls = new AtomicInteger();
    unblockedFuture.setCancelAction(unblockedCancelCalls::incrementAndGet);
    AtomicBoolean boundedResult = new AtomicBoolean();
    Thread boundedUnblockWaiter =
        startDaemon(
            workerError,
            () -> boundedResult.set(unblockedFuture.awaitTermination(Duration.ofMillis(900))));
    try {
      awaitThreadState(boundedUnblockWaiter, Thread.State.TIMED_WAITING);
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
    assertTerminated(boundedUnblockWaiter);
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
                  assertThat(allowListenerExit.await(5, SECONDS)).isTrue();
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
      awaitThreadState(waiter, Thread.State.WAITING);
      terminator = startDaemon(workerError, future::markTerminated);
      assertThat(listenerEntered.await(5, SECONDS)).isTrue();
      // Waiter must unblock before the blocking termination listener exits.
      joinQuietly(waiter);
      assertTerminated(waiter);
      assertThat(waiterReturned.get()).isTrue();
    } finally {
      allowListenerExit.countDown();
      future.markTerminated();
      joinQuietly(waiter);
      if (terminator != null) {
        joinQuietly(terminator);
      }
    }
    assertTerminated(waiter);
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
      assertThat(cancelTriggered.await(5, SECONDS)).isTrue();
      awaitThreadState(waiter, Thread.State.WAITING);
      awaitThreadState(saturatingCaller, Thread.State.TIMED_WAITING);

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
    assertTerminated(saturatingCaller);
    assertTerminated(waiter);
    Thread terminator = terminatorThread.get();
    if (terminator != null) {
      assertTerminated(terminator);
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
      assertThat(unboundedCancelTriggered.await(5, SECONDS)).isTrue();
      awaitThreadState(unboundedCaller, Thread.State.WAITING);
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
    assertTerminated(unboundedCaller);
    Thread unboundedTerminator = unboundedTerminatorRef.get();
    if (unboundedTerminator != null) {
      assertTerminated(unboundedTerminator);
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
          () -> {
            var _ = cancelRace.cancel(false);
          },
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
          () -> {
            var _ = cancelVsTerminate.cancel(false);
          },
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

      // 5. markTerminated() vs awaitTermination(): waiter always unblocks and state clears.
      StrandsFutureImpl<String> awaitRace = new StrandsFutureImpl<>();
      AtomicBoolean awaitCompleted = new AtomicBoolean();
      runBarrierRace(
          awaitRace::markTerminated,
          () -> {
            awaitRace.awaitTermination();
            awaitCompleted.set(true);
          });
      assertThat(awaitCompleted.get()).isTrue();
      assertThat(awaitRace.hasRetainedTerminationState()).isFalse();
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
    assertThat(npe).hasMessageThat().contains(paramName);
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
    try {
      barrier.await(5, SECONDS);
      mainAction.run();
    } catch (Throwable t) {
      errorRef.compareAndSet(null, t);
      worker.interrupt();
    } finally {
      joinQuietly(worker);
    }
    assertTerminated(worker);
    rethrowIfPresent(errorRef);
  }

  private static void joinQuietly(Thread thread) throws InterruptedException {
    var _ = thread.join(Duration.ofSeconds(5));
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

  private static void awaitThreadState(Thread thread, Thread.State expectedState) {
    long startNanos = System.nanoTime();
    long timeoutNanos = Duration.ofSeconds(5).toNanos();
    while (thread.isAlive()
        && thread.getState() != expectedState
        && (System.nanoTime() - startNanos) < timeoutNanos) {
      LockSupport.parkNanos(100_000L);
    }
    assertThat(thread.getState()).isEqualTo(expectedState);
  }
}
