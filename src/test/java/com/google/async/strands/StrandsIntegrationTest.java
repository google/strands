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

import static com.google.async.strands.Strands.async;
import static com.google.async.strands.Strands.compose;
import static com.google.async.strands.Strands.launch;
import static com.google.async.strands.Strands.scope;
import static com.google.async.strands.Strands.toStrand;
import static com.google.async.strands.testing.StrandsAsserts.assertStrandFails;
import static com.google.common.truth.Truth.assertThat;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import com.google.async.strands.testing.StrandsRule;
import com.google.async.strands.testing.StrandsRule.InStrand;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.SettableFuture;
import com.google.common.util.concurrent.Uninterruptibles;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@InStrand
@RunWith(JUnit4.class)
public class StrandsIntegrationTest {

  @Rule public final StrandsRule strands = StrandsRule.create();

  @Test
  public void firstSuccessful_withMultipleCandidates_returnsFastest() throws Exception {
    var a =
        async(() -> {
          new CountDownLatch(1).await();
          return 1;
        });
    var b =
        async(() -> {
          new CountDownLatch(1).await();
          return 2;
        });
    var c = async(() -> 3);

    int result = compose(a, b, c).firstSuccessful().await();

    assertThat(result).isEqualTo(3);
    assertThat(a.awaitResult().isFailed()).isTrue();
    assertThat(b.awaitResult().isFailed()).isTrue();
    assertThat(a.state()).isEqualTo(Strand.State.CANCELLED);
    assertThat(b.state()).isEqualTo(Strand.State.CANCELLED);
  }

  @Test
  public void scope_withAsync_succeeds() throws Exception {
    int result =
        scope(() -> {
          var s1 = async(() -> 1);
          var s2 = async(() -> 3);
          return s1.await() + s2.await();
        });

    assertThat(result).isEqualTo(4);
  }

  @Test
  public void scope_bodyThrows_propagatesExactInstanceUnwrapped() {
    IllegalArgumentException argBoom = new IllegalArgumentException("failed");
    IllegalArgumentException caughtArg =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                scope(() -> {
                  throw argBoom;
                }));
    assertThat(caughtArg).isSameInstanceAs(argBoom);

    InterruptedException interruptBoom = new InterruptedException("body interrupted");
    InterruptedException caughtInterrupt =
        assertThrows(
            InterruptedException.class,
            () ->
                scope(() -> {
                  throw interruptBoom;
                }));
    assertThat(caughtInterrupt).isSameInstanceAs(interruptBoom);
  }

  @Test
  public void firstSuccessful_allCandidatesFail_failsWithFirstFailure() {
    RuntimeException aException = new RuntimeException("a failed");
    RuntimeException bException = new RuntimeException("b failed");
    CountDownLatch aFailed = new CountDownLatch(1);
    Strand<Integer> a =
        Strands.<Integer>async(() -> {
          try {
            throw aException;
          } finally {
            aFailed.countDown();
          }
        });
    Strand<Integer> b =
        Strands.<Integer>async(() -> {
          assertThat(aFailed.await(5, SECONDS)).isTrue();
          throw bException;
        });

    RuntimeException e =
        assertStrandFails(RuntimeException.class, () -> compose(a, b).firstSuccessful().await());

    assertThat(e).isSameInstanceAs(aException);
    assertThat(e.getSuppressed()).asList().containsExactly(bException);
    assertThat(a.state()).isEqualTo(Strand.State.FAILED);
    assertThat(b.state()).isEqualTo(Strand.State.FAILED);
  }

  @Test
  public void firstSuccessful_oneFailsBeforeSuccess_returnsSuccess() throws Exception {
    AtomicReference<Strand<Integer>> aRef = new AtomicReference<>();
    AtomicReference<Strand<Integer>> bRef = new AtomicReference<>();
    CountDownLatch aFailed = new CountDownLatch(1);

    int result =
        scope(() -> {
          Strand<Integer> a =
              Strands.<Integer>async(() -> {
                try {
                  throw new RuntimeException("a failed");
                } finally {
                  aFailed.countDown();
                }
              });
          aRef.set(a);
          Strand<Integer> b =
              async(() -> {
                assertThat(aFailed.await(5, SECONDS)).isTrue();
                return 1;
              });
          bRef.set(b);
          return compose(a, b).firstSuccessful().await();
        });

    assertThat(result).isEqualTo(1);
    assertThat(aRef.get().state()).isEqualTo(Strand.State.FAILED);
    assertThat(bRef.get().state()).isEqualTo(Strand.State.SUCCEEDED);
  }

  @Test
  public void firstSuccessful_cancel_strandIsCancelled() throws Exception {
    var s1 =
        async(() -> {
          new CountDownLatch(1).await();
          return 1;
        });
    var firstStrand = compose(s1).firstSuccessful();
    firstStrand.cancel();

    assertStrandFails(CancellationException.class, firstStrand::await);

    assertThat(firstStrand.state()).isEqualTo(Strand.State.CANCELLED);
    assertThat(s1.awaitResult().isFailed()).isTrue();
    assertThat(s1.state()).isEqualTo(Strand.State.CANCELLED);
  }

  @Test
  public void async_nested_succeeds() throws Exception {
    var s1 = async(() -> 1);
    var s2 = async(() -> 3 + s1.await());

    int result = s2.await();

    assertThat(result).isEqualTo(4);
  }

  @Test
  public void firstSuccessful_candidateThrowsInterruptedException_strandFails() {
    InterruptedException expected = new InterruptedException("candidate interrupted");
    Strand<Integer> s1 =
        async(() -> {
          throw expected;
        });

    Strand<Integer> composed = compose(s1).firstSuccessful();
    InterruptedException thrown = assertStrandFails(InterruptedException.class, composed::await);

    assertThat(thrown).isSameInstanceAs(expected);
    assertThat(s1.state()).isEqualTo(Strand.State.FAILED);
    assertThat(composed.state()).isEqualTo(Strand.State.FAILED);
  }

  @Test
  public void toStrand_inFlightFuture_handlesSuccessFailureTimeoutInterruptedAndExternalCancel()
      throws Exception {
    SettableFuture<Integer> okFuture = SettableFuture.create();
    Strand<Integer> okStrand = toStrand(okFuture);
    awaitStrandRunning(okStrand);
    okFuture.set(7);
    assertThat(okStrand.await()).isEqualTo(7);
    assertThat(okStrand.state()).isEqualTo(Strand.State.SUCCEEDED);

    RuntimeException runtimeBoom = new RuntimeException("failed");
    SettableFuture<Integer> failFuture = SettableFuture.create();
    Strand<Integer> failStrand = toStrand(failFuture);
    awaitStrandRunning(failStrand);
    failFuture.setException(runtimeBoom);
    assertThat(assertStrandFails(RuntimeException.class, failStrand::await))
        .isSameInstanceAs(runtimeBoom);
    assertThat(failStrand.state()).isEqualTo(Strand.State.FAILED);

    TimeoutException timeoutBoom = new TimeoutException("timed out");
    SettableFuture<Integer> timeoutFuture = SettableFuture.create();
    Strand<Integer> timeoutStrand = toStrand(timeoutFuture);
    awaitStrandRunning(timeoutStrand);
    timeoutFuture.setException(timeoutBoom);
    assertThat(assertStrandFails(TimeoutException.class, timeoutStrand::await))
        .isSameInstanceAs(timeoutBoom);
    assertThat(timeoutStrand.state()).isEqualTo(Strand.State.FAILED);

    InterruptedException interruptBoom = new InterruptedException("future interrupted");
    SettableFuture<Integer> interruptFuture = SettableFuture.create();
    Strand<Integer> interruptStrand = toStrand(interruptFuture);
    awaitStrandRunning(interruptStrand);
    interruptFuture.setException(interruptBoom);
    assertThat(assertStrandFails(InterruptedException.class, interruptStrand::await))
        .isSameInstanceAs(interruptBoom);
    assertThat(interruptStrand.state()).isEqualTo(Strand.State.FAILED);

    SettableFuture<Integer> extCancelFuture = SettableFuture.create();
    Strand<Integer> extCancelStrand = toStrand(extCancelFuture);
    awaitStrandRunning(extCancelStrand);
    extCancelFuture.cancel(true);
    Result<Integer> extCancelResult = extCancelStrand.awaitResult();
    assertThat(extCancelResult.isFailed()).isTrue();
    assertThat(extCancelResult.failure()).isInstanceOf(CancellationException.class);
    assertThat(extCancelStrand.state()).isEqualTo(Strand.State.FAILED);
  }

  @Test
  public void toStrand_cancelFuture_interruptsRunningFutureTask() throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch interrupted = new CountDownLatch(1);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      var future =
          executor.submit(() -> {
            started.countDown();
            try {
              new CountDownLatch(1).await();
            } catch (InterruptedException e) {
              interrupted.countDown();
              throw e;
            }
            return 1;
          });

      assertThat(started.await(5, SECONDS)).isTrue();
      Strand<Integer> s1 = toStrand(future);
      s1.cancel();

      assertThat(interrupted.await(5, SECONDS)).isTrue();
      assertStrandFails(CancellationException.class, s1::await);
      assertThat(s1.state()).isEqualTo(Strand.State.CANCELLED);
      assertThat(future.isCancelled()).isTrue();
    } finally {
      executor.shutdownNow();
      assertThat(executor.awaitTermination(5, SECONDS)).isTrue();
    }
  }

  @Test
  public void async_mutableStateSharedAcrossStrands_isSerialized() throws Exception {
    // Using a plain int in an array to represent non-thread-safe mutable state.
    // If Strands did not provide a serialization guarantee, concurrent modification
    // of counter[0] across interleaved slices would lead to lost updates from race conditions.
    final int[] counter = new int[] {0};
    int incrementsPerStrand = 2000;
    int strandCount = 10;

    List<Strand<Void>> strandsList = new ArrayList<>();
    for (int i = 0; i < strandCount; i++) {
      strandsList.add(
          async(() -> {
            for (int j = 0; j < incrementsPerStrand; j++) {
              counter[0]++;
              if ((j & 63) == 0) {
                // Suspend between updates so strands genuinely interleave slices on the permit.
                LockSupport.parkNanos(1);
              }
            }
            return null;
          }));
    }
    for (Strand<Void> strand : strandsList) {
      strand.await();
    }

    assertThat(counter[0]).isEqualTo(strandCount * incrementsPerStrand);
  }

  @Test
  public void compose_iterableAndStreamOverloads_preserveCandidateOrderAndElements()
      throws Exception {
    Strand<Integer> a = async(() -> 10);
    Strand<Integer> b = async(() -> 20);
    Strand<Integer> c = async(() -> 30);
    assertThat(compose(ImmutableList.of(a, b, c)).allSuccessful().await())
        .containsExactly(10, 20, 30)
        .inOrder();

    Strand<String> x = async(() -> "x");
    Strand<String> y = async(() -> "y");
    Strand<String> z = async(() -> "z");
    assertThat(compose(Stream.of(x, y, z)).allSuccessful().await())
        .containsExactly("x", "y", "z")
        .inOrder();
  }

  @Test
  public void allSuccessful_cancel_strandIsCancelled() throws Exception {
    var s1 =
        async(() -> {
          new CountDownLatch(1).await();
          return 1;
        });
    var s2 =
        async(() -> {
          new CountDownLatch(1).await();
          return 1;
        });
    var strand = compose(s1, s2).allSuccessful();
    strand.cancel();

    assertStrandFails(CancellationException.class, strand::await);

    assertThat(strand.state()).isEqualTo(Strand.State.CANCELLED);
    assertThat(s1.awaitResult().isFailed()).isTrue();
    assertThat(s2.awaitResult().isFailed()).isTrue();
    assertThat(s1.state()).isEqualTo(Strand.State.CANCELLED);
    assertThat(s2.state()).isEqualTo(Strand.State.CANCELLED);
  }

  @Test
  public void compose_outOfScopeCandidate_throwsIllegalArgumentException() throws Exception {
    var strand = new AtomicReference<Strand<Integer>>(null);
    var _ =
        scope(() -> {
          strand.set(async(() -> 1).onScopeExitCancelAndDiscard());
          return 1;
        });
    Strand<Integer> outOfScopeCandidate = strand.get();
    assertThrows(IllegalArgumentException.class, () -> compose(outOfScopeCandidate));
  }

  // Conformance: [CORE-EXEC-4] [CORE-ENV-2]
  @Test
  public void concurrent_nestedTree_runsInParallelIsolatesCancelAndInheritsEnvDuringShutdown()
      throws Exception {
    // 1. True parallelism: nested Strands.concurrent() runs on an independent Execution Tree and
    // completes while the outer strand continuously holds its own Single-Execution Permit.
    // Supply a 2-thread backing pool so both trees have independent carriers even on single-core
    // test runners (StrandsRule uses a single-threaded carrier by default).
    ExecutorService parallelPool = Executors.newFixedThreadPool(2);
    try {
      Environment parallelEnv =
          Environment.configureOverlay()
              .backingExecutor(parallelPool)
              .overlay(Environment.defaultEnvironment());
      StrandsFuture<String> outerTree =
          Strands.concurrent(
              parallelEnv,
              () -> {
                StrandsFuture<String> parallelTree = Strands.concurrent(() -> "independent-tree");
                try {
                  long deadline = System.nanoTime() + SECONDS.toNanos(5);
                  while (!parallelTree.isDone() && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                  }
                  assertThat(parallelTree.isDone()).isTrue();
                  return parallelTree.get(5, SECONDS);
                } finally {
                  parallelTree.cancel(false);
                }
              });
      try {
        assertThat(outerTree.get(5, SECONDS)).isEqualTo("independent-tree");
      } finally {
        outerTree.cancel(false);
      }
    } finally {
      parallelPool.shutdownNow();
      assertThat(parallelPool.awaitTermination(5, SECONDS)).isTrue();
    }

    // 2. Independent cancellation: cancelling a nested StrandsFuture does not disturb the
    // enclosing scope's interrupt status or execution.
    CountDownLatch nestedStarted = new CountDownLatch(1);
    StrandsFuture<Integer> cancelledNested =
        Strands.concurrent(() -> {
          nestedStarted.countDown();
          new CountDownLatch(1).await();
          return 1;
        });
    try {
      assertThat(nestedStarted.await(5, SECONDS)).isTrue();
      assertThat(cancelledNested.cancel(false)).isTrue();
      assertThat(cancelledNested.awaitTermination(Duration.ofSeconds(5))).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
    } finally {
      cancelledNested.cancel(false);
    }

    // 3. Inheriting enclosing Environment from a Shutting Down scope (Strands.concurrent uses
    // Scope.isBound() rather than Scope.currentOpen()) + inline scope() preserving Logical
    // Context without re-invoking ContextPropagationOperator.apply() while child async() does.
    AtomicInteger applyCalls = new AtomicInteger();
    AtomicInteger scopeCreateEvents = new AtomicInteger();
    ContextPropagationOperator countingOp =
        task -> {
          applyCalls.incrementAndGet();
          return task;
        };
    Environment customEnv =
        Environment.configureOverlay()
            .eventListener(
                new EventListener() {
                  @Override
                  public void scopeCreate() {
                    scopeCreateEvents.incrementAndGet();
                  }
                })
            .overlay(
                new Environment() {
                  @Override
                  public Optional<ContextPropagationOperator> contextPropagationOperator() {
                    return Optional.of(countingOp);
                  }
                });

    AtomicReference<@Nullable StrandsFuture<String>> shutdownNestedRef = new AtomicReference<>();
    CountDownLatch childEntered = new CountDownLatch(1);
    StrandsFuture<String> customTree =
        Strands.concurrent(
            customEnv,
            () -> {
              // 1 apply() for root top-level scope.
              assertThat(applyCalls.get()).isEqualTo(1);
              String inlineVal =
                  scope(() -> {
                    // Inline scope() reuses calling VT's active context: zero extra apply() calls.
                    assertThat(applyCalls.get()).isEqualTo(1);
                    return async(() -> "child-captured").await();
                  });
              // Child async() captured context (+1 apply()).
              assertThat(applyCalls.get()).isEqualTo(2);

              var _ =
                  launch(() -> {
                        childEntered.countDown();
                        try {
                          new CountDownLatch(1).await();
                        } finally {
                          // Runs in Part 1.3 while enclosing scope is Shutting Down:
                          // Strands.concurrent(task) with no explicit Environment still inherits
                          // customEnv!
                          shutdownNestedRef.set(Strands.concurrent(() -> "inherited-in-shutdown"));
                        }
                      })
                      .onScopeExitCancelAndDiscard();
              assertThat(childEntered.await(5, SECONDS)).isTrue();
              return inlineVal;
            });
    try {
      assertThat(customTree.get(5, SECONDS)).isEqualTo("child-captured");
      StrandsFuture<String> shutdownNested = shutdownNestedRef.get();
      assertThat(shutdownNested).isNotNull();
      try {
        assertThat(shutdownNested.get(5, SECONDS)).isEqualTo("inherited-in-shutdown");
      } finally {
        shutdownNested.cancel(false);
      }
      // Root top-level (1) + inline child (1) + shutdown-spawned nested tree (1) = 3 scopeCreates.
      assertThat(scopeCreateEvents.get()).isEqualTo(3);
      // Root (1) + inline async child (1) + launch child (1) + nested tree root (1) = 4 apply().
      assertThat(applyCalls.get()).isEqualTo(4);
    } finally {
      customTree.cancel(false);
    }
  }

  @Test
  public void concurrent_cancelWithoutInterrupt_interruptsScope() throws Exception {
    CountDownLatch childStarted = new CountDownLatch(1);
    CountDownLatch childInterrupted = new CountDownLatch(1);

    StrandsFuture<Integer> future =
        Strands.concurrent(() -> {
          Strand<Integer> child =
              async(() -> {
                childStarted.countDown();
                try {
                  new CountDownLatch(1).await();
                  return 1;
                } catch (InterruptedException e) {
                  childInterrupted.countDown();
                  throw e;
                }
              });
          return child.await();
        });

    try {
      assertThat(childStarted.await(5, SECONDS)).isTrue();
      assertThat(future.cancel(false)).isTrue();
      assertThat(future.isCancelled()).isTrue();
      assertThat(childInterrupted.await(5, SECONDS)).isTrue();
      assertThat(future.awaitTermination(Duration.ofSeconds(5))).isTrue();
    } finally {
      future.cancel(false);
    }
  }

  // Conformance: [CORE-STRAND-3] [CORE-FAIL-1]
  @Test
  public void toStrand_alreadyDoneFuture_preservesExecutionExceptionSuppressedAndNullCause()
      throws Exception {
    IOException rootCause = new IOException("root-cause");
    RuntimeException wrapperSuppressed = new RuntimeException("wrapper-suppressed");
    ExecutionException wrapperWithSuppressed = new ExecutionException("outer", rootCause);
    wrapperWithSuppressed.addSuppressed(wrapperSuppressed);

    AtomicInteger getCallsWithSuppressed = new AtomicInteger();
    Future<String> doneWithSuppressed =
        doneThrowingFuture(
            /* cancelled= */ false,
            () -> {
              getCallsWithSuppressed.incrementAndGet();
              throw wrapperWithSuppressed;
            });

    Strand<String> s1 = toStrand(doneWithSuppressed);
    assertThat(s1.state()).isEqualTo(Strand.State.FAILED);
    assertThat(getCallsWithSuppressed.get()).isEqualTo(1);
    IOException caught1 = assertStrandFails(IOException.class, s1::await);
    assertThat(caught1).isSameInstanceAs(rootCause);
    assertThat(caught1.getSuppressed()).asList().containsExactly(wrapperSuppressed);

    RuntimeException nullCauseSuppressed = new RuntimeException("null-cause-suppressed");
    ExecutionException nullCauseWrapper = new ExecutionException("null-cause-msg", null);
    nullCauseWrapper.addSuppressed(nullCauseSuppressed);

    Future<String> doneWithNullCause =
        doneThrowingFuture(
            /* cancelled= */ false,
            () -> {
              throw nullCauseWrapper;
            });

    Strand<String> s2 = toStrand(doneWithNullCause);
    assertThat(s2.state()).isEqualTo(Strand.State.FAILED);
    ExecutionException caught2 = assertStrandFails(ExecutionException.class, s2::await);
    assertThat(caught2).isSameInstanceAs(nullCauseWrapper);
    assertThat(caught2.getMessage()).isEqualTo("null-cause-msg");
    assertThat(caught2.getSuppressed()).asList().containsExactly(nullCauseSuppressed);
  }

  // Conformance: [CORE-STRAND-3] [CORE-STRAND-1]
  @Test
  public void toStrand_alreadyDoneFuture_capturesDirectThrowCancelledDetailAndPreservesInterrupt()
      throws Exception {
    IllegalStateException directThrow = new IllegalStateException("direct-from-get");
    AtomicInteger directGetCalls = new AtomicInteger();
    Future<String> directThrowingFuture =
        doneThrowingFuture(
            /* cancelled= */ false,
            () -> {
              directGetCalls.incrementAndGet();
              throw directThrow;
            });

    Strand<String> s1 = toStrand(directThrowingFuture);
    assertThat(s1.state()).isEqualTo(Strand.State.FAILED);
    assertThat(directGetCalls.get()).isEqualTo(1);
    assertThat(assertStrandFails(IllegalStateException.class, s1::await))
        .isSameInstanceAs(directThrow);

    CancellationException detailedCancel = new CancellationException("upstream-reason");
    RuntimeException cancelMeta = new RuntimeException("cancel-meta");
    detailedCancel.addSuppressed(cancelMeta);
    AtomicInteger cancelGetCalls = new AtomicInteger();
    Future<String> cancelledFuture =
        doneThrowingFuture(
            /* cancelled= */ true,
            () -> {
              cancelGetCalls.incrementAndGet();
              throw detailedCancel;
            });

    Strand<String> s2 = toStrand(cancelledFuture);
    assertThat(s2.state()).isEqualTo(Strand.State.FAILED);
    assertThat(cancelGetCalls.get()).isEqualTo(1);
    CancellationException caughtCancel = assertStrandFails(CancellationException.class, s2::await);
    assertThat(caughtCancel).isSameInstanceAs(detailedCancel);
    assertThat(caughtCancel.getMessage()).isEqualTo("upstream-reason");
    assertThat(caughtCancel.getSuppressed()).asList().containsExactly(cancelMeta);

    // Pre-interrupted thread calling toStrand on an already-done Future preserves interrupt status.
    SettableFuture<String> doneValue = SettableFuture.create();
    doneValue.set("ok");
    Thread.currentThread().interrupt();
    try {
      Strand<String> s3 = toStrand(doneValue);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
      assertThat(s3.state()).isEqualTo(Strand.State.SUCCEEDED);
      assertThat(s3.observeResultNow().orElseThrow().value()).isEqualTo("ok");
    } finally {
      var _ = Thread.interrupted();
    }

    // Broken Future returning normally despite isCancelled() == true falls back to
    // State.FAILED(CancellationException) per [CORE-STRAND-3].
    Future<String> cancelledReturningNormally =
        doneThrowingFuture(/* cancelled= */ true, () -> "ignored");
    Strand<String> s4 = toStrand(cancelledReturningNormally);
    assertThat(s4.state()).isEqualTo(Strand.State.FAILED);
    assertStrandFails(CancellationException.class, s4::await);
  }

  // Conformance: [CORE-SCOPE-7] [CORE-EXEC-6] [CORE-FAIL-4]
  @Test
  public void externalCancelRacingInterruptedUnwinding_neverPollutesTerminationListenerInterrupt()
      throws Exception {
    AtomicBoolean listener1Interrupted = new AtomicBoolean(false);
    AtomicBoolean listener2Interrupted = new AtomicBoolean(false);
    int cancelHits = 0;

    for (int iter = 0; iter < 50; iter++) {
      CountDownLatch enteredBody = new CountDownLatch(1);
      CountDownLatch releaseBody = new CountDownLatch(1);
      CountDownLatch listenersDone = new CountDownLatch(2);
      StrandsFuture<String> future =
          Strands.concurrent(() -> {
            enteredBody.countDown();
            releaseBody.await();
            throw new InterruptedException("unwinding-ie");
          });
      future.addTerminationListener(
          () -> {
            if (Thread.currentThread().isInterrupted()) {
              listener1Interrupted.set(true);
            }
            listenersDone.countDown();
          },
          MoreExecutors.directExecutor());
      future.addTerminationListener(
          () -> {
            if (Thread.currentThread().isInterrupted()) {
              listener2Interrupted.set(true);
            }
            listenersDone.countDown();
          },
          MoreExecutors.directExecutor());

      try {
        assertThat(enteredBody.await(5, SECONDS)).isTrue();
        if (iter % 2 == 0) {
          releaseBody.countDown();
        }
        if (future.cancel(false)) {
          cancelHits++;
        }
      } finally {
        releaseBody.countDown();
      }
      assertThat(future.awaitTermination(Duration.ofSeconds(5))).isTrue();
      assertThat(listenersDone.await(5, SECONDS)).isTrue();
    }

    assertThat(cancelHits).isAtLeast(25);
    assertThat(listener1Interrupted.get()).isFalse();
    assertThat(listener2Interrupted.get()).isFalse();
  }

  // Conformance: [CORE-EXEC-2] [CORE-SCOPE-7]
  @Test
  public void strandsFuture_nonBlockingOperations_doNotYieldSingleExecutionPermitUnderContention()
      throws Exception {
    AtomicBoolean siblingRanDuringCall = new AtomicBoolean();
    AtomicBoolean inNonBlockingCall = new AtomicBoolean();
    AtomicBoolean loopDone = new AtomicBoolean();
    AtomicInteger siblingPolls = new AtomicInteger();
    AtomicInteger contenderCalls = new AtomicInteger();
    CountDownLatch contendersStarted = new CountDownLatch(4);
    CountDownLatch contenderHit = new CountDownLatch(1);
    CountDownLatch siblingStarted = new CountDownLatch(1);
    CountDownLatch stopContenders = new CountDownLatch(1);
    AtomicReference<StrandsFuture<String>> activeTarget = new AtomicReference<>();

    List<Thread> contenders = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      Thread t =
          Thread.ofPlatform()
              .daemon(true)
              .name("strands-future-contender-" + i)
              .start(() -> {
                contendersStarted.countDown();
                while (stopContenders.getCount() > 0) {
                  StrandsFuture<String> target = activeTarget.get();
                  if (target != null && !target.isDone()) {
                    target.addTerminationListener(() -> {}, MoreExecutors.directExecutor());
                    contenderCalls.incrementAndGet();
                    contenderHit.countDown();
                  }
                  LockSupport.parkNanos(1_000);
                }
              });
      contenders.add(t);
    }

    try {
      assertThat(contendersStarted.await(5, SECONDS)).isTrue();
      Strand<@Nullable Void> sibling =
          launch(() -> {
            while (!loopDone.get()) {
              siblingPolls.incrementAndGet();
              siblingStarted.countDown();
              if (inNonBlockingCall.get()) {
                siblingRanDuringCall.set(true);
              }
              LockSupport.parkNanos(1);
            }
          });
      assertThat(siblingStarted.await(5, SECONDS)).isTrue();

      for (int iter = 0; iter < 50; iter++) {
        CountDownLatch releasePeer = new CountDownLatch(1);
        StrandsFuture<String> peer =
            Strands.concurrent(() -> {
              releasePeer.await();
              return "done";
            });
        try {
          activeTarget.set(peer);
          if (iter == 0) {
            assertThat(contenderHit.await(5, SECONDS)).isTrue();
          }

          inNonBlockingCall.set(true);
          try {
            for (int j = 0; j < 20; j++) {
              peer.addTerminationListener(() -> {}, MoreExecutors.directExecutor());
            }
            if (iter % 2 == 0) {
              boolean _ = peer.cancelAndAwaitTermination(Duration.ZERO);
            } else {
              boolean _ = peer.cancel(false);
            }
          } finally {
            inNonBlockingCall.set(false);
          }
        } finally {
          releasePeer.countDown();
        }
        assertThat(peer.awaitTermination(Duration.ofSeconds(5))).isTrue();
      }
      loopDone.set(true);
      sibling.await();
    } finally {
      loopDone.set(true);
      stopContenders.countDown();
      for (Thread t : contenders) {
        Uninterruptibles.joinUninterruptibly(t, Duration.ofSeconds(5));
        assertThat(t.isAlive()).isFalse();
      }
    }

    assertThat(siblingPolls.get()).isGreaterThan(0);
    assertThat(contenderCalls.get()).isGreaterThan(0);
    assertThat(siblingRanDuringCall.get()).isFalse();
  }

  private static void awaitStrandRunning(Strand<?> strand) {
    long deadline = System.nanoTime() + SECONDS.toNanos(5);
    while (strand.state() != Strand.State.RUNNING && System.nanoTime() < deadline) {
      LockSupport.parkNanos(100_000L);
    }
    assertThat(strand.state()).isEqualTo(Strand.State.RUNNING);
  }

  @SuppressWarnings("ShouldNotSubclass") // Simulates custom Future for toStrand() contract tests.
  private static <T> Future<T> doneThrowingFuture(boolean cancelled, Callable<T> getBehavior) {
    return new Future<T>() {
      @Override
      public boolean cancel(boolean mayInterruptIfRunning) {
        return false;
      }

      @Override
      public boolean isCancelled() {
        return cancelled;
      }

      @Override
      public boolean isDone() {
        return true;
      }

      @Override
      public T get() throws InterruptedException, ExecutionException {
        try {
          return getBehavior.call();
        } catch (InterruptedException | ExecutionException | RuntimeException | Error e) {
          throw e;
        } catch (Exception e) {
          throw new ExecutionException(e);
        }
      }

      @Override
      public T get(long timeout, TimeUnit unit) throws InterruptedException, ExecutionException {
        return get();
      }
    };
  }
}
