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
import static com.google.async.strands.Strands.scope;
import static com.google.async.strands.Strands.toStrand;
import static com.google.async.strands.testing.StrandsAsserts.assertStrandFails;
import static com.google.common.truth.Truth.assertThat;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import com.google.async.strands.testing.StrandsRule;
import com.google.async.strands.testing.StrandsRule.InStrand;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.SettableFuture;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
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
  public void async_singleStrand_succeeds() throws Exception {
    int result = async(() -> 1).await();

    assertThat(result).isEqualTo(1);
  }

  @Test
  public void async_multipleStrands_succeeds() throws Exception {
    var s1 = async(() -> 1);
    var s2 = async(() -> 3);

    int result = s1.await() + s2.await();

    assertThat(result).isEqualTo(4);
  }

  @Test
  public void await_withTimeout_throwsTimeoutException() {
    var s1 =
        async(() -> {
          Thread.sleep(20000);
          return 1;
        });

    assertStrandFails(
        TimeoutException.class, () -> s1.awaitCancellingAfter(Duration.ofMillis(100)));

    assertThat(s1.state()).isEqualTo(Strand.State.TIMED_OUT);
  }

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
  public void toStrand_withFuture_succeeds() throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      int result = toStrand(executor.submit(() -> 1)).await();
      assertThat(result).isEqualTo(1);
    } finally {
      executor.shutdownNow();
      assertThat(executor.awaitTermination(5, SECONDS)).isTrue();
    }
  }

  @Test
  public void scope_singleScope_succeeds() throws Exception {
    int result = scope(() -> 1);

    assertThat(result).isEqualTo(1);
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
  public void scope_nested_succeeds() throws Exception {
    int result =
        scope(() -> {
          return 1 + scope(() -> 2);
        });

    assertThat(result).isEqualTo(3);
  }

  @Test
  public void async_taskThrowsException_strandFails() {
    Strand<Integer> s1 =
        async(() -> {
          throw new RuntimeException("failed");
        });

    RuntimeException e = assertStrandFails(RuntimeException.class, s1::await);

    assertThat(e).hasMessageThat().isEqualTo("failed");
    assertThat(s1.state()).isEqualTo(Strand.State.FAILED);
  }

  @Test
  public void toStrand_futureThrowsException_strandFails() throws Exception {
    Callable<Integer> task =
        () -> {
          throw new RuntimeException("failed");
        };
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      var s1 = toStrand(executor.submit(task));

      RuntimeException e = assertStrandFails(RuntimeException.class, s1::await);

      assertThat(e).hasMessageThat().isEqualTo("failed");
      assertThat(s1.state()).isEqualTo(Strand.State.FAILED);
    } finally {
      executor.shutdownNow();
      assertThat(executor.awaitTermination(5, SECONDS)).isTrue();
    }
  }

  @Test
  public void scope_taskThrowsException_throwsExceptionDirectly() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            scope(() -> {
              throw new IllegalArgumentException("failed");
            }));
  }

  @Test
  public void async_cancel_strandIsCancelled() {
    var s1 =
        async(() -> {
          Thread.sleep(20000);
          return 1;
        });
    s1.cancel();

    assertStrandFails(CancellationException.class, s1::await);

    assertThat(s1.state()).isEqualTo(Strand.State.CANCELLED);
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
  public void firstSuccessful_withOneCandidate_succeeds() throws Exception {
    int result =
        scope(() -> {
          var s1 = async(() -> 1);
          return compose(s1).firstSuccessful().await();
        });

    assertThat(result).isEqualTo(1);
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
  public void scope_asyncTimesOut_propagatesTimeoutException() {
    AtomicReference<Strand<Integer>> s1Ref = new AtomicReference<>();

    assertStrandFails(
        TimeoutException.class,
        () ->
            scope(() -> {
              var s1 =
                  async(() -> {
                    Thread.sleep(20000);
                    return 1;
                  });
              s1Ref.set(s1);
              return s1.awaitCancellingAfter(Duration.ofMillis(100));
            }));

    assertThat(s1Ref.get().state()).isEqualTo(Strand.State.TIMED_OUT);
  }

  @Test
  public void async_withScope_succeeds() throws Exception {
    int result =
        async(() -> {
              return scope(() -> 1);
            })
            .await();

    assertThat(result).isEqualTo(1);
  }

  @Test
  public void async_nested_succeeds() throws Exception {
    var s1 = async(() -> 1);
    var s2 = async(() -> 3 + s1.await());

    int result = s2.await();

    assertThat(result).isEqualTo(4);
  }

  @Test
  public void await_withTimeout_succeedsBeforeTimeout() throws Exception {
    var s1 = async(() -> 1);

    int result = s1.awaitCancellingAfter(Duration.ofSeconds(1));

    assertThat(result).isEqualTo(1);
  }

  @Test
  public void scope_taskThrowsInterruptedException_propagatesException() {
    assertThrows(
        InterruptedException.class,
        () ->
            scope(() -> {
              throw new InterruptedException();
            }));
  }

  @Test
  public void async_taskThrowsInterruptedException_strandFails() {
    InterruptedException expected = new InterruptedException("task interrupted");
    Strand<Integer> s1 =
        async(() -> {
          throw expected;
        });

    InterruptedException thrown = assertStrandFails(InterruptedException.class, s1::await);

    assertThat(thrown).isSameInstanceAs(expected);
    assertThat(s1.state()).isEqualTo(Strand.State.FAILED);
  }

  @Test
  public void await_threadInterrupted_throwsInterruptedException() throws Exception {
    CountDownLatch childStarted = new CountDownLatch(1);
    CountDownLatch latch = new CountDownLatch(1);
    AtomicReference<Thread> threadRef = new AtomicReference<>();
    AtomicBoolean interruptBitClearedOnCatch = new AtomicBoolean(false);
    AtomicBoolean childStillRunningOnCatch = new AtomicBoolean(false);

    StrandsFuture<Integer> result =
        Strands.concurrent(() -> {
          threadRef.set(Thread.currentThread());
          Strand<Integer> child =
              async(() -> {
                childStarted.countDown();
                latch.await();
                return 1;
              });
          try {
            return child.await();
          } catch (InterruptedException e) {
            interruptBitClearedOnCatch.set(!Thread.currentThread().isInterrupted());
            childStillRunningOnCatch.set(child.state() == Strand.State.RUNNING);
            throw e;
          }
        });

    try {
      assertThat(childStarted.await(5, SECONDS)).isTrue();
      Thread strandThread = threadRef.get();
      assertThat(strandThread).isNotNull();
      // Wait until the top-level strand thread is parked inside child.await().
      long deadline = System.nanoTime() + SECONDS.toNanos(5);
      while (strandThread.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
        LockSupport.parkNanos(100_000L);
      }
      assertThat(strandThread.getState()).isEqualTo(Thread.State.WAITING);
      strandThread.interrupt();

      ExecutionException e = assertThrows(ExecutionException.class, () -> result.get(5, SECONDS));
      assertThat(e).hasCauseThat().isInstanceOf(InterruptedException.class);
      assertThat(interruptBitClearedOnCatch.get()).isTrue();
      assertThat(childStillRunningOnCatch.get()).isTrue();
    } finally {
      latch.countDown();
    }
  }

  @Test
  public void firstSuccessful_candidateThrowsInterruptedException_strandFails() {
    Strand<Integer> s1 =
        async(() -> {
          throw new InterruptedException();
        });

    assertStrandFails(InterruptedException.class, () -> compose(s1).firstSuccessful().await());

    assertThat(s1.state()).isEqualTo(Strand.State.FAILED);
  }

  @Test
  public void scope_exitWithActiveChildStrands_interruptsChildren() throws Exception {
    AtomicReference<Strand<Void>> s1Ref = new AtomicReference<>();
    CountDownLatch childStarted = new CountDownLatch(1);
    AtomicBoolean childInterrupted = new AtomicBoolean(false);

    var _ =
        scope(() -> {
          Strand<Void> child =
              async(() -> {
                childStarted.countDown();
                try {
                  new CountDownLatch(1).await();
                  return null;
                } catch (InterruptedException e) {
                  childInterrupted.set(true);
                  throw e;
                }
              });
          s1Ref.set(child);
          assertThat(childStarted.await(5, SECONDS)).isTrue();
          return 1;
        });

    assertThat(childInterrupted.get()).isTrue();
    assertThat(s1Ref.get().state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
  }

  @Test
  public void toStrand_cancelFuture_cancelsFuture() {
    SettableFuture<Integer> future = SettableFuture.create();
    Strand<Integer> s1 = toStrand(future);
    s1.cancel();

    assertStrandFails(CancellationException.class, s1::await);

    assertThat(s1.state()).isEqualTo(Strand.State.CANCELLED);
    assertThat(future.isCancelled()).isTrue();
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
  public void toStrand_runningFutureExternallyCancelled_transitionsToFailed() throws Exception {
    SettableFuture<Integer> future = SettableFuture.create();
    Strand<Integer> s1 = toStrand(future);
    future.cancel(true);

    Result<Integer> result = s1.awaitResult();
    assertThat(result.isFailed()).isTrue();
    assertThat(result.failure()).isInstanceOf(CancellationException.class);
    assertThat(s1.state()).isEqualTo(Strand.State.FAILED);
  }

  @Test
  public void toStrand_runningFutureFailsWithTimeoutException_transitionsToFailed()
      throws Exception {
    SettableFuture<Integer> future = SettableFuture.create();
    Strand<Integer> s1 = toStrand(future);
    future.setException(new TimeoutException("timed out"));

    Result<Integer> result = s1.awaitResult();
    assertThat(result.isFailed()).isTrue();
    assertThat(result.failure()).isInstanceOf(TimeoutException.class);
    assertThat(s1.state()).isEqualTo(Strand.State.FAILED);
  }

  @Test
  public void toStrand_futureThrowsInterruptedException_strandFails() throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      var s1 =
          toStrand(
              executor.submit(
                  (Callable<Integer>)
                      () -> {
                        throw new InterruptedException();
                      }));

      assertStrandFails(InterruptedException.class, s1::await);

      assertThat(s1.state()).isEqualTo(Strand.State.FAILED);
    } finally {
      executor.shutdownNow();
      assertThat(executor.awaitTermination(5, SECONDS)).isTrue();
    }
  }

  @Test
  public void async_mutableStateSharedAcrossStrands_isSerialized() throws Exception {
    // Using a plain int in an array to represent non-thread-safe mutable state.
    // If Strands did not provide a serialization guarantee, concurrent modification
    // of counter[0] would lead to lost updates from first conditions.
    final int[] counter = new int[] {0};
    int incrementsPerStrand = 10000;
    int strandCount = 10;

    List<Strand<Void>> strandsList = new ArrayList<>();
    for (int i = 0; i < strandCount; i++) {
      strandsList.add(
          async(() -> {
            for (int j = 0; j < incrementsPerStrand; j++) {
              counter[0]++;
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
  public void allSuccessful_withMultipleCandidates_succeeds() throws Exception {
    var a = async(() -> 1);
    var b = async(() -> 2);
    var c = async(() -> 3);

    Stream<Integer> result = compose(a, b, c).allSuccessful().await();

    assertThat(result).containsExactly(1, 2, 3).inOrder();
  }

  @Test
  public void allSuccessful_withOneCandidate_succeeds() throws Exception {
    var s1 = async(() -> 1);

    Stream<Integer> result = compose(s1).allSuccessful().await();

    assertThat(result).containsExactly(1);
  }

  @Test
  public void allSuccessful_oneFails_failsWithFirstFailure() throws Exception {
    CountDownLatch bStarted = new CountDownLatch(1);
    Strand<Integer> a =
        Strands.<Integer>async(() -> {
          assertThat(bStarted.await(5, SECONDS)).isTrue();
          throw new RuntimeException("a failed");
        });
    Strand<Integer> b =
        async(() -> {
          bStarted.countDown();
          new CountDownLatch(1).await();
          return 2;
        });

    RuntimeException e =
        assertStrandFails(RuntimeException.class, () -> compose(a, b).allSuccessful().await());

    assertThat(e).hasMessageThat().isEqualTo("a failed");
    assertThat(a.state()).isEqualTo(Strand.State.FAILED);
    assertThat(b.awaitResult().isFailed()).isTrue();
    assertThat(b.state()).isEqualTo(Strand.State.CANCELLED);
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
  public void await_parentStrandFromChildScope_succeedsAndOutOfScopeThrows() throws Exception {
    var parentStrand = async(() -> 1);
    assertThat(scope(parentStrand::await)).isEqualTo(1);

    AtomicReference<Strand<Integer>> childRef = new AtomicReference<>();
    var _ =
        scope(() -> {
          Strand<Integer> child = async(() -> 2);
          childRef.set(child);
          return child.await();
        });
    Strand<Integer> leakedChild = childRef.get();
    assertThrows(IllegalStateException.class, leakedChild::await);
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

    assertThat(childStarted.await(5, SECONDS)).isTrue();
    assertThat(future.cancel(false)).isTrue();
    assertThat(future.isCancelled()).isTrue();
    assertThat(childInterrupted.await(5, SECONDS)).isTrue();
    assertThat(future.awaitTermination(Duration.ofSeconds(5))).isTrue();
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

  @Test
  public void compose_nullVarargsOutsideScope_throwsNullPointerExceptionBeforeIllegalState() {
    assertThrows(NullPointerException.class, () -> Strands.compose((Strand<String>[]) null));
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
            try {
              releaseBody.await();
            } catch (InterruptedException e) {
              throw e;
            }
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

    assertThat(cancelHits).isGreaterThan(0);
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
    CountDownLatch stopContenders = new CountDownLatch(1);
    AtomicReference<StrandsFuture<String>> activeTarget = new AtomicReference<>();

    List<Thread> contenders = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      Thread t =
          Thread.ofPlatform()
              .daemon(true)
              .name("strands-future-contender-" + i)
              .start(() -> {
                while (stopContenders.getCount() > 0) {
                  StrandsFuture<String> target = activeTarget.get();
                  if (target != null && !target.isDone()) {
                    target.addTerminationListener(() -> {}, MoreExecutors.directExecutor());
                  }
                  LockSupport.parkNanos(1_000);
                }
              });
      contenders.add(t);
    }

    try {
      Strand<@Nullable Void> sibling =
          Strands.launch(() -> {
            while (!loopDone.get()) {
              if (inNonBlockingCall.get()) {
                siblingRanDuringCall.set(true);
              }
              LockSupport.parkNanos(1);
            }
          });

      for (int iter = 0; iter < 50; iter++) {
        CountDownLatch releasePeer = new CountDownLatch(1);
        StrandsFuture<String> peer =
            Strands.concurrent(() -> {
              releasePeer.await();
              return "done";
            });
        activeTarget.set(peer);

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

        releasePeer.countDown();
        assertThat(peer.awaitTermination(Duration.ofSeconds(5))).isTrue();
      }
      loopDone.set(true);
      sibling.await();
    } finally {
      loopDone.set(true);
      stopContenders.countDown();
      for (Thread t : contenders) {
        t.join(5_000);
        assertThat(t.isAlive()).isFalse();
      }
    }

    assertThat(siblingRanDuringCall.get()).isFalse();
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
