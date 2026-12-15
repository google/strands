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

import com.google.async.strands.Environment.UnhandledSource;
import com.google.async.strands.testing.StrandsRule;
import com.google.async.strands.testing.StrandsRule.InStrand;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.SettableFuture;
import com.google.common.util.concurrent.Uninterruptibles;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;
import org.junit.Rule;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class AsyncStrandTest {

  @Rule public final StrandsRule strands = StrandsRule.create();

  @Test
  public void await_fromOutsideScope_throwsIllegalStateException() {
    AtomicReference<Strand<Integer>> strandRef = new AtomicReference<>();
    var _ =
        strands.run(() -> {
          Strand<Integer> strand = Strands.async(() -> 42);
          assertThat(strand.await()).isEqualTo(42);
          strandRef.set(strand);
          return null;
        });

    Strand<Integer> strand = strandRef.get();
    assertThrows(IllegalStateException.class, strand::await);
  }

  @Test
  @InStrand
  public void registerListener_afterStrandCompletion_returnsNull() throws Exception {
    AsyncStrand<Integer> strand = (AsyncStrand<Integer>) Strands.async(() -> 100);
    var _ = strand.await();

    AtomicBoolean callbackRan = new AtomicBoolean(false);
    boolean pushed = strand.registerListener(() -> callbackRan.set(true)) != null;

    assertThat(pushed).isFalse();
    assertThat(callbackRan.get()).isFalse();
  }

  @Test
  public void automaton_concurrentCancelAndSucceed_atomicallyEnforcesSingleWinner()
      throws Exception {
    for (int iter = 0; iter < 50; iter++) {
      CountDownLatch readyLatch = new CountDownLatch(1);
      CountDownLatch cancelReady = new CountDownLatch(1);
      CountDownLatch startLatch = new CountDownLatch(1);
      AtomicReference<Object> resultRef = new AtomicReference<>();
      AtomicReference<Strand.State> stateRef = new AtomicReference<>();
      AtomicReference<Result<Integer>> repeatResultRef = new AtomicReference<>();
      AtomicReference<@Nullable Throwable> cancelError = new AtomicReference<>();

      var _ =
          strands.run(() -> {
            Strand<Integer> strand =
                Strands.async(() -> {
                  readyLatch.countDown();
                  assertThat(startLatch.await(5, SECONDS)).isTrue();
                  return 777;
                });

            assertThat(readyLatch.await(5, SECONDS)).isTrue();

            Thread cancelThread =
                Thread.ofVirtual()
                    .start(() -> {
                      try {
                        cancelReady.countDown();
                        assertThat(startLatch.await(5, SECONDS)).isTrue();
                        strand.cancel();
                      } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        cancelError.compareAndSet(null, e);
                      } catch (Throwable t) {
                        cancelError.compareAndSet(null, t);
                      }
                    });
            assertThat(cancelReady.await(5, SECONDS)).isTrue();
            startLatch.countDown();
            assertThat(cancelThread.join(Duration.ofSeconds(5))).isTrue();

            try {
              resultRef.set(strand.await());
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              resultRef.set(e);
            } catch (Throwable t) {
              resultRef.set(t);
            }
            stateRef.set(strand.state());
            repeatResultRef.set(strand.awaitResult());
            return null;
          });

      assertThat(cancelError.get()).isNull();
      Object res = resultRef.get();
      if (res instanceof FailedTaskException fte) {
        assertThat(fte).hasCauseThat().isInstanceOf(CancellationException.class);
        assertThat(stateRef.get()).isEqualTo(Strand.State.CANCELLED);
        assertThat(repeatResultRef.get().failure()).isSameInstanceAs(fte.getCause());
      } else {
        assertThat(res).isEqualTo(777);
        assertThat(stateRef.get()).isEqualTo(Strand.State.SUCCEEDED);
        assertThat(repeatResultRef.get().value()).isEqualTo(777);
      }
    }
  }

  @Test
  @InStrand
  public void state_transitions_fromReadyToSucceeded() throws Exception {
    Strand<String> strand = Strands.async(() -> "successResult");
    // Caller still holds the single-execution permit so newly started strand is READY.
    assertThat(strand.state()).isEqualTo(Strand.State.READY);

    String val = strand.await();

    assertThat(val).isEqualTo("successResult");
    assertThat(strand.state()).isEqualTo(Strand.State.SUCCEEDED);
    assertThat(strand.state().isTerminal()).isTrue();
  }

  @Test
  @InStrand
  public void state_transitions_bodyExceptionsAllEnterFailedState() {
    // Body-thrown exceptions—including TimeoutException, CancellationException,
    // ScopeShutdownException, and InterruptedException—all enter general State.FAILED (never
    // specialized stop states, R-15).
    for (Throwable expected :
        ImmutableList.of(
            new IllegalArgumentException("Invalid argument test"),
            new TimeoutException("user timeout"),
            new CancellationException("user cancel"),
            new ScopeShutdownException("user shutdown"))) {
      Strand<String> strand =
          Strands.<String>async(() -> {
            throw expected;
          });
      FailedTaskException ex = assertThrows(FailedTaskException.class, strand::await);
      assertThat(ex).hasCauseThat().isSameInstanceAs(expected);
      assertThat(strand.state()).isEqualTo(Strand.State.FAILED);
    }

    InterruptedException expectedIe = new InterruptedException("task interrupted");
    AtomicBoolean threadInterruptedOnExit = new AtomicBoolean(false);
    AsyncStrand<String> ieStrand =
        (AsyncStrand<String>)
            Strands.<String>async(() -> {
              throw expectedIe;
            });
    assertThat(
            ieStrand.registerListener(
                () -> threadInterruptedOnExit.set(Thread.currentThread().isInterrupted())))
        .isNotNull();
    FailedTaskException ex5 = assertThrows(FailedTaskException.class, ieStrand::await);
    assertThat(ex5).hasCauseThat().isSameInstanceAs(expectedIe);
    assertThat(ieStrand.state()).isEqualTo(Strand.State.FAILED);
    assertThat(threadInterruptedOnExit.get()).isTrue();
  }

  @Test
  @InStrand
  public void cancel_runningTask_transitionsThroughCancellingToCancelled() throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch releaseFinally = new CountDownLatch(1);
    AtomicBoolean finallyFinished = new AtomicBoolean(false);

    Strand<Integer> strand =
        Strands.async(() -> {
          started.countDown();
          try {
            new CountDownLatch(1).await();
            return 42;
          } finally {
            Uninterruptibles.awaitUninterruptibly(releaseFinally);
            finallyFinished.set(true);
          }
        });

    try {
      assertThat(started.await(5, SECONDS)).isTrue();
      strand.cancel();
      // While unwinding finally cleanup, strand is in CANCELLING (non-terminal) and
      // observeResultNow returns empty.
      assertThat(strand.state()).isEqualTo(Strand.State.CANCELLING);
      assertThat(strand.state().isTerminal()).isFalse();
      assertThat(strand.observeResultNow()).isEmpty();
    } finally {
      releaseFinally.countDown();
    }
    FailedTaskException ex = assertThrows(FailedTaskException.class, strand::await);
    assertThat(ex).hasCauseThat().isInstanceOf(CancellationException.class);
    assertThat(finallyFinished.get()).isTrue();
    assertThat(strand.state()).isEqualTo(Strand.State.CANCELLED);
    assertThat(strand.observeResultNow()).isPresent();
  }

  @Test
  @InStrand
  @SuppressWarnings("Finally") // Intentionally throws from finally to test unwinding cleanup.
  public void cancelling_unwindingCleanupFailure_attachedAsSuppressedPreservingStopState()
      throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    IOException cleanupBoom = new IOException("cleanup boom");

    Strand<Integer> strand =
        Strands.async(() -> {
          started.countDown();
          try {
            new CountDownLatch(1).await();
            return 1;
          } finally {
            throw cleanupBoom;
          }
        });

    started.await();
    strand.cancel();

    Result<Integer> result = strand.awaitResult();
    assertThat(strand.state()).isEqualTo(Strand.State.CANCELLED);
    assertThat(result.isFailed()).isTrue();
    assertThat(result.failure()).isInstanceOf(CancellationException.class);
    assertThat(result.failure().getSuppressed()).asList().containsExactly(cleanupBoom);
  }

  @Test
  @InStrand
  public void awaitCancellingAfter_timedOut_transitionsToTimedOutIdempotently() throws Exception {
    Strand<Void> strand =
        Strands.async(() -> {
          new CountDownLatch(1).await();
          return null;
        });

    FailedTaskException firstEx =
        assertThrows(
            FailedTaskException.class, () -> strand.awaitCancellingAfter(Duration.ofMillis(30)));
    assertThat(firstEx).hasCauseThat().isInstanceOf(TimeoutException.class);
    assertThat(strand.state()).isEqualTo(Strand.State.TIMED_OUT);

    FailedTaskException secondEx = assertThrows(FailedTaskException.class, strand::await);
    assertThat(secondEx).hasCauseThat().isSameInstanceAs(firstEx.getCause());
    assertThat(strand.awaitResult().failure()).isSameInstanceAs(firstEx.getCause());
    assertThat(strand.state()).isEqualTo(Strand.State.TIMED_OUT);
  }

  @Test
  @InStrand
  public void durationZero_isImmediateDeadlineNotInfinite() throws Exception {
    CountDownLatch gate = new CountDownLatch(1);
    Strand<Integer> s1 =
        Strands.async(() -> {
          gate.await();
          return 1;
        });

    // observeResultFor(ZERO) is non-mutating and non-suspending.
    assertThat(s1.observeResultFor(Duration.ZERO)).isEmpty();
    assertThat(s1.state().isTerminal()).isFalse();

    // observeResultCancellingAfter(ZERO) on non-terminal initiates TIMED_OUT and returns empty
    // without waiting for unwinding.
    assertThat(s1.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
    assertThat(s1.state()).isAnyOf(Strand.State.CANCELLING, Strand.State.TIMED_OUT);
    assertThat(s1.awaitResult().failure()).isInstanceOf(TimeoutException.class);
    assertThat(s1.state()).isEqualTo(Strand.State.TIMED_OUT);

    // awaitCancellingAfter(ZERO) on non-terminal immediately times out and waits until terminal.
    Strand<Integer> s2 =
        Strands.async(() -> {
          gate.await();
          return 2;
        });
    FailedTaskException ex =
        assertThrows(FailedTaskException.class, () -> s2.awaitCancellingAfter(Duration.ZERO));
    assertThat(ex).hasCauseThat().isInstanceOf(TimeoutException.class);
    assertThat(s2.state()).isEqualTo(Strand.State.TIMED_OUT);

    // Pre-interrupted caller on observeResultCancellingAfter(ZERO) detaches without mutating!
    Strand<Integer> s3 =
        Strands.async(() -> {
          gate.await();
          return 3;
        });
    Thread.currentThread().interrupt();
    assertThrows(InterruptedException.class, () -> s3.observeResultCancellingAfter(Duration.ZERO));
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
    assertThat(s3.state().isTerminal()).isFalse();
    gate.countDown();
    assertThat(s3.await()).isEqualTo(3);
  }

  @Test
  @InStrand
  public void preFastPath_negativeAndNullDurationRejectedEvenWhenTerminal() throws Exception {
    Strand<Integer> done = Strands.async(() -> 5);
    assertThat(done.await()).isEqualTo(5);

    assertThrows(NullPointerException.class, () -> done.observeResultFor(null));
    assertThrows(NullPointerException.class, () -> done.observeResultCancellingAfter(null));
    assertThrows(NullPointerException.class, () -> done.awaitCancellingAfter(null));
    assertThrows(NullPointerException.class, () -> done.awaitResultCancellingAfter(null));

    Duration neg = Duration.ofMillis(-1);
    assertThrows(IllegalArgumentException.class, () -> done.observeResultFor(neg));
    assertThrows(IllegalArgumentException.class, () -> done.observeResultCancellingAfter(neg));
    assertThrows(IllegalArgumentException.class, () -> done.awaitCancellingAfter(neg));
    assertThrows(IllegalArgumentException.class, () -> done.awaitResultCancellingAfter(neg));
  }

  @Test
  @InStrand
  public void registerListener_multipleCallbacks_allExecutedAndDetachable() throws Exception {
    // 1. True middle unlink [1, 2, 3, 4, 5] -> detach 2 -> [1, 3, 4, 5], plus mid-fire detachment
    // of a non-tail listener (3) with an active listener behind it (5) and a tail listener (4)
    // killing both `if (!node.detached)` and `if (!owner.fired)` mutants.
    AsyncStrand<Integer> strand = (AsyncStrand<Integer>) Strands.async(() -> 100);
    List<Integer> executionOrder = new ArrayList<>();
    AtomicReference<AbstractStrand.@Nullable ListenerRegistration> midFireRef =
        new AtomicReference<>();
    AtomicReference<AbstractStrand.@Nullable ListenerRegistration> trailingRef =
        new AtomicReference<>();

    AbstractStrand.ListenerRegistration first =
        strand.registerListener(() -> {
          executionOrder.add(1);
          AbstractStrand.ListenerRegistration midFire = midFireRef.get();
          if (midFire != null) {
            midFire.close();
          }
          AbstractStrand.ListenerRegistration trailing = trailingRef.get();
          if (trailing != null) {
            trailing.close();
          }
        });
    assertThat(first).isNotNull();
    AbstractStrand.ListenerRegistration middle =
        strand.registerListener(() -> executionOrder.add(2));
    assertThat(middle).isNotNull();
    midFireRef.set(strand.registerListener(() -> executionOrder.add(3)));
    assertThat(midFireRef.get()).isNotNull();
    AbstractStrand.ListenerRegistration fourth =
        strand.registerListener(() -> executionOrder.add(4));
    assertThat(fourth).isNotNull();
    trailingRef.set(strand.registerListener(() -> executionOrder.add(5)));
    assertThat(trailingRef.get()).isNotNull();
    middle.close(); // True middle unlink: prev != null && next != null.
    middle.close(); // Idempotent double close.

    assertThat(strand.await()).isEqualTo(100);
    first.close(); // Post-completion close is a safe no-op.
    assertThat(executionOrder).containsExactly(1, 4).inOrder();

    // 2. Head unlink: [1, 2] -> detach 1 -> only 2 runs.
    AsyncStrand<Integer> headStrand = (AsyncStrand<Integer>) Strands.async(() -> 200);
    List<Integer> headOrder = new ArrayList<>();
    AbstractStrand.ListenerRegistration head = headStrand.registerListener(() -> headOrder.add(1));
    assertThat(head).isNotNull();
    assertThat(headStrand.registerListener(() -> headOrder.add(2))).isNotNull();
    head.close();
    assertThat(headStrand.await()).isEqualTo(200);
    assertThat(headOrder).containsExactly(2);

    // 3. Tail unlink followed by append: [1, 2] -> detach 2 -> append 3 -> [1, 3] run.
    AsyncStrand<Integer> tailStrand = (AsyncStrand<Integer>) Strands.async(() -> 300);
    List<Integer> tailOrder = new ArrayList<>();
    assertThat(tailStrand.registerListener(() -> tailOrder.add(1))).isNotNull();
    AbstractStrand.ListenerRegistration tail = tailStrand.registerListener(() -> tailOrder.add(2));
    assertThat(tail).isNotNull();
    tail.close();
    assertThat(tailStrand.registerListener(() -> tailOrder.add(3))).isNotNull();
    assertThat(tailStrand.await()).isEqualTo(300);
    assertThat(tailOrder).containsExactly(1, 3).inOrder();

    // 4. Sole node unlink followed by append: [1] -> detach 1 -> append 2 -> [2] runs.
    AsyncStrand<Integer> soleStrand = (AsyncStrand<Integer>) Strands.async(() -> 400);
    List<Integer> soleOrder = new ArrayList<>();
    AbstractStrand.ListenerRegistration sole = soleStrand.registerListener(() -> soleOrder.add(1));
    assertThat(sole).isNotNull();
    sole.close();
    assertThat(soleStrand.registerListener(() -> soleOrder.add(2))).isNotNull();
    assertThat(soleStrand.await()).isEqualTo(400);
    assertThat(soleOrder).containsExactly(2);

    // 5. Middle unlink then tail unlink then append: [1, 2, 3] -> detach 2 -> detach 3 -> append 4
    // -> [1, 4] run (verifies prev pointer repair when detaching a middle node).
    AsyncStrand<Integer> repairStrand = (AsyncStrand<Integer>) Strands.async(() -> 500);
    List<Integer> repairOrder = new ArrayList<>();
    assertThat(repairStrand.registerListener(() -> repairOrder.add(1))).isNotNull();
    AbstractStrand.ListenerRegistration r2 =
        repairStrand.registerListener(() -> repairOrder.add(2));
    AbstractStrand.ListenerRegistration r3 =
        repairStrand.registerListener(() -> repairOrder.add(3));
    assertThat(r2).isNotNull();
    assertThat(r3).isNotNull();
    r2.close();
    r3.close();
    assertThat(repairStrand.registerListener(() -> repairOrder.add(4))).isNotNull();
    assertThat(repairStrand.await()).isEqualTo(500);
    assertThat(repairOrder).containsExactly(1, 4).inOrder();
  }

  @Test
  @InStrand
  public void taskReturningNull_supportedSuccessfully() throws Exception {
    Strand<String> strand = Strands.async(() -> null);

    String val = strand.await();
    assertThat(val).isNull();
    assertThat(strand.state()).isEqualTo(Strand.State.SUCCEEDED);
  }

  @Test
  @InStrand
  public void cancel_beforeExecute_transitionsToCancelledAndSkipsTaskExecution() {
    AtomicBoolean taskExecuted = new AtomicBoolean(false);
    Strand<Void> strand =
        Strands.async(() -> {
          taskExecuted.set(true);
          return null;
        });
    strand.cancel();

    FailedTaskException ex = assertThrows(FailedTaskException.class, strand::await);
    assertThat(ex).hasCauseThat().isInstanceOf(CancellationException.class);
    assertThat(strand.state()).isEqualTo(Strand.State.CANCELLED);
    assertThat(taskExecuted.get()).isFalse();
  }

  @Test
  @InStrand
  public void implicitChildScope_containsGrandchildrenBeforeStrandBecomesTerminal()
      throws Exception {
    AtomicBoolean grandchildCleanedUp = new AtomicBoolean(false);
    CountDownLatch grandchildStarted = new CountDownLatch(1);

    Strand<String> parent =
        Strands.async(() -> {
          Strand<Void> grandchild =
              Strands.async(() -> {
                grandchildStarted.countDown();
                try {
                  new CountDownLatch(1).await();
                  return null;
                } finally {
                  grandchildCleanedUp.set(true);
                }
              });
          var _ = grandchild.onScopeExitCancelAndDiscard();
          grandchildStarted.await();
          return "done";
        });

    assertThat(parent.await()).isEqualTo("done");
    // Implicit child scope must have cancelled & joined grandchild before parent became Terminal!
    assertThat(grandchildCleanedUp.get()).isTrue();
  }

  @Test
  public void logicalContextInstallFailure_transitionsAsyncStrandToFailed() throws Exception {
    IllegalStateException installBoom = new IllegalStateException("context install failed");
    // Fail on the child strand's install (second apply call).
    AtomicBoolean first = new AtomicBoolean(true);
    Environment childInstallFailEnv =
        new Environment() {
          @Override
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            return Optional.of(runnable -> {
              boolean isRoot = first.compareAndSet(true, false);
              return () -> {
                if (!isRoot) {
                  throw installBoom;
                }
                runnable.run();
              };
            });
          }
        };

    StrandsFuture<Void> future =
        Strands.concurrent(
            childInstallFailEnv,
            () -> {
              AtomicBoolean bodyRan = new AtomicBoolean(false);
              Strand<Integer> child =
                  Strands.async(() -> {
                    bodyRan.set(true);
                    return 1;
                  });
              Result<Integer> result = child.awaitResult();
              assertThat(bodyRan.get()).isFalse();
              assertThat(child.state()).isEqualTo(Strand.State.FAILED);
              assertThat(result.failure()).isSameInstanceAs(installBoom);
              return null;
            });
    future.get();
  }

  @Test
  @InStrand
  public void await_cancelledSiblingStrand_doesNotCancelAwaitedStrand() throws Exception {
    CountDownLatch s1Release = new CountDownLatch(1);
    CountDownLatch s2Awaiting = new CountDownLatch(1);

    Strand<Integer> s1 =
        Strands.async(() -> {
          s1Release.await();
          return 99;
        });
    Strand<Integer> s2 =
        Strands.async(() -> {
          s2Awaiting.countDown();
          return s1.await();
        });

    s2Awaiting.await();
    s2.cancel();
    assertThrows(FailedTaskException.class, s2::await);

    assertThat(s1.state().isTerminal()).isFalse();
    s1Release.countDown();
    assertThat(s1.await()).isEqualTo(99);

    // An inner strand owned by s3's implicit child scope IS cancelled when s3 unwinds.
    SettableFuture<Integer> innerGate = SettableFuture.create();
    CountDownLatch s3Awaiting = new CountDownLatch(1);
    Strand<Integer> s3 =
        Strands.async(() -> {
          Strand<Integer> inner = Strands.toStrand(innerGate);
          s3Awaiting.countDown();
          return inner.await();
        });
    s3Awaiting.await();
    s3.cancel();
    assertThrows(FailedTaskException.class, s3::await);
    assertThat(innerGate.isCancelled()).isTrue();
  }

  @Test
  public void launch_nonEager_propagatesFailureAtScopeNormalExit() {
    CountDownLatch launchedFailed = new CountDownLatch(1);
    AtomicBoolean bodyCompleted = new AtomicBoolean(false);

    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class,
            () ->
                strands.run(() -> {
                  Strands.launch(() -> {
                    try {
                      throw new IllegalStateException("launched boom");
                    } finally {
                      launchedFailed.countDown();
                    }
                  });
                  // Non-eager: body finishes normally without being interrupted mid-body.
                  launchedFailed.await();
                  bodyCompleted.set(true);
                  return "ok";
                }));
    assertThat(bodyCompleted.get()).isTrue();
    assertThat(thrown).hasMessageThat().isEqualTo("launched boom");
  }

  @Test
  @InStrand
  public void observeResultFor_incompleteWithinTimeout_returnsEmptyAndLeavesStrandRunning()
      throws Exception {
    CountDownLatch release = new CountDownLatch(1);
    Strand<String> strand =
        Strands.async(() -> {
          release.await();
          return "eventual-value";
        });

    assertThat(strand.observeResultNow()).isEmpty();
    assertThat(strand.observeResultFor(Duration.ofMillis(20))).isEmpty();
    assertThat(strand.state().isTerminal()).isFalse();

    release.countDown();
    Optional<Result<String>> res = strand.observeResultFor(Duration.ofSeconds(5));
    assertThat(res).isPresent();
    assertThat(res.get().value()).isEqualTo("eventual-value");
    assertThat(strand.observeResultNow()).isPresent();
    assertThat(strand.await()).isEqualTo("eventual-value");
  }

  @Test
  @InStrand
  public void observeResultFor_failedAndNullStrands_matchesFailureAndNullContracts()
      throws Exception {
    Strand<String> failed =
        Strands.async(() -> {
          throw new IllegalStateException("boom");
        });
    Optional<Result<String>> failedResult = failed.observeResultFor(Duration.ofSeconds(5));
    assertThat(failedResult).isPresent();
    assertThat(failedResult.get().isFailed()).isTrue();
    assertThat(failedResult.get().failure()).isInstanceOf(IllegalStateException.class);
    assertThat(failed.observeResultNow()).isPresent();

    Strand<String> nullValued = Strands.async(() -> null);
    Optional<Result<String>> nullResult = nullValued.observeResultFor(Duration.ofSeconds(5));
    assertThat(nullResult).isPresent();
    assertThat(nullResult.get().isOk()).isTrue();
    assertThat(nullResult.get().value()).isNull();
    assertThat(nullValued.observeResultNow().orElseThrow().value()).isNull();
  }

  @Test
  @InStrand
  public void nonStarvingDeadline_timesOutCpuBoundSpinningStrandHoldingSingleExecutionPermit()
      throws Exception {
    AtomicBoolean spinner1Started = new AtomicBoolean(false);
    Strand<Integer> spinner1 =
        Strands.async(() -> {
          spinner1Started.set(true);
          while (!Thread.currentThread().isInterrupted()) {
            Thread.onSpinWait();
          }
          return 1;
        });

    // Arm the off-permit deadline timer and park to hand the Single-Execution Permit to spinner1.
    // Even while spinner1 holds the permit continuously without parking, the off-permit timer fires
    // and interrupts it into TIMED_OUT!
    FailedTaskException ex =
        assertThrows(
            FailedTaskException.class, () -> spinner1.awaitCancellingAfter(Duration.ofMillis(100)));
    assertThat(spinner1Started.get()).isTrue();
    assertThat(ex).hasCauseThat().isInstanceOf(TimeoutException.class);
    assertThat(spinner1.state()).isEqualTo(Strand.State.TIMED_OUT);

    // Same non-starving guarantee for observeResultCancellingAfter().
    AtomicBoolean spinner2Started = new AtomicBoolean(false);
    Strand<Integer> spinner2 =
        Strands.async(() -> {
          spinner2Started.set(true);
          while (!Thread.currentThread().isInterrupted()) {
            Thread.onSpinWait();
          }
          return 2;
        });
    assertThat(spinner2.observeResultCancellingAfter(Duration.ofMillis(100))).isEmpty();
    assertThat(spinner2.awaitResult().failure()).isInstanceOf(TimeoutException.class);
    assertThat(spinner2Started.get()).isTrue();
    assertThat(spinner2.state()).isEqualTo(Strand.State.TIMED_OUT);
  }

  @Test
  @SuppressWarnings("Finally") // Intentionally throws from finally to test Stage 4/unwinding.
  public void stage4LogicalContextRestore_normalAndCancellingExceptionRouting() throws Exception {
    IOException restoreBoom = new IOException("restore boom");
    IllegalStateException bodyBoom = new IllegalStateException("body boom");
    InterruptedException restoreIe = new InterruptedException("restore interrupted");
    AtomicReference<Throwable> nextRestoreThrow = new AtomicReference<>();

    Environment env =
        new Environment() {
          @Override
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            return Optional.of(runnable ->
                () -> {
                  try {
                    runnable.run();
                  } finally {
                    Throwable toThrow = nextRestoreThrow.getAndSet(null);
                    if (toThrow != null) {
                      throw Exceptions.sneakyThrow(toThrow);
                    }
                  }
                });
          }
        };

    Strands.concurrent(
            env,
            () -> {
              // 1. Normal body return + Stage 4 Restore throws -> FAILED with restoreBoom.
              nextRestoreThrow.set(restoreBoom);
              Strand<Integer> s1 = Strands.async(() -> 42);
              Result<Integer> r1 = s1.awaitResult();
              assertThat(s1.state()).isEqualTo(Strand.State.FAILED);
              assertThat(r1.failure()).isSameInstanceAs(restoreBoom);

              // 2. Body throws + Stage 4 Restore throws -> FAILED with restoreBoom suppressed.
              nextRestoreThrow.set(restoreBoom);
              Strand<Integer> s2 =
                  Strands.async(() -> {
                    throw bodyBoom;
                  });
              Result<Integer> r2 = s2.awaitResult();
              assertThat(s2.state()).isEqualTo(Strand.State.FAILED);
              assertThat(r2.failure()).isSameInstanceAs(bodyBoom);
              assertThat(bodyBoom.getSuppressed()).asList().containsExactly(restoreBoom);

              // 3. CANCELLING + Stage 4 Restore throws non-IE -> attached as suppressed on CE.
              CountDownLatch s3Started = new CountDownLatch(1);
              Strand<Integer> s3 =
                  Strands.async(() -> {
                    s3Started.countDown();
                    new CountDownLatch(1).await();
                    return 1;
                  });
              s3Started.await();
              nextRestoreThrow.set(restoreBoom);
              s3.cancel();
              Result<Integer> r3 = s3.awaitResult();
              assertThat(s3.state()).isEqualTo(Strand.State.CANCELLED);
              assertThat(r3.failure()).isInstanceOf(CancellationException.class);
              assertThat(r3.failure().getSuppressed()).asList().containsExactly(restoreBoom);

              // 4. CANCELLING + Stage 3 throws non-IE + Stage 4 Restore throws IE -> IE is
              // absorbed cleanly (never attached to bodyBoom2 or CancellationException!).
              IllegalStateException bodyBoom2 = new IllegalStateException("unwinding body boom");
              CountDownLatch s4Started = new CountDownLatch(1);
              Strand<Integer> s4 =
                  Strands.async(() -> {
                    s4Started.countDown();
                    try {
                      new CountDownLatch(1).await();
                      return 1;
                    } finally {
                      throw bodyBoom2;
                    }
                  });
              s4Started.await();
              nextRestoreThrow.set(restoreIe);
              s4.cancel();
              Result<Integer> r4 = s4.awaitResult();
              assertThat(s4.state()).isEqualTo(Strand.State.CANCELLED);
              assertThat(r4.failure()).isInstanceOf(CancellationException.class);
              assertThat(r4.failure().getSuppressed()).asList().containsExactly(bodyBoom2);
              assertThat(bodyBoom2.getSuppressed()).isEmpty();

              // 5. CANCELLING + Stage 3 throws non-IE + Stage 4 throws non-IE -> both attached in
              // order onto CancellationException.
              IllegalStateException bodyBoom3 = new IllegalStateException("unwinding body boom 3");
              IOException restoreBoom3 = new IOException("unwinding restore boom 3");
              CountDownLatch s5Started = new CountDownLatch(1);
              Strand<Integer> s5 =
                  Strands.async(() -> {
                    s5Started.countDown();
                    try {
                      new CountDownLatch(1).await();
                      return 1;
                    } finally {
                      throw bodyBoom3;
                    }
                  });
              s5Started.await();
              nextRestoreThrow.set(restoreBoom3);
              s5.cancel();
              Result<Integer> r5 = s5.awaitResult();
              assertThat(s5.state()).isEqualTo(Strand.State.CANCELLED);
              assertThat(r5.failure()).isInstanceOf(CancellationException.class);
              assertThat(r5.failure().getSuppressed())
                  .asList()
                  .containsExactly(bodyBoom3, restoreBoom3)
                  .inOrder();
              return null;
            })
        .get();
  }

  @Test
  @InStrand
  public void allCheckedWaitMethods_whenInterrupted_clearInterruptStatusWithoutMutatingTarget()
      throws Exception {
    CountDownLatch taskStarted = new CountDownLatch(1);
    CountDownLatch releaseTask = new CountDownLatch(1);

    Strand<Integer> target =
        Strands.async(() -> {
          taskStarted.countDown();
          releaseTask.await();
          return 77;
        });
    taskStarted.await();

    // 1. Pre-interrupted checks across all 6 checked-InterruptedException wait methods.
    ImmutableList<ThrowingRunnable> preInterruptedWaits =
        ImmutableList.of(
            target::await,
            target::awaitResult,
            () -> target.awaitCancellingAfter(Duration.ofMinutes(1)),
            () -> target.awaitResultCancellingAfter(Duration.ofMinutes(1)),
            () -> target.observeResultFor(Duration.ofMinutes(1)),
            () -> target.observeResultCancellingAfter(Duration.ofMinutes(1)));
    for (ThrowingRunnable waitCall : preInterruptedWaits) {
      Thread.currentThread().interrupt();
      assertThrows(InterruptedException.class, waitCall);
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
      assertThat(target.state().isTerminal()).isFalse();
      assertThat(((AbstractStrand<?>) target).scopeExitPolicy())
          .isEqualTo(ScopeExitPolicy.UNASSIGNED);
    }

    // 2. Interrupted while parked inside all 6 checked-InterruptedException wait methods
    // (exercises parked waiter interrupt paths, not just pre-interrupted fast checks).
    ImmutableList<ThrowingRunnable> parkedWaits =
        ImmutableList.of(
            target::await,
            target::awaitResult,
            () -> target.awaitCancellingAfter(Duration.ofMinutes(1)),
            () -> target.awaitResultCancellingAfter(Duration.ofMinutes(1)),
            () -> target.observeResultFor(Duration.ofMinutes(1)),
            () -> target.observeResultCancellingAfter(Duration.ofMinutes(1)));
    for (ThrowingRunnable parkedWait : parkedWaits) {
      AtomicBoolean parkedInterruptCleared = new AtomicBoolean(false);
      CountDownLatch waiterReady = new CountDownLatch(1);
      Strand<@Nullable Void> waiter =
          Strands.async(() -> {
            waiterReady.countDown();
            assertThrows(InterruptedException.class, parkedWait);
            parkedInterruptCleared.set(!Thread.currentThread().isInterrupted());
            return null;
          });
      assertThat(waiterReady.await(5, SECONDS)).isTrue();
      waiter.cancel();
      Result<@Nullable Void> waiterResult = waiter.awaitResult();
      assertThat(waiterResult.failure()).isInstanceOf(CancellationException.class);
      assertThat(waiterResult.failure().getSuppressed()).isEmpty();
      assertThat(parkedInterruptCleared.get()).isTrue();
    }

    // Target must remain untouched and undelivered through every waiter interruption.
    assertThat(target.state().isTerminal()).isFalse();
    releaseTask.countDown();
    assertThat(target.await()).isEqualTo(77);
    assertThat(target.state()).isEqualTo(Strand.State.SUCCEEDED);
  }

  @Test
  @InStrand
  public void registerListener_manyCallbacks_doesNotThrowStackOverflow() throws Exception {
    int count = 100_000;
    AtomicInteger counter = new AtomicInteger();
    CountDownLatch inner = new CountDownLatch(1);
    CountDownLatch outer = new CountDownLatch(1);

    AbstractStrand<@Nullable Void> strand =
        (AbstractStrand<@Nullable Void>)
            Strands.<@Nullable Void>async(() -> {
              inner.await();
              return null;
            });
    for (int i = 0; i < count; i++) {
      assertThat(strand.registerListener(counter::incrementAndGet)).isNotNull();
    }
    assertThat(strand.registerListener(outer::countDown)).isNotNull();

    inner.countDown();
    var _ = strand.await();
    assertThat(outer.await(5, SECONDS)).isTrue();
    assertThat(counter.get()).isEqualTo(count);
  }

  @Test
  @InStrand
  public void registerListener_exceptionThrown_subsequentCallbacksExecuted() throws Exception {
    AtomicInteger successCount = new AtomicInteger();
    CountDownLatch inner = new CountDownLatch(1);
    CountDownLatch outer = new CountDownLatch(1);

    AbstractStrand<@Nullable Void> strand =
        (AbstractStrand<@Nullable Void>)
            Strands.<@Nullable Void>async(() -> {
              inner.await();
              return null;
            });

    assertThat(strand.registerListener(successCount::incrementAndGet)).isNotNull();
    assertThat(
            strand.registerListener(() -> {
              throw new RuntimeException("Test Exception");
            }))
        .isNotNull();
    assertThat(
            strand.registerListener(() -> {
              successCount.incrementAndGet();
              outer.countDown();
            }))
        .isNotNull();

    inner.countDown();
    var _ = strand.await();
    assertThat(outer.await(5, SECONDS)).isTrue();
    assertThat(successCount.get()).isEqualTo(2);
  }

  @Test
  public void nonInvokingContextPropagationOperator_failsCleanlyWithoutHanging() throws Exception {
    // Top-level scope fails fast with IllegalStateException instead of hanging StrandsFuture.
    Environment noOpRootEnv =
        new Environment() {
          @Override
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            return Optional.of(runnable -> () -> {});
          }
        };
    StrandsFuture<String> rootFuture = Strands.concurrent(noOpRootEnv, () -> "never");
    ExecutionException rootEx =
        assertThrows(ExecutionException.class, () -> rootFuture.get(5, SECONDS));
    assertThat(rootEx).hasCauseThat().isInstanceOf(IllegalStateException.class);
    assertThat(rootEx.getCause())
        .hasMessageThat()
        .contains("returned without invoking the wrapped runnable");

    // Child AsyncStrand fails fast with IllegalStateException instead of deadlocking Scope exit.
    AtomicBoolean first = new AtomicBoolean(true);
    Environment noOpChildEnv =
        new Environment() {
          @Override
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            return Optional.of(runnable -> first.compareAndSet(true, false) ? runnable : () -> {});
          }
        };
    StrandsFuture<Result<String>> childFuture =
        Strands.concurrent(noOpChildEnv, () -> Strands.async(() -> "never").awaitResult());
    Result<String> childResult = childFuture.get(5, SECONDS);
    assertThat(childResult.isFailed()).isTrue();
    assertThat(childResult.failure()).isInstanceOf(IllegalStateException.class);
    assertThat(childResult.failure())
        .hasMessageThat()
        .contains("returned without invoking the wrapped runnable");
  }

  @Test
  @InStrand
  public void observeResultCancellingAfter_futureTaskTimerExpiry_runsCancelOffTimerThread()
      throws Exception {
    SettableFuture<String> delegate = SettableFuture.create();
    CountDownLatch enteredGet = new CountDownLatch(1);
    AtomicInteger cancelCalls = new AtomicInteger();
    Future<String> future = new SignalingFuture<>(delegate, enteredGet, cancelCalls);
    AtomicReference<String> cancelListenerThreadName = new AtomicReference<>();
    delegate.addListener(
        () -> cancelListenerThreadName.set(Thread.currentThread().getName()), directExecutor());

    Strand<String> strand = Strands.toStrand(future);
    assertThat(enteredGet.await(5, SECONDS)).isTrue();
    assertThat(strand.state()).isEqualTo(Strand.State.RUNNING);

    Optional<Result<String>> observed = strand.observeResultCancellingAfter(Duration.ofMillis(20));
    assertThat(observed).isEmpty();
    assertThat(delegate.isCancelled()).isTrue();
    assertThat(cancelListenerThreadName.get()).isNotNull();
    assertThat(cancelListenerThreadName.get()).doesNotContain("Deadline-Timer");

    Result<String> terminal = strand.awaitResult();
    assertThat(strand.state()).isEqualTo(Strand.State.TIMED_OUT);
    assertThat(terminal.failure()).isInstanceOf(TimeoutException.class);
    // Upstream future.cancel(true) must fire strictly once (no duplicate call from FutureTask.run).
    assertThat(cancelCalls.get()).isEqualTo(1);
    // Running FutureTask cancellation must not attach a spurious CancellationException onto
    // TimeoutException.
    assertThat(terminal.failure().getSuppressed()).isEmpty();
  }

  @Test
  @InStrand
  public void toStrand_covariantFutureAndNullCauseFailedFuture_handledCleanly() throws Exception {
    SettableFuture<String> succeeded = SettableFuture.create();
    succeeded.set("covariant-ok");
    Strand<CharSequence> covariant = Strands.<CharSequence>toStrand(succeeded);
    assertThat(covariant.await().toString()).isEqualTo("covariant-ok");

    // Deliberately implements Future directly to simulate a custom Future returning null from
    // exceptionNow() on ExecutionException(null).
    @SuppressWarnings("ShouldNotSubclass")
    Future<String> nullCauseFailed =
        new Future<>() {
          @Override
          public boolean cancel(boolean mayInterruptIfRunning) {
            return false;
          }

          @Override
          public boolean isCancelled() {
            return false;
          }

          @Override
          public boolean isDone() {
            return true;
          }

          @Override
          public String get() throws ExecutionException {
            throw new ExecutionException(null);
          }

          @Override
          public String get(long timeout, TimeUnit unit) throws ExecutionException {
            throw new ExecutionException(null);
          }

          @Override
          public State state() {
            return State.FAILED;
          }

          @Override
          @SuppressWarnings("nullness") // Deliberately simulates ExecutionException(null).
          public Throwable exceptionNow() {
            return null;
          }
        };
    Strand<String> failedStrand = Strands.toStrand(nullCauseFailed);
    Result<String> failedResult = failedStrand.awaitResult();
    assertThat(failedStrand.state()).isEqualTo(Strand.State.FAILED);
    assertThat(failedResult.failure()).isInstanceOf(ExecutionException.class);
  }

  @Test
  public void runningFutureTask_cancelledWhileRunning_noSpuriousSuppressedOrEscalation()
      throws Exception {
    List<Throwable> escalations = Collections.synchronizedList(new ArrayList<>());
    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler((source, cause) -> escalations.add(cause))
            .overlay(Environment.defaultEnvironment());

    StrandsFuture<Result<String>> future =
        Strands.concurrent(
            env,
            () -> {
              CountDownLatch enteredGet1 = new CountDownLatch(1);
              AtomicInteger cancelCalls1 = new AtomicInteger();
              Strand<String> delivered =
                  Strands.toStrand(
                      new SignalingFuture<>(SettableFuture.create(), enteredGet1, cancelCalls1));
              assertThat(enteredGet1.await(5, SECONDS)).isTrue();
              assertThat(delivered.state()).isEqualTo(Strand.State.RUNNING);
              delivered.cancel();
              Result<String> res = delivered.awaitResult();
              assertThat(cancelCalls1.get()).isEqualTo(1);

              // Also leave a second running FutureTask cancelled & UNDELIVERED through Scope exit
              // to verify Part 2 sees zero spurious cleanup failures to escalate.
              CountDownLatch enteredGet2 = new CountDownLatch(1);
              AtomicInteger cancelCalls2 = new AtomicInteger();
              Strand<String> undelivered =
                  Strands.toStrand(
                      new SignalingFuture<>(SettableFuture.create(), enteredGet2, cancelCalls2));
              assertThat(enteredGet2.await(5, SECONDS)).isTrue();
              undelivered.cancel();
              ((AbstractStrand<?>) undelivered).awaitTerminalUninterruptibly();
              assertThat(cancelCalls2.get()).isEqualTo(1);
              return res;
            });

    Result<String> result = future.get(5, SECONDS);
    assertThat(result.failure()).isInstanceOf(CancellationException.class);
    assertThat(result.failure().getSuppressed()).isEmpty();
    assertThat(escalations).isEmpty();
  }

  @Test
  public void preCancelledStrand_invokesContextDiscardOnceAndRoutesDiscardFailure()
      throws Exception {
    AtomicInteger discardCalls = new AtomicInteger();
    AtomicReference<@Nullable Runnable> lastWrapped = new AtomicReference<>();
    AtomicReference<@Nullable Runnable> lastDiscarded = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> discardToThrow = new AtomicReference<>();
    AtomicBoolean failInstall = new AtomicBoolean(false);
    AtomicBoolean bodyRan = new AtomicBoolean(false);

    Environment env =
        envWithContextOp(
            new ContextPropagationOperator() {
              @Override
              public Runnable apply(Runnable task) {
                Runnable wrapped =
                    () -> {
                      if (failInstall.compareAndSet(true, false)) {
                        throw new IllegalStateException("install boom");
                      }
                      task.run();
                    };
                lastWrapped.set(wrapped);
                return wrapped;
              }

              @Override
              public void discard(Runnable wrapped) {
                discardCalls.incrementAndGet();
                lastDiscarded.set(wrapped);
                Throwable toThrow = discardToThrow.getAndSet(null);
                if (toThrow != null) {
                  throw Exceptions.sneakyThrow(toThrow);
                }
              }
            });

    Strands.concurrent(
            env,
            () -> {
              // 1. Normal completion never calls discard.
              assertThat(Strands.async(() -> 1).await()).isEqualTo(1);
              assertThat(discardCalls.get()).isEqualTo(0);

              // 2. Stage 2 install failure never calls discard.
              failInstall.set(true);
              assertThat(Strands.async(() -> 2).awaitResult().failure())
                  .isInstanceOf(IllegalStateException.class);
              assertThat(discardCalls.get()).isEqualTo(0);

              // 3. Stage 1 pre-cancel calls discard once with exact wrapped instance; body skipped.
              Strand<Integer> preCancelled =
                  Strands.async(() -> {
                    bodyRan.set(true);
                    return 3;
                  });
              Runnable expectedWrapped = lastWrapped.get();
              preCancelled.cancel();
              Result<Integer> r1 = preCancelled.awaitResult();
              assertThat(bodyRan.get()).isFalse();
              assertThat(discardCalls.get()).isEqualTo(1);
              assertThat(lastDiscarded.get()).isSameInstanceAs(expectedWrapped);
              assertThat(r1.failure()).isInstanceOf(CancellationException.class);
              assertThat(r1.failure().getSuppressed()).isEmpty();

              // 4. Non-IE discard failure attaches as suppressed onto CancellationException.
              IOException discardBoom = new IOException("discard boom");
              discardToThrow.set(discardBoom);
              Strand<Integer> preCancelledWithBoom = Strands.async(() -> 4);
              preCancelledWithBoom.cancel();
              Result<Integer> r2 = preCancelledWithBoom.awaitResult();
              assertThat(r2.failure()).isInstanceOf(CancellationException.class);
              assertThat(r2.failure().getSuppressed()).asList().containsExactly(discardBoom);

              // 5. Sneaky InterruptedException from discard is absorbed cleanly.
              discardToThrow.set(new InterruptedException("discard ie"));
              Strand<Integer> preCancelledWithIe = Strands.async(() -> 5);
              preCancelledWithIe.cancel();
              Result<Integer> r3 = preCancelledWithIe.awaitResult();
              assertThat(r3.failure()).isInstanceOf(CancellationException.class);
              assertThat(r3.failure().getSuppressed()).isEmpty();
              return null;
            })
        .get(5, SECONDS);
  }

  @Test
  public void launchFailure_rollsBackScopeRegistrationAndDiscardsCapturedContext()
      throws Exception {
    AtomicInteger discardCalls = new AtomicInteger();
    AtomicBoolean returnNullNext = new AtomicBoolean(false);
    AtomicBoolean throwOnApplyNext = new AtomicBoolean(false);
    AtomicBoolean rejectBackingNext = new AtomicBoolean(false);
    RejectedExecutionException launchBoom = new RejectedExecutionException("reject child");
    IllegalStateException applyBoom = new IllegalStateException("apply boom");
    IllegalStateException discardBoom = new IllegalStateException("rollback discard boom");

    ExecutorService backingPool =
        Executors.newSingleThreadExecutor(r -> {
          Thread t = new Thread(r, "async-rollback-carrier");
          t.setDaemon(true);
          return t;
        });
    try {
      Environment env =
          Environment.configureOverlay()
              .backingExecutor(cmd -> {
                if (rejectBackingNext.compareAndSet(true, false)) {
                  throw launchBoom;
                }
                backingPool.execute(cmd);
              })
              .overlay(
                  envWithContextOp(
                      new ContextPropagationOperator() {
                        @Override
                        @SuppressWarnings("nullness") // Deliberately returning null on flag.
                        public Runnable apply(Runnable task) {
                          if (returnNullNext.compareAndSet(true, false)) {
                            return null;
                          }
                          if (throwOnApplyNext.compareAndSet(true, false)) {
                            throw applyBoom;
                          }
                          return () -> task.run();
                        }

                        @Override
                        public void discard(Runnable wrapped) {
                          discardCalls.incrementAndGet();
                          throw discardBoom;
                        }
                      }));

      Strands.concurrent(
              env,
              () -> {
                Scope current = Scope.current();

                // 1. op.apply returning null or throwing rolls back without touching scope/discard.
                returnNullNext.set(true);
                assertThrows(NullPointerException.class, () -> Strands.async(() -> 1));
                throwOnApplyNext.set(true);
                IllegalStateException thrownApply =
                    assertThrows(IllegalStateException.class, () -> Strands.async(() -> 1));
                assertThat(thrownApply).isSameInstanceAs(applyBoom);
                assertThat(discardCalls.get()).isEqualTo(0);
                assertThat(current.trackedOwnedStrandCount()).isEqualTo(0);
                return null;
              })
          .get(5, SECONDS);

      // 2. Post-capture thread.start() rejection rolls back registration and discards context
      // (suppressing discardBoom onto launchBoom). Launch from an external thread while root VT
      // is parked so the backingExecutor receives the child VT start synchronously.
      CountDownLatch parked = new CountDownLatch(1);
      CountDownLatch release = new CountDownLatch(1);
      AtomicReference<@Nullable Scope> scopeRef = new AtomicReference<>();
      AtomicReference<@Nullable Thread> rootVtRef = new AtomicReference<>();
      StrandsFuture<String> future =
          Strands.concurrent(
              env,
              () -> {
                scopeRef.set(Scope.current());
                rootVtRef.set(Thread.currentThread());
                parked.countDown();
                assertThat(release.await(5, SECONDS)).isTrue();
                assertThat(Scope.current().trackedOwnedStrandCount()).isEqualTo(0);
                return "rolled-back";
              });
      try {
        assertThat(parked.await(5, SECONDS)).isTrue();
        Thread rootVt = rootVtRef.get();
        long deadline = System.nanoTime() + SECONDS.toNanos(5);
        while (rootVt.getState() != Thread.State.TIMED_WAITING && System.nanoTime() < deadline) {
          Thread.onSpinWait();
        }
        CountDownLatch carrierIdle = new CountDownLatch(1);
        backingPool.execute(carrierIdle::countDown);
        assertThat(carrierIdle.await(5, SECONDS)).isTrue();

        AsyncStrand<Integer> doomed =
            new AsyncStrand<>(scopeRef.get(), () -> 1, ScopeExitPolicy.AWAIT_AND_REPORT, false);
        AtomicBoolean abortedListenerRan = new AtomicBoolean(false);
        assertThat(doomed.registerListener(() -> abortedListenerRan.set(true))).isNotNull();
        rejectBackingNext.set(true);
        RejectedExecutionException thrown =
            assertThrows(RejectedExecutionException.class, doomed::start);
        assertThat(thrown).isSameInstanceAs(launchBoom);
        assertThat(thrown.getSuppressed()).asList().containsExactly(discardBoom);
        assertThat(discardCalls.get()).isEqualTo(1);
        assertThat(scopeRef.get().trackedOwnedStrandCount()).isEqualTo(0);
        assertThat(scopeRef.get().trackedAwaitAndReportCount()).isEqualTo(0);
        assertThat(doomed.state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
        assertThat(doomed.isOutcomeDelivered()).isTrue();
        assertThat(doomed.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
        assertThat(abortedListenerRan.get()).isTrue();

        // Snapshot launch rejection rolls back without calling snapshot.discard().
        AtomicInteger snapshotDiscardCalls = new AtomicInteger();
        ContextPropagationOperator snapshotOp =
            new ContextPropagationOperator() {
              @Override
              public Runnable apply(Runnable task) {
                return task;
              }

              @Override
              public void discard(Runnable wrapped) {
                snapshotDiscardCalls.incrementAndGet();
              }
            };
        AsyncStrand<Integer> doomedSnap =
            new AsyncStrand<>(scopeRef.get(), () -> 2, ScopeExitPolicy.UNASSIGNED, false);
        rejectBackingNext.set(true);
        assertThrows(
            RejectedExecutionException.class, () -> doomedSnap.tryStartWithSnapshot(snapshotOp));
        assertThat(snapshotDiscardCalls.get()).isEqualTo(0);
        assertThat(doomedSnap.state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
        assertThat(scopeRef.get().trackedOwnedStrandCount()).isEqualTo(0);

        // Pre-timed-out doomed strand (already in CANCELLING with deferred cancel hook before
        // start() rejects) preserves its promised TIMED_OUT stop state and executes the deferred
        // CancellableTask.cancel() hook inside abortUnstarted().
        AtomicBoolean cancelHookRan = new AtomicBoolean(false);
        AsyncStrand.CancellableTask<String, RuntimeException> cancellableTask =
            new AsyncStrand.CancellableTask<>() {
              @Override
              public String run() {
                return "never";
              }

              @Override
              public void cancel() {
                cancelHookRan.set(true);
              }
            };
        AsyncStrand<String> doomedCancelling =
            new AsyncStrand<>(scopeRef.get(), cancellableTask, ScopeExitPolicy.UNASSIGNED, false);
        var _ = doomedCancelling.initiateTimeoutFromTimer();
        assertThat(doomedCancelling.state()).isEqualTo(Strand.State.CANCELLING);
        assertThat(cancelHookRan.get()).isFalse();
        rejectBackingNext.set(true);
        assertThrows(RejectedExecutionException.class, doomedCancelling::start);
        assertThat(doomedCancelling.state()).isEqualTo(Strand.State.TIMED_OUT);
        assertThat(cancelHookRan.get()).isTrue();
        assertThat(scopeRef.get().trackedOwnedStrandCount()).isEqualTo(0);
      } finally {
        release.countDown();
      }
      assertThat(future.get(5, SECONDS)).isEqualTo("rolled-back");
    } finally {
      backingPool.shutdownNow();
      assertThat(backingPool.awaitTermination(5, SECONDS)).isTrue();
    }
  }

  @Test
  public void outcomeAccess_enforcesValidationBeforeScopeAndDescendantVisibility()
      throws Exception {
    AtomicReference<@Nullable Strand<Integer>> childStrandRef = new AtomicReference<>();

    strands.run(() -> {
      Strand<Integer> outerStrand = Strands.async(() -> 10);
      assertThat(
              Strands.scope(() -> {
                // Downward observation from descendant scope succeeds.
                assertThat(outerStrand.observeResultFor(Duration.ofSeconds(5))).isPresent();
                Strand<Integer> inner = Strands.async(() -> 20);
                assertThat(inner.await()).isEqualTo(20);
                childStrandRef.set(inner);
                return inner.observeResultNow().orElseThrow().value();
              }))
          .isEqualTo(20);

      // Ancestor scope cannot access child-scope strand on ANY of the 7 outcome-access methods.
      Strand<Integer> childStrand = childStrandRef.get();
      assertAllOutcomeAccessThrowsIllegalState(childStrand);

      // Sibling scope cannot access sibling strand on ANY of the 7 outcome-access methods.
      var _ =
          Strands.scope(() -> {
            assertAllOutcomeAccessThrowsIllegalState(childStrand);
            return null;
          });
      return null;
    });

    // Outside any scope: argument validation runs BEFORE scope check (NPE / IAE, not ISE).
    Strand<Integer> outOfScope = childStrandRef.get();
    assertThrows(NullPointerException.class, () -> outOfScope.observeResultFor(null));
    assertThrows(NullPointerException.class, () -> outOfScope.observeResultCancellingAfter(null));
    assertThrows(NullPointerException.class, () -> outOfScope.awaitCancellingAfter(null));
    assertThrows(NullPointerException.class, () -> outOfScope.awaitResultCancellingAfter(null));
    Duration neg = Duration.ofMillis(-1);
    assertThrows(IllegalArgumentException.class, () -> outOfScope.observeResultFor(neg));
    assertThrows(
        IllegalArgumentException.class, () -> outOfScope.observeResultCancellingAfter(neg));
    assertThrows(IllegalArgumentException.class, () -> outOfScope.awaitCancellingAfter(neg));
    assertThrows(IllegalArgumentException.class, () -> outOfScope.awaitResultCancellingAfter(neg));
    // Valid arguments outside any scope throw IllegalStateException across all 7 methods.
    assertAllOutcomeAccessThrowsIllegalState(outOfScope);
  }

  @Test
  @InStrand
  public void fastPaths_whenCallerPreInterrupted_returnImmediatelyAndPreserveInterruptBit()
      throws Throwable {
    Strand<Integer> terminal = Strands.async(() -> 55);
    assertThat(terminal.await()).isEqualTo(55);

    ImmutableList<ThrowingRunnable> terminalFastPaths =
        ImmutableList.of(
            () -> assertThat(terminal.await()).isEqualTo(55),
            () -> assertThat(terminal.awaitResult().value()).isEqualTo(55),
            () -> assertThat(terminal.awaitCancellingAfter(Duration.ZERO)).isEqualTo(55),
            () -> assertThat(terminal.awaitCancellingAfter(Duration.ofSeconds(1))).isEqualTo(55),
            () ->
                assertThat(terminal.awaitResultCancellingAfter(Duration.ZERO).value())
                    .isEqualTo(55),
            () ->
                assertThat(terminal.awaitResultCancellingAfter(Duration.ofSeconds(1)).value())
                    .isEqualTo(55),
            () -> assertThat(terminal.observeResultNow().orElseThrow().value()).isEqualTo(55),
            () ->
                assertThat(terminal.observeResultFor(Duration.ZERO).orElseThrow().value())
                    .isEqualTo(55),
            () ->
                assertThat(terminal.observeResultFor(Duration.ofSeconds(1)).orElseThrow().value())
                    .isEqualTo(55),
            () ->
                assertThat(
                        terminal.observeResultCancellingAfter(Duration.ZERO).orElseThrow().value())
                    .isEqualTo(55),
            () ->
                assertThat(
                        terminal
                            .observeResultCancellingAfter(Duration.ofSeconds(1))
                            .orElseThrow()
                            .value())
                    .isEqualTo(55));
    for (ThrowingRunnable call : terminalFastPaths) {
      Thread.currentThread().interrupt();
      try {
        call.run();
        assertThat(Thread.currentThread().isInterrupted()).isTrue();
      } finally {
        var _ = Thread.interrupted();
      }
    }

    // Non-terminal observeResultFor(ZERO) returns empty immediately without clearing interrupt bit.
    CountDownLatch gate = new CountDownLatch(1);
    Strand<Integer> running =
        Strands.async(() -> {
          gate.await();
          return 1;
        });
    Thread.currentThread().interrupt();
    try {
      assertThat(running.observeResultFor(Duration.ZERO)).isEmpty();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
      gate.countDown();
    }
    assertThat(running.await()).isEqualTo(1);

    // Post-timeout waiter interruption during CANCELLING unwinding ([CORE-STRAND-4]): waiter throws
    // InterruptedException with bit cleared, target remains undelivered until finally finishes and
    // transitions to TIMED_OUT.
    CountDownLatch targetInFinally = new CountDownLatch(1);
    CountDownLatch releaseFinally = new CountDownLatch(1);
    Strand<Integer> slowCleanup =
        Strands.async(() -> {
          try {
            new CountDownLatch(1).await();
            return 1;
          } finally {
            targetInFinally.countDown();
            Uninterruptibles.awaitUninterruptibly(releaseFinally);
          }
        });
    AtomicBoolean waiterClearedInterrupt = new AtomicBoolean(false);
    try {
      Strand<Void> waiter =
          Strands.async(() -> {
            assertThrows(
                InterruptedException.class, () -> slowCleanup.awaitCancellingAfter(Duration.ZERO));
            waiterClearedInterrupt.set(!Thread.currentThread().isInterrupted());
            return null;
          });
      assertThat(targetInFinally.await(5, SECONDS)).isTrue();
      assertThat(slowCleanup.state()).isEqualTo(Strand.State.CANCELLING);
      waiter.cancel();
      assertThat(waiter.awaitResult().failure()).isInstanceOf(CancellationException.class);
      assertThat(waiterClearedInterrupt.get()).isTrue();
      assertThat(((AbstractStrand<?>) slowCleanup).isOutcomeDelivered()).isFalse();
    } finally {
      releaseFinally.countDown();
    }
    Result<Integer> timedOutResult = slowCleanup.awaitResult();
    assertThat(slowCleanup.state()).isEqualTo(Strand.State.TIMED_OUT);
    assertThat(timedOutResult.failure()).isInstanceOf(TimeoutException.class);
  }

  @Test
  public void implicitCancelAndDiscard_onTimeoutAndPostTerminalCancel_suppressesEscalations()
      throws Exception {
    List<UnhandledSource> escalations = new CopyOnWriteArrayList<>();
    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler((source, cause) -> escalations.add(source))
            .overlay(Environment.defaultEnvironment());

    Strands.concurrent(
            env,
            () -> {
              // 1. Expiring observeResultCancellingAfter (ZERO & positive) on Unassigned and
              // Await-and-Report strands applies implicit Cancel and Discard.
              Strand<Integer> unassignedZero =
                  Strands.async(() -> {
                    new CountDownLatch(1).await();
                    return 1;
                  });
              assertThat(unassignedZero.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
              assertThrows(IllegalStateException.class, unassignedZero::onScopeExitAwaitAndReport);

              Strand<Void> launchedTimed =
                  Strands.launch(() -> {
                    new CountDownLatch(1).await();
                  });
              assertThat(launchedTimed.observeResultCancellingAfter(Duration.ofMillis(10)))
                  .isEmpty();
              assertThrows(IllegalStateException.class, launchedTimed::onScopeExitAwaitAndReport);

              // 2. Post-terminal cancel() on AsyncStrand (SUCCEEDED & FAILED) and ImmediateStrand
              // (succeeded & failed) applies Cancel and Discard without changing state/delivery.
              Strand<Integer> asyncOk = Strands.async(() -> 10);
              ((AbstractStrand<?>) asyncOk).awaitTerminalUninterruptibly();
              asyncOk.cancel();
              assertThat(asyncOk.state()).isEqualTo(Strand.State.SUCCEEDED);
              assertThat(((AbstractStrand<?>) asyncOk).isOutcomeDelivered()).isFalse();
              assertThrows(IllegalStateException.class, asyncOk::onScopeExitAwaitAndReport);

              Strand<Integer> asyncFail =
                  Strands.<Integer>async(() -> {
                    throw new IOException("async-fail");
                  });
              ((AbstractStrand<?>) asyncFail).awaitTerminalUninterruptibly();
              asyncFail.cancel();
              assertThat(asyncFail.state()).isEqualTo(Strand.State.FAILED);
              assertThat(((AbstractStrand<?>) asyncFail).isOutcomeDelivered()).isFalse();

              Strand<Integer> immOk = Strands.toStrand(Futures.immediateFuture(11));
              immOk.cancel();
              assertThat(immOk.state()).isEqualTo(Strand.State.SUCCEEDED);
              assertThat(((AbstractStrand<?>) immOk).isOutcomeDelivered()).isFalse();
              assertThrows(IllegalStateException.class, immOk::onScopeExitAwaitAndReport);

              Strand<Integer> immFail =
                  Strands.toStrand(Futures.immediateFailedFuture(new IOException("imm-fail")));
              immFail.cancel();
              assertThat(immFail.state()).isEqualTo(Strand.State.FAILED);
              assertThat(((AbstractStrand<?>) immFail).isOutcomeDelivered()).isFalse();
              return null;
            })
        .get(5, SECONDS);

    assertThat(escalations).isEmpty();
  }

  @Test
  public void outcomeAccess_marksOutcomeDeliveredOnPresentTerminalAndNotOnEmptyOrCancel()
      throws Exception {
    List<UnhandledSource> escalations = new CopyOnWriteArrayList<>();
    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler((source, cause) -> escalations.add(source))
            .overlay(Environment.defaultEnvironment());

    Strands.concurrent(
            env,
            () -> {
              // 1. Already-terminal awaitResult().
              AbstractStrand<Integer> s1 = (AbstractStrand<Integer>) Strands.async(() -> 1);
              s1.awaitTerminalUninterruptibly();
              assertThat(s1.isOutcomeDelivered()).isFalse();
              assertThat(s1.awaitResult().value()).isEqualTo(1);
              assertThat(s1.isOutcomeDelivered()).isTrue();

              // 2. observeResultNow() on present terminal.
              AbstractStrand<Integer> s2 = (AbstractStrand<Integer>) Strands.async(() -> 2);
              s2.awaitTerminalUninterruptibly();
              assertThat(s2.observeResultNow()).isPresent();
              assertThat(s2.isOutcomeDelivered()).isTrue();

              // 3. Already-terminal observeResultFor(ZERO).
              AbstractStrand<Integer> s3 = (AbstractStrand<Integer>) Strands.async(() -> 3);
              s3.awaitTerminalUninterruptibly();
              assertThat(s3.observeResultFor(Duration.ZERO)).isPresent();
              assertThat(s3.isOutcomeDelivered()).isTrue();

              // 4. Slow-path observeResultFor(5s).
              CountDownLatch gate4 = new CountDownLatch(1);
              AbstractStrand<Integer> s4 =
                  (AbstractStrand<Integer>)
                      Strands.async(() -> {
                        assertThat(gate4.await(5, SECONDS)).isTrue();
                        return 4;
                      });
              var _ = Strands.launch(gate4::countDown);
              assertThat(s4.observeResultFor(Duration.ofSeconds(5))).isPresent();
              assertThat(s4.isOutcomeDelivered()).isTrue();

              // 5. Already-terminal observeResultCancellingAfter(ZERO).
              AbstractStrand<Integer> s5 = (AbstractStrand<Integer>) Strands.async(() -> 5);
              s5.awaitTerminalUninterruptibly();
              assertThat(s5.observeResultCancellingAfter(Duration.ZERO)).isPresent();
              assertThat(s5.isOutcomeDelivered()).isTrue();

              // 6. Completed-before-deadline observeResultCancellingAfter(5s) (SUCCEEDED & FAILED)
              // marks delivered and leaves policy UNASSIGNED (no Cancel and Discard applied).
              CountDownLatch gate6 = new CountDownLatch(1);
              AbstractStrand<Integer> s6 =
                  (AbstractStrand<Integer>)
                      Strands.async(() -> {
                        assertThat(gate6.await(5, SECONDS)).isTrue();
                        return 6;
                      });
              var _ = Strands.launch(gate6::countDown);
              assertThat(s6.observeResultCancellingAfter(Duration.ofSeconds(5))).isPresent();
              assertThat(s6.isOutcomeDelivered()).isTrue();
              assertThat(s6.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.UNASSIGNED);

              // 7. Empty observations and cancel() leave isOutcomeDelivered() == false.
              AbstractStrand<Integer> s7 =
                  (AbstractStrand<Integer>)
                      Strands.async(() -> {
                        new CountDownLatch(1).await();
                        return 7;
                      });
              assertThat(s7.observeResultNow()).isEmpty();
              assertThat(s7.observeResultFor(Duration.ZERO)).isEmpty();
              assertThat(s7.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
              assertThat(s7.isOutcomeDelivered()).isFalse();
              s7.cancel();
              assertThat(s7.isOutcomeDelivered()).isFalse();
              return null;
            })
        .get(5, SECONDS);

    assertThat(escalations).isEmpty();
  }

  @Test
  public void bridgedFuture_cancelHookIsolationOnceGateAndReentrantZeroDeadline() throws Exception {
    record Escalation(UnhandledSource source, Throwable cause) {}
    List<Escalation> escalations = new CopyOnWriteArrayList<>();
    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler(
                (source, cause) -> escalations.add(new Escalation(source, cause)))
            .overlay(Environment.defaultEnvironment());

    RuntimeException cancelBoom = new RuntimeException("cancel-hook-boom");
    RuntimeException timeoutCancelBoom = new RuntimeException("timeout-cancel-boom");
    RuntimeException scopeExitCancelBoom = new RuntimeException("scope-exit-cancel-boom");

    Strands.concurrent(
            env,
            () -> {
              // 1. Throwing cancel(true) on strand.cancel(): isolated, called once, suppressed.
              AtomicInteger cancelCalls1 = new AtomicInteger();
              CountDownLatch entered1 = new CountDownLatch(1);
              Strand<String> s1 =
                  Strands.toStrand(new ThrowingCancelFuture(entered1, cancelCalls1, cancelBoom));
              assertThat(entered1.await(5, SECONDS)).isTrue();
              s1.cancel(); // Must not throw!
              Result<String> r1 = s1.awaitResult();
              assertThat(s1.state()).isEqualTo(Strand.State.CANCELLED);
              assertThat(cancelCalls1.get()).isEqualTo(1);
              assertThat(r1.failure().getSuppressed()).asList().containsExactly(cancelBoom);

              // 2. Throwing cancel(true) on timeout: isolated, called once, suppressed.
              AtomicInteger cancelCalls2 = new AtomicInteger();
              CountDownLatch entered2 = new CountDownLatch(1);
              Strand<String> s2 =
                  Strands.toStrand(
                      new ThrowingCancelFuture(entered2, cancelCalls2, timeoutCancelBoom));
              assertThat(entered2.await(5, SECONDS)).isTrue();
              assertThat(s2.observeResultCancellingAfter(Duration.ofMillis(15))).isEmpty();
              Result<String> r2 = s2.awaitResult();
              assertThat(s2.state()).isEqualTo(Strand.State.TIMED_OUT);
              assertThat(cancelCalls2.get()).isEqualTo(1);
              assertThat(r2.failure().getSuppressed()).asList().containsExactly(timeoutCancelBoom);

              // 3. Sneaky InterruptedException from cancel(true): absorbed & bit restored.
              AtomicInteger cancelCalls3 = new AtomicInteger();
              CountDownLatch entered3 = new CountDownLatch(1);
              Strand<String> s3 =
                  Strands.toStrand(
                      new ThrowingCancelFuture(
                          entered3, cancelCalls3, new InterruptedException("cancel-ie")));
              assertThat(entered3.await(5, SECONDS)).isTrue();
              s3.cancel();
              assertThat(Thread.interrupted()).isTrue();
              Result<String> r3 = s3.awaitResult();
              assertThat(cancelCalls3.get()).isEqualTo(1);
              assertThat(r3.failure().getSuppressed()).isEmpty();

              // 4. Re-entrant directExecutor() listener calling
              // observeResultCancellingAfter(Duration.ZERO) must NOT self-deadlock!
              SettableFuture<String> reentrantFuture = SettableFuture.create();
              AtomicBoolean reentrantReturnedEmpty = new AtomicBoolean(false);
              Strand<String> reentrantStrand = Strands.toStrand(reentrantFuture);
              reentrantFuture.addListener(
                  () -> {
                    try {
                      reentrantReturnedEmpty.set(
                          reentrantStrand.observeResultCancellingAfter(Duration.ZERO).isEmpty());
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                      throw new AssertionError(e);
                    }
                  },
                  directExecutor());
              reentrantStrand.cancel();
              assertThat(reentrantReturnedEmpty.get()).isTrue();
              assertThat(reentrantStrand.awaitResult().failure())
                  .isInstanceOf(CancellationException.class);

              // 5. Undelivered Cancel-and-Discard throwing cancel(true) escalates at Scope exit.
              AtomicInteger cancelCalls5 = new AtomicInteger();
              CountDownLatch entered5 = new CountDownLatch(1);
              var _ =
                  Strands.toStrand(
                          new ThrowingCancelFuture(entered5, cancelCalls5, scopeExitCancelBoom))
                      .onScopeExitCancelAndDiscard();
              assertThat(entered5.await(5, SECONDS)).isTrue();
              return null;
            })
        .get(5, SECONDS);

    assertThat(escalations).hasSize(1);
    assertThat(escalations.get(0).source())
        .isEqualTo(UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE);
    assertThat(escalations.get(0).cause()).isSameInstanceAs(scopeExitCancelBoom);
  }

  @Test
  public void immediateStrand_ownedByScopePreCancelledFutureEntersFailedAndWrapperUnwrapping()
      throws Exception {
    record Escalation(UnhandledSource source, Throwable cause) {}
    List<Escalation> escalations = new CopyOnWriteArrayList<>();
    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler(
                (source, cause) -> escalations.add(new Escalation(source, cause)))
            .overlay(Environment.defaultEnvironment());
    IOException immediateBoom = new IOException("immediate-boom");

    // 1. Undelivered ImmediateStrand (succeeded + failed) escalates UNDELIVERED_STRAND_OUTCOME
    // (proving ImmediateStrand.create calls scope.registerOwnedStrand).
    Strands.concurrent(
            env,
            () -> {
              var _ = Strands.toStrand(Futures.immediateFuture(1));
              var _ = Strands.toStrand(Futures.immediateFailedFuture(immediateBoom));
              return null;
            })
        .get(5, SECONDS);
    assertThat(escalations).hasSize(1);
    assertThat(escalations.get(0).source()).isEqualTo(UnhandledSource.UNDELIVERED_STRAND_OUTCOME);
    assertThat(escalations.get(0).cause().getSuppressed()).asList().containsExactly(immediateBoom);
    escalations.clear();

    // 2. ImmediateStrand with onScopeExitAwaitAndReport fails Scope exit; pre-cancelled Future
    // enters State.FAILED (not CANCELLED); null immediate value succeeds; wrapper unwrapping works
    // on AsyncStrand, ImmediateStrand, and running Future throwing ExecutionException(null).
    Strands.concurrent(
            env,
            () -> {
              FailedTaskException scopeFail =
                  assertThrows(
                      FailedTaskException.class,
                      () ->
                          Strands.scope(() -> {
                            Strands.toStrand(Futures.immediateFailedFuture(immediateBoom))
                                .onScopeExitAwaitAndReport();
                            return "ok";
                          }));
              assertThat(scopeFail).hasCauseThat().isSameInstanceAs(immediateBoom);

              Strand<String> cancelledFuture = Strands.toStrand(Futures.immediateCancelledFuture());
              assertThat(cancelledFuture.state()).isEqualTo(Strand.State.FAILED);
              assertThat(cancelledFuture.awaitResult().failure())
                  .isInstanceOf(CancellationException.class);
              FailedTaskException awaitCancel =
                  assertThrows(FailedTaskException.class, cancelledFuture::await);
              assertThat(awaitCancel).hasCauseThat().isInstanceOf(CancellationException.class);

              Strand<@Nullable String> nullImmediate =
                  Strands.toStrand(Futures.<@Nullable String>immediateFuture(null));
              assertThat(nullImmediate.state()).isEqualTo(Strand.State.SUCCEEDED);
              assertThat(nullImmediate.await()).isNull();

              // Wrapper unwrapping on AsyncStrand & ImmediateStrand.
              IOException rootCause = new IOException("root-cause");
              IOException suppressed = new IOException("wrapper-suppressed");
              ExecutionException execEx = new ExecutionException(rootCause);
              execEx.addSuppressed(suppressed);
              Strand<String> wrappedAsync =
                  Strands.<String>async(() -> {
                    throw execEx;
                  });
              Result<String> unwrappedAsyncRes = wrappedAsync.awaitResult();
              assertThat(unwrappedAsyncRes.failure()).isSameInstanceAs(rootCause);
              assertThat(rootCause.getSuppressed()).asList().containsExactly(suppressed);
              FailedTaskException singleWrap =
                  assertThrows(FailedTaskException.class, wrappedAsync::await);
              assertThat(singleWrap).hasCauseThat().isSameInstanceAs(rootCause);

              IOException immRoot = new IOException("imm-root");
              Strand<String> wrappedImm =
                  Strands.toStrand(Futures.immediateFailedFuture(new FailedTaskException(immRoot)));
              assertThat(wrappedImm.awaitResult().failure()).isSameInstanceAs(immRoot);

              // Running Future whose get() throws ExecutionException(null) enters FAILED with that
              // ExecutionException intact (not NullPointerException).
              ExecutionException nullCauseExec = new ExecutionException(null);
              @SuppressWarnings("ShouldNotSubclass")
              Future<String> runningNullCause =
                  new Future<>() {
                    @Override
                    public boolean cancel(boolean mayInterruptIfRunning) {
                      return false;
                    }

                    @Override
                    public boolean isCancelled() {
                      return false;
                    }

                    @Override
                    public boolean isDone() {
                      return false;
                    }

                    @Override
                    public String get() throws ExecutionException {
                      throw nullCauseExec;
                    }

                    @Override
                    public String get(long timeout, TimeUnit unit) throws ExecutionException {
                      throw nullCauseExec;
                    }
                  };
              Strand<String> runningNullStrand = Strands.toStrand(runningNullCause);
              Result<String> runningNullRes = runningNullStrand.awaitResult();
              assertThat(runningNullStrand.state()).isEqualTo(Strand.State.FAILED);
              assertThat(runningNullRes.failure()).isSameInstanceAs(nullCauseExec);

              // Running Future whose get() throws ExecutionException(root) carrying a suppressed
              // exception preserves that suppressed entry via Exceptions.unwrap normalization.
              IOException futureRoot = new IOException("future-root");
              IOException futureWrapperSup = new IOException("future-wrapper-sup");
              ExecutionException execWithSup = new ExecutionException(futureRoot);
              execWithSup.addSuppressed(futureWrapperSup);
              @SuppressWarnings("ShouldNotSubclass")
              Future<String> runningSupExec =
                  new Future<>() {
                    @Override
                    public boolean cancel(boolean mayInterruptIfRunning) {
                      return false;
                    }

                    @Override
                    public boolean isCancelled() {
                      return false;
                    }

                    @Override
                    public boolean isDone() {
                      return false;
                    }

                    @Override
                    public String get() throws ExecutionException {
                      throw execWithSup;
                    }

                    @Override
                    public String get(long timeout, TimeUnit unit) throws ExecutionException {
                      throw execWithSup;
                    }
                  };
              Strand<String> supExecStrand = Strands.toStrand(runningSupExec);
              Result<String> supExecRes = supExecStrand.awaitResult();
              assertThat(supExecStrand.state()).isEqualTo(Strand.State.FAILED);
              assertThat(supExecRes.failure()).isSameInstanceAs(futureRoot);
              assertThat(futureRoot.getSuppressed()).asList().containsExactly(futureWrapperSup);
              return null;
            })
        .get(5, SECONDS);
    assertThat(escalations).isEmpty();
  }

  @Test
  public void strandsEntryPoints_inheritEnvironmentAndValidateNullBeforeScope() throws Exception {
    // Outside any Scope: null arguments throw NPE before Scope check, non-null throws ISE.
    assertThrows(NullPointerException.class, () -> Strands.async(null));
    assertThrows(NullPointerException.class, () -> Strands.launch(null));
    assertThrows(NullPointerException.class, () -> Strands.toStrand(null));
    assertThrows(NullPointerException.class, () -> Strands.scope(null));
    assertThrows(NullPointerException.class, () -> Strands.concurrent(null));
    Environment defaultEnv = Environment.defaultEnvironment();
    assertThrows(NullPointerException.class, () -> Strands.concurrent(defaultEnv, null));

    assertThrows(IllegalStateException.class, () -> Strands.async(() -> 1));
    assertThrows(IllegalStateException.class, () -> Strands.launch(() -> {}));
    assertThrows(IllegalStateException.class, () -> Strands.toStrand(Futures.immediateFuture(1)));
    assertThrows(IllegalStateException.class, () -> Strands.scope(() -> 1));

    // Inside a Scope: Strands.concurrent(task) and Strands.concurrent(null, task) inherit enclosing
    // Environment in a fresh ExecutionContext, while explicit Environment overrides it.
    Environment outerEnv = new Environment() {};
    Environment overrideEnv = new Environment() {};
    Strands.concurrent(
            outerEnv,
            () -> {
              ExecutionContext outerCtx = Scope.current().context();
              Strands.concurrent(() -> {
                    assertThat(Scope.current().context().environment()).isSameInstanceAs(outerEnv);
                    assertThat(Scope.current().context()).isNotSameInstanceAs(outerCtx);
                    return null;
                  })
                  .get(5, SECONDS);
              Strands.concurrent(
                      null,
                      () -> {
                        assertThat(Scope.current().context().environment())
                            .isSameInstanceAs(outerEnv);
                        return null;
                      })
                  .get(5, SECONDS);
              Strands.concurrent(
                      overrideEnv,
                      () -> {
                        assertThat(Scope.current().context().environment())
                            .isSameInstanceAs(overrideEnv);
                        return null;
                      })
                  .get(5, SECONDS);
              return null;
            })
        .get(5, SECONDS);
  }

  @Test
  public void spiHooksAndEdgePaths_tryStartWithSnapshotUniformlyUndeliveredAwaitTerminalAndState()
      throws Exception {
    // Exhaustive Strand.State.isTerminal() check across all 8 constants.
    assertThat(Strand.State.READY.isTerminal()).isFalse();
    assertThat(Strand.State.RUNNING.isTerminal()).isFalse();
    assertThat(Strand.State.CANCELLING.isTerminal()).isFalse();
    assertThat(Strand.State.SUCCEEDED.isTerminal()).isTrue();
    assertThat(Strand.State.FAILED.isTerminal()).isTrue();
    assertThat(Strand.State.CANCELLED.isTerminal()).isTrue();
    assertThat(Strand.State.TIMED_OUT.isTerminal()).isTrue();
    assertThat(Strand.State.SCOPE_SHUTDOWN.isTerminal()).isTrue();

    // Direct awaitResultCancellingAfter checks (success, null success, failure, timeout).
    strands.run(() -> {
      assertThat(Strands.async(() -> 42).awaitResultCancellingAfter(Duration.ofSeconds(5)).value())
          .isEqualTo(42);
      assertThat(
              Strands.<@Nullable String>async(() -> null)
                  .awaitResultCancellingAfter(Duration.ofSeconds(5))
                  .value())
          .isNull();
      IOException boom = new IOException("direct-fail");
      assertThat(
              Strands.<Integer>async(() -> {
                    throw boom;
                  })
                  .awaitResultCancellingAfter(Duration.ofSeconds(5))
                  .failure())
          .isSameInstanceAs(boom);
      assertThat(
              Strands.async(() -> {
                    new CountDownLatch(1).await();
                    return 1;
                  })
                  .awaitResultCancellingAfter(Duration.ZERO)
                  .failure())
          .isInstanceOf(TimeoutException.class);

      // Normal return with interrupt bit set: succeeds if child scope has no Await-and-Report wait,
      // fails with InterruptedException if an active launch() grandchild is running.
      assertThat(
              Strands.async(() -> {
                    Thread.currentThread().interrupt();
                    return "ok-interrupted";
                  })
                  .await())
          .isEqualTo("ok-interrupted");
      Result<String> interruptedWithLaunch =
          Strands.async(() -> {
                CountDownLatch childStarted = new CountDownLatch(1);
                var _ =
                    Strands.launch(() -> {
                      childStarted.countDown();
                      new CountDownLatch(1).await();
                    });
                assertThat(childStarted.await(5, SECONDS)).isTrue();
                Thread.currentThread().interrupt();
                return "discarded";
              })
              .awaitResult();
      assertThat(interruptedWithLaunch.failure()).isInstanceOf(InterruptedException.class);
      return null;
    });

    // Non-cancelling Stage 4 restore throwing InterruptedException fails with restoreIe and leaves
    // interrupt bit set on the strand thread.
    InterruptedException restoreIe = new InterruptedException("non-cancelling restore ie");
    AtomicBoolean listenerSawInterrupted = new AtomicBoolean(false);
    AtomicBoolean firstOp = new AtomicBoolean(true);
    // Intentionally throwing from finally to simulate a Stage-4 context-propagation restore
    // failure.
    @SuppressWarnings("Finally")
    Environment stage4IeEnv =
        envWithContextOp(task ->
            firstOp.compareAndSet(true, false)
                ? task
                : () -> {
                  try {
                    task.run();
                  } finally {
                    throw Exceptions.sneakyThrow(restoreIe);
                  }
                });
    Strands.concurrent(
            stage4IeEnv,
            () -> {
              AsyncStrand<String> s = (AsyncStrand<String>) Strands.async(() -> "ok");
              assertThat(
                      s.registerListener(
                          () -> listenerSawInterrupted.set(Thread.currentThread().isInterrupted())))
                  .isNotNull();
              Result<String> res = s.awaitResult();
              assertThat(s.state()).isEqualTo(Strand.State.FAILED);
              assertThat(res.failure()).isSameInstanceAs(restoreIe);
              return null;
            })
        .get(5, SECONDS);
    assertThat(listenerSawInterrupted.get()).isTrue();

    // Package-private SPI hooks: tryStartWithSnapshot (never discards reusable snapshot; returns
    // false on closed scope; rolls back on apply failure), uniformlyUndelivered, and
    // awaitTerminalUninterruptibly (preserving pre-interrupt and running deferred cancel hook).
    AtomicInteger reusableDiscardCalls = new AtomicInteger();
    ContextPropagationOperator reusableSnapshot =
        new ContextPropagationOperator() {
          @Override
          public Runnable apply(Runnable task) {
            return () -> task.run();
          }

          @Override
          public void discard(Runnable wrapped) {
            reusableDiscardCalls.incrementAndGet();
          }
        };
    AtomicReference<@Nullable Scope> closedScopeRef = new AtomicReference<>();
    strands.run(() -> {
      Scope current = Scope.current();
      closedScopeRef.set(current);

      // 1. tryStartWithSnapshot on Open scope succeeds; pre-cancel does NOT invoke discard().
      AsyncStrand<Integer> snapStrand =
          new AsyncStrand<>(current, () -> 9, ScopeExitPolicy.UNASSIGNED, false);
      assertThat(snapStrand.tryStartWithSnapshot(reusableSnapshot)).isTrue();
      snapStrand.cancel();
      assertThat(snapStrand.awaitResult().failure()).isInstanceOf(CancellationException.class);
      assertThat(reusableDiscardCalls.get()).isEqualTo(0);

      // 2. Throwing reusableSnapshot.apply() does not leak into owningScope.
      int beforeTracked = current.trackedOwnedStrandCount();
      AsyncStrand<Integer> badSnap =
          new AsyncStrand<>(current, () -> 10, ScopeExitPolicy.UNASSIGNED, false);
      assertThrows(
          IllegalStateException.class,
          () ->
              badSnap.tryStartWithSnapshot(r -> {
                throw new IllegalStateException("bad snapshot");
              }));
      assertThat(current.trackedOwnedStrandCount()).isEqualTo(beforeTracked);

      // 3. uniformlyUndelivered leaves isOutcomeDelivered() == false across await & observeNow.
      AsyncStrand<Integer> alwaysUndelivered =
          new AsyncStrand<>(current, () -> 11, ScopeExitPolicy.CANCEL_AND_DISCARD, true);
      alwaysUndelivered.start();
      assertThat(alwaysUndelivered.await()).isEqualTo(11);
      assertThat(alwaysUndelivered.observeResultNow()).isPresent();
      assertThat(alwaysUndelivered.isOutcomeDelivered()).isFalse();

      // 4. awaitTerminalUninterruptibly waits despite pre-interruption, restores interrupt bit,
      // and executes deferred AsyncStrand CancellableTask timeout cancel hook.
      SettableFuture<String> deferredFuture = SettableFuture.create();
      AsyncStrand<String> deferredStrand = startCancellableAsyncStrand(deferredFuture);
      var _ = deferredStrand.initiateTimeoutFromTimer();
      Thread.currentThread().interrupt();
      try {
        deferredStrand.awaitTerminalUninterruptibly();
        assertThat(deferredStrand.state()).isEqualTo(Strand.State.TIMED_OUT);
        assertThat(deferredFuture.isCancelled()).isTrue();
        assertThat(Thread.currentThread().isInterrupted()).isTrue();
      } finally {
        var _ = Thread.interrupted();
      }
      return null;
    });

    // tryStartWithSnapshot returns false cleanly on closed Scope without invoking snapshot.apply.
    AtomicBoolean appliedOnClosed = new AtomicBoolean(false);
    AsyncStrand<Integer> closedAttempt =
        new AsyncStrand<>(closedScopeRef.get(), () -> 12, ScopeExitPolicy.UNASSIGNED, false);
    assertThat(
            closedAttempt.tryStartWithSnapshot(r -> {
              appliedOnClosed.set(true);
              return r;
            }))
        .isFalse();
    assertThat(appliedOnClosed.get()).isFalse();
  }

  private static AsyncStrand<String> startCancellableAsyncStrand(Future<String> future) {
    return (AsyncStrand<String>)
        new AsyncStrand<>(
                Scope.current(),
                new AsyncStrand.CancellableTask<String, Exception>() {
                  @Override
                  public String run() throws Exception {
                    try {
                      return future.get();
                    } catch (CancellationException e) {
                      if (future.isCancelled()) {
                        throw new InterruptedException("cancelled");
                      }
                      throw e;
                    }
                  }

                  @Override
                  public void cancel() {
                    var _ = future.cancel(true);
                  }
                },
                ScopeExitPolicy.UNASSIGNED,
                /* uniformlyUndelivered= */ false)
            .start();
  }

  @Test
  @InStrand
  public void finishDeferredTimeoutOnWaiter_uninterruptibleFuture_runsOnWaiterAndUnblocks()
      throws Exception {
    // 1. Positive deadline expiry on a CancellableTask whose run() ignores thread interruption:
    // only finishDeferredTimeoutOnWaiter() on the waiter thread can cancel and unblock it.
    CountDownLatch enteredGet1 = new CountDownLatch(1);
    AtomicInteger cancelCalls1 = new AtomicInteger();
    AtomicReference<@Nullable Thread> cancelThread1 = new AtomicReference<>();
    UninterruptibleFuture f1 = new UninterruptibleFuture(enteredGet1, cancelCalls1, cancelThread1);
    try {
      AsyncStrand<String> s1 = startCancellableAsyncStrand(f1);
      assertThat(enteredGet1.await(5, SECONDS)).isTrue();
      assertThat(s1.observeResultCancellingAfter(Duration.ofMillis(20))).isEmpty();
      assertThat(cancelCalls1.get()).isEqualTo(1);
      assertThat(cancelThread1.get()).isSameInstanceAs(Thread.currentThread());
      assertThat(s1.awaitResult().failure()).isInstanceOf(TimeoutException.class);
      assertThat(s1.state()).isEqualTo(Strand.State.TIMED_OUT);
    } finally {
      f1.cancel(true);
    }

    // 2. Zero deadline after initiateTimeoutFromTimer() (ALREADY_CANCELLING) runs deferred cancel.
    CountDownLatch enteredGet2 = new CountDownLatch(1);
    AtomicInteger cancelCalls2 = new AtomicInteger();
    AtomicReference<@Nullable Thread> cancelThread2 = new AtomicReference<>();
    UninterruptibleFuture f2 = new UninterruptibleFuture(enteredGet2, cancelCalls2, cancelThread2);
    try {
      AsyncStrand<String> s2 = startCancellableAsyncStrand(f2);
      assertThat(enteredGet2.await(5, SECONDS)).isTrue();
      var _ = s2.initiateTimeoutFromTimer();
      assertThat(cancelCalls2.get()).isEqualTo(0);
      assertThat(s2.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
      assertThat(cancelCalls2.get()).isEqualTo(1);
      assertThat(cancelThread2.get()).isSameInstanceAs(Thread.currentThread());
      assertThat(s2.awaitResult().failure()).isInstanceOf(TimeoutException.class);
    } finally {
      f2.cancel(true);
    }

    // 3. awaitTerminalUninterruptibly() after initiateTimeoutFromTimer() runs deferred cancel and
    // unblocks instead of deadlocking.
    CountDownLatch enteredGet3 = new CountDownLatch(1);
    AtomicInteger cancelCalls3 = new AtomicInteger();
    AtomicReference<@Nullable Thread> cancelThread3 = new AtomicReference<>();
    UninterruptibleFuture f3 = new UninterruptibleFuture(enteredGet3, cancelCalls3, cancelThread3);
    try {
      AsyncStrand<String> s3 = startCancellableAsyncStrand(f3);
      assertThat(enteredGet3.await(5, SECONDS)).isTrue();
      var _ = s3.initiateTimeoutFromTimer();
      assertThat(cancelCalls3.get()).isEqualTo(0);
      s3.awaitTerminalUninterruptibly();
      assertThat(cancelCalls3.get()).isEqualTo(1);
      assertThat(s3.state()).isEqualTo(Strand.State.TIMED_OUT);
    } finally {
      f3.cancel(true);
    }

    // 4. Saturating Duration (> 292 years) does not throw ArithmeticException on wait methods.
    Strand<Integer> quick = Strands.async(() -> 99);
    assertThat(quick.observeResultFor(Duration.ofSeconds(Long.MAX_VALUE)).orElseThrow().value())
        .isEqualTo(99);
    Strand<Integer> quick2 = Strands.async(() -> 100);
    assertThat(
            quick2
                .observeResultCancellingAfter(Duration.ofSeconds(Long.MAX_VALUE))
                .orElseThrow()
                .value())
        .isEqualTo(100);
  }

  @Test
  public void resolveLostTimeoutRace_finishingSnapshotAndAlreadyCancellingPolicyOptOut()
      throws Exception {
    // 1. Hold a completing strand in FINISHING_SNAPSHOT inside strandComplete() so both positive
    // and Duration.ZERO observeResultCancellingAfter() hit ALREADY_FINISHING_OR_TERMINAL and
    // return the completed Result without cancelling or mutating policy.
    CountDownLatch enteredComplete = new CountDownLatch(1);
    CountDownLatch releaseComplete = new CountDownLatch(1);
    AtomicBoolean pauseNextComplete = new AtomicBoolean(false);
    Environment pausingEnv =
        Environment.configureOverlay()
            .eventListener(
                new EventListener() {
                  @Override
                  public void strandComplete(long runtimeNanos, Strand.State state) {
                    if (pauseNextComplete.compareAndSet(true, false)) {
                      enteredComplete.countDown();
                      Uninterruptibles.awaitUninterruptibly(releaseComplete);
                    }
                  }
                })
            .overlay(Environment.defaultEnvironment());

    StrandsFuture<Void> finishingFuture =
        Strands.concurrent(
            pausingEnv,
            () -> {
              pauseNextComplete.set(true);
              AsyncStrand<String> s = (AsyncStrand<String>) Strands.async(() -> "finished-value");
              try {
                assertThat(enteredComplete.await(5, SECONDS)).isTrue();
              } finally {
                // Under the Single-Execution Permit, counting down releaseComplete right before
                // observeResultCancellingAfter(ZERO) cannot let s finish before we hit
                // ALREADY_FINISHING_OR_TERMINAL -> resolveLostTimeoutRace() -> park (yielding
                // permit), and finally ensures strandComplete() can never hang flock.close().
                releaseComplete.countDown();
              }
              Optional<Result<String>> res = s.observeResultCancellingAfter(Duration.ZERO);
              assertThat(res).isPresent();
              assertThat(res.orElseThrow().value()).isEqualTo("finished-value");
              assertThat(s.isOutcomeDelivered()).isTrue();
              assertThat(s.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.UNASSIGNED);
              assertThat(s.state()).isEqualTo(Strand.State.SUCCEEDED);

              // Positive-deadline timer firing while strand is in FINISHING_SNAPSHOT:
              // schedule releaseComplete2 on single-threaded FIFO DeadlineTimers AFTER waiter
              // parks so the 10ms timeout deterministically executes BEFORE releaseComplete2!
              CountDownLatch enteredComplete2 = new CountDownLatch(1);
              CountDownLatch releaseComplete2 = new CountDownLatch(1);
              Environment pausingEnv2 =
                  Environment.configureOverlay()
                      .eventListener(
                          new EventListener() {
                            private final AtomicBoolean once = new AtomicBoolean(true);

                            @Override
                            public void strandComplete(long runtimeNanos, Strand.State state) {
                              if (once.compareAndSet(true, false)) {
                                enteredComplete2.countDown();
                                Uninterruptibles.awaitUninterruptibly(releaseComplete2);
                              }
                            }
                          })
                      .overlay(Environment.defaultEnvironment());
              Strands.concurrent(
                      pausingEnv2,
                      () -> {
                        AsyncStrand<String> s2 =
                            (AsyncStrand<String>) Strands.async(() -> "timer-lost-race");
                        AtomicBoolean stopReleaser2 = new AtomicBoolean(false);
                        Thread releaser2 = null;
                        try {
                          assertThat(enteredComplete2.await(5, SECONDS)).isTrue();
                          Thread waiterVt = Thread.currentThread();
                          releaser2 =
                              Thread.ofPlatform()
                                  .daemon(true)
                                  .start(() -> {
                                    long dl = System.nanoTime() + SECONDS.toNanos(5);
                                    while (!stopReleaser2.get()
                                        && waiterVt.getState() != Thread.State.WAITING
                                        && System.nanoTime() < dl) {
                                      Thread.onSpinWait();
                                    }
                                    if (!stopReleaser2.get()) {
                                      var _ =
                                          DeadlineTimers.schedule(
                                              releaseComplete2::countDown,
                                              TimeUnit.MILLISECONDS.toNanos(25));
                                    }
                                  });
                          Optional<Result<String>> res2 =
                              s2.observeResultCancellingAfter(Duration.ofMillis(10));
                          assertThat(res2).isPresent();
                          assertThat(res2.orElseThrow().value()).isEqualTo("timer-lost-race");
                          assertThat(s2.isOutcomeDelivered()).isTrue();
                          assertThat(s2.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.UNASSIGNED);
                          assertThat(s2.state()).isEqualTo(Strand.State.SUCCEEDED);
                        } finally {
                          stopReleaser2.set(true);
                          releaseComplete2.countDown();
                          if (releaser2 != null) {
                            Uninterruptibles.joinUninterruptibly(releaser2, Duration.ofSeconds(5));
                          }
                        }
                        if (releaser2 != null) {
                          assertThat(releaser2.isAlive()).isFalse();
                        }
                        return null;
                      })
                  .get(5, SECONDS);

              // 2. ALREADY_CANCELLING via SCOPE_SHUTDOWN + observeResultCancellingAfter(ZERO)
              // flips policy to CANCEL_AND_DISCARD while preserving SCOPE_SHUTDOWN stop state.
              CountDownLatch started = new CountDownLatch(1);
              CountDownLatch releaseFinally = new CountDownLatch(1);
              AsyncStrand<String> unwinding =
                  (AsyncStrand<String>)
                      Strands.async(() -> {
                        started.countDown();
                        try {
                          new CountDownLatch(1).await();
                          return "never";
                        } finally {
                          Uninterruptibles.awaitUninterruptibly(releaseFinally);
                        }
                      });
              try {
                assertThat(started.await(5, SECONDS)).isTrue();
                var _ = unwinding.initiateScopeShutdown();
                assertThat(unwinding.state()).isEqualTo(Strand.State.CANCELLING);
                assertThat(unwinding.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.UNASSIGNED);
                assertThat(unwinding.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
                assertThat(unwinding.scopeExitPolicy())
                    .isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
                assertThrows(IllegalStateException.class, unwinding::onScopeExitAwaitAndReport);
              } finally {
                releaseFinally.countDown();
              }
              assertThat(unwinding.awaitResult().failure())
                  .isInstanceOf(ScopeShutdownException.class);
              assertThat(unwinding.state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
              return null;
            });
    finishingFuture.get(10, SECONDS);
  }

  @Test
  @InStrand
  public void runCancelHookOnce_contendedCrossThread_waitsForHookBeforePublishingTerminal()
      throws Exception {
    CountDownLatch enteredGet = new CountDownLatch(1);
    CountDownLatch exitedGet = new CountDownLatch(1);
    CountDownLatch inCancel = new CountDownLatch(1);
    CountDownLatch releaseCancel = new CountDownLatch(1);
    IllegalStateException cancelBoom = new IllegalStateException("slow cancel boom");
    @SuppressWarnings("ShouldNotSubclass") // Simulates slow cancel() unblocking get() mid-cancel.
    Future<String> slowCancelFuture =
        new Future<>() {
          private final CountDownLatch unblocked = new CountDownLatch(1);

          @Override
          public boolean cancel(boolean mayInterruptIfRunning) {
            unblocked.countDown();
            inCancel.countDown();
            Uninterruptibles.awaitUninterruptibly(releaseCancel);
            throw cancelBoom;
          }

          @Override
          public boolean isCancelled() {
            return unblocked.getCount() == 0;
          }

          @Override
          public boolean isDone() {
            return isCancelled();
          }

          @Override
          public String get() throws InterruptedException {
            enteredGet.countDown();
            unblocked.await();
            exitedGet.countDown();
            throw new CancellationException();
          }

          @Override
          public String get(long timeout, TimeUnit unit) throws InterruptedException {
            return get();
          }
        };

    AsyncStrand<String> strand = startCancellableAsyncStrand(slowCancelFuture);
    assertThat(enteredGet.await(5, SECONDS)).isTrue();

    Thread externalCanceller = Thread.ofPlatform().daemon(true).start(strand::cancel);
    try {
      assertThat(inCancel.await(5, SECONDS)).isTrue();
      // Deterministic barrier: wait until CancellableTask VT exits get() (zero suspension points
      // from exitedGet.countDown() to finalizeCancelling() -> runCancelHookOnce() ->
      // hookDone.await()).
      assertThat(exitedGet.await(5, SECONDS)).isTrue();
      assertThat(strand.state()).isEqualTo(Strand.State.CANCELLING);
      // Duration.ZERO must return empty immediately without blocking on hookDone (waitIfClaimed =
      // false).
      assertThat(strand.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
      assertThat(strand.state()).isEqualTo(Strand.State.CANCELLING);
      releaseCancel.countDown();
      Uninterruptibles.joinUninterruptibly(externalCanceller, Duration.ofSeconds(5));
    } finally {
      releaseCancel.countDown();
      Uninterruptibles.joinUninterruptibly(externalCanceller, Duration.ofSeconds(5));
    }
    assertThat(externalCanceller.isAlive()).isFalse();

    Result<String> result = strand.awaitResult();
    assertThat(strand.state()).isEqualTo(Strand.State.CANCELLED);
    assertThat(result.failure()).isInstanceOf(CancellationException.class);
    assertThat(result.failure().getSuppressed()).asList().containsExactly(cancelBoom);
  }

  @SuppressWarnings("ShouldNotSubclass") // Simulates Future whose get() ignores Thread.interrupt.
  private static final class UninterruptibleFuture implements Future<String> {
    private final CountDownLatch enteredGet;
    private final AtomicInteger cancelCalls;
    private final AtomicReference<@Nullable Thread> cancelThread;
    private final CountDownLatch cancelled = new CountDownLatch(1);

    UninterruptibleFuture(
        CountDownLatch enteredGet,
        AtomicInteger cancelCalls,
        AtomicReference<@Nullable Thread> cancelThread) {
      this.enteredGet = enteredGet;
      this.cancelCalls = cancelCalls;
      this.cancelThread = cancelThread;
    }

    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
      cancelCalls.incrementAndGet();
      cancelThread.set(Thread.currentThread());
      cancelled.countDown();
      return true;
    }

    @Override
    public boolean isCancelled() {
      return cancelled.getCount() == 0;
    }

    @Override
    public boolean isDone() {
      return isCancelled();
    }

    @Override
    public String get() {
      enteredGet.countDown();
      Uninterruptibles.awaitUninterruptibly(cancelled);
      throw new CancellationException();
    }

    @Override
    public String get(long timeout, TimeUnit unit) {
      return get();
    }
  }

  private static Environment envWithContextOp(ContextPropagationOperator op) {
    return new Environment() {
      @Override
      public Optional<ContextPropagationOperator> contextPropagationOperator() {
        return Optional.of(op);
      }
    };
  }

  private static void assertAllOutcomeAccessThrowsIllegalState(Strand<?> strand) {
    assertThrows(IllegalStateException.class, strand::await);
    assertThrows(IllegalStateException.class, strand::awaitResult);
    assertThrows(IllegalStateException.class, () -> strand.awaitCancellingAfter(Duration.ZERO));
    assertThrows(
        IllegalStateException.class, () -> strand.awaitResultCancellingAfter(Duration.ZERO));
    assertThrows(IllegalStateException.class, strand::observeResultNow);
    assertThrows(IllegalStateException.class, () -> strand.observeResultFor(Duration.ZERO));
    assertThrows(
        IllegalStateException.class, () -> strand.observeResultCancellingAfter(Duration.ZERO));
  }

  @SuppressWarnings("ShouldNotSubclass") // Plain non-ListenableFuture wrapper for adapter VT tests.
  private static final class SignalingFuture<V> implements Future<V> {
    private final SettableFuture<V> delegate;
    private final CountDownLatch enteredGet;
    private final AtomicInteger cancelCalls;

    SignalingFuture(
        SettableFuture<V> delegate, CountDownLatch enteredGet, AtomicInteger cancelCalls) {
      this.delegate = delegate;
      this.enteredGet = enteredGet;
      this.cancelCalls = cancelCalls;
    }

    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
      cancelCalls.incrementAndGet();
      return delegate.cancel(mayInterruptIfRunning);
    }

    @Override
    public boolean isCancelled() {
      return delegate.isCancelled();
    }

    @Override
    public boolean isDone() {
      return delegate.isDone();
    }

    @Override
    public V get() throws InterruptedException, ExecutionException {
      enteredGet.countDown();
      return delegate.get();
    }

    @Override
    public V get(long timeout, TimeUnit unit)
        throws InterruptedException, ExecutionException, TimeoutException {
      enteredGet.countDown();
      return delegate.get(timeout, unit);
    }
  }

  @SuppressWarnings("ShouldNotSubclass") // Simulates custom Future whose cancel(true) throws.
  private static final class ThrowingCancelFuture implements Future<String> {
    private final CountDownLatch enteredGet;
    private final AtomicInteger cancelCalls;
    private final Throwable cancelFailure;
    private final CountDownLatch cancelled = new CountDownLatch(1);

    ThrowingCancelFuture(
        CountDownLatch enteredGet, AtomicInteger cancelCalls, Throwable cancelFailure) {
      this.enteredGet = enteredGet;
      this.cancelCalls = cancelCalls;
      this.cancelFailure = cancelFailure;
    }

    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
      cancelCalls.incrementAndGet();
      cancelled.countDown();
      throw Exceptions.sneakyThrow(cancelFailure);
    }

    @Override
    public boolean isCancelled() {
      return cancelled.getCount() == 0;
    }

    @Override
    public boolean isDone() {
      return isCancelled();
    }

    @Override
    public String get() throws InterruptedException {
      enteredGet.countDown();
      cancelled.await();
      throw new CancellationException();
    }

    @Override
    public String get(long timeout, TimeUnit unit) throws InterruptedException {
      return get();
    }
  }
}
