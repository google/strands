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
import com.google.common.util.concurrent.ForwardingListenableFuture;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.SettableFuture;
import com.google.common.util.concurrent.Uninterruptibles;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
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
import org.junit.function.ThrowingRunnable;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class AsyncStrandTest {

  private record Escalation(UnhandledSource source, Throwable cause) {}

  @Rule public final StrandsRule strands = StrandsRule.create();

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
      CyclicBarrier raceGate = new CyclicBarrier(2);
      AtomicReference<Object> resultRef = new AtomicReference<>();
      AtomicReference<Strand.State> stateRef = new AtomicReference<>();
      AtomicReference<Result<Integer>> repeatResultRef = new AtomicReference<>();
      AtomicReference<@Nullable Throwable> cancelError = new AtomicReference<>();

      var _ =
          strands.run(() -> {
            Strand<Integer> strand =
                Strands.async(() -> {
                  raceGate.await(5, SECONDS);
                  return 777;
                });

            Thread cancelThread =
                Thread.ofPlatform()
                    .daemon(true)
                    .start(() -> {
                      try {
                        raceGate.await(5, SECONDS);
                        strand.cancel();
                      } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        cancelError.compareAndSet(null, e);
                      } catch (Throwable t) {
                        cancelError.compareAndSet(null, t);
                      }
                    });
            boolean bodyCompleted = false;
            try {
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
              bodyCompleted = true;
            } finally {
              if (!bodyCompleted) {
                raceGate.reset();
                cancelThread.interrupt();
              }
              Uninterruptibles.joinUninterruptibly(cancelThread, Duration.ofSeconds(5));
            }
            assertThat(cancelThread.isAlive()).isFalse();
            return null;
          });

      assertThat(cancelError.get()).isNull();
      Object res = resultRef.get();
      if (res instanceof FailedTaskException fte) {
        assertThat(fte).hasCauseThat().isInstanceOf(CancellationException.class);
        assertThat(fte.getCause().getSuppressed()).isEmpty();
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
    AtomicBoolean stage4SawInterrupted = new AtomicBoolean(false);
    AtomicBoolean listenerSawInterrupted = new AtomicBoolean(true);
    AsyncStrand<String> ieStrand =
        new AsyncStrand<>(
            Scope.current(),
            () -> {
              throw expectedIe;
            },
            ScopeExitPolicy.UNASSIGNED,
            /* uniformlyUndelivered= */ false);
    assertThat(
            ieStrand.tryStartWithSnapshot(r ->
                () -> {
                  try {
                    r.run();
                  } finally {
                    stage4SawInterrupted.set(Thread.currentThread().isInterrupted());
                  }
                }))
        .isTrue();
    assertThat(
            ieStrand.registerListener(
                () -> listenerSawInterrupted.set(Thread.currentThread().isInterrupted())))
        .isNotNull();
    FailedTaskException ex5 = assertThrows(FailedTaskException.class, ieStrand::await);
    assertThat(ex5).hasCauseThat().isSameInstanceAs(expectedIe);
    assertThat(ieStrand.state()).isEqualTo(Strand.State.FAILED);
    // Stage 3 restores the VT's interrupt bit while still executing (visible to Stage 4 Restore),
    // and Stage 5 publishTerminal() scrubs it before completion listeners ([CORE-FAIL-4] #2).
    assertThat(stage4SawInterrupted.get()).isTrue();
    assertThat(listenerSawInterrupted.get()).isFalse();
  }

  @Test
  @InStrand
  public void cancel_runningTask_transitionsThroughCancellingToCancelled() throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch enteredFinally = new CountDownLatch(1);
    CountDownLatch releaseFinally = new CountDownLatch(1);
    AtomicBoolean finallyFinished = new AtomicBoolean(false);

    Strand<Integer> strand =
        Strands.async(() -> {
          started.countDown();
          try {
            new CountDownLatch(1).await();
            return 42;
          } finally {
            enteredFinally.countDown();
            assertThat(Uninterruptibles.awaitUninterruptibly(releaseFinally, 5, SECONDS)).isTrue();
            finallyFinished.set(true);
          }
        });

    try {
      assertThat(started.await(5, SECONDS)).isTrue();
      strand.cancel();
      assertThat(enteredFinally.await(5, SECONDS)).isTrue();
      // While actively unwinding finally cleanup, strand is in CANCELLING (non-terminal) and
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

    assertThat(started.await(5, SECONDS)).isTrue();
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
    assertThat(s1.state()).isEqualTo(Strand.State.READY);

    // observeResultCancellingAfter(ZERO) on non-terminal initiates TIMED_OUT and returns empty
    // without suspending or waiting for unwinding.
    assertThat(s1.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
    assertThat(s1.state()).isEqualTo(Strand.State.CANCELLING);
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
    try {
      assertThrows(
          InterruptedException.class, () -> s3.observeResultCancellingAfter(Duration.ZERO));
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
    } finally {
      var _ = Thread.interrupted();
      gate.countDown();
    }
    assertThat(s3.state().isTerminal()).isFalse();
    assertThat(s3.await()).isEqualTo(3);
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
  public void registerListener_concurrentRegisterCloseAndPublish_neverThrowsOrLosesActiveListeners()
      throws Exception {
    for (int round = 0; round < 50; round++) {
      CyclicBarrier overlap = new CyclicBarrier(3);
      CountDownLatch releaseTask = new CountDownLatch(1);
      AtomicReference<@Nullable AsyncStrand<Integer>> strandRef = new AtomicReference<>();
      AtomicInteger activeRegistered = new AtomicInteger();
      AtomicInteger activeFired = new AtomicInteger();
      AtomicReference<@Nullable Throwable> externalErr = new AtomicReference<>();

      Thread registrar =
          Thread.ofPlatform()
              .daemon(true)
              .start(() -> {
                try {
                  overlap.await(5, SECONDS);
                  AsyncStrand<Integer> s = strandRef.get();
                  assertThat(s).isNotNull();
                  for (int i = 0; i < 8; i++) {
                    AbstractStrand.ListenerRegistration reg =
                        s.registerListener(activeFired::incrementAndGet);
                    if (reg != null) {
                      activeRegistered.incrementAndGet();
                    }
                  }
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  externalErr.compareAndSet(null, e);
                } catch (Throwable t) {
                  externalErr.compareAndSet(null, t);
                }
              });

      Thread detacher =
          Thread.ofPlatform()
              .daemon(true)
              .start(() -> {
                try {
                  overlap.await(5, SECONDS);
                  AsyncStrand<Integer> s = strandRef.get();
                  assertThat(s).isNotNull();
                  for (int i = 0; i < 8; i++) {
                    AbstractStrand.ListenerRegistration reg = s.registerListener(() -> {});
                    if (reg != null) {
                      reg.close();
                      reg.close();
                    }
                  }
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  externalErr.compareAndSet(null, e);
                } catch (Throwable t) {
                  externalErr.compareAndSet(null, t);
                }
              });

      boolean finished = false;
      try {
        strands.run(() -> {
          AsyncStrand<Integer> s =
              (AsyncStrand<Integer>)
                  Strands.async(() -> {
                    assertThat(releaseTask.await(5, SECONDS)).isTrue();
                    return 1;
                  });
          strandRef.set(s);
          overlap.await(5, SECONDS);
          releaseTask.countDown();
          assertThat(s.await()).isEqualTo(1);
          return null;
        });
        finished = true;
      } finally {
        releaseTask.countDown();
        if (!finished) {
          overlap.reset();
          registrar.interrupt();
          detacher.interrupt();
        }
        Uninterruptibles.joinUninterruptibly(registrar, Duration.ofSeconds(5));
        Uninterruptibles.joinUninterruptibly(detacher, Duration.ofSeconds(5));
      }
      assertThat(registrar.isAlive()).isFalse();
      assertThat(detacher.isAlive()).isFalse();
      assertThat(externalErr.get()).isNull();
      assertThat(activeFired.get()).isEqualTo(activeRegistered.get());
    }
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
          assertThat(grandchildStarted.await(5, SECONDS)).isTrue();
          return "done";
        });

    assertThat(parent.await()).isEqualTo("done");
    // Implicit child scope must have cancelled & joined grandchild before parent became Terminal!
    assertThat(grandchildCleanedUp.get()).isTrue();
  }

  @Test
  @InStrand
  public void await_cancelledSiblingStrand_doesNotCancelAwaitedStrand() throws Exception {
    CountDownLatch s1Release = new CountDownLatch(1);
    CountDownLatch s2Awaiting = new CountDownLatch(1);

    Strand<Integer> s1 =
        Strands.async(() -> {
          assertThat(s1Release.await(5, SECONDS)).isTrue();
          return 99;
        });
    Strand<Integer> s2 =
        Strands.async(() -> {
          s2Awaiting.countDown();
          return s1.await();
        });

    assertThat(s2Awaiting.await(5, SECONDS)).isTrue();
    s2.cancel();
    FailedTaskException s2Ex = assertThrows(FailedTaskException.class, s2::await);
    assertThat(s2Ex).hasCauseThat().isInstanceOf(CancellationException.class);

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
    assertThat(s3Awaiting.await(5, SECONDS)).isTrue();
    s3.cancel();
    FailedTaskException s3Ex = assertThrows(FailedTaskException.class, s3::await);
    assertThat(s3Ex).hasCauseThat().isInstanceOf(CancellationException.class);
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
                  assertThat(launchedFailed.await(5, SECONDS)).isTrue();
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
          assertThat(release.await(5, SECONDS)).isTrue();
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
    IllegalStateException boom = new IllegalStateException("boom");
    Strand<String> failed =
        Strands.async(() -> {
          throw boom;
        });
    Optional<Result<String>> failedResult = failed.observeResultFor(Duration.ofSeconds(5));
    assertThat(failedResult).isPresent();
    assertThat(failedResult.get().isFailed()).isTrue();
    assertThat(failedResult.get().failure()).isSameInstanceAs(boom);
    assertThat(failed.observeResultNow()).isPresent();

    Strand<String> nullValued = Strands.async(() -> null);
    Optional<Result<String>> nullResult = nullValued.observeResultFor(Duration.ofSeconds(5));
    assertThat(nullResult).isPresent();
    assertThat(nullResult.get().isOk()).isTrue();
    assertThat(nullResult.get().value()).isNull();
    assertThat(nullValued.observeResultNow().orElseThrow().value()).isNull();
    assertThat(nullValued.await()).isNull();
    assertThat(nullValued.state()).isEqualTo(Strand.State.SUCCEEDED);
  }

  @Test
  @InStrand
  public void nonStarvingDeadline_timesOutCpuBoundSpinningStrandHoldingSingleExecutionPermit()
      throws Exception {
    CountDownLatch entered1 = new CountDownLatch(1);
    CountDownLatch startSpin1 = new CountDownLatch(1);
    AtomicBoolean spinner1Spinning = new AtomicBoolean(false);
    Strand<Integer> spinner1 =
        Strands.async(() -> {
          entered1.countDown();
          assertThat(startSpin1.await(5, SECONDS)).isTrue();
          spinner1Spinning.set(true);
          while (!Thread.currentThread().isInterrupted()) {
            Thread.onSpinWait();
          }
          return 1;
        });
    assertThat(entered1.await(5, SECONDS)).isTrue();
    startSpin1.countDown();

    // Arm the off-permit deadline timer and park to hand the Single-Execution Permit to spinner1.
    // Even while spinner1 holds the permit continuously without parking, the off-permit timer fires
    // and interrupts it into TIMED_OUT!
    FailedTaskException ex =
        assertThrows(
            FailedTaskException.class, () -> spinner1.awaitCancellingAfter(Duration.ofMillis(150)));
    assertThat(spinner1Spinning.get()).isTrue();
    assertThat(ex).hasCauseThat().isInstanceOf(TimeoutException.class);
    assertThat(spinner1.state()).isEqualTo(Strand.State.TIMED_OUT);

    // Same non-starving guarantee for observeResultCancellingAfter().
    CountDownLatch entered2 = new CountDownLatch(1);
    CountDownLatch startSpin2 = new CountDownLatch(1);
    AtomicBoolean spinner2Spinning = new AtomicBoolean(false);
    Strand<Integer> spinner2 =
        Strands.async(() -> {
          entered2.countDown();
          assertThat(startSpin2.await(5, SECONDS)).isTrue();
          spinner2Spinning.set(true);
          while (!Thread.currentThread().isInterrupted()) {
            Thread.onSpinWait();
          }
          return 2;
        });
    assertThat(entered2.await(5, SECONDS)).isTrue();
    startSpin2.countDown();
    assertThat(spinner2.observeResultCancellingAfter(Duration.ofMillis(150))).isEmpty();
    assertThat(spinner2.awaitResult().failure()).isInstanceOf(TimeoutException.class);
    assertThat(spinner2Spinning.get()).isTrue();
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
        envWithContextOp(runnable ->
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
              assertThat(s3Started.await(5, SECONDS)).isTrue();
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
              assertThat(s4Started.await(5, SECONDS)).isTrue();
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
              assertThat(s5Started.await(5, SECONDS)).isTrue();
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
        .get(5, SECONDS);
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
          assertThat(releaseTask.await(5, SECONDS)).isTrue();
          return 77;
        });
    assertThat(taskStarted.await(5, SECONDS)).isTrue();

    ImmutableList<ThrowingRunnable> checkedWaits =
        ImmutableList.of(
            target::await,
            target::awaitResult,
            () -> target.awaitCancellingAfter(Duration.ofMinutes(1)),
            () -> target.awaitResultCancellingAfter(Duration.ofMinutes(1)),
            () -> target.observeResultFor(Duration.ofMinutes(1)),
            () -> target.observeResultCancellingAfter(Duration.ofMinutes(1)));

    // 1. Pre-interrupted checks across all 6 checked-InterruptedException wait methods.
    for (ThrowingRunnable waitCall : checkedWaits) {
      Thread.currentThread().interrupt();
      try {
        assertThrows(InterruptedException.class, waitCall);
        assertThat(Thread.currentThread().isInterrupted()).isFalse();
      } finally {
        var _ = Thread.interrupted();
      }
      assertThat(target.state()).isEqualTo(Strand.State.RUNNING);
      assertThat(((AbstractStrand<?>) target).scopeExitPolicy())
          .isEqualTo(ScopeExitPolicy.UNASSIGNED);
    }

    // 2. Interrupted while parked inside all 6 checked-InterruptedException wait methods
    // (exercises parked waiter interrupt paths, not just pre-interrupted fast checks).
    for (ThrowingRunnable parkedWait : checkedWaits) {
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
    assertThat(target.state()).isEqualTo(Strand.State.RUNNING);
    assertThat(((AbstractStrand<?>) target).isOutcomeDelivered()).isFalse();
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
    Environment noOpRootEnv = envWithContextOp(runnable -> () -> {});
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
        envWithContextOp(runnable -> first.compareAndSet(true, false) ? runnable : () -> {});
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
  public void runningFutureTask_cancelledWhileRunning_noSpuriousSuppressedOrEscalation()
      throws Exception {
    List<Escalation> escalations = new CopyOnWriteArrayList<>();
    Environment env = envWithUnhandledHandler(escalations);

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
    IllegalStateException installBoom = new IllegalStateException("install boom");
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
                        throw installBoom;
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

              // 2. Stage 2 install failure skips body, transitions to FAILED with exact exception,
              // and never calls discard.
              failInstall.set(true);
              AtomicBoolean installFailBodyRan = new AtomicBoolean(false);
              Strand<Integer> installFailStrand =
                  Strands.async(() -> {
                    installFailBodyRan.set(true);
                    return 2;
                  });
              Result<Integer> installFailResult = installFailStrand.awaitResult();
              assertThat(installFailBodyRan.get()).isFalse();
              assertThat(installFailStrand.state()).isEqualTo(Strand.State.FAILED);
              assertThat(installFailResult.failure()).isSameInstanceAs(installBoom);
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
      AtomicInteger rejectedStrandEvents = new AtomicInteger();
      EventListener strandEventCounter =
          new EventListener() {
            @Override
            public void strandCreate() {
              rejectedStrandEvents.incrementAndGet();
            }

            @Override
            public void strandStart(long delayNanos) {
              rejectedStrandEvents.incrementAndGet();
            }

            @Override
            public void strandComplete(long runtimeNanos, Strand.State state) {
              rejectedStrandEvents.incrementAndGet();
            }
          };
      Environment env =
          Environment.configureOverlay()
              .eventListener(strandEventCounter)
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

        // Pass uniformlyUndelivered = true to verify markAbortedBeforeStart() bypasses it and
        // still marks the rolled-back strand delivered/cleaned up.
        AsyncStrand<Integer> doomed =
            new AsyncStrand<>(scopeRef.get(), () -> 1, ScopeExitPolicy.AWAIT_AND_REPORT, true);
        assertThat(doomed.hasTaskForTesting()).isTrue();
        assertThat(doomed.hasEventsForTesting()).isTrue();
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
        assertThat(doomed.hasTaskForTesting()).isFalse();
        assertThat(doomed.hasEventsForTesting()).isFalse();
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
        assertThat(doomedSnap.hasTaskForTesting()).isTrue();
        assertThat(doomedSnap.hasEventsForTesting()).isTrue();
        rejectBackingNext.set(true);
        assertThrows(
            RejectedExecutionException.class, () -> doomedSnap.tryStartWithSnapshot(snapshotOp));
        assertThat(snapshotDiscardCalls.get()).isEqualTo(0);
        assertThat(doomedSnap.state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
        assertThat(doomedSnap.hasTaskForTesting()).isFalse();
        assertThat(doomedSnap.hasEventsForTesting()).isFalse();
        assertThat(scopeRef.get().trackedOwnedStrandCount()).isEqualTo(0);

        // Pre-timed-out doomed strand (already in CANCELLING with deferred cancel hook before
        // start() rejects) preserves its promised TIMED_OUT stop state and executes the deferred
        // CancellableTask.cancel() hook inside abortUnstarted().
        SettableFuture<String> preCancelledDelegate = SettableFuture.create();
        AsyncStrand<String> doomedCancelling =
            new AsyncStrand<>(
                scopeRef.get(),
                new FutureTask<>(preCancelledDelegate),
                ScopeExitPolicy.UNASSIGNED,
                false);
        assertThat(doomedCancelling.hasTaskForTesting()).isTrue();
        assertThat(doomedCancelling.hasEventsForTesting()).isTrue();
        var _ = doomedCancelling.initiateTimeoutFromTimer();
        assertThat(doomedCancelling.state()).isEqualTo(Strand.State.CANCELLING);
        assertThat(preCancelledDelegate.isCancelled()).isFalse();
        rejectBackingNext.set(true);
        RejectedExecutionException doomedCancellingEx =
            assertThrows(RejectedExecutionException.class, doomedCancelling::start);
        assertThat(doomedCancellingEx).isSameInstanceAs(launchBoom);
        // Non-propagating CancellableTask shim (FutureTask) never captures/discards context.
        assertThat(discardCalls.get()).isEqualTo(1);
        assertThat(doomedCancelling.state()).isEqualTo(Strand.State.TIMED_OUT);
        assertThat(doomedCancelling.hasTaskForTesting()).isFalse();
        assertThat(doomedCancelling.hasEventsForTesting()).isFalse();
        assertThat(preCancelledDelegate.isCancelled()).isTrue();
        assertThat(scopeRef.get().trackedOwnedStrandCount()).isEqualTo(0);
        assertThat(rejectedStrandEvents.get()).isEqualTo(0);
      } finally {
        release.countDown();
      }
      assertThat(future.get(5, SECONDS)).isEqualTo("rolled-back");

      // 3. Scope closing mid-tryStart (after owningScope.isOpen() succeeds and during op.apply(),
      // so tryRegisterAndStartOwnedStrand returns null): start() throws ISE and discards the
      // captured context once; tryStartWithSnapshot() returns false with zero discards.
      for (boolean perExecutionCapture : new boolean[] {true, false}) {
        AtomicInteger raceDiscards = new AtomicInteger();
        CountDownLatch enteredScope = new CountDownLatch(1);
        CountDownLatch releaseScope = new CountDownLatch(1);
        AtomicReference<@Nullable Scope> closingScopeRef = new AtomicReference<>();
        AtomicReference<@Nullable StrandsFuture<Void>> closingFutureRef = new AtomicReference<>();
        ContextPropagationOperator closeDuringApplyOp =
            new ContextPropagationOperator() {
              @Override
              public Runnable apply(Runnable task) {
                if (closingScopeRef.get() != null) {
                  releaseScope.countDown();
                  try {
                    assertThat(closingFutureRef.get().awaitTermination(Duration.ofSeconds(5)))
                        .isTrue();
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                  }
                }
                return () -> task.run();
              }

              @Override
              public void discard(Runnable wrapped) {
                raceDiscards.incrementAndGet();
              }
            };
        Environment raceEnv =
            Environment.configureOverlay()
                .eventListener(strandEventCounter)
                .overlay(
                    perExecutionCapture
                        ? envWithContextOp(closeDuringApplyOp)
                        : Environment.defaultEnvironment());
        StrandsFuture<Void> closingFuture =
            Strands.concurrent(
                raceEnv,
                () -> {
                  closingScopeRef.set(Scope.current());
                  enteredScope.countDown();
                  assertThat(releaseScope.await(5, SECONDS)).isTrue();
                  return null;
                });
        closingFutureRef.set(closingFuture);
        try {
          assertThat(enteredScope.await(5, SECONDS)).isTrue();
          AsyncStrand<Integer> racingStrand =
              new AsyncStrand<>(closingScopeRef.get(), () -> 1, ScopeExitPolicy.UNASSIGNED, false);
          assertThat(racingStrand.hasTaskForTesting()).isTrue();
          assertThat(racingStrand.hasEventsForTesting()).isTrue();
          if (perExecutionCapture) {
            IllegalStateException ise =
                assertThrows(IllegalStateException.class, racingStrand::start);
            assertThat(ise).hasMessageThat().contains("not Open");
            assertThat(raceDiscards.get()).isEqualTo(1);
            assertThat(racingStrand.state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
          } else {
            assertThat(racingStrand.tryStartWithSnapshot(closeDuringApplyOp)).isFalse();
            assertThat(raceDiscards.get()).isEqualTo(0);
          }
          assertThat(racingStrand.hasTaskForTesting()).isFalse();
          assertThat(racingStrand.hasEventsForTesting()).isFalse();
          assertThat(rejectedStrandEvents.get()).isEqualTo(0);
          assertThat(closingFuture.get(5, SECONDS)).isNull();
        } finally {
          releaseScope.countDown();
          assertThat(closingFuture.awaitTermination(Duration.ofSeconds(5))).isTrue();
        }
      }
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
                // Even in-scope on an already-terminal strand, null/negative durations throw
                // before the terminal fast path.
                assertThrows(NullPointerException.class, () -> inner.observeResultFor(null));
                assertThrows(
                    IllegalArgumentException.class,
                    () -> inner.observeResultCancellingAfter(Duration.ofMillis(-1)));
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
    CountDownLatch targetStarted = new CountDownLatch(1);
    CountDownLatch targetInFinally = new CountDownLatch(1);
    CountDownLatch releaseFinally = new CountDownLatch(1);
    Strand<Integer> slowCleanup =
        Strands.async(() -> {
          targetStarted.countDown();
          try {
            new CountDownLatch(1).await();
            return 1;
          } finally {
            targetInFinally.countDown();
            assertThat(Uninterruptibles.awaitUninterruptibly(releaseFinally, 5, SECONDS)).isTrue();
          }
        });
    assertThat(targetStarted.await(5, SECONDS)).isTrue();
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
    assertThat(timedOutResult.failure().getSuppressed()).isEmpty();
  }

  @Test
  public void implicitCancelAndDiscard_onTimeoutAndPostTerminalCancel_suppressesEscalations()
      throws Exception {
    List<Escalation> escalations = new CopyOnWriteArrayList<>();
    Environment env = envWithUnhandledHandler(escalations);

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
    List<Escalation> escalations = new CopyOnWriteArrayList<>();
    Environment env = envWithUnhandledHandler(escalations);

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
              CountDownLatch gate6Ok = new CountDownLatch(1);
              AbstractStrand<Integer> s6Ok =
                  (AbstractStrand<Integer>)
                      Strands.async(() -> {
                        assertThat(gate6Ok.await(5, SECONDS)).isTrue();
                        return 6;
                      });
              var _ = Strands.launch(gate6Ok::countDown);
              assertThat(s6Ok.observeResultCancellingAfter(Duration.ofSeconds(5))).isPresent();
              assertThat(s6Ok.isOutcomeDelivered()).isTrue();
              assertThat(s6Ok.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.UNASSIGNED);

              IOException s6Boom = new IOException("failed-before-deadline");
              CountDownLatch gate6Fail = new CountDownLatch(1);
              AbstractStrand<Integer> s6Fail =
                  (AbstractStrand<Integer>)
                      Strands.<Integer>async(() -> {
                        assertThat(gate6Fail.await(5, SECONDS)).isTrue();
                        throw s6Boom;
                      });
              var _ = Strands.launch(gate6Fail::countDown);
              Optional<Result<Integer>> s6FailRes =
                  s6Fail.observeResultCancellingAfter(Duration.ofSeconds(5));
              assertThat(s6FailRes).isPresent();
              assertThat(s6FailRes.get().failure()).isSameInstanceAs(s6Boom);
              assertThat(s6Fail.isOutcomeDelivered()).isTrue();
              assertThat(s6Fail.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.UNASSIGNED);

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
    List<Escalation> escalations = new CopyOnWriteArrayList<>();
    Environment env = envWithUnhandledHandler(escalations);

    RuntimeException cancelBoom = new RuntimeException("cancel-hook-boom");
    RuntimeException timeoutCancelBoom = new RuntimeException("timeout-cancel-boom");
    RuntimeException scopeExitCancelBoom = new RuntimeException("scope-exit-cancel-boom");
    AtomicInteger cancelCalls5 = new AtomicInteger();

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
              // observeResultCancellingAfter(Duration.ZERO) and
              // finishDeferredTimeoutOnWaiter(true) must NOT self-deadlock (kills
              // cancelHookState != currentThread and executeCancelHook setVolatile).
              SettableFuture<String> reentrantFuture = SettableFuture.create();
              AtomicBoolean reentrantReturnedEmpty = new AtomicBoolean(false);
              AtomicBoolean reentrantWaitIfClaimedReturned = new AtomicBoolean(false);
              Strand<String> reentrantStrand = Strands.toStrand(reentrantFuture);
              reentrantFuture.addListener(
                  () -> {
                    try {
                      reentrantReturnedEmpty.set(
                          reentrantStrand.observeResultCancellingAfter(Duration.ZERO).isEmpty());
                      ((AsyncStrand<?>) reentrantStrand)
                          .finishDeferredTimeoutOnWaiter(/* waitIfClaimed= */ true);
                      reentrantWaitIfClaimedReturned.set(true);
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                      throw new AssertionError(e);
                    }
                  },
                  directExecutor());
              reentrantStrand.cancel();
              assertThat(reentrantReturnedEmpty.get()).isTrue();
              assertThat(reentrantWaitIfClaimedReturned.get()).isTrue();
              assertThat(reentrantStrand.awaitResult().failure())
                  .isInstanceOf(CancellationException.class);

              // 5. Undelivered Cancel-and-Discard throwing cancel(true) escalates at Scope exit.
              CountDownLatch entered5 = new CountDownLatch(1);
              var _ =
                  Strands.toStrand(
                          new ThrowingCancelFuture(entered5, cancelCalls5, scopeExitCancelBoom))
                      .onScopeExitCancelAndDiscard();
              assertThat(entered5.await(5, SECONDS)).isTrue();
              return null;
            })
        .get(5, SECONDS);

    assertThat(cancelCalls5.get()).isEqualTo(1);
    assertThat(escalations).hasSize(1);
    assertThat(escalations.get(0).source())
        .isEqualTo(UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE);
    assertThat(escalations.get(0).cause()).isSameInstanceAs(scopeExitCancelBoom);
  }

  @Test
  public void immediateStrand_ownedByScopePreCancelledFutureEntersFailedAndWrapperUnwrapping()
      throws Exception {
    List<Escalation> escalations = new CopyOnWriteArrayList<>();
    Environment env = envWithUnhandledHandler(escalations);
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

              // Covariant Future<? extends T> accepted by Strands.toStrand.
              Strand<CharSequence> covariant =
                  Strands.<CharSequence>toStrand(Futures.immediateFuture("covariant-ok"));
              assertThat(covariant.await().toString()).isEqualTo("covariant-ok");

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
              Strand<String> runningNullStrand =
                  Strands.toStrand(throwingRunningFuture(nullCauseExec));
              Result<String> runningNullRes = runningNullStrand.awaitResult();
              assertThat(runningNullStrand.state()).isEqualTo(Strand.State.FAILED);
              assertThat(runningNullRes.failure()).isSameInstanceAs(nullCauseExec);

              // Running Future whose get() throws ExecutionException(root) carrying a suppressed
              // exception preserves that suppressed entry via Exceptions.unwrap normalization.
              IOException futureRoot = new IOException("future-root");
              IOException futureWrapperSup = new IOException("future-wrapper-sup");
              ExecutionException execWithSup = new ExecutionException(futureRoot);
              execWithSup.addSuppressed(futureWrapperSup);
              Strand<String> supExecStrand = Strands.toStrand(throwingRunningFuture(execWithSup));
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
    assertThrows(NullPointerException.class, () -> Strands.compose((Strand<String>[]) null));
    assertThrows(
        NullPointerException.class, () -> Strands.compose((Iterable<Strand<String>>) null));
    assertThrows(NullPointerException.class, () -> Strands.compose((Stream<Strand<String>>) null));
    assertThrows(NullPointerException.class, () -> Strands.concurrent(null));
    Environment throwingEnv =
        new Environment() {
          @Override
          public Optional<Executor> backingExecutor() {
            throw new IllegalStateException("backingExecutor should not be consulted on null task");
          }
        };
    assertThrows(NullPointerException.class, () -> Strands.concurrent(throwingEnv, null));

    assertThrows(IllegalStateException.class, () -> Strands.async(() -> 1));
    assertThrows(IllegalStateException.class, () -> Strands.launch(() -> {}));
    AtomicBoolean sentinelTouched = new AtomicBoolean(false);
    @SuppressWarnings(
        "ShouldNotSubclass") // Sentinel Future verifying zero access before rejection.
    Future<Integer> sentinelFuture =
        new Future<>() {
          @Override
          public boolean cancel(boolean mayInterruptIfRunning) {
            sentinelTouched.set(true);
            return false;
          }

          @Override
          public boolean isCancelled() {
            sentinelTouched.set(true);
            return false;
          }

          @Override
          public boolean isDone() {
            sentinelTouched.set(true);
            return false;
          }

          @Override
          public Integer get() {
            sentinelTouched.set(true);
            return 1;
          }

          @Override
          public Integer get(long timeout, TimeUnit unit) {
            sentinelTouched.set(true);
            return 1;
          }
        };
    assertThrows(IllegalStateException.class, () -> Strands.toStrand(sentinelFuture));
    assertThrows(IllegalStateException.class, () -> Strands.scope(() -> 1));
    assertThrows(IllegalStateException.class, () -> Strands.compose());
    Iterable<Strand<Object>> sentinelIterable =
        () -> {
          sentinelTouched.set(true);
          return ImmutableList.<Strand<Object>>of().iterator();
        };
    assertThrows(IllegalStateException.class, () -> Strands.compose(sentinelIterable));
    Stream<Strand<Object>> sentinelStream =
        Stream.generate(() -> {
          sentinelTouched.set(true);
          throw new AssertionError("stream should not be consumed out of scope");
        });
    assertThrows(IllegalStateException.class, () -> Strands.compose(sentinelStream));
    assertThrows(IllegalStateException.class, Strands::gather);
    assertThat(sentinelTouched.get()).isFalse();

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
  public void strandState_isTerminalAndAwaitResultCancellingAfterDirectCases() throws Exception {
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
  }

  @Test
  public void stage4RestoreInterruptedException_failsAndScrubsInterruptBeforeStage5Listeners()
      throws Exception {
    // Non-cancelling Stage 4 restore setting the interrupt bit and throwing InterruptedException
    // fails with restoreIe and scrubs the VT interrupt bit before Stage 5 listeners
    // ([CORE-FAIL-4] #2).
    InterruptedException restoreIe = new InterruptedException("non-cancelling restore ie");
    AtomicBoolean listenerSawInterrupted = new AtomicBoolean(true);
    AtomicBoolean firstOp = new AtomicBoolean(true);
    // Intentionally throwing from finally to simulate a Stage-4 context-propagation restore
    // failure that leaves the virtual thread interrupted.
    @SuppressWarnings("Finally")
    Environment stage4IeEnv =
        envWithContextOp(task ->
            firstOp.compareAndSet(true, false)
                ? task
                : () -> {
                  try {
                    task.run();
                  } finally {
                    Thread.currentThread().interrupt();
                    throw Exceptions.sneakyThrow(restoreIe);
                  }
                });
    StrandsFuture<@Nullable Void> run =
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
            });
    try {
      run.get(5, SECONDS);
    } finally {
      run.cancel(true);
      assertThat(run.awaitTermination(Duration.ofSeconds(5))).isTrue();
    }
    assertThat(listenerSawInterrupted.get()).isFalse();
  }

  @Test
  public void tryStartWithSnapshot_andUniformlyUndelivered_contracts() throws Exception {
    // Package-private SPI hooks: tryStartWithSnapshot (never discards reusable snapshot; returns
    // false on closed scope) and uniformlyUndelivered.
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

      // 2. uniformlyUndelivered leaves isOutcomeDelivered() == false across await & observeNow.
      AsyncStrand<Integer> alwaysUndelivered =
          new AsyncStrand<>(current, () -> 11, ScopeExitPolicy.CANCEL_AND_DISCARD, true);
      alwaysUndelivered.start();
      assertThat(alwaysUndelivered.await()).isEqualTo(11);
      assertThat(alwaysUndelivered.observeResultNow()).isPresent();
      assertThat(alwaysUndelivered.isOutcomeDelivered()).isFalse();
      return null;
    });

    // 3. tryStartWithSnapshot returns false cleanly on closed Scope without invoking apply().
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

  @Test
  public void awaitTerminalUninterruptibly_preInterrupted_drivesDeferredHookAndPreservesInterrupt()
      throws Exception {
    strands.run(() -> {
      Thread waiterThread = Thread.currentThread();
      // 1. Entry CANCELLING check: pre-interrupted waiter drives deferred cancel hook on itself
      // to unblock UninterruptibleFuture and restores its own interrupt bit.
      CountDownLatch enteredGet = new CountDownLatch(1);
      AtomicInteger cancelCalls = new AtomicInteger();
      AtomicReference<@Nullable Thread> cancelThread = new AtomicReference<>();
      UninterruptibleFuture deferredFuture =
          new UninterruptibleFuture(enteredGet, cancelCalls, cancelThread);
      AsyncStrand<String> deferredStrand = (AsyncStrand<String>) Strands.toStrand(deferredFuture);
      assertThat(enteredGet.await(5, SECONDS)).isTrue();
      var _ = deferredStrand.initiateTimeoutFromTimer();
      assertThat(cancelCalls.get()).isEqualTo(0);
      Thread.currentThread().interrupt();
      try {
        deferredStrand.awaitTerminalUninterruptibly();
        assertThat(deferredStrand.state()).isEqualTo(Strand.State.TIMED_OUT);
        assertThat(cancelCalls.get()).isEqualTo(1);
        assertThat(cancelThread.get()).isSameInstanceAs(waiterThread);
        assertThat(Thread.currentThread().isInterrupted()).isTrue();
      } finally {
        var _ = Thread.interrupted();
        deferredFuture.cancel(true);
      }

      // 2. In-loop CANCELLING transition: a waiter already parked before initiateTimeoutFromTimer()
      // wakes on interruption, drives finishDeferredTimeoutOnWaiter inside the loop, unblocks
      // UninterruptibleFuture, and restores its interrupt bit.
      CountDownLatch loopEnteredGet = new CountDownLatch(1);
      AtomicInteger loopCancelCalls = new AtomicInteger();
      AtomicReference<@Nullable Thread> loopCancelThread = new AtomicReference<>();
      UninterruptibleFuture loopFuture =
          new UninterruptibleFuture(loopEnteredGet, loopCancelCalls, loopCancelThread);
      AsyncStrand<String> loopStrand = (AsyncStrand<String>) Strands.toStrand(loopFuture);
      assertThat(loopEnteredGet.await(5, SECONDS)).isTrue();
      CountDownLatch waiterEntered = new CountDownLatch(1);
      AtomicBoolean waiterInterruptRestored = new AtomicBoolean(false);
      AtomicReference<@Nullable Throwable> waiterErr = new AtomicReference<>();
      Thread loopWaiter =
          Thread.ofPlatform()
              .daemon(true)
              .start(() -> {
                try {
                  waiterEntered.countDown();
                  loopStrand.awaitTerminalUninterruptibly();
                  waiterInterruptRestored.set(Thread.interrupted());
                } catch (Throwable t) {
                  waiterErr.set(t);
                }
              });
      try {
        assertThat(waiterEntered.await(5, SECONDS)).isTrue();
        long dl = System.nanoTime() + SECONDS.toNanos(5);
        while (loopWaiter.getState() != Thread.State.WAITING
            && loopWaiter.getState() != Thread.State.TERMINATED
            && System.nanoTime() < dl) {
          LockSupport.parkNanos(100_000L);
        }
        assertThat(loopWaiter.getState()).isEqualTo(Thread.State.WAITING);
        var _ = loopStrand.initiateTimeoutFromTimer();
        assertThat(loopCancelCalls.get()).isEqualTo(0);
        loopWaiter.interrupt();
        Uninterruptibles.joinUninterruptibly(loopWaiter, Duration.ofSeconds(5));
        assertThat(loopWaiter.isAlive()).isFalse();
        assertThat(waiterErr.get()).isNull();
        assertThat(waiterInterruptRestored.get()).isTrue();
        assertThat(loopCancelCalls.get()).isEqualTo(1);
        assertThat(loopCancelThread.get()).isSameInstanceAs(loopWaiter);
        assertThat(loopStrand.state()).isEqualTo(Strand.State.TIMED_OUT);
      } finally {
        loopFuture.cancel(true);
        loopWaiter.interrupt();
        Uninterruptibles.joinUninterruptibly(loopWaiter, Duration.ofSeconds(5));
      }
      return null;
    });
  }

  @Test
  public void observeResultCancellingAfter_alreadyTerminalRace_deliversTerminalResult()
      throws Exception {
    // Positive observeResultCancellingAfter() whose timer fires after publishTerminal() while an
    // earlier FIFO listener delays waiter notification hits ALREADY_TERMINAL and delivers the
    // terminal result (AbstractStrand.java ALREADY_TERMINAL arm).
    CountDownLatch bodyEntered = new CountDownLatch(1);
    CountDownLatch releaseBody = new CountDownLatch(1);
    CountDownLatch listener1Entered = new CountDownLatch(1);
    CountDownLatch releaseListener1 = new CountDownLatch(1);
    CountDownLatch listener1Done = new CountDownLatch(1);
    AtomicBoolean listener1Ok = new AtomicBoolean(false);
    try {
      strands.run(() -> {
        AsyncStrand<String> alreadyTerminalRace =
            (AsyncStrand<String>)
                Strands.async(() -> {
                  bodyEntered.countDown();
                  assertThat(releaseBody.await(5, SECONDS)).isTrue();
                  return "raced-terminal";
                });
        assertThat(bodyEntered.await(5, SECONDS)).isTrue();
        assertThat(
                alreadyTerminalRace.registerListener(() -> {
                  listener1Entered.countDown();
                  listener1Ok.set(
                      Uninterruptibles.awaitUninterruptibly(releaseListener1, 5, SECONDS));
                  listener1Done.countDown();
                }))
            .isNotNull();
        try {
          // Under the single-execution permit, releasing the warmed-up strand right before
          // observeResultCancellingAfter ensures it runs immediately once the waiter parks and
          // blocks inside listener1 well before the 300ms timer expires.
          releaseBody.countDown();
          Optional<Result<String>> racedTerminal =
              alreadyTerminalRace.observeResultCancellingAfter(Duration.ofMillis(300));
          assertThat(listener1Entered.getCount()).isEqualTo(0);
          assertThat(racedTerminal).isPresent();
          assertThat(racedTerminal.get().value()).isEqualTo("raced-terminal");
          assertThat(alreadyTerminalRace.isOutcomeDelivered()).isTrue();
          assertThat(alreadyTerminalRace.state()).isEqualTo(Strand.State.SUCCEEDED);
          assertThat(alreadyTerminalRace.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.UNASSIGNED);
        } finally {
          releaseListener1.countDown();
        }
        assertThat(listener1Done.await(5, SECONDS)).isTrue();
        assertThat(listener1Ok.get()).isTrue();
        return null;
      });
    } finally {
      releaseBody.countDown();
      releaseListener1.countDown();
    }
  }

  @Test
  public void finishDeferredTimeoutOnWaiter_uninterruptibleFuture_runsOnWaiterAndUnblocks()
      throws Exception {
    // 1. Positive deadline expiry on a Future whose get() ignores thread interruption.
    runUninterruptibleFutureCase(
        /* preInitiateTimer= */ false,
        s -> {
          assertThat(s.observeResultCancellingAfter(Duration.ofMillis(20))).isEmpty();
          assertThat(s.awaitResult().failure()).isInstanceOf(TimeoutException.class);
        });

    // 2a. Zero deadline after initiateTimeoutFromTimer() (ALREADY_CANCELLING) runs deferred cancel.
    runUninterruptibleFutureCase(
        /* preInitiateTimer= */ true,
        s -> {
          assertThat(s.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
          assertThat(s.awaitResult().failure()).isInstanceOf(TimeoutException.class);
        });

    // 2b. Positive deadline after initiateTimeoutFromTimer() (ALREADY_CANCELLING).
    runUninterruptibleFutureCase(
        /* preInitiateTimer= */ true,
        s -> {
          assertThat(s.observeResultCancellingAfter(Duration.ofMillis(10))).isEmpty();
          assertThat(s.awaitResult().failure()).isInstanceOf(TimeoutException.class);
        });

    // 3. awaitTerminalUninterruptibly() after initiateTimeoutFromTimer() runs deferred cancel.
    runUninterruptibleFutureCase(
        /* preInitiateTimer= */ true, AsyncStrand::awaitTerminalUninterruptibly);

    // 4. Saturating Duration (> 292 years) does not throw ArithmeticException on wait methods.
    Strands.concurrent(() -> {
          Strand<Integer> quick = Strands.async(() -> 99);
          assertThat(
                  quick.observeResultFor(Duration.ofSeconds(Long.MAX_VALUE)).orElseThrow().value())
              .isEqualTo(99);
          Strand<Integer> quick2 = Strands.async(() -> 100);
          assertThat(
                  quick2
                      .observeResultCancellingAfter(Duration.ofSeconds(Long.MAX_VALUE))
                      .orElseThrow()
                      .value())
              .isEqualTo(100);
          return null;
        })
        .get(5, SECONDS);
  }

  @Test
  public void cancel_afterInitiateTimeoutFromTimer_drivesUnclaimedDeferredHookWithoutSuspending()
      throws Exception {
    // 1. Unclaimed deferred cancel hook: cancel() sees ALREADY_CANCELLING and synchronously drives
    // the deferred hook while preserving the locked TIMED_OUT stop state.
    runUninterruptibleFutureCase(
        /* preInitiateTimer= */ true,
        s -> {
          s.cancel();
          assertThat(s.awaitResult().failure()).isInstanceOf(TimeoutException.class);
        });

    // 2. Already-claimed deferred cancel hook: cancel() uses waitIfClaimed = false and returns
    // immediately without suspending or yielding the Single-Execution Permit ([CORE-EXEC-2]).
    CountDownLatch enteredGet2 = new CountDownLatch(1);
    CountDownLatch inCancel2 = new CountDownLatch(1);
    CountDownLatch releaseCancel2 = new CountDownLatch(1);
    AtomicBoolean cancelAwaitOk = new AtomicBoolean(false);
    AtomicInteger cancelCalls2 = new AtomicInteger();
    AtomicReference<@Nullable Thread> cancelThread2 = new AtomicReference<>();
    AtomicReference<@Nullable Thread> extClaimerRef = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> extError = new AtomicReference<>();
    UninterruptibleFuture f2 =
        new UninterruptibleFuture(enteredGet2, cancelCalls2, cancelThread2) {
          @Override
          public boolean cancel(boolean mayInterruptIfRunning) {
            boolean result = super.cancel(mayInterruptIfRunning);
            inCancel2.countDown();
            try {
              cancelAwaitOk.set(releaseCancel2.await(5, SECONDS));
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            return result;
          }
        };
    StrandsFuture<Void> run2 =
        Strands.concurrent(() -> {
          AsyncStrand<String> s2 = (AsyncStrand<String>) Strands.toStrand(f2);
          try {
            assertThat(enteredGet2.await(5, SECONDS)).isTrue();
            var _ = s2.initiateTimeoutFromTimer();
            Thread claimer =
                Thread.ofPlatform()
                    .daemon(true)
                    .start(() -> {
                      try {
                        s2.finishDeferredTimeoutOnWaiter(/* waitIfClaimed= */ true);
                      } catch (Throwable t) {
                        extError.set(t);
                      }
                    });
            extClaimerRef.set(claimer);
            try {
              assertThat(inCancel2.await(5, SECONDS)).isTrue();

              AtomicBoolean canaryRan = new AtomicBoolean(false);
              var _ = Strands.launch(() -> canaryRan.set(true));
              s2.cancel();
              assertThat(canaryRan.get()).isFalse();
              assertThat(cancelCalls2.get()).isEqualTo(1);
            } finally {
              releaseCancel2.countDown();
            }

            claimer.join(5_000);
            assertThat(claimer.isAlive()).isFalse();
            assertThat(extError.get()).isNull();
            assertThat(cancelAwaitOk.get()).isTrue();
            assertThat(s2.awaitResult().failure()).isInstanceOf(TimeoutException.class);
            assertThat(s2.state()).isEqualTo(Strand.State.TIMED_OUT);
          } finally {
            releaseCancel2.countDown();
            f2.cancel(true);
          }
          return null;
        });
    try {
      run2.get(5, SECONDS);
    } finally {
      releaseCancel2.countDown();
      f2.cancel(true);
      run2.cancel(true);
      Thread claimer = extClaimerRef.get();
      if (claimer != null) {
        claimer.join(5_000);
      }
      assertThat(run2.awaitTermination(Duration.ofSeconds(5))).isTrue();
    }
  }

  @Test
  public void resolveLostTimeoutRace_finishingSnapshotAndAlreadyCancellingPolicyOptOut()
      throws Exception {
    // 1a. Duration.ZERO during FINISHING_SNAPSHOT: non-suspending + applies Cancel and Discard.
    runFinishingSnapshotRace(Duration.ZERO, /* verifyNonSuspending= */ true);
    // 1b. Positive deadline timer firing during FINISHING_SNAPSHOT: applies Cancel and Discard.
    runFinishingSnapshotRace(Duration.ofMillis(10), /* verifyNonSuspending= */ false);

    // 2. ALREADY_CANCELLING via SCOPE_SHUTDOWN on a CancellableTask mid-cancel hook +
    // observeResultCancellingAfter(ZERO) invokes Snapshot.withImplicitCancelAndDiscard(),
    // preserving cancelHook/cancelHookDone/SCOPE_SHUTDOWN while applying Cancel and Discard.
    CountDownLatch enteredGet = new CountDownLatch(1);
    CountDownLatch releaseGet = new CountDownLatch(1);
    CountDownLatch exitedGet = new CountDownLatch(1);
    CountDownLatch inCancel = new CountDownLatch(1);
    CountDownLatch releaseCancel = new CountDownLatch(1);
    AtomicBoolean releaseCancelOk = new AtomicBoolean(false);
    AtomicReference<@Nullable Throwable> extShutdownErr = new AtomicReference<>();
    IllegalStateException shutdownCancelBoom = new IllegalStateException("shutdown-cancel-boom");
    Future<String> midHookFuture =
        slowCancelFuture(
            enteredGet,
            releaseGet,
            exitedGet,
            inCancel,
            releaseCancel,
            releaseCancelOk,
            shutdownCancelBoom);
    AtomicReference<@Nullable Thread> extShutdownRef = new AtomicReference<>();
    StrandsFuture<Void> f3 =
        Strands.concurrent(() -> {
          AsyncStrand<String> unwinding = (AsyncStrand<String>) Strands.toStrand(midHookFuture);
          assertThat(enteredGet.await(5, SECONDS)).isTrue();
          Thread extShutdown =
              Thread.ofPlatform()
                  .daemon(true)
                  .start(() -> {
                    try {
                      var _ = unwinding.initiateScopeShutdown();
                    } catch (Throwable t) {
                      extShutdownErr.set(t);
                    }
                  });
          extShutdownRef.set(extShutdown);
          try {
            assertThat(inCancel.await(5, SECONDS)).isTrue();
            assertThat(unwinding.state()).isEqualTo(Strand.State.CANCELLING);
            assertThat(unwinding.hasImplicitCancelAndDiscard()).isFalse();
            assertThat(unwinding.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.UNASSIGNED);
            assertThat(unwinding.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
            // Prove unwinding has not exited get() yet, so releasing it now forces
            // finalizeCancelling() to read the post-timeout S2 = withImplicitCancelAndDiscard()
            // snapshot (killing mutants that drop promisedStopState/Cause or cancelHookDone).
            assertThat(exitedGet.getCount()).isEqualTo(1);
            releaseGet.countDown();
            assertThat(exitedGet.await(5, SECONDS)).isTrue();
            // Yield permit so unwinding's VT reaches finalizeCancelling() and blocks on
            // hookDone.await() BEFORE releaseCancel is signaled; dropping cancelHookDone or
            // promisedStopState/Cause in withImplicitCancelAndDiscard() would prematurely complete
            // or fail unwinding here.
            var _ = Strands.async(() -> null).await();
            assertThat(unwinding.state()).isEqualTo(Strand.State.CANCELLING);
            assertThat(unwinding.isOutcomeDelivered()).isFalse();
            assertThat(unwinding.hasImplicitCancelAndDiscard()).isTrue();
            assertThat(unwinding.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
            IllegalStateException policyEx =
                assertThrows(IllegalStateException.class, unwinding::onScopeExitAwaitAndReport);
            assertThat(policyEx).hasMessageThat().contains("Cancel and Discard");
          } finally {
            releaseGet.countDown();
            releaseCancel.countDown();
            Uninterruptibles.joinUninterruptibly(extShutdown, Duration.ofSeconds(5));
          }
          assertThat(extShutdown.isAlive()).isFalse();
          assertThat(extShutdownErr.get()).isNull();
          assertThat(releaseCancelOk.get()).isTrue();
          Result<String> res = unwinding.awaitResult();
          assertThat(res.failure()).isInstanceOf(ScopeShutdownException.class);
          // Proves withImplicitCancelAndDiscard() preserved cancelHookDone and stop state/cause so
          // finalizeCancelling waited for the cancel hook and attached shutdownCancelBoom.
          assertThat(res.failure().getSuppressed()).asList().containsExactly(shutdownCancelBoom);
          assertThat(unwinding.state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
          return null;
        });
    try {
      f3.get(5, SECONDS);
    } finally {
      releaseGet.countDown();
      releaseCancel.countDown();
      f3.cancel(true);
      Thread extShutdown = extShutdownRef.get();
      if (extShutdown != null) {
        Uninterruptibles.joinUninterruptibly(extShutdown, Duration.ofSeconds(5));
      }
      assertThat(f3.awaitTermination(Duration.ofSeconds(5))).isTrue();
    }
  }

  @Test
  @InStrand
  public void runCancelHookOnce_contendedCrossThread_waitsForHookBeforePublishingTerminal()
      throws Exception {
    CountDownLatch enteredGet = new CountDownLatch(1);
    CountDownLatch exitedGet = new CountDownLatch(1);
    CountDownLatch inCancel = new CountDownLatch(1);
    CountDownLatch releaseCancel = new CountDownLatch(1);
    AtomicBoolean releaseCancelOk = new AtomicBoolean(false);
    AtomicReference<@Nullable Throwable> externalErr = new AtomicReference<>();
    IllegalStateException cancelBoom = new IllegalStateException("slow cancel boom");
    Future<String> slowCancel =
        slowCancelFuture(
            enteredGet, exitedGet, inCancel, releaseCancel, releaseCancelOk, cancelBoom);

    Strand<String> strand = Strands.toStrand(slowCancel);
    assertThat(enteredGet.await(5, SECONDS)).isTrue();

    Thread externalCanceller =
        Thread.ofPlatform()
            .daemon(true)
            .start(() -> {
              try {
                strand.cancel();
              } catch (Throwable t) {
                externalErr.set(t);
              }
            });
    try {
      assertThat(inCancel.await(5, SECONDS)).isTrue();
      // Deterministic barrier: wait until FutureTask VT exits get() (zero suspension points from
      // exitedGet.countDown() to finalizeCancelling() -> runCancelHookOnce() -> hookDone.await()).
      assertThat(exitedGet.await(5, SECONDS)).isTrue();
      assertThat(strand.state()).isEqualTo(Strand.State.CANCELLING);
      // Duration.ZERO must return empty immediately without blocking on hookDone (waitIfClaimed =
      // false).
      assertThat(strand.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
      assertThat(strand.state()).isEqualTo(Strand.State.CANCELLING);
    } finally {
      releaseCancel.countDown();
      Uninterruptibles.joinUninterruptibly(externalCanceller, Duration.ofSeconds(5));
    }
    assertThat(externalCanceller.isAlive()).isFalse();
    assertThat(externalErr.get()).isNull();
    assertThat(releaseCancelOk.get()).isTrue();

    Result<String> result = strand.awaitResult();
    assertThat(strand.state()).isEqualTo(Strand.State.CANCELLED);
    assertThat(result.failure()).isInstanceOf(CancellationException.class);
    assertThat(result.failure().getSuppressed()).asList().containsExactly(cancelBoom);
  }

  @FunctionalInterface
  private interface ThrowingStrandConsumer {
    void accept(AsyncStrand<String> strand) throws Exception;
  }

  private static void runUninterruptibleFutureCase(
      boolean preInitiateTimer, ThrowingStrandConsumer triggerAndVerify) throws Exception {
    CountDownLatch enteredGet = new CountDownLatch(1);
    AtomicInteger cancelCalls = new AtomicInteger();
    AtomicReference<@Nullable Thread> cancelThread = new AtomicReference<>();
    UninterruptibleFuture future = new UninterruptibleFuture(enteredGet, cancelCalls, cancelThread);
    StrandsFuture<Void> run =
        Strands.concurrent(() -> {
          AsyncStrand<String> s = (AsyncStrand<String>) Strands.toStrand(future);
          assertThat(enteredGet.await(5, SECONDS)).isTrue();
          if (preInitiateTimer) {
            var _ = s.initiateTimeoutFromTimer();
            assertThat(cancelCalls.get()).isEqualTo(0);
          }
          triggerAndVerify.accept(s);
          assertThat(cancelCalls.get()).isEqualTo(1);
          assertThat(cancelThread.get()).isSameInstanceAs(Thread.currentThread());
          assertThat(s.state()).isEqualTo(Strand.State.TIMED_OUT);
          return null;
        });
    try {
      run.get(5, SECONDS);
    } finally {
      future.cancel(true);
      run.cancel(true);
      assertThat(run.awaitTermination(Duration.ofSeconds(5))).isTrue();
    }
  }

  private static void runFinishingSnapshotRace(Duration deadline, boolean verifyNonSuspending)
      throws Exception {
    CountDownLatch enteredComplete = new CountDownLatch(1);
    CountDownLatch releaseComplete = new CountDownLatch(1);
    AtomicBoolean releaseOk = new AtomicBoolean(false);
    AtomicBoolean pauseNextComplete = new AtomicBoolean(false);
    Environment pausingEnv =
        Environment.configureOverlay()
            .eventListener(
                new EventListener() {
                  @Override
                  public void strandComplete(long runtimeNanos, Strand.State state) {
                    if (pauseNextComplete.compareAndSet(true, false)) {
                      enteredComplete.countDown();
                      releaseOk.set(
                          Uninterruptibles.awaitUninterruptibly(releaseComplete, 5, SECONDS));
                    }
                  }
                })
            .overlay(Environment.defaultEnvironment());

    StrandsFuture<Void> run =
        Strands.concurrent(
            pausingEnv,
            () -> {
              pauseNextComplete.set(true);
              AsyncStrand<String> s = (AsyncStrand<String>) Strands.async(() -> "finished-value");
              try {
                assertThat(enteredComplete.await(5, SECONDS)).isTrue();
                assertThat(s.hasImplicitCancelAndDiscard()).isFalse();
                AtomicBoolean canaryRan = new AtomicBoolean(false);
                if (verifyNonSuspending) {
                  var _ = Strands.launch(() -> canaryRan.set(true));
                }
                Optional<Result<String>> res = s.observeResultCancellingAfter(deadline);
                if (verifyNonSuspending) {
                  assertThat(canaryRan.get()).isFalse();
                }
                assertThat(res).isEmpty();
                assertThat(s.isOutcomeDelivered()).isFalse();
                assertThat(s.hasImplicitCancelAndDiscard()).isTrue();
                assertThat(s.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
                assertThat(s.state()).isEqualTo(Strand.State.RUNNING);
                IllegalStateException policyEx =
                    assertThrows(IllegalStateException.class, s::onScopeExitAwaitAndReport);
                assertThat(policyEx).hasMessageThat().contains("Cancel and Discard");
              } finally {
                releaseComplete.countDown();
              }
              assertThat(s.awaitResult().value()).isEqualTo("finished-value");
              assertThat(s.state()).isEqualTo(Strand.State.SUCCEEDED);
              assertThat(s.hasImplicitCancelAndDiscard()).isFalse();
              assertThat(s.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
              return null;
            });
    try {
      run.get(5, SECONDS);
    } finally {
      releaseComplete.countDown();
      run.cancel(true);
      assertThat(run.awaitTermination(Duration.ofSeconds(5))).isTrue();
    }
    assertThat(releaseOk.get()).isTrue();
  }

  @Test
  public void publishTerminal_scrubsVirtualThreadInterruptBeforeEventListenerAndListeners()
      throws Exception {
    AtomicInteger strandCompleteCalls = new AtomicInteger();
    AtomicBoolean eventListenerSawInterrupted = new AtomicBoolean(false);
    AtomicBoolean completionListenerSawInterrupted = new AtomicBoolean(false);
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch listenerFired = new CountDownLatch(2);

    Environment env =
        Environment.configureOverlay()
            .eventListener(
                new EventListener() {
                  @Override
                  public void strandComplete(long runtimeNanos, Strand.State state) {
                    strandCompleteCalls.incrementAndGet();
                    if (Thread.currentThread().isInterrupted()) {
                      eventListenerSawInterrupted.set(true);
                    }
                  }
                })
            .overlay(Environment.defaultEnvironment());

    StrandsFuture<@Nullable Void> run =
        Strands.concurrent(
            env,
            () -> {
              // 1. Cancelled strand whose VT exits interrupted.
              AbstractStrand<String> cancelled =
                  (AbstractStrand<String>)
                      Strands.async(() -> {
                        started.countDown();
                        new CountDownLatch(1).await();
                        return "unreachable";
                      });
              assertThat(
                      cancelled.registerListener(() -> {
                        if (Thread.currentThread().isInterrupted()) {
                          completionListenerSawInterrupted.set(true);
                        }
                        listenerFired.countDown();
                      }))
                  .isNotNull();
              assertThat(started.await(5, SECONDS)).isTrue();
              cancelled.cancel();
              assertThat(cancelled.awaitResult().isFailed()).isTrue();
              assertThat(((AsyncStrand<String>) cancelled).hasEventsForTesting()).isFalse();

              // 2. Normal completion where body leaves Thread.currentThread().isInterrupted() set.
              CountDownLatch selfIntRelease = new CountDownLatch(1);
              AbstractStrand<String> selfInterrupted =
                  (AbstractStrand<String>)
                      Strands.async(() -> {
                        selfIntRelease.await();
                        Thread.currentThread().interrupt();
                        return "done";
                      });
              assertThat(
                      selfInterrupted.registerListener(() -> {
                        if (Thread.currentThread().isInterrupted()) {
                          completionListenerSawInterrupted.set(true);
                        }
                        listenerFired.countDown();
                      }))
                  .isNotNull();
              selfIntRelease.countDown();
              assertThat(selfInterrupted.await()).isEqualTo("done");
              assertThat(((AsyncStrand<String>) selfInterrupted).hasEventsForTesting()).isFalse();
              return null;
            });
    try {
      run.get(5, SECONDS);
    } finally {
      run.cancel(true);
      assertThat(run.awaitTermination(Duration.ofSeconds(5))).isTrue();
    }

    assertThat(listenerFired.await(5, SECONDS)).isTrue();
    assertThat(strandCompleteCalls.get()).isEqualTo(2);
    assertThat(eventListenerSawInterrupted.get()).isFalse();
    assertThat(completionListenerSawInterrupted.get()).isFalse();
  }

  @Test
  public void deferredTimeoutCancelHook_ieDoesNotInterruptWaiterAndPreservesPreInterrupt()
      throws Exception {
    AtomicBoolean cancelHookSawInterrupted = new AtomicBoolean(true);
    AtomicReference<Thread> cancelHookThread = new AtomicReference<>();
    CountDownLatch bodyBlocked = new CountDownLatch(1);
    CountDownLatch releaseBody = new CountDownLatch(1);
    CountDownLatch releaseBody2 = new CountDownLatch(1);
    CountDownLatch releaseBody3 = new CountDownLatch(1);
    RuntimeException hook2Boom = new RuntimeException("hook2-boom");

    StrandsFuture<@Nullable Void> run =
        Strands.concurrent(() -> {
          Thread waiterThread = Thread.currentThread();
          // 1. Deferred timeout hook throwing sneaky InterruptedException must not spuriously
          // interrupt the waking waiter in awaitResultCancellingAfter().
          AsyncStrand.CancellableTask<String, RuntimeException> task1 =
              new AsyncStrand.CancellableTask<>() {
                @Override
                public String run() {
                  bodyBlocked.countDown();
                  Uninterruptibles.awaitUninterruptibly(releaseBody);
                  return "late";
                }

                @Override
                public void cancel() {
                  cancelHookThread.set(Thread.currentThread());
                  cancelHookSawInterrupted.set(Thread.currentThread().isInterrupted());
                  releaseBody.countDown();
                  throw Exceptions.sneakyThrow(new InterruptedException("hook-ie"));
                }
              };
          AsyncStrand<String> strand1 =
              new AsyncStrand<>(Scope.current(), task1, ScopeExitPolicy.UNASSIGNED, false);
          var _ = strand1.start();
          assertThat(bodyBlocked.await(5, SECONDS)).isTrue();
          Result<String> result = strand1.awaitResultCancellingAfter(Duration.ofMillis(20));
          assertThat(result.isFailed()).isTrue();
          assertThat(result.failure()).isInstanceOf(TimeoutException.class);
          assertThat(result.failure().getSuppressed()).isEmpty();
          assertThat(Thread.currentThread().isInterrupted()).isFalse();
          assertThat(cancelHookThread.get()).isSameInstanceAs(waiterThread);
          assertThat(cancelHookSawInterrupted.get()).isFalse();

          // 2. Pre-interrupted waiter driving a throwing deferred hook neither leaks interrupt
          // into the hook nor loses its pre-existing interrupt bit, and attaches hook failure
          // as suppressed on TimeoutException.
          CountDownLatch body2Blocked = new CountDownLatch(1);
          AtomicBoolean hook2SawInterrupted = new AtomicBoolean(true);
          AtomicReference<Thread> hook2Thread = new AtomicReference<>();
          AsyncStrand.CancellableTask<String, RuntimeException> task2 =
              new AsyncStrand.CancellableTask<>() {
                @Override
                public String run() {
                  body2Blocked.countDown();
                  Uninterruptibles.awaitUninterruptibly(releaseBody2);
                  return "late-2";
                }

                @Override
                public void cancel() {
                  hook2Thread.set(Thread.currentThread());
                  hook2SawInterrupted.set(Thread.currentThread().isInterrupted());
                  releaseBody2.countDown();
                  throw hook2Boom;
                }
              };
          AsyncStrand<String> strand2 =
              new AsyncStrand<>(Scope.current(), task2, ScopeExitPolicy.UNASSIGNED, false);
          var _ = strand2.start();
          assertThat(body2Blocked.await(5, SECONDS)).isTrue();
          assertThat(strand2.initiateTimeoutFromTimer())
              .isEqualTo(AbstractStrand.EarlyTerminationResult.WON_INITIATION);
          Thread.currentThread().interrupt();
          try {
            strand2.finishDeferredTimeoutOnWaiter(/* waitIfClaimed= */ true);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
          } finally {
            var _ = Thread.interrupted();
            releaseBody2.countDown();
          }
          assertThat(hook2Thread.get()).isSameInstanceAs(waiterThread);
          assertThat(hook2SawInterrupted.get()).isFalse();
          Throwable failure2 = strand2.awaitResult().failure();
          assertThat(failure2).isInstanceOf(TimeoutException.class);
          assertThat(failure2.getSuppressed()).asList().containsExactly(hook2Boom);

          // 3. Concurrent external interrupt delivered to the waking waiter DURING deferred
          // cancel() must NOT be wiped: awaitResultCancellingAfter() detaches with
          // InterruptedException while the initiated timeout stands
          // ([CORE-STRAND-4]/[CORE-FAIL-2]).
          CountDownLatch body3Blocked = new CountDownLatch(1);
          AtomicReference<Thread> hook3Thread = new AtomicReference<>();
          AsyncStrand.CancellableTask<String, RuntimeException> task3 =
              new AsyncStrand.CancellableTask<>() {
                @Override
                public String run() {
                  body3Blocked.countDown();
                  Uninterruptibles.awaitUninterruptibly(releaseBody3);
                  return "late-3";
                }

                @Override
                public void cancel() {
                  hook3Thread.set(Thread.currentThread());
                  // Simulate a concurrent external interrupt arriving on waiterThread while the
                  // deferred cancel hook is executing (e.g., waiter.cancel() or Scope Shutdown).
                  waiterThread.interrupt();
                }
              };
          AsyncStrand<String> strand3 =
              new AsyncStrand<>(Scope.current(), task3, ScopeExitPolicy.UNASSIGNED, false);
          var _ = strand3.start();
          assertThat(body3Blocked.await(5, SECONDS)).isTrue();
          assertThrows(
              InterruptedException.class,
              () -> strand3.awaitResultCancellingAfter(Duration.ofMillis(20)));
          assertThat(hook3Thread.get()).isSameInstanceAs(waiterThread);
          assertThat(Thread.currentThread().isInterrupted()).isFalse();
          // Unblock strand3 so Scope exit finishes promptly and verify timeout stood.
          releaseBody3.countDown();
          assertThat(strand3.awaitResult().failure()).isInstanceOf(TimeoutException.class);
          return null;
        });
    try {
      run.get(5, SECONDS);
    } finally {
      releaseBody.countDown();
      releaseBody2.countDown();
      releaseBody3.countDown();
      run.cancel(true);
      assertThat(run.awaitTermination(Duration.ofSeconds(5))).isTrue();
    }
  }

  @Test
  public void observeResultCancellingAfter_positiveDeadline_contendedHookWaitsForClaimer()
      throws Exception {
    CountDownLatch enteredGet = new CountDownLatch(1);
    CountDownLatch inCancel = new CountDownLatch(1);
    CountDownLatch releaseCancel = new CountDownLatch(1);
    CountDownLatch waiterStarted = new CountDownLatch(1);
    AtomicBoolean releaseCancelOk = new AtomicBoolean(false);
    AtomicBoolean observeReturned = new AtomicBoolean(false);
    AtomicReference<@Nullable Throwable> extCancelErr = new AtomicReference<>();
    IllegalStateException cancelBoom = new IllegalStateException("contended-cancel-boom");
    Future<String> contendedFuture =
        slowCancelFuture(enteredGet, null, inCancel, releaseCancel, releaseCancelOk, cancelBoom);
    AtomicReference<@Nullable Thread> extCancelRef = new AtomicReference<>();
    StrandsFuture<@Nullable Void> run =
        Strands.concurrent(() -> {
          AsyncStrand<String> target = (AsyncStrand<String>) Strands.toStrand(contendedFuture);
          assertThat(enteredGet.await(5, SECONDS)).isTrue();
          // Use initiateScopeShutdown() so target.hasImplicitCancelAndDiscard() starts false;
          // waiter's timer firing initiateTimeoutFromTimer() flips it false -> true, providing a
          // deterministic barrier proving the deadline actually expired before checking blocking.
          Thread extCancel =
              Thread.ofPlatform()
                  .daemon(true)
                  .start(() -> {
                    try {
                      var _ = target.initiateScopeShutdown();
                    } catch (Throwable t) {
                      extCancelErr.set(t);
                    }
                  });
          extCancelRef.set(extCancel);
          assertThat(inCancel.await(5, SECONDS)).isTrue();
          assertThat(target.hasImplicitCancelAndDiscard()).isFalse();

          // Positive deadline timer fires while extCancel holds the cancel hook
          // (ALREADY_CANCELLING): observeResultCancellingAfter must wait (waitIfClaimed = true)
          // until extCancel finishes before returning Optional.empty().
          Strand<Optional<Result<String>>> waiter =
              Strands.async(() -> {
                waiterStarted.countDown();
                Optional<Result<String>> res =
                    target.observeResultCancellingAfter(Duration.ofMillis(10));
                observeReturned.set(true);
                return res;
              });
          try {
            assertThat(waiterStarted.await(5, SECONDS)).isTrue();
            long deadline = System.nanoTime() + SECONDS.toNanos(5);
            while (!target.hasImplicitCancelAndDiscard() && System.nanoTime() < deadline) {
              var _ = waiter.observeResultFor(Duration.ofMillis(5));
            }
            assertThat(target.hasImplicitCancelAndDiscard()).isTrue();
            // Timer has deterministically fired; waiter must still be parked on hookDone.await().
            assertThat(waiter.observeResultFor(Duration.ofMillis(50))).isEmpty();
            assertThat(observeReturned.get()).isFalse();
          } finally {
            releaseCancel.countDown();
            Uninterruptibles.joinUninterruptibly(extCancel, Duration.ofSeconds(5));
          }
          assertThat(extCancel.isAlive()).isFalse();
          assertThat(extCancelErr.get()).isNull();
          assertThat(releaseCancelOk.get()).isTrue();
          assertThat(waiter.await()).isEmpty();
          assertThat(observeReturned.get()).isTrue();
          // Deliver target outcome so Scope exit does not escalate cancelBoom to UEH.
          Result<String> targetResult = target.awaitResult();
          assertThat(target.state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
          assertThat(targetResult.failure()).isInstanceOf(ScopeShutdownException.class);
          assertThat(targetResult.failure().getSuppressed()).asList().containsExactly(cancelBoom);
          return null;
        });
    try {
      run.get(5, SECONDS);
    } finally {
      releaseCancel.countDown();
      run.cancel(true);
      Thread extCancel = extCancelRef.get();
      if (extCancel != null) {
        Uninterruptibles.joinUninterruptibly(extCancel, Duration.ofSeconds(5));
      }
      assertThat(run.awaitTermination(Duration.ofSeconds(5))).isTrue();
    }
  }

  @Test
  public void stage1PreInterruptedReadyVirtualThread_skipsStages2To4AndDiscardsContext()
      throws Exception {
    AtomicInteger applyCalls = new AtomicInteger();
    AtomicInteger installCalls = new AtomicInteger();
    AtomicInteger discardCalls = new AtomicInteger();
    AtomicBoolean bodyRan = new AtomicBoolean(false);
    ContextPropagationOperator op =
        new ContextPropagationOperator() {
          @Override
          public Runnable apply(Runnable task) {
            applyCalls.incrementAndGet();
            return () -> {
              installCalls.incrementAndGet();
              task.run();
            };
          }

          @Override
          public void discard(Runnable wrapped) {
            discardCalls.incrementAndGet();
          }
        };
    Environment env = envWithContextOp(op);
    StrandsFuture<@Nullable Void> run =
        Strands.concurrent(
            env,
            () -> {
              // Under Single-Execution Permit, the child VT remains READY until this VT yields.
              // Interrupting the READY VT before yielding exercises AsyncStrand Stage 1
              // (Thread.currentThread().isInterrupted() && snapshot == READY_SNAPSHOT).
              AsyncStrand<String> s =
                  (AsyncStrand<String>)
                      Strands.async(() -> {
                        bodyRan.set(true);
                        return "unreachable";
                      });
              assertThat(s.state()).isEqualTo(Strand.State.READY);
              s.interruptThreadForTesting();
              Result<String> res = s.awaitResult();
              assertThat(s.state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
              assertThat(res.failure()).isInstanceOf(ScopeShutdownException.class);
              return null;
            });
    try {
      run.get(5, SECONDS);
    } finally {
      run.cancel(true);
      assertThat(run.awaitTermination(Duration.ofSeconds(5))).isTrue();
    }
    assertThat(bodyRan.get()).isFalse();
    // Root top-level scope + child strand = 2 applies; root ran (1 install), child skipped (1
    // discard).
    assertThat(applyCalls.get()).isEqualTo(2);
    assertThat(installCalls.get()).isEqualTo(1);
    assertThat(discardCalls.get()).isEqualTo(1);
  }

  @SuppressWarnings("ShouldNotSubclass") // Simulates slow cancel() unblocking get() mid-cancel.
  private static Future<String> slowCancelFuture(
      CountDownLatch enteredGet,
      @Nullable CountDownLatch exitedGet,
      CountDownLatch inCancel,
      CountDownLatch releaseCancel,
      AtomicBoolean releaseCancelOk,
      RuntimeException cancelBoom) {
    return slowCancelFuture(
        enteredGet,
        /* releaseGet= */ null,
        exitedGet,
        inCancel,
        releaseCancel,
        releaseCancelOk,
        cancelBoom);
  }

  @SuppressWarnings("ShouldNotSubclass") // Simulates slow cancel() with optional gated get() exit.
  private static Future<String> slowCancelFuture(
      CountDownLatch enteredGet,
      @Nullable CountDownLatch releaseGet,
      @Nullable CountDownLatch exitedGet,
      CountDownLatch inCancel,
      CountDownLatch releaseCancel,
      AtomicBoolean releaseCancelOk,
      RuntimeException cancelBoom) {
    return new Future<>() {
      private final CountDownLatch unblocked = new CountDownLatch(1);

      @Override
      public boolean cancel(boolean mayInterruptIfRunning) {
        unblocked.countDown();
        inCancel.countDown();
        releaseCancelOk.set(Uninterruptibles.awaitUninterruptibly(releaseCancel, 5, SECONDS));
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
        if (releaseGet != null) {
          releaseGet.await();
        } else {
          unblocked.await();
        }
        if (exitedGet != null) {
          exitedGet.countDown();
        }
        throw new CancellationException();
      }

      @Override
      public String get(long timeout, TimeUnit unit) throws InterruptedException {
        return get();
      }
    };
  }

  @SuppressWarnings(
      "ShouldNotSubclass") // Simulates custom running Future throwing ExecutionException.
  private static Future<String> throwingRunningFuture(ExecutionException exception) {
    return new Future<>() {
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
        throw exception;
      }

      @Override
      public String get(long timeout, TimeUnit unit) throws ExecutionException {
        throw exception;
      }
    };
  }

  private static Environment envWithUnhandledHandler(List<Escalation> escalations) {
    return Environment.configureOverlay()
        .unhandledExceptionHandler(
            (source, cause) -> escalations.add(new Escalation(source, cause)))
        .overlay(Environment.defaultEnvironment());
  }

  @SuppressWarnings("ShouldNotSubclass") // Simulates Future whose get() ignores Thread.interrupt.
  private static class UninterruptibleFuture implements Future<String> {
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

  private static final class SignalingFuture<V>
      extends ForwardingListenableFuture.SimpleForwardingListenableFuture<V> {
    private final CountDownLatch enteredGet;
    private final AtomicInteger cancelCalls;

    SignalingFuture(
        SettableFuture<V> delegate, CountDownLatch enteredGet, AtomicInteger cancelCalls) {
      super(delegate);
      this.enteredGet = enteredGet;
      this.cancelCalls = cancelCalls;
    }

    @Override
    public V get() throws InterruptedException, ExecutionException {
      enteredGet.countDown();
      return super.get();
    }

    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
      cancelCalls.incrementAndGet();
      return super.cancel(mayInterruptIfRunning);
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
