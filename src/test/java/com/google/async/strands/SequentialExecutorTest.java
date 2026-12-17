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
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import com.google.common.util.concurrent.Uninterruptibles;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.Future;
import java.util.concurrent.Phaser;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import org.jspecify.annotations.Nullable;
import org.junit.After;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class SequentialExecutorTest {

  private final List<ExecutorService> trackedPools = new ArrayList<>();

  private ExecutorService newPool(int threads) {
    ExecutorService pool =
        Executors.newFixedThreadPool(
            threads,
            r -> {
              Thread t = new Thread(r, "seq-exec-test-carrier");
              t.setDaemon(true);
              return t;
            });
    trackedPools.add(pool);
    return pool;
  }

  @After
  public void tearDown() {
    for (ExecutorService pool : trackedPools) {
      pool.shutdownNow();
    }
    boolean allTerminated = true;
    for (ExecutorService pool : trackedPools) {
      allTerminated &= Uninterruptibles.awaitTerminationUninterruptibly(pool, 5, SECONDS);
    }
    trackedPools.clear();
    assertThat(allTerminated).isTrue();
    assertThat(Thread.interrupted()).isFalse();
  }

  @Test
  public void execute_runsTasksInFifoOrder() throws Exception {
    ExecutorService pool = newPool(2);
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();
    SequentialExecutor executor =
        new SequentialExecutor(r -> pool.execute(() -> runCapturing(workerError, r::run)));
    List<Integer> executed = new CopyOnWriteArrayList<>();
    int numTasks = 100;
    CountDownLatch firstStarted = new CountDownLatch(1);
    CountDownLatch allowDrain = new CountDownLatch(1);
    CountDownLatch latch = new CountDownLatch(numTasks);

    try {
      // Gate task 0 until tasks 1..numTasks-1 are all enqueued so FIFO queue ordering is
      // deterministically tested rather than racing with fast single-task draining.
      executor.execute(() ->
          runCapturing(
              workerError,
              () -> {
                firstStarted.countDown();
                awaitInCallback(allowDrain, workerError);
                executed.add(0);
                latch.countDown();
              }));
      awaitLatch(firstStarted, workerError);
      for (int i = 1; i < numTasks; i++) {
        int val = i;
        executor.execute(() -> {
          executed.add(val);
          latch.countDown();
        });
      }
      allowDrain.countDown();

      awaitLatch(latch, workerError);
    } finally {
      allowDrain.countDown();
    }
    rethrowIfPresent(workerError);
    assertThat(executed).hasSize(numTasks);
    for (int i = 0; i < numTasks; i++) {
      assertThat(executed.get(i)).isEqualTo(i);
    }
  }

  @Test
  public void execute_enforcesMutualExclusionUnderHighConcurrency() throws Exception {
    // 1. Multi-submitter contention across concurrent producer threads with non-volatile counter.
    ExecutorService carriers = newPool(4);
    ExecutorService submitters = newPool(4);
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();
    SequentialExecutor executor =
        new SequentialExecutor(r -> carriers.execute(() -> runCapturing(workerError, r::run)));
    int numSubmitters = 4;
    int tasksPerSubmitter = 250;
    int totalTasks = numSubmitters * tasksPerSubmitter;
    CountDownLatch submittersReady = new CountDownLatch(numSubmitters);
    CountDownLatch startSubmitters = new CountDownLatch(1);
    CountDownLatch allDone = new CountDownLatch(totalTasks);
    int[] counter = new int[1];
    AtomicBoolean overlapDetected = new AtomicBoolean(false);
    AtomicBoolean isExecuting = new AtomicBoolean(false);
    List<Future<?>> submitFutures = new ArrayList<>(numSubmitters);

    try {
      for (int s = 0; s < numSubmitters; s++) {
        submitFutures.add(
            submitters.submit(() ->
                runCapturing(
                    workerError,
                    () -> {
                      submittersReady.countDown();
                      assertThat(startSubmitters.await(5, SECONDS)).isTrue();
                      for (int i = 0; i < tasksPerSubmitter; i++) {
                        executor.execute(() -> {
                          if (isExecuting.getAndSet(true)) {
                            overlapDetected.set(true);
                          }
                          for (int j = 0; j < 200; j++) {
                            counter[0]++;
                          }
                          isExecuting.set(false);
                          allDone.countDown();
                        });
                      }
                    })));
      }
      awaitLatch(submittersReady, workerError);
      startSubmitters.countDown();
      for (Future<?> f : submitFutures) {
        var _ = f.get(5, SECONDS);
      }
      awaitLatch(allDone, workerError);
    } finally {
      startSubmitters.countDown();
    }
    rethrowIfPresent(workerError);
    assertThat(overlapDetected.get()).isFalse();
    assertThat(counter[0]).isEqualTo(totalTasks * 200);

    // 2. Deterministic distinct-carrier re-dispatch: verify consecutive idle-to-active batches
    // dispatch cleanly onto two distinct carrier threads and accumulate state across batches.
    AtomicReference<@Nullable Thread> carrier1Ref = new AtomicReference<>();
    AtomicReference<@Nullable Thread> carrier2Ref = new AtomicReference<>();
    CountDownLatch batch1Done = new CountDownLatch(1);
    CountDownLatch batch2Done = new CountDownLatch(1);
    AtomicInteger handoffSubmissions = new AtomicInteger();
    AtomicReference<@Nullable Throwable> handoffError = new AtomicReference<>();
    List<Thread> handoffThreads = new ArrayList<>(2);
    SequentialExecutor handoffExec =
        new SequentialExecutor(r -> {
          int sub = handoffSubmissions.incrementAndGet();
          Thread carrier =
              startDaemon(
                  handoffError,
                  () -> {
                    r.run();
                    if (sub == 1) {
                      batch1Done.countDown();
                    } else {
                      batch2Done.countDown();
                    }
                  });
          handoffThreads.add(carrier);
        });
    int[] handoffCounter = new int[1];
    try {
      handoffExec.execute(() -> {
        carrier1Ref.set(Thread.currentThread());
        handoffCounter[0] += 42;
      });
      awaitLatch(batch1Done, handoffError);
      handoffExec.execute(() -> {
        carrier2Ref.set(Thread.currentThread());
        handoffCounter[0] += 58;
      });
      awaitLatch(batch2Done, handoffError);
    } finally {
      for (Thread t : handoffThreads) {
        joinQuietly(t);
      }
    }
    for (Thread t : handoffThreads) {
      assertTerminated(t);
    }
    rethrowIfPresent(handoffError);
    assertThat(handoffSubmissions.get()).isEqualTo(2);
    assertThat(carrier1Ref.get()).isNotNull();
    assertThat(carrier2Ref.get()).isNotNull();
    assertThat(carrier2Ref.get()).isNotSameInstanceAs(carrier1Ref.get());
    assertThat(handoffCounter[0]).isEqualTo(100);
  }

  @Test
  public void execute_whenTaskThrowsOrHasHostileToString_subsequentTasksContinue() {
    List<Runnable> workers = new ArrayList<>();
    AtomicInteger delegateSubmissions = new AtomicInteger();
    SequentialExecutor executor =
        new SequentialExecutor(r -> {
          delegateSubmissions.incrementAndGet();
          workers.add(r);
        });
    AtomicInteger completed = new AtomicInteger();
    AtomicBoolean secondTaskSawInterrupt = new AtomicBoolean(true);
    AtomicBoolean thirdRan = new AtomicBoolean(false);
    AtomicBoolean toStringCalled = new AtomicBoolean(false);

    // Hostile runnable and Throwable whose getMessage() throws Error must be isolated by
    // logTaskException without escaping worker.run(), triggering reschedule, or aborting peers.
    Runnable hostileTask =
        new Runnable() {
          @Override
          public void run() {
            completed.incrementAndGet();
            Thread.currentThread().interrupt();
            throw new AssertionError("hostile task boom") {
              @Override
              public String getMessage() {
                throw new AssertionError("hostile throwable getMessage");
              }
            };
          }

          @Override
          public String toString() {
            toStringCalled.set(true);
            throw new AssertionError("hostile runnable toString");
          }
        };
    executor.execute(hostileTask);
    executor.execute(() -> {
      secondTaskSawInterrupt.set(Thread.currentThread().isInterrupted());
      completed.incrementAndGet();
      throw new RuntimeException("Simulated task failure");
    });
    executor.execute(() -> {
      thirdRan.set(true);
      completed.incrementAndGet();
    });

    assertThat(delegateSubmissions.get()).isEqualTo(1);
    assertThat(workers).hasSize(1);
    try {
      workers.remove(0).run();
      assertThat(delegateSubmissions.get()).isEqualTo(1);
      assertThat(completed.get()).isEqualTo(3);
      assertThat(secondTaskSawInterrupt.get()).isFalse();
      assertThat(thirdRan.get()).isTrue();
      assertThat(toStringCalled.get()).isFalse();
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  @Test
  public void constructorAndExecute_rejectNullArgumentsWithParameterNames() {
    assertNullParam("delegate", () -> new SequentialExecutor(null));
    SequentialExecutor executor = new SequentialExecutor(ForkJoinPool.commonPool());
    assertNullParam("task", () -> executor.execute(null));
  }

  @Test
  public void toStringAndSubmittedWorker_avoidExecutorEscapeHatchAndToStringCycles() {
    List<Runnable> pending = new ArrayList<>();
    Executor retainingDelegate =
        new Executor() {
          @Override
          public void execute(Runnable command) {
            pending.add(command);
          }

          @Override
          public String toString() {
            return "RetainingDelegate" + pending;
          }
        };
    SequentialExecutor executor = new SequentialExecutor(retainingDelegate);
    executor.execute(() -> {});

    assertThat(pending).hasSize(1);
    Runnable submitted = pending.get(0);
    assertThat(submitted).isNotInstanceOf(Executor.class);
    assertThat(submitted.toString()).startsWith("SequentialExecutorWorker@");
    assertThat(executor.toString()).contains("RetainingDelegate");
    assertThat(retainingDelegate.toString()).contains("SequentialExecutorWorker@");
  }

  @Test
  public void tryExecuteCallbackTurn_runsFifoAndRefusesAfterTerminationWithoutDelegateSubmit()
      throws Exception {
    AtomicInteger delegateSubmissions = new AtomicInteger();
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();
    ExecutorService pool = newPool(1);
    Executor counting =
        r -> {
          delegateSubmissions.incrementAndGet();
          pool.execute(() -> runCapturing(workerError, r::run));
        };
    SequentialExecutor executor = new SequentialExecutor(counting);
    List<String> order = Collections.synchronizedList(new ArrayList<>());
    CountDownLatch cb1Entered = new CountDownLatch(1);
    CountDownLatch allowDrain = new CountDownLatch(1);
    CountDownLatch done = new CountDownLatch(1);
    AtomicBoolean queuedTurnAccepted = new AtomicBoolean(false);
    AtomicBoolean discardedTurnRan = new AtomicBoolean(false);

    assertNullParam("turn", () -> executor.tryExecuteCallbackTurn(null));
    try {
      // Gate cb-1 until cb-2 and vt-1 are queued so FIFO coexistence in queue is deterministic.
      assertThat(
              executor.tryExecuteCallbackTurn(() -> {
                cb1Entered.countDown();
                awaitInCallback(allowDrain, workerError);
                order.add("cb-1");
              }))
          .isTrue();
      awaitLatch(cb1Entered, workerError);
      assertThat(executor.tryExecuteCallbackTurn(() -> order.add("cb-2"))).isTrue();

      executor.execute(() ->
          runCapturing(
              workerError,
              () -> {
                order.add("vt-1");
                // Queue an unstarted callback turn, then terminate as V_last -> queued turn must be
                // discarded without running.
                queuedTurnAccepted.set(
                    executor.tryExecuteCallbackTurn(() -> discardedTurnRan.set(true)));
                executor.terminateFromLastVirtualThread(
                    () -> order.add("close"),
                    () -> {
                      order.add("postHook");
                      done.countDown();
                    });
                order.add("vt-1-end");
              }));
      allowDrain.countDown();

      awaitLatch(done, workerError);
      pool.shutdown();
      assertThat(pool.awaitTermination(5, SECONDS)).isTrue();
    } finally {
      allowDrain.countDown();
    }
    rethrowIfPresent(workerError);
    assertThat(queuedTurnAccepted.get()).isTrue();
    assertThat(discardedTurnRan.get()).isFalse();
    assertThat(order)
        .containsExactly("cb-1", "cb-2", "vt-1", "vt-1-end", "close", "postHook")
        .inOrder();
    assertThat(delegateSubmissions.get()).isEqualTo(1);

    assertNullParam("turn", () -> executor.tryExecuteCallbackTurn(null));
    assertNullParam("task", () -> executor.execute(null));
    assertThat(executor.tryExecuteCallbackTurn(() -> discardedTurnRan.set(true))).isFalse();
    executor.execute(() -> discardedTurnRan.set(true));
    assertThat(delegateSubmissions.get()).isEqualTo(1);
    assertThat(discardedTurnRan.get()).isFalse();
  }

  @Test
  public void terminateFromRollback_insideCallbackTurn_defersCloseToFinallyAndDiscardsQueuedTurns()
      throws Exception {
    ExecutorService pool = newPool(1);
    SequentialExecutor executor = new SequentialExecutor(pool);
    List<String> events = Collections.synchronizedList(new ArrayList<>());
    CountDownLatch closeFinished = new CountDownLatch(1);
    AtomicBoolean queuedTurnAccepted = new AtomicBoolean(false);
    AtomicBoolean queuedTurnRan = new AtomicBoolean(false);
    AtomicReference<@Nullable Thread> turnThread = new AtomicReference<>();
    AtomicReference<@Nullable Thread> closeThread = new AtomicReference<>();

    assertThat(
            executor.tryExecuteCallbackTurn(() -> {
              turnThread.set(Thread.currentThread());
              events.add("turn-start");
              queuedTurnAccepted.set(
                  executor.tryExecuteCallbackTurn(() -> queuedTurnRan.set(true)));
              executor.terminateFromRollback(() -> {
                closeThread.set(Thread.currentThread());
                events.add("deferred-close");
                closeFinished.countDown();
              });
              events.add("turn-end");
            }))
        .isTrue();

    assertThat(closeFinished.await(5, SECONDS)).isTrue();
    pool.shutdown();
    assertThat(pool.awaitTermination(5, SECONDS)).isTrue();
    assertThat(queuedTurnAccepted.get()).isTrue();
    assertThat(events).containsExactly("turn-start", "turn-end", "deferred-close").inOrder();
    assertThat(closeThread.get()).isSameInstanceAs(turnThread.get());
    assertThat(queuedTurnRan.get()).isFalse();
    assertThat(executor.tryExecuteCallbackTurn(() -> {})).isFalse();
  }

  @Test
  public void
      terminateFromRollback_fromExternalThreadWhileWorkerRunning_handsOffCloseWithoutBlocking()
          throws Exception {
    AtomicInteger delegateSubmissions = new AtomicInteger();
    ExecutorService pool = newPool(1);
    Executor counting =
        r -> {
          delegateSubmissions.incrementAndGet();
          pool.execute(r);
        };
    SequentialExecutor executor = new SequentialExecutor(counting);
    CountDownLatch workerEntered = new CountDownLatch(1);
    CountDownLatch releaseWorker = new CountDownLatch(1);
    CountDownLatch closeRan = new CountDownLatch(1);
    AtomicBoolean workerExited = new AtomicBoolean(false);
    AtomicBoolean sawWorkerExitedDuringClose = new AtomicBoolean(false);
    AtomicBoolean queuedTurnRan = new AtomicBoolean(false);
    AtomicReference<@Nullable Thread> workerThread = new AtomicReference<>();
    AtomicReference<@Nullable Thread> closeThread = new AtomicReference<>();

    try {
      executor.execute(() -> {
        workerThread.set(Thread.currentThread());
        workerEntered.countDown();
        try {
          var _ = releaseWorker.await(5, SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        } finally {
          workerExited.set(true);
        }
      });
      assertThat(workerEntered.await(5, SECONDS)).isTrue();
      assertThat(executor.tryExecuteCallbackTurn(() -> queuedTurnRan.set(true))).isTrue();

      int submitsBeforeRollback = delegateSubmissions.get();
      // External rollback must hand off close to the active worker without blocking the caller
      // (preventing cross-tree AB-BA deadlocks when another tree's permit holder rolls back).
      executor.terminateFromRollback(() -> {
        closeThread.set(Thread.currentThread());
        sawWorkerExitedDuringClose.set(workerExited.get());
        closeRan.countDown();
      });
      assertThat(closeRan.getCount()).isEqualTo(1);

      releaseWorker.countDown();
      assertThat(closeRan.await(5, SECONDS)).isTrue();
      pool.shutdown();
      assertThat(pool.awaitTermination(5, SECONDS)).isTrue();
      assertThat(sawWorkerExitedDuringClose.get()).isTrue();
      assertThat(closeThread.get()).isSameInstanceAs(workerThread.get());
      assertThat(queuedTurnRan.get()).isFalse();
      assertThat(executor.tryExecuteCallbackTurn(() -> {})).isFalse();
      // Rollback must never submit a close barrier to delegate.
      assertThat(delegateSubmissions.get()).isEqualTo(submitsBeforeRollback);
    } finally {
      releaseWorker.countDown();
    }
  }

  @Test
  public void reschedule_whenDelegateThrows_resetsIdleAndAttachesSuppressed() {
    AtomicInteger executeCalls = new AtomicInteger();
    RejectedExecutionException rescheduleBoom = new RejectedExecutionException("reschedule full");
    RuntimeException callbackBoom = new RuntimeException("callback boom");

    Executor flakeyDelegate =
        r -> {
          int call = executeCalls.incrementAndGet();
          if (call == 2) {
            throw rescheduleBoom;
          }
          r.run();
        };

    SequentialExecutor executor = new SequentialExecutor(flakeyDelegate);
    AtomicBoolean secondTurnRan = new AtomicBoolean(false);
    AtomicBoolean thirdTurnRan = new AtomicBoolean(false);

    RuntimeException thrown =
        assertThrows(
            RuntimeException.class,
            () ->
                executor.tryExecuteCallbackTurn(() -> {
                  assertThat(executor.tryExecuteCallbackTurn(() -> secondTurnRan.set(true)))
                      .isTrue();
                  throw callbackBoom;
                }));

    assertThat(thrown).isSameInstanceAs(callbackBoom);
    assertThat(callbackBoom.getSuppressed()).asList().containsExactly(rescheduleBoom);
    assertThat(secondTurnRan.get()).isFalse();

    assertThat(executor.tryExecuteCallbackTurn(() -> thirdTurnRan.set(true))).isTrue();
    assertThat(secondTurnRan.get()).isTrue();
    assertThat(thirdTurnRan.get()).isTrue();
  }

  @Test
  public void terminate_withInlineDirectExecutor_doesNotDeadlockOnSelfSubmission() {
    SequentialExecutor executor = new SequentialExecutor(directExecutor());
    AtomicBoolean closeRan = new AtomicBoolean(false);
    AtomicBoolean hookRan = new AtomicBoolean(false);

    executor.execute(() ->
        executor.terminateFromLastVirtualThread(() -> closeRan.set(true), () -> hookRan.set(true)));

    assertThat(closeRan.get()).isTrue();
    assertThat(hookRan.get()).isTrue();
  }

  @Test
  public void gateContention_virtualThreadsAndExternalSubmitters_preserveCoreInvariants()
      throws Exception {
    ExecutorService carriers = newPool(2);
    ExecutorService externalCallers = newPool(4);
    AtomicInteger acceptedCallbackTurns = new AtomicInteger();
    for (int round = 0; round < 50; round++) {
      AtomicInteger activePermitHolders = new AtomicInteger();
      AtomicBoolean overlapDetected = new AtomicBoolean(false);
      AtomicBoolean closeStarted = new AtomicBoolean(false);
      AtomicBoolean turnAfterClose = new AtomicBoolean(false);
      AtomicInteger closeRuns = new AtomicInteger();
      AtomicInteger postHookRuns = new AtomicInteger();
      AtomicBoolean submitAfterClose = new AtomicBoolean(false);
      AtomicBoolean sawRefusal = new AtomicBoolean(false);
      AtomicBoolean stopExternalCallers = new AtomicBoolean(false);
      AtomicReference<@Nullable Throwable> vtError = new AtomicReference<>();
      Phaser carrierTasks = new Phaser(1);

      Executor checkingDelegate =
          r -> {
            if (closeStarted.get()) {
              submitAfterClose.set(true);
            }
            carrierTasks.register();
            carriers.execute(() -> {
              try {
                r.run();
              } catch (IllegalStateException expectedCallbackThrow) {
                if (!Objects.equals(expectedCallbackThrow.getMessage(), "synthetic-cb-throw")
                    || expectedCallbackThrow.getSuppressed().length != 0) {
                  vtError.compareAndSet(null, expectedCallbackThrow);
                }
              } catch (Throwable t) {
                vtError.compareAndSet(null, t);
              } finally {
                carrierTasks.arriveAndDeregister();
              }
            });
          };

      SequentialExecutor executor = new SequentialExecutor(checkingDelegate);
      ThreadFactory vtFactory = VirtualThreadSupport.taskThreadFactory(executor);
      CountDownLatch startRace = new CountDownLatch(1);
      CountDownLatch nearTermination = new CountDownLatch(1);
      CountDownLatch postHookDone = new CountDownLatch(1);
      AtomicInteger remainingVts = new AtomicInteger(4);
      List<Future<?>> externalTasks = new ArrayList<>(4);
      List<Thread> vts = new ArrayList<>(4);
      boolean registerPeerPostHook = (round % 2 == 0);

      try {
        for (int t = 0; t < 4; t++) {
          int callerIdx = t;
          boolean overlapTermination = (callerIdx >= 2);
          externalTasks.add(
              externalCallers.submit(() ->
                  runCapturing(
                      vtError,
                      () -> {
                        assertThat(
                                (overlapTermination ? nearTermination : startRace)
                                    .await(5, SECONDS))
                            .isTrue();
                        long startNanos = System.nanoTime();
                        int k = 0;
                        do {
                          boolean shouldThrow = (callerIdx == 0 && (k % 15 == 0));
                          boolean accepted =
                              executor.tryExecuteCallbackTurn(() -> {
                                acceptedCallbackTurns.incrementAndGet();
                                if (activePermitHolders.incrementAndGet() != 1) {
                                  overlapDetected.set(true);
                                }
                                try {
                                  if (closeStarted.get()) {
                                    turnAfterClose.set(true);
                                  }
                                  if (shouldThrow) {
                                    throw new IllegalStateException("synthetic-cb-throw");
                                  }
                                } finally {
                                  activePermitHolders.decrementAndGet();
                                }
                              });
                          if (!accepted) {
                            sawRefusal.set(true);
                            return;
                          }
                          if (overlapTermination) {
                            LockSupport.parkNanos(50_000L);
                          } else if ((k & 7) == 7) {
                            Thread.onSpinWait();
                          }
                          k++;
                        } while (!stopExternalCallers.get()
                            && !Thread.currentThread().isInterrupted()
                            && (overlapTermination
                                ? (System.nanoTime() - startNanos) < SECONDS.toNanos(5)
                                : k < 60));
                      })));
        }

        for (int v = 0; v < 4; v++) {
          int vtIdx = v;
          Thread vt =
              vtFactory.newThread(() ->
                  runCapturing(
                      vtError,
                      () -> {
                        startRace.countDown();
                        for (int i = 0; i < 12; i++) {
                          if (activePermitHolders.incrementAndGet() != 1) {
                            overlapDetected.set(true);
                          }
                          if (closeStarted.get()) {
                            turnAfterClose.set(true);
                          }
                          activePermitHolders.decrementAndGet();
                          LockSupport.parkNanos(1);
                        }
                        if (remainingVts.decrementAndGet() == 0) {
                          nearTermination.countDown();
                          LockSupport.parkNanos(1);
                          executor.terminateFromLastVirtualThread(
                              () -> {
                                if (activePermitHolders.incrementAndGet() != 1) {
                                  overlapDetected.set(true);
                                }
                                closeStarted.set(true);
                                closeRuns.incrementAndGet();
                                activePermitHolders.decrementAndGet();
                              },
                              () -> {
                                postHookRuns.incrementAndGet();
                                postHookDone.countDown();
                              });
                        } else if (vtIdx == 1 && registerPeerPostHook) {
                          executor.runAfterCurrentVirtualThread(() -> {});
                        }
                      }));
          vts.add(vt);
          vt.start();
        }

        awaitLatch(postHookDone, vtError);
        for (Thread vt : vts) {
          assertThat(vt.join(Duration.ofSeconds(5))).isTrue();
        }
        for (Future<?> f : externalTasks) {
          var _ = f.get(5, SECONDS);
        }
        int carrierPhase = carrierTasks.arrive();
        carrierTasks.awaitAdvanceInterruptibly(carrierPhase, 5, SECONDS);
      } finally {
        stopExternalCallers.set(true);
        startRace.countDown();
        nearTermination.countDown();
      }
      rethrowIfPresent(vtError);
      assertThat(overlapDetected.get()).isFalse();
      assertThat(turnAfterClose.get()).isFalse();
      assertThat(closeRuns.get()).isEqualTo(1);
      assertThat(postHookRuns.get()).isEqualTo(1);
      assertThat(submitAfterClose.get()).isFalse();
      assertThat(sawRefusal.get()).isTrue();
      assertThat(executor.tryExecuteCallbackTurn(() -> {})).isFalse();
    }
    assertThat(acceptedCallbackTurns.get()).isGreaterThan(0);
  }

  @Test
  public void terminateFromRollback_offWorkerDrainsSubmitterClearsQueuePreservesInterruptAndThrows()
      throws Exception {
    CountDownLatch delegateEntered = new CountDownLatch(1);
    CountDownLatch releaseDelegate = new CountDownLatch(1);
    AtomicBoolean submitExited = new AtomicBoolean(false);
    AtomicBoolean closeRan = new AtomicBoolean(false);
    AtomicBoolean closeSawSubmitExited = new AtomicBoolean(false);
    AtomicBoolean queuedTaskRan = new AtomicBoolean(false);
    AtomicBoolean interruptPreserved = new AtomicBoolean(false);
    AtomicInteger delegateCalls = new AtomicInteger();
    AtomicReference<@Nullable Runnable> capturedWorker = new AtomicReference<>();
    CountDownLatch rollbackStarted = new CountDownLatch(1);
    CountDownLatch rollbackDone = new CountDownLatch(1);
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();

    SequentialExecutor executor =
        new SequentialExecutor(r -> {
          delegateCalls.incrementAndGet();
          capturedWorker.set(r);
          delegateEntered.countDown();
          try {
            awaitInCallback(releaseDelegate, workerError);
          } finally {
            submitExited.set(true);
          }
        });

    Thread submitter =
        startDaemon(workerError, () -> executor.execute(() -> queuedTaskRan.set(true)));
    Thread external = null;
    try {
      awaitLatch(delegateEntered, workerError);
      external =
          startDaemon(
              workerError,
              () -> {
                rollbackStarted.countDown();
                Thread.currentThread().interrupt();
                try {
                  executor.terminateFromRollback(() -> {
                    closeSawSubmitExited.set(submitExited.get());
                    closeRan.set(true);
                  });
                  interruptPreserved.set(Thread.currentThread().isInterrupted());
                } finally {
                  var _ = Thread.interrupted();
                  rollbackDone.countDown();
                }
              });

      awaitLatch(rollbackStarted, workerError);
      awaitWaitingThread(external, workerError);
      assertThat(closeRan.get()).isFalse();
      assertThat(submitExited.get()).isFalse();
      assertThat(rollbackDone.getCount()).isEqualTo(1);
      releaseDelegate.countDown();
      awaitLatch(rollbackDone, workerError);
    } finally {
      releaseDelegate.countDown();
      joinQuietly(submitter);
      if (external != null) {
        joinQuietly(external);
      }
    }
    assertTerminated(submitter);
    assertTerminated(external);
    rethrowIfPresent(workerError);
    assertThat(closeRan.get()).isTrue();
    assertThat(closeSawSubmitExited.get()).isTrue();
    assertThat(interruptPreserved.get()).isTrue();
    Runnable staleWorker = capturedWorker.get();
    assertThat(staleWorker).isNotNull();
    staleWorker.run();
    assertThat(queuedTaskRan.get()).isFalse();
    assertThat(executor.tryExecuteCallbackTurn(() -> {})).isFalse();
    assertThat(delegateCalls.get()).isEqualTo(1);

    // Inline attachmentClose exception propagates directly while preserving caller interrupt.
    SequentialExecutor throwingRollbackExec = new SequentialExecutor(Runnable::run);
    RuntimeException closeBoom = new RuntimeException("inline-rollback-boom");
    Thread.currentThread().interrupt();
    try {
      RuntimeException thrown =
          assertThrows(
              RuntimeException.class,
              () ->
                  throwingRollbackExec.terminateFromRollback(() -> {
                    throw closeBoom;
                  }));
      assertThat(thrown).isSameInstanceAs(closeBoom);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  @Test
  public void carrierInterruptScrubbing_coversEntryClosedTurnsDeferredClosePostHookAndReturn()
      throws Exception {
    // 1. Pre-interrupted carrier on active worker entry and closed-on-entry both scrub interrupt.
    List<Runnable> activeWorkers = new ArrayList<>();
    SequentialExecutor preIntActive = new SequentialExecutor(activeWorkers::add);
    AtomicBoolean turnSawInterrupt = new AtomicBoolean(true);
    preIntActive.execute(() -> turnSawInterrupt.set(Thread.currentThread().isInterrupted()));
    Thread.currentThread().interrupt();
    try {
      activeWorkers.remove(0).run();
      assertThat(turnSawInterrupt.get()).isFalse();
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
    } finally {
      var _ = Thread.interrupted();
    }

    List<Runnable> closedWorkers = new ArrayList<>();
    AtomicBoolean closedFlag = new AtomicBoolean(false);
    SequentialExecutor preIntClosed = new SequentialExecutor(closedWorkers::add);
    preIntClosed.setTreeClosingCheck(closedFlag::get);
    preIntClosed.execute(() -> {});
    closedFlag.set(true);
    Thread.currentThread().interrupt();
    try {
      closedWorkers.remove(0).run();
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
    } finally {
      var _ = Thread.interrupted();
    }

    // Stale worker finding an empty queue (entry == null) also scrubs a pre-interrupted carrier.
    List<Runnable> emptyQueueWorkers = new ArrayList<>();
    SequentialExecutor preIntEmpty = new SequentialExecutor(emptyQueueWorkers::add);
    preIntEmpty.execute(() -> {});
    Runnable drainedWorker = emptyQueueWorkers.remove(0);
    drainedWorker.run();
    Thread.currentThread().interrupt();
    try {
      drainedWorker.run();
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
    } finally {
      var _ = Thread.interrupted();
    }

    // 2. Normal turn interrupt does not leak to next turn or returned carrier; throwing callback
    // turn scrubs carrier interrupt before rethrowing.
    AtomicBoolean carrierInterruptedAfterNormalRun = new AtomicBoolean(true);
    AtomicBoolean carrierInterruptedAfterThrowRun = new AtomicBoolean(true);
    AtomicBoolean secondTurnAccepted = new AtomicBoolean(false);
    AtomicBoolean secondTurnSawInterrupt = new AtomicBoolean(true);
    CountDownLatch normalDone = new CountDownLatch(1);
    CountDownLatch throwDone = new CountDownLatch(1);
    AtomicReference<@Nullable Throwable> callbackFailure = new AtomicReference<>();

    ExecutorService pool = newPool(1);
    AtomicInteger delegateSubmissions = new AtomicInteger();
    Executor inspectingDelegate =
        r -> {
          delegateSubmissions.incrementAndGet();
          pool.execute(() -> {
            try {
              r.run();
              carrierInterruptedAfterNormalRun.set(Thread.currentThread().isInterrupted());
              normalDone.countDown();
            } catch (Throwable t) {
              callbackFailure.set(t);
              carrierInterruptedAfterThrowRun.set(Thread.currentThread().isInterrupted());
              throwDone.countDown();
            } finally {
              var _ = Thread.interrupted();
            }
          });
        };
    SequentialExecutor executor = new SequentialExecutor(inspectingDelegate);

    executor.execute(() -> {
      Thread.currentThread().interrupt();
      secondTurnAccepted.set(
          executor.tryExecuteCallbackTurn(
              () -> secondTurnSawInterrupt.set(Thread.currentThread().isInterrupted())));
    });
    assertThat(normalDone.await(5, SECONDS)).isTrue();
    assertThat(secondTurnAccepted.get()).isTrue();
    assertThat(secondTurnSawInterrupt.get()).isFalse();
    assertThat(carrierInterruptedAfterNormalRun.get()).isFalse();

    RuntimeException boom = new RuntimeException("interrupt-and-throw");
    assertThat(
            executor.tryExecuteCallbackTurn(() -> {
              Thread.currentThread().interrupt();
              throw boom;
            }))
        .isTrue();
    assertThat(throwDone.await(5, SECONDS)).isTrue();
    assertThat(callbackFailure.get()).isSameInstanceAs(boom);
    assertThat(carrierInterruptedAfterThrowRun.get()).isFalse();
    // Throwing CallbackTurn on an empty queue must not spuriously reschedule a worker.
    assertThat(delegateSubmissions.get()).isEqualTo(2);

    // 3. Interrupt inside deferredAttachmentClose is scrubbed before postHook and before returning
    // carrier; interrupt inside postHook is scrubbed before returning carrier.
    List<Runnable> termWorkers = new ArrayList<>();
    SequentialExecutor termExec = new SequentialExecutor(termWorkers::add);
    AtomicBoolean postHookSawInterrupt = new AtomicBoolean(true);
    termExec.execute(() ->
        termExec.terminateFromLastVirtualThread(
            () -> Thread.currentThread().interrupt(),
            () -> {
              postHookSawInterrupt.set(Thread.currentThread().isInterrupted());
              Thread.currentThread().interrupt();
            }));
    try {
      termWorkers.remove(0).run();
      assertThat(postHookSawInterrupt.get()).isFalse();
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  @Test
  public void setTreeClosingCheck_refusesCallbackTurnsImmediatelyAndRejectsDuplicateRegistration() {
    AtomicInteger delegateCalls = new AtomicInteger();
    AtomicBoolean closing = new AtomicBoolean(false);
    SequentialExecutor executor =
        new SequentialExecutor(r -> {
          delegateCalls.incrementAndGet();
          r.run();
        });
    assertNullParam("check", () -> executor.setTreeClosingCheck(null));
    executor.setTreeClosingCheck(closing::get);
    IllegalStateException duplicate =
        assertThrows(IllegalStateException.class, () -> executor.setTreeClosingCheck(closing::get));
    assertThat(duplicate).hasMessageThat().contains("treeClosingCheck already set");

    AtomicInteger ran = new AtomicInteger();
    assertThat(executor.tryExecuteCallbackTurn(ran::incrementAndGet)).isTrue();
    assertThat(ran.get()).isEqualTo(1);
    assertThat(delegateCalls.get()).isEqualTo(1);

    closing.set(true);
    assertNullParam("task", () -> executor.execute(null));
    assertThat(executor.tryExecuteCallbackTurn(ran::incrementAndGet)).isFalse();
    executor.execute(ran::incrementAndGet);
    assertThat(ran.get()).isEqualTo(1);
    assertThat(delegateCalls.get()).isEqualTo(1);
  }

  @Test
  public void termination_clearsTreeClosingCheckAndQueueAndRejectsReregistration()
      throws Exception {
    // 1. terminateFromLastVirtualThread clears both treeClosingCheck and queue immediately inside
    // its gate (before drainQueue() runs) while preserving write-once rejection.
    ExecutorService pool = newPool(1);
    SequentialExecutor exec = new SequentialExecutor(pool);
    exec.setTreeClosingCheck(() -> false);
    assertThat(exec.hasRetainedTreeClosingCheck()).isTrue();
    assertThat(exec.hasAllocatedQueue()).isFalse();
    CountDownLatch done = new CountDownLatch(1);
    AtomicBoolean queueAllocatedBeforeTerminate = new AtomicBoolean(false);
    AtomicBoolean queueAllocatedInsideTurnAfterTerminate = new AtomicBoolean(true);
    AtomicBoolean checkRetainedInsideTurnAfterTerminate = new AtomicBoolean(true);
    exec.execute(() -> {
      exec.execute(() -> {});
      queueAllocatedBeforeTerminate.set(exec.hasAllocatedQueue());
      exec.terminateFromLastVirtualThread(() -> {}, done::countDown);
      queueAllocatedInsideTurnAfterTerminate.set(exec.hasAllocatedQueue());
      checkRetainedInsideTurnAfterTerminate.set(exec.hasRetainedTreeClosingCheck());
    });
    assertThat(done.await(5, SECONDS)).isTrue();
    assertThat(queueAllocatedBeforeTerminate.get()).isTrue();
    assertThat(queueAllocatedInsideTurnAfterTerminate.get()).isFalse();
    assertThat(checkRetainedInsideTurnAfterTerminate.get()).isFalse();
    assertThat(exec.hasRetainedTreeClosingCheck()).isFalse();
    assertThat(exec.hasAllocatedQueue()).isFalse();
    assertThat(exec.hasQueuedEntries()).isFalse();
    assertThrows(IllegalStateException.class, () -> exec.setTreeClosingCheck(() -> true));

    // 2. terminateFromRollback clears an actually allocated queue and treeClosingCheck immediately
    // while preserving write-once rejection.
    List<Runnable> capturedWorkers = new ArrayList<>();
    SequentialExecutor rollbackExec = new SequentialExecutor(capturedWorkers::add);
    rollbackExec.setTreeClosingCheck(() -> false);
    assertThat(rollbackExec.hasRetainedTreeClosingCheck()).isTrue();
    AtomicBoolean discardedTaskRan = new AtomicBoolean(false);
    rollbackExec.execute(() -> discardedTaskRan.set(true));
    assertThat(rollbackExec.hasAllocatedQueue()).isTrue();
    assertThat(rollbackExec.hasQueuedEntries()).isTrue();
    rollbackExec.terminateFromRollback(() -> {});
    assertThat(rollbackExec.hasRetainedTreeClosingCheck()).isFalse();
    assertThat(rollbackExec.hasAllocatedQueue()).isFalse();
    assertThat(rollbackExec.hasQueuedEntries()).isFalse();
    assertThrows(IllegalStateException.class, () -> rollbackExec.setTreeClosingCheck(() -> true));
    for (Runnable worker : capturedWorkers) {
      worker.run();
    }
    assertThat(discardedTaskRan.get()).isFalse();

    // 3. Terminating an executor that never registered a treeClosingCheck still rejects later
    // setTreeClosingCheck() calls (kills `&& !terminated` mutation).
    SequentialExecutor neverRegisteredRollback = new SequentialExecutor(Runnable::run);
    neverRegisteredRollback.terminateFromRollback(() -> {});
    assertThrows(
        IllegalStateException.class, () -> neverRegisteredRollback.setTreeClosingCheck(() -> true));

    SequentialExecutor neverRegisteredLastVt = new SequentialExecutor(Runnable::run);
    neverRegisteredLastVt.terminateFromLastVirtualThread(() -> {}, () -> {});
    assertThrows(
        IllegalStateException.class, () -> neverRegisteredLastVt.setTreeClosingCheck(() -> true));
  }

  @Test
  public void runAfterCurrentVirtualThread_releasesPermitReschedulesPeerAndRunsHookExactlyOnce()
      throws Exception {
    AtomicInteger delegateSubmissions = new AtomicInteger();
    AtomicInteger hookRuns = new AtomicInteger();
    ExecutorService carriers = newPool(2);
    Executor countingDelegate =
        r -> {
          delegateSubmissions.incrementAndGet();
          carriers.execute(r);
        };
    SequentialExecutor executor = new SequentialExecutor(countingDelegate);
    CountDownLatch hookEntered = new CountDownLatch(1);
    CountDownLatch peerRan = new CountDownLatch(1);
    CountDownLatch hookDone = new CountDownLatch(1);
    CountDownLatch followUpDone = new CountDownLatch(1);
    AtomicBoolean peerSawHookActive = new AtomicBoolean(false);
    AtomicBoolean peerCompletedBeforeHookReturned = new AtomicBoolean(false);

    try {
      executor.execute(() -> {
        // Peer awaits hookEntered while hook awaits peerRan: only succeeds if the permit is
        // released and peer is rescheduled onto a second carrier BEFORE the hook runs.
        executor.execute(() -> {
          try {
            peerSawHookActive.set(hookEntered.await(5, SECONDS));
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          } finally {
            peerRan.countDown();
          }
        });
        executor.runAfterCurrentVirtualThread(() -> {
          hookRuns.incrementAndGet();
          hookEntered.countDown();
          try {
            peerCompletedBeforeHookReturned.set(peerRan.await(5, SECONDS));
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          } finally {
            hookDone.countDown();
          }
        });
      });

      assertThat(hookDone.await(5, SECONDS)).isTrue();
      assertThat(delegateSubmissions.get()).isEqualTo(2);
      assertThat(peerSawHookActive.get()).isTrue();
      assertThat(peerCompletedBeforeHookReturned.get()).isTrue();

      // Run a follow-up turn to prove postContinuationHook was cleared to null and does not
      // re-fire on subsequent turns.
      executor.execute(followUpDone::countDown);
      assertThat(followUpDone.await(5, SECONDS)).isTrue();
      assertThat(hookRuns.get()).isEqualTo(1);
    } finally {
      hookEntered.countDown();
      peerRan.countDown();
    }

    // Real mounted virtual thread: hook runs on the carrier platform thread, not the exiting VT.
    SequentialExecutor vtExec = new SequentialExecutor(newPool(1));
    ThreadFactory vtFactory = VirtualThreadSupport.taskThreadFactory(vtExec);
    CountDownLatch vtHookDone = new CountDownLatch(1);
    AtomicBoolean hookRanOnVirtualThread = new AtomicBoolean(true);
    AtomicReference<@Nullable Throwable> vtError = new AtomicReference<>();
    Thread vt =
        vtFactory.newThread(() ->
            runCapturing(
                vtError,
                () ->
                    vtExec.runAfterCurrentVirtualThread(() -> {
                      hookRanOnVirtualThread.set(Thread.currentThread().isVirtual());
                      vtHookDone.countDown();
                    })));
    vt.start();
    awaitLatch(vtHookDone, vtError);
    assertThat(vt.join(Duration.ofSeconds(5))).isTrue();
    rethrowIfPresent(vtError);
    assertThat(hookRanOnVirtualThread.get()).isFalse();
  }

  @Test
  public void runAfterCurrentVirtualThread_rescheduleRejectionStillRunsHookAndScrubsInterrupts() {
    AtomicInteger delegateCalls = new AtomicInteger();
    AtomicBoolean rescheduleSawInterrupt = new AtomicBoolean(true);
    AtomicBoolean hookSawInterrupt = new AtomicBoolean(true);
    AtomicInteger hookRuns = new AtomicInteger();
    AtomicBoolean peerRan = new AtomicBoolean(false);
    AtomicBoolean followUpRan = new AtomicBoolean(false);
    RejectedExecutionException rescheduleRejection =
        new RejectedExecutionException("reschedule-rejected");

    Executor delegate =
        r -> {
          int call = delegateCalls.incrementAndGet();
          if (call == 2) {
            rescheduleSawInterrupt.set(Thread.currentThread().isInterrupted());
            Thread.currentThread().interrupt();
            throw rescheduleRejection;
          }
          r.run();
        };

    SequentialExecutor executor = new SequentialExecutor(delegate);
    try {
      RejectedExecutionException thrown =
          assertThrows(
              RejectedExecutionException.class,
              () ->
                  executor.execute(() -> {
                    Thread.currentThread().interrupt();
                    executor.execute(() -> peerRan.set(true));
                    executor.runAfterCurrentVirtualThread(() -> {
                      hookSawInterrupt.set(Thread.currentThread().isInterrupted());
                      hookRuns.incrementAndGet();
                      Thread.currentThread().interrupt();
                    });
                  }));

      assertThat(thrown).isSameInstanceAs(rescheduleRejection);
      assertThat(thrown.getSuppressed()).isEmpty();
      assertThat(rescheduleSawInterrupt.get()).isFalse();
      assertThat(hookSawInterrupt.get()).isFalse();
      assertThat(hookRuns.get()).isEqualTo(1);
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
      assertThat(peerRan.get()).isFalse();

      // Idle state was reset, so a subsequent turn drains the still-queued peer as well.
      executor.execute(() -> followUpRan.set(true));
      assertThat(peerRan.get()).isTrue();
      assertThat(followUpRan.get()).isTrue();
      assertThat(hookRuns.get()).isEqualTo(1);
    } finally {
      var _ = Thread.interrupted();
    }
  }

  @Test
  public void
      postContinuationHook_duplicateRegistrationDuringMountedTurn_throwsIllegalStateException() {
    // Registering a second post-continuation hook during the same mounted turn fails fast without
    // clobbering the first hook, clearing queued peers, or prematurely terminating the executor.
    SequentialExecutor singleHookExec = new SequentialExecutor(Runnable::run);
    AtomicInteger firstHookRuns = new AtomicInteger();
    AtomicInteger duplicateCalls = new AtomicInteger();
    AtomicBoolean queuedPeerRan = new AtomicBoolean(false);
    AtomicBoolean afterSingleHookRan = new AtomicBoolean(false);
    assertThat(
            singleHookExec.tryExecuteCallbackTurn(() -> {
              singleHookExec.runAfterCurrentVirtualThread(firstHookRuns::incrementAndGet);
              singleHookExec.execute(() -> queuedPeerRan.set(true));
              IllegalStateException dupHookEx =
                  assertThrows(
                      IllegalStateException.class,
                      () ->
                          singleHookExec.runAfterCurrentVirtualThread(
                              duplicateCalls::incrementAndGet));
              assertThat(dupHookEx)
                  .hasMessageThat()
                  .contains("postContinuationHook already registered");
              IllegalStateException dupTermEx =
                  assertThrows(
                      IllegalStateException.class,
                      () ->
                          singleHookExec.terminateFromLastVirtualThread(
                              duplicateCalls::incrementAndGet, duplicateCalls::incrementAndGet));
              assertThat(dupTermEx)
                  .hasMessageThat()
                  .contains("postContinuationHook already registered");
            }))
        .isTrue();
    assertThat(firstHookRuns.get()).isEqualTo(1);
    assertThat(duplicateCalls.get()).isEqualTo(0);
    assertThat(queuedPeerRan.get()).isTrue();
    singleHookExec.execute(() -> afterSingleHookRan.set(true));
    assertThat(afterSingleHookRan.get()).isTrue();
  }

  @Test
  public void
      inFlightSubmitters_drainBarrierWaitsForConcurrentDelegateExecuteBeforeCloseAndPostHook()
          throws Exception {
    AtomicBoolean call1Exited = new AtomicBoolean(false);
    AtomicBoolean sawSubmitExitedInClose = new AtomicBoolean(false);
    AtomicBoolean closeSawInterrupt = new AtomicBoolean(true);
    AtomicBoolean sawSubmitExitedInPostHook = new AtomicBoolean(false);
    CountDownLatch call1EnteredDelegate = new CountDownLatch(1);
    CountDownLatch releaseCall1 = new CountDownLatch(1);
    CountDownLatch postHookDone = new CountDownLatch(1);
    CountDownLatch firstWorkerEntered = new CountDownLatch(1);
    CountDownLatch startTerminate = new CountDownLatch(1);
    AtomicReference<@Nullable Thread> carrierThread = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();

    ExecutorService carriers = newPool(2);
    Executor blockingFirstDelegate =
        r -> {
          carriers.execute(() -> runCapturing(workerError, r::run));
          call1EnteredDelegate.countDown();
          try {
            awaitInCallback(releaseCall1, workerError);
          } finally {
            call1Exited.set(true);
          }
        };
    SequentialExecutor exec = new SequentialExecutor(blockingFirstDelegate);
    Thread submitter =
        startDaemon(
            workerError,
            () ->
                exec.execute(() ->
                    runCapturing(
                        workerError,
                        () -> {
                          carrierThread.set(Thread.currentThread());
                          firstWorkerEntered.countDown();
                          assertThat(startTerminate.await(5, SECONDS)).isTrue();
                          exec.terminateFromLastVirtualThread(
                              () -> {
                                closeSawInterrupt.set(Thread.currentThread().isInterrupted());
                                sawSubmitExitedInClose.set(call1Exited.get());
                              },
                              () -> {
                                sawSubmitExitedInPostHook.set(call1Exited.get());
                                postHookDone.countDown();
                              });
                        })));

    try {
      awaitLatch(firstWorkerEntered, workerError);
      awaitLatch(call1EnteredDelegate, workerError);
      startTerminate.countDown();

      // Deterministically verify carrier parks on exec's drain barrier before releasing call1.
      Thread carrier = carrierThread.get();
      assertThat(carrier).isNotNull();
      awaitWaitingThread(carrier, exec, workerError);
      // Interrupt the carrier while parked in awaitDrainUninterruptibly so its finally restores
      // the interrupt bit; drainQueue must scrub it before invoking deferredClose.
      carrier.interrupt();
      long interruptStartNanos = System.nanoTime();
      boolean observedCleanRepark = false;
      while (carrier.isAlive() && (System.nanoTime() - interruptStartNanos) < SECONDS.toNanos(5)) {
        if (!carrier.isInterrupted()
            && carrier.getState() == Thread.State.WAITING
            && LockSupport.getBlocker(carrier) == exec) {
          observedCleanRepark = true;
          break;
        }
        LockSupport.parkNanos(100_000L);
      }
      if (!observedCleanRepark) {
        rethrowIfPresent(workerError);
      }
      assertThat(observedCleanRepark).isTrue();
      assertThat(call1Exited.get()).isFalse();
      assertThat(postHookDone.getCount()).isEqualTo(1);

      releaseCall1.countDown();
      awaitLatch(postHookDone, workerError);
      carriers.shutdown();
      assertThat(carriers.awaitTermination(5, SECONDS)).isTrue();
    } finally {
      startTerminate.countDown();
      releaseCall1.countDown();
      joinQuietly(submitter);
    }
    assertTerminated(submitter);
    rethrowIfPresent(workerError);
    assertThat(closeSawInterrupt.get()).isFalse();
    assertThat(sawSubmitExitedInClose.get()).isTrue();
    assertThat(sawSubmitExitedInPostHook.get()).isTrue();
  }

  @Test
  public void
      runAfterCurrentVirtualThread_duringMountedTurnWithConcurrentRollback_defersHookAfterClose()
          throws Exception {
    // A non-last virtual thread whose peer concurrently calls terminateFromRollback (setting
    // terminated = true while permitHeld == true) must still defer its post-continuation hook onto
    // the carrier, running deferredAttachmentClose first and postContinuationHook second (kills
    // adding a spurious !terminated check inside runAfterCurrentVirtualThread()).
    ExecutorService pool = newPool(1);
    SequentialExecutor executor = new SequentialExecutor(pool);
    List<String> events = Collections.synchronizedList(new ArrayList<>());
    CountDownLatch turnEntered = new CountDownLatch(1);
    CountDownLatch rollbackCompleted = new CountDownLatch(1);
    CountDownLatch hookDone = new CountDownLatch(1);
    AtomicBoolean hookRanOnSameCarrier = new AtomicBoolean(false);
    AtomicReference<@Nullable Thread> carrierRef = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();

    Thread rollbackCaller = null;
    try {
      executor.execute(() ->
          runCapturing(
              workerError,
              () -> {
                carrierRef.set(Thread.currentThread());
                events.add("turn-start");
                turnEntered.countDown();
                assertThat(rollbackCompleted.await(5, SECONDS)).isTrue();
                executor.runAfterCurrentVirtualThread(() -> {
                  hookRanOnSameCarrier.set(Thread.currentThread() == carrierRef.get());
                  events.add("postHook");
                  hookDone.countDown();
                });
                events.add("turn-end");
              }));

      awaitLatch(turnEntered, workerError);
      rollbackCaller =
          startDaemon(
              workerError,
              () -> {
                executor.terminateFromRollback(() -> events.add("deferred-close"));
                rollbackCompleted.countDown();
              });
      awaitLatch(hookDone, workerError);
      joinQuietly(rollbackCaller);
    } finally {
      rollbackCompleted.countDown();
      if (rollbackCaller != null) {
        joinQuietly(rollbackCaller);
      }
    }
    assertTerminated(rollbackCaller);
    rethrowIfPresent(workerError);
    assertThat(hookRanOnSameCarrier.get()).isTrue();
    assertThat(events)
        .containsExactly("turn-start", "turn-end", "deferred-close", "postHook")
        .inOrder();
    assertThat(executor.tryExecuteCallbackTurn(() -> {})).isFalse();
  }

  @Test
  public void inlineCallbackThrow_withAsyncReschedule_preservesMutualExclusion() throws Exception {
    AtomicInteger delegateCalls = new AtomicInteger();
    CountDownLatch allowAsyncWorker = new CountDownLatch(1);
    CountDownLatch asyncWorkerEntered = new CountDownLatch(1);
    CountDownLatch cb3Done = new CountDownLatch(1);
    AtomicBoolean overlapDetected = new AtomicBoolean(false);
    AtomicBoolean active = new AtomicBoolean(false);
    List<String> order = Collections.synchronizedList(new ArrayList<>());
    RuntimeException boom = new RuntimeException("inline-boom");

    ExecutorService asyncPool = newPool(2);
    AtomicReference<@Nullable Throwable> asyncWorkerError = new AtomicReference<>();
    Executor hybridDelegate =
        r -> {
          int call = delegateCalls.incrementAndGet();
          if (call == 1) {
            r.run();
          } else {
            asyncPool.execute(() ->
                runCapturing(
                    asyncWorkerError,
                    () -> {
                      asyncWorkerEntered.countDown();
                      assertThat(allowAsyncWorker.await(5, SECONDS)).isTrue();
                      r.run();
                    }));
          }
        };

    try {
      SequentialExecutor executor = new SequentialExecutor(hybridDelegate);
      RuntimeException thrown =
          assertThrows(
              RuntimeException.class,
              () ->
                  executor.tryExecuteCallbackTurn(() -> {
                    order.add("cb1");
                    assertThat(
                            executor.tryExecuteCallbackTurn(() -> {
                              if (active.getAndSet(true)) {
                                overlapDetected.set(true);
                              }
                              order.add("cb2");
                              active.set(false);
                            }))
                        .isTrue();
                    throw boom;
                  }));
      assertThat(thrown).isSameInstanceAs(boom);
      awaitLatch(asyncWorkerEntered, asyncWorkerError);

      assertThat(
              executor.tryExecuteCallbackTurn(() -> {
                if (active.getAndSet(true)) {
                  overlapDetected.set(true);
                }
                order.add("cb3");
                active.set(false);
                cb3Done.countDown();
              }))
          .isTrue();
      assertThat(delegateCalls.get()).isEqualTo(2);

      allowAsyncWorker.countDown();
      awaitLatch(cb3Done, asyncWorkerError);
      rethrowIfPresent(asyncWorkerError);
      assertThat(overlapDetected.get()).isFalse();
      assertThat(order).containsExactly("cb1", "cb2", "cb3").inOrder();
    } finally {
      allowAsyncWorker.countDown();
    }
  }

  @Test
  public void delegateThrowsBeforeAsyncWorkerEntersDrainQueue_preservesMutualExclusion()
      throws Exception {
    CountDownLatch worker1Queued = new CountDownLatch(1);
    CountDownLatch releaseStaleWorker1 = new CountDownLatch(1);
    CountDownLatch staleWorker1Returned = new CountDownLatch(1);
    CountDownLatch taskAEntered = new CountDownLatch(1);
    CountDownLatch releaseTaskA = new CountDownLatch(1);
    CountDownLatch taskBDone = new CountDownLatch(1);
    CountDownLatch followUpDone = new CountDownLatch(1);
    AtomicInteger delegateCalls = new AtomicInteger();
    AtomicInteger active = new AtomicInteger();
    AtomicBoolean overlapDetected = new AtomicBoolean(false);
    AtomicBoolean staleWorkerInterruptedAfterReturn = new AtomicBoolean(true);
    RuntimeException postDispatchBoom =
        new RuntimeException("post-dispatch throw before drainQueue entry");
    ExecutorService pool = newPool(2);

    AtomicReference<@Nullable Throwable> staleWorkerError = new AtomicReference<>();
    SequentialExecutor executor =
        new SequentialExecutor(r -> {
          if (delegateCalls.incrementAndGet() == 1) {
            pool.execute(() -> {
              worker1Queued.countDown();
              try {
                var _ = releaseStaleWorker1.await(5, SECONDS);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              try {
                runCapturing(
                    staleWorkerError,
                    () -> {
                      // Pre-interrupt stale worker #1 before drainQueue()'s `if (permitHeld)
                      // return;` path so moving Thread.interrupted() below that return is killed.
                      Thread.currentThread().interrupt();
                      try {
                        r.run();
                        staleWorkerInterruptedAfterReturn.set(
                            Thread.currentThread().isInterrupted());
                      } finally {
                        var _ = Thread.interrupted();
                      }
                    });
              } finally {
                staleWorker1Returned.countDown();
              }
            });
            try {
              assertThat(worker1Queued.await(5, SECONDS)).isTrue();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            throw postDispatchBoom;
          }
          pool.execute(() -> runCapturing(staleWorkerError, r::run));
        });

    try {
      RuntimeException thrown =
          assertThrows(RuntimeException.class, () -> executor.execute(() -> {}));
      assertThat(thrown).isSameInstanceAs(postDispatchBoom);

      // Enqueue taskA (dispatches worker #2) and taskB (queued behind taskA).
      executor.execute(() -> {
        if (active.incrementAndGet() != 1) {
          overlapDetected.set(true);
        }
        taskAEntered.countDown();
        try {
          var _ = releaseTaskA.await(5, SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        } finally {
          active.decrementAndGet();
        }
      });
      executor.execute(() -> {
        if (active.incrementAndGet() != 1) {
          overlapDetected.set(true);
        }
        taskBDone.countDown();
        active.decrementAndGet();
      });

      awaitLatch(taskAEntered, staleWorkerError);
      // Release stale worker #1 while worker #2 holds permitHeld == true running taskA: worker #1
      // must return immediately without stealing taskB or clearing permitHeld.
      releaseStaleWorker1.countDown();
      awaitLatch(staleWorker1Returned, staleWorkerError);
      assertThat(staleWorkerInterruptedAfterReturn.get()).isFalse();
      assertThat(taskBDone.getCount()).isEqualTo(1);
      assertThat(overlapDetected.get()).isFalse();

      releaseTaskA.countDown();
      awaitLatch(taskBDone, staleWorkerError);
      assertThat(overlapDetected.get()).isFalse();

      executor.execute(followUpDone::countDown);
      awaitLatch(followUpDone, staleWorkerError);
      rethrowIfPresent(staleWorkerError);
    } finally {
      releaseStaleWorker1.countDown();
      releaseTaskA.countDown();
    }
  }

  @Test
  public void initialDelegateRejection_rollsBackByIdentityAndResetsIdle() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    RejectedExecutionException busy = new RejectedExecutionException("busy");
    Executor rejectingFirst =
        r -> {
          if (calls.incrementAndGet() == 1) {
            throw busy;
          }
          r.run();
        };
    SequentialExecutor executor = new SequentialExecutor(rejectingFirst);
    AtomicBoolean firstRan = new AtomicBoolean(false);
    AtomicBoolean secondRan = new AtomicBoolean(false);

    RejectedExecutionException thrown =
        assertThrows(
            RejectedExecutionException.class,
            () -> executor.tryExecuteCallbackTurn(() -> firstRan.set(true)));
    assertThat(thrown).isSameInstanceAs(busy);
    assertThat(thrown.getSuppressed()).isEmpty();
    assertThat(calls.get()).isEqualTo(1);
    assertThat(firstRan.get()).isFalse();

    assertThat(executor.tryExecuteCallbackTurn(() -> secondRan.set(true))).isTrue();
    assertThat(firstRan.get()).isFalse();
    assertThat(secondRan.get()).isTrue();

    // Error thrown by delegate.execute(worker) also rolls back and resets idle state cleanly.
    AtomicInteger errorCalls = new AtomicInteger();
    AssertionError delegateError = new AssertionError("delegate-oom-like-error");
    SequentialExecutor errorExec =
        new SequentialExecutor(r -> {
          if (errorCalls.incrementAndGet() == 1) {
            throw delegateError;
          }
          r.run();
        });
    AtomicBoolean errorFirstRan = new AtomicBoolean(false);
    AtomicBoolean errorRecoveryRan = new AtomicBoolean(false);
    AssertionError thrownError =
        assertThrows(AssertionError.class, () -> errorExec.execute(() -> errorFirstRan.set(true)));
    assertThat(thrownError).isSameInstanceAs(delegateError);
    assertThat(errorCalls.get()).isEqualTo(1);
    assertThat(errorFirstRan.get()).isFalse();
    errorExec.execute(() -> errorRecoveryRan.set(true));
    assertThat(errorFirstRan.get()).isFalse();
    assertThat(errorRecoveryRan.get()).isTrue();

    // Identity rollback check: value-equal Runnables (r1, r2, r3) and a hostile Runnable whose
    // equals() throws must roll back the rejecting submission from the tail by reference identity
    // (==), leaving surviving r2 queued to drain once delegate recovers.
    CountDownLatch delegateEntered = new CountDownLatch(1);
    CountDownLatch peerEnqueued = new CountDownLatch(1);
    CountDownLatch r2Done = new CountDownLatch(1);
    CountDownLatch followUpDone = new CountDownLatch(1);
    AtomicBoolean r1Ran = new AtomicBoolean(false);
    AtomicBoolean r3Ran = new AtomicBoolean(false);
    AtomicBoolean hostileRan = new AtomicBoolean(false);
    AtomicInteger identityCalls = new AtomicInteger();
    ExecutorService pool = newPool(1);
    AtomicReference<@Nullable Throwable> t1Error = new AtomicReference<>();

    SequentialExecutor identityExec =
        new SequentialExecutor(r -> {
          int call = identityCalls.incrementAndGet();
          if (call == 1) {
            delegateEntered.countDown();
            awaitInCallback(peerEnqueued, t1Error);
            throw busy;
          }
          if (call == 2 || call == 3) {
            throw busy;
          }
          pool.execute(r);
        });

    final class EqualRunnable implements Runnable {
      private final Runnable body;

      EqualRunnable(Runnable body) {
        this.body = body;
      }

      @Override
      public void run() {
        body.run();
      }

      @Override
      public boolean equals(@Nullable Object other) {
        return other instanceof EqualRunnable;
      }

      @Override
      public int hashCode() {
        return 1;
      }
    }

    Runnable r1 = new EqualRunnable(() -> r1Ran.set(true));
    Runnable r2 = new EqualRunnable(r2Done::countDown);
    Runnable r3 = new EqualRunnable(() -> r3Ran.set(true));
    Runnable hostile =
        new Runnable() {
          @Override
          public void run() {
            hostileRan.set(true);
          }

          @Override
          public boolean equals(@Nullable Object other) {
            throw new AssertionError("rollback must compare by reference identity, not equals()");
          }

          @Override
          public int hashCode() {
            return 1;
          }
        };
    Thread t1 =
        startDaemon(
            t1Error,
            () -> {
              RejectedExecutionException err =
                  assertThrows(RejectedExecutionException.class, () -> identityExec.execute(r1));
              assertThat(err).isSameInstanceAs(busy);
              assertThat(err.getSuppressed()).isEmpty();
            });
    try {
      awaitLatch(delegateEntered, t1Error);
      identityExec.execute(r2);
      peerEnqueued.countDown();
    } finally {
      peerEnqueued.countDown();
      joinQuietly(t1);
    }
    assertTerminated(t1);
    rethrowIfPresent(t1Error);
    assertThat(identityCalls.get()).isEqualTo(1);
    assertThat(r2Done.getCount()).isEqualTo(1);

    // Call 2: value-equal r3 appended behind surviving r2 ([r2, r3]) must roll back tail r3,
    // killing pollFirst() / queue.remove() mutants that would remove head r2 instead.
    RejectedExecutionException r3Err =
        assertThrows(RejectedExecutionException.class, () -> identityExec.execute(r3));
    assertThat(r3Err).isSameInstanceAs(busy);
    assertThat(r3Err.getSuppressed()).isEmpty();

    // Call 3: hostile Runnable appended behind r2 ([r2, hostile]) must roll back by == without
    // invoking equals(), killing removeLastOccurrence() mutants.
    RejectedExecutionException hostileErr =
        assertThrows(RejectedExecutionException.class, () -> identityExec.execute(hostile));
    assertThat(hostileErr).isSameInstanceAs(busy);
    assertThat(hostileErr.getSuppressed()).isEmpty();

    // Call 4: reset idle state allows a follow-up submission to drain surviving r2 and then itself.
    identityExec.execute(followUpDone::countDown);
    assertThat(r2Done.await(5, SECONDS)).isTrue();
    assertThat(followUpDone.await(5, SECONDS)).isTrue();
    assertThat(r1Ran.get()).isFalse();
    assertThat(r3Ran.get()).isFalse();
    assertThat(hostileRan.get()).isFalse();
    assertThat(identityCalls.get()).isEqualTo(4);

    // Duplicate same-reference Runnable rollback removes only one copy, preserving the peer's copy.
    CountDownLatch dupEntered = new CountDownLatch(1);
    CountDownLatch dupPeerEnqueued = new CountDownLatch(1);
    CountDownLatch dupDone = new CountDownLatch(1);
    AtomicInteger sharedRuns = new AtomicInteger();
    AtomicInteger dupCalls = new AtomicInteger();
    AtomicReference<@Nullable Throwable> dupError = new AtomicReference<>();
    RejectedExecutionException dupReject = new RejectedExecutionException("dup-busy");
    ExecutorService dupPool = newPool(1);
    SequentialExecutor dupExec =
        new SequentialExecutor(r -> {
          if (dupCalls.incrementAndGet() == 1) {
            dupEntered.countDown();
            awaitInCallback(dupPeerEnqueued, dupError);
            throw dupReject;
          }
          dupPool.execute(r);
        });
    Runnable sharedTask = sharedRuns::incrementAndGet;
    Thread dupThread =
        startDaemon(
            dupError,
            () -> {
              RejectedExecutionException err =
                  assertThrows(RejectedExecutionException.class, () -> dupExec.execute(sharedTask));
              assertThat(err).isSameInstanceAs(dupReject);
            });
    try {
      awaitLatch(dupEntered, dupError);
      dupExec.execute(sharedTask);
      dupPeerEnqueued.countDown();
    } finally {
      dupPeerEnqueued.countDown();
      joinQuietly(dupThread);
    }
    assertTerminated(dupThread);
    rethrowIfPresent(dupError);
    assertThat(dupCalls.get()).isEqualTo(1);
    // Trailing FIFO sentinel triggers worker #2 and ensures every surviving copy runs first.
    dupExec.execute(dupDone::countDown);
    assertThat(dupDone.await(5, SECONDS)).isTrue();
    assertThat(sharedRuns.get()).isEqualTo(1);
    assertThat(dupCalls.get()).isEqualTo(2);

    // Closed-on-rejection queue clearing: if treeClosingCheck flips true before delegate rejects
    // while a peer is queued, submitToDelegate clears the entire queue and resets idle state.
    CountDownLatch closedEntered = new CountDownLatch(1);
    CountDownLatch closedReady = new CountDownLatch(1);
    AtomicBoolean closing = new AtomicBoolean(false);
    AtomicBoolean closedPeerRan = new AtomicBoolean(false);
    AtomicBoolean closedFollowUpRan = new AtomicBoolean(false);
    AtomicInteger closedCalls = new AtomicInteger();
    RejectedExecutionException closedReject = new RejectedExecutionException("closed-reject");
    AtomicReference<@Nullable Throwable> closedError = new AtomicReference<>();
    SequentialExecutor closedExec =
        new SequentialExecutor(r -> {
          if (closedCalls.incrementAndGet() == 1) {
            closedEntered.countDown();
            awaitInCallback(closedReady, closedError);
            throw closedReject;
          }
          r.run();
        });
    closedExec.setTreeClosingCheck(closing::get);
    Thread closedThread =
        startDaemon(
            closedError,
            () -> {
              RejectedExecutionException err =
                  assertThrows(
                      RejectedExecutionException.class,
                      () -> closedExec.tryExecuteCallbackTurn(() -> {}));
              assertThat(err).isSameInstanceAs(closedReject);
              assertThat(err.getSuppressed()).isEmpty();
            });
    try {
      awaitLatch(closedEntered, closedError);
      assertThat(closedExec.tryExecuteCallbackTurn(() -> closedPeerRan.set(true))).isTrue();
      closing.set(true);
      closedReady.countDown();
    } finally {
      closedReady.countDown();
      joinQuietly(closedThread);
    }
    assertTerminated(closedThread);
    rethrowIfPresent(closedError);
    assertThat(closedCalls.get()).isEqualTo(1);
    assertThat(closedExec.hasAllocatedQueue()).isFalse();
    // Flip closing back only in this unit test to observe that submitToDelegate cleared the queued
    // peer and reset pendingSubmissionId rather than leaving the peer behind.
    closing.set(false);
    closedExec.execute(() -> closedFollowUpRan.set(true));
    assertThat(closedPeerRan.get()).isFalse();
    assertThat(closedFollowUpRan.get()).isTrue();
    assertThat(closedCalls.get()).isEqualTo(2);

    // Empty-entry drainQueue() guard: if delegate captures worker and throws before worker.run(),
    // rollback clears the sole entry; running that stale worker returns immediately (calling
    // treeClosingCheck once at entry rather than falling through the loop after catching NPE).
    List<Runnable> staleWorkers = new ArrayList<>();
    RejectedExecutionException staleReject = new RejectedExecutionException("stale-reject");
    AtomicInteger staleCalls = new AtomicInteger();
    AtomicInteger staleCheckCalls = new AtomicInteger();
    SequentialExecutor staleExec =
        new SequentialExecutor(r -> {
          if (staleCalls.incrementAndGet() == 1) {
            staleWorkers.add(r);
            throw staleReject;
          }
          r.run();
        });
    staleExec.setTreeClosingCheck(() -> {
      staleCheckCalls.incrementAndGet();
      return false;
    });
    AtomicBoolean rolledBackTaskRan = new AtomicBoolean(false);
    RejectedExecutionException staleThrown =
        assertThrows(
            RejectedExecutionException.class,
            () -> staleExec.execute(() -> rolledBackTaskRan.set(true)));
    assertThat(staleThrown).isSameInstanceAs(staleReject);
    assertThat(staleThrown.getSuppressed()).isEmpty();
    assertThat(staleCalls.get()).isEqualTo(1);
    int checksBeforeStaleRun = staleCheckCalls.get();
    staleWorkers.remove(0).run();
    assertThat(staleCheckCalls.get() - checksBeforeStaleRun).isEqualTo(1);
    assertThat(rolledBackTaskRan.get()).isFalse();
    AtomicBoolean afterStaleRan = new AtomicBoolean(false);
    staleExec.execute(() -> afterStaleRan.set(true));
    assertThat(afterStaleRan.get()).isTrue();

    // Rejecting submitToDelegate still removes self from inFlightSubmitters and unparks any
    // parked off-worker drain waiter so rollback termination completes cleanly after delegate
    // exits.
    CountDownLatch rejectWaitEntered = new CountDownLatch(1);
    CountDownLatch releaseRejectSubmitter = new CountDownLatch(1);
    AtomicBoolean rejectSubmitExited = new AtomicBoolean(false);
    AtomicBoolean rejectWaitCloseRan = new AtomicBoolean(false);
    AtomicBoolean rejectWaitCloseSawSubmitExited = new AtomicBoolean(false);
    AtomicReference<@Nullable Throwable> rejectWaitError = new AtomicReference<>();
    RejectedExecutionException waiterReject = new RejectedExecutionException("waiter-reject");
    SequentialExecutor rejectWaitExec =
        new SequentialExecutor(r -> {
          rejectWaitEntered.countDown();
          try {
            awaitInCallback(releaseRejectSubmitter, rejectWaitError);
          } finally {
            rejectSubmitExited.set(true);
          }
          throw waiterReject;
        });
    Thread rejectingSubmitter =
        startDaemon(
            rejectWaitError,
            () -> {
              RejectedExecutionException err =
                  assertThrows(
                      RejectedExecutionException.class, () -> rejectWaitExec.execute(() -> {}));
              assertThat(err).isSameInstanceAs(waiterReject);
            });
    Thread parkedRollback = null;
    try {
      awaitLatch(rejectWaitEntered, rejectWaitError);
      parkedRollback =
          startDaemon(
              rejectWaitError,
              () ->
                  rejectWaitExec.terminateFromRollback(() -> {
                    rejectWaitCloseSawSubmitExited.set(rejectSubmitExited.get());
                    rejectWaitCloseRan.set(true);
                  }));
      awaitWaitingThread(parkedRollback, rejectWaitExec, rejectWaitError);
      assertThat(rejectWaitCloseRan.get()).isFalse();
      assertThat(rejectSubmitExited.get()).isFalse();
      releaseRejectSubmitter.countDown();
    } finally {
      releaseRejectSubmitter.countDown();
      joinQuietly(rejectingSubmitter);
      if (parkedRollback != null) {
        joinQuietly(parkedRollback);
      }
    }
    assertTerminated(rejectingSubmitter);
    assertTerminated(parkedRollback);
    rethrowIfPresent(rejectWaitError);
    assertThat(rejectWaitCloseRan.get()).isTrue();
    assertThat(rejectWaitCloseSawSubmitExited.get()).isTrue();
  }

  @Test
  public void
      deferredAttachmentClose_combinesFailuresScrubsInterruptAndRejectsDuplicateTermination()
          throws Exception {
    // 1. CallbackTurn throw + deferred close throw combine cleanly, scrub interrupt, and reject
    // duplicate termination both while deferred and after completion.
    RuntimeException callbackBoom = new RuntimeException("callback-boom");
    AssertionError closeBoom = new AssertionError("close-error");
    AtomicReference<@Nullable Throwable> carrierCaught = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> closeWaitError = new AtomicReference<>();
    AtomicBoolean carrierInterruptedOnExit = new AtomicBoolean(true);
    AtomicInteger duplicateRuns = new AtomicInteger();
    CountDownLatch closeEntered = new CountDownLatch(1);
    CountDownLatch allowCloseExit = new CountDownLatch(1);
    CountDownLatch carrierDone = new CountDownLatch(1);

    ExecutorService pool = newPool(1);
    Executor catchingDelegate =
        r ->
            pool.execute(() -> {
              try {
                r.run();
              } catch (Throwable t) {
                carrierCaught.set(t);
                carrierInterruptedOnExit.set(Thread.currentThread().isInterrupted());
              } finally {
                var _ = Thread.interrupted();
                carrierDone.countDown();
              }
            });
    SequentialExecutor executor = new SequentialExecutor(catchingDelegate);

    try {
      assertThat(
              executor.tryExecuteCallbackTurn(() -> {
                executor.terminateFromRollback(() -> {
                  closeEntered.countDown();
                  awaitInCallback(allowCloseExit, closeWaitError);
                  Thread.currentThread().interrupt();
                  throw closeBoom;
                });
                assertAlreadyTerminated(
                    () -> executor.terminateFromRollback(duplicateRuns::incrementAndGet));
                assertAlreadyTerminated(() ->
                    executor.terminateFromLastVirtualThread(
                        duplicateRuns::incrementAndGet, duplicateRuns::incrementAndGet));
                throw callbackBoom;
              }))
          .isTrue();

      awaitLatch(closeEntered, carrierCaught);
      // Duplicate termination while deferred close is actively running also fails fast.
      assertAlreadyTerminated(() -> executor.terminateFromRollback(duplicateRuns::incrementAndGet));
      allowCloseExit.countDown();

      assertThat(carrierDone.await(5, SECONDS)).isTrue();
      rethrowIfPresent(closeWaitError);
      assertThat(carrierCaught.get()).isSameInstanceAs(callbackBoom);
      assertThat(callbackBoom.getSuppressed()).asList().containsExactly(closeBoom);
      assertThat(carrierInterruptedOnExit.get()).isFalse();

      // Duplicate termination after permit release also fails fast without running hooks.
      assertAlreadyTerminated(() -> executor.terminateFromRollback(duplicateRuns::incrementAndGet));
      assertAlreadyTerminated(() ->
          executor.terminateFromLastVirtualThread(
              duplicateRuns::incrementAndGet, duplicateRuns::incrementAndGet));
      assertThat(duplicateRuns.get()).isEqualTo(0);
    } finally {
      allowCloseExit.countDown();
    }

    // 2. Same-instance failure thrown by both CallbackTurn and deferred close avoids
    // IllegalArgumentException self-suppression.
    List<Runnable> selfSupWorkers = new ArrayList<>();
    SequentialExecutor selfSupExec = new SequentialExecutor(selfSupWorkers::add);
    RuntimeException sameBoom = new RuntimeException("same-instance-boom");
    assertThat(
            selfSupExec.tryExecuteCallbackTurn(() -> {
              selfSupExec.terminateFromRollback(() -> {
                throw sameBoom;
              });
              throw sameBoom;
            }))
        .isTrue();
    Runnable selfSupWorker = selfSupWorkers.remove(0);
    RuntimeException thrownSame = assertThrows(RuntimeException.class, selfSupWorker::run);
    assertThat(thrownSame).isSameInstanceAs(sameBoom);
    assertThat(thrownSame.getSuppressed()).isEmpty();

    // 3. Duplicate termination after off-worker terminateFromLastVirtualThread.
    SequentialExecutor offWorkerExec = new SequentialExecutor(Runnable::run);
    offWorkerExec.terminateFromLastVirtualThread(() -> {}, () -> {});
    assertAlreadyTerminated(() ->
        offWorkerExec.terminateFromLastVirtualThread(
            duplicateRuns::incrementAndGet, duplicateRuns::incrementAndGet));
    assertAlreadyTerminated(
        () -> offWorkerExec.terminateFromRollback(duplicateRuns::incrementAndGet));
    assertThat(duplicateRuns.get()).isEqualTo(0);
  }

  @Test
  public void onWorkerTerminate_runsPostHookAfterCloseThrowAndIsolatesHostilePostHookError() {
    List<Runnable> workers = new ArrayList<>();
    SequentialExecutor exec = new SequentialExecutor(workers::add);
    RuntimeException closeBoom = new RuntimeException("on-worker-close-boom");
    List<String> order = new ArrayList<>();

    exec.execute(() ->
        exec.terminateFromLastVirtualThread(
            () -> {
              order.add("close");
              throw closeBoom;
            },
            () -> {
              order.add("postHook");
              Thread.currentThread().interrupt();
              // Hostile-logger isolation itself is deterministically verified in
              // ExceptionsTest.runIsolated_isolatesActionAndLoggerFailuresAndPreservesInterrupt;
              // here we also verify postHook runs strictly after close and scrubs carrier
              // interrupts even when throwing an Error.
              throw new AssertionError("hostile post-hook error") {
                @Override
                public String getMessage() {
                  throw new AssertionError("hostile post-hook throwable getMessage");
                }
              };
            }));

    Runnable worker = workers.remove(0);
    try {
      RuntimeException thrown = assertThrows(RuntimeException.class, worker::run);
      assertThat(thrown).isSameInstanceAs(closeBoom);
      assertThat(thrown.getSuppressed()).isEmpty();
      assertThat(order).containsExactly("close", "postHook").inOrder();
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  @Test
  public void treeClosingCheck_discardsQueuedTurnsAndPreventsRescheduleOnThrow() {
    AtomicBoolean treeClosing = new AtomicBoolean(false);
    AtomicInteger delegateSubmissions = new AtomicInteger();
    List<Runnable> deferredDelegateQueue = new ArrayList<>();
    Executor deferredDelegate =
        r -> {
          delegateSubmissions.incrementAndGet();
          deferredDelegateQueue.add(r);
        };

    // Case 1: treeClosingCheck flips true before worker entry -> queued turn is discarded and
    // queue reference is nulled.
    SequentialExecutor executor = new SequentialExecutor(deferredDelegate);
    executor.setTreeClosingCheck(treeClosing::get);
    AtomicBoolean entryTurnRan = new AtomicBoolean(false);
    assertThat(executor.tryExecuteCallbackTurn(() -> entryTurnRan.set(true))).isTrue();
    assertThat(delegateSubmissions.get()).isEqualTo(1);
    treeClosing.set(true);
    deferredDelegateQueue.remove(0).run();
    assertThat(entryTurnRan.get()).isFalse();
    assertThat(executor.hasAllocatedQueue()).isFalse();

    // Case 2a: treeClosingCheck flips true mid-turn on normal return -> queued second turn is
    // discarded without running and queue reference is nulled.
    treeClosing.set(false);
    SequentialExecutor normalMidExecutor = new SequentialExecutor(deferredDelegate);
    normalMidExecutor.setTreeClosingCheck(treeClosing::get);
    AtomicBoolean normalSecondTurnRan = new AtomicBoolean(false);
    assertThat(normalMidExecutor.tryExecuteCallbackTurn(() -> treeClosing.set(true))).isTrue();
    assertThat(normalMidExecutor.tryExecuteCallbackTurn(() -> normalSecondTurnRan.set(true)))
        .isTrue();
    int normalSubmissionsBeforeRun = delegateSubmissions.get();
    deferredDelegateQueue.remove(0).run();
    assertThat(normalSecondTurnRan.get()).isFalse();
    assertThat(normalMidExecutor.hasAllocatedQueue()).isFalse();
    assertThat(delegateSubmissions.get()).isEqualTo(normalSubmissionsBeforeRun);
    assertThat(deferredDelegateQueue).isEmpty();

    // Case 2b: treeClosingCheck flips true mid-turn on throw -> queued second turn is discarded,
    // queue reference is nulled, and throwing does not reschedule to delegate.
    treeClosing.set(false);
    SequentialExecutor midExecutor = new SequentialExecutor(deferredDelegate);
    midExecutor.setTreeClosingCheck(treeClosing::get);
    AtomicBoolean secondTurnRan = new AtomicBoolean(false);
    RuntimeException boom = new RuntimeException("turn-boom");
    assertThat(
            midExecutor.tryExecuteCallbackTurn(() -> {
              treeClosing.set(true);
              throw boom;
            }))
        .isTrue();
    assertThat(midExecutor.tryExecuteCallbackTurn(() -> secondTurnRan.set(true))).isTrue();
    int submissionsBeforeRun = delegateSubmissions.get();
    Runnable worker = deferredDelegateQueue.remove(0);
    RuntimeException thrown = assertThrows(RuntimeException.class, worker::run);
    assertThat(thrown).isSameInstanceAs(boom);
    assertThat(secondTurnRan.get()).isFalse();
    assertThat(midExecutor.hasAllocatedQueue()).isFalse();
    assertThat(delegateSubmissions.get()).isEqualTo(submissionsBeforeRun);
    assertThat(deferredDelegateQueue).isEmpty();
  }

  @Test
  public void
      treeClosingCheckActive_terminateFromLastVirtualThreadAndRollback_runCloseWithoutQueuedPeers() {
    // 1. On-worker terminateFromLastVirtualThread while treeClosingCheck is already true clears
    // queued peers eagerly inside the gate and runs close + postHook on the carrier.
    List<Runnable> workers = new ArrayList<>();
    AtomicBoolean closing = new AtomicBoolean(false);
    SequentialExecutor lastVtExec = new SequentialExecutor(workers::add);
    lastVtExec.setTreeClosingCheck(closing::get);
    List<String> order = new ArrayList<>();
    AtomicBoolean queuedPeerRan = new AtomicBoolean(false);
    AtomicBoolean lastVtHasAllocatedQueueAfterTerminate = new AtomicBoolean(true);
    lastVtExec.execute(() -> {
      closing.set(true);
      lastVtExec.terminateFromLastVirtualThread(
          () -> order.add("close"), () -> order.add("postHook"));
      // Observe queue = null directly before returning to drainQueue()'s teardown branch.
      lastVtHasAllocatedQueueAfterTerminate.set(lastVtExec.hasAllocatedQueue());
    });
    lastVtExec.execute(() -> queuedPeerRan.set(true));
    assertThat(workers).hasSize(1);
    workers.remove(0).run();
    assertThat(lastVtHasAllocatedQueueAfterTerminate.get()).isFalse();
    assertThat(order).containsExactly("close", "postHook").inOrder();
    assertThat(queuedPeerRan.get()).isFalse();
    assertThat(workers).isEmpty();
    assertThat(lastVtExec.tryExecuteCallbackTurn(() -> {})).isFalse();

    // 2. On-worker terminateFromRollback while treeClosingCheck is already true clears queued peers
    // eagerly inside the gate and runs close in carrier teardown.
    closing.set(false);
    SequentialExecutor onWorkerRollbackExec = new SequentialExecutor(workers::add);
    onWorkerRollbackExec.setTreeClosingCheck(closing::get);
    AtomicBoolean rollbackCloseRan = new AtomicBoolean(false);
    AtomicBoolean rollbackPeerRan = new AtomicBoolean(false);
    AtomicBoolean rollbackHasAllocatedQueueAfterTerminate = new AtomicBoolean(true);
    assertThat(
            onWorkerRollbackExec.tryExecuteCallbackTurn(() -> {
              closing.set(true);
              onWorkerRollbackExec.terminateFromRollback(() -> rollbackCloseRan.set(true));
              rollbackHasAllocatedQueueAfterTerminate.set(onWorkerRollbackExec.hasAllocatedQueue());
            }))
        .isTrue();
    assertThat(onWorkerRollbackExec.tryExecuteCallbackTurn(() -> rollbackPeerRan.set(true)))
        .isTrue();
    workers.remove(0).run();
    assertThat(rollbackHasAllocatedQueueAfterTerminate.get()).isFalse();
    assertThat(rollbackCloseRan.get()).isTrue();
    assertThat(rollbackPeerRan.get()).isFalse();
    assertThat(workers).isEmpty();
  }

  @Test
  public void
      terminateFromLastVirtualThread_contendedLockInAttachmentClose_runsOnCarrierWithoutStranding()
          throws Exception {
    ExecutorService carrierPool = newPool(1);
    ReentrantLock contendedLock = new ReentrantLock();
    CountDownLatch closeEntered = new CountDownLatch(1);
    CountDownLatch postHookRan = new CountDownLatch(1);
    AtomicBoolean closeRanOnVirtualThread = new AtomicBoolean(true);
    AtomicBoolean closeCompletedBeforePostHook = new AtomicBoolean(false);
    AtomicBoolean closeCompleted = new AtomicBoolean(false);
    AtomicReference<@Nullable Thread> carrierThread = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();

    SequentialExecutor executor = new SequentialExecutor(carrierPool);
    ThreadFactory vtFactory = VirtualThreadSupport.taskThreadFactory(executor);

    Thread vLast;
    contendedLock.lock();
    try {
      vLast =
          vtFactory.newThread(() ->
              runCapturing(
                  workerError,
                  () ->
                      executor.terminateFromLastVirtualThread(
                          () -> {
                            carrierThread.set(Thread.currentThread());
                            closeRanOnVirtualThread.set(Thread.currentThread().isVirtual());
                            closeEntered.countDown();
                            contendedLock.lock();
                            try {
                              closeCompleted.set(true);
                            } finally {
                              contendedLock.unlock();
                            }
                          },
                          () -> {
                            closeCompletedBeforePostHook.set(closeCompleted.get());
                            postHookRan.countDown();
                          })));
      vLast.start();
      awaitLatch(closeEntered, workerError);
      // Deterministically verify carrier is parked on contendedLock; postHook must not have run.
      Thread carrier = carrierThread.get();
      assertThat(carrier).isNotNull();
      awaitWaitingThread(carrier, workerError);
      assertThat(postHookRan.getCount()).isEqualTo(1);
    } finally {
      contendedLock.unlock();
    }

    awaitLatch(postHookRan, workerError);
    assertThat(vLast.join(Duration.ofSeconds(5))).isTrue();
    assertThat(vLast.isAlive()).isFalse();
    rethrowIfPresent(workerError);
    assertThat(closeRanOnVirtualThread.get()).isFalse();
    assertThat(closeCompleted.get()).isTrue();
    assertThat(closeCompletedBeforePostHook.get()).isTrue();
  }

  @Test
  public void terminateFromLastVirtualThread_underContendedSpinGate_keepsMountedVirtualThreadAlive()
      throws Exception {
    // Verifies the non-unmounting VarHandle spin-gate: while an external caller holds the gate
    // inside treeClosingCheck and flips closing = true, mounted V_last spins on the carrier rather
    // than unmounting onto a closed scheduler (which would strand V_last under a blocking lock).
    ExecutorService carrierPool = newPool(1);
    AtomicBoolean closing = new AtomicBoolean(false);
    AtomicBoolean gateHeld = new AtomicBoolean(false);
    CountDownLatch enteredTerminate = new CountDownLatch(1);
    AtomicBoolean sawVtUnmounted = new AtomicBoolean(false);
    AtomicBoolean terminateReturned = new AtomicBoolean(false);
    AtomicBoolean closeRan = new AtomicBoolean(false);
    AtomicBoolean terminateReturnedWhileGateHeld = new AtomicBoolean(false);
    AtomicBoolean closeRanWhileGateHeld = new AtomicBoolean(false);
    AtomicBoolean closeRanOnVirtualThread = new AtomicBoolean(true);
    CountDownLatch vtMounted = new CountDownLatch(1);
    CountDownLatch postHookDone = new CountDownLatch(1);
    AtomicReference<@Nullable Thread> externalHolderRef = new AtomicReference<>();
    AtomicReference<@Nullable Thread> vLastRef = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();

    SequentialExecutor executor = new SequentialExecutor(carrierPool);
    executor.setTreeClosingCheck(() -> {
      if (Thread.currentThread() == externalHolderRef.get()) {
        closing.set(true);
        gateHeld.set(true);
        try {
          if (!enteredTerminate.await(5, SECONDS)) {
            workerError.compareAndSet(
                null, new AssertionError("Timed out waiting for vLast to enter terminate"));
            return true;
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          workerError.compareAndSet(null, e);
          return true;
        }
        // Hold the gate briefly while V_last is contending on acquireGate(): under a blocking lock
        // V_last unmounts into WAITING and is stranded once closing == true.
        long holdStart = System.nanoTime();
        Thread vLast = vLastRef.get();
        while ((System.nanoTime() - holdStart) < MILLISECONDS.toNanos(25)) {
          if (vLast != null
              && (vLast.getState() == Thread.State.WAITING
                  || vLast.getState() == Thread.State.BLOCKED)) {
            sawVtUnmounted.set(true);
            break;
          }
          LockSupport.parkNanos(MILLISECONDS.toNanos(1));
        }
        terminateReturnedWhileGateHeld.set(terminateReturned.get());
        closeRanWhileGateHeld.set(closeRan.get());
        return true;
      }
      return closing.get();
    });

    ThreadFactory vtFactory = VirtualThreadSupport.taskThreadFactory(executor);
    Thread vLast =
        vtFactory.newThread(() ->
            runCapturing(
                workerError,
                () -> {
                  vtMounted.countDown();
                  long spinStart = System.nanoTime();
                  while (!gateHeld.get() && (System.nanoTime() - spinStart) < SECONDS.toNanos(5)) {
                    Thread.onSpinWait();
                  }
                  assertThat(gateHeld.get()).isTrue();
                  enteredTerminate.countDown();
                  executor.terminateFromLastVirtualThread(
                      () -> {
                        closeRanOnVirtualThread.set(Thread.currentThread().isVirtual());
                        closeRan.set(true);
                      },
                      postHookDone::countDown);
                  terminateReturned.set(true);
                }));
    vLastRef.set(vLast);
    vLast.start();
    Thread externalHolder = null;
    try {
      awaitLatch(vtMounted, workerError);
      externalHolder =
          startDaemon(
              workerError,
              () -> {
                externalHolderRef.set(Thread.currentThread());
                assertThat(executor.tryExecuteCallbackTurn(() -> {})).isFalse();
              });
      joinQuietly(externalHolder);
      awaitLatch(postHookDone, workerError);
      assertThat(vLast.join(Duration.ofSeconds(5))).isTrue();
    } finally {
      gateHeld.set(true);
      enteredTerminate.countDown();
      if (externalHolder != null) {
        joinQuietly(externalHolder);
      }
      joinQuietly(vLast);
    }
    rethrowIfPresent(workerError);
    assertTerminated(externalHolder);
    assertThat(vLast.isAlive()).isFalse();
    assertThat(sawVtUnmounted.get()).isFalse();
    assertThat(terminateReturnedWhileGateHeld.get()).isFalse();
    assertThat(closeRanWhileGateHeld.get()).isFalse();
    assertThat(closeRan.get()).isTrue();
    assertThat(closeRanOnVirtualThread.get()).isFalse();
  }

  @Test
  public void offWorkerInlineHooks_drainSubmittersPropagateCloseErrorAndHandleInterrupts()
      throws Exception {
    // 1. Platform thread preserves interrupt status; inline hook runs outside spin-gate (re-entrant
    // calls succeed); postHook failures are isolated; throwing attachmentClose still invokes
    // postHook and propagates closeBoom.
    SequentialExecutor platformExec = new SequentialExecutor(Runnable::run);
    AtomicBoolean hookRan = new AtomicBoolean(false);
    AtomicBoolean reentrantAccepted = new AtomicBoolean(false);
    AtomicBoolean reentrantTurnRan = new AtomicBoolean(false);
    Thread.currentThread().interrupt();
    try {
      platformExec.runAfterCurrentVirtualThread(() -> {
        hookRan.set(true);
        reentrantAccepted.set(
            platformExec.tryExecuteCallbackTurn(() -> reentrantTurnRan.set(true)));
        throw new IllegalStateException("isolated inline post-hook failure");
      });
      assertThat(hookRan.get()).isTrue();
      assertThat(reentrantAccepted.get()).isTrue();
      assertThat(reentrantTurnRan.get()).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    List<String> order = new ArrayList<>();
    RuntimeException closeBoom = new RuntimeException("inline-close-boom");
    Thread.currentThread().interrupt();
    try {
      RuntimeException thrown =
          assertThrows(
              RuntimeException.class,
              () ->
                  platformExec.terminateFromLastVirtualThread(
                      () -> {
                        order.add("close");
                        throw closeBoom;
                      },
                      () -> {
                        order.add("postHook");
                        throw new IllegalStateException("isolated inline terminate post-hook");
                      }));
      assertThat(thrown).isSameInstanceAs(closeBoom);
      assertThat(thrown.getSuppressed()).isEmpty();
      assertThat(order).containsExactly("close", "postHook").inOrder();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // 2. Off-worker virtual thread scrubs interrupt before attachmentClose and before postHook.
    AtomicBoolean closeSawVtInterrupt = new AtomicBoolean(true);
    AtomicBoolean postHookSawVtInterrupt = new AtomicBoolean(true);
    AtomicBoolean runAfterSawVtInterrupt = new AtomicBoolean(true);
    AtomicReference<@Nullable Throwable> vtError = new AtomicReference<>();
    Thread offWorkerVt =
        Thread.ofVirtual()
            .start(() ->
                runCapturing(
                    vtError,
                    () -> {
                      SequentialExecutor vtExec1 = new SequentialExecutor(Runnable::run);
                      Thread.currentThread().interrupt();
                      vtExec1.runAfterCurrentVirtualThread(
                          () -> runAfterSawVtInterrupt.set(Thread.currentThread().isInterrupted()));

                      SequentialExecutor vtExec2 = new SequentialExecutor(Runnable::run);
                      Thread.currentThread().interrupt();
                      vtExec2.terminateFromLastVirtualThread(
                          () -> {
                            closeSawVtInterrupt.set(Thread.currentThread().isInterrupted());
                            Thread.currentThread().interrupt();
                          },
                          () -> postHookSawVtInterrupt.set(Thread.currentThread().isInterrupted()));
                    }));
    assertThat(offWorkerVt.join(Duration.ofSeconds(5))).isTrue();
    rethrowIfPresent(vtError);
    assertThat(runAfterSawVtInterrupt.get()).isFalse();
    assertThat(closeSawVtInterrupt.get()).isFalse();
    assertThat(postHookSawVtInterrupt.get()).isFalse();

    // 3. Off-worker terminateFromLastVirtualThread drains an in-flight submitter, clears queued
    // tasks, and rejects post-termination submissions.
    CountDownLatch delegateEntered = new CountDownLatch(1);
    CountDownLatch releaseDelegate = new CountDownLatch(1);
    AtomicBoolean submitExited = new AtomicBoolean(false);
    AtomicBoolean closeSawSubmitExited = new AtomicBoolean(false);
    AtomicBoolean queuedTaskRan = new AtomicBoolean(false);
    AtomicInteger delegateCalls = new AtomicInteger();
    AtomicReference<@Nullable Runnable> capturedWorker = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> drainError = new AtomicReference<>();
    SequentialExecutor drainExec =
        new SequentialExecutor(r -> {
          delegateCalls.incrementAndGet();
          capturedWorker.set(r);
          delegateEntered.countDown();
          try {
            awaitInCallback(releaseDelegate, drainError);
          } finally {
            submitExited.set(true);
          }
        });
    Thread submitter =
        startDaemon(drainError, () -> drainExec.execute(() -> queuedTaskRan.set(true)));
    Thread offWorkerTerminator = null;
    try {
      awaitLatch(delegateEntered, drainError);
      offWorkerTerminator =
          startDaemon(
              drainError,
              () ->
                  drainExec.terminateFromLastVirtualThread(
                      () -> closeSawSubmitExited.set(submitExited.get()), () -> {}));
      awaitWaitingThread(offWorkerTerminator, drainExec, drainError);
      assertThat(submitExited.get()).isFalse();
      releaseDelegate.countDown();
    } finally {
      releaseDelegate.countDown();
      joinQuietly(submitter);
      if (offWorkerTerminator != null) {
        joinQuietly(offWorkerTerminator);
      }
    }
    assertTerminated(submitter);
    assertTerminated(offWorkerTerminator);
    rethrowIfPresent(drainError);
    assertThat(closeSawSubmitExited.get()).isTrue();
    assertThat(drainExec.hasAllocatedQueue()).isFalse();
    Runnable staleWorker = capturedWorker.get();
    assertThat(staleWorker).isNotNull();
    staleWorker.run();
    assertThat(queuedTaskRan.get()).isFalse();
    assertThat(drainExec.tryExecuteCallbackTurn(() -> {})).isFalse();
    assertThat(delegateCalls.get()).isEqualTo(1);
  }

  @Test
  public void unparkWaiter_isolatesForeignVirtualThreadSchedulerRejection() throws Exception {
    // When a drain waiter is a foreign custom-scheduled virtual thread whose scheduler rejects
    // LockSupport.unpark(waiter), submitToDelegate isolates the failure instead of leaking it to
    // the healthy target tree's submitter.
    ExecutorService foreignPool = newPool(1);
    AtomicBoolean rejectForeign = new AtomicBoolean(false);
    AtomicInteger foreignRuns = new AtomicInteger();
    AtomicInteger foreignRejectCount = new AtomicInteger();
    CountDownLatch foreignUnmounted = new CountDownLatch(1);
    AtomicReference<@Nullable Runnable> rejectedContinuation = new AtomicReference<>();
    RejectedExecutionException foreignBoom = new RejectedExecutionException("foreign-down");
    Executor foreignScheduler =
        r -> {
          if (rejectForeign.get()) {
            foreignRejectCount.incrementAndGet();
            rejectedContinuation.set(r);
            throw foreignBoom;
          }
          int runIndex = foreignRuns.incrementAndGet();
          foreignPool.execute(() -> {
            try {
              r.run();
            } finally {
              if (runIndex == 1) {
                foreignUnmounted.countDown();
              }
            }
          });
        };
    ThreadFactory foreignVtFactory = VirtualThreadSupport.taskThreadFactory(foreignScheduler);

    CountDownLatch delegateEntered = new CountDownLatch(1);
    CountDownLatch releaseDelegate = new CountDownLatch(1);
    CountDownLatch closeDone = new CountDownLatch(1);
    AtomicBoolean closeRan = new AtomicBoolean(false);
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();

    SequentialExecutor targetExec =
        new SequentialExecutor(r -> {
          delegateEntered.countDown();
          awaitInCallback(releaseDelegate, workerError);
        });

    Thread submitter = startDaemon(workerError, () -> targetExec.execute(() -> {}));
    Thread foreignVt =
        foreignVtFactory.newThread(() ->
            runCapturing(
                workerError,
                () ->
                    targetExec.terminateFromRollback(() -> {
                      closeRan.set(true);
                      closeDone.countDown();
                    })));
    try {
      awaitLatch(delegateEntered, workerError);
      foreignVt.start();
      // Wait for the initial continuation to finish unmounting (past VirtualThread.afterYield())
      // so submitter's unpark always triggers foreignScheduler.execute() on the submitter thread.
      awaitLatch(foreignUnmounted, workerError);
      awaitWaitingThread(foreignVt, workerError);

      rejectForeign.set(true);
      releaseDelegate.countDown();
      joinQuietly(submitter);
      assertTerminated(submitter);
      rethrowIfPresent(workerError);
      assertThat(foreignRejectCount.get()).isEqualTo(1);

      // Resume the captured foreign continuation so foreignVt completes cleanly before teardown.
      rejectForeign.set(false);
      Runnable continuation = rejectedContinuation.getAndSet(null);
      assertThat(continuation).isNotNull();
      foreignPool.execute(continuation);
      awaitLatch(closeDone, workerError);
      assertThat(foreignVt.join(Duration.ofSeconds(5))).isTrue();
    } finally {
      releaseDelegate.countDown();
      rejectForeign.set(false);
      joinQuietly(submitter);
      Runnable continuation = rejectedContinuation.getAndSet(null);
      if (continuation != null && foreignVt.isAlive()) {
        foreignPool.execute(continuation);
      } else if (foreignVt.isAlive()) {
        LockSupport.unpark(foreignVt);
      }
      joinQuietly(foreignVt);
    }
    assertTerminated(foreignVt);
    rethrowIfPresent(workerError);
    assertThat(closeRan.get()).isTrue();
  }

  @Test
  public void inFlightSubmitters_tracksOutOfOrderSubmittersAndReentrantInlineReschedule()
      throws Exception {
    // 1. Two concurrent submitters exiting out of order: submitter S1 stays inside delegate while
    // carrier C1 reschedules (entering and exiting delegate) on the same 1-thread carrier pool,
    // then runs turn2 and terminates. C1's deferred close must still wait for S1 (kills clear()
    // and pollFirst() mutants on inFlightSubmitters, since pollFirst() would remove S1 and leave
    // C1 itself in inFlightSubmitters).
    ExecutorService carriers = newPool(1);
    AtomicInteger calls = new AtomicInteger();
    CountDownLatch call1Entered = new CountDownLatch(1);
    CountDownLatch releaseCall1 = new CountDownLatch(1);
    CountDownLatch call2Returned = new CountDownLatch(1);
    CountDownLatch turn2Entered = new CountDownLatch(1);
    CountDownLatch postHookDone = new CountDownLatch(1);
    AtomicBoolean call1Exited = new AtomicBoolean(false);
    AtomicBoolean closeRan = new AtomicBoolean(false);
    AtomicBoolean closeSawCall1Exited = new AtomicBoolean(false);
    AtomicReference<@Nullable Thread> carrierThread = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();

    SequentialExecutor outOfOrderExec =
        new SequentialExecutor(r -> {
          int call = calls.incrementAndGet();
          carriers.execute(() -> runCapturing(workerError, r::run));
          if (call == 1) {
            call1Entered.countDown();
            try {
              awaitInCallback(releaseCall1, workerError);
            } finally {
              call1Exited.set(true);
            }
          } else if (call == 2) {
            call2Returned.countDown();
          }
        });

    Thread submitter1 =
        startDaemon(
            workerError,
            () ->
                outOfOrderExec.execute(() -> {
                  // Enqueue turn2 and register a post-continuation hook so carrier1 reschedules
                  // (call #2) while submitter1 is still blocked inside call #1.
                  outOfOrderExec.execute(() -> {
                    carrierThread.set(Thread.currentThread());
                    turn2Entered.countDown();
                    outOfOrderExec.terminateFromLastVirtualThread(
                        () -> {
                          closeSawCall1Exited.set(call1Exited.get());
                          closeRan.set(true);
                        },
                        postHookDone::countDown);
                  });
                  outOfOrderExec.runAfterCurrentVirtualThread(() -> {});
                }));
    try {
      awaitLatch(call1Entered, workerError);
      awaitLatch(call2Returned, workerError);
      awaitLatch(turn2Entered, workerError);
      Thread carrier = carrierThread.get();
      assertThat(carrier).isNotNull();
      awaitWaitingThread(carrier, outOfOrderExec, workerError);
      assertThat(closeRan.get()).isFalse();
      assertThat(call1Exited.get()).isFalse();
      assertThat(postHookDone.getCount()).isEqualTo(1);

      releaseCall1.countDown();
      awaitLatch(postHookDone, workerError);
      carriers.shutdown();
      assertThat(carriers.awaitTermination(5, SECONDS)).isTrue();
    } finally {
      releaseCall1.countDown();
      joinQuietly(submitter1);
    }
    assertTerminated(submitter1);
    rethrowIfPresent(workerError);
    assertThat(closeRan.get()).isTrue();
    assertThat(closeSawCall1Exited.get()).isTrue();

    // 2. Inline re-entrant reschedule (same thread twice in inFlightSubmitters): inner reschedule
    // exiting must remove only its own occurrence so external rollback still waits for the outer
    // delegate.execute() call (kills removeIf() mutants on inFlightSubmitters).
    AtomicInteger inlineCalls = new AtomicInteger();
    CountDownLatch afterInnerReturn = new CountDownLatch(1);
    CountDownLatch releaseOuterSubmit = new CountDownLatch(1);
    AtomicBoolean outerExited = new AtomicBoolean(false);
    AtomicBoolean inlineCloseRan = new AtomicBoolean(false);
    AtomicBoolean inlineCloseSawOuterExited = new AtomicBoolean(false);
    AtomicReference<@Nullable Throwable> inlineError = new AtomicReference<>();

    SequentialExecutor inlineExec =
        new SequentialExecutor(r -> {
          int call = inlineCalls.incrementAndGet();
          if (call == 1) {
            r.run();
            // Inner call #2 has already returned and permitHeld is now false, while outer call #1
            // is still in-flight on this same thread.
            afterInnerReturn.countDown();
            try {
              awaitInCallback(releaseOuterSubmit, inlineError);
            } finally {
              outerExited.set(true);
            }
          }
          // Call #2 simply returns without running worker #2.
        });

    Thread outerSubmitter =
        startDaemon(
            inlineError,
            () ->
                inlineExec.execute(() -> {
                  inlineExec.execute(() -> {});
                  inlineExec.runAfterCurrentVirtualThread(() -> {});
                }));
    Thread rollbackThread = null;
    try {
      awaitLatch(afterInnerReturn, inlineError);
      rollbackThread =
          startDaemon(
              inlineError,
              () ->
                  inlineExec.terminateFromRollback(() -> {
                    inlineCloseSawOuterExited.set(outerExited.get());
                    inlineCloseRan.set(true);
                  }));
      awaitWaitingThread(rollbackThread, inlineExec, inlineError);
      assertThat(inlineCloseRan.get()).isFalse();
      assertThat(outerExited.get()).isFalse();

      releaseOuterSubmit.countDown();
    } finally {
      releaseOuterSubmit.countDown();
      joinQuietly(outerSubmitter);
      if (rollbackThread != null) {
        joinQuietly(rollbackThread);
      }
    }
    assertTerminated(outerSubmitter);
    assertTerminated(rollbackThread);
    rethrowIfPresent(inlineError);
    assertThat(inlineCloseRan.get()).isTrue();
    assertThat(inlineCloseSawOuterExited.get()).isTrue();

    // 3. Self at index 0 with another submitter at index 1 ([T, S2]): T finishes its inline turn,
    // releases permitHeld, and inside runAfterCurrentVirtualThread (while T is still in
    // inFlightSubmitters[0]) S2 enters delegate (inFlightSubmitters[1]). T calling
    // terminateFromRollback must scan past itself at index 0 and wait for S2.
    AtomicInteger idxCalls = new AtomicInteger();
    CountDownLatch s2EnteredDelegate = new CountDownLatch(1);
    CountDownLatch tEnteringRollback = new CountDownLatch(1);
    CountDownLatch releaseS2 = new CountDownLatch(1);
    AtomicBoolean s2Exited = new AtomicBoolean(false);
    AtomicBoolean idxCloseRan = new AtomicBoolean(false);
    AtomicBoolean idxCloseSawS2Exited = new AtomicBoolean(false);
    AtomicReference<@Nullable Thread> s2Ref = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> idxError = new AtomicReference<>();

    SequentialExecutor idxExec =
        new SequentialExecutor(r -> {
          int call = idxCalls.incrementAndGet();
          if (call == 1) {
            r.run();
          } else if (call == 2) {
            s2EnteredDelegate.countDown();
            try {
              awaitInCallback(releaseS2, idxError);
            } finally {
              s2Exited.set(true);
            }
          }
        });

    Thread tThread =
        startDaemon(
            idxError,
            () ->
                idxExec.execute(() ->
                    idxExec.runAfterCurrentVirtualThread(() ->
                        runCapturing(
                            idxError,
                            () -> {
                              Thread s2 = startDaemon(idxError, () -> idxExec.execute(() -> {}));
                              s2Ref.set(s2);
                              awaitLatch(s2EnteredDelegate, idxError);
                              tEnteringRollback.countDown();
                              idxExec.terminateFromRollback(() -> {
                                idxCloseSawS2Exited.set(s2Exited.get());
                                idxCloseRan.set(true);
                              });
                            }))));
    try {
      awaitLatch(tEnteringRollback, idxError);
      awaitWaitingThread(tThread, idxExec, idxError);
      assertThat(idxCloseRan.get()).isFalse();
      assertThat(s2Exited.get()).isFalse();
      releaseS2.countDown();
    } finally {
      releaseS2.countDown();
      joinQuietly(tThread);
      Thread s2 = s2Ref.get();
      if (s2 != null) {
        joinQuietly(s2);
      }
    }
    assertTerminated(tThread);
    rethrowIfPresent(idxError);
    Thread s2 = s2Ref.get();
    assertThat(s2).isNotNull();
    assertTerminated(s2);
    assertThat(idxCloseRan.get()).isTrue();
    assertThat(idxCloseSawS2Exited.get()).isTrue();
  }

  @Test
  public void awaitDrainUninterruptibly_preservesInterruptAcrossMultipleParkIterations()
      throws Exception {
    // Two concurrent in-flight submitters (S1 and rescheduling carrier C1) with permitHeld ==
    // false: foreign custom-scheduled virtual thread E parks (unmount #1), gets interrupted
    // (iteration 2 clears interrupt into local flag and re-parks -> unmount #2), then C1 finishes
    // and unparks E while S1 is still blocked (iteration 3 observes Thread.interrupted() == false
    // and re-parks -> unmount #3, killing interrupted = Thread.interrupted() without sleeps).
    ExecutorService carriers = newPool(1);
    ExecutorService waiterPool = newPool(1);
    AtomicInteger waiterRuns = new AtomicInteger();
    CountDownLatch park1Done = new CountDownLatch(1);
    CountDownLatch park2Done = new CountDownLatch(1);
    CountDownLatch park3Done = new CountDownLatch(1);
    Executor waiterScheduler =
        r ->
            waiterPool.execute(() -> {
              int run = waiterRuns.incrementAndGet();
              r.run();
              switch (run) {
                case 1 -> park1Done.countDown();
                case 2 -> park2Done.countDown();
                case 3 -> park3Done.countDown();
                default -> {}
              }
            });
    ThreadFactory waiterVtFactory = VirtualThreadSupport.taskThreadFactory(waiterScheduler);

    AtomicInteger calls = new AtomicInteger();
    CountDownLatch call1Entered = new CountDownLatch(1);
    CountDownLatch call2Entered = new CountDownLatch(1);
    CountDownLatch releaseCall1 = new CountDownLatch(1);
    CountDownLatch releaseCall2 = new CountDownLatch(1);
    CountDownLatch postHookRan = new CountDownLatch(1);
    AtomicBoolean closeRan = new AtomicBoolean(false);
    AtomicBoolean interruptPreserved = new AtomicBoolean(false);
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();

    SequentialExecutor exec =
        new SequentialExecutor(r -> {
          int call = calls.incrementAndGet();
          if (call == 1) {
            carriers.execute(() -> runCapturing(workerError, r::run));
            call1Entered.countDown();
            awaitInCallback(releaseCall1, workerError);
          } else if (call == 2) {
            call2Entered.countDown();
            awaitInCallback(releaseCall2, workerError);
          }
        });

    Thread submitter1 =
        startDaemon(
            workerError,
            () ->
                exec.execute(() -> {
                  exec.execute(() -> {});
                  exec.runAfterCurrentVirtualThread(postHookRan::countDown);
                }));
    Thread externalWaiter = null;
    try {
      awaitLatch(call1Entered, workerError);
      awaitLatch(call2Entered, workerError);

      externalWaiter =
          waiterVtFactory.newThread(() ->
              runCapturing(
                  workerError,
                  () -> {
                    try {
                      exec.terminateFromRollback(() -> closeRan.set(true));
                      interruptPreserved.set(Thread.currentThread().isInterrupted());
                    } finally {
                      var _ = Thread.interrupted();
                    }
                  }));
      externalWaiter.start();

      // Unmount #1: externalWaiter registered drainWaiter and parked in iteration 1.
      awaitLatch(park1Done, workerError);
      // Interrupt while parked: iteration 2 clears the bit into its local interrupted flag and
      // re-parks (unmount #2).
      externalWaiter.interrupt();
      awaitLatch(park2Done, workerError);
      assertThat(externalWaiter.isInterrupted()).isFalse();

      // Finish call #2 while call #1 is still blocked: unparks externalWaiter for iteration 3 with
      // Thread.interrupted() == false, which re-parks (unmount #3) deterministically before S1
      // exits.
      releaseCall2.countDown();
      awaitLatch(postHookRan, workerError);
      awaitLatch(park3Done, workerError);
      assertThat(closeRan.get()).isFalse();

      releaseCall1.countDown();
    } finally {
      releaseCall2.countDown();
      releaseCall1.countDown();
      joinQuietly(submitter1);
      if (externalWaiter != null) {
        joinQuietly(externalWaiter);
      }
    }
    rethrowIfPresent(workerError);
    assertTerminated(submitter1);
    assertTerminated(externalWaiter);
    assertThat(closeRan.get()).isTrue();
    assertThat(interruptPreserved.get()).isTrue();
  }

  @Test
  public void terminateMethods_rejectNullArgumentsWithoutMutatingGate() {
    SequentialExecutor executor = new SequentialExecutor(Runnable::run);
    Runnable failIfRun =
        () -> {
          throw new AssertionError("callback must not run on null-argument rejection");
        };
    assertNullParam(
        "attachmentClose", () -> executor.terminateFromLastVirtualThread(null, failIfRun));
    assertNullParam("postHook", () -> executor.terminateFromLastVirtualThread(failIfRun, null));
    assertNullParam("hook", () -> executor.runAfterCurrentVirtualThread(null));
    assertNullParam("attachmentClose", () -> executor.terminateFromRollback(null));
    // Gate must remain open because null validation ran before setting terminated = true.
    AtomicBoolean ran = new AtomicBoolean(false);
    assertThat(executor.tryExecuteCallbackTurn(() -> ran.set(true))).isTrue();
    assertThat(ran.get()).isTrue();

    // Null validation also precedes checkState(!terminated) after termination.
    executor.terminateFromRollback(() -> {});
    assertNullParam(
        "attachmentClose", () -> executor.terminateFromLastVirtualThread(null, failIfRun));
    assertNullParam("postHook", () -> executor.terminateFromLastVirtualThread(failIfRun, null));
    assertNullParam("attachmentClose", () -> executor.terminateFromRollback(null));
  }

  private static void assertNullParam(String paramName, ThrowingRunnable action) {
    NullPointerException npe = assertThrows(NullPointerException.class, action);
    assertThat(npe).hasMessageThat().isEqualTo(paramName);
  }

  private static void assertAlreadyTerminated(ThrowingRunnable action) {
    IllegalStateException ex = assertThrows(IllegalStateException.class, action);
    assertThat(ex).hasMessageThat().contains("SequentialExecutor already terminated");
  }

  private static void awaitInCallback(
      CountDownLatch latch, AtomicReference<@Nullable Throwable> errorRef) {
    try {
      if (!latch.await(5, SECONDS)) {
        AssertionError timeout = new AssertionError("Timed out awaiting latch in callback");
        errorRef.compareAndSet(null, timeout);
        throw timeout;
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      errorRef.compareAndSet(null, e);
    }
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

  private static void joinQuietly(Thread thread) {
    Uninterruptibles.joinUninterruptibly(thread, Duration.ofSeconds(5));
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

  private static void awaitLatch(
      CountDownLatch latch, AtomicReference<@Nullable Throwable> errorRef)
      throws InterruptedException {
    if (!latch.await(5, SECONDS)) {
      rethrowIfPresent(errorRef);
      assertThat(latch.getCount()).isEqualTo(0);
    }
  }

  private static void awaitWaitingThread(
      Thread thread, AtomicReference<@Nullable Throwable> errorRef) {
    awaitWaitingThread(thread, /* expectedBlocker= */ null, errorRef);
  }

  private static void awaitWaitingThread(
      Thread thread,
      @Nullable Object expectedBlocker,
      AtomicReference<@Nullable Throwable> errorRef) {
    long startNanos = System.nanoTime();
    long timeoutNanos = SECONDS.toNanos(5);
    while (thread.isAlive() && (System.nanoTime() - startNanos) < timeoutNanos) {
      if (thread.getState() == Thread.State.WAITING
          && (expectedBlocker == null || LockSupport.getBlocker(thread) == expectedBlocker)) {
        return;
      }
      LockSupport.parkNanos(100_000L);
    }
    if (thread.getState() != Thread.State.WAITING
        || (expectedBlocker != null && LockSupport.getBlocker(thread) != expectedBlocker)) {
      rethrowIfPresent(errorRef);
    }
    assertThat(thread.getState()).isEqualTo(Thread.State.WAITING);
    if (expectedBlocker != null) {
      assertThat(LockSupport.getBlocker(thread)).isSameInstanceAs(expectedBlocker);
    }
  }
}
