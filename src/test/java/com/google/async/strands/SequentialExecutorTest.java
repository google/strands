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

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.Future;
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
  public void tearDown() throws Exception {
    for (ExecutorService pool : trackedPools) {
      pool.shutdownNow();
    }
    for (ExecutorService pool : trackedPools) {
      assertThat(pool.awaitTermination(5, SECONDS)).isTrue();
    }
    trackedPools.clear();
    assertThat(Thread.interrupted()).isFalse();
  }

  @Test
  public void execute_runsTasksInFifoOrder() throws Exception {
    SequentialExecutor executor = new SequentialExecutor(ForkJoinPool.commonPool());
    List<Integer> executed = new CopyOnWriteArrayList<>();
    int numTasks = 100;
    CountDownLatch latch = new CountDownLatch(numTasks);

    for (int i = 0; i < numTasks; i++) {
      int val = i;
      executor.execute(() -> {
        executed.add(val);
        latch.countDown();
      });
    }

    assertThat(latch.await(5, SECONDS)).isTrue();
    for (int i = 0; i < numTasks; i++) {
      assertThat(executed.get(i)).isEqualTo(i);
    }
  }

  @Test
  public void execute_enforcesMutualExclusionUnderHighConcurrency() throws Exception {
    SequentialExecutor executor = new SequentialExecutor(newPool(8));
    int numTasks = 1000;
    CountDownLatch latch = new CountDownLatch(numTasks);
    int[] counter = new int[1];
    AtomicBoolean overlapDetected = new AtomicBoolean(false);
    AtomicBoolean isExecuting = new AtomicBoolean(false);

    for (int i = 0; i < numTasks; i++) {
      executor.execute(() -> {
        if (isExecuting.getAndSet(true)) {
          overlapDetected.set(true);
        }
        for (int j = 0; j < 1000; j++) {
          counter[0]++;
        }
        isExecuting.set(false);
        latch.countDown();
      });
    }

    assertThat(latch.await(5, SECONDS)).isTrue();
    assertThat(overlapDetected.get()).isFalse();
    assertThat(counter[0]).isEqualTo(numTasks * 1000);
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
    AtomicBoolean thirdRan = new AtomicBoolean(false);

    // Hostile runnable and Throwable whose toString() throws Error must be isolated by
    // logTaskException without escaping worker.run(), triggering reschedule, or aborting peers.
    Runnable hostileTask =
        new Runnable() {
          @Override
          public void run() {
            completed.incrementAndGet();
            Thread.currentThread().interrupt();
            throw new AssertionError("hostile task boom") {
              @Override
              public String toString() {
                throw new AssertionError("hostile throwable toString");
              }
            };
          }

          @Override
          public String toString() {
            throw new AssertionError("hostile runnable toString");
          }
        };
    executor.execute(hostileTask);
    executor.execute(() -> {
      completed.incrementAndGet();
      throw new RuntimeException("Simulated task failure");
    });
    executor.execute(() -> {
      thirdRan.set(true);
      completed.incrementAndGet();
    });

    assertThat(delegateSubmissions.get()).isEqualTo(1);
    assertThat(workers).hasSize(1);
    workers.remove(0).run();
    assertThat(delegateSubmissions.get()).isEqualTo(1);
    assertThat(completed.get()).isEqualTo(3);
    assertThat(thirdRan.get()).isTrue();
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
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
    ExecutorService pool = newPool(1);
    Executor counting =
        r -> {
          delegateSubmissions.incrementAndGet();
          pool.execute(r);
        };
    SequentialExecutor executor = new SequentialExecutor(counting);
    List<String> order = Collections.synchronizedList(new ArrayList<>());
    CountDownLatch done = new CountDownLatch(1);
    AtomicBoolean queuedTurnAccepted = new AtomicBoolean(false);
    AtomicBoolean discardedTurnRan = new AtomicBoolean(false);

    assertNullParam("turn", () -> executor.tryExecuteCallbackTurn(null));
    assertThat(executor.tryExecuteCallbackTurn(() -> order.add("cb-1"))).isTrue();
    assertThat(executor.tryExecuteCallbackTurn(() -> order.add("cb-2"))).isTrue();

    executor.execute(() -> {
      order.add("vt-1");
      // Queue an unstarted callback turn, then terminate as V_last -> queued turn must be
      // discarded without running.
      queuedTurnAccepted.set(executor.tryExecuteCallbackTurn(() -> discardedTurnRan.set(true)));
      executor.terminateFromLastVirtualThread(
          () -> order.add("close"),
          () -> {
            order.add("postHook");
            done.countDown();
          });
    });

    assertThat(done.await(5, SECONDS)).isTrue();
    assertThat(queuedTurnAccepted.get()).isTrue();
    assertThat(discardedTurnRan.get()).isFalse();
    assertThat(order).containsExactly("cb-1", "cb-2", "vt-1", "close", "postHook").inOrder();

    int submitsBefore = delegateSubmissions.get();
    assertNullParam("turn", () -> executor.tryExecuteCallbackTurn(null));
    assertThat(executor.tryExecuteCallbackTurn(() -> discardedTurnRan.set(true))).isFalse();
    executor.execute(() -> discardedTurnRan.set(true));
    assertThat(delegateSubmissions.get()).isEqualTo(submitsBefore);
    assertThat(discardedTurnRan.get()).isFalse();
  }

  @Test
  public void terminateFromRollback_insideCallbackTurn_defersCloseToFinallyAndDiscardsQueuedTurns()
      throws Exception {
    SequentialExecutor executor = new SequentialExecutor(newPool(1));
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
      assertThat(sawWorkerExitedDuringClose.get()).isTrue();
      assertThat(closeThread.get()).isSameInstanceAs(workerThread.get());
      assertThat(queuedTurnRan.get()).isFalse();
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
    for (int round = 0; round < 50; round++) {
      AtomicInteger activePermitHolders = new AtomicInteger();
      AtomicBoolean overlapDetected = new AtomicBoolean(false);
      AtomicBoolean closeStarted = new AtomicBoolean(false);
      AtomicBoolean turnAfterClose = new AtomicBoolean(false);
      AtomicInteger closeRuns = new AtomicInteger();
      AtomicInteger postHookRuns = new AtomicInteger();
      AtomicBoolean postHookFinished = new AtomicBoolean(false);
      AtomicBoolean submitAfterPostHook = new AtomicBoolean(false);
      AtomicReference<@Nullable Throwable> vtError = new AtomicReference<>();

      Executor checkingDelegate =
          r -> {
            if (postHookFinished.get()) {
              submitAfterPostHook.set(true);
            }
            carriers.execute(() -> {
              try {
                r.run();
              } catch (IllegalStateException expectedCallbackThrow) {
                if (!"synthetic-cb-throw".equals(expectedCallbackThrow.getMessage())) {
                  vtError.compareAndSet(null, expectedCallbackThrow);
                }
              } catch (Throwable t) {
                vtError.compareAndSet(null, t);
              }
            });
          };

      SequentialExecutor executor = new SequentialExecutor(checkingDelegate);
      ThreadFactory vtFactory = VirtualThreadSupport.taskThreadFactory(executor);
      CountDownLatch startRace = new CountDownLatch(1);
      CountDownLatch postHookDone = new CountDownLatch(1);
      AtomicInteger remainingVts = new AtomicInteger(4);
      List<Future<?>> externalTasks = new ArrayList<>(4);
      List<Thread> vts = new ArrayList<>(4);
      boolean registerPeerPostHook = (round % 2 == 0);

      for (int t = 0; t < 4; t++) {
        int callerIdx = t;
        externalTasks.add(
            externalCallers.submit(() -> {
              try {
                assertThat(startRace.await(5, SECONDS)).isTrue();
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
              }
              for (int k = 0; k < 60; k++) {
                boolean shouldThrow = (callerIdx == 0 && (k % 15 == 0));
                boolean accepted =
                    executor.tryExecuteCallbackTurn(() -> {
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
                  return;
                }
                if ((k & 7) == 7) {
                  Thread.onSpinWait();
                }
              }
            }));
      }

      for (int v = 0; v < 4; v++) {
        int vtIdx = v;
        Thread vt =
            vtFactory.newThread(() -> {
              try {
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
                        postHookFinished.set(true);
                        postHookDone.countDown();
                      });
                } else if (vtIdx == 1 && registerPeerPostHook) {
                  executor.runAfterCurrentVirtualThread(() -> {});
                }
              } catch (Throwable t) {
                vtError.compareAndSet(null, t);
              }
            });
        vts.add(vt);
        vt.start();
      }

      assertThat(postHookDone.await(5, SECONDS)).isTrue();
      for (Thread vt : vts) {
        assertThat(vt.join(Duration.ofSeconds(5))).isTrue();
      }
      for (Future<?> f : externalTasks) {
        var _ = f.get(5, SECONDS);
      }
      rethrowIfPresent(vtError);
      assertThat(overlapDetected.get()).isFalse();
      assertThat(turnAfterClose.get()).isFalse();
      assertThat(closeRuns.get()).isEqualTo(1);
      assertThat(postHookRuns.get()).isEqualTo(1);
      assertThat(submitAfterPostHook.get()).isFalse();
      assertThat(executor.tryExecuteCallbackTurn(() -> {})).isFalse();
    }
  }

  @Test
  public void terminateFromRollback_preservesInterruptWhileWaitingForInFlightSubmission()
      throws Exception {
    CountDownLatch delegateEntered = new CountDownLatch(1);
    CountDownLatch releaseDelegate = new CountDownLatch(1);
    AtomicBoolean closeRan = new AtomicBoolean(false);
    AtomicBoolean interruptPreserved = new AtomicBoolean(false);
    CountDownLatch rollbackStarted = new CountDownLatch(1);
    CountDownLatch rollbackDone = new CountDownLatch(1);
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();

    SequentialExecutor executor =
        new SequentialExecutor(r -> {
          delegateEntered.countDown();
          try {
            assertThat(releaseDelegate.await(5, SECONDS)).isTrue();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            workerError.compareAndSet(null, e);
          }
        });

    Thread submitter = startDaemon(workerError, () -> executor.execute(() -> {}));
    Thread external = null;
    try {
      assertThat(delegateEntered.await(5, SECONDS)).isTrue();
      external =
          startDaemon(
              workerError,
              () -> {
                rollbackStarted.countDown();
                Thread.currentThread().interrupt();
                try {
                  executor.terminateFromRollback(() -> closeRan.set(true));
                  interruptPreserved.set(Thread.currentThread().isInterrupted());
                } finally {
                  var _ = Thread.interrupted();
                  rollbackDone.countDown();
                }
              });

      assertThat(rollbackStarted.await(5, SECONDS)).isTrue();
      awaitWaitingThread(external);
      assertThat(rollbackDone.getCount()).isEqualTo(1);
      releaseDelegate.countDown();
      assertThat(rollbackDone.await(5, SECONDS)).isTrue();
      joinQuietly(submitter);
      joinQuietly(external);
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
    assertThat(interruptPreserved.get()).isTrue();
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
    Executor inspectingDelegate =
        r ->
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

    // 4. Interrupt inside runAfterCurrentVirtualThread post-hook is scrubbed before carrier return.
    List<Runnable> hookWorkers = new ArrayList<>();
    SequentialExecutor hookExec = new SequentialExecutor(hookWorkers::add);
    hookExec.execute(
        () -> hookExec.runAfterCurrentVirtualThread(() -> Thread.currentThread().interrupt()));
    try {
      hookWorkers.remove(0).run();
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
    assertThat(executor.tryExecuteCallbackTurn(ran::incrementAndGet)).isFalse();
    assertThat(ran.get()).isEqualTo(1);
    assertThat(delegateCalls.get()).isEqualTo(1);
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

    // Registering a second post-continuation hook during the same mounted turn fails fast without
    // clobbering the first hook or prematurely terminating the executor.
    SequentialExecutor singleHookExec = new SequentialExecutor(Runnable::run);
    AtomicInteger firstHookRuns = new AtomicInteger();
    AtomicInteger duplicateCalls = new AtomicInteger();
    AtomicBoolean afterSingleHookRan = new AtomicBoolean(false);
    assertThat(
            singleHookExec.tryExecuteCallbackTurn(() -> {
              singleHookExec.runAfterCurrentVirtualThread(firstHookRuns::incrementAndGet);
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
          carriers.execute(r);
          call1EnteredDelegate.countDown();
          try {
            assertThat(releaseCall1.await(5, SECONDS)).isTrue();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            workerError.compareAndSet(null, e);
          } finally {
            call1Exited.set(true);
          }
        };
    SequentialExecutor exec = new SequentialExecutor(blockingFirstDelegate);
    Thread submitter =
        startDaemon(
            workerError,
            () ->
                exec.execute(() -> {
                  carrierThread.set(Thread.currentThread());
                  firstWorkerEntered.countDown();
                  try {
                    assertThat(startTerminate.await(5, SECONDS)).isTrue();
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    workerError.compareAndSet(null, e);
                  }
                  exec.terminateFromLastVirtualThread(
                      () -> {
                        closeSawInterrupt.set(Thread.currentThread().isInterrupted());
                        sawSubmitExitedInClose.set(call1Exited.get());
                      },
                      () -> {
                        sawSubmitExitedInPostHook.set(call1Exited.get());
                        postHookDone.countDown();
                      });
                }));

    try {
      assertThat(firstWorkerEntered.await(5, SECONDS)).isTrue();
      assertThat(call1EnteredDelegate.await(5, SECONDS)).isTrue();
      startTerminate.countDown();

      // Deterministically verify carrier parks in awaitDrainUninterruptibly before releasing call1.
      Thread carrier = carrierThread.get();
      assertThat(carrier).isNotNull();
      awaitWaitingThread(carrier);
      // Interrupt the carrier while parked in awaitDrainUninterruptibly so its finally restores
      // the interrupt bit; drainQueue must scrub it before invoking deferredClose.
      carrier.interrupt();
      long interruptStartNanos = System.nanoTime();
      while ((carrier.isInterrupted() || carrier.getState() != Thread.State.WAITING)
          && (System.nanoTime() - interruptStartNanos) < SECONDS.toNanos(5)) {
        LockSupport.parkNanos(100_000L);
      }
      assertThat(carrier.isInterrupted()).isFalse();
      assertThat(carrier.getState()).isEqualTo(Thread.State.WAITING);
      assertThat(call1Exited.get()).isFalse();
      assertThat(postHookDone.getCount()).isEqualTo(1);

      releaseCall1.countDown();
      assertThat(postHookDone.await(5, SECONDS)).isTrue();
      joinQuietly(submitter);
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
  public void asyncCallbackThrow_propagatesToDelegateWhileQueuedTurnStillRuns() throws Exception {
    RuntimeException boom = new RuntimeException("async-cb-boom");
    AtomicReference<@Nullable Throwable> delegateCaught = new AtomicReference<>();
    CountDownLatch secondTurnRan = new CountDownLatch(1);
    CountDownLatch exceptionObserved = new CountDownLatch(1);
    AtomicBoolean secondTurnAccepted = new AtomicBoolean(false);
    ExecutorService pool = newPool(1);
    Executor catchingDelegate =
        r ->
            pool.execute(() -> {
              try {
                r.run();
              } catch (Throwable t) {
                delegateCaught.set(t);
                exceptionObserved.countDown();
              }
            });
    SequentialExecutor executor = new SequentialExecutor(catchingDelegate);
    assertThat(
            executor.tryExecuteCallbackTurn(() -> {
              secondTurnAccepted.set(executor.tryExecuteCallbackTurn(secondTurnRan::countDown));
              throw boom;
            }))
        .isTrue();

    assertThat(exceptionObserved.await(5, SECONDS)).isTrue();
    assertThat(secondTurnRan.await(5, SECONDS)).isTrue();
    assertThat(secondTurnAccepted.get()).isTrue();
    assertThat(delegateCaught.get()).isSameInstanceAs(boom);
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
    Executor hybridDelegate =
        r -> {
          int call = delegateCalls.incrementAndGet();
          if (call == 1) {
            r.run();
          } else {
            asyncPool.execute(() -> {
              asyncWorkerEntered.countDown();
              try {
                var _ = allowAsyncWorker.await(5, SECONDS);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              r.run();
            });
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
      assertThat(asyncWorkerEntered.await(5, SECONDS)).isTrue();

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
      assertThat(cb3Done.await(5, SECONDS)).isTrue();
      assertThat(overlapDetected.get()).isFalse();
      assertThat(order).containsExactly("cb1", "cb2", "cb3").inOrder();
    } finally {
      allowAsyncWorker.countDown();
    }
  }

  @Test
  public void delegateThrowsAfterDispatchingAsyncWorker_preservesPendingSubmissionClaim()
      throws Exception {
    AtomicInteger delegateCalls = new AtomicInteger();
    CountDownLatch workerEnteredTurn = new CountDownLatch(1);
    CountDownLatch releaseFirstTurn = new CountDownLatch(1);
    CountDownLatch secondTurnDone = new CountDownLatch(1);
    AtomicBoolean overlapDetected = new AtomicBoolean(false);
    AtomicBoolean active = new AtomicBoolean(false);
    RuntimeException postDispatchError = new RuntimeException("post-dispatch boom");
    ExecutorService pool = newPool(2);

    Executor postDispatchThrowingDelegate =
        r -> {
          delegateCalls.incrementAndGet();
          pool.execute(r);
          try {
            assertThat(workerEnteredTurn.await(5, SECONDS)).isTrue();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          throw postDispatchError;
        };

    SequentialExecutor executor = new SequentialExecutor(postDispatchThrowingDelegate);
    AtomicBoolean secondTurnAccepted = new AtomicBoolean(false);
    try {
      RuntimeException thrown =
          assertThrows(
              RuntimeException.class,
              () ->
                  executor.tryExecuteCallbackTurn(() -> {
                    active.set(true);
                    // Enqueue cb2 BEFORE postDispatchThrowingDelegate throws so queue is non-empty
                    // when submitToDelegate's finally inspects pendingSubmissionId == 0.
                    secondTurnAccepted.set(
                        executor.tryExecuteCallbackTurn(() -> {
                          if (active.get()) {
                            overlapDetected.set(true);
                          }
                          secondTurnDone.countDown();
                        }));
                    workerEnteredTurn.countDown();
                    try {
                      var _ = releaseFirstTurn.await(5, SECONDS);
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                    } finally {
                      active.set(false);
                    }
                  }));
      assertThat(thrown).isSameInstanceAs(postDispatchError);
      assertThat(secondTurnAccepted.get()).isTrue();

      // Because drainQueue() cleared pendingSubmissionId = 0 before running the turn, the throwing
      // submitToDelegate must NOT retry or spawn a second concurrent worker for queued cb2.
      assertThat(delegateCalls.get()).isEqualTo(1);

      releaseFirstTurn.countDown();
      assertThat(secondTurnDone.await(5, SECONDS)).isTrue();
      assertThat(overlapDetected.get()).isFalse();
    } finally {
      releaseFirstTurn.countDown();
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
    RuntimeException postDispatchBoom =
        new RuntimeException("post-dispatch throw before drainQueue entry");
    ExecutorService pool = newPool(2);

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
                r.run();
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
          pool.execute(r);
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

      assertThat(taskAEntered.await(5, SECONDS)).isTrue();
      // Release stale worker #1 while worker #2 holds permitHeld == true running taskA: worker #1
      // must return immediately without stealing taskB or clearing permitHeld.
      releaseStaleWorker1.countDown();
      assertThat(staleWorker1Returned.await(5, SECONDS)).isTrue();
      assertThat(taskBDone.getCount()).isEqualTo(1);
      assertThat(overlapDetected.get()).isFalse();

      releaseTaskA.countDown();
      assertThat(taskBDone.await(5, SECONDS)).isTrue();
      assertThat(overlapDetected.get()).isFalse();

      executor.execute(followUpDone::countDown);
      assertThat(followUpDone.await(5, SECONDS)).isTrue();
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

    // Identity rollback check: two distinct value-equal Runnables (r1.equals(r2) == true) must
    // roll back r1 by reference identity, leaving r2 queued and executed on retry.
    CountDownLatch delegateEntered = new CountDownLatch(1);
    CountDownLatch peerEnqueued = new CountDownLatch(1);
    CountDownLatch r2Done = new CountDownLatch(1);
    AtomicBoolean r1Ran = new AtomicBoolean(false);
    AtomicInteger identityCalls = new AtomicInteger();
    ExecutorService pool = newPool(1);
    AtomicReference<@Nullable Throwable> t1Error = new AtomicReference<>();

    SequentialExecutor identityExec =
        new SequentialExecutor(r -> {
          if (identityCalls.incrementAndGet() == 1) {
            delegateEntered.countDown();
            try {
              assertThat(peerEnqueued.await(5, SECONDS)).isTrue();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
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
    Thread t1 =
        startDaemon(
            t1Error,
            () -> {
              RejectedExecutionException err =
                  assertThrows(RejectedExecutionException.class, () -> identityExec.execute(r1));
              assertThat(err).isSameInstanceAs(busy);
            });
    try {
      assertThat(delegateEntered.await(5, SECONDS)).isTrue();
      identityExec.execute(r2);
      peerEnqueued.countDown();
      joinQuietly(t1);
    } finally {
      peerEnqueued.countDown();
      joinQuietly(t1);
    }
    assertTerminated(t1);
    rethrowIfPresent(t1Error);
    assertThat(r2Done.await(5, SECONDS)).isTrue();
    assertThat(r1Ran.get()).isFalse();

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
            try {
              assertThat(dupPeerEnqueued.await(5, SECONDS)).isTrue();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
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
      assertThat(dupEntered.await(5, SECONDS)).isTrue();
      dupExec.execute(sharedTask);
      // Trailing FIFO sentinel ensures every queued copy of sharedTask completes before asserting.
      dupExec.execute(dupDone::countDown);
      dupPeerEnqueued.countDown();
      joinQuietly(dupThread);
    } finally {
      dupPeerEnqueued.countDown();
      joinQuietly(dupThread);
    }
    assertTerminated(dupThread);
    rethrowIfPresent(dupError);
    assertThat(dupDone.await(5, SECONDS)).isTrue();
    assertThat(sharedRuns.get()).isEqualTo(1);

    // Empty-entry drainQueue() guard: if delegate captures worker and throws before worker.run(),
    // rollback clears the sole entry; running that stale worker returns cleanly leaving gate idle.
    List<Runnable> staleWorkers = new ArrayList<>();
    RejectedExecutionException staleReject = new RejectedExecutionException("stale-reject");
    AtomicInteger staleCalls = new AtomicInteger();
    SequentialExecutor staleExec =
        new SequentialExecutor(r -> {
          if (staleCalls.incrementAndGet() == 1) {
            staleWorkers.add(r);
            throw staleReject;
          }
          r.run();
        });
    AtomicBoolean rolledBackTaskRan = new AtomicBoolean(false);
    RejectedExecutionException staleThrown =
        assertThrows(
            RejectedExecutionException.class,
            () -> staleExec.execute(() -> rolledBackTaskRan.set(true)));
    assertThat(staleThrown).isSameInstanceAs(staleReject);
    assertThat(staleThrown.getSuppressed()).isEmpty();
    assertThat(staleCalls.get()).isEqualTo(1);
    staleWorkers.remove(0).run();
    assertThat(rolledBackTaskRan.get()).isFalse();
    AtomicBoolean afterStaleRan = new AtomicBoolean(false);
    staleExec.execute(() -> afterStaleRan.set(true));
    assertThat(afterStaleRan.get()).isTrue();
  }

  @Test
  public void deferredAttachmentCloses_combineFailuresScrubInterruptsAndDrainLateHandoffs()
      throws Exception {
    RuntimeException callbackBoom = new RuntimeException("callback-boom");
    RuntimeException close1Boom = new RuntimeException("close-1-boom");
    AssertionError close2Boom = new AssertionError("close-2-error");
    AtomicReference<@Nullable Throwable> carrierCaught = new AtomicReference<>();
    List<String> order = Collections.synchronizedList(new ArrayList<>());
    AtomicBoolean close2SawInterrupt = new AtomicBoolean(true);
    AtomicBoolean close3SawInterrupt = new AtomicBoolean(true);
    AtomicBoolean carrierInterruptedOnExit = new AtomicBoolean(true);
    CountDownLatch close1Entered = new CountDownLatch(1);
    CountDownLatch allowClose1Exit = new CountDownLatch(1);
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
                  order.add("close-1");
                  close1Entered.countDown();
                  try {
                    var _ = allowClose1Exit.await(5, SECONDS);
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                  }
                  Thread.currentThread().interrupt();
                  throw close1Boom;
                });
                executor.terminateFromRollback(() -> {
                  close2SawInterrupt.set(Thread.currentThread().isInterrupted());
                  order.add("close-2");
                  Thread.currentThread().interrupt();
                  throw close2Boom;
                });
                throw callbackBoom;
              }))
          .isTrue();

      assertThat(close1Entered.await(5, SECONDS)).isTrue();
      // Hand off a 3rd rollback while close-1 is already draining inside finally (kills single-pass
      // non-looping deferredClose drain mutants).
      executor.terminateFromRollback(() -> {
        close3SawInterrupt.set(Thread.currentThread().isInterrupted());
        order.add("close-3");
      });
      allowClose1Exit.countDown();

      assertThat(carrierDone.await(5, SECONDS)).isTrue();
      assertThat(carrierCaught.get()).isSameInstanceAs(callbackBoom);
      assertThat(callbackBoom.getSuppressed())
          .asList()
          .containsExactly(close1Boom, close2Boom)
          .inOrder();
      assertThat(order).containsExactly("close-1", "close-2", "close-3").inOrder();
      assertThat(close2SawInterrupt.get()).isFalse();
      assertThat(close3SawInterrupt.get()).isFalse();
      assertThat(carrierInterruptedOnExit.get()).isFalse();

      // Permit is now released, so a subsequent rollback runs inline immediately.
      AtomicBoolean inlineRan = new AtomicBoolean(false);
      executor.terminateFromRollback(() -> inlineRan.set(true));
      assertThat(inlineRan.get()).isTrue();
    } finally {
      allowClose1Exit.countDown();
    }
  }

  @Test
  public void onWorkerTerminate_runsPostHookAfterCloseThrowAndIsolatesHostilePostHookError() {
    List<Runnable> workers = new ArrayList<>();
    SequentialExecutor exec = new SequentialExecutor(workers::add);
    RuntimeException closeBoom = new RuntimeException("on-worker-close-boom");
    AtomicBoolean postHookRan = new AtomicBoolean(false);

    exec.execute(() ->
        exec.terminateFromLastVirtualThread(
            () -> {
              throw closeBoom;
            },
            () -> {
              postHookRan.set(true);
              Thread.currentThread().interrupt();
              throw new AssertionError("hostile post-hook error") {
                @Override
                public String toString() {
                  throw new AssertionError("hostile post-hook throwable toString");
                }
              };
            }));

    RuntimeException thrown = assertThrows(RuntimeException.class, () -> workers.remove(0).run());
    assertThat(thrown).isSameInstanceAs(closeBoom);
    assertThat(postHookRan.get()).isTrue();
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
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

    // Case 1: treeClosingCheck flips true before worker entry -> queued turn is discarded.
    SequentialExecutor executor = new SequentialExecutor(deferredDelegate);
    executor.setTreeClosingCheck(treeClosing::get);
    AtomicBoolean entryTurnRan = new AtomicBoolean(false);
    assertThat(executor.tryExecuteCallbackTurn(() -> entryTurnRan.set(true))).isTrue();
    assertThat(delegateSubmissions.get()).isEqualTo(1);
    treeClosing.set(true);
    deferredDelegateQueue.remove(0).run();
    assertThat(entryTurnRan.get()).isFalse();

    // Case 2a: treeClosingCheck flips true mid-turn on normal return -> queued second turn is
    // discarded without running.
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
    assertThat(delegateSubmissions.get()).isEqualTo(normalSubmissionsBeforeRun);
    assertThat(deferredDelegateQueue).isEmpty();

    // Case 2b: treeClosingCheck flips true mid-turn on throw -> queued second turn is discarded
    // and throwing does not reschedule to delegate.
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
    assertThat(delegateSubmissions.get()).isEqualTo(submissionsBeforeRun);
    assertThat(deferredDelegateQueue).isEmpty();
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

    SequentialExecutor executor = new SequentialExecutor(carrierPool);
    ThreadFactory vtFactory = VirtualThreadSupport.taskThreadFactory(executor);

    Thread vLast;
    contendedLock.lock();
    try {
      vLast =
          vtFactory.newThread(() ->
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
                  }));
      vLast.start();
      assertThat(closeEntered.await(5, SECONDS)).isTrue();
      // Deterministically verify carrier is parked on contendedLock; postHook must not have run.
      Thread carrier = carrierThread.get();
      assertThat(carrier).isNotNull();
      awaitWaitingThread(carrier);
      assertThat(postHookRan.getCount()).isEqualTo(1);
    } finally {
      contendedLock.unlock();
    }

    assertThat(postHookRan.await(5, SECONDS)).isTrue();
    assertThat(vLast.join(Duration.ofSeconds(5))).isTrue();
    assertThat(vLast.isAlive()).isFalse();
    assertThat(closeRanOnVirtualThread.get()).isFalse();
    assertThat(closeCompleted.get()).isTrue();
    assertThat(closeCompletedBeforePostHook.get()).isTrue();
  }

  @Test
  public void offWorkerInlineHooks_drainSubmittersPropagateCloseErrorAndHandleInterrupts()
      throws Exception {
    // 1. Platform thread preserves interrupt status; postHook failures are isolated; throwing
    // attachmentClose still invokes postHook and propagates closeBoom.
    SequentialExecutor platformExec = new SequentialExecutor(Runnable::run);
    AtomicBoolean hookRan = new AtomicBoolean(false);
    Thread.currentThread().interrupt();
    try {
      platformExec.runAfterCurrentVirtualThread(() -> {
        hookRan.set(true);
        throw new IllegalStateException("isolated inline post-hook failure");
      });
      assertThat(hookRan.get()).isTrue();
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

    // 3. Off-worker terminateFromLastVirtualThread drains an in-flight submitter before close.
    CountDownLatch delegateEntered = new CountDownLatch(1);
    CountDownLatch releaseDelegate = new CountDownLatch(1);
    AtomicBoolean submitExited = new AtomicBoolean(false);
    AtomicBoolean closeSawSubmitExited = new AtomicBoolean(false);
    AtomicReference<@Nullable Throwable> drainError = new AtomicReference<>();
    SequentialExecutor drainExec =
        new SequentialExecutor(r -> {
          delegateEntered.countDown();
          try {
            assertThat(releaseDelegate.await(5, SECONDS)).isTrue();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            drainError.compareAndSet(null, e);
          } finally {
            submitExited.set(true);
          }
        });
    Thread submitter = startDaemon(drainError, () -> drainExec.execute(() -> {}));
    Thread offWorkerTerminator = null;
    try {
      assertThat(delegateEntered.await(5, SECONDS)).isTrue();
      offWorkerTerminator =
          startDaemon(
              drainError,
              () ->
                  drainExec.terminateFromLastVirtualThread(
                      () -> closeSawSubmitExited.set(submitExited.get()), () -> {}));
      awaitWaitingThread(offWorkerTerminator);
      assertThat(submitExited.get()).isFalse();
      releaseDelegate.countDown();
      joinQuietly(submitter);
      joinQuietly(offWorkerTerminator);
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
  }

  @Test
  public void concurrentEnqueueDuringTransientDelegateRejection_handlesRetryFailureAndClosure()
      throws Exception {
    // Case A: Retry succeeds and executes concurrently accepted peer work.
    CountDownLatch firstSubmitEntered = new CountDownLatch(1);
    CountDownLatch peerEnqueued = new CountDownLatch(1);
    CountDownLatch peerRan = new CountDownLatch(1);
    AtomicBoolean failedTurnRan = new AtomicBoolean(false);
    AtomicInteger delegateCalls = new AtomicInteger();
    RejectedExecutionException transientRejection = new RejectedExecutionException("busy");
    ExecutorService carrierPool = newPool(1);
    AtomicReference<@Nullable Throwable> t1Error = new AtomicReference<>();

    SequentialExecutor executor =
        new SequentialExecutor(r -> {
          if (delegateCalls.incrementAndGet() == 1) {
            firstSubmitEntered.countDown();
            try {
              assertThat(peerEnqueued.await(5, SECONDS)).isTrue();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            throw transientRejection;
          }
          carrierPool.execute(r);
        });

    Thread t1 =
        startDaemon(
            t1Error,
            () -> {
              RejectedExecutionException err =
                  assertThrows(
                      RejectedExecutionException.class,
                      () -> executor.tryExecuteCallbackTurn(() -> failedTurnRan.set(true)));
              assertThat(err).isSameInstanceAs(transientRejection);
            });
    try {
      assertThat(firstSubmitEntered.await(5, SECONDS)).isTrue();
      assertThat(executor.tryExecuteCallbackTurn(peerRan::countDown)).isTrue();
      peerEnqueued.countDown();
      joinQuietly(t1);
    } finally {
      peerEnqueued.countDown();
      joinQuietly(t1);
    }
    assertTerminated(t1);
    rethrowIfPresent(t1Error);
    assertThat(peerRan.await(5, SECONDS)).isTrue();
    assertThat(failedTurnRan.get()).isFalse();
    assertThat(delegateCalls.get()).isEqualTo(2);

    // Case B: Retry also rejects -> retryError attached as suppressed and idle state resets.
    CountDownLatch retryEntered = new CountDownLatch(1);
    CountDownLatch retryPeerEnqueued = new CountDownLatch(1);
    AtomicInteger retryCalls = new AtomicInteger();
    RejectedExecutionException firstReject = new RejectedExecutionException("first-reject");
    RejectedExecutionException retryReject = new RejectedExecutionException("retry-reject");
    AtomicReference<@Nullable Throwable> t2Error = new AtomicReference<>();
    SequentialExecutor retryFailExec =
        new SequentialExecutor(r -> {
          int call = retryCalls.incrementAndGet();
          if (call == 1) {
            retryEntered.countDown();
            try {
              assertThat(retryPeerEnqueued.await(5, SECONDS)).isTrue();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            throw firstReject;
          }
          if (call == 2) {
            throw retryReject;
          }
          r.run();
        });
    AtomicBoolean peer2Ran = new AtomicBoolean(false);
    Thread t2 =
        startDaemon(
            t2Error,
            () -> {
              RejectedExecutionException err =
                  assertThrows(
                      RejectedExecutionException.class,
                      () -> retryFailExec.tryExecuteCallbackTurn(() -> {}));
              assertThat(err).isSameInstanceAs(firstReject);
              assertThat(err.getSuppressed()).asList().containsExactly(retryReject);
            });
    try {
      assertThat(retryEntered.await(5, SECONDS)).isTrue();
      assertThat(retryFailExec.tryExecuteCallbackTurn(() -> peer2Ran.set(true))).isTrue();
      retryPeerEnqueued.countDown();
      joinQuietly(t2);
    } finally {
      retryPeerEnqueued.countDown();
      joinQuietly(t2);
    }
    assertTerminated(t2);
    rethrowIfPresent(t2Error);
    assertThat(retryCalls.get()).isEqualTo(2);
    assertThat(peer2Ran.get()).isFalse();
    // Idle state was reset, so a subsequent call drains peer2 as well.
    AtomicBoolean peer3Ran = new AtomicBoolean(false);
    assertThat(retryFailExec.tryExecuteCallbackTurn(() -> peer3Ran.set(true))).isTrue();
    assertThat(peer2Ran.get()).isTrue();
    assertThat(peer3Ran.get()).isTrue();

    // Case C: treeClosingCheck flips true before rejection with queued peer -> no retry submit.
    CountDownLatch closedEntered = new CountDownLatch(1);
    CountDownLatch closedReady = new CountDownLatch(1);
    AtomicBoolean closing = new AtomicBoolean(false);
    AtomicInteger closedCalls = new AtomicInteger();
    RejectedExecutionException closedReject = new RejectedExecutionException("closed-reject");
    AtomicReference<@Nullable Throwable> t3Error = new AtomicReference<>();
    SequentialExecutor closedRetryExec =
        new SequentialExecutor(r -> {
          closedCalls.incrementAndGet();
          closedEntered.countDown();
          try {
            assertThat(closedReady.await(5, SECONDS)).isTrue();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          throw closedReject;
        });
    closedRetryExec.setTreeClosingCheck(closing::get);
    Thread t3 =
        startDaemon(
            t3Error,
            () -> {
              RejectedExecutionException err =
                  assertThrows(
                      RejectedExecutionException.class,
                      () -> closedRetryExec.tryExecuteCallbackTurn(() -> {}));
              assertThat(err).isSameInstanceAs(closedReject);
              assertThat(err.getSuppressed()).isEmpty();
            });
    try {
      assertThat(closedEntered.await(5, SECONDS)).isTrue();
      assertThat(closedRetryExec.tryExecuteCallbackTurn(() -> {})).isTrue();
      closing.set(true);
      closedReady.countDown();
      joinQuietly(t3);
    } finally {
      closedReady.countDown();
      joinQuietly(t3);
    }
    assertTerminated(t3);
    rethrowIfPresent(t3Error);
    assertThat(closedCalls.get()).isEqualTo(1);
  }

  @Test
  public void terminateMethods_rejectNullArgumentsWithoutMutatingGate() {
    SequentialExecutor executor = new SequentialExecutor(Runnable::run);
    assertNullParam(
        "attachmentClose", () -> executor.terminateFromLastVirtualThread(null, () -> {}));
    assertNullParam("postHook", () -> executor.terminateFromLastVirtualThread(() -> {}, null));
    assertNullParam("hook", () -> executor.runAfterCurrentVirtualThread(null));
    assertNullParam("attachmentClose", () -> executor.terminateFromRollback(null));
    // Gate must remain open because null validation ran before setting terminated = true.
    AtomicBoolean ran = new AtomicBoolean(false);
    assertThat(executor.tryExecuteCallbackTurn(() -> ran.set(true))).isTrue();
    assertThat(ran.get()).isTrue();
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

  private static void awaitWaitingThread(Thread thread) {
    long startNanos = System.nanoTime();
    long timeoutNanos = SECONDS.toNanos(5);
    while (thread.isAlive() && (System.nanoTime() - startNanos) < timeoutNanos) {
      if (thread.getState() == Thread.State.WAITING) {
        return;
      }
      LockSupport.parkNanos(100_000L);
    }
    assertThat(thread.getState()).isEqualTo(Thread.State.WAITING);
  }
}
