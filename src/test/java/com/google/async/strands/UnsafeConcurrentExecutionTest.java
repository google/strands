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
import static com.google.common.truth.Truth.assertThat;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.Uninterruptibles;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import org.jspecify.annotations.Nullable;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class UnsafeConcurrentExecutionTest {

  @Before
  public void requireUnsafeProperty() {
    assertThat(VirtualThreadSupport.ALLOW_UNSAFE).isTrue();
  }

  @Test
  public void strandsConcurrent_runsConcurrentlyUnderUnsafeProperty() throws Exception {
    AtomicBoolean task1Spinning = new AtomicBoolean(false);
    AtomicBoolean task2SawOverlap = new AtomicBoolean(false);

    // Non-unmounting spin barrier: under strict single-execution serialization, task1 holding its
    // carrier without a JVM Suspension Point would prevent task2 from ever running.
    StrandsFuture<Void> future =
        Strands.concurrent(() -> {
          Strand<Void> s1 =
              async(() -> {
                task1Spinning.set(true);
                try {
                  long deadline = System.nanoTime() + SECONDS.toNanos(2);
                  while (!task2SawOverlap.get() && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                  }
                } finally {
                  task1Spinning.set(false);
                }
                return null;
              });

          Strand<Void> s2 =
              async(() -> {
                long deadline = System.nanoTime() + SECONDS.toNanos(2);
                while (!task1Spinning.get() && System.nanoTime() < deadline) {
                  Thread.onSpinWait();
                }
                if (task1Spinning.get()) {
                  task2SawOverlap.set(true);
                }
                return null;
              });

          s1.await();
          s2.await();
          return null;
        });

    boolean succeeded = false;
    try {
      future.get(5, SECONDS);
      assertThat(task2SawOverlap.get()).isTrue();
      succeeded = true;
    } finally {
      awaitTerminationUninterruptibly(future, succeeded);
    }
  }

  @Test
  public void customBackingExecutor_underUnsafeProperty_rejectedWithIllegalStateException() {
    AtomicInteger factoryCalls = new AtomicInteger();
    Environment customBacking =
        StrandsInterop.withAttachmentFactory(
            Environment.configureOverlay()
                .backingExecutor(ForkJoinPool.commonPool())
                .overlay(Environment.defaultEnvironment()),
            _ -> {
              factoryCalls.incrementAndGet();
              return null;
            });
    IllegalStateException ex =
        assertThrows(IllegalStateException.class, () -> Strands.concurrent(customBacking, () -> 1));
    assertThat(ex)
        .hasMessageThat()
        .contains(VirtualThreadSupport.ALLOW_UNSAFE_CONCURRENT_EXECUTION_PROPERTY);
    assertThat(ex).hasMessageThat().contains("backingExecutor()");
    assertThat(factoryCalls.get()).isEqualTo(0);
  }

  @Test
  public void sequentialExecutor_underUnsafeProperty_runsHooksInlineAndWaitsForActiveWorker()
      throws Exception {
    ExecutorService pool =
        Executors.newSingleThreadExecutor(r -> {
          Thread t = new Thread(r, "unsafe-seq-carrier");
          t.setDaemon(true);
          return t;
        });
    CountDownLatch workerEntered = new CountDownLatch(1);
    CountDownLatch releaseWorker = new CountDownLatch(1);
    AtomicBoolean workerExited = new AtomicBoolean(false);
    AtomicBoolean queuedTurnRan = new AtomicBoolean(false);
    AtomicBoolean inlineHookRan = new AtomicBoolean(false);
    AtomicBoolean closeSawWorkerExited = new AtomicBoolean(false);
    AtomicBoolean postHookRan = new AtomicBoolean(false);
    AtomicReference<@Nullable Thread> closeThread = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();

    SequentialExecutor executor = new SequentialExecutor(pool);
    Thread terminator = null;
    try {
      executor.execute(() -> {
        workerEntered.countDown();
        try {
          assertThat(releaseWorker.await(5, SECONDS)).isTrue();
        } catch (Throwable t) {
          if (t instanceof InterruptedException) {
            Thread.currentThread().interrupt();
          }
          workerError.compareAndSet(null, t);
        } finally {
          workerExited.set(true);
        }
      });
      assertThat(workerEntered.await(5, SECONDS)).isTrue();
      // Enqueue a queued peer so terminateFromLastVirtualThread's inline path must clear queue.
      assertThat(executor.tryExecuteCallbackTurn(() -> queuedTurnRan.set(true))).isTrue();

      // Under ALLOW_UNSAFE, runAfterCurrentVirtualThread runs inline immediately even while
      // permitHeld == true.
      executor.runAfterCurrentVirtualThread(() -> inlineHookRan.set(true));
      assertThat(inlineHookRan.get()).isTrue();

      // Under ALLOW_UNSAFE, terminateFromLastVirtualThread runs inline and waits (waitForWorker =
      // true) until drainQueue() clears permitHeld and unparks drainWaiter.
      terminator =
          Thread.ofPlatform()
              .daemon(true)
              .start(() -> {
                try {
                  executor.terminateFromLastVirtualThread(
                      () -> {
                        closeThread.set(Thread.currentThread());
                        closeSawWorkerExited.set(workerExited.get());
                      },
                      () -> postHookRan.set(true));
                } catch (Throwable t) {
                  workerError.compareAndSet(null, t);
                }
              });
      awaitWaiting(terminator, workerError);
      assertThat(closeThread.get()).isNull();
      assertThat(postHookRan.get()).isFalse();

      releaseWorker.countDown();
      boolean joined = terminator.join(Duration.ofSeconds(5));
      if (!joined && workerError.get() != null) {
        throw new AssertionError("Terminator failed", workerError.get());
      }
      assertThat(joined).isTrue();
      assertThat(terminator.isAlive()).isFalse();
      pool.shutdown();
      assertThat(pool.awaitTermination(5, SECONDS)).isTrue();
    } finally {
      releaseWorker.countDown();
      if (terminator != null) {
        Uninterruptibles.joinUninterruptibly(terminator, Duration.ofSeconds(5));
      }
      pool.shutdownNow();
      var _ = Uninterruptibles.awaitTerminationUninterruptibly(pool, 5, SECONDS);
    }
    if (workerError.get() != null) {
      throw new AssertionError("Terminator failed", workerError.get());
    }
    assertThat(queuedTurnRan.get()).isFalse();
    assertThat(executor.tryExecuteCallbackTurn(() -> {})).isFalse();
    assertThat(closeThread.get()).isSameInstanceAs(terminator);
    assertThat(closeSawWorkerExited.get()).isTrue();
    assertThat(postHookRan.get()).isTrue();
  }

  @Test
  public void
      asyncStrand_concurrentStartCancelTimeoutAndEvents_linearizableUnderUnsafeParallelMode()
          throws Exception {
    AtomicInteger creates = new AtomicInteger();
    AtomicInteger starts = new AtomicInteger();
    AtomicInteger completes = new AtomicInteger();
    AtomicInteger untimedCompletes = new AtomicInteger();
    AtomicBoolean invalidTiming = new AtomicBoolean(false);
    AtomicBoolean causalOrderViolation = new AtomicBoolean(false);
    AtomicBoolean listenerSawInterrupted = new AtomicBoolean(false);
    AtomicInteger listenerRanCount = new AtomicInteger();
    AtomicInteger nonSuccessWins = new AtomicInteger();
    Environment env =
        Environment.configureOverlay()
            .timingMode(TimingMode.FULL)
            .eventListener(
                new EventListener() {
                  @Override
                  public void strandCreate() {
                    creates.incrementAndGet();
                  }

                  @Override
                  public void strandStart(long delayNanos) {
                    if (delayNanos < 0) {
                      invalidTiming.set(true);
                    }
                    if (starts.incrementAndGet() > creates.get()) {
                      causalOrderViolation.set(true);
                    }
                  }

                  @Override
                  public void strandComplete(long runtimeNanos, Strand.State state) {
                    if (runtimeNanos == EventListener.UNTIMED_NANOS) {
                      if (state == Strand.State.SUCCEEDED) {
                        invalidTiming.set(true);
                      }
                      untimedCompletes.incrementAndGet();
                    } else if (runtimeNanos < 0) {
                      invalidTiming.set(true);
                    }
                    if (completes.incrementAndGet() > creates.get()) {
                      causalOrderViolation.set(true);
                    }
                  }
                })
            .overlay(new Environment() {});

    StrandsFuture<@Nullable Void> run =
        Strands.concurrent(
            env,
            () -> {
              Scope current = Scope.current();
              for (int round = 0; round < 100; round++) {
                int r = round;
                boolean cancelRound = (r % 3) == 0;
                boolean runningOverlapRound = (r & 1) == 0;
                CountDownLatch completionListenerFired = new CountDownLatch(1);
                AsyncStrand<String> target;
                Strand<Optional<Result<String>>> racer1;
                Strand<Optional<Result<String>>> racer2;

                if (runningOverlapRound) {
                  // Synchronize target directly with racer1/racer2 inside its body to force true
                  // RUNNING/FINISHING <-> CANCELLING contention.
                  CyclicBarrier raceStart = new CyclicBarrier(4);
                  target =
                      (AsyncStrand<String>)
                          async(() -> {
                            raceStart.await(5, SECONDS);
                            return "ok-" + r;
                          });
                  var reg =
                      target.registerListener(() -> {
                        listenerRanCount.incrementAndGet();
                        if (Thread.currentThread().isInterrupted()) {
                          listenerSawInterrupted.set(true);
                        }
                        completionListenerFired.countDown();
                      });
                  if (reg == null) {
                    completionListenerFired.countDown();
                  }
                  AsyncStrand<String> t = target;
                  racer1 =
                      async(() -> {
                        raceStart.await(5, SECONDS);
                        if (cancelRound) {
                          t.cancel();
                          return Optional.empty();
                        }
                        return t.observeResultCancellingAfter(Duration.ZERO);
                      });
                  racer2 =
                      async(() -> {
                        raceStart.await(5, SECONDS);
                        return t.observeResultNow();
                      });
                  raceStart.await(5, SECONDS);
                } else {
                  // Race READY / start() / finishThreadStart() directly against cancel /
                  // observeResultCancellingAfter(ZERO) and observeResultNow().
                  CyclicBarrier raceStart = new CyclicBarrier(3);
                  target =
                      new AsyncStrand<>(
                          current, () -> "ok-" + r, ScopeExitPolicy.UNASSIGNED, false);
                  var reg =
                      target.registerListener(() -> {
                        listenerRanCount.incrementAndGet();
                        if (Thread.currentThread().isInterrupted()) {
                          listenerSawInterrupted.set(true);
                        }
                        completionListenerFired.countDown();
                      });
                  assertThat(reg).isNotNull();
                  AsyncStrand<String> t = target;
                  racer1 =
                      async(() -> {
                        raceStart.await(5, SECONDS);
                        if (cancelRound) {
                          t.cancel();
                          return Optional.empty();
                        }
                        return t.observeResultCancellingAfter(Duration.ZERO);
                      });
                  racer2 =
                      async(() -> {
                        raceStart.await(5, SECONDS);
                        return t.observeResultNow();
                      });
                  raceStart.await(5, SECONDS);
                  target.start();
                }

                Optional<Result<String>> racer1Obs = racer1.await();
                Optional<Result<String>> racer2Obs = racer2.await();
                Result<String> outcome = target.awaitResult();
                assertThat(completionListenerFired.await(5, SECONDS)).isTrue();
                assertThat(target.state().isTerminal()).isTrue();
                if (target.state() == Strand.State.SUCCEEDED) {
                  assertThat(outcome.value()).isEqualTo("ok-" + r);
                } else if (cancelRound) {
                  assertThat(target.state()).isEqualTo(Strand.State.CANCELLED);
                  assertThat(outcome.failure()).isInstanceOf(CancellationException.class);
                  nonSuccessWins.incrementAndGet();
                } else {
                  assertThat(target.state()).isEqualTo(Strand.State.TIMED_OUT);
                  assertThat(outcome.failure()).isInstanceOf(TimeoutException.class);
                  nonSuccessWins.incrementAndGet();
                }
                if (racer1Obs.isPresent()) {
                  assertThat(racer1Obs.get()).isSameInstanceAs(outcome);
                }
                if (racer2Obs.isPresent()) {
                  assertThat(racer2Obs.get()).isSameInstanceAs(outcome);
                }
                if (cancelRound || racer1Obs.isEmpty()) {
                  assertThat(target.scopeExitPolicy())
                      .isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
                }
                assertThat(target.hasEventsForTesting()).isFalse();
                assertThat(target.hasTaskForTesting()).isFalse();
              }
              assertThat(current.trackedOwnedStrandCount()).isEqualTo(0);
              return null;
            });
    boolean succeeded = false;
    try {
      run.get(15, SECONDS);
      succeeded = true;
    } finally {
      awaitTerminationUninterruptibly(run, succeeded);
    }
    assertThat(listenerRanCount.get()).isGreaterThan(0);
    assertThat(nonSuccessWins.get()).isGreaterThan(0);
    assertThat(creates.get()).isEqualTo(300);
    assertThat(starts.get()).isAtMost(300);
    assertThat(starts.get()).isAtLeast(250);
    assertThat(completes.get()).isEqualTo(300);
    assertThat(untimedCompletes.get()).isEqualTo(300 - starts.get());
    assertThat(invalidTiming.get()).isFalse();
    assertThat(causalOrderViolation.get()).isFalse();
    assertThat(listenerSawInterrupted.get()).isFalse();
  }

  // Conformance: [CORE-SCOPE-7] / [CORE-FAIL-4] / [INTEROP-SPI-SCOPE-1]
  @Test
  public void stage5InterruptSealing_underUnsafeParallelExecution_neverLeaksLateInterrupts()
      throws Exception {
    // 1a. Cancelled top-level scope scrubs VT interrupt before EventListener.scopeClose() and
    // root directExecutor() termination listeners (kills missing Thread.interrupted() in
    // ExecutionContext.TopLevelScopeRun.runOuterEnvelope()).
    AtomicBoolean cancelledScopeCloseSawInt = new AtomicBoolean(true);
    AtomicBoolean cancelledTermListenerSawInt = new AtomicBoolean(true);
    CountDownLatch cancelBodyEntered = new CountDownLatch(1);
    CountDownLatch cancelledTermDone = new CountDownLatch(1);
    Environment cancelledEnv =
        Environment.configureOverlay()
            .eventListener(
                new EventListener() {
                  @Override
                  public void scopeClose(long runtimeNanos) {
                    cancelledScopeCloseSawInt.set(Thread.currentThread().isInterrupted());
                  }
                })
            .overlay(Environment.defaultEnvironment());
    StrandsFuture<String> cancelledRoot =
        Strands.concurrent(
            cancelledEnv,
            () -> {
              cancelBodyEntered.countDown();
              new CountDownLatch(1).await();
              return "unreachable";
            });
    cancelledRoot.addTerminationListener(
        () -> {
          cancelledTermListenerSawInt.set(Thread.currentThread().isInterrupted());
          cancelledTermDone.countDown();
        },
        MoreExecutors.directExecutor());
    try {
      assertThat(cancelBodyEntered.await(5, SECONDS)).isTrue();
      assertThat(cancelledRoot.cancel(true)).isTrue();
      assertThat(cancelledRoot.awaitTermination(Duration.ofSeconds(5))).isTrue();
      assertThat(cancelledTermDone.await(5, SECONDS)).isTrue();
      assertThat(cancelledScopeCloseSawInt.get()).isFalse();
      assertThat(cancelledTermListenerSawInt.get()).isFalse();
    } finally {
      cancelAndAwaitQuietly(cancelledRoot);
    }

    // 1b. Deterministic overlap: root VT parks inside Stage 5 scopeClose() while external
    // root.cancel(true) fires concurrently on another thread (kills deleting
    // sealRootThreadInterrupts() under ALLOW_UNSAFE).
    CountDownLatch inRootScopeClose = new CountDownLatch(1);
    CountDownLatch releaseRootScopeClose = new CountDownLatch(1);
    CountDownLatch rootTermDone = new CountDownLatch(1);
    AtomicBoolean rootScopeCloseInterrupted = new AtomicBoolean(true);
    AtomicBoolean rootTermListenerInterrupted = new AtomicBoolean(true);
    Environment rootSealEnv =
        Environment.configureOverlay()
            .eventListener(
                new EventListener() {
                  @Override
                  public void scopeClose(long runtimeNanos) {
                    boolean beforeWait = Thread.currentThread().isInterrupted();
                    inRootScopeClose.countDown();
                    boolean released =
                        Uninterruptibles.awaitUninterruptibly(
                            releaseRootScopeClose, Duration.ofSeconds(5));
                    boolean afterWait = Thread.currentThread().isInterrupted();
                    rootScopeCloseInterrupted.set(beforeWait || afterWait || !released);
                  }
                })
            .overlay(Environment.defaultEnvironment());
    StrandsFuture<String> rootSealFuture = Strands.concurrent(rootSealEnv, () -> "root-ok");
    rootSealFuture.addTerminationListener(
        () -> {
          rootTermListenerInterrupted.set(Thread.currentThread().isInterrupted());
          rootTermDone.countDown();
        },
        MoreExecutors.directExecutor());
    try {
      assertThat(inRootScopeClose.await(5, SECONDS)).isTrue();
      // External cancel(true) arrives strictly while root VT is inside Stage 5 scopeClose().
      assertThat(rootSealFuture.cancel(true)).isTrue();
      releaseRootScopeClose.countDown();
      assertThat(rootSealFuture.awaitTermination(Duration.ofSeconds(5))).isTrue();
      assertThat(rootTermDone.await(5, SECONDS)).isTrue();
      assertThat(rootScopeCloseInterrupted.get()).isFalse();
      assertThat(rootTermListenerInterrupted.get()).isFalse();
    } finally {
      releaseRootScopeClose.countDown();
      cancelAndAwaitQuietly(rootSealFuture);
    }

    // 2. Deterministic overlap: tryAsync child parks inside Stage 5 strandComplete() and
    // tryDispatch slice parks inside Stage 5 UEH while Scope.closeOnExit() completes
    // flock.interruptAll() (proven via InterruptCanary + root VT parking in flock.close(),
    // killing deleting sealCurrentThreadInterrupts() in AsyncStrand & Scope under parallel
    // ALLOW_UNSAFE execution). Also cancels the bridged child future while child is in Stage 5 so
    // completeBridgedFuture takes the markTerminated() directExecutor listener path.
    CountDownLatch inChildStage5 = new CountDownLatch(1);
    CountDownLatch releaseChildStage5 = new CountDownLatch(1);
    CountDownLatch inSliceUeh = new CountDownLatch(1);
    CountDownLatch releaseSliceUeh = new CountDownLatch(1);
    CountDownLatch canaryRunning = new CountDownLatch(1);
    CountDownLatch canaryInterruptedByFlock = new CountDownLatch(1);
    CountDownLatch releaseCanary = new CountDownLatch(1);
    CountDownLatch childTermDone = new CountDownLatch(1);
    AtomicBoolean childStage5Interrupted = new AtomicBoolean(true);
    AtomicBoolean childListenerInterrupted = new AtomicBoolean(true);
    AtomicBoolean sliceUehInterrupted = new AtomicBoolean(true);
    AtomicReference<@Nullable Thread> scopeRootVtRef = new AtomicReference<>();
    AtomicReference<@Nullable StrandsFuture<String>> childRef = new AtomicReference<>();

    Environment childAndSliceEnv =
        Environment.configureOverlay()
            .eventListener(
                new EventListener() {
                  @Override
                  public void strandComplete(long runtimeNanos, Strand.State state) {
                    boolean beforeWait = Thread.currentThread().isInterrupted();
                    inChildStage5.countDown();
                    boolean released =
                        Uninterruptibles.awaitUninterruptibly(
                            releaseChildStage5, Duration.ofSeconds(5));
                    boolean afterWait = Thread.currentThread().isInterrupted();
                    childStage5Interrupted.set(beforeWait || afterWait || !released);
                  }
                })
            .unhandledExceptionHandler((source, cause) -> {
              boolean beforeWait = Thread.currentThread().isInterrupted();
              inSliceUeh.countDown();
              boolean released =
                  Uninterruptibles.awaitUninterruptibly(releaseSliceUeh, Duration.ofSeconds(5));
              boolean afterWait = Thread.currentThread().isInterrupted();
              sliceUehInterrupted.set(beforeWait || afterWait || !released);
            })
            .overlay(Environment.defaultEnvironment());

    StrandsFuture<String> scopeRoot =
        Strands.concurrent(
            childAndSliceEnv,
            () -> {
              scopeRootVtRef.set(Thread.currentThread());
              StrandsInterop.ScopeHandle handle =
                  StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
              // InterruptCanary stays parked in tryDispatch until Scope.closeOnExit() runs
              // flock.interruptAll(), proving interruptAll() actually overlapped Stage 5 below.
              assertThat(
                      handle.tryDispatch(() -> {
                        canaryRunning.countDown();
                        try {
                          var _ = releaseCanary.await(5, SECONDS);
                        } catch (InterruptedException e) {
                          canaryInterruptedByFlock.countDown();
                        }
                      }))
                  .isTrue();
              assertThat(canaryRunning.await(5, SECONDS)).isTrue();

              StrandsFuture<String> child = handle.tryAsync(() -> "child-ok").orElseThrow();
              childRef.set(child);
              child.addTerminationListener(
                  () -> {
                    childListenerInterrupted.set(Thread.currentThread().isInterrupted());
                    childTermDone.countDown();
                  },
                  MoreExecutors.directExecutor());
              assertThat(
                      handle.tryDispatch(() -> {
                        throw new RuntimeException("unsafe-slice-boom");
                      }))
                  .isTrue();

              // Wait until both child VT and slice VT are parked inside Stage 5 before returning
              // so Scope.closeOnExit() executes flock.interruptAll() while both are in Stage 5.
              assertThat(inChildStage5.await(5, SECONDS)).isTrue();
              assertThat(inSliceUeh.await(5, SECONDS)).isTrue();
              return "scope-ok";
            });

    try {
      // Wait for Scope.closeOnExit() to interrupt the canary slice AND park in flock.close()
      // (WAITING), proving flock.interruptAll() finished visiting child VT and slice VT while both
      // were parked inside Stage 5 (necessary under ALLOW_UNSAFE where canary runs in parallel).
      assertThat(canaryInterruptedByFlock.await(5, SECONDS)).isTrue();
      Thread scopeRootVt = scopeRootVtRef.get();
      assertThat(scopeRootVt).isNotNull();
      awaitWaiting(scopeRootVt, /* workerError= */ null);
      // Cancel the bridged child future while child VT is parked in Stage 5 so
      // completeBridgedFuture exercises its markTerminated() directExecutor listener path.
      StrandsFuture<String> child = childRef.get();
      assertThat(child).isNotNull();
      assertThat(child.cancel(true)).isTrue();
      releaseChildStage5.countDown();
      releaseSliceUeh.countDown();

      assertThat(scopeRoot.get(5, SECONDS)).isEqualTo("scope-ok");
      assertThat(scopeRoot.awaitTermination(Duration.ofSeconds(5))).isTrue();
      assertThat(childTermDone.await(5, SECONDS)).isTrue();
      assertThat(childStage5Interrupted.get()).isFalse();
      assertThat(childListenerInterrupted.get()).isFalse();
      assertThat(sliceUehInterrupted.get()).isFalse();
    } finally {
      releaseChildStage5.countDown();
      releaseSliceUeh.countDown();
      releaseCanary.countDown();
      cancelAndAwaitQuietly(scopeRoot);
    }
  }

  // Conformance: [INTEROP-SPI-PAIRED-1] / [INTEROP-SPI-ATTACH-1] / [INTEROP-SPI-TOPLEVEL-1] /
  // [CORE-FAIL-4]
  @Test
  public void
      peerScopeAndCompanionAttachment_underUnsafeProperty_resolvesPeerInlineDrainsCallbackAndScrubsCloseInterrupt()
          throws Exception {
    CountDownLatch callbackEntered = new CountDownLatch(1);
    CountDownLatch releaseCallback = new CountDownLatch(1);
    CountDownLatch releasePeer = new CountDownLatch(1);
    CountDownLatch releaseRoot = new CountDownLatch(1);
    CountDownLatch rootScopeClosed = new CountDownLatch(1);
    CountDownLatch peerTermDone = new CountDownLatch(1);
    CountDownLatch rootTermDone = new CountDownLatch(1);
    CountDownLatch closeRan = new CountDownLatch(1);

    AtomicBoolean callbackExited = new AtomicBoolean(false);
    AtomicBoolean closeSawCallbackExited = new AtomicBoolean(false);
    AtomicBoolean closeRanOnVirtualThread = new AtomicBoolean(false);
    AtomicBoolean peerTermListenerSawInt = new AtomicBoolean(true);
    AtomicBoolean rootTermListenerSawInt = new AtomicBoolean(true);
    AtomicBoolean rootTermListenerSawClose = new AtomicBoolean(false);
    AtomicInteger uehCalls = new AtomicInteger();
    AtomicReference<@Nullable Thread> rootVtRef = new AtomicReference<>();
    AtomicReference<@Nullable Thread> closeThread = new AtomicReference<>();
    AtomicReference<StrandsInterop.@Nullable ExecutionTreeHandle> treeHandleRef =
        new AtomicReference<>();
    AtomicReference<@Nullable StrandsFuture<String>> peerFutureRef = new AtomicReference<>();
    AtomicReference<Environment.@Nullable UnhandledSource> uehSource = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> uehCause = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> callbackError = new AtomicReference<>();
    InterruptedException closeIe = new InterruptedException("unsafe-attachment-close-interrupted");

    Environment env =
        StrandsInterop.withAttachmentFactory(
            Environment.configureOverlay()
                .eventListener(
                    new EventListener() {
                      @Override
                      public void scopeClose(long runtimeNanos) {
                        if (Thread.currentThread() == rootVtRef.get()) {
                          rootScopeClosed.countDown();
                        }
                      }
                    })
                .unhandledExceptionHandler((source, cause) -> {
                  uehCalls.incrementAndGet();
                  uehSource.compareAndSet(null, source);
                  uehCause.compareAndSet(null, cause);
                })
                .overlay(Environment.defaultEnvironment()),
            handle ->
                () -> {
                  closeThread.set(Thread.currentThread());
                  closeRanOnVirtualThread.set(Thread.currentThread().isVirtual());
                  closeSawCallbackExited.set(callbackExited.get());
                  closeRan.countDown();
                  throw closeIe;
                });

    StrandsFuture<String> rootFuture =
        Strands.concurrent(
            env,
            () -> {
              rootVtRef.set(Thread.currentThread());
              StrandsInterop.ExecutionTreeHandle treeHandle =
                  StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow();
              treeHandleRef.set(treeHandle);

              StrandsFuture<String> peer =
                  treeHandle
                      .tryRunIndependentTopLevelScope(() -> {
                        assertThat(releasePeer.await(5, SECONDS)).isTrue();
                        return "peer-ok";
                      })
                      .orElseThrow();
              peer.addTerminationListener(
                  () -> {
                    peerTermListenerSawInt.set(Thread.currentThread().isInterrupted());
                    peerTermDone.countDown();
                  },
                  MoreExecutors.directExecutor());
              peerFutureRef.set(peer);

              assertThat(
                      treeHandle.tryExecuteOnTaskScheduler(() -> {
                        callbackEntered.countDown();
                        try {
                          assertThat(releaseCallback.await(5, SECONDS)).isTrue();
                        } catch (Throwable t) {
                          if (t instanceof InterruptedException) {
                            Thread.currentThread().interrupt();
                          }
                          callbackError.compareAndSet(null, t);
                        } finally {
                          callbackExited.set(true);
                        }
                      }))
                  .isTrue();

              assertThat(releaseRoot.await(5, SECONDS)).isTrue();
              return "root-ok";
            });
    rootFuture.addTerminationListener(
        () -> {
          rootTermListenerSawClose.set(closeRan.getCount() == 0);
          rootTermListenerSawInt.set(Thread.currentThread().isInterrupted());
          rootTermDone.countDown();
        },
        MoreExecutors.directExecutor());

    try {
      // Wait until the callback turn holds SequentialExecutor's permitHeld == true.
      assertThat(callbackEntered.await(5, SECONDS)).isTrue();

      // Release non-last peer top-level scope while callback turn still holds permitHeld == true:
      // under ALLOW_UNSAFE, ExecutionContext runs peer's resolveHandle inline without blocking on
      // the held callback turn.
      releasePeer.countDown();
      StrandsFuture<String> peerFuture = peerFutureRef.get();
      assertThat(peerFuture).isNotNull();
      assertThat(peerFuture.get(5, SECONDS)).isEqualTo("peer-ok");
      assertThat(peerFuture.awaitTermination(Duration.ofSeconds(5))).isTrue();
      assertThat(peerTermDone.await(5, SECONDS)).isTrue();
      assertThat(peerTermListenerSawInt.get()).isFalse();
      assertThat(callbackExited.get()).isFalse();
      assertThat(closeRan.getCount()).isEqualTo(1);

      // Now release V_last (root) while the callback turn still holds permitHeld == true: wait
      // until root's scopeClose has fired (strictly after releaseRoot.await() and immediately
      // before terminateFromLastVirtualThread), then verify V_last parks in WAITING until the
      // callback turn finishes.
      releaseRoot.countDown();
      assertThat(rootScopeClosed.await(5, SECONDS)).isTrue();
      Thread rootVt = rootVtRef.get();
      assertThat(rootVt).isNotNull();
      awaitWaiting(rootVt, callbackError);
      assertThat(closeRan.getCount()).isEqualTo(1);
      assertThat(rootTermDone.getCount()).isEqualTo(1);

      // Releasing callback unparks V_last, which closes Attachment inline on V_last, escalates
      // closeIe to UEH, and scrubs the restored interrupt before running V_last's termination
      // listener.
      releaseCallback.countDown();
      assertThat(rootFuture.get(5, SECONDS)).isEqualTo("root-ok");
      assertThat(rootFuture.awaitTermination(Duration.ofSeconds(5))).isTrue();
      assertThat(rootTermDone.await(5, SECONDS)).isTrue();
      if (callbackError.get() != null) {
        throw new AssertionError("Callback turn failed", callbackError.get());
      }
      assertThat(closeRan.getCount()).isEqualTo(0);
      assertThat(closeThread.get()).isSameInstanceAs(rootVt);
      assertThat(closeRanOnVirtualThread.get()).isTrue();
      assertThat(closeSawCallbackExited.get()).isTrue();
      assertThat(uehCalls.get()).isEqualTo(1);
      assertThat(uehSource.get())
          .isEqualTo(Environment.UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE);
      assertThat(uehCause.get()).isSameInstanceAs(closeIe);
      assertThat(rootTermListenerSawClose.get()).isTrue();
      assertThat(rootTermListenerSawInt.get()).isFalse();

      StrandsInterop.ExecutionTreeHandle treeHandle = treeHandleRef.get();
      assertThat(treeHandle).isNotNull();
      assertThat(treeHandle.tryExecuteOnTaskScheduler(() -> {})).isFalse();
      assertThat(treeHandle.tryRunIndependentTopLevelScope(() -> "late")).isEmpty();
    } finally {
      releasePeer.countDown();
      releaseRoot.countDown();
      releaseCallback.countDown();
      cancelAndAwaitQuietly(peerFutureRef.get());
      cancelAndAwaitQuietly(rootFuture);
    }
  }

  private static void awaitWaiting(
      Thread thread, @Nullable AtomicReference<@Nullable Throwable> workerError) {
    long startNanos = System.nanoTime();
    long timeoutNanos = SECONDS.toNanos(5);
    boolean observedWaiting = false;
    while (thread.isAlive() && (System.nanoTime() - startNanos) < timeoutNanos) {
      if (thread.getState() == Thread.State.WAITING) {
        observedWaiting = true;
        break;
      }
      LockSupport.parkNanos(100_000L);
    }
    if (!observedWaiting && workerError != null && workerError.get() != null) {
      throw new AssertionError("Worker failed before parking", workerError.get());
    }
    assertThat(observedWaiting).isTrue();
  }

  private static void cancelAndAwaitQuietly(@Nullable StrandsFuture<?> future) {
    if (future != null) {
      awaitTerminationUninterruptibly(future, /* assertTerminated= */ false);
    }
  }

  private static void awaitTerminationUninterruptibly(
      StrandsFuture<?> future, boolean assertTerminated) {
    if (!future.isDone()) {
      var _ = future.cancel(true);
    }
    boolean interrupted = false;
    boolean terminated = false;
    long deadline = System.nanoTime() + SECONDS.toNanos(5);
    try {
      while (true) {
        long remainingNanos = deadline - System.nanoTime();
        if (remainingNanos <= 0) {
          break;
        }
        try {
          terminated = future.awaitTermination(Duration.ofNanos(remainingNanos));
          break;
        } catch (InterruptedException e) {
          interrupted = true;
        }
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
    if (assertTerminated) {
      assertThat(terminated).isTrue();
    }
  }
}
