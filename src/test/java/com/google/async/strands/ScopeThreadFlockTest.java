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
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import org.jspecify.annotations.Nullable;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class ScopeThreadFlockTest {

  private final List<ExecutorService> trackedPools = new ArrayList<>();
  private ScopeThreadFlock flock;

  private ExecutorService newPool(int threads) {
    ExecutorService pool =
        Executors.newFixedThreadPool(
            threads,
            r -> {
              Thread t = new Thread(r, "flock-test-worker");
              t.setDaemon(true);
              return t;
            });
    trackedPools.add(pool);
    return pool;
  }

  @Before
  public void setUp() {
    flock = new ScopeThreadFlock(Thread.currentThread());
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
    // Guard close() so a failing test that leaked threadCount does not hang tearDown() and mask
    // the AssertionError behind a test timeout.
    if (flock.threadCount() == 0) {
      flock.close();
    }
    assertThat(Thread.interrupted()).isFalse();
  }

  @Test
  public void singleThread_registerAndUnregister_adjustsCountAndRemovesFromInterruptAll()
      throws Exception {
    CountDownLatch parked = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicBoolean wasInterrupted = new AtomicBoolean(false);
    Thread started =
        Thread.ofVirtual()
            .start(() -> {
              parked.countDown();
              try {
                var _ = release.await(5, SECONDS);
                if (Thread.interrupted()) {
                  wasInterrupted.set(true);
                }
              } catch (InterruptedException e) {
                wasInterrupted.set(true);
              }
            });
    try {
      assertThat(parked.await(5, SECONDS)).isTrue();
      flock.register(started);
      assertThat(flock.threadCount()).isEqualTo(1);

      flock.unregister(started);
      assertThat(flock.threadCount()).isEqualTo(0);

      // Unregistered thread must no longer be in registeredThreads (untouched by interruptAll and
      // eligible for re-registration).
      flock.interruptAll();
      assertThat(flock.tryRegister(started)).isTrue();
      flock.unregister(started);
      assertThat(flock.threadCount()).isEqualTo(0);
    } finally {
      flock.unregister(started);
      release.countDown();
      joinQuietly(started);
    }
    assertTerminated(started);
    assertThat(wasInterrupted.get()).isFalse();
  }

  @Test
  public void interruptAll_iteratesRegisteredThreads_interruptsAllThreads() throws Exception {
    int threadCount = 10;
    CountDownLatch readyLatch = new CountDownLatch(threadCount);
    CountDownLatch interruptLatch = new CountDownLatch(threadCount);
    List<Thread> threads = new ArrayList<>();

    try {
      for (int i = 0; i < threadCount; i++) {
        Thread thread =
            Thread.ofVirtual()
                .start(() -> {
                  readyLatch.countDown();
                  try {
                    Thread.sleep(Duration.ofSeconds(60));
                  } catch (InterruptedException e) {
                    interruptLatch.countDown();
                  }
                });
        threads.add(thread);
        flock.register(thread);
      }

      assertThat(readyLatch.await(5, SECONDS)).isTrue();
      flock.interruptAll();
      assertThat(interruptLatch.await(5, SECONDS)).isTrue();
    } finally {
      for (Thread thread : threads) {
        flock.unregister(thread);
        thread.interrupt();
        joinQuietly(thread);
      }
    }
    for (Thread thread : threads) {
      assertTerminated(thread);
    }
  }

  @Test
  public void concurrentRegisterAndUnregister_highStress_maintainsExactThreadCount()
      throws Exception {
    int numThreads = 20;
    int opsPerThread = 500;
    ExecutorService executor = newPool(numThreads);
    CountDownLatch readyLatch = new CountDownLatch(numThreads);
    CountDownLatch startLatch = new CountDownLatch(1);
    CountDownLatch doneLatch = new CountDownLatch(numThreads);
    AtomicInteger totalStarted = new AtomicInteger(0);
    AtomicReference<@Nullable Throwable> errorRef = new AtomicReference<>();

    ScopeThreadFlock stressFlock = new ScopeThreadFlock(Thread.currentThread());
    for (int t = 0; t < numThreads; t++) {
      var _ =
          executor.submit(() -> {
            readyLatch.countDown();
            try {
              assertThat(startLatch.await(5, SECONDS)).isTrue();
              for (int i = 0; i < opsPerThread; i++) {
                Thread thread = Thread.ofVirtual().unstarted(() -> {});
                stressFlock.register(thread);
                totalStarted.incrementAndGet();
                stressFlock.unregister(thread);
              }
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              errorRef.compareAndSet(null, e);
            } catch (Throwable tError) {
              errorRef.compareAndSet(null, tError);
            } finally {
              doneLatch.countDown();
            }
          });
    }

    assertThat(readyLatch.await(5, SECONDS)).isTrue();
    startLatch.countDown();
    assertThat(doneLatch.await(15, SECONDS)).isTrue();
    rethrowIfPresent(errorRef);
    assertThat(totalStarted.get()).isEqualTo(numThreads * opsPerThread);
    assertThat(stressFlock.threadCount()).isEqualTo(0);
    stressFlock.close();
    assertThat(stressFlock.isClosed()).isTrue();
  }

  @Test
  public void shutdownAndClose_updateStateFlagsAndRejectRegistrations() {
    assertThat(flock.isShutdown()).isFalse();
    assertThat(flock.isClosed()).isFalse();

    Thread registered = Thread.ofVirtual().unstarted(() -> {});
    Thread fresh = Thread.ofVirtual().unstarted(() -> {});
    assertThat(flock.tryRegister(registered)).isTrue();
    // Non-zero threadCount while open must still report isShutdown() == false (kills state != 0).
    assertThat(flock.isShutdown()).isFalse();
    assertThat(flock.isClosed()).isFalse();

    flock.shutdown();
    assertThat(flock.isShutdown()).isTrue();
    assertThat(flock.isClosed()).isFalse();
    // Both fresh and already-registered threads return false (not duplicate ISE) after shutdown.
    assertThat(flock.tryRegister(fresh)).isFalse();
    assertThat(flock.tryRegister(registered)).isFalse();
    IllegalStateException shutdownEx =
        assertThrows(IllegalStateException.class, () -> flock.register(fresh));
    assertThat(shutdownEx).hasMessageThat().contains("shutdown");
    assertThat(flock.threadCount()).isEqualTo(1);

    flock.unregister(registered);
    flock.close();
    flock.close(); // Idempotent.
    assertThat(flock.isShutdown()).isTrue();
    assertThat(flock.isClosed()).isTrue();
    IllegalStateException closedEx =
        assertThrows(IllegalStateException.class, () -> flock.register(fresh));
    assertThat(closedEx).hasMessageThat().contains("shutdown");
    assertThat(flock.tryRegister(fresh)).isFalse();
  }

  @Test
  public void rawVirtualThread_interruptBeforeStart_immediatelyInterruptsBlockingCall()
      throws Exception {
    CountDownLatch latch = new CountDownLatch(1);
    AtomicBoolean threwInterrupted = new AtomicBoolean(false);
    Thread t =
        Thread.ofVirtual()
            .unstarted(() -> {
              try {
                Thread.sleep(Duration.ofSeconds(60));
              } catch (InterruptedException e) {
                threwInterrupted.set(true);
                latch.countDown();
              }
            });
    t.interrupt();
    t.start();
    assertThat(latch.await(5, SECONDS)).isTrue();
    joinQuietly(t);
    assertTerminated(t);
    assertThat(threwInterrupted.get()).isTrue();
  }

  @Test
  public void close_interruptedSpuriousUnparkAndMultipleThreads_waitsAndPreservesInterrupt()
      throws Exception {
    CountDownLatch readyLatch = new CountDownLatch(1);
    AtomicBoolean ownerInterrupted = new AtomicBoolean(false);
    AtomicReference<@Nullable ScopeThreadFlock> flockRef = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();

    Thread child1 = Thread.ofVirtual().unstarted(() -> {});
    Thread child2 = Thread.ofVirtual().unstarted(() -> {});
    Thread extra = Thread.ofVirtual().unstarted(() -> {});

    Thread ownerThread =
        startDaemon(
            workerError,
            () -> {
              ScopeThreadFlock localFlock = new ScopeThreadFlock(Thread.currentThread());
              flockRef.set(localFlock);
              localFlock.register(child1);
              localFlock.register(child2);
              // Pre-grant a permit so the first park() inside close() returns immediately without
              // blocking; reaching WAITING below proves close() loops and re-parks on non-interrupt
              // wakeups.
              LockSupport.unpark(Thread.currentThread());
              readyLatch.countDown();
              // Enters close() without prior shutdown(); must set shutdown and park until both
              // children unregister.
              localFlock.close();
              ownerInterrupted.set(Thread.interrupted());
            });

    try {
      assertThat(readyLatch.await(5, SECONDS)).isTrue();
      ScopeThreadFlock localFlock = requireNonNull(flockRef.get());
      awaitWaiting(ownerThread);

      // While parked in close(): shutdown is set, closed is false, and new registrations fail.
      assertThat(localFlock.isShutdown()).isTrue();
      assertThat(localFlock.isClosed()).isFalse();
      assertThat(localFlock.tryRegister(extra)).isFalse();
      assertThat(localFlock.threadCount()).isEqualTo(2);

      // Interrupt parked owner and wait until it wakes, clears its interrupt flag, and re-parks.
      ownerThread.interrupt();
      awaitCondition(
          () -> !ownerThread.isInterrupted() && ownerThread.getState() == Thread.State.WAITING);
      assertThat(ownerThread.isAlive()).isTrue();
      assertThat(localFlock.isClosed()).isFalse();

      // Spurious unpark and 2 -> 1 decrement must keep close() parked until threadCount hits 0.
      LockSupport.unpark(ownerThread);
      localFlock.unregister(child1);
      awaitWaiting(ownerThread);
      assertThat(ownerThread.isAlive()).isTrue();
      assertThat(localFlock.isClosed()).isFalse();
      assertThat(localFlock.threadCount()).isEqualTo(1);

      // Final 1 -> 0 unregister unblocks close() and preserves the recorded interrupt flag.
      localFlock.unregister(child2);
      joinQuietly(ownerThread);
      assertTerminated(ownerThread);
      assertThat(ownerInterrupted.get()).isTrue();
      assertThat(localFlock.isClosed()).isTrue();
    } finally {
      ScopeThreadFlock localFlock = flockRef.get();
      if (localFlock != null) {
        localFlock.unregister(child1);
        localFlock.unregister(child2);
      }
      joinQuietly(ownerThread);
    }
    rethrowIfPresent(workerError);
  }

  @Test
  public void close_preInterruptedOwner_waitsForThreadsAndPreservesInterrupt() throws Exception {
    CountDownLatch ready = new CountDownLatch(1);
    AtomicBoolean interruptPreserved = new AtomicBoolean(false);
    AtomicReference<@Nullable ScopeThreadFlock> flockRef = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();
    Thread child = Thread.ofVirtual().unstarted(() -> {});

    Thread ownerThread =
        startDaemon(
            workerError,
            () -> {
              try (ScopeThreadFlock localFlock = new ScopeThreadFlock(Thread.currentThread())) {
                flockRef.set(localFlock);
                assertThat(localFlock.tryRegister(child)).isTrue();
                Thread.currentThread().interrupt();
                ready.countDown();
              }
              interruptPreserved.set(Thread.interrupted());
            });

    try {
      assertThat(ready.await(5, SECONDS)).isTrue();
      ScopeThreadFlock localFlock = requireNonNull(flockRef.get());
      awaitWaiting(ownerThread);
      assertThat(ownerThread.isAlive()).isTrue();
      assertThat(localFlock.isShutdown()).isTrue();
      assertThat(localFlock.isClosed()).isFalse();

      localFlock.unregister(child);
      joinQuietly(ownerThread);
      assertTerminated(ownerThread);
      assertThat(interruptPreserved.get()).isTrue();
      assertThat(localFlock.isClosed()).isTrue();
    } finally {
      ScopeThreadFlock localFlock = flockRef.get();
      if (localFlock != null) {
        localFlock.unregister(child);
      }
      joinQuietly(ownerThread);
    }
    rethrowIfPresent(workerError);
  }

  @Test
  public void interruptAll_concurrentWithPushThread_interruptsAllThreadsWithoutNPE()
      throws Exception {
    int numThreads = 50;
    CountDownLatch goLatch = new CountDownLatch(1);
    CountDownLatch readyLatch = new CountDownLatch(numThreads);
    CountDownLatch interruptedLatch = new CountDownLatch(numThreads);
    AtomicBoolean pusherDone = new AtomicBoolean(false);
    AtomicReference<@Nullable Throwable> pusherError = new AtomicReference<>();
    List<Thread> threads = new ArrayList<>();

    for (int i = 0; i < numThreads; i++) {
      Thread thread =
          Thread.ofVirtual()
              .start(() -> {
                readyLatch.countDown();
                try {
                  Thread.sleep(Duration.ofSeconds(60));
                } catch (InterruptedException e) {
                  interruptedLatch.countDown();
                }
              });
      threads.add(thread);
    }

    Thread pusher =
        Thread.ofVirtual()
            .start(() ->
                runCapturing(
                    pusherError,
                    () -> {
                      try {
                        assertThat(goLatch.await(5, SECONDS)).isTrue();
                        for (Thread t : threads) {
                          flock.register(t);
                        }
                      } finally {
                        pusherDone.set(true);
                      }
                    }));

    try {
      assertThat(readyLatch.await(5, SECONDS)).isTrue();
      goLatch.countDown();
      long startNanos = System.nanoTime();
      long timeoutNanos = SECONDS.toNanos(5);
      while (!pusherDone.get() && (System.nanoTime() - startNanos) < timeoutNanos) {
        flock.interruptAll();
        Thread.onSpinWait();
      }
      assertThat(pusherDone.get()).isTrue();
      joinQuietly(pusher);
      // Final interruptAll() covers any threads registered after the last concurrent sweep.
      flock.interruptAll();
      assertThat(interruptedLatch.await(5, SECONDS)).isTrue();
    } finally {
      goLatch.countDown();
      joinQuietly(pusher);
      for (Thread t : threads) {
        flock.unregister(t);
        t.interrupt();
        joinQuietly(t);
      }
    }
    assertTerminated(pusher);
    for (Thread t : threads) {
      assertTerminated(t);
    }
    rethrowIfPresent(pusherError);
  }

  @Test
  public void explicitOwner_onlyDesignatedOwnerCanCloseBeforeAndAfterClosed() throws Exception {
    NullPointerException npe =
        assertThrows(NullPointerException.class, () -> new ScopeThreadFlock((Thread) null));
    assertThat(npe).hasMessageThat().contains("owner");

    AtomicReference<@Nullable ScopeThreadFlock> flockRef = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> ownerError = new AtomicReference<>();
    Thread designatedOwner =
        Thread.ofPlatform()
            .daemon(true)
            .unstarted(
                () -> runCapturing(ownerError, () -> requireNonNull(flockRef.get()).close()));
    ScopeThreadFlock ownedByOther = new ScopeThreadFlock(designatedOwner);
    flockRef.set(ownedByOther);

    // Non-owner rejected before close without flipping shutdown or closed.
    IllegalStateException preCloseEx =
        assertThrows(IllegalStateException.class, ownedByOther::close);
    assertThat(preCloseEx).hasMessageThat().contains("owner");
    assertThat(ownedByOther.isShutdown()).isFalse();
    assertThat(ownedByOther.isClosed()).isFalse();

    designatedOwner.start();
    joinQuietly(designatedOwner);
    assertTerminated(designatedOwner);
    rethrowIfPresent(ownerError);
    assertThat(ownedByOther.isClosed()).isTrue();

    // Non-owner still rejected after close (owner confinement runs before closed fast-path).
    IllegalStateException postCloseEx =
        assertThrows(IllegalStateException.class, ownedByOther::close);
    assertThat(postCloseEx).hasMessageThat().contains("owner");
  }

  @Test
  public void tryRegister_andUnregister_validateNullDuplicateAddFailureAndIdempotency() {
    Thread thread = Thread.ofVirtual().unstarted(() -> {});
    Thread unregistered = Thread.ofVirtual().unstarted(() -> {});

    assertNullParam("thread", () -> flock.tryRegister(null));
    assertNullParam("thread", () -> flock.register(null));
    assertNullParam("thread", () -> flock.unregister(null));
    assertThat(flock.threadCount()).isEqualTo(0);

    // Throwing hashCode() during registeredThreads.add() must roll back threadCount cleanly.
    RuntimeException hashBoom = new RuntimeException("hostile-hashCode");
    Thread hostileThread =
        new Thread("hostile-hash") {
          @Override
          public int hashCode() {
            throw hashBoom;
          }
        };
    assertThat(assertThrows(RuntimeException.class, () -> flock.tryRegister(hostileThread)))
        .isSameInstanceAs(hashBoom);
    assertThat(flock.threadCount()).isEqualTo(0);

    // Happy path and duplicate rejection without leaking threadCount.
    assertThat(flock.tryRegister(thread)).isTrue();
    assertThat(flock.threadCount()).isEqualTo(1);
    IllegalStateException dupEx =
        assertThrows(IllegalStateException.class, () -> flock.tryRegister(thread));
    assertThat(dupEx).hasMessageThat().contains("already registered");
    assertThat(flock.threadCount()).isEqualTo(1);

    // Unregistered and double unregister are safe no-ops.
    flock.unregister(unregistered);
    assertThat(flock.threadCount()).isEqualTo(1);
    flock.unregister(thread);
    assertThat(flock.threadCount()).isEqualTo(0);
    flock.unregister(thread);
    assertThat(flock.threadCount()).isEqualTo(0);

    // Null still throws NPE after shutdown and close.
    flock.shutdown();
    assertNullParam("thread", () -> flock.tryRegister(null));
    flock.close();
    assertNullParam("thread", () -> flock.tryRegister(null));
  }

  @Test
  public void tryRegister_shutdownDuringSetInsert_deterministicallyRollsBackAndUnparksClose()
      throws Exception {
    CountDownLatch inAdd = new CountDownLatch(1);
    CountDownLatch proceedAdd = new CountDownLatch(1);
    CountDownLatch probeParked = new CountDownLatch(1);
    CountDownLatch releaseProbe = new CountDownLatch(1);
    AtomicBoolean blockedOnce = new AtomicBoolean(false);
    AtomicBoolean probeInterrupted = new AtomicBoolean(false);
    AtomicBoolean tryRegisterResult = new AtomicBoolean(true);
    AtomicReference<@Nullable ScopeThreadFlock> flockRef = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();

    Thread probeThread =
        new Thread("rollback-probe") {
          @Override
          public int hashCode() {
            if (blockedOnce.compareAndSet(false, true)) {
              inAdd.countDown();
              try {
                assertThat(proceedAdd.await(5, SECONDS)).isTrue();
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                workerError.compareAndSet(null, e);
              }
            }
            return super.hashCode();
          }

          @Override
          public void run() {
            probeParked.countDown();
            try {
              var _ = releaseProbe.await(5, SECONDS);
              if (Thread.interrupted()) {
                probeInterrupted.set(true);
              }
            } catch (InterruptedException e) {
              probeInterrupted.set(true);
            }
          }
        };
    probeThread.setDaemon(true);
    probeThread.start();

    CountDownLatch ownerReady = new CountDownLatch(1);
    CountDownLatch startClose = new CountDownLatch(1);
    Thread ownerThread =
        startDaemon(
            workerError,
            () -> {
              flockRef.set(new ScopeThreadFlock(Thread.currentThread()));
              ownerReady.countDown();
              assertThat(startClose.await(5, SECONDS)).isTrue();
              requireNonNull(flockRef.get()).close();
            });
    Thread racerThread = null;
    try {
      assertThat(probeParked.await(5, SECONDS)).isTrue();
      assertThat(ownerReady.await(5, SECONDS)).isTrue();
      ScopeThreadFlock targetFlock = requireNonNull(flockRef.get());

      racerThread =
          startDaemon(
              workerError, () -> tryRegisterResult.set(targetFlock.tryRegister(probeThread)));

      // Pause racer inside registeredThreads.add() AFTER CAS incremented threadCount to 1.
      assertThat(inAdd.await(5, SECONDS)).isTrue();
      assertThat(targetFlock.threadCount()).isEqualTo(1);

      // Owner enters close(), sets SHUTDOWN_BIT, sees threadCount == 1, and parks in WAITING.
      startClose.countDown();
      awaitWaiting(ownerThread);
      assertThat(targetFlock.isShutdown()).isTrue();
      assertThat(targetFlock.isClosed()).isFalse();

      // Release racer: post-insert SHUTDOWN_BIT check must return false, remove probeThread from
      // registeredThreads, decrement threadCount to 0, and unpark ownerThread.
      proceedAdd.countDown();
      joinQuietly(racerThread);
      joinQuietly(ownerThread);
      assertTerminated(racerThread);
      assertTerminated(ownerThread);
      assertThat(tryRegisterResult.get()).isFalse();
      assertThat(targetFlock.isClosed()).isTrue();
      assertThat(targetFlock.threadCount()).isEqualTo(0);

      // Post-close interruptAll() must leave probeThread untouched (proving rollback removed it).
      targetFlock.interruptAll();
      releaseProbe.countDown();
      joinQuietly(probeThread);
      assertTerminated(probeThread);
      assertThat(probeInterrupted.get()).isFalse();
    } finally {
      startClose.countDown();
      proceedAdd.countDown();
      releaseProbe.countDown();
      if (racerThread != null) {
        joinQuietly(racerThread);
      }
      joinQuietly(ownerThread);
      joinQuietly(probeThread);
    }
    rethrowIfPresent(workerError);
  }

  @Test
  public void tryRegister_racingWithShutdownAndClose_rollsBackAndLeavesNoLeakedThreads()
      throws Exception {
    ExecutorService racers = newPool(4);
    for (int round = 0; round < 50; round++) {
      boolean explicitShutdown = (round % 2 == 0);
      CountDownLatch ready = new CountDownLatch(4);
      CountDownLatch go = new CountDownLatch(1);
      CountDownLatch firstRegistered = new CountDownLatch(1);
      CountDownLatch checkInterrupted = new CountDownLatch(1);
      List<Future<?>> futures = new ArrayList<>(4);
      AtomicBoolean leakedInterrupt = new AtomicBoolean(false);
      ScopeThreadFlock raceFlock = new ScopeThreadFlock(Thread.currentThread());
      try {
        try (raceFlock) {
          for (int t = 0; t < 4; t++) {
            futures.add(
                racers.submit(() -> {
                  ready.countDown();
                  try {
                    assertThat(go.await(5, SECONDS)).isTrue();
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                  }
                  Thread self = Thread.currentThread();
                  for (int i = 0; i < 40; i++) {
                    if (raceFlock.tryRegister(self)) {
                      try {
                        firstRegistered.countDown();
                        assertThat(raceFlock.isClosed()).isFalse();
                      } finally {
                        raceFlock.unregister(self);
                      }
                    }
                  }
                  // Wait for owner's post-close interruptAll() so any rolled-back thread leaked
                  // in registeredThreads gets interrupted here.
                  try {
                    assertThat(checkInterrupted.await(5, SECONDS)).isTrue();
                    if (Thread.interrupted()) {
                      leakedInterrupt.set(true);
                    }
                  } catch (InterruptedException e) {
                    leakedInterrupt.set(true);
                  }
                }));
          }
          assertThat(ready.await(5, SECONDS)).isTrue();
          go.countDown();
          assertThat(firstRegistered.await(5, SECONDS)).isTrue();
          if (explicitShutdown) {
            raceFlock.shutdown();
          }
        }
        // Immediately after close() returns (even while racers may still be calling tryRegister),
        // packed SHUTDOWN_BIT guarantees threadCount stays 0 and interruptAll() touches nothing.
        assertThat(raceFlock.isClosed()).isTrue();
        assertThat(raceFlock.threadCount()).isEqualTo(0);
        raceFlock.interruptAll();
      } finally {
        checkInterrupted.countDown();
      }
      for (Future<?> f : futures) {
        var _ = f.get(5, SECONDS);
      }
      assertThat(raceFlock.threadCount()).isEqualTo(0);
      assertThat(leakedInterrupt.get()).isFalse();
    }
  }

  @Test
  public void decrementThreadCount_onlyUnparksOwnerWhenShutdownReachesZero() throws Exception {
    CountDownLatch openPhaseReady = new CountDownLatch(1);
    CountDownLatch shutdownPhaseReady = new CountDownLatch(1);
    AtomicBoolean openPhaseDone = new AtomicBoolean(false);
    AtomicBoolean shutdownPhaseDone = new AtomicBoolean(false);
    AtomicReference<@Nullable ScopeThreadFlock> flockRef = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();
    Thread child1 = Thread.ofVirtual().unstarted(() -> {});
    Thread child2 = Thread.ofVirtual().unstarted(() -> {});

    Thread ownerThread =
        startDaemon(
            workerError,
            () -> {
              ScopeThreadFlock localFlock = new ScopeThreadFlock(Thread.currentThread());
              flockRef.set(localFlock);

              // Open-flock 1 -> 0 must NOT grant an unpark permit to owner.
              localFlock.register(child1);
              localFlock.unregister(child1);
              openPhaseReady.countDown();
              LockSupport.park();
              openPhaseDone.set(true);

              // Shutdown 2 -> 1 must NOT grant an unpark permit; only shutdown 1 -> 0 unparks.
              localFlock.register(child1);
              localFlock.register(child2);
              localFlock.shutdown();
              localFlock.unregister(child1);
              shutdownPhaseReady.countDown();
              LockSupport.park();
              shutdownPhaseDone.set(true);
              localFlock.close();
            });

    try {
      assertThat(openPhaseReady.await(5, SECONDS)).isTrue();
      awaitCondition(() -> ownerThread.getState() == Thread.State.WAITING || openPhaseDone.get());
      assertThat(ownerThread.getState()).isEqualTo(Thread.State.WAITING);
      assertThat(openPhaseDone.get()).isFalse();
      LockSupport.unpark(ownerThread);

      assertThat(shutdownPhaseReady.await(5, SECONDS)).isTrue();
      awaitCondition(
          () -> ownerThread.getState() == Thread.State.WAITING || shutdownPhaseDone.get());
      assertThat(ownerThread.getState()).isEqualTo(Thread.State.WAITING);
      assertThat(shutdownPhaseDone.get()).isFalse();

      ScopeThreadFlock localFlock = requireNonNull(flockRef.get());
      localFlock.unregister(child2);
      joinQuietly(ownerThread);
      assertTerminated(ownerThread);
      assertThat(shutdownPhaseDone.get()).isTrue();
      assertThat(localFlock.isClosed()).isTrue();
    } finally {
      ScopeThreadFlock localFlock = flockRef.get();
      if (localFlock != null) {
        localFlock.unregister(child1);
        localFlock.unregister(child2);
      }
      LockSupport.unpark(ownerThread);
      joinQuietly(ownerThread);
    }
    rethrowIfPresent(workerError);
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

  private static void awaitWaiting(Thread thread) {
    awaitCondition(() -> thread.getState() == Thread.State.WAITING);
    assertThat(thread.getState()).isEqualTo(Thread.State.WAITING);
  }

  private static void awaitCondition(BooleanSupplier condition) {
    long startNanos = System.nanoTime();
    long timeoutNanos = SECONDS.toNanos(5);
    while (!condition.getAsBoolean() && (System.nanoTime() - startNanos) < timeoutNanos) {
      LockSupport.parkNanos(100_000L);
    }
    assertThat(condition.getAsBoolean()).isTrue();
  }
}
