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

import com.google.common.util.concurrent.Uninterruptibles;
import java.nio.channels.spi.AbstractInterruptibleChannel;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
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

  private static void register(ScopeThreadFlock targetFlock, Thread thread) {
    assertThat(targetFlock.tryRegister(thread)).isTrue();
  }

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
  public void tearDown() {
    // Capture and clear any residual interrupt upfront so pool teardown and flock.close() always
    // run cleanly without polluting subsequent test classes in the shared JUnit suite JVM.
    boolean leakedInterrupt = Thread.interrupted();
    boolean allPoolsTerminated = true;
    try {
      for (ExecutorService pool : trackedPools) {
        pool.shutdownNow();
      }
      for (ExecutorService pool : trackedPools) {
        try {
          if (!pool.awaitTermination(5, SECONDS)) {
            allPoolsTerminated = false;
          }
        } catch (InterruptedException e) {
          leakedInterrupt = true;
        }
      }
    } finally {
      trackedPools.clear();
      // Guard close() so a failing test that leaked threadCount does not hang tearDown() and mask
      // the AssertionError behind a test timeout.
      if (flock.threadCount() == 0) {
        flock.close();
      }
    }
    assertThat(allPoolsTerminated).isTrue();
    boolean residualInterrupt = Thread.interrupted();
    assertThat(leakedInterrupt || residualInterrupt).isFalse();
  }

  @Test
  public void singleThread_registerAndUnregister_adjustsCountAndRemovesFromInterruptAll()
      throws Exception {
    CountDownLatch running = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicBoolean wasInterrupted = new AtomicBoolean(false);
    Thread started =
        Thread.ofVirtual()
            .start(() -> {
              running.countDown();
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
      assertThat(running.await(5, SECONDS)).isTrue();
      register(flock, started);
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
        register(flock, thread);
      }

      assertThat(readyLatch.await(5, SECONDS)).isTrue();
      // Match Scope.close()'s shutdown -> interruptAll -> close sequence to prove interruptAll()
      // still interrupts active threads after shutdown().
      flock.shutdown();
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
  public void concurrentRegisterUnregisterAndInterruptAll_highStress_maintainsExactThreadCount()
      throws Exception {
    int numThreads = 20;
    int opsPerThread = 2000;
    ExecutorService executor = newPool(numThreads);
    CountDownLatch readyLatch = new CountDownLatch(numThreads);
    CountDownLatch startLatch = new CountDownLatch(1);
    CountDownLatch doneLatch = new CountDownLatch(numThreads);
    AtomicInteger totalRegistered = new AtomicInteger(0);
    AtomicReference<@Nullable Throwable> errorRef = new AtomicReference<>();

    ScopeThreadFlock stressFlock = new ScopeThreadFlock(Thread.currentThread());
    // Sweep interruptAll() for the whole run so that it overlaps registration and unregistration.
    // The registered threads are never started, so interrupting them does not affect the test.
    AtomicBoolean stopSweeping = new AtomicBoolean(false);
    AtomicInteger sweepsDuringRun = new AtomicInteger(0);
    CountDownLatch sweeperReady = new CountDownLatch(1);
    Thread sweeper =
        startDaemon(
            errorRef,
            () -> {
              sweeperReady.countDown();
              assertThat(startLatch.await(5, SECONDS)).isTrue();
              while (!stopSweeping.get()) {
                stressFlock.interruptAll();
                sweepsDuringRun.incrementAndGet();
                Thread.onSpinWait();
              }
            });
    for (int t = 0; t < numThreads; t++) {
      var _ =
          executor.submit(() -> {
            readyLatch.countDown();
            try {
              assertThat(startLatch.await(5, SECONDS)).isTrue();
              for (int i = 0; i < opsPerThread; i++) {
                Thread thread = Thread.ofVirtual().unstarted(() -> {});
                register(stressFlock, thread);
                totalRegistered.incrementAndGet();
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

    try {
      assertThat(readyLatch.await(5, SECONDS)).isTrue();
      assertThat(sweeperReady.await(5, SECONDS)).isTrue();
      startLatch.countDown();
      assertThat(doneLatch.await(30, SECONDS)).isTrue();
    } finally {
      startLatch.countDown();
      stopSweeping.set(true);
      joinQuietly(sweeper);
    }
    assertTerminated(sweeper);
    rethrowIfPresent(errorRef);
    assertThat(sweepsDuringRun.get()).isGreaterThan(0);
    assertThat(totalRegistered.get()).isEqualTo(numThreads * opsPerThread);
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
    // A non-empty open flock must still report isShutdown() == false.
    assertThat(flock.isShutdown()).isFalse();
    assertThat(flock.isClosed()).isFalse();

    flock.shutdown();
    assertThat(flock.isShutdown()).isTrue();
    assertThat(flock.isClosed()).isFalse();
    // Both fresh and already-registered threads return false (not duplicate ISE) after shutdown.
    assertThat(flock.tryRegister(fresh)).isFalse();
    assertThat(flock.tryRegister(registered)).isFalse();
    assertThat(flock.threadCount()).isEqualTo(1);

    flock.unregister(registered);
    assertThat(flock.threadCount()).isEqualTo(0);
    flock.close();
    flock.close(); // Idempotent.
    assertThat(flock.isShutdown()).isTrue();
    assertThat(flock.isClosed()).isTrue();
    assertThat(flock.tryRegister(fresh)).isFalse();
  }

  @Test
  public void interruptAll_reachesRegisteredThreadThatHasNotStartedYet() throws Exception {
    // Scope registers a thread before starting it, so an interruptAll() that lands in between
    // must still take effect once the thread runs.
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
    try {
      register(flock, t);
      flock.shutdown();
      flock.interruptAll();
      t.start();
      assertThat(latch.await(5, SECONDS)).isTrue();
    } finally {
      flock.unregister(t);
      t.interrupt();
      joinQuietly(t);
    }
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
              register(localFlock, child1);
              register(localFlock, child2);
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
      awaitReady(readyLatch, workerError);
      ScopeThreadFlock localFlock = requireNonNull(flockRef.get());
      awaitParkedOnFlock(ownerThread, localFlock, workerError);

      // While parked in close(): shutdown is set, closed is false, and new registrations fail.
      assertThat(localFlock.isShutdown()).isTrue();
      assertThat(localFlock.isClosed()).isFalse();
      assertThat(localFlock.tryRegister(extra)).isFalse();
      assertThat(localFlock.threadCount()).isEqualTo(2);

      // Interrupt parked owner and wait until it wakes, clears its interrupt flag, and re-parks.
      ownerThread.interrupt();
      awaitParkedOnFlock(ownerThread, localFlock, workerError);
      assertThat(localFlock.isClosed()).isFalse();

      // Decrementing 2 -> 1 must keep close() parked until threadCount hits 0; use a synchronous
      // interrupt barrier to prove ownerThread re-parks after the decrement.
      localFlock.unregister(child1);
      ownerThread.interrupt();
      awaitParkedOnFlock(ownerThread, localFlock, workerError);
      assertThat(localFlock.isClosed()).isFalse();
      assertThat(localFlock.threadCount()).isEqualTo(1);

      // Final 1 -> 0 unregister unblocks close() and preserves the recorded interrupt flag.
      localFlock.unregister(child2);
      joinQuietly(ownerThread);
      rethrowIfPresent(workerError);
      assertTerminated(ownerThread);
      assertThat(ownerInterrupted.get()).isTrue();
      assertThat(localFlock.isClosed()).isTrue();
      // close() waits for registered threads without interrupting them.
      assertThat(child1.isInterrupted()).isFalse();
      assertThat(child2.isInterrupted()).isFalse();
    } finally {
      ScopeThreadFlock localFlock = flockRef.get();
      if (localFlock != null) {
        localFlock.unregister(child1);
        localFlock.unregister(child2);
        localFlock.unregister(extra);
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
      awaitReady(ready, workerError);
      ScopeThreadFlock localFlock = requireNonNull(flockRef.get());
      awaitParkedOnFlock(ownerThread, localFlock, workerError);
      assertThat(localFlock.isShutdown()).isTrue();
      assertThat(localFlock.isClosed()).isFalse();

      localFlock.unregister(child);
      joinQuietly(ownerThread);
      rethrowIfPresent(workerError);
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

    // A pre-interrupted close() also preserves the interrupt when it closes an open, empty flock
    // and when the flock is already closed.
    Thread.currentThread().interrupt();
    try {
      flock.close();
      assertThat(flock.isClosed()).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
      flock.close();
      assertThat(Thread.interrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  @Test
  public void explicitOwner_onlyDesignatedOwnerCanCloseBeforeAndAfterClosed() throws Exception {
    assertNullParam("owner", () -> new ScopeThreadFlock((Thread) null));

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

    // Non-owner threads may still call shutdown() and interruptAll().
    ownedByOther.shutdown();
    ownedByOther.interruptAll();
    assertThat(ownedByOther.isShutdown()).isTrue();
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
  public void tryRegister_andUnregister_validateNullDuplicateIdentityAndIdempotency() {
    Thread thread = Thread.ofVirtual().unstarted(() -> {});
    Thread unregistered = Thread.ofVirtual().unstarted(() -> {});

    assertNullParam("thread", () -> flock.tryRegister(null));
    assertNullParam("thread", () -> flock.unregister(null));
    assertThat(flock.threadCount()).isEqualTo(0);

    // Threads are tracked by identity, so a subclass's hashCode() and equals() are never called.
    Thread hostileThread =
        new Thread("hostile-hash") {
          @Override
          public int hashCode() {
            throw new AssertionError("hashCode() called");
          }

          @Override
          public boolean equals(@Nullable Object obj) {
            throw new AssertionError("equals() called");
          }
        };
    assertThat(flock.tryRegister(hostileThread)).isTrue();
    assertThat(flock.threadCount()).isEqualTo(1);
    assertThrows(IllegalStateException.class, () -> flock.tryRegister(hostileThread));
    flock.unregister(hostileThread);
    assertThat(flock.threadCount()).isEqualTo(0);

    // Happy path and duplicate rejection without leaking threadCount.
    assertThat(flock.tryRegister(thread)).isTrue();
    assertThat(flock.threadCount()).isEqualTo(1);
    IllegalStateException dupEx =
        assertThrows(IllegalStateException.class, () -> flock.tryRegister(thread));
    assertThat(dupEx).hasMessageThat().contains("already registered");
    assertThat(dupEx).hasMessageThat().contains(thread.toString());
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
  public void callerCode_runsOnlyWhileTheFlockIsUsableByOtherThreads() {
    // interrupt() and toString() on a registered thread are code the flock does not control. The
    // flock must not be holding its internal gate while it calls them, or any other thread using
    // the flock would spin until they return.
    AtomicBoolean usableDuringInterrupt = new AtomicBoolean(false);
    AtomicBoolean usableDuringToString = new AtomicBoolean(false);
    Thread probe =
        new Thread("gate-probe") {
          @Override
          public void interrupt() {
            usableDuringInterrupt.set(isUsableFromAnotherThread(flock));
          }

          @Override
          public String toString() {
            usableDuringToString.set(isUsableFromAnotherThread(flock));
            return "gate-probe";
          }
        };
    register(flock, probe);
    try {
      flock.interruptAll();
      assertThat(usableDuringInterrupt.get()).isTrue();

      // The duplicate-registration message is built from the thread's toString().
      assertThrows(IllegalStateException.class, () -> flock.tryRegister(probe));
      assertThat(usableDuringToString.get()).isTrue();
    } finally {
      flock.unregister(probe);
    }
  }

  @Test
  public void tryRegister_racingWithShutdownAndClose_rejectsAndLeavesNoLeakedThreads()
      throws Exception {
    ExecutorService racers = newPool(4);
    for (int round = 0; round < 50; round++) {
      boolean explicitShutdown = (round % 2 == 0);
      CountDownLatch ready = new CountDownLatch(4);
      CountDownLatch go = new CountDownLatch(1);
      CountDownLatch firstRegistered = new CountDownLatch(1);
      CountDownLatch racersDoneLoop = new CountDownLatch(4);
      CountDownLatch checkInterrupted = new CountDownLatch(1);
      List<Future<?>> futures = new ArrayList<>(4);
      AtomicBoolean leakedInterrupt = new AtomicBoolean(false);
      // The owner is a separate thread so that a lost wake-up or a leaked registration fails the
      // bounded join below instead of hanging the test in close().
      AtomicReference<@Nullable ScopeThreadFlock> flockRef = new AtomicReference<>();
      AtomicReference<@Nullable Throwable> ownerError = new AtomicReference<>();
      Thread owner =
          Thread.ofPlatform()
              .daemon(true)
              .unstarted(() ->
                  runCapturing(
                      ownerError,
                      () -> {
                        ScopeThreadFlock ownedFlock = requireNonNull(flockRef.get());
                        if (explicitShutdown) {
                          ownedFlock.shutdown();
                          assertThat(ownedFlock.isShutdown()).isTrue();
                        }
                        ownedFlock.close();
                      }));
      ScopeThreadFlock raceFlock = new ScopeThreadFlock(owner);
      flockRef.set(raceFlock);
      try {
        for (int t = 0; t < 4; t++) {
          futures.add(
              racers.submit(() -> {
                ready.countDown();
                try {
                  assertThat(go.await(5, SECONDS)).isTrue();
                } catch (InterruptedException e) {
                  throw new AssertionError("Interrupted waiting for start latch", e);
                }
                Thread self = Thread.currentThread();
                try {
                  // Keep registering until shutdown/close is observed so tryRegister genuinely
                  // overlaps with shutdown() and close() on every round.
                  boolean rejected = false;
                  long startNanos = System.nanoTime();
                  while (!rejected && (System.nanoTime() - startNanos) < SECONDS.toNanos(5)) {
                    if (!raceFlock.tryRegister(self)) {
                      rejected = true;
                      break;
                    }
                    try {
                      firstRegistered.countDown();
                      assertThat(raceFlock.isClosed()).isFalse();
                    } finally {
                      raceFlock.unregister(self);
                    }
                  }
                  assertThat(rejected).isTrue();
                  // Once one registration has been rejected, every later one must be too. Undo
                  // an unexpected success before failing so the owner's close() cannot hang.
                  boolean registeredAfterRejection = raceFlock.tryRegister(self);
                  if (registeredAfterRejection) {
                    raceFlock.unregister(self);
                  }
                  assertThat(registeredAfterRejection).isFalse();
                } finally {
                  racersDoneLoop.countDown();
                }
                // Wait for owner's post-close interruptAll() so any rejected thread leaked in
                // registeredThreads gets interrupted here.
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
        owner.start();
        joinQuietly(owner);
        rethrowIfPresent(ownerError);
        assertTerminated(owner);
        // Immediately after close() returns, the flock is shut down, closed and empty.
        assertThat(raceFlock.isShutdown()).isTrue();
        assertThat(raceFlock.isClosed()).isTrue();
        assertThat(raceFlock.threadCount()).isEqualTo(0);
        // Wait for all racers to finish post-shutdown tryRegister probes before interruptAll()
        // so any leaked entry inserted during or after close() is guaranteed to be caught.
        assertThat(racersDoneLoop.await(5, SECONDS)).isTrue();
        raceFlock.interruptAll();
      } finally {
        raceFlock.shutdown();
        go.countDown();
        checkInterrupted.countDown();
        if (owner.isAlive()) {
          LockSupport.unpark(owner);
          joinQuietly(owner);
        }
      }
      for (Future<?> f : futures) {
        var _ = f.get(5, SECONDS);
      }
      assertThat(raceFlock.threadCount()).isEqualTo(0);
      assertThat(leakedInterrupt.get()).isFalse();
    }
  }

  @Test
  public void unregister_onlyUnparksOwnerWhenShutdownFlockBecomesEmpty() throws Exception {
    // An open flock going 1 -> 0 must NOT grant an unpark permit to owner.
    assertThat(
            ownerStaysParkedAfter(localFlock -> {
              Thread child = Thread.ofVirtual().unstarted(() -> {});
              register(localFlock, child);
              localFlock.unregister(child);
            }))
        .isTrue();

    // Self-unregistering with count == 0 or INTERRUPT_SEALED must NOT grant a stray unpark permit
    // to the unregistered target thread (kills count < 0 -> count <= 0 / removed != null mutants).
    assertThat(
            ownerStaysParkedAfter(localFlock -> {
              Thread self = Thread.currentThread();
              register(localFlock, self);
              localFlock.unregister(self);
            }))
        .isTrue();
    assertThat(
            ownerStaysParkedAfter(localFlock -> {
              Thread self = Thread.currentThread();
              register(localFlock, self);
              localFlock.sealCurrentThreadInterrupts();
              localFlock.unregister(self);
            }))
        .isTrue();

    // Unregistering a thread that was never registered must not grant one either, even when the
    // flock is shut down and empty.
    assertThat(
            ownerStaysParkedAfter(localFlock -> {
              localFlock.shutdown();
              localFlock.unregister(Thread.ofVirtual().unstarted(() -> {}));
            }))
        .isTrue();

    // Shutdown 2 -> 1 must NOT grant an unpark permit; only shutdown 1 -> 0 unparks owner. Bounded
    // retries tolerate rare spurious LockSupport.park() wakeups without wrapping park() in a loop
    // (which would mask a real stray permit).
    boolean shutdownPhaseParked = false;
    for (int attempt = 0; attempt < 5 && !shutdownPhaseParked; attempt++) {
      CountDownLatch ready = new CountDownLatch(1);
      AtomicBoolean phaseDone = new AtomicBoolean(false);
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
                register(localFlock, child1);
                register(localFlock, child2);
                localFlock.shutdown();
                localFlock.unregister(child1);
                ready.countDown();
                LockSupport.park();
                phaseDone.set(true);
                localFlock.close();
              });
      try {
        awaitReady(ready, workerError);
        awaitCondition(() ->
            ownerThread.getState() == Thread.State.WAITING
                || phaseDone.get()
                || !ownerThread.isAlive());
        if (ownerThread.getState() == Thread.State.WAITING && !phaseDone.get()) {
          shutdownPhaseParked = true;
          ScopeThreadFlock localFlock = requireNonNull(flockRef.get());
          localFlock.unregister(child2);
          joinQuietly(ownerThread);
          rethrowIfPresent(workerError);
          assertTerminated(ownerThread);
          assertThat(phaseDone.get()).isTrue();
          assertThat(localFlock.isClosed()).isTrue();
        }
      } finally {
        ScopeThreadFlock localFlock = flockRef.get();
        if (localFlock != null) {
          localFlock.unregister(child1);
          localFlock.unregister(child2);
        }
        LockSupport.unpark(ownerThread);
        joinQuietly(ownerThread);
      }
      assertTerminated(ownerThread);
      rethrowIfPresent(workerError);
    }
    assertThat(shutdownPhaseParked).isTrue();
  }

  @Test
  public void interruptAll_isolatesSchedulerRejectionAndStillInterruptsRemainingThreads()
      throws Exception {
    RejectingVtScheduler scheduler = new RejectingVtScheduler(newPool(2));
    CountDownLatch bothStarted = new CountDownLatch(2);
    CountDownLatch oneWokeInterrupted = new CountDownLatch(1);
    AtomicInteger wokeInterruptedCount = new AtomicInteger();
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();

    Runnable parkedWorker =
        () ->
            runCapturing(
                workerError,
                () -> {
                  try {
                    bothStarted.countDown();
                    while (!Thread.currentThread().isInterrupted()) {
                      LockSupport.park();
                    }
                    wokeInterruptedCount.incrementAndGet();
                    oneWokeInterrupted.countDown();
                  } finally {
                    var _ = Thread.interrupted();
                    flock.unregister(Thread.currentThread());
                  }
                });

    Thread vt1 = scheduler.newThread(parkedWorker);
    Thread vt2 = scheduler.newThread(parkedWorker);
    register(flock, vt1);
    register(flock, vt2);
    try {
      vt1.start();
      vt2.start();
      awaitReady(bothStarted, workerError);
      // Wait for both virtual threads to reach WAITING with zero active carrier runs so
      // interruptAll() always triggers scheduler.execute() on the caller thread rather than
      // racing with an in-progress unmount.
      scheduler.awaitIdleParked(vt1, workerError);
      scheduler.awaitIdleParked(vt2, workerError);

      // Reject the very first interrupt-triggered resubmission regardless of IdentityHashMap
      // iteration order: interruptAll() must isolate it and still interrupt the second thread.
      scheduler.rejectOnce();
      flock.interruptAll();
      assertThat(scheduler.rejectCount()).isEqualTo(1);
      awaitReady(oneWokeInterrupted, workerError);
      assertThat(wokeInterruptedCount.get()).isEqualTo(1);

      // Resume the captured continuation so the rejected thread completes and unregisters cleanly.
      assertThat(scheduler.resumeRejected()).isTrue();
      flock.close();
      joinQuietly(vt1);
      joinQuietly(vt2);
    } finally {
      scheduler.disableRejectionAndResumeIfPending();
      flock.unregister(vt1);
      flock.unregister(vt2);
      vt1.interrupt();
      vt2.interrupt();
      joinQuietly(vt1);
      joinQuietly(vt2);
    }
    assertTerminated(vt1);
    assertTerminated(vt2);
    rethrowIfPresent(workerError);
    assertThat(wokeInterruptedCount.get()).isEqualTo(2);
    assertThat(flock.isClosed()).isTrue();
  }

  @Test
  public void unregister_isolatesOwnerUnparkSchedulerRejection() throws Exception {
    AtomicReference<@Nullable ScopeThreadFlock> flockRef = new AtomicReference<>();
    AtomicBoolean flockUsableDuringOwnerUnpark = new AtomicBoolean(false);
    RejectingVtScheduler ownerScheduler =
        new RejectingVtScheduler(
            newPool(1),
            () -> {
              ScopeThreadFlock f = flockRef.get();
              if (f != null) {
                flockUsableDuringOwnerUnpark.set(isUsableFromAnotherThread(f));
              }
            });

    Thread child = Thread.ofVirtual().unstarted(() -> {});
    CountDownLatch flockCreated = new CountDownLatch(1);
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();

    Thread ownerVt =
        ownerScheduler.newThread(() ->
            runCapturing(
                workerError,
                () -> {
                  ScopeThreadFlock localFlock = new ScopeThreadFlock(Thread.currentThread());
                  register(localFlock, child);
                  flockRef.set(localFlock);
                  flockCreated.countDown();
                  localFlock.close();
                }));
    try {
      ownerVt.start();
      awaitReady(flockCreated, workerError);
      ScopeThreadFlock localFlock = requireNonNull(flockRef.get());
      awaitParkedOnFlock(ownerVt, localFlock, workerError);
      ownerScheduler.awaitIdleParked(ownerVt, workerError);

      // Unregistering the last thread wakes ownerVt outside the spin-gate; scheduler rejection
      // must be isolated so unregister() returns normally rather than clobbering a caller failure.
      ownerScheduler.rejectAlways();
      localFlock.unregister(child);
      assertThat(ownerScheduler.rejectCount()).isEqualTo(1);
      assertThat(flockUsableDuringOwnerUnpark.get()).isTrue();
      assertThat(localFlock.threadCount()).isEqualTo(0);

      ownerScheduler.disableRejection();
      assertThat(ownerScheduler.resumeRejected()).isTrue();
      joinQuietly(ownerVt);
      assertTerminated(ownerVt);
      rethrowIfPresent(workerError);
      assertThat(localFlock.isClosed()).isTrue();
    } finally {
      ownerScheduler.disableRejection();
      ScopeThreadFlock localFlock = flockRef.get();
      if (localFlock != null) {
        localFlock.unregister(child);
      }
      if (!ownerScheduler.resumeRejected() && ownerVt.isAlive()) {
        LockSupport.unpark(ownerVt);
      }
      joinQuietly(ownerVt);
    }
  }

  @Test
  public void unregister_whenTargetUnparkThrowsOnSealedVt_isolatesAndStillUnparksOwner()
      throws Exception {
    // Kills mutating unparkThreadIsolated(thread) -> LockSupport.unpark(thread) in
    // ScopeThreadFlock.unregister() (and moving it inside the spin-gate): when the last thread is
    // unregistered cross-thread while sealed and draining (-1) in a shut-down flock, target unpark
    // rejection must be isolated so unregister() returns normally and still unparks owner.close().
    AtomicReference<@Nullable ScopeThreadFlock> flockRef = new AtomicReference<>();
    AtomicBoolean flockUsableDuringTargetUnpark = new AtomicBoolean(false);
    RejectingVtScheduler targetScheduler =
        new RejectingVtScheduler(
            newPool(1),
            () -> {
              ScopeThreadFlock f = flockRef.get();
              if (f != null) {
                flockUsableDuringTargetUnpark.set(isUsableFromAnotherThread(f));
              }
            });

    CountDownLatch flockCreated = new CountDownLatch(1);
    CountDownLatch startOwnerClose = new CountDownLatch(1);
    CountDownLatch targetReady = new CountDownLatch(1);
    CountDownLatch blockerEntered = new CountDownLatch(1);
    CountDownLatch releaseBlocker = new CountDownLatch(1);
    CountDownLatch targetSealReturned = new CountDownLatch(1);
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> callerError = new AtomicReference<>();

    class TargetBlockerChannel extends AbstractInterruptibleChannel {
      @Override
      protected void implCloseChannel() {
        blockerEntered.countDown();
        var _ = Uninterruptibles.awaitUninterruptibly(releaseBlocker, Duration.ofSeconds(5));
        throw new RuntimeException("abort-vt-interrupt-before-unpark");
      }

      void runBlocked() {
        begin();
        try {
          targetReady.countDown();
          assertThat(Uninterruptibles.awaitUninterruptibly(blockerEntered, Duration.ofSeconds(5)))
              .isTrue();
          requireNonNull(flockRef.get()).sealCurrentThreadInterrupts();
          targetSealReturned.countDown();
        } finally {
          try {
            end(false);
          } catch (Exception ignored) {
            // AsynchronousCloseException / ClosedByInterruptException expected.
          }
          var _ = Thread.interrupted();
        }
      }
    }

    Thread targetVt =
        targetScheduler.newThread(
            () -> runCapturing(workerError, () -> new TargetBlockerChannel().runBlocked()));
    Thread ownerThread =
        startDaemon(
            workerError,
            () -> {
              ScopeThreadFlock localFlock = new ScopeThreadFlock(Thread.currentThread());
              register(localFlock, targetVt);
              flockRef.set(localFlock);
              flockCreated.countDown();
              assertThat(startOwnerClose.await(5, SECONDS)).isTrue();
              localFlock.close();
            });
    Thread caller = null;
    try {
      awaitReady(flockCreated, workerError);
      ScopeThreadFlock localFlock = requireNonNull(flockRef.get());
      targetVt.start();
      awaitReady(targetReady, workerError);

      caller = startDaemon(callerError, () -> localFlock.interruptIfUnsealed(targetVt));
      awaitReady(blockerEntered, callerError);
      awaitParkedOnFlock(targetVt, localFlock, workerError);
      targetScheduler.awaitIdleParked(targetVt, workerError);

      startOwnerClose.countDown();
      awaitParkedOnFlock(ownerThread, localFlock, workerError);
      assertThat(localFlock.isShutdown()).isTrue();
      assertThat(localFlock.isClosed()).isFalse();

      // Both unparkTarget and unparkOwner are true: target unpark rejection must be isolated
      // outside the spin-gate so unregister() returns normally and still unparks ownerThread.
      targetScheduler.rejectOnce();
      localFlock.unregister(targetVt);
      assertThat(targetScheduler.rejectCount()).isEqualTo(1);
      assertThat(flockUsableDuringTargetUnpark.get()).isTrue();
      assertThat(localFlock.threadCount()).isEqualTo(0);

      joinQuietly(ownerThread);
      assertTerminated(ownerThread);
      assertThat(localFlock.isClosed()).isTrue();

      releaseBlocker.countDown();
      joinQuietly(caller);
      assertTerminated(caller);
      rethrowIfPresent(callerError);

      assertThat(targetScheduler.resumeRejected()).isTrue();
      awaitReady(targetSealReturned, workerError);
      joinQuietly(targetVt);
      assertTerminated(targetVt);
      rethrowIfPresent(workerError);
    } finally {
      targetScheduler.disableRejectionAndResumeIfPending();
      blockerEntered.countDown();
      releaseBlocker.countDown();
      startOwnerClose.countDown();
      ScopeThreadFlock localFlock = flockRef.get();
      if (localFlock != null) {
        localFlock.unregister(targetVt);
      }
      if (caller != null) {
        joinQuietly(caller);
      }
      LockSupport.unpark(ownerThread);
      joinQuietly(ownerThread);
      joinQuietly(targetVt);
    }
  }

  @Test
  public void interruptAll_whenReleaseUnparkThrowsOnSealedVt_isolatesAndInterruptsRemainingThreads()
      throws Exception {
    // Kills mutating unparkThreadIsolated(thread) -> LockSupport.unpark(thread) in
    // ScopeThreadFlock.releaseInFlightInterrupt() (and moving it inside the spin-gate): throwing
    // from BlockerChannel.implCloseChannel() aborts VirtualThread.interrupt() before its own
    // unpark(), leaving releaseInFlightInterrupt() as the sole unpark caller on the sealed VT.
    // Separate per-VT schedulers ensure the second VT can never steal rejectOnce() from firstVt.
    AtomicBoolean blockerThrew = new AtomicBoolean(false);
    AtomicBoolean rejectionObservedAfterBlockerThrow = new AtomicBoolean(false);
    AtomicBoolean flockUsableDuringReleaseUnpark = new AtomicBoolean(false);
    Runnable onReject =
        () -> {
          rejectionObservedAfterBlockerThrow.set(blockerThrew.get());
          flockUsableDuringReleaseUnpark.set(isUsableFromAnotherThread(flock));
        };
    RejectingVtScheduler scheduler1 = new RejectingVtScheduler(newPool(1), onReject);
    RejectingVtScheduler scheduler2 = new RejectingVtScheduler(newPool(1), onReject);
    AtomicBoolean claimedFirst = new AtomicBoolean(false);
    AtomicReference<@Nullable Thread> firstVtRef = new AtomicReference<>();
    CountDownLatch firstEnteredBlocker = new CountDownLatch(1);
    CountDownLatch releaseBlocker = new CountDownLatch(1);
    CountDownLatch firstSealReturned = new CountDownLatch(1);
    CountDownLatch secondInterrupted = new CountDownLatch(1);
    CountDownLatch bothReady = new CountDownLatch(2);
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> callerError = new AtomicReference<>();

    class BlockerChannel extends AbstractInterruptibleChannel {
      private final Thread owner;

      BlockerChannel(Thread owner) {
        this.owner = owner;
      }

      @Override
      protected void implCloseChannel() {
        if (claimedFirst.compareAndSet(false, true)) {
          firstVtRef.set(owner);
          firstEnteredBlocker.countDown();
          var _ = Uninterruptibles.awaitUninterruptibly(releaseBlocker, Duration.ofSeconds(5));
          blockerThrew.set(true);
          throw new RuntimeException("abort-vt-interrupt-before-unpark");
        } else {
          secondInterrupted.countDown();
        }
      }

      void runBlocked() {
        begin();
        try {
          bothReady.countDown();
          assertThat(
                  Uninterruptibles.awaitUninterruptibly(firstEnteredBlocker, Duration.ofSeconds(5)))
              .isTrue();
          if (firstVtRef.get() == owner) {
            flock.sealCurrentThreadInterrupts();
            firstSealReturned.countDown();
          } else {
            assertThat(
                    Uninterruptibles.awaitUninterruptibly(secondInterrupted, Duration.ofSeconds(5)))
                .isTrue();
          }
        } finally {
          try {
            end(false);
          } catch (Exception ignored) {
            // AsynchronousCloseException / ClosedByInterruptException expected.
          }
          var _ = Thread.interrupted();
          flock.unregister(owner);
        }
      }
    }
    Runnable channelWorker =
        () ->
            runCapturing(
                workerError, () -> new BlockerChannel(Thread.currentThread()).runBlocked());

    Thread vt1 = scheduler1.newThread(channelWorker);
    Thread vt2 = scheduler2.newThread(channelWorker);
    Thread caller = null;
    try {
      register(flock, vt1);
      register(flock, vt2);
      vt1.start();
      vt2.start();
      awaitReady(bothReady, workerError);

      caller = startDaemon(callerError, () -> flock.interruptAll());
      awaitReady(firstEnteredBlocker, callerError);
      Thread firstVt = requireNonNull(firstVtRef.get());
      RejectingVtScheduler firstScheduler = (firstVt == vt1) ? scheduler1 : scheduler2;
      awaitParkedOnFlock(firstVt, flock, workerError);
      firstScheduler.awaitIdleParked(firstVt, workerError);
      assertThat(firstSealReturned.getCount()).isEqualTo(1);
      assertThat(secondInterrupted.getCount()).isEqualTo(1);

      // Reject the drain-completion unpark of firstVt on its dedicated scheduler: interruptAll()
      // must isolate the rejection outside the spin-gate and proceed to interrupt the second VT.
      firstScheduler.rejectOnce();
      releaseBlocker.countDown();
      awaitReady(secondInterrupted, callerError);
      joinQuietly(caller);
      assertTerminated(caller);
      rethrowIfPresent(callerError);
      assertThat(firstScheduler.rejectCount()).isEqualTo(1);
      assertThat(rejectionObservedAfterBlockerThrow.get()).isTrue();
      assertThat(flockUsableDuringReleaseUnpark.get()).isTrue();

      assertThat(firstScheduler.resumeRejected()).isTrue();
      awaitReady(firstSealReturned, workerError);
      joinQuietly(vt1);
      joinQuietly(vt2);
      assertTerminated(vt1);
      assertTerminated(vt2);
      rethrowIfPresent(workerError);
    } finally {
      scheduler1.disableRejectionAndResumeIfPending();
      scheduler2.disableRejectionAndResumeIfPending();
      firstEnteredBlocker.countDown();
      releaseBlocker.countDown();
      secondInterrupted.countDown();
      flock.unregister(vt1);
      flock.unregister(vt2);
      if (caller != null) {
        joinQuietly(caller);
      }
      joinQuietly(vt1);
      joinQuietly(vt2);
    }
  }

  @Test
  public void sealCurrentThreadInterrupts_blocksAllInterruptPaths_whileStillJoinedByClose()
      throws Exception {
    CountDownLatch sealedLatch = new CountDownLatch(1);
    CountDownLatch releaseWorker = new CountDownLatch(1);
    AtomicBoolean workerInterrupted = new AtomicBoolean(false);
    AtomicBoolean fastPathPreInterruptPreserved = new AtomicBoolean(false);
    AtomicReference<@Nullable ScopeThreadFlock> flockRef = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> ownerError = new AtomicReference<>();
    CountDownLatch ownerReady = new CountDownLatch(1);
    CountDownLatch startClose = new CountDownLatch(1);

    Thread ownerThread =
        startDaemon(
            ownerError,
            () -> {
              ScopeThreadFlock localFlock = new ScopeThreadFlock(Thread.currentThread());
              flockRef.set(localFlock);
              ownerReady.countDown();
              assertThat(startClose.await(5, SECONDS)).isTrue();
              localFlock.close();
            });

    Thread worker = null;
    try {
      awaitReady(ownerReady, ownerError);
      ScopeThreadFlock localFlock = requireNonNull(flockRef.get());
      worker =
          Thread.ofVirtual()
              .unstarted(() -> {
                try {
                  // Pre-interrupted fast path (0 in-flight) must seal and preserve interrupt bit.
                  Thread.currentThread().interrupt();
                  localFlock.sealCurrentThreadInterrupts();
                  fastPathPreInterruptPreserved.set(Thread.interrupted());
                  // Idempotent repeat call on an already-sealed thread must return immediately.
                  localFlock.sealCurrentThreadInterrupts();
                  sealedLatch.countDown();
                  try {
                    assertThat(releaseWorker.await(5, SECONDS)).isTrue();
                    if (Thread.interrupted()) {
                      workerInterrupted.set(true);
                    }
                  } catch (InterruptedException e) {
                    workerInterrupted.set(true);
                  }
                } catch (Throwable t) {
                  workerError.compareAndSet(null, t);
                } finally {
                  localFlock.unregister(Thread.currentThread());
                }
              });
      register(localFlock, worker);
      worker.start();

      awaitReady(sealedLatch, workerError);
      assertThat(fastPathPreInterruptPreserved.get()).isTrue();
      assertThat(localFlock.threadCount()).isEqualTo(1);

      // Duplicate tryRegister on an already-sealed thread must throw without unsealing it.
      Thread registeredWorker = worker;
      IllegalStateException dup =
          assertThrows(IllegalStateException.class, () -> localFlock.tryRegister(registeredWorker));
      assertThat(dup).hasMessageThat().contains("already registered");

      // Both single-thread and flock-wide interruption must skip the sealed thread.
      localFlock.interruptIfUnsealed(worker);
      localFlock.interruptAll();
      // Calling sealCurrentThreadInterrupts from an unregistered thread must be a safe no-op.
      localFlock.sealCurrentThreadInterrupts();

      // Sealing must NOT unregister the thread: flock.close() must still park until unregister().
      startClose.countDown();
      awaitParkedOnFlock(ownerThread, localFlock, ownerError);
      assertThat(localFlock.threadCount()).isEqualTo(1);

      releaseWorker.countDown();
      joinQuietly(worker);
      joinQuietly(ownerThread);
      assertTerminated(worker);
      assertTerminated(ownerThread);
      rethrowIfPresent(workerError);
      rethrowIfPresent(ownerError);
      assertThat(workerInterrupted.get()).isFalse();
      assertThat(localFlock.isClosed()).isTrue();
    } finally {
      releaseWorker.countDown();
      startClose.countDown();
      if (worker != null) {
        ScopeThreadFlock localFlock = flockRef.get();
        if (localFlock != null) {
          localFlock.unregister(worker);
        }
        joinQuietly(worker);
      }
      joinQuietly(ownerThread);
    }
  }

  @Test
  public void sealCurrentThreadInterrupts_drainsConcurrentInFlightInterrupts_andPreservesInterrupt()
      throws Exception {
    CountDownLatch firstEnteredInterrupt = new CountDownLatch(1);
    CountDownLatch secondEnteredInterrupt = new CountDownLatch(1);
    CountDownLatch releaseFirstInterrupt = new CountDownLatch(1);
    CountDownLatch releaseSecondInterrupt = new CountDownLatch(1);
    CountDownLatch sealReturned = new CountDownLatch(1);
    CountDownLatch releaseTarget = new CountDownLatch(1);
    AtomicInteger crossThreadInterruptCalls = new AtomicInteger(0);
    AtomicInteger selfRestoreInterruptCalls = new AtomicInteger(0);
    AtomicBoolean interruptPreservedAfterSeal = new AtomicBoolean(false);
    AtomicReference<@Nullable Throwable> targetError = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> callerError = new AtomicReference<>();

    Thread target =
        new Thread("seal-drain-target") {
          @Override
          public void interrupt() {
            if (Thread.currentThread() == this) {
              selfRestoreInterruptCalls.incrementAndGet();
              super.interrupt();
              return;
            }
            int call = crossThreadInterruptCalls.incrementAndGet();
            if (call == 1) {
              firstEnteredInterrupt.countDown();
              try {
                var _ = releaseFirstInterrupt.await(5, SECONDS);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              super.interrupt();
            } else if (call == 2) {
              secondEnteredInterrupt.countDown();
              try {
                var _ = releaseSecondInterrupt.await(5, SECONDS);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              // Second interrupt throws without setting the flag so selfRestoreInterruptCalls and
              // interruptPreservedAfterSeal prove finally restored the interrupt from call 1.
              throw new RuntimeException("second-interrupt-boom");
            }
          }

          @Override
          public void run() {
            runCapturing(
                targetError,
                () -> {
                  awaitReady(secondEnteredInterrupt, callerError);
                  flock.sealCurrentThreadInterrupts();
                  interruptPreservedAfterSeal.set(Thread.interrupted());
                  sealReturned.countDown();
                  assertThat(releaseTarget.await(5, SECONDS)).isTrue();
                });
          }
        };
    target.setDaemon(true);

    Thread firstCaller = null;
    Thread secondCaller = null;
    try {
      register(flock, target);
      target.start();

      // Deterministic entry order: caller 1 enters (0 -> 1) via interruptAll(), then caller 2
      // enters (1 -> 2) via interruptIfUnsealed() so throwing-interrupt isolation is directly
      // exercised on interruptIfUnsealed() as well.
      firstCaller = startDaemon(callerError, () -> flock.interruptAll());
      awaitReady(firstEnteredInterrupt, callerError);
      secondCaller = startDaemon(callerError, () -> flock.interruptIfUnsealed(target));
      awaitReady(secondEnteredInterrupt, callerError);

      // Target must park in sealCurrentThreadInterrupts() while both interrupts remain in flight.
      awaitParkedOnFlock(target, flock, targetError);
      assertThat(sealReturned.getCount()).isEqualTo(1);

      // While target is sealed & draining (negative count -2), new interrupt attempts must be
      // rejected without entering target.interrupt() or corrupting the negative count.
      flock.interruptIfUnsealed(target);
      flock.interruptAll();
      assertThat(crossThreadInterruptCalls.get()).isEqualTo(2);

      // Releasing only the first interrupt (-2 -> -1) interrupts target; wait for target to clear
      // the interrupt and genuinely re-park on flock (never rely on stale pre-wakeup WAITING).
      releaseFirstInterrupt.countDown();
      joinQuietly(firstCaller);
      assertTerminated(firstCaller);
      rethrowIfPresent(callerError);
      awaitParkedOnFlock(target, flock, targetError);
      assertThat(sealReturned.getCount()).isEqualTo(1);

      // While draining at -1, further interrupts must still be rejected.
      flock.interruptIfUnsealed(target);
      flock.interruptAll();
      assertThat(crossThreadInterruptCalls.get()).isEqualTo(2);

      // Releasing the second interrupt (-1 -> INTERRUPT_SEALED) drains the slot and unparks target
      // while keeping target registered in the flock for close().
      releaseSecondInterrupt.countDown();
      awaitReady(sealReturned, targetError);
      assertThat(flock.threadCount()).isEqualTo(1);
      assertThat(interruptPreservedAfterSeal.get()).isTrue();
      assertThat(selfRestoreInterruptCalls.get()).isEqualTo(1);

      // Subsequent post-seal interrupt attempts must be skipped.
      flock.interruptAll();
      flock.interruptIfUnsealed(target);
      assertThat(crossThreadInterruptCalls.get()).isEqualTo(2);

      releaseTarget.countDown();
      joinQuietly(target);
      joinQuietly(secondCaller);
      assertTerminated(target);
      assertTerminated(secondCaller);
      rethrowIfPresent(targetError);
      rethrowIfPresent(callerError);
    } finally {
      secondEnteredInterrupt.countDown();
      releaseFirstInterrupt.countDown();
      releaseSecondInterrupt.countDown();
      releaseTarget.countDown();
      flock.unregister(target);
      if (firstCaller != null) {
        joinQuietly(firstCaller);
      }
      if (secondCaller != null) {
        joinQuietly(secondCaller);
      }
      joinQuietly(target);
    }
  }

  @Test
  public void overlappingUnsealedInterrupts_decrementBackToZeroAndRemainInterruptible()
      throws Exception {
    CountDownLatch firstEntered = new CountDownLatch(1);
    CountDownLatch secondEntered = new CountDownLatch(1);
    CountDownLatch releaseFirst = new CountDownLatch(1);
    CountDownLatch releaseSecond = new CountDownLatch(1);
    CountDownLatch startSeal = new CountDownLatch(1);
    CountDownLatch sealReturned = new CountDownLatch(1);
    AtomicInteger calls = new AtomicInteger(0);
    AtomicReference<@Nullable Throwable> targetError = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> callerError = new AtomicReference<>();

    Thread target =
        new Thread("unsealed-multi-decrement") {
          @Override
          public void interrupt() {
            if (Thread.currentThread() == this) {
              super.interrupt();
              return;
            }
            int call = calls.incrementAndGet();
            if (call == 1) {
              firstEntered.countDown();
              try {
                var _ = releaseFirst.await(5, SECONDS);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
            } else if (call == 2) {
              secondEntered.countDown();
              try {
                var _ = releaseSecond.await(5, SECONDS);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
            }
            super.interrupt();
          }

          @Override
          public void run() {
            runCapturing(
                targetError,
                () -> {
                  // Uninterruptible wait until main thread finishes the 2 -> 1 -> 0 + 3rd
                  // interrupt phase, then seal immediately (proving count returned cleanly to 0).
                  assertThat(
                          Uninterruptibles.awaitUninterruptibly(startSeal, Duration.ofSeconds(5)))
                      .isTrue();
                  flock.sealCurrentThreadInterrupts();
                  sealReturned.countDown();
                });
          }
        };
    target.setDaemon(true);

    Thread c1 = null;
    Thread c2 = null;
    try {
      register(flock, target);
      target.start();
      // Enter two overlapping unsealed interrupts: 0 -> 1 -> 2.
      c1 = startDaemon(callerError, () -> flock.interruptIfUnsealed(target));
      awaitReady(firstEntered, callerError);
      c2 = startDaemon(callerError, () -> flock.interruptIfUnsealed(target));
      awaitReady(secondEntered, callerError);

      // Drain 2 -> 1 while c2 stays in-flight, then drain 1 -> 0.
      releaseFirst.countDown();
      joinQuietly(c1);
      assertTerminated(c1);

      releaseSecond.countDown();
      joinQuietly(c2);
      assertTerminated(c2);
      rethrowIfPresent(callerError);
      assertThat(calls.get()).isEqualTo(2);

      // Target must still be unsealed (0) after both finish, even after flock.shutdown().
      flock.shutdown();
      flock.interruptIfUnsealed(target);
      assertThat(calls.get()).isEqualTo(3);

      // Sealing now must see count == 0 and return immediately without parking, and block further
      // interrupts (kills count > 0 -> count > 1 leak mutants).
      startSeal.countDown();
      awaitReady(sealReturned, targetError);
      flock.interruptIfUnsealed(target);
      assertThat(calls.get()).isEqualTo(3);
      joinQuietly(target);
      assertTerminated(target);
      rethrowIfPresent(targetError);

      // Also prove 2 -> 1 decrements to 1 (not 0) so sealing while the 2nd interrupt is still in
      // flight parks until the 2nd interrupt finishes.
      CountDownLatch probeSealDone = new CountDownLatch(1);
      AtomicReference<@Nullable Throwable> sealErr = new AtomicReference<>();
      AtomicReference<@Nullable Throwable> probeCallerErr = new AtomicReference<>();
      ScopeThreadFlock sealFlock = new ScopeThreadFlock(Thread.currentThread());
      CountDownLatch s1 = new CountDownLatch(1);
      CountDownLatch s2 = new CountDownLatch(1);
      CountDownLatch rel1 = new CountDownLatch(1);
      CountDownLatch rel2 = new CountDownLatch(1);
      Thread probeTarget =
          new Thread("probe-2-to-1-seal") {
            private final AtomicInteger n = new AtomicInteger();

            @Override
            public void interrupt() {
              int k = n.incrementAndGet();
              if (k == 1) {
                s1.countDown();
                try {
                  var _ = rel1.await(5, SECONDS);
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                }
              } else if (k == 2) {
                s2.countDown();
                try {
                  var _ = rel2.await(5, SECONDS);
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                }
              }
              super.interrupt();
            }

            @Override
            public void run() {
              runCapturing(
                  sealErr,
                  () -> {
                    sealFlock.sealCurrentThreadInterrupts();
                    probeSealDone.countDown();
                  });
            }
          };
      probeTarget.setDaemon(true);
      Thread p1 = null;
      Thread p2 = null;
      try {
        register(sealFlock, probeTarget);
        p1 = startDaemon(probeCallerErr, () -> sealFlock.interruptIfUnsealed(probeTarget));
        awaitReady(s1, probeCallerErr);
        p2 = startDaemon(probeCallerErr, () -> sealFlock.interruptIfUnsealed(probeTarget));
        awaitReady(s2, probeCallerErr);

        rel1.countDown();
        joinQuietly(p1);
        assertTerminated(p1);
        // Now count is 1 (decremented from 2 -> 1). Starting probeTarget must park on seal.
        probeTarget.start();
        awaitParkedOnFlock(probeTarget, sealFlock, sealErr);
        assertThat(probeSealDone.getCount()).isEqualTo(1);

        rel2.countDown();
        awaitReady(probeSealDone, sealErr);
        joinQuietly(p2);
        joinQuietly(probeTarget);
        assertTerminated(p2);
        assertTerminated(probeTarget);
      } finally {
        rel1.countDown();
        rel2.countDown();
        sealFlock.unregister(probeTarget);
        if (p1 != null) {
          joinQuietly(p1);
        }
        if (p2 != null) {
          joinQuietly(p2);
        }
        joinQuietly(probeTarget);
        if (sealFlock.threadCount() == 0) {
          sealFlock.close();
        }
      }
      rethrowIfPresent(probeCallerErr);
      rethrowIfPresent(sealErr);
    } finally {
      releaseFirst.countDown();
      releaseSecond.countDown();
      startSeal.countDown();
      flock.unregister(target);
      if (c1 != null) {
        joinQuietly(c1);
      }
      if (c2 != null) {
        joinQuietly(c2);
      }
      joinQuietly(target);
    }
  }

  @Test
  public void unregister_whileSealedAndDraining_unparksTargetAndLateReleaseIsNoOp()
      throws Exception {
    CountDownLatch enteredInterrupt = new CountDownLatch(1);
    CountDownLatch releaseInterrupt = new CountDownLatch(1);
    CountDownLatch sealReturned = new CountDownLatch(1);
    CountDownLatch startSecondSeal = new CountDownLatch(1);
    CountDownLatch secondSealReturned = new CountDownLatch(1);
    AtomicBoolean preservedPreInterrupt = new AtomicBoolean(false);
    AtomicReference<@Nullable Throwable> targetError = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> callerError = new AtomicReference<>();

    Thread target =
        new Thread("unregister-while-sealed") {
          @Override
          public void interrupt() {
            if (Thread.currentThread() == this) {
              super.interrupt();
              return;
            }
            enteredInterrupt.countDown();
            try {
              var _ = releaseInterrupt.await(5, SECONDS);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }

          @Override
          public void run() {
            runCapturing(
                targetError,
                () -> {
                  awaitReady(enteredInterrupt, callerError);
                  // Pre-interrupt before entering drain so the drain loop must clear, park cleanly,
                  // and restore the pre-existing interrupt in finally.
                  Thread.currentThread().interrupt();
                  flock.sealCurrentThreadInterrupts();
                  preservedPreInterrupt.set(Thread.interrupted());
                  sealReturned.countDown();
                  assertThat(startSecondSeal.await(5, SECONDS)).isTrue();
                  // After re-register (count == 0) + stale release, seal must return immediately.
                  flock.sealCurrentThreadInterrupts();
                  secondSealReturned.countDown();
                });
          }
        };
    target.setDaemon(true);

    Thread caller = null;
    try {
      register(flock, target);
      target.start();
      caller = startDaemon(callerError, () -> flock.interruptIfUnsealed(target));
      awaitReady(enteredInterrupt, callerError);

      awaitParkedOnFlock(target, flock, targetError);
      assertThat(sealReturned.getCount()).isEqualTo(1);

      // Unregistering while state == -1 must unpark target immediately even while caller stays
      // blocked inside target.interrupt().
      flock.unregister(target);
      awaitReady(sealReturned, targetError);
      assertThat(preservedPreInterrupt.get()).isTrue();
      assertThat(flock.threadCount()).isEqualTo(0);

      // Re-registering with count == 0 before the stale in-flight interrupt releases must NOT
      // corrupt 0 into +1 (kills missing count == 0 guard in decrementInFlightLocked).
      register(flock, target);
      releaseInterrupt.countDown();
      joinQuietly(caller);
      assertTerminated(caller);
      rethrowIfPresent(callerError);
      startSecondSeal.countDown();
      awaitReady(secondSealReturned, targetError);
      flock.unregister(target);
      joinQuietly(target);
      assertTerminated(target);
      rethrowIfPresent(targetError);
      assertThat(flock.threadCount()).isEqualTo(0);
    } finally {
      enteredInterrupt.countDown();
      releaseInterrupt.countDown();
      startSecondSeal.countDown();
      flock.unregister(target);
      if (caller != null) {
        joinQuietly(caller);
      }
      LockSupport.unpark(target);
      joinQuietly(target);
    }
  }

  @Test
  public void interruptAll_whenInterruptThrows_releasesInFlightSlotUnparksSealedAndInterruptsOther()
      throws Exception {
    CountDownLatch enteredFirst = new CountDownLatch(1);
    CountDownLatch releaseThrow = new CountDownLatch(1);
    CountDownLatch sealReturned = new CountDownLatch(1);
    CountDownLatch secondInterrupted = new CountDownLatch(1);
    AtomicBoolean throwFirst = new AtomicBoolean(true);
    AtomicReference<@Nullable Thread> throwingRef = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> targetError = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> callerError = new AtomicReference<>();

    // Both threads share throwFirst CAS so whichever thread IdentityHashMap visits first blocks,
    // seals, and throws, guaranteeing the second thread is always visited strictly after the throw.
    class OrderIndependentThread extends Thread {
      OrderIndependentThread(String name) {
        super(name);
        setDaemon(true);
      }

      @Override
      public void interrupt() {
        if (Thread.currentThread() == this) {
          super.interrupt();
          return;
        }
        if (throwFirst.compareAndSet(true, false)) {
          throwingRef.set(this);
          enteredFirst.countDown();
          try {
            var _ = releaseThrow.await(5, SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          throw new RuntimeException("hostile-interrupt");
        }
        super.interrupt();
        secondInterrupted.countDown();
      }

      @Override
      public void run() {
        runCapturing(
            targetError,
            () -> {
              // Use uninterruptible wait so the non-throwing sibling cannot fail with
              // InterruptedException here if interruptAll() advances to it before OS wakeup.
              assertThat(Uninterruptibles.awaitUninterruptibly(enteredFirst, Duration.ofSeconds(5)))
                  .isTrue();
              if (throwingRef.get() == this) {
                flock.sealCurrentThreadInterrupts();
                // Drain completed without any interrupt arriving; wasInterrupted must remain false.
                assertThat(Thread.currentThread().isInterrupted()).isFalse();
                sealReturned.countDown();
              } else {
                try {
                  var _ = secondInterrupted.await(5, SECONDS);
                } catch (InterruptedException expected) {
                  // Expected: interruptAll() interrupted this sibling after the first thread threw.
                }
              }
            });
      }
    }

    Thread t1 = new OrderIndependentThread("hostile-a");
    Thread t2 = new OrderIndependentThread("hostile-b");
    Thread caller = null;
    try {
      register(flock, t1);
      register(flock, t2);
      t1.start();
      t2.start();

      caller = startDaemon(callerError, () -> flock.interruptAll());
      awaitReady(enteredFirst, callerError);
      Thread throwingTarget = requireNonNull(throwingRef.get());
      awaitParkedOnFlock(throwingTarget, flock, targetError);
      assertThat(sealReturned.getCount()).isEqualTo(1);
      assertThat(secondInterrupted.getCount()).isEqualTo(1);

      releaseThrow.countDown();
      awaitReady(sealReturned, targetError);
      awaitReady(secondInterrupted, callerError);
      joinQuietly(caller);
      joinQuietly(t1);
      joinQuietly(t2);
      assertTerminated(caller);
      assertTerminated(t1);
      assertTerminated(t2);
      rethrowIfPresent(targetError);
      rethrowIfPresent(callerError);
    } finally {
      enteredFirst.countDown();
      secondInterrupted.countDown();
      releaseThrow.countDown();
      flock.unregister(t1);
      flock.unregister(t2);
      if (caller != null) {
        joinQuietly(caller);
      }
      joinQuietly(t1);
      joinQuietly(t2);
    }
  }

  @Test
  public void interruptIfUnsealedAndMixedInterruptAll_respectRegistrationAndSealState()
      throws Exception {
    assertNullParam("thread", () -> flock.interruptIfUnsealed(null));
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();

    // Unregistered thread is untouched by interruptIfUnsealed.
    CountDownLatch unregisteredReady = new CountDownLatch(1);
    CountDownLatch releaseUnregistered = new CountDownLatch(1);
    AtomicBoolean unregisteredInterrupted = new AtomicBoolean(false);
    Thread unregistered =
        Thread.ofVirtual()
            .start(() ->
                runCapturing(
                    workerError,
                    () -> {
                      unregisteredReady.countDown();
                      try {
                        assertThat(releaseUnregistered.await(5, SECONDS)).isTrue();
                        unregisteredInterrupted.set(Thread.interrupted());
                      } catch (InterruptedException e) {
                        unregisteredInterrupted.set(true);
                      }
                    }));

    // Mixed flock: one sealed thread and one unsealed sibling.
    CountDownLatch sealedReady = new CountDownLatch(1);
    CountDownLatch releaseSealed = new CountDownLatch(1);
    AtomicBoolean sealedInterrupted = new AtomicBoolean(false);
    Thread sealedThread =
        Thread.ofVirtual()
            .unstarted(() ->
                runCapturing(
                    workerError,
                    () -> {
                      flock.sealCurrentThreadInterrupts();
                      sealedReady.countDown();
                      try {
                        assertThat(releaseSealed.await(5, SECONDS)).isTrue();
                        sealedInterrupted.set(Thread.interrupted());
                      } catch (InterruptedException e) {
                        sealedInterrupted.set(true);
                      }
                    }));

    CountDownLatch unsealedReady = new CountDownLatch(1);
    CountDownLatch unsealedInterrupted = new CountDownLatch(1);
    Thread unsealedThread =
        Thread.ofVirtual()
            .unstarted(() ->
                runCapturing(
                    workerError,
                    () -> {
                      unsealedReady.countDown();
                      try {
                        Thread.sleep(Duration.ofSeconds(60));
                      } catch (InterruptedException e) {
                        unsealedInterrupted.countDown();
                      }
                    }));

    try {
      awaitReady(unregisteredReady, workerError);
      flock.interruptIfUnsealed(unregistered);

      register(flock, sealedThread);
      register(flock, unsealedThread);
      sealedThread.start();
      unsealedThread.start();
      awaitReady(sealedReady, workerError);
      awaitReady(unsealedReady, workerError);

      flock.interruptIfUnsealed(sealedThread);
      flock.interruptAll();
      assertThat(unsealedInterrupted.await(5, SECONDS)).isTrue();

      releaseUnregistered.countDown();
      releaseSealed.countDown();
      joinQuietly(unregistered);
      joinQuietly(sealedThread);
      joinQuietly(unsealedThread);
      assertTerminated(unregistered);
      assertTerminated(sealedThread);
      assertTerminated(unsealedThread);
      rethrowIfPresent(workerError);
      assertThat(unregisteredInterrupted.get()).isFalse();
      assertThat(sealedInterrupted.get()).isFalse();
    } finally {
      releaseUnregistered.countDown();
      releaseSealed.countDown();
      flock.unregister(sealedThread);
      flock.unregister(unsealedThread);
      unsealedThread.interrupt();
      joinQuietly(unregistered);
      joinQuietly(sealedThread);
      joinQuietly(unsealedThread);
    }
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

  private static void joinQuietly(Thread thread) {
    boolean interrupted = false;
    long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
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

  /** Waits for {@code ready}, surfacing the worker's own failure if it never gets there. */
  private static void awaitReady(
      CountDownLatch ready, AtomicReference<@Nullable Throwable> workerError)
      throws InterruptedException {
    boolean reached = ready.await(5, SECONDS);
    rethrowIfPresent(workerError);
    assertThat(reached).isTrue();
  }

  /**
   * Waits until {@code thread} is parked on {@code flock} (inside {@code close()} or {@code
   * sealCurrentThreadInterrupts()}) with no interrupt pending, i.e. it has consumed any interrupt
   * sent to it and is genuinely blocked rather than looping.
   */
  private static void awaitParkedOnFlock(
      Thread thread, ScopeThreadFlock flock, AtomicReference<@Nullable Throwable> workerError) {
    // Check !isInterrupted() before WAITING so a stale pre-wakeup WAITING state right after
    // thread.interrupt() cannot pair with a later cleared interrupt while thread is still RUNNABLE.
    // Record observation inside the polling loop to avoid post-loop spurious-wakeup TOCTOU flakes.
    AtomicBoolean observedParked = new AtomicBoolean(false);
    awaitCondition(() -> {
      if (!thread.isInterrupted()
          && thread.getState() == Thread.State.WAITING
          && LockSupport.getBlocker(thread) == flock) {
        observedParked.set(true);
        return true;
      }
      return !thread.isAlive();
    });
    rethrowIfPresent(workerError);
    assertThat(observedParked.get()).isTrue();
  }

  private static final class RejectingVtScheduler {
    private final ExecutorService pool;
    private final @Nullable Runnable onReject;
    private final AtomicBoolean rejectOnce = new AtomicBoolean(false);
    private final AtomicBoolean rejectAlways = new AtomicBoolean(false);
    private final AtomicInteger activeCarrierRuns = new AtomicInteger(0);
    private final AtomicInteger rejectCount = new AtomicInteger(0);
    private final AtomicReference<@Nullable Runnable> rejectedContinuation =
        new AtomicReference<>();
    private final ThreadFactory factory;

    RejectingVtScheduler(ExecutorService pool) {
      this(pool, null);
    }

    RejectingVtScheduler(ExecutorService pool, @Nullable Runnable onReject) {
      this.pool = pool;
      this.onReject = onReject;
      Executor scheduler =
          r -> {
            if (rejectAlways.get() || rejectOnce.compareAndSet(true, false)) {
              rejectCount.incrementAndGet();
              rejectedContinuation.set(r);
              if (this.onReject != null) {
                this.onReject.run();
              }
              throw new RejectedExecutionException("scheduler-down");
            }
            activeCarrierRuns.incrementAndGet();
            pool.execute(() -> {
              try {
                r.run();
              } finally {
                activeCarrierRuns.decrementAndGet();
              }
            });
          };
      this.factory = VirtualThreadSupport.taskThreadFactory(scheduler);
    }

    Thread newThread(Runnable task) {
      return factory.newThread(task);
    }

    void rejectOnce() {
      rejectOnce.set(true);
    }

    void rejectAlways() {
      rejectAlways.set(true);
    }

    void disableRejection() {
      rejectOnce.set(false);
      rejectAlways.set(false);
    }

    int rejectCount() {
      return rejectCount.get();
    }

    boolean resumeRejected() {
      Runnable continuation = rejectedContinuation.getAndSet(null);
      if (continuation == null) {
        return false;
      }
      activeCarrierRuns.incrementAndGet();
      pool.execute(() -> {
        try {
          continuation.run();
        } finally {
          activeCarrierRuns.decrementAndGet();
        }
      });
      return true;
    }

    void disableRejectionAndResumeIfPending() {
      disableRejection();
      var _ = resumeRejected();
    }

    void awaitIdleParked(Thread vt, AtomicReference<@Nullable Throwable> workerError) {
      awaitCondition(() ->
          (vt.getState() == Thread.State.WAITING && activeCarrierRuns.get() == 0) || !vt.isAlive());
      rethrowIfPresent(workerError);
      assertThat(vt.getState()).isEqualTo(Thread.State.WAITING);
    }
  }

  /**
   * Returns whether another thread can use {@code flock} right now, which it cannot while the
   * flock's internal gate is held.
   */
  private static boolean isUsableFromAnotherThread(ScopeThreadFlock flock) {
    AtomicBoolean completed = new AtomicBoolean(false);
    AtomicReference<@Nullable Throwable> helperError = new AtomicReference<>();
    Thread helper =
        startDaemon(
            helperError,
            () -> {
              var _ = flock.threadCount();
              completed.set(true);
            });
    joinQuietly(helper);
    rethrowIfPresent(helperError);
    return completed.get() && !helper.isAlive();
  }

  /**
   * Runs {@code flockActions} against a new flock on its owner thread, then reports whether that
   * thread stays parked in a bare {@link LockSupport#park()}, i.e. whether the actions left it no
   * unpark permit.
   *
   * <p>Retries a few times on fresh threads to tolerate rare spurious {@code park()} wakeups
   * without wrapping {@code park()} in a loop (which would mask a real stray permit).
   */
  private static boolean ownerStaysParkedAfter(Consumer<ScopeThreadFlock> flockActions)
      throws InterruptedException {
    for (int attempt = 0; attempt < 5; attempt++) {
      CountDownLatch ready = new CountDownLatch(1);
      AtomicBoolean wokeEarly = new AtomicBoolean(false);
      AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();
      Thread ownerThread =
          startDaemon(
              workerError,
              () -> {
                try {
                  flockActions.accept(new ScopeThreadFlock(Thread.currentThread()));
                } finally {
                  ready.countDown();
                }
                LockSupport.park();
                wokeEarly.set(true);
              });
      boolean parked;
      try {
        awaitReady(ready, workerError);
        awaitCondition(() ->
            ownerThread.getState() == Thread.State.WAITING
                || wokeEarly.get()
                || !ownerThread.isAlive());
        parked = ownerThread.getState() == Thread.State.WAITING && !wokeEarly.get();
      } finally {
        LockSupport.unpark(ownerThread);
        joinQuietly(ownerThread);
      }
      assertTerminated(ownerThread);
      rethrowIfPresent(workerError);
      if (parked) {
        return true;
      }
    }
    return false;
  }

  private static void awaitCondition(BooleanSupplier condition) {
    long startNanos = System.nanoTime();
    long timeoutNanos = SECONDS.toNanos(5);
    while ((System.nanoTime() - startNanos) < timeoutNanos) {
      if (condition.getAsBoolean()) {
        return;
      }
      LockSupport.parkNanos(100_000L);
    }
    assertThat(condition.getAsBoolean()).isTrue();
  }
}
