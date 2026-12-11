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
    Thread sweeper =
        startDaemon(
            errorRef,
            () -> {
              while (!stopSweeping.get()) {
                stressFlock.interruptAll();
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
                stressFlock.register(thread);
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
      startLatch.countDown();
      assertThat(doneLatch.await(30, SECONDS)).isTrue();
    } finally {
      stopSweeping.set(true);
      joinQuietly(sweeper);
    }
    assertTerminated(sweeper);
    rethrowIfPresent(errorRef);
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
    IllegalStateException shutdownEx =
        assertThrows(IllegalStateException.class, () -> flock.register(fresh));
    assertThat(shutdownEx).hasMessageThat().contains("shutdown");
    assertThat(flock.threadCount()).isEqualTo(1);

    flock.unregister(registered);
    assertThat(flock.threadCount()).isEqualTo(0);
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
      flock.register(t);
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
      awaitReady(readyLatch, workerError);
      ScopeThreadFlock localFlock = requireNonNull(flockRef.get());
      awaitParkedInClose(ownerThread, localFlock, workerError);

      // While parked in close(): shutdown is set, closed is false, and new registrations fail.
      assertThat(localFlock.isShutdown()).isTrue();
      assertThat(localFlock.isClosed()).isFalse();
      assertThat(localFlock.tryRegister(extra)).isFalse();
      assertThat(localFlock.threadCount()).isEqualTo(2);

      // Interrupt parked owner and wait until it wakes, clears its interrupt flag, and re-parks.
      ownerThread.interrupt();
      awaitParkedInClose(ownerThread, localFlock, workerError);
      assertThat(localFlock.isClosed()).isFalse();

      // Decrementing 2 -> 1 must keep close() parked until threadCount hits 0; use a synchronous
      // interrupt barrier to prove ownerThread re-parks after the decrement.
      localFlock.unregister(child1);
      ownerThread.interrupt();
      awaitParkedInClose(ownerThread, localFlock, workerError);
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
      awaitParkedInClose(ownerThread, localFlock, workerError);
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
  public void interruptAll_concurrentWithRegister_interruptsEveryRegisteredThread()
      throws Exception {
    int numThreads = 50;
    CountDownLatch goLatch = new CountDownLatch(1);
    CountDownLatch readyLatch = new CountDownLatch(numThreads);
    CountDownLatch interruptedLatch = new CountDownLatch(numThreads);
    AtomicBoolean registrarDone = new AtomicBoolean(false);
    AtomicReference<@Nullable Throwable> registrarError = new AtomicReference<>();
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

    Thread registrar =
        Thread.ofVirtual()
            .start(() ->
                runCapturing(
                    registrarError,
                    () -> {
                      try {
                        assertThat(goLatch.await(5, SECONDS)).isTrue();
                        for (Thread t : threads) {
                          flock.register(t);
                        }
                      } finally {
                        registrarDone.set(true);
                      }
                    }));

    try {
      assertThat(readyLatch.await(5, SECONDS)).isTrue();
      goLatch.countDown();
      long startNanos = System.nanoTime();
      long timeoutNanos = SECONDS.toNanos(5);
      while (!registrarDone.get() && (System.nanoTime() - startNanos) < timeoutNanos) {
        flock.interruptAll();
        Thread.onSpinWait();
      }
      assertThat(registrarDone.get()).isTrue();
      joinQuietly(registrar);
      rethrowIfPresent(registrarError);
      // Final interruptAll() covers any threads registered after the last concurrent sweep.
      flock.interruptAll();
      assertThat(interruptedLatch.await(5, SECONDS)).isTrue();
    } finally {
      goLatch.countDown();
      joinQuietly(registrar);
      for (Thread t : threads) {
        flock.unregister(t);
        t.interrupt();
        joinQuietly(t);
      }
    }
    assertTerminated(registrar);
    for (Thread t : threads) {
      assertTerminated(t);
    }
    rethrowIfPresent(registrarError);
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
    assertNullParam("thread", () -> flock.register(null));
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
    flock.register(probe);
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
              .unstarted(
                  () ->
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
            ownerStaysParkedAfter(
                localFlock -> {
                  Thread child = Thread.ofVirtual().unstarted(() -> {});
                  localFlock.register(child);
                  localFlock.unregister(child);
                }))
        .isTrue();

    // Unregistering a thread that was never registered must not grant one either, even when the
    // flock is shut down and empty.
    assertThat(
            ownerStaysParkedAfter(
                localFlock -> {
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
                localFlock.register(child1);
                localFlock.register(child2);
                localFlock.shutdown();
                localFlock.unregister(child1);
                ready.countDown();
                LockSupport.park();
                phaseDone.set(true);
                localFlock.close();
              });
      try {
        awaitReady(ready, workerError);
        awaitCondition(
            () ->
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
    ExecutorService pool = newPool(2);
    AtomicBoolean rejectNext = new AtomicBoolean(false);
    AtomicInteger submittedRuns = new AtomicInteger();
    AtomicInteger rejectCount = new AtomicInteger();
    CountDownLatch bothUnmounted = new CountDownLatch(2);
    AtomicReference<@Nullable Runnable> rejectedContinuation = new AtomicReference<>();
    Executor scheduler =
        r -> {
          if (rejectNext.compareAndSet(true, false)) {
            rejectCount.incrementAndGet();
            rejectedContinuation.set(r);
            throw new RejectedExecutionException("scheduler-down");
          }
          int runIndex = submittedRuns.incrementAndGet();
          pool.execute(() -> {
            try {
              r.run();
            } finally {
              if (runIndex <= 2) {
                bothUnmounted.countDown();
              }
            }
          });
        };
    ThreadFactory vtFactory = VirtualThreadSupport.taskThreadFactory(scheduler);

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

    Thread vt1 = vtFactory.newThread(parkedWorker);
    Thread vt2 = vtFactory.newThread(parkedWorker);
    assertThat(flock.tryRegister(vt1)).isTrue();
    assertThat(flock.tryRegister(vt2)).isTrue();
    try {
      vt1.start();
      vt2.start();
      awaitReady(bothStarted, workerError);
      // Wait for both initial continuations to finish unmounting (past VirtualThread.afterYield())
      // so interruptAll() always triggers scheduler.execute() on the caller thread rather than
      // racing with an in-progress unmount.
      awaitReady(bothUnmounted, workerError);
      assertThat(vt1.getState()).isEqualTo(Thread.State.WAITING);
      assertThat(vt2.getState()).isEqualTo(Thread.State.WAITING);

      // Reject the very first interrupt-triggered resubmission regardless of IdentityHashMap
      // iteration order: interruptAll() must isolate it and still interrupt the second thread.
      rejectNext.set(true);
      flock.interruptAll();
      assertThat(rejectCount.get()).isEqualTo(1);
      awaitReady(oneWokeInterrupted, workerError);
      assertThat(wokeInterruptedCount.get()).isEqualTo(1);

      // Resume the captured continuation so the rejected thread completes and unregisters cleanly.
      Runnable continuation = rejectedContinuation.getAndSet(null);
      assertThat(continuation).isNotNull();
      pool.execute(continuation);
      flock.close();
      joinQuietly(vt1);
      joinQuietly(vt2);
    } finally {
      rejectNext.set(false);
      Runnable continuation = rejectedContinuation.getAndSet(null);
      if (continuation != null) {
        pool.execute(continuation);
      }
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
    ExecutorService ownerPool = newPool(1);
    AtomicBoolean rejectOwner = new AtomicBoolean(false);
    AtomicInteger ownerRuns = new AtomicInteger();
    AtomicInteger ownerRejectCount = new AtomicInteger();
    CountDownLatch ownerUnmounted = new CountDownLatch(1);
    AtomicReference<@Nullable Runnable> rejectedOwnerContinuation = new AtomicReference<>();
    Executor ownerScheduler =
        r -> {
          if (rejectOwner.get()) {
            ownerRejectCount.incrementAndGet();
            rejectedOwnerContinuation.set(r);
            throw new RejectedExecutionException("owner-scheduler-down");
          }
          int runIndex = ownerRuns.incrementAndGet();
          ownerPool.execute(() -> {
            try {
              r.run();
            } finally {
              if (runIndex == 1) {
                ownerUnmounted.countDown();
              }
            }
          });
        };
    ThreadFactory ownerVtFactory = VirtualThreadSupport.taskThreadFactory(ownerScheduler);

    Thread child = Thread.ofVirtual().unstarted(() -> {});
    AtomicReference<@Nullable ScopeThreadFlock> flockRef = new AtomicReference<>();
    CountDownLatch flockCreated = new CountDownLatch(1);
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();

    Thread ownerVt =
        ownerVtFactory.newThread(
            () ->
                runCapturing(
                    workerError,
                    () -> {
                      ScopeThreadFlock localFlock = new ScopeThreadFlock(Thread.currentThread());
                      assertThat(localFlock.tryRegister(child)).isTrue();
                      flockRef.set(localFlock);
                      flockCreated.countDown();
                      localFlock.close();
                    }));
    try {
      ownerVt.start();
      awaitReady(flockCreated, workerError);
      ScopeThreadFlock localFlock = requireNonNull(flockRef.get());
      // Wait for ownerVt's initial continuation to finish unmounting (past
      // VirtualThread.afterYield()) so unregister()'s LockSupport.unpark(owner) always invokes
      // ownerScheduler.execute() on the unregistering thread.
      awaitReady(ownerUnmounted, workerError);
      awaitParkedInClose(ownerVt, localFlock, workerError);

      // Unregistering the last thread wakes ownerVt; scheduler rejection must be isolated so
      // unregister() returns normally rather than clobbering a caller's primary failure.
      rejectOwner.set(true);
      localFlock.unregister(child);
      assertThat(ownerRejectCount.get()).isEqualTo(1);
      assertThat(localFlock.threadCount()).isEqualTo(0);

      rejectOwner.set(false);
      Runnable continuation = rejectedOwnerContinuation.getAndSet(null);
      assertThat(continuation).isNotNull();
      ownerPool.execute(continuation);
      joinQuietly(ownerVt);
      assertTerminated(ownerVt);
      rethrowIfPresent(workerError);
      assertThat(localFlock.isClosed()).isTrue();
    } finally {
      rejectOwner.set(false);
      ScopeThreadFlock localFlock = flockRef.get();
      if (localFlock != null) {
        localFlock.unregister(child);
      }
      Runnable continuation = rejectedOwnerContinuation.getAndSet(null);
      if (continuation != null && ownerVt.isAlive()) {
        ownerPool.execute(continuation);
      } else if (ownerVt.isAlive()) {
        LockSupport.unpark(ownerVt);
      }
      joinQuietly(ownerVt);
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
   * Waits until {@code owner} is parked inside {@code flock.close()} with no interrupt pending,
   * i.e. it has consumed any interrupt sent to it and is genuinely blocked rather than looping.
   */
  private static void awaitParkedInClose(
      Thread owner, ScopeThreadFlock flock, AtomicReference<@Nullable Throwable> workerError) {
    // Check !isInterrupted() before WAITING so a stale pre-wakeup WAITING state right after
    // owner.interrupt() cannot pair with a later cleared interrupt while owner is still RUNNABLE.
    awaitCondition(
        () ->
            (!owner.isInterrupted()
                    && owner.getState() == Thread.State.WAITING
                    && LockSupport.getBlocker(owner) == flock)
                || !owner.isAlive());
    rethrowIfPresent(workerError);
    assertThat(owner.getState()).isEqualTo(Thread.State.WAITING);
    assertThat(LockSupport.getBlocker(owner)).isSameInstanceAs(flock);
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
                flockActions.accept(new ScopeThreadFlock(Thread.currentThread()));
                ready.countDown();
                LockSupport.park();
                wokeEarly.set(true);
              });
      boolean parked;
      try {
        awaitReady(ready, workerError);
        awaitCondition(
            () ->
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
