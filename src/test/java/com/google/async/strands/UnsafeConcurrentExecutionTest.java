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
import static org.junit.Assume.assumeTrue;

import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.Uninterruptibles;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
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
    assumeTrue(
        "Test requires -D"
            + VirtualThreadSupport.ALLOW_UNSAFE_CONCURRENT_EXECUTION_PROPERTY
            + "=true",
        Boolean.getBoolean(VirtualThreadSupport.ALLOW_UNSAFE_CONCURRENT_EXECUTION_PROPERTY));
  }

  @Test
  public void strandsConcurrent_runsConcurrentlyUnderUnsafeProperty() throws Exception {
    AtomicBoolean task1Spinning = new AtomicBoolean(false);
    AtomicBoolean task2SawOverlap = new AtomicBoolean(false);

    // Non-unmounting spin barrier: under strict single-execution serialization, task1 holding its
    // carrier without a JVM Suspension Point would prevent task2 from ever running.
    ListenableFuture<Void> future =
        Strands.concurrent(() -> {
          Strand<Void> s1 =
              async(() -> {
                task1Spinning.set(true);
                try {
                  long deadline = System.nanoTime() + SECONDS.toNanos(5);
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
                long deadline = System.nanoTime() + SECONDS.toNanos(5);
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
          assertThat(s1.state()).isEqualTo(Strand.State.SUCCEEDED);
          assertThat(s2.state()).isEqualTo(Strand.State.SUCCEEDED);
          return null;
        });

    future.get(5, SECONDS);
    assertThat(future.isDone()).isTrue();
    assertThat(task2SawOverlap.get()).isTrue();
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
  public void defaultTaskFactory_underUnsafeProperty_exposesAsyncSequentialScheduler()
      throws Exception {
    SequentialExecutor scheduler = VirtualThreadFactory.task().scheduler();
    assertThat(VirtualThreadFactory.task().scheduler()).isNotSameInstanceAs(scheduler);

    Thread caller = Thread.currentThread();
    CountDownLatch ran = new CountDownLatch(1);
    AtomicReference<Thread> executingThread = new AtomicReference<>();
    scheduler.execute(() -> {
      executingThread.set(Thread.currentThread());
      ran.countDown();
    });
    assertThat(ran.await(5, SECONDS)).isTrue();
    assertThat(executingThread.get()).isNotSameInstanceAs(caller);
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
      long startNanos = System.nanoTime();
      long timeoutNanos = SECONDS.toNanos(5);
      while (terminator.isAlive()
          && terminator.getState() != Thread.State.WAITING
          && (System.nanoTime() - startNanos) < timeoutNanos) {
        LockSupport.parkNanos(100_000L);
      }
      if (terminator.getState() != Thread.State.WAITING && workerError.get() != null) {
        throw new AssertionError("Terminator failed before parking", workerError.get());
      }
      assertThat(terminator.getState()).isEqualTo(Thread.State.WAITING);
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
}
