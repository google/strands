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
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class VirtualThreadSupportTest {

  @Test
  public void taskThreadFactory_returnsWorkingFactory() throws Exception {
    NullPointerException npe =
        assertThrows(
            NullPointerException.class, () -> VirtualThreadSupport.taskThreadFactory(null));
    assertThat(npe).hasMessageThat().isEqualTo("scheduler");

    ThreadFactory factory =
        VirtualThreadSupport.taskThreadFactory(VirtualThreadSupport.createTaskScheduler(null));
    CountDownLatch latch = new CountDownLatch(1);
    Thread thread = factory.newThread(latch::countDown);

    assertThat(thread.isVirtual()).isTrue();
    assertThat(thread.getName()).startsWith("Strands-Task-Virtual-");
    thread.start();
    assertThat(latch.await(5, SECONDS)).isTrue();
  }

  @Test
  public void frameworkThreadFactory_returnsWorkingFactory() throws Exception {
    ThreadFactory factory = VirtualThreadSupport.frameworkThreadFactory();
    CountDownLatch latch = new CountDownLatch(1);
    Thread thread = factory.newThread(latch::countDown);

    assertThat(thread.isVirtual()).isTrue();
    assertThat(thread.getName()).startsWith("Strands-Framework-Virtual-");
    thread.start();
    latch.await();
  }

  @Test
  public void brokenFactory_throwsActionableUnsupportedOperationException() {
    VirtualThreadSupport.Factory broken = new VirtualThreadSupport.BrokenFactory();
    Executor pool = ForkJoinPool.commonPool();
    UnsupportedOperationException ex =
        assertThrows(UnsupportedOperationException.class, () -> broken.create(pool));

    assertThat(ex).hasMessageThat().contains("--add-opens java.base/java.lang=ALL-UNNAMED");
    assertThat(ex).hasMessageThat().contains("allowUnsafeConcurrentExecution=true");
  }

  @Test
  public void brokenFactory_withCause_throwsUnsupportedOperationExceptionChainingCause() {
    Throwable cause = new NoSuchMethodException("VirtualThreadBuilder.<init>");
    VirtualThreadSupport.Factory broken = new VirtualThreadSupport.BrokenFactory(cause);
    Executor pool = ForkJoinPool.commonPool();
    UnsupportedOperationException ex =
        assertThrows(UnsupportedOperationException.class, () -> broken.create(pool));

    assertThat(ex).hasCauseThat().isSameInstanceAs(cause);
    assertThat(ex).hasMessageThat().contains("Failed to reflectively configure");
    assertThat(ex).hasMessageThat().contains("allowUnsafeConcurrentExecution=true");
  }

  @Test
  public void unsafeFactory_createsVirtualThreadWithoutCustomScheduler() throws Exception {
    Thread.Builder.OfVirtual builder =
        new VirtualThreadSupport.UnsafeFactory().create(ForkJoinPool.commonPool());
    CountDownLatch latch = new CountDownLatch(1);
    Thread thread = builder.start(latch::countDown);

    assertThat(thread.isVirtual()).isTrue();
    latch.await();
  }

  @Test
  public void unsafeFactory_allowsConcurrentExecutionWithoutSequentialBlocking() throws Exception {
    ThreadFactory factory =
        new VirtualThreadSupport.UnsafeFactory()
            .create(ForkJoinPool.commonPool())
            .name("test-unsafe-", 1L)
            .factory();

    CountDownLatch task1Started = new CountDownLatch(1);
    CountDownLatch task2Done = new CountDownLatch(1);
    CountDownLatch task1Done = new CountDownLatch(1);

    // Under the single-execution guarantee, task 1 waiting for task 2 would deadlock,
    // because task 2 could never execute while task 1 occupies the sequential carrier.
    factory
        .newThread(() -> {
          task1Started.countDown();
          try {
            task2Done.await();
            task1Done.countDown();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        })
        .start();

    task1Started.await();

    factory.newThread(task2Done::countDown).start();

    boolean completed = task1Done.await(5, SECONDS);
    assertThat(completed).isTrue();
  }

  @Test
  public void virtualThreads_doNotInheritInheritableThreadLocals() throws Exception {
    InheritableThreadLocal<@Nullable String> itl = new InheritableThreadLocal<>();
    itl.set("parent-secret");
    try {
      AtomicReference<@Nullable String> observedTask = new AtomicReference<>("unset");
      AtomicReference<@Nullable String> observedFramework = new AtomicReference<>("unset");

      Thread taskThread =
          VirtualThreadFactory.task().newVirtualThread(() -> observedTask.set(itl.get()));
      Thread frameworkThread =
          VirtualThreadFactory.framework().newVirtualThread(() -> observedFramework.set(itl.get()));
      taskThread.start();
      frameworkThread.start();

      assertThat(taskThread.join(Duration.ofSeconds(5))).isTrue();
      assertThat(frameworkThread.join(Duration.ofSeconds(5))).isTrue();
      assertThat(observedTask.get()).isNull();
      assertThat(observedFramework.get()).isNull();
    } finally {
      itl.remove();
    }
  }

  @Test
  public void taskForBackingExecutor_runsVirtualThreadsOnCustomExecutorAndExposesScheduler()
      throws Exception {
    AtomicInteger carrierSeq = new AtomicInteger();
    AtomicReference<@Nullable String> vt1CarrierName = new AtomicReference<>();
    AtomicReference<@Nullable String> vt2CarrierName = new AtomicReference<>();
    AtomicReference<@Nullable String> directCarrierName = new AtomicReference<>();
    CountDownLatch vt1Entered = new CountDownLatch(1);
    CountDownLatch vt2Started = new CountDownLatch(1);
    CountDownLatch directDone = new CountDownLatch(1);
    AtomicBoolean vt1Active = new AtomicBoolean();
    AtomicBoolean vt1SawRelease = new AtomicBoolean();
    AtomicBoolean overlapDetected = new AtomicBoolean();
    ExecutorService customPool =
        Executors.newFixedThreadPool(
            2,
            r -> {
              Thread t = new Thread(r, "custom-strands-carrier-" + carrierSeq.incrementAndGet());
              t.setDaemon(true);
              return t;
            });
    Executor trackingPool =
        command -> {
          if (vt1Active.get()) {
            overlapDetected.set(true);
          }
          customPool.execute(command);
        };
    try {
      VirtualThreadFactory factory = VirtualThreadFactory.taskForBackingExecutor(trackingPool);
      assertThat(factory.scheduler()).isInstanceOf(SequentialExecutor.class);
      assertThat(VirtualThreadFactory.framework().scheduler())
          .isSameInstanceAs(ForkJoinPool.commonPool());

      Thread vt1 =
          factory.newVirtualThread(() -> {
            vt1Active.set(true);
            vt1CarrierName.set(Thread.currentThread().toString());
            vt1Entered.countDown();
            // Hold the carrier without unmounting until after vt2.start() and direct scheduler
            // submission return so any bypass of the shared SequentialExecutor overlaps vt1Active.
            long startNanos = System.nanoTime();
            long timeoutNanos = Duration.ofSeconds(5).toNanos();
            while (vt2Started.getCount() > 0
                && !Thread.currentThread().isInterrupted()
                && (System.nanoTime() - startNanos) < timeoutNanos) {
              Thread.onSpinWait();
            }
            vt1SawRelease.set(vt2Started.getCount() == 0);
            vt1Active.set(false);
          });
      Thread vt2 =
          factory.newVirtualThread(() -> {
            if (vt1Active.get()) {
              overlapDetected.set(true);
            }
            vt2CarrierName.set(Thread.currentThread().toString());
          });
      assertThat(vt1.isVirtual()).isTrue();
      assertThat(vt1.isAlive()).isFalse();
      vt1.start();
      assertThat(vt1Entered.await(5, SECONDS)).isTrue();
      vt2.start();
      factory
          .scheduler()
          .execute(() -> {
            if (vt1Active.get()) {
              overlapDetected.set(true);
            }
            directCarrierName.set(Thread.currentThread().getName());
            directDone.countDown();
          });
      vt2Started.countDown();
      assertThat(vt1.join(Duration.ofSeconds(5))).isTrue();
      assertThat(vt2.join(Duration.ofSeconds(5))).isTrue();
      assertThat(directDone.await(5, SECONDS)).isTrue();
      assertThat(vt1SawRelease.get()).isTrue();
      assertThat(overlapDetected.get()).isFalse();
      assertThat(vt1CarrierName.get()).contains("custom-strands-carrier-");
      assertThat(vt2CarrierName.get()).contains("custom-strands-carrier-");
      assertThat(directCarrierName.get()).startsWith("custom-strands-carrier-");
      customPool.shutdown();
      assertThat(customPool.awaitTermination(5, SECONDS)).isTrue();
    } finally {
      vt2Started.countDown();
      customPool.shutdownNow();
      var _ = customPool.awaitTermination(5, SECONDS);
    }
  }
}
