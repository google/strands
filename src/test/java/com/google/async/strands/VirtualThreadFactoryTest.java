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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class VirtualThreadFactoryTest {

  @Test
  public void task_createsVirtualThreadsWithIncrementingTaskNames() {
    VirtualThreadFactory factory = VirtualThreadFactory.task();

    Thread t1 = factory.newVirtualThread(() -> {});
    Thread t2 = factory.newVirtualThread(() -> {});

    assertThat(t1.isVirtual()).isTrue();
    assertThat(t1.isAlive()).isFalse();
    assertThat(t1.getName()).isEqualTo("Strands-Task-Virtual-1");
    assertThat(t2.getName()).isEqualTo("Strands-Task-Virtual-2");
  }

  @Test
  public void newFrameworkVirtualThread_createsUnstartedVirtualThreadsFromOneNameSequence() {
    Thread t1 = VirtualThreadFactory.newFrameworkVirtualThread(() -> {});
    Thread t2 = VirtualThreadFactory.newFrameworkVirtualThread(() -> {});

    assertThat(t1.isVirtual()).isTrue();
    assertThat(t1.isAlive()).isFalse();
    // Every call draws from one shared name sequence. Other tests in this JVM create framework
    // threads too, so only the ordering of the two numbers is fixed, not their values.
    assertThat(frameworkThreadNumber(t2)).isGreaterThan(frameworkThreadNumber(t1));
  }

  @Test
  public void newFrameworkVirtualThread_runsOnCommonPool() throws Exception {
    AtomicReference<@Nullable String> mountedDescription = new AtomicReference<>();
    Thread thread =
        VirtualThreadFactory.newFrameworkVirtualThread(
            () -> mountedDescription.set(Thread.currentThread().toString()));
    thread.start();

    assertThat(thread.join(Duration.ofSeconds(5))).isTrue();
    // A mounted virtual thread's toString() names its carrier thread.
    assertThat(mountedDescription.get()).contains("ForkJoinPool.commonPool-worker-");
  }

  @Test
  public void newFrameworkVirtualThread_spawnedFromComputeBoundTaskVt_runsIndependentlyOfPermit()
      throws Exception {
    // Conformance: [CORE-EXEC-1] (Non-Starving Deadlines — framework threads spawned from inside a
    // mounted task VT holding its Single-Execution Permit must not inherit vparent.scheduler or
    // wait for the task tree's SequentialExecutor; 1-vCPU-safe because the task VT uses its own
    // single-thread backing executor while the framework VT runs on commonPool).
    ExecutorService taskPool =
        Executors.newSingleThreadExecutor(r -> {
          Thread t = new Thread(r, "single-task-carrier");
          t.setDaemon(true);
          return t;
        });
    AtomicBoolean frameworkRan = new AtomicBoolean(false);
    AtomicBoolean taskSawFrameworkRun = new AtomicBoolean(false);
    AtomicReference<@Nullable String> frameworkCarrier = new AtomicReference<>();
    AtomicReference<@Nullable Thread> frameworkThreadRef = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();
    try {
      VirtualThreadFactory factory = VirtualThreadFactory.taskForBackingExecutor(taskPool);
      Thread taskVt =
          factory.newVirtualThread(() -> {
            try {
              Thread frameworkVt =
                  VirtualThreadFactory.newFrameworkVirtualThread(() -> {
                    frameworkCarrier.set(Thread.currentThread().toString());
                    frameworkRan.set(true);
                  });
              frameworkThreadRef.set(frameworkVt);
              frameworkVt.start();
              // Hold the tree's Single-Execution Permit without unmounting until frameworkVt runs.
              long startNanos = System.nanoTime();
              long timeoutNanos = Duration.ofSeconds(5).toNanos();
              while (!frameworkRan.get()
                  && !Thread.currentThread().isInterrupted()
                  && (System.nanoTime() - startNanos) < timeoutNanos) {
                Thread.onSpinWait();
              }
              taskSawFrameworkRun.set(frameworkRan.get());
            } catch (Throwable t) {
              workerError.compareAndSet(null, t);
            }
          });
      taskVt.start();
      assertThat(taskVt.join(Duration.ofSeconds(10))).isTrue();
      if (workerError.get() != null) {
        throw new AssertionError("Task VT failed", workerError.get());
      }
      Thread frameworkVt = frameworkThreadRef.get();
      assertThat(frameworkVt).isNotNull();
      assertThat(frameworkVt.join(Duration.ofSeconds(5))).isTrue();
      taskPool.shutdown();
      assertThat(taskPool.awaitTermination(5, SECONDS)).isTrue();
    } finally {
      frameworkRan.set(true);
      taskPool.shutdownNow();
      var _ = taskPool.awaitTermination(5, SECONDS);
    }
    assertThat(taskSawFrameworkRun.get()).isTrue();
    assertThat(frameworkCarrier.get()).contains("ForkJoinPool.commonPool-worker-");
  }

  @Test
  public void task_returnsDistinctInstances() {
    VirtualThreadFactory f1 = VirtualThreadFactory.task();
    VirtualThreadFactory f2 = VirtualThreadFactory.task();
    VirtualThreadFactory fNull = VirtualThreadFactory.taskForBackingExecutor(null);
    assertThat(f1).isNotSameInstanceAs(f2);
    assertThat(f1).isNotSameInstanceAs(fNull);
    assertThat(f1.scheduler()).isNotSameInstanceAs(f2.scheduler());
    assertThat(f1.scheduler()).isNotSameInstanceAs(fNull.scheduler());
  }

  @Test
  public void newVirtualThread_withNullRunnable_throwsNullPointerException() {
    VirtualThreadFactory factory = VirtualThreadFactory.task();
    assertThrows(NullPointerException.class, () -> factory.newVirtualThread(null));
    NullPointerException frameworkNpe =
        assertThrows(
            NullPointerException.class, () -> VirtualThreadFactory.newFrameworkVirtualThread(null));
    assertThat(frameworkNpe).hasMessageThat().contains("runnable");
  }

  @Test
  public void newVirtualThread_providesSingleExecutionGuaranteeAcrossVirtualThreads()
      throws Exception {
    VirtualThreadFactory factory = VirtualThreadFactory.task();
    int numTasks = 1000;
    CountDownLatch latch = new CountDownLatch(numTasks);
    int[] counter = new int[1];
    AtomicBoolean overlapDetected = new AtomicBoolean(false);
    AtomicBoolean isExecuting = new AtomicBoolean(false);

    for (int i = 0; i < numTasks; i++) {
      Thread thread =
          factory.newVirtualThread(
              () -> {
                if (isExecuting.getAndSet(true)) {
                  overlapDetected.set(true);
                }
                for (int j = 0; j < 1000; j++) {
                  counter[0]++;
                }
                isExecuting.set(false);
                latch.countDown();
              });
      thread.start();
    }

    latch.await();
    assertThat(overlapDetected.get()).isFalse();
    assertThat(counter[0]).isEqualTo(numTasks * 1000);
  }

  @Test
  public void virtualThreads_doNotInheritInheritableThreadLocalsOrContextClassLoader()
      throws Exception {
    InheritableThreadLocal<@Nullable String> itl = new InheritableThreadLocal<>();
    itl.set("parent-secret");
    Thread current = Thread.currentThread();
    ClassLoader originalTccl = current.getContextClassLoader();
    ClassLoader customTccl = new ClassLoader(originalTccl) {};
    current.setContextClassLoader(customTccl);
    try {
      AtomicReference<@Nullable String> observedTask = new AtomicReference<>("unset");
      AtomicReference<@Nullable String> observedFramework = new AtomicReference<>("unset");
      AtomicReference<@Nullable ClassLoader> observedTaskTccl = new AtomicReference<>();
      AtomicReference<@Nullable ClassLoader> observedFrameworkTccl = new AtomicReference<>();

      Thread taskThread =
          VirtualThreadFactory.task()
              .newVirtualThread(() -> {
                observedTask.set(itl.get());
                observedTaskTccl.set(Thread.currentThread().getContextClassLoader());
              });
      Thread frameworkThread =
          VirtualThreadFactory.newFrameworkVirtualThread(() -> {
            observedFramework.set(itl.get());
            observedFrameworkTccl.set(Thread.currentThread().getContextClassLoader());
          });
      taskThread.start();
      frameworkThread.start();

      assertThat(taskThread.join(Duration.ofSeconds(5))).isTrue();
      assertThat(frameworkThread.join(Duration.ofSeconds(5))).isTrue();
      assertThat(observedTask.get()).isNull();
      assertThat(observedFramework.get()).isNull();
      assertThat(observedTaskTccl.get()).isSameInstanceAs(ClassLoader.getSystemClassLoader());
      assertThat(observedFrameworkTccl.get()).isSameInstanceAs(ClassLoader.getSystemClassLoader());
    } finally {
      current.setContextClassLoader(originalTccl);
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
    AtomicBoolean releaseVt1 = new AtomicBoolean();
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

      Thread vt1 =
          factory.newVirtualThread(() -> {
            vt1Active.set(true);
            vt1CarrierName.set(Thread.currentThread().toString());
            vt1Entered.countDown();
            // Hold the carrier without unmounting until after vt2.start() and direct scheduler
            // submission return so any bypass of the shared SequentialExecutor overlaps vt1Active.
            long startNanos = System.nanoTime();
            long timeoutNanos = Duration.ofSeconds(5).toNanos();
            while (!releaseVt1.get()
                && !Thread.currentThread().isInterrupted()
                && (System.nanoTime() - startNanos) < timeoutNanos) {
              Thread.onSpinWait();
            }
            vt1SawRelease.set(releaseVt1.get());
            vt1Active.set(false);
          });
      Thread vt2 =
          factory.newVirtualThread(() -> {
            if (vt1Active.get()) {
              overlapDetected.set(true);
            }
            vt2CarrierName.set(Thread.currentThread().toString());
          });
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
      releaseVt1.set(true);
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
      releaseVt1.set(true);
      customPool.shutdownNow();
      var _ = customPool.awaitTermination(5, SECONDS);
    }
  }

  private static long frameworkThreadNumber(Thread thread) {
    String prefix = "Strands-Framework-Virtual-";
    assertThat(thread.getName()).startsWith(prefix);
    return Long.parseLong(thread.getName().substring(prefix.length()));
  }
}
