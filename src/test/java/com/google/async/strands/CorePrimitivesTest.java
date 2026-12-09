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
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class CorePrimitivesTest {

  @Test
  public void taskFactories_validateNonNullAndAdaptRunnableAndCallable() throws Exception {
    assertThrows(NullPointerException.class, () -> Task.of((Runnable) null));
    assertThrows(NullPointerException.class, () -> Task.of((Callable<?>) null));

    AtomicBoolean ran = new AtomicBoolean(false);
    Task<@Nullable Void, RuntimeException> runnableTask = Task.of(() -> ran.set(true));
    assertThat(runnableTask.run()).isNull();
    assertThat(ran.get()).isTrue();

    IllegalStateException runnableBoom = new IllegalStateException("runnable-boom");
    Task<@Nullable Void, RuntimeException> failingRunnableTask =
        Task.of(
            (Runnable)
                () -> {
                  throw runnableBoom;
                });
    IllegalStateException thrownUnchecked =
        assertThrows(IllegalStateException.class, failingRunnableTask::run);
    assertThat(thrownUnchecked).isSameInstanceAs(runnableBoom);

    String value = "covariant";
    Callable<String> subCallable = () -> value;
    Task<CharSequence, Exception> covariantTask = Task.of(subCallable);
    assertThat(covariantTask.run()).isSameInstanceAs(value);

    Callable<@Nullable String> nullCallable = () -> null;
    assertThat(Task.of(nullCallable).run()).isNull();

    IOException callableBoom = new IOException("callable-boom");
    Task<String, Exception> failingCallableTask =
        Task.of(
            (Callable<String>)
                () -> {
                  throw callableBoom;
                });
    IOException thrownChecked = assertThrows(IOException.class, failingCallableTask::run);
    assertThat(thrownChecked).isSameInstanceAs(callableBoom);
  }

  @Test
  public void voidTaskAsTask_runsBodyReturnsNullAndPropagatesCheckedException() throws Exception {
    AtomicBoolean ran = new AtomicBoolean(false);
    VoidTask<IOException> ok = () -> ran.set(true);
    assertThat(ok.asTask().run()).isNull();
    assertThat(ran.get()).isTrue();

    IOException boom = new IOException("io-boom");
    VoidTask<IOException> failing =
        () -> {
          throw boom;
        };
    Task<@Nullable Void, IOException> failingTask = failing.asTask();
    IOException thrown = assertThrows(IOException.class, failingTask::run);
    assertThat(thrown).isSameInstanceAs(boom);
  }

  @Test
  public void failedTaskExceptionWrap_wrapsNonNullAndIsIdempotent() {
    assertThrows(NullPointerException.class, () -> FailedTaskException.wrap(null));
    assertThrows(NullPointerException.class, () -> new FailedTaskException(null));

    IOException checked = new IOException("checked");
    FailedTaskException wrappedChecked = FailedTaskException.wrap(checked);
    assertThat(wrappedChecked).hasCauseThat().isSameInstanceAs(checked);
    assertThat(FailedTaskException.wrap(wrappedChecked)).isSameInstanceAs(wrappedChecked);

    IllegalStateException runtime = new IllegalStateException("runtime");
    assertThat(FailedTaskException.wrap(runtime)).hasCauseThat().isSameInstanceAs(runtime);

    AssertionError error = new AssertionError("error");
    assertThat(FailedTaskException.wrap(error)).hasCauseThat().isSameInstanceAs(error);
  }

  @Test
  public void scopeShutdownException_preservesMessage() {
    ScopeShutdownException empty = new ScopeShutdownException();
    assertThat(empty).hasMessageThat().isNull();
    assertThat(empty).hasCauseThat().isNull();

    ScopeShutdownException nullMsg = new ScopeShutdownException(null);
    assertThat(nullMsg).hasMessageThat().isNull();
    assertThat(nullMsg).hasCauseThat().isNull();

    ScopeShutdownException msgOnly = new ScopeShutdownException("closing");
    assertThat(msgOnly).hasMessageThat().isEqualTo("closing");
    assertThat(msgOnly).hasCauseThat().isNull();
  }

  @Test
  public void deadlineTimers_runsOnPlatformDaemonThreadAndSupportsCancellation() throws Exception {
    assertThrows(NullPointerException.class, () -> DeadlineTimers.schedule(null, 0L));

    CountDownLatch fired = new CountDownLatch(1);
    AtomicBoolean wasDaemon = new AtomicBoolean(false);
    AtomicBoolean wasVirtual = new AtomicBoolean(true);
    AtomicInteger priority = new AtomicInteger(-1);
    AtomicReference<String> threadName = new AtomicReference<>();
    AtomicReference<Thread> firstThread = new AtomicReference<>();

    var _ =
        DeadlineTimers.schedule(
            () -> {
              Thread current = Thread.currentThread();
              wasDaemon.set(current.isDaemon());
              wasVirtual.set(current.isVirtual());
              priority.set(current.getPriority());
              threadName.set(current.getName());
              firstThread.set(current);
              fired.countDown();
            },
            0L);
    assertThat(fired.await(5, SECONDS)).isTrue();
    assertThat(wasDaemon.get()).isTrue();
    assertThat(wasVirtual.get()).isFalse();
    assertThat(priority.get()).isEqualTo(Thread.NORM_PRIORITY);
    assertThat(threadName.get()).isEqualTo("Strands-Deadline-Timer");

    // Negative and small positive delays fire on the same shared singleton thread.
    CountDownLatch negativeFired = new CountDownLatch(1);
    AtomicReference<Thread> secondThread = new AtomicReference<>();
    var _ =
        DeadlineTimers.schedule(
            () -> {
              secondThread.set(Thread.currentThread());
              negativeFired.countDown();
            },
            -1L);
    assertThat(negativeFired.await(5, SECONDS)).isTrue();
    assertThat(secondThread.get()).isSameInstanceAs(firstThread.get());

    CountDownLatch positiveFired = new CountDownLatch(1);
    var _ = DeadlineTimers.schedule(positiveFired::countDown, Duration.ofMillis(1).toNanos());
    assertThat(positiveFired.await(5, SECONDS)).isTrue();

    AtomicBoolean cancelledRan = new AtomicBoolean(false);
    long delayNanos = Duration.ofSeconds(60).toNanos();
    ScheduledFuture<?> farFuture =
        DeadlineTimers.schedule(() -> cancelledRan.set(true), delayNanos);
    long remainingNanos = farFuture.getDelay(NANOSECONDS);
    boolean cancelled = farFuture.cancel(false);
    assertThat(remainingNanos).isGreaterThan(Duration.ofSeconds(30).toNanos());
    assertThat(remainingNanos).isAtMost(delayNanos);
    assertThat(cancelled).isTrue();
    assertThat(farFuture.isCancelled()).isTrue();
    assertThat(cancelledRan.get()).isFalse();

    // Long.MAX_VALUE must remain pending without signed-long nanoTime overflow firing immediately.
    ScheduledFuture<?> maxFuture = DeadlineTimers.schedule(() -> {}, Long.MAX_VALUE);
    try {
      assertThat(maxFuture.isDone()).isFalse();
      assertThat(maxFuture.getDelay(NANOSECONDS)).isGreaterThan(Duration.ofDays(365).toNanos());
    } finally {
      assertThat(maxFuture.cancel(false)).isTrue();
    }
  }

  @Test
  public void deadlineTimers_doesNotInheritThreadLocalsAndRemovesCancelledTasksFromQueue()
      throws Exception {
    InheritableThreadLocal<@Nullable String> inherited = new InheritableThreadLocal<>();
    inherited.set("caller-secret");
    @Nullable ScheduledThreadPoolExecutor executor = null;
    try {
      executor = DeadlineTimers.createScheduler();
      assertThat(executor.getCorePoolSize()).isEqualTo(1);
      assertThat(executor.getRemoveOnCancelPolicy()).isTrue();

      CountDownLatch fired = new CountDownLatch(1);
      AtomicReference<@Nullable String> observedValue = new AtomicReference<>("unset");
      var _ =
          executor.schedule(
              () -> {
                observedValue.set(inherited.get());
                fired.countDown();
              },
              0L,
              NANOSECONDS);
      assertThat(fired.await(5, SECONDS)).isTrue();
      assertThat(observedValue.get()).isNull();

      ScheduledFuture<?> farFuture =
          executor.schedule(() -> {}, Duration.ofSeconds(60).toNanos(), NANOSECONDS);
      assertThat(executor.getQueue()).isNotEmpty();
      assertThat(farFuture.cancel(false)).isTrue();
      assertThat(executor.getQueue()).isEmpty();

      executor.shutdown();
      assertThat(executor.awaitTermination(5, SECONDS)).isTrue();
    } finally {
      inherited.remove();
      if (executor != null) {
        var _ = executor.shutdownNow();
        var _ = executor.awaitTermination(5, SECONDS);
      }
    }
  }

  @Test
  public void deadlineTimers_afterExecuteReportsUncaughtFailuresAndKeepsThreadAlive()
      throws Exception {
    CopyOnWriteArrayList<Throwable> reported = new CopyOnWriteArrayList<>();
    CountDownLatch twoReported = new CountDownLatch(2);
    ScheduledThreadPoolExecutor executor =
        DeadlineTimers.createScheduler(failure -> {
          reported.add(failure);
          twoReported.countDown();
          if (reported.size() == 1) {
            throw new IllegalStateException("reporting-handler-boom");
          }
        });
    try {
      RuntimeException runtimeBoom = new RuntimeException("timer-runtime-boom");
      AssertionError errorBoom = new AssertionError("timer-error-boom");

      var _ =
          executor.schedule(
              () -> {
                throw runtimeBoom;
              },
              0L,
              NANOSECONDS);
      var _ =
          executor.schedule(
              () -> {
                throw errorBoom;
              },
              0L,
              NANOSECONDS);

      assertThat(twoReported.await(5, SECONDS)).isTrue();
      assertThat(reported).containsExactly(runtimeBoom, errorBoom).inOrder();

      // Subsequent timer tasks must still execute normally after callback and handler failures.
      CountDownLatch healthyFired = new CountDownLatch(1);
      var _ = executor.schedule(healthyFired::countDown, 0L, NANOSECONDS);
      assertThat(healthyFired.await(5, SECONDS)).isTrue();
    } finally {
      var _ = executor.shutdownNow();
      var _ = executor.awaitTermination(5, SECONDS);
    }
  }
}
