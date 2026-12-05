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

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicBoolean;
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

    IOException root = new IOException("root");
    FailedTaskException wrapped = FailedTaskException.wrap(root);
    assertThat(wrapped).hasCauseThat().isSameInstanceAs(root);
    assertThat(FailedTaskException.wrap(wrapped)).isSameInstanceAs(wrapped);
  }

  @Test
  public void scopeShutdownException_preservesMessageAndCause() {
    ScopeShutdownException empty = new ScopeShutdownException();
    assertThat(empty).hasMessageThat().isNull();
    assertThat(empty).hasCauseThat().isNull();

    ScopeShutdownException msgOnly = new ScopeShutdownException("closing");
    assertThat(msgOnly).hasMessageThat().isEqualTo("closing");
    assertThat(msgOnly).hasCauseThat().isNull();

    IOException cause = new IOException("io");
    ScopeShutdownException causeOnly = new ScopeShutdownException(cause);
    assertThat(causeOnly).hasCauseThat().isSameInstanceAs(cause);

    ScopeShutdownException both = new ScopeShutdownException("closing", cause);
    assertThat(both).hasMessageThat().isEqualTo("closing");
    assertThat(both).hasCauseThat().isSameInstanceAs(cause);
  }

  @Test
  public void deadlineTimers_runsOnDaemonThreadAndSupportsCancellation() throws Exception {
    CountDownLatch fired = new CountDownLatch(1);
    AtomicBoolean wasDaemon = new AtomicBoolean(false);
    AtomicReference<String> threadName = new AtomicReference<>();

    ScheduledFuture<?> immediate =
        DeadlineTimers.schedule(
            () -> {
              wasDaemon.set(Thread.currentThread().isDaemon());
              threadName.set(Thread.currentThread().getName());
              fired.countDown();
            },
            0L);
    assertThat(fired.await(5, SECONDS)).isTrue();
    assertThat(immediate.isCancelled()).isFalse();
    assertThat(wasDaemon.get()).isTrue();
    assertThat(threadName.get()).isEqualTo("Strands-Deadline-Timer");

    AtomicBoolean cancelledRan = new AtomicBoolean(false);
    ScheduledFuture<?> farFuture =
        DeadlineTimers.schedule(() -> cancelledRan.set(true), Duration.ofSeconds(60).toNanos());
    assertThat(farFuture.cancel(false)).isTrue();
    assertThat(farFuture.isCancelled()).isTrue();
    assertThat(cancelledRan.get()).isFalse();
  }
}
