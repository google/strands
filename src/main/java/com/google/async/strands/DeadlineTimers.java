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

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

import com.google.common.flogger.GoogleLogger;
import com.google.errorprone.annotations.ThreadSafe;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;

/**
 * Shared off-permit cancellable timer scheduler for non-starving Strands deadlines.
 *
 * <p>Intentionally uses a single non-configurable platform daemon thread (analogous to {@link
 * java.util.concurrent.CompletableFuture}'s internal delayer) rather than exposing a configurable
 * pool on {@link Environment}: scheduled callbacks perform only brief, non-blocking internal state
 * transitions (atomic CAS plus {@link Thread#interrupt()} or {@link
 * java.util.concurrent.locks.LockSupport#unpark(Thread)}) and never execute user code or external
 * cancellation listeners.
 *
 * <p>Uses {@link ScheduledThreadPoolExecutor#setRemoveOnCancelPolicy(boolean)} so cancelled timers
 * do not retain completed {@link Strand} references in memory.
 */
@ThreadSafe
final class DeadlineTimers {

  private static final GoogleLogger logger = GoogleLogger.forEnclosingClass();

  private static final ScheduledThreadPoolExecutor SCHEDULER = createScheduler();

  static ScheduledThreadPoolExecutor createScheduler() {
    return createScheduler(DeadlineTimers::logUncaughtFailure);
  }

  static ScheduledThreadPoolExecutor createScheduler(Consumer<Throwable> uncaughtFailureHandler) {
    requireNonNull(uncaughtFailureHandler, "uncaughtFailureHandler");
    // Pin NORM_PRIORITY so lazy initialization from a low-priority caller thread cannot stick the
    // shared deadline timer thread at an inherited non-default priority (matches
    // Executors.defaultThreadFactory); correctness does not depend on OS scheduler priorities.
    @SuppressWarnings("ThreadPriorityCheck")
    ThreadFactory threadFactory =
        Thread.ofPlatform()
            .name("Strands-Deadline-Timer")
            .daemon()
            .priority(Thread.NORM_PRIORITY)
            .inheritInheritableThreadLocals(false)
            .factory();
    ScheduledThreadPoolExecutor executor =
        new ScheduledThreadPoolExecutor(1, threadFactory) {
          @Override
          @SuppressWarnings("nullness") // ThreadPoolExecutor.afterExecute accepts null Throwable.
          protected void afterExecute(Runnable r, @Nullable Throwable t) {
            super.afterExecute(r, t);
            Throwable failure = t;
            if (failure == null
                && r instanceof Future<?> future
                && future.state() == Future.State.FAILED) {
              failure = future.exceptionNow();
            }
            if (failure != null) {
              try {
                uncaughtFailureHandler.accept(failure);
              } catch (Throwable ignored) {
                // Keep the shared deadline timer thread alive if logging/reporting itself fails.
              }
            }
          }
        };
    executor.setRemoveOnCancelPolicy(true);
    return executor;
  }

  private static void logUncaughtFailure(Throwable failure) {
    logger.atSevere().atMostEvery(1, MINUTES).withCause(failure).log(
        "Uncaught exception in Strands deadline timer task.");
  }

  static ScheduledFuture<?> schedule(Runnable task, long delayNanos) {
    return SCHEDULER.schedule(task, delayNanos, NANOSECONDS);
  }

  private DeadlineTimers() {}
}
