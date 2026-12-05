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

import static java.util.concurrent.TimeUnit.NANOSECONDS;

import com.google.errorprone.annotations.ThreadSafe;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;

/**
 * Shared off-permit cancellable timer scheduler for non-starving Strands deadlines.
 *
 * <p>Uses {@link ScheduledThreadPoolExecutor#setRemoveOnCancelPolicy(boolean)} so cancelled timers
 * do not retain completed {@link Strand} references in memory.
 */
@ThreadSafe
final class DeadlineTimers {

  private static final ScheduledThreadPoolExecutor SCHEDULER = createScheduler();

  private static ScheduledThreadPoolExecutor createScheduler() {
    ScheduledThreadPoolExecutor executor =
        new ScheduledThreadPoolExecutor(
            1,
            Thread.ofPlatform()
                .name("Strands-Deadline-Timer")
                .daemon()
                .inheritInheritableThreadLocals(false)
                .factory());
    executor.setRemoveOnCancelPolicy(true);
    return executor;
  }

  static ScheduledFuture<?> schedule(Runnable task, long delayNanos) {
    return SCHEDULER.schedule(task, delayNanos, NANOSECONDS);
  }

  private DeadlineTimers() {}
}
