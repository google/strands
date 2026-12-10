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

import com.google.errorprone.annotations.ThreadSafe;
import org.jspecify.annotations.Nullable;

/** Internal helpers backing {@link ContextPropagationOperator} default and factory methods. */
final class ContextPropagationOperators {

  private static final ThreadLocal<@Nullable TaskFrame> ACTIVE_TASKS = new ThreadLocal<>();

  /** Identity token identifying a {@link CapturedContextSnapshot} on {@link #ACTIVE_TASKS}. */
  @ThreadSafe
  private static final class SnapshotOwner {}

  private record TaskFrame(SnapshotOwner owner, Runnable task, @Nullable TaskFrame previous) {}

  private ContextPropagationOperators() {}

  /** Singleton identity {@link ContextPropagationOperator} that validates non-null runnables. */
  @ThreadSafe
  enum Identity implements ContextPropagationOperator {
    INSTANCE;

    @Override
    public Runnable apply(Runnable runnable) {
      return requireNonNull(runnable, "runnable");
    }

    @Override
    public ContextPropagationOperator captureCurrent() {
      return this;
    }
  }

  /**
   * Captures {@code operator}'s active context once into a reusable snapshot backed by a lock-free
   * {@link ThreadLocal} task-frame trampoline.
   */
  static ContextPropagationOperator capture(ContextPropagationOperator operator) {
    SnapshotOwner owner = new SnapshotOwner();
    Runnable trampolined =
        requireNonNull(
            operator.apply(() -> runActiveTask(owner)),
            "ContextPropagationOperator.apply returned null");
    return new CapturedContextSnapshot(owner, trampolined);
  }

  private static void runActiveTask(SnapshotOwner owner) {
    for (TaskFrame frame = ACTIVE_TASKS.get(); frame != null; frame = frame.previous()) {
      if (owner.equals(frame.owner())) {
        frame.task().run();
        return;
      }
    }
    throw new IllegalStateException(
        "Captured context trampoline invoked outside snapshot execution.");
  }

  /**
   * Reusable snapshot produced by the default {@link ContextPropagationOperator#captureCurrent()}
   * implementation.
   */
  @ThreadSafe
  private static final class CapturedContextSnapshot implements ContextPropagationOperator {
    private final SnapshotOwner owner;
    // trampolined is captured once from a @ThreadSafe operator.
    @SuppressWarnings("ThreadSafe") private final Runnable trampolined;

    CapturedContextSnapshot(SnapshotOwner owner, Runnable trampolined) {
      this.owner = owner;
      this.trampolined = trampolined;
    }

    @Override
    public Runnable apply(Runnable runnable) {
      requireNonNull(runnable, "runnable");
      return () -> {
        TaskFrame previous = ACTIVE_TASKS.get();
        ACTIVE_TASKS.set(new TaskFrame(owner, runnable, previous));
        try {
          trampolined.run();
        } finally {
          if (previous == null) {
            ACTIVE_TASKS.remove();
          } else {
            ACTIVE_TASKS.set(previous);
          }
        }
      };
    }

    @Override
    public ContextPropagationOperator captureCurrent() {
      return this;
    }
  }
}
