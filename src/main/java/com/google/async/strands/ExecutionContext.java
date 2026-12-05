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
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/** A closure of configuration snapshotted from an {@link Environment} for an execution tree. */
@ThreadSafe
final record ExecutionContext(
    Environment environment,
    VirtualThreadFactory taskThreadFactory,
    EventListener eventListener,
    TimingMode timingMode,
    @Nullable ContextPropagationOperator contextPropagationOperator,
    Environment.UnhandledExceptionHandler unhandledExceptionHandler) {

  /**
   * Returns a new {@link ExecutionContext} with the given {@link VirtualThreadFactory} for tasks
   * and configuration snapshotted once from {@code environment}.
   */
  static ExecutionContext create(VirtualThreadFactory taskThreadFactory, Environment environment) {
    requireNonNull(taskThreadFactory, "taskThreadFactory");
    requireNonNull(environment, "environment");
    if (requireNonNull(environment.backingExecutor(), "environment.backingExecutor()")
        .isPresent()) {
      throw new UnsupportedOperationException("Custom backing executors are not yet supported.");
    }
    ContextPropagationOperator contextPropagationOperator =
        requireNonNull(
                environment.contextPropagationOperator(),
                "environment.contextPropagationOperator()")
            .orElse(null);
    EventListener eventListener = snapshotPassive(environment::eventListener, EventListener.EMPTY);
    TimingMode timingMode =
        EventListener.EMPTY.equals(eventListener)
            ? TimingMode.OFF
            : snapshotPassive(environment::timingMode, TimingMode.OFF)
                .effectiveFor(taskThreadFactory);
    Environment.UnhandledExceptionHandler unhandledExceptionHandler =
        snapshotPassive(
            environment::unhandledExceptionHandler, Environment.UnhandledExceptionHandler.DEFAULT);
    return new ExecutionContext(
        environment,
        taskThreadFactory,
        eventListener,
        timingMode,
        contextPropagationOperator,
        unhandledExceptionHandler);
  }

  private static <T> T snapshotPassive(Supplier<@Nullable T> accessor, T fallback) {
    boolean wasInterrupted = Thread.currentThread().isInterrupted();
    try {
      T value = accessor.get();
      return value != null ? value : fallback;
    } catch (Throwable t) {
      if (t instanceof InterruptedException) {
        wasInterrupted = true;
      }
      return fallback;
    } finally {
      if (wasInterrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * Returns a new {@link ExecutionContext} for a separate execution tree inheriting this context's
   * {@link Environment}, re-snapshotting hooks and independently evaluating {@link
   * TimingMode#SAMPLE} for {@code taskThreadFactory}.
   */
  ExecutionContext withTaskThreadFactory(VirtualThreadFactory taskThreadFactory) {
    return create(taskThreadFactory, this.environment);
  }
}
