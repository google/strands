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

import java.util.concurrent.Callable;
import org.jspecify.annotations.Nullable;

/**
 * A functional interface similar to {@link java.util.concurrent.Callable} that possibly throws a
 * specific (possibly checked) exception.
 */
@FunctionalInterface
public interface Task<T extends @Nullable Object, X extends Throwable> {
  /**
   * Returns the result of running this task.
   *
   * @throws X if the task fails
   */
  T run() throws X;

  /** Returns a {@link Task} that runs the given {@link Runnable} and returns {@code null}. */
  static Task<@Nullable Void, RuntimeException> of(Runnable runnable) {
    requireNonNull(runnable, "runnable");
    return () -> {
      runnable.run();
      return null;
    };
  }

  /** Returns a {@link Task} that runs the given {@link Callable} and returns its result. */
  static <T extends @Nullable Object> Task<T, Exception> of(Callable<? extends T> callable) {
    requireNonNull(callable, "callable");
    return callable::call;
  }
}
