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

import org.jspecify.annotations.Nullable;

/**
 * A functional interface similar to {@link Runnable} that possibly throws a specific (possibly
 * checked) exception.
 */
@FunctionalInterface
public interface VoidTask<X extends Throwable> {
  /**
   * Executes this task.
   *
   * @throws X if the task fails
   */
  void run() throws X;

  /** Adapts this {@link VoidTask} to a {@link Task} returning {@code null}. */
  default Task<@Nullable Void, X> asTask() {
    return () -> {
      run();
      return null;
    };
  }
}
