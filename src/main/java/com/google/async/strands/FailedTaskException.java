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

/**
 * Exception thrown by propagating Strands boundaries (such as {@link Strand#await()}, {@link
 * Result#get()}, and scope normal-exit policy actions) when an outcome is a failure rather than a
 * value.
 */
public final class FailedTaskException extends RuntimeException {
  /**
   * Wraps the provided {@code cause} in a {@link FailedTaskException} if it is not already a {@code
   * FailedTaskException}.
   */
  public static FailedTaskException wrap(Throwable cause) {
    if (cause instanceof FailedTaskException x) {
      return x;
    }
    return new FailedTaskException(cause);
  }

  /** Creates a {@link FailedTaskException} wrapping the non-null {@code cause}. */
  public FailedTaskException(Throwable cause) {
    super(requireNonNull(cause, "cause"));
  }

  @Override
  public synchronized Throwable getCause() {
    return requireNonNull(super.getCause());
  }
}
