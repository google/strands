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
 * Unchecked core early-termination failure synthesized when a {@link Strand} is stopped early by
 * its owning scope's shutdown, or when a {@link Strand} or top-level scope is pre-interrupted
 * before its first permit turn.
 *
 * <p>This exception is distinct from {@link java.util.concurrent.CancellationException}, {@link
 * java.util.concurrent.TimeoutException}, and {@link InterruptedException} so callers and observers
 * can distinguish scope shutdown from explicit cancellation, deadlines, and waiter interruption.
 */
public final class ScopeShutdownException extends RuntimeException {

  public ScopeShutdownException() {
    super();
  }

  public ScopeShutdownException(@Nullable String message) {
    super(message);
  }

  public ScopeShutdownException(@Nullable String message, @Nullable Throwable cause) {
    super(message, cause);
  }

  public ScopeShutdownException(@Nullable Throwable cause) {
    super(cause);
  }
}
