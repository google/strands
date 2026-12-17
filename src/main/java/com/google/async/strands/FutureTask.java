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

import java.util.concurrent.CancellationException;
import java.util.concurrent.Future;
import org.jspecify.annotations.Nullable;

/** A {@link AsyncStrand.CancellableTask} that wraps a {@link Future} as its task. */
final class FutureTask<T extends @Nullable Object>
    implements AsyncStrand.CancellableTask<T, Throwable> {
  private final Future<? extends T> future;
  private volatile boolean cancelRequested;

  FutureTask(Future<? extends T> future) {
    this.future = future;
  }

  @Override
  // Implements CancellableTask<T, Throwable>; AsyncStrand explicitly handles InterruptedException.
  @SuppressWarnings("InterruptedExceptionSwallowed")
  public T run() throws Throwable {
    try {
      return future.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt(); // Restore the interrupted status
      throw e;
    } catch (CancellationException e) {
      if (cancelRequested) {
        // Expected wakeup from cancel() calling future.cancel(true) during early-termination
        // unwinding; convert to InterruptedException so AsyncStrand absorbs it cleanly instead of
        // attaching it as a spurious suppressed cleanup failure.
        throw new InterruptedException();
      }
      throw e;
    }
  }

  @Override
  @SuppressWarnings("Interruption") // Propagating the interruption to the future.
  public void cancel() {
    cancelRequested = true;
    future.cancel(true);
  }
}
