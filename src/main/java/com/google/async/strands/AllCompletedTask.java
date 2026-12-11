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

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Arrays.stream;
import static java.util.Objects.requireNonNull;

import java.util.concurrent.CountDownLatch;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;

/**
 * A {@link AsyncStrand.CancellableTask} that collects the results of one or more Strands into a
 * {@link Stream} of {@link Result} instances that maintains the order of the elements. It waits for
 * all elements to complete (either successfully or with a failure) only cancelling them if the
 * current thread is interrupted while waiting.
 */
final class AllCompletedTask<T extends @Nullable Object>
    implements AsyncStrand.CancellableTask<Stream<Result<T>>, InterruptedException> {

  private final Strand<T>[] elements;
  private volatile @Nullable AsyncStrand<?> owner;
  private volatile boolean finished;
  private volatile boolean cancelled;

  AllCompletedTask(Strand<T>... elements) {
    checkArgument(elements.length > 0, "At least one element must be provided");
    this.elements = elements;
  }

  @Override
  public Stream<Result<T>> run() throws InterruptedException {
    CountDownLatch done = new CountDownLatch(elements.length);
    @SuppressWarnings("unchecked") // Array of generic type.
    Result<T>[] results = (Result<T>[]) new Result<?>[elements.length];
    AbstractStrand.@Nullable ListenerRegistration[] registrations =
        new AbstractStrand.@Nullable ListenerRegistration[elements.length];

    try {
      for (int i = 0; i < elements.length; i++) {
        int index = i;
        AbstractStrand<T> strand = (AbstractStrand<T>) elements[i];
        ThreadSafeRunnable onComplete =
            () -> {
              if (finished) {
                return;
              }
              results[index] = requireNonNull(strand.terminalResult());
              done.countDown();
            };
        AbstractStrand.ListenerRegistration reg = strand.registerListener(onComplete);
        if (reg == null) {
          onComplete.run();
        } else {
          registrations[index] = reg;
        }
      }
      // Wait for all candidates to complete.
      done.await();
      if (!((AbstractStrand<T>) elements[0]).scope().isOpen()) {
        AsyncStrand<?> ownerStrand = this.owner;
        if (ownerStrand != null) {
          var _ = ownerStrand.initiateScopeShutdown();
        }
        throw new InterruptedException();
      }
      if (cancelled) {
        throw new InterruptedException();
      }
    } catch (InterruptedException e) {
      // The current thread - not the element threads - was interrupted while waiting. Detach
      // listeners in finally so cancelled/shutdown elements stay undelivered for Scope Part 2
      // Disposition; AsyncStrand invokes cancel(stopState) with the exact early-termination cause.
      Thread.currentThread().interrupt(); // Restore the interrupted status
      throw e;
    } finally {
      finished = true;
      closeRegistrations(registrations);
    }
    for (Strand<T> element : elements) {
      ((AbstractStrand<T>) element).markOutcomeDelivered();
    }
    return stream(results);
  }

  private static void closeRegistrations(
      AbstractStrand.@Nullable ListenerRegistration[] registrations) {
    for (int i = 0; i < registrations.length; i++) {
      AbstractStrand.ListenerRegistration reg = registrations[i];
      if (reg != null) {
        reg.close();
        registrations[i] = null;
      }
    }
  }

  @Override
  public void bindOwner(AsyncStrand<?> owner) {
    this.owner = owner;
  }

  @Override
  public void cancel() {
    cancel(Strand.State.CANCELLED);
  }

  @Override
  public void cancel(Strand.State stopState) {
    cancelled = true;
    finished = true;
    if (stopState == Strand.State.SCOPE_SHUTDOWN) {
      // Owning Scope Shutdown interrupts same-Scope candidates directly into SCOPE_SHUTDOWN and
      // preserves pre-shutdown FAILED outcomes for Scope Part 2 Disposition ([COMP-RULES-1.2]).
      return;
    }
    for (Strand<T> element : elements) {
      element.cancel();
    }
  }
}
