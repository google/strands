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

import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodHandles.Lookup;
import java.lang.invoke.VarHandle;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;

/**
 * A {@link AsyncStrand.CancellableTask} that collects the results of one or more Strands into a
 * {@link Stream} that maintains the order of the elements. If an element strand fails, this task
 * will fail with the first failure encountered from any of the elements and cancel all remaining
 * strands.
 */
final class AllSuccessfulTask<T extends @Nullable Object>
    implements AsyncStrand.CancellableTask<Stream<T>, Throwable> {

  private static final VarHandle FAILURE_HANDLE;

  static {
    try {
      Lookup lookup = MethodHandles.lookup();
      FAILURE_HANDLE = lookup.findVarHandle(AllSuccessfulTask.class, "failure", Throwable.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private final Strand<T>[] elements;
  private volatile @Nullable AsyncStrand<?> owner;
  private volatile boolean finished;
  private volatile boolean cancelled;
  private volatile @Nullable Strand<T> failingElement;
  private volatile @Nullable Throwable failure;

  AllSuccessfulTask(Strand<T>... elements) {
    checkArgument(elements.length > 0, "At least one element must be provided");
    this.elements = elements;
  }

  @Override
  public Stream<T> run() throws Throwable {
    AtomicInteger pendingCount = new AtomicInteger(elements.length);
    CountDownLatch done = new CountDownLatch(1);
    @SuppressWarnings("unchecked") // Array of generic type.
    T[] results = (T[]) new Object[elements.length];
    AbstractStrand.@Nullable ListenerRegistration[] registrations =
        new AbstractStrand.@Nullable ListenerRegistration[elements.length];

    try {
      process:
      for (int i = 0; i < elements.length; i++) {
        int index = i;
        AbstractStrand<T> strand = (AbstractStrand<T>) elements[i];
        ThreadSafeRunnable onComplete =
            () -> {
              if (finished) {
                return;
              }
              Result<T> result = requireNonNull(strand.terminalResult());
              if (result.isOk()) {
                results[index] = result.value();
                if (pendingCount.decrementAndGet() == 0) {
                  done.countDown();
                }
              } else {
                @SuppressWarnings("nullness") // compareAndSet accepts null without issue.
                boolean wonFailure = FAILURE_HANDLE.compareAndSet(this, null, result.failure());
                if (wonFailure) {
                  failingElement = strand;
                  finished = true;
                  done.countDown();
                }
              }
            };
        switch (strand.state()) {
          case SUCCEEDED -> {
            onComplete.run();
            continue;
          }
          case FAILED, CANCELLED, TIMED_OUT, SCOPE_SHUTDOWN -> {
            onComplete.run();
            break process;
          }
          default -> {
            AbstractStrand.ListenerRegistration reg = strand.registerListener(onComplete);
            if (reg == null) {
              // Race condition where the strand completed between the switch statement and now.
              onComplete.run();
              if (finished) {
                break process;
              }
            } else {
              registrations[index] = reg;
            }
          }
        }
      }
      // Wait for one candidate to fail or all to complete successfully.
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
    if (failure == null) {
      for (Strand<T> element : elements) {
        ((AbstractStrand<T>) element).markOutcomeDelivered();
      }
      return stream(results);
    }
    Strand<T> failed = requireNonNull(failingElement);
    ((AbstractStrand<T>) failed).markOutcomeDelivered();
    for (Strand<T> element : elements) {
      if (element != failed) {
        element.cancel();
      }
    }
    throw requireNonNull(failure);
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
