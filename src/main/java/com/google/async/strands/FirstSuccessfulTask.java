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
import static java.util.Objects.requireNonNull;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodHandles.Lookup;
import java.lang.invoke.VarHandle;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import org.jspecify.annotations.Nullable;

/**
 * A {@link AsyncStrand.CancellableTask} that is the evaluates to the result of the first candidate
 * Strand to complete successfully; any remaining candidates are cancelled. If all candidates fail,
 * the failure of the first candidate to fail is thrown with the failures of the other candidates as
 * suppressed exceptions.
 */
final class FirstSuccessfulTask<T extends @Nullable Object>
    implements AsyncStrand.CancellableTask<T, Throwable> {

  private static final VarHandle SUCCESS_HANDLE;

  static {
    try {
      Lookup lookup = MethodHandles.lookup();
      SUCCESS_HANDLE = lookup.findVarHandle(FirstSuccessfulTask.class, "success", boolean.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private final Strand<T>[] candidates;
  private volatile @Nullable AsyncStrand<?> owner;
  private volatile boolean finished;
  private volatile boolean cancelled;
  private volatile boolean success;
  private volatile @Nullable Strand<T> winner;
  private volatile @Nullable T result;

  FirstSuccessfulTask(Strand<T>... candidates) {
    checkArgument(candidates.length > 0, "At least one candidate must be provided");
    this.candidates = candidates;
  }

  @Override
  public T run() throws Throwable {
    AtomicInteger pendingCount = new AtomicInteger(candidates.length);
    AtomicInteger firstFailureIndex = new AtomicInteger(-1);
    @Nullable Throwable[] failures = new @Nullable Throwable[candidates.length];
    CountDownLatch latch = new CountDownLatch(1);
    AbstractStrand.@Nullable ListenerRegistration[] registrations =
        new AbstractStrand.@Nullable ListenerRegistration[candidates.length];

    try {
      process:
      for (int i = 0; i < candidates.length; i++) {
        int index = i;
        AbstractStrand<T> strand = (AbstractStrand<T>) candidates[i];
        ThreadSafeRunnable onComplete =
            () -> {
              if (finished) {
                return;
              }
              Result<T> outcome = requireNonNull(strand.terminalResult());
              if (outcome.isOk()) {
                if (SUCCESS_HANDLE.compareAndSet(this, false, true)) {
                  this.winner = strand;
                  this.result = outcome.value();
                  finished = true;
                  latch.countDown(); // We have a result, release everything.
                }
                return;
              } else {
                failures[index] = requireNonNull(outcome.failure());
                firstFailureIndex.compareAndSet(-1, index);
              }
              if (pendingCount.decrementAndGet() == 0) {
                latch.countDown(); // Mark this candidate as done.
              }
            };
        switch (strand.state()) {
          case SUCCEEDED -> {
            onComplete.run();
            break process;
          }
          case FAILED, CANCELLED, TIMED_OUT, SCOPE_SHUTDOWN -> {
            onComplete.run();
            continue;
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
      // Wait for one candidate to complete successfully or all to fail.
      latch.await();
      if (!((AbstractStrand<T>) candidates[0]).scope().isOpen()) {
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
      // The current thread was interrupted (NOT the candidate threads) while waiting. Detach
      // listeners in finally so cancelled/shutdown candidates stay undelivered for Scope Part 2
      // Disposition; AsyncStrand invokes cancel(stopState) with the exact early-termination cause.
      Thread.currentThread().interrupt(); // Restore the interrupted status
      throw e;
    } finally {
      finished = true;
      closeRegistrations(registrations);
    }
    if (success) {
      Strand<T> winningCandidate = requireNonNull(winner);
      ((AbstractStrand<T>) winningCandidate).markOutcomeDelivered();
      for (Strand<T> candidate : candidates) {
        if (candidate != winningCandidate) {
          candidate.cancel();
        }
      }
      return (T) result;
    }
    for (Strand<T> candidate : candidates) {
      ((AbstractStrand<T>) candidate).markOutcomeDelivered();
    }
    int primaryIdx = firstFailureIndex.get();
    Throwable primary = requireNonNull(failures[primaryIdx]);
    List<Throwable> secondaries = new ArrayList<>(failures.length - 1);
    for (int i = 0; i < failures.length; i++) {
      if (i != primaryIdx && failures[i] != null) {
        secondaries.add(requireNonNull(failures[i]));
      }
    }
    Exceptions.addAllSuppressedSafe(primary, secondaries);
    throw primary;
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
    for (Strand<T> candidate : candidates) {
      candidate.cancel();
    }
  }
}
