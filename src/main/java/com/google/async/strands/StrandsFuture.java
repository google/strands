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

import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.CanIgnoreReturnValue;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import org.jspecify.annotations.Nullable;

/**
 * Unified external completion handle for a top-level Strands scope ({@link Strands#concurrent},
 * {@code StrandsInterop.ExecutionTreeHandle.tryRunIndependentTopLevelScope}) or a bridged child
 * strand ({@code StrandsInterop.ScopeHandle.tryAsync}).
 *
 * <p>Instances are safe for concurrent use by multiple threads (thread-safety of any {@code T}
 * payload remains caller-owned).
 *
 * <p>On completion, this handle resolves with {@code @Nullable T} on success or fails with the
 * unwrapped cause (stripping outer {@link FailedTaskException} and {@link ExecutionException}
 * wrappers with non-null causes while preserving wrapper-carried suppressed exceptions on the
 * unwrapped cause). An uncaught {@link CancellationException} escaping the backed task fails this
 * handle exceptionally ({@link #isDone()} is {@code true}, {@link #isCancelled()} is {@code false},
 * and {@link #get()} throws {@link ExecutionException} wrapping that {@link
 * CancellationException}); {@link #isCancelled()} is {@code true} only for handles returned by
 * {@link #immediateCancelled()} or cancelled directly via {@link #cancel(boolean)}, {@link
 * #cancelAndAwaitTermination()}, or {@link #cancelAndAwaitTermination(Duration)}.
 *
 * <p>Direct non-joining {@link #cancel(boolean)} resolves this handle immediately while
 * unconditionally signalling cooperative cancellation (ignoring {@code mayInterruptIfRunning}).
 * Callers requiring post-unwinding happens-before visibility use {@link #awaitTermination()},
 * {@link #awaitTermination(Duration)}, {@link #cancelAndAwaitTermination()}, {@link
 * #cancelAndAwaitTermination(Duration)}, or {@link #addTerminationListener(Runnable, Executor)}.
 * Termination listeners are isolated so dispatch or execution failures do not prevent remaining
 * termination listeners from running.
 *
 * @param <T> the result type (may be nullable)
 */
@SuppressWarnings(
    "ShouldNotSubclass") // Public Strands Future extension interface per API contract.
public sealed interface StrandsFuture<T extends @Nullable Object> extends ListenableFuture<T>
    permits StrandsFutureImpl {

  /**
   * Returns a {@link StrandsFuture} that is already cancelled and terminated.
   *
   * <p>Intended for adapters and bridges that need to return an already-cancelled handle without
   * launching a live execution (for example, when {@code StrandsInterop.ScopeHandle.tryAsync}
   * returns {@link Optional#empty()}).
   */
  static <T extends @Nullable Object> StrandsFuture<T> immediateCancelled() {
    return StrandsFutureImpl.immediateCancelled();
  }

  /**
   * Resolves this handle as cancelled immediately and unconditionally signals cooperative
   * cancellation to the backed execution, ignoring {@code mayInterruptIfRunning}.
   *
   * <p>Non-blocking and non-suspending (never acts as a Strands suspension point when called from
   * managed execution). Unlike {@link #cancelAndAwaitTermination()}, this method does not wait for
   * unwinding to finish: {@link #isCancelled()} becomes {@code true} and {@link
   * #addListener(Runnable, Executor)} listeners fire immediately while unwinding proceeds
   * asynchronously. Preserves any pre-existing interrupted status on the calling thread.
   *
   * @param mayInterruptIfRunning ignored; cooperative cancellation is always signalled
   * @return {@code true} if this call transitioned the handle to cancelled, or {@code false} if it
   *     was already done
   */
  @Override
  @CanIgnoreReturnValue
  boolean cancel(boolean mayInterruptIfRunning);

  /**
   * Waits interruptibly until the backed execution reaches its terminated state without initiating
   * cancellation.
   *
   * <p>Returns immediately without suspending or checking caller interruption if already
   * terminated. On interruption, clears the calling thread's interrupted status before throwing
   * (following standard Java convention).
   *
   * @throws InterruptedException if the current thread is interrupted while waiting
   */
  void awaitTermination() throws InterruptedException;

  /**
   * Waits interruptibly up to {@code timeout} for the backed execution to reach its terminated
   * state without initiating cancellation.
   *
   * <p>Validates {@code timeout} before inspecting termination. Returns immediately without
   * suspending or checking caller interruption if already terminated or if {@code timeout} is
   * {@link Duration#ZERO}. On interruption, clears the calling thread's interrupted status before
   * throwing.
   *
   * @param timeout the maximum non-negative duration to wait
   * @return {@code true} if the backed execution has reached its terminated state, or {@code false}
   *     if {@code timeout} elapsed first
   * @throws IllegalArgumentException if {@code timeout} is negative
   * @throws InterruptedException if the current thread is interrupted while waiting
   */
  boolean awaitTermination(Duration timeout) throws InterruptedException;

  /**
   * Cooperatively cancels the backed execution (equivalent to {@link #cancel(boolean)}) and waits
   * interruptibly until it reaches its terminated state.
   *
   * <p>Returns immediately without suspending or checking caller interruption if already
   * terminated. On interruption, clears the calling thread's interrupted status before throwing
   * while cancellation remains in effect.
   *
   * @throws InterruptedException if the current thread is interrupted while waiting
   */
  void cancelAndAwaitTermination() throws InterruptedException;

  /**
   * Cooperatively cancels the backed execution and waits interruptibly up to {@code timeout} for it
   * to reach its terminated state.
   *
   * <p>Validates {@code timeout} <em>before</em> cancelling. When {@code timeout} is {@link
   * Duration#ZERO}, still initiates cancellation before returning immediately without suspending or
   * checking caller interruption; likewise returns immediately if already terminated. On
   * interruption, clears the calling thread's interrupted status before throwing while cancellation
   * remains in effect.
   *
   * @param timeout the maximum non-negative duration to wait
   * @return {@code true} if the backed execution reached its terminated state within {@code
   *     timeout}, or {@code false} if {@code timeout} elapsed first
   * @throws IllegalArgumentException if {@code timeout} is negative
   * @throws InterruptedException if the current thread is interrupted while waiting
   */
  boolean cancelAndAwaitTermination(Duration timeout) throws InterruptedException;

  /**
   * Registers a listener to be invoked once on {@code executor} after the backed execution reaches
   * its terminated state (or immediately if already terminated).
   *
   * <p>Non-blocking and non-suspending (never acts as a Strands suspension point when called from
   * managed execution). Unlike {@link #addListener(Runnable, Executor)}, which fires immediately on
   * direct {@link #cancel(boolean)}, termination listeners wait until unwinding and cleanup finish
   * across all completion paths. Listener dispatch exceptions are isolated so remaining termination
   * listeners still execute.
   *
   * @param listener the callback to run once termination completes
   * @param executor the executor on which to dispatch {@code listener}
   */
  void addTerminationListener(Runnable listener, Executor executor);
}
