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
import java.util.function.UnaryOperator;

/**
 * An operator that wraps a {@link Runnable} to run it with propagated logical context.
 *
 * <p>When a new managed-execution virtual thread is started, {@link #apply(Runnable)} is called on
 * the initiating thread to capture the active logical context and return a non-null wrapper that
 * installs it around the target {@link Runnable} and unconditionally restores the previous context
 * before returning.
 *
 * <p>All methods on {@link ContextPropagationOperator} and the wrappers they produce execute as
 * active runtime hooks: they must be non-blocking, must not re-enter Strands, and must never return
 * {@code null}.
 *
 * <p><strong>Composition warning:</strong> Because this interface is a {@link FunctionalInterface},
 * decorating an existing operator via a lambda (for example, {@code r -> op.apply(other.apply(r))})
 * silently drops any overridden {@link #captureCurrent()} and {@link #discard(Runnable)} behavior,
 * which can break deferred replay or leak capture-time resources for one-shot, reference-counted,
 * or non-reentrant/non-thread-safe operators. When wrapping any operator that overrides {@link
 * #captureCurrent()} or {@link #discard(Runnable)}, implement this interface explicitly and
 * coordinate capture and discard across each wrapped layer.
 */
@ThreadSafe
@FunctionalInterface
public interface ContextPropagationOperator extends UnaryOperator<Runnable> {
  /**
   * Returns a context operator that validates its input is non-null and returns it unchanged
   * without propagating any context.
   */
  static ContextPropagationOperator identity() {
    return ContextPropagationOperators.Identity.INSTANCE;
  }

  /**
   * Captures the active logical context on the calling thread (or reuses the context captured by a
   * snapshot returned from {@link #captureCurrent()}) and returns a non-null {@link Runnable} that
   * installs that context around {@code runnable} and restores the previous context unconditionally
   * before returning.
   *
   * <p>If the returned wrapper throws before entering {@code runnable.run()}, it must release any
   * partially installed state before throwing because neither context restore nor {@link
   * #discard(Runnable)} will be called.
   */
  @Override
  Runnable apply(Runnable runnable);

  /**
   * Captures the context active on the calling thread (or, on a snapshot returned from {@link
   * #captureCurrent()}, reuses that captured context) and returns a reusable, non-null {@link
   * ContextPropagationOperator} snapshot that installs that captured context onto every {@link
   * Runnable} passed to {@link #apply(Runnable)}, regardless of which thread invokes {@link
   * #apply(Runnable)}.
   *
   * <p>The default implementation invokes {@link #apply(Runnable)} once on the calling thread
   * (throwing {@link NullPointerException} if {@link #apply(Runnable)} returns {@code null}) and
   * reuses that wrapped {@link Runnable} across zero or more (potentially concurrent or
   * suspension-interleaved) deferred executions; its returned snapshot rejects a {@code null}
   * {@code runnable} with {@link NullPointerException}. Implementations whose {@link
   * #apply(Runnable)} returns a one-shot, reference-counted, or non-reentrant/non-thread-safe
   * {@link Runnable} must override this method to snapshot the current context once and construct a
   * fresh wrapper on each {@link #apply(Runnable)} call that does not require {@link
   * #discard(Runnable)}.
   */
  default ContextPropagationOperator captureCurrent() {
    return ContextPropagationOperators.capture(this);
  }

  /**
   * Releases any capture-time resources associated with a {@link Runnable} previously returned by a
   * direct {@link #apply(Runnable)} call that will never be executed (for example, due to
   * pre-cancellation before execution starts, post-capture conditional submission refusal, or a
   * post-capture synchronous launch failure).
   *
   * <p>Called at most once on an unexecuted direct {@link #apply(Runnable)} result (mutually
   * exclusive with entering {@code wrapped.run()}, and never invoked on wrappers produced by {@link
   * #captureCurrent()}). The default implementation validates {@code wrapped} is non-null and
   * performs no other work.
   */
  default void discard(Runnable wrapped) {
    requireNonNull(wrapped, "wrapped");
  }
}
