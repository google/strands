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

import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

import com.google.errorprone.annotations.CanIgnoreReturnValue;
import com.google.errorprone.annotations.ThreadSafe;
import java.util.Optional;
import org.jspecify.annotations.Nullable;

/**
 * Low-level cross-runtime interoperability SPI consolidating scope-bound submission ({@link
 * ScopeHandle}), execution-tree-level submission and permit sharing ({@link ExecutionTreeHandle}),
 * and pure out-of-scope ambient execution tree discovery ({@link #ambientExecutionTree()}).
 */
@ThreadSafe
public final class StrandsInterop {

  /**
   * Thread-safe handle bound at construction time to an {@code Open} scope and its callsite logical
   * context snapshot, allowing deferred managed-execution submissions into that scope from any
   * thread.
   */
  @ThreadSafe
  public static final class ScopeHandle {
    private final Scope scope;
    private final @Nullable ContextPropagationOperator capturedSnapshot;

    ScopeHandle(Scope scope, @Nullable ContextPropagationOperator capturedSnapshot) {
      this.scope = requireNonNull(scope);
      this.capturedSnapshot = capturedSnapshot;
    }

    /**
     * Conditionally spawns a {@code Cancel and Discard}, uniformly undelivered child strand owned
     * by the captured scope with this handle's captured logical context snapshot.
     *
     * <p>Returns {@link Optional#empty()} without running {@code task} once the captured scope has
     * entered {@code Shutting Down} or {@code Terminated}.
     */
    public <T extends @Nullable Object> Optional<StrandsFuture<T>> tryAsync(
        Task<T, ? extends Throwable> task) {
      requireNonNull(task, "task");
      if (!scope.isOpen()) {
        return Optional.empty();
      }
      AsyncStrand<T> strand =
          new AsyncStrand<>(
              scope, task, ScopeExitPolicy.CANCEL_AND_DISCARD, /* uniformlyUndelivered= */ true);
      if (!strand.tryStartWithSnapshot(capturedSnapshot)) {
        return Optional.empty();
      }
      return Optional.of(bridgeStrandToFuture(strand));
    }

    /**
     * Conditionally dispatches an outcome-less raw continuation slice into the captured scope with
     * this handle's captured logical context snapshot.
     *
     * <p>Returns {@code false} without running {@code slice} once the captured scope has entered
     * {@code Shutting Down} or {@code Terminated}. Non-absorbed escaping exceptions escalate as
     * {@link Environment.UnhandledSource#UNHANDLED_CONTINUATION_SLICE_FAILURE}.
     */
    @CanIgnoreReturnValue
    public boolean tryDispatch(Runnable slice) {
      requireNonNull(slice, "slice");
      return scope.tryDispatchSlice(slice, capturedSnapshot);
    }

    static <T extends @Nullable Object> StrandsFuture<T> bridgeStrandToFuture(
        AsyncStrand<T> strand) {
      StrandsFutureImpl<T> future = new StrandsFutureImpl<>();
      future.setCancelAction(strand::cancel);
      ThreadSafeRunnable onTerminal =
          () -> completeBridgedFuture(strand, future, /* scrubInterrupts= */ true);
      if (strand.registerListener(onTerminal) == null) {
        completeBridgedFuture(strand, future, /* scrubInterrupts= */ false);
      }
      return future;
    }

    private static <T extends @Nullable Object> void completeBridgedFuture(
        AsyncStrand<T> strand, StrandsFutureImpl<T> future, boolean scrubInterrupts) {
      if (scrubInterrupts) {
        // Scrub Strands-internal or absorbed VT interruption before UEH or directExecutor listeners
        // ([CORE-SCOPE-7] / [CORE-FAIL-4] #2).
        var _ = Thread.interrupted();
      }
      Result<T> outcome = requireNonNull(strand.terminalResult());
      if (outcome.isOk()) {
        future.completeWithValue(outcome.value());
        return;
      }
      if (!future.completeWithException(outcome.failure())) {
        // Only State.FAILED under Cancel and Discard has Reportable Failure(s) = none at Scope
        // close ([CORE-FAIL-4]); CANCELLED/TIMED_OUT/SCOPE_SHUTDOWN cleanup failures are already
        // reported by Scope.closeOnExit(). Escalate any non-interruption failure lost to direct
        // handle cancellation synchronously before future.markTerminated() ([INTEROP-SPI-SCOPE-1]
        // #1).
        if (strand.state() == Strand.State.FAILED) {
          Exceptions.escalateUnwindingFailure(
              strand.scope().context().unhandledExceptionHandler(),
              Environment.UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
              outcome.failure());
          if (scrubInterrupts) {
            // escalateUnwindingFailure restores interrupt on absorbed IE; scrub before listeners.
            var _ = Thread.interrupted();
          }
        }
        future.markTerminated();
      }
    }
  }

  /**
   * Snapshot-free thread-safe handle bound only to an execution tree, permitting conditional peer
   * independent top-level scope launches and conditional unscoped permit-sharing callback turns.
   */
  @ThreadSafe
  public static final class ExecutionTreeHandle {
    private final ExecutionContext context;

    ExecutionTreeHandle(ExecutionContext context) {
      this.context = requireNonNull(context);
    }

    /**
     * Conditionally opens a peer independent top-level scope on this execution tree, capturing the
     * submitting thread's active logical context at submission time.
     *
     * <p>Returns {@link Optional#empty()} without running {@code task} or capturing logical context
     * once this execution tree is {@code Terminated}.
     */
    public <T extends @Nullable Object> Optional<StrandsFuture<T>> tryRunIndependentTopLevelScope(
        Task<T, ? extends Throwable> task) {
      requireNonNull(task, "task");
      return context.tryStartIndependentTopLevelScope(task);
    }

    /**
     * Conditionally enqueues an unscoped permit-sharing callback turn onto this execution tree's
     * single-execution scheduler without retaining the tree in {@code Active}.
     *
     * <p>Returns {@code false} without executing {@code turn} or submitting to any backing executor
     * once this execution tree is {@code Terminated}. Accepted turns execute asynchronously without
     * logical context propagation and only if the tree is still {@code Active} when the turn
     * acquires the single-execution permit.
     *
     * <p>{@code turn} must be non-blocking: blocking retains the single-execution permit without
     * unmounting and will self-deadlock if waiting on work in the same execution tree. Any
     * unhandled exception thrown by {@code turn} unconditionally releases the permit and preserves
     * scheduler liveness before propagating to the carrier scheduler or configured backing
     * executor.
     */
    @CanIgnoreReturnValue
    public boolean tryExecuteOnTaskScheduler(Runnable turn) {
      requireNonNull(turn, "turn");
      return context.sequentialExecutor().tryExecuteCallbackTurn(turn);
    }
  }

  /**
   * Conditionally captures a {@link ScopeHandle} bound to the current {@code Open} scope together
   * with a reusable logical context snapshot.
   *
   * <p>Returns {@link Optional#empty()} before invoking logical context capture when called outside
   * any scope or when the current scope is already {@code Shutting Down}.
   */
  public static Optional<ScopeHandle> tryCaptureOpenScopeHandle() {
    if (!Scope.isBound()) {
      return Optional.empty();
    }
    Scope current = Scope.current();
    if (!current.isOpen()) {
      return Optional.empty();
    }
    ContextPropagationOperator op = current.context().contextPropagationOperator();
    ContextPropagationOperator snapshot = op != null ? requireNonNull(op.captureCurrent()) : null;
    return Optional.of(new ScopeHandle(current, snapshot));
  }

  /**
   * Pure O(1), snapshot-free lookup returning the current execution tree's {@link
   * ExecutionTreeHandle} from any current scope ({@code Open} or {@code Shutting Down}), or {@link
   * Optional#empty()} outside any scope.
   */
  public static Optional<ExecutionTreeHandle> findCurrentExecutionTreeHandle() {
    if (!Scope.isBound()) {
      return Optional.empty();
    }
    return Optional.of(Scope.current().context().treeHandle());
  }

  /**
   * Pure O(1) lookup returning the current execution tree's immutable {@link Environment} from any
   * current scope ({@code Open} or {@code Shutting Down}), or {@link Optional#empty()} outside any
   * scope.
   */
  public static Optional<Environment> findCurrentEnvironment() {
    if (!Scope.isBound()) {
      return Optional.empty();
    }
    return Optional.of(Scope.current().context().environment());
  }

  /**
   * Out-of-scope-only read-only discovery returning the ambient {@link ExecutionTreeHandle} exposed
   * by {@link Environment#defaultEnvironment()}, if any.
   *
   * @throws IllegalStateException if called while {@link Strands#inScope()} is {@code true}
   *     (checked before resolving the default environment)
   */
  public static Optional<ExecutionTreeHandle> ambientExecutionTree() {
    checkState(
        !Scope.isBound(),
        "StrandsInterop.ambientExecutionTree() cannot be called from inside a Strands scope.");
    return ambientExecutionTree(Environment.defaultEnvironment());
  }

  /**
   * Out-of-scope-only read-only discovery returning the ambient {@link ExecutionTreeHandle} exposed
   * by {@code environment}, if any.
   *
   * @throws NullPointerException if {@code environment} is {@code null}
   * @throws IllegalStateException if called while {@link Strands#inScope()} is {@code true}
   */
  public static Optional<ExecutionTreeHandle> ambientExecutionTree(Environment environment) {
    requireNonNull(environment, "environment");
    checkState(
        !Scope.isBound(),
        "StrandsInterop.ambientExecutionTree(Environment) cannot be called from inside a Strands"
            + " scope.");
    return requireNonNull(
        environment.findAmbientExecutionTree(),
        "Environment.findAmbientExecutionTree() must not return null");
  }

  private StrandsInterop() {}
}
