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
import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

import com.google.errorprone.annotations.CanIgnoreReturnValue;
import com.google.errorprone.annotations.ThreadSafe;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;

/**
 * Low-level cross-runtime interoperability SPI consolidating scope-bound submission ({@link
 * ScopeHandle}), execution-tree-level submission and permit sharing ({@link ExecutionTreeHandle}),
 * pure out-of-scope ambient execution tree discovery ({@link #ambientExecutionTree()}), and
 * tree-owned companion attachments ({@link Attachment}).
 */
@ThreadSafe
public final class StrandsInterop {

  /**
   * Thread-safe, tree-owned closeable resource bound 1:1 to an execution tree for its entire
   * lifetime and closed at most once under the single-execution permit when the tree terminates.
   *
   * <p>{@link #close()} is an active hook that must be thread-safe, non-blocking, and must not
   * re-enter Strands. During normal/teardown termination, exceptions thrown by {@link #close()} are
   * isolated from callers and escalated unwrapped as {@link
   * Environment.UnhandledSource#COMPANION_ATTACHMENT_CLOSE_FAILURE}; during synchronous
   * post-provisioning launch-failure rollback, close failures are attached as suppressed onto the
   * launch exception.
   */
  @ThreadSafe
  public interface Attachment extends AutoCloseable {}

  /**
   * Reusable per-tree active factory invoked eagerly on the initiating thread when a new execution
   * tree is created.
   *
   * <p>Implementations must be thread-safe, non-blocking, and must not re-enter Strands. Because
   * nested execution trees inherit their enclosing scope's {@link Environment}, {@link
   * #create(ExecutionTreeHandle)} must return a fresh {@link Attachment} per tree (or {@code null})
   * rather than sharing a mutable attachment across trees. Submissions on {@code treeHandle} refuse
   * conditionally until initial tree launch commits.
   */
  @FunctionalInterface
  @ThreadSafe
  public interface AttachmentFactory {
    /**
     * Creates a fresh {@link Attachment} for {@code treeHandle}, or returns {@code null} if no
     * attachment is needed for that execution tree.
     */
    @Nullable Attachment create(ExecutionTreeHandle treeHandle);
  }

  /**
   * Thread-safe handle bound at construction time to an {@code Open} scope and its callsite logical
   * context snapshot, allowing deferred managed-execution submissions into that scope from any
   * thread.
   */
  @ThreadSafe
  public static final class ScopeHandle {
    @ThreadSafe
    private record BoundScope(Scope scope, @Nullable ContextPropagationOperator capturedSnapshot) {}

    // Cleared on first observed post-close refusal so outliving handles release both Scope and
    // captured logical context snapshots.
    @SuppressWarnings("ThreadSafe") private volatile @Nullable BoundScope bound;

    ScopeHandle(Scope scope, @Nullable ContextPropagationOperator capturedSnapshot) {
      this.bound = new BoundScope(requireNonNull(scope), capturedSnapshot);
    }

    // Visible for testing.
    boolean isDetached() {
      return bound == null;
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
      BoundScope b = this.bound;
      if (b == null) {
        return Optional.empty();
      }
      ExecutionContext ctx = b.scope.contextOrNull();
      if (ctx == null || !b.scope.isOpen()) {
        this.bound = null;
        return Optional.empty();
      }
      AsyncStrand<T> strand =
          new AsyncStrand<>(
              b.scope,
              ctx,
              task,
              ScopeExitPolicy.CANCEL_AND_DISCARD,
              /* uniformlyUndelivered= */ true);
      if (!strand.tryStartWithSnapshot(b.capturedSnapshot)) {
        this.bound = null;
        return Optional.empty();
      }
      return Optional.of(bridgeStrandToFuture(strand, ctx));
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
      BoundScope b = this.bound;
      if (b == null) {
        return false;
      }
      if (!b.scope.tryDispatchSlice(slice, b.capturedSnapshot)) {
        this.bound = null;
        return false;
      }
      return true;
    }

    static <T extends @Nullable Object> StrandsFuture<T> bridgeStrandToFuture(
        AsyncStrand<T> strand) {
      return bridgeStrandToFuture(strand, strand.scope().context());
    }

    private static <T extends @Nullable Object> StrandsFuture<T> bridgeStrandToFuture(
        AsyncStrand<T> strand, ExecutionContext ctx) {
      StrandsFutureImpl<T> future = new StrandsFutureImpl<>();
      future.setCancelAction(strand::cancel);
      ThreadSafeRunnable onTerminal =
          () -> completeBridgedFuture(strand, ctx, future, /* scrubInterrupts= */ true);
      if (strand.registerListener(onTerminal) == null) {
        completeBridgedFuture(strand, ctx, future, /* scrubInterrupts= */ false);
      }
      return future;
    }

    private static <T extends @Nullable Object> void completeBridgedFuture(
        AsyncStrand<T> strand,
        ExecutionContext ctx,
        StrandsFutureImpl<T> future,
        boolean scrubInterrupts) {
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
              ctx.unhandledExceptionHandler(),
              Environment.UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
              outcome.failure());
          // escalateUnwindingFailure restores interrupt on absorbed IE; scrub before listeners.
          var _ = Thread.interrupted();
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
    @SuppressWarnings("ThreadSafe") // Cleared once the execution tree transitions to Terminated.
    private volatile @Nullable ExecutionContext context;

    ExecutionTreeHandle(ExecutionContext context) {
      this.context = requireNonNull(context);
    }

    void detach() {
      this.context = null;
    }

    // Visible for testing.
    @Nullable ExecutionContext context() {
      return context;
    }

    /**
     * Conditionally opens a peer independent top-level scope on this execution tree, capturing the
     * submitting thread's active logical context at submission time.
     *
     * <p>Returns {@link Optional#empty()} without running {@code task} or capturing logical context
     * before initial tree launch commits or once this execution tree is {@code Terminated}.
     */
    public <T extends @Nullable Object> Optional<StrandsFuture<T>> tryRunIndependentTopLevelScope(
        Task<T, ? extends Throwable> task) {
      requireNonNull(task, "task");
      ExecutionContext ctx = this.context;
      return ctx == null ? Optional.empty() : ctx.tryStartIndependentTopLevelScope(task);
    }

    /**
     * Conditionally enqueues an unscoped permit-sharing callback turn onto this execution tree's
     * single-execution scheduler without retaining the tree in {@code Active}.
     *
     * <p>Returns {@code false} without executing {@code turn} or submitting to any backing executor
     * before initial tree launch commits or once this execution tree is {@code Terminated}.
     * Accepted turns execute asynchronously without logical context propagation and only if the
     * tree is still {@code Active} when the turn acquires the single-execution permit.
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
      ExecutionContext ctx = this.context;
      return ctx != null && ctx.tryExecuteCallbackTurn(turn);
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

  /**
   * Returns a derived {@link Environment} forwarding all hooks to {@code base} and configuring
   * {@code factory} as a reusable per-tree companion attachment provider.
   *
   * <p>An environment-configured attachment factory unconditionally shadows any process-wide
   * default attachment factory, even when {@code factory.create(treeHandle)} returns {@code null}.
   * Calling this method again on a derived environment replaces the outer attachment factory while
   * preserving forwarded hooks; policy overlays created via {@link Environment#configureOverlay()}
   * forward the configured factory to their base environment.
   *
   * @throws NullPointerException if {@code base} or {@code factory} is {@code null}
   */
  public static Environment withAttachmentFactory(Environment base, AttachmentFactory factory) {
    requireNonNull(base, "base");
    requireNonNull(factory, "factory");
    return EnvironmentOverlayConfig.withAttachmentFactory(base, factory);
  }

  /**
   * Registers, replaces, or clears the process-wide default companion {@link AttachmentFactory}
   * consulted strictly for newly started execution trees whose resolved {@link Environment} does
   * not configure one via {@link #withAttachmentFactory(Environment, AttachmentFactory)}.
   *
   * <p>Passing a non-null {@code factory} claims or idempotently replaces the factory under {@code
   * frameworkId}; passing {@code null} clears the factory and releases {@code frameworkId}'s claim
   * (no-op if currently unclaimed). Registering or clearing under a distinct {@code frameworkId}
   * while another identifier holds the claim throws {@link IllegalStateException}.
   *
   * @throws NullPointerException if {@code frameworkId} is {@code null}
   * @throws IllegalArgumentException if {@code frameworkId} is blank
   * @throws IllegalStateException if a different {@code frameworkId} currently holds the claim
   */
  public static void registerDefaultAttachmentFactory(
      String frameworkId, @Nullable AttachmentFactory factory) {
    requireNonNull(frameworkId, "frameworkId");
    checkArgument(!frameworkId.isBlank(), "frameworkId must not be blank");
    DefaultAttachment replacement =
        factory != null ? new DefaultAttachment(frameworkId, factory) : null;
    while (true) {
      DefaultAttachment current = defaultAttachment.get();
      if (current == null) {
        if (replacement == null) {
          return;
        }
      } else if (!current.frameworkId().equals(frameworkId)) {
        String action = replacement == null ? "clear using" : "register for";
        throw new IllegalStateException(
            "Default attachment factory is already claimed by '"
                + current.frameworkId()
                + "'; cannot "
                + action
                + " '"
                + frameworkId
                + "'.");
      }
      if (defaultAttachment.compareAndSet(current, replacement)) {
        return;
      }
    }
  }

  /**
   * Returns the current execution tree's companion {@link Attachment} from any current scope
   * ({@code Open} or {@code Shutting Down}), or {@code null} if this execution tree has no bound
   * attachment.
   *
   * @throws IllegalStateException if called outside any Strands scope
   */
  public static @Nullable Attachment currentAttachment() {
    return Scope.current().context().attachment();
  }

  @ThreadSafe
  private record DefaultAttachment(String frameworkId, AttachmentFactory factory) {}

  private static final AtomicReference<@Nullable DefaultAttachment> defaultAttachment =
      new AtomicReference<>();

  static @Nullable AttachmentFactory currentDefaultFactory() {
    DefaultAttachment current = defaultAttachment.get();
    return current != null ? current.factory() : null;
  }

  private StrandsInterop() {}
}
