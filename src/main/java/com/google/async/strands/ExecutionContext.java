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
import static java.util.concurrent.TimeUnit.MINUTES;

import com.google.common.flogger.GoogleLogger;
import com.google.errorprone.annotations.ThreadSafe;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.concurrent.locks.LockSupport;
import org.jspecify.annotations.Nullable;

/**
 * Execution-tree-scoped runtime state shared across all peer top-level scopes, child scopes,
 * strands, and permit-sharing callback turns within one isolated execution tree.
 *
 * <p>Implements a 2-state lifecycle ({@code Active} while {@code activeTopLevelScopes > 0} ->
 * {@code Terminated}), eager companion attachment provisioning, passive hook isolation for
 * observability/UEH hooks, and the unified 5-stage {@code [CORE-EXEC-6]} top-level scope virtual
 * thread envelope.
 */
@ThreadSafe
final class ExecutionContext {

  private static final GoogleLogger logger = GoogleLogger.forEnclosingClass();

  private static final VarHandle ACTIVE_TOP_LEVEL_SCOPES_HANDLE;
  private static final VarHandle TOP_LEVEL_CREATE_STATE_HANDLE;
  private static final VarHandle TOP_LEVEL_INTERRUPT_STATE_HANDLE;
  private static final Object CREATE_DONE = new Object();
  private static final int ROOT_INTERRUPT_UNSEALED = 0;
  private static final int ROOT_INTERRUPT_IN_FLIGHT = 1;
  private static final int ROOT_INTERRUPT_SEALED = 2;
  private static final int ROOT_INTERRUPT_SEALED_WAITING = 3;

  static {
    try {
      MethodHandles.Lookup lookup = MethodHandles.lookup();
      ACTIVE_TOP_LEVEL_SCOPES_HANDLE =
          lookup.findVarHandle(ExecutionContext.class, "activeTopLevelScopes", int.class);
      TOP_LEVEL_CREATE_STATE_HANDLE =
          lookup.findVarHandle(TopLevelScopeRun.class, "createState", Object.class);
      TOP_LEVEL_INTERRUPT_STATE_HANDLE =
          lookup.findVarHandle(TopLevelScopeRun.class, "interruptState", int.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private final VirtualThreadFactory taskThreadFactory;
  private final SequentialExecutor sequentialExecutor;
  private final Environment environment;
  private final EventListener eventListener;
  private final boolean timingEnabled;
  private final @Nullable ContextPropagationOperator contextPropagationOperator;
  private final Environment.UnhandledExceptionHandler unhandledExceptionHandler;
  private final StrandsInterop.ExecutionTreeHandle treeHandle;

  // Single-writer / single-clearer: assigned eagerly during createForNewTree() and cleared once on
  // single-shot tree termination so retained handles never pin closed attachment graphs in memory.
  @SuppressWarnings("ThreadSafe") private volatile StrandsInterop.@Nullable Attachment attachment;

  @SuppressWarnings("ThreadSafe") // VarHandle guarded (-1: pre-launch, 1..N: Active, 0: Terminated).
  private volatile int activeTopLevelScopes = -1;

  // Safe: all other fields are initialized before constructing ExecutionTreeHandle, which only
  // stores this reference without reading any fields or publishing it during construction.
  @SuppressWarnings("initialization")
  private ExecutionContext(
      VirtualThreadFactory taskThreadFactory,
      SequentialExecutor sequentialExecutor,
      Environment environment,
      EventListener eventListener,
      boolean timingEnabled,
      @Nullable ContextPropagationOperator contextPropagationOperator,
      Environment.UnhandledExceptionHandler unhandledExceptionHandler) {
    this.taskThreadFactory = taskThreadFactory;
    this.sequentialExecutor = sequentialExecutor;
    this.environment = environment;
    this.eventListener = eventListener;
    this.timingEnabled = timingEnabled;
    this.contextPropagationOperator = contextPropagationOperator;
    this.unhandledExceptionHandler = unhandledExceptionHandler;
    // Gate SequentialExecutor only on Terminated (== 0), not pre-launch (-1), so the initial
    // Main Top-Level Scope's vt.start() can enqueue while external ExecutionTreeHandle submissions
    // still refuse on activeTopLevelScopes <= 0 until initial launch commits.
    sequentialExecutor.setTreeClosingCheck(() -> this.activeTopLevelScopes == 0);
    this.treeHandle = new StrandsInterop.ExecutionTreeHandle(this);
  }

  /**
   * Resolves all environment hooks (validating custom backing executor / virtual thread scheduling
   * fail-closed) and creates a new execution-tree context.
   */
  static ExecutionContext createForNewTree(Environment environment) {
    requireNonNull(environment, "environment");

    // Active Hook: backingExecutor() — validate fail-closed.
    Optional<Executor> backingExecutorOpt =
        requireNonNull(environment.backingExecutor(), "Environment.backingExecutor()");
    VirtualThreadFactory taskThreadFactory =
        VirtualThreadFactory.taskForBackingExecutor(backingExecutorOpt.orElse(null));
    SequentialExecutor sequentialExecutor = taskThreadFactory.scheduler();

    // Active Hook: contextPropagationOperator().
    Optional<ContextPropagationOperator> contextOpOpt =
        requireNonNull(
            environment.contextPropagationOperator(), "Environment.contextPropagationOperator()");
    @Nullable ContextPropagationOperator contextOp = contextOpOpt.orElse(null);

    // Passive Hooks (isolated on throw, falling back to built-in defaults).
    EventListener listener =
        Environment.snapshotPassiveHook(
            environment::eventListener,
            EventListener.EMPTY,
            Environment.PassiveHook.EVENT_LISTENER);
    // Reference identity is intentional: EventListener.EMPTY is the no-op sentinel singleton.
    @SuppressWarnings("ReferenceEquality")
    boolean emptyListener = listener == EventListener.EMPTY;
    boolean timingEnabled =
        !emptyListener
            && Environment.snapshotPassiveHook(
                        environment::timingMode,
                        TimingMode.OFF,
                        Environment.PassiveHook.TIMING_MODE)
                    .effectiveFor(taskThreadFactory)
                == TimingMode.FULL;
    Environment.UnhandledExceptionHandler ueh =
        Environment.snapshotPassiveHook(
            environment::unhandledExceptionHandler,
            Environment.UnhandledExceptionHandler.DEFAULT,
            Environment.PassiveHook.UNHANDLED_EXCEPTION_HANDLER);

    ExecutionContext context =
        new ExecutionContext(
            taskThreadFactory,
            sequentialExecutor,
            environment,
            listener,
            timingEnabled,
            contextOp,
            ueh);

    // Eager Companion Attachment provisioning (Mode 1 unconditionally shadows Mode 2).
    StrandsInterop.AttachmentFactory envFactory = environment.attachmentFactory();
    StrandsInterop.AttachmentFactory factory =
        envFactory != null ? envFactory : StrandsInterop.currentDefaultFactory();
    if (factory != null) {
      try {
        context.attachment = factory.create(context.treeHandle());
      } catch (Throwable createFailure) {
        ACTIVE_TOP_LEVEL_SCOPES_HANDLE.setVolatile(context, 0);
        context.treeHandle().detach();
        sequentialExecutor.terminateFromRollback(() -> {});
        throw createFailure;
      }
    }

    return context;
  }

  VirtualThreadFactory taskThreadFactory() {
    return taskThreadFactory;
  }

  // Visible for testing.
  SequentialExecutor sequentialExecutor() {
    return sequentialExecutor;
  }

  Environment environment() {
    return environment;
  }

  StrandsInterop.ExecutionTreeHandle treeHandle() {
    return treeHandle;
  }

  @SuppressWarnings("ReferenceEquality") // Singleton identity check against EventListener.EMPTY.
  boolean hasEventListener() {
    return eventListener != EventListener.EMPTY;
  }

  boolean shouldTime() {
    return timingEnabled;
  }

  @Nullable ContextPropagationOperator contextPropagationOperator() {
    return contextPropagationOperator;
  }

  Environment.UnhandledExceptionHandler unhandledExceptionHandler() {
    return unhandledExceptionHandler;
  }

  StrandsInterop.@Nullable Attachment attachment() {
    return attachment;
  }

  void reportUnhandledException(Environment.UnhandledSource source, Throwable cause) {
    Environment.reportUnhandledException(unhandledExceptionHandler, source, cause);
  }

  void escalateUnwindingFailures(
      Environment.UnhandledSource source,
      @Nullable Throwable primary,
      @Nullable Throwable secondary) {
    Exceptions.escalateUnwindingFailures(unhandledExceptionHandler, source, primary, secondary);
  }

  // =========================================================================
  // Top-Level Scope Launching (Main & Peer Independent Top-Level Scopes)
  // =========================================================================

  boolean tryExecuteCallbackTurn(Runnable turn) {
    requireNonNull(turn, "turn");
    if (this.activeTopLevelScopes <= 0) {
      return false;
    }
    return sequentialExecutor.tryExecuteCallbackTurn(turn);
  }

  /**
   * Launches the initial Main Top-Level Scope of a newly created execution tree. Keeps {@code
   * activeTopLevelScopes == -1} until {@code vt.start()} commits so pre-launch {@link
   * StrandsInterop.ExecutionTreeHandle} submissions refuse cleanly and any synchronous
   * post-provisioning launch failure rolls back and closes the attachment synchronously on the
   * initiating thread.
   */
  <T extends @Nullable Object> StrandsFuture<T> launchInitialTopLevelScope(
      Task<T, ? extends Throwable> task) {
    TopLevelScopeRun<T> run = new TopLevelScopeRun<>(task);
    StrandsFuture<T> future;
    try {
      run.captureContext();
      // Keep activeTopLevelScopes == -1 across newVirtualThread() and vt.start() so escaped
      // pre-launch ExecutionTreeHandles cannot submit peer work or callback turns that race with
      // launch-failure rollback ([INTEROP-SPI-ATTACH-1]). Both runOuterEnvelope() (on first entry)
      // and the line immediately below commit -1 -> 1 via CAS once vt.start() succeeds.
      future = run.startCaptured();
    } catch (Throwable launchFailure) {
      run.discardCapturedContextSuppressing(launchFailure);
      // Launch-failure rollback: atomically transition pre-launch (-1) -> Terminated (0), detach
      // ExecutionTreeHandle so escaped handles do not pin this ExecutionContext, and close the
      // newly provisioned attachment synchronously, attaching any close failure as suppressed per
      // [INTEROP-SPI-ATTACH-1] & [CORE-FAIL-4] #1.
      if (ACTIVE_TOP_LEVEL_SCOPES_HANDLE.compareAndSet(this, -1, 0)) {
        treeHandle.detach();
        sequentialExecutor.terminateFromRollback(() -> closeAttachment(launchFailure));
      }
      throw launchFailure;
    }
    var _ = ACTIVE_TOP_LEVEL_SCOPES_HANDLE.compareAndSet(this, -1, 1);
    // Emit scopeCreate strictly outside the launch-rollback try/catch once vt.start() commits.
    run.emitCreateOnLauncher();
    return future;
  }

  /**
   * Conditionally launches a peer Independent Top-Level Scope while this execution tree is {@code
   * Active}, returning {@link Optional#empty()} once {@code Terminated}.
   */
  <T extends @Nullable Object> Optional<StrandsFuture<T>> tryStartIndependentTopLevelScope(
      Task<T, ? extends Throwable> task) {
    return tryStartIndependentTopLevelScope(task, /* afterRegisterHook= */ null);
  }

  // Package-private seam allowing deterministic tests to pause between activeTopLevelScopes
  // registration and vt.start() (e.g., to exercise the 1 -> 0 rollback window when all other
  // top-level scopes finish before launch fails). Production always passes null.
  <T extends @Nullable Object> Optional<StrandsFuture<T>> tryStartIndependentTopLevelScope(
      Task<T, ? extends Throwable> task, @Nullable Runnable afterRegisterHook) {
    requireNonNull(task, "task");
    if (this.activeTopLevelScopes <= 0) {
      return Optional.empty();
    }
    TopLevelScopeRun<T> run = new TopLevelScopeRun<>(task);
    // Capture Logical Context before mutating Execution Tree state ([ENV-CTX-1] #1).
    run.captureContext();
    while (true) {
      int current = this.activeTopLevelScopes;
      if (current <= 0) {
        // Tree transitioned to Terminated concurrently during capture -> discard/release per
        // [ENV-CTX-1] #1 (propagating any discard throw synchronously).
        run.discardCapturedContext();
        return Optional.empty();
      }
      if (ACTIVE_TOP_LEVEL_SCOPES_HANDLE.compareAndSet(this, current, current + 1)) {
        break;
      }
    }
    StrandsFuture<T> future;
    try {
      if (afterRegisterHook != null) {
        afterRegisterHook.run();
      }
      future = run.startCaptured();
    } catch (Throwable launchFailure) {
      run.discardCapturedContextSuppressing(launchFailure);
      // Roll back activeTopLevelScopes; if this was the 1->0 transition (all other top-level
      // scopes finished concurrently), drive tree to Terminated and close attachment cleanly.
      if ((int) ACTIVE_TOP_LEVEL_SCOPES_HANDLE.getAndAdd(this, -1) == 1) {
        treeHandle.detach();
        sequentialExecutor.terminateFromRollback(this::closeAttachmentIsolated);
      }
      throw launchFailure;
    }
    // Emit scopeCreate strictly outside the launch-rollback try/catch once vt.start() commits.
    run.emitCreateOnLauncher();
    return Optional.of(future);
  }

  /**
   * Per-launch state and 5-stage {@code [CORE-EXEC-6]} virtual thread envelope for a top-level
   * scope.
   */
  final class TopLevelScopeRun<T extends @Nullable Object> {
    private @Nullable Task<T, ? extends Throwable> task;
    private final StrandsFutureImpl<T> future = new StrandsFutureImpl<>();

    private @Nullable Runnable wrapped;
    // Lock-free creator handoff: null -> parked root VT -> CREATE_DONE.
    // The launching thread owns scopeCreate() emission without acquiring any monitor (avoiding
    // JEP 491 monitor unmounting inside non-blocking Strands.concurrent() called from an existing
    // Execution Tree per [CORE-EXEC-2]) and without holding a spin-gate across EventListener
    // callbacks. The child root VT parks uninterruptibly only if it races ahead of the launcher.
    private volatile @Nullable Object createState;
    // Single-claim interrupt seal (0 = UNSEALED, 1 = IN_FLIGHT, 2 = SEALED, 3 = SEALED_WAITING)
    // coordinating StrandsFutureImpl's once-only cancelAction with Stage 5 entry so late
    // vt.interrupt() calls cannot leak into Stage 5 scopeClose, attachmentClose, UEH, or inline
    // Termination Listeners ([CORE-SCOPE-7] / [CORE-FAIL-4] #2).
    private volatile int interruptState;
    private long createNanos;
    private long openNanos;
    private boolean scopeOpened;
    private @Nullable Result<T> stage3Result;
    private @Nullable Throwable stage3Failure;

    TopLevelScopeRun(Task<T, ? extends Throwable> task) {
      this.task = task;
    }

    void captureContext() {
      // Capture submitting thread's active Logical Context synchronously before VT creation.
      Runnable innerBody = this::runInnerBody;
      ContextPropagationOperator op = contextPropagationOperator;
      this.wrapped = op != null ? requireNonNull(op.apply(innerBody)) : innerBody;
    }

    void discardCapturedContext() {
      ContextPropagationOperator op = contextPropagationOperator;
      Runnable wrappedBody = this.wrapped;
      if (op != null && wrappedBody != null) {
        op.discard(wrappedBody);
      }
    }

    void discardCapturedContextSuppressing(Throwable primary) {
      try {
        discardCapturedContext();
      } catch (Throwable discardFailure) {
        Exceptions.addSuppressedSafe(primary, discardFailure);
      }
    }

    StrandsFuture<T> startCaptured() {
      if (shouldTime()) {
        createNanos = System.nanoTime();
      }
      Thread vt = taskThreadFactory.newVirtualThread(this::runOuterEnvelope);
      future.setCancelAction(() -> interruptRootThreadIfUnsealed(vt));
      vt.start();
      return future;
    }

    @SuppressWarnings("Interruption") // Intentionally interrupting the root virtual thread.
    void interruptRootThreadIfUnsealed(Thread vt) {
      if (!TOP_LEVEL_INTERRUPT_STATE_HANDLE.compareAndSet(
          this, ROOT_INTERRUPT_UNSEALED, ROOT_INTERRUPT_IN_FLIGHT)) {
        return;
      }
      try {
        vt.interrupt();
      } finally {
        int prev = (int) TOP_LEVEL_INTERRUPT_STATE_HANDLE.getAndSet(this, ROOT_INTERRUPT_SEALED);
        if (prev == ROOT_INTERRUPT_SEALED_WAITING) {
          Exceptions.runIsolated(
              () -> LockSupport.unpark(vt),
              failure ->
                  logger.atSevere().atMostEvery(1, MINUTES).withCause(failure).log(
                      "Unexpected exception unparking root virtual thread %s", vt.getName()));
        }
      }
    }

    void sealRootThreadInterrupts() {
      if (TOP_LEVEL_INTERRUPT_STATE_HANDLE.compareAndSet(
          this, ROOT_INTERRUPT_UNSEALED, ROOT_INTERRUPT_SEALED)) {
        return;
      }
      if (TOP_LEVEL_INTERRUPT_STATE_HANDLE.compareAndSet(
          this, ROOT_INTERRUPT_IN_FLIGHT, ROOT_INTERRUPT_SEALED_WAITING)) {
        boolean wasInterrupted = false;
        try {
          while (interruptState != ROOT_INTERRUPT_SEALED) {
            if (Thread.interrupted()) {
              wasInterrupted = true;
              continue;
            }
            LockSupport.park(this);
          }
        } finally {
          if (wasInterrupted) {
            Thread.currentThread().interrupt();
          }
        }
      }
    }

    void emitCreateOnLauncher() {
      if (!hasEventListener()) {
        return;
      }
      try {
        fireScopeCreateEvent();
      } finally {
        Object prev = TOP_LEVEL_CREATE_STATE_HANDLE.getAndSet(this, CREATE_DONE);
        if (prev instanceof Thread waiter) {
          LockSupport.unpark(waiter);
        }
      }
    }

    private void awaitCreateEmitted() {
      if (createState == CREATE_DONE) {
        return;
      }
      @SuppressWarnings("nullness") // VarHandle.compareAndSet accepts null expected value.
      boolean registered =
          TOP_LEVEL_CREATE_STATE_HANDLE.compareAndSet(this, null, Thread.currentThread());
      if (!registered) {
        // Launcher already published CREATE_DONE.
        return;
      }
      boolean interrupted = false;
      try {
        while (createState != CREATE_DONE) {
          if (Thread.interrupted()) {
            interrupted = true;
            continue;
          }
          LockSupport.park(this);
        }
      } finally {
        if (interrupted) {
          Thread.currentThread().interrupt();
        }
      }
    }

    private void runInnerBody() {
      Scope scope = new Scope(ExecutionContext.this, /* parent= */ null);
      scopeOpened = true;
      if (hasEventListener()) {
        awaitCreateEmitted();
        if (shouldTime()) {
          long now = System.nanoTime();
          openNanos = now;
          fireScopeOpenEvent(Math.max(0L, now - createNanos));
        } else {
          fireScopeOpenEvent(EventListener.UNTIMED_NANOS);
        }
      }

      ScopedValue.where(Scope.CURRENT_SCOPE, scope)
          .run(() -> {
            Throwable bodyFailure = null;
            try {
              Task<T, ? extends Throwable> currentTask = requireNonNull(this.task);
              this.task = null;
              stage3Result = Result.ofValue(currentTask.run());
            } catch (Throwable t) {
              if (t instanceof InterruptedException) {
                Thread.currentThread().interrupt();
              }
              bodyFailure = t;
            }
            stage3Failure = scope.closeOnExit(bodyFailure);
          });
    }

    private void runOuterEnvelope() {
      // Ensure pre-launch (-1) transitions to Active (1) before Main runs or exits even if Main's
      // virtual thread starts running before launchInitialTopLevelScope() executes its CAS.
      var _ = ACTIVE_TOP_LEVEL_SCOPES_HANDLE.compareAndSet(ExecutionContext.this, -1, 1);
      // Stage 1: First Permit Turn Pre-Cancellation Check.
      Throwable discardFailure = null;
      Throwable stage2Or4Failure = null;
      boolean skippedStages2To4 = false;

      if (future.isCancelled() || Thread.currentThread().isInterrupted()) {
        skippedStages2To4 = true;
        try {
          discardCapturedContext();
        } catch (Throwable t) {
          discardFailure = t;
        }
      } else {
        // Stages 2 (Install), 3 (Body + Scope Drain), 4 (Unconditional Restore).
        try {
          requireNonNull(this.wrapped).run();
        } catch (Throwable t) {
          stage2Or4Failure = t;
        }
        if (stage2Or4Failure == null && stage3Failure == null && stage3Result == null) {
          stage2Or4Failure =
              new IllegalStateException(
                  "ContextPropagationOperator returned without invoking the wrapped runnable.");
        }
      }

      // Stage 5: Finalize (strictly after Stage 4 Restore).
      // Seal and drain any in-flight root StrandsFuture.cancel() interrupt, then scrub any
      // absorbed or Strands-internal VT interruption before Stage 5 observability and post-exit
      // resolution (including inline ALLOW_UNSAFE finalization, [CORE-SCOPE-7] / [CORE-FAIL-4] #2).
      sealRootThreadInterrupts();
      var _ = Thread.interrupted();
      if (hasEventListener()) {
        awaitCreateEmitted();
        // Scrub any late interrupt restored by awaitCreateEmitted() before scopeClose().
        var _ = Thread.interrupted();
        long runtimeNanos =
            scopeOpened && shouldTime()
                ? Math.max(0L, System.nanoTime() - openNanos)
                : EventListener.UNTIMED_NANOS;
        fireScopeCloseEvent(runtimeNanos);
      }

      Runnable resolveHandle =
          buildResolveHandle(skippedStages2To4, discardFailure, stage3Failure, stage2Or4Failure);

      if ((int) ACTIVE_TOP_LEVEL_SCOPES_HANDLE.getAndAdd(ExecutionContext.this, -1) == 1) {
        // V_last: transition tree to Terminated, detach ExecutionTreeHandle so external holders do
        // not pin this ExecutionContext graph, defer Attachment close to the carrier thread under
        // the permit, and resolve StrandsFuture on the carrier post-continuation hook.
        treeHandle.detach();
        sequentialExecutor.terminateFromLastVirtualThread(
            ExecutionContext.this::closeAttachmentIsolated, resolveHandle);
      } else {
        // Non-last peer: resolve StrandsFuture on the carrier thread immediately after this VT
        // exits so a concurrent V_last terminating SequentialExecutor cannot strand this VT if
        // future resolution contends on a lock or monitor.
        sequentialExecutor.runAfterCurrentVirtualThread(resolveHandle);
      }
    }

    private Runnable buildResolveHandle(
        boolean skippedStages2To4,
        @Nullable Throwable discardFailure,
        @Nullable Throwable stage3Fail,
        @Nullable Throwable stage2Or4Fail) {
      if (skippedStages2To4) {
        return () -> {
          if (!future.isCancelled()) {
            ScopeShutdownException sse =
                new ScopeShutdownException("Top-level scope interrupted before execution started.");
            if (discardFailure != null) {
              Exceptions.attachUnwindingFailure(sse, discardFailure);
              // Scrub any absorbed InterruptedException restored onto this post-exit thread before
              // completeWithException() dispatches directExecutor() termination listeners.
              var _ = Thread.interrupted();
            }
            if (future.completeWithException(sse)) {
              return;
            }
          }
          if (discardFailure != null) {
            Exceptions.escalateUnwindingFailure(
                unhandledExceptionHandler,
                Environment.UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
                discardFailure);
          }
          // Scrub any absorbed InterruptedException restored onto this post-exit thread before
          // dispatching directExecutor() termination listeners inside markTerminated().
          var _ = Thread.interrupted();
          future.markTerminated();
        };
      }
      if (stage3Fail != null || stage2Or4Fail != null) {
        return () -> {
          if (future.isCancelled()) {
            escalateUnwindingFailures(
                Environment.UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
                stage3Fail,
                stage2Or4Fail);
            var _ = Thread.interrupted();
            future.markTerminated();
            return;
          }
          // Combine before completeWithException so Guava AbstractFuture.setException publishes
          // the composed failure atomically; completeWithException unwraps once after its own
          // isDone() guard. If external cancel() races between isCancelled() above and
          // setException(), stage3Fail may already carry a suppressed Stage 4 InterruptedException
          // (same narrow publication boundary documented on
          // StrandsFutureImpl.completeWithException)
          // while standalone InterruptedException escalation is still absorbed below.
          Throwable combined =
              requireNonNull(Exceptions.combineFailures(stage3Fail, stage2Or4Fail));
          if (!future.completeWithException(combined)) {
            Exceptions.escalateUnwindingFailure(
                unhandledExceptionHandler,
                Environment.UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
                combined);
            var _ = Thread.interrupted();
            future.markTerminated();
          }
        };
      }
      T val = requireNonNull(stage3Result).value();
      return () -> {
        var _ = future.completeWithValue(val);
      };
    }
  }

  /**
   * Closes the tree-owned companion attachment at most once (severing the reference for GC),
   * preserving thread interruption and escalating any close exception unwrapped as {@link
   * Environment.UnhandledSource#COMPANION_ATTACHMENT_CLOSE_FAILURE}.
   */
  private void closeAttachmentIsolated() {
    closeAttachment(/* launchFailure= */ null);
  }

  private void closeAttachment(@Nullable Throwable launchFailure) {
    StrandsInterop.Attachment toClose = this.attachment;
    if (toClose == null) {
      return;
    }
    this.attachment = null;
    boolean wasInterrupted = Thread.currentThread().isInterrupted();
    try {
      toClose.close();
    } catch (Throwable t) {
      if (t instanceof InterruptedException) {
        wasInterrupted = true;
      }
      if (launchFailure != null) {
        Exceptions.addSuppressedSafe(launchFailure, t);
      } else {
        reportUnhandledException(Environment.UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE, t);
      }
    } finally {
      if (wasInterrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  // =========================================================================
  // Passive Observability Helpers (Passive Hook Isolation)
  // =========================================================================

  private enum ListenerEvent {
    SCOPE_CREATE("scopeCreate"),
    SCOPE_OPEN("scopeOpen"),
    SCOPE_CLOSE("scopeClose"),
    STRAND_CREATE("strandCreate"),
    STRAND_START("strandStart"),
    STRAND_COMPLETE("strandComplete");

    final String label;

    ListenerEvent(String label) {
      this.label = label;
    }
  }

  void fireScopeCreateEvent() {
    if (!hasEventListener()) {
      return;
    }
    fireEvent(ListenerEvent.SCOPE_CREATE, eventListener::scopeCreate);
  }

  void fireScopeOpenEvent(long delayNanos) {
    if (!hasEventListener()) {
      return;
    }
    fireEvent(ListenerEvent.SCOPE_OPEN, () -> eventListener.scopeOpen(delayNanos));
  }

  void fireScopeCloseEvent(long runtimeNanos) {
    if (!hasEventListener()) {
      return;
    }
    fireEvent(ListenerEvent.SCOPE_CLOSE, () -> eventListener.scopeClose(runtimeNanos));
  }

  void fireStrandCreateEvent() {
    if (!hasEventListener()) {
      return;
    }
    fireEvent(ListenerEvent.STRAND_CREATE, eventListener::strandCreate);
  }

  void fireStrandStartEvent(long delayNanos) {
    if (!hasEventListener()) {
      return;
    }
    fireEvent(ListenerEvent.STRAND_START, () -> eventListener.strandStart(delayNanos));
  }

  void fireStrandCompleteEvent(long runtimeNanos, Strand.State state) {
    if (!hasEventListener()) {
      return;
    }
    fireEvent(
        ListenerEvent.STRAND_COMPLETE, () -> eventListener.strandComplete(runtimeNanos, state));
  }

  private static void fireEvent(ListenerEvent event, Runnable eventAction) {
    Exceptions.runIsolated(
        eventAction,
        t ->
            logger
                .atWarning()
                .atMostEvery(1, MINUTES)
                .per(event)
                .withCause(t)
                .log("Caught an exception in response to a %s event.", event.label));
  }
}
