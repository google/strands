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
import java.util.Optional;
import java.util.concurrent.Executor;

/**
 * Immutable per-execution-tree configuration controlling Strands observability, logical context
 * propagation, unhandled exception handling, optional backing-executor scheduling, and ambient
 * execution tree discovery.
 *
 * <p>{@link Strands#concurrent(Environment, Task)} binds an explicit {@code Environment} to a new
 * execution tree; when omitted, an execution tree inherits its enclosing scope's {@code
 * Environment} or falls back to {@link #defaultEnvironment()}. Callers can derive policy overrides
 * over an existing environment via {@link #configureOverlay()}.
 *
 * <p>Every hook overridden on an {@code Environment} must be thread-safe, non-blocking, and must
 * not re-enter Strands.
 */
@ThreadSafe
public abstract class Environment {

  /** Passive, thread-safe callback receiving escalated unhandled Strands exceptions. */
  @FunctionalInterface
  @ThreadSafe
  public interface UnhandledExceptionHandler {

    /**
     * Default handler routing escalations synchronously to the current thread's JVM {@link
     * Thread.UncaughtExceptionHandler}.
     */
    UnhandledExceptionHandler DEFAULT =
        (source, cause) -> {
          requireNonNull(source, "source");
          requireNonNull(cause, "cause");
          Thread current = Thread.currentThread();
          Thread.UncaughtExceptionHandler ueh = current.getUncaughtExceptionHandler();
          if (ueh == null) {
            ueh = Thread.getDefaultUncaughtExceptionHandler();
          }
          if (ueh != null) {
            ueh.uncaughtException(current, cause);
          } else {
            cause.printStackTrace(System.err);
          }
        };

    /**
     * Handles an escalated exception from {@code source}.
     *
     * @param source the origin category of the escalated exception
     * @param cause the unwrapped escalated exception
     */
    void handle(UnhandledSource source, Throwable cause);
  }

  /** Origin categories for exceptions escalated to {@link UnhandledExceptionHandler}. */
  public enum UnhandledSource {
    /**
     * Unexpected non-interruption unwinding, cancellation-forwarding, or logical context install,
     * restoration, or discard failure with neither an outcome receiver nor an exiting scope failure
     * to attach to.
     */
    UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,

    /** Exception thrown when closing a tree-owned {@code StrandsInterop.Attachment}. */
    COMPANION_ATTACHMENT_CLOSE_FAILURE,

    /**
     * Aggregated normal-exit escalation when one or more undelivered strands with default ({@code
     * Unassigned}) scope-exit policy remain at scope close.
     */
    UNDELIVERED_STRAND_OUTCOME,

    /**
     * Non-absorbed exception escaping an outcome-less managed execution continuation slice (for
     * example, via {@code StrandsInterop.ScopeHandle.tryDispatch(Runnable)}).
     */
    UNHANDLED_CONTINUATION_SLICE_FAILURE
  }

  /** Protected constructor for subclasses. */
  protected Environment() {}

  /**
   * Returns the process-wide default {@link Environment}, resolved lazily at most once per JVM via
   * {@link EnvironmentProvider} service discovery.
   */
  public static Environment defaultEnvironment() {
    return DefaultEnvironment.get();
  }

  /**
   * Returns an immutable, branchable {@link EnvironmentOverlayConfig} recipe for selectively
   * overriding or resetting policy knobs on top of an existing {@link Environment}.
   */
  public static EnvironmentOverlayConfig configureOverlay() {
    return EnvironmentOverlayConfig.EMPTY;
  }

  /**
   * Returns the passive {@link EventListener} that receives lifecycle count and timing events.
   *
   * <p>Snapshotted once at execution-tree creation under passive hook isolation; throws or {@code
   * null} returns fall back to {@link EventListener#EMPTY}. Defaults to {@link
   * EventListener#EMPTY}.
   */
  public EventListener eventListener() {
    return EventListener.EMPTY;
  }

  /**
   * Returns the {@link TimingMode} used for measuring event durations in this environment.
   *
   * <p>Snapshotted at most once at execution-tree creation under passive hook isolation (may be
   * skipped when {@link #eventListener()} resolves to {@link EventListener#EMPTY}); throws or
   * {@code null} returns fall back to {@link TimingMode#OFF}. Defaults to {@link TimingMode#OFF}.
   */
  public TimingMode timingMode() {
    return TimingMode.OFF;
  }

  /**
   * Returns an optional active {@link ContextPropagationOperator} used to capture and install
   * logical context across newly started managed-execution virtual threads.
   *
   * <p>Returning {@code null} is rejected with {@link NullPointerException}. Defaults to {@link
   * Optional#empty()}.
   */
  public Optional<ContextPropagationOperator> contextPropagationOperator() {
    return Optional.empty();
  }

  /**
   * Returns the passive {@link UnhandledExceptionHandler} receiving escalated unhandled exceptions.
   *
   * <p>Snapshotted once at execution-tree creation under passive hook isolation; throws or {@code
   * null} returns fall back to {@link UnhandledExceptionHandler#DEFAULT}. Defaults to {@link
   * UnhandledExceptionHandler#DEFAULT}.
   */
  public UnhandledExceptionHandler unhandledExceptionHandler() {
    return UnhandledExceptionHandler.DEFAULT;
  }

  /**
   * Returns an optional custom asynchronous backing {@link Executor} for mounting an execution
   * tree's single-execution virtual thread scheduler in place of the default carrier pool.
   *
   * <p>Returning {@code null} is rejected with {@link NullPointerException}. Launching an execution
   * tree with a present backing executor fails closed with {@link IllegalStateException} if the
   * unsafe parallel override is active (checked before scheduling availability), or {@link
   * UnsupportedOperationException} otherwise if custom virtual thread scheduling is unavailable.
   * Defaults to {@link Optional#empty()}.
   */
  public Optional<Executor> backingExecutor() {
    return Optional.empty();
  }

  /**
   * Synchronously invokes {@code handler} with {@code source} and the unwrapped {@code rawCause}
   * under passive hook isolation (catching and isolating any throw while preserving thread
   * interruption).
   */
  static void reportUnhandledException(
      UnhandledExceptionHandler handler, UnhandledSource source, Throwable rawCause) {
    requireNonNull(handler, "handler");
    requireNonNull(source, "source");
    requireNonNull(rawCause, "rawCause");
    boolean wasInterrupted = Thread.currentThread().isInterrupted();
    try {
      handler.handle(source, Exceptions.unwrap(rawCause));
    } catch (Throwable t) {
      if (t instanceof InterruptedException) {
        wasInterrupted = true;
      }
    } finally {
      if (wasInterrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
