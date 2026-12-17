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
import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/**
 * Immutable per-execution-tree configuration controlling Strands observability, logical context
 * propagation, unhandled exception handling, and optional backing-executor scheduling.
 *
 * <p>{@link Strands#concurrent(Environment, Task)} binds an explicit {@code Environment} to a new
 * execution tree; when omitted, an execution tree inherits its enclosing scope's {@code
 * Environment} or falls back to {@link #defaultEnvironment()}. Callers can derive policy overrides
 * over an existing environment via {@link #configureOverlay()}.
 *
 * <p>Every hook overridden on an {@code Environment} must be thread-safe, non-blocking, and must
 * not re-enter Strands (except non-cyclic ambient-tree forwarding through {@link
 * StrandsInterop#ambientExecutionTree(Environment)} where documented).
 */
@ThreadSafe
public abstract class Environment {

  private static final GoogleLogger logger = GoogleLogger.forEnclosingClass();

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
          dispatchToHostUncaughtExceptionHandler(
              current,
              current.getUncaughtExceptionHandler(),
              Thread.getDefaultUncaughtExceptionHandler(),
              cause);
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

    /** Exception thrown when closing a tree-owned {@link StrandsInterop.Attachment}. */
    COMPANION_ATTACHMENT_CLOSE_FAILURE,

    /**
     * Aggregated normal-exit escalation when one or more undelivered strands with default ({@code
     * Unassigned}) scope-exit policy remain at scope close.
     */
    UNDELIVERED_STRAND_OUTCOME,

    /**
     * Non-absorbed exception escaping an outcome-less managed execution continuation slice (for
     * example, via {@link StrandsInterop.ScopeHandle#tryDispatch(Runnable)}).
     */
    UNHANDLED_CONTINUATION_SLICE_FAILURE
  }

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

  /** Protected constructor for subclasses. */
  protected Environment() {}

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
   * Out-of-scope-only SPI hook returning the ambient {@link StrandsInterop.ExecutionTreeHandle}
   * bound by a host server framework into its native request/platform context, if any.
   *
   * <p>Invoked exclusively by {@link StrandsInterop#ambientExecutionTree()} and {@link
   * StrandsInterop#ambientExecutionTree(Environment)} after verifying {@code !Strands.inScope()}.
   * Cross-package delegating {@code Environment} wrappers can forward cleanly via {@code return
   * StrandsInterop.ambientExecutionTree(delegate);}.
   *
   * <p>Returning {@code null} is rejected with {@link NullPointerException}. Defaults to {@link
   * Optional#empty()}.
   */
  protected Optional<StrandsInterop.ExecutionTreeHandle> findAmbientExecutionTree() {
    return Optional.empty();
  }

  /**
   * Returns the tree-owned companion {@link StrandsInterop.AttachmentFactory} configured on this
   * environment, or {@code null} if none is configured (in which case the process-wide default
   * factory is consulted). A non-null factory unconditionally shadows the process-wide default
   * factory even if its {@code create} method returns {@code null}.
   */
  StrandsInterop.@Nullable AttachmentFactory attachmentFactory() {
    return null;
  }

  static void dispatchToHostUncaughtExceptionHandler(
      Thread thread,
      Thread.@Nullable UncaughtExceptionHandler threadUeh,
      Thread.@Nullable UncaughtExceptionHandler defaultUeh,
      Throwable cause) {
    Thread.UncaughtExceptionHandler ueh = threadUeh != null ? threadUeh : defaultUeh;
    if (ueh != null) {
      ueh.uncaughtException(thread, cause);
    } else {
      cause.printStackTrace(System.err);
    }
  }

  /** Passive {@link Environment} accessors snapshotted under passive hook isolation. */
  enum PassiveHook {
    EVENT_LISTENER("eventListener"),
    TIMING_MODE("timingMode"),
    UNHANDLED_EXCEPTION_HANDLER("unhandledExceptionHandler");

    final String methodName;

    PassiveHook(String methodName) {
      this.methodName = methodName;
    }
  }

  /**
   * Package-private warning sink for passive-hook failures.
   *
   * <p>Production always uses the Flogger-backed default. The seam exists because that default is
   * rate-limited ({@code atMostEvery(1, MINUTES)} per bucket), so a test that relies on it to
   * exercise a throwing or interrupt-clearing logger silently stops doing so after the first hit in
   * a shared test JVM. Injecting the sink keeps those isolation tests deterministic.
   */
  @FunctionalInterface
  interface PassiveHookWarningLogger {
    void log(Enum<?> bucket, String context, @Nullable Throwable failure);
  }

  private static final PassiveHookWarningLogger DEFAULT_WARNING_LOGGER =
      (bucket, context, failure) -> {
        if (failure == null) {
          logger
              .atWarning()
              .atMostEvery(1, MINUTES)
              .per(bucket)
              .log("Environment.%s() returned null; falling back to default.", context);
        } else {
          logger
              .atWarning()
              .atMostEvery(1, MINUTES)
              .per(bucket)
              .withCause(failure)
              .log("Passive Strands hook %s threw; isolating failure.", context);
        }
      };

  /**
   * Executes a passive {@link Environment} accessor under passive hook isolation, logging a
   * rate-limited warning and returning {@code fallback} if the accessor returns {@code null} or
   * throws, while preserving thread interruption.
   */
  static <T> T snapshotPassiveHook(Supplier<@Nullable T> accessor, T fallback, PassiveHook hook) {
    return Environment.<T>snapshotPassiveHook(accessor, fallback, hook, DEFAULT_WARNING_LOGGER);
  }

  static <T> T snapshotPassiveHook(
      Supplier<@Nullable T> accessor,
      T fallback,
      PassiveHook hook,
      PassiveHookWarningLogger warningLogger) {
    boolean wasInterrupted = Thread.currentThread().isInterrupted();
    try {
      T value = accessor.get();
      if (value != null) {
        return value;
      }
      wasInterrupted |= Thread.currentThread().isInterrupted();
      wasInterrupted |= logPassiveHookWarning(warningLogger, hook, hook.methodName, null);
      return fallback;
    } catch (Throwable t) {
      wasInterrupted |= t instanceof InterruptedException || Thread.currentThread().isInterrupted();
      wasInterrupted |= logPassiveHookWarning(warningLogger, hook, hook.methodName, t);
      return fallback;
    } finally {
      if (wasInterrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * Synchronously invokes {@code handler} with {@code source} and the unwrapped {@code rawCause}
   * under passive hook isolation (catching and isolating any throw with rate-limited warning
   * logging while preserving thread interruption).
   */
  static void reportUnhandledException(
      UnhandledExceptionHandler handler, UnhandledSource source, Throwable rawCause) {
    requireNonNull(handler, "handler");
    requireNonNull(source, "source");
    requireNonNull(rawCause, "rawCause");
    runPassiveAction(
        () -> handler.handle(source, Exceptions.unwrap(rawCause)), source, DEFAULT_WARNING_LOGGER);
  }

  static void runPassiveAction(
      Runnable action, UnhandledSource source, PassiveHookWarningLogger warningLogger) {
    boolean wasInterrupted = Thread.currentThread().isInterrupted();
    try {
      action.run();
    } catch (Throwable t) {
      wasInterrupted |= t instanceof InterruptedException || Thread.currentThread().isInterrupted();
      wasInterrupted |=
          logPassiveHookWarning(
              warningLogger, source, "UnhandledExceptionHandler(" + source + ")", t);
    } finally {
      if (wasInterrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private static boolean logPassiveHookWarning(
      PassiveHookWarningLogger warningLogger,
      Enum<?> bucket,
      String context,
      @Nullable Throwable failure) {
    try {
      warningLogger.log(bucket, context, failure);
      return false;
    } catch (Throwable logFailure) {
      return logFailure instanceof InterruptedException;
    }
  }
}
