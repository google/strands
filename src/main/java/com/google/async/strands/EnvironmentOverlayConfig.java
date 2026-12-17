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
import org.jspecify.annotations.Nullable;

/**
 * Immutable, branchable recipe for deriving a single-base policy overlay over an existing {@link
 * Environment}.
 *
 * <p>Selectively replaces or resets to built-in defaults any combination of four orthogonal policy
 * knobs ({@link TimingMode}, {@link EventListener}, {@link Environment.UnhandledExceptionHandler},
 * and {@link Environment#backingExecutor()}), while forwarding all unconfigured knobs plus the base
 * environment's {@link Environment#contextPropagationOperator()}, {@link
 * Environment#findAmbientExecutionTree()}, and companion {@link StrandsInterop.AttachmentFactory}
 * directly to the base environment.
 */
@ThreadSafe
public final class EnvironmentOverlayConfig {

  /** Sentinel value representing an explicit reset of {@link Environment#backingExecutor()}. */
  private static final Executor DEFAULT_BACKING_EXECUTOR =
      new Executor() {
        @Override
        public void execute(Runnable command) {
          throw new AssertionError("Sentinel backing executor must never be executed");
        }
      };

  static final EnvironmentOverlayConfig EMPTY =
      new EnvironmentOverlayConfig(null, null, null, null, null);

  private final @Nullable TimingMode timingMode;
  private final @Nullable EventListener eventListener;
  private final Environment.@Nullable UnhandledExceptionHandler unhandledExceptionHandler;
  private final @Nullable Executor backingExecutor;
  private final StrandsInterop.@Nullable AttachmentFactory attachmentFactory;

  private EnvironmentOverlayConfig(
      @Nullable TimingMode timingMode,
      @Nullable EventListener eventListener,
      Environment.@Nullable UnhandledExceptionHandler unhandledExceptionHandler,
      @Nullable Executor backingExecutor,
      StrandsInterop.@Nullable AttachmentFactory attachmentFactory) {
    this.timingMode = timingMode;
    this.eventListener = eventListener;
    this.unhandledExceptionHandler = unhandledExceptionHandler;
    this.backingExecutor = backingExecutor;
    this.attachmentFactory = attachmentFactory;
  }

  /** Returns a new config overriding {@link Environment#timingMode()} with {@code timingMode}. */
  public EnvironmentOverlayConfig timingMode(TimingMode timingMode) {
    return new EnvironmentOverlayConfig(
        requireNonNull(timingMode, "timingMode"),
        eventListener,
        unhandledExceptionHandler,
        backingExecutor,
        attachmentFactory);
  }

  /**
   * Returns a new config overriding {@link Environment#eventListener()} with {@code eventListener}.
   */
  public EnvironmentOverlayConfig eventListener(EventListener eventListener) {
    return new EnvironmentOverlayConfig(
        timingMode,
        requireNonNull(eventListener, "eventListener"),
        unhandledExceptionHandler,
        backingExecutor,
        attachmentFactory);
  }

  /**
   * Returns a new config overriding {@link Environment#unhandledExceptionHandler()} with {@code
   * handler}.
   */
  public EnvironmentOverlayConfig unhandledExceptionHandler(
      Environment.UnhandledExceptionHandler handler) {
    return new EnvironmentOverlayConfig(
        timingMode,
        eventListener,
        requireNonNull(handler, "handler"),
        backingExecutor,
        attachmentFactory);
  }

  /**
   * Returns a new config overriding {@link Environment#backingExecutor()} with {@code
   * backingExecutor}.
   */
  public EnvironmentOverlayConfig backingExecutor(Executor backingExecutor) {
    return new EnvironmentOverlayConfig(
        timingMode,
        eventListener,
        unhandledExceptionHandler,
        requireNonNull(backingExecutor, "backingExecutor"),
        attachmentFactory);
  }

  /**
   * Returns a new config explicitly resetting {@link Environment#backingExecutor()} to the default
   * carrier pool ({@link Optional#empty()}).
   */
  public EnvironmentOverlayConfig defaultBackingExecutor() {
    return new EnvironmentOverlayConfig(
        timingMode,
        eventListener,
        unhandledExceptionHandler,
        DEFAULT_BACKING_EXECUTOR,
        attachmentFactory);
  }

  /**
   * Returns an immutable {@link Environment} overlaying this config's overrides on top of {@code
   * base}.
   */
  public Environment overlay(Environment base) {
    requireNonNull(base, "base");
    if (this == EMPTY) {
      return base;
    }
    if (base instanceof OverlayEnvironment existing) {
      return new OverlayEnvironment(existing.base, existing.config.mergeWith(this));
    }
    return new OverlayEnvironment(base, this);
  }

  static Environment withAttachmentFactory(
      Environment base, StrandsInterop.AttachmentFactory factory) {
    return new EnvironmentOverlayConfig(null, null, null, null, factory).overlay(base);
  }

  private EnvironmentOverlayConfig mergeWith(EnvironmentOverlayConfig override) {
    return new EnvironmentOverlayConfig(
        override.timingMode != null ? override.timingMode : timingMode,
        override.eventListener != null ? override.eventListener : eventListener,
        override.unhandledExceptionHandler != null
            ? override.unhandledExceptionHandler
            : unhandledExceptionHandler,
        override.backingExecutor != null ? override.backingExecutor : backingExecutor,
        override.attachmentFactory != null ? override.attachmentFactory : attachmentFactory);
  }

  @ThreadSafe
  private static final class OverlayEnvironment extends Environment {
    private final Environment base;
    private final EnvironmentOverlayConfig config;

    OverlayEnvironment(Environment base, EnvironmentOverlayConfig config) {
      this.base = base;
      this.config = config;
    }

    @Override
    public EventListener eventListener() {
      return config.eventListener != null ? config.eventListener : base.eventListener();
    }

    @Override
    public TimingMode timingMode() {
      return config.timingMode != null ? config.timingMode : base.timingMode();
    }

    @Override
    public Optional<ContextPropagationOperator> contextPropagationOperator() {
      return base.contextPropagationOperator();
    }

    @Override
    public UnhandledExceptionHandler unhandledExceptionHandler() {
      return config.unhandledExceptionHandler != null
          ? config.unhandledExceptionHandler
          : base.unhandledExceptionHandler();
    }

    @Override
    public Optional<Executor> backingExecutor() {
      if (config.backingExecutor == null) {
        return base.backingExecutor();
      }
      if (config.backingExecutor == DEFAULT_BACKING_EXECUTOR) {
        return Optional.empty();
      }
      return Optional.of(config.backingExecutor);
    }

    @Override
    protected Optional<StrandsInterop.ExecutionTreeHandle> findAmbientExecutionTree() {
      return base.findAmbientExecutionTree();
    }

    @Override
    StrandsInterop.@Nullable AttachmentFactory attachmentFactory() {
      return config.attachmentFactory != null ? config.attachmentFactory : base.attachmentFactory();
    }
  }
}
