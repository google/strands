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

import static com.google.common.truth.Truth.assertThat;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import com.google.async.strands.Environment.UnhandledExceptionHandler;
import com.google.async.strands.Environment.UnhandledSource;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.Uninterruptibles;
import java.io.IOException;
import java.io.PrintStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import org.jspecify.annotations.Nullable;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class EnvironmentTest {

  @After
  public void assertNoLeakedInterrupt() {
    boolean leaked = Thread.interrupted();
    assertThat(leaked).isFalse();
  }

  @Test
  public void environment_defaultsAndDefaultEnvironmentAccessor() {
    Environment base = new Environment() {};
    assertThat(base.eventListener()).isSameInstanceAs(EventListener.EMPTY);
    assertThat(base.timingMode()).isEqualTo(TimingMode.OFF);
    assertThat(base.contextPropagationOperator()).isEmpty();
    assertThat(base.unhandledExceptionHandler())
        .isSameInstanceAs(UnhandledExceptionHandler.DEFAULT);
    assertThat(base.backingExecutor()).isEmpty();
    assertThat(Environment.defaultEnvironment()).isSameInstanceAs(DefaultEnvironment.get());
  }

  @Test
  public void
      unhandledExceptionHandler_defaultRoutesToCurrentThreadUncaughtHandlerAndRejectsNull() {
    Thread current = Thread.currentThread();
    Thread.UncaughtExceptionHandler previous = current.getUncaughtExceptionHandler();
    AtomicInteger invocations = new AtomicInteger();
    AtomicReference<Thread> capturedThread = new AtomicReference<>();
    AtomicReference<Throwable> capturedCause = new AtomicReference<>();
    RuntimeException boom = new RuntimeException("unhandled");
    try {
      current.setUncaughtExceptionHandler((thread, throwable) -> {
        invocations.incrementAndGet();
        capturedThread.set(thread);
        capturedCause.set(throwable);
      });
      NullPointerException nullSource =
          assertThrows(
              NullPointerException.class,
              () -> UnhandledExceptionHandler.DEFAULT.handle(null, boom));
      assertThat(nullSource).hasMessageThat().contains("source");
      NullPointerException nullCause =
          assertThrows(
              NullPointerException.class,
              () ->
                  UnhandledExceptionHandler.DEFAULT.handle(
                      UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE, null));
      assertThat(nullCause).hasMessageThat().contains("cause");
      assertThat(invocations.get()).isEqualTo(0);

      UnhandledExceptionHandler.DEFAULT.handle(
          UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE, boom);

      // Throwing host UEH is isolated when invoked via reportUnhandledException(DEFAULT, ...).
      AtomicBoolean hostThrowInvoked = new AtomicBoolean();
      current.setUncaughtExceptionHandler((thread, throwable) -> {
        hostThrowInvoked.set(true);
        throw new IllegalStateException("host ueh failed");
      });
      Environment.reportUnhandledException(
          UnhandledExceptionHandler.DEFAULT,
          UnhandledSource.UNDELIVERED_STRAND_OUTCOME,
          new IOException("root"));
      assertThat(hostThrowInvoked.get()).isTrue();
    } finally {
      restoreUncaughtExceptionHandler(current, previous);
    }
    assertThat(invocations.get()).isEqualTo(1);
    assertThat(capturedThread.get()).isSameInstanceAs(current);
    assertThat(capturedCause.get()).isSameInstanceAs(boom);
  }

  @Test
  public void unhandledExceptionHandler_defaultFallsBackToDefaultUehAndSystemErr() {
    Thread thread = Thread.currentThread();
    AtomicReference<Thread> capturedThread = new AtomicReference<>();
    AtomicReference<Throwable> capturedCause = new AtomicReference<>();
    AtomicReference<Thread> fallbackThread = new AtomicReference<>();
    AtomicReference<Throwable> fallbackCause = new AtomicReference<>();
    AtomicReference<PrintStream> capturedStream = new AtomicReference<>();
    RuntimeException threadBoom = new RuntimeException("thread-ueh-boom");
    RuntimeException defaultBoom = new RuntimeException("default-ueh-boom");
    RuntimeException errBoom =
        new RuntimeException("stderr-boom") {
          @Override
          public void printStackTrace(PrintStream s) {
            capturedStream.set(s);
          }
        };

    // Thread-specific UEH takes precedence over the default UEH.
    Environment.dispatchToHostUncaughtExceptionHandler(
        thread,
        (t, throwable) -> {
          capturedThread.set(t);
          capturedCause.set(throwable);
        },
        (t, throwable) -> {
          fallbackThread.set(t);
          fallbackCause.set(throwable);
        },
        threadBoom);
    assertThat(capturedThread.get()).isSameInstanceAs(thread);
    assertThat(capturedCause.get()).isSameInstanceAs(threadBoom);
    assertThat(fallbackThread.get()).isNull();
    assertThat(fallbackCause.get()).isNull();

    // Null thread UEH falls back to the default UEH without mutating JVM-global state.
    Environment.dispatchToHostUncaughtExceptionHandler(
        thread,
        /* threadUeh= */ null,
        (t, throwable) -> {
          fallbackThread.set(t);
          fallbackCause.set(throwable);
        },
        defaultBoom);
    assertThat(fallbackThread.get()).isSameInstanceAs(thread);
    assertThat(fallbackCause.get()).isSameInstanceAs(defaultBoom);

    // Both null falls back to printing the stack trace to System.err.
    Environment.dispatchToHostUncaughtExceptionHandler(
        thread, /* threadUeh= */ null, /* defaultUeh= */ null, errBoom);
    assertThat(capturedStream.get()).isSameInstanceAs(System.err);
  }

  @Test
  public void reportUnhandledException_unwrapsTransfersSuppressedAndIsolatesThrows() {
    IOException root = new IOException("root");
    IllegalStateException wrapperCleanup = new IllegalStateException("wrapper-cleanup");
    ExecutionException inner = new ExecutionException(root);
    inner.addSuppressed(wrapperCleanup);
    FailedTaskException wrapped = new FailedTaskException(inner);

    AtomicReference<UnhandledSource> observedSource = new AtomicReference<>();
    AtomicReference<Throwable> observedCause = new AtomicReference<>();
    Environment.reportUnhandledException(
        (source, cause) -> {
          observedSource.set(source);
          observedCause.set(cause);
        },
        UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE,
        wrapped);
    assertThat(observedSource.get())
        .isEqualTo(UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE);
    assertThat(observedCause.get()).isSameInstanceAs(root);
    assertThat(root.getSuppressed()).asList().containsExactly(wrapperCleanup);

    // Passive isolation swallows RuntimeException and Error without setting thread interrupt.
    Environment.reportUnhandledException(
        (source, cause) -> {
          throw new IllegalStateException("handler runtime exception");
        },
        UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE,
        root);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    Environment.reportUnhandledException(
        (source, cause) -> {
          throw new AssertionError("handler error");
        },
        UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE,
        root);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    // Eager null checks on all parameters.
    NullPointerException nullHandler =
        assertThrows(
            NullPointerException.class,
            () ->
                Environment.reportUnhandledException(
                    null, UnhandledSource.UNDELIVERED_STRAND_OUTCOME, root));
    assertThat(nullHandler).hasMessageThat().isEqualTo("handler");
    NullPointerException nullSource =
        assertThrows(
            NullPointerException.class,
            () ->
                Environment.reportUnhandledException(
                    UnhandledExceptionHandler.DEFAULT, null, root));
    assertThat(nullSource).hasMessageThat().isEqualTo("source");
    NullPointerException nullCause =
        assertThrows(
            NullPointerException.class,
            () ->
                Environment.reportUnhandledException(
                    UnhandledExceptionHandler.DEFAULT,
                    UnhandledSource.UNDELIVERED_STRAND_OUTCOME,
                    null));
    assertThat(nullCause).hasMessageThat().isEqualTo("rawCause");
  }

  @Test
  public void passiveHookIsolation_deterministicHostileLoggingAndInterruptClearing() {
    record LogCall(Enum<?> bucket, String context, @Nullable Throwable failure) {}
    AtomicReference<LogCall> captured = new AtomicReference<>();

    // 1. Accessor sets interrupt and returns null; hostile logger clears it and throws Error ->
    //    fallback returned, Error swallowed, interrupt preserved.
    try {
      TimingMode fallback =
          Environment.snapshotPassiveHook(
              () -> {
                Thread.currentThread().interrupt();
                return null;
              },
              TimingMode.OFF,
              Environment.PassiveHook.TIMING_MODE,
              (bucket, context, failure) -> {
                captured.set(new LogCall(bucket, context, failure));
                var _ = Thread.interrupted();
                throw new AssertionError("hostile null-warning logger");
              });
      assertThat(fallback).isEqualTo(TimingMode.OFF);
      assertThat(captured.get())
          .isEqualTo(new LogCall(Environment.PassiveHook.TIMING_MODE, "timingMode", null));
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // 2. Accessor returns null on a clean thread; logger sneaky-throws InterruptedException ->
    //    fallback returned and interrupt restored.
    try {
      TimingMode fallback =
          Environment.snapshotPassiveHook(
              () -> null,
              TimingMode.OFF,
              Environment.PassiveHook.TIMING_MODE,
              (bucket, context, failure) -> {
                throw Exceptions.sneakyThrow(new InterruptedException("logger interrupted"));
              });
      assertThat(fallback).isEqualTo(TimingMode.OFF);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // 3. Action sets interrupt then throws RuntimeException; hostile logger clears it and throws
    //    Error -> isolated and interrupt preserved.
    RuntimeException actionBoom = new RuntimeException("action boom");
    captured.set(null);
    try {
      Environment.runPassiveAction(
          () -> {
            Thread.currentThread().interrupt();
            throw actionBoom;
          },
          UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE,
          (bucket, context, failure) -> {
            captured.set(new LogCall(bucket, context, failure));
            var _ = Thread.interrupted();
            throw new AssertionError("hostile throw-warning logger");
          });
      assertThat(captured.get())
          .isEqualTo(
              new LogCall(
                  UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE,
                  "UnhandledExceptionHandler(COMPANION_ATTACHMENT_CLOSE_FAILURE)",
                  actionBoom));
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // 4. Action throws RuntimeException on clean thread; logger sneaky-throws IE -> restored.
    try {
      Environment.runPassiveAction(
          () -> {
            throw actionBoom;
          },
          UnhandledSource.UNDELIVERED_STRAND_OUTCOME,
          (bucket, context, failure) -> {
            throw Exceptions.sneakyThrow(new InterruptedException("action logger interrupted"));
          });
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // 5. Accessor sets interrupt then throws on a clean thread; hostile logger records its
    //    arguments, clears the interrupt, and throws Error -> fallback returned, interrupt
    //    preserved.
    RuntimeException accessorBoom = new RuntimeException("accessor boom");
    captured.set(null);
    try {
      EventListener fallback =
          Environment.snapshotPassiveHook(
              () -> {
                Thread.currentThread().interrupt();
                throw accessorBoom;
              },
              EventListener.EMPTY,
              Environment.PassiveHook.EVENT_LISTENER,
              (bucket, context, failure) -> {
                captured.set(new LogCall(bucket, context, failure));
                var _ = Thread.interrupted();
                throw new AssertionError("hostile accessor-throw logger");
              });
      assertThat(fallback).isSameInstanceAs(EventListener.EMPTY);
      assertThat(captured.get())
          .isEqualTo(
              new LogCall(Environment.PassiveHook.EVENT_LISTENER, "eventListener", accessorBoom));
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // 6. Accessor throws on a clean thread; logger sneaky-throws InterruptedException -> fallback
    //    returned and interrupt restored.
    try {
      EventListener fallback =
          Environment.snapshotPassiveHook(
              () -> {
                throw accessorBoom;
              },
              EventListener.EMPTY,
              Environment.PassiveHook.EVENT_LISTENER,
              (bucket, context, failure) -> {
                throw Exceptions.sneakyThrow(new InterruptedException("accessor log interrupted"));
              });
      assertThat(fallback).isSameInstanceAs(EventListener.EMPTY);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // 7. Nothing interrupts and the logger throws a non-interruption failure (an Error on two paths
    //    and a RuntimeException on the third) -> isolated, thread stays uninterrupted.
    Environment.PassiveHookWarningLogger errorThrowingLogger =
        (bucket, context, failure) -> {
          throw new AssertionError("hostile non-interrupting logger");
        };
    Environment.PassiveHookWarningLogger runtimeExceptionThrowingLogger =
        (bucket, context, failure) -> {
          throw new IllegalStateException("hostile runtime logger");
        };
    assertThat(
            Environment.snapshotPassiveHook(
                () -> null,
                TimingMode.OFF,
                Environment.PassiveHook.TIMING_MODE,
                errorThrowingLogger))
        .isEqualTo(TimingMode.OFF);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
    assertThat(
            Environment.snapshotPassiveHook(
                () -> {
                  throw accessorBoom;
                },
                EventListener.EMPTY,
                Environment.PassiveHook.EVENT_LISTENER,
                runtimeExceptionThrowingLogger))
        .isSameInstanceAs(EventListener.EMPTY);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
    Environment.runPassiveAction(
        () -> {
          throw actionBoom;
        },
        UnhandledSource.UNDELIVERED_STRAND_OUTCOME,
        errorThrowingLogger);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    // 8. Healthy non-null accessor and normal action never invoke the warning logger, and a
    //    clean-thread interrupt raised by a non-null accessor is preserved.
    List<LogCall> unexpectedWarnings = new ArrayList<>();
    Environment.PassiveHookWarningLogger recordingLogger =
        (bucket, context, failure) -> unexpectedWarnings.add(new LogCall(bucket, context, failure));
    assertThat(
            Environment.snapshotPassiveHook(
                () -> TimingMode.FULL,
                TimingMode.OFF,
                Environment.PassiveHook.TIMING_MODE,
                recordingLogger))
        .isEqualTo(TimingMode.FULL);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
    try {
      assertThat(
              Environment.snapshotPassiveHook(
                  () -> {
                    Thread.currentThread().interrupt();
                    return TimingMode.SAMPLE;
                  },
                  TimingMode.OFF,
                  Environment.PassiveHook.TIMING_MODE,
                  recordingLogger))
          .isEqualTo(TimingMode.SAMPLE);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
    AtomicBoolean healthyActionRan = new AtomicBoolean(false);
    Environment.runPassiveAction(
        () -> healthyActionRan.set(true),
        UnhandledSource.UNDELIVERED_STRAND_OUTCOME,
        recordingLogger);
    assertThat(healthyActionRan.get()).isTrue();
    assertThat(unexpectedWarnings).isEmpty();
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    // 9. UNHANDLED_EXCEPTION_HANDLER hook reports its exact context label.
    captured.set(null);
    assertThat(
            Environment.snapshotPassiveHook(
                () -> null,
                UnhandledExceptionHandler.DEFAULT,
                Environment.PassiveHook.UNHANDLED_EXCEPTION_HANDLER,
                (bucket, context, failure) -> captured.set(new LogCall(bucket, context, failure))))
        .isSameInstanceAs(UnhandledExceptionHandler.DEFAULT);
    assertThat(captured.get())
        .isEqualTo(
            new LogCall(
                Environment.PassiveHook.UNHANDLED_EXCEPTION_HANDLER,
                "unhandledExceptionHandler",
                null));
  }

  @Test
  public void reportUnhandledException_preservesPreExistingAndHandlerRaisedInterrupts() {
    IOException root = new IOException("root");

    // Pre-existing interrupt status is preserved even if handler clears it and returns normally.
    AtomicBoolean handlerClearedInterrupt = new AtomicBoolean();
    Thread.currentThread().interrupt();
    try {
      Environment.reportUnhandledException(
          (source, cause) -> handlerClearedInterrupt.set(Thread.interrupted()),
          UnhandledSource.UNDELIVERED_STRAND_OUTCOME,
          root);
      assertThat(handlerClearedInterrupt.get()).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Pre-existing interrupt status is preserved even if handler clears it and then throws.
    Thread.currentThread().interrupt();
    try {
      Environment.reportUnhandledException(
          (source, cause) -> {
            var _ = Thread.interrupted();
            throw new IllegalStateException("after clearing interrupt");
          },
          UnhandledSource.UNDELIVERED_STRAND_OUTCOME,
          root);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Interrupt set normally by handler on a non-interrupted thread remains set.
    try {
      Environment.reportUnhandledException(
          (source, cause) -> Thread.currentThread().interrupt(),
          UnhandledSource.UNDELIVERED_STRAND_OUTCOME,
          root);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Sneaky-thrown InterruptedException from handler restores the thread interrupt status.
    try {
      Environment.reportUnhandledException(
          (source, cause) -> {
            throw Exceptions.sneakyThrow(new InterruptedException("handler interrupted"));
          },
          UnhandledSource.UNDELIVERED_STRAND_OUTCOME,
          root);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  @Test
  public void undeliveredStrandOutcomeException_storesMessageAndSuppressedFailures() {
    UndeliveredStrandOutcomeException exception =
        new UndeliveredStrandOutcomeException("2 undelivered strands");
    IOException failure = new IOException("boom");
    exception.addSuppressed(failure);
    assertThat(exception).hasMessageThat().isEqualTo("2 undelivered strands");
    assertThat(exception.getSuppressed()).asList().containsExactly(failure);

    UndeliveredStrandOutcomeException nullMessage = new UndeliveredStrandOutcomeException(null);
    assertThat(nullMessage).hasMessageThat().isNull();
  }

  @Test
  public void overlayConfig_emptyAndBranchingReplaceResetAndForwardPlatformBundle() {
    EventListener baseListener = new EventListener() {};
    UnhandledExceptionHandler baseHandler = (source, cause) -> {};
    ContextPropagationOperator baseContext = runnable -> runnable;
    Executor baseExecutor = distinctExecutor();

    Environment base =
        new Environment() {
          @Override
          public EventListener eventListener() {
            return baseListener;
          }

          @Override
          public TimingMode timingMode() {
            return TimingMode.SAMPLE;
          }

          @Override
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            return Optional.of(baseContext);
          }

          @Override
          public UnhandledExceptionHandler unhandledExceptionHandler() {
            return baseHandler;
          }

          @Override
          public Optional<Executor> backingExecutor() {
            return Optional.of(baseExecutor);
          }
        };

    // Empty overlay is an identity no-op returning the base environment directly.
    assertThat(Environment.configureOverlay().overlay(base)).isSameInstanceAs(base);

    EventListener customListener = new EventListener() {};
    UnhandledExceptionHandler customHandler = (source, cause) -> {};
    Executor customExecutor = distinctExecutor();

    // Single-knob overlay omitting timingMode forwards base's timingMode unchanged.
    assertEnvironmentHooks(
        Environment.configureOverlay().eventListener(customListener).overlay(base),
        TimingMode.SAMPLE,
        customListener,
        baseHandler,
        baseExecutor,
        baseContext);

    // Immutable, branchable recipe: deriving branchA and branchB never mutates shared.
    EnvironmentOverlayConfig shared = Environment.configureOverlay().timingMode(TimingMode.FULL);
    EnvironmentOverlayConfig branchA =
        shared
            .eventListener(customListener)
            .unhandledExceptionHandler(customHandler)
            .backingExecutor(customExecutor);
    EnvironmentOverlayConfig branchB = shared.defaultBackingExecutor();

    assertEnvironmentHooks(
        shared.overlay(base),
        TimingMode.FULL,
        baseListener,
        baseHandler,
        baseExecutor,
        baseContext);

    Environment envA = branchA.overlay(base);
    assertEnvironmentHooks(
        envA, TimingMode.FULL, customListener, customHandler, customExecutor, baseContext);
    // Empty overlay over an existing OverlayEnvironment also returns it by identity.
    assertThat(Environment.configureOverlay().overlay(envA)).isSameInstanceAs(envA);

    Environment envB = branchB.overlay(base);
    assertEnvironmentHooks(envB, TimingMode.FULL, baseListener, baseHandler, null, baseContext);

    // Partial chained overlay atop defaultBackingExecutor() preserves the reset (never resurrects
    // base's custom backing executor).
    assertEnvironmentHooks(
        Environment.configureOverlay().timingMode(TimingMode.OFF).overlay(envB),
        TimingMode.OFF,
        baseListener,
        baseHandler,
        null,
        baseContext);

    // Replacing a defaultBackingExecutor() reset — both within the recipe and across chained
    // overlays — installs the newly supplied backing executor, as does replacing one concrete
    // backing executor with another.
    Executor replacementExecutor = distinctExecutor();
    assertEnvironmentHooks(
        branchB.backingExecutor(replacementExecutor).overlay(base),
        TimingMode.FULL,
        baseListener,
        baseHandler,
        replacementExecutor,
        baseContext);
    assertEnvironmentHooks(
        Environment.configureOverlay().backingExecutor(replacementExecutor).overlay(envB),
        TimingMode.FULL,
        baseListener,
        baseHandler,
        replacementExecutor,
        baseContext);
    assertEnvironmentHooks(
        Environment.configureOverlay().backingExecutor(replacementExecutor).overlay(envA),
        TimingMode.FULL,
        customListener,
        customHandler,
        replacementExecutor,
        baseContext);

    // Partial chained overlay flattens cleanly and preserves inner overlay's unreplaced overrides.
    assertEnvironmentHooks(
        Environment.configureOverlay().timingMode(TimingMode.OFF).overlay(envA),
        TimingMode.OFF,
        customListener,
        customHandler,
        customExecutor,
        baseContext);

    EventListener secondListener = new EventListener() {};
    assertEnvironmentHooks(
        Environment.configureOverlay().eventListener(secondListener).overlay(envA),
        TimingMode.FULL,
        secondListener,
        customHandler,
        customExecutor,
        baseContext);

    // Chained overlay can explicitly reset all four knobs back to built-in defaults.
    assertEnvironmentHooks(
        Environment.configureOverlay()
            .timingMode(TimingMode.OFF)
            .eventListener(EventListener.EMPTY)
            .unhandledExceptionHandler(UnhandledExceptionHandler.DEFAULT)
            .defaultBackingExecutor()
            .overlay(envA),
        TimingMode.OFF,
        EventListener.EMPTY,
        UnhandledExceptionHandler.DEFAULT,
        null,
        baseContext);

    // Deeply chained overlays flatten to constant depth (no StackOverflowError on dispatch).
    Environment deep = base;
    for (int i = 0; i < 20_000; i++) {
      deep = Environment.configureOverlay().timingMode(TimingMode.FULL).overlay(deep);
    }
    assertEnvironmentHooks(
        deep, TimingMode.FULL, baseListener, baseHandler, baseExecutor, baseContext);
  }

  private static void assertEnvironmentHooks(
      Environment env,
      TimingMode expectedTiming,
      EventListener expectedListener,
      UnhandledExceptionHandler expectedHandler,
      @Nullable Executor expectedBacking,
      ContextPropagationOperator expectedContext) {
    assertThat(env.timingMode()).isEqualTo(expectedTiming);
    assertThat(env.eventListener()).isSameInstanceAs(expectedListener);
    assertThat(env.unhandledExceptionHandler()).isSameInstanceAs(expectedHandler);
    if (expectedBacking == null) {
      assertThat(env.backingExecutor()).isEmpty();
    } else {
      assertThat(env.backingExecutor()).hasValue(expectedBacking);
    }
    assertThat(env.contextPropagationOperator()).hasValue(expectedContext);
  }

  @Test
  public void overlayConfig_preservesOtherKnobsAcrossReverseOrderAndOverwrites() {
    EventListener listener1 = new EventListener() {};
    EventListener listener2 = new EventListener() {};
    UnhandledExceptionHandler handler1 = (source, cause) -> {};
    UnhandledExceptionHandler handler2 = (source, cause) -> {};
    Executor executor1 = distinctExecutor();
    Executor executor2 = distinctExecutor();
    Environment base = new Environment() {};

    // Populate in reverse order so every setter receives non-null existing values for all peers.
    EnvironmentOverlayConfig populated =
        Environment.configureOverlay()
            .backingExecutor(executor1)
            .unhandledExceptionHandler(handler1)
            .eventListener(listener1)
            .timingMode(TimingMode.FULL);

    // Overwriting individual knobs preserves peers and leaves `populated` immutable.
    Environment envResetThenUpdated =
        populated
            .defaultBackingExecutor()
            .unhandledExceptionHandler(handler2)
            .eventListener(listener2)
            .timingMode(TimingMode.SAMPLE)
            .overlay(Environment.configureOverlay().backingExecutor(executor2).overlay(base));
    assertThat(envResetThenUpdated.timingMode()).isEqualTo(TimingMode.SAMPLE);
    assertThat(envResetThenUpdated.eventListener()).isSameInstanceAs(listener2);
    assertThat(envResetThenUpdated.unhandledExceptionHandler()).isSameInstanceAs(handler2);
    assertThat(envResetThenUpdated.backingExecutor()).isEmpty();

    // `populated` remains unchanged after deriving `envResetThenUpdated`.
    Environment envPopulated = populated.overlay(base);
    assertThat(envPopulated.timingMode()).isEqualTo(TimingMode.FULL);
    assertThat(envPopulated.eventListener()).isSameInstanceAs(listener1);
    assertThat(envPopulated.unhandledExceptionHandler()).isSameInstanceAs(handler1);
    assertThat(envPopulated.backingExecutor()).hasValue(executor1);
  }

  @Test
  public void overlayConfig_rejectsNullArguments() {
    EnvironmentOverlayConfig config = Environment.configureOverlay();
    EnvironmentOverlayConfig nonEmpty = config.timingMode(TimingMode.FULL);
    NullPointerException timingNpe =
        assertThrows(NullPointerException.class, () -> config.timingMode(null));
    assertThat(timingNpe).hasMessageThat().isEqualTo("timingMode");
    NullPointerException listenerNpe =
        assertThrows(NullPointerException.class, () -> config.eventListener(null));
    assertThat(listenerNpe).hasMessageThat().isEqualTo("eventListener");
    NullPointerException uehNpe =
        assertThrows(NullPointerException.class, () -> config.unhandledExceptionHandler(null));
    assertThat(uehNpe).hasMessageThat().isEqualTo("handler");
    NullPointerException backingNpe =
        assertThrows(NullPointerException.class, () -> config.backingExecutor(null));
    assertThat(backingNpe).hasMessageThat().isEqualTo("backingExecutor");
    NullPointerException emptyOverlayNpe =
        assertThrows(NullPointerException.class, () -> config.overlay(null));
    assertThat(emptyOverlayNpe).hasMessageThat().isEqualTo("base");
    NullPointerException nonEmptyOverlayNpe =
        assertThrows(NullPointerException.class, () -> nonEmpty.overlay(null));
    assertThat(nonEmptyOverlayNpe).hasMessageThat().isEqualTo("base");
  }

  @Test
  public void executionContext_activeAccessorsValidateAndFailClosedWithoutSideEffects()
      throws Exception {
    AtomicBoolean taskRan = new AtomicBoolean();
    AtomicInteger listenerCalls = new AtomicInteger();
    AtomicInteger timingCalls = new AtomicInteger();
    AtomicInteger contextCalls = new AtomicInteger();
    AtomicInteger uehCalls = new AtomicInteger();
    AtomicInteger backingSubmissions = new AtomicInteger();
    ExecutorService backingPool =
        Executors.newSingleThreadExecutor(r -> {
          Thread t = new Thread(r, "custom-backing-carrier");
          t.setDaemon(true);
          return t;
        });
    Executor backing =
        command -> {
          backingSubmissions.incrementAndGet();
          backingPool.execute(command);
        };

    try {
      Environment customBackingEnv =
          new Environment() {
            @Override
            public Optional<Executor> backingExecutor() {
              return Optional.of(backing);
            }

            @Override
            public EventListener eventListener() {
              listenerCalls.incrementAndGet();
              return new EventListener() {};
            }

            @Override
            public TimingMode timingMode() {
              timingCalls.incrementAndGet();
              return TimingMode.FULL;
            }

            @Override
            public Optional<ContextPropagationOperator> contextPropagationOperator() {
              contextCalls.incrementAndGet();
              return Optional.of(ContextPropagationOperator.identity());
            }

            @Override
            public UnhandledExceptionHandler unhandledExceptionHandler() {
              uehCalls.incrementAndGet();
              return (source, cause) -> {};
            }
          };

      assertThat(
              Strands.concurrent(
                      customBackingEnv,
                      () -> {
                        taskRan.set(true);
                        return 1;
                      })
                  .get(5, SECONDS))
          .isEqualTo(1);
      assertThat(taskRan.get()).isTrue();
      assertThat(backingSubmissions.get()).isGreaterThan(0);
      assertThat(listenerCalls.get()).isEqualTo(1);
      assertThat(timingCalls.get()).isEqualTo(1);
      assertThat(contextCalls.get()).isEqualTo(1);
      assertThat(uehCalls.get()).isEqualTo(1);

      // Resetting backingExecutor via defaultBackingExecutor() runs off the custom pool.
      int submissionsBeforeReset = backingSubmissions.get();
      Environment resetEnv =
          Environment.configureOverlay().defaultBackingExecutor().overlay(customBackingEnv);
      assertThat(Strands.concurrent(resetEnv, () -> 42).get(5, SECONDS)).isEqualTo(42);
      assertThat(backingSubmissions.get()).isEqualTo(submissionsBeforeReset);
      backingPool.shutdown();
      assertThat(backingPool.awaitTermination(5, SECONDS)).isTrue();
    } finally {
      backingPool.shutdownNow();
      var _ = Uninterruptibles.awaitTerminationUninterruptibly(backingPool, 5, SECONDS);
    }

    // Null or throwing active accessors fail synchronously with zero downstream hook side effects.
    AtomicBoolean rejectedTaskRan = new AtomicBoolean();
    AtomicInteger rejectedContextCalls = new AtomicInteger();
    AtomicInteger rejectedListenerCalls = new AtomicInteger();
    AtomicInteger rejectedTimingCalls = new AtomicInteger();
    AtomicInteger rejectedUehCalls = new AtomicInteger();
    Task<Integer, RuntimeException> rejectedTask =
        () -> {
          rejectedTaskRan.set(true);
          return 1;
        };

    abstract class CountingRejectedEnv extends Environment {
      @Override
      public Optional<ContextPropagationOperator> contextPropagationOperator() {
        rejectedContextCalls.incrementAndGet();
        return Optional.empty();
      }

      @Override
      public EventListener eventListener() {
        rejectedListenerCalls.incrementAndGet();
        return new EventListener() {};
      }

      @Override
      public TimingMode timingMode() {
        rejectedTimingCalls.incrementAndGet();
        return TimingMode.FULL;
      }

      @Override
      public UnhandledExceptionHandler unhandledExceptionHandler() {
        rejectedUehCalls.incrementAndGet();
        return (source, cause) -> {};
      }
    }

    Environment nullBacking =
        new CountingRejectedEnv() {
          @Override
          @SuppressWarnings("nullness") // Deliberately returns null to verify null rejection.
          public Optional<Executor> backingExecutor() {
            return null;
          }
        };
    NullPointerException backingNpe =
        assertThrows(
            NullPointerException.class, () -> Strands.concurrent(nullBacking, rejectedTask));
    assertThat(backingNpe).hasMessageThat().contains("backingExecutor");

    IllegalStateException backingFailure = new IllegalStateException("backing boom");
    Environment throwingBacking =
        new CountingRejectedEnv() {
          @Override
          public Optional<Executor> backingExecutor() {
            throw backingFailure;
          }
        };
    IllegalStateException thrownBacking =
        assertThrows(
            IllegalStateException.class, () -> Strands.concurrent(throwingBacking, rejectedTask));
    assertThat(thrownBacking).isSameInstanceAs(backingFailure);

    Environment nullContext =
        new CountingRejectedEnv() {
          @Override
          @SuppressWarnings("nullness") // Deliberately returns null to verify null rejection.
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            return null;
          }
        };
    NullPointerException contextNpe =
        assertThrows(
            NullPointerException.class, () -> Strands.concurrent(nullContext, rejectedTask));
    assertThat(contextNpe).hasMessageThat().contains("contextPropagationOperator");

    IllegalStateException contextFailure = new IllegalStateException("context boom");
    Environment throwingContext =
        new CountingRejectedEnv() {
          @Override
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            throw contextFailure;
          }
        };
    IllegalStateException thrownContext =
        assertThrows(
            IllegalStateException.class, () -> Strands.concurrent(throwingContext, rejectedTask));
    assertThat(thrownContext).isSameInstanceAs(contextFailure);

    assertThat(rejectedTaskRan.get()).isFalse();
    assertThat(rejectedContextCalls.get()).isEqualTo(0);
    assertThat(rejectedListenerCalls.get()).isEqualTo(0);
    assertThat(rejectedTimingCalls.get()).isEqualTo(0);
    assertThat(rejectedUehCalls.get()).isEqualTo(0);
  }

  @Test
  public void executionContext_emptyOrFallbackListenerSkipsTimingMode() {
    AtomicInteger emptyTimingCalls = new AtomicInteger();
    Environment emptyListenerEnv =
        new Environment() {
          @Override
          public TimingMode timingMode() {
            emptyTimingCalls.incrementAndGet();
            return TimingMode.FULL;
          }
        };
    ExecutionContext emptyCtx = ExecutionContext.createForNewTree(emptyListenerEnv);
    assertThat(emptyCtx.hasEventListener()).isFalse();
    assertThat(emptyCtx.shouldTime()).isFalse();
    assertThat(emptyTimingCalls.get()).isEqualTo(0);

    AtomicInteger nullTimingCalls = new AtomicInteger();
    Environment nullListenerEnv =
        new Environment() {
          @Override
          @SuppressWarnings("nullness") // Deliberately returns null to verify null fallback.
          public EventListener eventListener() {
            return null;
          }

          @Override
          public TimingMode timingMode() {
            nullTimingCalls.incrementAndGet();
            return TimingMode.FULL;
          }
        };
    ExecutionContext nullCtx = ExecutionContext.createForNewTree(nullListenerEnv);
    assertThat(nullCtx.hasEventListener()).isFalse();
    assertThat(nullCtx.shouldTime()).isFalse();
    assertThat(nullTimingCalls.get()).isEqualTo(0);

    AtomicInteger throwingTimingCalls = new AtomicInteger();
    Environment throwingListenerEnv =
        new Environment() {
          @Override
          public EventListener eventListener() {
            throw new IllegalStateException("listener boom");
          }

          @Override
          public TimingMode timingMode() {
            throwingTimingCalls.incrementAndGet();
            return TimingMode.FULL;
          }
        };
    ExecutionContext throwingCtx = ExecutionContext.createForNewTree(throwingListenerEnv);
    assertThat(throwingCtx.hasEventListener()).isFalse();
    assertThat(throwingCtx.shouldTime()).isFalse();
    assertThat(throwingTimingCalls.get()).isEqualTo(0);
  }

  @Test
  public void executionContext_passiveAccessorsFallBackOnNullAndThrows() {
    EventListener customListener = new EventListener() {};

    Environment nullPassiveEnv =
        new Environment() {
          @Override
          public EventListener eventListener() {
            return customListener;
          }

          @Override
          @SuppressWarnings("nullness") // Deliberately returns null to verify null fallback.
          public TimingMode timingMode() {
            return null;
          }

          @Override
          @SuppressWarnings("nullness") // Deliberately returns null to verify null fallback.
          public UnhandledExceptionHandler unhandledExceptionHandler() {
            return null;
          }
        };
    ExecutionContext nullCtx = ExecutionContext.createForNewTree(nullPassiveEnv);
    assertThat(nullCtx.hasEventListener()).isTrue();
    assertThat(nullCtx.shouldTime()).isFalse();
    assertThat(nullCtx.unhandledExceptionHandler())
        .isSameInstanceAs(UnhandledExceptionHandler.DEFAULT);

    Environment throwingTimingAndUeh =
        new Environment() {
          @Override
          public EventListener eventListener() {
            return customListener;
          }

          @Override
          public TimingMode timingMode() {
            throw Exceptions.sneakyThrow(new InterruptedException("timing interrupted"));
          }

          @Override
          public UnhandledExceptionHandler unhandledExceptionHandler() {
            throw new AssertionError("ueh error");
          }
        };
    try {
      ExecutionContext isolatedCtx = ExecutionContext.createForNewTree(throwingTimingAndUeh);
      assertThat(isolatedCtx.hasEventListener()).isTrue();
      assertThat(isolatedCtx.shouldTime()).isFalse();
      assertThat(isolatedCtx.unhandledExceptionHandler())
          .isSameInstanceAs(UnhandledExceptionHandler.DEFAULT);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  @Test
  public void executionContext_passiveAccessorsPreserveInterruptStatus() {
    EventListener customListener = new EventListener() {};
    AtomicBoolean listenerClearedInterrupt = new AtomicBoolean();
    AtomicBoolean timingClearedInterrupt = new AtomicBoolean();
    AtomicBoolean uehClearedInterrupt = new AtomicBoolean();
    Environment interruptClearingEnv =
        new Environment() {
          @Override
          public EventListener eventListener() {
            listenerClearedInterrupt.set(Thread.interrupted());
            return customListener;
          }

          @Override
          public TimingMode timingMode() {
            timingClearedInterrupt.set(Thread.interrupted());
            throw new IllegalStateException("cleared then threw");
          }

          @Override
          @SuppressWarnings("nullness") // Deliberately returns null after clearing interrupt.
          public UnhandledExceptionHandler unhandledExceptionHandler() {
            uehClearedInterrupt.set(Thread.interrupted());
            return null;
          }
        };
    Thread.currentThread().interrupt();
    try {
      ExecutionContext preservedCtx = ExecutionContext.createForNewTree(interruptClearingEnv);
      assertThat(preservedCtx.hasEventListener()).isTrue();
      assertThat(preservedCtx.shouldTime()).isFalse();
      assertThat(preservedCtx.unhandledExceptionHandler())
          .isSameInstanceAs(UnhandledExceptionHandler.DEFAULT);
      assertThat(listenerClearedInterrupt.get()).isTrue();
      assertThat(timingClearedInterrupt.get()).isTrue();
      assertThat(uehClearedInterrupt.get()).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  @Test
  public void executionContext_createForNewTreeSnapshotsPerTreeAndRejectsNull() {
    EventListener customListener = new EventListener() {};
    UnhandledExceptionHandler customHandler = (source, cause) -> {};
    ContextPropagationOperator customOperator = runnable -> runnable;
    AtomicInteger listenerCalls = new AtomicInteger();
    AtomicInteger timingCalls = new AtomicInteger();
    AtomicInteger uehCalls = new AtomicInteger();
    AtomicInteger contextCalls = new AtomicInteger();

    Environment timedEnv =
        new Environment() {
          @Override
          public EventListener eventListener() {
            listenerCalls.incrementAndGet();
            return customListener;
          }

          @Override
          public TimingMode timingMode() {
            timingCalls.incrementAndGet();
            return TimingMode.FULL;
          }

          @Override
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            contextCalls.incrementAndGet();
            return Optional.of(customOperator);
          }

          @Override
          public UnhandledExceptionHandler unhandledExceptionHandler() {
            uehCalls.incrementAndGet();
            return customHandler;
          }
        };

    ExecutionContext ctx1 = ExecutionContext.createForNewTree(timedEnv);
    assertThat(ctx1.environment()).isSameInstanceAs(timedEnv);
    assertThat(ctx1.hasEventListener()).isTrue();
    assertThat(ctx1.shouldTime()).isTrue();
    assertThat(ctx1.contextPropagationOperator()).isSameInstanceAs(customOperator);
    assertThat(ctx1.unhandledExceptionHandler()).isSameInstanceAs(customHandler);
    assertThat(listenerCalls.get()).isEqualTo(1);
    assertThat(timingCalls.get()).isEqualTo(1);
    assertThat(uehCalls.get()).isEqualTo(1);
    assertThat(contextCalls.get()).isEqualTo(1);

    ExecutionContext ctx2 = ExecutionContext.createForNewTree(timedEnv);
    assertThat(ctx2.taskThreadFactory()).isNotSameInstanceAs(ctx1.taskThreadFactory());
    assertThat(listenerCalls.get()).isEqualTo(2);
    assertThat(timingCalls.get()).isEqualTo(2);
    assertThat(uehCalls.get()).isEqualTo(2);
    assertThat(contextCalls.get()).isEqualTo(2);

    NullPointerException nullEnv =
        assertThrows(NullPointerException.class, () -> ExecutionContext.createForNewTree(null));
    assertThat(nullEnv).hasMessageThat().isEqualTo("environment");
  }

  @Test
  public void lastTopLevelScope_drainsInFlightBackingExecutorSubmissionsBeforeTermination()
      throws Exception {
    // Kills ExecutionContext.TopLevelScopeRun.runOuterEnvelope mutant
    // (terminateFromLastVirtualThread -> runAfterCurrentVirtualThread): termination and
    // directExecutor() TerminationListeners must wait for all in-flight backingExecutor.execute()
    // calls to return so listeners can safely shut down the backing executor immediately
    // ([ENV-SCHED-1]).
    ExecutorService backingPool =
        Executors.newSingleThreadExecutor(r -> {
          Thread t = new Thread(r, "env-drain-carrier");
          t.setDaemon(true);
          return t;
        });
    AtomicInteger backingSubmissions = new AtomicInteger();
    AtomicBoolean submitReturned = new AtomicBoolean(false);
    AtomicBoolean listenerSawSubmitReturned = new AtomicBoolean(false);
    CountDownLatch listenerDone = new CountDownLatch(1);
    CountDownLatch rootParked = new CountDownLatch(1);
    CountDownLatch proceedRoot = new CountDownLatch(1);
    CountDownLatch rootBodyDone = new CountDownLatch(1);
    CountDownLatch submitPaused = new CountDownLatch(1);
    CountDownLatch releaseSubmit = new CountDownLatch(1);
    AtomicReference<@Nullable Thread> carrierThreadRef = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> unparkerErr = new AtomicReference<>();

    StrandsFuture<String> future = null;
    Thread unparker = null;
    try {
      Executor pausingBacking =
          task -> {
            int call = backingSubmissions.incrementAndGet();
            backingPool.execute(() -> {
              carrierThreadRef.set(Thread.currentThread());
              task.run();
            });
            if (call == 2) {
              submitPaused.countDown();
              Uninterruptibles.awaitUninterruptibly(releaseSubmit);
              submitReturned.set(true);
            }
          };
      // Overlay an explicit empty Environment (EventListener.EMPTY) so call #1/#2 counts are
      // deterministic regardless of any ambient EnvironmentProvider.
      Environment env =
          Environment.configureOverlay()
              .backingExecutor(pausingBacking)
              .overlay(new Environment() {});

      future =
          Strands.concurrent(
              env,
              () -> {
                rootParked.countDown();
                assertThat(proceedRoot.await(5, SECONDS)).isTrue();
                rootBodyDone.countDown();
                return "drained";
              });
      future.addTerminationListener(
          () -> {
            try {
              listenerSawSubmitReturned.set(submitReturned.get());
              backingPool.shutdown();
            } finally {
              listenerDone.countDown();
            }
          },
          MoreExecutors.directExecutor());

      assertThat(rootParked.await(5, SECONDS)).isTrue();
      // Wait for call #1 carrier turn to finish and release the permit so proceedRoot.countDown()
      // triggers call #2 on backingExecutor from the unparker thread.
      CountDownLatch carrierIdle = new CountDownLatch(1);
      backingPool.execute(carrierIdle::countDown);
      assertThat(carrierIdle.await(5, SECONDS)).isTrue();

      unparker =
          Thread.ofPlatform()
              .daemon(true)
              .start(() -> {
                try {
                  proceedRoot.countDown();
                } catch (Throwable t) {
                  unparkerErr.set(t);
                }
              });
      assertThat(submitPaused.await(5, SECONDS)).isTrue();
      assertThat(rootBodyDone.await(5, SECONDS)).isTrue();

      // Wait until the carrier thread is parked specifically inside SequentialExecutor's
      // awaitDrainUninterruptibly() while call #2 is still in-flight.
      Thread carrier = carrierThreadRef.get();
      assertThat(carrier).isNotNull();
      long deadline = System.nanoTime() + SECONDS.toNanos(5);
      while ((carrier.getState() != Thread.State.WAITING
              || !(LockSupport.getBlocker(carrier) instanceof SequentialExecutor))
          && listenerDone.getCount() > 0
          && System.nanoTime() < deadline) {
        LockSupport.parkNanos(100_000L);
      }
      assertThat(carrier.getState()).isEqualTo(Thread.State.WAITING);
      assertThat(LockSupport.getBlocker(carrier)).isInstanceOf(SequentialExecutor.class);
      assertThat(future.isDone()).isFalse();
      assertThat(future.awaitTermination(Duration.ZERO)).isFalse();
      assertThat(listenerDone.getCount()).isEqualTo(1);

      int submissionsBeforeRelease = backingSubmissions.get();
      releaseSubmit.countDown();
      Uninterruptibles.joinUninterruptibly(unparker, Duration.ofSeconds(5));
      assertThat(unparker.isAlive()).isFalse();
      assertThat(unparkerErr.get()).isNull();

      assertThat(future.get(5, SECONDS)).isEqualTo("drained");
      assertThat(future.awaitTermination(Duration.ofSeconds(5))).isTrue();
      assertThat(listenerDone.await(5, SECONDS)).isTrue();
      assertThat(listenerSawSubmitReturned.get()).isTrue();
      assertThat(backingPool.awaitTermination(5, SECONDS)).isTrue();
      assertThat(backingSubmissions.get()).isEqualTo(submissionsBeforeRelease);
    } finally {
      try {
        proceedRoot.countDown();
        releaseSubmit.countDown();
        if (future != null) {
          future.cancel(true);
        }
        if (unparker != null) {
          Uninterruptibles.joinUninterruptibly(unparker, Duration.ofSeconds(5));
        }
        if (future != null) {
          boolean interrupted = false;
          try {
            var _ = future.awaitTermination(Duration.ofSeconds(5));
          } catch (InterruptedException e) {
            interrupted = true;
          } finally {
            if (interrupted) {
              Thread.currentThread().interrupt();
            }
          }
        }
      } finally {
        backingPool.shutdownNow();
        var _ = Uninterruptibles.awaitTerminationUninterruptibly(backingPool, 5, SECONDS);
      }
    }
  }

  private static Executor distinctExecutor() {
    return new Executor() {
      @Override
      public void execute(Runnable command) {
        command.run();
      }
    };
  }

  // Reference identity is intentional: Thread#getUncaughtExceptionHandler() returns the thread's
  // ThreadGroup when no explicit handler is set, and passing null restores that default.
  @SuppressWarnings("ReferenceEquality")
  private static void restoreUncaughtExceptionHandler(
      Thread thread, Thread.UncaughtExceptionHandler previous) {
    thread.setUncaughtExceptionHandler(previous == thread.getThreadGroup() ? null : previous);
  }
}
