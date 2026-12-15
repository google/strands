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
import java.io.IOException;
import java.io.PrintStream;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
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
  public void unhandledExceptionHandler_defaultThrowingHostUehIsIsolatedByReportUnhandled() {
    Thread current = Thread.currentThread();
    Thread.UncaughtExceptionHandler previous = current.getUncaughtExceptionHandler();
    AtomicBoolean hostInvoked = new AtomicBoolean();
    try {
      current.setUncaughtExceptionHandler((thread, throwable) -> {
        hostInvoked.set(true);
        throw new IllegalStateException("host ueh failed");
      });
      Environment.reportUnhandledException(
          UnhandledExceptionHandler.DEFAULT,
          UnhandledSource.UNDELIVERED_STRAND_OUTCOME,
          new IOException("root"));
    } finally {
      restoreUncaughtExceptionHandler(current, previous);
    }
    assertThat(hostInvoked.get()).isTrue();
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

    // Passive isolation swallows RuntimeException, Error, and hostile-logging Throwables without
    // setting thread interrupt.
    Environment.reportUnhandledException(
        (source, cause) -> {
          throw new IllegalStateException("handler runtime exception") {
            @Override
            public String getMessage() {
              throw new AssertionError("hostile getMessage during passive-hook logging");
            }
          };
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
    // 1. Accessor sets interrupt and returns null; hostile logger clears it and throws Error ->
    //    fallback returned, Error swallowed, interrupt preserved.
    AtomicReference<Enum<?>> capturedNullBucket = new AtomicReference<>();
    AtomicReference<String> capturedNullContext = new AtomicReference<>();
    AtomicBoolean nullLoggerSawNullFailure = new AtomicBoolean();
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
                capturedNullBucket.set(bucket);
                capturedNullContext.set(context);
                nullLoggerSawNullFailure.set(failure == null);
                var _ = Thread.interrupted();
                throw new AssertionError("hostile null-warning logger");
              });
      assertThat(fallback).isEqualTo(TimingMode.OFF);
      assertThat(capturedNullBucket.get()).isEqualTo(Environment.PassiveHook.TIMING_MODE);
      assertThat(capturedNullContext.get()).isEqualTo("timingMode");
      assertThat(nullLoggerSawNullFailure.get()).isTrue();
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
    AtomicReference<Enum<?>> capturedActionBucket = new AtomicReference<>();
    AtomicReference<String> capturedActionContext = new AtomicReference<>();
    AtomicReference<Throwable> loggedFailure = new AtomicReference<>();
    try {
      Environment.runPassiveAction(
          () -> {
            Thread.currentThread().interrupt();
            throw actionBoom;
          },
          UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE,
          (bucket, context, failure) -> {
            capturedActionBucket.set(bucket);
            capturedActionContext.set(context);
            loggedFailure.set(failure);
            var _ = Thread.interrupted();
            throw new AssertionError("hostile throw-warning logger");
          });
      assertThat(capturedActionBucket.get())
          .isEqualTo(UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE);
      assertThat(capturedActionContext.get())
          .isEqualTo("UnhandledExceptionHandler(COMPANION_ATTACHMENT_CLOSE_FAILURE)");
      assertThat(loggedFailure.get()).isSameInstanceAs(actionBoom);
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
    //    arguments, clears the interrupt, and throws Error -> fallback returned, interrupt preserved.
    RuntimeException accessorBoom = new RuntimeException("accessor boom");
    AtomicReference<Enum<?>> capturedThrowBucket = new AtomicReference<>();
    AtomicReference<String> capturedThrowContext = new AtomicReference<>();
    AtomicReference<Throwable> capturedThrowFailure = new AtomicReference<>();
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
                capturedThrowBucket.set(bucket);
                capturedThrowContext.set(context);
                capturedThrowFailure.set(failure);
                var _ = Thread.interrupted();
                throw new AssertionError("hostile accessor-throw logger");
              });
      assertThat(fallback).isSameInstanceAs(EventListener.EMPTY);
      assertThat(capturedThrowBucket.get()).isEqualTo(Environment.PassiveHook.EVENT_LISTENER);
      assertThat(capturedThrowContext.get()).isEqualTo("eventListener");
      assertThat(capturedThrowFailure.get()).isSameInstanceAs(accessorBoom);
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

    // Immutable, branchable recipe: deriving branchA and branchB never mutates shared.
    EnvironmentOverlayConfig shared = Environment.configureOverlay().timingMode(TimingMode.FULL);
    EnvironmentOverlayConfig branchA =
        shared
            .eventListener(customListener)
            .unhandledExceptionHandler(customHandler)
            .backingExecutor(customExecutor);
    EnvironmentOverlayConfig branchB = shared.defaultBackingExecutor();

    Environment envShared = shared.overlay(base);
    assertThat(envShared.timingMode()).isEqualTo(TimingMode.FULL);
    assertThat(envShared.eventListener()).isSameInstanceAs(baseListener);
    assertThat(envShared.unhandledExceptionHandler()).isSameInstanceAs(baseHandler);
    assertThat(envShared.backingExecutor()).hasValue(baseExecutor);
    assertThat(envShared.contextPropagationOperator()).hasValue(baseContext);

    Environment envA = branchA.overlay(base);
    assertThat(envA.timingMode()).isEqualTo(TimingMode.FULL);
    assertThat(envA.eventListener()).isSameInstanceAs(customListener);
    assertThat(envA.unhandledExceptionHandler()).isSameInstanceAs(customHandler);
    assertThat(envA.backingExecutor()).hasValue(customExecutor);
    assertThat(envA.contextPropagationOperator()).hasValue(baseContext);

    Environment envB = branchB.overlay(base);
    assertThat(envB.timingMode()).isEqualTo(TimingMode.FULL);
    assertThat(envB.eventListener()).isSameInstanceAs(baseListener);
    assertThat(envB.unhandledExceptionHandler()).isSameInstanceAs(baseHandler);
    assertThat(envB.backingExecutor()).isEmpty();
    assertThat(envB.contextPropagationOperator()).hasValue(baseContext);

    // Partial chained overlay flattens cleanly and preserves inner overlay's unreplaced overrides.
    Environment partialChained =
        Environment.configureOverlay().timingMode(TimingMode.OFF).overlay(envA);
    assertThat(partialChained.timingMode()).isEqualTo(TimingMode.OFF);
    assertThat(partialChained.eventListener()).isSameInstanceAs(customListener);
    assertThat(partialChained.unhandledExceptionHandler()).isSameInstanceAs(customHandler);
    assertThat(partialChained.backingExecutor()).hasValue(customExecutor);
    assertThat(partialChained.contextPropagationOperator()).hasValue(baseContext);

    EventListener secondListener = new EventListener() {};
    Environment partialListenerOnly =
        Environment.configureOverlay().eventListener(secondListener).overlay(envA);
    assertThat(partialListenerOnly.timingMode()).isEqualTo(TimingMode.FULL);
    assertThat(partialListenerOnly.eventListener()).isSameInstanceAs(secondListener);
    assertThat(partialListenerOnly.unhandledExceptionHandler()).isSameInstanceAs(customHandler);
    assertThat(partialListenerOnly.backingExecutor()).hasValue(customExecutor);
    assertThat(partialListenerOnly.contextPropagationOperator()).hasValue(baseContext);

    // Chained overlay can explicitly reset all four knobs back to built-in defaults.
    Environment chainedReset =
        Environment.configureOverlay()
            .timingMode(TimingMode.OFF)
            .eventListener(EventListener.EMPTY)
            .unhandledExceptionHandler(UnhandledExceptionHandler.DEFAULT)
            .defaultBackingExecutor()
            .overlay(envA);
    assertThat(chainedReset.timingMode()).isEqualTo(TimingMode.OFF);
    assertThat(chainedReset.eventListener()).isSameInstanceAs(EventListener.EMPTY);
    assertThat(chainedReset.unhandledExceptionHandler())
        .isSameInstanceAs(UnhandledExceptionHandler.DEFAULT);
    assertThat(chainedReset.backingExecutor()).isEmpty();
    assertThat(chainedReset.contextPropagationOperator()).hasValue(baseContext);

    // Deeply chained overlays flatten to constant depth (no StackOverflowError on dispatch).
    Environment deep = base;
    for (int i = 0; i < 20_000; i++) {
      deep = Environment.configureOverlay().timingMode(TimingMode.FULL).overlay(deep);
    }
    assertThat(deep.timingMode()).isEqualTo(TimingMode.FULL);
    assertThat(deep.eventListener()).isSameInstanceAs(baseListener);
    assertThat(deep.unhandledExceptionHandler()).isSameInstanceAs(baseHandler);
    assertThat(deep.backingExecutor()).hasValue(baseExecutor);
    assertThat(deep.contextPropagationOperator()).hasValue(baseContext);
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
    Executor backing = distinctExecutor();

    Environment rejectingEnv =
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

    UnsupportedOperationException thrown =
        assertThrows(
            UnsupportedOperationException.class,
            () ->
                Strands.concurrent(
                    rejectingEnv,
                    () -> {
                      taskRan.set(true);
                      return 1;
                    }));
    assertThat(thrown).hasMessageThat().contains("backing executor");
    assertThat(taskRan.get()).isFalse();
    assertThat(listenerCalls.get()).isEqualTo(0);
    assertThat(timingCalls.get()).isEqualTo(0);
    assertThat(contextCalls.get()).isEqualTo(0);
    assertThat(uehCalls.get()).isEqualTo(0);

    // Resetting backingExecutor via defaultBackingExecutor() restores execution cleanly.
    Environment resetEnv =
        Environment.configureOverlay().defaultBackingExecutor().overlay(rejectingEnv);
    assertThat(Strands.concurrent(resetEnv, () -> 42).get(5, SECONDS)).isEqualTo(42);

    // Null or throwing active accessors fail synchronously.
    Environment nullBacking =
        new Environment() {
          @Override
          @SuppressWarnings("nullness") // Deliberately returns null to verify null rejection.
          public Optional<Executor> backingExecutor() {
            return null;
          }
        };
    NullPointerException backingNpe =
        assertThrows(NullPointerException.class, () -> Strands.concurrent(nullBacking, () -> 1));
    assertThat(backingNpe).hasMessageThat().contains("backingExecutor");

    IllegalStateException backingFailure = new IllegalStateException("backing boom");
    Environment throwingBacking =
        new Environment() {
          @Override
          public Optional<Executor> backingExecutor() {
            throw backingFailure;
          }
        };
    IllegalStateException thrownBacking =
        assertThrows(
            IllegalStateException.class, () -> Strands.concurrent(throwingBacking, () -> 1));
    assertThat(thrownBacking).isSameInstanceAs(backingFailure);

    Environment nullContext =
        new Environment() {
          @Override
          @SuppressWarnings("nullness") // Deliberately returns null to verify null rejection.
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            return null;
          }
        };
    NullPointerException contextNpe =
        assertThrows(NullPointerException.class, () -> Strands.concurrent(nullContext, () -> 1));
    assertThat(contextNpe).hasMessageThat().contains("contextPropagationOperator");

    IllegalStateException contextFailure = new IllegalStateException("context boom");
    Environment throwingContext =
        new Environment() {
          @Override
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            throw contextFailure;
          }
        };
    IllegalStateException thrownContext =
        assertThrows(
            IllegalStateException.class, () -> Strands.concurrent(throwingContext, () -> 1));
    assertThat(thrownContext).isSameInstanceAs(contextFailure);
  }

  @Test
  public void executionContext_emptyOrFallbackListenerSkipsTimingMode() {
    VirtualThreadFactory factory = VirtualThreadFactory.task();

    AtomicInteger emptyTimingCalls = new AtomicInteger();
    Environment emptyListenerEnv =
        new Environment() {
          @Override
          public TimingMode timingMode() {
            emptyTimingCalls.incrementAndGet();
            return TimingMode.FULL;
          }
        };
    ExecutionContext emptyCtx = ExecutionContext.create(factory, emptyListenerEnv);
    assertThat(emptyCtx.eventListener()).isSameInstanceAs(EventListener.EMPTY);
    assertThat(emptyCtx.timingMode()).isEqualTo(TimingMode.OFF);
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
    ExecutionContext nullCtx = ExecutionContext.create(factory, nullListenerEnv);
    assertThat(nullCtx.eventListener()).isSameInstanceAs(EventListener.EMPTY);
    assertThat(nullCtx.timingMode()).isEqualTo(TimingMode.OFF);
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
    ExecutionContext throwingCtx = ExecutionContext.create(factory, throwingListenerEnv);
    assertThat(throwingCtx.eventListener()).isSameInstanceAs(EventListener.EMPTY);
    assertThat(throwingCtx.timingMode()).isEqualTo(TimingMode.OFF);
    assertThat(throwingTimingCalls.get()).isEqualTo(0);
  }

  @Test
  public void executionContext_passiveAccessorsFallBackOnNullAndThrows() {
    VirtualThreadFactory factory = VirtualThreadFactory.task();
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
    ExecutionContext nullCtx = ExecutionContext.create(factory, nullPassiveEnv);
    assertThat(nullCtx.eventListener()).isSameInstanceAs(customListener);
    assertThat(nullCtx.timingMode()).isEqualTo(TimingMode.OFF);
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
      ExecutionContext isolatedCtx = ExecutionContext.create(factory, throwingTimingAndUeh);
      assertThat(isolatedCtx.eventListener()).isSameInstanceAs(customListener);
      assertThat(isolatedCtx.timingMode()).isEqualTo(TimingMode.OFF);
      assertThat(isolatedCtx.unhandledExceptionHandler())
          .isSameInstanceAs(UnhandledExceptionHandler.DEFAULT);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  @Test
  public void executionContext_passiveAccessorsPreserveInterruptStatus() {
    VirtualThreadFactory factory = VirtualThreadFactory.task();
    EventListener customListener = new EventListener() {};
    AtomicBoolean listenerClearedInterrupt = new AtomicBoolean();
    AtomicBoolean timingClearedInterrupt = new AtomicBoolean();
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
        };
    Thread.currentThread().interrupt();
    try {
      ExecutionContext preservedCtx = ExecutionContext.create(factory, interruptClearingEnv);
      assertThat(preservedCtx.eventListener()).isSameInstanceAs(customListener);
      assertThat(preservedCtx.timingMode()).isEqualTo(TimingMode.OFF);
      assertThat(listenerClearedInterrupt.get()).isTrue();
      assertThat(timingClearedInterrupt.get()).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  @Test
  public void executionContext_snapshotsPerTreeEvaluatesSamplingAndPreservesOperatorOnRebind() {
    EventListener customListener = new EventListener() {};
    UnhandledExceptionHandler customHandler = (source, cause) -> {};
    ContextPropagationOperator customOperator = runnable -> runnable;
    AtomicInteger listenerCalls = new AtomicInteger();
    AtomicInteger timingCalls = new AtomicInteger();
    AtomicInteger uehCalls = new AtomicInteger();
    AtomicInteger contextCalls = new AtomicInteger();

    Environment sampledEnv =
        new Environment() {
          @Override
          public EventListener eventListener() {
            listenerCalls.incrementAndGet();
            return customListener;
          }

          @Override
          public TimingMode timingMode() {
            timingCalls.incrementAndGet();
            return TimingMode.SAMPLE;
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

    VirtualThreadFactory sampledFactory = findFactoryWithEffectiveTiming(TimingMode.FULL);
    VirtualThreadFactory unsampledFactory = findFactoryWithEffectiveTiming(TimingMode.OFF);

    ExecutionContext sampledCtx = ExecutionContext.create(sampledFactory, sampledEnv);
    assertThat(sampledCtx.environment()).isSameInstanceAs(sampledEnv);
    assertThat(sampledCtx.taskThreadFactory()).isSameInstanceAs(sampledFactory);
    assertThat(sampledCtx.eventListener()).isSameInstanceAs(customListener);
    assertThat(sampledCtx.timingMode()).isEqualTo(TimingMode.FULL);
    assertThat(sampledCtx.contextPropagationOperator()).isSameInstanceAs(customOperator);
    assertThat(sampledCtx.unhandledExceptionHandler()).isSameInstanceAs(customHandler);
    assertThat(listenerCalls.get()).isEqualTo(1);
    assertThat(timingCalls.get()).isEqualTo(1);
    assertThat(uehCalls.get()).isEqualTo(1);
    assertThat(contextCalls.get()).isEqualTo(1);

    // Rebinding for a separate nested Execution Tree re-snapshots hooks and independently
    // evaluates TimingMode.SAMPLE for the new VirtualThreadFactory ([ENV-OBS-1]).
    ExecutionContext unsampledRebound = sampledCtx.withTaskThreadFactory(unsampledFactory);
    assertThat(unsampledRebound.environment()).isSameInstanceAs(sampledEnv);
    assertThat(unsampledRebound.taskThreadFactory()).isSameInstanceAs(unsampledFactory);
    assertThat(unsampledRebound.eventListener()).isSameInstanceAs(customListener);
    assertThat(unsampledRebound.timingMode()).isEqualTo(TimingMode.OFF);
    assertThat(unsampledRebound.contextPropagationOperator()).isSameInstanceAs(customOperator);
    assertThat(unsampledRebound.unhandledExceptionHandler()).isSameInstanceAs(customHandler);
    assertThat(listenerCalls.get()).isEqualTo(2);
    assertThat(timingCalls.get()).isEqualTo(2);
    assertThat(uehCalls.get()).isEqualTo(2);
    assertThat(contextCalls.get()).isEqualTo(2);

    // Rebinding from an unsampled outer tree to a sampled factory resolves back to FULL.
    ExecutionContext resampledRebound = unsampledRebound.withTaskThreadFactory(sampledFactory);
    assertThat(resampledRebound.timingMode()).isEqualTo(TimingMode.FULL);
    assertThat(resampledRebound.contextPropagationOperator()).isSameInstanceAs(customOperator);
  }

  @Test
  public void executionContext_createAndWithTaskThreadFactoryRejectNullArguments() {
    VirtualThreadFactory factory = VirtualThreadFactory.task();
    Environment env = new Environment() {};
    ExecutionContext ctx = ExecutionContext.create(factory, env);

    NullPointerException nullFactory =
        assertThrows(NullPointerException.class, () -> ExecutionContext.create(null, env));
    assertThat(nullFactory).hasMessageThat().isEqualTo("taskThreadFactory");
    NullPointerException nullEnv =
        assertThrows(NullPointerException.class, () -> ExecutionContext.create(factory, null));
    assertThat(nullEnv).hasMessageThat().isEqualTo("environment");
    NullPointerException nullRebindFactory =
        assertThrows(NullPointerException.class, () -> ctx.withTaskThreadFactory(null));
    assertThat(nullRebindFactory).hasMessageThat().isEqualTo("taskThreadFactory");
  }

  private static Executor distinctExecutor() {
    return new Executor() {
      @Override
      public void execute(Runnable command) {
        command.run();
      }
    };
  }

  private static VirtualThreadFactory findFactoryWithEffectiveTiming(TimingMode targetMode) {
    for (int i = 0; i < 10_000; i++) {
      VirtualThreadFactory candidate = VirtualThreadFactory.task();
      if (TimingMode.SAMPLE.effectiveFor(candidate) == targetMode) {
        return candidate;
      }
    }
    throw new AssertionError("Failed to find VirtualThreadFactory resolving to " + targetMode);
  }

  // Reference identity is intentional: Thread#getUncaughtExceptionHandler() returns the thread's
  // ThreadGroup when no explicit handler is set, and passing null restores that default.
  @SuppressWarnings("ReferenceEquality")
  private static void restoreUncaughtExceptionHandler(
      Thread thread, Thread.UncaughtExceptionHandler previous) {
    thread.setUncaughtExceptionHandler(previous == thread.getThreadGroup() ? null : previous);
  }
}
