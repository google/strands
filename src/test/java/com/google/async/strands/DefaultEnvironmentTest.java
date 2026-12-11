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
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import com.google.async.strands.EnvironmentProvider.Priority;
import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.ThreadSafe;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URL;
import java.net.URLConnection;
import java.net.URLStreamHandler;
import java.time.Duration;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.Spliterator;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class DefaultEnvironmentTest {

  private static final String PROVIDER_SERVICE_RESOURCE =
      "META-INF/services/com.google.async.strands.EnvironmentProvider";
  private static final String ENVIRONMENT_SERVICE_RESOURCE =
      "META-INF/services/com.google.async.strands.Environment";

  @ThreadSafe
  private static class StubProvider implements EnvironmentProvider {
    @SuppressWarnings("ThreadSafe") // Test-only stateless or constant lambdas.
    private final Supplier<Priority> prioritySupplier;
    @SuppressWarnings("ThreadSafe") // Test-only stateless or constant lambdas.
    private final Supplier<Environment> envSupplier;
    final Environment environment = new Environment() {};
    final AtomicInteger priorityCalls = new AtomicInteger();
    final AtomicInteger getCalls = new AtomicInteger();

    StubProvider(Priority priority) {
      this.prioritySupplier = () -> priority;
      this.envSupplier = () -> environment;
    }

    StubProvider(Supplier<Priority> prioritySupplier, Supplier<Environment> envSupplier) {
      this.prioritySupplier = prioritySupplier;
      this.envSupplier = envSupplier;
    }

    @Override
    public Priority priority() {
      priorityCalls.incrementAndGet();
      return prioritySupplier.get();
    }

    @Override
    public Environment get() {
      getCalls.incrementAndGet();
      return envSupplier.get();
    }
  }

  @ThreadSafe
  private static final class AlphaProvider extends StubProvider {
    AlphaProvider(Priority priority) {
      super(priority);
    }
  }

  @ThreadSafe
  private static final class ZetaProvider extends StubProvider {
    ZetaProvider(Priority priority) {
      super(priority);
    }
  }

  private static Environment resolveUnoverridden(List<EnvironmentProvider> discovered) {
    return DefaultEnvironment.resolveUnoverridden(discovered, /* discoveryFailure= */ null);
  }

  private static void assertIsFallback(Environment environment) {
    assertThat(environment.eventListener()).isSameInstanceAs(EventListener.EMPTY);
    assertThat(environment.timingMode()).isEqualTo(TimingMode.OFF);
    assertThat(environment.contextPropagationOperator()).isEmpty();
    assertThat(environment.backingExecutor()).isEmpty();
    assertThat(environment.unhandledExceptionHandler())
        .isSameInstanceAs(Environment.UnhandledExceptionHandler.DEFAULT);
  }

  private static URL inMemoryServiceUrl(String id, String content) throws IOException {
    byte[] bytes = content.getBytes(UTF_8);
    return URL.of(
        URI.create("strands-mem://services/" + id),
        new URLStreamHandler() {
          @Override
          protected URLConnection openConnection(URL u) {
            return new URLConnection(u) {
              @Override
              public void connect() {}

              @Override
              public InputStream getInputStream() {
                return new ByteArrayInputStream(bytes);
              }
            };
          }
        });
  }

  private static URL unreadableServiceUrl(String id, String message) throws IOException {
    return URL.of(
        URI.create("strands-broken://services/" + id),
        new URLStreamHandler() {
          @Override
          protected URLConnection openConnection(URL u) throws IOException {
            throw new IOException(message);
          }
        });
  }

  private static ClassLoader serviceClassLoader(String resourceName, URL... serviceUrls) {
    ImmutableList<URL> urls = ImmutableList.copyOf(serviceUrls);
    return new ClassLoader(DefaultEnvironmentTest.class.getClassLoader()) {
      @Override
      public Enumeration<URL> getResources(String name) throws IOException {
        if (name.equals(resourceName)) {
          return Collections.enumeration(urls);
        }
        return super.getResources(name);
      }
    };
  }

  private static ServiceLoader.Provider<EnvironmentProvider> providerEntry(
      Class<? extends EnvironmentProvider> type, Supplier<EnvironmentProvider> factory) {
    return new ServiceLoader.Provider<>() {
      @Override
      public Class<? extends EnvironmentProvider> type() {
        return type;
      }

      @Override
      public EnvironmentProvider get() {
        return factory.get();
      }
    };
  }

  // Precedence & winning-tier collision detection ([ENV-DEFAULT-2] #3).

  @Test
  public void resolveUnoverridden_precedenceAndOrderIndependence() {
    assertIsFallback(resolveUnoverridden(ImmutableList.of()));

    AlphaProvider platform = new AlphaProvider(Priority.PLATFORM);
    assertThat(resolveUnoverridden(ImmutableList.of(platform)))
        .isSameInstanceAs(platform.environment);
    assertThat(platform.priorityCalls.get()).isEqualTo(1);

    ZetaProvider framework = new ZetaProvider(Priority.FRAMEWORK);
    AlphaProvider application = new AlphaProvider(Priority.APPLICATION);
    assertThat(resolveUnoverridden(ImmutableList.of(platform, framework, application)))
        .isSameInstanceAs(application.environment);
    assertThat(platform.getCalls.get()).isEqualTo(1);
    assertThat(framework.getCalls.get()).isEqualTo(0);
    assertThat(application.getCalls.get()).isEqualTo(1);

    AlphaProvider freshPlatform = new AlphaProvider(Priority.PLATFORM);
    ZetaProvider freshFramework = new ZetaProvider(Priority.FRAMEWORK);
    assertThat(resolveUnoverridden(ImmutableList.of(freshPlatform, freshFramework)))
        .isSameInstanceAs(freshFramework.environment);
    assertThat(resolveUnoverridden(ImmutableList.of(freshFramework, freshPlatform)))
        .isSameInstanceAs(freshFramework.environment);
    assertThat(freshPlatform.getCalls.get()).isEqualTo(0);
  }

  @Test
  public void resolveUnoverridden_winningTierCollisionSortsByNameAndLowerTierCollisionIgnored() {
    ZetaProvider zeta = new ZetaProvider(Priority.FRAMEWORK);
    AlphaProvider alpha = new AlphaProvider(Priority.FRAMEWORK);
    ImmutableList<EnvironmentProvider> colliding = ImmutableList.of(zeta, alpha);

    IllegalStateException expected =
        assertThrows(IllegalStateException.class, () -> resolveUnoverridden(colliding));

    assertThat(expected).hasMessageThat().contains("Priority.FRAMEWORK");
    assertThat(expected)
        .hasMessageThat()
        .contains("[" + AlphaProvider.class.getName() + ", " + ZetaProvider.class.getName() + "]");
    assertThat(expected)
        .hasMessageThat()
        .contains("com.google.async.strands.defaultEnvironmentProvider");
    assertThat(alpha.getCalls.get()).isEqualTo(0);
    assertThat(zeta.getCalls.get()).isEqualTo(0);

    // Lower-tier collisions are ignored when a higher tier has a unique winner.
    AlphaProvider app = new AlphaProvider(Priority.APPLICATION);
    ImmutableList<EnvironmentProvider> withWinner =
        ImmutableList.of(
            new AlphaProvider(Priority.PLATFORM), new ZetaProvider(Priority.PLATFORM), app);
    assertThat(resolveUnoverridden(withWinner)).isSameInstanceAs(app.environment);
    assertThat(app.getCalls.get()).isEqualTo(1);
  }

  @Test
  public void resolveUnoverridden_discoveryFailureWrapsCauseAndSortsLoadedProvidersByName() {
    ZetaProvider zeta = new ZetaProvider(Priority.PLATFORM);
    AlphaProvider alpha = new AlphaProvider(Priority.PLATFORM);
    ServiceConfigurationError failure = new ServiceConfigurationError("malformed declaration");
    ImmutableList<EnvironmentProvider> loaded = ImmutableList.of(zeta, alpha);

    IllegalStateException withLoaded =
        assertThrows(
            IllegalStateException.class,
            () -> DefaultEnvironment.resolveUnoverridden(loaded, failure));
    assertThat(withLoaded).hasCauseThat().isSameInstanceAs(failure);
    assertThat(withLoaded)
        .hasMessageThat()
        .contains(
            "2 loaded successfully ["
                + AlphaProvider.class.getName()
                + ", "
                + ZetaProvider.class.getName()
                + "]");
    assertThat(alpha.getCalls.get()).isEqualTo(0);
    assertThat(zeta.getCalls.get()).isEqualTo(0);

    ImmutableList<EnvironmentProvider> empty = ImmutableList.of();
    IllegalStateException noneLoaded =
        assertThrows(
            IllegalStateException.class,
            () -> DefaultEnvironment.resolveUnoverridden(empty, failure));
    assertThat(noneLoaded).hasCauseThat().isSameInstanceAs(failure);
    assertThat(noneLoaded).hasMessageThat().contains("0 loaded successfully []");
  }

  @Test
  public void resolveUnoverridden_invalidProvidersAndInterruptRestoration() {
    StubProvider nullPriority = new StubProvider(() -> null, () -> new Environment() {});
    ImmutableList<EnvironmentProvider> nullPriorityList = ImmutableList.of(nullPriority);
    IllegalStateException nullPriorityEx =
        assertThrows(IllegalStateException.class, () -> resolveUnoverridden(nullPriorityList));
    assertThat(nullPriorityEx).hasMessageThat().contains("returned null from priority()");

    // All discovered providers are validated even when a valid APPLICATION provider is present.
    AlphaProvider validApp = new AlphaProvider(Priority.APPLICATION);
    ImmutableList<EnvironmentProvider> mixedInvalid = ImmutableList.of(validApp, nullPriority);
    IllegalStateException mixedInvalidEx =
        assertThrows(IllegalStateException.class, () -> resolveUnoverridden(mixedInvalid));
    assertThat(mixedInvalidEx).hasMessageThat().contains("returned null from priority()");
    assertThat(validApp.getCalls.get()).isEqualTo(0);

    RuntimeException priorityBoom = new RuntimeException("priority boom");
    StubProvider throwingPriority =
        new StubProvider(
            () -> {
              throw priorityBoom;
            },
            () -> new Environment() {});
    ImmutableList<EnvironmentProvider> throwingPriorityList = ImmutableList.of(throwingPriority);
    IllegalStateException throwingPriorityEx =
        assertThrows(IllegalStateException.class, () -> resolveUnoverridden(throwingPriorityList));
    assertThat(throwingPriorityEx).hasCauseThat().isSameInstanceAs(priorityBoom);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    AssertionError priorityError = new AssertionError("priority error");
    StubProvider throwingPriorityError =
        new StubProvider(
            () -> {
              throw priorityError;
            },
            () -> new Environment() {});
    ImmutableList<EnvironmentProvider> throwingPriorityErrorList =
        ImmutableList.of(throwingPriorityError);
    IllegalStateException priorityErrorEx =
        assertThrows(
            IllegalStateException.class, () -> resolveUnoverridden(throwingPriorityErrorList));
    assertThat(priorityErrorEx).hasCauseThat().isSameInstanceAs(priorityError);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    StubProvider nullEnv = new StubProvider(() -> Priority.APPLICATION, () -> null);
    ImmutableList<EnvironmentProvider> nullEnvList = ImmutableList.of(nullEnv);
    IllegalStateException nullEnvEx =
        assertThrows(IllegalStateException.class, () -> resolveUnoverridden(nullEnvList));
    assertThat(nullEnvEx).hasMessageThat().contains("returned null from get()");

    AssertionError getError = new AssertionError("provider error");
    StubProvider throwingError =
        new StubProvider(
            () -> Priority.APPLICATION,
            () -> {
              throw getError;
            });
    ImmutableList<EnvironmentProvider> throwingErrorList = ImmutableList.of(throwingError);
    IllegalStateException thrownError =
        assertThrows(IllegalStateException.class, () -> resolveUnoverridden(throwingErrorList));
    assertThat(thrownError).hasCauseThat().isSameInstanceAs(getError);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    // InterruptedException thrown from priority() or get() restores the resolving thread interrupt.
    InterruptedException priorityInterrupt = new InterruptedException("priority interrupted");
    StubProvider interruptedPriority =
        new StubProvider(
            () -> {
              throw Exceptions.sneakyThrow(priorityInterrupt);
            },
            () -> new Environment() {});
    ImmutableList<EnvironmentProvider> interruptedPriorityList =
        ImmutableList.of(interruptedPriority);
    try {
      IllegalStateException thrown =
          assertThrows(
              IllegalStateException.class, () -> resolveUnoverridden(interruptedPriorityList));
      assertThat(thrown).hasCauseThat().isSameInstanceAs(priorityInterrupt);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    InterruptedException getInterrupt = new InterruptedException("get interrupted");
    StubProvider interruptedGet =
        new StubProvider(
            () -> Priority.APPLICATION,
            () -> {
              throw Exceptions.sneakyThrow(getInterrupt);
            });
    ImmutableList<EnvironmentProvider> interruptedGetList = ImmutableList.of(interruptedGet);
    try {
      IllegalStateException thrown =
          assertThrows(IllegalStateException.class, () -> resolveUnoverridden(interruptedGetList));
      assertThat(thrown).hasCauseThat().isSameInstanceAs(getInterrupt);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  // Selected-path dispatch ([ENV-DEFAULT-2] #1-#3).

  @Test
  public void resolveFromJvm_dispatchesNoneNamedAndUnoverriddenModes() {
    AtomicInteger calls = new AtomicInteger();
    Environment noneResolved =
        DefaultEnvironment.resolveFromJvm(
            "none",
            name -> {
              calls.incrementAndGet();
              throw new AssertionError("Should not run named lookup");
            },
            () -> {
              calls.incrementAndGet();
              throw new AssertionError("Should not check misdeclared Environments");
            },
            () -> {
              calls.incrementAndGet();
              throw new AssertionError("Should not run ServiceLoader discovery");
            });
    assertIsFallback(noneResolved);
    assertThat(calls.get()).isEqualTo(0);

    Environment custom = new Environment() {};
    AtomicReference<String> requestedName = new AtomicReference<>();
    Environment namedResolved =
        DefaultEnvironment.resolveFromJvm(
            PublicNoArgCtorProvider.class.getName(),
            name -> {
              requestedName.set(name);
              return custom;
            },
            () -> {
              throw new AssertionError("Should not check misdeclared Environments");
            },
            () -> {
              throw new AssertionError("Should not run full ServiceLoader discovery");
            });
    assertThat(namedResolved).isSameInstanceAs(custom);
    assertThat(requestedName.get()).isEqualTo(PublicNoArgCtorProvider.class.getName());

    AlphaProvider platform = new AlphaProvider(Priority.PLATFORM);
    for (String preferred : new String[] {null, "", "   \t\n "}) {
      AtomicInteger misdeclaredChecks = new AtomicInteger();
      AtomicInteger discoveries = new AtomicInteger();
      Environment unoverridden =
          DefaultEnvironment.resolveFromJvm(
              preferred,
              name -> {
                throw new AssertionError("Should not run named lookup for blank preferred");
              },
              misdeclaredChecks::incrementAndGet,
              () -> {
                discoveries.incrementAndGet();
                return new DefaultEnvironment.Discovery(ImmutableList.of(platform), null);
              });
      assertThat(unoverridden).isSameInstanceAs(platform.environment);
      assertThat(misdeclaredChecks.get()).isEqualTo(1);
      assertThat(discoveries.get()).isEqualTo(1);
    }

    // Misdeclared check runs before discovery and short-circuits it on failure.
    IllegalStateException misdeclaredBoom = new IllegalStateException("misdeclared");
    assertThat(
            assertThrows(
                IllegalStateException.class,
                () ->
                    DefaultEnvironment.resolveFromJvm(
                        null,
                        name -> {
                          throw new AssertionError("Should not run named lookup");
                        },
                        () -> {
                          throw misdeclaredBoom;
                        },
                        () -> {
                          throw new AssertionError("Discovery must not run after misdeclared fail");
                        })))
        .isSameInstanceAs(misdeclaredBoom);

    // Discovery failure is forwarded to resolveUnoverridden.
    ServiceConfigurationError discoveryFailure = new ServiceConfigurationError("broken provider");
    IllegalStateException forwardedFailure =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveFromJvm(
                    null,
                    name -> {
                      throw new AssertionError("Should not run named lookup");
                    },
                    () -> {},
                    () -> new DefaultEnvironment.Discovery(ImmutableList.of(), discoveryFailure)));
    assertThat(forwardedFailure).hasCauseThat().isSameInstanceAs(discoveryFailure);
  }

  // Resolver concurrency, re-entrancy, failure retention & interrupt isolation ([ENV-DEFAULT-2]).

  @Test
  public void resolver_reentrantResolution_rejectedFreshlyWrappedAndRetainedEvenIfSwallowed() {
    AtomicReference<DefaultEnvironment.Resolver> resolverRef = new AtomicReference<>();
    AtomicReference<IllegalStateException> innerException = new AtomicReference<>();
    DefaultEnvironment.Resolver swallowed =
        new DefaultEnvironment.Resolver(() -> {
          DefaultEnvironment.Resolver self = resolverRef.get();
          innerException.set(assertThrows(IllegalStateException.class, self::get));
          // Even if the provider catches and tries to return an Environment, failure persists.
          return new Environment() {};
        });
    resolverRef.set(swallowed);

    IllegalStateException first = assertThrows(IllegalStateException.class, swallowed::get);
    IllegalStateException second = assertThrows(IllegalStateException.class, swallowed::get);

    assertThat(innerException.get()).isNotNull();
    assertThat(innerException.get()).isNotSameInstanceAs(first);
    assertThat(innerException.get()).hasCauseThat().isSameInstanceAs(first.getCause());
    assertThat(first).isNotSameInstanceAs(second);
    assertThat(first).hasCauseThat().isSameInstanceAs(second.getCause());
    assertThat(first).hasCauseThat().hasMessageThat().contains("Re-entrant");

    AtomicReference<DefaultEnvironment.Resolver> unswallowedRef = new AtomicReference<>();
    DefaultEnvironment.Resolver unswallowed =
        new DefaultEnvironment.Resolver(() -> unswallowedRef.get().get());
    unswallowedRef.set(unswallowed);

    IllegalStateException unswallowedFirst =
        assertThrows(IllegalStateException.class, unswallowed::get);
    IllegalStateException unswallowedSecond =
        assertThrows(IllegalStateException.class, unswallowed::get);
    assertThat(unswallowedFirst).isNotSameInstanceAs(unswallowedSecond);
    assertThat(unswallowedFirst).hasCauseThat().isSameInstanceAs(unswallowedSecond.getCause());
    assertThat(unswallowedFirst).hasCauseThat().hasMessageThat().contains("Re-entrant");
    assertThat(unswallowedFirst).hasCauseThat().hasCauseThat().isNull();
  }

  @Test
  public void resolver_retainedFailure_nullErrorAndInterruptIsolation() {
    AtomicInteger nullCalls = new AtomicInteger();
    DefaultEnvironment.Resolver nullResolver =
        new DefaultEnvironment.Resolver(() -> {
          nullCalls.incrementAndGet();
          return null;
        });
    IllegalStateException nullFirst = assertThrows(IllegalStateException.class, nullResolver::get);
    IllegalStateException nullSecond = assertThrows(IllegalStateException.class, nullResolver::get);
    assertThat(nullCalls.get()).isEqualTo(1);
    assertThat(nullFirst).isNotSameInstanceAs(nullSecond);
    assertThat(nullFirst).hasCauseThat().hasMessageThat().contains("returned null");
    assertThat(nullSecond).hasCauseThat().isSameInstanceAs(nullFirst.getCause());

    LinkageError linkageError = new LinkageError("missing class");
    AtomicInteger errorCalls = new AtomicInteger();
    DefaultEnvironment.Resolver errorResolver =
        new DefaultEnvironment.Resolver(() -> {
          errorCalls.incrementAndGet();
          throw linkageError;
        });
    IllegalStateException errFirst = assertThrows(IllegalStateException.class, errorResolver::get);
    IllegalStateException errSecond = assertThrows(IllegalStateException.class, errorResolver::get);
    assertThat(errorCalls.get()).isEqualTo(1);
    assertThat(errFirst).isNotSameInstanceAs(errSecond);
    assertThat(errFirst).hasCauseThat().isSameInstanceAs(linkageError);
    assertThat(errSecond).hasCauseThat().isSameInstanceAs(linkageError);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    // InterruptedException restores interrupt strictly on the resolving thread, never on replay.
    InterruptedException interrupted = new InterruptedException("interrupted init");
    AtomicInteger interruptCalls = new AtomicInteger();
    DefaultEnvironment.Resolver interruptResolver =
        new DefaultEnvironment.Resolver(() -> {
          interruptCalls.incrementAndGet();
          throw Exceptions.sneakyThrow(interrupted);
        });
    try {
      IllegalStateException first =
          assertThrows(IllegalStateException.class, interruptResolver::get);
      assertThat(first).hasCauseThat().isSameInstanceAs(interrupted);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
    IllegalStateException replay =
        assertThrows(IllegalStateException.class, interruptResolver::get);
    assertThat(interruptCalls.get()).isEqualTo(1);
    assertThat(replay).hasCauseThat().isSameInstanceAs(interrupted);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
  }

  @Test
  public void resolver_concurrentContention_resolvesOnceForSuccessAndFailure() throws Exception {
    Environment expectedEnv = new Environment() {};
    AtomicInteger successCalls = new AtomicInteger();
    Object[] successOutcomes =
        runConcurrentResolution(
            4,
            () -> {
              successCalls.incrementAndGet();
              return expectedEnv;
            });
    assertThat(successCalls.get()).isEqualTo(1);
    for (Object outcome : successOutcomes) {
      assertThat(outcome).isSameInstanceAs(expectedEnv);
    }

    RuntimeException failureCause = new RuntimeException("concurrent failure");
    AtomicInteger failureCalls = new AtomicInteger();
    Object[] failureOutcomes =
        runConcurrentResolution(
            4,
            () -> {
              failureCalls.incrementAndGet();
              throw failureCause;
            });
    assertThat(failureCalls.get()).isEqualTo(1);
    for (int i = 0; i < failureOutcomes.length; i++) {
      assertThat(failureOutcomes[i]).isInstanceOf(IllegalStateException.class);
      IllegalStateException ex = (IllegalStateException) failureOutcomes[i];
      assertThat(ex).hasCauseThat().isSameInstanceAs(failureCause);
      for (int j = i + 1; j < failureOutcomes.length; j++) {
        assertThat(ex).isNotSameInstanceAs(failureOutcomes[j]);
      }
    }
  }

  private static Object[] runConcurrentResolution(int threadCount, Supplier<Environment> action)
      throws InterruptedException {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    DefaultEnvironment.Resolver resolver =
        new DefaultEnvironment.Resolver(() -> {
          entered.countDown();
          try {
            if (!release.await(5, SECONDS)) {
              throw new AssertionError("Timed out waiting for concurrent test release");
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
          }
          return action.get();
        });

    CountDownLatch allStarted = new CountDownLatch(threadCount);
    AtomicReference<Throwable> unexpectedFailure = new AtomicReference<>();
    Object[] outcomes = new Object[threadCount];
    Thread[] threads = new Thread[threadCount];
    boolean allJoined = true;
    try {
      for (int i = 0; i < threadCount; i++) {
        int idx = i;
        threads[i] =
            Thread.ofPlatform()
                .daemon(true)
                .start(() -> {
                  allStarted.countDown();
                  try {
                    outcomes[idx] = resolver.get();
                  } catch (IllegalStateException expected) {
                    outcomes[idx] = expected;
                  } catch (Throwable t) {
                    unexpectedFailure.compareAndSet(null, t);
                  }
                });
      }
      assertThat(entered.await(5, SECONDS)).isTrue();
      assertThat(allStarted.await(5, SECONDS)).isTrue();
      // 1 resolving thread sits in TIMED_WAITING on release.await; the other threadCount - 1
      // threads park in WAITING on lock.lock().
      awaitWaitingThreads(threads, threadCount - 1);
    } finally {
      release.countDown();
      for (Thread t : threads) {
        if (t != null && !t.join(Duration.ofSeconds(5))) {
          allJoined = false;
          t.interrupt();
        }
      }
    }
    assertThat(allJoined).isTrue();
    assertThat(unexpectedFailure.get()).isNull();
    return outcomes;
  }

  private static void awaitWaitingThreads(Thread[] threads, int expectedWaiting) {
    long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
    int waiting = 0;
    while (System.nanoTime() - deadline < 0) {
      waiting = 0;
      for (Thread t : threads) {
        if (t.getState() == Thread.State.WAITING) {
          waiting++;
        }
      }
      if (waiting >= expectedWaiting) {
        break;
      }
      Thread.onSpinWait();
    }
    assertThat(waiting).isAtLeast(expectedWaiting);
  }

  // Real ServiceLoader provider fixtures.

  @ThreadSafe
  public static final class PublicNoArgCtorProvider implements EnvironmentProvider {
    static final Environment ENV = new Environment() {};

    public PublicNoArgCtorProvider() {}

    @Override
    public Priority priority() {
      return Priority.PLATFORM;
    }

    @Override
    public Environment get() {
      return ENV;
    }
  }

  @ThreadSafe
  public static final class SecondPublicPlatformProvider implements EnvironmentProvider {
    static final Environment ENV = new Environment() {};

    public SecondPublicPlatformProvider() {}

    @Override
    public Priority priority() {
      return Priority.PLATFORM;
    }

    @Override
    public Environment get() {
      return ENV;
    }
  }

  @ThreadSafe
  public static final class PrivateCtorProvider implements EnvironmentProvider {
    private PrivateCtorProvider() {}

    @Override
    public Priority priority() {
      return Priority.PLATFORM;
    }

    @Override
    public Environment get() {
      return new Environment() {};
    }
  }

  @ThreadSafe
  public static final class ThrowingCtorProvider implements EnvironmentProvider {
    static final RuntimeException BOOM = new RuntimeException("ctor boom");

    public ThrowingCtorProvider() {
      throw BOOM;
    }

    @Override
    public Priority priority() {
      return Priority.PLATFORM;
    }

    @Override
    public Environment get() {
      return new Environment() {};
    }
  }

  @ThreadSafe
  public static final class ThrowingInterruptedCtorProvider implements EnvironmentProvider {
    static final InterruptedException INTERRUPTED = new InterruptedException("ctor interrupted");

    public ThrowingInterruptedCtorProvider() throws InterruptedException {
      throw INTERRUPTED;
    }

    @Override
    public Priority priority() {
      return Priority.PLATFORM;
    }

    @Override
    public Environment get() {
      return new Environment() {};
    }
  }

  @ThreadSafe
  public static final class NullPriorityPublicProvider implements EnvironmentProvider {
    public NullPriorityPublicProvider() {}

    @Override
    public Priority priority() {
      return null;
    }

    @Override
    public Environment get() {
      return new Environment() {};
    }
  }

  @ThreadSafe
  public static final class NullGetPublicProvider implements EnvironmentProvider {
    public NullGetPublicProvider() {}

    @Override
    public Priority priority() {
      return Priority.APPLICATION;
    }

    @Override
    public Environment get() {
      return null;
    }
  }

  private static final AtomicBoolean nonProviderClinitRan = new AtomicBoolean();
  private static final AtomicBoolean packagePrivateClinitRan = new AtomicBoolean();

  public static final class NonProviderWithClinit {
    static {
      nonProviderClinitRan.set(true);
    }

    public NonProviderWithClinit() {}
  }

  @ThreadSafe
  static final class PackagePrivateProviderWithClinit implements EnvironmentProvider {
    static {
      packagePrivateClinitRan.set(true);
    }

    public PackagePrivateProviderWithClinit() {}

    @Override
    public Priority priority() {
      return Priority.PLATFORM;
    }

    @Override
    public Environment get() {
      return new Environment() {};
    }
  }

  @ThreadSafe
  public static final class MisdeclaredEnvironment extends Environment {
    public MisdeclaredEnvironment() {}
  }

  // discoverAll() real ServiceLoader coverage.

  @Test
  public void discoverAll_loadsProvidersCapturesErrorsAndRestoresInterrupts() throws Exception {
    URL validUrl =
        inMemoryServiceUrl(
            "discover-valid",
            PublicNoArgCtorProvider.class.getName()
                + "\n"
                + SecondPublicPlatformProvider.class.getName()
                + "\n");
    DefaultEnvironment.Discovery valid =
        DefaultEnvironment.discoverAll(serviceClassLoader(PROVIDER_SERVICE_RESOURCE, validUrl));
    assertThat(valid.failure()).isNull();
    assertThat(valid.providers()).hasSize(2);
    assertThat(valid.providers().get(0)).isInstanceOf(PublicNoArgCtorProvider.class);
    assertThat(valid.providers().get(1)).isInstanceOf(SecondPublicPlatformProvider.class);

    // Partial load followed by a missing provider captures both loaded providers and the failure.
    URL brokenUrl =
        inMemoryServiceUrl(
            "discover-broken",
            PublicNoArgCtorProvider.class.getName() + "\ncom.example.NoSuchProviderClass\n");
    DefaultEnvironment.Discovery partial =
        DefaultEnvironment.discoverAll(serviceClassLoader(PROVIDER_SERVICE_RESOURCE, brokenUrl));
    assertThat(partial.providers()).hasSize(1);
    assertThat(partial.providers().get(0)).isInstanceOf(PublicNoArgCtorProvider.class);
    assertThat(partial.failure()).isNotNull();
    assertThat(partial.failure()).hasMessageThat().contains("com.example.NoSuchProviderClass");
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    // Constructor throwing InterruptedException restores interrupt status on the resolving thread.
    URL interruptedUrl =
        inMemoryServiceUrl("discover-interrupted", ThrowingInterruptedCtorProvider.class.getName());
    try {
      DefaultEnvironment.Discovery interrupted =
          DefaultEnvironment.discoverAll(
              serviceClassLoader(PROVIDER_SERVICE_RESOURCE, interruptedUrl));
      assertThat(interrupted.failure()).isNotNull();
      assertThat(interrupted.failure())
          .hasCauseThat()
          .isSameInstanceAs(ThrowingInterruptedCtorProvider.INTERRUPTED);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Null ClassLoader delegates cleanly to ServiceLoader's system ClassLoader fallback.
    DefaultEnvironment.Discovery fromNullLoader = DefaultEnvironment.discoverAll(null);
    assertThat(fromNullLoader.failure()).isNull();
  }

  // Named provider resolution via real ServiceLoader.

  @Test
  public void resolveNamedProvider_enforcesServiceLoaderRulesWithoutPrematureClinit()
      throws Exception {
    URL serviceUrl =
        inMemoryServiceUrl(
            "rules",
            PublicNoArgCtorProvider.class.getName()
                + "\n"
                + PrivateCtorProvider.class.getName()
                + "\n"
                + PackagePrivateProviderWithClinit.class.getName()
                + "\n"
                + NonProviderWithClinit.class.getName()
                + "\n"
                + "com.example.NoSuchProviderClass\n"
                + ThrowingCtorProvider.class.getName()
                + "\n"
                + ThrowingInterruptedCtorProvider.class.getName()
                + "\n");
    ClassLoader loader = serviceClassLoader(PROVIDER_SERVICE_RESOURCE, serviceUrl);

    assertThat(
            DefaultEnvironment.resolveNamedProvider(
                PublicNoArgCtorProvider.class.getName(), loader))
        .isSameInstanceAs(PublicNoArgCtorProvider.ENV);

    // Null ClassLoader falls back to system ClassLoader without NPE.
    IllegalStateException fromNullLoader =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveNamedProvider(
                    "com.example.NotOnSystemClasspath", (ClassLoader) null));
    assertThat(fromNullLoader).hasMessageThat().contains("not among");

    // Scan-time ServiceLoader failures (private ctor, non-public class, non-subtype, missing class)
    // attach their ServiceConfigurationErrors as suppressed on the not-found IllegalStateException
    // without triggering premature <clinit>.
    IllegalStateException privateCtor =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveNamedProvider(
                    PrivateCtorProvider.class.getName(), loader));
    assertThat(privateCtor).hasMessageThat().contains("not among");
    assertThat(hasSuppressedContaining(privateCtor, PrivateCtorProvider.class.getName())).isTrue();

    IllegalStateException nonPublic =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveNamedProvider(
                    PackagePrivateProviderWithClinit.class.getName(), loader));
    assertThat(nonPublic).hasCauseThat().isInstanceOf(ServiceConfigurationError.class);
    assertThat(nonPublic).hasCauseThat().hasCauseThat().isInstanceOf(IllegalAccessException.class);
    assertThat(packagePrivateClinitRan.get()).isFalse();

    IllegalStateException nonSubtype =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveNamedProvider(
                    NonProviderWithClinit.class.getName(), loader));
    assertThat(nonSubtype).hasMessageThat().contains("not among");
    assertThat(hasSuppressedContaining(nonSubtype, "not a subtype")).isTrue();
    assertThat(nonProviderClinitRan.get()).isFalse();

    IllegalStateException missingClass =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveNamedProvider("com.example.NoSuchProviderClass", loader));
    assertThat(missingClass).hasMessageThat().contains("not among");
    assertThat(hasSuppressedContaining(missingClass, "com.example.NoSuchProviderClass")).isTrue();

    IllegalStateException throwingCtor =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveNamedProvider(
                    ThrowingCtorProvider.class.getName(), loader));
    assertThat(throwingCtor).hasCauseThat().isInstanceOf(ServiceConfigurationError.class);
    assertThat(throwingCtor)
        .hasCauseThat()
        .hasCauseThat()
        .isSameInstanceAs(ThrowingCtorProvider.BOOM);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    try {
      IllegalStateException interruptedCtor =
          assertThrows(
              IllegalStateException.class,
              () ->
                  DefaultEnvironment.resolveNamedProvider(
                      ThrowingInterruptedCtorProvider.class.getName(), loader));
      assertThat(interruptedCtor).hasCauseThat().isInstanceOf(ServiceConfigurationError.class);
      assertThat(interruptedCtor)
          .hasCauseThat()
          .hasCauseThat()
          .isSameInstanceAs(ThrowingInterruptedCtorProvider.INTERRUPTED);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  @Test
  public void resolveNamedProvider_selectedPathIsolationAndIoErrorHandling() throws Exception {
    URL serviceUrl =
        inMemoryServiceUrl(
            "selected",
            "# Comment line\n"
                + "com.example.NonExistentBrokenProvider # inline comment\n"
                + "   \n"
                + PublicNoArgCtorProvider.class.getName()
                + "\n"
                + SecondPublicPlatformProvider.class.getName()
                + " # selected provider\n"
                + String.class.getName()
                + "\n"
                + NullPriorityPublicProvider.class.getName()
                + "\n"
                + NullGetPublicProvider.class.getName()
                + "\n");
    ClassLoader customLoader = serviceClassLoader(PROVIDER_SERVICE_RESOURCE, serviceUrl);

    // Succeeds despite malformed unrelated entry, inline comment, and colliding same-tier provider.
    assertThat(
            DefaultEnvironment.resolveNamedProvider(
                SecondPublicPlatformProvider.class.getName(), customLoader))
        .isSameInstanceAs(SecondPublicPlatformProvider.ENV);

    // Unreadable sibling URLs do not abort resolving a provider declared in another readable URL;
    // when unresolved, all unreadable-URL ServiceConfigurationErrors surface with suppression.
    URL unreadable1 = unreadableServiceUrl("bad-1", "unreadable jar 1");
    URL unreadable2 = unreadableServiceUrl("bad-2", "unreadable jar 2");
    ClassLoader partialIoLoader =
        serviceClassLoader(PROVIDER_SERVICE_RESOURCE, unreadable1, unreadable2, serviceUrl);
    assertThat(
            DefaultEnvironment.resolveNamedProvider(
                SecondPublicPlatformProvider.class.getName(), partialIoLoader))
        .isSameInstanceAs(SecondPublicPlatformProvider.ENV);
    IllegalStateException unresolvedIo =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveNamedProvider(
                    "com.example.UnregisteredProvider", partialIoLoader));
    assertThat(unresolvedIo).hasCauseThat().isInstanceOf(ServiceConfigurationError.class);
    assertThat(unresolvedIo).hasCauseThat().hasCauseThat().isInstanceOf(IOException.class);
    assertThat(unresolvedIo.getCause().getSuppressed()).hasLength(1);

    // ClassLoader.getResources() throwing IOException terminates immediately without looping.
    IOException enumBoom = new IOException("getResources failed");
    ClassLoader failingEnumLoader =
        new ClassLoader(DefaultEnvironmentTest.class.getClassLoader()) {
          @Override
          public Enumeration<URL> getResources(String name) throws IOException {
            if (name.equals(PROVIDER_SERVICE_RESOURCE)) {
              throw enumBoom;
            }
            return super.getResources(name);
          }
        };
    IllegalStateException enumFailure =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveNamedProvider(
                    PublicNoArgCtorProvider.class.getName(), failingEnumLoader));
    assertThat(enumFailure).hasCauseThat().isInstanceOf(ServiceConfigurationError.class);
    assertThat(enumFailure).hasCauseThat().hasCauseThat().isSameInstanceAs(enumBoom);

    // Class in a named JPMS module (java.base) listed in META-INF/services is skipped by
    // ServiceLoader and excluded from the reported available providers list.
    IllegalStateException namedModuleEntry =
        assertThrows(
            IllegalStateException.class,
            () -> DefaultEnvironment.resolveNamedProvider(String.class.getName(), customLoader));
    assertThat(namedModuleEntry).hasMessageThat().contains("not among");
    assertThat(namedModuleEntry).hasMessageThat().doesNotContain(String.class.getName() + ",");
    assertThat(namedModuleEntry).hasMessageThat().doesNotContain(String.class.getName() + "]");

    // Unmatched name lists discovered providers and has null cause.
    IllegalStateException missing =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveNamedProvider(
                    "com.example.UnregisteredProvider", customLoader));
    assertThat(missing).hasMessageThat().contains("com.example.UnregisteredProvider");
    assertThat(missing).hasMessageThat().contains(PublicNoArgCtorProvider.class.getName());
    assertThat(missing).hasMessageThat().contains("not among");
    assertThat(missing).hasCauseThat().isNull();

    // Selected provider with invalid priority() or null get() fails cleanly.
    IllegalStateException badPriority =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveNamedProvider(
                    NullPriorityPublicProvider.class.getName(), customLoader));
    assertThat(badPriority).hasMessageThat().contains("returned null from priority()");

    IllegalStateException nullGet =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveNamedProvider(
                    NullGetPublicProvider.class.getName(), customLoader));
    assertThat(nullGet).hasMessageThat().contains("returned null from get()");
  }

  // Named provider spliterator/JPMS isolation, ambiguity & scan-error suppression.

  @Test
  public void resolveNamedProvider_spliteratorIsolationAmbiguityAndScanFailurePrecedence() {
    ServiceLoader.Provider<EnvironmentProvider> validEntry =
        providerEntry(SecondPublicPlatformProvider.class, SecondPublicPlatformProvider::new);
    ServiceLoader.Provider<EnvironmentProvider> otherEntry =
        providerEntry(PublicNoArgCtorProvider.class, PublicNoArgCtorProvider::new);
    LinkageError unrelatedLinkage = new NoClassDefFoundError("com/example/MissingOptionalDep");

    // Unrelated ServiceConfigurationError (including null-message IO error and non-IO error
    // reusing the resource-enumeration text) and LinkageError before/after match do not abort.
    ServiceConfigurationError nullMessageIo =
        new ServiceConfigurationError(null, new IOException("null-message io"));
    ServiceConfigurationError nonIoEnumMessage =
        new ServiceConfigurationError("Error locating configuration files");
    Environment resolved =
        DefaultEnvironment.resolveNamedProvider(
            SecondPublicPlatformProvider.class.getName(),
            () ->
                new ScriptedProviderSpliterator(
                    ImmutableList.of(
                        new ServiceConfigurationError("Provider com.example.BrokenBefore failed"),
                        nullMessageIo,
                        nonIoEnumMessage,
                        unrelatedLinkage,
                        validEntry,
                        new ServiceConfigurationError("Provider com.example.BrokenAfter failed"),
                        new NoClassDefFoundError("com/example/MissingAfter"))));
    assertThat(resolved).isSameInstanceAs(SecondPublicPlatformProvider.ENV);

    // Null-message IOException ServiceConfigurationError surfaces cleanly as a read error when
    // unresolved (must not throw NPE in isResourceEnumerationError).
    IllegalStateException unresolvedNullMsgIo =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveNamedProvider(
                    "com.example.UnregisteredProvider",
                    () -> new ScriptedProviderSpliterator(ImmutableList.of(nullMessageIo))));
    assertThat(unresolvedNullMsgIo).hasCauseThat().isSameInstanceAs(nullMessageIo);

    // Unmatched scan errors (both ServiceConfigurationError and LinkageError) surface as suppressed
    // on the not-found IllegalStateException, and declaredNames includes valid discovered entries.
    ServiceConfigurationError scanServiceError =
        new ServiceConfigurationError("Provider com.example.BrokenProvider not found");
    IllegalStateException notFoundWithScanErrors =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveNamedProvider(
                    "com.example.UnregisteredProvider",
                    () ->
                        new ScriptedProviderSpliterator(
                            ImmutableList.of(otherEntry, unrelatedLinkage, scanServiceError))));
    assertThat(notFoundWithScanErrors).hasMessageThat().contains("not among");
    assertThat(notFoundWithScanErrors)
        .hasMessageThat()
        .contains(PublicNoArgCtorProvider.class.getName());
    assertThat(notFoundWithScanErrors.getSuppressed())
        .asList()
        .containsExactly(unrelatedLinkage, scanServiceError)
        .inOrder();

    // Duplicate valid matches fail closed as ambiguous.
    IllegalStateException ambiguous =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveNamedProvider(
                    SecondPublicPlatformProvider.class.getName(),
                    () ->
                        new ScriptedProviderSpliterator(ImmutableList.of(validEntry, validEntry))));
    assertThat(ambiguous).hasMessageThat().contains("matches 2");

    // Resource enumeration failure after a valid JPMS match fails because uniqueness is unverified.
    ServiceConfigurationError enumFailureAfterMatch =
        new ServiceConfigurationError(
            "com.google.async.strands.EnvironmentProvider: Error locating configuration files",
            new IOException("broken classpath"));
    IllegalStateException incompleteScan =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveNamedProvider(
                    SecondPublicPlatformProvider.class.getName(),
                    () ->
                        new ScriptedProviderSpliterator(
                            ImmutableList.of(validEntry, enumFailureAfterMatch))));
    assertThat(incompleteScan).hasCauseThat().isSameInstanceAs(enumFailureAfterMatch);

    // ServiceLoader.load() failure surfaces cleanly.
    ServiceConfigurationError loaderError =
        new ServiceConfigurationError("module does not declare `uses`");
    IllegalStateException wrappedLoaderError =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveNamedProvider(
                    "com.example.TargetProvider",
                    () -> {
                      throw loaderError;
                    }));
    assertThat(wrappedLoaderError).hasCauseThat().isSameInstanceAs(loaderError);

    // Entry validation, instantiation error, and InterruptedException restoration on entry.get().
    ServiceLoader.Provider<EnvironmentProvider> nullPriorityEntry =
        providerEntry(NullPriorityPublicProvider.class, NullPriorityPublicProvider::new);
    IllegalStateException invalidPriority =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveNamedProvider(
                    NullPriorityPublicProvider.class.getName(),
                    () -> new ScriptedProviderSpliterator(ImmutableList.of(nullPriorityEntry))));
    assertThat(invalidPriority).hasMessageThat().contains("returned null from priority()");

    ServiceConfigurationError getFailure = new ServiceConfigurationError("provider() threw");
    ServiceLoader.Provider<EnvironmentProvider> throwingGetEntry =
        providerEntry(
            PublicNoArgCtorProvider.class,
            () -> {
              throw getFailure;
            });
    IllegalStateException wrappedGetFailure =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveNamedProvider(
                    PublicNoArgCtorProvider.class.getName(),
                    () -> new ScriptedProviderSpliterator(ImmutableList.of(throwingGetEntry))));
    assertThat(wrappedGetFailure).hasCauseThat().isSameInstanceAs(getFailure);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    AssertionError getError = new AssertionError("provider() error");
    ServiceLoader.Provider<EnvironmentProvider> errorGetEntry =
        providerEntry(
            PublicNoArgCtorProvider.class,
            () -> {
              throw getError;
            });
    IllegalStateException wrappedGetError =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveNamedProvider(
                    PublicNoArgCtorProvider.class.getName(),
                    () -> new ScriptedProviderSpliterator(ImmutableList.of(errorGetEntry))));
    assertThat(wrappedGetError).hasCauseThat().isSameInstanceAs(getError);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    ServiceConfigurationError interruptedGetFailure =
        new ServiceConfigurationError(
            "provider() interrupted", new InterruptedException("factory interrupted"));
    ServiceLoader.Provider<EnvironmentProvider> interruptedGetEntry =
        providerEntry(
            PublicNoArgCtorProvider.class,
            () -> {
              throw interruptedGetFailure;
            });
    try {
      IllegalStateException wrappedInterrupted =
          assertThrows(
              IllegalStateException.class,
              () ->
                  DefaultEnvironment.resolveNamedProvider(
                      PublicNoArgCtorProvider.class.getName(),
                      () ->
                          new ScriptedProviderSpliterator(ImmutableList.of(interruptedGetEntry))));
      assertThat(wrappedInterrupted).hasCauseThat().isSameInstanceAs(interruptedGetFailure);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  private static boolean hasSuppressedContaining(Throwable thrown, String substring) {
    for (Throwable suppressed : thrown.getSuppressed()) {
      if (suppressed instanceof ServiceConfigurationError
          && suppressed.getMessage() != null
          && suppressed.getMessage().contains(substring)) {
        return true;
      }
    }
    return false;
  }

  private static final class ScriptedProviderSpliterator
      implements Spliterator<ServiceLoader.Provider<EnvironmentProvider>> {
    private final List<Object> steps;
    private int index;

    ScriptedProviderSpliterator(List<Object> steps) {
      this.steps = steps;
    }

    @Override
    // Test fixture list contains only Throwable or ServiceLoader.Provider<EnvironmentProvider>.
    @SuppressWarnings("unchecked")
    public boolean tryAdvance(
        Consumer<? super ServiceLoader.Provider<EnvironmentProvider>> action) {
      if (index >= steps.size()) {
        return false;
      }
      Object step = steps.get(index++);
      if (step instanceof Throwable error) {
        throw Exceptions.sneakyThrow(error);
      }
      action.accept((ServiceLoader.Provider<EnvironmentProvider>) step);
      return true;
    }

    @Override
    public Spliterator<ServiceLoader.Provider<EnvironmentProvider>> trySplit() {
      return null;
    }

    @Override
    public long estimateSize() {
      return (long) steps.size() - index;
    }

    @Override
    public int characteristics() {
      return ORDERED;
    }
  }

  @Test
  public void checkForMisdeclaredEnvironments_rejectsEnvironmentServiceDeclarations()
      throws Exception {
    URL misdeclaredUrl =
        inMemoryServiceUrl("misdeclared", MisdeclaredEnvironment.class.getName() + "\n");
    ClassLoader misdeclaredLoader =
        serviceClassLoader(ENVIRONMENT_SERVICE_RESOURCE, misdeclaredUrl);

    IllegalStateException expected =
        assertThrows(
            IllegalStateException.class,
            () -> DefaultEnvironment.checkForMisdeclaredEnvironments(misdeclaredLoader));
    assertThat(expected).hasMessageThat().contains(MisdeclaredEnvironment.class.getName());
    assertThat(expected).hasMessageThat().contains("EnvironmentProvider");

    URL brokenUrl =
        inMemoryServiceUrl("misdeclared-broken", "com.example.NonExistentMisdeclaredEnvironment\n");
    ClassLoader brokenLoader = serviceClassLoader(ENVIRONMENT_SERVICE_RESOURCE, brokenUrl);
    IllegalStateException broken =
        assertThrows(
            IllegalStateException.class,
            () -> DefaultEnvironment.checkForMisdeclaredEnvironments(brokenLoader));
    assertThat(broken).hasCauseThat().isInstanceOf(ServiceConfigurationError.class);
    assertThat(broken).hasMessageThat().contains("EnvironmentProvider");

    // Null ClassLoader delegates cleanly to system ClassLoader without NPE.
    DefaultEnvironment.checkForMisdeclaredEnvironments(/* classLoader= */ null);
  }

  // Memoization & public accessor.

  @Test
  public void defaultEnvironment_isStableAcrossCalls() {
    assertThat(Environment.defaultEnvironment()).isSameInstanceAs(Environment.defaultEnvironment());
    assertThat(Environment.defaultEnvironment()).isSameInstanceAs(DefaultEnvironment.get());
  }
}
