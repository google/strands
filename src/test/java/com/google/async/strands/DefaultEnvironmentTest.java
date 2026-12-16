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
import com.google.common.util.concurrent.Uninterruptibles;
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
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class DefaultEnvironmentTest {

  private static final String PROVIDER_SERVICE_RESOURCE =
      "META-INF/services/com.google.async.strands.EnvironmentProvider";
  private static final String ENVIRONMENT_SERVICE_RESOURCE =
      "META-INF/services/com.google.async.strands.Environment";

  @After
  public void assertNoLeakedInterrupt() {
    boolean leaked = Thread.interrupted();
    assertThat(leaked).isFalse();
  }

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

    AlphaProvider competingPlatform = new AlphaProvider(Priority.PLATFORM);
    ZetaProvider framework = new ZetaProvider(Priority.FRAMEWORK);
    AlphaProvider application = new AlphaProvider(Priority.APPLICATION);
    assertThat(resolveUnoverridden(ImmutableList.of(competingPlatform, framework, application)))
        .isSameInstanceAs(application.environment);
    assertThat(competingPlatform.getCalls.get()).isEqualTo(0);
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

    // A cause chain that loops back on itself still terminates, because the walk that looks for a
    // wrapped InterruptedException is depth-bounded.
    ServiceConfigurationError loopA = new ServiceConfigurationError("loop-a");
    ServiceConfigurationError loopB = new ServiceConfigurationError("loop-b", loopA);
    loopA.initCause(loopB);
    StubProvider loopingPriority =
        new StubProvider(
            () -> {
              throw loopA;
            },
            () -> new Environment() {});
    ImmutableList<EnvironmentProvider> loopingPriorityList = ImmutableList.of(loopingPriority);
    IllegalStateException loopingEx =
        assertThrows(IllegalStateException.class, () -> resolveUnoverridden(loopingPriorityList));
    assertThat(loopingEx).hasCauseThat().isSameInstanceAs(loopA);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
  }

  // Selected-path dispatch ([ENV-DEFAULT-2] #1-#3).

  @Test
  public void resolveFromJvm_dispatchesNoneNamedAndUnoverriddenModes() throws Exception {
    URL brokenProviderUrl =
        inMemoryServiceUrl("jvm-broken-provider", "com.example.NoSuchProviderClass\n");
    URL misdeclaredEnvUrl =
        inMemoryServiceUrl("jvm-misdeclared-env", MisdeclaredEnvironment.class.getName() + "\n");
    URL validProviderUrl =
        inMemoryServiceUrl(
            "jvm-valid-provider",
            PublicNoArgCtorProvider.class.getName()
                + "\n"
                + SecondPublicPlatformProvider.class.getName()
                + "\n");
    ClassLoader brokenAllLoader =
        new ClassLoader(DefaultEnvironmentTest.class.getClassLoader()) {
          @Override
          public Enumeration<URL> getResources(String name) throws IOException {
            if (name.equals(PROVIDER_SERVICE_RESOURCE)) {
              return Collections.enumeration(ImmutableList.of(brokenProviderUrl));
            }
            if (name.equals(ENVIRONMENT_SERVICE_RESOURCE)) {
              return Collections.enumeration(ImmutableList.of(misdeclaredEnvUrl));
            }
            return super.getResources(name);
          }
        };

    // "none" bypasses both misdeclared Environment checks and broken provider declarations.
    assertIsFallback(DefaultEnvironment.resolveFromJvm("none", brokenAllLoader));

    // Named override bypasses misdeclared Environment checks and colliding sibling providers.
    ClassLoader namedWithMisdeclaredLoader =
        new ClassLoader(DefaultEnvironmentTest.class.getClassLoader()) {
          @Override
          public Enumeration<URL> getResources(String name) throws IOException {
            if (name.equals(PROVIDER_SERVICE_RESOURCE)) {
              return Collections.enumeration(ImmutableList.of(validProviderUrl));
            }
            if (name.equals(ENVIRONMENT_SERVICE_RESOURCE)) {
              return Collections.enumeration(ImmutableList.of(misdeclaredEnvUrl));
            }
            return super.getResources(name);
          }
        };
    assertThat(
            DefaultEnvironment.resolveFromJvm(
                SecondPublicPlatformProvider.class.getName(), namedWithMisdeclaredLoader))
        .isSameInstanceAs(SecondPublicPlatformProvider.ENV);

    // Null or blank property runs unoverridden resolution (misdeclared check + full discovery).
    URL singleProviderUrl =
        inMemoryServiceUrl("jvm-single-provider", PublicNoArgCtorProvider.class.getName() + "\n");
    ClassLoader singleProviderLoader =
        serviceClassLoader(PROVIDER_SERVICE_RESOURCE, singleProviderUrl);
    for (String preferred : new String[] {null, "", "   \t\n "}) {
      assertThat(DefaultEnvironment.resolveFromJvm(preferred, singleProviderLoader))
          .isSameInstanceAs(PublicNoArgCtorProvider.ENV);
    }

    // Misdeclared Environment check runs before provider discovery and short-circuits it.
    IllegalStateException misdeclaredFail =
        assertThrows(
            IllegalStateException.class,
            () -> DefaultEnvironment.resolveFromJvm(null, brokenAllLoader));
    assertThat(misdeclaredFail).hasMessageThat().contains(MisdeclaredEnvironment.class.getName());
    assertThat(misdeclaredFail).hasMessageThat().contains("EnvironmentProvider");

    // Discovery failure surfaces through resolveUnoverridden.
    ClassLoader brokenProviderOnlyLoader =
        serviceClassLoader(PROVIDER_SERVICE_RESOURCE, brokenProviderUrl);
    IllegalStateException forwardedFailure =
        assertThrows(
            IllegalStateException.class,
            () -> DefaultEnvironment.resolveFromJvm(null, brokenProviderOnlyLoader));
    assertThat(forwardedFailure).hasMessageThat().contains("Failed to load");
    assertThat(forwardedFailure).hasCauseThat().isInstanceOf(ServiceConfigurationError.class);
    assertThat(forwardedFailure)
        .hasCauseThat()
        .hasMessageThat()
        .contains("com.example.NoSuchProviderClass");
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

    // Double re-entrancy inside supplier.get() returns the same retained re-entrant failure without
    // prematurely publishing the failure while the outer supplier frame still holds lock.
    CountDownLatch outerReady = new CountDownLatch(1);
    CountDownLatch outerRelease = new CountDownLatch(1);
    AtomicReference<DefaultEnvironment.Resolver> doubleRef = new AtomicReference<>();
    AtomicReference<IllegalStateException> inner1 = new AtomicReference<>();
    AtomicReference<IllegalStateException> inner2 = new AtomicReference<>();
    AtomicReference<Throwable> unexpectedWaiterError = new AtomicReference<>();
    DefaultEnvironment.Resolver doubleReentrant =
        new DefaultEnvironment.Resolver(() -> {
          DefaultEnvironment.Resolver self = doubleRef.get();
          try {
            inner1.set(assertThrows(IllegalStateException.class, self::get));
            inner2.set(assertThrows(IllegalStateException.class, self::get));
          } catch (AssertionError e) {
            // The resolver would wrap this; record it so the test fails on it directly.
            unexpectedWaiterError.compareAndSet(null, e);
            throw e;
          } finally {
            outerReady.countDown();
          }
          try {
            if (!outerRelease.await(30, SECONDS)) {
              throw new AssertionError("Timed out waiting to release double-reentrant outer call");
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
          }
          return new Environment() {};
        });
    doubleRef.set(doubleReentrant);

    AtomicReference<IllegalStateException> waiterFailure = new AtomicReference<>();
    AtomicReference<IllegalStateException> outerFailure = new AtomicReference<>();
    Thread outerThread =
        Thread.ofPlatform()
            .daemon(true)
            .start(() -> {
              try {
                var _ = doubleReentrant.get();
              } catch (IllegalStateException expected) {
                outerFailure.set(expected);
              } catch (Throwable t) {
                unexpectedWaiterError.compareAndSet(null, t);
              }
            });
    Thread waiterThread = null;
    boolean outerReadyOk = false;
    int waiterParkedCount = 0;
    boolean outerJoined = false;
    boolean waiterJoined = true;
    try {
      outerReadyOk = outerReady.await(5, SECONDS);
      if (outerReadyOk && unexpectedWaiterError.get() == null) {
        waiterThread =
            Thread.ofPlatform()
                .daemon(true)
                .start(() -> {
                  try {
                    var _ = doubleReentrant.get();
                  } catch (IllegalStateException expected) {
                    waiterFailure.set(expected);
                  } catch (Throwable t) {
                    unexpectedWaiterError.compareAndSet(null, t);
                  }
                });
        waiterParkedCount = awaitWaitingThreads(new Thread[] {waiterThread}, 1);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    } finally {
      outerRelease.countDown();
      outerJoined = joinWithFallbackInterrupt(outerThread);
      if (waiterThread != null) {
        waiterJoined = joinWithFallbackInterrupt(waiterThread);
      }
    }
    if (unexpectedWaiterError.get() != null) {
      throw new AssertionError("Double re-entrant resolution failed", unexpectedWaiterError.get());
    }
    assertThat(outerReadyOk).isTrue();
    assertThat(waiterParkedCount).isEqualTo(1);
    assertThat(outerJoined).isTrue();
    assertThat(waiterJoined).isTrue();
    assertThat(inner1.get()).isNotNull();
    assertThat(inner2.get()).isNotNull();
    assertThat(inner1.get()).isNotSameInstanceAs(inner2.get());
    assertThat(outerFailure.get()).isNotNull();
    assertThat(waiterFailure.get()).isNotNull();
    assertThat(inner1.get()).hasCauseThat().isSameInstanceAs(inner2.get().getCause());
    assertThat(outerFailure.get()).hasCauseThat().isSameInstanceAs(inner1.get().getCause());
    assertThat(waiterFailure.get()).hasCauseThat().isSameInstanceAs(inner1.get().getCause());
    assertThat(waiterFailure.get()).isNotSameInstanceAs(outerFailure.get());

    // Swallowed re-entrancy followed by InterruptedException still restores the thread's interrupt
    // flag while retaining the original re-entrant failure as the cached cause.
    AtomicReference<DefaultEnvironment.Resolver> reentrantIeRef = new AtomicReference<>();
    InterruptedException afterReentrantIe = new InterruptedException("after reentrant");
    DefaultEnvironment.Resolver reentrantThenIe =
        new DefaultEnvironment.Resolver(() -> {
          var _ = assertThrows(IllegalStateException.class, reentrantIeRef.get()::get);
          throw Exceptions.sneakyThrow(afterReentrantIe);
        });
    reentrantIeRef.set(reentrantThenIe);
    try {
      IllegalStateException firstReentrantIe =
          assertThrows(IllegalStateException.class, reentrantThenIe::get);
      assertThat(firstReentrantIe).hasCauseThat().hasMessageThat().contains("Re-entrant");
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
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
    assertThat(nullFirst).hasCauseThat().isInstanceOf(NullPointerException.class);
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
    ConcurrentResolutionResult success =
        runConcurrentResolution(
            4,
            () -> {
              successCalls.incrementAndGet();
              return expectedEnv;
            });
    assertThat(successCalls.get()).isEqualTo(1);
    for (int i = 0; i < success.outcomes.length; i++) {
      assertThat(success.outcomes[i]).isSameInstanceAs(expectedEnv);
      assertThat(success.interrupted[i]).isFalse();
    }

    RuntimeException failureCause = new RuntimeException("concurrent failure");
    AtomicInteger failureCalls = new AtomicInteger();
    ConcurrentResolutionResult failure =
        runConcurrentResolution(
            4,
            () -> {
              failureCalls.incrementAndGet();
              throw failureCause;
            });
    assertThat(failureCalls.get()).isEqualTo(1);
    for (int i = 0; i < failure.outcomes.length; i++) {
      assertThat(failure.outcomes[i]).isInstanceOf(IllegalStateException.class);
      IllegalStateException ex = (IllegalStateException) failure.outcomes[i];
      assertThat(ex).hasCauseThat().isSameInstanceAs(failureCause);
      assertThat(failure.interrupted[i]).isFalse();
      for (int j = i + 1; j < failure.outcomes.length; j++) {
        assertThat(ex).isNotSameInstanceAs(failure.outcomes[j]);
      }
    }

    // Concurrent InterruptedException restores interrupt strictly on the single resolving thread
    // and never on contending waiter threads that observe the retained failure under lock.
    InterruptedException concurrentIe = new InterruptedException("concurrent interrupted");
    AtomicInteger ieCalls = new AtomicInteger();
    ConcurrentResolutionResult ieResult =
        runConcurrentResolution(
            4,
            () -> {
              ieCalls.incrementAndGet();
              throw Exceptions.sneakyThrow(concurrentIe);
            });
    assertThat(ieCalls.get()).isEqualTo(1);
    int interruptedWorkers = 0;
    for (int i = 0; i < ieResult.outcomes.length; i++) {
      assertThat(ieResult.outcomes[i]).isInstanceOf(IllegalStateException.class);
      IllegalStateException ex = (IllegalStateException) ieResult.outcomes[i];
      assertThat(ex).hasCauseThat().isSameInstanceAs(concurrentIe);
      if (ieResult.interrupted[i]) {
        interruptedWorkers++;
      }
      for (int j = i + 1; j < ieResult.outcomes.length; j++) {
        assertThat(ex).isNotSameInstanceAs(ieResult.outcomes[j]);
      }
    }
    assertThat(interruptedWorkers).isEqualTo(1);
  }

  private static final class ConcurrentResolutionResult {
    final Object[] outcomes;
    final boolean[] interrupted;

    ConcurrentResolutionResult(Object[] outcomes, boolean[] interrupted) {
      this.outcomes = outcomes;
      this.interrupted = interrupted;
    }
  }

  private static ConcurrentResolutionResult runConcurrentResolution(
      int threadCount, Supplier<Environment> action) throws InterruptedException {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    DefaultEnvironment.Resolver resolver =
        new DefaultEnvironment.Resolver(() -> {
          entered.countDown();
          try {
            if (!release.await(30, SECONDS)) {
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
    boolean[] interrupted = new boolean[threadCount];
    Thread[] threads = new Thread[threadCount];
    boolean enteredOk = false;
    boolean allStartedOk = false;
    int waiting = 0;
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
                  } finally {
                    interrupted[idx] = Thread.interrupted();
                  }
                });
      }
      enteredOk = entered.await(5, SECONDS);
      allStartedOk = allStarted.await(5, SECONDS);
      if (enteredOk && allStartedOk) {
        // 1 resolving thread sits in TIMED_WAITING on release.await; the other threadCount - 1
        // threads park in WAITING on lock.lock().
        waiting = awaitWaitingThreads(threads, threadCount - 1);
      }
    } finally {
      release.countDown();
      for (Thread t : threads) {
        if (t != null && !joinWithFallbackInterrupt(t)) {
          allJoined = false;
        }
      }
    }
    assertThat(unexpectedFailure.get()).isNull();
    assertThat(enteredOk).isTrue();
    assertThat(allStartedOk).isTrue();
    assertThat(waiting).isAtLeast(threadCount - 1);
    assertThat(allJoined).isTrue();
    return new ConcurrentResolutionResult(outcomes, interrupted);
  }

  private static boolean joinWithFallbackInterrupt(Thread thread) {
    if (joinUninterruptibly(thread, Duration.ofSeconds(5))) {
      return true;
    }
    thread.interrupt();
    return joinUninterruptibly(thread, Duration.ofSeconds(1));
  }

  private static boolean joinUninterruptibly(Thread thread, Duration timeout) {
    Uninterruptibles.joinUninterruptibly(thread, timeout);
    return !thread.isAlive();
  }

  private static int awaitWaitingThreads(Thread[] threads, int expectedWaiting) {
    long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
    int waiting = 0;
    while (System.nanoTime() - deadline < 0) {
      waiting = 0;
      boolean anyTerminated = false;
      for (Thread t : threads) {
        Thread.State state = t.getState();
        if (state == Thread.State.WAITING) {
          waiting++;
        } else if (state == Thread.State.TERMINATED) {
          anyTerminated = true;
        }
      }
      if (waiting >= expectedWaiting || anyTerminated) {
        break;
      }
      LockSupport.parkNanos(1_000_000L);
    }
    return waiting;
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
  public static final class ThrowingInterruptedInitErrorProvider implements EnvironmentProvider {
    static final InterruptedException INTERRUPTED = new InterruptedException("clinit interrupted");

    public ThrowingInterruptedInitErrorProvider() {
      throw new ExceptionInInitializerError(INTERRUPTED);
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
  public static final class MisdeclaredEnvironment extends Environment {
    public MisdeclaredEnvironment() {}
  }

  // Unoverridden discovery via real ServiceLoader.

  @Test
  public void resolveFromJvm_discoveryLoadsProvidersCapturesErrorsAndRestoresInterrupts()
      throws Exception {
    // Both declared providers load. They claim the same tier, so resolution reports the collision
    // naming each of them rather than a discovery failure.
    URL validUrl =
        inMemoryServiceUrl(
            "discover-valid",
            PublicNoArgCtorProvider.class.getName()
                + "\n"
                + SecondPublicPlatformProvider.class.getName()
                + "\n");
    ClassLoader validLoader = serviceClassLoader(PROVIDER_SERVICE_RESOURCE, validUrl);
    IllegalStateException bothLoaded =
        assertThrows(
            IllegalStateException.class,
            () -> DefaultEnvironment.resolveFromJvm(null, validLoader));
    assertThat(bothLoaded).hasMessageThat().contains("Multiple Strands EnvironmentProviders");
    assertThat(bothLoaded).hasMessageThat().contains(PublicNoArgCtorProvider.class.getName());
    assertThat(bothLoaded).hasMessageThat().contains(SecondPublicPlatformProvider.class.getName());
    assertThat(bothLoaded).hasCauseThat().isNull();

    // Partial load followed by a missing provider reports both the provider that loaded and the
    // failure.
    URL brokenUrl =
        inMemoryServiceUrl(
            "discover-broken",
            PublicNoArgCtorProvider.class.getName() + "\ncom.example.NoSuchProviderClass\n");
    ClassLoader brokenLoader = serviceClassLoader(PROVIDER_SERVICE_RESOURCE, brokenUrl);
    IllegalStateException partial =
        assertThrows(
            IllegalStateException.class,
            () -> DefaultEnvironment.resolveFromJvm(null, brokenLoader));
    assertThat(partial)
        .hasMessageThat()
        .contains("1 loaded successfully [" + PublicNoArgCtorProvider.class.getName() + "]");
    assertThat(partial).hasCauseThat().isInstanceOf(ServiceConfigurationError.class);
    assertThat(partial).hasCauseThat().hasMessageThat().contains("com.example.NoSuchProviderClass");
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    // Constructor throwing InterruptedException restores interrupt status on the resolving thread.
    URL interruptedUrl =
        inMemoryServiceUrl("discover-interrupted", ThrowingInterruptedCtorProvider.class.getName());
    ClassLoader interruptedLoader = serviceClassLoader(PROVIDER_SERVICE_RESOURCE, interruptedUrl);
    try {
      IllegalStateException interrupted =
          assertThrows(
              IllegalStateException.class,
              () -> DefaultEnvironment.resolveFromJvm(null, interruptedLoader));
      assertThat(interrupted).hasCauseThat().isInstanceOf(ServiceConfigurationError.class);
      assertThat(interrupted)
          .hasCauseThat()
          .hasCauseThat()
          .isSameInstanceAs(ThrowingInterruptedCtorProvider.INTERRUPTED);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Null ClassLoader delegates cleanly to ServiceLoader's system ClassLoader fallback for both
    // the misdeclared-Environment check and provider discovery.
    assertIsFallback(DefaultEnvironment.resolveFromJvm(null, null));

    // LinkageError during classpath scanning is reported as a discovery failure rather than
    // escaping uncaught.
    NoClassDefFoundError linkageBoom = new NoClassDefFoundError("com/example/MissingDep");
    URL linkageUrl = inMemoryServiceUrl("discover-linkage", "com.example.LinkageBrokenProvider\n");
    ClassLoader linkageLoader =
        new ClassLoader(DefaultEnvironmentTest.class.getClassLoader()) {
          @Override
          public Enumeration<URL> getResources(String name) throws IOException {
            if (name.equals(PROVIDER_SERVICE_RESOURCE)) {
              return Collections.enumeration(ImmutableList.of(linkageUrl));
            }
            return super.getResources(name);
          }

          @Override
          protected Class<?> findClass(String name) throws ClassNotFoundException {
            if (name.equals("com.example.LinkageBrokenProvider")) {
              throw linkageBoom;
            }
            return super.findClass(name);
          }
        };
    IllegalStateException linkageFailure =
        assertThrows(
            IllegalStateException.class,
            () -> DefaultEnvironment.resolveFromJvm(null, linkageLoader));
    assertThat(linkageFailure).hasMessageThat().contains("0 loaded successfully");
    assertThat(linkageFailure).hasCauseThat().isSameInstanceAs(linkageBoom);

    // ExceptionInInitializerError(InterruptedException) wrapped in ServiceConfigurationError
    // restores interrupt status cleanly and repeatably across in-JVM runs.
    URL initErrorIeUrl =
        inMemoryServiceUrl(
            "discover-init-error-ie", ThrowingInterruptedInitErrorProvider.class.getName());
    ClassLoader initErrorIeLoader = serviceClassLoader(PROVIDER_SERVICE_RESOURCE, initErrorIeUrl);
    try {
      IllegalStateException initErrorIe =
          assertThrows(
              IllegalStateException.class,
              () -> DefaultEnvironment.resolveFromJvm(null, initErrorIeLoader));
      assertThat(initErrorIe).hasCauseThat().isInstanceOf(ServiceConfigurationError.class);
      assertThat(initErrorIe)
          .hasCauseThat()
          .hasCauseThat()
          .isInstanceOf(ExceptionInInitializerError.class);
      assertThat(initErrorIe)
          .hasCauseThat()
          .hasCauseThat()
          .hasCauseThat()
          .isSameInstanceAs(ThrowingInterruptedInitErrorProvider.INTERRUPTED);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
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

    assertThat(DefaultEnvironment.resolveFromJvm(PublicNoArgCtorProvider.class.getName(), loader))
        .isSameInstanceAs(PublicNoArgCtorProvider.ENV);

    // Null ClassLoader falls back to system ClassLoader without NPE.
    IllegalStateException fromNullLoader =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveFromJvm(
                    "com.example.NotOnSystemClasspath", (ClassLoader) null));
    assertThat(fromNullLoader).hasMessageThat().contains("not among");

    // Scan-time ServiceLoader failures (private ctor, non-subtype, missing class) attach their
    // ServiceConfigurationErrors as suppressed on the not-found IllegalStateException without
    // triggering premature <clinit>.
    IllegalStateException privateCtor =
        assertThrows(
            IllegalStateException.class,
            () -> DefaultEnvironment.resolveFromJvm(PrivateCtorProvider.class.getName(), loader));
    assertThat(privateCtor).hasMessageThat().contains("not among");
    assertThat(hasSuppressedContaining(privateCtor, PrivateCtorProvider.class.getName())).isTrue();

    // On the classpath, LazyClassPathLookupIterator.hasNextService() checks Class.getConstructor()
    // (constructor visibility rather than declaring-class visibility), so a package-private class
    // with a public no-arg constructor matches type() and fails lazily in Provider.get().
    IllegalStateException nonPublic =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveFromJvm(
                    PackagePrivateProviderWithClinit.class.getName(), loader));
    assertThat(nonPublic).hasCauseThat().isInstanceOf(ServiceConfigurationError.class);
    assertThat(nonPublic).hasCauseThat().hasCauseThat().isInstanceOf(IllegalAccessException.class);
    assertThat(packagePrivateClinitRan.get()).isFalse();

    IllegalStateException nonSubtype =
        assertThrows(
            IllegalStateException.class,
            () -> DefaultEnvironment.resolveFromJvm(NonProviderWithClinit.class.getName(), loader));
    assertThat(nonSubtype).hasMessageThat().contains("not among");
    assertThat(hasSuppressedContaining(nonSubtype, "not a subtype")).isTrue();
    assertThat(nonProviderClinitRan.get()).isFalse();

    IllegalStateException missingClass =
        assertThrows(
            IllegalStateException.class,
            () -> DefaultEnvironment.resolveFromJvm("com.example.NoSuchProviderClass", loader));
    assertThat(missingClass).hasMessageThat().contains("not among");
    assertThat(hasSuppressedContaining(missingClass, "com.example.NoSuchProviderClass")).isTrue();

    IllegalStateException throwingCtor =
        assertThrows(
            IllegalStateException.class,
            () -> DefaultEnvironment.resolveFromJvm(ThrowingCtorProvider.class.getName(), loader));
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
                  DefaultEnvironment.resolveFromJvm(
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
            DefaultEnvironment.resolveFromJvm(
                SecondPublicPlatformProvider.class.getName(), customLoader))
        .isSameInstanceAs(SecondPublicPlatformProvider.ENV);

    // Unreadable sibling URLs do not abort resolving a provider declared in another readable URL;
    // when unresolved, all unreadable-URL ServiceConfigurationErrors surface with suppression.
    URL unreadable1 = unreadableServiceUrl("bad-1", "unreadable jar 1");
    URL unreadable2 = unreadableServiceUrl("bad-2", "unreadable jar 2");
    ClassLoader partialIoLoader =
        serviceClassLoader(PROVIDER_SERVICE_RESOURCE, unreadable1, unreadable2, serviceUrl);
    assertThat(
            DefaultEnvironment.resolveFromJvm(
                SecondPublicPlatformProvider.class.getName(), partialIoLoader))
        .isSameInstanceAs(SecondPublicPlatformProvider.ENV);
    IllegalStateException unresolvedIo =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveFromJvm(
                    "com.example.UnregisteredProvider", partialIoLoader));
    assertThat(unresolvedIo).hasCauseThat().isInstanceOf(ServiceConfigurationError.class);
    assertThat(unresolvedIo).hasCauseThat().hasCauseThat().isInstanceOf(IOException.class);
    assertThat(unresolvedIo)
        .hasCauseThat()
        .hasCauseThat()
        .hasMessageThat()
        .contains("unreadable jar 1");
    assertThat(unresolvedIo.getCause().getSuppressed()).hasLength(1);
    assertThat(unresolvedIo.getCause().getSuppressed()[0])
        .hasCauseThat()
        .hasMessageThat()
        .contains("unreadable jar 2");
    assertThat(unresolvedIo).hasMessageThat().contains("com.example.UnregisteredProvider");
    assertThat(unresolvedIo).hasMessageThat().contains(PublicNoArgCtorProvider.class.getName());
    assertThat(hasSuppressedContaining(unresolvedIo, "com.example.NonExistentBrokenProvider"))
        .isTrue();

    // Real ServiceLoader + EnumerationTrackingClassLoader isolates unrelated LinkageError from
    // findClass without falsely tripping enumerationFailed.
    URL linkageAheadOfValidUrl =
        inMemoryServiceUrl(
            "linkage-ahead",
            "com.example.LinkageBrokenAhead\n"
                + SecondPublicPlatformProvider.class.getName()
                + "\n");
    ClassLoader realLinkageLoader =
        new ClassLoader(DefaultEnvironmentTest.class.getClassLoader()) {
          @Override
          public Enumeration<URL> getResources(String name) throws IOException {
            if (name.equals(PROVIDER_SERVICE_RESOURCE)) {
              return Collections.enumeration(ImmutableList.of(linkageAheadOfValidUrl));
            }
            return super.getResources(name);
          }

          @Override
          protected Class<?> findClass(String name) throws ClassNotFoundException {
            if (name.equals("com.example.LinkageBrokenAhead")) {
              throw new NoClassDefFoundError("com/example/MissingOptionalDep");
            }
            return super.findClass(name);
          }
        };
    assertThat(
            DefaultEnvironment.resolveFromJvm(
                SecondPublicPlatformProvider.class.getName(), realLinkageLoader))
        .isSameInstanceAs(SecondPublicPlatformProvider.ENV);

    // ClassLoader.getResources() throwing IOException, ServiceConfigurationError, or LinkageError,
    // and Enumeration throwing on hasMoreElements()/nextElement(), all terminate after one attempt.
    IOException enumBoom = new IOException("getResources failed");
    AtomicInteger failingEnumCalls = new AtomicInteger();
    ClassLoader failingEnumLoader =
        new ClassLoader(DefaultEnvironmentTest.class.getClassLoader()) {
          @Override
          public Enumeration<URL> getResources(String name) throws IOException {
            if (name.equals(PROVIDER_SERVICE_RESOURCE)) {
              if (failingEnumCalls.incrementAndGet() > 1) {
                throw new AssertionError("Retried getResources after IOException");
              }
              throw enumBoom;
            }
            return super.getResources(name);
          }
        };
    IllegalStateException enumFailure =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveFromJvm(
                    PublicNoArgCtorProvider.class.getName(), failingEnumLoader));
    assertThat(failingEnumCalls.get()).isEqualTo(1);
    assertThat(enumFailure).hasMessageThat().contains("could not be resolved cleanly");
    assertThat(enumFailure).hasCauseThat().isInstanceOf(ServiceConfigurationError.class);
    assertThat(enumFailure).hasCauseThat().hasCauseThat().isSameInstanceAs(enumBoom);

    ServiceConfigurationError nonIoGetResourcesError =
        new ServiceConfigurationError("url stream handler failed");
    AtomicInteger nonIoEnumCalls = new AtomicInteger();
    ClassLoader nonIoEnumLoader =
        new ClassLoader(DefaultEnvironmentTest.class.getClassLoader()) {
          @Override
          public Enumeration<URL> getResources(String name) throws IOException {
            if (name.equals(PROVIDER_SERVICE_RESOURCE)) {
              if (nonIoEnumCalls.incrementAndGet() > 1) {
                throw new AssertionError("Retried getResources after ServiceConfigurationError");
              }
              throw nonIoGetResourcesError;
            }
            return super.getResources(name);
          }
        };
    IllegalStateException nonIoEnumFailure =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveFromJvm(
                    PublicNoArgCtorProvider.class.getName(), nonIoEnumLoader));
    assertThat(nonIoEnumCalls.get()).isEqualTo(1);
    assertThat(nonIoEnumFailure).hasCauseThat().isSameInstanceAs(nonIoGetResourcesError);

    NoClassDefFoundError linkageEnumError = new NoClassDefFoundError("enum/LinkageBoom");
    AtomicInteger linkageEnumCalls = new AtomicInteger();
    ClassLoader linkageEnumLoader =
        new ClassLoader(DefaultEnvironmentTest.class.getClassLoader()) {
          @Override
          public Enumeration<URL> getResources(String name) throws IOException {
            if (name.equals(PROVIDER_SERVICE_RESOURCE)) {
              return new Enumeration<>() {
                @Override
                public boolean hasMoreElements() {
                  return true;
                }

                @Override
                public URL nextElement() {
                  if (linkageEnumCalls.incrementAndGet() > 1) {
                    throw new AssertionError("Retried Enumeration.nextElement after LinkageError");
                  }
                  throw linkageEnumError;
                }
              };
            }
            return super.getResources(name);
          }
        };
    IllegalStateException linkageEnumFailure =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveFromJvm(
                    PublicNoArgCtorProvider.class.getName(), linkageEnumLoader));
    assertThat(linkageEnumCalls.get()).isEqualTo(1);
    assertThat(linkageEnumFailure).hasCauseThat().isSameInstanceAs(linkageEnumError);

    ServiceConfigurationError hasMoreEnumError =
        new ServiceConfigurationError("hasMoreElements failed");
    AtomicInteger hasMoreEnumCalls = new AtomicInteger();
    ClassLoader hasMoreEnumLoader =
        new ClassLoader(DefaultEnvironmentTest.class.getClassLoader()) {
          @Override
          public Enumeration<URL> getResources(String name) throws IOException {
            if (name.equals(PROVIDER_SERVICE_RESOURCE)) {
              return new Enumeration<>() {
                @Override
                public boolean hasMoreElements() {
                  if (hasMoreEnumCalls.incrementAndGet() > 1) {
                    throw new AssertionError("Retried Enumeration.hasMoreElements after failure");
                  }
                  throw hasMoreEnumError;
                }

                @Override
                public URL nextElement() {
                  throw new AssertionError("unreachable");
                }
              };
            }
            return super.getResources(name);
          }
        };
    IllegalStateException hasMoreEnumFailure =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveFromJvm(
                    PublicNoArgCtorProvider.class.getName(), hasMoreEnumLoader));
    assertThat(hasMoreEnumCalls.get()).isEqualTo(1);
    assertThat(hasMoreEnumFailure).hasCauseThat().isSameInstanceAs(hasMoreEnumError);

    // Class in a named JPMS module (java.base) listed in META-INF/services is skipped by
    // ServiceLoader without attaching a scan error and excluded from available providers.
    IllegalStateException namedModuleEntry =
        assertThrows(
            IllegalStateException.class,
            () -> DefaultEnvironment.resolveFromJvm(String.class.getName(), customLoader));
    assertThat(namedModuleEntry).hasMessageThat().contains("not among");
    assertThat(namedModuleEntry).hasMessageThat().doesNotContain(String.class.getName() + ",");
    assertThat(namedModuleEntry).hasMessageThat().doesNotContain(String.class.getName() + "]");
    assertThat(hasSuppressedContaining(namedModuleEntry, String.class.getName())).isFalse();

    // Platform ClassLoader lookup completes cleanly without errors.
    ClassLoader platformLoader = ClassLoader.getPlatformClassLoader();
    IllegalStateException fromPlatformLoader =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveFromJvm(
                    "com.example.NotOnPlatformLoader", platformLoader));
    assertThat(fromPlatformLoader).hasMessageThat().contains("not among");

    // Unmatched name lists discovered providers and has null cause.
    IllegalStateException missing =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveFromJvm(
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
                DefaultEnvironment.resolveFromJvm(
                    NullPriorityPublicProvider.class.getName(), customLoader));
    assertThat(badPriority).hasMessageThat().contains("returned null from priority()");

    IllegalStateException nullGet =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveFromJvm(
                    NullGetPublicProvider.class.getName(), customLoader));
    assertThat(nullGet).hasMessageThat().contains("returned null from get()");
  }

  @Test
  public void resolveNamedProvider_delegatesToCustomOneArgLoadClass() throws Exception {
    URL serviceUrl =
        inMemoryServiceUrl(
            "one-arg-load-class", SecondPublicPlatformProvider.class.getName() + "\n");
    AtomicInteger oneArgLoadCalls = new AtomicInteger();
    // Bootstrap parent (null) cannot load test provider classes, so resolution only succeeds when
    // EnumerationTrackingClassLoader delegates through this loader's public 1-arg loadClass.
    ClassLoader oneArgOnlyLoader =
        new ClassLoader(/* parent= */ null) {
          @Override
          public Enumeration<URL> getResources(String name) throws IOException {
            if (name.equals(PROVIDER_SERVICE_RESOURCE)) {
              return Collections.enumeration(ImmutableList.of(serviceUrl));
            }
            return Collections.emptyEnumeration();
          }

          @Override
          public Class<?> loadClass(String name) throws ClassNotFoundException {
            if (name.equals(SecondPublicPlatformProvider.class.getName())) {
              oneArgLoadCalls.incrementAndGet();
              return DefaultEnvironmentTest.class.getClassLoader().loadClass(name);
            }
            return super.loadClass(name);
          }
        };

    assertThat(
            DefaultEnvironment.resolveFromJvm(
                SecondPublicPlatformProvider.class.getName(), oneArgOnlyLoader))
        .isSameInstanceAs(SecondPublicPlatformProvider.ENV);
    assertThat(oneArgLoadCalls.get()).isAtLeast(1);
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

    // Duplicate valid matches fail closed as ambiguous without instantiating any provider.
    ServiceLoader.Provider<EnvironmentProvider> uninstantiatedMatch =
        providerEntry(
            SecondPublicPlatformProvider.class,
            () -> {
              throw new AssertionError("Must not instantiate provider before scan finishes");
            });
    IllegalStateException ambiguous =
        assertThrows(
            IllegalStateException.class,
            () ->
                DefaultEnvironment.resolveNamedProvider(
                    SecondPublicPlatformProvider.class.getName(),
                    () ->
                        new ScriptedProviderSpliterator(
                            ImmutableList.of(uninstantiatedMatch, uninstantiatedMatch))));
    assertThat(ambiguous).hasMessageThat().contains("matches 2");

    // Resource enumeration failure after a valid JPMS match fails because uniqueness is unverified
    // (without instantiating the match), preserving earlier read/scan errors as suppressed.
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
                            ImmutableList.of(
                                uninstantiatedMatch,
                                nullMessageIo,
                                scanServiceError,
                                enumFailureAfterMatch))));
    assertThat(incompleteScan).hasCauseThat().isSameInstanceAs(enumFailureAfterMatch);
    assertThat(incompleteScan.getSuppressed())
        .asList()
        .containsExactly(nullMessageIo, scanServiceError)
        .inOrder();

    // ServiceLoader.load() failure (including nested ServiceConfigurationError -> IE) surfaces
    // cleanly and restores interrupt status when carrying InterruptedException.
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

    ServiceConfigurationError nestedInterruptedLoaderError =
        new ServiceConfigurationError(
            "outer",
            new ServiceConfigurationError("inner", new InterruptedException("loader interrupted")));
    try {
      IllegalStateException wrappedInterruptedLoader =
          assertThrows(
              IllegalStateException.class,
              () ->
                  DefaultEnvironment.resolveNamedProvider(
                      "com.example.TargetProvider",
                      () -> {
                        throw nestedInterruptedLoaderError;
                      }));
      assertThat(wrappedInterruptedLoader)
          .hasCauseThat()
          .isSameInstanceAs(nestedInterruptedLoaderError);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Scan-time ServiceConfigurationError and LinkageError carrying InterruptedException preserve
    // interrupt status even when the named provider matches and returns normally.
    try {
      Environment resolvedAfterInterruptedScan =
          DefaultEnvironment.resolveNamedProvider(
              SecondPublicPlatformProvider.class.getName(),
              () ->
                  new ScriptedProviderSpliterator(
                      ImmutableList.of(
                          new ServiceConfigurationError(
                              "scan interrupted", new InterruptedException("scan sce ie")),
                          validEntry)));
      assertThat(resolvedAfterInterruptedScan).isSameInstanceAs(SecondPublicPlatformProvider.ENV);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
    try {
      Environment resolvedAfterInterruptedLinkage =
          DefaultEnvironment.resolveNamedProvider(
              SecondPublicPlatformProvider.class.getName(),
              () ->
                  new ScriptedProviderSpliterator(
                      ImmutableList.of(
                          new ExceptionInInitializerError(new InterruptedException("scan eiie")),
                          validEntry)));
      assertThat(resolvedAfterInterruptedLinkage)
          .isSameInstanceAs(SecondPublicPlatformProvider.ENV);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Raw Error escaping Provider.get() unwrapped by ServiceConfigurationError is wrapped cleanly,
    // and ExceptionInInitializerError(InterruptedException) restores thread interrupt status.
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

    ExceptionInInitializerError clinitInterrupted =
        new ExceptionInInitializerError(new InterruptedException("clinit ie"));
    ServiceLoader.Provider<EnvironmentProvider> clinitIeEntry =
        providerEntry(
            PublicNoArgCtorProvider.class,
            () -> {
              throw clinitInterrupted;
            });
    try {
      IllegalStateException wrappedClinitIe =
          assertThrows(
              IllegalStateException.class,
              () ->
                  DefaultEnvironment.resolveNamedProvider(
                      PublicNoArgCtorProvider.class.getName(),
                      () -> new ScriptedProviderSpliterator(ImmutableList.of(clinitIeEntry))));
      assertThat(wrappedClinitIe).hasCauseThat().isSameInstanceAs(clinitInterrupted);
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
  public void resolveFromJvm_rejectsEnvironmentServiceDeclarations() throws Exception {
    URL misdeclaredUrl =
        inMemoryServiceUrl("misdeclared", MisdeclaredEnvironment.class.getName() + "\n");
    ClassLoader misdeclaredLoader =
        serviceClassLoader(ENVIRONMENT_SERVICE_RESOURCE, misdeclaredUrl);

    IllegalStateException expected =
        assertThrows(
            IllegalStateException.class,
            () -> DefaultEnvironment.resolveFromJvm(null, misdeclaredLoader));
    assertThat(expected).hasMessageThat().contains(MisdeclaredEnvironment.class.getName());
    assertThat(expected).hasMessageThat().contains("EnvironmentProvider");

    URL brokenUrl =
        inMemoryServiceUrl("misdeclared-broken", "com.example.NonExistentMisdeclaredEnvironment\n");
    ClassLoader brokenLoader = serviceClassLoader(ENVIRONMENT_SERVICE_RESOURCE, brokenUrl);
    IllegalStateException broken =
        assertThrows(
            IllegalStateException.class,
            () -> DefaultEnvironment.resolveFromJvm(null, brokenLoader));
    assertThat(broken).hasCauseThat().isInstanceOf(ServiceConfigurationError.class);
    assertThat(broken).hasMessageThat().contains("EnvironmentProvider");

    NoClassDefFoundError misdeclaredLinkage = new NoClassDefFoundError("com/example/MissingEnvDep");
    URL linkageEnvUrl =
        inMemoryServiceUrl("misdeclared-linkage", "com.example.LinkageBrokenEnvironment\n");
    ClassLoader linkageEnvLoader =
        new ClassLoader(DefaultEnvironmentTest.class.getClassLoader()) {
          @Override
          public Enumeration<URL> getResources(String name) throws IOException {
            if (name.equals(ENVIRONMENT_SERVICE_RESOURCE)) {
              return Collections.enumeration(ImmutableList.of(linkageEnvUrl));
            }
            return super.getResources(name);
          }

          @Override
          protected Class<?> findClass(String name) throws ClassNotFoundException {
            if (name.equals("com.example.LinkageBrokenEnvironment")) {
              throw misdeclaredLinkage;
            }
            return super.findClass(name);
          }
        };
    IllegalStateException linkageBroken =
        assertThrows(
            IllegalStateException.class,
            () -> DefaultEnvironment.resolveFromJvm(null, linkageEnvLoader));
    assertThat(linkageBroken).hasCauseThat().isSameInstanceAs(misdeclaredLinkage);
    assertThat(linkageBroken).hasMessageThat().contains("EnvironmentProvider");

    ExceptionInInitializerError misdeclaredClinitIe =
        new ExceptionInInitializerError(new InterruptedException("misdeclared clinit ie"));
    ClassLoader misdeclaredIeLoader =
        new ClassLoader(DefaultEnvironmentTest.class.getClassLoader()) {
          @Override
          public Enumeration<URL> getResources(String name) throws IOException {
            if (name.equals(ENVIRONMENT_SERVICE_RESOURCE)) {
              return Collections.enumeration(ImmutableList.of(linkageEnvUrl));
            }
            return super.getResources(name);
          }

          @Override
          protected Class<?> findClass(String name) throws ClassNotFoundException {
            if (name.equals("com.example.LinkageBrokenEnvironment")) {
              throw misdeclaredClinitIe;
            }
            return super.findClass(name);
          }
        };
    try {
      IllegalStateException misdeclaredIeThrown =
          assertThrows(
              IllegalStateException.class,
              () -> DefaultEnvironment.resolveFromJvm(null, misdeclaredIeLoader));
      assertThat(misdeclaredIeThrown).hasCauseThat().isSameInstanceAs(misdeclaredClinitIe);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  // Memoization & public accessor.

  @Test
  public void defaultEnvironment_isStableAcrossCalls() {
    assertIsFallback(Environment.defaultEnvironment());
    assertThat(Environment.defaultEnvironment()).isSameInstanceAs(Environment.defaultEnvironment());
    assertThat(Environment.defaultEnvironment()).isSameInstanceAs(DefaultEnvironment.get());
  }
}
