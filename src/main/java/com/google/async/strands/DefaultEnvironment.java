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
import static java.util.stream.Collectors.joining;

import com.google.async.strands.EnvironmentProvider.Priority;
import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import java.io.IOException;
import java.net.URL;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Enumeration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.Spliterator;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/**
 * Resolves and caches the process-wide default runtime {@link Environment} for Strands.
 *
 * <p>Follows selected-path validation:
 *
 * <ol>
 *   <li>If {@code com.google.async.strands.defaultEnvironmentProvider} is set to {@code "none"},
 *       returns the built-in minimal {@link Environment} immediately without discovering or
 *       validating registered providers.
 *   <li>If set to any other non-blank provider class name, resolves and validates only that named
 *       provider via a single {@link ServiceLoader} stream, ignoring unrelated broken or colliding
 *       provider registrations.
 *   <li>If unset or blank, validates all discovered {@link EnvironmentProvider} registrations,
 *       selects the highest non-empty {@link Priority} tier ({@code APPLICATION > FRAMEWORK >
 *       PLATFORM}), and requires a unique claimant strictly within that winning tier (ignoring
 *       collisions in superseded lower tiers).
 * </ol>
 *
 * <p><b>Named-override isolation note:</b> Delegating named lookup directly to {@link
 * ServiceLoader#stream()} keeps classpath and JPMS module behavior uniform with two narrow JDK edge
 * cases to be aware of if diagnosing obscure startup failures:
 *
 * <ul>
 *   <li>If hand-edited syntactic garbage (such as embedded whitespace or non-identifier characters)
 *       appears anywhere within the <em>same</em> {@code META-INF/services} file, {@link
 *       ServiceLoader} rejects that entire file (and any provider names parsed earlier in that file
 *       are not retried from later resources; valid-syntax missing, non-subtype, inaccessible, or
 *       linkage-broken class names in the same file, as well as unreadable sibling JARs, remain
 *       isolated).
 *   <li>If the named provider itself fails validation or class loading during {@link
 *       ServiceLoader#stream()} scanning (for example, missing class, non-public class in a named
 *       module, missing no-arg constructor, non-subtype, or {@link LinkageError}), {@link
 *       ServiceLoader} does not expose a structured provider name on {@link
 *       ServiceConfigurationError} or {@link LinkageError}, so those scan errors are attached as
 *       suppressed exceptions on the resulting not-found {@link IllegalStateException} (once the
 *       named provider matches uniquely, failures from {@link ServiceLoader.Provider#get()} —
 *       constructor, JPMS {@code provider()} factory, or access/instantiation errors — as well as
 *       {@link EnvironmentProvider#priority()} or {@link EnvironmentProvider#get()} surface in the
 *       cause chain).
 * </ul>
 */
final class DefaultEnvironment {

  private static final String PREFERRED_PROVIDER_PROPERTY =
      "com.google.async.strands.defaultEnvironmentProvider";

  private static final String FALLBACK_PROVIDER_NAME = "none";

  private static final String PROVIDER_SERVICE_RESOURCE =
      "META-INF/services/" + EnvironmentProvider.class.getName();

  /** Built-in minimal {@link Environment} with all hooks at built-in defaults. */
  private static final Environment FALLBACK = new Environment() {};

  private static final Comparator<EnvironmentProvider> BY_NAME =
      Comparator.comparing(provider -> provider.getClass().getName());

  private static final Resolver DEFAULT_RESOLVER = new Resolver(DefaultEnvironment::resolveFromJvm);

  /**
   * Thread-safe once-per-process lazy resolver with fail-fast re-entrant detection and retained
   * resolution failure wrapping.
   */
  @ThreadSafe
  static final class Resolver {
    @SuppressWarnings("ThreadSafe") // Invoked strictly at most once while holding lock.
    private final Supplier<Environment> supplier;

    private final ReentrantLock lock = new ReentrantLock();

    // The resolved Environment on success or the retained failure Throwable, written at most once.
    @SuppressWarnings("ThreadSafe") // Volatile fast-path publication written under lock before release.
    private volatile @Nullable Object cachedOutcome;

    @GuardedBy("lock")
    private boolean failed;

    @GuardedBy("lock")
    @SuppressWarnings("ThreadSafe") // Guarded by lock; Throwable is not @ThreadSafe.
    private @Nullable Throwable retainedFailure;

    Resolver(Supplier<Environment> supplier) {
      this.supplier = requireNonNull(supplier);
    }

    Environment get() {
      Object outcome = cachedOutcome;
      if (outcome == null) {
        outcome = resolveUnderLock();
      }
      if (outcome instanceof Environment environment) {
        return environment;
      }
      throw resolutionFailed((Throwable) outcome);
    }

    private Object resolveUnderLock() {
      lock.lock();
      try {
        Object alreadyCached = cachedOutcome;
        if (alreadyCached != null) {
          return alreadyCached;
        }
        if (failed) {
          // Publish only from the outermost frame, so other threads keep waiting on the lock until
          // a supplier that swallowed a re-entrant failure has finished unwinding.
          Throwable failure = retainedOrReentrantFailure();
          if (lock.getHoldCount() == 1) {
            cachedOutcome = failure;
          }
          return failure;
        }
        if (lock.getHoldCount() > 1) {
          // Record failure before allocating so even OOM/SOE cannot let the outer call publish.
          failed = true;
          IllegalStateException reentrant = newReentrantFailure();
          retainedFailure = reentrant;
          return reentrant;
        }
        Environment resolved;
        try {
          resolved = requireNonNull(supplier.get(), "Selected EnvironmentProvider returned null.");
        } catch (Throwable t) {
          failed = true;
          Throwable failure = retainedFailure;
          if (failure == null) {
            failure = t;
            retainedFailure = t;
          }
          cachedOutcome = failure;
          restoreIfInterrupted(t);
          return failure;
        }
        if (failed) {
          // A re-entrant call failed during supplier.get() and was swallowed by the provider.
          Throwable failure = retainedOrReentrantFailure();
          cachedOutcome = failure;
          return failure;
        }
        cachedOutcome = resolved;
        return resolved;
      } finally {
        lock.unlock();
      }
    }

    @GuardedBy("lock")
    private Throwable retainedOrReentrantFailure() {
      if (retainedFailure == null) {
        retainedFailure = newReentrantFailure();
      }
      return retainedFailure;
    }

    private static IllegalStateException resolutionFailed(Throwable cause) {
      return new IllegalStateException("Unable to resolve the default Strands Environment.", cause);
    }

    private static IllegalStateException newReentrantFailure() {
      return new IllegalStateException(
          "Re-entrant request for the default Strands Environment during resolution.");
    }
  }

  private record Discovery(
      ImmutableList<EnvironmentProvider> providers, @Nullable Throwable failure) {}

  /** Returns the process-wide default {@link Environment}, resolving lazily at most once. */
  static Environment get() {
    return DEFAULT_RESOLVER.get();
  }

  // Scope boundary: this read of the system property has no test of its own. Covering it needs a
  // dedicated test target that sets the property as a JVM flag, because the process-wide resolver
  // caches its result for the life of the JVM, and that was judged not worth an extra target for a
  // one-line forward. The dispatch on the property's value is covered through the two-argument
  // overload below.
  private static Environment resolveFromJvm() {
    return resolveFromJvm(
        System.getProperty(PREFERRED_PROVIDER_PROPERTY),
        EnvironmentProvider.class.getClassLoader());
  }

  /**
   * Executes selected-path validation dispatch across the three precedence modes: explicit {@code
   * "none"} fallback, explicit named-provider lookup, and unoverridden priority-tier resolution.
   */
  static Environment resolveFromJvm(@Nullable String preferred, @Nullable ClassLoader classLoader) {
    if (preferred != null && !preferred.isBlank()) {
      if (preferred.equals(FALLBACK_PROVIDER_NAME)) {
        return FALLBACK;
      }
      return resolveNamedProvider(preferred, classLoader);
    }
    checkForMisdeclaredEnvironments(classLoader);
    Discovery discovery = discoverAll(classLoader);
    return resolveUnoverridden(discovery.providers(), discovery.failure());
  }

  /**
   * Resolves and validates only the explicitly named provider across classpath {@code
   * META-INF/services} and JPMS named-module registrations visible to {@code classLoader}, ignoring
   * unrelated broken or colliding provider registrations.
   */
  private static Environment resolveNamedProvider(
      String preferred, @Nullable ClassLoader classLoader) {
    AtomicBoolean enumerationFailed = new AtomicBoolean();
    // ServiceLoader.load(service, null) defaults to the system class loader, whereas
    // ClassLoader(null) uses the bootstrap loader, so normalize null before wrapping.
    // Scope boundary: neither this null fallback nor the platform-loader bypass below is pinned by
    // unit tests, as exercising them would require a custom classpath/module-path test harness or a
    // test-only seam solely to inspect the wrapped loader.
    ClassLoader effectiveLoader =
        classLoader != null ? classLoader : ClassLoader.getSystemClassLoader();
    // Reference identity is intentional: ServiceLoader itself recognizes the platform class loader
    // by identity, so it must be passed through unwrapped.
    @SuppressWarnings("ReferenceEquality")
    boolean isPlatformLoader = effectiveLoader == ClassLoader.getPlatformClassLoader();
    ClassLoader trackingLoader =
        isPlatformLoader
            ? effectiveLoader
            : new EnumerationTrackingClassLoader(effectiveLoader, enumerationFailed);
    return resolveNamedProvider(
        preferred,
        () -> ServiceLoader.load(EnvironmentProvider.class, trackingLoader).stream().spliterator(),
        enumerationFailed);
  }

  static Environment resolveNamedProvider(
      String preferred,
      Supplier<Spliterator<ServiceLoader.Provider<EnvironmentProvider>>> providersSupplier) {
    return resolveNamedProvider(preferred, providersSupplier, new AtomicBoolean());
  }

  private static Environment resolveNamedProvider(
      String preferred,
      Supplier<Spliterator<ServiceLoader.Provider<EnvironmentProvider>>> providersSupplier,
      AtomicBoolean enumerationFailed) {
    Spliterator<ServiceLoader.Provider<EnvironmentProvider>> spliterator;
    try {
      spliterator = providersSupplier.get();
    } catch (ServiceConfigurationError e) {
      restoreIfInterrupted(e);
      throw namedResolutionFailed(preferred, e);
    }

    Set<String> declaredNames = new LinkedHashSet<>();
    List<ServiceLoader.Provider<EnvironmentProvider>> matches = new ArrayList<>(1);
    List<ServiceConfigurationError> readErrors = new ArrayList<>(0);
    List<Throwable> scanErrors = new ArrayList<>(0);
    Throwable resourceEnumerationError = null;
    while (true) {
      try {
        boolean advanced =
            spliterator.tryAdvance(entry -> {
              String typeName = entry.type().getName();
              declaredNames.add(typeName);
              if (typeName.equals(preferred)) {
                matches.add(entry);
              }
            });
        if (!advanced) {
          break;
        }
      } catch (ServiceConfigurationError e) {
        restoreIfInterrupted(e);
        if (enumerationFailed.get() || isResourceEnumerationError(e)) {
          // LazyClassPathLookupIterator leaves configs == null or an unadvanced Enumeration when
          // resource enumeration fails; continuing could spin indefinitely.
          resourceEnumerationError = e;
          break;
        }
        if (e.getCause() instanceof IOException) {
          readErrors.add(e);
        } else {
          scanErrors.add(e);
        }
      } catch (LinkageError e) {
        restoreIfInterrupted(e);
        if (enumerationFailed.get()) {
          resourceEnumerationError = e;
          break;
        }
        scanErrors.add(e);
      }
    }

    if (matches.size() > 1) {
      throw new IllegalStateException(
          String.format(
              "The %s system property names \"%s\", which matches %d EnvironmentProvider"
                  + " registrations.",
              PREFERRED_PROVIDER_PROPERTY, preferred, matches.size()));
    }
    if (resourceEnumerationError != null) {
      IllegalStateException failure = namedResolutionFailed(preferred, resourceEnumerationError);
      for (ServiceConfigurationError readError : readErrors) {
        Exceptions.addSuppressedSafe(failure, readError);
      }
      for (Throwable scanError : scanErrors) {
        Exceptions.addSuppressedSafe(failure, scanError);
      }
      throw failure;
    }
    if (matches.size() == 1) {
      EnvironmentProvider provider;
      try {
        provider = matches.get(0).get();
      } catch (Throwable t) {
        restoreIfInterrupted(t);
        throw namedResolutionFailed(preferred, t);
      }
      var _ = validateProvider(provider);
      return instantiateEnvironment(provider);
    }
    if (!readErrors.isEmpty()) {
      ServiceConfigurationError primary = readErrors.get(0);
      for (int i = 1; i < readErrors.size(); i++) {
        Exceptions.addSuppressedSafe(primary, readErrors.get(i));
      }
      IllegalStateException readFailure =
          new IllegalStateException(
              String.format(
                  "Failed to read %s service declarations while resolving %s=\"%s\" (discovered"
                      + " [%s]). Use \"%s\" to select the built-in minimal environment.",
                  PROVIDER_SERVICE_RESOURCE,
                  PREFERRED_PROVIDER_PROPERTY,
                  preferred,
                  String.join(", ", declaredNames),
                  FALLBACK_PROVIDER_NAME),
              primary);
      for (Throwable scanError : scanErrors) {
        Exceptions.addSuppressedSafe(readFailure, scanError);
      }
      throw readFailure;
    }
    IllegalStateException notFound =
        new IllegalStateException(
            String.format(
                "The %s system property names \"%s\", which is not among the Strands"
                    + " EnvironmentProviders published to ServiceLoader [%s]. Use \"%s\" to select"
                    + " the built-in minimal environment.",
                PREFERRED_PROVIDER_PROPERTY,
                preferred,
                String.join(", ", declaredNames),
                FALLBACK_PROVIDER_NAME));
    for (Throwable scanError : scanErrors) {
      Exceptions.addSuppressedSafe(notFound, scanError);
    }
    throw notFound;
  }

  /**
   * Forwarding {@link ClassLoader} that flags failures thrown by {@link #getResources(String)} or
   * its returned {@link Enumeration} for {@code PROVIDER_SERVICE_RESOURCE} so named-provider
   * scanning breaks immediately rather than retrying a stuck iterator.
   */
  private static final class EnumerationTrackingClassLoader extends ClassLoader {
    private final ClassLoader delegate;
    private final AtomicBoolean enumerationFailed;

    EnumerationTrackingClassLoader(ClassLoader delegate, AtomicBoolean enumerationFailed) {
      super(delegate); // Preserves getParent() traversal in ServiceLoader module lookup.
      this.delegate = delegate;
      this.enumerationFailed = enumerationFailed;
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
      Class<?> loaded = delegate.loadClass(name);
      if (resolve) {
        resolveClass(loaded);
      }
      return loaded;
    }

    @Override
    public Enumeration<URL> getResources(String name) throws IOException {
      if (!PROVIDER_SERVICE_RESOURCE.equals(name)) {
        return delegate.getResources(name);
      }
      Enumeration<URL> resources;
      try {
        resources = delegate.getResources(name);
      } catch (Throwable t) {
        enumerationFailed.set(true);
        throw t;
      }
      return new Enumeration<>() {
        @Override
        public boolean hasMoreElements() {
          try {
            return resources.hasMoreElements();
          } catch (Throwable t) {
            enumerationFailed.set(true);
            throw t;
          }
        }

        @Override
        public URL nextElement() {
          try {
            return resources.nextElement();
          } catch (Throwable t) {
            enumerationFailed.set(true);
            throw t;
          }
        }
      };
    }
  }

  private static IllegalStateException namedResolutionFailed(String preferred, Throwable cause) {
    return new IllegalStateException(
        String.format(
            "The %s system property names \"%s\", which could not be resolved cleanly from"
                + " ServiceLoader.",
            PREFERRED_PROVIDER_PROPERTY, preferred),
        cause);
  }

  private static boolean isResourceEnumerationError(ServiceConfigurationError error) {
    String message = error.getMessage();
    return error.getCause() instanceof IOException
        && message != null
        && message.contains("Error locating configuration files");
  }

  /**
   * Selects the environment to use from the given discovered providers under unoverridden
   * priority-tier resolution.
   */
  static Environment resolveUnoverridden(
      List<EnvironmentProvider> discovered, @Nullable Throwable discoveryFailure) {
    if (discoveryFailure != null) {
      ImmutableList<EnvironmentProvider> loaded = ImmutableList.sortedCopyOf(BY_NAME, discovered);
      throw new IllegalStateException(
          String.format(
              "Failed to load the Strands EnvironmentProviders published to ServiceLoader; %d"
                  + " loaded successfully [%s]. Fix the offending service declaration.",
              loaded.size(), names(loaded)),
          discoveryFailure);
    }

    if (discovered.isEmpty()) {
      return FALLBACK;
    }

    // Validate all discovered providers while selecting the highest non-empty priority tier so
    // provider.priority() is invoked once per provider and uniqueness is enforced strictly within
    // the winning tier.
    Priority winningTier = null;
    List<EnvironmentProvider> winners = new ArrayList<>(2);
    for (EnvironmentProvider provider : discovered) {
      Priority tier = validateProvider(provider);
      if (winningTier == null || tier.compareTo(winningTier) > 0) {
        winningTier = tier;
        winners.clear();
        winners.add(provider);
      } else if (tier == winningTier) {
        winners.add(provider);
      }
    }

    if (winners.size() > 1) {
      winners.sort(BY_NAME);
      throw new IllegalStateException(
          String.format(
              "Multiple Strands EnvironmentProviders claim winning Priority.%s: [%s]. At most one"
                  + " provider may claim the winning priority tier. Change one provider's"
                  + " priority(), drop one from the classpath, or name the one to use with the %s"
                  + " system property.",
              winningTier, names(winners), PREFERRED_PROVIDER_PROPERTY));
    }

    return instantiateEnvironment(winners.get(0));
  }

  private static Priority validateProvider(EnvironmentProvider provider) {
    String name = provider.getClass().getName();
    Priority priority;
    try {
      priority = provider.priority();
    } catch (Throwable t) {
      restoreIfInterrupted(t);
      throw new IllegalStateException(
          String.format("EnvironmentProvider \"%s\" threw from priority().", name), t);
    }
    if (priority == null) {
      throw new IllegalStateException(
          String.format("EnvironmentProvider \"%s\" returned null from priority().", name));
    }
    return priority;
  }

  private static Environment instantiateEnvironment(EnvironmentProvider provider) {
    Environment environment;
    try {
      environment = provider.get();
    } catch (Throwable t) {
      restoreIfInterrupted(t);
      throw new IllegalStateException(
          String.format(
              "Selected EnvironmentProvider \"%s\" threw from get().",
              provider.getClass().getName()),
          t);
    }
    if (environment == null) {
      throw new IllegalStateException(
          String.format(
              "Selected EnvironmentProvider \"%s\" returned null from get().",
              provider.getClass().getName()));
    }
    return environment;
  }

  private static void restoreIfInterrupted(Throwable t) {
    Throwable current = t;
    // The depth bound also ends the walk if a hostile cause chain loops back on itself.
    for (int depth = 0;
        depth < 16
            && (current instanceof ServiceConfigurationError
                || current instanceof ExceptionInInitializerError);
        depth++) {
      Throwable cause = current.getCause();
      if (cause == null) {
        break;
      }
      current = cause;
    }
    if (current instanceof InterruptedException) {
      Thread.currentThread().interrupt();
    }
  }

  private static String names(List<EnvironmentProvider> providers) {
    return providers.stream().map(provider -> provider.getClass().getName()).collect(joining(", "));
  }

  private static Discovery discoverAll(@Nullable ClassLoader classLoader) {
    ImmutableList.Builder<EnvironmentProvider> providers = ImmutableList.builder();
    try {
      providers.addAll(ServiceLoader.load(EnvironmentProvider.class, classLoader));
    } catch (ServiceConfigurationError | LinkageError e) {
      restoreIfInterrupted(e);
      return new Discovery(providers.build(), e);
    }
    return new Discovery(providers.build(), null);
  }

  private static void checkForMisdeclaredEnvironments(@Nullable ClassLoader classLoader) {
    // Declare uses dynamically so explicit JPMS named modules that naturally omit
    // 'uses Environment;' do not fail ServiceLoader.load with ServiceConfigurationError.
    // Scope boundary: no-op on unnamed modules, so classpath unit tests cannot kill removal of
    // this line without an explicit JPMS module-path test harness.
    var _ = DefaultEnvironment.class.getModule().addUses(Environment.class);
    String misdeclared;
    try {
      misdeclared =
          ServiceLoader.load(Environment.class, classLoader).stream()
              .map(provider -> provider.type().getName())
              .collect(joining(", "));
    } catch (ServiceConfigurationError | LinkageError e) {
      restoreIfInterrupted(e);
      throw new IllegalStateException(
          "Failed to read the java.util.ServiceLoader declarations for"
              + " com.google.async.strands.Environment. Strands only discovers"
              + " com.google.async.strands.EnvironmentProvider, so the declaration would have been"
              + " rejected even had it loaded; remove it, and publish a provider that returns the"
              + " environment instead.",
          e);
    }
    if (!misdeclared.isEmpty()) {
      throw new IllegalStateException(
          String.format(
              "[%s] are published as java.util.ServiceLoader services for"
                  + " com.google.async.strands.Environment, which Strands does not discover, so"
                  + " they would have been ignored. Publish a"
                  + " com.google.async.strands.EnvironmentProvider that returns the environment"
                  + " instead.",
              misdeclared));
    }
  }

  private DefaultEnvironment() {}
}
