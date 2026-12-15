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

import com.google.errorprone.annotations.ThreadSafe;

/**
 * Supplies the {@link Environment} that Strands should use by default.
 *
 * <p>Strands discovers providers via {@link java.util.ServiceLoader}; during unoverridden
 * discovery, an {@link Environment} published as a service will cause loading to fail with an
 * error. Classpath providers declared in {@code
 * META-INF/services/com.google.async.strands.EnvironmentProvider} (most easily by annotating them
 * with {@code @AutoService(EnvironmentProvider.class)}) must be public classes implementing {@code
 * EnvironmentProvider} with a public no-argument constructor; JPMS {@code module-info.java} {@code
 * provides} declarations may alternatively expose a {@code public static provider()} factory method
 * returning the concrete {@code EnvironmentProvider} subtype (so {@link
 * java.util.ServiceLoader.Provider#type()} exposes the concrete class name for system-property
 * selection) per {@link java.util.ServiceLoader} rules.
 *
 * <p>Publishing a provider lets a library configure Strands for an entire application just by being
 * on its classpath, without call sites having to be aware of the configuration.
 *
 * <p>The default environment is resolved once per JVM, on first use, using selected-path validation
 * in this order of precedence:
 *
 * <ol>
 *   <li>if the {@code com.google.async.strands.defaultEnvironmentProvider} system property is set
 *       to {@code none}, returns the built-in minimal {@link Environment} immediately without
 *       discovering or validating registered providers;
 *   <li>if that property is set to any other non-blank provider class name, resolves and validates
 *       only that named provider (it wins regardless of {@link #priority} tiers, and unrelated
 *       broken or colliding provider registrations are ignored);
 *   <li>otherwise (when unset or blank), validates all discovered providers and selects the unique
 *       provider claiming the highest non-empty {@link #priority} tier, or falls back to the
 *       built-in minimal {@link Environment} if none are published.
 * </ol>
 *
 * <p>Only the winning provider's {@link #get} is called, and only once, so a provider is free to do
 * work that would be wasteful to do unconditionally. Providers must not re-enter {@link
 * Environment#defaultEnvironment()} during discovery, {@link #priority}, or {@link #get} (directly
 * or indirectly, such as launching a {@link Strands} task without an explicit {@link Environment}):
 * re-entrant requests fail immediately with {@link IllegalStateException} and poison resolution for
 * the lifetime of the JVM even if caught.
 *
 * <p>Anything that leaves the selected resolution path ambiguous or invalid fails with {@link
 * IllegalStateException} — for example, during unoverridden discovery, two providers claiming the
 * highest non-empty (winning) priority tier or a service declaration that fails to load. Any
 * resolution failure is retained for the lifetime of the JVM and reported as a fresh {@link
 * IllegalStateException} wrapping the retained cause on subsequent lookups. Collisions in
 * superseded lower priority tiers are ignored.
 */
@ThreadSafe
public interface EnvironmentProvider {

  /**
   * The role a provider fills, which determines which provider wins when several are discovered on
   * the same classpath.
   *
   * <p>Constants are declared from lowest precedence to highest, and that declaration order is the
   * precedence order.
   *
   * <p>Choose the constant that describes who you are, not how strongly you feel: at most one
   * provider may claim the highest non-empty (winning) priority tier, and two providers claiming
   * that winning tier is an error (collisions in superseded lower tiers are ignored).
   */
  enum Priority {
    /**
     * An ambient integration with the runtime the code happens to be executing on, published by a
     * platform or base library and not requested by the application.
     */
    PLATFORM,

    /**
     * A server or application framework configuring Strands on behalf of the applications it hosts.
     */
    FRAMEWORK,

    /**
     * The application itself, which gets the final say over the frameworks and platforms it uses.
     */
    APPLICATION;
  }

  /**
   * Returns the role this provider fills.
   *
   * <p>See {@link Priority} for how to choose; at most one provider may claim the highest non-empty
   * (winning) priority tier.
   */
  Priority priority();

  /**
   * Returns the {@link Environment} to install as the default.
   *
   * <p>Called at most once per JVM, and only on the winning provider.
   */
  Environment get();
}
