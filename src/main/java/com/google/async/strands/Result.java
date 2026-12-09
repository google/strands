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

import com.google.errorprone.annotations.CanIgnoreReturnValue;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import org.jspecify.annotations.Nullable;

/**
 * A pure, scope-independent immutable union of either a value ({@link Ok}) or a failure ({@link
 * Failed}) representing the terminal outcome of a {@link Strand} or inline computation.
 *
 * <p>Operations split into fluent chaining combinators that return a {@code Result} (taps, value
 * transforms, failure recovery, and selective rethrows) and terminal unwrappers that extract a
 * value or collapse both branches.
 *
 * <p>Callbacks propagate thrown exceptions directly rather than capturing them into {@link Failed};
 * compose {@link #runCatching} to capture inline non-{@link InterruptedException} failures.
 * Combinators that expect a {@code Result} or {@link Throwable} from a callback reject {@code null}
 * returns with {@link NullPointerException}.
 */
public sealed interface Result<T extends @Nullable Object> permits Result.Ok, Result.Failed {

  /**
   * Returns a {@link Result} that succeeded with the given {@code value} (which may be {@code
   * null}).
   */
  static <T extends @Nullable Object> Result<T> ofValue(T value) {
    return new Ok<>(value);
  }

  /** Returns a {@link Result} that failed with the given non-null {@link Throwable}. */
  static <T extends @Nullable Object> Result<T> ofFailure(Throwable failure) {
    return new Failed<>(failure);
  }

  /**
   * Executes {@code task} inline on the calling thread and captures its value or non-{@link
   * InterruptedException} failure into a {@link Result}.
   *
   * <p>Unlike a catch-all block, direct {@link InterruptedException} is never swallowed and is
   * rethrown directly so cooperative interruption is preserved. Outer {@link FailedTaskException}
   * wrappers are stripped (transferring any wrapper-carried suppressed exceptions onto the
   * unwrapped cause) so caught Strands failures remain directly matchable without conflating a
   * child strand's wrapped {@code FailedTaskException(InterruptedException)} with caller
   * interruption.
   */
  static <T extends @Nullable Object> Result<T> runCatching(Task<T, ? extends Throwable> task)
      throws InterruptedException {
    requireNonNull(task, "task");
    try {
      return ofValue(task.run());
    } catch (Throwable t) {
      if (t instanceof InterruptedException e) {
        throw e;
      }
      return ofFailure(unwrapFailedTaskException(t));
    }
  }

  private static Throwable unwrapFailedTaskException(Throwable t) {
    if (!(t instanceof FailedTaskException fte)) {
      return t;
    }
    Throwable firstCause = fte.getCause();
    if (!(firstCause instanceof FailedTaskException) && fte.getSuppressed().length == 0) {
      return firstCause;
    }
    return unwrapSlowPath(
        fte,
        Collections.newSetFromMap(new IdentityHashMap<>()),
        Collections.newSetFromMap(new IdentityHashMap<>()));
  }

  // Assumes acyclic FailedTaskException cause chains (enforced by final constructor), realistic
  // suppressed-wrapper nesting depth, and no concurrent cross-thread cycle creation on shared
  // Throwables.
  private static Throwable unwrapSlowPath(
      FailedTaskException start, Set<Throwable> visitedWrappers, Set<Throwable> activeTargets) {
    @Nullable List<Throwable> rawSuppressed = null;
    Throwable current = start;
    while (current instanceof FailedTaskException fte) {
      if (visitedWrappers.add(fte)) {
        for (Throwable s : fte.getSuppressed()) {
          if (rawSuppressed == null) {
            rawSuppressed = new ArrayList<>();
          }
          rawSuppressed.add(s);
        }
      }
      current = fte.getCause();
    }
    if (rawSuppressed != null) {
      boolean addedTarget = activeTargets.add(current);
      try {
        Set<Throwable> causeChain = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable c = current; c != null && causeChain.add(c); c = c.getCause()) {}
        for (Throwable s : rawSuppressed) {
          Throwable normalized =
              s instanceof FailedTaskException nested
                  ? unwrapSlowPath(nested, visitedWrappers, activeTargets)
                  : s;
          if (!causeChain.contains(normalized) && !reachesAny(normalized, activeTargets)) {
            addSuppressedIfAbsent(current, normalized);
          }
        }
      } finally {
        if (addedTarget) {
          activeTargets.remove(current);
        }
      }
    }
    return current;
  }

  private static boolean reachesAny(Throwable start, Set<Throwable> targets) {
    if (targets.contains(start)) {
      return true;
    }
    Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    ArrayDeque<Throwable> stack = new ArrayDeque<>();
    visited.add(start);
    stack.push(start);
    while (!stack.isEmpty()) {
      Throwable node = stack.pop();
      Throwable cause = node.getCause();
      if (cause != null) {
        if (targets.contains(cause)) {
          return true;
        }
        if (visited.add(cause)) {
          stack.push(cause);
        }
      }
      for (Throwable sup : node.getSuppressed()) {
        if (targets.contains(sup)) {
          return true;
        }
        if (visited.add(sup)) {
          stack.push(sup);
        }
      }
    }
    return false;
  }

  // Reference identity is intentional: Throwable deduplication is by object identity.
  @SuppressWarnings("ReferenceEquality")
  private static void addSuppressedIfAbsent(Throwable target, Throwable suppressed) {
    synchronized (target) {
      for (Throwable existing : target.getSuppressed()) {
        if (existing == suppressed) {
          return;
        }
      }
      target.addSuppressed(suppressed);
    }
  }

  // Sealed Result is immutable/covariant; widening Result<? extends R> to Result<R> is safe.
  @SuppressWarnings("unchecked")
  private static <R extends @Nullable Object> Result<R> widen(
      Result<? extends R> result, String message) {
    return (Result<R>) requireNonNull(result, message);
  }

  /** Returns {@code true} if this result represents a successful outcome. */
  boolean isOk();

  /** Returns {@code true} if this result represents a failed outcome (including early stops). */
  default boolean isFailed() {
    return !isOk();
  }

  /**
   * Returns the successful value (which may be {@code null}).
   *
   * @throws IllegalStateException if this result is failed (with {@link #failure()} as cause)
   */
  T value();

  /**
   * Returns the failure cause.
   *
   * @throws IllegalStateException if this result is successful
   */
  Throwable failure();

  /**
   * If this result is successful, invokes {@code action} with {@link #value()}; returns {@code
   * this} for fluent chaining.
   */
  @CanIgnoreReturnValue
  default Result<T> ifOk(Consumer<? super T> action) {
    requireNonNull(action, "action");
    if (isOk()) {
      action.accept(value());
    }
    return this;
  }

  /**
   * If this result is failed, invokes {@code action} with {@link #failure()}; returns {@code this}
   * for fluent chaining.
   */
  @CanIgnoreReturnValue
  default Result<T> ifFailed(Consumer<? super Throwable> action) {
    requireNonNull(action, "action");
    if (isFailed()) {
      action.accept(failure());
    }
    return this;
  }

  /** Transforms a successful value using {@code transform}, preserving a failure unchanged. */
  // Failed<T> holds no T value; casting a failed Result<T> to Result<R> is safe.
  @SuppressWarnings("unchecked")
  default <R extends @Nullable Object, X extends Throwable> Result<R> map(
      Transform<? super T, ? extends R, X> transform) throws X {
    requireNonNull(transform, "transform");
    return isOk() ? ofValue(transform.apply(value())) : (Result<R>) this;
  }

  /**
   * Transforms a successful value into a new {@link Result} using {@code transform}, preserving a
   * failure unchanged.
   */
  // Failed<T> holds no T value; casting a failed Result<T> to Result<R> is safe.
  @SuppressWarnings("unchecked")
  default <R extends @Nullable Object, X extends Throwable> Result<R> flatMap(
      Transform<? super T, ? extends Result<? extends R>, X> transform) throws X {
    requireNonNull(transform, "transform");
    return isOk() ? widen(transform.apply(value()), "transform returned null") : (Result<R>) this;
  }

  /**
   * Recovers any failure into a successful {@link Result} by applying {@code recovery} to {@link
   * #failure()}; returns {@code this} unchanged if successful.
   */
  default <X extends Throwable> Result<T> recover(
      Transform<? super Throwable, ? extends T, X> recovery) throws X {
    requireNonNull(recovery, "recovery");
    return isFailed() ? ofValue(recovery.apply(failure())) : this;
  }

  /**
   * Recovers failures matching {@code failureClass} into a successful {@link Result} by applying
   * {@code recovery} to the matched exception; returns {@code this} unchanged if successful or if
   * the failure does not match.
   */
  default <E extends Throwable, X extends Throwable> Result<T> recover(
      Class<E> failureClass, Transform<? super E, ? extends T, X> recovery) throws X {
    requireNonNull(failureClass, "failureClass");
    requireNonNull(recovery, "recovery");
    if (isFailed() && failureClass.isInstance(failure())) {
      return ofValue(recovery.apply(failureClass.cast(failure())));
    }
    return this;
  }

  /**
   * Recovers failures matching {@code failurePredicate} into a successful {@link Result} by
   * applying {@code recovery} to {@link #failure()}; returns {@code this} unchanged if successful
   * or if the predicate does not match.
   */
  default <X extends Throwable> Result<T> recover(
      Predicate<? super Throwable> failurePredicate,
      Transform<? super Throwable, ? extends T, X> recovery)
      throws X {
    requireNonNull(failurePredicate, "failurePredicate");
    requireNonNull(recovery, "recovery");
    if (isFailed() && failurePredicate.test(failure())) {
      return ofValue(recovery.apply(failure()));
    }
    return this;
  }

  /**
   * Temporary compatibility bridge for existing callers migrating to {@link #recover(Predicate,
   * Transform)}.
   *
   * @deprecated Use {@link #recover(Predicate, Transform)} instead.
   */
  @Deprecated
  default <R extends T> Result<T> orElse(
      Predicate<? super Throwable> failurePredicate, R defaultValue) {
    return recover(failurePredicate, _ -> defaultValue);
  }

  /**
   * Recovers any failure by incorporating the {@link Result} returned by {@code recovery}; returns
   * {@code this} unchanged if successful.
   */
  default <X extends Throwable> Result<T> flatRecover(
      Transform<? super Throwable, ? extends Result<? extends T>, X> recovery) throws X {
    requireNonNull(recovery, "recovery");
    return isFailed() ? widen(recovery.apply(failure()), "recovery returned null") : this;
  }

  /**
   * Recovers failures matching {@code failureClass} by incorporating the {@link Result} returned by
   * {@code recovery}; returns {@code this} unchanged if successful or if the failure does not
   * match.
   */
  default <E extends Throwable, X extends Throwable> Result<T> flatRecover(
      Class<E> failureClass, Transform<? super E, ? extends Result<? extends T>, X> recovery)
      throws X {
    requireNonNull(failureClass, "failureClass");
    requireNonNull(recovery, "recovery");
    if (isFailed() && failureClass.isInstance(failure())) {
      return widen(recovery.apply(failureClass.cast(failure())), "recovery returned null");
    }
    return this;
  }

  /**
   * Recovers failures matching {@code failurePredicate} by incorporating the {@link Result}
   * returned by {@code recovery}; returns {@code this} unchanged if successful or if the predicate
   * does not match.
   */
  default <X extends Throwable> Result<T> flatRecover(
      Predicate<? super Throwable> failurePredicate,
      Transform<? super Throwable, ? extends Result<? extends T>, X> recovery)
      throws X {
    requireNonNull(failurePredicate, "failurePredicate");
    requireNonNull(recovery, "recovery");
    if (isFailed() && failurePredicate.test(failure())) {
      return widen(recovery.apply(failure()), "recovery returned null");
    }
    return this;
  }

  /**
   * Rethrows {@link #failure()} directly if this result is failed with an instance of {@code
   * failureClass}; otherwise returns {@code this}.
   */
  @CanIgnoreReturnValue
  default <E extends Throwable> Result<T> throwIf(Class<E> failureClass) throws E {
    requireNonNull(failureClass, "failureClass");
    if (isFailed() && failureClass.isInstance(failure())) {
      throw failureClass.cast(failure());
    }
    return this;
  }

  /**
   * Throws the exception produced by {@code exceptionTransform} if this result is failed with an
   * instance of {@code failureClass}; otherwise returns {@code this}.
   */
  @CanIgnoreReturnValue
  default <E extends Throwable, X extends Throwable> Result<T> throwIf(
      Class<E> failureClass, Function<? super E, ? extends X> exceptionTransform) throws X {
    requireNonNull(failureClass, "failureClass");
    requireNonNull(exceptionTransform, "exceptionTransform");
    if (isFailed() && failureClass.isInstance(failure())) {
      throw requireNonNull(
          exceptionTransform.apply(failureClass.cast(failure())),
          "exceptionTransform returned null");
    }
    return this;
  }

  /**
   * Throws the exception produced by {@code exceptionTransform} if this result is failed and
   * matches {@code failurePredicate}; otherwise returns {@code this}.
   */
  @CanIgnoreReturnValue
  default <X extends Throwable> Result<T> throwIf(
      Predicate<? super Throwable> failurePredicate,
      Function<? super Throwable, ? extends X> exceptionTransform)
      throws X {
    requireNonNull(failurePredicate, "failurePredicate");
    requireNonNull(exceptionTransform, "exceptionTransform");
    if (isFailed() && failurePredicate.test(failure())) {
      throw requireNonNull(exceptionTransform.apply(failure()), "exceptionTransform returned null");
    }
    return this;
  }

  /**
   * Returns {@link #value()} if successful, or throws {@link FailedTaskException#wrap(Throwable)}
   * wrapping {@link #failure()} if failed.
   */
  default T get() {
    if (isOk()) {
      return value();
    }
    throw FailedTaskException.wrap(failure());
  }

  /** Returns {@link #value()} if successful, or {@code defaultValue} if failed. */
  default T getOrDefault(T defaultValue) {
    return isOk() ? value() : defaultValue;
  }

  /**
   * Returns {@link #value()} if successful, or computes a fallback value from {@link #failure()}
   * using {@code fallback} if failed.
   */
  default <X extends Throwable> T getOrElse(Transform<? super Throwable, ? extends T, X> fallback)
      throws X {
    requireNonNull(fallback, "fallback");
    return isOk() ? value() : fallback.apply(failure());
  }

  /**
   * Returns {@link #value()} if successful, or throws the exception produced by {@code
   * exceptionTransform} from {@link #failure()} if failed.
   */
  default <X extends Throwable> T getOrThrow(
      Function<? super Throwable, ? extends X> exceptionTransform) throws X {
    requireNonNull(exceptionTransform, "exceptionTransform");
    if (isOk()) {
      return value();
    }
    throw requireNonNull(exceptionTransform.apply(failure()), "exceptionTransform returned null");
  }

  /**
   * Collapses both branches into a single value by applying {@code onSuccess} to {@link #value()}
   * if successful, or {@code onFailure} to {@link #failure()} if failed.
   */
  default <R extends @Nullable Object, X extends Throwable, Y extends Throwable> R fold(
      Transform<? super T, ? extends R, X> onSuccess,
      Transform<? super Throwable, ? extends R, Y> onFailure)
      throws X, Y {
    requireNonNull(onSuccess, "onSuccess");
    requireNonNull(onFailure, "onFailure");
    return isOk() ? onSuccess.apply(value()) : onFailure.apply(failure());
  }

  /** A successful {@link Result} carrying a value (which may be {@code null}). */
  record Ok<T extends @Nullable Object>(T value) implements Result<T> {
    @Override
    public boolean isOk() {
      return true;
    }

    @Override
    public Throwable failure() {
      throw new IllegalStateException("Result is not failed");
    }
  }

  /** A failed {@link Result} carrying a non-null {@link Throwable}. */
  record Failed<T extends @Nullable Object>(Throwable failure) implements Result<T> {
    public Failed {
      requireNonNull(failure, "failure");
    }

    @Override
    public boolean isOk() {
      return false;
    }

    @Override
    public T value() {
      throw new IllegalStateException("Result is not successful", failure);
    }

    /**
     * Returns {@link #failure()} wrapped via {@link FailedTaskException#wrap(Throwable)}.
     *
     * <p>Intended for fallback arms of exhaustive {@code switch} expressions over {@link Result},
     * matching {@link #get()}'s propagation contract: {@code case Result.Failed<?> f -> throw
     * f.asWrappedException();}.
     */
    public FailedTaskException asWrappedException() {
      return FailedTaskException.wrap(failure);
    }
  }
}
