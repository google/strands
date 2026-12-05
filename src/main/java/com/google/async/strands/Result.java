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

  /** Returns a {@link Result} that succeeded with the given {@code value} (which may be null). */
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
   * <p>Unlike a catch-all block, {@link InterruptedException} is never swallowed and is rethrown
   * directly so cooperative interruption is preserved.
   */
  static <T extends @Nullable Object> Result<T> runCatching(Task<T, ? extends Throwable> task)
      throws InterruptedException {
    requireNonNull(task);
    try {
      return ofValue(task.run());
    } catch (Throwable t) {
      if (t instanceof InterruptedException e) {
        throw e;
      }
      return ofFailure(t);
    }
  }

  /** Returns {@code true} if this result represents a successful outcome. */
  boolean isOk();

  /** Returns {@code true} if this result represents a failed outcome (including early stops). */
  boolean isFailed();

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
    requireNonNull(action);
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
    requireNonNull(action);
    if (isFailed()) {
      action.accept(failure());
    }
    return this;
  }

  /**
   * Transforms a successful value using {@code transform}, preserving a failure unchanged.
   */
  // Failed<T> holds no T value; casting a failed Result<T> to Result<R> is safe.
  @SuppressWarnings("unchecked")
  default <R extends @Nullable Object, X extends Throwable> Result<R> map(
      Transform<? super T, ? extends R, X> transform) throws X {
    requireNonNull(transform);
    return isOk() ? ofValue(transform.apply(value())) : (Result<R>) this;
  }

  /**
   * Transforms a successful value into a new {@link Result} using {@code transform}, preserving a
   * failure unchanged.
   */
  // Sealed Result is immutable/covariant and Failed<T> holds no T value; both casts are safe.
  @SuppressWarnings("unchecked")
  default <R extends @Nullable Object, X extends Throwable> Result<R> flatMap(
      Transform<? super T, ? extends Result<? extends R>, X> transform) throws X {
    requireNonNull(transform);
    return isOk() ? (Result<R>) requireNonNull(transform.apply(value())) : (Result<R>) this;
  }

  /**
   * Recovers any failure into a successful {@link Result} by applying {@code recovery} to {@link
   * #failure()}; returns {@code this} unchanged if successful.
   */
  default <X extends Throwable> Result<T> recover(
      Transform<? super Throwable, ? extends T, X> recovery) throws X {
    requireNonNull(recovery);
    return isFailed() ? ofValue(recovery.apply(failure())) : this;
  }

  /**
   * Recovers failures matching {@code failureClass} into a successful {@link Result} by applying
   * {@code recovery} to the matched exception; returns {@code this} unchanged if successful or if
   * the failure does not match.
   */
  default <E extends Throwable, X extends Throwable> Result<T> recover(
      Class<E> failureClass, Transform<? super E, ? extends T, X> recovery) throws X {
    requireNonNull(failureClass);
    requireNonNull(recovery);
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
    requireNonNull(failurePredicate);
    requireNonNull(recovery);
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
  // Sealed Result is immutable/covariant; widening Result<? extends T> to Result<T> is safe.
  @SuppressWarnings("unchecked")
  default <X extends Throwable> Result<T> flatRecover(
      Transform<? super Throwable, ? extends Result<? extends T>, X> recovery) throws X {
    requireNonNull(recovery);
    return isFailed() ? (Result<T>) requireNonNull(recovery.apply(failure())) : this;
  }

  /**
   * Recovers failures matching {@code failureClass} by incorporating the {@link Result} returned by
   * {@code recovery}; returns {@code this} unchanged if successful or if the failure does not
   * match.
   */
  // Sealed Result is immutable/covariant; widening Result<? extends T> to Result<T> is safe.
  @SuppressWarnings("unchecked")
  default <E extends Throwable, X extends Throwable> Result<T> flatRecover(
      Class<E> failureClass, Transform<? super E, ? extends Result<? extends T>, X> recovery)
      throws X {
    requireNonNull(failureClass);
    requireNonNull(recovery);
    if (isFailed() && failureClass.isInstance(failure())) {
      return (Result<T>) requireNonNull(recovery.apply(failureClass.cast(failure())));
    }
    return this;
  }

  /**
   * Recovers failures matching {@code failurePredicate} by incorporating the {@link Result}
   * returned by {@code recovery}; returns {@code this} unchanged if successful or if the predicate
   * does not match.
   */
  // Sealed Result is immutable/covariant; widening Result<? extends T> to Result<T> is safe.
  @SuppressWarnings("unchecked")
  default <X extends Throwable> Result<T> flatRecover(
      Predicate<? super Throwable> failurePredicate,
      Transform<? super Throwable, ? extends Result<? extends T>, X> recovery)
      throws X {
    requireNonNull(failurePredicate);
    requireNonNull(recovery);
    if (isFailed() && failurePredicate.test(failure())) {
      return (Result<T>) requireNonNull(recovery.apply(failure()));
    }
    return this;
  }

  /**
   * Rethrows {@link #failure()} directly if this result is failed with an instance of {@code
   * failureClass}; otherwise returns {@code this}.
   */
  @CanIgnoreReturnValue
  default <E extends Throwable> Result<T> throwIf(Class<E> failureClass) throws E {
    requireNonNull(failureClass);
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
    requireNonNull(failureClass);
    requireNonNull(exceptionTransform);
    if (isFailed() && failureClass.isInstance(failure())) {
      throw requireNonNull(exceptionTransform.apply(failureClass.cast(failure())));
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
    requireNonNull(failurePredicate);
    requireNonNull(exceptionTransform);
    if (isFailed() && failurePredicate.test(failure())) {
      throw requireNonNull(exceptionTransform.apply(failure()));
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
    requireNonNull(fallback);
    return isOk() ? value() : fallback.apply(failure());
  }

  /**
   * Returns {@link #value()} if successful, or throws the exception produced by {@code
   * exceptionTransform} from {@link #failure()} if failed.
   */
  default <X extends Throwable> T getOrThrow(
      Function<? super Throwable, ? extends X> exceptionTransform) throws X {
    requireNonNull(exceptionTransform);
    if (isOk()) {
      return value();
    }
    throw requireNonNull(exceptionTransform.apply(failure()));
  }

  /**
   * Collapses both branches into a single value by applying {@code onSuccess} to {@link #value()}
   * if successful, or {@code onFailure} to {@link #failure()} if failed.
   */
  default <R extends @Nullable Object, X extends Throwable, Y extends Throwable> R fold(
      Transform<? super T, ? extends R, X> onSuccess,
      Transform<? super Throwable, ? extends R, Y> onFailure)
      throws X, Y {
    requireNonNull(onSuccess);
    requireNonNull(onFailure);
    return isOk() ? onSuccess.apply(value()) : onFailure.apply(failure());
  }

  /** A successful {@link Result} carrying a value (which may be {@code null}). */
  record Ok<T extends @Nullable Object>(T value) implements Result<T> {
    @Override
    public boolean isOk() {
      return true;
    }

    @Override
    public boolean isFailed() {
      return false;
    }

    @Override
    public Throwable failure() {
      throw new IllegalStateException("Result is not failed");
    }
  }

  /** A failed {@link Result} carrying a non-null {@link Throwable}. */
  record Failed<T extends @Nullable Object>(Throwable failure) implements Result<T> {
    public Failed {
      requireNonNull(failure);
    }

    @Override
    public boolean isOk() {
      return false;
    }

    @Override
    public boolean isFailed() {
      return true;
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
