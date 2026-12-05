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

import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.Spliterator;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.BinaryOperator;
import java.util.function.Consumer;
import java.util.function.DoubleConsumer;
import java.util.function.Function;
import java.util.function.IntConsumer;
import java.util.function.IntFunction;
import java.util.function.LongConsumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.ToDoubleFunction;
import java.util.function.ToIntFunction;
import java.util.function.ToLongFunction;
import java.util.stream.Collector;
import java.util.stream.DoubleStream;
import java.util.stream.Gatherer;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;

/**
 * Delegating {@link Stream} wrapper enforcing strictly sequential evaluation across intermediate
 * object stream operations by synchronously throwing {@link UnsupportedOperationException} on
 * {@link #parallel()}.
 *
 * <p>Also supports an optional {@code preCloseCheck} invoked before {@code delegate.close()} (to
 * reject illegal self-close prior to mutating JDK stream pipeline state) and an optional {@code
 * ensureClosed} invoked after {@code delegate.close()} (so concurrent {@link #close()} calls all
 * observe full termination).
 */
final class SequentialOnlyStream<T extends @Nullable Object> implements Stream<T> {

  private static final String PARALLEL_UNSUPPORTED_MESSAGE =
      "Scoped streams do not support parallel execution.";

  private final Stream<T> delegate;
  private final @Nullable Runnable preCloseCheck;
  private final @Nullable Runnable ensureClosed;

  SequentialOnlyStream(
      Stream<T> delegate, @Nullable Runnable preCloseCheck, @Nullable Runnable ensureClosed) {
    this.delegate = requireNonNull(delegate).sequential();
    this.preCloseCheck = preCloseCheck;
    this.ensureClosed = ensureClosed;
  }

  // Intentional identity check to reuse wrapper when delegate returns this.
  @SuppressWarnings("ReferenceEquality")
  private Stream<T> wrapSelf(Stream<T> next) {
    return next == delegate ? this : new SequentialOnlyStream<>(next, preCloseCheck, ensureClosed);
  }

  private <R extends @Nullable Object> Stream<R> wrap(Stream<R> next) {
    return new SequentialOnlyStream<>(next, preCloseCheck, ensureClosed);
  }

  @Override
  public Stream<T> filter(Predicate<? super T> predicate) {
    return wrap(delegate.filter(predicate));
  }

  @Override
  public <R extends @Nullable Object> Stream<R> map(Function<? super T, ? extends R> mapper) {
    return wrap(delegate.map(mapper));
  }

  @Override
  public IntStream mapToInt(ToIntFunction<? super T> mapper) {
    return delegate.mapToInt(mapper);
  }

  @Override
  public LongStream mapToLong(ToLongFunction<? super T> mapper) {
    return delegate.mapToLong(mapper);
  }

  @Override
  public DoubleStream mapToDouble(ToDoubleFunction<? super T> mapper) {
    return delegate.mapToDouble(mapper);
  }

  @Override
  public <R extends @Nullable Object> Stream<R> flatMap(
      Function<? super T, ? extends @Nullable Stream<? extends R>> mapper) {
    return wrap(delegate.flatMap(mapper));
  }

  @Override
  public IntStream flatMapToInt(Function<? super T, ? extends @Nullable IntStream> mapper) {
    return delegate.flatMapToInt(mapper);
  }

  @Override
  public LongStream flatMapToLong(Function<? super T, ? extends @Nullable LongStream> mapper) {
    return delegate.flatMapToLong(mapper);
  }

  @Override
  public DoubleStream flatMapToDouble(
      Function<? super T, ? extends @Nullable DoubleStream> mapper) {
    return delegate.flatMapToDouble(mapper);
  }

  @Override
  public <R extends @Nullable Object> Stream<R> mapMulti(
      BiConsumer<? super T, ? super Consumer<R>> mapper) {
    return wrap(delegate.mapMulti(mapper));
  }

  @Override
  public IntStream mapMultiToInt(BiConsumer<? super T, ? super IntConsumer> mapper) {
    return delegate.mapMultiToInt(mapper);
  }

  @Override
  public LongStream mapMultiToLong(BiConsumer<? super T, ? super LongConsumer> mapper) {
    return delegate.mapMultiToLong(mapper);
  }

  @Override
  public DoubleStream mapMultiToDouble(BiConsumer<? super T, ? super DoubleConsumer> mapper) {
    return delegate.mapMultiToDouble(mapper);
  }

  @Override
  public Stream<T> distinct() {
    return wrap(delegate.distinct());
  }

  @Override
  public Stream<T> sorted() {
    return wrap(delegate.sorted());
  }

  @Override
  public Stream<T> sorted(Comparator<? super T> comparator) {
    return wrap(delegate.sorted(comparator));
  }

  @Override
  public Stream<T> peek(Consumer<? super T> action) {
    return wrap(delegate.peek(action));
  }

  @Override
  public Stream<T> limit(long maxSize) {
    return wrap(delegate.limit(maxSize));
  }

  @Override
  public Stream<T> skip(long n) {
    return wrap(delegate.skip(n));
  }

  @Override
  public Stream<T> takeWhile(Predicate<? super T> predicate) {
    return wrap(delegate.takeWhile(predicate));
  }

  @Override
  public Stream<T> dropWhile(Predicate<? super T> predicate) {
    return wrap(delegate.dropWhile(predicate));
  }

  @Override
  public <R extends @Nullable Object> Stream<R> gather(Gatherer<? super T, ?, R> gatherer) {
    return wrap(delegate.gather(gatherer));
  }

  @Override
  public void forEach(Consumer<? super T> action) {
    delegate.forEach(action);
  }

  @Override
  public void forEachOrdered(Consumer<? super T> action) {
    delegate.forEachOrdered(action);
  }

  // Checker Framework Stream.toArray() stub uses @PolyNull Object[], unexpressible in JSpecify.
  @SuppressWarnings("nullness")
  @Override
  public Object[] toArray() {
    return delegate.toArray();
  }

  @Override
  public <A extends @Nullable Object> A[] toArray(IntFunction<A[]> generator) {
    return delegate.toArray(generator);
  }

  @Override
  public T reduce(T identity, BinaryOperator<T> accumulator) {
    return delegate.reduce(identity, accumulator);
  }

  @Override
  public Optional<T> reduce(BinaryOperator<T> accumulator) {
    return delegate.reduce(accumulator);
  }

  @Override
  public <U extends @Nullable Object> U reduce(
      U identity, BiFunction<U, ? super T, U> accumulator, BinaryOperator<U> combiner) {
    return delegate.reduce(identity, accumulator, combiner);
  }

  @Override
  public <R extends @Nullable Object> R collect(
      Supplier<R> supplier, BiConsumer<R, ? super T> accumulator, BiConsumer<R, R> combiner) {
    return delegate.collect(supplier, accumulator, combiner);
  }

  @Override
  public <R extends @Nullable Object, A extends @Nullable Object> R collect(
      Collector<? super T, A, R> collector) {
    return delegate.collect(collector);
  }

  @Override
  public List<T> toList() {
    return delegate.toList();
  }

  @Override
  public Optional<T> min(Comparator<? super T> comparator) {
    return delegate.min(comparator);
  }

  @Override
  public Optional<T> max(Comparator<? super T> comparator) {
    return delegate.max(comparator);
  }

  @Override
  public long count() {
    return delegate.count();
  }

  @Override
  public boolean anyMatch(Predicate<? super T> predicate) {
    return delegate.anyMatch(predicate);
  }

  @Override
  public boolean allMatch(Predicate<? super T> predicate) {
    return delegate.allMatch(predicate);
  }

  @Override
  public boolean noneMatch(Predicate<? super T> predicate) {
    return delegate.noneMatch(predicate);
  }

  @Override
  public Optional<T> findFirst() {
    return delegate.findFirst();
  }

  @Override
  public Optional<T> findAny() {
    return delegate.findAny();
  }

  @Override
  public Iterator<T> iterator() {
    return delegate.iterator();
  }

  @Override
  public Spliterator<T> spliterator() {
    return delegate.spliterator();
  }

  @Override
  public boolean isParallel() {
    return false;
  }

  @Override
  public Stream<T> sequential() {
    return wrapSelf(delegate.sequential());
  }

  @Override
  public Stream<T> parallel() {
    throw new UnsupportedOperationException(PARALLEL_UNSUPPORTED_MESSAGE);
  }

  @Override
  public Stream<T> unordered() {
    return wrapSelf(delegate.unordered());
  }

  @Override
  public Stream<T> onClose(Runnable closeHandler) {
    return wrapSelf(delegate.onClose(closeHandler));
  }

  @Override
  public void close() {
    closeWithGuards(delegate::close, preCloseCheck, ensureClosed);
  }

  // Match Throwable.addSuppressed identity check to avoid self-suppression.
  @SuppressWarnings("ReferenceEquality")
  private static void closeWithGuards(
      Runnable delegateClose, @Nullable Runnable preCloseCheck, @Nullable Runnable ensureClosed) {
    if (preCloseCheck != null) {
      preCloseCheck.run();
    }
    Throwable primary = null;
    try {
      delegateClose.run();
    } catch (Throwable t) {
      primary = t;
      throw t;
    } finally {
      if (ensureClosed != null) {
        if (primary != null) {
          try {
            ensureClosed.run();
          } catch (Throwable secondary) {
            if (secondary != primary) {
              primary.addSuppressed(secondary);
            }
          }
        } else {
          ensureClosed.run();
        }
      }
    }
  }
}
