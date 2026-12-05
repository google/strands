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
import java.util.DoubleSummaryStatistics;
import java.util.IntSummaryStatistics;
import java.util.Iterator;
import java.util.List;
import java.util.LongSummaryStatistics;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.PrimitiveIterator;
import java.util.Spliterator;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.BinaryOperator;
import java.util.function.Consumer;
import java.util.function.DoubleBinaryOperator;
import java.util.function.DoubleConsumer;
import java.util.function.DoubleFunction;
import java.util.function.DoublePredicate;
import java.util.function.DoubleToIntFunction;
import java.util.function.DoubleToLongFunction;
import java.util.function.DoubleUnaryOperator;
import java.util.function.Function;
import java.util.function.IntBinaryOperator;
import java.util.function.IntConsumer;
import java.util.function.IntFunction;
import java.util.function.IntPredicate;
import java.util.function.IntToDoubleFunction;
import java.util.function.IntToLongFunction;
import java.util.function.IntUnaryOperator;
import java.util.function.LongBinaryOperator;
import java.util.function.LongConsumer;
import java.util.function.LongFunction;
import java.util.function.LongPredicate;
import java.util.function.LongToDoubleFunction;
import java.util.function.LongToIntFunction;
import java.util.function.LongUnaryOperator;
import java.util.function.ObjDoubleConsumer;
import java.util.function.ObjIntConsumer;
import java.util.function.ObjLongConsumer;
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
 * Delegating {@link Stream} wrapper enforcing strictly sequential evaluation across all
 * intermediate object and primitive stream operations by synchronously throwing {@link
 * UnsupportedOperationException} on {@link #parallel()}.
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

  private IntStream wrapInt(IntStream next) {
    return new SequentialOnlyIntStream(next, preCloseCheck, ensureClosed);
  }

  private LongStream wrapLong(LongStream next) {
    return new SequentialOnlyLongStream(next, preCloseCheck, ensureClosed);
  }

  private DoubleStream wrapDouble(DoubleStream next) {
    return new SequentialOnlyDoubleStream(next, preCloseCheck, ensureClosed);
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
    return wrapInt(delegate.mapToInt(mapper));
  }

  @Override
  public LongStream mapToLong(ToLongFunction<? super T> mapper) {
    return wrapLong(delegate.mapToLong(mapper));
  }

  @Override
  public DoubleStream mapToDouble(ToDoubleFunction<? super T> mapper) {
    return wrapDouble(delegate.mapToDouble(mapper));
  }

  @Override
  public <R extends @Nullable Object> Stream<R> flatMap(
      Function<? super T, ? extends @Nullable Stream<? extends R>> mapper) {
    return wrap(delegate.flatMap(mapper));
  }

  @Override
  public IntStream flatMapToInt(Function<? super T, ? extends @Nullable IntStream> mapper) {
    return wrapInt(delegate.flatMapToInt(mapper));
  }

  @Override
  public LongStream flatMapToLong(Function<? super T, ? extends @Nullable LongStream> mapper) {
    return wrapLong(delegate.flatMapToLong(mapper));
  }

  @Override
  public DoubleStream flatMapToDouble(
      Function<? super T, ? extends @Nullable DoubleStream> mapper) {
    return wrapDouble(delegate.flatMapToDouble(mapper));
  }

  @Override
  public <R extends @Nullable Object> Stream<R> mapMulti(
      BiConsumer<? super T, ? super Consumer<R>> mapper) {
    return wrap(delegate.mapMulti(mapper));
  }

  @Override
  public IntStream mapMultiToInt(BiConsumer<? super T, ? super IntConsumer> mapper) {
    return wrapInt(delegate.mapMultiToInt(mapper));
  }

  @Override
  public LongStream mapMultiToLong(BiConsumer<? super T, ? super LongConsumer> mapper) {
    return wrapLong(delegate.mapMultiToLong(mapper));
  }

  @Override
  public DoubleStream mapMultiToDouble(BiConsumer<? super T, ? super DoubleConsumer> mapper) {
    return wrapDouble(delegate.mapMultiToDouble(mapper));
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

  private static final class SequentialOnlyIntStream implements IntStream {

    private final IntStream delegate;
    private final @Nullable Runnable preCloseCheck;
    private final @Nullable Runnable ensureClosed;

    SequentialOnlyIntStream(
        IntStream delegate, @Nullable Runnable preCloseCheck, @Nullable Runnable ensureClosed) {
      this.delegate = requireNonNull(delegate).sequential();
      this.preCloseCheck = preCloseCheck;
      this.ensureClosed = ensureClosed;
    }

    // Intentional identity check to reuse wrapper when delegate returns this.
    @SuppressWarnings("ReferenceEquality")
    private IntStream wrapSelf(IntStream next) {
      return next == delegate
          ? this
          : new SequentialOnlyIntStream(next, preCloseCheck, ensureClosed);
    }

    private IntStream wrap(IntStream next) {
      return new SequentialOnlyIntStream(next, preCloseCheck, ensureClosed);
    }

    @Override
    public IntStream filter(IntPredicate predicate) {
      return wrap(delegate.filter(predicate));
    }

    @Override
    public IntStream map(IntUnaryOperator mapper) {
      return wrap(delegate.map(mapper));
    }

    @Override
    public <U extends @Nullable Object> Stream<U> mapToObj(IntFunction<? extends U> mapper) {
      return new SequentialOnlyStream<>(delegate.mapToObj(mapper), preCloseCheck, ensureClosed);
    }

    @Override
    public LongStream mapToLong(IntToLongFunction mapper) {
      return new SequentialOnlyLongStream(delegate.mapToLong(mapper), preCloseCheck, ensureClosed);
    }

    @Override
    public DoubleStream mapToDouble(IntToDoubleFunction mapper) {
      return new SequentialOnlyDoubleStream(
          delegate.mapToDouble(mapper), preCloseCheck, ensureClosed);
    }

    @Override
    public IntStream flatMap(IntFunction<? extends IntStream> mapper) {
      return wrap(delegate.flatMap(mapper));
    }

    @Override
    public IntStream mapMulti(IntMapMultiConsumer mapper) {
      return wrap(delegate.mapMulti(mapper));
    }

    @Override
    public IntStream distinct() {
      return wrap(delegate.distinct());
    }

    @Override
    public IntStream sorted() {
      return wrap(delegate.sorted());
    }

    @Override
    public IntStream peek(IntConsumer action) {
      return wrap(delegate.peek(action));
    }

    @Override
    public IntStream limit(long maxSize) {
      return wrap(delegate.limit(maxSize));
    }

    @Override
    public IntStream skip(long n) {
      return wrap(delegate.skip(n));
    }

    @Override
    public IntStream takeWhile(IntPredicate predicate) {
      return wrap(delegate.takeWhile(predicate));
    }

    @Override
    public IntStream dropWhile(IntPredicate predicate) {
      return wrap(delegate.dropWhile(predicate));
    }

    @Override
    public void forEach(IntConsumer action) {
      delegate.forEach(action);
    }

    @Override
    public void forEachOrdered(IntConsumer action) {
      delegate.forEachOrdered(action);
    }

    @Override
    public int[] toArray() {
      return delegate.toArray();
    }

    @Override
    public int reduce(int identity, IntBinaryOperator op) {
      return delegate.reduce(identity, op);
    }

    @Override
    public OptionalInt reduce(IntBinaryOperator op) {
      return delegate.reduce(op);
    }

    @Override
    public <R extends @Nullable Object> R collect(
        Supplier<R> supplier, ObjIntConsumer<R> accumulator, BiConsumer<R, R> combiner) {
      return delegate.collect(supplier, accumulator, combiner);
    }

    @Override
    public int sum() {
      return delegate.sum();
    }

    @Override
    public OptionalInt min() {
      return delegate.min();
    }

    @Override
    public OptionalInt max() {
      return delegate.max();
    }

    @Override
    public long count() {
      return delegate.count();
    }

    @Override
    public OptionalDouble average() {
      return delegate.average();
    }

    @Override
    public IntSummaryStatistics summaryStatistics() {
      return delegate.summaryStatistics();
    }

    @Override
    public boolean anyMatch(IntPredicate predicate) {
      return delegate.anyMatch(predicate);
    }

    @Override
    public boolean allMatch(IntPredicate predicate) {
      return delegate.allMatch(predicate);
    }

    @Override
    public boolean noneMatch(IntPredicate predicate) {
      return delegate.noneMatch(predicate);
    }

    @Override
    public OptionalInt findFirst() {
      return delegate.findFirst();
    }

    @Override
    public OptionalInt findAny() {
      return delegate.findAny();
    }

    @Override
    public LongStream asLongStream() {
      return new SequentialOnlyLongStream(delegate.asLongStream(), preCloseCheck, ensureClosed);
    }

    @Override
    public DoubleStream asDoubleStream() {
      return new SequentialOnlyDoubleStream(delegate.asDoubleStream(), preCloseCheck, ensureClosed);
    }

    @Override
    public Stream<Integer> boxed() {
      return new SequentialOnlyStream<>(delegate.boxed(), preCloseCheck, ensureClosed);
    }

    @Override
    public IntStream sequential() {
      return wrapSelf(delegate.sequential());
    }

    @Override
    public IntStream parallel() {
      throw new UnsupportedOperationException(PARALLEL_UNSUPPORTED_MESSAGE);
    }

    @Override
    public PrimitiveIterator.OfInt iterator() {
      return delegate.iterator();
    }

    @Override
    public Spliterator.OfInt spliterator() {
      return delegate.spliterator();
    }

    @Override
    public boolean isParallel() {
      return false;
    }

    @Override
    public IntStream unordered() {
      return wrapSelf(delegate.unordered());
    }

    @Override
    public IntStream onClose(Runnable closeHandler) {
      return wrapSelf(delegate.onClose(closeHandler));
    }

    @Override
    public void close() {
      closeWithGuards(delegate::close, preCloseCheck, ensureClosed);
    }
  }

  private static final class SequentialOnlyLongStream implements LongStream {

    private final LongStream delegate;
    private final @Nullable Runnable preCloseCheck;
    private final @Nullable Runnable ensureClosed;

    SequentialOnlyLongStream(
        LongStream delegate, @Nullable Runnable preCloseCheck, @Nullable Runnable ensureClosed) {
      this.delegate = requireNonNull(delegate).sequential();
      this.preCloseCheck = preCloseCheck;
      this.ensureClosed = ensureClosed;
    }

    // Intentional identity check to reuse wrapper when delegate returns this.
    @SuppressWarnings("ReferenceEquality")
    private LongStream wrapSelf(LongStream next) {
      return next == delegate
          ? this
          : new SequentialOnlyLongStream(next, preCloseCheck, ensureClosed);
    }

    private LongStream wrap(LongStream next) {
      return new SequentialOnlyLongStream(next, preCloseCheck, ensureClosed);
    }

    @Override
    public LongStream filter(LongPredicate predicate) {
      return wrap(delegate.filter(predicate));
    }

    @Override
    public LongStream map(LongUnaryOperator mapper) {
      return wrap(delegate.map(mapper));
    }

    @Override
    public <U extends @Nullable Object> Stream<U> mapToObj(LongFunction<? extends U> mapper) {
      return new SequentialOnlyStream<>(delegate.mapToObj(mapper), preCloseCheck, ensureClosed);
    }

    @Override
    public IntStream mapToInt(LongToIntFunction mapper) {
      return new SequentialOnlyIntStream(delegate.mapToInt(mapper), preCloseCheck, ensureClosed);
    }

    @Override
    public DoubleStream mapToDouble(LongToDoubleFunction mapper) {
      return new SequentialOnlyDoubleStream(
          delegate.mapToDouble(mapper), preCloseCheck, ensureClosed);
    }

    @Override
    public LongStream flatMap(LongFunction<? extends LongStream> mapper) {
      return wrap(delegate.flatMap(mapper));
    }

    @Override
    public LongStream mapMulti(LongMapMultiConsumer mapper) {
      return wrap(delegate.mapMulti(mapper));
    }

    @Override
    public LongStream distinct() {
      return wrap(delegate.distinct());
    }

    @Override
    public LongStream sorted() {
      return wrap(delegate.sorted());
    }

    @Override
    public LongStream peek(LongConsumer action) {
      return wrap(delegate.peek(action));
    }

    @Override
    public LongStream limit(long maxSize) {
      return wrap(delegate.limit(maxSize));
    }

    @Override
    public LongStream skip(long n) {
      return wrap(delegate.skip(n));
    }

    @Override
    public LongStream takeWhile(LongPredicate predicate) {
      return wrap(delegate.takeWhile(predicate));
    }

    @Override
    public LongStream dropWhile(LongPredicate predicate) {
      return wrap(delegate.dropWhile(predicate));
    }

    @Override
    public void forEach(LongConsumer action) {
      delegate.forEach(action);
    }

    @Override
    public void forEachOrdered(LongConsumer action) {
      delegate.forEachOrdered(action);
    }

    @Override
    public long[] toArray() {
      return delegate.toArray();
    }

    @Override
    public long reduce(long identity, LongBinaryOperator op) {
      return delegate.reduce(identity, op);
    }

    @Override
    public OptionalLong reduce(LongBinaryOperator op) {
      return delegate.reduce(op);
    }

    @Override
    public <R extends @Nullable Object> R collect(
        Supplier<R> supplier, ObjLongConsumer<R> accumulator, BiConsumer<R, R> combiner) {
      return delegate.collect(supplier, accumulator, combiner);
    }

    @Override
    public long sum() {
      return delegate.sum();
    }

    @Override
    public OptionalLong min() {
      return delegate.min();
    }

    @Override
    public OptionalLong max() {
      return delegate.max();
    }

    @Override
    public long count() {
      return delegate.count();
    }

    @Override
    public OptionalDouble average() {
      return delegate.average();
    }

    @Override
    public LongSummaryStatistics summaryStatistics() {
      return delegate.summaryStatistics();
    }

    @Override
    public boolean anyMatch(LongPredicate predicate) {
      return delegate.anyMatch(predicate);
    }

    @Override
    public boolean allMatch(LongPredicate predicate) {
      return delegate.allMatch(predicate);
    }

    @Override
    public boolean noneMatch(LongPredicate predicate) {
      return delegate.noneMatch(predicate);
    }

    @Override
    public OptionalLong findFirst() {
      return delegate.findFirst();
    }

    @Override
    public OptionalLong findAny() {
      return delegate.findAny();
    }

    @Override
    public DoubleStream asDoubleStream() {
      return new SequentialOnlyDoubleStream(delegate.asDoubleStream(), preCloseCheck, ensureClosed);
    }

    @Override
    public Stream<Long> boxed() {
      return new SequentialOnlyStream<>(delegate.boxed(), preCloseCheck, ensureClosed);
    }

    @Override
    public LongStream sequential() {
      return wrapSelf(delegate.sequential());
    }

    @Override
    public LongStream parallel() {
      throw new UnsupportedOperationException(PARALLEL_UNSUPPORTED_MESSAGE);
    }

    @Override
    public PrimitiveIterator.OfLong iterator() {
      return delegate.iterator();
    }

    @Override
    public Spliterator.OfLong spliterator() {
      return delegate.spliterator();
    }

    @Override
    public boolean isParallel() {
      return false;
    }

    @Override
    public LongStream unordered() {
      return wrapSelf(delegate.unordered());
    }

    @Override
    public LongStream onClose(Runnable closeHandler) {
      return wrapSelf(delegate.onClose(closeHandler));
    }

    @Override
    public void close() {
      closeWithGuards(delegate::close, preCloseCheck, ensureClosed);
    }
  }

  private static final class SequentialOnlyDoubleStream implements DoubleStream {

    private final DoubleStream delegate;
    private final @Nullable Runnable preCloseCheck;
    private final @Nullable Runnable ensureClosed;

    SequentialOnlyDoubleStream(
        DoubleStream delegate, @Nullable Runnable preCloseCheck, @Nullable Runnable ensureClosed) {
      this.delegate = requireNonNull(delegate).sequential();
      this.preCloseCheck = preCloseCheck;
      this.ensureClosed = ensureClosed;
    }

    // Intentional identity check to reuse wrapper when delegate returns this.
    @SuppressWarnings("ReferenceEquality")
    private DoubleStream wrapSelf(DoubleStream next) {
      return next == delegate
          ? this
          : new SequentialOnlyDoubleStream(next, preCloseCheck, ensureClosed);
    }

    private DoubleStream wrap(DoubleStream next) {
      return new SequentialOnlyDoubleStream(next, preCloseCheck, ensureClosed);
    }

    @Override
    public DoubleStream filter(DoublePredicate predicate) {
      return wrap(delegate.filter(predicate));
    }

    @Override
    public DoubleStream map(DoubleUnaryOperator mapper) {
      return wrap(delegate.map(mapper));
    }

    @Override
    public <U extends @Nullable Object> Stream<U> mapToObj(DoubleFunction<? extends U> mapper) {
      return new SequentialOnlyStream<>(delegate.mapToObj(mapper), preCloseCheck, ensureClosed);
    }

    @Override
    public IntStream mapToInt(DoubleToIntFunction mapper) {
      return new SequentialOnlyIntStream(delegate.mapToInt(mapper), preCloseCheck, ensureClosed);
    }

    @Override
    public LongStream mapToLong(DoubleToLongFunction mapper) {
      return new SequentialOnlyLongStream(delegate.mapToLong(mapper), preCloseCheck, ensureClosed);
    }

    @Override
    public DoubleStream flatMap(DoubleFunction<? extends DoubleStream> mapper) {
      return wrap(delegate.flatMap(mapper));
    }

    @Override
    public DoubleStream mapMulti(DoubleMapMultiConsumer mapper) {
      return wrap(delegate.mapMulti(mapper));
    }

    @Override
    public DoubleStream distinct() {
      return wrap(delegate.distinct());
    }

    @Override
    public DoubleStream sorted() {
      return wrap(delegate.sorted());
    }

    @Override
    public DoubleStream peek(DoubleConsumer action) {
      return wrap(delegate.peek(action));
    }

    @Override
    public DoubleStream limit(long maxSize) {
      return wrap(delegate.limit(maxSize));
    }

    @Override
    public DoubleStream skip(long n) {
      return wrap(delegate.skip(n));
    }

    @Override
    public DoubleStream takeWhile(DoublePredicate predicate) {
      return wrap(delegate.takeWhile(predicate));
    }

    @Override
    public DoubleStream dropWhile(DoublePredicate predicate) {
      return wrap(delegate.dropWhile(predicate));
    }

    @Override
    public void forEach(DoubleConsumer action) {
      delegate.forEach(action);
    }

    @Override
    public void forEachOrdered(DoubleConsumer action) {
      delegate.forEachOrdered(action);
    }

    @Override
    public double[] toArray() {
      return delegate.toArray();
    }

    @Override
    public double reduce(double identity, DoubleBinaryOperator op) {
      return delegate.reduce(identity, op);
    }

    @Override
    public OptionalDouble reduce(DoubleBinaryOperator op) {
      return delegate.reduce(op);
    }

    @Override
    public <R extends @Nullable Object> R collect(
        Supplier<R> supplier, ObjDoubleConsumer<R> accumulator, BiConsumer<R, R> combiner) {
      return delegate.collect(supplier, accumulator, combiner);
    }

    @Override
    public double sum() {
      return delegate.sum();
    }

    @Override
    public OptionalDouble min() {
      return delegate.min();
    }

    @Override
    public OptionalDouble max() {
      return delegate.max();
    }

    @Override
    public long count() {
      return delegate.count();
    }

    @Override
    public OptionalDouble average() {
      return delegate.average();
    }

    @Override
    public DoubleSummaryStatistics summaryStatistics() {
      return delegate.summaryStatistics();
    }

    @Override
    public boolean anyMatch(DoublePredicate predicate) {
      return delegate.anyMatch(predicate);
    }

    @Override
    public boolean allMatch(DoublePredicate predicate) {
      return delegate.allMatch(predicate);
    }

    @Override
    public boolean noneMatch(DoublePredicate predicate) {
      return delegate.noneMatch(predicate);
    }

    @Override
    public OptionalDouble findFirst() {
      return delegate.findFirst();
    }

    @Override
    public OptionalDouble findAny() {
      return delegate.findAny();
    }

    @Override
    public Stream<Double> boxed() {
      return new SequentialOnlyStream<>(delegate.boxed(), preCloseCheck, ensureClosed);
    }

    @Override
    public DoubleStream sequential() {
      return wrapSelf(delegate.sequential());
    }

    @Override
    public DoubleStream parallel() {
      throw new UnsupportedOperationException(PARALLEL_UNSUPPORTED_MESSAGE);
    }

    @Override
    public PrimitiveIterator.OfDouble iterator() {
      return delegate.iterator();
    }

    @Override
    public Spliterator.OfDouble spliterator() {
      return delegate.spliterator();
    }

    @Override
    public boolean isParallel() {
      return false;
    }

    @Override
    public DoubleStream unordered() {
      return wrapSelf(delegate.unordered());
    }

    @Override
    public DoubleStream onClose(Runnable closeHandler) {
      return wrapSelf(delegate.onClose(closeHandler));
    }

    @Override
    public void close() {
      closeWithGuards(delegate::close, preCloseCheck, ensureClosed);
    }
  }
}
