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
import java.util.stream.StreamSupport;
import org.jspecify.annotations.Nullable;

/**
 * Delegating {@link Stream} wrapper enforcing strictly sequential evaluation across all
 * intermediate object and primitive stream operations by synchronously throwing {@link
 * UnsupportedOperationException} on {@link #parallel()}.
 *
 * <p>Backed directly by a {@link Spliterator} (wrapped in a sequential JDK stream via {@link
 * StreamSupport#stream(Spliterator, boolean)}) and a pipeline-shared {@link CloseState} that owns
 * all {@link #onClose(Runnable)} handlers and optional {@code preCloseCheck} validation. Because
 * {@link #close()} never mutates OpenJDK {@code AbstractPipeline} fields, concurrent {@link
 * #close()} calls never race with in-flight terminal operations or lazy derived-stage spliterators,
 * concurrent closers wait uninterruptibly for full teardown completion, and post-close operations
 * on any stage fail fast with {@link IllegalStateException}.
 */
final class SequentialOnlyStream<T extends @Nullable Object>
    extends AbstractSequentialStream<T, Stream<T>> implements Stream<T> {

  /**
   * Creates a sequential-only stream backed by {@code sourceSpliterator}.
   *
   * <p>Because {@link #close()} does not mutate OpenJDK {@code AbstractPipeline} fields (avoiding
   * races with active traversals and lazy derived-stage spliterators), callers supplying {@code
   * sourceSpliterator} are responsible for releasing any heavy retained backing state inside {@code
   * onClose} while keeping any lightweight state required for post-close scope-visibility or
   * self-close checks.
   */
  SequentialOnlyStream(
      Spliterator<T> sourceSpliterator,
      @Nullable Runnable onClose,
      @Nullable Runnable preCloseCheck) {
    super(
        StreamSupport.stream(
            requireNonNull(sourceSpliterator, "sourceSpliterator"), /* parallel= */ false),
        new CloseState(onClose, preCloseCheck),
        (sourceSpliterator.characteristics() & Spliterator.ORDERED) != 0);
  }

  SequentialOnlyStream(Stream<T> delegate, CloseState closeState, boolean ordered) {
    super(delegate, closeState, ordered);
  }

  static IntStream wrapInt(IntStream delegate, CloseState closeState, boolean ordered) {
    return new SequentialOnlyIntStream(delegate, closeState, ordered);
  }

  static LongStream wrapLong(LongStream delegate, CloseState closeState, boolean ordered) {
    return new SequentialOnlyLongStream(delegate, closeState, ordered);
  }

  static DoubleStream wrapDouble(DoubleStream delegate, CloseState closeState, boolean ordered) {
    return new SequentialOnlyDoubleStream(delegate, closeState, ordered);
  }

  @Override
  Stream<T> self() {
    return this;
  }

  @Override
  Stream<T> wrap(Stream<T> next, boolean nextOrdered) {
    return new SequentialOnlyStream<>(next, closeState, nextOrdered);
  }

  private <R extends @Nullable Object> Stream<R> wrapTyped(Stream<R> next) {
    return wrapObject(next);
  }

  @Override
  public Stream<T> filter(Predicate<? super T> predicate) {
    requireNonNull(predicate, "predicate");
    return wrap(claimDelegate().filter(predicate));
  }

  @Override
  public <R extends @Nullable Object> Stream<R> map(Function<? super T, ? extends R> mapper) {
    requireNonNull(mapper, "mapper");
    return wrapTyped(claimDelegate().map(mapper));
  }

  @Override
  public IntStream mapToInt(ToIntFunction<? super T> mapper) {
    requireNonNull(mapper, "mapper");
    return wrapInt(claimDelegate().mapToInt(mapper));
  }

  @Override
  public LongStream mapToLong(ToLongFunction<? super T> mapper) {
    requireNonNull(mapper, "mapper");
    return wrapLong(claimDelegate().mapToLong(mapper));
  }

  @Override
  public DoubleStream mapToDouble(ToDoubleFunction<? super T> mapper) {
    requireNonNull(mapper, "mapper");
    return wrapDouble(claimDelegate().mapToDouble(mapper));
  }

  @Override
  public <R extends @Nullable Object> Stream<R> flatMap(
      Function<? super T, ? extends @Nullable Stream<? extends R>> mapper) {
    requireNonNull(mapper, "mapper");
    return wrapTyped(claimDelegate().flatMap(mapper));
  }

  @Override
  public IntStream flatMapToInt(Function<? super T, ? extends @Nullable IntStream> mapper) {
    requireNonNull(mapper, "mapper");
    return wrapInt(claimDelegate().flatMapToInt(mapper));
  }

  @Override
  public LongStream flatMapToLong(Function<? super T, ? extends @Nullable LongStream> mapper) {
    requireNonNull(mapper, "mapper");
    return wrapLong(claimDelegate().flatMapToLong(mapper));
  }

  @Override
  public DoubleStream flatMapToDouble(
      Function<? super T, ? extends @Nullable DoubleStream> mapper) {
    requireNonNull(mapper, "mapper");
    return wrapDouble(claimDelegate().flatMapToDouble(mapper));
  }

  @Override
  public <R extends @Nullable Object> Stream<R> mapMulti(
      BiConsumer<? super T, ? super Consumer<R>> mapper) {
    requireNonNull(mapper, "mapper");
    return wrapTyped(claimDelegate().mapMulti(mapper));
  }

  @Override
  public IntStream mapMultiToInt(BiConsumer<? super T, ? super IntConsumer> mapper) {
    requireNonNull(mapper, "mapper");
    return wrapInt(claimDelegate().mapMultiToInt(mapper));
  }

  @Override
  public LongStream mapMultiToLong(BiConsumer<? super T, ? super LongConsumer> mapper) {
    requireNonNull(mapper, "mapper");
    return wrapLong(claimDelegate().mapMultiToLong(mapper));
  }

  @Override
  public DoubleStream mapMultiToDouble(BiConsumer<? super T, ? super DoubleConsumer> mapper) {
    requireNonNull(mapper, "mapper");
    return wrapDouble(claimDelegate().mapMultiToDouble(mapper));
  }

  @Override
  public Stream<T> distinct() {
    return wrap(claimDelegate().distinct());
  }

  @Override
  public Stream<T> sorted() {
    return wrap(claimDelegate().sorted(), /* nextOrdered= */ true);
  }

  @Override
  public Stream<T> sorted(Comparator<? super T> comparator) {
    requireNonNull(comparator, "comparator");
    return wrap(claimDelegate().sorted(comparator), /* nextOrdered= */ true);
  }

  @Override
  public Stream<T> peek(Consumer<? super T> action) {
    requireNonNull(action, "action");
    return wrap(claimDelegate().peek(action));
  }

  @Override
  public Stream<T> limit(long maxSize) {
    checkNonNegative(maxSize);
    return wrap(claimDelegate().limit(maxSize));
  }

  @Override
  public Stream<T> skip(long n) {
    checkNonNegative(n);
    if (n == 0) {
      return requireOpenAndUnlinked();
    }
    return wrap(claimDelegate().skip(n));
  }

  @Override
  public Stream<T> takeWhile(Predicate<? super T> predicate) {
    requireNonNull(predicate, "predicate");
    return wrap(claimDelegate().takeWhile(predicate));
  }

  @Override
  public Stream<T> dropWhile(Predicate<? super T> predicate) {
    requireNonNull(predicate, "predicate");
    return wrap(claimDelegate().dropWhile(predicate));
  }

  @Override
  public <R extends @Nullable Object> Stream<R> gather(Gatherer<? super T, ?, R> gatherer) {
    requireNonNull(gatherer, "gatherer");
    return wrapTyped(claimDelegate().gather(gatherer));
  }

  @Override
  public void forEach(Consumer<? super T> action) {
    requireNonNull(action, "action");
    claimDelegate().forEach(action);
  }

  @Override
  public void forEachOrdered(Consumer<? super T> action) {
    requireNonNull(action, "action");
    claimDelegate().forEachOrdered(action);
  }

  // Checker Framework Stream.toArray() stub uses @PolyNull Object[], unexpressible in JSpecify.
  @SuppressWarnings("nullness")
  @Override
  public @Nullable Object[] toArray() {
    return claimDelegate().toArray();
  }

  @Override
  public <A extends @Nullable Object> A[] toArray(IntFunction<A[]> generator) {
    requireNonNull(generator, "generator");
    return claimDelegate().toArray(generator);
  }

  @Override
  public T reduce(T identity, BinaryOperator<T> accumulator) {
    requireNonNull(accumulator, "accumulator");
    return claimDelegate().reduce(identity, accumulator);
  }

  @Override
  public Optional<T> reduce(BinaryOperator<T> accumulator) {
    requireNonNull(accumulator, "accumulator");
    return claimDelegate().reduce(accumulator);
  }

  @Override
  public <U extends @Nullable Object> U reduce(
      U identity, BiFunction<U, ? super T, U> accumulator, BinaryOperator<U> combiner) {
    requireNonNull(accumulator, "accumulator");
    requireNonNull(combiner, "combiner");
    return claimDelegate().reduce(identity, accumulator, combiner);
  }

  @Override
  public <R extends @Nullable Object> R collect(
      Supplier<R> supplier, BiConsumer<R, ? super T> accumulator, BiConsumer<R, R> combiner) {
    requireNonNull(supplier, "supplier");
    requireNonNull(accumulator, "accumulator");
    requireNonNull(combiner, "combiner");
    return claimDelegate().collect(supplier, accumulator, combiner);
  }

  @Override
  public <R extends @Nullable Object, A extends @Nullable Object> R collect(
      Collector<? super T, A, R> collector) {
    requireNonNull(collector, "collector");
    return claimDelegate().collect(collector);
  }

  @Override
  public List<T> toList() {
    return claimDelegate().toList();
  }

  @Override
  public Optional<T> min(Comparator<? super T> comparator) {
    requireNonNull(comparator, "comparator");
    return claimDelegate().min(comparator);
  }

  @Override
  public Optional<T> max(Comparator<? super T> comparator) {
    requireNonNull(comparator, "comparator");
    return claimDelegate().max(comparator);
  }

  @Override
  public long count() {
    return claimDelegate().count();
  }

  @Override
  public boolean anyMatch(Predicate<? super T> predicate) {
    requireNonNull(predicate, "predicate");
    return claimDelegate().anyMatch(predicate);
  }

  @Override
  public boolean allMatch(Predicate<? super T> predicate) {
    requireNonNull(predicate, "predicate");
    return claimDelegate().allMatch(predicate);
  }

  @Override
  public boolean noneMatch(Predicate<? super T> predicate) {
    requireNonNull(predicate, "predicate");
    return claimDelegate().noneMatch(predicate);
  }

  @Override
  public Optional<T> findFirst() {
    return claimDelegate().findFirst();
  }

  @Override
  public Optional<T> findAny() {
    return claimDelegate().findAny();
  }

  @Override
  public Iterator<T> iterator() {
    return claimDelegate().iterator();
  }

  @Override
  public Spliterator<T> spliterator() {
    return new NonSplittingSpliterator<>(claimDelegate().spliterator());
  }

  private static final class NonSplittingSpliterator<T extends @Nullable Object>
      implements Spliterator<T> {
    private final Spliterator<T> delegate;

    NonSplittingSpliterator(Spliterator<T> delegate) {
      this.delegate = delegate;
    }

    @Override
    public boolean tryAdvance(Consumer<? super T> action) {
      requireNonNull(action, "action");
      return delegate.tryAdvance(action);
    }

    @Override
    public void forEachRemaining(Consumer<? super T> action) {
      requireNonNull(action, "action");
      delegate.forEachRemaining(action);
    }

    @Override
    public @Nullable Spliterator<T> trySplit() {
      return null;
    }

    @Override
    public long estimateSize() {
      return delegate.estimateSize();
    }

    @Override
    public long getExactSizeIfKnown() {
      return delegate.getExactSizeIfKnown();
    }

    @Override
    public int characteristics() {
      return delegate.characteristics() & ~Spliterator.SUBSIZED;
    }

    @Override
    public @Nullable Comparator<? super T> getComparator() {
      return delegate.getComparator();
    }
  }

  private static final class NonSplittingOfInt implements Spliterator.OfInt {
    private final Spliterator.OfInt delegate;

    NonSplittingOfInt(Spliterator.OfInt delegate) {
      this.delegate = delegate;
    }

    @Override
    public Spliterator.@Nullable OfInt trySplit() {
      return null;
    }

    @Override
    public boolean tryAdvance(IntConsumer action) {
      requireNonNull(action, "action");
      return delegate.tryAdvance(action);
    }

    @Override
    public boolean tryAdvance(Consumer<? super Integer> action) {
      requireNonNull(action, "action");
      return delegate.tryAdvance(action);
    }

    @Override
    public void forEachRemaining(IntConsumer action) {
      requireNonNull(action, "action");
      delegate.forEachRemaining(action);
    }

    @Override
    public void forEachRemaining(Consumer<? super Integer> action) {
      requireNonNull(action, "action");
      delegate.forEachRemaining(action);
    }

    @Override
    public long estimateSize() {
      return delegate.estimateSize();
    }

    @Override
    public long getExactSizeIfKnown() {
      return delegate.getExactSizeIfKnown();
    }

    @Override
    public int characteristics() {
      return delegate.characteristics() & ~Spliterator.SUBSIZED;
    }

    @Override
    public @Nullable Comparator<? super Integer> getComparator() {
      return delegate.getComparator();
    }
  }

  private static final class NonSplittingOfLong implements Spliterator.OfLong {
    private final Spliterator.OfLong delegate;

    NonSplittingOfLong(Spliterator.OfLong delegate) {
      this.delegate = delegate;
    }

    @Override
    public Spliterator.@Nullable OfLong trySplit() {
      return null;
    }

    @Override
    public boolean tryAdvance(LongConsumer action) {
      requireNonNull(action, "action");
      return delegate.tryAdvance(action);
    }

    @Override
    public boolean tryAdvance(Consumer<? super Long> action) {
      requireNonNull(action, "action");
      return delegate.tryAdvance(action);
    }

    @Override
    public void forEachRemaining(LongConsumer action) {
      requireNonNull(action, "action");
      delegate.forEachRemaining(action);
    }

    @Override
    public void forEachRemaining(Consumer<? super Long> action) {
      requireNonNull(action, "action");
      delegate.forEachRemaining(action);
    }

    @Override
    public long estimateSize() {
      return delegate.estimateSize();
    }

    @Override
    public long getExactSizeIfKnown() {
      return delegate.getExactSizeIfKnown();
    }

    @Override
    public int characteristics() {
      return delegate.characteristics() & ~Spliterator.SUBSIZED;
    }

    @Override
    public @Nullable Comparator<? super Long> getComparator() {
      return delegate.getComparator();
    }
  }

  private static final class NonSplittingOfDouble implements Spliterator.OfDouble {
    private final Spliterator.OfDouble delegate;

    NonSplittingOfDouble(Spliterator.OfDouble delegate) {
      this.delegate = delegate;
    }

    @Override
    public Spliterator.@Nullable OfDouble trySplit() {
      return null;
    }

    @Override
    public boolean tryAdvance(DoubleConsumer action) {
      requireNonNull(action, "action");
      return delegate.tryAdvance(action);
    }

    @Override
    public boolean tryAdvance(Consumer<? super Double> action) {
      requireNonNull(action, "action");
      return delegate.tryAdvance(action);
    }

    @Override
    public void forEachRemaining(DoubleConsumer action) {
      requireNonNull(action, "action");
      delegate.forEachRemaining(action);
    }

    @Override
    public void forEachRemaining(Consumer<? super Double> action) {
      requireNonNull(action, "action");
      delegate.forEachRemaining(action);
    }

    @Override
    public long estimateSize() {
      return delegate.estimateSize();
    }

    @Override
    public long getExactSizeIfKnown() {
      return delegate.getExactSizeIfKnown();
    }

    @Override
    public int characteristics() {
      return delegate.characteristics() & ~Spliterator.SUBSIZED;
    }

    @Override
    public @Nullable Comparator<? super Double> getComparator() {
      return delegate.getComparator();
    }
  }

  private static final class SequentialOnlyIntStream
      extends AbstractSequentialStream<Integer, IntStream> implements IntStream {

    SequentialOnlyIntStream(IntStream delegate, CloseState closeState, boolean ordered) {
      super(delegate, closeState, ordered);
    }

    @Override
    IntStream self() {
      return this;
    }

    @Override
    IntStream wrap(IntStream next, boolean nextOrdered) {
      return new SequentialOnlyIntStream(next, closeState, nextOrdered);
    }

    @Override
    public IntStream filter(IntPredicate predicate) {
      requireNonNull(predicate, "predicate");
      return wrap(claimDelegate().filter(predicate));
    }

    @Override
    public IntStream map(IntUnaryOperator mapper) {
      requireNonNull(mapper, "mapper");
      return wrap(claimDelegate().map(mapper));
    }

    @Override
    public <U extends @Nullable Object> Stream<U> mapToObj(IntFunction<? extends U> mapper) {
      requireNonNull(mapper, "mapper");
      return wrapObject(claimDelegate().mapToObj(mapper));
    }

    @Override
    public LongStream mapToLong(IntToLongFunction mapper) {
      requireNonNull(mapper, "mapper");
      return wrapLong(claimDelegate().mapToLong(mapper));
    }

    @Override
    public DoubleStream mapToDouble(IntToDoubleFunction mapper) {
      requireNonNull(mapper, "mapper");
      return wrapDouble(claimDelegate().mapToDouble(mapper));
    }

    @Override
    public IntStream flatMap(IntFunction<? extends IntStream> mapper) {
      requireNonNull(mapper, "mapper");
      return wrap(claimDelegate().flatMap(mapper));
    }

    @Override
    public IntStream mapMulti(IntMapMultiConsumer mapper) {
      requireNonNull(mapper, "mapper");
      return wrap(claimDelegate().mapMulti(mapper));
    }

    @Override
    public IntStream distinct() {
      return wrap(claimDelegate().distinct());
    }

    @Override
    public IntStream sorted() {
      return wrap(claimDelegate().sorted(), /* nextOrdered= */ true);
    }

    @Override
    public IntStream peek(IntConsumer action) {
      requireNonNull(action, "action");
      return wrap(claimDelegate().peek(action));
    }

    @Override
    public IntStream limit(long maxSize) {
      checkNonNegative(maxSize);
      return wrap(claimDelegate().limit(maxSize));
    }

    @Override
    public IntStream skip(long n) {
      checkNonNegative(n);
      if (n == 0) {
        return requireOpenAndUnlinked();
      }
      return wrap(claimDelegate().skip(n));
    }

    @Override
    public IntStream takeWhile(IntPredicate predicate) {
      requireNonNull(predicate, "predicate");
      return wrap(claimDelegate().takeWhile(predicate));
    }

    @Override
    public IntStream dropWhile(IntPredicate predicate) {
      requireNonNull(predicate, "predicate");
      return wrap(claimDelegate().dropWhile(predicate));
    }

    @Override
    public void forEach(IntConsumer action) {
      requireNonNull(action, "action");
      claimDelegate().forEach(action);
    }

    @Override
    public void forEachOrdered(IntConsumer action) {
      requireNonNull(action, "action");
      claimDelegate().forEachOrdered(action);
    }

    @Override
    public int[] toArray() {
      return claimDelegate().toArray();
    }

    @Override
    public int reduce(int identity, IntBinaryOperator op) {
      requireNonNull(op, "op");
      return claimDelegate().reduce(identity, op);
    }

    @Override
    public OptionalInt reduce(IntBinaryOperator op) {
      requireNonNull(op, "op");
      return claimDelegate().reduce(op);
    }

    @Override
    public <R extends @Nullable Object> R collect(
        Supplier<R> supplier, ObjIntConsumer<R> accumulator, BiConsumer<R, R> combiner) {
      requireNonNull(supplier, "supplier");
      requireNonNull(accumulator, "accumulator");
      requireNonNull(combiner, "combiner");
      return claimDelegate().collect(supplier, accumulator, combiner);
    }

    @Override
    public int sum() {
      return claimDelegate().sum();
    }

    @Override
    public OptionalInt min() {
      return claimDelegate().min();
    }

    @Override
    public OptionalInt max() {
      return claimDelegate().max();
    }

    @Override
    public long count() {
      return claimDelegate().count();
    }

    @Override
    public OptionalDouble average() {
      return claimDelegate().average();
    }

    @Override
    public IntSummaryStatistics summaryStatistics() {
      return claimDelegate().summaryStatistics();
    }

    @Override
    public boolean anyMatch(IntPredicate predicate) {
      requireNonNull(predicate, "predicate");
      return claimDelegate().anyMatch(predicate);
    }

    @Override
    public boolean allMatch(IntPredicate predicate) {
      requireNonNull(predicate, "predicate");
      return claimDelegate().allMatch(predicate);
    }

    @Override
    public boolean noneMatch(IntPredicate predicate) {
      requireNonNull(predicate, "predicate");
      return claimDelegate().noneMatch(predicate);
    }

    @Override
    public OptionalInt findFirst() {
      return claimDelegate().findFirst();
    }

    @Override
    public OptionalInt findAny() {
      return claimDelegate().findAny();
    }

    @Override
    public LongStream asLongStream() {
      return wrapLong(claimDelegate().asLongStream());
    }

    @Override
    public DoubleStream asDoubleStream() {
      return wrapDouble(claimDelegate().asDoubleStream());
    }

    @Override
    public Stream<Integer> boxed() {
      return wrapObject(claimDelegate().boxed());
    }

    @Override
    public PrimitiveIterator.OfInt iterator() {
      return claimDelegate().iterator();
    }

    @Override
    public Spliterator.OfInt spliterator() {
      return new NonSplittingOfInt(claimDelegate().spliterator());
    }
  }

  private static final class SequentialOnlyLongStream
      extends AbstractSequentialStream<Long, LongStream> implements LongStream {

    SequentialOnlyLongStream(LongStream delegate, CloseState closeState, boolean ordered) {
      super(delegate, closeState, ordered);
    }

    @Override
    LongStream self() {
      return this;
    }

    @Override
    LongStream wrap(LongStream next, boolean nextOrdered) {
      return new SequentialOnlyLongStream(next, closeState, nextOrdered);
    }

    @Override
    public LongStream filter(LongPredicate predicate) {
      requireNonNull(predicate, "predicate");
      return wrap(claimDelegate().filter(predicate));
    }

    @Override
    public LongStream map(LongUnaryOperator mapper) {
      requireNonNull(mapper, "mapper");
      return wrap(claimDelegate().map(mapper));
    }

    @Override
    public <U extends @Nullable Object> Stream<U> mapToObj(LongFunction<? extends U> mapper) {
      requireNonNull(mapper, "mapper");
      return wrapObject(claimDelegate().mapToObj(mapper));
    }

    @Override
    public IntStream mapToInt(LongToIntFunction mapper) {
      requireNonNull(mapper, "mapper");
      return wrapInt(claimDelegate().mapToInt(mapper));
    }

    @Override
    public DoubleStream mapToDouble(LongToDoubleFunction mapper) {
      requireNonNull(mapper, "mapper");
      return wrapDouble(claimDelegate().mapToDouble(mapper));
    }

    @Override
    public LongStream flatMap(LongFunction<? extends LongStream> mapper) {
      requireNonNull(mapper, "mapper");
      return wrap(claimDelegate().flatMap(mapper));
    }

    @Override
    public LongStream mapMulti(LongMapMultiConsumer mapper) {
      requireNonNull(mapper, "mapper");
      return wrap(claimDelegate().mapMulti(mapper));
    }

    @Override
    public LongStream distinct() {
      return wrap(claimDelegate().distinct());
    }

    @Override
    public LongStream sorted() {
      return wrap(claimDelegate().sorted(), /* nextOrdered= */ true);
    }

    @Override
    public LongStream peek(LongConsumer action) {
      requireNonNull(action, "action");
      return wrap(claimDelegate().peek(action));
    }

    @Override
    public LongStream limit(long maxSize) {
      checkNonNegative(maxSize);
      return wrap(claimDelegate().limit(maxSize));
    }

    @Override
    public LongStream skip(long n) {
      checkNonNegative(n);
      if (n == 0) {
        return requireOpenAndUnlinked();
      }
      return wrap(claimDelegate().skip(n));
    }

    @Override
    public LongStream takeWhile(LongPredicate predicate) {
      requireNonNull(predicate, "predicate");
      return wrap(claimDelegate().takeWhile(predicate));
    }

    @Override
    public LongStream dropWhile(LongPredicate predicate) {
      requireNonNull(predicate, "predicate");
      return wrap(claimDelegate().dropWhile(predicate));
    }

    @Override
    public void forEach(LongConsumer action) {
      requireNonNull(action, "action");
      claimDelegate().forEach(action);
    }

    @Override
    public void forEachOrdered(LongConsumer action) {
      requireNonNull(action, "action");
      claimDelegate().forEachOrdered(action);
    }

    @Override
    public long[] toArray() {
      return claimDelegate().toArray();
    }

    @Override
    public long reduce(long identity, LongBinaryOperator op) {
      requireNonNull(op, "op");
      return claimDelegate().reduce(identity, op);
    }

    @Override
    public OptionalLong reduce(LongBinaryOperator op) {
      requireNonNull(op, "op");
      return claimDelegate().reduce(op);
    }

    @Override
    public <R extends @Nullable Object> R collect(
        Supplier<R> supplier, ObjLongConsumer<R> accumulator, BiConsumer<R, R> combiner) {
      requireNonNull(supplier, "supplier");
      requireNonNull(accumulator, "accumulator");
      requireNonNull(combiner, "combiner");
      return claimDelegate().collect(supplier, accumulator, combiner);
    }

    @Override
    public long sum() {
      return claimDelegate().sum();
    }

    @Override
    public OptionalLong min() {
      return claimDelegate().min();
    }

    @Override
    public OptionalLong max() {
      return claimDelegate().max();
    }

    @Override
    public long count() {
      return claimDelegate().count();
    }

    @Override
    public OptionalDouble average() {
      return claimDelegate().average();
    }

    @Override
    public LongSummaryStatistics summaryStatistics() {
      return claimDelegate().summaryStatistics();
    }

    @Override
    public boolean anyMatch(LongPredicate predicate) {
      requireNonNull(predicate, "predicate");
      return claimDelegate().anyMatch(predicate);
    }

    @Override
    public boolean allMatch(LongPredicate predicate) {
      requireNonNull(predicate, "predicate");
      return claimDelegate().allMatch(predicate);
    }

    @Override
    public boolean noneMatch(LongPredicate predicate) {
      requireNonNull(predicate, "predicate");
      return claimDelegate().noneMatch(predicate);
    }

    @Override
    public OptionalLong findFirst() {
      return claimDelegate().findFirst();
    }

    @Override
    public OptionalLong findAny() {
      return claimDelegate().findAny();
    }

    @Override
    public DoubleStream asDoubleStream() {
      return wrapDouble(claimDelegate().asDoubleStream());
    }

    @Override
    public Stream<Long> boxed() {
      return wrapObject(claimDelegate().boxed());
    }

    @Override
    public PrimitiveIterator.OfLong iterator() {
      return claimDelegate().iterator();
    }

    @Override
    public Spliterator.OfLong spliterator() {
      return new NonSplittingOfLong(claimDelegate().spliterator());
    }
  }

  private static final class SequentialOnlyDoubleStream
      extends AbstractSequentialStream<Double, DoubleStream> implements DoubleStream {

    SequentialOnlyDoubleStream(DoubleStream delegate, CloseState closeState, boolean ordered) {
      super(delegate, closeState, ordered);
    }

    @Override
    DoubleStream self() {
      return this;
    }

    @Override
    DoubleStream wrap(DoubleStream next, boolean nextOrdered) {
      return new SequentialOnlyDoubleStream(next, closeState, nextOrdered);
    }

    @Override
    public DoubleStream filter(DoublePredicate predicate) {
      requireNonNull(predicate, "predicate");
      return wrap(claimDelegate().filter(predicate));
    }

    @Override
    public DoubleStream map(DoubleUnaryOperator mapper) {
      requireNonNull(mapper, "mapper");
      return wrap(claimDelegate().map(mapper));
    }

    @Override
    public <U extends @Nullable Object> Stream<U> mapToObj(DoubleFunction<? extends U> mapper) {
      requireNonNull(mapper, "mapper");
      return wrapObject(claimDelegate().mapToObj(mapper));
    }

    @Override
    public IntStream mapToInt(DoubleToIntFunction mapper) {
      requireNonNull(mapper, "mapper");
      return wrapInt(claimDelegate().mapToInt(mapper));
    }

    @Override
    public LongStream mapToLong(DoubleToLongFunction mapper) {
      requireNonNull(mapper, "mapper");
      return wrapLong(claimDelegate().mapToLong(mapper));
    }

    @Override
    public DoubleStream flatMap(DoubleFunction<? extends DoubleStream> mapper) {
      requireNonNull(mapper, "mapper");
      return wrap(claimDelegate().flatMap(mapper));
    }

    @Override
    public DoubleStream mapMulti(DoubleMapMultiConsumer mapper) {
      requireNonNull(mapper, "mapper");
      return wrap(claimDelegate().mapMulti(mapper));
    }

    @Override
    public DoubleStream distinct() {
      return wrap(claimDelegate().distinct());
    }

    @Override
    public DoubleStream sorted() {
      return wrap(claimDelegate().sorted(), /* nextOrdered= */ true);
    }

    @Override
    public DoubleStream peek(DoubleConsumer action) {
      requireNonNull(action, "action");
      return wrap(claimDelegate().peek(action));
    }

    @Override
    public DoubleStream limit(long maxSize) {
      checkNonNegative(maxSize);
      return wrap(claimDelegate().limit(maxSize));
    }

    @Override
    public DoubleStream skip(long n) {
      checkNonNegative(n);
      if (n == 0) {
        return requireOpenAndUnlinked();
      }
      return wrap(claimDelegate().skip(n));
    }

    @Override
    public DoubleStream takeWhile(DoublePredicate predicate) {
      requireNonNull(predicate, "predicate");
      return wrap(claimDelegate().takeWhile(predicate));
    }

    @Override
    public DoubleStream dropWhile(DoublePredicate predicate) {
      requireNonNull(predicate, "predicate");
      return wrap(claimDelegate().dropWhile(predicate));
    }

    @Override
    public void forEach(DoubleConsumer action) {
      requireNonNull(action, "action");
      claimDelegate().forEach(action);
    }

    @Override
    public void forEachOrdered(DoubleConsumer action) {
      requireNonNull(action, "action");
      claimDelegate().forEachOrdered(action);
    }

    @Override
    public double[] toArray() {
      return claimDelegate().toArray();
    }

    @Override
    public double reduce(double identity, DoubleBinaryOperator op) {
      requireNonNull(op, "op");
      return claimDelegate().reduce(identity, op);
    }

    @Override
    public OptionalDouble reduce(DoubleBinaryOperator op) {
      requireNonNull(op, "op");
      return claimDelegate().reduce(op);
    }

    @Override
    public <R extends @Nullable Object> R collect(
        Supplier<R> supplier, ObjDoubleConsumer<R> accumulator, BiConsumer<R, R> combiner) {
      requireNonNull(supplier, "supplier");
      requireNonNull(accumulator, "accumulator");
      requireNonNull(combiner, "combiner");
      return claimDelegate().collect(supplier, accumulator, combiner);
    }

    @Override
    public double sum() {
      return claimDelegate().sum();
    }

    @Override
    public OptionalDouble min() {
      return claimDelegate().min();
    }

    @Override
    public OptionalDouble max() {
      return claimDelegate().max();
    }

    @Override
    public long count() {
      return claimDelegate().count();
    }

    @Override
    public OptionalDouble average() {
      return claimDelegate().average();
    }

    @Override
    public DoubleSummaryStatistics summaryStatistics() {
      return claimDelegate().summaryStatistics();
    }

    @Override
    public boolean anyMatch(DoublePredicate predicate) {
      requireNonNull(predicate, "predicate");
      return claimDelegate().anyMatch(predicate);
    }

    @Override
    public boolean allMatch(DoublePredicate predicate) {
      requireNonNull(predicate, "predicate");
      return claimDelegate().allMatch(predicate);
    }

    @Override
    public boolean noneMatch(DoublePredicate predicate) {
      requireNonNull(predicate, "predicate");
      return claimDelegate().noneMatch(predicate);
    }

    @Override
    public OptionalDouble findFirst() {
      return claimDelegate().findFirst();
    }

    @Override
    public OptionalDouble findAny() {
      return claimDelegate().findAny();
    }

    @Override
    public Stream<Double> boxed() {
      return wrapObject(claimDelegate().boxed());
    }

    @Override
    public PrimitiveIterator.OfDouble iterator() {
      return claimDelegate().iterator();
    }

    @Override
    public Spliterator.OfDouble spliterator() {
      return new NonSplittingOfDouble(claimDelegate().spliterator());
    }
  }
}
