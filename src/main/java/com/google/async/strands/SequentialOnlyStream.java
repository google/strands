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

import com.google.errorprone.annotations.concurrent.GuardedBy;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.Spliterator;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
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
import java.util.stream.StreamSupport;
import org.jspecify.annotations.Nullable;

/**
 * Delegating {@link Stream} wrapper enforcing strictly sequential evaluation across intermediate
 * object stream operations by synchronously throwing {@link UnsupportedOperationException} on
 * {@link #parallel()}.
 *
 * <p>Backed directly by a {@link Spliterator} (wrapped in a sequential JDK stream via {@link
 * StreamSupport#stream(Spliterator, boolean)}) and a pipeline-shared {@link CloseState} that owns
 * all {@link #onClose(Runnable)} handlers and optional {@code preCloseCheck} validation. Because
 * {@link #close()} never mutates OpenJDK {@code AbstractPipeline} fields, concurrent {@link
 * #close()} calls never race with in-flight terminal operations or lazy derived-stage spliterators,
 * concurrent closers wait uninterruptibly for full teardown completion, and post-close operations
 * on any stage fail fast with {@link IllegalStateException}.
 */
final class SequentialOnlyStream<T extends @Nullable Object> implements Stream<T> {

  private static final String PARALLEL_UNSUPPORTED_MESSAGE =
      "Scoped streams do not support parallel execution.";
  // TODO(b/592207036): Replace with sequential primitive stream wrappers.
  private static final String PRIMITIVE_STREAMS_UNSUPPORTED_MESSAGE =
      "Primitive sequential stream wrappers are not yet supported.";
  private static final String STREAM_LINKED_OR_CONSUMED_MESSAGE =
      "Stream has already been operated upon or closed.";

  /**
   * Shared per-pipeline close synchronization state that owns all registered {@code onClose}
   * handlers (running them at most once in registration order with suppressed-exception composition
   * outside the lock), blocks concurrent {@link #close()} callers uninterruptibly until teardown
   * completes, rejects {@link #onClose(Runnable)} fast once closing begins without deadlocking
   * against in-flight teardown, and rejects post-close operations on any stage with {@link
   * IllegalStateException}.
   */
  private static final class CloseState {
    private final @Nullable Runnable preCloseCheck;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition closeDone = lock.newCondition();

    // Written only under lock; volatile for lock-free fast-path checks in checkNotClosing().
    private volatile boolean closing;

    @GuardedBy("lock")
    private @Nullable Thread closingThread;

    @GuardedBy("lock")
    private @Nullable ArrayList<Runnable> closeHandlers;

    CloseState(@Nullable Runnable initialOnClose, @Nullable Runnable preCloseCheck) {
      ArrayList<Runnable> handlers = new ArrayList<>();
      if (initialOnClose != null) {
        handlers.add(initialOnClose);
      }
      this.closeHandlers = handlers;
      this.preCloseCheck = preCloseCheck;
    }

    void checkNotClosing() {
      if (closing) {
        throw new IllegalStateException("Stream has already been closed.");
      }
    }

    void addCloseHandler(Runnable closeHandler) {
      lock.lock();
      try {
        ArrayList<Runnable> handlers = closeHandlers;
        if (handlers == null) {
          throw new IllegalStateException("Stream has already been closed.");
        }
        handlers.add(closeHandler);
      } finally {
        lock.unlock();
      }
    }

    void close() {
      if (preCloseCheck != null) {
        preCloseCheck.run();
      }
      // Hold lock only for O(1) state transitions (never across handler execution) so concurrent
      // onClose() from an unwound producer or helper thread fails fast without deadlock.
      ArrayList<Runnable> handlersToRun = null;
      Thread self = Thread.currentThread();
      lock.lock();
      try {
        if (closeHandlers != null) {
          closing = true;
          closingThread = self;
          handlersToRun = closeHandlers;
          closeHandlers = null;
        } else {
          while (closingThread != null && closingThread != self) {
            closeDone.awaitUninterruptibly();
          }
        }
      } finally {
        lock.unlock();
      }
      if (handlersToRun == null) {
        return;
      }
      Throwable primary = null;
      try {
        for (Runnable handler : handlersToRun) {
          try {
            handler.run();
          } catch (Throwable t) {
            if (primary == null) {
              primary = t;
            } else {
              addSuppressedSafely(primary, t);
            }
          }
        }
      } finally {
        lock.lock();
        try {
          closingThread = null;
          closeDone.signalAll();
        } finally {
          lock.unlock();
        }
      }
      if (primary != null) {
        if (primary instanceof RuntimeException runtimeException) {
          throw runtimeException;
        }
        if (primary instanceof Error error) {
          throw error;
        }
        throw new AssertionError(primary);
      }
    }

    // Reference identity is intentional: Throwable deduplication and cycle checks use identity.
    @SuppressWarnings("ReferenceEquality")
    private static void addSuppressedSafely(Throwable primary, Throwable secondary) {
      if (primary == secondary) {
        return;
      }
      try {
        for (Throwable existing : primary.getSuppressed()) {
          if (existing == secondary) {
            return;
          }
        }
        if (isReachable(secondary, primary)) {
          return;
        }
        primary.addSuppressed(secondary);
      } catch (Throwable ignored) {
        // Match OpenJDK Streams.composeWithExceptions: keep remaining close handlers running.
      }
    }

    // Reference identity is intentional: Throwable reachability graphs are keyed by identity.
    @SuppressWarnings("ReferenceEquality")
    private static boolean isReachable(Throwable start, Throwable target) {
      Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
      ArrayDeque<Throwable> stack = new ArrayDeque<>();
      visited.add(start);
      stack.push(start);
      while (!stack.isEmpty()) {
        Throwable node = stack.pop();
        Throwable cause = node.getCause();
        if (cause != null) {
          if (cause == target) {
            return true;
          }
          if (visited.add(cause)) {
            stack.push(cause);
          }
        }
        for (Throwable sup : node.getSuppressed()) {
          if (sup == target) {
            return true;
          }
          if (visited.add(sup)) {
            stack.push(sup);
          }
        }
      }
      return false;
    }
  }

  private final Stream<T> delegate;
  private final CloseState closeState;
  private final boolean ordered;
  private final AtomicBoolean linkedOrConsumed = new AtomicBoolean();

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
    requireNonNull(sourceSpliterator, "sourceSpliterator");
    this.delegate = StreamSupport.stream(sourceSpliterator, /* parallel= */ false);
    this.closeState = new CloseState(onClose, preCloseCheck);
    this.ordered = (sourceSpliterator.characteristics() & Spliterator.ORDERED) != 0;
  }

  private SequentialOnlyStream(Stream<T> delegate, CloseState closeState, boolean ordered) {
    this.delegate = delegate;
    this.closeState = closeState;
    this.ordered = ordered;
  }

  private Stream<T> claimDelegate() {
    closeState.checkNotClosing();
    if (!linkedOrConsumed.compareAndSet(false, true)) {
      throw new IllegalStateException(STREAM_LINKED_OR_CONSUMED_MESSAGE);
    }
    return delegate;
  }

  private Stream<T> requireOpenAndUnlinked() {
    closeState.checkNotClosing();
    if (linkedOrConsumed.get()) {
      throw new IllegalStateException(STREAM_LINKED_OR_CONSUMED_MESSAGE);
    }
    return this;
  }

  private <R extends @Nullable Object> Stream<R> wrap(Stream<R> next, boolean nextOrdered) {
    return new SequentialOnlyStream<>(next, closeState, nextOrdered);
  }

  private <R extends @Nullable Object> Stream<R> wrap(Stream<R> next) {
    return wrap(next, ordered);
  }

  @Override
  public Stream<T> filter(Predicate<? super T> predicate) {
    requireNonNull(predicate, "predicate");
    return wrap(claimDelegate().filter(predicate));
  }

  @Override
  public <R extends @Nullable Object> Stream<R> map(Function<? super T, ? extends R> mapper) {
    requireNonNull(mapper, "mapper");
    return wrap(claimDelegate().map(mapper));
  }

  @Override
  public IntStream mapToInt(ToIntFunction<? super T> mapper) {
    throw new UnsupportedOperationException(PRIMITIVE_STREAMS_UNSUPPORTED_MESSAGE);
  }

  @Override
  public LongStream mapToLong(ToLongFunction<? super T> mapper) {
    throw new UnsupportedOperationException(PRIMITIVE_STREAMS_UNSUPPORTED_MESSAGE);
  }

  @Override
  public DoubleStream mapToDouble(ToDoubleFunction<? super T> mapper) {
    throw new UnsupportedOperationException(PRIMITIVE_STREAMS_UNSUPPORTED_MESSAGE);
  }

  @Override
  public <R extends @Nullable Object> Stream<R> flatMap(
      Function<? super T, ? extends @Nullable Stream<? extends R>> mapper) {
    requireNonNull(mapper, "mapper");
    return wrap(claimDelegate().flatMap(mapper));
  }

  @Override
  public IntStream flatMapToInt(Function<? super T, ? extends @Nullable IntStream> mapper) {
    throw new UnsupportedOperationException(PRIMITIVE_STREAMS_UNSUPPORTED_MESSAGE);
  }

  @Override
  public LongStream flatMapToLong(Function<? super T, ? extends @Nullable LongStream> mapper) {
    throw new UnsupportedOperationException(PRIMITIVE_STREAMS_UNSUPPORTED_MESSAGE);
  }

  @Override
  public DoubleStream flatMapToDouble(
      Function<? super T, ? extends @Nullable DoubleStream> mapper) {
    throw new UnsupportedOperationException(PRIMITIVE_STREAMS_UNSUPPORTED_MESSAGE);
  }

  @Override
  public <R extends @Nullable Object> Stream<R> mapMulti(
      BiConsumer<? super T, ? super Consumer<R>> mapper) {
    requireNonNull(mapper, "mapper");
    return wrap(claimDelegate().mapMulti(mapper));
  }

  @Override
  public IntStream mapMultiToInt(BiConsumer<? super T, ? super IntConsumer> mapper) {
    throw new UnsupportedOperationException(PRIMITIVE_STREAMS_UNSUPPORTED_MESSAGE);
  }

  @Override
  public LongStream mapMultiToLong(BiConsumer<? super T, ? super LongConsumer> mapper) {
    throw new UnsupportedOperationException(PRIMITIVE_STREAMS_UNSUPPORTED_MESSAGE);
  }

  @Override
  public DoubleStream mapMultiToDouble(BiConsumer<? super T, ? super DoubleConsumer> mapper) {
    throw new UnsupportedOperationException(PRIMITIVE_STREAMS_UNSUPPORTED_MESSAGE);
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
    if (maxSize < 0) {
      throw new IllegalArgumentException(Long.toString(maxSize));
    }
    return wrap(claimDelegate().limit(maxSize));
  }

  @Override
  public Stream<T> skip(long n) {
    if (n < 0) {
      throw new IllegalArgumentException(Long.toString(n));
    }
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
    return wrap(claimDelegate().gather(gatherer));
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

  @Override
  public boolean isParallel() {
    return false;
  }

  @Override
  public Stream<T> sequential() {
    return this;
  }

  @Override
  public Stream<T> parallel() {
    throw new UnsupportedOperationException(PARALLEL_UNSUPPORTED_MESSAGE);
  }

  @Override
  public Stream<T> unordered() {
    if (!ordered) {
      return requireOpenAndUnlinked();
    }
    return wrap(claimDelegate().unordered(), /* nextOrdered= */ false);
  }

  @Override
  public Stream<T> onClose(Runnable closeHandler) {
    requireNonNull(closeHandler, "closeHandler");
    if (linkedOrConsumed.get()) {
      throw new IllegalStateException(STREAM_LINKED_OR_CONSUMED_MESSAGE);
    }
    closeState.addCloseHandler(closeHandler);
    return this;
  }

  @Override
  public void close() {
    closeState.close();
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
}
