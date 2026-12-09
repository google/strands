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

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.truth.Truth.assertThat;
import static java.util.Comparator.naturalOrder;
import static java.util.Comparator.reverseOrder;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.joining;
import static org.junit.Assert.assertThrows;

import com.google.common.collect.ImmutableList;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.PrimitiveIterator;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.DoubleConsumer;
import java.util.function.IntConsumer;
import java.util.function.LongConsumer;
import java.util.stream.BaseStream;
import java.util.stream.Collector;
import java.util.stream.DoubleStream;
import java.util.stream.Gatherer;
import java.util.stream.Gatherers;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.jspecify.annotations.Nullable;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class SequentialOnlyStreamTest {

  @SafeVarargs
  private static <T> Stream<T> sequentialOf(T... items) {
    return new SequentialOnlyStream<>(Arrays.spliterator(items), null, null);
  }

  private static IntStream sequentialInts(int... items) {
    Integer[] boxed = new Integer[items.length];
    for (int i = 0; i < items.length; i++) {
      boxed[i] = items[i];
    }
    return sequentialOf(boxed).mapToInt(Integer::intValue);
  }

  private static LongStream sequentialLongs(long... items) {
    Long[] boxed = new Long[items.length];
    for (int i = 0; i < items.length; i++) {
      boxed[i] = items[i];
    }
    return sequentialOf(boxed).mapToLong(Long::longValue);
  }

  private static DoubleStream sequentialDoubles(double... items) {
    Double[] boxed = new Double[items.length];
    for (int i = 0; i < items.length; i++) {
      boxed[i] = items[i];
    }
    return sequentialOf(boxed).mapToDouble(Double::doubleValue);
  }

  private static Stream<Integer> closeAwareStream(AtomicBoolean closed, int... values) {
    return new SequentialOnlyStream<>(
        closeAwareSpliterator(closed, values), () -> closed.set(true), null);
  }

  @SafeVarargs
  private static <T> Stream<T> streamWithCloseEvents(List<String> events, T... items) {
    return new SequentialOnlyStream<>(
        Arrays.spliterator(items), () -> events.add("initial"), () -> events.add("pre"));
  }

  private static void assertSequential(BaseStream<?, ?> stream) {
    assertThat(stream.isParallel()).isFalse();
    assertThrows(UnsupportedOperationException.class, stream::parallel);
    assertThat(stream.sequential()).isSameInstanceAs(stream);
  }

  private static void assertNonSplittingMetadata(
      Spliterator<?> split, boolean sorted, long expectedSize) {
    assertThat(split.trySplit()).isNull();
    assertThat(split.hasCharacteristics(Spliterator.SUBSIZED)).isFalse();
    int expectedChars = Spliterator.SIZED | Spliterator.ORDERED | (sorted ? Spliterator.SORTED : 0);
    assertThat(split.hasCharacteristics(expectedChars)).isTrue();
    assertThat(split.estimateSize()).isEqualTo(expectedSize);
    assertThat(split.getExactSizeIfKnown()).isEqualTo(expectedSize);
    if (sorted) {
      assertThat(split.getComparator()).isNull();
    } else {
      assertThrows(IllegalStateException.class, split::getComparator);
    }
  }

  private static Thread startAtBarrier(
      CyclicBarrier barrier, AtomicReference<Throwable> failure, Runnable action) {
    return Thread.ofVirtual()
        .start(() -> {
          try {
            barrier.await(5, SECONDS);
            action.run();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            failure.compareAndSet(null, e);
          } catch (Throwable t) {
            failure.compareAndSet(null, t);
          }
        });
  }

  private static void awaitWaitingState(Thread thread) {
    long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
    while (thread.isAlive()
        && thread.getState() != Thread.State.WAITING
        && System.nanoTime() < deadline) {
      Thread.onSpinWait();
    }
    assertThat(thread.getState()).isEqualTo(Thread.State.WAITING);
  }

  private static void assertClosedRejected(ThrowingRunnable op) {
    IllegalStateException ex = assertThrows(IllegalStateException.class, op);
    assertThat(ex).hasMessageThat().contains("already been closed");
  }

  private static void cleanupThread(@Nullable Thread thread) {
    if (thread != null && thread.isAlive()) {
      thread.interrupt();
      try {
        var _ = thread.join(Duration.ofSeconds(1));
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  @Test
  public void constructor_rejectsNullSpliteratorAndCreatesSequentialStream() {
    assertThrows(NullPointerException.class, () -> new SequentialOnlyStream<>(null, null, null));

    try (Stream<Integer> stream = sequentialOf(1, 2, 3)) {
      assertThat(stream.isParallel()).isFalse();
      assertThrows(UnsupportedOperationException.class, stream::parallel);
      assertThat(stream.toList()).containsExactly(1, 2, 3).inOrder();
    }
  }

  @Test
  public void objectIntermediateOps_preserveSequentialEnforcementAndNullElements() {
    // Standalone checks for ops that could otherwise be masked inside a mega-chain.
    assertThat(sequentialOf(-1, 2, -3, 4).filter(x -> x > 0).toList())
        .containsExactly(2, 4)
        .inOrder();
    assertThat(
            sequentialOf(1, 2)
                .<Integer>mapMulti((x, consumer) -> {
                  consumer.accept(x);
                  consumer.accept(x + 10);
                })
                .toList())
        .containsExactly(1, 11, 2, 12)
        .inOrder();
    assertThat(sequentialOf(1, 2, 1, 2).distinct().toList()).containsExactly(1, 2).inOrder();
    assertThat(sequentialOf(3, 1, 2).sorted().toList()).containsExactly(1, 2, 3).inOrder();
    assertThat(sequentialOf(1, 2, 3, 1).takeWhile(x -> x < 3).toList())
        .containsExactly(1, 2)
        .inOrder();
    assertThat(sequentialOf(1, 2).limit(0).toList()).isEmpty();
    assertThat(sequentialOf(1, 2, 3).limit(1).toList()).containsExactly(1);
    assertThat(sequentialOf(1, 2).flatMap(x -> x == 1 ? Stream.of(10, 11) : null).toList())
        .containsExactly(10, 11)
        .inOrder();

    List<Integer> peeked = new ArrayList<>();
    try (Stream<Integer> base = sequentialOf(-1, 5, 3, 2, 4)) {
      assertThat(base.isParallel()).isFalse();
      assertThrows(UnsupportedOperationException.class, base::parallel);

      Stream<Integer> derived =
          base.filter(x -> x > 0) // drops -1 -> [5, 3, 2, 4]
              .map(x -> x * 2) // -> [10, 6, 4, 8]
              .flatMap(x -> Stream.of(x, x + 1)) // -> [10, 11, 6, 7, 4, 5, 8, 9]
              .<Integer>mapMulti((x, consumer) -> consumer.accept(x))
              .distinct()
              .sorted(reverseOrder()) // -> [11, 10, 9, 8, 7, 6, 5, 4]
              .peek(peeked::add)
              .dropWhile(x -> x > 9) // drops 11, 10 -> [9, 8, 7, 6, 5, 4]
              .skip(1) // drops 9 -> [8, 7, 6, 5, 4]
              .takeWhile(x -> x > 5) // -> [8, 7, 6]
              .limit(2) // -> [8, 7]
              .gather(Gatherers.windowFixed(1))
              .map(List::getFirst)
              .sequential()
              .unordered()
              .onClose(() -> {});

      assertThat(derived.isParallel()).isFalse();
      assertThrows(UnsupportedOperationException.class, derived::parallel);
      assertThat(derived.toList()).containsExactly(8, 7).inOrder();
      assertThat(peeked).containsExactly(11, 10, 9, 8, 7).inOrder();
    }

    try (Stream<String> withNulls = sequentialOf("a", null, "b")) {
      assertThat(withNulls.map(s -> s == null ? "<null>" : s).toList())
          .containsExactly("a", "<null>", "b")
          .inOrder();
    }
  }

  @Test
  public void unorderedSkipAndOrderedTracking_shareCloseStateAndTrackConsumption() {
    AtomicInteger closeCount = new AtomicInteger();
    AtomicInteger preCloseCount = new AtomicInteger();
    AtomicBoolean leakedOnCloseRan = new AtomicBoolean(false);
    try (Stream<Integer> stream =
        new SequentialOnlyStream<>(
            Arrays.spliterator(new Integer[] {1, 2}),
            closeCount::incrementAndGet,
            preCloseCount::incrementAndGet)) {
      assertThat(stream.sequential()).isSameInstanceAs(stream);
      assertThat(stream.skip(0)).isSameInstanceAs(stream);
      assertThat(stream.onClose(() -> {})).isSameInstanceAs(stream);

      Stream<Integer> unordered = stream.unordered();
      assertThat(unordered).isNotSameInstanceAs(stream);
      assertThrows(UnsupportedOperationException.class, unordered::parallel);
      // Linking via unordered() marks upstream as linked (rejecting onClose without leaking it)
      // and returns self on repeated unordered().
      assertThrows(NullPointerException.class, () -> stream.onClose(null));
      assertThrows(
          IllegalStateException.class, () -> stream.onClose(() -> leakedOnCloseRan.set(true)));
      assertThat(unordered.unordered()).isSameInstanceAs(unordered);

      // sorted() re-establishes ORDERED, so a subsequent unordered() links a new stage.
      Stream<Integer> resorted = unordered.sorted();
      assertThrows(
          IllegalStateException.class, () -> unordered.onClose(() -> leakedOnCloseRan.set(true)));
      Stream<Integer> reUnordered = resorted.unordered();
      assertThat(reUnordered).isNotSameInstanceAs(resorted);
      assertThat(reUnordered.spliterator().hasCharacteristics(Spliterator.ORDERED)).isFalse();
    }
    assertThat(closeCount.get()).isEqualTo(1);
    assertThat(preCloseCount.get()).isEqualTo(1);
    assertThat(leakedOnCloseRan.get()).isFalse();

    // sorted(Comparator) also re-establishes ORDERED on an unordered stream.
    Stream<Integer> sortedComp =
        new SequentialOnlyStream<>(
                Spliterators.spliterator(ImmutableList.of(1, 3, 2), 0), null, null)
            .sorted(reverseOrder());
    Stream<Integer> afterSortedCompUnordered = sortedComp.unordered();
    assertThat(afterSortedCompUnordered).isNotSameInstanceAs(sortedComp);
    assertThat(afterSortedCompUnordered.spliterator().hasCharacteristics(Spliterator.ORDERED))
        .isFalse();

    // Closing a derived skip(1) stage shares CloseState with root.
    AtomicInteger skipCloseCount = new AtomicInteger();
    Stream<Integer> skipRoot =
        new SequentialOnlyStream<>(
            Arrays.spliterator(new Integer[] {1, 2}), skipCloseCount::incrementAndGet, null);
    Stream<Integer> skipped = skipRoot.skip(1);
    skipped.close();
    assertThat(skipCloseCount.get()).isEqualTo(1);
    assertThrows(IllegalStateException.class, skipped::toList);

    // Already-unordered source reuses itself on unordered(), and rejects skip(0)/unordered()
    // after consumption or close.
    Spliterator<Integer> unorderedSplit = Spliterators.spliterator(ImmutableList.of(1), 0);
    try (Stream<Integer> alreadyUnordered =
        new SequentialOnlyStream<>(unorderedSplit, null, null)) {
      assertThat(alreadyUnordered.unordered()).isSameInstanceAs(alreadyUnordered);
      assertThat(alreadyUnordered.onClose(() -> {})).isSameInstanceAs(alreadyUnordered);
      assertThat(alreadyUnordered.toList()).containsExactly(1);
      assertThrows(NullPointerException.class, () -> alreadyUnordered.onClose(null));
      assertThrows(IllegalStateException.class, () -> alreadyUnordered.onClose(() -> {}));
      assertThrows(IllegalStateException.class, () -> alreadyUnordered.skip(0));
      assertThrows(IllegalStateException.class, alreadyUnordered::unordered);
      assertThrows(IllegalStateException.class, alreadyUnordered::toList);
    }
    Stream<Integer> closedUnordered =
        new SequentialOnlyStream<>(Spliterators.spliterator(ImmutableList.of(1), 0), null, null);
    closedUnordered.close();
    assertClosedRejected(closedUnordered::unordered);
    assertClosedRejected(() -> closedUnordered.skip(0));
  }

  @Test
  public void closeHooks_invokeOrderPreCloseRejectionAndExceptionComposition() {
    List<String> events = new ArrayList<>();
    try (Stream<Integer> derived =
        new SequentialOnlyStream<>(
                Arrays.spliterator(new Integer[] {1}),
                () -> events.add("initial"),
                () -> events.add("preClose"))
            .map(x -> x + 1)
            .onClose(() -> events.add("user"))) {
      assertThat(derived.toList()).containsExactly(2);
    }
    assertThat(events).containsExactly("preClose", "initial", "user").inOrder();

    // Rejected preCloseCheck must leave stream fully open; subsequent close succeeds once allowed,
    // and post-close preCloseCheck still runs and rejects ([STREAM-EMIT-4] #1).
    AtomicBoolean rejectClose = new AtomicBoolean(true);
    AtomicInteger initialCloseCount = new AtomicInteger();
    AtomicInteger preCloseChecks = new AtomicInteger();
    IllegalStateException preCloseError = new IllegalStateException("self-close");
    Stream<Integer> preCloseStream =
        new SequentialOnlyStream<>(
            Arrays.spliterator(new Integer[] {1}),
            initialCloseCount::incrementAndGet,
            () -> {
              preCloseChecks.incrementAndGet();
              if (rejectClose.get()) {
                throw preCloseError;
              }
            });
    Stream<Integer> derived = preCloseStream.map(x -> x + 1);
    assertThat(assertThrows(IllegalStateException.class, derived::close))
        .isSameInstanceAs(preCloseError);
    assertThat(initialCloseCount.get()).isEqualTo(0);
    // Stream remains open: onClose() and terminal evaluation still succeed.
    AtomicBoolean addedAfterRejectedClose = new AtomicBoolean(false);
    var _ = derived.onClose(() -> addedAfterRejectedClose.set(true));
    assertThat(derived.toList()).containsExactly(2);

    rejectClose.set(false);
    derived.close();
    assertThat(initialCloseCount.get()).isEqualTo(1);
    assertThat(addedAfterRejectedClose.get()).isTrue();

    // Even after close() completed, preCloseCheck still runs and rejects self-close.
    rejectClose.set(true);
    assertThat(assertThrows(IllegalStateException.class, preCloseStream::close))
        .isSameInstanceAs(preCloseError);
    assertThat(assertThrows(IllegalStateException.class, derived::close))
        .isSameInstanceAs(preCloseError);
    assertThat(initialCloseCount.get()).isEqualTo(1);
    assertThat(preCloseChecks.get()).isEqualTo(4);

    // Multiple onClose exceptions run all handlers, deduplicate repeated secondary exceptions,
    // skip self-suppression and multi-hop cycle-creating secondaries, tolerate cyclic secondary
    // graphs and throwing getCause() without aborting remaining handlers, and make subsequent
    // close() a no-op.
    IllegalStateException primaryError = new IllegalStateException("primary-close");
    IllegalArgumentException secondaryError = new IllegalArgumentException("secondary-close");
    RuntimeException wrappingPrimary = new RuntimeException("wraps-primary", primaryError);
    RuntimeException deepWrappingPrimary =
        new RuntimeException("outer-wraps-primary", wrappingPrimary);
    RuntimeException suppressingPrimary = new RuntimeException("suppresses-primary");
    suppressingPrimary.addSuppressed(primaryError);
    RuntimeException deepSuppressingPrimary = new RuntimeException("outer-suppresses-primary");
    deepSuppressingPrimary.addSuppressed(suppressingPrimary);
    RuntimeException cycleA = new RuntimeException("cycle-a");
    RuntimeException cycleB = new RuntimeException("cycle-b");
    cycleA.addSuppressed(cycleB);
    cycleB.addSuppressed(cycleA);
    RuntimeException hostileGetCause =
        new RuntimeException("hostile-get-cause") {
          @Override
          public synchronized Throwable getCause() {
            throw new IllegalStateException("getCause boom");
          }
        };
    RuntimeException trailingSecondary = new RuntimeException("trailing-secondary");
    AtomicInteger handlerRuns = new AtomicInteger();
    Stream<Integer> failingClose =
        new SequentialOnlyStream<>(
                Arrays.spliterator(new Integer[] {1}),
                () -> {
                  handlerRuns.incrementAndGet();
                  throw primaryError;
                },
                null)
            .onClose(() -> {
              handlerRuns.incrementAndGet();
              throw primaryError;
            })
            .onClose(() -> {
              handlerRuns.incrementAndGet();
              throw secondaryError;
            })
            .onClose(() -> {
              handlerRuns.incrementAndGet();
              throw secondaryError;
            })
            .onClose(() -> {
              handlerRuns.incrementAndGet();
              throw wrappingPrimary;
            })
            .onClose(() -> {
              handlerRuns.incrementAndGet();
              throw deepWrappingPrimary;
            })
            .onClose(() -> {
              handlerRuns.incrementAndGet();
              throw suppressingPrimary;
            })
            .onClose(() -> {
              handlerRuns.incrementAndGet();
              throw deepSuppressingPrimary;
            })
            .onClose(() -> {
              handlerRuns.incrementAndGet();
              throw cycleA;
            })
            .onClose(() -> {
              handlerRuns.incrementAndGet();
              throw hostileGetCause;
            })
            .onClose(() -> {
              handlerRuns.incrementAndGet();
              throw trailingSecondary;
            });
    IllegalStateException thrownPrimary =
        assertThrows(IllegalStateException.class, failingClose::close);
    assertThat(handlerRuns.get()).isEqualTo(11);
    assertThat(thrownPrimary).isSameInstanceAs(primaryError);
    assertThat(thrownPrimary.getSuppressed())
        .asList()
        .containsExactly(secondaryError, cycleA, trailingSecondary)
        .inOrder();
    // Second close() after a throwing close is an idempotent no-op.
    failingClose.close();
    assertThat(handlerRuns.get()).isEqualTo(11);

    // Error thrown by an onClose handler propagates directly as Error.
    AssertionError fatalError = new AssertionError("fatal-close");
    Stream<Integer> errorClose =
        new SequentialOnlyStream<>(
            Arrays.spliterator(new Integer[] {1}),
            () -> {
              throw fatalError;
            },
            null);
    assertThat(assertThrows(AssertionError.class, errorClose::close)).isSameInstanceAs(fatalError);
  }

  @Test
  public void eagerArgumentAndBoundValidation_doesNotMutateOpenStreamAndPrecedesClosedState() {
    // Open stream: null args and negative bounds fail without consuming or poisoning onClose().
    AtomicInteger pulls = new AtomicInteger();
    Spliterator<Integer> countingSplit =
        new Spliterators.AbstractSpliterator<Integer>(Long.MAX_VALUE, Spliterator.ORDERED) {
          private boolean emitted;

          @Override
          public boolean tryAdvance(Consumer<? super Integer> action) {
            pulls.incrementAndGet();
            if (emitted) {
              return false;
            }
            emitted = true;
            action.accept(1);
            return true;
          }
        };
    try (Stream<Integer> open = new SequentialOnlyStream<>(countingSplit, null, null)) {
      assertThrows(NullPointerException.class, () -> open.filter(null));
      assertThrows(NullPointerException.class, () -> open.map(null));
      assertThrows(NullPointerException.class, () -> open.mapToInt(null));
      assertThrows(NullPointerException.class, () -> open.mapToLong(null));
      assertThrows(NullPointerException.class, () -> open.mapToDouble(null));
      assertThrows(NullPointerException.class, () -> open.flatMap(null));
      assertThrows(NullPointerException.class, () -> open.flatMapToInt(null));
      assertThrows(NullPointerException.class, () -> open.flatMapToLong(null));
      assertThrows(NullPointerException.class, () -> open.flatMapToDouble(null));
      assertThrows(NullPointerException.class, () -> open.mapMulti(null));
      assertThrows(NullPointerException.class, () -> open.mapMultiToInt(null));
      assertThrows(NullPointerException.class, () -> open.mapMultiToLong(null));
      assertThrows(NullPointerException.class, () -> open.mapMultiToDouble(null));
      assertThrows(NullPointerException.class, () -> open.sorted(null));
      assertThrows(NullPointerException.class, () -> open.peek(null));
      assertThrows(IllegalArgumentException.class, () -> open.limit(-1));
      assertThrows(IllegalArgumentException.class, () -> open.skip(-1));
      assertThrows(NullPointerException.class, () -> open.takeWhile(null));
      assertThrows(NullPointerException.class, () -> open.dropWhile(null));
      assertThrows(NullPointerException.class, () -> open.gather(null));
      assertThrows(NullPointerException.class, () -> open.forEach(null));
      assertThrows(NullPointerException.class, () -> open.forEachOrdered(null));
      assertThrows(NullPointerException.class, () -> open.toArray(null));
      assertThrows(NullPointerException.class, () -> open.reduce(0, null));
      assertThrows(NullPointerException.class, () -> open.reduce(null));
      assertThrows(NullPointerException.class, () -> open.reduce(0, null, Integer::sum));
      assertThrows(NullPointerException.class, () -> open.reduce(0, Integer::sum, null));
      assertThrows(
          NullPointerException.class,
          () -> open.<List<Integer>>collect(null, List::add, List::addAll));
      assertThrows(
          NullPointerException.class, () -> open.collect(ArrayList::new, null, List::addAll));
      assertThrows(NullPointerException.class, () -> open.collect(ArrayList::new, List::add, null));
      assertThrows(NullPointerException.class, () -> open.collect(null));
      assertThrows(NullPointerException.class, () -> open.min(null));
      assertThrows(NullPointerException.class, () -> open.max(null));
      assertThrows(NullPointerException.class, () -> open.anyMatch(null));
      assertThrows(NullPointerException.class, () -> open.allMatch(null));
      assertThrows(NullPointerException.class, () -> open.noneMatch(null));
      assertThrows(NullPointerException.class, () -> open.onClose(null));

      // Zero elements were pulled and the stream is still open, unlinked, and consumable.
      assertThat(pulls.get()).isEqualTo(0);
      AtomicBoolean closed = new AtomicBoolean(false);
      var _ = open.onClose(() -> closed.set(true));
      assertThat(open.toList()).containsExactly(1);
      open.close();
      assertThat(closed.get()).isTrue();
    }

    // Nullable identity in reduce(...) is permitted.
    assertThat(sequentialOf("a", "b").reduce((String) null, (a, b) -> a == null ? b : a + b))
        .isEqualTo("ab");
    assertThat(
            sequentialOf("a", "b")
                .reduce((String) null, (a, b) -> a == null ? b : a + b, (a, b) -> a + b))
        .isEqualTo("ab");

    // Closed stream: argument and bound validation precedes closed-state IllegalStateException.
    Stream<Integer> closed = sequentialOf(1, 2);
    closed.close();
    assertThrows(NullPointerException.class, () -> closed.filter(null));
    assertThrows(NullPointerException.class, () -> closed.map(null));
    assertThrows(NullPointerException.class, () -> closed.mapToInt(null));
    assertThrows(NullPointerException.class, () -> closed.mapToLong(null));
    assertThrows(NullPointerException.class, () -> closed.mapToDouble(null));
    assertThrows(NullPointerException.class, () -> closed.flatMap(null));
    assertThrows(NullPointerException.class, () -> closed.flatMapToInt(null));
    assertThrows(NullPointerException.class, () -> closed.flatMapToLong(null));
    assertThrows(NullPointerException.class, () -> closed.flatMapToDouble(null));
    assertThrows(NullPointerException.class, () -> closed.mapMulti(null));
    assertThrows(NullPointerException.class, () -> closed.mapMultiToInt(null));
    assertThrows(NullPointerException.class, () -> closed.mapMultiToLong(null));
    assertThrows(NullPointerException.class, () -> closed.mapMultiToDouble(null));
    assertThrows(NullPointerException.class, () -> closed.sorted(null));
    assertThrows(NullPointerException.class, () -> closed.peek(null));
    assertThrows(IllegalArgumentException.class, () -> closed.limit(-1));
    assertThrows(IllegalArgumentException.class, () -> closed.skip(-1));
    assertThrows(NullPointerException.class, () -> closed.takeWhile(null));
    assertThrows(NullPointerException.class, () -> closed.dropWhile(null));
    assertThrows(NullPointerException.class, () -> closed.gather(null));
    assertThrows(NullPointerException.class, () -> closed.forEach(null));
    assertThrows(NullPointerException.class, () -> closed.forEachOrdered(null));
    assertThrows(NullPointerException.class, () -> closed.toArray(null));
    assertThrows(NullPointerException.class, () -> closed.reduce(0, null));
    assertThrows(NullPointerException.class, () -> closed.reduce(null));
    assertThrows(NullPointerException.class, () -> closed.reduce(0, null, Integer::sum));
    assertThrows(NullPointerException.class, () -> closed.reduce(0, Integer::sum, null));
    assertThrows(
        NullPointerException.class,
        () -> closed.<List<Integer>>collect(null, List::add, List::addAll));
    assertThrows(
        NullPointerException.class, () -> closed.collect(ArrayList::new, null, List::addAll));
    assertThrows(NullPointerException.class, () -> closed.collect(ArrayList::new, List::add, null));
    assertThrows(NullPointerException.class, () -> closed.collect(null));
    assertThrows(NullPointerException.class, () -> closed.min(null));
    assertThrows(NullPointerException.class, () -> closed.max(null));
    assertThrows(NullPointerException.class, () -> closed.anyMatch(null));
    assertThrows(NullPointerException.class, () -> closed.allMatch(null));
    assertThrows(NullPointerException.class, () -> closed.noneMatch(null));
    assertThrows(NullPointerException.class, () -> closed.onClose(null));
  }

  private static <T> void assertConsumed(Stream<T> stream) {
    assertThrows(NullPointerException.class, () -> stream.onClose(null));
    assertThrows(IllegalStateException.class, () -> stream.onClose(() -> {}));
    assertThrows(IllegalStateException.class, stream::count);
  }

  @Test
  public void objectTerminalOperations_delegateCorrectlyAndMarkConsumed() {
    StringBuilder visited = new StringBuilder();
    Stream<Integer> sForEach = sequentialOf(1, 2, 3);
    sForEach.forEach(visited::append);
    assertThat(visited.toString()).isEqualTo("123");
    assertConsumed(sForEach);

    StringBuilder orderedVisited = new StringBuilder();
    Stream<Integer> sForEachOrdered = sequentialOf(1, 2, 3);
    sForEachOrdered.forEachOrdered(orderedVisited::append);
    assertThat(orderedVisited.toString()).isEqualTo("123");
    assertConsumed(sForEachOrdered);

    Stream<@Nullable String> sToArray = sequentialOf("a", null, "b");
    @Nullable Object[] arr = sToArray.toArray();
    assertThat(arr).asList().containsExactly("a", null, "b").inOrder();
    assertConsumed(sToArray);

    Stream<String> sToArrayGen = sequentialOf("a", "b");
    assertThat(sToArrayGen.toArray(String[]::new)).asList().containsExactly("a", "b").inOrder();
    assertConsumed(sToArrayGen);

    Stream<Integer> sReduce2 = sequentialOf(2, 3, 4);
    assertThat(sReduce2.reduce(1, (a, b) -> a * b)).isEqualTo(24);
    assertConsumed(sReduce2);

    Stream<Integer> sReduce1 = sequentialOf(1, 2, 3);
    assertThat(sReduce1.reduce(Integer::sum)).hasValue(6);
    assertConsumed(sReduce1);

    Stream<Integer> sReduce3 = sequentialOf(1, 2, 3);
    assertThat(sReduce3.reduce(0, Integer::sum, Integer::sum)).isEqualTo(6);
    assertConsumed(sReduce3);

    Stream<String> sCollect3 = sequentialOf("a", "b");
    assertThat(
            sCollect3
                .collect(StringBuilder::new, StringBuilder::append, StringBuilder::append)
                .toString())
        .isEqualTo("ab");
    assertConsumed(sCollect3);

    Stream<String> sCollect1 = sequentialOf("a", "b");
    assertThat(sCollect1.collect(joining(","))).isEqualTo("a,b");
    assertConsumed(sCollect1);

    Stream<Integer> sToList = sequentialOf(1, 2);
    assertThat(sToList.toList()).containsExactly(1, 2).inOrder();
    assertConsumed(sToList);

    Stream<Integer> sMin = sequentialOf(3, 1, 2);
    assertThat(sMin.min(naturalOrder())).hasValue(1);
    assertConsumed(sMin);

    Stream<Integer> sMax = sequentialOf(3, 1, 2);
    assertThat(sMax.max(naturalOrder())).hasValue(3);
    assertConsumed(sMax);

    Stream<Integer> sCount = sequentialOf(1, 2, 3);
    assertThat(sCount.count()).isEqualTo(3L);
    assertConsumed(sCount);

    Stream<Integer> sAnyTrue = sequentialOf(1, 2, 3);
    assertThat(sAnyTrue.anyMatch(x -> x == 2)).isTrue();
    assertConsumed(sAnyTrue);
    assertThat(sequentialOf(1, 2, 3).anyMatch(x -> x == 9)).isFalse();

    Stream<Integer> sAllTrue = sequentialOf(1, 2, 3);
    assertThat(sAllTrue.allMatch(x -> x > 0)).isTrue();
    assertConsumed(sAllTrue);
    assertThat(sequentialOf(1, 2, 3).allMatch(x -> x > 1)).isFalse();

    Stream<Integer> sNoneTrue = sequentialOf(1, 2, 3);
    assertThat(sNoneTrue.noneMatch(x -> x < 0)).isTrue();
    assertConsumed(sNoneTrue);
    assertThat(sequentialOf(1, 2, 3).noneMatch(x -> x == 2)).isFalse();

    Stream<Integer> sFindFirst = sequentialOf(4, 5);
    assertThat(sFindFirst.findFirst()).hasValue(4);
    assertConsumed(sFindFirst);

    Stream<Integer> sFindAny = sequentialOf(4);
    assertThat(sFindAny.findAny()).hasValue(4);
    assertConsumed(sFindAny);

    List<Integer> fromIter = new ArrayList<>();
    Stream<Integer> sIter = sequentialOf(7, 8);
    sIter.iterator().forEachRemaining(fromIter::add);
    assertThat(fromIter).containsExactly(7, 8).inOrder();
    assertConsumed(sIter);

    List<Integer> fromSpliter = new ArrayList<>();
    Stream<Integer> sSplit = sequentialOf(9, 10, 11);
    Spliterator<Integer> spliterator = sSplit.spliterator();
    assertConsumed(sSplit);
    assertThat(spliterator.trySplit()).isNull();
    assertThat(spliterator.hasCharacteristics(Spliterator.SUBSIZED)).isFalse();
    assertThat(spliterator.hasCharacteristics(Spliterator.SIZED | Spliterator.ORDERED)).isTrue();
    assertThat(spliterator.estimateSize()).isEqualTo(3L);
    assertThat(spliterator.getExactSizeIfKnown()).isEqualTo(3L);
    assertThrows(NullPointerException.class, () -> spliterator.tryAdvance(null));
    assertThrows(NullPointerException.class, () -> spliterator.forEachRemaining(null));
    assertThat(spliterator.tryAdvance(fromSpliter::add)).isTrue();
    spliterator.forEachRemaining(fromSpliter::add);
    assertThat(fromSpliter).containsExactly(9, 10, 11).inOrder();

    // Unsized stream reports getExactSizeIfKnown() == -1L (distinct from estimateSize()).
    Spliterator<Integer> filteredSplit = sequentialOf(1, 2, 3).filter(x -> x > 1).spliterator();
    assertThat(filteredSplit.getExactSizeIfKnown()).isEqualTo(-1L);
  }

  @Test
  public void spliterator_neverSplitsEvenAfterSortedOrParallelStreamSupport() {
    Integer[] items = new Integer[64];
    for (int i = 0; i < items.length; i++) {
      items[i] = i;
    }
    Stream<Integer> sorted = sequentialOf(items).sorted(reverseOrder());
    Spliterator<Integer> split = sorted.spliterator();
    assertThat(split.trySplit()).isNull();
    assertThat(split.hasCharacteristics(Spliterator.SUBSIZED)).isFalse();

    Thread caller = Thread.currentThread();
    List<Integer> collected =
        StreamSupport.stream(split, /* parallel= */ true)
            .peek(_ -> assertThat(Thread.currentThread()).isSameInstanceAs(caller))
            .toList();
    assertThat(collected).hasSize(64);
    assertThat(collected.getFirst()).isEqualTo(63);
    assertThat(collected.getLast()).isEqualTo(0);

    TreeSet<Integer> sortedSet = new TreeSet<>(reverseOrder());
    sortedSet.addAll(ImmutableList.of(3, 1, 2));
    Spliterator<Integer> setSplit =
        new SequentialOnlyStream<>(sortedSet.spliterator(), null, null).spliterator();
    assertThat(setSplit.trySplit()).isNull();
    assertThat(setSplit.getComparator()).isEqualTo(reverseOrder());

    int[] intItems64 = new int[64];
    long[] longItems64 = new long[64];
    double[] doubleItems64 = new double[64];
    for (int i = 0; i < 64; i++) {
      intItems64[i] = 63 - i;
      longItems64[i] = 63L - i;
      doubleItems64[i] = 63.0 - i;
    }

    Spliterator.OfInt intSplit = sequentialInts(intItems64).spliterator();
    assertNonSplittingMetadata(intSplit, /* sorted= */ false, 64L);
    AtomicInteger intPeeks = new AtomicInteger();
    assertThat(
            StreamSupport.intStream(intSplit, /* parallel= */ true)
                .peek(_ -> {
                  assertThat(Thread.currentThread()).isSameInstanceAs(caller);
                  intPeeks.incrementAndGet();
                })
                .toArray())
        .hasLength(64);
    assertThat(intPeeks.get()).isEqualTo(64);
    assertThat(sequentialInts(1, 2, 3).filter(x -> x > 1).spliterator().getExactSizeIfKnown())
        .isEqualTo(-1L);

    Spliterator.OfInt intBoxedSplit = sequentialInts(10, 20, 30, 40).spliterator();
    assertThrows(NullPointerException.class, () -> intBoxedSplit.tryAdvance((IntConsumer) null));
    assertThrows(
        NullPointerException.class, () -> intBoxedSplit.tryAdvance((Consumer<Integer>) null));
    assertThrows(
        NullPointerException.class, () -> intBoxedSplit.forEachRemaining((IntConsumer) null));
    assertThrows(
        NullPointerException.class, () -> intBoxedSplit.forEachRemaining((Consumer<Integer>) null));
    List<Integer> intItems = new ArrayList<>();
    assertThat(intBoxedSplit.tryAdvance((int v) -> intItems.add(v))).isTrue();
    assertThat(intBoxedSplit.tryAdvance((Integer v) -> intItems.add(v))).isTrue();
    intBoxedSplit.forEachRemaining((Integer v) -> intItems.add(v));
    assertThat(intBoxedSplit.tryAdvance((Integer v) -> intItems.add(v))).isFalse();
    assertThat(intItems).containsExactly(10, 20, 30, 40).inOrder();

    Spliterator.OfLong longSplit = sequentialLongs(longItems64).spliterator();
    assertNonSplittingMetadata(longSplit, /* sorted= */ false, 64L);
    AtomicInteger longPeeks = new AtomicInteger();
    assertThat(
            StreamSupport.longStream(longSplit, /* parallel= */ true)
                .peek(_ -> {
                  assertThat(Thread.currentThread()).isSameInstanceAs(caller);
                  longPeeks.incrementAndGet();
                })
                .toArray())
        .hasLength(64);
    assertThat(longPeeks.get()).isEqualTo(64);
    assertThat(sequentialLongs(1L, 2L, 3L).filter(x -> x > 1L).spliterator().getExactSizeIfKnown())
        .isEqualTo(-1L);

    Spliterator.OfLong longBoxedSplit = sequentialLongs(10L, 20L, 30L, 40L).spliterator();
    assertThrows(NullPointerException.class, () -> longBoxedSplit.tryAdvance((LongConsumer) null));
    assertThrows(
        NullPointerException.class, () -> longBoxedSplit.tryAdvance((Consumer<Long>) null));
    assertThrows(
        NullPointerException.class, () -> longBoxedSplit.forEachRemaining((LongConsumer) null));
    assertThrows(
        NullPointerException.class, () -> longBoxedSplit.forEachRemaining((Consumer<Long>) null));
    List<Long> longItems = new ArrayList<>();
    assertThat(longBoxedSplit.tryAdvance((long v) -> longItems.add(v))).isTrue();
    assertThat(longBoxedSplit.tryAdvance((Long v) -> longItems.add(v))).isTrue();
    longBoxedSplit.forEachRemaining((Long v) -> longItems.add(v));
    assertThat(longBoxedSplit.tryAdvance((Long v) -> longItems.add(v))).isFalse();
    assertThat(longItems).containsExactly(10L, 20L, 30L, 40L).inOrder();

    Spliterator.OfDouble doubleSplit = sequentialDoubles(doubleItems64).spliterator();
    assertNonSplittingMetadata(doubleSplit, /* sorted= */ false, 64L);
    AtomicInteger doublePeeks = new AtomicInteger();
    assertThat(
            StreamSupport.doubleStream(doubleSplit, /* parallel= */ true)
                .peek(_ -> {
                  assertThat(Thread.currentThread()).isSameInstanceAs(caller);
                  doublePeeks.incrementAndGet();
                })
                .toArray())
        .hasLength(64);
    assertThat(doublePeeks.get()).isEqualTo(64);
    assertThat(
            sequentialDoubles(1.0, 2.0, 3.0)
                .filter(x -> x > 1.0)
                .spliterator()
                .getExactSizeIfKnown())
        .isEqualTo(-1L);

    Spliterator.OfDouble doubleBoxedSplit = sequentialDoubles(10.0, 20.0, 30.0, 40.0).spliterator();
    assertThrows(
        NullPointerException.class, () -> doubleBoxedSplit.tryAdvance((DoubleConsumer) null));
    assertThrows(
        NullPointerException.class, () -> doubleBoxedSplit.tryAdvance((Consumer<Double>) null));
    assertThrows(
        NullPointerException.class, () -> doubleBoxedSplit.forEachRemaining((DoubleConsumer) null));
    assertThrows(
        NullPointerException.class,
        () -> doubleBoxedSplit.forEachRemaining((Consumer<Double>) null));
    List<Double> doubleItems = new ArrayList<>();
    assertThat(doubleBoxedSplit.tryAdvance((double v) -> doubleItems.add(v))).isTrue();
    assertThat(doubleBoxedSplit.tryAdvance((Double v) -> doubleItems.add(v))).isTrue();
    doubleBoxedSplit.forEachRemaining((Double v) -> doubleItems.add(v));
    assertThat(doubleBoxedSplit.tryAdvance((Double v) -> doubleItems.add(v))).isFalse();
    assertThat(doubleItems).containsExactly(10.0, 20.0, 30.0, 40.0).inOrder();

    Spliterator.OfInt sortedIntSplit = sequentialInts(intItems64).sorted().spliterator();
    assertNonSplittingMetadata(sortedIntSplit, /* sorted= */ true, 64L);
    int[] sortedInts =
        StreamSupport.intStream(sortedIntSplit, /* parallel= */ true)
            .peek(_ -> assertThat(Thread.currentThread()).isSameInstanceAs(caller))
            .toArray();
    assertThat(sortedInts[0]).isEqualTo(0);
    assertThat(sortedInts[63]).isEqualTo(63);

    Spliterator.OfLong sortedLongSplit = sequentialLongs(longItems64).sorted().spliterator();
    assertNonSplittingMetadata(sortedLongSplit, /* sorted= */ true, 64L);
    long[] sortedLongs =
        StreamSupport.longStream(sortedLongSplit, /* parallel= */ true)
            .peek(_ -> assertThat(Thread.currentThread()).isSameInstanceAs(caller))
            .toArray();
    assertThat(sortedLongs[0]).isEqualTo(0L);
    assertThat(sortedLongs[63]).isEqualTo(63L);

    Spliterator.OfDouble sortedDoubleSplit =
        sequentialDoubles(doubleItems64).sorted().spliterator();
    assertNonSplittingMetadata(sortedDoubleSplit, /* sorted= */ true, 64L);
    double[] sortedDoubles =
        StreamSupport.doubleStream(sortedDoubleSplit, /* parallel= */ true)
            .peek(_ -> assertThat(Thread.currentThread()).isSameInstanceAs(caller))
            .toArray();
    assertThat(sortedDoubles[0]).isEqualTo(0.0);
    assertThat(sortedDoubles[63]).isEqualTo(63.0);
  }

  @Test
  public void concurrentStageClaim_rejectsSecondCallerWithIllegalStateException() throws Exception {
    for (int round = 0; round < 20; round++) {
      Stream<Integer> stream = sequentialOf(1, 2, 3);
      CyclicBarrier barrier = new CyclicBarrier(2);
      AtomicInteger successes = new AtomicInteger();
      AtomicInteger iseCount = new AtomicInteger();
      AtomicReference<Throwable> unexpected = new AtomicReference<>();
      boolean terminalRound = (round % 2 == 0);

      Runnable raceAction =
          () -> {
            try {
              if (terminalRound) {
                assertThat(stream.toList()).containsExactly(1, 2, 3).inOrder();
              } else {
                var _ = stream.map(x -> x + 1);
              }
              successes.incrementAndGet();
            } catch (IllegalStateException expected) {
              iseCount.incrementAndGet();
            }
          };

      Thread peer = startAtBarrier(barrier, unexpected, raceAction);
      try {
        barrier.await(5, SECONDS);
        raceAction.run();
        assertThat(peer.join(Duration.ofSeconds(5))).isTrue();
      } finally {
        cleanupThread(peer);
      }
      assertThat(unexpected.get()).isNull();
      assertThat(successes.get()).isEqualTo(1);
      assertThat(iseCount.get()).isEqualTo(1);
    }
  }

  @Test
  public void close_concurrentCallsRunOnCloseOnce() throws Exception {
    AtomicInteger onCloseCalls = new AtomicInteger();
    AtomicInteger preCloseChecks = new AtomicInteger();
    Stream<Integer> base =
        new SequentialOnlyStream<>(
            Arrays.spliterator(new Integer[] {1, 2, 3}),
            onCloseCalls::incrementAndGet,
            preCloseChecks::incrementAndGet);
    Stream<Integer> derived = base.map(x -> x * 2);

    int threads = 4;
    CyclicBarrier barrier = new CyclicBarrier(threads);
    AtomicReference<Throwable> failure = new AtomicReference<>();
    Thread[] closers = new Thread[threads];
    try {
      for (int i = 0; i < threads; i++) {
        Stream<Integer> target = (i % 2 == 0) ? base : derived;
        closers[i] = startAtBarrier(barrier, failure, target::close);
      }
      for (Thread closer : closers) {
        assertThat(closer.join(Duration.ofSeconds(5))).isTrue();
      }
    } finally {
      for (Thread closer : closers) {
        cleanupThread(closer);
      }
    }
    assertThat(failure.get()).isNull();
    assertThat(onCloseCalls.get()).isEqualTo(1);
    assertThat(preCloseChecks.get()).isEqualTo(threads);
  }

  @Test
  public void close_concurrentCallersWaitForOnCloseAndUnblockWhenHandlerThrows() throws Exception {
    CountDownLatch onCloseEntered = new CountDownLatch(1);
    CountDownLatch waitersEnteredPreClose = new CountDownLatch(2);
    CountDownLatch allowOnCloseFinish = new CountDownLatch(1);
    AtomicBoolean onCloseFinished = new AtomicBoolean(false);
    AtomicInteger waitersSawFinished = new AtomicInteger();
    AtomicInteger waitersInterruptPreserved = new AtomicInteger();
    AtomicReference<Throwable> firstThrown = new AtomicReference<>();
    AtomicReference<Throwable> waiterFailure = new AtomicReference<>();
    IllegalStateException closeBoom = new IllegalStateException("onClose-boom");

    Stream<Integer> base =
        new SequentialOnlyStream<>(
            Arrays.spliterator(new Integer[] {1, 2}),
            () -> {
              onCloseEntered.countDown();
              try {
                assertThat(allowOnCloseFinish.await(5, SECONDS)).isTrue();
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
              } finally {
                onCloseFinished.set(true);
              }
              throw closeBoom;
            },
            () -> {
              if (Thread.currentThread().getName().startsWith("waiting-closer-")) {
                waitersEnteredPreClose.countDown();
              }
            });
    Stream<Integer> derived = base.map(x -> x + 1);

    // Separate unlinked root stream to test concurrent onClose() hitting CloseState.addCloseHandler
    // directly on a root stage (not masked by linkedOrConsumed).
    CountDownLatch rootOnCloseEntered = new CountDownLatch(1);
    CountDownLatch allowRootCloseFinish = new CountDownLatch(1);
    Stream<Integer> unlinkedRoot =
        new SequentialOnlyStream<>(
            Arrays.spliterator(new Integer[] {1}),
            () -> {
              rootOnCloseEntered.countDown();
              try {
                var _ = allowRootCloseFinish.await(5, SECONDS);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
            },
            null);

    Thread first =
        Thread.ofVirtual()
            .start(() -> {
              try {
                base.close();
              } catch (Throwable t) {
                firstThrown.set(t);
              }
            });
    Thread rootCloser = Thread.ofVirtual().start(unlinkedRoot::close);
    Thread second = null;
    Thread third = null;
    try {
      assertThat(onCloseEntered.await(5, SECONDS)).isTrue();
      assertThat(rootOnCloseEntered.await(5, SECONDS)).isTrue();

      // Park TWO concurrent waiters (on derived and base) to verify signalAll() wakes all waiters.
      second =
          Thread.ofPlatform()
              .daemon()
              .name("waiting-closer-1")
              .start(() -> {
                Thread.currentThread().interrupt();
                try {
                  derived.close();
                  if (onCloseFinished.get()) {
                    waitersSawFinished.incrementAndGet();
                  }
                  if (Thread.currentThread().isInterrupted()) {
                    waitersInterruptPreserved.incrementAndGet();
                  }
                } catch (Throwable t) {
                  waiterFailure.compareAndSet(null, t);
                } finally {
                  var _ = Thread.interrupted();
                }
              });
      third =
          Thread.ofPlatform()
              .daemon()
              .name("waiting-closer-2")
              .start(() -> {
                Thread.currentThread().interrupt();
                try {
                  base.close();
                  if (onCloseFinished.get()) {
                    waitersSawFinished.incrementAndGet();
                  }
                  if (Thread.currentThread().isInterrupted()) {
                    waitersInterruptPreserved.incrementAndGet();
                  }
                } catch (Throwable t) {
                  waiterFailure.compareAndSet(null, t);
                } finally {
                  var _ = Thread.interrupted();
                }
              });

      assertThat(waitersEnteredPreClose.await(5, SECONDS)).isTrue();
      awaitWaitingState(second);
      awaitWaitingState(third);

      // Concurrent onClose() while close() is blocked must fail fast via CloseState without
      // deadlocking.
      assertClosedRejected(() -> derived.onClose(() -> {}));
      assertClosedRejected(() -> unlinkedRoot.onClose(() -> {}));

      allowOnCloseFinish.countDown();
      allowRootCloseFinish.countDown();
      assertThat(first.join(Duration.ofSeconds(5))).isTrue();
      assertThat(rootCloser.join(Duration.ofSeconds(5))).isTrue();
      assertThat(second.join(Duration.ofSeconds(5))).isTrue();
      assertThat(third.join(Duration.ofSeconds(5))).isTrue();
    } finally {
      allowOnCloseFinish.countDown();
      allowRootCloseFinish.countDown();
      cleanupThread(first);
      cleanupThread(rootCloser);
      cleanupThread(second);
      cleanupThread(third);
    }

    assertThat(firstThrown.get()).isSameInstanceAs(closeBoom);
    assertThat(waiterFailure.get()).isNull();
    assertThat(waitersSawFinished.get()).isEqualTo(2);
    assertThat(waitersInterruptPreserved.get()).isEqualTo(2);
  }

  @Test
  public void postClose_allOperationsOnDerivedStageRejectedAndReentrantCloseIsSafe() {
    AtomicInteger onCloseRuns = new AtomicInteger();
    AtomicReference<Stream<Integer>> derivedRef = new AtomicReference<>();
    AtomicReference<Throwable> reentrantOnCloseError = new AtomicReference<>();

    Stream<Integer> base = sequentialOf(1, 2);
    Stream<Integer> mid = base.map(x -> x * 2);
    Stream<Integer> derived =
        mid.filter(x -> x > 0)
            .onClose(() -> {
              onCloseRuns.incrementAndGet();
              // Re-entrant close() on the same thread must not deadlock or re-run onClose.
              derivedRef.get().close();
              // Re-entrant onClose() during close() must throw IllegalStateException.
              try {
                var _ = derivedRef.get().onClose(() -> {});
              } catch (Throwable t) {
                reentrantOnCloseError.set(t);
              }
            });
    derivedRef.set(derived);

    // Closing an intermediate stage closes the entire pipeline and blocks downstream traversal.
    mid.close();

    assertThat(onCloseRuns.get()).isEqualTo(1);
    assertThat(reentrantOnCloseError.get()).isInstanceOf(IllegalStateException.class);
    assertThat(reentrantOnCloseError.get()).hasMessageThat().contains("already been closed");

    // Subsequent close() on derived and base is idempotent (onClose still ran exactly once).
    derived.close();
    base.close();
    assertThat(onCloseRuns.get()).isEqualTo(1);

    assertThrows(NullPointerException.class, () -> derived.onClose(null));
    assertClosedRejected(() -> derived.onClose(() -> {}));
    assertClosedRejected(() -> derived.filter(x -> x > 0));
    assertClosedRejected(() -> derived.map(x -> x + 1));
    assertClosedRejected(() -> derived.mapToInt(Integer::intValue));
    assertClosedRejected(() -> derived.mapToLong(Integer::longValue));
    assertClosedRejected(() -> derived.mapToDouble(Integer::doubleValue));
    assertClosedRejected(() -> derived.flatMap(Stream::of));
    assertClosedRejected(() -> derived.flatMapToInt(IntStream::of));
    assertClosedRejected(() -> derived.flatMapToLong(LongStream::of));
    assertClosedRejected(() -> derived.flatMapToDouble(DoubleStream::of));
    assertClosedRejected(() -> derived.mapMulti((x, c) -> c.accept(x)));
    assertClosedRejected(() -> derived.mapMultiToInt((x, c) -> c.accept(x)));
    assertClosedRejected(() -> derived.mapMultiToLong((x, c) -> c.accept(x)));
    assertClosedRejected(() -> derived.mapMultiToDouble((x, c) -> c.accept(x)));
    Comparator<Integer> descending = reverseOrder();
    Gatherer<Integer, ?, List<Integer>> windowFixed = Gatherers.windowFixed(1);
    Collector<Integer, ?, ImmutableList<Integer>> listCollector = toImmutableList();
    assertClosedRejected(derived::distinct);
    assertClosedRejected(derived::sorted);
    assertClosedRejected(() -> derived.sorted(descending));
    assertClosedRejected(() -> derived.peek(_ -> {}));
    assertClosedRejected(() -> derived.limit(1));
    assertClosedRejected(() -> derived.skip(1));
    assertClosedRejected(() -> derived.skip(0));
    assertClosedRejected(() -> derived.takeWhile(x -> x > 0));
    assertClosedRejected(() -> derived.dropWhile(x -> x > 0));
    assertClosedRejected(() -> derived.gather(windowFixed));
    assertClosedRejected(derived::unordered);
    assertClosedRejected(() -> derived.forEach(_ -> {}));
    assertClosedRejected(() -> derived.forEachOrdered(_ -> {}));
    assertClosedRejected(derived::toArray);
    assertClosedRejected(() -> derived.toArray(Integer[]::new));
    assertClosedRejected(() -> derived.reduce(0, Integer::max));
    assertClosedRejected(() -> derived.reduce(Integer::sum));
    assertClosedRejected(() -> derived.reduce(0, Integer::sum, Integer::sum));
    assertClosedRejected(() -> derived.collect(ArrayList::new, List::add, List::addAll));
    assertClosedRejected(() -> derived.collect(listCollector));
    assertClosedRejected(derived::toList);
    assertClosedRejected(() -> derived.min(descending));
    assertClosedRejected(() -> derived.max(descending));
    assertClosedRejected(derived::count);
    assertClosedRejected(() -> derived.anyMatch(x -> x > 0));
    assertClosedRejected(() -> derived.allMatch(x -> x > 0));
    assertClosedRejected(() -> derived.noneMatch(x -> x < 0));
    assertClosedRejected(derived::findFirst);
    assertClosedRejected(derived::findAny);
    assertClosedRejected(derived::spliterator);
    assertClosedRejected(derived::iterator);
    // Rejecting closed ops must not have flipped linkedOrConsumed before checkNotClosing().
    assertClosedRejected(() -> derived.onClose(() -> {}));
    // parallel() still rejects with UnsupportedOperationException; sequential() stays a no-op.
    assertThrows(UnsupportedOperationException.class, derived::parallel);
    assertThat(derived.sequential()).isSameInstanceAs(derived);
  }

  @Test
  public void derivedStage_closeAfterAcquiringIteratorOrSpliteratorSignalsNormalEndOfStream() {
    AtomicBoolean closedForIterator = new AtomicBoolean(false);
    Stream<Integer> derivedForIterator =
        new SequentialOnlyStream<>(
                closeAwareSpliterator(closedForIterator, 42),
                () -> closedForIterator.set(true),
                null)
            .map(x -> x + 1);
    Iterator<Integer> iterator = derivedForIterator.iterator();
    derivedForIterator.close();
    assertThat(closedForIterator.get()).isTrue();
    assertThat(iterator.hasNext()).isFalse();

    AtomicBoolean closedForSpliterator = new AtomicBoolean(false);
    Stream<Integer> derivedForSpliterator =
        new SequentialOnlyStream<>(
                closeAwareSpliterator(closedForSpliterator, 42),
                () -> closedForSpliterator.set(true),
                null)
            .filter(x -> x > 0)
            .sorted();
    Spliterator<Integer> spliterator = derivedForSpliterator.spliterator();
    derivedForSpliterator.close();
    assertThat(closedForSpliterator.get()).isTrue();
    List<Integer> seen = new ArrayList<>();
    assertThat(spliterator.tryAdvance(seen::add)).isFalse();
    assertThat(seen).isEmpty();

    // Mid-traversal close after pulling element 1 of 2 terminates remaining elements cleanly.
    AtomicBoolean closedMidIter = new AtomicBoolean(false);
    Stream<Integer> midIterStream =
        new SequentialOnlyStream<>(
                closeAwareSpliterator(closedMidIter, 10, 20), () -> closedMidIter.set(true), null)
            .map(x -> x + 1);
    Iterator<Integer> midIter = midIterStream.iterator();
    assertThat(midIter.hasNext()).isTrue();
    assertThat(midIter.next()).isEqualTo(11);
    midIterStream.close();
    assertThat(midIter.hasNext()).isFalse();

    AtomicBoolean closedMidSplit = new AtomicBoolean(false);
    Stream<Integer> midSplitStream =
        new SequentialOnlyStream<>(
                closeAwareSpliterator(closedMidSplit, 10, 20), () -> closedMidSplit.set(true), null)
            .map(x -> x + 1);
    Spliterator<Integer> midSplit = midSplitStream.spliterator();
    List<Integer> midSeen = new ArrayList<>();
    assertThat(midSplit.tryAdvance(midSeen::add)).isTrue();
    assertThat(midSeen).containsExactly(11);
    midSplitStream.close();
    assertThat(midSplit.tryAdvance(midSeen::add)).isFalse();
    assertThat(midSeen).containsExactly(11);
  }

  @Test
  public void concurrentClose_withTerminalOperationsNeverThrowsNullPointerException()
      throws Exception {
    // Deterministic mid-traversal overlap: close() completes between element 1 and element 2.
    AtomicBoolean midClosed = new AtomicBoolean(false);
    CountDownLatch inTraversal = new CountDownLatch(1);
    CountDownLatch closeCompleted = new CountDownLatch(1);
    Spliterator<Integer> midOverlapSplit =
        new Spliterators.AbstractSpliterator<Integer>(Long.MAX_VALUE, Spliterator.ORDERED) {
          private int index;

          @Override
          public boolean tryAdvance(Consumer<? super Integer> action) {
            if (midClosed.get() || index >= 2) {
              return false;
            }
            if (index == 0) {
              index++;
              action.accept(42);
              return true;
            }
            inTraversal.countDown();
            try {
              assertThat(closeCompleted.await(5, SECONDS)).isTrue();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new AssertionError(e);
            }
            if (midClosed.get()) {
              return false;
            }
            index++;
            action.accept(99);
            return true;
          }
        };
    Stream<Integer> midStream =
        new SequentialOnlyStream<>(midOverlapSplit, () -> midClosed.set(true), null)
            .map(x -> x + 1);
    AtomicReference<Throwable> midCloseFailure = new AtomicReference<>();
    Thread midCloser =
        Thread.ofVirtual()
            .start(() -> {
              try {
                assertThat(inTraversal.await(5, SECONDS)).isTrue();
                midStream.close();
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                midCloseFailure.set(e);
              } catch (Throwable t) {
                midCloseFailure.set(t);
              } finally {
                closeCompleted.countDown();
              }
            });
    try {
      assertThat(midStream.toList()).containsExactly(43);
      assertThat(midCloser.join(Duration.ofSeconds(5))).isTrue();
    } finally {
      inTraversal.countDown();
      closeCompleted.countDown();
      cleanupThread(midCloser);
    }
    assertThat(midCloseFailure.get()).isNull();
    assertThat(midClosed.get()).isTrue();

    // Stress barrier race between close() and terminal operation entry.
    for (int round = 0; round < 30; round++) {
      AtomicBoolean closed = new AtomicBoolean(false);
      Stream<Integer> derived =
          new SequentialOnlyStream<>(
                  closeAwareSpliterator(closed, 42), () -> closed.set(true), null)
              .map(x -> x + 1);
      CyclicBarrier barrier = new CyclicBarrier(2);
      AtomicReference<Throwable> failure = new AtomicReference<>();
      int opKind = round % 3;

      Thread closer = startAtBarrier(barrier, failure, derived::close);
      try {
        try {
          barrier.await(5, SECONDS);
          switch (opKind) {
            case 0 -> {
              List<Integer> visited = new ArrayList<>();
              derived.forEach(visited::add);
              assertThat(visited).isAnyOf(ImmutableList.of(), ImmutableList.of(43));
            }
            case 1 ->
                assertThat(derived.toList()).isAnyOf(ImmutableList.of(), ImmutableList.of(43));
            default -> assertThat(derived.findFirst()).isAnyOf(Optional.empty(), Optional.of(43));
          }
        } catch (IllegalStateException expectedWhenCloseWins) {
          assertThat(expectedWhenCloseWins).hasMessageThat().contains("already been closed");
        }
        assertThat(closer.join(Duration.ofSeconds(5))).isTrue();
      } finally {
        cleanupThread(closer);
      }
      assertThat(failure.get()).isNull();
      assertThat(closed.get()).isTrue();
    }
  }

  private static Spliterator<Integer> closeAwareSpliterator(AtomicBoolean closed, int... values) {
    return new Spliterators.AbstractSpliterator<Integer>(Long.MAX_VALUE, Spliterator.ORDERED) {
      private int index;

      @Override
      public boolean tryAdvance(Consumer<? super Integer> action) {
        if (closed.get() || index >= values.length) {
          return false;
        }
        action.accept(values[index++]);
        return true;
      }
    };
  }

  private static void assertConsumedPrimitive(BaseStream<?, ?> stream) {
    assertThrows(NullPointerException.class, () -> stream.onClose(null));
    AtomicBoolean leaked = new AtomicBoolean(false);
    assertThrows(IllegalStateException.class, () -> stream.onClose(() -> leaked.set(true)));
    if (stream instanceof IntStream intStream) {
      assertThrows(IllegalStateException.class, intStream::count);
      assertThrows(IllegalStateException.class, () -> intStream.skip(0));
    } else if (stream instanceof LongStream longStream) {
      assertThrows(IllegalStateException.class, longStream::count);
      assertThrows(IllegalStateException.class, () -> longStream.skip(0));
    } else if (stream instanceof DoubleStream doubleStream) {
      assertThrows(IllegalStateException.class, doubleStream::count);
      assertThrows(IllegalStateException.class, () -> doubleStream.skip(0));
    }
    stream.close();
    assertThat(leaked.get()).isFalse();
  }

  @Test
  public void primitiveStreams_closeAfterAcquiringIteratorOrSpliteratorSignalsNormalEndOfStream() {
    AtomicBoolean intIterClosed = new AtomicBoolean(false);
    IntStream intStreamForIter =
        closeAwareStream(intIterClosed, 42, 99).mapToInt(Integer::intValue);
    PrimitiveIterator.OfInt intIter = intStreamForIter.iterator();
    assertThat(intIter.nextInt()).isEqualTo(42);
    intStreamForIter.close();
    assertThat(intIterClosed.get()).isTrue();
    assertThat(intIter.hasNext()).isFalse();

    AtomicBoolean intSplitClosed = new AtomicBoolean(false);
    IntStream intStreamForSplit =
        closeAwareStream(intSplitClosed, 42, 99).mapToInt(Integer::intValue);
    Spliterator.OfInt intSplit = intStreamForSplit.spliterator();
    List<Integer> intDelivered = new ArrayList<>();
    assertThat(intSplit.tryAdvance((int v) -> intDelivered.add(v))).isTrue();
    intStreamForSplit.close();
    assertThat(intSplitClosed.get()).isTrue();
    assertThat(intSplit.tryAdvance((int v) -> intDelivered.add(v))).isFalse();
    assertThat(intSplit.tryAdvance((Integer v) -> intDelivered.add(v))).isFalse();
    assertThat(intDelivered).containsExactly(42);

    AtomicBoolean longIterClosed = new AtomicBoolean(false);
    LongStream longStreamForIter =
        closeAwareStream(longIterClosed, 42, 99).mapToLong(Integer::longValue);
    PrimitiveIterator.OfLong longIter = longStreamForIter.iterator();
    assertThat(longIter.nextLong()).isEqualTo(42L);
    longStreamForIter.close();
    assertThat(longIterClosed.get()).isTrue();
    assertThat(longIter.hasNext()).isFalse();

    AtomicBoolean longSplitClosed = new AtomicBoolean(false);
    LongStream longStreamForSplit =
        closeAwareStream(longSplitClosed, 42, 99).mapToLong(Integer::longValue);
    Spliterator.OfLong longSplit = longStreamForSplit.spliterator();
    List<Long> longDelivered = new ArrayList<>();
    assertThat(longSplit.tryAdvance((long v) -> longDelivered.add(v))).isTrue();
    longStreamForSplit.close();
    assertThat(longSplitClosed.get()).isTrue();
    assertThat(longSplit.tryAdvance((long v) -> longDelivered.add(v))).isFalse();
    assertThat(longSplit.tryAdvance((Long v) -> longDelivered.add(v))).isFalse();
    assertThat(longDelivered).containsExactly(42L);

    AtomicBoolean doubleIterClosed = new AtomicBoolean(false);
    DoubleStream doubleStreamForIter =
        closeAwareStream(doubleIterClosed, 42, 99).mapToDouble(Integer::doubleValue);
    PrimitiveIterator.OfDouble doubleIter = doubleStreamForIter.iterator();
    assertThat(doubleIter.nextDouble()).isEqualTo(42.0);
    doubleStreamForIter.close();
    assertThat(doubleIterClosed.get()).isTrue();
    assertThat(doubleIter.hasNext()).isFalse();

    AtomicBoolean doubleSplitClosed = new AtomicBoolean(false);
    DoubleStream doubleStreamForSplit =
        closeAwareStream(doubleSplitClosed, 42, 99).mapToDouble(Integer::doubleValue);
    Spliterator.OfDouble doubleSplit = doubleStreamForSplit.spliterator();
    List<Double> doubleDelivered = new ArrayList<>();
    assertThat(doubleSplit.tryAdvance((double v) -> doubleDelivered.add(v))).isTrue();
    doubleStreamForSplit.close();
    assertThat(doubleSplitClosed.get()).isTrue();
    assertThat(doubleSplit.tryAdvance((double v) -> doubleDelivered.add(v))).isFalse();
    assertThat(doubleSplit.tryAdvance((Double v) -> doubleDelivered.add(v))).isFalse();
    assertThat(doubleDelivered).containsExactly(42.0);
  }

  @Test
  public void primitiveStreams_postCloseRejectionAndConcurrentCloseWaits() throws Exception {
    // Closing an intermediate primitive stage blocks all downstream ops across Int/Long/Double.
    AtomicBoolean leaked = new AtomicBoolean(false);
    Stream<Integer> baseInt = sequentialOf(1, 2, 3);
    IntStream midInt = baseInt.mapToInt(Integer::intValue);
    assertThrows(IllegalStateException.class, () -> baseInt.onClose(() -> leaked.set(true)));
    IntStream derivedInt = midInt.filter(x -> x > 0);
    assertThrows(IllegalStateException.class, () -> midInt.onClose(() -> leaked.set(true)));
    midInt.close();
    derivedInt.close();
    assertThat(leaked.get()).isFalse();
    assertThrows(NullPointerException.class, () -> derivedInt.onClose(null));
    assertClosedRejected(() -> derivedInt.onClose(() -> {}));
    assertClosedRejected(() -> derivedInt.filter(x -> x > 1));
    assertClosedRejected(() -> derivedInt.map(x -> x + 1));
    assertClosedRejected(() -> derivedInt.mapToObj(Integer::valueOf));
    assertClosedRejected(() -> derivedInt.mapToLong(x -> x));
    assertClosedRejected(() -> derivedInt.mapToDouble(x -> x));
    assertClosedRejected(() -> derivedInt.flatMap(IntStream::of));
    assertClosedRejected(() -> derivedInt.mapMulti((x, c) -> c.accept(x)));
    assertClosedRejected(derivedInt::distinct);
    assertClosedRejected(derivedInt::sorted);
    assertClosedRejected(() -> derivedInt.peek(_ -> {}));
    assertClosedRejected(() -> derivedInt.limit(1));
    assertClosedRejected(() -> derivedInt.skip(1));
    assertClosedRejected(() -> derivedInt.skip(0));
    assertClosedRejected(() -> derivedInt.takeWhile(x -> x > 0));
    assertClosedRejected(() -> derivedInt.dropWhile(x -> x > 0));
    assertClosedRejected(derivedInt::unordered);
    assertClosedRejected(() -> derivedInt.forEach(_ -> {}));
    assertClosedRejected(() -> derivedInt.forEachOrdered(_ -> {}));
    assertClosedRejected(derivedInt::toArray);
    assertClosedRejected(() -> derivedInt.reduce(0, Integer::sum));
    assertClosedRejected(() -> derivedInt.reduce(Integer::sum));
    assertClosedRejected(
        () -> derivedInt.collect(StringBuilder::new, StringBuilder::append, StringBuilder::append));
    assertClosedRejected(derivedInt::sum);
    assertClosedRejected(derivedInt::min);
    assertClosedRejected(derivedInt::max);
    assertClosedRejected(derivedInt::count);
    assertClosedRejected(derivedInt::average);
    assertClosedRejected(derivedInt::summaryStatistics);
    assertClosedRejected(() -> derivedInt.anyMatch(x -> x > 0));
    assertClosedRejected(() -> derivedInt.allMatch(x -> x > 0));
    assertClosedRejected(() -> derivedInt.noneMatch(x -> x < 0));
    assertClosedRejected(derivedInt::findFirst);
    assertClosedRejected(derivedInt::findAny);
    assertClosedRejected(derivedInt::asLongStream);
    assertClosedRejected(derivedInt::asDoubleStream);
    assertClosedRejected(derivedInt::boxed);
    assertClosedRejected(derivedInt::spliterator);
    assertClosedRejected(derivedInt::iterator);
    assertClosedRejected(() -> derivedInt.onClose(() -> {}));
    assertSequential(derivedInt);

    Stream<Long> baseLong = sequentialOf(1L, 2L);
    LongStream midLong = baseLong.mapToLong(Long::longValue);
    assertThrows(IllegalStateException.class, () -> baseLong.onClose(() -> leaked.set(true)));
    LongStream derivedLong = midLong.filter(x -> x > 0L);
    assertThrows(IllegalStateException.class, () -> midLong.onClose(() -> leaked.set(true)));
    midLong.close();
    derivedLong.close();
    assertThat(leaked.get()).isFalse();
    assertThrows(NullPointerException.class, () -> derivedLong.onClose(null));
    assertClosedRejected(() -> derivedLong.onClose(() -> {}));
    assertClosedRejected(() -> derivedLong.filter(x -> x > 1L));
    assertClosedRejected(() -> derivedLong.map(x -> x + 1L));
    assertClosedRejected(() -> derivedLong.mapToObj(Long::valueOf));
    assertClosedRejected(() -> derivedLong.mapToInt(x -> (int) x));
    assertClosedRejected(() -> derivedLong.mapToDouble(x -> x));
    assertClosedRejected(() -> derivedLong.flatMap(LongStream::of));
    assertClosedRejected(() -> derivedLong.mapMulti((x, c) -> c.accept(x)));
    assertClosedRejected(derivedLong::distinct);
    assertClosedRejected(derivedLong::sorted);
    assertClosedRejected(() -> derivedLong.peek(_ -> {}));
    assertClosedRejected(() -> derivedLong.limit(1));
    assertClosedRejected(() -> derivedLong.skip(1));
    assertClosedRejected(() -> derivedLong.skip(0));
    assertClosedRejected(() -> derivedLong.takeWhile(x -> x > 0L));
    assertClosedRejected(() -> derivedLong.dropWhile(x -> x > 0L));
    assertClosedRejected(derivedLong::unordered);
    assertClosedRejected(() -> derivedLong.forEach(_ -> {}));
    assertClosedRejected(() -> derivedLong.forEachOrdered(_ -> {}));
    assertClosedRejected(derivedLong::toArray);
    assertClosedRejected(() -> derivedLong.reduce(0L, Long::sum));
    assertClosedRejected(() -> derivedLong.reduce(Long::sum));
    assertClosedRejected(() ->
        derivedLong.collect(StringBuilder::new, StringBuilder::append, StringBuilder::append));
    assertClosedRejected(derivedLong::sum);
    assertClosedRejected(derivedLong::min);
    assertClosedRejected(derivedLong::max);
    assertClosedRejected(derivedLong::count);
    assertClosedRejected(derivedLong::average);
    assertClosedRejected(derivedLong::summaryStatistics);
    assertClosedRejected(() -> derivedLong.anyMatch(x -> x > 0L));
    assertClosedRejected(() -> derivedLong.allMatch(x -> x > 0L));
    assertClosedRejected(() -> derivedLong.noneMatch(x -> x < 0L));
    assertClosedRejected(derivedLong::findFirst);
    assertClosedRejected(derivedLong::findAny);
    assertClosedRejected(derivedLong::asDoubleStream);
    assertClosedRejected(derivedLong::boxed);
    assertClosedRejected(derivedLong::spliterator);
    assertClosedRejected(derivedLong::iterator);
    assertClosedRejected(() -> derivedLong.onClose(() -> {}));
    assertSequential(derivedLong);

    Stream<Double> baseDouble = sequentialOf(1.0, 2.0);
    DoubleStream midDouble = baseDouble.mapToDouble(Double::doubleValue);
    assertThrows(IllegalStateException.class, () -> baseDouble.onClose(() -> leaked.set(true)));
    DoubleStream derivedDouble = midDouble.filter(x -> x > 0.0);
    assertThrows(IllegalStateException.class, () -> midDouble.onClose(() -> leaked.set(true)));
    midDouble.close();
    derivedDouble.close();
    assertThat(leaked.get()).isFalse();
    assertThrows(NullPointerException.class, () -> derivedDouble.onClose(null));
    assertClosedRejected(() -> derivedDouble.onClose(() -> {}));
    assertClosedRejected(() -> derivedDouble.filter(x -> x > 1.0));
    assertClosedRejected(() -> derivedDouble.map(x -> x + 1.0));
    assertClosedRejected(() -> derivedDouble.mapToObj(Double::valueOf));
    assertClosedRejected(() -> derivedDouble.mapToInt(x -> (int) x));
    assertClosedRejected(() -> derivedDouble.mapToLong(x -> (long) x));
    assertClosedRejected(() -> derivedDouble.flatMap(DoubleStream::of));
    assertClosedRejected(() -> derivedDouble.mapMulti((x, c) -> c.accept(x)));
    assertClosedRejected(derivedDouble::distinct);
    assertClosedRejected(derivedDouble::sorted);
    assertClosedRejected(() -> derivedDouble.peek(_ -> {}));
    assertClosedRejected(() -> derivedDouble.limit(1));
    assertClosedRejected(() -> derivedDouble.skip(1));
    assertClosedRejected(() -> derivedDouble.skip(0));
    assertClosedRejected(() -> derivedDouble.takeWhile(x -> x > 0.0));
    assertClosedRejected(() -> derivedDouble.dropWhile(x -> x > 0.0));
    assertClosedRejected(derivedDouble::unordered);
    assertClosedRejected(() -> derivedDouble.forEach(_ -> {}));
    assertClosedRejected(() -> derivedDouble.forEachOrdered(_ -> {}));
    assertClosedRejected(derivedDouble::toArray);
    assertClosedRejected(() -> derivedDouble.reduce(0.0, Double::sum));
    assertClosedRejected(() -> derivedDouble.reduce(Double::sum));
    assertClosedRejected(() ->
        derivedDouble.collect(StringBuilder::new, StringBuilder::append, StringBuilder::append));
    assertClosedRejected(derivedDouble::sum);
    assertClosedRejected(derivedDouble::min);
    assertClosedRejected(derivedDouble::max);
    assertClosedRejected(derivedDouble::count);
    assertClosedRejected(derivedDouble::average);
    assertClosedRejected(derivedDouble::summaryStatistics);
    assertClosedRejected(() -> derivedDouble.anyMatch(x -> x > 0.0));
    assertClosedRejected(() -> derivedDouble.allMatch(x -> x > 0.0));
    assertClosedRejected(() -> derivedDouble.noneMatch(x -> x < 0.0));
    assertClosedRejected(derivedDouble::findFirst);
    assertClosedRejected(derivedDouble::findAny);
    assertClosedRejected(derivedDouble::boxed);
    assertClosedRejected(derivedDouble::spliterator);
    assertClosedRejected(derivedDouble::iterator);
    assertClosedRejected(() -> derivedDouble.onClose(() -> {}));
    assertSequential(derivedDouble);

    // Closed unordered primitive streams reject unordered() via requireOpenAndUnlinked().
    IntStream closedUnorderedInt = sequentialInts(1).unordered();
    closedUnorderedInt.close();
    assertClosedRejected(closedUnorderedInt::unordered);
    LongStream closedUnorderedLong = sequentialLongs(1L).unordered();
    closedUnorderedLong.close();
    assertClosedRejected(closedUnorderedLong::unordered);
    DoubleStream closedUnorderedDouble = sequentialDoubles(1.0).unordered();
    closedUnorderedDouble.close();
    assertClosedRejected(closedUnorderedDouble::unordered);

    // Concurrent close across base object stream and derived primitive stream waits for onClose,
    // while concurrent onClose() on derived primitive streams fails fast without deadlocking.
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch secondEnteredPreClose = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicBoolean finished = new AtomicBoolean(false);
    AtomicBoolean sawFinished = new AtomicBoolean(false);
    CountDownLatch secondDone = new CountDownLatch(1);
    AtomicReference<Throwable> error = new AtomicReference<>();

    Stream<Integer> raceBase =
        new SequentialOnlyStream<>(
            Arrays.spliterator(new Integer[] {1}),
            () -> {
              entered.countDown();
              try {
                assertThat(release.await(5, SECONDS)).isTrue();
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                error.compareAndSet(null, e);
              } catch (Throwable t) {
                error.compareAndSet(null, t);
              } finally {
                finished.set(true);
              }
            },
            () -> {
              if (Thread.currentThread().getName().equals("prim-second-closer")) {
                secondEnteredPreClose.countDown();
              }
            });
    IntStream raceInt = raceBase.mapToInt(Integer::intValue);

    Thread t1 = null;
    Thread t2 = null;
    try {
      t1 =
          Thread.ofVirtual()
              .start(() -> {
                try {
                  raceBase.close();
                } catch (Throwable t) {
                  error.compareAndSet(null, t);
                }
              });
      assertThat(entered.await(5, SECONDS)).isTrue();
      t2 =
          Thread.ofPlatform()
              .daemon()
              .name("prim-second-closer")
              .start(() -> {
                try {
                  raceInt.close();
                  sawFinished.set(finished.get());
                } catch (Throwable t) {
                  error.compareAndSet(null, t);
                } finally {
                  secondDone.countDown();
                }
              });
      assertThat(secondEnteredPreClose.await(5, SECONDS)).isTrue();
      awaitWaitingState(t2);
      assertThat(secondDone.getCount()).isEqualTo(1);
      assertClosedRejected(() -> raceInt.onClose(() -> {}));
      release.countDown();
      assertThat(t1.join(Duration.ofSeconds(5))).isTrue();
      assertThat(t2.join(Duration.ofSeconds(5))).isTrue();
    } finally {
      release.countDown();
      cleanupThread(t1);
      cleanupThread(t2);
    }
    assertThat(error.get()).isNull();
    assertThat(sawFinished.get()).isTrue();
  }

  @Test
  public void
      primitiveStreams_eagerArgumentAndBoundValidation_preservesOpenStateAndPrecedesClose() {
    // Open IntStream: invalid args/bounds never poison linkedOrConsumed or pull elements.
    try (IntStream openInt = sequentialInts(1, 2)) {
      assertThrows(NullPointerException.class, () -> openInt.filter(null));
      assertThrows(NullPointerException.class, () -> openInt.map(null));
      assertThrows(NullPointerException.class, () -> openInt.mapToObj(null));
      assertThrows(NullPointerException.class, () -> openInt.mapToLong(null));
      assertThrows(NullPointerException.class, () -> openInt.mapToDouble(null));
      assertThrows(NullPointerException.class, () -> openInt.flatMap(null));
      assertThrows(NullPointerException.class, () -> openInt.mapMulti(null));
      assertThrows(NullPointerException.class, () -> openInt.peek(null));
      assertThrows(IllegalArgumentException.class, () -> openInt.limit(-1));
      assertThrows(IllegalArgumentException.class, () -> openInt.skip(-1));
      assertThrows(NullPointerException.class, () -> openInt.takeWhile(null));
      assertThrows(NullPointerException.class, () -> openInt.dropWhile(null));
      assertThrows(NullPointerException.class, () -> openInt.forEach(null));
      assertThrows(NullPointerException.class, () -> openInt.forEachOrdered(null));
      assertThrows(NullPointerException.class, () -> openInt.reduce(0, null));
      assertThrows(NullPointerException.class, () -> openInt.reduce(null));
      assertThrows(
          NullPointerException.class,
          () -> openInt.<StringBuilder>collect(null, StringBuilder::append, StringBuilder::append));
      assertThrows(
          NullPointerException.class,
          () -> openInt.collect(StringBuilder::new, null, StringBuilder::append));
      assertThrows(
          NullPointerException.class,
          () -> openInt.collect(StringBuilder::new, StringBuilder::append, null));
      assertThrows(NullPointerException.class, () -> openInt.anyMatch(null));
      assertThrows(NullPointerException.class, () -> openInt.allMatch(null));
      assertThrows(NullPointerException.class, () -> openInt.noneMatch(null));
      assertThrows(NullPointerException.class, () -> openInt.onClose(null));

      AtomicBoolean closed = new AtomicBoolean(false);
      var _ = openInt.onClose(() -> closed.set(true));
      assertThat(openInt.sum()).isEqualTo(3);
      openInt.close();
      assertThat(closed.get()).isTrue();
    }

    // Closed IntStream: argument/bound validation precedes closed-state IllegalStateException.
    IntStream closedInt = sequentialInts(1, 2);
    closedInt.close();
    assertThrows(NullPointerException.class, () -> closedInt.filter(null));
    assertThrows(NullPointerException.class, () -> closedInt.map(null));
    assertThrows(NullPointerException.class, () -> closedInt.mapToObj(null));
    assertThrows(NullPointerException.class, () -> closedInt.mapToLong(null));
    assertThrows(NullPointerException.class, () -> closedInt.mapToDouble(null));
    assertThrows(NullPointerException.class, () -> closedInt.flatMap(null));
    assertThrows(NullPointerException.class, () -> closedInt.mapMulti(null));
    assertThrows(NullPointerException.class, () -> closedInt.peek(null));
    assertThrows(IllegalArgumentException.class, () -> closedInt.limit(-1));
    assertThrows(IllegalArgumentException.class, () -> closedInt.skip(-1));
    assertThrows(NullPointerException.class, () -> closedInt.takeWhile(null));
    assertThrows(NullPointerException.class, () -> closedInt.dropWhile(null));
    assertThrows(NullPointerException.class, () -> closedInt.forEach(null));
    assertThrows(NullPointerException.class, () -> closedInt.forEachOrdered(null));
    assertThrows(NullPointerException.class, () -> closedInt.reduce(0, null));
    assertThrows(NullPointerException.class, () -> closedInt.reduce(null));
    assertThrows(
        NullPointerException.class,
        () -> closedInt.<StringBuilder>collect(null, StringBuilder::append, StringBuilder::append));
    assertThrows(
        NullPointerException.class,
        () -> closedInt.collect(StringBuilder::new, null, StringBuilder::append));
    assertThrows(
        NullPointerException.class,
        () -> closedInt.collect(StringBuilder::new, StringBuilder::append, null));
    assertThrows(NullPointerException.class, () -> closedInt.anyMatch(null));
    assertThrows(NullPointerException.class, () -> closedInt.allMatch(null));
    assertThrows(NullPointerException.class, () -> closedInt.noneMatch(null));
    assertThrows(NullPointerException.class, () -> closedInt.onClose(null));

    // Open & closed LongStream
    try (LongStream openLong = sequentialLongs(1L, 2L)) {
      assertThrows(NullPointerException.class, () -> openLong.filter(null));
      assertThrows(NullPointerException.class, () -> openLong.map(null));
      assertThrows(NullPointerException.class, () -> openLong.mapToObj(null));
      assertThrows(NullPointerException.class, () -> openLong.mapToInt(null));
      assertThrows(NullPointerException.class, () -> openLong.mapToDouble(null));
      assertThrows(NullPointerException.class, () -> openLong.flatMap(null));
      assertThrows(NullPointerException.class, () -> openLong.mapMulti(null));
      assertThrows(NullPointerException.class, () -> openLong.peek(null));
      assertThrows(IllegalArgumentException.class, () -> openLong.limit(-1));
      assertThrows(IllegalArgumentException.class, () -> openLong.skip(-1));
      assertThrows(NullPointerException.class, () -> openLong.takeWhile(null));
      assertThrows(NullPointerException.class, () -> openLong.dropWhile(null));
      assertThrows(NullPointerException.class, () -> openLong.forEach(null));
      assertThrows(NullPointerException.class, () -> openLong.forEachOrdered(null));
      assertThrows(NullPointerException.class, () -> openLong.reduce(0L, null));
      assertThrows(NullPointerException.class, () -> openLong.reduce(null));
      assertThrows(
          NullPointerException.class,
          () ->
              openLong.<StringBuilder>collect(null, StringBuilder::append, StringBuilder::append));
      assertThrows(
          NullPointerException.class,
          () -> openLong.collect(StringBuilder::new, null, StringBuilder::append));
      assertThrows(
          NullPointerException.class,
          () -> openLong.collect(StringBuilder::new, StringBuilder::append, null));
      assertThrows(NullPointerException.class, () -> openLong.anyMatch(null));
      assertThrows(NullPointerException.class, () -> openLong.allMatch(null));
      assertThrows(NullPointerException.class, () -> openLong.noneMatch(null));
      assertThrows(NullPointerException.class, () -> openLong.onClose(null));
      assertThat(openLong.sum()).isEqualTo(3L);
    }
    LongStream closedLong = sequentialLongs(1L, 2L);
    closedLong.close();
    assertThrows(NullPointerException.class, () -> closedLong.filter(null));
    assertThrows(NullPointerException.class, () -> closedLong.map(null));
    assertThrows(NullPointerException.class, () -> closedLong.mapToObj(null));
    assertThrows(NullPointerException.class, () -> closedLong.mapToInt(null));
    assertThrows(NullPointerException.class, () -> closedLong.mapToDouble(null));
    assertThrows(NullPointerException.class, () -> closedLong.flatMap(null));
    assertThrows(NullPointerException.class, () -> closedLong.mapMulti(null));
    assertThrows(NullPointerException.class, () -> closedLong.peek(null));
    assertThrows(IllegalArgumentException.class, () -> closedLong.limit(-1));
    assertThrows(IllegalArgumentException.class, () -> closedLong.skip(-1));
    assertThrows(NullPointerException.class, () -> closedLong.takeWhile(null));
    assertThrows(NullPointerException.class, () -> closedLong.dropWhile(null));
    assertThrows(NullPointerException.class, () -> closedLong.forEach(null));
    assertThrows(NullPointerException.class, () -> closedLong.forEachOrdered(null));
    assertThrows(NullPointerException.class, () -> closedLong.reduce(0L, null));
    assertThrows(NullPointerException.class, () -> closedLong.reduce(null));
    assertThrows(
        NullPointerException.class,
        () ->
            closedLong.<StringBuilder>collect(null, StringBuilder::append, StringBuilder::append));
    assertThrows(
        NullPointerException.class,
        () -> closedLong.collect(StringBuilder::new, null, StringBuilder::append));
    assertThrows(
        NullPointerException.class,
        () -> closedLong.collect(StringBuilder::new, StringBuilder::append, null));
    assertThrows(NullPointerException.class, () -> closedLong.anyMatch(null));
    assertThrows(NullPointerException.class, () -> closedLong.allMatch(null));
    assertThrows(NullPointerException.class, () -> closedLong.noneMatch(null));
    assertThrows(NullPointerException.class, () -> closedLong.onClose(null));

    // Open & closed DoubleStream
    try (DoubleStream openDouble = sequentialDoubles(1.0, 2.0)) {
      assertThrows(NullPointerException.class, () -> openDouble.filter(null));
      assertThrows(NullPointerException.class, () -> openDouble.map(null));
      assertThrows(NullPointerException.class, () -> openDouble.mapToObj(null));
      assertThrows(NullPointerException.class, () -> openDouble.mapToInt(null));
      assertThrows(NullPointerException.class, () -> openDouble.mapToLong(null));
      assertThrows(NullPointerException.class, () -> openDouble.flatMap(null));
      assertThrows(NullPointerException.class, () -> openDouble.mapMulti(null));
      assertThrows(NullPointerException.class, () -> openDouble.peek(null));
      assertThrows(IllegalArgumentException.class, () -> openDouble.limit(-1));
      assertThrows(IllegalArgumentException.class, () -> openDouble.skip(-1));
      assertThrows(NullPointerException.class, () -> openDouble.takeWhile(null));
      assertThrows(NullPointerException.class, () -> openDouble.dropWhile(null));
      assertThrows(NullPointerException.class, () -> openDouble.forEach(null));
      assertThrows(NullPointerException.class, () -> openDouble.forEachOrdered(null));
      assertThrows(NullPointerException.class, () -> openDouble.reduce(0.0, null));
      assertThrows(NullPointerException.class, () -> openDouble.reduce(null));
      assertThrows(
          NullPointerException.class,
          () ->
              openDouble.<StringBuilder>collect(
                  null, StringBuilder::append, StringBuilder::append));
      assertThrows(
          NullPointerException.class,
          () -> openDouble.collect(StringBuilder::new, null, StringBuilder::append));
      assertThrows(
          NullPointerException.class,
          () -> openDouble.collect(StringBuilder::new, StringBuilder::append, null));
      assertThrows(NullPointerException.class, () -> openDouble.anyMatch(null));
      assertThrows(NullPointerException.class, () -> openDouble.allMatch(null));
      assertThrows(NullPointerException.class, () -> openDouble.noneMatch(null));
      assertThrows(NullPointerException.class, () -> openDouble.onClose(null));
      assertThat(openDouble.sum()).isEqualTo(3.0);
    }
    DoubleStream closedDouble = sequentialDoubles(1.0, 2.0);
    closedDouble.close();
    assertThrows(NullPointerException.class, () -> closedDouble.filter(null));
    assertThrows(NullPointerException.class, () -> closedDouble.map(null));
    assertThrows(NullPointerException.class, () -> closedDouble.mapToObj(null));
    assertThrows(NullPointerException.class, () -> closedDouble.mapToInt(null));
    assertThrows(NullPointerException.class, () -> closedDouble.mapToLong(null));
    assertThrows(NullPointerException.class, () -> closedDouble.flatMap(null));
    assertThrows(NullPointerException.class, () -> closedDouble.mapMulti(null));
    assertThrows(NullPointerException.class, () -> closedDouble.peek(null));
    assertThrows(IllegalArgumentException.class, () -> closedDouble.limit(-1));
    assertThrows(IllegalArgumentException.class, () -> closedDouble.skip(-1));
    assertThrows(NullPointerException.class, () -> closedDouble.takeWhile(null));
    assertThrows(NullPointerException.class, () -> closedDouble.dropWhile(null));
    assertThrows(NullPointerException.class, () -> closedDouble.forEach(null));
    assertThrows(NullPointerException.class, () -> closedDouble.forEachOrdered(null));
    assertThrows(NullPointerException.class, () -> closedDouble.reduce(0.0, null));
    assertThrows(NullPointerException.class, () -> closedDouble.reduce(null));
    assertThrows(
        NullPointerException.class,
        () ->
            closedDouble.<StringBuilder>collect(
                null, StringBuilder::append, StringBuilder::append));
    assertThrows(
        NullPointerException.class,
        () -> closedDouble.collect(StringBuilder::new, null, StringBuilder::append));
    assertThrows(
        NullPointerException.class,
        () -> closedDouble.collect(StringBuilder::new, StringBuilder::append, null));
    assertThrows(NullPointerException.class, () -> closedDouble.anyMatch(null));
    assertThrows(NullPointerException.class, () -> closedDouble.allMatch(null));
    assertThrows(NullPointerException.class, () -> closedDouble.noneMatch(null));
    assertThrows(NullPointerException.class, () -> closedDouble.onClose(null));
  }

  @Test
  public void primitiveStreams_orderedTrackingSkipZeroAndConcurrentStageClaim() throws Exception {
    // IntStream: skip(0), unordered() self-reuse, sorted() restores ORDERED, and unordered
    // propagates through boxed()/mapToObj() back to SequentialOnlyStream.
    IntStream intBase = sequentialInts(3, 1, 2);
    assertThat(intBase.skip(0)).isSameInstanceAs(intBase);
    IntStream intUnordered = intBase.unordered();
    assertThat(intUnordered).isNotSameInstanceAs(intBase);
    assertThat(intUnordered.unordered()).isSameInstanceAs(intUnordered);
    assertThat(intUnordered.spliterator().hasCharacteristics(Spliterator.ORDERED)).isFalse();
    assertThrows(IllegalStateException.class, intUnordered::unordered);
    assertThrows(IllegalStateException.class, () -> intUnordered.skip(0));

    Stream<Integer> unorderedIntBoxed = sequentialInts(1, 2).unordered().boxed();
    assertThat(unorderedIntBoxed.unordered()).isSameInstanceAs(unorderedIntBoxed);
    assertThat(unorderedIntBoxed.spliterator().hasCharacteristics(Spliterator.ORDERED)).isFalse();

    Stream<String> unorderedIntToObj =
        sequentialOf(1, 2).unordered().mapToInt(Integer::intValue).mapToObj(i -> "i=" + i);
    assertThat(unorderedIntToObj.unordered()).isSameInstanceAs(unorderedIntToObj);
    assertThat(unorderedIntToObj.spliterator().hasCharacteristics(Spliterator.ORDERED)).isFalse();

    // Same-type intermediate op preserves ordered=false (kills AbstractSequentialStream.wrap(S)).
    IntStream unorderedIntFiltered = sequentialInts(1, 2).unordered().filter(x -> x > 0);
    assertThat(unorderedIntFiltered.unordered()).isSameInstanceAs(unorderedIntFiltered);

    IntStream intSorted = sequentialInts(3, 1, 2).unordered().sorted();
    IntStream intReUnordered = intSorted.unordered();
    assertThat(intReUnordered).isNotSameInstanceAs(intSorted);
    assertThat(intReUnordered.spliterator().hasCharacteristics(Spliterator.ORDERED)).isFalse();

    // LongStream: skip(0), unordered(), sorted(), and unordered propagation through wrapLong/boxed.
    LongStream unorderedFromObjLong = sequentialOf(1, 2).unordered().mapToLong(Integer::longValue);
    assertThat(unorderedFromObjLong.unordered()).isSameInstanceAs(unorderedFromObjLong);
    LongStream longBase = sequentialLongs(3L, 1L, 2L);
    assertThat(longBase.skip(0)).isSameInstanceAs(longBase);
    LongStream longUnordered = longBase.unordered();
    assertThat(longUnordered).isNotSameInstanceAs(longBase);
    assertThat(longUnordered.unordered()).isSameInstanceAs(longUnordered);
    assertThat(longUnordered.spliterator().hasCharacteristics(Spliterator.ORDERED)).isFalse();
    assertThrows(IllegalStateException.class, longUnordered::unordered);
    assertThrows(IllegalStateException.class, () -> longUnordered.skip(0));

    Stream<Long> unorderedLongBoxed = sequentialLongs(1L, 2L).unordered().boxed();
    assertThat(unorderedLongBoxed.unordered()).isSameInstanceAs(unorderedLongBoxed);
    Stream<String> unorderedLongToObj = sequentialLongs(1L, 2L).unordered().mapToObj(l -> "l=" + l);
    assertThat(unorderedLongToObj.unordered()).isSameInstanceAs(unorderedLongToObj);
    LongStream longSorted = sequentialLongs(3L, 1L, 2L).unordered().sorted();
    assertThat(longSorted.unordered()).isNotSameInstanceAs(longSorted);

    // DoubleStream: skip(0), unordered(), sorted(), and unordered propagation through
    // wrapDouble/boxed/mapToObj.
    DoubleStream unorderedFromObjDouble =
        sequentialOf(1, 2).unordered().mapToDouble(Integer::doubleValue);
    assertThat(unorderedFromObjDouble.unordered()).isSameInstanceAs(unorderedFromObjDouble);
    DoubleStream doubleBase = sequentialDoubles(3.0, 1.0, 2.0);
    assertThat(doubleBase.skip(0)).isSameInstanceAs(doubleBase);
    DoubleStream doubleUnordered = doubleBase.unordered();
    assertThat(doubleUnordered).isNotSameInstanceAs(doubleBase);
    assertThat(doubleUnordered.unordered()).isSameInstanceAs(doubleUnordered);
    assertThat(doubleUnordered.spliterator().hasCharacteristics(Spliterator.ORDERED)).isFalse();
    assertThrows(IllegalStateException.class, doubleUnordered::unordered);
    assertThrows(IllegalStateException.class, () -> doubleUnordered.skip(0));

    Stream<Double> unorderedDoubleBoxed = sequentialDoubles(1.0, 2.0).unordered().boxed();
    assertThat(unorderedDoubleBoxed.unordered()).isSameInstanceAs(unorderedDoubleBoxed);
    Stream<String> unorderedDoubleToObj =
        sequentialDoubles(1.0, 2.0).unordered().mapToObj(d -> "d=" + d);
    assertThat(unorderedDoubleToObj.unordered()).isSameInstanceAs(unorderedDoubleToObj);
    DoubleStream doubleSorted = sequentialDoubles(3.0, 1.0, 2.0).unordered().sorted();
    assertThat(doubleSorted.unordered()).isNotSameInstanceAs(doubleSorted);

    // Concurrent stage claim across primitive streams rejects the second caller with ISE.
    for (int round = 0; round < 12; round++) {
      CyclicBarrier barrier = new CyclicBarrier(2);
      AtomicInteger successes = new AtomicInteger();
      AtomicInteger iseCount = new AtomicInteger();
      AtomicReference<Throwable> unexpected = new AtomicReference<>();
      int kind = round % 3;
      boolean terminal = (round / 3) % 2 == 0;
      IntStream intRace = kind == 0 ? sequentialInts(1, 2, 3) : null;
      LongStream longRace = kind == 1 ? sequentialLongs(1L, 2L, 3L) : null;
      DoubleStream doubleRace = kind == 2 ? sequentialDoubles(1.0, 2.0, 3.0) : null;

      Runnable raceAction =
          () -> {
            try {
              if (intRace != null) {
                if (terminal) {
                  assertThat(intRace.sum()).isEqualTo(6);
                } else {
                  var _ = intRace.map(x -> x + 1);
                }
              } else if (longRace != null) {
                if (terminal) {
                  assertThat(longRace.sum()).isEqualTo(6L);
                } else {
                  var _ = longRace.map(x -> x + 1L);
                }
              } else {
                if (terminal) {
                  assertThat(doubleRace.sum()).isEqualTo(6.0);
                } else {
                  var _ = doubleRace.map(x -> x + 1.0);
                }
              }
              successes.incrementAndGet();
            } catch (IllegalStateException expected) {
              iseCount.incrementAndGet();
            }
          };

      Thread peer = startAtBarrier(barrier, unexpected, raceAction);
      try {
        barrier.await(5, SECONDS);
        raceAction.run();
        assertThat(peer.join(Duration.ofSeconds(5))).isTrue();
      } finally {
        cleanupThread(peer);
      }
      assertThat(unexpected.get()).isNull();
      assertThat(successes.get()).isEqualTo(1);
      assertThat(iseCount.get()).isEqualTo(1);
    }
  }

  @Test
  public void primitiveStreams_rejectParallelAcrossIntermediateOpsAndConversions() {
    // Standalone checks for ops that could be masked in mega-chains (flatMap expansion, limit(0)).
    assertThat(sequentialInts(1, 2).flatMap(x -> IntStream.of(x, x + 10)).toArray())
        .asList()
        .containsExactly(1, 11, 2, 12)
        .inOrder();
    assertThat(sequentialInts(1, 2).limit(0).toArray()).isEmpty();
    assertThat(sequentialLongs(1L, 2L).flatMap(x -> LongStream.of(x, x + 10L)).toArray())
        .asList()
        .containsExactly(1L, 11L, 2L, 12L)
        .inOrder();
    assertThat(sequentialLongs(1L, 2L).limit(0).toArray()).isEmpty();
    assertThat(sequentialDoubles(1.0, 2.0).flatMap(x -> DoubleStream.of(x, x + 10.0)).toArray())
        .usingExactEquality()
        .containsExactly(1.0, 11.0, 2.0, 12.0)
        .inOrder();
    assertThat(sequentialDoubles(1.0, 2.0).limit(0).toArray()).isEmpty();

    // IntStream intermediate pipeline + conversions
    List<Integer> peekedInts = new ArrayList<>();
    try (IntStream ints =
        sequentialInts(-1, 5, 3, 2, 4)
            .filter(x -> x > 0) // -> [5, 3, 2, 4]
            .map(x -> x * 2) // -> [10, 6, 4, 8]
            .flatMap(x -> IntStream.of(x, x))
            .mapMulti((x, c) -> c.accept(x + 1)) // -> [11, 11, 7, 7, 5, 5, 9, 9]
            .distinct() // -> [11, 7, 5, 9]
            .sorted() // -> [5, 7, 9, 11]
            .peek(peekedInts::add)
            .dropWhile(x -> x == 5) // -> [7, 9, 11]
            .skip(1) // -> [9, 11]
            .takeWhile(x -> x < 11) // -> [9]
            .sequential()
            .unordered()
            .onClose(() -> {})) {
      assertSequential(ints);
      Stream<Integer> boxed = ints.boxed();
      assertSequential(boxed);
      assertThat(boxed.toList()).containsExactly(9);
      assertThat(peekedInts).containsExactly(5, 7, 9, 11).inOrder();
    }
    try (IntStream limitedInts = sequentialInts(10, 20).limit(1)) {
      assertSequential(limitedInts);
      assertThat(limitedInts.toArray()).asList().containsExactly(10);
    }

    try (IntStream flatInts = sequentialOf(1, 2).flatMapToInt(IntStream::of)) {
      assertSequential(flatInts);
      Stream<String> asObj = flatInts.mapToObj(i -> "i=" + i);
      assertSequential(asObj);
      assertThat(asObj.toList()).containsExactly("i=1", "i=2").inOrder();
    }

    try (IntStream multiInts = sequentialOf(3).mapMultiToInt((x, c) -> c.accept(x))) {
      LongStream asLong = multiInts.asLongStream();
      assertSequential(asLong);
      DoubleStream asDouble = asLong.asDoubleStream();
      assertSequential(asDouble);
      assertThat(asDouble.toArray()).usingExactEquality().containsExactly(3.0);
    }

    try (IntStream intToLongAndDouble = sequentialInts(4)) {
      LongStream mappedLong = intToLongAndDouble.mapToLong(x -> x * 10L);
      assertSequential(mappedLong);
      IntStream backToInt = mappedLong.mapToInt(x -> (int) x);
      assertSequential(backToInt);
      DoubleStream toDouble = backToInt.mapToDouble(x -> x + 0.5);
      assertSequential(toDouble);
      assertThat(toDouble.toArray()).usingExactEquality().containsExactly(40.5);
    }

    // LongStream intermediate pipeline + conversions
    List<Long> peekedLongs = new ArrayList<>();
    try (LongStream longs =
        sequentialLongs(-1L, 5L, 3L, 2L, 4L)
            .filter(x -> x > 0L)
            .map(x -> x * 2L)
            .flatMap(x -> LongStream.of(x, x))
            .mapMulti((x, c) -> c.accept(x + 1L))
            .distinct()
            .sorted()
            .peek(peekedLongs::add)
            .dropWhile(x -> x == 5L)
            .skip(1)
            .takeWhile(x -> x < 11L)
            .sequential()
            .unordered()
            .onClose(() -> {})) {
      assertSequential(longs);
      Stream<Long> boxed = longs.boxed();
      assertSequential(boxed);
      assertThat(boxed.toList()).containsExactly(9L);
      assertThat(peekedLongs).containsExactly(5L, 7L, 9L, 11L).inOrder();
    }
    try (LongStream limitedLongs = sequentialLongs(10L, 20L).limit(1)) {
      assertSequential(limitedLongs);
      assertThat(limitedLongs.toArray()).asList().containsExactly(10L);
    }

    try (LongStream flatLongs = sequentialOf(5L).flatMapToLong(LongStream::of)) {
      Stream<String> asObj = flatLongs.mapToObj(l -> "l=" + l);
      assertSequential(asObj);
      assertThat(asObj.toList()).containsExactly("l=5");
    }

    try (LongStream multiLongs =
        sequentialOf(6).mapMultiToLong((x, c) -> c.accept(x.longValue()))) {
      DoubleStream mappedDouble = multiLongs.mapToDouble(x -> x * 1.5);
      assertSequential(mappedDouble);
      assertThat(mappedDouble.toArray()).usingExactEquality().containsExactly(9.0);
    }

    // DoubleStream intermediate pipeline + conversions
    List<Double> peekedDoubles = new ArrayList<>();
    try (DoubleStream doubles =
        sequentialDoubles(-1.0, 5.0, 3.0, 2.0, 4.0)
            .filter(x -> x > 0.0)
            .map(x -> x * 2.0)
            .flatMap(x -> DoubleStream.of(x, x))
            .mapMulti((x, c) -> c.accept(x + 1.0))
            .distinct()
            .sorted()
            .peek(peekedDoubles::add)
            .dropWhile(x -> x == 5.0)
            .skip(1)
            .takeWhile(x -> x < 11.0)
            .sequential()
            .unordered()
            .onClose(() -> {})) {
      assertSequential(doubles);
      Stream<Double> boxed = doubles.boxed();
      assertSequential(boxed);
      assertThat(boxed.toList()).containsExactly(9.0);
      assertThat(peekedDoubles).containsExactly(5.0, 7.0, 9.0, 11.0).inOrder();
    }
    try (DoubleStream limitedDoubles = sequentialDoubles(10.0, 20.0).limit(1)) {
      assertSequential(limitedDoubles);
      assertThat(limitedDoubles.toArray()).usingExactEquality().containsExactly(10.0);
    }

    try (DoubleStream flatDoubles = sequentialOf(2.5).flatMapToDouble(DoubleStream::of)) {
      Stream<String> asObj = flatDoubles.mapToObj(d -> "d=" + d);
      assertSequential(asObj);
      assertThat(asObj.toList()).containsExactly("d=2.5");
    }

    try (DoubleStream multiDoubles = sequentialOf(7.0).mapMultiToDouble((x, c) -> c.accept(x))) {
      IntStream toInt = multiDoubles.mapToInt(d -> (int) d);
      assertSequential(toInt);
      DoubleStream toDouble = toInt.asDoubleStream();
      assertSequential(toDouble);
      LongStream toLong = toDouble.mapToLong(d -> (long) d);
      assertSequential(toLong);
      assertThat(toLong.toArray()).asList().containsExactly(7L);
    }
  }

  @Test
  public void primitiveStreams_propagateCloseHooksAndPreCloseRejection() {
    List<String> intEvents = new ArrayList<>();
    try (IntStream ints =
        streamWithCloseEvents(intEvents, 1)
            .mapToInt(Integer::intValue)
            .onClose(() -> intEvents.add("primitive"))) {
      assertThat(ints.sum()).isEqualTo(1);
    }
    assertThat(intEvents).containsExactly("pre", "initial", "primitive").inOrder();

    List<String> longEvents = new ArrayList<>();
    try (LongStream longs =
        streamWithCloseEvents(longEvents, 2L)
            .mapToLong(Long::longValue)
            .onClose(() -> longEvents.add("primitive"))) {
      assertThat(longs.sum()).isEqualTo(2L);
    }
    assertThat(longEvents).containsExactly("pre", "initial", "primitive").inOrder();

    List<String> doubleEvents = new ArrayList<>();
    try (DoubleStream doubles =
        streamWithCloseEvents(doubleEvents, 3.0)
            .mapToDouble(Double::doubleValue)
            .onClose(() -> doubleEvents.add("primitive"))) {
      assertThat(doubles.sum()).isEqualTo(3.0);
    }
    assertThat(doubleEvents).containsExactly("pre", "initial", "primitive").inOrder();

    // Multi-hop cross-conversions preserve shared CloseState across every wrapper type.
    List<String> roundTrip1 = new ArrayList<>();
    try (Stream<Double> s1 =
        streamWithCloseEvents(roundTrip1, 4)
            .mapToInt(Integer::intValue)
            .mapToLong(x -> x)
            .mapToInt(x -> (int) x)
            .mapToDouble(x -> x)
            .mapToInt(x -> (int) x)
            .asDoubleStream()
            .mapToLong(x -> (long) x)
            .asDoubleStream()
            .boxed()) {
      assertThat(s1.toList()).containsExactly(4.0);
    }
    assertThat(roundTrip1).containsExactly("pre", "initial").inOrder();

    List<String> roundTrip2 = new ArrayList<>();
    try (Stream<String> s2 =
        streamWithCloseEvents(roundTrip2, 5)
            .mapToInt(Integer::intValue)
            .asLongStream()
            .mapToObj(l -> "l=" + l)
            .mapToInt(String::length)
            .mapToObj(Integer::toString)
            .mapToDouble(String::length)
            .mapToObj(Double::toString)) {
      assertThat(s2.toList()).containsExactly("1.0");
    }
    assertThat(roundTrip2).containsExactly("pre", "initial").inOrder();

    // Pre-close rejection leaves primitive stream open & consumable; post-close preClose still
    // rejects across IntStream, LongStream, and DoubleStream.
    for (int kind = 0; kind < 3; kind++) {
      AtomicBoolean rejectClose = new AtomicBoolean(true);
      AtomicInteger initialCloses = new AtomicInteger();
      IllegalStateException preCloseError = new IllegalStateException("self-close-primitive");
      Stream<Integer> root =
          new SequentialOnlyStream<>(
              Arrays.spliterator(new Integer[] {1}),
              initialCloses::incrementAndGet,
              () -> {
                if (rejectClose.get()) {
                  throw preCloseError;
                }
              });
      BaseStream<?, ?> guarded =
          switch (kind) {
            case 0 -> root.mapToInt(Integer::intValue);
            case 1 -> root.mapToLong(Integer::longValue);
            default -> root.mapToDouble(Integer::doubleValue);
          };
      assertThat(assertThrows(IllegalStateException.class, guarded::close))
          .isSameInstanceAs(preCloseError);
      assertThat(initialCloses.get()).isEqualTo(0);
      AtomicBoolean addedAfterReject = new AtomicBoolean(false);
      var _ = guarded.onClose(() -> addedAfterReject.set(true));
      if (guarded instanceof IntStream is) {
        assertThat(is.sum()).isEqualTo(1);
      } else if (guarded instanceof LongStream ls) {
        assertThat(ls.sum()).isEqualTo(1L);
      } else if (guarded instanceof DoubleStream ds) {
        assertThat(ds.sum()).isEqualTo(1.0);
      }
      rejectClose.set(false);
      guarded.close();
      assertThat(initialCloses.get()).isEqualTo(1);
      assertThat(addedAfterReject.get()).isTrue();
      rejectClose.set(true);
      assertThat(assertThrows(IllegalStateException.class, guarded::close))
          .isSameInstanceAs(preCloseError);
      assertThat(initialCloses.get()).isEqualTo(1);
    }
  }

  @Test
  public void primitiveStreams_delegateTerminalOperationsCorrectlyAndMarkConsumed() {
    // IntStream terminals + conversions consume stage
    List<Integer> intsVisited = new ArrayList<>();
    IntStream iForEach = sequentialInts(1, 2);
    iForEach.forEach(intsVisited::add);
    assertConsumedPrimitive(iForEach);
    IntStream iForEachOrd = sequentialInts(3, 4);
    iForEachOrd.forEachOrdered(intsVisited::add);
    assertConsumedPrimitive(iForEachOrd);
    assertThat(intsVisited).containsExactly(1, 2, 3, 4).inOrder();

    IntStream iToArray = sequentialInts(1, 2);
    assertThat(iToArray.toArray()).asList().containsExactly(1, 2).inOrder();
    assertConsumedPrimitive(iToArray);
    IntStream iReduce2 = sequentialInts(1, 2, 3);
    assertThat(iReduce2.reduce(10, Integer::sum)).isEqualTo(16);
    assertConsumedPrimitive(iReduce2);
    IntStream iReduce1 = sequentialInts(1, 2, 3);
    assertThat(iReduce1.reduce(Integer::sum)).hasValue(6);
    assertConsumedPrimitive(iReduce1);
    IntStream iCollect = sequentialInts(1, 2);
    assertThat(
            iCollect
                .collect(StringBuilder::new, StringBuilder::append, StringBuilder::append)
                .toString())
        .isEqualTo("12");
    assertConsumedPrimitive(iCollect);
    IntStream iSum = sequentialInts(1, 3);
    assertThat(iSum.sum()).isEqualTo(4);
    assertConsumedPrimitive(iSum);
    IntStream iMin = sequentialInts(1, 3);
    assertThat(iMin.min()).hasValue(1);
    assertConsumedPrimitive(iMin);
    IntStream iMax = sequentialInts(1, 3);
    assertThat(iMax.max()).hasValue(3);
    assertConsumedPrimitive(iMax);
    IntStream iCount = sequentialInts(1, 3);
    assertThat(iCount.count()).isEqualTo(2L);
    assertConsumedPrimitive(iCount);
    IntStream iAvg = sequentialInts(1, 3);
    assertThat(iAvg.average().orElseThrow()).isEqualTo(2.0);
    assertConsumedPrimitive(iAvg);
    IntStream iStats = sequentialInts(1, 3);
    assertThat(iStats.summaryStatistics().getSum()).isEqualTo(4L);
    assertConsumedPrimitive(iStats);
    IntStream iAnyT = sequentialInts(1, 3);
    assertThat(iAnyT.anyMatch(x -> x == 3)).isTrue();
    assertConsumedPrimitive(iAnyT);
    assertThat(sequentialInts(1, 3).anyMatch(x -> x == 9)).isFalse();
    IntStream iAllT = sequentialInts(1, 3);
    assertThat(iAllT.allMatch(x -> x > 0)).isTrue();
    assertConsumedPrimitive(iAllT);
    assertThat(sequentialInts(1, 3).allMatch(x -> x > 2)).isFalse();
    IntStream iNoneT = sequentialInts(1, 3);
    assertThat(iNoneT.noneMatch(x -> x < 0)).isTrue();
    assertConsumedPrimitive(iNoneT);
    assertThat(sequentialInts(1, 3).noneMatch(x -> x == 3)).isFalse();
    IntStream iFirst = sequentialInts(4, 5);
    assertThat(iFirst.findFirst()).hasValue(4);
    assertConsumedPrimitive(iFirst);
    IntStream iAny = sequentialInts(4);
    assertThat(iAny.findAny()).hasValue(4);
    assertConsumedPrimitive(iAny);
    IntStream iIter = sequentialInts(7);
    assertThat(iIter.iterator().nextInt()).isEqualTo(7);
    assertConsumedPrimitive(iIter);
    IntStream iSplit = sequentialInts(8);
    List<Integer> intSpliter = new ArrayList<>();
    iSplit.spliterator().forEachRemaining((int x) -> intSpliter.add(x));
    assertThat(intSpliter).containsExactly(8);
    assertConsumedPrimitive(iSplit);
    IntStream iAsLong = sequentialInts(1);
    var _ = iAsLong.asLongStream();
    assertConsumedPrimitive(iAsLong);
    IntStream iAsDouble = sequentialInts(1);
    var _ = iAsDouble.asDoubleStream();
    assertConsumedPrimitive(iAsDouble);
    IntStream iBoxed = sequentialInts(1);
    var _ = iBoxed.boxed();
    assertConsumedPrimitive(iBoxed);

    // LongStream terminals + conversions consume stage
    List<Long> longsVisited = new ArrayList<>();
    LongStream lForEach = sequentialLongs(1L, 2L);
    lForEach.forEach(longsVisited::add);
    assertConsumedPrimitive(lForEach);
    LongStream lForEachOrd = sequentialLongs(3L, 4L);
    lForEachOrd.forEachOrdered(longsVisited::add);
    assertConsumedPrimitive(lForEachOrd);
    assertThat(longsVisited).containsExactly(1L, 2L, 3L, 4L).inOrder();

    LongStream lToArray = sequentialLongs(1L, 2L);
    assertThat(lToArray.toArray()).asList().containsExactly(1L, 2L).inOrder();
    assertConsumedPrimitive(lToArray);
    LongStream lReduce2 = sequentialLongs(1L, 2L);
    assertThat(lReduce2.reduce(10L, Long::sum)).isEqualTo(13L);
    assertConsumedPrimitive(lReduce2);
    LongStream lReduce1 = sequentialLongs(1L, 2L);
    assertThat(lReduce1.reduce(Long::sum)).hasValue(3L);
    assertConsumedPrimitive(lReduce1);
    LongStream lCollect = sequentialLongs(1L, 2L);
    assertThat(
            lCollect
                .collect(StringBuilder::new, StringBuilder::append, StringBuilder::append)
                .toString())
        .isEqualTo("12");
    assertConsumedPrimitive(lCollect);
    LongStream lSum = sequentialLongs(1L, 3L);
    assertThat(lSum.sum()).isEqualTo(4L);
    assertConsumedPrimitive(lSum);
    LongStream lMin = sequentialLongs(1L, 3L);
    assertThat(lMin.min()).hasValue(1L);
    assertConsumedPrimitive(lMin);
    LongStream lMax = sequentialLongs(1L, 3L);
    assertThat(lMax.max()).hasValue(3L);
    assertConsumedPrimitive(lMax);
    LongStream lCount = sequentialLongs(1L, 3L);
    assertThat(lCount.count()).isEqualTo(2L);
    assertConsumedPrimitive(lCount);
    LongStream lAvg = sequentialLongs(1L, 3L);
    assertThat(lAvg.average().orElseThrow()).isEqualTo(2.0);
    assertConsumedPrimitive(lAvg);
    LongStream lStats = sequentialLongs(1L, 3L);
    assertThat(lStats.summaryStatistics().getSum()).isEqualTo(4L);
    assertConsumedPrimitive(lStats);
    LongStream lAnyT = sequentialLongs(1L, 3L);
    assertThat(lAnyT.anyMatch(x -> x == 3L)).isTrue();
    assertConsumedPrimitive(lAnyT);
    assertThat(sequentialLongs(1L, 3L).anyMatch(x -> x == 9L)).isFalse();
    LongStream lAllT = sequentialLongs(1L, 3L);
    assertThat(lAllT.allMatch(x -> x > 0L)).isTrue();
    assertConsumedPrimitive(lAllT);
    assertThat(sequentialLongs(1L, 3L).allMatch(x -> x > 2L)).isFalse();
    LongStream lNoneT = sequentialLongs(1L, 3L);
    assertThat(lNoneT.noneMatch(x -> x < 0L)).isTrue();
    assertConsumedPrimitive(lNoneT);
    assertThat(sequentialLongs(1L, 3L).noneMatch(x -> x == 3L)).isFalse();
    LongStream lFirst = sequentialLongs(4L, 5L);
    assertThat(lFirst.findFirst()).hasValue(4L);
    assertConsumedPrimitive(lFirst);
    LongStream lAny = sequentialLongs(4L);
    assertThat(lAny.findAny()).hasValue(4L);
    assertConsumedPrimitive(lAny);
    LongStream lIter = sequentialLongs(7L);
    assertThat(lIter.iterator().nextLong()).isEqualTo(7L);
    assertConsumedPrimitive(lIter);
    LongStream lSplit = sequentialLongs(8L);
    List<Long> longSpliter = new ArrayList<>();
    lSplit.spliterator().forEachRemaining((long x) -> longSpliter.add(x));
    assertThat(longSpliter).containsExactly(8L);
    assertConsumedPrimitive(lSplit);
    LongStream lAsDouble = sequentialLongs(1L);
    var _ = lAsDouble.asDoubleStream();
    assertConsumedPrimitive(lAsDouble);
    LongStream lBoxed = sequentialLongs(1L);
    var _ = lBoxed.boxed();
    assertConsumedPrimitive(lBoxed);

    // DoubleStream terminals + conversions consume stage
    List<Double> doublesVisited = new ArrayList<>();
    DoubleStream dForEach = sequentialDoubles(1.0, 2.0);
    dForEach.forEach(doublesVisited::add);
    assertConsumedPrimitive(dForEach);
    DoubleStream dForEachOrd = sequentialDoubles(3.0, 4.0);
    dForEachOrd.forEachOrdered(doublesVisited::add);
    assertConsumedPrimitive(dForEachOrd);
    assertThat(doublesVisited).containsExactly(1.0, 2.0, 3.0, 4.0).inOrder();

    DoubleStream dToArray = sequentialDoubles(1.0, 2.0);
    assertThat(dToArray.toArray()).usingExactEquality().containsExactly(1.0, 2.0).inOrder();
    assertConsumedPrimitive(dToArray);
    DoubleStream dReduce2 = sequentialDoubles(1.0, 2.0);
    assertThat(dReduce2.reduce(10.0, Double::sum)).isEqualTo(13.0);
    assertConsumedPrimitive(dReduce2);
    DoubleStream dReduce1 = sequentialDoubles(1.0, 2.0);
    assertThat(dReduce1.reduce(Double::sum).orElseThrow()).isEqualTo(3.0);
    assertConsumedPrimitive(dReduce1);
    DoubleStream dCollect = sequentialDoubles(1.5, 2.5);
    assertThat(
            dCollect
                .collect(StringBuilder::new, StringBuilder::append, StringBuilder::append)
                .toString())
        .isEqualTo("1.52.5");
    assertConsumedPrimitive(dCollect);
    DoubleStream dSum = sequentialDoubles(1.0, 3.0);
    assertThat(dSum.sum()).isEqualTo(4.0);
    assertConsumedPrimitive(dSum);
    DoubleStream dMin = sequentialDoubles(1.0, 3.0);
    assertThat(dMin.min().orElseThrow()).isEqualTo(1.0);
    assertConsumedPrimitive(dMin);
    DoubleStream dMax = sequentialDoubles(1.0, 3.0);
    assertThat(dMax.max().orElseThrow()).isEqualTo(3.0);
    assertConsumedPrimitive(dMax);
    DoubleStream dCount = sequentialDoubles(1.0, 3.0);
    assertThat(dCount.count()).isEqualTo(2L);
    assertConsumedPrimitive(dCount);
    DoubleStream dAvg = sequentialDoubles(1.0, 3.0);
    assertThat(dAvg.average().orElseThrow()).isEqualTo(2.0);
    assertConsumedPrimitive(dAvg);
    DoubleStream dStats = sequentialDoubles(1.0, 3.0);
    assertThat(dStats.summaryStatistics().getSum()).isEqualTo(4.0);
    assertConsumedPrimitive(dStats);
    DoubleStream dAnyT = sequentialDoubles(1.0, 3.0);
    assertThat(dAnyT.anyMatch(x -> x == 3.0)).isTrue();
    assertConsumedPrimitive(dAnyT);
    assertThat(sequentialDoubles(1.0, 3.0).anyMatch(x -> x == 9.0)).isFalse();
    DoubleStream dAllT = sequentialDoubles(1.0, 3.0);
    assertThat(dAllT.allMatch(x -> x > 0.0)).isTrue();
    assertConsumedPrimitive(dAllT);
    assertThat(sequentialDoubles(1.0, 3.0).allMatch(x -> x > 2.0)).isFalse();
    DoubleStream dNoneT = sequentialDoubles(1.0, 3.0);
    assertThat(dNoneT.noneMatch(x -> x < 0.0)).isTrue();
    assertConsumedPrimitive(dNoneT);
    assertThat(sequentialDoubles(1.0, 3.0).noneMatch(x -> x == 3.0)).isFalse();
    DoubleStream dFirst = sequentialDoubles(4.0, 5.0);
    assertThat(dFirst.findFirst().orElseThrow()).isEqualTo(4.0);
    assertConsumedPrimitive(dFirst);
    DoubleStream dAny = sequentialDoubles(4.0);
    assertThat(dAny.findAny().orElseThrow()).isEqualTo(4.0);
    assertConsumedPrimitive(dAny);
    DoubleStream dIter = sequentialDoubles(7.0);
    assertThat(dIter.iterator().nextDouble()).isEqualTo(7.0);
    assertConsumedPrimitive(dIter);
    DoubleStream dSplit = sequentialDoubles(8.0);
    List<Double> doubleSpliter = new ArrayList<>();
    dSplit.spliterator().forEachRemaining((double x) -> doubleSpliter.add(x));
    assertThat(doubleSpliter).containsExactly(8.0);
    assertConsumedPrimitive(dSplit);
    DoubleStream dBoxed = sequentialDoubles(1.0);
    var _ = dBoxed.boxed();
    assertConsumedPrimitive(dBoxed);
  }
}
