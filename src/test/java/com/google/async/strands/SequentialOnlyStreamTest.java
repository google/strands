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
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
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
      Thread.yield();
    }
    assertThat(thread.getState()).isEqualTo(Thread.State.WAITING);
  }

  private static void assertClosedRejected(ThrowingRunnable op) {
    IllegalStateException ex = assertThrows(IllegalStateException.class, op);
    assertThat(ex).hasMessageThat().contains("already been closed");
  }

  private static void cleanupThread(@Nullable Thread thread) throws InterruptedException {
    if (thread != null && thread.isAlive()) {
      thread.interrupt();
      var _ = thread.join(Duration.ofSeconds(1));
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
          public Throwable getCause() {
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
      assertThrows(NullPointerException.class, () -> open.flatMap(null));
      assertThrows(NullPointerException.class, () -> open.mapMulti(null));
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
    assertThrows(NullPointerException.class, () -> closed.flatMap(null));
    assertThrows(NullPointerException.class, () -> closed.mapMulti(null));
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
    for (int i = 0; i < threads; i++) {
      Stream<Integer> target = (i % 2 == 0) ? base : derived;
      closers[i] = startAtBarrier(barrier, failure, target::close);
    }
    try {
      for (Thread closer : closers) {
        assertThat(closer.join(Duration.ofSeconds(5))).isTrue();
      }
    } finally {
      for (Thread closer : closers) {
        closer.interrupt();
        var _ = closer.join(Duration.ofSeconds(1));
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
              .daemon(true)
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
              .daemon(true)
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
    assertClosedRejected(() -> derived.flatMap(Stream::of));
    assertClosedRejected(() -> derived.mapMulti((x, c) -> c.accept(x)));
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
              assertThat(visited).isAnyOf(List.of(), List.of(43));
            }
            case 1 -> assertThat(derived.toList()).isAnyOf(List.of(), List.of(43));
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

  @Test
  public void primitiveConversions_failClosedUntilPrimitiveWrappersLand() {
    Stream<Integer> stream = sequentialOf(1, 2);
    assertThrows(UnsupportedOperationException.class, () -> stream.mapToInt(x -> x));
    assertThrows(UnsupportedOperationException.class, () -> stream.mapToLong(x -> x));
    assertThrows(UnsupportedOperationException.class, () -> stream.mapToDouble(x -> x));
    assertThrows(UnsupportedOperationException.class, () -> stream.flatMapToInt(IntStream::of));
    assertThrows(UnsupportedOperationException.class, () -> stream.flatMapToLong(LongStream::of));
    assertThrows(
        UnsupportedOperationException.class, () -> stream.flatMapToDouble(DoubleStream::of));
    assertThrows(
        UnsupportedOperationException.class, () -> stream.mapMultiToInt((x, c) -> c.accept(x)));
    assertThrows(
        UnsupportedOperationException.class, () -> stream.mapMultiToLong((x, c) -> c.accept(x)));
    assertThrows(
        UnsupportedOperationException.class, () -> stream.mapMultiToDouble((x, c) -> c.accept(x)));
  }
}
