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

import static com.google.common.truth.Truth.assertThat;
import static java.util.Comparator.naturalOrder;
import static java.util.Comparator.reverseOrder;
import static java.util.stream.Collectors.joining;
import static org.junit.Assert.assertThrows;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.DoubleStream;
import java.util.stream.Gatherers;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class SequentialOnlyStreamUnitTest {

  @Test
  public void constructor_rejectsNullDelegateAndNormalizesParallelDelegate() {
    assertThrows(NullPointerException.class, () -> new SequentialOnlyStream<>(null, null, null));

    Stream<Integer> rawParallel = Stream.of(1, 2, 3).parallel();
    assertThat(rawParallel.isParallel()).isTrue();
    try (Stream<Integer> stream = new SequentialOnlyStream<>(rawParallel, null, null)) {
      assertThat(rawParallel.isParallel()).isFalse();
      assertThat(stream.isParallel()).isFalse();
      assertThrows(UnsupportedOperationException.class, stream::parallel);
      assertThat(stream.toList()).containsExactly(1, 2, 3).inOrder();
    }
  }

  @Test
  public void objectIntermediateOps_preserveSequentialEnforcementAndNullElements() {
    try (Stream<Integer> base = new SequentialOnlyStream<>(Stream.of(3, 1, 2, 1), null, null)) {
      assertThat(base.isParallel()).isFalse();
      assertThrows(UnsupportedOperationException.class, base::parallel);

      Stream<Integer> derived =
          base.filter(x -> x > 0)
              .map(x -> x * 2)
              .flatMap(Stream::of)
              .<Integer>mapMulti((x, consumer) -> consumer.accept(x))
              .sorted()
              .distinct()
              .sorted(reverseOrder())
              .peek(_ -> {})
              .skip(0)
              .limit(10)
              .takeWhile(x -> x < 100)
              .dropWhile(x -> x < 0)
              .gather(Gatherers.windowFixed(1))
              .map(List::getFirst)
              .sequential()
              .unordered()
              .onClose(() -> {});

      assertThat(derived.isParallel()).isFalse();
      assertThrows(UnsupportedOperationException.class, derived::parallel);
      assertThat(derived.toList()).containsExactly(6, 4, 2).inOrder();
    }

    try (Stream<String> withNulls =
        new SequentialOnlyStream<>(Stream.of("a", null, "b"), null, null)) {
      assertThat(withNulls.map(s -> s == null ? "<null>" : s).toList())
          .containsExactly("a", "<null>", "b")
          .inOrder();
    }
  }

  @Test
  public void wrapSelf_reusesWrapperWhenDelegateReturnsSelfAndRewrapsDistinctStage() {
    try (Stream<Integer> stream = new SequentialOnlyStream<>(Stream.of(1), null, null)) {
      assertThat(stream.sequential()).isSameInstanceAs(stream);
      assertThat(stream.onClose(() -> {})).isSameInstanceAs(stream);
      Stream<Integer> unordered = stream.unordered();
      assertThat(unordered).isNotSameInstanceAs(stream);
      assertThrows(UnsupportedOperationException.class, unordered::parallel);
    }

    try (Stream<Integer> alreadyUnordered =
        new SequentialOnlyStream<>(Stream.of(1).unordered(), null, null)) {
      assertThat(alreadyUnordered.unordered()).isSameInstanceAs(alreadyUnordered);
    }
  }

  @Test
  public void closeHooks_invokeOrderPreCloseRejectionAndExceptionHandling() {
    List<String> events = new ArrayList<>();
    try (Stream<Integer> derived =
        new SequentialOnlyStream<>(
                Stream.of(1).onClose(() -> events.add("delegate")),
                () -> events.add("preClose"),
                () -> events.add("ensureClosed"))
            .map(x -> x + 1)) {
      assertThat(derived.toList()).containsExactly(2);
    }
    assertThat(events).containsExactly("preClose", "delegate", "ensureClosed").inOrder();

    // Pre-close failure must abort before delegate.close() or ensureClosed runs.
    AtomicBoolean delegateClosed = new AtomicBoolean(false);
    AtomicBoolean ensureClosedRan = new AtomicBoolean(false);
    IllegalStateException preCloseError = new IllegalStateException("self-close");
    Stream<Integer> preCloseStream =
        new SequentialOnlyStream<>(
            Stream.of(1).onClose(() -> delegateClosed.set(true)),
            () -> {
              throw preCloseError;
            },
            () -> ensureClosedRan.set(true));
    Stream<Integer> derived = preCloseStream.map(x -> x);
    IllegalStateException thrownPre = assertThrows(IllegalStateException.class, derived::close);
    assertThat(thrownPre).isSameInstanceAs(preCloseError);
    assertThat(delegateClosed.get()).isFalse();
    assertThat(ensureClosedRan.get()).isFalse();

    // Delegate close succeeds and ensureClosed throws: ensureClosed failure propagates directly.
    IllegalArgumentException ensureOnlyError = new IllegalArgumentException("ensure-only");
    Stream<Integer> ensureOnlyFailing =
        new SequentialOnlyStream<>(
            Stream.of(1),
            null,
            () -> {
              throw ensureOnlyError;
            });
    IllegalArgumentException thrownEnsureOnly =
        assertThrows(IllegalArgumentException.class, ensureOnlyFailing::close);
    assertThat(thrownEnsureOnly).isSameInstanceAs(ensureOnlyError);

    // Delegate close throws and ensureClosed succeeds: ensureClosed still runs cleanly.
    AtomicBoolean ensureRanOnDelegateError = new AtomicBoolean(false);
    IllegalStateException delegateOnlyError = new IllegalStateException("delegate-only");
    Stream<Integer> delegateOnlyFailing =
        new SequentialOnlyStream<>(
            Stream.of(1)
                .onClose(
                    () -> {
                      throw delegateOnlyError;
                    }),
            null,
            () -> ensureRanOnDelegateError.set(true));
    IllegalStateException thrownDelegateOnly =
        assertThrows(IllegalStateException.class, delegateOnlyFailing::close);
    assertThat(thrownDelegateOnly).isSameInstanceAs(delegateOnlyError);
    assertThat(thrownDelegateOnly.getSuppressed()).isEmpty();
    assertThat(ensureRanOnDelegateError.get()).isTrue();

    // Delegate close failure must still invoke ensureClosed and preserve primary exception.
    IllegalStateException delegateError = new IllegalStateException("delegate-close");
    IllegalArgumentException ensureError = new IllegalArgumentException("ensure-close");
    Stream<Integer> failingClose =
        new SequentialOnlyStream<>(
            Stream.of(1)
                .onClose(
                    () -> {
                      throw delegateError;
                    }),
            null,
            () -> {
              throw ensureError;
            });
    IllegalStateException thrownPrimary =
        assertThrows(IllegalStateException.class, failingClose::close);
    assertThat(thrownPrimary).isSameInstanceAs(delegateError);
    assertThat(thrownPrimary.getSuppressed()).asList().containsExactly(ensureError);

    // Same exception instance thrown by delegate and ensureClosed must not self-suppress.
    IllegalStateException sharedError = new IllegalStateException("shared");
    Stream<Integer> sameErrorClose =
        new SequentialOnlyStream<>(
            Stream.of(1)
                .onClose(
                    () -> {
                      throw sharedError;
                    }),
            null,
            () -> {
              throw sharedError;
            });
    IllegalStateException thrownShared =
        assertThrows(IllegalStateException.class, sameErrorClose::close);
    assertThat(thrownShared).isSameInstanceAs(sharedError);
    assertThat(thrownShared.getSuppressed()).isEmpty();
  }

  @Test
  public void objectTerminalOperations_delegateCorrectly() {
    StringBuilder visited = new StringBuilder();
    new SequentialOnlyStream<>(Stream.of(1, 2, 3), null, null).forEach(visited::append);
    assertThat(visited.toString()).isEqualTo("123");

    StringBuilder orderedVisited = new StringBuilder();
    new SequentialOnlyStream<>(Stream.of(1, 2, 3), null, null)
        .forEachOrdered(orderedVisited::append);
    assertThat(orderedVisited.toString()).isEqualTo("123");

    assertThat(new SequentialOnlyStream<>(Stream.of("a", "b"), null, null).toArray())
        .asList()
        .containsExactly("a", "b")
        .inOrder();
    assertThat(new SequentialOnlyStream<>(Stream.of("a", "b"), null, null).toArray(String[]::new))
        .asList()
        .containsExactly("a", "b")
        .inOrder();

    assertThat(
            new SequentialOnlyStream<>(Stream.of(2, 3, 4), null, null).reduce(1, (a, b) -> a * b))
        .isEqualTo(24);
    assertThat(new SequentialOnlyStream<>(Stream.of(1, 2, 3), null, null).reduce(Integer::sum))
        .hasValue(6);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1, 2, 3), null, null)
                .reduce(0, Integer::sum, Integer::sum))
        .isEqualTo(6);
    assertThat(
            new SequentialOnlyStream<>(Stream.of("a", "b"), null, null)
                .collect(StringBuilder::new, StringBuilder::append, StringBuilder::append)
                .toString())
        .isEqualTo("ab");
    assertThat(new SequentialOnlyStream<>(Stream.of("a", "b"), null, null).collect(joining(",")))
        .isEqualTo("a,b");

    assertThat(new SequentialOnlyStream<>(Stream.of(3, 1, 2), null, null).min(naturalOrder()))
        .hasValue(1);
    assertThat(new SequentialOnlyStream<>(Stream.of(3, 1, 2), null, null).max(naturalOrder()))
        .hasValue(3);
    assertThat(new SequentialOnlyStream<>(Stream.of(1, 2, 3), null, null).count()).isEqualTo(3L);
    assertThat(new SequentialOnlyStream<>(Stream.of(1, 2, 3), null, null).anyMatch(x -> x == 2))
        .isTrue();
    assertThat(new SequentialOnlyStream<>(Stream.of(1, 2, 3), null, null).allMatch(x -> x > 0))
        .isTrue();
    assertThat(new SequentialOnlyStream<>(Stream.of(1, 2, 3), null, null).noneMatch(x -> x < 0))
        .isTrue();
    assertThat(new SequentialOnlyStream<>(Stream.of(4, 5), null, null).findFirst()).hasValue(4);
    assertThat(new SequentialOnlyStream<>(Stream.of(4), null, null).findAny()).hasValue(4);

    List<Integer> fromIter = new ArrayList<>();
    new SequentialOnlyStream<>(Stream.of(7, 8), null, null)
        .iterator()
        .forEachRemaining(fromIter::add);
    assertThat(fromIter).containsExactly(7, 8).inOrder();

    List<Integer> fromSpliter = new ArrayList<>();
    new SequentialOnlyStream<>(Stream.of(9, 10), null, null)
        .spliterator()
        .forEachRemaining(fromSpliter::add);
    assertThat(fromSpliter).containsExactly(9, 10).inOrder();
  }

  @Test
  public void primitiveStreams_rejectParallelAcrossIntermediateOpsAndConversions() {
    // IntStream intermediate pipeline + boxed/mapToObj/asLongStream/asDoubleStream
    try (IntStream ints =
        new SequentialOnlyStream<>(Stream.of(3, 1, 2, 1), null, null)
            .mapToInt(Integer::intValue)
            .filter(x -> x > 0)
            .map(x -> x * 2)
            .flatMap(IntStream::of)
            .mapMulti((x, c) -> c.accept(x))
            .distinct()
            .sorted()
            .peek(_ -> {})
            .skip(0)
            .limit(10)
            .takeWhile(x -> x < 100)
            .dropWhile(x -> x < 0)
            .sequential()
            .unordered()
            .onClose(() -> {})) {
      assertThat(ints.isParallel()).isFalse();
      assertThrows(UnsupportedOperationException.class, ints::parallel);
      assertThat(ints.sequential()).isSameInstanceAs(ints);
      Stream<Integer> boxed = ints.boxed();
      assertThrows(UnsupportedOperationException.class, boxed::parallel);
      assertThat(boxed.toList()).containsExactly(2, 4, 6).inOrder();
    }

    try (IntStream flatInts =
        new SequentialOnlyStream<>(Stream.of(1, 2), null, null).flatMapToInt(IntStream::of)) {
      assertThrows(UnsupportedOperationException.class, flatInts::parallel);
      Stream<String> asObj = flatInts.mapToObj(i -> "i=" + i);
      assertThrows(UnsupportedOperationException.class, asObj::parallel);
      assertThat(asObj.toList()).containsExactly("i=1", "i=2").inOrder();
    }

    try (IntStream multiInts =
        new SequentialOnlyStream<>(Stream.of(3), null, null).mapMultiToInt((x, c) -> c.accept(x))) {
      LongStream asLong = multiInts.asLongStream();
      assertThrows(UnsupportedOperationException.class, asLong::parallel);
      DoubleStream asDouble = asLong.asDoubleStream();
      assertThrows(UnsupportedOperationException.class, asDouble::parallel);
      assertThat(asDouble.toArray()).usingExactEquality().containsExactly(3.0);
    }

    try (IntStream intToLongAndDouble =
        new SequentialOnlyStream<>(Stream.of(4), null, null).mapToInt(Integer::intValue)) {
      LongStream mappedLong = intToLongAndDouble.mapToLong(x -> x * 10L);
      assertThrows(UnsupportedOperationException.class, mappedLong::parallel);
      IntStream backToInt = mappedLong.mapToInt(x -> (int) x);
      assertThrows(UnsupportedOperationException.class, backToInt::parallel);
      DoubleStream toDouble = backToInt.mapToDouble(x -> x + 0.5);
      assertThrows(UnsupportedOperationException.class, toDouble::parallel);
      assertThat(toDouble.toArray()).usingExactEquality().containsExactly(40.5);
    }

    // LongStream intermediate pipeline + conversions
    try (LongStream longs =
        new SequentialOnlyStream<>(Stream.of(3L, 1L, 2L, 1L), null, null)
            .mapToLong(Long::longValue)
            .filter(x -> x > 0)
            .map(x -> x * 2)
            .flatMap(LongStream::of)
            .mapMulti((x, c) -> c.accept(x))
            .distinct()
            .sorted()
            .peek(_ -> {})
            .skip(0)
            .limit(10)
            .takeWhile(x -> x < 100)
            .dropWhile(x -> x < 0)
            .sequential()
            .unordered()
            .onClose(() -> {})) {
      assertThat(longs.isParallel()).isFalse();
      assertThrows(UnsupportedOperationException.class, longs::parallel);
      assertThat(longs.sequential()).isSameInstanceAs(longs);
      Stream<Long> boxed = longs.boxed();
      assertThrows(UnsupportedOperationException.class, boxed::parallel);
      assertThat(boxed.toList()).containsExactly(2L, 4L, 6L).inOrder();
    }

    try (LongStream flatLongs =
        new SequentialOnlyStream<>(Stream.of(5L), null, null).flatMapToLong(LongStream::of)) {
      Stream<String> asObj = flatLongs.mapToObj(l -> "l=" + l);
      assertThrows(UnsupportedOperationException.class, asObj::parallel);
      assertThat(asObj.toList()).containsExactly("l=5");
    }

    try (LongStream multiLongs =
        new SequentialOnlyStream<>(Stream.of(6), null, null)
            .mapMultiToLong((x, c) -> c.accept(x.longValue()))) {
      DoubleStream mappedDouble = multiLongs.mapToDouble(x -> x * 1.5);
      assertThrows(UnsupportedOperationException.class, mappedDouble::parallel);
      assertThat(mappedDouble.toArray()).usingExactEquality().containsExactly(9.0);
    }

    // DoubleStream intermediate pipeline + conversions
    try (DoubleStream doubles =
        new SequentialOnlyStream<>(Stream.of(3.0, 1.0, 2.0, 1.0), null, null)
            .mapToDouble(Double::doubleValue)
            .filter(x -> x > 0.0)
            .map(x -> x * 2.0)
            .flatMap(DoubleStream::of)
            .mapMulti((x, c) -> c.accept(x))
            .distinct()
            .sorted()
            .peek(_ -> {})
            .skip(0)
            .limit(10)
            .takeWhile(x -> x < 100.0)
            .dropWhile(x -> x < 0.0)
            .sequential()
            .unordered()
            .onClose(() -> {})) {
      assertThat(doubles.isParallel()).isFalse();
      assertThrows(UnsupportedOperationException.class, doubles::parallel);
      assertThat(doubles.sequential()).isSameInstanceAs(doubles);
      Stream<Double> boxed = doubles.boxed();
      assertThrows(UnsupportedOperationException.class, boxed::parallel);
      assertThat(boxed.toList()).containsExactly(2.0, 4.0, 6.0).inOrder();
    }

    try (DoubleStream flatDoubles =
        new SequentialOnlyStream<>(Stream.of(2.5), null, null).flatMapToDouble(DoubleStream::of)) {
      Stream<String> asObj = flatDoubles.mapToObj(d -> "d=" + d);
      assertThrows(UnsupportedOperationException.class, asObj::parallel);
      assertThat(asObj.toList()).containsExactly("d=2.5");
    }

    try (DoubleStream multiDoubles =
        new SequentialOnlyStream<>(Stream.of(7.0), null, null)
            .mapMultiToDouble((x, c) -> c.accept(x))) {
      IntStream toInt = multiDoubles.mapToInt(d -> (int) d);
      assertThrows(UnsupportedOperationException.class, toInt::parallel);
      DoubleStream toDouble = toInt.asDoubleStream();
      assertThrows(UnsupportedOperationException.class, toDouble::parallel);
      LongStream toLong = toDouble.mapToLong(d -> (long) d);
      assertThrows(UnsupportedOperationException.class, toLong::parallel);
      assertThat(toLong.toArray()).asList().containsExactly(7L);
    }
  }

  @Test
  public void primitiveStreams_propagateCloseHooksAndPreCloseRejection() {
    List<String> intEvents = new ArrayList<>();
    try (IntStream ints =
        new SequentialOnlyStream<>(
                Stream.of(1).onClose(() -> intEvents.add("delegate")),
                () -> intEvents.add("pre"),
                () -> intEvents.add("ensure"))
            .mapToInt(Integer::intValue)) {
      assertThat(ints.sum()).isEqualTo(1);
    }
    assertThat(intEvents).containsExactly("pre", "delegate", "ensure").inOrder();

    List<String> longEvents = new ArrayList<>();
    try (LongStream longs =
        new SequentialOnlyStream<>(
                Stream.of(2L).onClose(() -> longEvents.add("delegate")),
                () -> longEvents.add("pre"),
                () -> longEvents.add("ensure"))
            .mapToLong(Long::longValue)) {
      assertThat(longs.sum()).isEqualTo(2L);
    }
    assertThat(longEvents).containsExactly("pre", "delegate", "ensure").inOrder();

    List<String> doubleEvents = new ArrayList<>();
    try (DoubleStream doubles =
        new SequentialOnlyStream<>(
                Stream.of(3.0).onClose(() -> doubleEvents.add("delegate")),
                () -> doubleEvents.add("pre"),
                () -> doubleEvents.add("ensure"))
            .mapToDouble(Double::doubleValue)) {
      assertThat(doubles.sum()).isEqualTo(3.0);
    }
    assertThat(doubleEvents).containsExactly("pre", "delegate", "ensure").inOrder();

    // Multi-hop primitive round-trip preserves close hooks across all wrapper transitions.
    List<String> multiHopEvents = new ArrayList<>();
    try (Stream<Double> roundTrip =
        new SequentialOnlyStream<>(
                Stream.of(4).onClose(() -> multiHopEvents.add("delegate")),
                () -> multiHopEvents.add("pre"),
                () -> multiHopEvents.add("ensure"))
            .mapToInt(Integer::intValue)
            .filter(x -> x > 0)
            .asLongStream()
            .asDoubleStream()
            .boxed()) {
      assertThat(roundTrip.toList()).containsExactly(4.0);
    }
    assertThat(multiHopEvents).containsExactly("pre", "delegate", "ensure").inOrder();

    // Pre-close rejection on primitive stream aborts before delegate.close() or ensureClosed runs.
    AtomicBoolean delegateClosed = new AtomicBoolean(false);
    AtomicBoolean ensureClosedRan = new AtomicBoolean(false);
    IllegalStateException preCloseError = new IllegalStateException("self-close-primitive");
    IntStream guarded =
        new SequentialOnlyStream<>(
                Stream.of(1).onClose(() -> delegateClosed.set(true)),
                () -> {
                  throw preCloseError;
                },
                () -> ensureClosedRan.set(true))
            .mapToInt(Integer::intValue);
    IllegalStateException thrown = assertThrows(IllegalStateException.class, guarded::close);
    assertThat(thrown).isSameInstanceAs(preCloseError);
    assertThat(delegateClosed.get()).isFalse();
    assertThat(ensureClosedRan.get()).isFalse();
  }

  @Test
  public void primitiveStreams_delegateTerminalOperationsCorrectly() {
    // IntStream terminals
    List<Integer> intsVisited = new ArrayList<>();
    new SequentialOnlyStream<>(Stream.of(1, 2), null, null)
        .mapToInt(Integer::intValue)
        .forEach(intsVisited::add);
    new SequentialOnlyStream<>(Stream.of(3), null, null)
        .mapToInt(Integer::intValue)
        .forEachOrdered(intsVisited::add);
    assertThat(intsVisited).containsExactly(1, 2, 3).inOrder();
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1, 2), null, null)
                .mapToInt(Integer::intValue)
                .toArray())
        .asList()
        .containsExactly(1, 2)
        .inOrder();
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1, 2, 3), null, null)
                .mapToInt(Integer::intValue)
                .reduce(10, Integer::sum))
        .isEqualTo(16);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1, 2, 3), null, null)
                .mapToInt(Integer::intValue)
                .reduce(Integer::sum))
        .hasValue(6);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1, 2), null, null)
                .mapToInt(Integer::intValue)
                .collect(StringBuilder::new, StringBuilder::append, StringBuilder::append)
                .toString())
        .isEqualTo("12");
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1, 3), null, null)
                .mapToInt(Integer::intValue)
                .min())
        .hasValue(1);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1, 3), null, null)
                .mapToInt(Integer::intValue)
                .max())
        .hasValue(3);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1, 3), null, null)
                .mapToInt(Integer::intValue)
                .count())
        .isEqualTo(2L);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1, 3), null, null)
                .mapToInt(Integer::intValue)
                .average()
                .orElseThrow())
        .isEqualTo(2.0);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1, 3), null, null)
                .mapToInt(Integer::intValue)
                .summaryStatistics()
                .getSum())
        .isEqualTo(4L);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1, 3), null, null)
                .mapToInt(Integer::intValue)
                .anyMatch(x -> x == 3))
        .isTrue();
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1, 3), null, null)
                .mapToInt(Integer::intValue)
                .allMatch(x -> x > 0))
        .isTrue();
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1, 3), null, null)
                .mapToInt(Integer::intValue)
                .noneMatch(x -> x < 0))
        .isTrue();
    assertThat(
            new SequentialOnlyStream<>(Stream.of(4, 5), null, null)
                .mapToInt(Integer::intValue)
                .findFirst())
        .hasValue(4);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(4), null, null)
                .mapToInt(Integer::intValue)
                .findAny())
        .hasValue(4);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(7), null, null)
                .mapToInt(Integer::intValue)
                .iterator()
                .nextInt())
        .isEqualTo(7);
    List<Integer> intSpliter = new ArrayList<>();
    new SequentialOnlyStream<>(Stream.of(8), null, null)
        .mapToInt(Integer::intValue)
        .spliterator()
        .forEachRemaining((int x) -> intSpliter.add(x));
    assertThat(intSpliter).containsExactly(8);

    // LongStream terminals
    List<Long> longsVisited = new ArrayList<>();
    new SequentialOnlyStream<>(Stream.of(1L, 2L), null, null)
        .mapToLong(Long::longValue)
        .forEach(longsVisited::add);
    new SequentialOnlyStream<>(Stream.of(3L), null, null)
        .mapToLong(Long::longValue)
        .forEachOrdered(longsVisited::add);
    assertThat(longsVisited).containsExactly(1L, 2L, 3L).inOrder();
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1L, 2L), null, null)
                .mapToLong(Long::longValue)
                .toArray())
        .asList()
        .containsExactly(1L, 2L)
        .inOrder();
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1L, 2L), null, null)
                .mapToLong(Long::longValue)
                .reduce(10L, Long::sum))
        .isEqualTo(13L);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1L, 2L), null, null)
                .mapToLong(Long::longValue)
                .reduce(Long::sum))
        .hasValue(3L);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1L, 2L), null, null)
                .mapToLong(Long::longValue)
                .collect(StringBuilder::new, StringBuilder::append, StringBuilder::append)
                .toString())
        .isEqualTo("12");
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1L, 3L), null, null)
                .mapToLong(Long::longValue)
                .min())
        .hasValue(1L);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1L, 3L), null, null)
                .mapToLong(Long::longValue)
                .max())
        .hasValue(3L);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1L, 3L), null, null)
                .mapToLong(Long::longValue)
                .count())
        .isEqualTo(2L);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1L, 3L), null, null)
                .mapToLong(Long::longValue)
                .average()
                .orElseThrow())
        .isEqualTo(2.0);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1L, 3L), null, null)
                .mapToLong(Long::longValue)
                .summaryStatistics()
                .getSum())
        .isEqualTo(4L);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1L, 3L), null, null)
                .mapToLong(Long::longValue)
                .anyMatch(x -> x == 3L))
        .isTrue();
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1L, 3L), null, null)
                .mapToLong(Long::longValue)
                .allMatch(x -> x > 0L))
        .isTrue();
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1L, 3L), null, null)
                .mapToLong(Long::longValue)
                .noneMatch(x -> x < 0L))
        .isTrue();
    assertThat(
            new SequentialOnlyStream<>(Stream.of(4L, 5L), null, null)
                .mapToLong(Long::longValue)
                .findFirst())
        .hasValue(4L);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(4L), null, null)
                .mapToLong(Long::longValue)
                .findAny())
        .hasValue(4L);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(7L), null, null)
                .mapToLong(Long::longValue)
                .iterator()
                .nextLong())
        .isEqualTo(7L);
    List<Long> longSpliter = new ArrayList<>();
    new SequentialOnlyStream<>(Stream.of(8L), null, null)
        .mapToLong(Long::longValue)
        .spliterator()
        .forEachRemaining((long x) -> longSpliter.add(x));
    assertThat(longSpliter).containsExactly(8L);

    // DoubleStream terminals
    List<Double> doublesVisited = new ArrayList<>();
    new SequentialOnlyStream<>(Stream.of(1.0, 2.0), null, null)
        .mapToDouble(Double::doubleValue)
        .forEach(doublesVisited::add);
    new SequentialOnlyStream<>(Stream.of(3.0), null, null)
        .mapToDouble(Double::doubleValue)
        .forEachOrdered(doublesVisited::add);
    assertThat(doublesVisited).containsExactly(1.0, 2.0, 3.0).inOrder();
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1.0, 2.0), null, null)
                .mapToDouble(Double::doubleValue)
                .toArray())
        .usingExactEquality()
        .containsExactly(1.0, 2.0)
        .inOrder();
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1.0, 2.0), null, null)
                .mapToDouble(Double::doubleValue)
                .reduce(10.0, Double::sum))
        .isEqualTo(13.0);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1.0, 2.0), null, null)
                .mapToDouble(Double::doubleValue)
                .reduce(Double::sum)
                .orElseThrow())
        .isEqualTo(3.0);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1.5, 2.5), null, null)
                .mapToDouble(Double::doubleValue)
                .collect(StringBuilder::new, StringBuilder::append, StringBuilder::append)
                .toString())
        .isEqualTo("1.52.5");
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1.0, 3.0), null, null)
                .mapToDouble(Double::doubleValue)
                .min()
                .orElseThrow())
        .isEqualTo(1.0);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1.0, 3.0), null, null)
                .mapToDouble(Double::doubleValue)
                .max()
                .orElseThrow())
        .isEqualTo(3.0);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1.0, 3.0), null, null)
                .mapToDouble(Double::doubleValue)
                .count())
        .isEqualTo(2L);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1.0, 3.0), null, null)
                .mapToDouble(Double::doubleValue)
                .average()
                .orElseThrow())
        .isEqualTo(2.0);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1.0, 3.0), null, null)
                .mapToDouble(Double::doubleValue)
                .summaryStatistics()
                .getSum())
        .isEqualTo(4.0);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1.0, 3.0), null, null)
                .mapToDouble(Double::doubleValue)
                .anyMatch(x -> x == 3.0))
        .isTrue();
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1.0, 3.0), null, null)
                .mapToDouble(Double::doubleValue)
                .allMatch(x -> x > 0.0))
        .isTrue();
    assertThat(
            new SequentialOnlyStream<>(Stream.of(1.0, 3.0), null, null)
                .mapToDouble(Double::doubleValue)
                .noneMatch(x -> x < 0.0))
        .isTrue();
    assertThat(
            new SequentialOnlyStream<>(Stream.of(4.0, 5.0), null, null)
                .mapToDouble(Double::doubleValue)
                .findFirst()
                .orElseThrow())
        .isEqualTo(4.0);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(4.0), null, null)
                .mapToDouble(Double::doubleValue)
                .findAny()
                .orElseThrow())
        .isEqualTo(4.0);
    assertThat(
            new SequentialOnlyStream<>(Stream.of(7.0), null, null)
                .mapToDouble(Double::doubleValue)
                .iterator()
                .nextDouble())
        .isEqualTo(7.0);
    List<Double> doubleSpliter = new ArrayList<>();
    new SequentialOnlyStream<>(Stream.of(8.0), null, null)
        .mapToDouble(Double::doubleValue)
        .spliterator()
        .forEachRemaining((double x) -> doubleSpliter.add(x));
    assertThat(doubleSpliter).containsExactly(8.0);
  }
}
