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
import java.util.stream.Gatherers;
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
}
