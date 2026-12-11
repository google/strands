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
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import com.google.async.strands.Environment.UnhandledSource;
import com.google.async.strands.testing.StrandsRule;
import com.google.async.strands.testing.StrandsRule.InStrand;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@InStrand
@RunWith(JUnit4.class)
public final class BoundedComposerTest {

  @Rule public final StrandsRule strands = StrandsRule.create();

  @Test
  public void compose_noCandidates_throws() {
    assertThrows(IllegalArgumentException.class, () -> Strands.compose());
  }

  @Test
  public void firstSuccessful_returnsFirstCompleted() throws Exception {
    CountDownLatch latch = new CountDownLatch(1);
    Strand<Integer> s1 =
        Strands.async(() -> {
          latch.await();
          return 1;
        });
    Strand<Integer> s2 =
        Strands.async(() -> {
          latch.countDown();
          return 2;
        });

    Integer result = Strands.compose(s1, s2).firstSuccessful().await();

    assertThat(result).isEqualTo(2);
  }

  @Test
  public void allSuccessful_returnsAllInOrder() throws Exception {
    CountDownLatch latch = new CountDownLatch(1);
    Strand<Integer> s1 =
        Strands.async(() -> {
          latch.await();
          return 1;
        });
    Strand<Integer> s2 =
        Strands.async(() -> {
          latch.countDown();
          return 2;
        });

    Stream<Integer> result = Strands.compose(s1, s2).allSuccessful().await();

    assertThat(result).containsExactly(1, 2).inOrder();
  }

  @Test
  public void allCompleted_success() throws Exception {
    Strand<Integer> s1 = Strands.async(() -> 1);
    Strand<Integer> s2 = Strands.async(() -> 2);
    Strand<Integer> s3 = Strands.async(() -> 3);
    BoundedComposer<Integer> composer = Strands.compose(s1, s2, s3);

    Stream<Result<Integer>> results = composer.allCompleted().await();

    assertThat(results)
        .containsExactly(Result.ofValue(1), Result.ofValue(2), Result.ofValue(3))
        .inOrder();
  }

  @Test
  public void allCompleted_mixed() throws Exception {
    Exception exception = new Exception("e1");
    Strand<Integer> s1 = Strands.async(() -> 1);
    Strand<Integer> s2 =
        Strands.async(() -> {
          throw exception;
        });
    Strand<Integer> s3 = Strands.async(() -> 3);
    BoundedComposer<Integer> composer = Strands.compose(s1, s2, s3);

    Stream<Result<Integer>> results = composer.allCompleted().await();

    assertThat(results)
        .containsExactly(Result.ofValue(1), Result.ofFailure(exception), Result.ofValue(3))
        .inOrder();
  }

  @Test
  public void allCompleted_async() throws Exception {
    RuntimeException exception = new RuntimeException("e2");
    CountDownLatch latch = new CountDownLatch(1);
    Strand<Integer> s1 =
        Strands.async(() -> {
          latch.await();
          return 1;
        });
    Strand<Integer> s2 =
        Strands.async(() -> {
          latch.countDown();
          throw exception;
        });
    BoundedComposer<Integer> composer = Strands.compose(s1, s2);

    Stream<Result<Integer>> results = composer.allCompleted().await();

    assertThat(results).containsExactly(Result.ofValue(1), Result.ofFailure(exception)).inOrder();
  }

  @Test
  public void allCompleted_alreadyCompletedCandidates() throws Exception {
    Strand<Integer> s1 = Strands.async(() -> 1);
    Strand<Integer> s2 = Strands.async(() -> 2);
    var _ = s1.await();
    var _ = s2.await();

    Stream<Result<Integer>> results = Strands.compose(s1, s2).allCompleted().await();

    assertThat(results).containsExactly(Result.ofValue(1), Result.ofValue(2)).inOrder();
  }

  @Test
  public void terminalMethods_throwIfConsumed_firstSuccessful() {
    assertThrowsIfConsumed(BoundedComposer::firstSuccessful);
  }

  @Test
  public void terminalMethods_throwIfConsumed_allSuccessful() {
    assertThrowsIfConsumed(BoundedComposer::allSuccessful);
  }

  @Test
  public void terminalMethods_throwIfConsumed_allCompleted() {
    assertThrowsIfConsumed(BoundedComposer::allCompleted);
  }

  @Test
  public void scopeCheck_firstSuccessful() {
    assertThrowsOutsideScope(BoundedComposer::firstSuccessful);
  }

  @Test
  public void scopeCheck_allSuccessful() {
    assertThrowsOutsideScope(BoundedComposer::allSuccessful);
  }

  @Test
  public void scopeCheck_allCompleted() {
    assertThrowsOutsideScope(BoundedComposer::allCompleted);
  }

  @Test
  public void allSuccessful_candidateThrowsInterruptedException_shortCircuitsToFailed()
      throws Exception {
    CountDownLatch s1Done = new CountDownLatch(1);
    CountDownLatch s2Started = new CountDownLatch(1);
    Strand<Integer> s1 =
        Strands.async(() -> {
          try {
            assertThat(s2Started.await(5, SECONDS)).isTrue();
            throw new InterruptedException("interrupted candidate");
          } finally {
            s1Done.countDown();
          }
        });
    Strand<Integer> s2 =
        Strands.async(() -> {
          s2Started.countDown();
          new CountDownLatch(1).await();
          return 2;
        });

    Strand<Stream<Integer>> composed = Strands.compose(s1, s2).allSuccessful();
    assertThat(s1Done.await(5, SECONDS)).isTrue();

    Result<Stream<Integer>> result = composed.awaitResult();
    assertThat(result.isFailed()).isTrue();
    assertThat(result.failure()).isInstanceOf(InterruptedException.class);
    assertThat(composed.state()).isEqualTo(Strand.State.FAILED);
    assertThat(s2.awaitResult().isFailed()).isTrue();
    assertThat(s2.state()).isEqualTo(Strand.State.CANCELLED);
  }

  @Test
  @SuppressWarnings("Finally") // Intentionally throws from finally to test cleanup escalation.
  public void asyncComposers_deliverConsumedCandidatesAndSurfaceCancelledCleanupFailures()
      throws Exception {
    record Escalation(UnhandledSource source, Throwable cause) {}
    List<Escalation> escalations = new CopyOnWriteArrayList<>();
    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler(
                (source, cause) -> escalations.add(new Escalation(source, cause)))
            .overlay(Environment.defaultEnvironment());

    // Happy async paths mark consumed candidates delivered so normal Scope exit escalates nothing.
    Strands.concurrent(
            env,
            () -> {
              CountDownLatch gate1 = new CountDownLatch(1);
              Strand<Integer> a1 =
                  Strands.async(() -> {
                    assertThat(gate1.await(5, SECONDS)).isTrue();
                    return 1;
                  });
              Strand<Integer> a2 =
                  Strands.async(() -> {
                    gate1.countDown();
                    return 2;
                  });
              assertThat(Strands.compose(a1, a2).allSuccessful().await())
                  .containsExactly(1, 2)
                  .inOrder();

              CountDownLatch gate2 = new CountDownLatch(1);
              Strand<Integer> b1 =
                  Strands.async(() -> {
                    assertThat(gate2.await(5, SECONDS)).isTrue();
                    return 10;
                  });
              Strand<Integer> b2 =
                  Strands.async(() -> {
                    gate2.countDown();
                    return 20;
                  });
              assertThat(Strands.compose(b1, b2).allCompleted().await())
                  .containsExactly(Result.ofValue(10), Result.ofValue(20))
                  .inOrder();

              CountDownLatch loserStarted = new CountDownLatch(1);
              Strand<Integer> loser =
                  Strands.async(() -> {
                    loserStarted.countDown();
                    new CountDownLatch(1).await();
                    return 99;
                  });
              Strand<Integer> winner =
                  Strands.async(() -> {
                    assertThat(loserStarted.await(5, SECONDS)).isTrue();
                    return 42;
                  });
              assertThat(Strands.compose(loser, winner).firstSuccessful().await()).isEqualTo(42);
              return null;
            })
        .get(5, SECONDS);
    assertThat(escalations).isEmpty();

    // Early-exit listener detachment: a cancelled loser with an unwinding cleanup failure must
    // remain undelivered so Scope exit escalates UNDELIVERED_CANCELLATION_CLEANUP_FAILURE.
    IllegalStateException cleanupBoom = new IllegalStateException("loser cleanup boom");
    Strands.concurrent(
            env,
            () -> {
              CountDownLatch loserStarted = new CountDownLatch(1);
              Strand<Integer> loser =
                  Strands.async(() -> {
                    loserStarted.countDown();
                    try {
                      new CountDownLatch(1).await();
                      return 99;
                    } finally {
                      throw cleanupBoom;
                    }
                  });
              Strand<Integer> winner =
                  Strands.async(() -> {
                    assertThat(loserStarted.await(5, SECONDS)).isTrue();
                    return 7;
                  });
              assertThat(Strands.compose(loser, winner).firstSuccessful().await()).isEqualTo(7);
              return null;
            })
        .get(5, SECONDS);
    assertThat(escalations).hasSize(1);
    assertThat(escalations.get(0).source())
        .isEqualTo(UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE);
    assertThat(escalations.get(0).cause()).isSameInstanceAs(cleanupBoom);

    // Direct cancel() on composed strand cancels already-terminal candidates too (no undelivered
    // outcome escalation on normal Scope exit), while Scope Shutdown preserves same-Scope running
    // candidates as SCOPE_SHUTDOWN (not CANCELLED) and keeps pre-shutdown FAILED outcomes intact.
    escalations.clear();
    Strands.concurrent(
            env,
            () -> {
              Strand<Integer> alreadyDone = Strands.async(() -> 1);
              ((AbstractStrand<Integer>) alreadyDone).awaitTerminalUninterruptibly();
              CountDownLatch slowStarted = new CountDownLatch(1);
              Strand<Integer> slow =
                  Strands.async(() -> {
                    slowStarted.countDown();
                    new CountDownLatch(1).await();
                    return 2;
                  });
              Strand<?> composed = Strands.compose(alreadyDone, slow).allCompleted();
              assertThat(slowStarted.await(5, SECONDS)).isTrue();
              composed.cancel();
              assertThat(composed.awaitResult().isFailed()).isTrue();
              return null;
            })
        .get(5, SECONDS);
    assertThat(escalations).isEmpty();

    // Exceptional Scope Shutdown must NOT flip same-Scope candidates to
    // CANCELLED/CANCEL_AND_DISCARD:
    // running candidates enter SCOPE_SHUTDOWN, and pre-shutdown FAILED candidates attach to the
    // exiting Scope failure intact ([COMP-RULES-1.2]).
    IllegalStateException bodyBoom = new IllegalStateException("body-shutdown-boom");
    IllegalStateException failedCandBoom = new IllegalStateException("pre-shutdown-cand-boom");
    AtomicReference<@Nullable Strand<Integer>> runningCandRef = new AtomicReference<>();
    ExecutionException shutdownEx =
        assertThrows(
            ExecutionException.class,
            () ->
                Strands.concurrent(
                        env,
                        () -> {
                          Strand<Integer> failedCand =
                              Strands.<Integer>async(() -> {
                                throw failedCandBoom;
                              });
                          ((AbstractStrand<Integer>) failedCand).awaitTerminalUninterruptibly();
                          CountDownLatch runningStarted = new CountDownLatch(1);
                          Strand<Integer> runningCand =
                              Strands.async(() -> {
                                runningStarted.countDown();
                                new CountDownLatch(1).await();
                                return 99;
                              });
                          runningCandRef.set(runningCand);
                          var _ = Strands.compose(failedCand, runningCand).firstSuccessful();
                          assertThat(runningStarted.await(5, SECONDS)).isTrue();
                          throw bodyBoom;
                        })
                    .get(5, SECONDS));
    assertThat(shutdownEx).hasCauseThat().isSameInstanceAs(bodyBoom);
    assertThat(bodyBoom.getSuppressed()).asList().containsExactly(failedCandBoom);
    assertThat(runningCandRef.get().state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
    assertThat(escalations).isEmpty();
  }

  private static void assertThrowsIfConsumed(
      Function<BoundedComposer<Integer>, Strand<?>> terminalCall) {
    Strand<Integer> s1 = Strands.async(() -> 1).onScopeExitCancelAndDiscard();
    BoundedComposer<Integer> composer = Strands.compose(s1);
    Strand<?> composed = terminalCall.apply(composer).onScopeExitCancelAndDiscard();

    IllegalStateException expected =
        assertThrows(IllegalStateException.class, () -> terminalCall.apply(composer));

    assertThat(expected).hasMessageThat().contains("has already been consumed");
    assertThat(composed).isNotNull();
  }

  private void assertThrowsOutsideScope(
      Function<BoundedComposer<Integer>, Strand<?>> terminalCall) {
    BoundedComposer<Integer> composer =
        strands.run(() -> Strands.compose(Strands.async(() -> 1).onScopeExitCancelAndDiscard()));

    IllegalStateException expected =
        assertThrows(IllegalStateException.class, () -> terminalCall.apply(composer));

    assertThat(expected).hasMessageThat().contains("called from outside the scope");
  }
}
