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
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import com.google.async.strands.Environment.UnhandledSource;
import com.google.async.strands.testing.StrandsRule;
import com.google.async.strands.testing.StrandsRule.InStrand;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.SettableFuture;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import org.jspecify.annotations.Nullable;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class ShieldStrandTest {

  @Rule public final StrandsRule strands = StrandsRule.create();

  // Conformance: [CORE-STRAND-5] [CORE-STRAND-1]
  @Test
  @InStrand
  public void shield_cancellingShieldLeavesRunningTargetUntouched() throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch gate = new CountDownLatch(1);
    try {
      Strand<Integer> target =
          Strands.async(() -> {
            started.countDown();
            assertThat(gate.await(5, SECONDS)).isTrue();
            return 123;
          });
      assertThat(started.await(5, SECONDS)).isTrue();
      assertThat(target.state()).isEqualTo(Strand.State.RUNNING);

      Strand<Integer> shielded = Strands.shield(target);
      shielded.cancel();
      FailedTaskException ex = assertThrows(FailedTaskException.class, shielded::await);
      assertThat(ex).hasCauseThat().isInstanceOf(CancellationException.class);
      assertThat(shielded.state()).isEqualTo(Strand.State.CANCELLED);

      // Target must still be RUNNING and undamaged!
      assertThat(target.state()).isEqualTo(Strand.State.RUNNING);
      gate.countDown();
      assertThat(target.await()).isEqualTo(123);
    } finally {
      gate.countDown();
    }
  }

  // Conformance: [CORE-STRAND-5] [CORE-SCOPE-4]
  @Test
  public void shield_fastFailingTargetDiscardedInChildScope_stillSurfacesInOuterScope()
      throws Exception {
    IOException boom = new IOException("shared-fast-fail");

    IOException outerFailure =
        assertThrows(
            IOException.class,
            () ->
                strands.run(() -> {
                  Strand<String> shared =
                      Strands.<String>async(() -> {
                            throw boom;
                          })
                          .onScopeExitAwaitAndReport();
                  ((AbstractStrand<String>) shared).awaitTerminalUninterruptibly();
                  assertThat(shared.state()).isEqualTo(Strand.State.FAILED);

                  String winner =
                      Strands.scope(() -> {
                        Strand<String> shielded =
                            Strands.shield(shared).onScopeExitCancelAndDiscard();
                        shielded.cancel();
                        Strand<String> fallback = Strands.async(() -> "fallback");
                        return fallback.await();
                      });
                  assertThat(winner).isEqualTo("fallback");
                  return winner;
                }));
    assertThat(outerFailure).isSameInstanceAs(boom);
  }

  // Conformance: [CORE-SCOPE-1] [CORE-STRAND-5]
  @Test
  @InStrand
  public void shield_foreignClosedSiblingAndCrossTreeTargets_throwIllegalArgumentException()
      throws Exception {
    // 1. Target from a closed child scope is outside downward visibility.
    AtomicReference<Strand<String>> closedChildRef = new AtomicReference<>();
    var _ =
        Strands.scope(() -> {
          Strand<String> inner = Strands.async(() -> "inner");
          closedChildRef.set(inner);
          assertThat(inner.await()).isEqualTo("inner");
          return null;
        });
    Strand<String> closedChild = closedChildRef.get();
    assertThrows(IllegalArgumentException.class, () -> Strands.shield(closedChild));

    // 2. Target from a live concurrent sibling implicit Child Scope is outside downward visibility.
    CountDownLatch siblingCreated = new CountDownLatch(1);
    CountDownLatch releaseSibling = new CountDownLatch(1);
    AtomicReference<Strand<String>> siblingTargetRef = new AtomicReference<>();
    try {
      Strand<@Nullable Void> sibling =
          Strands.async(() -> {
            Strand<String> s = Strands.toStrand(Futures.immediateFuture("sibling"));
            siblingTargetRef.set(s);
            siblingCreated.countDown();
            assertThat(releaseSibling.await(5, SECONDS)).isTrue();
            assertThat(s.await()).isEqualTo("sibling");
            return null;
          });
      assertThat(siblingCreated.await(5, SECONDS)).isTrue();
      Strand<String> siblingTarget = siblingTargetRef.get();
      assertThrows(IllegalArgumentException.class, () -> Strands.shield(siblingTarget));
      releaseSibling.countDown();
      var _ = sibling.await();
    } finally {
      releaseSibling.countDown();
    }

    // 3. Target from a distinct Execution Tree is outside downward visibility.
    AtomicReference<Strand<String>> foreignTreeTargetRef = new AtomicReference<>();
    Strands.concurrent(() -> {
          Strand<String> other = Strands.toStrand(Futures.immediateFuture("other-tree"));
          foreignTreeTargetRef.set(other);
          assertThat(other.await()).isEqualTo("other-tree");
          return null;
        })
        .get(5, SECONDS);
    Strand<String> foreignTreeTarget = foreignTreeTargetRef.get();
    assertThrows(IllegalArgumentException.class, () -> Strands.shield(foreignTreeTarget));
  }

  // Conformance: [CORE-STRAND-5]
  @Test
  @InStrand
  public void shield_acceptsCovariantSubtypesAndPreservesMultiCallerReferenceIdentity()
      throws Exception {
    StringBuilder payload = new StringBuilder("shielded");
    Strand<StringBuilder> subStrand = Strands.async(() -> payload);
    Strand<CharSequence> shielded = Strands.shield(subStrand);
    assertThat(shielded.await()).isSameInstanceAs(payload);
    assertThat(shielded.awaitResult().value()).isSameInstanceAs(payload);
    assertThat(shielded.observeResultNow().orElseThrow().value()).isSameInstanceAs(payload);
  }

  // Conformance: [CORE-SCOPE-1] [CORE-STRAND-5]
  @Test
  public void shield_nullAndOutOfScope_validateEagerly() {
    // Out-of-scope null still throws NullPointerException eagerly before Scope check.
    assertThrows(NullPointerException.class, () -> Strands.shield(null));

    AtomicReference<Strand<String>> completedRef = new AtomicReference<>();
    var _ =
        strands.run(() -> {
          assertThrows(NullPointerException.class, () -> Strands.shield(null));
          Strand<String> s = Strands.async(() -> "ok");
          assertThat(s.await()).isEqualTo("ok");
          completedRef.set(s);
          return null;
        });

    Strand<String> completed = completedRef.get();
    assertThrows(IllegalStateException.class, () -> Strands.shield(completed));
  }

  // Conformance: [CORE-STRAND-5]
  @Test
  @InStrand
  public void shield_lazyDeliveryAndNullValue_forwardsDeliveryOnlyWhenShieldDelivered()
      throws Exception {
    SettableFuture<@Nullable String> future = SettableFuture.create();
    AbstractStrand<@Nullable String> target =
        (AbstractStrand<@Nullable String>) Strands.toStrand(future);
    Strand<@Nullable String> shield = Strands.shield(target);

    // Pure-coordination shield enters RUNNING immediately on a non-terminal target.
    assertThat(shield.state()).isEqualTo(Strand.State.RUNNING);
    assertThat(shield.observeResultNow()).isEmpty();
    assertThat(target.isOutcomeDelivered()).isFalse();

    // Completing target with null transitions shield to SUCCEEDED without eagerly delivering
    // target.
    future.set(null);
    assertThat(shield.state()).isEqualTo(Strand.State.SUCCEEDED);
    assertThat(target.isOutcomeDelivered()).isFalse();

    // Delivering the shield marks target Delivered and preserves null.
    assertThat(shield.await()).isNull();
    assertThat(target.isOutcomeDelivered()).isTrue();
  }

  // Conformance: [CORE-STRAND-5] [CORE-FAIL-4]
  @Test
  public void shield_undeliveredCancelledShieldOverTerminalUnassignedTarget_doesNotDeliverTarget()
      throws Exception {
    List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
    List<Throwable> causes = Collections.synchronizedList(new ArrayList<>());
    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler((source, cause) -> {
              sources.add(source);
              causes.add(cause);
            })
            .overlay(Environment.defaultEnvironment());

    var _ =
        Strands.concurrent(
                env,
                () -> {
                  SettableFuture<String> done = SettableFuture.create();
                  done.set("finished");
                  AbstractStrand<String> target = (AbstractStrand<String>) Strands.toStrand(done);
                  assertThat(target.state()).isEqualTo(Strand.State.SUCCEEDED);

                  Strand<String> shield = Strands.shield(target);
                  assertThat(target.isOutcomeDelivered()).isFalse();

                  // Cancelling an already-terminal shield moves its policy to Cancel and Discard;
                  // target must remain undelivered so its Owning Scope escalates
                  // UNDELIVERED_STRAND_OUTCOME for 1 strand.
                  shield.cancel();
                  assertThat(target.isOutcomeDelivered()).isFalse();
                  return null;
                })
            .get(5, SECONDS);

    assertThat(sources).containsExactly(UnhandledSource.UNDELIVERED_STRAND_OUTCOME);
    assertThat(causes).hasSize(1);
    assertThat(causes.get(0)).isInstanceOf(UndeliveredStrandOutcomeException.class);
    assertThat(causes.get(0)).hasMessageThat().contains("1 strand(s)");
  }

  // Conformance: [CORE-STRAND-5]
  @Test
  @InStrand
  public void shield_awaitingCancelledShieldAndMultiShieldIndependence_leaveTargetUntouched()
      throws Exception {
    SettableFuture<String> future = SettableFuture.create();
    AbstractStrand<String> target = (AbstractStrand<String>) Strands.toStrand(future);
    Strand<String> shield1 = Strands.shield(target);
    Strand<String> shield2 = Strands.shield(target);

    shield1.cancel();
    Result<String> shield1Result = shield1.awaitResult();
    assertThat(shield1.state()).isEqualTo(Strand.State.CANCELLED);
    assertThat(shield1Result.failure()).isInstanceOf(CancellationException.class);
    assertThat(shield2.state()).isEqualTo(Strand.State.RUNNING);
    assertThat(target.isOutcomeDelivered()).isFalse();

    future.set("still-mine");
    assertThat(shield2.state()).isEqualTo(Strand.State.SUCCEEDED);
    assertThat(target.isOutcomeDelivered()).isFalse();
    assertThat(shield2.await()).isEqualTo("still-mine");
    assertThat(target.isOutcomeDelivered()).isTrue();
  }

  // Conformance: [CORE-STRAND-5] [CORE-FAIL-1]
  @Test
  @InStrand
  public void shield_mirrorsRunningAndImmediateFailedAndStoppedTargetsAsGeneralFailed()
      throws Exception {
    // 1. Running FAILED target -> shield is general State.FAILED with exact unwrapped cause.
    IOException runningBoom = new IOException("running-boom");
    SettableFuture<String> fFail = SettableFuture.create();
    Strand<String> failingTarget = Strands.toStrand(fFail);
    Strand<String> failShield = Strands.shield(failingTarget);
    fFail.setException(runningBoom);
    assertThat(failShield.state()).isEqualTo(Strand.State.FAILED);
    assertThat(failShield.awaitResult().failure()).isSameInstanceAs(runningBoom);

    // 2. Running CANCELLED target -> shield is general State.FAILED(exact CancellationException).
    SettableFuture<String> f1 = SettableFuture.create();
    AbstractStrand<String> cancelledTarget = (AbstractStrand<String>) Strands.toStrand(f1);
    Strand<String> shield1 = Strands.shield(cancelledTarget);
    cancelledTarget.cancel();
    Result<String> r1 = shield1.awaitResult();
    assertThat(shield1.state()).isEqualTo(Strand.State.FAILED);
    assertThat(r1.failure()).isSameInstanceAs(cancelledTarget.terminalResult().failure());

    // 3. Running TIMED_OUT target -> shield is general State.FAILED(exact TimeoutException).
    SettableFuture<String> f2 = SettableFuture.create();
    AbstractStrand<String> timedOutTarget = (AbstractStrand<String>) Strands.toStrand(f2);
    Strand<String> shield2 = Strands.shield(timedOutTarget);
    assertThat(timedOutTarget.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
    Result<String> r2 = shield2.awaitResult();
    assertThat(shield2.state()).isEqualTo(Strand.State.FAILED);
    assertThat(r2.failure()).isSameInstanceAs(timedOutTarget.terminalResult().failure());

    // 4. Already-terminal FAILED, CANCELLED, and TIMED_OUT targets -> Immediate-Terminal shields
    // enter general State.FAILED (never SUCCEEDED, never CANCELLED/TIMED_OUT) with exact causes!
    IOException immediateBoom = new IOException("immediate-boom");
    Strand<String> alreadyFailed = Strands.toStrand(Futures.immediateFailedFuture(immediateBoom));
    Strand<String> immFailShield = Strands.shield(alreadyFailed);
    assertThat(immFailShield.state()).isEqualTo(Strand.State.FAILED);
    assertThat(immFailShield.awaitResult().failure()).isSameInstanceAs(immediateBoom);

    Strand<String> immCancelledShield = Strands.shield(cancelledTarget);
    assertThat(immCancelledShield.state()).isEqualTo(Strand.State.FAILED);
    assertThat(immCancelledShield.awaitResult().failure())
        .isSameInstanceAs(cancelledTarget.terminalResult().failure());

    Strand<String> immTimedOutShield = Strands.shield(timedOutTarget);
    assertThat(immTimedOutShield.state()).isEqualTo(Strand.State.FAILED);
    assertThat(immTimedOutShield.awaitResult().failure())
        .isSameInstanceAs(timedOutTarget.terminalResult().failure());

    // 5. SCOPE_SHUTDOWN target mirrored by a shield inside a descendant Strand's still-Open
    // implicit Child Scope while the parent Scope shuts down ->
    // State.FAILED(ScopeShutdownException).
    AtomicReference<Strand.State> mirroredShutdownState = new AtomicReference<>();
    AtomicReference<Throwable> mirroredShutdownCause = new AtomicReference<>();
    CountDownLatch childReady = new CountDownLatch(1);
    IllegalStateException triggerBoom = new IllegalStateException("trigger-shutdown");
    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class,
            () ->
                Strands.scope(() -> {
                  Strand<String> parentTarget = Strands.toStrand(SettableFuture.create());
                  Strand<@Nullable Void> child =
                      Strands.async(() -> {
                        Strand<String> shield3 = Strands.shield(parentTarget);
                        childReady.countDown();
                        try {
                          var _ = new CountDownLatch(1).await(5, SECONDS);
                        } finally {
                          // Clear cancellation interrupt so awaitResult() can observe shield3.
                          var _ = Thread.interrupted();
                          Result<String> r3 = shield3.awaitResult();
                          mirroredShutdownState.set(shield3.state());
                          mirroredShutdownCause.set(r3.failure());
                        }
                        return null;
                      });
                  child.onScopeExitCancelAndDiscard();
                  assertThat(childReady.await(5, SECONDS)).isTrue();
                  throw triggerBoom;
                }));
    assertThat(thrown).isSameInstanceAs(triggerBoom);
    assertThat(mirroredShutdownState.get()).isEqualTo(Strand.State.FAILED);
    assertThat(mirroredShutdownCause.get()).isInstanceOf(ScopeShutdownException.class);
  }

  // Conformance: [CORE-STRAND-5] [CORE-STRAND-6] [CORE-SCOPE-3]
  @Test
  public void shield_timeoutOptOutOffTimerThreadAndChildScopeShutdown_leaveTargetUntouched()
      throws Exception {
    List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
    List<String> timeoutCompleteThreads = Collections.synchronizedList(new ArrayList<>());
    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler((s, c) -> sources.add(s))
            .eventListener(
                new EventListener() {
                  @Override
                  public void strandComplete(long runtimeNanos, Strand.State state) {
                    if (state == Strand.State.TIMED_OUT) {
                      timeoutCompleteThreads.add(Thread.currentThread().getName());
                    }
                  }
                })
            .overlay(Environment.defaultEnvironment());

    Strands.concurrent(
            env,
            () -> {
              SettableFuture<String> future = SettableFuture.create();
              AbstractStrand<String> target = (AbstractStrand<String>) Strands.toStrand(future);

              // 1. Zero-duration timeout applies implicit Cancel and Discard (unawaited shield
              // produces 0 UndeliveredStrandOutcomeException and rejects Await and Report!), and
              // awaiting a timed-out shield leaves target undelivered!
              AbstractStrand<String> timedOutZero = (AbstractStrand<String>) Strands.shield(target);
              assertThat(timedOutZero.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
              assertThat(timedOutZero.state()).isEqualTo(Strand.State.TIMED_OUT);
              assertThat(timedOutZero.scopeExitPolicy())
                  .isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
              IllegalStateException ise =
                  assertThrows(
                      IllegalStateException.class, timedOutZero::onScopeExitAwaitAndReport);
              assertThat(ise).hasMessageThat().contains("Cancel and Discard");
              assertThat(target.state()).isEqualTo(Strand.State.RUNNING);
              assertThat(target.isOutcomeDelivered()).isFalse();

              // 2. Positive-duration timeout runs EventListener.strandComplete() OFF
              // Strands-Deadline-Timer, leaves target untouched, and unawaited opts out cleanly!
              AbstractStrand<String> timedOutPos = (AbstractStrand<String>) Strands.shield(target);
              assertThat(timedOutPos.observeResultCancellingAfter(Duration.ofMillis(20))).isEmpty();
              assertThat(timedOutPos.state()).isEqualTo(Strand.State.TIMED_OUT);
              assertThat(timedOutPos.scopeExitPolicy())
                  .isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
              assertThat(target.state()).isEqualTo(Strand.State.RUNNING);
              assertThat(target.isOutcomeDelivered()).isFalse();

              // 3. Awaiting timed-out shields (both Duration.ZERO and positive-duration) MUST NOT
              // mark target Delivered (kills targetRef clearing mutants!).
              AbstractStrand<String> awaitedZero = (AbstractStrand<String>) Strands.shield(target);
              assertThat(awaitedZero.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
              assertThat(awaitedZero.awaitResult().failure()).isInstanceOf(TimeoutException.class);
              assertThat(target.isOutcomeDelivered()).isFalse();

              AbstractStrand<String> awaitedPos = (AbstractStrand<String>) Strands.shield(target);
              assertThat(awaitedPos.observeResultCancellingAfter(Duration.ofMillis(20))).isEmpty();
              assertThat(awaitedPos.awaitResult().failure()).isInstanceOf(TimeoutException.class);
              assertThat(target.isOutcomeDelivered()).isFalse();

              // 4. Shield terminated by Child Scope Shutdown leaves target untouched.
              AtomicReference<AbstractStrand<String>> childShieldRef = new AtomicReference<>();
              IllegalStateException boom = new IllegalStateException("child-abort");
              IllegalStateException thrown =
                  assertThrows(
                      IllegalStateException.class,
                      () ->
                          Strands.scope(() -> {
                            AbstractStrand<String> childShield =
                                (AbstractStrand<String>) Strands.shield(target);
                            childShieldRef.set(childShield);
                            throw boom;
                          }));
              assertThat(thrown).isSameInstanceAs(boom);
              assertThat(thrown.getSuppressed()).isEmpty();
              assertThat(childShieldRef.get().state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
              assertThat(childShieldRef.get().scopeExitPolicy())
                  .isEqualTo(ScopeExitPolicy.UNASSIGNED);
              assertThat(target.state()).isEqualTo(Strand.State.RUNNING);
              assertThat(target.isOutcomeDelivered()).isFalse();

              future.set("survived");
              assertThat(target.await()).isEqualTo("survived");
              return null;
            })
        .get(5, SECONDS);

    assertThat(timeoutCompleteThreads).hasSize(4);
    for (String threadName : timeoutCompleteThreads) {
      assertThat(threadName).doesNotContain("Deadline-Timer");
    }
    assertThat(sources).isEmpty();
  }

  // Conformance: [CORE-SCOPE-3] [CORE-STRAND-5] [CORE-STRAND-6]
  @Test
  public void shield_hasImplicitCancelAndDiscard_rejectsAwaitAndReportDuringCancellingTimeout()
      throws Exception {
    CountDownLatch enteredComplete = new CountDownLatch(1);
    CountDownLatch releaseComplete = new CountDownLatch(1);
    AtomicBoolean completeAwaitOk = new AtomicBoolean(false);
    Environment env =
        Environment.configureOverlay()
            .eventListener(
                new EventListener() {
                  @Override
                  public void strandComplete(long runtimeNanos, Strand.State state) {
                    if (state == Strand.State.TIMED_OUT) {
                      enteredComplete.countDown();
                      try {
                        completeAwaitOk.set(releaseComplete.await(5, SECONDS));
                      } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                      }
                    }
                  }
                })
            .overlay(Environment.defaultEnvironment());

    try {
      Strands.concurrent(
              env,
              () -> {
                SettableFuture<String> future = SettableFuture.create();
                Strand<String> target = Strands.toStrand(future).onScopeExitCancelAndDiscard();
                AbstractStrand<String> shield = (AbstractStrand<String>) Strands.shield(target);
                var _ = shield.initiateTimeoutFromTimer();
                assertThat(enteredComplete.await(5, SECONDS)).isTrue();
                try {
                  assertThat(shield.state()).isEqualTo(Strand.State.CANCELLING);
                  assertThat(shield.hasImplicitCancelAndDiscard()).isTrue();
                  assertThat(shield.observeResultNow()).isEmpty();
                  // Non-blocking Duration.ZERO observe and duplicate cancel() during deferred
                  // CANCELLING MUST return promptly without blocking on cancelTerminalLatch.
                  assertThat(shield.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
                  shield.cancel();
                  IllegalStateException ise =
                      assertThrows(IllegalStateException.class, shield::onScopeExitAwaitAndReport);
                  assertThat(ise).hasMessageThat().contains("Cancel and Discard");
                } finally {
                  releaseComplete.countDown();
                }
                assertThat(shield.awaitResult().failure()).isInstanceOf(TimeoutException.class);
                assertThat(shield.state()).isEqualTo(Strand.State.TIMED_OUT);
                assertThat(((AbstractStrand<String>) target).isOutcomeDelivered()).isFalse();
                return null;
              })
          .get(5, SECONDS);
    } finally {
      releaseComplete.countDown();
    }
    assertThat(completeAwaitOk.get()).isTrue();
  }

  // Conformance: [CORE-STRAND-5] [CORE-SCOPE-4]
  @Test
  public void shield_sameScopePart12ShutdownWithZeroVtTarget_transitionsToExpectedStopState()
      throws Exception {
    List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler((s, c) -> sources.add(s))
            .overlay(Environment.defaultEnvironment());

    Strands.concurrent(
            env,
            () -> {
              // 1. Exceptional Scope exit: 64 zero-VT target + shield pairs transition to
              // SCOPE_SHUTDOWN regardless of Scope.ownedStrands HashSet iteration order.
              List<Strand<String>> shutdownShields = new ArrayList<>();
              IllegalStateException primary = new IllegalStateException("primary-boom");
              IllegalStateException thrown =
                  assertThrows(
                      IllegalStateException.class,
                      () ->
                          Strands.scope(() -> {
                            for (int i = 0; i < 64; i++) {
                              Strand<String> target = Strands.toStrand(SettableFuture.create());
                              shutdownShields.add(Strands.shield(target));
                            }
                            throw primary;
                          }));
              assertThat(thrown).isSameInstanceAs(primary);
              assertThat(thrown.getSuppressed()).isEmpty();
              for (Strand<String> shield : shutdownShields) {
                assertThat(shield.state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
              }

              // 2. Normal Scope exit: 64 zero-VT Cancel-and-Discard target + shield pairs
              // transition to CANCELLED (not FAILED) with 0 UndeliveredStrandOutcomeException!
              List<Strand<String>> normalCancelShields = new ArrayList<>();
              var _ =
                  Strands.scope(() -> {
                    for (int i = 0; i < 64; i++) {
                      Strand<String> target =
                          Strands.toStrand(SettableFuture.<String>create())
                              .onScopeExitCancelAndDiscard();
                      normalCancelShields.add(Strands.shield(target).onScopeExitCancelAndDiscard());
                    }
                    return null;
                  });
              for (Strand<String> shield : normalCancelShields) {
                assertThat(shield.state()).isEqualTo(Strand.State.CANCELLED);
              }
              return null;
            })
        .get(5, SECONDS);

    assertThat(sources).isEmpty();
  }

  // Conformance: [ENV-OBS-1] [ENV-CTX-1] [CORE-STRAND-5]
  @Test
  public void shield_eventListenerCausalOrderingTimingZeroCtxCaptureAndZeroEventsOnReject()
      throws Exception {
    List<String> events = Collections.synchronizedList(new ArrayList<>());
    List<Long> startDelays = Collections.synchronizedList(new ArrayList<>());
    List<Long> completeRuntimes = Collections.synchronizedList(new ArrayList<>());
    AtomicInteger ctxApplyCalls = new AtomicInteger();

    Environment env =
        Environment.configureOverlay()
            .eventListener(
                new EventListener() {
                  @Override
                  public void strandCreate() {
                    events.add("create");
                  }

                  @Override
                  public void strandStart(long delayNanos) {
                    startDelays.add(delayNanos);
                    events.add("start");
                  }

                  @Override
                  public void strandComplete(long runtimeNanos, Strand.State state) {
                    completeRuntimes.add(runtimeNanos);
                    events.add("complete:" + state);
                  }
                })
            .timingMode(TimingMode.FULL)
            .overlay(
                new Environment() {
                  @Override
                  public Optional<ContextPropagationOperator> contextPropagationOperator() {
                    return Optional.of(r -> {
                      ctxApplyCalls.incrementAndGet();
                      return r;
                    });
                  }
                });

    Strands.concurrent(
            env,
            () -> {
              // 1. Immediate-Terminal SUCCEEDED shield: create + complete(UNTIMED, SUCCEEDED), 0
              // start, 0 ContextPropagationOperator invocations.
              Strand<String> doneTarget = Strands.toStrand(Futures.immediateFuture("already-done"));
              events.clear();
              startDelays.clear();
              completeRuntimes.clear();
              int applyBefore = ctxApplyCalls.get();

              Strand<String> immediateOk = Strands.shield(doneTarget);
              assertThat(immediateOk.state()).isEqualTo(Strand.State.SUCCEEDED);
              assertThat(events).containsExactly("create", "complete:SUCCEEDED").inOrder();
              assertThat(startDelays).isEmpty();
              assertThat(completeRuntimes).containsExactly(EventListener.UNTIMED_NANOS);
              assertThat(ctxApplyCalls.get()).isEqualTo(applyBefore);
              assertThat(immediateOk.await()).isEqualTo("already-done");

              // 2. Immediate-Terminal FAILED shield: create + complete(UNTIMED, FAILED), 0 start.
              Strand<String> failedTarget =
                  Strands.toStrand(Futures.immediateFailedFuture(new IOException("imm")));
              events.clear();
              completeRuntimes.clear();
              Strand<String> immediateFail = Strands.shield(failedTarget);
              assertThat(immediateFail.state()).isEqualTo(Strand.State.FAILED);
              assertThat(events).containsExactly("create", "complete:FAILED").inOrder();
              assertThat(completeRuntimes).containsExactly(EventListener.UNTIMED_NANOS);
              assertThat(immediateFail.awaitResult().isFailed()).isTrue();

              // 3. Running shield completing normally: create -> start(UNTIMED) ->
              // complete(>=0, SUCCEEDED).
              SettableFuture<String> pending = SettableFuture.create();
              Strand<String> pendingTarget = Strands.toStrand(pending);
              events.clear();
              startDelays.clear();
              completeRuntimes.clear();

              Strand<String> runningShield = Strands.shield(pendingTarget);
              assertThat(runningShield.state()).isEqualTo(Strand.State.RUNNING);
              assertThat(events).containsExactly("create", "start").inOrder();
              assertThat(startDelays).containsExactly(EventListener.UNTIMED_NANOS);
              assertThat(ctxApplyCalls.get()).isEqualTo(applyBefore);

              pending.set("later");
              assertThat(runningShield.await()).isEqualTo("later");
              // Both pendingTarget and runningShield completed.
              assertThat(events)
                  .containsExactly("create", "start", "complete:SUCCEEDED", "complete:SUCCEEDED")
                  .inOrder();
              for (long rt : completeRuntimes) {
                assertThat(rt).isAtLeast(0L);
              }

              // 4. Running shield cancelled early: create -> start(UNTIMED) ->
              // complete(>=0, CANCELLED).
              SettableFuture<String> pendingCancel = SettableFuture.create();
              Strand<String> pendingCancelTarget =
                  Strands.toStrand(pendingCancel).onScopeExitCancelAndDiscard();
              events.clear();
              startDelays.clear();
              completeRuntimes.clear();

              Strand<String> cancelledShield = Strands.shield(pendingCancelTarget);
              cancelledShield.cancel();
              assertThat(events).containsExactly("create", "start", "complete:CANCELLED").inOrder();
              assertThat(startDelays).containsExactly(EventListener.UNTIMED_NANOS);
              assertThat(completeRuntimes).hasSize(1);
              assertThat(completeRuntimes.get(0)).isAtLeast(0L);

              // 5. Rejected shield (null / foreign scope) emits ZERO EventListener callbacks.
              AtomicReference<Strand<String>> foreignRef = new AtomicReference<>();
              var _ =
                  Strands.scope(() -> {
                    Strand<String> s = Strands.toStrand(Futures.immediateFuture("f"));
                    foreignRef.set(s);
                    assertThat(s.await()).isEqualTo("f");
                    return null;
                  });
              events.clear();
              assertThrows(NullPointerException.class, () -> Strands.shield(null));
              Strand<String> foreign = foreignRef.get();
              assertThrows(IllegalArgumentException.class, () -> Strands.shield(foreign));
              assertThat(events).isEmpty();
              return null;
            })
        .get(5, SECONDS);
  }

  // Conformance: [CORE-STRAND-5] [CORE-SCOPE-4]
  @Test
  public void shield_awaitAndReportDeliveryAndFailurePropagationOnNormalExit() throws Exception {
    List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler((s, c) -> sources.add(s))
            .overlay(Environment.defaultEnvironment());

    // 1. Await-and-Report over already-terminal, running-before-exit, and chained Unassigned
    // targets all deliver cleanly on normal exit with 0 UndeliveredStrandOutcomeException!
    AtomicReference<AbstractStrand<String>> t1Ref = new AtomicReference<>();
    AtomicReference<AbstractStrand<String>> t2Ref = new AtomicReference<>();
    AtomicReference<AbstractStrand<String>> t3Ref = new AtomicReference<>();
    AtomicReference<AbstractStrand<String>> midRef = new AtomicReference<>();

    Strands.concurrent(
            env,
            () -> {
              // Already-terminal target.
              AbstractStrand<String> t1 =
                  (AbstractStrand<String>) Strands.toStrand(Futures.immediateFuture("t1"));
              t1Ref.set(t1);
              Strand<String> s1 = Strands.shield(t1).onScopeExitAwaitAndReport();
              assertThat(s1.state()).isEqualTo(Strand.State.SUCCEEDED);
              assertThat(t1.isOutcomeDelivered()).isFalse();

              // Running target completing before exit.
              SettableFuture<String> pending = SettableFuture.create();
              AbstractStrand<String> t2 = (AbstractStrand<String>) Strands.toStrand(pending);
              t2Ref.set(t2);
              Strand<String> s2 = Strands.shield(t2).onScopeExitAwaitAndReport();
              pending.set("t2");
              assertThat(s2.state()).isEqualTo(Strand.State.SUCCEEDED);
              assertThat(t2.isOutcomeDelivered()).isFalse();

              // Chained shield over Unassigned target.
              AbstractStrand<String> t3 =
                  (AbstractStrand<String>) Strands.toStrand(Futures.immediateFuture("t3"));
              AbstractStrand<String> mid = (AbstractStrand<String>) Strands.shield(t3);
              t3Ref.set(t3);
              midRef.set(mid);
              Strand<String> outer = Strands.shield(mid).onScopeExitAwaitAndReport();
              assertThat(outer.state()).isEqualTo(Strand.State.SUCCEEDED);
              assertThat(mid.isOutcomeDelivered()).isFalse();
              assertThat(t3.isOutcomeDelivered()).isFalse();
              return null;
            })
        .get(5, SECONDS);

    assertThat(t1Ref.get().isOutcomeDelivered()).isTrue();
    assertThat(t2Ref.get().isOutcomeDelivered()).isTrue();
    assertThat(midRef.get().isOutcomeDelivered()).isTrue();
    assertThat(t3Ref.get().isOutcomeDelivered()).isTrue();
    assertThat(sources).isEmpty();

    // 2. Await-and-Report shield over failing target reports the failure on normal Scope exit
    // and marks target Delivered (no UndeliveredStrandOutcomeException).
    IOException targetBoom = new IOException("shielded-target-boom");
    AtomicReference<AbstractStrand<String>> failingTargetRef = new AtomicReference<>();
    IOException reported =
        assertThrows(
            IOException.class,
            () ->
                strands.run(() -> {
                  AbstractStrand<String> failing =
                      (AbstractStrand<String>)
                          Strands.toStrand(Futures.<String>immediateFailedFuture(targetBoom));
                  failingTargetRef.set(failing);
                  var _ = Strands.shield(failing).onScopeExitAwaitAndReport();
                  return null;
                }));
    assertThat(reported).isSameInstanceAs(targetBoom);
    assertThat(failingTargetRef.get().isOutcomeDelivered()).isTrue();
  }

  // Conformance: [CORE-STRAND-5] [CORE-SCOPE-4]
  @Test
  @InStrand
  public void
      shield_awaitAndReportOverUnassignedTarget_exceptionalChildExitLeavesTargetUndelivered()
          throws Exception {
    SettableFuture<String> done = SettableFuture.create();
    done.set("parent-owned");
    AbstractStrand<String> target = (AbstractStrand<String>) Strands.toStrand(done);
    assertThat(target.isOutcomeDelivered()).isFalse();

    IllegalStateException boom = new IllegalStateException("child-failed");
    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class,
            () ->
                Strands.scope(() -> {
                  var _ = Strands.shield(target).onScopeExitAwaitAndReport();
                  throw boom;
                }));
    assertThat(thrown).isSameInstanceAs(boom);
    assertThat(thrown.getSuppressed()).isEmpty();
    assertThat(target.isOutcomeDelivered()).isFalse();

    assertThat(target.await()).isEqualTo("parent-owned");
    assertThat(target.isOutcomeDelivered()).isTrue();
  }

  // Conformance: [CORE-SCOPE-2] [CORE-STRAND-5]
  @Test
  @InStrand
  public void shield_deepChainsAndBoundedRetention_stayLinearAndNeverOverflowStack()
      throws Exception {
    // 1. Deep chain (20,000) of Await-and-Report shields over an already-released Await-and-Report
    // target: proves O(N) non-exponential hasPendingDeliveryObligation() and bounded retention.
    Strand<String> releasedTarget =
        Strands.toStrand(Futures.immediateFuture("released")).onScopeExitAwaitAndReport();
    Scope scope = Scope.current();
    int baselineOwned = scope.trackedOwnedStrandCount();
    int baselineAwait = scope.trackedAwaitAndReportCount();

    Strand<String> chain = releasedTarget;
    for (int i = 0; i < 20_000; i++) {
      chain = Strands.shield(chain).onScopeExitAwaitAndReport();
    }
    assertThat(scope.trackedOwnedStrandCount()).isEqualTo(baselineOwned);
    assertThat(scope.trackedAwaitAndReportCount()).isEqualTo(baselineAwait);

    // 2. Deep chain (20,000) over a running target: completing target trampolines listener cascade
    // without StackOverflowError, publishTerminal() releases all 20,000 Cancel-and-Discard shields
    // BEFORE await(), and delivering the tip propagates iteratively to root!
    SettableFuture<String> deepFuture = SettableFuture.create();
    AbstractStrand<String> deepRoot = (AbstractStrand<String>) Strands.toStrand(deepFuture);
    Strand<String> tip = deepRoot;
    for (int i = 0; i < 20_000; i++) {
      tip = Strands.shield(tip).onScopeExitCancelAndDiscard();
    }
    deepFuture.set("deep-ok");
    assertThat(tip.state()).isEqualTo(Strand.State.SUCCEEDED);
    assertThat(deepRoot.isOutcomeDelivered()).isFalse();
    // All 20,000 Cancel-and-Discard shields already released on publishTerminal() (only deepRoot
    // remains tracked)!
    assertThat(scope.trackedOwnedStrandCount()).isEqualTo(baselineOwned + 1);
    assertThat(tip.await()).isEqualTo("deep-ok");
    assertThat(deepRoot.isOutcomeDelivered()).isTrue();
    assertThat(scope.trackedOwnedStrandCount()).isEqualTo(baselineOwned);

    // 3. Repeated cancelled shields over a still-running target detach cleanly and release scope
    // tracking ([CORE-SCOPE-2]).
    SettableFuture<String> longRunning = SettableFuture.create();
    Strand<String> longTarget = Strands.toStrand(longRunning).onScopeExitCancelAndDiscard();
    int withTarget = scope.trackedOwnedStrandCount();
    for (int i = 0; i < 64; i++) {
      Strand<String> s = Strands.shield(longTarget);
      s.cancel();
    }
    assertThat(scope.trackedOwnedStrandCount()).isEqualTo(withTarget);
    longRunning.set("done");
    assertThat(longTarget.await()).isEqualTo("done");
    assertThat(scope.trackedOwnedStrandCount()).isEqualTo(baselineOwned);
  }

  // Conformance: [CORE-STRAND-5] [CORE-FAIL-4] [CORE-SCOPE-1]
  @Test
  public void shield_immediateTerminalUndeliveredRegistrationAndShuttingDownRejection()
      throws Exception {
    List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
    List<Throwable> causes = Collections.synchronizedList(new ArrayList<>());
    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler((s, c) -> {
              sources.add(s);
              causes.add(c);
            })
            .overlay(Environment.defaultEnvironment());

    // 1. Undelivered Immediate-Terminal Unassigned SUCCEEDED shield must be registered in
    // owningScope and escalate UNDELIVERED_STRAND_OUTCOME at normal exit (kills deleting
    // owningScope.registerOwnedStrand(shield) on the Immediate-Terminal path!).
    Strands.concurrent(
            env,
            () -> {
              Strand<String> done = Strands.toStrand(Futures.immediateFuture("done"));
              assertThat(done.await()).isEqualTo("done");
              var _ = Strands.shield(done);
              return null;
            })
        .get(5, SECONDS);
    assertThat(sources).containsExactly(UnhandledSource.UNDELIVERED_STRAND_OUTCOME);
    assertThat(causes).hasSize(1);
    assertThat(causes.get(0)).hasMessageThat().contains("1 strand(s)");

    // 2. Undelivered Immediate-Terminal Unassigned FAILED shield escalates both its failure and
    // undelivered outcome when leaving Scope.
    sources.clear();
    causes.clear();
    IOException immBoom = new IOException("imm-undelivered-boom");
    Strands.concurrent(
            env,
            () -> {
              Strand<String> failed = Strands.toStrand(Futures.immediateFailedFuture(immBoom));
              assertThat(failed.awaitResult().failure()).isSameInstanceAs(immBoom);
              var _ = Strands.shield(failed);
              return null;
            })
        .get(5, SECONDS);
    assertThat(sources).containsExactly(UnhandledSource.UNDELIVERED_STRAND_OUTCOME);
    assertThat(causes).hasSize(1);
    assertThat(causes.get(0).getSuppressed()).asList().containsExactly(immBoom);

    // 3. Strands.shield() inside a Shutting Down scope rejects with IllegalStateException
    // ([CORE-SCOPE-1] #1).
    CountDownLatch sliceParked = new CountDownLatch(1);
    AtomicBoolean shuttingDownRejected = new AtomicBoolean(false);
    Strands.concurrent(() -> {
          Strand<String> target = Strands.toStrand(Futures.immediateFuture("t"));
          assertThat(target.await()).isEqualTo("t");
          StrandsInterop.ScopeHandle handle =
              StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
          assertThat(
                  handle.tryDispatch(() -> {
                    sliceParked.countDown();
                    try {
                      var _ = new CountDownLatch(1).await(5, SECONDS);
                    } catch (InterruptedException e) {
                      IllegalStateException ise =
                          assertThrows(IllegalStateException.class, () -> Strands.shield(target));
                      shuttingDownRejected.set(ise != null);
                    }
                  }))
              .isTrue();
          assertThat(sliceParked.await(5, SECONDS)).isTrue();
          return null;
        })
        .get(5, SECONDS);
    assertThat(shuttingDownRejected.get()).isTrue();
  }

  // Conformance: [ENV-OBS-1] [CORE-STRAND-1] [CORE-STRAND-5]
  @Test
  public void shield_finishingSnapshotReservesCompletionDuringStrandCompleteCallback()
      throws Exception {
    CountDownLatch enteredComplete = new CountDownLatch(1);
    CountDownLatch releaseComplete = new CountDownLatch(1);
    AtomicBoolean completeAwaitOk = new AtomicBoolean(false);
    AtomicBoolean trackShield = new AtomicBoolean(false);

    Environment env =
        Environment.configureOverlay()
            .eventListener(
                new EventListener() {
                  private final AtomicInteger completedCount = new AtomicInteger();

                  @Override
                  public void strandComplete(long runtimeNanos, Strand.State state) {
                    // Wait on the second strandComplete (the shield's, after target completes).
                    if (trackShield.get() && completedCount.incrementAndGet() == 2) {
                      enteredComplete.countDown();
                      try {
                        completeAwaitOk.set(releaseComplete.await(5, SECONDS));
                      } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                      }
                    }
                  }
                })
            .overlay(Environment.defaultEnvironment());

    try {
      Strands.concurrent(
              env,
              () -> {
                SettableFuture<String> future = SettableFuture.create();
                Strand<String> target = Strands.toStrand(future).onScopeExitCancelAndDiscard();
                Strand<String> shield = Strands.shield(target);
                trackShield.set(true);

                Thread completer =
                    Thread.ofPlatform().daemon(true).start(() -> future.set("natural-winner"));
                assertThat(enteredComplete.await(5, SECONDS)).isTrue();
                try {
                  // Under FINISHING_SNAPSHOT: state() stays RUNNING, observeResultNow() is empty,
                  // and cancel() fails CAS without overwriting SUCCEEDED.
                  assertThat(shield.state()).isEqualTo(Strand.State.RUNNING);
                  assertThat(shield.observeResultNow()).isEmpty();
                  shield.cancel();
                } finally {
                  releaseComplete.countDown();
                  completer.join(5_000);
                }
                assertThat(completer.isAlive()).isFalse();
                assertThat(shield.state()).isEqualTo(Strand.State.SUCCEEDED);
                assertThat(shield.await()).isEqualTo("natural-winner");
                return null;
              })
          .get(5, SECONDS);
    } finally {
      releaseComplete.countDown();
    }
    assertThat(completeAwaitOk.get()).isTrue();
  }

  // Conformance: [CORE-EXEC-4] [CORE-SCOPE-7] [CORE-STRAND-5]
  @Test
  public void shield_strandsInteropDirectExecutorCallback_doesNotDeferUnrelatedCancelUnparks()
      throws Exception {
    CountDownLatch otherShieldReady = new CountDownLatch(1);
    AtomicReference<Strand<String>> otherShieldRef = new AtomicReference<>();
    StrandsFuture<String> otherTree =
        Strands.concurrent(() -> {
          SettableFuture<String> f = SettableFuture.create();
          Strand<String> target = Strands.toStrand(f).onScopeExitCancelAndDiscard();
          Strand<String> otherShield = Strands.shield(target);
          otherShieldRef.set(otherShield);
          otherShieldReady.countDown();
          Result<String> res = otherShield.awaitResult();
          return res.failure().getClass().getSimpleName();
        });
    try {
      assertThat(otherShieldReady.await(5, SECONDS)).isTrue();

      AtomicReference<String> callbackObservedOtherTree = new AtomicReference<>();
      AtomicReference<Throwable> callbackError = new AtomicReference<>();
      CountDownLatch callbackCompleted = new CountDownLatch(1);
      Strands.concurrent(() -> {
            StrandsInterop.ScopeHandle handle =
                StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
            StrandsFuture<String> bridged = handle.tryAsync(() -> "done").orElseThrow();
            bridged.addListener(
                () -> {
                  try {
                    // Cancelling otherShield and immediately waiting for otherTree to observe
                    // the unpark would deadlock if fireListenersOnTerminal deferred unparks.
                    otherShieldRef.get().cancel();
                    callbackObservedOtherTree.set(otherTree.get(5, SECONDS));
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    callbackError.set(e);
                  } catch (Throwable t) {
                    callbackError.set(t);
                  } finally {
                    callbackCompleted.countDown();
                  }
                },
                directExecutor());
            assertThat(bridged.get(5, SECONDS)).isEqualTo("done");
            assertThat(callbackCompleted.await(5, SECONDS)).isTrue();
            return null;
          })
          .get(5, SECONDS);
      assertThat(callbackError.get()).isNull();
      assertThat(callbackObservedOtherTree.get()).isEqualTo("CancellationException");
    } finally {
      otherTree.cancel(true);
    }
  }

  // Conformance: [CORE-STRAND-5] [CORE-STRAND-4] [COMP-RULES-1.2]
  @Test
  @InStrand
  public void shield_composeWaiterInterruptionAndObserveForContracts() throws Exception {
    // 1. Strands.compose with a shielded shared strand leaves shared target intact on loser cancel.
    CountDownLatch sharedGate = new CountDownLatch(1);
    try {
      Strand<String> shared =
          Strands.async(() -> {
            assertThat(sharedGate.await(5, SECONDS)).isTrue();
            return "slow-shared";
          });
      Strand<String> fast = Strands.async(() -> "fast-winner");
      String winner = Strands.compose(Strands.shield(shared), fast).firstSuccessful().await();
      assertThat(winner).isEqualTo("fast-winner");
      assertThat(shared.state().isTerminal()).isFalse();

      // 2. observeResultFor(Duration.ZERO) returns empty without cancelling shield or target.
      Strand<String> shield = Strands.shield(shared);
      assertThat(shield.observeResultFor(Duration.ZERO)).isEmpty();
      assertThat(shield.state()).isEqualTo(Strand.State.RUNNING);

      // 3. Interrupting a waiter on shield.await() detaches cleanly without cancelling shield.
      CountDownLatch waiterStarted = new CountDownLatch(1);
      Strand<String> waiter =
          Strands.async(() -> {
            waiterStarted.countDown();
            return shield.await();
          });
      assertThat(waiterStarted.await(5, SECONDS)).isTrue();
      waiter.cancel();
      assertThat(waiter.awaitResult().failure()).isInstanceOf(CancellationException.class);
      assertThat(shield.state()).isEqualTo(Strand.State.RUNNING);

      // 4. awaitCancellingAfter(Duration.ZERO) times out shield only, leaving shared intact.
      FailedTaskException fte =
          assertThrows(FailedTaskException.class, () -> shield.awaitCancellingAfter(Duration.ZERO));
      assertThat(fte).hasCauseThat().isInstanceOf(TimeoutException.class);
      assertThat(shield.state()).isEqualTo(Strand.State.TIMED_OUT);
      assertThat(shared.state().isTerminal()).isFalse();

      sharedGate.countDown();
      assertThat(shared.await()).isEqualTo("slow-shared");
    } finally {
      sharedGate.countDown();
    }
  }

  // Conformance: [CORE-STRAND-1] [CORE-STRAND-5] [ENV-OBS-1]
  @Test
  public void shield_concurrentCreationCompletionCancelAndTimeoutRaces_alwaysPublishSingleTerminal()
      throws Exception {
    ExecutorService racers = Executors.newFixedThreadPool(2);
    List<String> roundEvents = Collections.synchronizedList(new ArrayList<>());
    Environment env =
        Environment.configureOverlay()
            .eventListener(
                new EventListener() {
                  @Override
                  public void strandCreate() {
                    roundEvents.add("create");
                  }

                  @Override
                  public void strandStart(long delayNanos) {
                    roundEvents.add("start");
                  }

                  @Override
                  public void strandComplete(long runtimeNanos, Strand.State state) {
                    roundEvents.add("complete:" + state);
                  }
                })
            .overlay(Environment.defaultEnvironment());

    try {
      Strands.concurrent(
              env,
              () -> {
                for (int i = 0; i < 60; i++) {
                  SettableFuture<Integer> lf = SettableFuture.create();
                  Strand<Integer> target = Strands.toStrand(lf).onScopeExitCancelAndDiscard();
                  roundEvents.clear();
                  int val = i;
                  CountDownLatch ready = new CountDownLatch(2);
                  CountDownLatch go = new CountDownLatch(1);
                  AtomicReference<@Nullable Strand<Integer>> shieldRef = new AtomicReference<>();

                  var completer =
                      racers.submit(() -> {
                        ready.countDown();
                        try {
                          if (!go.await(5, SECONDS)) {
                            throw new AssertionError("completer go timeout");
                          }
                          lf.set(val);
                        } catch (InterruptedException e) {
                          Thread.currentThread().interrupt();
                        }
                      });
                  var canceller =
                      racers.submit(() -> {
                        ready.countDown();
                        try {
                          if (!go.await(5, SECONDS)) {
                            throw new AssertionError("canceller go timeout");
                          }
                          while (shieldRef.get() == null
                              && !Thread.currentThread().isInterrupted()) {
                            LockSupport.parkNanos(10_000L);
                          }
                          Strand<Integer> s = shieldRef.get();
                          if (s == null) {
                            return;
                          }
                          if (val % 2 == 0) {
                            s.cancel();
                          } else {
                            var _ = ((AbstractStrand<Integer>) s).initiateTimeoutFromTimer();
                          }
                        } catch (InterruptedException e) {
                          Thread.currentThread().interrupt();
                        }
                      });

                  assertThat(ready.await(5, SECONDS)).isTrue();
                  go.countDown();
                  Strand<Integer> shield = Strands.shield(target).onScopeExitCancelAndDiscard();
                  shieldRef.set(shield);

                  Result<Integer> res = shield.awaitResult();
                  var _ = completer.get(5, SECONDS);
                  var _ = canceller.get(5, SECONDS);
                  assertThat(target.await()).isEqualTo(val);
                  assertThat(shield.state().isTerminal()).isTrue();
                  if (shield.state() == Strand.State.SUCCEEDED) {
                    assertThat(res.value()).isEqualTo(val);
                  } else if (shield.state() == Strand.State.CANCELLED) {
                    assertThat(res.failure()).isInstanceOf(CancellationException.class);
                  } else {
                    assertThat(shield.state()).isEqualTo(Strand.State.TIMED_OUT);
                    assertThat(res.failure()).isInstanceOf(TimeoutException.class);
                  }
                  // Verify balanced create/complete AND exact shield terminal state in events.
                  long creates = roundEvents.stream().filter("create"::equals).count();
                  long completes =
                      roundEvents.stream().filter(e -> e.startsWith("complete:")).count();
                  assertThat(creates).isEqualTo(1);
                  assertThat(completes).isEqualTo(2);
                  assertThat(roundEvents).contains("complete:" + shield.state());
                }
                return null;
              })
          .get(15, SECONDS);
    } finally {
      racers.shutdownNow();
      assertThat(racers.awaitTermination(5, SECONDS)).isTrue();
    }
  }
}
