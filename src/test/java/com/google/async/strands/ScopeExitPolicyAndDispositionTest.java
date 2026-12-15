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

import static com.google.async.strands.Strands.async;
import static com.google.async.strands.Strands.compose;
import static com.google.async.strands.Strands.launch;
import static com.google.async.strands.Strands.scope;
import static com.google.async.strands.Strands.shield;
import static com.google.async.strands.Strands.toStrand;
import static com.google.common.truth.Truth.assertThat;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import com.google.async.strands.Environment.UnhandledSource;
import com.google.common.util.concurrent.AbstractFuture;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.SettableFuture;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class ScopeExitPolicyAndDispositionTest {

  private record Escalation(UnhandledSource source, Throwable cause) {}

  private final List<Escalation> escalations = Collections.synchronizedList(new ArrayList<>());

  @Test
  public void monotonicPolicy_rejectsBackwardsAndEnforcesExactOpenOwningScope() throws Exception {
    AtomicReference<@Nullable Strand<Integer>> outerRef = new AtomicReference<>();
    StrandsFuture<Void> future =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              Strand<Integer> s = async(() -> 1);
              outerRef.set(s);
              assertThat(s.onScopeExitAwaitAndReport()).isSameInstanceAs(s);
              // Idempotent repeat
              assertThat(s.onScopeExitAwaitAndReport()).isSameInstanceAs(s);

              // Descendant scope cannot assign policy
              var _ =
                  scope(() -> {
                    assertThrows(IllegalStateException.class, s::onScopeExitAwaitAndReport);
                    assertThrows(IllegalStateException.class, s::onScopeExitCancelAndDiscard);
                    return null;
                  });

              // Advance monotonically Await and Report -> Cancel and Discard
              assertThat(s.onScopeExitCancelAndDiscard()).isSameInstanceAs(s);
              assertThat(s.onScopeExitCancelAndDiscard()).isSameInstanceAs(s);

              // Backwards Cancel and Discard -> Await and Report is rejected
              assertThrows(IllegalStateException.class, s::onScopeExitAwaitAndReport);

              // Implicit Cancel and Discard from cancel() or expiring observeResultCancellingAfter
              // also rejects subsequent Await and Report.
              Strand<Integer> cancelled = async(() -> 2);
              cancelled.cancel();
              assertThrows(IllegalStateException.class, cancelled::onScopeExitAwaitAndReport);

              Strand<Integer> timedOut =
                  async(() -> {
                    new CountDownLatch(1).await();
                    return 3;
                  });
              assertThat(timedOut.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
              assertThrows(IllegalStateException.class, timedOut::onScopeExitAwaitAndReport);

              // Assigning Await and Report to an already-delivered FAILED strand has no exit effect
              // and does not retain the strand in awaitAndReportSet.
              Strand<Integer> deliveredFail =
                  Strands.<Integer>async(() -> {
                    throw new IOException("already delivered");
                  });
              assertThat(deliveredFail.awaitResult().isFailed()).isTrue();
              deliveredFail.onScopeExitAwaitAndReport();
              assertThat(Scope.current().trackedAwaitAndReportCount()).isEqualTo(0);
              return null;
            });
    future.get(10, SECONDS);
    // Outside any scope, policy assignment throws IllegalStateException.
    Strand<Integer> outer = outerRef.get();
    assertThrows(IllegalStateException.class, outer::onScopeExitAwaitAndReport);
    assertThrows(IllegalStateException.class, outer::onScopeExitCancelAndDiscard);
    assertThat(escalations).isEmpty();
  }

  @Test
  public void normalExit_awaitAndReportAll_succeedsWithRunningLaunchAndRunsCancelDiscardAfter()
      throws Exception {
    CountDownLatch launchStarted = new CountDownLatch(1);
    CountDownLatch releaseLaunch = new CountDownLatch(1);
    CountDownLatch cancelDiscardStarted = new CountDownLatch(1);
    CountDownLatch bodyExiting = new CountDownLatch(1);
    AtomicBoolean cancelDiscardWasRunningDuringPart11 = new AtomicBoolean(false);
    AtomicReference<@Nullable Strand<Void>> launchedRef = new AtomicReference<>();
    AtomicReference<@Nullable Strand<Void>> cancelDiscardRef = new AtomicReference<>();
    AtomicReference<@Nullable Thread> rootVtRef = new AtomicReference<>();

    StrandsFuture<String> future =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              rootVtRef.set(Thread.currentThread());
              Strand<Void> cancelDiscard =
                  Strands.<Void>async(() -> {
                        cancelDiscardStarted.countDown();
                        new CountDownLatch(1).await();
                        return null;
                      })
                      .onScopeExitCancelAndDiscard();
              cancelDiscardRef.set(cancelDiscard);

              Strand<Void> launched =
                  launch(() -> {
                    launchStarted.countDown();
                    assertThat(releaseLaunch.await(10, SECONDS)).isTrue();
                    // Part 1.1 runs strictly before Part 1.2 cancels Cancel-and-Discard siblings.
                    cancelDiscardWasRunningDuringPart11.set(
                        cancelDiscard.state() == Strand.State.RUNNING);
                  });
              launchedRef.set(launched);

              assertThat(launchStarted.await(10, SECONDS)).isTrue();
              assertThat(cancelDiscardStarted.await(10, SECONDS)).isTrue();
              bodyExiting.countDown();
              return "primary-value";
            });

    try {
      assertThat(bodyExiting.await(10, SECONDS)).isTrue();
      awaitThreadWaiting(rootVtRef.get());
      // Owner VT is now deterministically parked in Part 1.1 awaitAndReportAll().
      releaseLaunch.countDown();
      assertThat(future.get(10, SECONDS)).isEqualTo("primary-value");
    } finally {
      releaseLaunch.countDown();
    }
    assertThat(cancelDiscardWasRunningDuringPart11.get()).isTrue();
    assertThat(launchedRef.get().state()).isEqualTo(Strand.State.SUCCEEDED);
    assertThat(cancelDiscardRef.get().state()).isEqualTo(Strand.State.CANCELLED);
    assertThat(escalations).isEmpty();
  }

  @Test
  public void exceptionalExit_skipsPart11AwaitAndReportAndAttachesLaunchedFailure() {
    IllegalStateException primary = new IllegalStateException("primary-body-boom");
    IOException launchedBoom = new IOException("launched-boom");
    CountDownLatch blockedLaunchStarted = new CountDownLatch(1);
    CountDownLatch failedLaunchDone = new CountDownLatch(1);
    AtomicReference<@Nullable Strand<Void>> blockedLaunchRef = new AtomicReference<>();

    StrandsFuture<Void> future =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              Strand<Void> blockedLaunch =
                  launch(() -> {
                    blockedLaunchStarted.countDown();
                    new CountDownLatch(1).await();
                  });
              blockedLaunchRef.set(blockedLaunch);
              var _ =
                  launch(() -> {
                    try {
                      throw launchedBoom;
                    } finally {
                      failedLaunchDone.countDown();
                    }
                  });
              assertThat(blockedLaunchStarted.await(10, SECONDS)).isTrue();
              assertThat(failedLaunchDone.await(10, SECONDS)).isTrue();
              throw primary;
            });

    ExecutionException ex = assertThrows(ExecutionException.class, () -> future.get(10, SECONDS));
    assertThat(ex).hasCauseThat().isSameInstanceAs(primary);
    assertThat(primary.getSuppressed()).asList().containsExactly(launchedBoom);
    assertThat(blockedLaunchRef.get().state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
    assertThat(escalations).isEmpty();
  }

  @Test
  public void inlineChildScope_failingAwaitAndReport_wrapsInFailedTaskException() throws Exception {
    IOException childBoom = new IOException("launched-child-boom");
    IOException directBoom = new IOException("direct-body-boom");

    Strands.concurrent(
            recordingEnv(),
            () -> {
              FailedTaskException caught =
                  assertThrows(
                      FailedTaskException.class,
                      () ->
                          scope(() -> {
                            launch(() -> {
                              throw childBoom;
                            });
                            return "discarded";
                          }));
              assertThat(caught).hasCauseThat().isSameInstanceAs(childBoom);

              // Direct body throw propagates unwrapped.
              IOException direct =
                  assertThrows(
                      IOException.class,
                      () ->
                          scope(() -> {
                            throw directBoom;
                          }));
              assertThat(direct).isSameInstanceAs(directBoom);
              return null;
            })
        .get(10, SECONDS);
    assertThat(escalations).isEmpty();
  }

  @Test
  public void normalExit_awaitAndReportAll_midWaitCancelDeliveryPruningAndDynamicAssignment()
      throws Exception {
    // 1. Mid-wait cancellation pruning: cancelling an awaited launch() while owner is in Part 1.1
    // prunes it without failing normal Scope exit.
    CountDownLatch s1Started = new CountDownLatch(1);
    AtomicReference<@Nullable Strand<Void>> s1Ref = new AtomicReference<>();
    StrandsFuture<String> cancelPruned =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              Strand<Void> s1 =
                  launch(() -> {
                    s1Started.countDown();
                    new CountDownLatch(1).await();
                  });
              s1Ref.set(s1);
              assertThat(s1Started.await(10, SECONDS)).isTrue();
              return "pruned-by-cancel";
            });
    assertThat(s1Started.await(10, SECONDS)).isTrue();
    s1Ref.get().cancel();
    assertThat(cancelPruned.get(10, SECONDS)).isEqualTo("pruned-by-cancel");
    assertThat(s1Ref.get().state()).isEqualTo(Strand.State.CANCELLED);
    assertThat(escalations).isEmpty();

    // 2. Mid-wait delivery pruning: sibling delivers a failing launch() while owner is in Part 1.1
    // so Scope exits normally with its primary return value.
    CountDownLatch triggerFail = new CountDownLatch(1);
    CountDownLatch s2AboutToAwait = new CountDownLatch(1);
    IOException deliveredBoom = new IOException("delivered-mid-wait");
    StrandsFuture<String> deliveryPruned =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              Strand<Void> failing =
                  launch(() -> {
                    assertThat(triggerFail.await(10, SECONDS)).isTrue();
                    throw deliveredBoom;
                  });
              var _ =
                  launch(() -> {
                    // Single-execution guarantee: no suspension point between countDown() and
                    // failing.awaitResult() registering its listener and parking, so s2 is
                    // guaranteed to register its listener on failing ahead of Scope's Part 1.1
                    // listener and wake first in FIFO order to deliver failing mid-wait.
                    s2AboutToAwait.countDown();
                    Result<Void> r = failing.awaitResult();
                    assertThat(r.failure()).isSameInstanceAs(deliveredBoom);
                  });
              assertThat(s2AboutToAwait.await(10, SECONDS)).isTrue();
              triggerFail.countDown();
              return "pruned-by-delivery";
            });
    assertThat(deliveryPruned.get(10, SECONDS)).isEqualTo("pruned-by-delivery");
    assertThat(escalations).isEmpty();

    // 3. Dynamic mid-wait Await-and-Report assignment via Scope.tryDispatchSlice while owner is
    // deterministically parked in Part 1.1: Scope waits for dynamically added s2 before exiting.
    CountDownLatch s1Running = new CountDownLatch(1);
    CountDownLatch s1Terminal = new CountDownLatch(1);
    CountDownLatch releaseS1 = new CountDownLatch(1);
    CountDownLatch bodyExiting3 = new CountDownLatch(1);
    CountDownLatch s2Registered = new CountDownLatch(1);
    CountDownLatch releaseS2 = new CountDownLatch(1);
    AtomicBoolean s2Completed = new AtomicBoolean(false);
    AtomicReference<@Nullable Scope> openScopeRef = new AtomicReference<>();
    AtomicReference<@Nullable Thread> rootVtRef3 = new AtomicReference<>();

    StrandsFuture<String> dynamicFuture =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              rootVtRef3.set(Thread.currentThread());
              openScopeRef.set(Scope.current());
              AbstractStrand<Void> s1 =
                  (AbstractStrand<Void>)
                      launch(() -> {
                        s1Running.countDown();
                        assertThat(releaseS1.await(10, SECONDS)).isTrue();
                      });
              assertThat(s1.registerListener(s1Terminal::countDown)).isNotNull();
              assertThat(s1Running.await(10, SECONDS)).isTrue();
              bodyExiting3.countDown();
              return "waited-for-dynamic";
            });
    try {
      assertThat(bodyExiting3.await(10, SECONDS)).isTrue();
      awaitThreadWaiting(rootVtRef3.get());
      Scope openScope = openScopeRef.get();
      assertThat(openScope).isNotNull();
      assertThat(
              openScope.tryDispatchSlice(
                  () -> {
                    var _ =
                        launch(() -> {
                          assertThat(releaseS2.await(10, SECONDS)).isTrue();
                          s2Completed.set(true);
                        });
                    s2Registered.countDown();
                  },
                  null))
          .isTrue();
      assertThat(s2Registered.await(10, SECONDS)).isTrue();
      releaseS1.countDown();
      assertThat(s1Terminal.await(10, SECONDS)).isTrue();
      // Dispatch a probe slice that acquires the Single-Execution Permit AFTER s1 finishes and
      // rootVt drains s1's completion in Part 1.1 and re-parks on s2.
      CountDownLatch probeRan = new CountDownLatch(1);
      assertThat(openScope.tryDispatchSlice(probeRan::countDown, null)).isTrue();
      assertThat(probeRan.await(10, SECONDS)).isTrue();
      awaitThreadWaiting(rootVtRef3.get());
      assertThat(dynamicFuture.isDone()).isFalse();
      releaseS2.countDown();
      assertThat(dynamicFuture.get(10, SECONDS)).isEqualTo("waited-for-dynamic");
      assertThat(s2Completed.get()).isTrue();
    } finally {
      releaseS1.countDown();
      releaseS2.countDown();
    }
    assertThat(escalations).isEmpty();

    // 4. Deterministic normalExitPruneQueue test: demote a permanently blocked launch() strand via
    // onScopeExitCancelAndDiscard() (without calling cancel()) while owner VT is parked in Part
    // 1.1; only normalExitPruneQueue + unpark unblocks Part 1.1 so Part 1.2 cancels sBlocked.
    CountDownLatch blockedStarted = new CountDownLatch(1);
    CountDownLatch bodyExiting4 = new CountDownLatch(1);
    AtomicReference<@Nullable Scope> scopeRef4 = new AtomicReference<>();
    AtomicReference<@Nullable Thread> rootVtRef4 = new AtomicReference<>();
    AtomicReference<@Nullable Strand<Void>> blockedRef4 = new AtomicReference<>();
    StrandsFuture<String> demotedFuture =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              rootVtRef4.set(Thread.currentThread());
              scopeRef4.set(Scope.current());
              blockedRef4.set(
                  launch(() -> {
                    blockedStarted.countDown();
                    new CountDownLatch(1).await();
                  }));
              assertThat(blockedStarted.await(10, SECONDS)).isTrue();
              bodyExiting4.countDown();
              return "demoted-mid-wait";
            });
    assertThat(bodyExiting4.await(10, SECONDS)).isTrue();
    awaitThreadWaiting(rootVtRef4.get());
    assertThat(
            scopeRef4
                .get()
                .tryDispatchSlice(() -> blockedRef4.get().onScopeExitCancelAndDiscard(), null))
        .isTrue();
    assertThat(demotedFuture.get(10, SECONDS)).isEqualTo("demoted-mid-wait");
    assertThat(blockedRef4.get().state()).isEqualTo(Strand.State.CANCELLED);
    assertThat(escalations).isEmpty();

    // 5. Deterministic unparkNormalExitWaiter() test for both dynamic launch() and mid-wait
    // promotion via onScopeExitAwaitAndReport() while s1 remains permanently blocked.
    IOException promotedBoom = new IOException("promoted-mid-wait-boom");
    CountDownLatch blocked5Started = new CountDownLatch(1);
    CountDownLatch bodyExiting5 = new CountDownLatch(1);
    AtomicReference<@Nullable Scope> scopeRef5 = new AtomicReference<>();
    AtomicReference<@Nullable Thread> rootVtRef5 = new AtomicReference<>();
    AtomicReference<@Nullable Strand<Void>> blockedRef5 = new AtomicReference<>();
    AtomicReference<@Nullable Strand<Void>> failedUnassignedRef5 = new AtomicReference<>();
    StrandsFuture<String> promotedFailFuture =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              rootVtRef5.set(Thread.currentThread());
              scopeRef5.set(Scope.current());
              Strand<Void> failedUnassigned =
                  Strands.<Void>async(() -> {
                    throw promotedBoom;
                  });
              awaitTerminalWithoutDelivering(failedUnassigned);
              failedUnassignedRef5.set(failedUnassigned);
              blockedRef5.set(
                  launch(() -> {
                    blocked5Started.countDown();
                    new CountDownLatch(1).await();
                  }));
              assertThat(blocked5Started.await(10, SECONDS)).isTrue();
              bodyExiting5.countDown();
              return "never";
            });
    assertThat(bodyExiting5.await(10, SECONDS)).isTrue();
    awaitThreadWaiting(rootVtRef5.get());
    assertThat(
            scopeRef5
                .get()
                .tryDispatchSlice(
                    () -> failedUnassignedRef5.get().onScopeExitAwaitAndReport(), null))
        .isTrue();
    ExecutionException promotedEx =
        assertThrows(ExecutionException.class, () -> promotedFailFuture.get(10, SECONDS));
    assertThat(promotedEx).hasCauseThat().isSameInstanceAs(promotedBoom);
    assertThat(blockedRef5.get().state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
    assertThat(escalations).isEmpty();

    IOException dynamicLaunchBoom = new IOException("dynamic-launch-boom");
    CountDownLatch blocked6Started = new CountDownLatch(1);
    CountDownLatch bodyExiting6 = new CountDownLatch(1);
    AtomicReference<@Nullable Scope> scopeRef6 = new AtomicReference<>();
    AtomicReference<@Nullable Thread> rootVtRef6 = new AtomicReference<>();
    AtomicReference<@Nullable Strand<Void>> blockedRef6 = new AtomicReference<>();
    StrandsFuture<String> dynamicFailFuture =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              rootVtRef6.set(Thread.currentThread());
              scopeRef6.set(Scope.current());
              blockedRef6.set(
                  launch(() -> {
                    blocked6Started.countDown();
                    new CountDownLatch(1).await();
                  }));
              assertThat(blocked6Started.await(10, SECONDS)).isTrue();
              bodyExiting6.countDown();
              return "never";
            });
    assertThat(bodyExiting6.await(10, SECONDS)).isTrue();
    awaitThreadWaiting(rootVtRef6.get());
    assertThat(
            scopeRef6
                .get()
                .tryDispatchSlice(
                    () -> {
                      var _ =
                          launch(() -> {
                            throw dynamicLaunchBoom;
                          });
                    },
                    null))
        .isTrue();
    ExecutionException dynamicFailEx =
        assertThrows(ExecutionException.class, () -> dynamicFailFuture.get(10, SECONDS));
    assertThat(dynamicFailEx).hasCauseThat().isSameInstanceAs(dynamicLaunchBoom);
    assertThat(blockedRef6.get().state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
    assertThat(escalations).isEmpty();
  }

  @Test
  public void normalExit_awaitAndReport_failsFastInCompletionOrder() throws Exception {
    CountDownLatch slowStarted = new CountDownLatch(1);
    CountDownLatch discardStarted = new CountDownLatch(1);
    CountDownLatch slowInterrupted = new CountDownLatch(1);
    AtomicReference<@Nullable Strand<Void>> slowRef = new AtomicReference<>();
    AtomicReference<@Nullable Strand<Void>> discardRef = new AtomicReference<>();
    IOException fastBoom = new IOException("fast boom");

    StrandsFuture<Void> future =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              // Running Cancel-and-Discard sibling: when Part 1.1 aborts (bodyFailure == null but
              // exitFailure != null), Part 1.2 must enter SCOPE_SHUTDOWN (not CANCELLED).
              discardRef.set(
                  Strands.<Void>async(() -> {
                        discardStarted.countDown();
                        new CountDownLatch(1).await();
                        return null;
                      })
                      .onScopeExitCancelAndDiscard());
              // Slow strand registered first; fast failing strand registered second.
              slowRef.set(
                  launch(() -> {
                    slowStarted.countDown();
                    try {
                      new CountDownLatch(1).await();
                    } catch (InterruptedException e) {
                      slowInterrupted.countDown();
                      throw e;
                    }
                  }));
              launch(() -> {
                assertThat(slowStarted.await(10, SECONDS)).isTrue();
                assertThat(discardStarted.await(10, SECONDS)).isTrue();
                throw fastBoom;
              });
              return null;
            });

    ExecutionException ex = assertThrows(ExecutionException.class, () -> future.get(10, SECONDS));
    assertThat(ex).hasCauseThat().isSameInstanceAs(fastBoom);
    assertThat(slowInterrupted.getCount()).isEqualTo(0);
    assertThat(slowRef.get().state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
    assertThat(discardRef.get().state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
    assertThat(escalations).isEmpty();
  }

  @Test
  public void normalExit_awaitAndReport_alreadyTerminalFailuresTieBreakInAssignmentOrder()
      throws Exception {
    IOException firstBoom = new IOException("first");
    IOException secondBoom = new IOException("second");
    CountDownLatch s1Done = new CountDownLatch(1);
    CountDownLatch s2Done = new CountDownLatch(1);

    StrandsFuture<Void> future =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              Strand<Integer> s1 =
                  async(() -> {
                    try {
                      throw firstBoom;
                    } finally {
                      s1Done.countDown();
                    }
                  });
              Strand<Integer> s2 =
                  async(() -> {
                    assertThat(s1Done.await(10, SECONDS)).isTrue();
                    try {
                      throw secondBoom;
                    } finally {
                      s2Done.countDown();
                    }
                  });
              assertThat(s2Done.await(10, SECONDS)).isTrue();
              awaitTerminalWithoutDelivering(s1);
              awaitTerminalWithoutDelivering(s2);
              assertThat(s1.state()).isEqualTo(Strand.State.FAILED);
              assertThat(s2.state()).isEqualTo(Strand.State.FAILED);
              // s1 failed strictly before s2, yet assigning s2 first puts s2 ahead of s1!
              s2.onScopeExitAwaitAndReport();
              s1.onScopeExitAwaitAndReport();
              return null;
            });

    ExecutionException ex = assertThrows(ExecutionException.class, () -> future.get(10, SECONDS));
    assertThat(ex).hasCauseThat().isSameInstanceAs(secondBoom);
    // s1 remained undelivered when s2 failed Part 1.1, so s1's failure is attached as suppressed!
    assertThat(ex.getCause().getSuppressed()).asList().containsExactly(firstBoom);
    assertThat(escalations).isEmpty();
  }

  @Test
  public void normalExit_cancelAndDiscard_runsBeforeScopeShutdownSoStateIsCancelled()
      throws Exception {
    AtomicReference<Strand<Integer>> cancelledRef = new AtomicReference<>();
    AtomicReference<Strand<Integer>> unassignedRef = new AtomicReference<>();

    StrandsFuture<String> future =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              CountDownLatch started = new CountDownLatch(2);
              Strand<Integer> discard =
                  async(() -> {
                    started.countDown();
                    new CountDownLatch(1).await();
                    return 1;
                  });
              discard.onScopeExitCancelAndDiscard();
              cancelledRef.set(discard);

              Strand<Integer> unassigned =
                  async(() -> {
                    started.countDown();
                    new CountDownLatch(1).await();
                    return 2;
                  });
              unassignedRef.set(unassigned);

              assertThat(started.await(10, SECONDS)).isTrue();
              return "normal-value";
            });

    assertThat(future.get(10, SECONDS)).isEqualTo("normal-value");
    assertThat(cancelledRef.get().state()).isEqualTo(Strand.State.CANCELLED);
    assertThat(unassignedRef.get().state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);

    // One aggregated UndeliveredStrandOutcomeException for the single unassigned strand.
    assertThat(escalations).hasSize(1);
    assertThat(escalations.get(0).source()).isEqualTo(UnhandledSource.UNDELIVERED_STRAND_OUTCOME);
    assertThat(escalations.get(0).cause()).isInstanceOf(UndeliveredStrandOutcomeException.class);
    // Bare SCOPE_SHUTDOWN cause is NOT attached as suppressed.
    assertThat(escalations.get(0).cause().getSuppressed()).isEmpty();
  }

  @Test
  public void normalExit_multipleUndeliveredUnassignedStrands_singleAggregatedEscalation()
      throws Exception {
    IOException boom1 = new IOException("boom1");
    IOException boom2 = new IOException("boom2");
    CountDownLatch done = new CountDownLatch(2);

    StrandsFuture<String> future =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              var _ =
                  async(() -> {
                    try {
                      throw boom1;
                    } finally {
                      done.countDown();
                    }
                  });
              var _ =
                  async(() -> {
                    try {
                      throw boom2;
                    } finally {
                      done.countDown();
                    }
                  });
              assertThat(done.await(10, SECONDS)).isTrue();
              return "ok";
            });

    assertThat(future.get(10, SECONDS)).isEqualTo("ok");
    assertThat(escalations).hasSize(1);
    assertThat(escalations.get(0).source()).isEqualTo(UnhandledSource.UNDELIVERED_STRAND_OUTCOME);
    assertThat(escalations.get(0).cause()).isInstanceOf(UndeliveredStrandOutcomeException.class);
    assertThat(escalations.get(0).cause().getSuppressed()).asList().containsExactly(boom1, boom2);
  }

  @Test
  @SuppressWarnings("Finally") // Intentionally throws from finally to test cleanup escalation.
  public void normalExit_cancelAndDiscardCleanupFailure_escalatesIndividuallyAlongsideUnassigned()
      throws Exception {
    IOException cleanupBoom1 = new IOException("cleanup boom 1");
    IOException cleanupBoom2 = new IOException("cleanup boom 2");
    CountDownLatch started = new CountDownLatch(3);

    StrandsFuture<String> future =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              Strand<Integer> s1 =
                  async(() -> {
                    started.countDown();
                    try {
                      new CountDownLatch(1).await();
                      return 1;
                    } finally {
                      throw cleanupBoom1;
                    }
                  });
              s1.onScopeExitCancelAndDiscard();

              Strand<Integer> s2 =
                  async(() -> {
                    started.countDown();
                    try {
                      new CountDownLatch(1).await();
                      return 2;
                    } finally {
                      throw cleanupBoom2;
                    }
                  });
              s2.onScopeExitCancelAndDiscard();

              // Undelivered Unassigned SUCCEEDED strand also escalates separately on normal exit.
              var _ =
                  async(() -> {
                    started.countDown();
                    return 3;
                  });
              // Undelivered Cancel-and-Discard FAILED strand is discarded silently on normal exit.
              Strand<Integer> discardFailed =
                  Strands.<Integer>async(() -> {
                        throw new IOException("discarded-primary-failure");
                      })
                      .onScopeExitCancelAndDiscard();
              awaitTerminalWithoutDelivering(discardFailed);

              assertThat(started.await(10, SECONDS)).isTrue();
              return "ok";
            });

    assertThat(future.get(10, SECONDS)).isEqualTo("ok");
    // 1 aggregated UndeliveredStrandOutcomeException + 2 individual cleanup escalations.
    assertThat(escalations).hasSize(3);
    long unassignedCount =
        escalations.stream()
            .filter(e -> e.source() == UnhandledSource.UNDELIVERED_STRAND_OUTCOME)
            .count();
    List<Throwable> cleanupCauses =
        escalations.stream()
            .filter(e -> e.source() == UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE)
            .map(Escalation::cause)
            .toList();
    assertThat(unassignedCount).isEqualTo(1);
    assertThat(cleanupCauses).containsExactly(cleanupBoom1, cleanupBoom2);
  }

  @Test
  @SuppressWarnings("Finally") // Intentionally throws from finally to test cleanup attachment.
  public void exceptionalExit_attachesUndeliveredReportableFailuresWithoutEscalating() {
    IllegalStateException primary = new IllegalStateException("primary");
    IOException unassignedFail = new IOException("unassigned-fail");
    IOException discardPrimaryFail = new IOException("discard-primary-ignored");
    IOException discardCleanupFail = new IOException("discard-cleanup-reported");
    CountDownLatch ready = new CountDownLatch(3);
    AtomicReference<@Nullable Strand<Integer>> discardedCleanupRef = new AtomicReference<>();

    StrandsFuture<Void> future =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              var _ =
                  async(() -> {
                    try {
                      throw unassignedFail;
                    } finally {
                      ready.countDown();
                    }
                  });
              Strand<Integer> discardedFailed =
                  async(() -> {
                    try {
                      throw discardPrimaryFail;
                    } finally {
                      ready.countDown();
                    }
                  });
              discardedFailed.onScopeExitCancelAndDiscard();

              Strand<Integer> discardedCleanup =
                  async(() -> {
                    ready.countDown();
                    try {
                      new CountDownLatch(1).await();
                      return 1;
                    } finally {
                      throw discardCleanupFail;
                    }
                  });
              discardedCleanup.onScopeExitCancelAndDiscard();
              discardedCleanupRef.set(discardedCleanup);

              assertThat(ready.await(10, SECONDS)).isTrue();
              throw primary;
            });

    ExecutionException ex = assertThrows(ExecutionException.class, () -> future.get(10, SECONDS));
    assertThat(ex).hasCauseThat().isSameInstanceAs(primary);
    // On exceptional exit, Part 1.2 uses SCOPE_SHUTDOWN (not CANCELLED) on Cancel-and-Discard!
    assertThat(discardedCleanupRef.get().state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
    // unassignedFail and discardCleanupFail are attached; discardPrimaryFail is discarded!
    assertThat(primary.getSuppressed())
        .asList()
        .containsExactly(unassignedFail, discardCleanupFail);
    assertThat(escalations).isEmpty();
  }

  @Test
  @SuppressWarnings("Finally") // Intentionally throws from finally to test cleanup retention.
  public void part2DispositionAndRetention_cleanupRetentionTimedOutAndUnwindingDelivery()
      throws Exception {
    IOException cancelCleanupBoom = new IOException("pre-exit-cancel-cleanup");
    IOException timedOutCleanupBoom = new IOException("timed-out-cleanup");
    IOException unwindingDeliveredBoom = new IOException("delivered-during-shutdown");

    // 1. Pre-exit cancelled strand with cleanup failure stays retained until delivered; clean
    // Cancel-and-Discard SUCCEEDED/FAILED strands release immediately; undelivered TIMED_OUT with
    // cleanup failure escalates; child unwinding in Part 1.3 delivering a failed sibling suppresses
    // Part 2 escalation on normal exit.
    Strands.concurrent(
            recordingEnv(),
            () -> {
              Scope current = Scope.current();

              Strand<Integer> cleanDiscardOk = async(() -> 1).onScopeExitCancelAndDiscard();
              awaitTerminalWithoutDelivering(cleanDiscardOk);
              Strand<Integer> cleanDiscardFail =
                  Strands.<Integer>async(() -> {
                        throw new IOException("discarded");
                      })
                      .onScopeExitCancelAndDiscard();
              awaitTerminalWithoutDelivering(cleanDiscardFail);
              assertThat(current.trackedOwnedStrandCount()).isEqualTo(0);

              CountDownLatch cancelTargetStarted = new CountDownLatch(1);
              Strand<Integer> cancelWithCleanup =
                  async(() -> {
                    cancelTargetStarted.countDown();
                    try {
                      new CountDownLatch(1).await();
                      return 1;
                    } finally {
                      throw cancelCleanupBoom;
                    }
                  });
              assertThat(cancelTargetStarted.await(10, SECONDS)).isTrue();
              cancelWithCleanup.cancel();
              awaitTerminalWithoutDelivering(cancelWithCleanup);
              // Must remain retained while undelivered because it carries a cleanup failure!
              assertThat(current.trackedOwnedStrandCount()).isEqualTo(1);
              // Delivering releases it immediately.
              assertThat(cancelWithCleanup.awaitResult().failure().getSuppressed())
                  .asList()
                  .containsExactly(cancelCleanupBoom);
              assertThat(current.trackedOwnedStrandCount()).isEqualTo(0);

              // Undelivered TIMED_OUT strand with cleanup failure escalates at Scope exit.
              CountDownLatch timeoutTargetStarted = new CountDownLatch(1);
              Strand<Integer> timedOutWithCleanup =
                  async(() -> {
                    timeoutTargetStarted.countDown();
                    try {
                      new CountDownLatch(1).await();
                      return 1;
                    } finally {
                      throw timedOutCleanupBoom;
                    }
                  });
              assertThat(timeoutTargetStarted.await(10, SECONDS)).isTrue();
              assertThat(timedOutWithCleanup.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
              awaitTerminalWithoutDelivering(timedOutWithCleanup);
              assertThat(timedOutWithCleanup.state()).isEqualTo(Strand.State.TIMED_OUT);
              assertThat(current.trackedOwnedStrandCount()).isEqualTo(1);

              // Failed sibling left undelivered until Part 1.3, when a cancelling child's finally
              // observes it: Part 2 must see isOutcomeDelivered() == true and skip escalation.
              Strand<Integer> failedSibling =
                  Strands.<Integer>async(() -> {
                    throw unwindingDeliveredBoom;
                  });
              awaitTerminalWithoutDelivering(failedSibling);
              CountDownLatch observerStarted = new CountDownLatch(1);
              var _ =
                  async(() -> {
                        observerStarted.countDown();
                        try {
                          new CountDownLatch(1).await();
                          return 0;
                        } finally {
                          assertThat(failedSibling.observeResultNow()).isPresent();
                        }
                      })
                      .onScopeExitCancelAndDiscard();
              assertThat(observerStarted.await(10, SECONDS)).isTrue();
              return null;
            })
        .get(10, SECONDS);

    assertThat(escalations).hasSize(1);
    assertThat(escalations.get(0).source())
        .isEqualTo(UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE);
    assertThat(escalations.get(0).cause()).isSameInstanceAs(timedOutCleanupBoom);
    escalations.clear();

    // 2. Exceptional exit: child unwinding in Part 1.3 delivers failed sibling so Part 2 skips
    // attaching it onto primary.
    IllegalStateException primary = new IllegalStateException("primary-ex");
    StrandsFuture<Void> exFuture =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              Strand<Integer> failedSibling =
                  Strands.<Integer>async(() -> {
                    throw unwindingDeliveredBoom;
                  });
              awaitTerminalWithoutDelivering(failedSibling);
              CountDownLatch observerStarted = new CountDownLatch(1);
              var _ =
                  async(() -> {
                        observerStarted.countDown();
                        try {
                          new CountDownLatch(1).await();
                          return 0;
                        } finally {
                          assertThat(failedSibling.observeResultNow()).isPresent();
                        }
                      })
                      .onScopeExitCancelAndDiscard();
              assertThat(observerStarted.await(10, SECONDS)).isTrue();
              throw primary;
            });
    ExecutionException ex = assertThrows(ExecutionException.class, () -> exFuture.get(10, SECONDS));
    assertThat(ex).hasCauseThat().isSameInstanceAs(primary);
    assertThat(primary.getSuppressed()).isEmpty();
    assertThat(escalations).isEmpty();
  }

  @Test
  public void scopeShutdown_stopsUninterruptibleRunningStrandAsScopeShutdown() throws Exception {
    AtomicReference<Strand<Integer>> ref = new AtomicReference<>();

    StrandsFuture<Void> future =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              CountDownLatch started = new CountDownLatch(1);
              Strand<Integer> stubborn =
                  async(() -> {
                    started.countDown();
                    try {
                      new CountDownLatch(1).await();
                    } catch (InterruptedException ignored) {
                      // Even if body swallows interrupt and returns normally, Scope Shutdown
                      // already transitioned it to CANCELLING(SCOPE_SHUTDOWN)!
                    }
                    return 999;
                  });
              ref.set(stubborn);
              assertThat(started.await(10, SECONDS)).isTrue();
              return null;
            });

    future.get(10, SECONDS);
    assertThat(ref.get().state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
    assertThat(escalations).hasSize(1);
    assertThat(escalations.get(0).source()).isEqualTo(UnhandledSource.UNDELIVERED_STRAND_OUTCOME);
  }

  @Test
  public void boundedRetention_deliveredAndCleanCancelDiscardStrandsReleasedFromOwningScope()
      throws Exception {
    Strands.concurrent(
            recordingEnv(),
            () -> {
              Scope current = Scope.current();
              for (int i = 0; i < 100; i++) {
                Strand<Integer> delivered = async(() -> 1);
                assertThat(delivered.await()).isEqualTo(1);
              }
              Strand<Integer> cancelledClean = async(() -> 2);
              cancelledClean.cancel();
              awaitTerminalWithoutDelivering(cancelledClean);
              // All 101 terminal strands (100 delivered + 1 clean Cancel-and-Discard) were
              // unregistered from owningScope immediately upon completion!
              assertThat(current.trackedOwnedStrandCount()).isEqualTo(0);
              assertThat(current.trackedAwaitAndReportCount()).isEqualTo(0);

              // Bounded retention for Strands.launch() (Await and Report): both delivered and
              // cancelled launch() strands must be removed from ownedStrands AND awaitAndReportSet!
              for (int i = 0; i < 100; i++) {
                Strand<Void> launchedDelivered = launch(() -> {});
                launchedDelivered.await();
              }
              for (int i = 0; i < 100; i++) {
                Strand<Void> launchedCancelled = launch(() -> {});
                launchedCancelled.cancel();
                awaitTerminalWithoutDelivering(launchedCancelled);
              }
              assertThat(current.trackedOwnedStrandCount()).isEqualTo(0);
              assertThat(current.trackedAwaitAndReportCount()).isEqualTo(0);
              return null;
            })
        .get(10, SECONDS);
    assertThat(escalations).isEmpty();
  }

  @Test
  public void normalExit_part11OwnerInterrupted_discardsPrimaryValueRestoresBitAndWrapsIe()
      throws Exception {
    CountDownLatch childStarted = new CountDownLatch(1);
    CountDownLatch childInterrupted = new CountDownLatch(1);
    AtomicReference<Boolean> interruptBitRestored = new AtomicReference<>();

    StrandsFuture<Void> future =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              FailedTaskException caught =
                  assertThrows(
                      FailedTaskException.class,
                      () ->
                          scope(() -> {
                            launch(() -> {
                              childStarted.countDown();
                              try {
                                new CountDownLatch(1).await();
                              } catch (InterruptedException e) {
                                childInterrupted.countDown();
                                throw e;
                              }
                            });
                            assertThat(childStarted.await(10, SECONDS)).isTrue();
                            // Interrupt the owner thread right before returning a normal value;
                            // Part 1.1 awaits the still-running launch() strand, detects owner
                            // interruption, discards "primary-value", restores interrupt bit,
                            // and wraps InterruptedException in FailedTaskException!
                            Thread.currentThread().interrupt();
                            return "primary-value";
                          }));
              assertThat(caught).hasCauseThat().isInstanceOf(InterruptedException.class);
              interruptBitRestored.set(Thread.interrupted());
              return null;
            });

    future.get(10, SECONDS);
    assertThat(interruptBitRestored.get()).isTrue();
    assertThat(childInterrupted.getCount()).isEqualTo(0);
    assertThat(escalations).isEmpty();

    // Pre-interrupted exit with already-terminal Await-and-Report strands does NOT check caller
    // interruption (fast path per [CORE-FAIL-2]): preserves both the terminal failure/value and
    // the caller's pre-existing interrupt bit.
    IOException alreadyFailedBoom = new IOException("already-terminal-boom");
    AtomicBoolean failedPathPreservedInterrupt = new AtomicBoolean(false);
    AtomicBoolean succeededPathPreservedInterrupt = new AtomicBoolean(false);
    Strands.concurrent(
            recordingEnv(),
            () -> {
              FailedTaskException fte =
                  assertThrows(
                      FailedTaskException.class,
                      () ->
                          scope(() -> {
                            Strand<Void> failed =
                                Strands.<Void>async(() -> {
                                      throw alreadyFailedBoom;
                                    })
                                    .onScopeExitAwaitAndReport();
                            awaitTerminalWithoutDelivering(failed);
                            Thread.currentThread().interrupt();
                            return "ignored";
                          }));
              assertThat(fte).hasCauseThat().isSameInstanceAs(alreadyFailedBoom);
              failedPathPreservedInterrupt.set(Thread.interrupted());

              String okVal =
                  scope(() -> {
                    Strand<Void> succeeded = launch(() -> {});
                    awaitTerminalWithoutDelivering(succeeded);
                    Thread.currentThread().interrupt();
                    return "already-terminal-ok";
                  });
              assertThat(okVal).isEqualTo("already-terminal-ok");
              succeededPathPreservedInterrupt.set(Thread.interrupted());
              return null;
            })
        .get(10, SECONDS);
    assertThat(failedPathPreservedInterrupt.get()).isTrue();
    assertThat(succeededPathPreservedInterrupt.get()).isTrue();
    assertThat(escalations).isEmpty();
  }

  @Test
  public void boundedRetention_unawaitedSucceededLaunchStrands_releasedImmediately()
      throws Exception {
    Strands.concurrent(
            recordingEnv(),
            () -> {
              Scope current = Scope.current();
              List<Strand<Void>> launched = new ArrayList<>();
              for (int i = 0; i < 100; i++) {
                // Deliberately never await or observe the launched strand.
                launched.add(launch(() -> {}));
              }
              for (Strand<Void> s : launched) {
                awaitTerminalWithoutDelivering(s);
              }
              assertThat(current.trackedOwnedStrandCount()).isEqualTo(0);
              assertThat(current.trackedAwaitAndReportCount()).isEqualTo(0);

              // Also verify post-completion promotion to Await and Report on a SUCCEEDED strand
              // releases it immediately without retaining it in ownedStrands or awaitAndReportSet.
              Strand<Integer> promoted = async(() -> 42);
              awaitTerminalWithoutDelivering(promoted);
              assertThat(promoted.state()).isEqualTo(Strand.State.SUCCEEDED);
              promoted.onScopeExitAwaitAndReport();
              assertThat(current.trackedOwnedStrandCount()).isEqualTo(0);
              assertThat(current.trackedAwaitAndReportCount()).isEqualTo(0);
              return null;
            })
        .get(10, SECONDS);
    assertThat(escalations).isEmpty();
  }

  @Test
  public void normalExit_cancelAndDiscardRunsAfterShuttingDown_rejectsListenerMutations()
      throws Exception {
    AtomicReference<Strand<String>> bridgedRef = new AtomicReference<>();
    AtomicReference<Boolean> listenerRan = new AtomicReference<>(false);
    AtomicReference<@Nullable IllegalStateException> launchExRef = new AtomicReference<>();
    AtomicReference<@Nullable IllegalStateException> scopeExRef = new AtomicReference<>();
    AtomicReference<@Nullable IllegalStateException> awaitReportExRef = new AtomicReference<>();
    AtomicReference<@Nullable IllegalStateException> cancelDiscardExRef = new AtomicReference<>();

    String result =
        Strands.concurrent(
                recordingEnv(),
                () ->
                    scope(() -> {
                      // Leave sibling UNASSIGNED (delivered so no undelivered escalation) so both
                      // onScopeExitAwaitAndReport() and onScopeExitCancelAndDiscard() would succeed
                      // if the Scope were still Open.
                      Strand<String> sibling = async(() -> "sibling");
                      assertThat(sibling.await()).isEqualTo("sibling");

                      SettableFuture<String> future = SettableFuture.create();
                      Strand<String> bridged = toStrand(future).onScopeExitCancelAndDiscard();
                      bridgedRef.set(bridged);
                      future.addListener(
                          () -> {
                            listenerRan.set(true);
                            // Scope must already be Shutting Down before Cancel-and-Discard
                            // cancellation runs, so neither new launches, child scopes, nor
                            // policy mutations can sneak in after awaitAndReportAll().
                            launchExRef.set(
                                captureIllegalState(() -> {
                                  var _ = launch(() -> {});
                                }));
                            scopeExRef.set(
                                captureIllegalState(() -> {
                                  var _ = scope(() -> 1);
                                }));
                            awaitReportExRef.set(
                                captureIllegalState(sibling::onScopeExitAwaitAndReport));
                            cancelDiscardExRef.set(
                                captureIllegalState(sibling::onScopeExitCancelAndDiscard));
                          },
                          directExecutor());
                      return "ok";
                    }))
            .get(10, SECONDS);

    assertThat(result).isEqualTo("ok");
    assertThat(listenerRan.get()).isTrue();
    assertThat(launchExRef.get()).hasMessageThat().contains("shutting down");
    assertThat(scopeExRef.get()).hasMessageThat().contains("shutting down");
    assertThat(awaitReportExRef.get()).hasMessageThat().contains("Open Scope");
    assertThat(cancelDiscardExRef.get()).hasMessageThat().contains("Open Scope");
    assertThat(bridgedRef.get().state()).isEqualTo(Strand.State.CANCELLED);
    assertThat(escalations).isEmpty();
  }

  @Test
  public void boundedComposer_immediateFastPaths_markCandidatesDeliveredWithoutEscalation()
      throws Exception {
    IOException boom = new IOException("immediate-boom");
    Strands.concurrent(
            recordingEnv(),
            () -> {
              // allSuccessful immediate success fast path
              Strand<Integer> ok1 = toStrand(Futures.immediateFuture(1));
              Strand<Integer> ok2 = toStrand(Futures.immediateFuture(2));
              assertThat(compose(ok1, ok2).allSuccessful().await()).containsExactly(1, 2).inOrder();

              // allCompleted immediate mixed fast path
              Strand<Integer> ok3 = toStrand(Futures.immediateFuture(3));
              Strand<Integer> fail3 = toStrand(Futures.immediateFailedFuture(boom));
              assertThat(compose(ok3, fail3).allCompleted().await())
                  .containsExactly(Result.ofValue(3), Result.ofFailure(boom))
                  .inOrder();

              // firstSuccessful immediate winner fast path
              Strand<Integer> ok4 = toStrand(Futures.immediateFuture(4));
              Strand<Integer> ok5 = toStrand(Futures.immediateFuture(5));
              assertThat(compose(ok4, ok5).firstSuccessful().await()).isEqualTo(4);

              // allSuccessful immediate failure fast path
              Strand<Integer> fail6 = toStrand(Futures.immediateFailedFuture(boom));
              Strand<Integer> ok6 = toStrand(Futures.immediateFuture(6));
              assertThat(compose(fail6, ok6).allSuccessful().awaitResult().failure())
                  .isSameInstanceAs(boom);
              return null;
            })
        .get(10, SECONDS);

    assertThat(escalations).isEmpty();
  }

  @Test
  public void boundedRetention_nestedShieldThroughCancelAndDiscard_deliversRootTargetOnScopeExit()
      throws Exception {
    Strands.concurrent(
            recordingEnv(),
            () -> {
              // Root Unassigned Strand in outer scope P:
              Strand<String> root = async(() -> "ok");
              var _ =
                  scope(() -> {
                    // Intermediate Cancel-and-Discard shield in S1 (no S1 exit obligation once
                    // SUCCEEDED):
                    Strand<String> innerShield = shield(root).onScopeExitCancelAndDiscard();
                    var _ =
                        scope(() -> {
                          // Outer Await-and-Report shield in S2 must stay tracked until S2
                          // normal exit so delivery propagates outerShield -> innerShield
                          // -> root ([CORE-SCOPE-2], [CORE-STRAND-5]):
                          Strand<String> outerShield =
                              shield(innerShield).onScopeExitAwaitAndReport();
                          awaitTerminalWithoutDelivering(outerShield);
                          assertThat(outerShield.state()).isEqualTo(Strand.State.SUCCEEDED);
                          assertThat(Scope.current().trackedOwnedStrandCount()).isEqualTo(1);
                          return null;
                        });
                    return null;
                  });
              return null;
            })
        .get(10, SECONDS);
    assertThat(escalations).isEmpty();
  }

  @Test
  public void
      boundedRetention_bridgedFutureCancelledMidScopeWithCancelHookFailure_retainsAndEscalates()
          throws Exception {
    RuntimeException cancelHookBoom = new RuntimeException("bridged-cancel-hook-boom");
    AbstractFuture<String> throwingCancelFuture =
        new AbstractFuture<String>() {
          @Override
          public boolean cancel(boolean mayInterruptIfRunning) {
            throw cancelHookBoom;
          }
        };

    Strands.concurrent(
            recordingEnv(),
            () -> {
              Strand<String> bridged = toStrand(throwingCancelFuture);
              bridged.cancel();
              awaitTerminalWithoutDelivering(bridged);
              assertThat(bridged.state()).isEqualTo(Strand.State.CANCELLED);
              // Must remain tracked while Open because cancel() threw a stop-cleanup failure.
              assertThat(Scope.current().trackedOwnedStrandCount()).isEqualTo(1);
              return null;
            })
        .get(10, SECONDS);

    assertThat(escalations).hasSize(1);
    assertThat(escalations.get(0).source())
        .isEqualTo(UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE);
    assertThat(escalations.get(0).cause()).isSameInstanceAs(cancelHookBoom);
  }

  private Environment recordingEnv() {
    return Environment.configureOverlay()
        .unhandledExceptionHandler(
            (source, cause) -> escalations.add(new Escalation(source, cause)))
        .overlay(Environment.defaultEnvironment());
  }

  private static void awaitTerminalWithoutDelivering(Strand<?> strand) {
    ((AbstractStrand<?>) strand).awaitTerminalUninterruptibly();
  }

  private static void awaitThreadWaiting(@Nullable Thread thread) {
    assertThat(thread).isNotNull();
    long deadline = System.nanoTime() + SECONDS.toNanos(5);
    while (thread.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
      Thread.onSpinWait();
    }
    assertThat(thread.getState()).isEqualTo(Thread.State.WAITING);
  }

  private static @Nullable IllegalStateException captureIllegalState(Runnable action) {
    try {
      action.run();
      return null;
    } catch (IllegalStateException expected) {
      return expected;
    }
  }
}
