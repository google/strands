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
import static com.google.async.strands.Strands.toStrand;
import static com.google.common.truth.Truth.assertThat;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import com.google.async.strands.Environment.UnhandledSource;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.SettableFuture;
import com.google.common.util.concurrent.Uninterruptibles;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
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
                    IllegalStateException awaitEx =
                        assertThrows(IllegalStateException.class, s::onScopeExitAwaitAndReport);
                    assertThat(awaitEx).hasMessageThat().contains("exact Owning Scope");
                    IllegalStateException cancelEx =
                        assertThrows(IllegalStateException.class, s::onScopeExitCancelAndDiscard);
                    assertThat(cancelEx).hasMessageThat().contains("exact Owning Scope");
                    return null;
                  });

              // Advance monotonically Await and Report -> Cancel and Discard
              assertThat(s.onScopeExitCancelAndDiscard()).isSameInstanceAs(s);
              assertThat(s.onScopeExitCancelAndDiscard()).isSameInstanceAs(s);

              // Backwards Cancel and Discard -> Await and Report is rejected
              IllegalStateException backwardsEx =
                  assertThrows(IllegalStateException.class, s::onScopeExitAwaitAndReport);
              assertThat(backwardsEx).hasMessageThat().contains("Cancel and Discard");

              // Demoting a non-terminal Await-and-Report strand removes it from awaitAndReportSet
              // immediately before yielding the permit (Scope.assignCancelAndDiscard).
              Strand<Void> nonTerminalLaunch = launch(() -> new CountDownLatch(1).await());
              assertThat(Scope.current().trackedAwaitAndReportCount()).isEqualTo(1);
              assertThat(nonTerminalLaunch.onScopeExitCancelAndDiscard())
                  .isSameInstanceAs(nonTerminalLaunch);
              assertThat(Scope.current().trackedAwaitAndReportCount()).isEqualTo(0);

              // Implicit Cancel and Discard from cancel() or expiring observeResultCancellingAfter
              // also rejects subsequent Await and Report.
              Strand<Integer> cancelled = async(() -> 2);
              cancelled.cancel();
              IllegalStateException afterCancelEx =
                  assertThrows(IllegalStateException.class, cancelled::onScopeExitAwaitAndReport);
              assertThat(afterCancelEx).hasMessageThat().contains("Cancel and Discard");

              Strand<Integer> timedOut =
                  async(() -> {
                    new CountDownLatch(1).await();
                    return 3;
                  });
              assertThat(timedOut.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
              IllegalStateException afterTimeoutEx =
                  assertThrows(IllegalStateException.class, timedOut::onScopeExitAwaitAndReport);
              assertThat(afterTimeoutEx).hasMessageThat().contains("Cancel and Discard");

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
    IllegalStateException outsideAwait =
        assertThrows(IllegalStateException.class, outer::onScopeExitAwaitAndReport);
    assertThat(outsideAwait).hasMessageThat().contains("No Strands scope available");
    IllegalStateException outsideCancel =
        assertThrows(IllegalStateException.class, outer::onScopeExitCancelAndDiscard);
    assertThat(outsideCancel).hasMessageThat().contains("No Strands scope available");

    // Foreign open scope also rejects policy assignment on a strand owned by another tree.
    Strands.concurrent(
            recordingEnv(),
            () -> {
              IllegalStateException foreignAwait =
                  assertThrows(IllegalStateException.class, outer::onScopeExitAwaitAndReport);
              assertThat(foreignAwait).hasMessageThat().contains("exact Owning Scope");
              IllegalStateException foreignCancel =
                  assertThrows(IllegalStateException.class, outer::onScopeExitCancelAndDiscard);
              assertThat(foreignCancel).hasMessageThat().contains("exact Owning Scope");
              return null;
            })
        .get(10, SECONDS);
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
                    // Part 1.1 does not interrupt Await-and-Report strands and permits further
                    // suspension while running strictly before Part 1.2 cancels Cancel-and-Discard.
                    assertThat(Thread.currentThread().isInterrupted()).isFalse();
                    LockSupport.parkNanos(1);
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
    try (ParkedInPart11 parked = new ParkedInPart11("pruned-by-cancel", scope -> {})) {
      parked.blockedStrand().cancel();
      assertThat(parked.future().get(10, SECONDS)).isEqualTo("pruned-by-cancel");
      assertThat(parked.blockedStrand().state()).isEqualTo(Strand.State.CANCELLED);
    }
    assertThat(escalations).isEmpty();

    // 2a. Mid-wait delivery pruning: sibling delivers a failing launch() while owner is in Part 1.1
    // so Scope exits normally with its primary return value.
    CountDownLatch failingStarted = new CountDownLatch(1);
    CountDownLatch triggerFail = new CountDownLatch(1);
    CountDownLatch s2AboutToAwait = new CountDownLatch(1);
    CountDownLatch bodyExiting2 = new CountDownLatch(1);
    AtomicReference<@Nullable Thread> rootVtRef2 = new AtomicReference<>();
    IOException deliveredBoom = new IOException("delivered-mid-wait");
    StrandsFuture<String> deliveryPruned =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              rootVtRef2.set(Thread.currentThread());
              Strand<Void> failing =
                  launch(() -> {
                    failingStarted.countDown();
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
              assertThat(failingStarted.await(10, SECONDS)).isTrue();
              assertThat(s2AboutToAwait.await(10, SECONDS)).isTrue();
              bodyExiting2.countDown();
              return "pruned-by-delivery";
            });
    try {
      assertThat(bodyExiting2.await(10, SECONDS)).isTrue();
      awaitThreadWaiting(rootVtRef2.get());
    } finally {
      triggerFail.countDown();
    }
    assertThat(deliveryPruned.get(10, SECONDS)).isEqualTo("pruned-by-delivery");
    assertThat(escalations).isEmpty();

    // 2b. Deterministic Scope.deliverIfAwaited policy check: a FIFO listener registered before
    // Part 1.1 advances a failing launch() strand to CANCEL_AND_DISCARD (without delivering it)
    // before Part 1.1 drains completedOrder, so deliverIfAwaited must skip it and exit normally.
    CountDownLatch fifoFailStarted = new CountDownLatch(1);
    CountDownLatch triggerFifoFail = new CountDownLatch(1);
    CountDownLatch bodyExiting2b = new CountDownLatch(1);
    AtomicReference<@Nullable Thread> rootVtRef2b = new AtomicReference<>();
    StrandsFuture<String> policyPruned =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              rootVtRef2b.set(Thread.currentThread());
              AbstractStrand<Void> failing =
                  (AbstractStrand<Void>)
                      launch(() -> {
                        fifoFailStarted.countDown();
                        assertThat(triggerFifoFail.await(10, SECONDS)).isTrue();
                        throw new IOException("discarded-before-part11-drain");
                      });
              // Registered before Part 1.1 listener: cancel() on already-FAILED strand sets policy
              // to CANCEL_AND_DISCARD without marking outcomeDelivered, before Part 1.1 wakes.
              assertThat(failing.registerListener(failing::cancel)).isNotNull();
              assertThat(fifoFailStarted.await(10, SECONDS)).isTrue();
              bodyExiting2b.countDown();
              return "pruned-by-policy";
            });
    try {
      assertThat(bodyExiting2b.await(10, SECONDS)).isTrue();
      awaitThreadWaiting(rootVtRef2b.get());
    } finally {
      triggerFifoFail.countDown();
    }
    assertThat(policyPruned.get(10, SECONDS)).isEqualTo("pruned-by-policy");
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
    // 1.1; only normalExitPruneQueue + unpark unblocks Part 1.1 so Part 1.2 cancels it.
    try (ParkedInPart11 parked = new ParkedInPart11("demoted-mid-wait", scope -> {})) {
      assertThat(
              parked
                  .scope()
                  .tryDispatchSlice(
                      () -> parked.blockedStrand().onScopeExitCancelAndDiscard(), null))
          .isTrue();
      assertThat(parked.future().get(10, SECONDS)).isEqualTo("demoted-mid-wait");
      assertThat(parked.blockedStrand().state()).isEqualTo(Strand.State.CANCELLED);
    }
    assertThat(escalations).isEmpty();

    // 5a. Deterministic unparkNormalExitWaiter() test for mid-wait promotion via
    // onScopeExitAwaitAndReport() while blockedStrand remains permanently blocked.
    IOException promotedBoom = new IOException("promoted-mid-wait-boom");
    AtomicReference<@Nullable Strand<Void>> failedUnassignedRef = new AtomicReference<>();
    try (ParkedInPart11 parked =
        new ParkedInPart11(
            "never",
            scope -> {
              Strand<Void> failedUnassigned =
                  Strands.<Void>async(() -> {
                    throw promotedBoom;
                  });
              awaitTerminalWithoutDelivering(failedUnassigned);
              failedUnassignedRef.set(failedUnassigned);
            })) {
      assertThat(
              parked
                  .scope()
                  .tryDispatchSlice(
                      () -> failedUnassignedRef.get().onScopeExitAwaitAndReport(), null))
          .isTrue();
      ExecutionException promotedEx =
          assertThrows(ExecutionException.class, () -> parked.future().get(10, SECONDS));
      assertThat(promotedEx).hasCauseThat().isSameInstanceAs(promotedBoom);
      assertThat(parked.blockedStrand().state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
    }
    assertThat(escalations).isEmpty();

    // 5b. Deterministic unparkNormalExitWaiter() test for dynamic failing launch() while
    // blockedStrand remains permanently blocked.
    IOException dynamicLaunchBoom = new IOException("dynamic-launch-boom");
    try (ParkedInPart11 parked = new ParkedInPart11("never", scope -> {})) {
      assertThat(
              parked
                  .scope()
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
          assertThrows(ExecutionException.class, () -> parked.future().get(10, SECONDS));
      assertThat(dynamicFailEx).hasCauseThat().isSameInstanceAs(dynamicLaunchBoom);
      assertThat(parked.blockedStrand().state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
    }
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
    IOException slowCleanupBoom = new IOException("slow-await-and-report-cleanup-boom");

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
              // Slow Await-and-Report strand registered first; its cleanup throw during Part 1.3
              // SCOPE_SHUTDOWN must attach as suppressed onto fastBoom.
              slowRef.set(
                  startBlockedStrandThrowingInFinally(slowCleanupBoom, slowStarted, slowInterrupted)
                      .onScopeExitAwaitAndReport());
              launch(() -> {
                assertThat(slowStarted.await(10, SECONDS)).isTrue();
                assertThat(discardStarted.await(10, SECONDS)).isTrue();
                throw fastBoom;
              });
              return null;
            });

    ExecutionException ex = assertThrows(ExecutionException.class, () -> future.get(10, SECONDS));
    assertThat(ex).hasCauseThat().isSameInstanceAs(fastBoom);
    assertThat(fastBoom.getSuppressed()).asList().containsExactly(slowCleanupBoom);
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
  public void normalExit_multipleUndeliveredUnassignedStrands_singleAggregatedEscalation()
      throws Exception {
    IOException boom1 = new IOException("boom1");
    IOException boom2 = new IOException("boom2");
    IOException unassignedCleanupBoom = new IOException("unassigned-shutdown-cleanup");
    CountDownLatch ready = new CountDownLatch(3);

    StrandsFuture<String> future =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              var _ =
                  async(() -> {
                    try {
                      throw boom1;
                    } finally {
                      ready.countDown();
                    }
                  });
              var _ =
                  async(() -> {
                    try {
                      throw boom2;
                    } finally {
                      ready.countDown();
                    }
                  });
              // Active UNASSIGNED strand throwing in finally during SCOPE_SHUTDOWN must also have
              // its cleanup failure collected onto the aggregated UndeliveredStrandOutcomeException
              // (AbstractStrand.collectReportableFailures SCOPE_SHUTDOWN branch).
              var _ = startBlockedStrandThrowingInFinally(unassignedCleanupBoom, ready, null);
              assertThat(ready.await(10, SECONDS)).isTrue();
              return "ok";
            });

    assertThat(future.get(10, SECONDS)).isEqualTo("ok");
    assertThat(escalations).hasSize(1);
    assertThat(escalations.get(0).source()).isEqualTo(UnhandledSource.UNDELIVERED_STRAND_OUTCOME);
    assertThat(escalations.get(0).cause()).isInstanceOf(UndeliveredStrandOutcomeException.class);
    assertThat(escalations.get(0).cause()).hasMessageThat().contains("3 strand(s)");
    assertThat(escalations.get(0).cause().getSuppressed())
        .asList()
        .containsExactly(boom1, boom2, unassignedCleanupBoom);
  }

  @Test
  public void normalExit_cancelAndDiscardCleanupFailure_escalatesIndividuallyAlongsideUnassigned()
      throws Exception {
    IOException cleanupBoom1 = new IOException("cleanup boom 1");
    IOException cleanupBoom2 = new IOException("cleanup boom 2");
    CountDownLatch started = new CountDownLatch(3);

    StrandsFuture<String> future =
        Strands.concurrent(
            recordingEnv(),
            () -> {
              startBlockedStrandThrowingInFinally(cleanupBoom1, started, null)
                  .onScopeExitCancelAndDiscard();
              startBlockedStrandThrowingInFinally(cleanupBoom2, started, null)
                  .onScopeExitCancelAndDiscard();

              // Undelivered Unassigned SUCCEEDED strand also escalates separately on normal exit.
              var _ =
                  async(() -> {
                    started.countDown();
                    return 3;
                  });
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
  public void exceptionalExit_attachesUndeliveredReportableFailuresWithoutEscalating() {
    IllegalStateException primary = new IllegalStateException("primary");
    IOException unassignedFail = new IOException("unassigned-fail");
    IOException unassignedCleanupFail = new IOException("unassigned-cleanup-reported");
    IOException launchedCleanupFail = new IOException("launched-cleanup-reported");
    IOException discardPrimaryFail = new IOException("discard-primary-ignored");
    IOException discardCleanupFail = new IOException("discard-cleanup-reported");
    CountDownLatch ready = new CountDownLatch(5);
    AtomicReference<@Nullable Strand<Void>> discardedCleanupRef = new AtomicReference<>();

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
              // Active UNASSIGNED and AWAIT_AND_REPORT strands throwing cleanup failures during
              // SCOPE_SHUTDOWN must both be collected onto primary.
              var _ = startBlockedStrandThrowingInFinally(unassignedCleanupFail, ready, null);
              var _ =
                  startBlockedStrandThrowingInFinally(launchedCleanupFail, ready, null)
                      .onScopeExitAwaitAndReport();
              Strand<Integer> discardedFailed =
                  async(() -> {
                    try {
                      throw discardPrimaryFail;
                    } finally {
                      ready.countDown();
                    }
                  });
              discardedFailed.onScopeExitCancelAndDiscard();

              Strand<Void> discardedCleanup =
                  startBlockedStrandThrowingInFinally(discardCleanupFail, ready, null)
                      .onScopeExitCancelAndDiscard();
              discardedCleanupRef.set(discardedCleanup);

              assertThat(ready.await(10, SECONDS)).isTrue();
              throw primary;
            });

    ExecutionException ex = assertThrows(ExecutionException.class, () -> future.get(10, SECONDS));
    assertThat(ex).hasCauseThat().isSameInstanceAs(primary);
    // On exceptional exit, Part 1.2 uses SCOPE_SHUTDOWN (not CANCELLED) on Cancel-and-Discard!
    assertThat(discardedCleanupRef.get().state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
    // unassignedFail and all three cleanup failures are attached; discardPrimaryFail is discarded!
    assertThat(primary.getSuppressed())
        .asList()
        .containsExactly(
            unassignedFail, unassignedCleanupFail, launchedCleanupFail, discardCleanupFail);
    assertThat(escalations).isEmpty();
  }

  @Test
  public void part2DispositionAndRetention_cleanupRetentionTimedOutAndUnwindingDelivery()
      throws Exception {
    IOException cancelCleanupBoom = new IOException("pre-exit-cancel-cleanup");
    IOException timedOutCleanupBoom = new IOException("timed-out-cleanup");
    IOException unwindingDeliveredBoom = new IOException("delivered-during-shutdown");

    // 1. Pre-exit cancelled strand with cleanup failure stays retained until delivered; clean
    // Cancel-and-Discard SUCCEEDED/FAILED/TIMED_OUT strands release immediately; undelivered
    // TIMED_OUT with cleanup failure escalates; child unwinding in Part 1.3 delivering a failed
    // sibling suppresses Part 2 escalation on normal exit.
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

              // Post-completion demotion of already-terminal UNASSIGNED SUCCEEDED/FAILED strands
              // via onScopeExitCancelAndDiscard() immediately releases them from ownedStrands.
              Strand<Integer> terminalUnassignedOk = async(() -> 11);
              awaitTerminalWithoutDelivering(terminalUnassignedOk);
              assertThat(current.trackedOwnedStrandCount()).isEqualTo(1);
              terminalUnassignedOk.onScopeExitCancelAndDiscard();
              assertThat(current.trackedOwnedStrandCount()).isEqualTo(0);

              Strand<Integer> terminalUnassignedFail =
                  Strands.<Integer>async(() -> {
                    throw new IOException("demoted-after-terminal");
                  });
              awaitTerminalWithoutDelivering(terminalUnassignedFail);
              assertThat(current.trackedOwnedStrandCount()).isEqualTo(1);
              terminalUnassignedFail.onScopeExitCancelAndDiscard();
              assertThat(current.trackedOwnedStrandCount()).isEqualTo(0);

              // Clean TIMED_OUT strand (no cleanup failure) releases immediately upon completion.
              Strand<Integer> cleanTimedOut =
                  async(() -> {
                    new CountDownLatch(1).await();
                    return 0;
                  });
              assertThat(cleanTimedOut.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
              awaitTerminalWithoutDelivering(cleanTimedOut);
              assertThat(cleanTimedOut.state()).isEqualTo(Strand.State.TIMED_OUT);
              assertThat(current.trackedOwnedStrandCount()).isEqualTo(0);

              CountDownLatch cancelTargetStarted = new CountDownLatch(1);
              Strand<Void> cancelWithCleanup =
                  startBlockedStrandThrowingInFinally(cancelCleanupBoom, cancelTargetStarted, null);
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
              Strand<Void> timedOutWithCleanup =
                  startBlockedStrandThrowingInFinally(
                      timedOutCleanupBoom, timeoutTargetStarted, null);
              assertThat(timeoutTargetStarted.await(10, SECONDS)).isTrue();
              assertThat(timedOutWithCleanup.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
              awaitTerminalWithoutDelivering(timedOutWithCleanup);
              assertThat(timedOutWithCleanup.state()).isEqualTo(Strand.State.TIMED_OUT);
              assertThat(current.trackedOwnedStrandCount()).isEqualTo(1);

              // Failed sibling left undelivered until Part 1.3, when a cancelling child's finally
              // observes it: Part 2 must see isOutcomeDelivered() == true and skip escalation.
              spawnFailedSiblingDeliveredDuringShutdown(unwindingDeliveredBoom);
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
              spawnFailedSiblingDeliveredDuringShutdown(unwindingDeliveredBoom);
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
    assertThat(escalations.get(0).cause()).isInstanceOf(UndeliveredStrandOutcomeException.class);
    assertThat(escalations.get(0).cause()).hasMessageThat().contains("1 strand(s)");
    // Bare SCOPE_SHUTDOWN cause is NOT attached as suppressed.
    assertThat(escalations.get(0).cause().getSuppressed()).isEmpty();
  }

  @Test
  public void boundedRetention_deliveredCancelledAndSucceededLaunchStrandsReleasedFromScope()
      throws Exception {
    Strands.concurrent(
            recordingEnv(),
            () -> {
              Scope current = Scope.current();
              for (int i = 0; i < 5; i++) {
                Strand<Integer> delivered = async(() -> 1);
                assertThat(delivered.await()).isEqualTo(1);
              }
              Strand<Integer> cancelledClean = async(() -> 2);
              cancelledClean.cancel();
              awaitTerminalWithoutDelivering(cancelledClean);
              assertThat(current.trackedOwnedStrandCount()).isEqualTo(0);
              assertThat(current.trackedAwaitAndReportCount()).isEqualTo(0);

              // Bounded retention for Strands.launch() (Await and Report): delivered, cancelled,
              // and unawaited SUCCEEDED launch() strands are all removed immediately.
              List<Strand<Void>> unawaitedLaunched = new ArrayList<>();
              for (int i = 0; i < 5; i++) {
                launch(() -> {}).await();
                Strand<Void> launchedCancelled = launch(() -> {});
                launchedCancelled.cancel();
                awaitTerminalWithoutDelivering(launchedCancelled);
                unawaitedLaunched.add(launch(() -> {}));
              }
              for (Strand<Void> s : unawaitedLaunched) {
                awaitTerminalWithoutDelivering(s);
              }
              assertThat(current.trackedOwnedStrandCount()).isEqualTo(0);
              assertThat(current.trackedAwaitAndReportCount()).isEqualTo(0);

              // Post-completion promotion to Await and Report on a SUCCEEDED strand also releases
              // it immediately without retaining it in ownedStrands or awaitAndReportSet.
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
  public void concurrentPolicyRace_externalCancelVsAwaitAndReportPromotionAndPublishTerminal()
      throws Exception {
    for (int round = 0; round < 50; round++) {
      escalations.clear();
      CyclicBarrier overlap = new CyclicBarrier(2);
      IOException boom = new IOException("race-boom-" + round);
      AtomicReference<@Nullable Strand<Integer>> strandRef = new AtomicReference<>();
      AtomicReference<@Nullable Throwable> externalErr = new AtomicReference<>();

      Thread externalCanceller =
          Thread.ofPlatform()
              .daemon(true)
              .start(() -> {
                try {
                  overlap.await(5, SECONDS);
                  Strand<Integer> s = strandRef.get();
                  assertThat(s).isNotNull();
                  s.cancel();
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  externalErr.compareAndSet(null, e);
                } catch (Throwable t) {
                  externalErr.compareAndSet(null, t);
                }
              });

      boolean scopeFinished = false;
      try {
        StrandsFuture<String> future =
            Strands.concurrent(
                recordingEnv(),
                () -> {
                  Strand<Integer> target =
                      Strands.<Integer>async(() -> {
                        throw boom;
                      });
                  strandRef.set(target);
                  overlap.await(5, SECONDS);
                  try {
                    target.onScopeExitAwaitAndReport();
                  } catch (IllegalStateException expectedWhenCancelWonFirst) {
                    assertThat(expectedWhenCancelWonFirst)
                        .hasMessageThat()
                        .contains("Cancel and Discard");
                  }
                  return "primary-ok";
                });
        boolean primaryWon = false;
        try {
          assertThat(future.get(5, SECONDS)).isEqualTo("primary-ok");
          primaryWon = true;
        } catch (ExecutionException e) {
          assertThat(e).hasCauseThat().isSameInstanceAs(boom);
        }
        scopeFinished = true;
        if (primaryWon && !escalations.isEmpty()) {
          // If external cancel() won after target entered RUNNING and target threw boom while
          // unwinding in CANCELLING, boom is a cancellation cleanup failure on a Cancel-and-Discard
          // strand and escalates as UNDELIVERED_CANCELLATION_CLEANUP_FAILURE at normal exit.
          assertThat(escalations)
              .containsExactly(
                  new Escalation(UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE, boom));
        } else {
          assertThat(escalations).isEmpty();
        }
      } finally {
        if (!scopeFinished) {
          overlap.reset();
          externalCanceller.interrupt();
        }
        Uninterruptibles.joinUninterruptibly(externalCanceller, Duration.ofSeconds(5));
      }
      assertThat(externalCanceller.isAlive()).isFalse();
      assertThat(externalErr.get()).isNull();
    }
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

  private final class ParkedInPart11 implements AutoCloseable {
    private final StrandsFuture<String> future;
    private final Scope scope;
    private final Strand<Void> blockedStrand;

    ParkedInPart11(String primaryValue, Consumer<Scope> extraSetup) throws Exception {
      CountDownLatch blockedStarted = new CountDownLatch(1);
      CountDownLatch bodyExiting = new CountDownLatch(1);
      AtomicReference<@Nullable Scope> scopeRef = new AtomicReference<>();
      AtomicReference<@Nullable Thread> rootVtRef = new AtomicReference<>();
      AtomicReference<@Nullable Strand<Void>> blockedRef = new AtomicReference<>();
      this.future =
          Strands.concurrent(
              recordingEnv(),
              () -> {
                rootVtRef.set(Thread.currentThread());
                Scope current = Scope.current();
                scopeRef.set(current);
                extraSetup.accept(current);
                blockedRef.set(
                    launch(() -> {
                      blockedStarted.countDown();
                      new CountDownLatch(1).await();
                    }));
                assertThat(blockedStarted.await(10, SECONDS)).isTrue();
                bodyExiting.countDown();
                return primaryValue;
              });
      try {
        assertThat(bodyExiting.await(10, SECONDS)).isTrue();
        awaitThreadWaiting(rootVtRef.get());
        this.scope = scopeRef.get();
        this.blockedStrand = blockedRef.get();
        assertThat(this.scope).isNotNull();
        assertThat(this.blockedStrand).isNotNull();
      } catch (InterruptedException e) {
        future.cancel(false);
        throw e;
      } catch (Throwable t) {
        future.cancel(false);
        throw t;
      }
    }

    StrandsFuture<String> future() {
      return future;
    }

    Scope scope() {
      return scope;
    }

    Strand<Void> blockedStrand() {
      return blockedStrand;
    }

    @Override
    public void close() throws InterruptedException {
      if (!future.isDone()) {
        future.cancel(false);
      }
      assertThat(future.awaitTermination(Duration.ofSeconds(10))).isTrue();
    }
  }

  @SuppressWarnings("Finally") // Intentionally throws from finally to test cleanup handling.
  private static Strand<Void> startBlockedStrandThrowingInFinally(
      IOException cleanupBoom, CountDownLatch started, @Nullable CountDownLatch interrupted) {
    return Strands.<Void>async(() -> {
      started.countDown();
      try {
        new CountDownLatch(1).await();
        return null;
      } catch (InterruptedException e) {
        if (interrupted != null) {
          interrupted.countDown();
        }
        throw e;
      } finally {
        throw cleanupBoom;
      }
    });
  }

  private static void spawnFailedSiblingDeliveredDuringShutdown(Throwable boom)
      throws InterruptedException {
    Strand<Integer> failedSibling =
        Strands.<Integer>async(() -> {
          throw boom;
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
    while (thread.getState() != Thread.State.WAITING
        && thread.getState() != Thread.State.TERMINATED
        && System.nanoTime() < deadline) {
      LockSupport.parkNanos(100_000L);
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
