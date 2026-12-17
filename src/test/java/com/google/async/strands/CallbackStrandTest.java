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
import com.google.common.util.concurrent.Uninterruptibles;
import com.google.errorprone.annotations.ThreadSafe;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class CallbackStrandTest {

  @Rule public final StrandsRule strands = StrandsRule.create();

  @FunctionalInterface
  private interface EarlyTermHook {
    void run(Strand.State stopState, Throwable stopCause, boolean restoreAbsorbedInterrupt);
  }

  private static final class TestCallbackStrand<T extends @Nullable Object>
      extends CallbackStrand<T> {
    @SuppressWarnings("ThreadSafe") private final EarlyTermHook earlyTermHook;
    @SuppressWarnings("ThreadSafe") private final Runnable onPublished;
    @SuppressWarnings("ThreadSafe") private final @Nullable Consumer<Runnable> deferredDispatcher;

    TestCallbackStrand(Scope owningScope, EarlyTermHook earlyTermHook, Runnable onPublished) {
      this(owningScope, earlyTermHook, onPublished, /* deferredDispatcher= */ null);
    }

    TestCallbackStrand(
        Scope owningScope,
        EarlyTermHook earlyTermHook,
        Runnable onPublished,
        @Nullable Consumer<Runnable> deferredDispatcher) {
      super(owningScope);
      this.earlyTermHook = earlyTermHook;
      this.onPublished = onPublished;
      this.deferredDispatcher = deferredDispatcher;
    }

    TestCallbackStrand(Scope owningScope, State finalState, Result<T> terminalResult) {
      super(owningScope, finalState, terminalResult);
      this.earlyTermHook = (st, cause, restore) -> {};
      this.onPublished = () -> {};
      this.deferredDispatcher = null;
    }

    @Override
    void dispatchDeferredTimeout(Runnable task) {
      if (deferredDispatcher != null) {
        deferredDispatcher.accept(task);
      } else {
        super.dispatchDeferredTimeout(task);
      }
    }

    @Override
    void onEarlyTermination(
        State stopState, Throwable stopCause, boolean restoreAbsorbedInterrupt) {
      earlyTermHook.run(stopState, stopCause, restoreAbsorbedInterrupt);
    }

    @Override
    void beforeTerminalPublish() {
      onPublished.run();
    }
  }

  @Test
  @InStrand
  public void naturalCompletionAndInitiallyTerminal_publishOutcomeAndRunHooks() throws Exception {
    AtomicInteger publishedCount = new AtomicInteger();
    AtomicInteger listenerCount = new AtomicInteger();
    TestCallbackStrand<String> active =
        newStartedStrand(
            (st, cause, restore) -> {
              throw new AssertionError("early termination should not run");
            },
            publishedCount::incrementAndGet);

    assertThat(active.registerListener(listenerCount::incrementAndGet)).isNotNull();
    assertThat(active.isRunningSnapshot()).isTrue();
    assertThat(active.state()).isEqualTo(Strand.State.RUNNING);
    assertThat(active.claimNaturalFinishing()).isTrue();
    assertThat(active.isRunningSnapshot()).isFalse();
    assertThat(active.claimNaturalFinishing()).isFalse();
    assertThat(active.state()).isEqualTo(Strand.State.RUNNING);

    active.publishTerminal(Strand.State.SUCCEEDED, Result.ofValue("ok"));
    assertThat(publishedCount.get()).isEqualTo(1);
    assertThat(listenerCount.get()).isEqualTo(1);
    assertThat(active.state()).isEqualTo(Strand.State.SUCCEEDED);
    assertThat(active.await()).isEqualTo("ok");
    assertThat(Scope.current().trackedOwnedStrandCount()).isEqualTo(0);

    TestCallbackStrand<String> preDone =
        new TestCallbackStrand<>(
            Scope.current(), Strand.State.SUCCEEDED, Result.ofValue("pre-done"));
    assertThat(preDone.hasEventsForTesting()).isFalse();
    Scope.current().registerOwnedStrand(preDone);
    assertThat(preDone.state()).isEqualTo(Strand.State.SUCCEEDED);
    assertThat(preDone.registerListener(() -> {})).isNull();
    assertThat(preDone.await()).isEqualTo("pre-done");
    assertThat(Scope.current().trackedOwnedStrandCount()).isEqualTo(0);

    // Precondition guards on initially-terminal constructor and publishTerminal().
    assertThrows(
        IllegalArgumentException.class,
        () -> new TestCallbackStrand<>(Scope.current(), Strand.State.RUNNING, Result.ofValue("x")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new TestCallbackStrand<>(
                Scope.current(), Strand.State.SUCCEEDED, Result.ofFailure(new IOException())));
    TestCallbackStrand<String> unclaimed = newStartedStrand();
    assertThrows(
        IllegalStateException.class,
        () -> unclaimed.publishTerminal(Strand.State.SUCCEEDED, Result.ofValue("unclaimed")));
    assertThat(unclaimed.claimNaturalFinishing()).isTrue();
    assertThrows(
        IllegalStateException.class,
        () ->
            unclaimed.publishTerminal(
                Strand.State.CANCELLED, Result.ofFailure(new CancellationException())));
    unclaimed.publishTerminal(Strand.State.SUCCEEDED, Result.ofValue("cleaned"));
    assertThat(unclaimed.await()).isEqualTo("cleaned");
  }

  @Test
  public void
      finishingSnapshot_timedOutStampsImplicitOptOutAndPublishTerminalEnforcesBeforeVisible()
          throws Exception {
    // 1. FINISHING_SNAPSHOT + TIMED_OUT stamps FINISHING_TIMED_OUT_SNAPSHOT and applies
    // CANCEL_AND_DISCARD so natural Terminal(FAILED) is released from the open Scope and discarded
    // on Scope exit.
    RecordingUeh ueh = new RecordingUeh();
    StrandsFuture<String> run = null;
    try {
      run =
          Strands.concurrent(
              ueh.overlay(),
              () -> {
                TestCallbackStrand<String> s =
                    newStartedStrand((st, cause, restore) -> {
                      throw new AssertionError("early termination should not run on FINISHING");
                    });
                s.onScopeExitAwaitAndReport();

                assertThat(s.claimNaturalFinishing()).isTrue();
                assertThat(s.hasImplicitCancelAndDiscard()).isFalse();

                // Duration.ZERO timeout hits ALREADY_FINISHING, stamps implicitCancelAndDiscard,
                // applies Cancel and Discard, and returns empty without suspending.
                AtomicBoolean canaryRan = new AtomicBoolean(false);
                Strand<Void> canary = Strands.launch(() -> canaryRan.set(true));
                assertThat(s.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
                assertThat(canaryRan.get()).isFalse();
                assertThat(s.state()).isEqualTo(Strand.State.RUNNING);
                assertThat(s.isOutcomeDelivered()).isFalse();
                assertThat(s.hasImplicitCancelAndDiscard()).isTrue();
                assertThat(s.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
                IllegalStateException ise =
                    assertThrows(IllegalStateException.class, s::onScopeExitAwaitAndReport);
                assertThat(ise).hasMessageThat().contains("Cancel and Discard");

                // Natural failure commits Terminal(FAILED) under CANCEL_AND_DISCARD -> released
                // from open Scope (count 2 -> 1, leaving only canary) and discarded on Scope exit!
                assertThat(Scope.current().trackedOwnedStrandCount()).isEqualTo(2);
                s.publishTerminal(
                    Strand.State.FAILED, Result.ofFailure(new IOException("natural")));
                assertThat(s.state()).isEqualTo(Strand.State.FAILED);
                assertThat(s.hasImplicitCancelAndDiscard()).isFalse();
                assertThat(s.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
                assertThat(Scope.current().trackedOwnedStrandCount()).isEqualTo(1);
                canary.await();
                assertThat(Scope.current().trackedOwnedStrandCount()).isEqualTo(0);

                // 2. Concurrent CAS contention: Duration.ZERO racing publishTerminal() on a
                // FINISHING strand either wins the opt-out CAS (returns empty, and completion
                // listener observes CANCEL_AND_DISCARD at terminal visibility) or retries onto
                // ALREADY_TERMINAL (returns value without opting out). Alternating pause in
                // beforeTerminalPublish() guarantees both outcomes execute deterministically.
                int presentHits = 0;
                int emptyHits = 0;
                for (int round = 0; round < 30; round++) {
                  boolean pauseInBeforePublish = (round == 0);
                  boolean publishFirst = (round == 1);
                  CountDownLatch enteredBeforePublish = new CountDownLatch(1);
                  CountDownLatch releaseBeforePublish = new CountDownLatch(1);
                  CountDownLatch publishedDone = new CountDownLatch(1);
                  AtomicReference<@Nullable ScopeExitPolicy> policyAtTerminalListener =
                      new AtomicReference<>();
                  AtomicReference<@Nullable TestCallbackStrand<String>> racedRef =
                      new AtomicReference<>();
                  TestCallbackStrand<String> raced =
                      newStartedStrand(
                          (st, cause, restore) -> {},
                          () -> {
                            enteredBeforePublish.countDown();
                            if (pauseInBeforePublish) {
                              try {
                                assertThat(releaseBeforePublish.await(5, SECONDS)).isTrue();
                              } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                              }
                            }
                          });
                  racedRef.set(raced);
                  assertThat(
                          raced.registerListener(
                              () -> policyAtTerminalListener.set(racedRef.get().scopeExitPolicy())))
                      .isNotNull();
                  assertThat(raced.claimNaturalFinishing()).isTrue();
                  CountDownLatch publisherReady = new CountDownLatch(1);
                  CountDownLatch go = new CountDownLatch(1);
                  AtomicReference<@Nullable Throwable> pubErr = new AtomicReference<>();
                  Thread publisher =
                      Thread.ofPlatform()
                          .daemon(true)
                          .start(() -> {
                            try {
                              publisherReady.countDown();
                              assertThat(go.await(5, SECONDS)).isTrue();
                              raced.publishTerminal(
                                  Strand.State.SUCCEEDED, Result.ofValue("raced"));
                            } catch (InterruptedException e) {
                              Thread.currentThread().interrupt();
                              pubErr.set(e);
                            } catch (Throwable t) {
                              pubErr.set(t);
                            } finally {
                              publishedDone.countDown();
                            }
                          });
                  try {
                    assertThat(publisherReady.await(5, SECONDS)).isTrue();
                    go.countDown();
                    if (pauseInBeforePublish) {
                      assertThat(enteredBeforePublish.await(5, SECONDS)).isTrue();
                    } else if (publishFirst) {
                      assertThat(publishedDone.await(5, SECONDS)).isTrue();
                    }
                    Optional<Result<String>> observed =
                        raced.observeResultCancellingAfter(Duration.ZERO);
                    releaseBeforePublish.countDown();
                    Uninterruptibles.joinUninterruptibly(publisher, Duration.ofSeconds(5));
                    assertThat(publisher.isAlive()).isFalse();
                    assertThat(pubErr.get()).isNull();
                    if (observed.isPresent()) {
                      presentHits++;
                      assertThat(observed).hasValue(Result.ofValue("raced"));
                      assertThat(policyAtTerminalListener.get())
                          .isEqualTo(ScopeExitPolicy.UNASSIGNED);
                      raced.onScopeExitAwaitAndReport();
                    } else {
                      emptyHits++;
                      assertThat(policyAtTerminalListener.get())
                          .isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
                      assertThat(raced.scopeExitPolicy())
                          .isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
                      assertThat(raced.await()).isEqualTo("raced");
                    }
                  } finally {
                    releaseBeforePublish.countDown();
                    go.countDown();
                    Uninterruptibles.joinUninterruptibly(publisher, Duration.ofSeconds(5));
                  }
                }
                assertThat(presentHits).isGreaterThan(0);
                assertThat(emptyHits).isGreaterThan(0);
                return "scope-ok";
              });
      assertThat(run.get(5, SECONDS)).isEqualTo("scope-ok");
    } finally {
      cancelAndAwaitQuietly(run);
    }
    assertThat(ueh.causes).isEmpty();
  }

  @Test
  public void cancellingScopeShutdown_timedOutStampsImplicitOptOutWithoutChangingStopState()
      throws Exception {
    BlockingHook hook = new BlockingHook();
    RecordingUeh ueh = new RecordingUeh();
    AtomicReference<@Nullable Thread> shutdownThreadRef = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> shutdownThreadError = new AtomicReference<>();

    StrandsFuture<Void> run = null;
    try {
      run =
          Strands.concurrent(
              ueh.overlay(),
              () -> {
                TestCallbackStrand<String> s = newStartedStrand(hook);
                Thread shutdownThread =
                    Thread.ofPlatform()
                        .daemon(true)
                        .start(() -> {
                          try {
                            var _ = s.initiateScopeShutdown();
                          } catch (Throwable t) {
                            shutdownThreadError.set(t);
                          }
                        });
                shutdownThreadRef.set(shutdownThread);
                try {
                  assertThat(hook.entered.await(5, SECONDS)).isTrue();
                  assertThat(hook.lastRestoreInterrupt.get()).isTrue();
                  assertThat(s.state()).isEqualTo(Strand.State.CANCELLING);
                  assertThat(s.hasImplicitCancelAndDiscard()).isFalse();
                  assertThat(s.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.UNASSIGNED);

                  // Racing Duration.ZERO timeout stamps CANCELLING_SNAPSHOT ->
                  // CANCELLING_OPTED_OUT_SNAPSHOT and applies Cancel and Discard while preserving
                  // SCOPE_SHUTDOWN stop state.
                  assertThat(s.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
                  assertThat(s.state()).isEqualTo(Strand.State.CANCELLING);
                  assertThat(s.hasImplicitCancelAndDiscard()).isTrue();
                  assertThat(s.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
                  IllegalStateException ise =
                      assertThrows(IllegalStateException.class, s::onScopeExitAwaitAndReport);
                  assertThat(ise).hasMessageThat().contains("Cancel and Discard");
                } finally {
                  hook.release.countDown();
                }

                Uninterruptibles.joinUninterruptibly(shutdownThread, Duration.ofSeconds(5));
                assertThat(shutdownThread.isAlive()).isFalse();
                assertThat(shutdownThreadError.get()).isNull();
                assertThat(hook.awaitOk.get()).isTrue();
                assertThat(hook.calls.get()).isEqualTo(1);
                assertThat(s.state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
                // Keep s undelivered through Scope exit so open-Scope release and non-escalation
                // to RecordingUeh are verified end-to-end.
                assertThat(Scope.current().trackedOwnedStrandCount()).isEqualTo(0);
                assertThat(s.terminalResult().failure()).isInstanceOf(ScopeShutdownException.class);
                return null;
              });
      run.get(5, SECONDS);
    } finally {
      hook.release.countDown();
      Thread t = shutdownThreadRef.get();
      if (t != null) {
        Uninterruptibles.joinUninterruptibly(t, Duration.ofSeconds(5));
      }
      cancelAndAwaitQuietly(run);
    }
    assertThat(ueh.causes).isEmpty();
  }

  @Test
  public void stopCleanupFailure_retainedUntilScopeExitAndEscalated() throws Exception {
    IOException cleanupBoom = new IOException("callback-cleanup-boom");
    RecordingUeh ueh = new RecordingUeh();
    StrandsFuture<Void> run = null;
    try {
      run =
          Strands.concurrent(
              ueh.overlay(),
              () -> {
                TestCallbackStrand<String> s =
                    newStartedStrand((st, cause, restore) ->
                        Exceptions.attachUnwindingFailure(cause, cleanupBoom));
                s.cancel();
                assertThat(s.state()).isEqualTo(Strand.State.CANCELLED);
                assertThat(s.hasStopCleanupFailures()).isTrue();
                // Must stay retained until Scope exit because of the undelivered cleanup failure.
                assertThat(Scope.current().trackedOwnedStrandCount()).isEqualTo(1);
                return null;
              });
      run.get(5, SECONDS);
    } finally {
      cancelAndAwaitQuietly(run);
    }

    assertThat(ueh.sources)
        .containsExactly(UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE);
    assertThat(ueh.causes).containsExactly(cleanupBoom);
  }

  @Test
  public void abortUnstarted_unregistersSuppressesEventsAndUnparksOffThreadWaiter()
      throws Exception {
    List<String> recorded = Collections.synchronizedList(new ArrayList<>());
    RecordingUeh ueh = new RecordingUeh();
    Environment env =
        ueh.overlay(
            Environment.configureOverlay()
                .eventListener(
                    new EventListener() {
                      @Override
                      public void strandCreate() {
                        recorded.add("create");
                      }

                      @Override
                      public void strandStart(long delayNanos) {
                        recorded.add("start");
                      }

                      @Override
                      public void strandComplete(long runtimeNanos, Strand.State state) {
                        recorded.add("complete:" + state);
                      }
                    })
                .overlay(Environment.defaultEnvironment()));

    StrandsFuture<Void> run = null;
    try {
      run =
          Strands.concurrent(
              env,
              () -> {
                // 1. abortUnstarted() unregisters from Scope, suppresses deferred inline events,
                // commits SCOPE_SHUTDOWN with ScopeShutdownException when pending, clears events,
                // and invokes beforeTerminalPublish() once.
                AtomicInteger publishedCalls = new AtomicInteger();
                TestCallbackStrand<String> s2 =
                    new TestCallbackStrand<>(
                        Scope.current(),
                        (st, cause, restore) -> {},
                        publishedCalls::incrementAndGet);
                assertThat(s2.hasEventsForTesting()).isTrue();
                Scope.current().registerOwnedStrand(s2);
                assertThat(Scope.current().trackedOwnedStrandCount()).isEqualTo(1);
                AtomicInteger abortListenerCalls = new AtomicInteger();
                assertThat(s2.registerListener(abortListenerCalls::incrementAndGet)).isNotNull();
                s2.abortUnstarted();
                s2.abortUnstarted(); // Idempotent second abort must not double-fire hook.
                assertThat(Scope.current().trackedOwnedStrandCount()).isEqualTo(0);
                assertThat(s2.state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
                assertThat(s2.terminalResult().failure())
                    .isInstanceOf(ScopeShutdownException.class);
                assertThat(s2.isOutcomeDelivered()).isTrue();
                assertThat(s2.hasEventsForTesting()).isFalse();
                assertThat(abortListenerCalls.get()).isEqualTo(1);
                assertThat(s2.registerListener(() -> {})).isNull();
                assertThat(publishedCalls.get()).isEqualTo(1);
                assertThat(recorded).isEmpty();

                // 2. Inline-completed strand aborted before completeStartupEvents() does not
                // double-fire beforeTerminalPublish(), suppresses deferred events, and clears
                // events.
                AtomicInteger inlineAbortedPublished = new AtomicInteger();
                TestCallbackStrand<String> s2b =
                    new TestCallbackStrand<>(
                        Scope.current(),
                        (st, cause, restore) -> {},
                        inlineAbortedPublished::incrementAndGet);
                assertThat(s2b.hasEventsForTesting()).isTrue();
                Scope.current().registerOwnedStrand(s2b);
                assertThat(s2b.claimNaturalFinishing()).isTrue();
                s2b.publishTerminal(Strand.State.SUCCEEDED, Result.ofValue("inline-then-abort"));
                assertThat(inlineAbortedPublished.get()).isEqualTo(1);
                // Inline completion deferred onto creator thread until startup commits or aborts.
                assertThat(s2b.hasEventsForTesting()).isTrue();
                s2b.abortUnstarted();
                assertThat(Scope.current().trackedOwnedStrandCount()).isEqualTo(0);
                assertThat(s2b.state()).isEqualTo(Strand.State.SUCCEEDED);
                assertThat(s2b.hasEventsForTesting()).isFalse();
                assertThat(inlineAbortedPublished.get()).isEqualTo(1);
                assertThat(recorded).isEmpty();

                // 3. Off-thread completion parked on awaitInitDone() unparks cleanly on abort,
                // loses terminal CAS to SCOPE_SHUTDOWN, clears events, and invokes
                // beforeTerminalPublish() once.
                CountDownLatch offStarted = new CountDownLatch(1);
                AtomicInteger s3PublishedCalls = new AtomicInteger();
                AtomicReference<@Nullable Throwable> offError = new AtomicReference<>();
                TestCallbackStrand<String> s3 =
                    new TestCallbackStrand<>(
                        Scope.current(),
                        (st, cause, restore) -> {},
                        s3PublishedCalls::incrementAndGet);
                assertThat(s3.hasEventsForTesting()).isTrue();
                Thread offThread =
                    Thread.ofPlatform()
                        .daemon(true)
                        .start(() -> {
                          try {
                            offStarted.countDown();
                            if (s3.claimNaturalFinishing()) {
                              s3.publishTerminal(Strand.State.SUCCEEDED, Result.ofValue("off"));
                            }
                          } catch (Throwable t) {
                            offError.set(t);
                          }
                        });
                try {
                  assertThat(offStarted.await(5, SECONDS)).isTrue();
                  awaitThreadWaiting(offThread);
                } finally {
                  s3.abortUnstarted();
                  Uninterruptibles.joinUninterruptibly(offThread, Duration.ofSeconds(5));
                }
                assertThat(offThread.isAlive()).isFalse();
                assertThat(offError.get()).isNull();
                assertThat(s3.state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
                assertThat(s3.terminalResult().failure())
                    .isInstanceOf(ScopeShutdownException.class);
                assertThat(s3.hasEventsForTesting()).isFalse();
                assertThat(s3PublishedCalls.get()).isEqualTo(1);
                assertThat(recorded).isEmpty();
                return null;
              });
      run.get(5, SECONDS);
    } finally {
      cancelAndAwaitQuietly(run);
    }
    assertThat(ueh.causes).isEmpty();
  }

  @Test
  @InStrand
  public void throwingOnEarlyTermination_stillPublishesTerminalAndOffloadsRealTimer()
      throws Exception {
    RuntimeException syncBoom = new RuntimeException("sync-early-term-boom");
    Error deferredError = new AssertionError("deferred-early-term-error");

    // 1. Synchronous cancel(): throwing RuntimeException still publishes CANCELLED with
    // restoreAbsorbedInterrupt == true.
    AtomicInteger syncPublished = new AtomicInteger();
    AtomicReference<@Nullable Boolean> syncRestore = new AtomicReference<>();
    TestCallbackStrand<String> sSync =
        newStartedStrand(
            (st, cause, restore) -> {
              syncRestore.set(restore);
              throw syncBoom;
            },
            syncPublished::incrementAndGet);
    sSync.cancel();
    assertThat(syncRestore.get()).isTrue();
    assertThat(sSync.state()).isEqualTo(Strand.State.CANCELLED);
    assertThat(syncPublished.get()).isEqualTo(1);
    assertThat(sSync.hasStopCleanupFailures()).isTrue();
    Throwable cancelCause = sSync.awaitResult().failure();
    assertThat(cancelCause).isInstanceOf(CancellationException.class);
    assertThat(cancelCause.getSuppressed()).asList().containsExactly(syncBoom);

    // 2. Real positive-duration timer: offloads off Strands-Deadline-Timer with
    // restoreAbsorbedInterrupt == false, and throwing Error still publishes TIMED_OUT and releases
    // DeferredTimeout before observeResultCancellingAfter() returns.
    AtomicInteger deferredPublished = new AtomicInteger();
    AtomicReference<@Nullable String> realTimerHookThread = new AtomicReference<>();
    AtomicReference<@Nullable Boolean> deferredRestore = new AtomicReference<>();
    TestCallbackStrand<String> sDeferred =
        newStartedStrand(
            (st, cause, restore) -> {
              realTimerHookThread.set(Thread.currentThread().getName());
              deferredRestore.set(restore);
              throw deferredError;
            },
            deferredPublished::incrementAndGet);
    assertThat(sDeferred.observeResultCancellingAfter(Duration.ofMillis(10))).isEmpty();
    assertThat(realTimerHookThread.get()).isNotNull();
    assertThat(realTimerHookThread.get()).doesNotContain("Strands-Deadline-Timer");
    assertThat(deferredRestore.get()).isFalse();
    assertThat(sDeferred.state()).isEqualTo(Strand.State.TIMED_OUT);
    assertThat(deferredPublished.get()).isEqualTo(1);
    Throwable timeoutCause = sDeferred.awaitResult().failure();
    assertThat(timeoutCause).isInstanceOf(TimeoutException.class);
    assertThat(timeoutCause.getSuppressed()).asList().containsExactly(deferredError);
  }

  @Test
  @InStrand
  public void deferredTimeoutHook_coversSpawnFailureCancelClaimReentrantAndWaiterBlocking()
      throws Exception {
    // 1. Framework VT spawn failure: cancel() drives unclaimed deferred forwarding inline with
    // restoreAbsorbedInterrupt == false.
    AtomicInteger spawnFailHooks = new AtomicInteger();
    AtomicReference<@Nullable Boolean> spawnFailRestore = new AtomicReference<>();
    TestCallbackStrand<String> s1 =
        newStartedStrand(
            (st, cause, restore) -> {
              spawnFailHooks.incrementAndGet();
              spawnFailRestore.set(restore);
            },
            task -> {
              throw new OutOfMemoryError("simulated-vt-spawn-failure");
            });
    assertThat(s1.initiateTimeoutFromTimer())
        .isEqualTo(AbstractStrand.EarlyTerminationResult.WON_INITIATION);
    assertThat(s1.state()).isEqualTo(Strand.State.CANCELLING);
    assertThat(s1.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
    assertThat(spawnFailHooks.get()).isEqualTo(0);

    s1.cancel();
    assertThat(spawnFailHooks.get()).isEqualTo(1);
    assertThat(spawnFailRestore.get()).isFalse();
    assertThat(s1.state()).isEqualTo(Strand.State.TIMED_OUT);
    assertThat(s1.awaitResult().failure()).isInstanceOf(TimeoutException.class);

    // 2. Delayed framework VT: Duration.ZERO claims unclaimed forwarding, and late VT run is a
    // no-op.
    AtomicReference<@Nullable Runnable> capturedTask = new AtomicReference<>();
    AtomicInteger delayedHooks = new AtomicInteger();
    TestCallbackStrand<String> s2 =
        newStartedStrand((st, cause, restore) -> delayedHooks.incrementAndGet(), capturedTask::set);
    assertThat(s2.initiateTimeoutFromTimer())
        .isEqualTo(AbstractStrand.EarlyTerminationResult.WON_INITIATION);
    assertThat(capturedTask.get()).isNotNull();
    assertThat(s2.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
    assertThat(delayedHooks.get()).isEqualTo(1);
    assertThat(s2.state()).isEqualTo(Strand.State.TIMED_OUT);
    capturedTask.get().run();
    assertThat(delayedHooks.get()).isEqualTo(1);

    // 3. Framework VT claims deferred timeout off the caller thread, supports re-entrant
    // finishDeferredTimeoutOnWaiter(true) without self-deadlock, preserves non-suspending cancel()
    // and Duration.ZERO, and blocks a second thread uninterruptibly until latch release while
    // preserving the waiter's interrupt status.
    Thread callerThread = Thread.currentThread();
    AtomicBoolean reentrantReturned = new AtomicBoolean(false);
    AtomicReference<@Nullable Thread> hookThread = new AtomicReference<>();
    AtomicReference<@Nullable TestCallbackStrand<String>> s3Ref = new AtomicReference<>();
    BlockingHook hook =
        new BlockingHook(() -> {
          hookThread.set(Thread.currentThread());
          s3Ref.get().finishDeferredTimeoutOnWaiter(/* waitIfClaimed= */ true);
          reentrantReturned.set(true);
        });
    CountDownLatch waiterDone = new CountDownLatch(1);
    AtomicBoolean waiterInterruptedOnReturn = new AtomicBoolean(false);
    AtomicReference<@Nullable Throwable> waiterErr = new AtomicReference<>();
    TestCallbackStrand<String> s3 = newStartedStrand(hook);
    s3Ref.set(s3);
    Thread waiterThread = null;
    try {
      var _ = s3.initiateTimeoutFromTimer();
      assertThat(hook.entered.await(5, SECONDS)).isTrue();
      assertThat(hookThread.get()).isNotNull();
      assertThat(hookThread.get()).isNotSameInstanceAs(callerThread);
      assertThat(hook.lastRestoreInterrupt.get()).isFalse();
      assertThat(reentrantReturned.get()).isTrue();
      assertThat(s3.state()).isEqualTo(Strand.State.CANCELLING);
      assertThat(s3.hasImplicitCancelAndDiscard()).isTrue();

      // Already-claimed deferred timeout: cancel() and Duration.ZERO return without suspending.
      AtomicBoolean canaryRan = new AtomicBoolean(false);
      var _ = Strands.launch(() -> canaryRan.set(true));
      s3.cancel();
      assertThat(s3.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
      assertThat(canaryRan.get()).isFalse();
      assertThat(hook.calls.get()).isEqualTo(1);

      waiterThread =
          Thread.ofPlatform()
              .daemon(true)
              .start(() -> {
                try {
                  s3.finishDeferredTimeoutOnWaiter(/* waitIfClaimed= */ true);
                  waiterInterruptedOnReturn.set(Thread.interrupted());
                } catch (Throwable t) {
                  waiterErr.set(t);
                } finally {
                  waiterDone.countDown();
                }
              });
      awaitThreadWaiting(waiterThread);
      assertThat(waiterDone.getCount()).isEqualTo(1);
      // Interrupting waiterThread must not abort the uninterruptible latch wait; wait
      // deterministically for awaitUninterruptibly() to consume the interrupt and re-park.
      waiterThread.interrupt();
      long reParkDeadline = System.nanoTime() + SECONDS.toNanos(5);
      while ((waiterThread.isInterrupted() || waiterThread.getState() != Thread.State.WAITING)
          && waiterThread.isAlive()
          && System.nanoTime() < reParkDeadline) {
        LockSupport.parkNanos(100_000L);
      }
      assertThat(waiterThread.isInterrupted()).isFalse();
      assertThat(waiterThread.getState()).isEqualTo(Thread.State.WAITING);
      assertThat(waiterDone.getCount()).isEqualTo(1);
    } finally {
      hook.release.countDown();
      if (waiterThread != null) {
        Uninterruptibles.joinUninterruptibly(waiterThread, Duration.ofSeconds(5));
      }
    }
    assertThat(waiterThread.isAlive()).isFalse();
    assertThat(waiterErr.get()).isNull();
    assertThat(hook.awaitOk.get()).isTrue();
    assertThat(hook.calls.get()).isEqualTo(1);
    assertThat(waiterInterruptedOnReturn.get()).isTrue();
    assertThat(s3.state()).isEqualTo(Strand.State.TIMED_OUT);
    assertThat(s3.awaitResult().failure()).isInstanceOf(TimeoutException.class);
  }

  @Test
  @InStrand
  public void tryClaimInlineCancel_enforcesPolicyOnPublishAndDrivesUnclaimedDeferredTimeout()
      throws Exception {
    // 1. Winning tryClaimInlineCancel() sets CANCELLING_OPTED_OUT_SNAPSHOT so publishTerminal()
    // forces CANCEL_AND_DISCARD even if caller did not pre-apply policy.
    TestCallbackStrand<String> s1 = newStartedStrand();
    s1.onScopeExitAwaitAndReport();
    assertThat(s1.tryClaimInlineCancel()).isTrue();
    assertThat(s1.state()).isEqualTo(Strand.State.CANCELLING);
    assertThat(s1.hasImplicitCancelAndDiscard()).isTrue();
    s1.publishTerminal(Strand.State.CANCELLED, Result.ofFailure(new CancellationException()));
    assertThat(s1.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
    assertThat(s1.state()).isEqualTo(Strand.State.CANCELLED);

    // 2. Losing tryClaimInlineCancel() against unclaimed deferred timer drives forwarding
    // symmetrically without suspending, and initiateTimeoutFromTimer() applies CANCEL_AND_DISCARD
    // immediately before forwarding runs.
    AtomicInteger hookCalls = new AtomicInteger();
    TestCallbackStrand<String> s2 =
        newStartedStrand((st, cause, restore) -> hookCalls.incrementAndGet(), task -> {});
    s2.onScopeExitAwaitAndReport();
    assertThat(s2.initiateTimeoutFromTimer())
        .isEqualTo(AbstractStrand.EarlyTerminationResult.WON_INITIATION);
    assertThat(s2.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
    assertThat(s2.tryClaimInlineCancel()).isFalse();
    assertThat(hookCalls.get()).isEqualTo(1);
    assertThat(s2.state()).isEqualTo(Strand.State.TIMED_OUT);

    // 3. Losing tryClaimInlineCancel() against an ALREADY-CLAIMED deferred timer returns false
    // without suspending (waitIfClaimed == false).
    BlockingHook hook = new BlockingHook();
    TestCallbackStrand<String> s3 = newStartedStrand(hook);
    try {
      var _ = s3.initiateTimeoutFromTimer();
      assertThat(hook.entered.await(5, SECONDS)).isTrue();
      AtomicBoolean canaryRan = new AtomicBoolean(false);
      var _ = Strands.launch(() -> canaryRan.set(true));
      assertThat(s3.tryClaimInlineCancel()).isFalse();
      assertThat(canaryRan.get()).isFalse();
      assertThat(s3.state()).isEqualTo(Strand.State.CANCELLING);
    } finally {
      hook.release.countDown();
    }
    assertThat(s3.awaitResult().failure()).isInstanceOf(TimeoutException.class);
    assertThat(hook.awaitOk.get()).isTrue();
  }

  @Test
  @InStrand
  public void initiateEarlyTermination_preservesStateReturnsAndImplicitOptOutDuringHook()
      throws Exception {
    // 1. initiateScopeShutdown() on FINISHING returns ALREADY_FINISHING without opting out, while
    // initiateTimeoutFromTimer() stamps FINISHING_TIMED_OUT_SNAPSHOT + CANCEL_AND_DISCARD without
    // dispatching a DeferredTimeout task.
    TestCallbackStrand<String> s1 = newStartedStrand();
    assertThat(s1.claimNaturalFinishing()).isTrue();
    assertThat(s1.initiateScopeShutdown())
        .isEqualTo(AbstractStrand.EarlyTerminationResult.ALREADY_FINISHING);
    assertThat(s1.hasImplicitCancelAndDiscard()).isFalse();
    s1.publishTerminal(Strand.State.SUCCEEDED, Result.ofValue("done"));
    assertThat(s1.await()).isEqualTo("done");
    assertThat(s1.initiateScopeShutdown())
        .isEqualTo(AbstractStrand.EarlyTerminationResult.ALREADY_TERMINAL);
    assertThat(s1.initiateTimeoutFromTimer())
        .isEqualTo(AbstractStrand.EarlyTerminationResult.ALREADY_TERMINAL);
    assertThat(s1.initiateEarlyTermination(Strand.State.CANCELLED, new CancellationException()))
        .isEqualTo(AbstractStrand.EarlyTerminationResult.ALREADY_TERMINAL);

    AtomicInteger finishingTimerDispatches = new AtomicInteger();
    TestCallbackStrand<String> s1Timed =
        newStartedStrand(
            (st, cause, restore) -> {
              throw new AssertionError("early termination should not run on FINISHING");
            },
            task -> finishingTimerDispatches.incrementAndGet());
    s1Timed.onScopeExitAwaitAndReport();
    assertThat(s1Timed.claimNaturalFinishing()).isTrue();
    assertThat(s1Timed.initiateTimeoutFromTimer())
        .isEqualTo(AbstractStrand.EarlyTerminationResult.ALREADY_FINISHING);
    assertThat(s1Timed.state()).isEqualTo(Strand.State.RUNNING);
    assertThat(s1Timed.hasImplicitCancelAndDiscard()).isTrue();
    assertThat(s1Timed.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
    assertThat(finishingTimerDispatches.get()).isEqualTo(0);
    assertThrows(IllegalStateException.class, s1Timed::onScopeExitAwaitAndReport);
    // Repeated initiateTimeoutFromTimer() is idempotent once already opted out.
    assertThat(s1Timed.initiateTimeoutFromTimer())
        .isEqualTo(AbstractStrand.EarlyTerminationResult.ALREADY_FINISHING);
    s1Timed.publishTerminal(Strand.State.SUCCEEDED, Result.ofValue("finished-after-timeout"));
    assertThat(s1Timed.state()).isEqualTo(Strand.State.SUCCEEDED);
    assertThat(s1Timed.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
    assertThat(s1Timed.await()).isEqualTo("finished-after-timeout");

    // 2. Inside onEarlyTermination for cancel() and Duration.ZERO, implicit opt-out, policy, and
    // restoreAbsorbedInterrupt == true are visible immediately, and re-entrant
    // initiateScopeShutdown() sees ALREADY_CANCELLING.
    AtomicBoolean optOutInCancelHook = new AtomicBoolean(false);
    AtomicReference<@Nullable ScopeExitPolicy> policyInCancelHook = new AtomicReference<>();
    AtomicReference<AbstractStrand.@Nullable EarlyTerminationResult> nestedShutdownRes =
        new AtomicReference<>();
    AtomicReference<@Nullable Boolean> cancelRestore = new AtomicReference<>();
    AtomicReference<Strand.@Nullable State> cancelHookState = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> cancelHookCause = new AtomicReference<>();
    AtomicReference<@Nullable TestCallbackStrand<String>> s2Ref = new AtomicReference<>();
    TestCallbackStrand<String> s2 =
        newStartedStrand((st, cause, restore) -> {
          TestCallbackStrand<String> self = s2Ref.get();
          optOutInCancelHook.set(self.hasImplicitCancelAndDiscard());
          policyInCancelHook.set(self.scopeExitPolicy());
          nestedShutdownRes.set(self.initiateScopeShutdown());
          cancelRestore.set(restore);
          cancelHookState.set(st);
          cancelHookCause.set(cause);
        });
    s2Ref.set(s2);
    s2.cancel();
    assertThat(optOutInCancelHook.get()).isTrue();
    assertThat(policyInCancelHook.get()).isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
    assertThat(nestedShutdownRes.get())
        .isEqualTo(AbstractStrand.EarlyTerminationResult.ALREADY_CANCELLING);
    assertThat(cancelRestore.get()).isTrue();
    assertThat(cancelHookState.get()).isEqualTo(Strand.State.CANCELLED);
    assertThat(cancelHookCause.get()).isInstanceOf(CancellationException.class);
    assertThat(s2.state()).isEqualTo(Strand.State.CANCELLED);
    assertThat(s2.terminalResult().failure()).isSameInstanceAs(cancelHookCause.get());

    AtomicBoolean optOutInZeroHook = new AtomicBoolean(false);
    AtomicReference<@Nullable ScopeExitPolicy> policyInZeroHook = new AtomicReference<>();
    AtomicReference<@Nullable Boolean> zeroRestore = new AtomicReference<>();
    AtomicReference<Strand.@Nullable State> zeroHookState = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> zeroHookCause = new AtomicReference<>();
    AtomicReference<@Nullable TestCallbackStrand<String>> s3Ref = new AtomicReference<>();
    TestCallbackStrand<String> s3 =
        newStartedStrand((st, cause, restore) -> {
          TestCallbackStrand<String> self = s3Ref.get();
          optOutInZeroHook.set(self.hasImplicitCancelAndDiscard());
          policyInZeroHook.set(self.scopeExitPolicy());
          zeroRestore.set(restore);
          zeroHookState.set(st);
          zeroHookCause.set(cause);
        });
    s3Ref.set(s3);
    assertThat(s3.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
    assertThat(optOutInZeroHook.get()).isTrue();
    assertThat(policyInZeroHook.get()).isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
    assertThat(zeroRestore.get()).isTrue();
    assertThat(zeroHookState.get()).isEqualTo(Strand.State.TIMED_OUT);
    assertThat(zeroHookCause.get()).isInstanceOf(TimeoutException.class);
    assertThat(s3.state()).isEqualTo(Strand.State.TIMED_OUT);
    assertThat(s3.terminalResult().failure()).isSameInstanceAs(zeroHookCause.get());
  }

  @Test
  public void interruptHygiene_scrubsListenerLeakAndIsolatesDeferredWaiterFromHookWrappedIe()
      throws Exception {
    List<Boolean> listenerSawInterrupted = Collections.synchronizedList(new ArrayList<>());
    List<Boolean> hookRestoreFlags = Collections.synchronizedList(new ArrayList<>());
    RecordingUeh ueh = new RecordingUeh();
    Environment env =
        ueh.overlay(
            Environment.configureOverlay()
                .eventListener(
                    new EventListener() {
                      @Override
                      public void strandComplete(long runtimeNanos, Strand.State state) {
                        listenerSawInterrupted.add(Thread.currentThread().isInterrupted());
                      }
                    })
                .overlay(Environment.defaultEnvironment()));

    StrandsFuture<Void> run = null;
    try {
      run =
          Strands.concurrent(
              env,
              () -> {
                // 1. Synchronous cancel(): wrapped InterruptedException from onEarlyTermination
                // must NOT leak into EventListener.strandComplete and MUST restore caller
                // interrupt flag (restoreAbsorbedInterrupt == true).
                TestCallbackStrand<String> syncStrand =
                    newStartedStrand((st, cause, restore) -> {
                      hookRestoreFlags.add(restore);
                      throw new FailedTaskException(new InterruptedException("sync-hook-ie"));
                    });
                syncStrand.cancel();
                assertThat(Thread.interrupted()).isTrue();
                assertThat(syncStrand.state()).isEqualTo(Strand.State.CANCELLED);
                assertThat(syncStrand.hasStopCleanupFailures()).isFalse();

                // 2. Deferred timer driven by waking waiter: wrapped InterruptedException must NOT
                // leak into EventListener.strandComplete and must NOT spuriously interrupt an
                // un-interrupted waiter (restoreAbsorbedInterrupt == false).
                TestCallbackStrand<String> deferredClean =
                    newStartedStrand(
                        (st, cause, restore) -> {
                          hookRestoreFlags.add(restore);
                          throw new FailedTaskException(
                              new InterruptedException("deferred-hook-ie"));
                        },
                        task -> {});
                var _ = deferredClean.initiateTimeoutFromTimer();
                deferredClean.finishDeferredTimeoutOnWaiter(/* waitIfClaimed= */ true);
                assertThat(Thread.currentThread().isInterrupted()).isFalse();
                assertThat(deferredClean.state()).isEqualTo(Strand.State.TIMED_OUT);

                // 3. Deferred timer driven by an ALREADY-interrupted waiter: waiter's pre-existing
                // interrupt status is preserved while EventListener.strandComplete stays clean.
                TestCallbackStrand<String> deferredPreInterrupted =
                    newStartedStrand(
                        (st, cause, restore) -> {
                          hookRestoreFlags.add(restore);
                          throw new FailedTaskException(
                              new InterruptedException("deferred-pre-int-ie"));
                        },
                        task -> {});
                var _ = deferredPreInterrupted.initiateTimeoutFromTimer();
                Thread.currentThread().interrupt();
                try {
                  deferredPreInterrupted.finishDeferredTimeoutOnWaiter(/* waitIfClaimed= */ true);
                  assertThat(Thread.interrupted()).isTrue();
                } finally {
                  var _ = Thread.interrupted();
                }
                assertThat(deferredPreInterrupted.state()).isEqualTo(Strand.State.TIMED_OUT);

                // 4. Deferred timer driven by an ALREADY-interrupted waiter whose hook returns
                // cleanly: hook observes clean interrupt flag, pre-existing interrupt is preserved
                // on return, and strandComplete is clean.
                AtomicBoolean hookSawInterrupted = new AtomicBoolean(true);
                TestCallbackStrand<String> deferredPreInterruptedCleanHook =
                    newStartedStrand(
                        (st, cause, restore) -> {
                          hookRestoreFlags.add(restore);
                          hookSawInterrupted.set(Thread.currentThread().isInterrupted());
                        },
                        task -> {});
                var _ = deferredPreInterruptedCleanHook.initiateTimeoutFromTimer();
                Thread.currentThread().interrupt();
                try {
                  deferredPreInterruptedCleanHook.finishDeferredTimeoutOnWaiter(
                      /* waitIfClaimed= */ true);
                  assertThat(Thread.interrupted()).isTrue();
                } finally {
                  var _ = Thread.interrupted();
                }
                assertThat(hookSawInterrupted.get()).isFalse();
                assertThat(deferredPreInterruptedCleanHook.state())
                    .isEqualTo(Strand.State.TIMED_OUT);

                // 5. Concurrent one-shot interrupt (e.g., parent Scope shutdown) arriving DURING
                // waiter-driven deferred onEarlyTermination() MUST be preserved on return while
                // EventListener.strandComplete still observes a clean interrupt flag.
                TestCallbackStrand<String> deferredConcurrentInterrupt =
                    newStartedStrand(
                        (st, cause, restore) -> {
                          hookRestoreFlags.add(restore);
                          Thread.currentThread().interrupt();
                        },
                        task -> {});
                var _ = deferredConcurrentInterrupt.initiateTimeoutFromTimer();
                try {
                  deferredConcurrentInterrupt.finishDeferredTimeoutOnWaiter(
                      /* waitIfClaimed= */ true);
                  assertThat(Thread.interrupted()).isTrue();
                } finally {
                  var _ = Thread.interrupted();
                }
                assertThat(deferredConcurrentInterrupt.state()).isEqualTo(Strand.State.TIMED_OUT);
                return null;
              });
      run.get(5, SECONDS);
    } finally {
      cancelAndAwaitQuietly(run);
    }

    assertThat(ueh.causes).isEmpty();
    assertThat(listenerSawInterrupted).containsExactly(false, false, false, false, false);
    assertThat(hookRestoreFlags).containsExactly(true, false, false, false, false).inOrder();
  }

  @Test
  public void startupEvents_handlesReentrantAndPreStartupInlineCompletion() throws Exception {
    List<String> recorded = Collections.synchronizedList(new ArrayList<>());
    List<Long> completeRuntimes = Collections.synchronizedList(new ArrayList<>());
    AtomicReference<@Nullable TestCallbackStrand<String>> reentrantCreateTarget =
        new AtomicReference<>();
    AtomicReference<@Nullable TestCallbackStrand<String>> reentrantStartTarget =
        new AtomicReference<>();
    AtomicReference<@Nullable StrandEventTracker> reentrantReadyTrackerTarget =
        new AtomicReference<>();
    RecordingUeh ueh = new RecordingUeh();
    Environment env =
        ueh.overlay(
            Environment.configureOverlay()
                .timingMode(TimingMode.FULL)
                .eventListener(
                    new EventListener() {
                      @Override
                      public void strandCreate() {
                        recorded.add("create");
                        TestCallbackStrand<String> s = reentrantCreateTarget.getAndSet(null);
                        if (s != null && s.claimNaturalFinishing()) {
                          s.publishTerminal(
                              Strand.State.SUCCEEDED, Result.ofValue("reentrant-create"));
                        }
                        StrandEventTracker t = reentrantReadyTrackerTarget.getAndSet(null);
                        if (t != null) {
                          t.onCompleted(Strand.State.CANCELLED);
                        }
                        recorded.add("create-end");
                      }

                      @Override
                      public void strandStart(long delayNanos) {
                        recorded.add("start");
                        TestCallbackStrand<String> s = reentrantStartTarget.getAndSet(null);
                        if (s != null && s.claimNaturalFinishing()) {
                          s.publishTerminal(
                              Strand.State.SUCCEEDED, Result.ofValue("reentrant-start"));
                        }
                        recorded.add("start-end");
                      }

                      @Override
                      public void strandComplete(long runtimeNanos, Strand.State state) {
                        recorded.add("complete:" + state);
                        completeRuntimes.add(runtimeNanos);
                      }
                    })
                .overlay(Environment.defaultEnvironment()));

    StrandsFuture<Void> run = null;
    try {
      run =
          Strands.concurrent(
              env,
              () -> {
                // 1. Re-entrant completion inside strandCreate() and inside strandStart() flushes
                // complete strictly AFTER strandCreate()/strandStart() return with non-negative
                // TimingMode.FULL duration and zero duplicate Create.
                TestCallbackStrand<String> s1 =
                    new TestCallbackStrand<>(Scope.current(), (st, cause, restore) -> {}, () -> {});
                reentrantCreateTarget.set(s1);
                Scope.current().registerOwnedStrand(s1);
                s1.completeStartupEvents();
                assertThat(recorded)
                    .containsExactly(
                        "create", "create-end", "start", "start-end", "complete:SUCCEEDED")
                    .inOrder();
                assertThat(completeRuntimes).hasSize(1);
                assertThat(completeRuntimes.get(0)).isAtLeast(0L);
                assertThat(s1.await()).isEqualTo("reentrant-create");

                recorded.clear();
                completeRuntimes.clear();
                TestCallbackStrand<String> s2 =
                    new TestCallbackStrand<>(Scope.current(), (st, cause, restore) -> {}, () -> {});
                reentrantStartTarget.set(s2);
                Scope.current().registerOwnedStrand(s2);
                s2.completeStartupEvents();
                assertThat(recorded)
                    .containsExactly(
                        "create", "create-end", "start", "start-end", "complete:SUCCEEDED")
                    .inOrder();
                assertThat(completeRuntimes).hasSize(1);
                assertThat(completeRuntimes.get(0)).isAtLeast(0L);
                assertThat(s2.await()).isEqualTo("reentrant-start");

                // 2. Synchronous pre-startup inline completion retains events and defers emission
                // until completeStartupEvents() commits (then nulls events), and trailing
                // completeStartupEvents() is a no-op.
                recorded.clear();
                completeRuntimes.clear();
                TestCallbackStrand<String> s3 =
                    new TestCallbackStrand<>(Scope.current(), (st, cause, restore) -> {}, () -> {});
                assertThat(s3.hasEventsForTesting()).isTrue();
                Scope.current().registerOwnedStrand(s3);
                assertThat(s3.claimNaturalFinishing()).isTrue();
                s3.publishTerminal(Strand.State.SUCCEEDED, Result.ofValue("immediate"));
                assertThat(s3.hasEventsForTesting()).isTrue();
                assertThat(recorded).isEmpty();
                s3.completeStartupEvents();
                assertThat(s3.hasEventsForTesting()).isFalse();
                assertThat(recorded)
                    .containsExactly(
                        "create", "create-end", "start", "start-end", "complete:SUCCEEDED")
                    .inOrder();
                assertThat(completeRuntimes).hasSize(1);
                assertThat(completeRuntimes.get(0)).isAtLeast(0L);
                s3.completeStartupEvents();
                assertThat(recorded)
                    .containsExactly(
                        "create", "create-end", "start", "start-end", "complete:SUCCEEDED")
                    .inOrder();
                assertThat(s3.await()).isEqualTo("immediate");

                // 3. Direct StrandEventTracker: re-entrant onCompleted() inside onCreated() emits
                // Create -> Complete(UNTIMED_NANOS) strictly after strandCreate() returns.
                recorded.clear();
                completeRuntimes.clear();
                StrandEventTracker readyTracker =
                    StrandEventTracker.createIfEnabled(Scope.current().context());
                reentrantReadyTrackerTarget.set(readyTracker);
                readyTracker.onCreated();
                assertThat(recorded)
                    .containsExactly("create", "create-end", "complete:CANCELLED")
                    .inOrder();
                assertThat(completeRuntimes).containsExactly(EventListener.UNTIMED_NANOS);

                // 4. Direct StrandEventTracker: abortBeforeCreated() suppresses subsequent
                // onCreated(), onCreatedAndStarted(), onStarted(), onCompleted(), and unparks an
                // external thread parked inside onStarted() without emitting strandStart.
                recorded.clear();
                StrandEventTracker aborted1 =
                    StrandEventTracker.createIfEnabled(Scope.current().context());
                aborted1.abortBeforeCreated();
                aborted1.onCreated();
                aborted1.onCreatedAndStarted();
                aborted1.onStarted();
                aborted1.onCompleted(Strand.State.SUCCEEDED);
                assertThat(recorded).isEmpty();

                StrandEventTracker aborted2 =
                    StrandEventTracker.createIfEnabled(Scope.current().context());
                CountDownLatch startedThreadRunning = new CountDownLatch(1);
                AtomicReference<@Nullable Throwable> startedThreadErr = new AtomicReference<>();
                Thread starterThread =
                    Thread.ofPlatform()
                        .daemon(true)
                        .start(() -> {
                          try {
                            startedThreadRunning.countDown();
                            aborted2.onStarted();
                          } catch (Throwable t) {
                            startedThreadErr.set(t);
                          }
                        });
                try {
                  assertThat(startedThreadRunning.await(5, SECONDS)).isTrue();
                  awaitThreadWaiting(starterThread);
                } finally {
                  aborted2.abortBeforeCreated();
                  Uninterruptibles.joinUninterruptibly(starterThread, Duration.ofSeconds(5));
                }
                assertThat(starterThread.isAlive()).isFalse();
                assertThat(startedThreadErr.get()).isNull();
                assertThat(recorded).isEmpty();
                return null;
              });
      run.get(5, SECONDS);
    } finally {
      cancelAndAwaitQuietly(run);
    }
    assertThat(ueh.causes).isEmpty();
  }

  @Test
  @InStrand
  public void deferredTimeout_detachesOwnerWhenWaiterWinsBeforeFrameworkVtRuns() throws Exception {
    AtomicReference<@Nullable Runnable> queuedTask = new AtomicReference<>();
    AtomicInteger hookCalls = new AtomicInteger();
    TestCallbackStrand<String> strand =
        newStartedStrand((st, cause, restore) -> hookCalls.incrementAndGet(), queuedTask::set);

    assertThat(strand.initiateTimeoutFromTimer())
        .isEqualTo(AbstractStrand.EarlyTerminationResult.WON_INITIATION);
    CallbackStrand.DeferredTimeout deferred = (CallbackStrand.DeferredTimeout) queuedTask.get();
    assertThat(deferred).isNotNull();
    assertThat(deferred.owner()).isSameInstanceAs(strand);

    // Waiter wins forwarding before the queued framework VT runs: owner must be detached so the
    // queued task never pins the dead strand/scope graph, and running the task later is a no-op.
    strand.finishDeferredTimeoutOnWaiter(/* waitIfClaimed= */ true);
    assertThat(strand.state()).isEqualTo(Strand.State.TIMED_OUT);
    assertThat(hookCalls.get()).isEqualTo(1);
    assertThat(deferred.owner()).isNull();

    deferred.run();
    assertThat(hookCalls.get()).isEqualTo(1);

    // abortUnstarted() detaches and seals a pending DeferredTimeout so neither deferred.run() nor
    // a pre-captured strand reference (finishDeferredTimeoutOnWaiter) can invoke onEarlyTermination
    // after SCOPE_SHUTDOWN commits.
    AtomicReference<@Nullable Runnable> abortQueuedTask = new AtomicReference<>();
    TestCallbackStrand<String> abortedWithDeferred =
        new TestCallbackStrand<>(
            Scope.current(),
            (st, cause, restore) -> hookCalls.incrementAndGet(),
            () -> {},
            abortQueuedTask::set);
    assertThat(abortedWithDeferred.initiateTimeoutFromTimer())
        .isEqualTo(AbstractStrand.EarlyTerminationResult.WON_INITIATION);
    CallbackStrand.DeferredTimeout abortedDeferred =
        (CallbackStrand.DeferredTimeout) abortQueuedTask.get();
    assertThat(abortedDeferred).isNotNull();
    assertThat(abortedDeferred.owner()).isSameInstanceAs(abortedWithDeferred);
    abortedWithDeferred.abortUnstarted();
    assertThat(abortedDeferred.owner()).isNull();
    assertThat(abortedDeferred.getCount()).isEqualTo(0L);
    abortedDeferred.run();
    abortedWithDeferred.finishDeferredTimeoutOnWaiter(/* waitIfClaimed= */ true);
    assertThat(abortedWithDeferred.state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
    assertThat(hookCalls.get()).isEqualTo(1);

    // If a framework VT already claimed DeferredTimeout and is inside onEarlyTermination(),
    // abortUnstarted() drains the forwarder without overwriting TIMED_OUT or double-calling
    // beforeTerminalPublish().
    BlockingHook inFlightHook = new BlockingHook();
    AtomicInteger inFlightBeforePublish = new AtomicInteger();
    TestCallbackStrand<String> inFlightStrand =
        new TestCallbackStrand<>(
            Scope.current(), inFlightHook, inFlightBeforePublish::incrementAndGet);
    CountDownLatch abortStarted = new CountDownLatch(1);
    CountDownLatch abortFinished = new CountDownLatch(1);
    AtomicReference<@Nullable Throwable> abortErr = new AtomicReference<>();
    Thread aborter = null;
    try {
      assertThat(inFlightStrand.initiateTimeoutFromTimer())
          .isEqualTo(AbstractStrand.EarlyTerminationResult.WON_INITIATION);
      assertThat(inFlightHook.entered.await(5, SECONDS)).isTrue();
      aborter =
          Thread.ofPlatform()
              .daemon(true)
              .start(() -> {
                try {
                  abortStarted.countDown();
                  inFlightStrand.abortUnstarted();
                } catch (Throwable t) {
                  abortErr.set(t);
                } finally {
                  abortFinished.countDown();
                }
              });
      assertThat(abortStarted.await(5, SECONDS)).isTrue();
      awaitThreadWaiting(aborter);
      assertThat(abortFinished.getCount()).isEqualTo(1L);
      assertThat(inFlightBeforePublish.get()).isEqualTo(0);
    } finally {
      inFlightHook.release.countDown();
      if (aborter != null) {
        Uninterruptibles.joinUninterruptibly(aborter, Duration.ofSeconds(5));
      }
    }
    assertThat(aborter.isAlive()).isFalse();
    assertThat(abortErr.get()).isNull();
    assertThat(inFlightHook.awaitOk.get()).isTrue();
    assertThat(inFlightHook.calls.get()).isEqualTo(1);
    assertThat(inFlightBeforePublish.get()).isEqualTo(1);
    assertThat(inFlightStrand.state()).isEqualTo(Strand.State.TIMED_OUT);
    assertThat(inFlightStrand.hasEventsForTesting()).isFalse();
  }

  @Test
  public void publishTerminal_clearsEventsRunsPreCasHookAndScrubsInterruptOnInlineCancel()
      throws Exception {
    RecordingUeh ueh = new RecordingUeh();
    List<String> events = Collections.synchronizedList(new ArrayList<>());
    AtomicBoolean completeSawInterrupted = new AtomicBoolean(false);
    AtomicBoolean listenerSawInterrupted = new AtomicBoolean(false);
    Environment env =
        ueh.overlay(
            Environment.configureOverlay()
                .eventListener(
                    new EventListener() {
                      @Override
                      public void strandCreate() {
                        events.add("create");
                      }

                      @Override
                      public void strandStart(long delayNanos) {
                        events.add("start");
                      }

                      @Override
                      public void strandComplete(long runtimeNanos, Strand.State state) {
                        if (Thread.currentThread().isInterrupted()) {
                          completeSawInterrupted.set(true);
                        }
                        events.add("complete:" + state);
                      }
                    })
                .overlay(Environment.defaultEnvironment()));

    StrandsFuture<Void> run = null;
    try {
      run =
          Strands.concurrent(
              env,
              () -> {
                // 1. Pre-CAS ordering + events clearing on natural completion (and initially
                // terminal strand allocates no StrandEventTracker even under an active listener).
                AtomicBoolean cleanupDone = new AtomicBoolean(false);
                AtomicBoolean hookSawNonTerminal = new AtomicBoolean(false);
                AtomicBoolean listenerSawCleanupDone = new AtomicBoolean(false);
                AtomicReference<TestCallbackStrand<String>> naturalRef = new AtomicReference<>();
                TestCallbackStrand<String> natural =
                    newStartedStrand(
                        (st, cause, restore) -> {},
                        () -> {
                          hookSawNonTerminal.set(!naturalRef.get().state().isTerminal());
                          cleanupDone.set(true);
                        });
                naturalRef.set(natural);
                assertThat(natural.hasEventsForTesting()).isTrue();
                assertThat(
                        natural.registerListener(
                            () -> listenerSawCleanupDone.set(cleanupDone.get())))
                    .isNotNull();
                assertThat(natural.claimNaturalFinishing()).isTrue();
                natural.publishTerminal(Strand.State.SUCCEEDED, Result.ofValue("ok"));
                assertThat(hookSawNonTerminal.get()).isTrue();
                assertThat(listenerSawCleanupDone.get()).isTrue();
                assertThat(natural.hasEventsForTesting()).isFalse();
                assertThat(natural.await()).isEqualTo("ok");

                events.clear();
                TestCallbackStrand<String> preDone =
                    new TestCallbackStrand<>(
                        Scope.current(), Strand.State.SUCCEEDED, Result.ofValue("pre"));
                assertThat(preDone.hasEventsForTesting()).isFalse();
                Scope.current().registerOwnedStrand(preDone);
                assertThat(preDone.await()).isEqualTo("pre");
                assertThat(events).isEmpty();

                // 2. Mid-publish interrupt arriving during beforeTerminalPublish() on an initially
                // un-interrupted caller for SCOPE_SHUTDOWN is scrubbed before completion listeners
                // and restored after publishTerminal() returns ([CORE-FAIL-4] #2, [ENV-HOOK-1]).
                events.clear();
                completeSawInterrupted.set(false);
                listenerSawInterrupted.set(false);
                AtomicBoolean midPublishListenerRan = new AtomicBoolean(false);
                TestCallbackStrand<String> midInterrupt =
                    newStartedStrand(
                        (st, cause, restore) -> {}, () -> Thread.currentThread().interrupt());
                assertThat(
                        midInterrupt.registerListener(() -> {
                          midPublishListenerRan.set(true);
                          if (Thread.currentThread().isInterrupted()) {
                            listenerSawInterrupted.set(true);
                          }
                        }))
                    .isNotNull();
                boolean midRestoredInterrupt = false;
                try {
                  assertThat(midInterrupt.tryClaimInlineCancel()).isTrue();
                  midInterrupt.publishTerminal(
                      Strand.State.SCOPE_SHUTDOWN, Result.ofFailure(new ScopeShutdownException()));
                  midRestoredInterrupt = Thread.interrupted();
                } finally {
                  var _ = Thread.interrupted();
                }
                assertThat(midRestoredInterrupt).isTrue();
                assertThat(midPublishListenerRan.get()).isTrue();
                assertThat(completeSawInterrupted.get()).isFalse();
                assertThat(listenerSawInterrupted.get()).isFalse();
                assertThat(midInterrupt.hasEventsForTesting()).isFalse();
                assertThat(events)
                    .containsExactly("create", "start", "complete:SCOPE_SHUTDOWN")
                    .inOrder();

                // 3. tryClaimInlineCancel() + publishTerminal(CANCELLED) on a pre-interrupted
                // caller scrubs interruption before strandComplete and completion listeners, then
                // restores the caller's interrupt flag ([CORE-FAIL-4] #2).
                events.clear();
                completeSawInterrupted.set(false);
                listenerSawInterrupted.set(false);
                AtomicBoolean listenerRan = new AtomicBoolean(false);
                TestCallbackStrand<String> inlineCancelled = newStartedStrand();
                assertThat(inlineCancelled.hasEventsForTesting()).isTrue();
                assertThat(
                        inlineCancelled.registerListener(() -> {
                          listenerRan.set(true);
                          if (Thread.currentThread().isInterrupted()) {
                            listenerSawInterrupted.set(true);
                          }
                        }))
                    .isNotNull();
                boolean restoredInterrupt = false;
                Thread.currentThread().interrupt();
                try {
                  inlineCancelled.applyCancelAndDiscardPolicy();
                  assertThat(inlineCancelled.tryClaimInlineCancel()).isTrue();
                  inlineCancelled.publishTerminal(
                      Strand.State.CANCELLED, Result.ofFailure(new CancellationException()));
                  restoredInterrupt = Thread.interrupted();
                } finally {
                  var _ = Thread.interrupted();
                }
                assertThat(restoredInterrupt).isTrue();
                assertThat(listenerRan.get()).isTrue();
                assertThat(completeSawInterrupted.get()).isFalse();
                assertThat(listenerSawInterrupted.get()).isFalse();
                assertThat(inlineCancelled.hasEventsForTesting()).isFalse();
                assertThat(events)
                    .containsExactly("create", "start", "complete:CANCELLED")
                    .inOrder();

                // 4. Off-thread pre-startup cancel() interrupted while parked in awaitInitDone():
                // SCRUB_AND_RESTORE keeps strandComplete and completion listeners clean while
                // preserving the external caller's concurrent interrupt on return.
                events.clear();
                completeSawInterrupted.set(false);
                listenerSawInterrupted.set(false);
                AtomicBoolean offListenerRan = new AtomicBoolean(false);
                AtomicBoolean offCallerInterruptedOnReturn = new AtomicBoolean(false);
                AtomicReference<@Nullable Throwable> offErr = new AtomicReference<>();
                TestCallbackStrand<String> offCancelled =
                    new TestCallbackStrand<>(Scope.current(), (st, cause, restore) -> {}, () -> {});
                Scope.current().registerOwnedStrand(offCancelled);
                assertThat(
                        offCancelled.registerListener(() -> {
                          offListenerRan.set(true);
                          if (Thread.currentThread().isInterrupted()) {
                            listenerSawInterrupted.set(true);
                          }
                        }))
                    .isNotNull();
                CountDownLatch offCancelEntered = new CountDownLatch(1);
                Thread offCancelThread =
                    Thread.ofPlatform()
                        .daemon(true)
                        .start(() -> {
                          try {
                            offCancelEntered.countDown();
                            offCancelled.cancel();
                            offCallerInterruptedOnReturn.set(Thread.interrupted());
                          } catch (Throwable t) {
                            offErr.set(t);
                          }
                        });
                try {
                  assertThat(offCancelEntered.await(5, SECONDS)).isTrue();
                  awaitThreadWaiting(offCancelThread);
                  offCancelThread.interrupt();
                  long reparkDeadline = System.nanoTime() + SECONDS.toNanos(5);
                  while ((offCancelThread.isInterrupted()
                          || offCancelThread.getState() != Thread.State.WAITING)
                      && offCancelThread.isAlive()
                      && System.nanoTime() < reparkDeadline) {
                    LockSupport.parkNanos(100_000L);
                  }
                  assertThat(offCancelThread.isInterrupted()).isFalse();
                  assertThat(offCancelThread.getState()).isEqualTo(Thread.State.WAITING);
                  offCancelled.completeStartupEvents();
                } finally {
                  offCancelled.completeStartupEvents();
                  Uninterruptibles.joinUninterruptibly(offCancelThread, Duration.ofSeconds(5));
                }
                assertThat(offCancelThread.isAlive()).isFalse();
                assertThat(offErr.get()).isNull();
                assertThat(offListenerRan.get()).isTrue();
                assertThat(completeSawInterrupted.get()).isFalse();
                assertThat(listenerSawInterrupted.get()).isFalse();
                assertThat(offCallerInterruptedOnReturn.get()).isTrue();
                assertThat(offCancelled.hasEventsForTesting()).isFalse();
                assertThat(events)
                    .containsExactly("create", "start", "complete:CANCELLED")
                    .inOrder();
                return null;
              });
      run.get(5, SECONDS);
    } finally {
      cancelAndAwaitQuietly(run);
    }
    assertThat(ueh.causes).isEmpty();
  }

  private static TestCallbackStrand<String> newStartedStrand() {
    return newStartedStrand((st, cause, restore) -> {}, () -> {}, /* deferredDispatcher= */ null);
  }

  private static TestCallbackStrand<String> newStartedStrand(EarlyTermHook hook) {
    return newStartedStrand(hook, () -> {}, /* deferredDispatcher= */ null);
  }

  private static TestCallbackStrand<String> newStartedStrand(
      EarlyTermHook hook, Runnable onPublished) {
    return newStartedStrand(hook, onPublished, /* deferredDispatcher= */ null);
  }

  private static TestCallbackStrand<String> newStartedStrand(
      EarlyTermHook hook, Consumer<Runnable> deferredDispatcher) {
    return newStartedStrand(hook, () -> {}, deferredDispatcher);
  }

  private static TestCallbackStrand<String> newStartedStrand(
      EarlyTermHook hook, Runnable onPublished, @Nullable Consumer<Runnable> deferredDispatcher) {
    TestCallbackStrand<String> strand =
        new TestCallbackStrand<>(Scope.current(), hook, onPublished, deferredDispatcher);
    Scope.current().registerOwnedStrand(strand);
    strand.completeStartupEvents();
    return strand;
  }

  private static void awaitThreadWaiting(Thread thread) {
    long deadline = System.nanoTime() + SECONDS.toNanos(5);
    while (thread.getState() != Thread.State.WAITING
        && thread.isAlive()
        && System.nanoTime() < deadline) {
      LockSupport.parkNanos(100_000L);
    }
    assertThat(thread.getState()).isEqualTo(Thread.State.WAITING);
  }

  private static void cancelAndAwaitQuietly(@Nullable StrandsFuture<?> future) {
    if (future == null) {
      return;
    }
    if (!future.isDone()) {
      var _ = future.cancel(true);
    }
    boolean interrupted = false;
    long deadlineNanos = System.nanoTime() + SECONDS.toNanos(5);
    try {
      while (true) {
        long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0L) {
          return;
        }
        try {
          var _ = future.awaitTermination(Duration.ofNanos(remainingNanos));
          return;
        } catch (InterruptedException e) {
          interrupted = true;
        }
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private static final class BlockingHook implements EarlyTermHook {
    final CountDownLatch entered = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final AtomicBoolean awaitOk = new AtomicBoolean(false);
    final AtomicInteger calls = new AtomicInteger();
    final AtomicReference<@Nullable Boolean> lastRestoreInterrupt = new AtomicReference<>();
    private final @Nullable Runnable beforeEnter;

    BlockingHook() {
      this(null);
    }

    BlockingHook(@Nullable Runnable beforeEnter) {
      this.beforeEnter = beforeEnter;
    }

    @Override
    public void run(Strand.State stopState, Throwable stopCause, boolean restoreAbsorbedInterrupt) {
      calls.incrementAndGet();
      lastRestoreInterrupt.set(restoreAbsorbedInterrupt);
      try {
        if (beforeEnter != null) {
          beforeEnter.run();
        }
      } finally {
        entered.countDown();
      }
      try {
        awaitOk.set(release.await(5, SECONDS));
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private static final class RecordingUeh {
    final List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
    final List<Throwable> causes = Collections.synchronizedList(new ArrayList<>());

    Environment overlay() {
      return overlay(Environment.defaultEnvironment());
    }

    Environment overlay(Environment base) {
      return Environment.configureOverlay()
          .unhandledExceptionHandler((source, cause) -> {
            sources.add(source);
            causes.add(cause);
          })
          .overlay(base);
    }
  }
}
