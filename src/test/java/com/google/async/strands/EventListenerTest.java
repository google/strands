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
import static com.google.async.strands.Strands.scope;
import static com.google.async.strands.Strands.toStrand;
import static com.google.common.truth.Truth.assertThat;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.longThat;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import com.google.async.strands.Environment.UnhandledSource;
import com.google.async.strands.Strand.State;
import com.google.common.testing.TestLogHandler;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.Uninterruptibles;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.logging.Logger;
import org.jspecify.annotations.Nullable;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnit;
import org.mockito.junit.MockitoRule;

@RunWith(JUnit4.class)
public class EventListenerTest {

  private record Escalation(UnhandledSource source, Throwable cause) {}

  private record TrackerCase(StrandEventTracker tracker, List<String> events) {}

  @Rule public final MockitoRule mocks = MockitoJUnit.rule();
  @Mock private EventListener mockListener;

  TestLogHandler logs;

  @Before
  public void setUp() {
    logs = new TestLogHandler();
    Logger.getLogger(ExecutionContext.class.getName()).addHandler(logs);
    logs.clear();
  }

  @After
  public void tearDown() {
    Logger.getLogger(ExecutionContext.class.getName()).removeHandler(logs);
  }

  @Test
  public void scopeEvents_success() throws Exception {
    StrandsFuture<Integer> result =
        Strands.concurrent(createTestEnvironment(), () -> scope(() -> 1));
    assertThat(result.get(5, SECONDS)).isEqualTo(1);
    InOrder order = inOrder(mockListener);
    order.verify(mockListener).scopeCreate();
    order.verify(mockListener).scopeOpen(longThat(n -> n >= 0L));
    order.verify(mockListener).scopeCreate();
    // Inline lexical child scope supplies UNTIMED_NANOS for scopeOpen.
    order.verify(mockListener).scopeOpen(eq(EventListener.UNTIMED_NANOS));
    order.verify(mockListener, times(2)).scopeClose(longThat(n -> n >= 0L));
    verifyNoMoreInteractions(mockListener);
    assertThat(logs.getStoredLogRecords()).isEmpty();
  }

  @Test
  public void strandEvents_success() throws Exception {
    StrandsFuture<Integer> result =
        Strands.concurrent(createTestEnvironment(), () -> async(() -> 1).await());
    assertThat(result.get(5, SECONDS)).isEqualTo(1);
    verifySingleStrandLifecycleInOrder(State.SUCCEEDED, /* timed= */ true);
  }

  @Test
  public void strandEvents_timingModeOff_receivesUntimedNanos() throws Exception {
    Environment env = envWith(mockListener, TimingMode.OFF);

    StrandsFuture<Integer> result = Strands.concurrent(env, () -> async(() -> 1).await());
    assertThat(result.get(5, SECONDS)).isEqualTo(1);
    verifySingleStrandLifecycleInOrder(State.SUCCEEDED, /* timed= */ false);
  }

  @Test
  public void strandEvents_failure() {
    RuntimeException boom = new RuntimeException("failed");
    StrandsFuture<Integer> result =
        Strands.concurrent(
            createTestEnvironment(),
            () -> {
              Strand<Integer> s1 =
                  async(() -> {
                    throw boom;
                  });
              return s1.await();
            });
    ExecutionException e = assertThrows(ExecutionException.class, () -> result.get(5, SECONDS));
    assertThat(e).hasCauseThat().isSameInstanceAs(boom);
    verifySingleStrandLifecycleInOrder(State.FAILED, /* timed= */ true);
  }

  @Test
  public void strandEvents_cancelled() {
    CountDownLatch running = new CountDownLatch(1);
    CountDownLatch cancelled = new CountDownLatch(1);
    StrandsFuture<Integer> result =
        Strands.concurrent(
            createTestEnvironment(),
            () -> {
              Strand<Integer> s1 =
                  async(() -> {
                    running.countDown();
                    cancelled.await();
                    return 1;
                  });
              assertThat(running.await(5, SECONDS)).isTrue();
              s1.cancel();
              return s1.await();
            });
    ExecutionException e = assertThrows(ExecutionException.class, () -> result.get(5, SECONDS));
    assertThat(e).hasCauseThat().isInstanceOf(CancellationException.class);
    assertThat(result.isCancelled()).isFalse();
    verifySingleStrandLifecycleInOrder(State.CANCELLED, /* timed= */ true);
  }

  @Test
  public void strandEvents_timeout() {
    CountDownLatch running = new CountDownLatch(1);
    CountDownLatch latch = new CountDownLatch(1);
    StrandsFuture<Integer> result =
        Strands.concurrent(
            createTestEnvironment(),
            () -> {
              Strand<Integer> s1 =
                  async(() -> {
                    running.countDown();
                    latch.await();
                    return 1;
                  });
              assertThat(running.await(5, SECONDS)).isTrue();
              return s1.awaitCancellingAfter(Duration.ofMillis(10));
            });
    ExecutionException e = assertThrows(ExecutionException.class, () -> result.get(5, SECONDS));
    assertThat(e).hasCauseThat().isInstanceOf(TimeoutException.class);
    verifySingleStrandLifecycleInOrder(State.TIMED_OUT, /* timed= */ true);
  }

  @Test
  public void strandEvents_scopeShutdown() throws Exception {
    CountDownLatch running = new CountDownLatch(1);
    StrandsFuture<String> result =
        Strands.concurrent(
            createTestEnvironment(),
            () -> {
              var _ =
                  async(() -> {
                    running.countDown();
                    new CountDownLatch(1).await();
                    return 1;
                  });
              assertThat(running.await(5, SECONDS)).isTrue();
              return "done";
            });
    assertThat(result.get(5, SECONDS)).isEqualTo("done");
    verifySingleStrandLifecycleInOrder(State.SCOPE_SHUTDOWN, /* timed= */ true);
  }

  @Test
  public void strandEvents_preCancelledReadyStrand_skipsStrandStart() throws Exception {
    List<String> events = Collections.synchronizedList(new ArrayList<>());
    Environment env = envWith(recordingListener(events), TimingMode.FULL);

    StrandsFuture<Void> future =
        Strands.concurrent(
            env,
            () -> {
              // Because we hold the single-execution permit, s1 stays READY until we yield.
              Strand<Integer> s1 = async(() -> 1);
              s1.cancel();
              var _ = s1.awaitResult();
              return null;
            });
    future.get(5, SECONDS);

    assertThat(events).containsExactly("create", "complete:CANCELLED:-1").inOrder();
  }

  @Test
  public void strandEvents_immediateTerminalStrands_emitCreateAndCompleteWithoutStart()
      throws Exception {
    List<String> events = Collections.synchronizedList(new ArrayList<>());
    Environment env = envWith(recordingListener(events), TimingMode.FULL);

    StrandsFuture<Void> future =
        Strands.concurrent(
            env,
            () -> {
              Strand<Integer> ok = toStrand(Futures.immediateFuture(42));
              assertThat(ok.await()).isEqualTo(42);
              Strand<Integer> failed =
                  toStrand(Futures.immediateFailedFuture(new IllegalStateException("x")));
              assertThat(failed.awaitResult().isFailed()).isTrue();
              return null;
            });
    future.get(5, SECONDS);

    assertThat(events)
        .containsExactly("create", "complete:SUCCEEDED:-1", "create", "complete:FAILED:-1")
        .inOrder();
  }

  @Test
  public void strandEvents_race_success() throws Exception {
    CountDownLatch wait = new CountDownLatch(1);
    CountDownLatch losersStarted = new CountDownLatch(2);
    StrandsFuture<Integer> result =
        Strands.concurrent(
            createTestEnvironment(),
            () -> {
              Strand<Integer> s1 =
                  async(() -> {
                    losersStarted.countDown();
                    wait.await();
                    return 1;
                  });
              Strand<Integer> s2 =
                  async(() -> {
                    losersStarted.countDown();
                    wait.await();
                    return 2;
                  });
              Strand<Integer> s3 =
                  async(() -> {
                    assertThat(losersStarted.await(5, SECONDS)).isTrue();
                    return 3;
                  });
              return compose(s1, s2, s3).firstSuccessful().await();
            });
    assertThat(result.get(5, SECONDS)).isEqualTo(3);
    verify(mockListener).scopeCreate();
    verify(mockListener).scopeOpen(longThat(n -> n >= 0L));
    verify(mockListener).scopeClose(longThat(n -> n >= 0L));
    verify(mockListener, times(4)).strandCreate();
    verify(mockListener, times(4)).strandStart(longThat(n -> n >= 0L));
    verify(mockListener, times(2)).strandComplete(longThat(n -> n >= 0L), eq(State.SUCCEEDED));
    verify(mockListener, times(2)).strandComplete(longThat(n -> n >= 0L), eq(State.CANCELLED));
    verifyNoMoreInteractions(mockListener);
    assertThat(logs.getStoredLogRecords()).isEmpty();
  }

  @Test
  public void defaultsAndEmpty_areIndependentCallableNoOps() {
    assertThat(EventListener.UNTIMED_NANOS).isEqualTo(-1L);

    // Verify EMPTY and every default method are independent no-ops that never cross-delegate.
    for (EventListener listener :
        new EventListener[] {spy(EventListener.EMPTY), spy(new EventListener() {})}) {
      listener.scopeCreate();
      listener.scopeOpen(10L);
      listener.scopeOpen();
      listener.scopeClose(20L);
      listener.strandCreate();
      listener.strandReady(30L);
      listener.strandStart(40L);
      listener.strandComplete(50L, State.SUCCEEDED);

      verify(listener).scopeCreate();
      verify(listener).scopeOpen(10L);
      verify(listener).scopeOpen();
      verify(listener).scopeClose(20L);
      verify(listener).strandCreate();
      verify(listener).strandReady(30L);
      verify(listener).strandStart(40L);
      verify(listener).strandComplete(50L, State.SUCCEEDED);
      verifyNoMoreInteractions(listener);
    }
  }

  @Test
  public void timingMode_effectiveFor_respectsModeAndSampleRate() {
    Object constantHashProbe = new ConstantHashKey();
    assertThat(TimingMode.OFF.effectiveFor(constantHashProbe)).isEqualTo(TimingMode.OFF);
    assertThat(TimingMode.FULL.effectiveFor(constantHashProbe)).isEqualTo(TimingMode.FULL);

    int fullCount = 0;
    for (int i = 0; i < 65_536; i++) {
      Object constantHashKey = new ConstantHashKey();
      TimingMode effective = TimingMode.SAMPLE.effectiveFor(constantHashKey);
      assertThat(effective).isAnyOf(TimingMode.FULL, TimingMode.OFF);
      assertThat(TimingMode.SAMPLE.effectiveFor(constantHashKey)).isEqualTo(effective);
      if (effective == TimingMode.FULL) {
        fullCount++;
      }
    }
    assertThat(fullCount).isGreaterThan(384);
    assertThat(fullCount).isLessThan(660);
  }

  @Test
  public void timingMode_sample_isTreeCoherentAcrossScopesStrandsAndPeers() throws Exception {
    int sampledTrees = 0;
    int unsampledTrees = 0;

    for (int i = 0; i < 4096 && (sampledTrees < 3 || unsampledTrees < 3); i++) {
      List<Long> scopeOpens = Collections.synchronizedList(new ArrayList<>());
      List<Long> timedDurations = Collections.synchronizedList(new ArrayList<>());
      EventListener collector =
          new EventListener() {
            @Override
            public void scopeOpen(long delayNanos) {
              scopeOpens.add(delayNanos);
            }

            @Override
            public void scopeClose(long runtimeNanos) {
              timedDurations.add(runtimeNanos);
            }

            @Override
            public void strandStart(long delayNanos) {
              timedDurations.add(delayNanos);
            }

            @Override
            public void strandComplete(long runtimeNanos, State state) {
              timedDurations.add(runtimeNanos);
            }
          };

      Environment sampledEnv = envWith(collector, TimingMode.SAMPLE);

      AtomicReference<StrandsFuture<String>> peerRef = new AtomicReference<>();
      StrandsFuture<String> mainFuture =
          Strands.concurrent(
              sampledEnv,
              () -> {
                peerRef.set(
                    StrandsInterop.findCurrentExecutionTreeHandle()
                        .orElseThrow()
                        .tryRunIndependentTopLevelScope(() -> "peer")
                        .orElseThrow());
                var _ = scope(() -> "inline-child");
                return async(() -> "active-strand").await();
              });
      assertThat(mainFuture.get(5, SECONDS)).isEqualTo("active-strand");
      assertThat(peerRef.get().get(5, SECONDS)).isEqualTo("peer");

      // 3 scopeClose (Main, inline Child, Peer) + 1 strandStart + 1 strandComplete = 5 timed sites.
      assertThat(timedDurations).hasSize(5);
      // 3 scopeOpen (2 queued Top-Level Scopes + 1 inline Child Scope that is always UNTIMED).
      assertThat(scopeOpens).hasSize(3);

      long timedScopeOpens = scopeOpens.stream().filter(d -> d >= 0).count();
      long untimedScopeOpens =
          scopeOpens.stream().filter(d -> d == EventListener.UNTIMED_NANOS).count();
      long timedCount = timedDurations.stream().filter(d -> d >= 0).count();
      long untimedCount =
          timedDurations.stream().filter(d -> d == EventListener.UNTIMED_NANOS).count();

      if (timedCount == 5) {
        assertThat(untimedCount).isEqualTo(0);
        assertThat(timedScopeOpens).isEqualTo(2);
        assertThat(untimedScopeOpens).isEqualTo(1);
        sampledTrees++;
      } else {
        assertThat(timedCount).isEqualTo(0);
        assertThat(untimedCount).isEqualTo(5);
        assertThat(timedScopeOpens).isEqualTo(0);
        assertThat(untimedScopeOpens).isEqualTo(3);
        unsampledTrees++;
      }
    }

    assertThat(sampledTrees).isAtLeast(3);
    assertThat(unsampledTrees).isAtLeast(3);

    // Nested Strands.concurrent() inheriting an enclosing SAMPLE Environment rolls its own
    // independent tree sampling decision rather than pinning all descendants to the parent's roll.
    AtomicBoolean observedDivergentNestedTree = new AtomicBoolean(false);
    Environment inheritedSampleEnv = envWith(new EventListener() {}, TimingMode.SAMPLE);
    Strands.concurrent(
            inheritedSampleEnv,
            () -> {
              boolean outerTimed = Scope.current().context().shouldTime();
              for (int i = 0; i < 4096 && !observedDivergentNestedTree.get(); i++) {
                boolean nestedTimed =
                    Strands.concurrent(() -> Scope.current().context().shouldTime())
                        .get(5, SECONDS);
                if (nestedTimed != outerTimed) {
                  observedDivergentNestedTree.set(true);
                }
              }
              return null;
            })
        .get(5, SECONDS);
    assertThat(observedDivergentNestedTree.get()).isTrue();
  }

  @Test
  public void eventListener_hostileExceptionToStringAndInterruptClear_isolatedCleanly()
      throws Exception {
    RuntimeException hostile =
        new RuntimeException("hostile") {
          @Override
          public String getMessage() {
            throw new IllegalStateException("getMessage exploded");
          }

          @Override
          public String toString() {
            throw new IllegalStateException("toString exploded");
          }
        };
    AtomicBoolean openSawInterrupt = new AtomicBoolean(false);
    AtomicBoolean closeSawInterrupt = new AtomicBoolean(false);
    AtomicBoolean bodyStillInterruptedAfterOpen = new AtomicBoolean(false);
    AtomicBoolean callerStillInterruptedAfterClose = new AtomicBoolean(false);
    AtomicInteger strandCompleteCalls = new AtomicInteger();
    List<Escalation> escalations = new CopyOnWriteArrayList<>();

    EventListener hostileListener =
        new EventListener() {
          @Override
          public void scopeCreate() {
            throw hostile;
          }

          @Override
          public void scopeOpen(long delayNanos) {
            if (Thread.interrupted()) {
              openSawInterrupt.set(true);
            }
            throw hostile;
          }

          @Override
          public void scopeClose(long runtimeNanos) {
            if (Thread.interrupted()) {
              closeSawInterrupt.set(true);
            }
            throw hostile;
          }

          @Override
          public void strandCreate() {
            throw hostile;
          }

          @Override
          public void strandStart(long delayNanos) {
            throw hostile;
          }

          @Override
          public void strandComplete(long runtimeNanos, State state) {
            strandCompleteCalls.incrementAndGet();
            throw hostile;
          }
        };

    Environment env =
        Environment.configureOverlay()
            .eventListener(hostileListener)
            .timingMode(TimingMode.FULL)
            .unhandledExceptionHandler(
                (source, cause) -> escalations.add(new Escalation(source, cause)))
            .overlay(new Environment() {});
    String result =
        Strands.concurrent(
                env,
                () -> {
                  Strand<String> child = async(() -> "isolated-ok");
                  String childValue = child.await();
                  // Pre-interrupt before inline child scope() so scopeOpen & scopeClose run on an
                  // interrupted thread; hostile listener clears the bit and throws, yet
                  // Exceptions.runIsolated must restore the interrupt bit across both callbacks.
                  Thread.currentThread().interrupt();
                  try {
                    String inner =
                        scope(() -> {
                          bodyStillInterruptedAfterOpen.set(Thread.currentThread().isInterrupted());
                          return childValue;
                        });
                    callerStillInterruptedAfterClose.set(Thread.currentThread().isInterrupted());
                    return inner;
                  } finally {
                    var _ = Thread.interrupted();
                  }
                })
            .get(5, SECONDS);
    assertThat(result).isEqualTo("isolated-ok");
    assertThat(strandCompleteCalls.get()).isEqualTo(1);
    assertThat(openSawInterrupt.get()).isTrue();
    assertThat(closeSawInterrupt.get()).isTrue();
    assertThat(bodyStillInterruptedAfterOpen.get()).isTrue();
    assertThat(callerStillInterruptedAfterClose.get()).isTrue();
    // EventListener failures are strictly isolated and must never escalate to UEH ([ENV-HOOK-1]).
    assertThat(escalations).isEmpty();
  }

  @Test
  public void strandEventTracker_factoryCausalOrderingZeroQueueAndTimedEdges() throws Exception {
    // 1. Factory returns null for EMPTY, base tracker for untimed, Timed subclass for FULL.
    ExecutionContext emptyCtx = ExecutionContext.createForNewTree(Environment.defaultEnvironment());
    assertThat(StrandEventTracker.createIfEnabled(emptyCtx)).isNull();

    // 2. READY strand where child thread calls onStarted() BEFORE creator calls onCreated():
    // child parks until creator emits strandCreate(), preserving causal ordering.
    TrackerCase untimedCase = newTrackerCase(TimingMode.OFF);
    assertThat(untimedCase.tracker()).isNotInstanceOf(StrandEventTracker.Timed.class);
    CountDownLatch startedEntered = new CountDownLatch(1);
    CountDownLatch startedReturned = new CountDownLatch(1);
    AtomicReference<@Nullable Throwable> workerErr = new AtomicReference<>();
    Thread worker =
        Thread.ofVirtual()
            .start(() -> {
              try {
                startedEntered.countDown();
                untimedCase.tracker().onStarted();
                untimedCase.tracker().onStarted(); // Duplicate onStarted() is a no-op.
                assertThat(untimedCase.tracker().onCompleted(State.SUCCEEDED)).isTrue();
                assertThat(untimedCase.tracker().onCompleted(State.FAILED)).isTrue();
              } catch (Throwable t) {
                workerErr.set(t);
              } finally {
                startedReturned.countDown();
              }
            });
    try {
      assertThat(startedEntered.await(5, SECONDS)).isTrue();
      awaitThreadState(worker, Thread.State.WAITING);
      assertThat(untimedCase.events()).isEmpty();
      untimedCase.tracker().onCreated();
      untimedCase.tracker().onCreated(); // Duplicate onCreated() is a no-op.
      assertThat(startedReturned.await(5, SECONDS)).isTrue();
    } finally {
      untimedCase.tracker().onCreated();
      Uninterruptibles.joinUninterruptibly(worker, Duration.ofSeconds(5));
    }
    assertThat(worker.isAlive()).isFalse();
    assertThat(workerErr.get()).isNull();
    assertThat(untimedCase.events())
        .containsExactly("create", "start:-1", "complete:SUCCEEDED:-1")
        .inOrder();

    // 3. Zero-queue RUNNING strand: external thread calls onCompleted() racing ahead of creator's
    // onCreatedAndStarted() -> creator emits create+start(-1), external emits complete.
    TrackerCase runningCase = newTrackerCase(TimingMode.FULL);
    assertThat(runningCase.tracker()).isInstanceOf(StrandEventTracker.Timed.class);
    CountDownLatch extEntered = new CountDownLatch(1);
    CountDownLatch extDone = new CountDownLatch(1);
    AtomicReference<@Nullable Throwable> extErr = new AtomicReference<>();
    Thread ext =
        Thread.ofVirtual()
            .start(() -> {
              try {
                extEntered.countDown();
                assertThat(runningCase.tracker().onCompleted(State.SUCCEEDED)).isTrue();
              } catch (Throwable t) {
                extErr.set(t);
              } finally {
                extDone.countDown();
              }
            });
    try {
      assertThat(extEntered.await(5, SECONDS)).isTrue();
      awaitThreadState(ext, Thread.State.WAITING);
      assertThat(runningCase.events()).isEmpty();
      // Duplicate onCompleted() while startup has not committed must return false so the caller
      // does not release the tracker while ext is still parked in awaitInitDone().
      assertThat(runningCase.tracker().onCompleted(State.FAILED)).isFalse();
      assertThat(runningCase.tracker().onCreatedAndStarted()).isFalse();
      assertThat(runningCase.tracker().onCreatedAndStarted()).isFalse();
      assertThat(extDone.await(5, SECONDS)).isTrue();
    } finally {
      runningCase.tracker().onCreatedAndStarted();
      Uninterruptibles.joinUninterruptibly(ext, Duration.ofSeconds(5));
    }
    assertThat(ext.isAlive()).isFalse();
    assertThat(extErr.get()).isNull();
    assertThat(runningCase.events()).hasSize(3);
    assertThat(runningCase.events().get(0)).isEqualTo("create");
    assertThat(runningCase.events().get(1)).isEqualTo("start:-1");
    assertTimedComplete(runningCase.events().get(2), State.SUCCEEDED);

    // 4. Zero-queue RUNNING strand: synchronous direct-executor completion on creator thread
    // BEFORE onCreatedAndStarted() defers strandComplete until onCreatedAndStarted() emits
    // create -> start(-1) and flushes complete without self-deadlock.
    TrackerCase inlineCase = newTrackerCase(TimingMode.FULL);
    assertThat(inlineCase.tracker().onCompleted(State.FAILED)).isFalse();
    // Duplicate onCompleted() before startup commits also returns false (tracker still needed).
    assertThat(inlineCase.tracker().onCompleted(State.SUCCEEDED)).isFalse();
    assertThat(inlineCase.events()).isEmpty();
    assertThat(inlineCase.tracker().onCreatedAndStarted()).isTrue();
    assertThat(inlineCase.tracker().onCreatedAndStarted()).isFalse();
    assertThat(inlineCase.events()).hasSize(3);
    assertThat(inlineCase.events().get(0)).isEqualTo("create");
    assertThat(inlineCase.events().get(1)).isEqualTo("start:-1");
    assertTimedComplete(inlineCase.events().get(2), State.FAILED);

    // 5. Inline creator-thread onCompleted() prior to onCreated() emits create + complete without
    // fabricating strandStart(-1).
    TrackerCase inlinePreCancelCase = newTrackerCase(TimingMode.FULL);
    assertThat(inlinePreCancelCase.tracker().onCompleted(State.CANCELLED)).isFalse();
    assertThat(inlinePreCancelCase.events()).isEmpty();
    inlinePreCancelCase.tracker().onCreated();
    assertThat(inlinePreCancelCase.events())
        .containsExactly("create", "complete:CANCELLED:-1")
        .inOrder();

    // 6. Multi-waiter Treiber stack + parked waiter interrupt preservation in awaitInitDone() for
    // both onStarted() and onCompleted(..., PRESERVE). Park w1 (onStarted) BEFORE starting w2
    // (onCompleted) so w2 cannot claim completeClaimed before w1 enters awaitInitDone().
    TrackerCase multiCase = newTrackerCase(TimingMode.OFF);
    CountDownLatch w1Entered = new CountDownLatch(1);
    CountDownLatch w2Entered = new CountDownLatch(1);
    AtomicBoolean w1InterruptedPreserved = new AtomicBoolean(false);
    AtomicBoolean w2InterruptedPreserved = new AtomicBoolean(false);
    AtomicReference<@Nullable Throwable> w1Err = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> w2Err = new AtomicReference<>();
    Thread w1 =
        Thread.ofVirtual()
            .start(() -> {
              try {
                w1Entered.countDown();
                multiCase.tracker().onStarted();
                w1InterruptedPreserved.set(Thread.interrupted());
              } catch (Throwable t) {
                w1Err.set(t);
              }
            });
    Thread w2 = null;
    try {
      assertThat(w1Entered.await(5, SECONDS)).isTrue();
      awaitThreadState(w1, Thread.State.WAITING);
      w2 =
          Thread.ofVirtual()
              .start(() -> {
                try {
                  w2Entered.countDown();
                  assertThat(multiCase.tracker().onCompleted(State.SUCCEEDED)).isTrue();
                  w2InterruptedPreserved.set(Thread.interrupted());
                } catch (Throwable t) {
                  w2Err.set(t);
                }
              });
      assertThat(w2Entered.await(5, SECONDS)).isTrue();
      awaitThreadState(w2, Thread.State.WAITING);
      assertThat(multiCase.events()).isEmpty();
      // Interrupt both w1 (onStarted) and w2 (onCompleted/PRESERVE) and wait for awaitInitDone()
      // to consume each interrupt bit and re-park.
      interruptAndAwaitRepark(w1);
      interruptAndAwaitRepark(w2);
      multiCase.tracker().onCreated();
    } finally {
      multiCase.tracker().onCreated();
      Uninterruptibles.joinUninterruptibly(w1, Duration.ofSeconds(5));
      if (w2 != null) {
        Uninterruptibles.joinUninterruptibly(w2, Duration.ofSeconds(5));
      }
    }
    assertThat(w1.isAlive()).isFalse();
    assertThat(w2.isAlive()).isFalse();
    assertThat(w1Err.get()).isNull();
    assertThat(w2Err.get()).isNull();
    assertThat(w1InterruptedPreserved.get()).isTrue();
    assertThat(w2InterruptedPreserved.get()).isTrue();
    assertThat(multiCase.events()).hasSize(3);
    assertThat(multiCase.events().get(0)).isEqualTo("create");
    assertThat(multiCase.events().subList(1, 3))
        .containsExactly("start:-1", "complete:SUCCEEDED:-1");

    // 7. Timed READY strand where recordCreateTime() was skipped emits UNTIMED_NANOS for delay,
    // onStarted() after onCompleted() is ignored, INIT_DONE is irreversible against a late
    // abortBeforeCreated(), and abortBeforeCreated() returns true on direct/parked onCompleted().
    TrackerCase noCreateTimeCase = newTrackerCase(TimingMode.FULL);
    noCreateTimeCase.tracker().onCreated();
    noCreateTimeCase.tracker().onStarted();
    assertThat(noCreateTimeCase.tracker().onCompleted(State.SUCCEEDED)).isTrue();
    assertThat(noCreateTimeCase.events()).hasSize(3);
    assertThat(noCreateTimeCase.events().get(0)).isEqualTo("create");
    assertThat(noCreateTimeCase.events().get(1)).isEqualTo("start:-1");
    assertTimedComplete(noCreateTimeCase.events().get(2), State.SUCCEEDED);

    TrackerCase preCancelledCase = newTrackerCase(TimingMode.FULL);
    preCancelledCase.tracker().onCreated();
    assertThat(preCancelledCase.tracker().onCompleted(State.CANCELLED)).isTrue();
    preCancelledCase.tracker().onStarted(); // Must be ignored after completion.
    assertThat(preCancelledCase.events())
        .containsExactly("create", "complete:CANCELLED:-1")
        .inOrder();

    TrackerCase doneThenAbortCase = newTrackerCase(TimingMode.OFF);
    doneThenAbortCase.tracker().onCreated();
    doneThenAbortCase.tracker().abortBeforeCreated();
    assertThat(doneThenAbortCase.tracker().onCompleted(State.SUCCEEDED)).isTrue();
    assertThat(doneThenAbortCase.events())
        .containsExactly("create", "complete:SUCCEEDED:-1")
        .inOrder();

    TrackerCase abortedDirectCase = newTrackerCase(TimingMode.OFF);
    abortedDirectCase.tracker().abortBeforeCreated();
    assertThat(abortedDirectCase.tracker().onCompleted(State.SUCCEEDED)).isTrue();
    assertThat(abortedDirectCase.events()).isEmpty();

    TrackerCase abortedParkedCase = newTrackerCase(TimingMode.OFF);
    CountDownLatch abortedParkedEntered = new CountDownLatch(1);
    AtomicReference<@Nullable Throwable> abortedParkedErr = new AtomicReference<>();
    Thread abortedParked =
        Thread.ofVirtual()
            .start(() -> {
              try {
                abortedParkedEntered.countDown();
                assertThat(abortedParkedCase.tracker().onCompleted(State.SUCCEEDED)).isTrue();
              } catch (Throwable t) {
                abortedParkedErr.set(t);
              }
            });
    try {
      assertThat(abortedParkedEntered.await(5, SECONDS)).isTrue();
      awaitThreadState(abortedParked, Thread.State.WAITING);
      abortedParkedCase.tracker().abortBeforeCreated();
    } finally {
      abortedParkedCase.tracker().abortBeforeCreated();
      Uninterruptibles.joinUninterruptibly(abortedParked, Duration.ofSeconds(5));
    }
    assertThat(abortedParked.isAlive()).isFalse();
    assertThat(abortedParkedErr.get()).isNull();
    assertThat(abortedParkedCase.events()).isEmpty();

    // 8. InterruptHandling modes on late awaitInitDone() and deferred inline interrupts:
    // (a) SCRUB_AND_DISCARD (exiting AsyncStrand VT in Stage 5): scrubs before strandComplete and
    // leaves interrupt cleared afterward ([CORE-FAIL-4] #2).
    // (b) SCRUB_AND_RESTORE (live CallbackStrand early termination): scrubs strictly across
    // strandComplete and restores interrupt afterward ([ENV-HOOK-1]), on both parked awaitInitDone
    // and creator-thread deferred inline flush.
    assertInterruptHandlingAfterAwait(
        StrandEventTracker.InterruptHandling.SCRUB_AND_DISCARD,
        /* expectedCompleteSawInterrupted= */ false,
        /* expectedPostCompleteInterrupted= */ false);
    assertInterruptHandlingAfterAwait(
        StrandEventTracker.InterruptHandling.SCRUB_AND_RESTORE,
        /* expectedCompleteSawInterrupted= */ false,
        /* expectedPostCompleteInterrupted= */ true);

    AtomicBoolean inlineCompleteSawInterrupted = new AtomicBoolean(true);
    List<String> inlineScrubEvents = Collections.synchronizedList(new ArrayList<>());
    StrandEventTracker inlineScrubTracker =
        StrandEventTracker.createIfEnabled(
            ExecutionContext.createForNewTree(
                envWith(
                    new EventListener() {
                      @Override
                      public void strandCreate() {
                        inlineScrubEvents.add("create");
                      }

                      @Override
                      public void strandStart(long delayNanos) {
                        inlineScrubEvents.add("start");
                      }

                      @Override
                      public void strandComplete(long runtimeNanos, State state) {
                        inlineCompleteSawInterrupted.set(Thread.currentThread().isInterrupted());
                        inlineScrubEvents.add("complete:" + state);
                      }
                    },
                    TimingMode.OFF)));
    assertThat(inlineScrubTracker).isNotNull();
    assertThat(
            inlineScrubTracker.onCompleted(
                State.CANCELLED, StrandEventTracker.InterruptHandling.SCRUB_AND_RESTORE))
        .isFalse();
    boolean inlinePostInterrupted = false;
    Thread.currentThread().interrupt();
    try {
      assertThat(inlineScrubTracker.onCreatedAndStarted()).isTrue();
      inlinePostInterrupted = Thread.interrupted();
    } finally {
      var _ = Thread.interrupted();
    }
    assertThat(inlineCompleteSawInterrupted.get()).isFalse();
    assertThat(inlinePostInterrupted).isTrue();
    assertThat(inlineScrubEvents)
        .containsExactly("create", "start", "complete:CANCELLED")
        .inOrder();
  }

  private static void assertInterruptHandlingAfterAwait(
      StrandEventTracker.InterruptHandling mode,
      boolean expectedCompleteSawInterrupted,
      boolean expectedPostCompleteInterrupted)
      throws Exception {
    AtomicBoolean completeSawInterrupted = new AtomicBoolean(!expectedCompleteSawInterrupted);
    AtomicBoolean postCompleteInterrupted = new AtomicBoolean(!expectedPostCompleteInterrupted);
    List<String> events = Collections.synchronizedList(new ArrayList<>());
    Environment env =
        envWith(
            new EventListener() {
              @Override
              public void strandCreate() {
                events.add("create");
              }

              @Override
              public void strandComplete(long runtimeNanos, State state) {
                completeSawInterrupted.set(Thread.currentThread().isInterrupted());
                events.add("complete:" + state);
              }
            },
            TimingMode.OFF);
    StrandEventTracker tracker =
        StrandEventTracker.createIfEnabled(ExecutionContext.createForNewTree(env));
    assertThat(tracker).isNotNull();
    CountDownLatch entered = new CountDownLatch(1);
    AtomicReference<@Nullable Throwable> err = new AtomicReference<>();
    Thread waiter =
        Thread.ofVirtual()
            .start(() -> {
              try {
                entered.countDown();
                assertThat(tracker.onCompleted(State.CANCELLED, mode)).isTrue();
                postCompleteInterrupted.set(Thread.interrupted());
              } catch (Throwable t) {
                err.set(t);
              }
            });
    try {
      assertThat(entered.await(5, SECONDS)).isTrue();
      awaitThreadState(waiter, Thread.State.WAITING);
      interruptAndAwaitRepark(waiter);
      tracker.onCreated();
    } finally {
      tracker.onCreated();
      Uninterruptibles.joinUninterruptibly(waiter, Duration.ofSeconds(5));
    }
    assertThat(waiter.isAlive()).isFalse();
    assertThat(err.get()).isNull();
    assertThat(completeSawInterrupted.get()).isEqualTo(expectedCompleteSawInterrupted);
    assertThat(postCompleteInterrupted.get()).isEqualTo(expectedPostCompleteInterrupted);
    assertThat(events).containsExactly("create", "complete:CANCELLED").inOrder();
  }

  @Test
  public void topLevelScope_launchRollback_discardsCapturedContextWithoutEmittingScopeCreate() {
    List<String> events = Collections.synchronizedList(new ArrayList<>());
    AtomicInteger discardCalls = new AtomicInteger();

    // 1. op.apply() returning null or throwing fails synchronously with 0 discard / 0 events.
    Environment nullApplyEnv =
        Environment.configureOverlay()
            .eventListener(recordingScopeListener(events))
            .overlay(
                envWithContextOp(
                    new ContextPropagationOperator() {
                      @Override
                      @SuppressWarnings("nullness") // Deliberately returning null.
                      public Runnable apply(Runnable task) {
                        return null;
                      }

                      @Override
                      public void discard(Runnable wrapped) {
                        discardCalls.incrementAndGet();
                      }
                    }));
    assertThrows(NullPointerException.class, () -> Strands.concurrent(nullApplyEnv, () -> 1));

    IllegalStateException applyBoom = new IllegalStateException("top-level apply boom");
    Environment throwingApplyEnv =
        Environment.configureOverlay()
            .eventListener(recordingScopeListener(events))
            .overlay(
                envWithContextOp(
                    new ContextPropagationOperator() {
                      @Override
                      public Runnable apply(Runnable task) {
                        throw applyBoom;
                      }

                      @Override
                      public void discard(Runnable wrapped) {
                        discardCalls.incrementAndGet();
                      }
                    }));
    IllegalStateException caughtApply =
        assertThrows(
            IllegalStateException.class, () -> Strands.concurrent(throwingApplyEnv, () -> 1));
    assertThat(caughtApply).isSameInstanceAs(applyBoom);
    assertThat(discardCalls.get()).isEqualTo(0);
    assertThat(events).isEmpty();

    // 2. backingExecutor rejecting vt.start() calls op.discard(wrapped) once, attaches any
    // discard throw as suppressed on the launch failure, and emits zero scopeCreate events.
    RejectedExecutionException launchBoom = new RejectedExecutionException("executor full");
    IllegalStateException discardBoom = new IllegalStateException("discard boom");
    AtomicReference<@Nullable Runnable> capturedWrapped = new AtomicReference<>();
    AtomicReference<@Nullable Runnable> discardedWrapped = new AtomicReference<>();
    Environment rejectingEnv =
        Environment.configureOverlay()
            .backingExecutor(command -> {
              throw launchBoom;
            })
            .eventListener(recordingScopeListener(events))
            .overlay(
                envWithContextOp(
                    new ContextPropagationOperator() {
                      @Override
                      public Runnable apply(Runnable task) {
                        Runnable wrapped = () -> task.run();
                        capturedWrapped.set(wrapped);
                        return wrapped;
                      }

                      @Override
                      public void discard(Runnable wrapped) {
                        discardCalls.incrementAndGet();
                        discardedWrapped.set(wrapped);
                        throw discardBoom;
                      }
                    }));

    RejectedExecutionException thrown =
        assertThrows(
            RejectedExecutionException.class, () -> Strands.concurrent(rejectingEnv, () -> 1));
    assertThat(thrown).isSameInstanceAs(launchBoom);
    assertThat(thrown.getSuppressed()).asList().containsExactly(discardBoom);
    assertThat(discardCalls.get()).isEqualTo(1);
    assertThat(discardedWrapped.get()).isSameInstanceAs(capturedWrapped.get());
    assertThat(events).isEmpty();
  }

  @Test
  public void topLevelScope_stage1PreCancel_skipsBodyInvokesDiscardAndEmitsCreateCloseOnly()
      throws Exception {
    List<Runnable> queued = Collections.synchronizedList(new ArrayList<>());
    CountDownLatch taskQueued = new CountDownLatch(1);
    ExecutorService pool =
        Executors.newSingleThreadExecutor(r -> {
          Thread t = new Thread(r, "top-level-stage1-carrier");
          t.setDaemon(true);
          return t;
        });
    AtomicBoolean released = new AtomicBoolean(false);
    Executor gatedBacking =
        command -> {
          if (released.get()) {
            pool.execute(command);
          } else {
            queued.add(command);
            taskQueued.countDown();
          }
        };

    try {
      List<Escalation> escalations = new CopyOnWriteArrayList<>();
      List<String> events = Collections.synchronizedList(new ArrayList<>());
      AtomicBoolean bodyRan = new AtomicBoolean(false);
      AtomicBoolean installRan = new AtomicBoolean(false);
      AtomicInteger discardCalls = new AtomicInteger();
      AtomicReference<Throwable> discardToThrow = new AtomicReference<>();
      IOException discardBoom = new IOException("stage1 discard boom");

      Environment env =
          Environment.configureOverlay()
              .backingExecutor(gatedBacking)
              .eventListener(recordingScopeListener(events))
              .timingMode(TimingMode.FULL)
              .unhandledExceptionHandler(
                  (source, cause) -> escalations.add(new Escalation(source, cause)))
              .overlay(
                  envWithContextOp(
                      new ContextPropagationOperator() {
                        @Override
                        public Runnable apply(Runnable task) {
                          return () -> {
                            installRan.set(true);
                            task.run();
                          };
                        }

                        @Override
                        public void discard(Runnable wrapped) {
                          discardCalls.incrementAndGet();
                          Throwable t = discardToThrow.get();
                          if (t != null) {
                            throw Exceptions.sneakyThrow(t);
                          }
                        }
                      }));

      // 1. Non-IE discard failure escalates cleanly and scrubs interrupt bit before
      // directExecutor() termination listeners run (ExecutionContext Stage 1 pre-cancel).
      discardToThrow.set(new RuntimeException(discardBoom));
      AtomicBoolean listenerSawInterrupted1 = new AtomicBoolean(false);
      CountDownLatch listener1Done = new CountDownLatch(1);
      StrandsFuture<String> future =
          Strands.concurrent(
              env,
              () -> {
                bodyRan.set(true);
                return "never";
              });
      future.addTerminationListener(
          () -> {
            listenerSawInterrupted1.set(Thread.currentThread().isInterrupted());
            listener1Done.countDown();
          },
          MoreExecutors.directExecutor());
      assertThat(taskQueued.await(5, SECONDS)).isTrue();
      assertThat(future.cancel(false)).isTrue();

      released.set(true);
      for (Runnable r : new ArrayList<>(queued)) {
        pool.execute(r);
      }

      assertThat(future.awaitTermination(Duration.ofSeconds(5))).isTrue();
      assertThat(listener1Done.await(5, SECONDS)).isTrue();
      assertThat(listenerSawInterrupted1.get()).isFalse();
      assertThat(bodyRan.get()).isFalse();
      assertThat(installRan.get()).isFalse();
      assertThat(discardCalls.get()).isEqualTo(1);
      assertThat(events).containsExactly("scopeCreate", "scopeClose:-1").inOrder();
      assertThat(escalations).hasSize(1);
      assertThat(escalations.get(0).source())
          .isEqualTo(UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE);
      assertThat(escalations.get(0).cause()).hasCauseThat().isSameInstanceAs(discardBoom);

      // 2. Sneaky InterruptedException from Stage 1 discard is absorbed (0 escalations) and
      // scrubbed before directExecutor() termination listeners run.
      escalations.clear();
      queued.clear();
      released.set(false);
      CountDownLatch taskQueued2 = new CountDownLatch(1);
      Executor gatedBacking2 =
          command -> {
            if (released.get()) {
              pool.execute(command);
            } else {
              queued.add(command);
              taskQueued2.countDown();
            }
          };
      Environment ieDiscardEnv =
          Environment.configureOverlay().backingExecutor(gatedBacking2).overlay(env);
      discardToThrow.set(new InterruptedException("stage1 discard ie"));
      AtomicBoolean listenerSawInterrupted2 = new AtomicBoolean(false);
      CountDownLatch listener2Done = new CountDownLatch(1);
      StrandsFuture<String> future2 = Strands.concurrent(ieDiscardEnv, () -> "never");
      future2.addTerminationListener(
          () -> {
            listenerSawInterrupted2.set(Thread.currentThread().isInterrupted());
            listener2Done.countDown();
          },
          MoreExecutors.directExecutor());
      assertThat(taskQueued2.await(5, SECONDS)).isTrue();
      assertThat(future2.cancel(false)).isTrue();
      released.set(true);
      for (Runnable r : new ArrayList<>(queued)) {
        pool.execute(r);
      }
      assertThat(future2.awaitTermination(Duration.ofSeconds(5))).isTrue();
      assertThat(listener2Done.await(5, SECONDS)).isTrue();
      assertThat(listenerSawInterrupted2.get()).isFalse();
      assertThat(escalations).isEmpty();
    } finally {
      pool.shutdownNow();
      assertThat(pool.awaitTermination(5, SECONDS)).isTrue();
    }
  }

  @Test
  @SuppressWarnings("Finally") // Intentionally throws from finally to test Stage 4 restore.
  public void topLevelScope_stage2InstallAndStage4RestoreFailures_routeAndEscalateCleanly()
      throws Exception {
    List<Escalation> escalations = new CopyOnWriteArrayList<>();

    // 1. Stage 2 install failure omits scopeOpen, emits scopeClose(-1), never calls discard,
    // and fails the StrandsFuture directly.
    List<String> stage2Events = Collections.synchronizedList(new ArrayList<>());
    AtomicInteger stage2DiscardCalls = new AtomicInteger();
    IllegalStateException installBoom = new IllegalStateException("top-level install boom");
    Environment stage2Env =
        Environment.configureOverlay()
            .eventListener(recordingScopeListener(stage2Events))
            .timingMode(TimingMode.FULL)
            .unhandledExceptionHandler(
                (source, cause) -> escalations.add(new Escalation(source, cause)))
            .overlay(
                envWithContextOp(
                    new ContextPropagationOperator() {
                      @Override
                      public Runnable apply(Runnable task) {
                        return () -> {
                          throw installBoom;
                        };
                      }

                      @Override
                      public void discard(Runnable wrapped) {
                        stage2DiscardCalls.incrementAndGet();
                      }
                    }));

    StrandsFuture<String> stage2Future = Strands.concurrent(stage2Env, () -> "never");
    ExecutionException stage2Ex =
        assertThrows(ExecutionException.class, () -> stage2Future.get(5, SECONDS));
    assertThat(stage2Ex).hasCauseThat().isSameInstanceAs(installBoom);
    assertThat(stage2DiscardCalls.get()).isEqualTo(0);
    assertThat(stage2Events).containsExactly("scopeCreate", "scopeClose:-1").inOrder();
    assertThat(escalations).isEmpty();

    // 2. Stage 4 restore failure on normal exit fails future; on exceptional exit attaches as
    // suppressed onto primary failure.
    IllegalStateException restoreBoom = new IllegalStateException("top-level restore boom");
    Environment stage4Env =
        Environment.configureOverlay()
            .unhandledExceptionHandler(
                (source, cause) -> escalations.add(new Escalation(source, cause)))
            .overlay(
                envWithContextOp(task ->
                    () -> {
                      try {
                        task.run();
                      } finally {
                        throw restoreBoom;
                      }
                    }));

    StrandsFuture<String> normalStage4 = Strands.concurrent(stage4Env, () -> "ok");
    ExecutionException normalEx =
        assertThrows(ExecutionException.class, () -> normalStage4.get(5, SECONDS));
    assertThat(normalEx).hasCauseThat().isSameInstanceAs(restoreBoom);

    IOException bodyBoom = new IOException("top-level body boom");
    StrandsFuture<String> failingStage4 =
        Strands.concurrent(
            stage4Env,
            () -> {
              throw bodyBoom;
            });
    ExecutionException failingEx =
        assertThrows(ExecutionException.class, () -> failingStage4.get(5, SECONDS));
    assertThat(failingEx).hasCauseThat().isSameInstanceAs(bodyBoom);
    assertThat(bodyBoom.getSuppressed()).asList().containsExactly(restoreBoom);
    assertThat(escalations).isEmpty();

    // 3. Externally cancelled top-level scope: Stage 3 non-IE cleanup failure escalates to UEH
    // strictly before awaitTermination() returns, while Stage 4 InterruptedException is absorbed.
    IllegalStateException cleanupBoom = new IllegalStateException("cancelled body cleanup boom");
    Environment cancelledStage4Env =
        envWithStage4ThrowAndEscalations(
            new InterruptedException("stage4 restore ie"), escalations);
    runCancelledWithStage4(cancelledStage4Env, cleanupBoom);
    assertThat(escalations).hasSize(1);
    assertThat(escalations.get(0).source())
        .isEqualTo(UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE);
    assertThat(escalations.get(0).cause()).isSameInstanceAs(cleanupBoom);
    assertThat(cleanupBoom.getSuppressed()).isEmpty();

    // 4. Externally cancelled top-level scope with Stage 3 IE + Stage 4 non-IE restoreBoom
    // escalates restoreBoom; Stage 3 cleanupBoom + Stage 4 non-IE restoreBoom escalates
    // cleanupBoom with restoreBoom suppressed.
    escalations.clear();
    IOException restoreBoom4a = new IOException("cancelled stage4 non-ie");
    Environment cancelledStage4NonIeEnv =
        envWithStage4ThrowAndEscalations(restoreBoom4a, escalations);
    runCancelledWithStage4(cancelledStage4NonIeEnv, /* bodyCleanupBoom= */ null);
    assertThat(escalations).hasSize(1);
    assertThat(escalations.get(0).source())
        .isEqualTo(UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE);
    assertThat(escalations.get(0).cause()).isSameInstanceAs(restoreBoom4a);

    escalations.clear();
    IllegalStateException cleanupBoom4b = new IllegalStateException("cleanup 4b");
    runCancelledWithStage4(cancelledStage4NonIeEnv, cleanupBoom4b);
    assertThat(escalations).hasSize(1);
    assertThat(escalations.get(0).cause()).isSameInstanceAs(cleanupBoom4b);
    assertThat(cleanupBoom4b.getSuppressed()).asList().containsExactly(restoreBoom4a);

    // 5. Non-invoking ContextPropagationOperator on Top-Level Scope fails with
    // IllegalStateException and terminates cleanly instead of hanging.
    Environment noOpTopLevelEnv = envWithContextOp(task -> () -> {});
    StrandsFuture<String> noOpFuture = Strands.concurrent(noOpTopLevelEnv, () -> "never");
    ExecutionException noOpEx =
        assertThrows(ExecutionException.class, () -> noOpFuture.get(5, SECONDS));
    assertThat(noOpEx).hasCauseThat().isInstanceOf(IllegalStateException.class);
    assertThat(noOpEx.getCause())
        .hasMessageThat()
        .contains("without invoking the wrapped runnable");
    assertThat(noOpFuture.awaitTermination(Duration.ofSeconds(5))).isTrue();
  }

  @Test
  public void topLevelScope_awaitCreateEmittedAndRollbackGateTermination_preserveCausalOrder()
      throws Exception {
    // 1. Force root VT to race ahead and park in TopLevelScopeRun.awaitCreateEmitted() while
    // launcher is paused inside EventListener.scopeCreate(), including when scopeCreate() throws
    // and when the root VT is interrupted while parked.
    List<String> events = Collections.synchronizedList(new ArrayList<>());
    CountDownLatch inScopeCreate = new CountDownLatch(1);
    CountDownLatch releaseScopeCreate = new CountDownLatch(1);
    AtomicBoolean createWaitSucceeded = new AtomicBoolean(false);
    AtomicReference<@Nullable Thread> rootVtRef = new AtomicReference<>();
    Environment slowCreateEnv =
        Environment.configureOverlay()
            .eventListener(
                new EventListener() {
                  @Override
                  public void scopeCreate() {
                    events.add("scopeCreate");
                    inScopeCreate.countDown();
                    try {
                      createWaitSucceeded.set(releaseScopeCreate.await(5, SECONDS));
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                    }
                    throw new IllegalStateException("scopeCreate boom");
                  }

                  @Override
                  public void scopeOpen(long delayNanos) {
                    events.add("scopeOpen");
                  }

                  @Override
                  public void scopeClose(long runtimeNanos) {
                    events.add("scopeClose");
                  }
                })
            .overlay(
                envWithContextOp(task ->
                    () -> {
                      rootVtRef.set(Thread.currentThread());
                      task.run();
                    }));

    AtomicReference<@Nullable StrandsFuture<String>> futureRef = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> launcherErr = new AtomicReference<>();
    Thread launcher =
        Thread.ofPlatform()
            .daemon(true)
            .start(() -> {
              try {
                futureRef.set(
                    Strands.concurrent(
                        slowCreateEnv, () -> "after-create:interrupted=" + Thread.interrupted()));
              } catch (Throwable t) {
                launcherErr.set(t);
              }
            });
    try {
      assertThat(inScopeCreate.await(5, SECONDS)).isTrue();
      long deadline = System.nanoTime() + SECONDS.toNanos(5);
      while ((rootVtRef.get() == null || rootVtRef.get().getState() != Thread.State.WAITING)
          && System.nanoTime() < deadline) {
        LockSupport.parkNanos(100_000L);
      }
      Thread rootVt = rootVtRef.get();
      assertThat(rootVt).isNotNull();
      assertThat(rootVt.getState()).isEqualTo(Thread.State.WAITING);
      // Root VT is parked inside awaitCreateEmitted(); scopeOpen must not have fired yet.
      assertThat(events).containsExactly("scopeCreate");
      // Interrupt root VT while parked inside awaitCreateEmitted(); it must absorb/re-park and
      // restore the interrupt bit upon waking so the body sees isInterrupted() == true.
      rootVt.interrupt();
      long reParkDl = System.nanoTime() + SECONDS.toNanos(5);
      while ((rootVt.isInterrupted() || rootVt.getState() != Thread.State.WAITING)
          && rootVt.getState() != Thread.State.TERMINATED
          && System.nanoTime() < reParkDl) {
        LockSupport.parkNanos(100_000L);
      }
      assertThat(rootVt.isInterrupted()).isFalse();
      assertThat(rootVt.getState()).isEqualTo(Thread.State.WAITING);
      releaseScopeCreate.countDown();
      Uninterruptibles.joinUninterruptibly(launcher, Duration.ofSeconds(5));
      assertThat(launcher.isAlive()).isFalse();
      assertThat(launcherErr.get()).isNull();
      assertThat(createWaitSucceeded.get()).isTrue();
      assertThat(futureRef.get().get(5, SECONDS)).isEqualTo("after-create:interrupted=true");
      assertThat(events).containsExactly("scopeCreate", "scopeOpen", "scopeClose").inOrder();
    } finally {
      releaseScopeCreate.countDown();
      Uninterruptibles.joinUninterruptibly(launcher, Duration.ofSeconds(5));
    }

    // 2. ExecutionContext closing-check gate: tryExecuteCallbackTurn is false before launch (-1),
    // true while active (1), and false after launch rollback or normal exit (0).
    RejectedExecutionException reject = new RejectedExecutionException("rollback-gate");
    Environment rejectingEnv =
        Environment.configureOverlay()
            .backingExecutor(cmd -> {
              throw reject;
            })
            .overlay(Environment.defaultEnvironment());
    ExecutionContext rollbackCtx = ExecutionContext.createForNewTree(rejectingEnv);
    // Verify ExecutionContext registered SequentialExecutor's write-once treeClosingCheck.
    IllegalStateException alreadySet =
        assertThrows(
            IllegalStateException.class,
            () -> rollbackCtx.sequentialExecutor().setTreeClosingCheck(() -> true));
    assertThat(alreadySet).hasMessageThat().contains("treeClosingCheck already set");
    assertThat(rollbackCtx.tryExecuteCallbackTurn(() -> {})).isFalse();
    RejectedExecutionException caughtReject =
        assertThrows(
            RejectedExecutionException.class,
            () -> rollbackCtx.launchInitialTopLevelScope(() -> 1));
    assertThat(caughtReject).isSameInstanceAs(reject);
    assertThat(rollbackCtx.tryExecuteCallbackTurn(() -> {})).isFalse();

    // Active tree (1) -> true; normal termination (0) -> false.
    AtomicReference<@Nullable ExecutionContext> activeCtxRef = new AtomicReference<>();
    CountDownLatch enteredActive = new CountDownLatch(1);
    CountDownLatch releaseActive = new CountDownLatch(1);
    StrandsFuture<Void> activeTree =
        Strands.concurrent(() -> {
          activeCtxRef.set(Scope.current().context());
          enteredActive.countDown();
          assertThat(releaseActive.await(5, SECONDS)).isTrue();
          return null;
        });
    try {
      assertThat(enteredActive.await(5, SECONDS)).isTrue();
      ExecutionContext activeCtx = activeCtxRef.get();
      assertThat(activeCtx).isNotNull();
      CountDownLatch callbackRan = new CountDownLatch(1);
      assertThat(activeCtx.tryExecuteCallbackTurn(callbackRan::countDown)).isTrue();
      assertThat(callbackRan.await(5, SECONDS)).isTrue();
    } finally {
      releaseActive.countDown();
    }
    activeTree.get(5, SECONDS);
    assertThat(activeTree.awaitTermination(Duration.ofSeconds(5))).isTrue();
    assertThat(activeCtxRef.get().tryExecuteCallbackTurn(() -> {})).isFalse();
  }

  private void verifySingleStrandLifecycleInOrder(State expectedState, boolean timed) {
    InOrder order = inOrder(mockListener);
    order.verify(mockListener).scopeCreate();
    if (timed) {
      order.verify(mockListener).scopeOpen(longThat(n -> n >= 0L));
      order.verify(mockListener).strandCreate();
      order.verify(mockListener).strandStart(longThat(n -> n >= 0L));
      order.verify(mockListener).strandComplete(longThat(n -> n >= 0L), eq(expectedState));
      order.verify(mockListener).scopeClose(longThat(n -> n >= 0L));
    } else {
      order.verify(mockListener).scopeOpen(eq(EventListener.UNTIMED_NANOS));
      order.verify(mockListener).strandCreate();
      order.verify(mockListener).strandStart(eq(EventListener.UNTIMED_NANOS));
      order.verify(mockListener).strandComplete(eq(EventListener.UNTIMED_NANOS), eq(expectedState));
      order.verify(mockListener).scopeClose(eq(EventListener.UNTIMED_NANOS));
    }
    verifyNoMoreInteractions(mockListener);
    assertThat(logs.getStoredLogRecords()).isEmpty();
  }

  private static TrackerCase newTrackerCase(TimingMode timingMode) {
    List<String> events = Collections.synchronizedList(new ArrayList<>());
    ExecutionContext ctx =
        ExecutionContext.createForNewTree(envWith(recordingListener(events), timingMode));
    StrandEventTracker tracker = StrandEventTracker.createIfEnabled(ctx);
    assertThat(tracker).isNotNull();
    return new TrackerCase(tracker, events);
  }

  private static void awaitThreadState(Thread thread, Thread.State expected) {
    long deadline = System.nanoTime() + SECONDS.toNanos(5);
    while (thread.getState() != expected
        && thread.getState() != Thread.State.TERMINATED
        && System.nanoTime() < deadline) {
      LockSupport.parkNanos(100_000L);
    }
    assertThat(thread.getState()).isEqualTo(expected);
  }

  private static void interruptAndAwaitRepark(Thread thread) {
    thread.interrupt();
    long deadline = System.nanoTime() + SECONDS.toNanos(5);
    while ((thread.isInterrupted() || thread.getState() != Thread.State.WAITING)
        && thread.getState() != Thread.State.TERMINATED
        && System.nanoTime() < deadline) {
      LockSupport.parkNanos(100_000L);
    }
    assertThat(thread.isInterrupted()).isFalse();
    assertThat(thread.getState()).isEqualTo(Thread.State.WAITING);
  }

  private static void assertTimedComplete(String event, State expectedState) {
    String prefix = "complete:" + expectedState + ":";
    assertThat(event).startsWith(prefix);
    assertThat(Long.parseLong(event.substring(prefix.length()))).isAtLeast(0L);
  }

  @SuppressWarnings("Finally") // Intentionally throws from finally to test Stage 4 restore.
  private static Environment envWithStage4ThrowAndEscalations(
      Throwable restoreBoom, List<Escalation> escalations) {
    return Environment.configureOverlay()
        .unhandledExceptionHandler(
            (source, cause) -> escalations.add(new Escalation(source, cause)))
        .overlay(
            envWithContextOp(task ->
                () -> {
                  try {
                    task.run();
                  } finally {
                    throw Exceptions.sneakyThrow(restoreBoom);
                  }
                }));
  }

  @SuppressWarnings("Finally") // Intentionally throws from finally when bodyCleanupBoom != null.
  private static void runCancelledWithStage4(Environment env, @Nullable Throwable bodyCleanupBoom)
      throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    StrandsFuture<String> future =
        Strands.concurrent(
            env,
            () -> {
              entered.countDown();
              try {
                new CountDownLatch(1).await();
                return "never";
              } finally {
                if (bodyCleanupBoom != null) {
                  throw Exceptions.sneakyThrow(bodyCleanupBoom);
                }
              }
            });
    try {
      assertThat(entered.await(5, SECONDS)).isTrue();
      assertThat(future.cancel(false)).isTrue();
      assertThat(future.awaitTermination(Duration.ofSeconds(5))).isTrue();
    } finally {
      future.cancel(false);
    }
  }

  private static Environment envWithContextOp(ContextPropagationOperator op) {
    return new Environment() {
      @Override
      public Optional<ContextPropagationOperator> contextPropagationOperator() {
        return Optional.of(op);
      }
    };
  }

  private static Environment envWith(EventListener listener, TimingMode timingMode) {
    return Environment.configureOverlay()
        .eventListener(listener)
        .timingMode(timingMode)
        .overlay(new Environment() {});
  }

  private static EventListener recordingListener(List<String> events) {
    return new EventListener() {
      @Override
      public void strandCreate() {
        events.add("create");
      }

      @Override
      public void strandStart(long delayNanos) {
        events.add("start:" + delayNanos);
      }

      @Override
      public void strandComplete(long runtimeNanos, State state) {
        events.add("complete:" + state + ":" + runtimeNanos);
      }
    };
  }

  private static EventListener recordingScopeListener(List<String> events) {
    return new EventListener() {
      @Override
      public void scopeCreate() {
        events.add("scopeCreate");
      }

      @Override
      public void scopeOpen(long delayNanos) {
        events.add("scopeOpen:" + delayNanos);
      }

      @Override
      public void scopeClose(long runtimeNanos) {
        events.add("scopeClose:" + runtimeNanos);
      }
    };
  }

  private Environment createTestEnvironment() {
    return envWith(mockListener, TimingMode.FULL);
  }

  private static final class ConstantHashKey {
    @Override
    public int hashCode() {
      return 0;
    }

    @Override
    public boolean equals(@Nullable Object other) {
      return this == other;
    }
  }
}
