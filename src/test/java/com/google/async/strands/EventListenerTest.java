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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.longThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import com.google.async.strands.Environment.UnhandledSource;
import com.google.async.strands.Strand.State;
import com.google.common.testing.TestLogHandler;
import com.google.common.util.concurrent.Futures;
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
    verify(mockListener, never()).strandCreate();
    verify(mockListener, never()).strandStart(anyLong());
    verify(mockListener, never()).strandComplete(anyLong(), any(State.class));
    assertThat(logs.getStoredLogRecords()).isEmpty();
  }

  @Test
  public void strandEvents_success() throws Exception {
    StrandsFuture<Integer> result =
        Strands.concurrent(createTestEnvironment(), () -> async(() -> 1).await());
    assertThat(result.get(5, SECONDS)).isEqualTo(1);
    InOrder order = inOrder(mockListener);
    order.verify(mockListener).scopeCreate();
    order.verify(mockListener).scopeOpen(longThat(n -> n >= 0L));
    order.verify(mockListener).strandCreate();
    order.verify(mockListener).strandStart(longThat(n -> n >= 0L));
    order.verify(mockListener).strandComplete(longThat(n -> n >= 0L), eq(State.SUCCEEDED));
    order.verify(mockListener).scopeClose(longThat(n -> n >= 0L));
    assertThat(logs.getStoredLogRecords()).isEmpty();
  }

  @Test
  public void strandEvents_timingModeOff_receivesUntimedNanos() throws Exception {
    Environment env = envWith(mockListener, TimingMode.OFF);

    StrandsFuture<Integer> result = Strands.concurrent(env, () -> async(() -> 1).await());
    assertThat(result.get(5, SECONDS)).isEqualTo(1);
    InOrder order = inOrder(mockListener);
    order.verify(mockListener).scopeCreate();
    order.verify(mockListener).scopeOpen(eq(EventListener.UNTIMED_NANOS));
    order.verify(mockListener).strandCreate();
    order.verify(mockListener).strandStart(eq(EventListener.UNTIMED_NANOS));
    order.verify(mockListener).strandComplete(eq(EventListener.UNTIMED_NANOS), eq(State.SUCCEEDED));
    order.verify(mockListener).scopeClose(eq(EventListener.UNTIMED_NANOS));
    assertThat(logs.getStoredLogRecords()).isEmpty();
  }

  @Test
  public void strandEvents_failure() {
    StrandsFuture<Integer> result =
        Strands.concurrent(
            createTestEnvironment(),
            () -> {
              Strand<Integer> s1 =
                  async(() -> {
                    throw new RuntimeException("failed");
                  });
              return s1.await();
            });
    ExecutionException e = assertThrows(ExecutionException.class, () -> result.get(5, SECONDS));
    assertThat(e).hasCauseThat().isInstanceOf(RuntimeException.class);
    InOrder order = inOrder(mockListener);
    order.verify(mockListener).scopeCreate();
    order.verify(mockListener).scopeOpen(longThat(n -> n >= 0L));
    order.verify(mockListener).strandCreate();
    order.verify(mockListener).strandStart(longThat(n -> n >= 0L));
    order.verify(mockListener).strandComplete(longThat(n -> n >= 0L), eq(State.FAILED));
    order.verify(mockListener).scopeClose(longThat(n -> n >= 0L));
    assertThat(logs.getStoredLogRecords()).isEmpty();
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
              Strand<Integer> canceller =
                  async(() -> {
                    assertThat(running.await(5, SECONDS)).isTrue();
                    s1.cancel();
                    return 1;
                  });
              var _ = canceller.onScopeExitCancelAndDiscard();
              return s1.await();
            });
    ExecutionException e = assertThrows(ExecutionException.class, () -> result.get(5, SECONDS));
    assertThat(e).hasCauseThat().isInstanceOf(CancellationException.class);
    assertThat(result.isCancelled()).isFalse();
    verify(mockListener).scopeCreate();
    verify(mockListener).scopeOpen(longThat(n -> n >= 0L));
    verify(mockListener).scopeClose(longThat(n -> n >= 0L));
    verify(mockListener, times(2)).strandCreate();
    verify(mockListener, times(2)).strandStart(longThat(n -> n >= 0L));
    verify(mockListener).strandComplete(longThat(n -> n >= 0L), eq(State.CANCELLED));
    verify(mockListener).strandComplete(longThat(n -> n >= 0L), eq(State.SUCCEEDED));
    assertThat(logs.getStoredLogRecords()).isEmpty();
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
    InOrder order = inOrder(mockListener);
    order.verify(mockListener).scopeCreate();
    order.verify(mockListener).scopeOpen(longThat(n -> n >= 0L));
    order.verify(mockListener).strandCreate();
    order.verify(mockListener).strandStart(longThat(n -> n >= 0L));
    order.verify(mockListener).strandComplete(longThat(n -> n >= 0L), eq(State.TIMED_OUT));
    order.verify(mockListener).scopeClose(longThat(n -> n >= 0L));
    assertThat(logs.getStoredLogRecords()).isEmpty();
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
    InOrder order = inOrder(mockListener);
    order.verify(mockListener).scopeCreate();
    order.verify(mockListener).scopeOpen(longThat(n -> n >= 0L));
    order.verify(mockListener).strandCreate();
    order.verify(mockListener).strandStart(longThat(n -> n >= 0L));
    order.verify(mockListener).strandComplete(longThat(n -> n >= 0L), eq(State.SCOPE_SHUTDOWN));
    order.verify(mockListener).scopeClose(longThat(n -> n >= 0L));
    assertThat(logs.getStoredLogRecords()).isEmpty();
  }

  @Test
  public void strandEvents_preCancelledReadyStrand_skipsStrandStart() throws Exception {
    List<String> events = Collections.synchronizedList(new ArrayList<>());
    Environment env = recordingStrandEventsEnv(events);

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
    Environment env = recordingStrandEventsEnv(events);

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
  public void timingPolicy_throwingHook_defaultsToUntimed() throws Exception {
    Environment env =
        new Environment() {
          @Override
          public EventListener eventListener() {
            return mockListener;
          }

          @Override
          public TimingMode timingMode() {
            throw new RuntimeException("bad timing policy");
          }
        };

    StrandsFuture<Integer> future = Strands.concurrent(env, () -> async(() -> 7).await());
    assertThat(future.get(5, SECONDS)).isEqualTo(7);
    verify(mockListener).scopeOpen(eq(EventListener.UNTIMED_NANOS));
    verify(mockListener).scopeClose(eq(EventListener.UNTIMED_NANOS));
    verify(mockListener).strandStart(eq(EventListener.UNTIMED_NANOS));
    verify(mockListener).strandComplete(eq(EventListener.UNTIMED_NANOS), eq(State.SUCCEEDED));
  }

  @Test
  public void strandEvents_exceptionInListener_doesNotAffectExecution() throws Exception {
    doThrow(new RuntimeException("failed"))
        .when(mockListener)
        .strandComplete(anyLong(), any(State.class));
    StrandsFuture<Integer> result =
        Strands.concurrent(createTestEnvironment(), () -> async(() -> 1).await());
    assertThat(result.get(5, SECONDS)).isEqualTo(1);
    verify(mockListener).scopeCreate();
    verify(mockListener).scopeOpen(longThat(n -> n >= 0L));
    verify(mockListener).scopeClose(longThat(n -> n >= 0L));
    verify(mockListener).strandCreate();
    verify(mockListener).strandStart(longThat(n -> n >= 0L));
    verify(mockListener).strandComplete(longThat(n -> n >= 0L), eq(State.SUCCEEDED));
    // Flogger applies a static 1-minute per-event rate limit in the shared test JVM, so a record
    // is emitted on the first hit and suppressed on subsequent hits within the same minute.
    if (!logs.getStoredLogRecords().isEmpty()) {
      assertThat(logs.getStoredLogRecords().get(0).getMessage()).contains("strandComplete");
    }
  }

  @Test
  public void strandEvents_race_success() throws Exception {
    CountDownLatch wait = new CountDownLatch(1);
    CountDownLatch start = new CountDownLatch(1);
    StrandsFuture<Integer> result =
        Strands.concurrent(
            createTestEnvironment(),
            () -> {
              Strand<Integer> s1 =
                  async(() -> {
                    wait.await();
                    return 1;
                  });
              Strand<Integer> s2 =
                  async(() -> {
                    wait.await();
                    return 2;
                  });
              Strand<Integer> s3 =
                  async(() -> {
                    assertThat(start.await(5, SECONDS)).isTrue();
                    return 3;
                  });
              return compose(s1, s2, s3).firstSuccessful().await();
            });
    start.countDown();
    assertThat(result.get(5, SECONDS)).isEqualTo(3);
    verify(mockListener).scopeCreate();
    verify(mockListener).scopeOpen(longThat(n -> n >= 0L));
    verify(mockListener).scopeClose(longThat(n -> n >= 0L));
    verify(mockListener, times(4)).strandCreate();
    verify(mockListener, times(2)).strandComplete(longThat(n -> n >= 0L), eq(State.SUCCEEDED));
    verify(mockListener, times(2)).strandComplete(anyLong(), eq(State.CANCELLED));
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
    AtomicBoolean hostileFormatted = new AtomicBoolean(false);
    RuntimeException hostile =
        new RuntimeException("hostile") {
          @Override
          public String getMessage() {
            hostileFormatted.set(true);
            throw new IllegalStateException("getMessage exploded");
          }

          @Override
          public String toString() {
            hostileFormatted.set(true);
            throw new IllegalStateException("toString exploded");
          }
        };
    AtomicBoolean openSawInterrupt = new AtomicBoolean(false);
    AtomicBoolean closeSawInterrupt = new AtomicBoolean(false);
    AtomicBoolean bodyStillInterruptedAfterOpen = new AtomicBoolean(false);
    AtomicBoolean callerStillInterruptedAfterClose = new AtomicBoolean(false);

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
        };

    Environment env = envWith(hostileListener, TimingMode.FULL);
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
    assertThat(openSawInterrupt.get()).isTrue();
    assertThat(closeSawInterrupt.get()).isTrue();
    assertThat(bodyStillInterruptedAfterOpen.get()).isTrue();
    assertThat(callerStillInterruptedAfterClose.get()).isTrue();
  }

  @Test
  public void strandEventTracker_factoryCausalOrderingZeroQueueAndTimedEdges() throws Exception {
    // Factory returns null for EMPTY, base tracker for untimed, Timed subclass for FULL.
    ExecutionContext emptyCtx = ExecutionContext.createForNewTree(Environment.defaultEnvironment());
    assertThat(StrandEventTracker.createIfEnabled(emptyCtx)).isNull();

    List<String> untimedEvents = Collections.synchronizedList(new ArrayList<>());
    ExecutionContext untimedCtx =
        ExecutionContext.createForNewTree(
            envWith(recordingListener(untimedEvents), TimingMode.OFF));
    StrandEventTracker untimed = StrandEventTracker.createIfEnabled(untimedCtx);
    assertThat(untimed).isNotNull();
    assertThat(untimed).isNotInstanceOf(StrandEventTracker.Timed.class);

    // READY strand where child thread calls onStarted() BEFORE creator calls onCreated():
    // child parks until creator emits strandCreate(), preserving causal ordering.
    CountDownLatch startedEntered = new CountDownLatch(1);
    CountDownLatch startedReturned = new CountDownLatch(1);
    AtomicReference<@Nullable Throwable> workerErr = new AtomicReference<>();
    Thread worker =
        Thread.ofVirtual()
            .start(() -> {
              try {
                startedEntered.countDown();
                untimed.onStarted();
                untimed.onStarted(); // Duplicate onStarted() is a no-op.
                untimed.onCompleted(State.SUCCEEDED, /* guaranteeStartBeforeComplete= */ false);
                untimed.onCompleted(State.FAILED, /* guaranteeStartBeforeComplete= */ false);
              } catch (Throwable t) {
                workerErr.set(t);
              } finally {
                startedReturned.countDown();
              }
            });
    assertThat(startedEntered.await(5, SECONDS)).isTrue();
    long parkDeadline = System.nanoTime() + SECONDS.toNanos(2);
    while (worker.getState() != Thread.State.WAITING && System.nanoTime() < parkDeadline) {
      Thread.onSpinWait();
    }
    untimed.onCreated();
    untimed.onCreated(); // Duplicate onCreated() is a no-op.
    assertThat(startedReturned.await(5, SECONDS)).isTrue();
    assertThat(worker.join(Duration.ofSeconds(5))).isTrue();
    assertThat(workerErr.get()).isNull();
    assertThat(untimedEvents)
        .containsExactly("create", "start:-1", "complete:SUCCEEDED:-1")
        .inOrder();

    // Zero-queue RUNNING strand: external thread calls onCompleted(..., true) racing ahead of
    // creator's onCreatedAndStarted() -> creator emits create+start(-1), external emits complete.
    List<String> timedEvents = Collections.synchronizedList(new ArrayList<>());
    ExecutionContext timedCtx =
        ExecutionContext.createForNewTree(envWith(recordingListener(timedEvents), TimingMode.FULL));
    StrandEventTracker runningTracker = StrandEventTracker.createIfEnabled(timedCtx);
    assertThat(runningTracker).isInstanceOf(StrandEventTracker.Timed.class);
    CountDownLatch extEntered = new CountDownLatch(1);
    CountDownLatch extDone = new CountDownLatch(1);
    Thread ext =
        Thread.ofVirtual()
            .start(() -> {
              try {
                extEntered.countDown();
                runningTracker.onCompleted(
                    State.SUCCEEDED, /* guaranteeStartBeforeComplete= */ true);
              } catch (Throwable t) {
                workerErr.set(t);
              } finally {
                extDone.countDown();
              }
            });
    assertThat(extEntered.await(5, SECONDS)).isTrue();
    long extParkDeadline = System.nanoTime() + SECONDS.toNanos(2);
    while (ext.getState() != Thread.State.WAITING && System.nanoTime() < extParkDeadline) {
      Thread.onSpinWait();
    }
    runningTracker.onCreatedAndStarted();
    assertThat(extDone.await(5, SECONDS)).isTrue();
    assertThat(ext.join(Duration.ofSeconds(5))).isTrue();
    assertThat(workerErr.get()).isNull();
    assertThat(timedEvents).hasSize(3);
    assertThat(timedEvents.get(0)).isEqualTo("create");
    assertThat(timedEvents.get(1)).isEqualTo("start:-1");
    assertThat(timedEvents.get(2)).startsWith("complete:SUCCEEDED:");
    assertThat(Long.parseLong(timedEvents.get(2).substring("complete:SUCCEEDED:".length())))
        .isAtLeast(0L);

    // Zero-queue RUNNING strand: synchronous direct-executor completion on creator thread BEFORE
    // onCreatedAndStarted() emits create -> start(-1) -> complete inline without self-deadlock,
    // and the trailing onCreatedAndStarted() is a no-op.
    List<String> inlineEvents = Collections.synchronizedList(new ArrayList<>());
    ExecutionContext inlineCtx =
        ExecutionContext.createForNewTree(
            envWith(recordingListener(inlineEvents), TimingMode.FULL));
    StrandEventTracker inlineTracker = StrandEventTracker.createIfEnabled(inlineCtx);
    inlineTracker.onCompleted(State.FAILED, /* guaranteeStartBeforeComplete= */ true);
    inlineTracker.onCreatedAndStarted();
    assertThat(inlineEvents).hasSize(3);
    assertThat(inlineEvents.get(0)).isEqualTo("create");
    assertThat(inlineEvents.get(1)).isEqualTo("start:-1");
    assertThat(inlineEvents.get(2)).startsWith("complete:FAILED:");
    assertThat(Long.parseLong(inlineEvents.get(2).substring("complete:FAILED:".length())))
        .isAtLeast(0L);

    // Inline creator-thread onCompleted(..., false) prior to onCreated() emits create + complete
    // without fabricating strandStart(-1).
    List<String> inlinePreCancelEvents = Collections.synchronizedList(new ArrayList<>());
    ExecutionContext inlinePreCancelCtx =
        ExecutionContext.createForNewTree(
            envWith(recordingListener(inlinePreCancelEvents), TimingMode.FULL));
    StrandEventTracker inlinePreCancel = StrandEventTracker.createIfEnabled(inlinePreCancelCtx);
    inlinePreCancel.onCompleted(State.CANCELLED, /* guaranteeStartBeforeComplete= */ false);
    inlinePreCancel.onCreated();
    assertThat(inlinePreCancelEvents).containsExactly("create", "complete:CANCELLED:-1").inOrder();

    // Multi-waiter Treiber stack + parked waiter interrupt preservation in awaitInitDone().
    // Park w1 (onStarted) BEFORE starting w2 (onCompleted) so w2 cannot claim completeClaimed
    // before w1 enters awaitInitDone().
    List<String> multiWaiterEvents = Collections.synchronizedList(new ArrayList<>());
    ExecutionContext multiWaiterCtx =
        ExecutionContext.createForNewTree(
            envWith(recordingListener(multiWaiterEvents), TimingMode.OFF));
    StrandEventTracker multiTracker = StrandEventTracker.createIfEnabled(multiWaiterCtx);
    CountDownLatch w1Entered = new CountDownLatch(1);
    CountDownLatch w2Entered = new CountDownLatch(1);
    AtomicBoolean w1InterruptedPreserved = new AtomicBoolean(false);
    Thread w1 =
        Thread.ofVirtual()
            .start(() -> {
              w1Entered.countDown();
              multiTracker.onStarted();
              w1InterruptedPreserved.set(Thread.interrupted());
            });
    Thread w2 = null;
    try {
      assertThat(w1Entered.await(5, SECONDS)).isTrue();
      long w1Deadline = System.nanoTime() + SECONDS.toNanos(5);
      while (w1.getState() != Thread.State.WAITING && System.nanoTime() < w1Deadline) {
        Thread.onSpinWait();
      }
      assertThat(w1.getState()).isEqualTo(Thread.State.WAITING);
      w2 =
          Thread.ofVirtual()
              .start(() -> {
                w2Entered.countDown();
                multiTracker.onCompleted(
                    State.SUCCEEDED, /* guaranteeStartBeforeComplete= */ false);
              });
      assertThat(w2Entered.await(5, SECONDS)).isTrue();
      long w2Deadline = System.nanoTime() + SECONDS.toNanos(5);
      while (w2.getState() != Thread.State.WAITING && System.nanoTime() < w2Deadline) {
        Thread.onSpinWait();
      }
      assertThat(w2.getState()).isEqualTo(Thread.State.WAITING);
      // Interrupt w1 and wait for awaitInitDone() to consume the interrupt bit and re-park!
      w1.interrupt();
      long reParkDeadline = System.nanoTime() + SECONDS.toNanos(5);
      while ((w1.isInterrupted() || w1.getState() != Thread.State.WAITING)
          && System.nanoTime() < reParkDeadline) {
        Thread.onSpinWait();
      }
      assertThat(w1.isInterrupted()).isFalse();
      assertThat(w1.getState()).isEqualTo(Thread.State.WAITING);
      multiTracker.onCreated();
      assertThat(w1.join(Duration.ofSeconds(5))).isTrue();
      assertThat(w2.join(Duration.ofSeconds(5))).isTrue();
    } finally {
      multiTracker.onCreated();
      var _ = w1.join(Duration.ofSeconds(5));
      if (w2 != null) {
        var _ = w2.join(Duration.ofSeconds(5));
      }
    }
    assertThat(w1InterruptedPreserved.get()).isTrue();
    assertThat(multiWaiterEvents.get(0)).isEqualTo("create");

    // Timed READY strand where recordCreateTime() was skipped emits UNTIMED_NANOS for delay,
    // and calling onStarted() after onCompleted(..., false) is ignored.
    List<String> noCreateTimeEvents = Collections.synchronizedList(new ArrayList<>());
    ExecutionContext noCreateTimeCtx =
        ExecutionContext.createForNewTree(
            envWith(recordingListener(noCreateTimeEvents), TimingMode.FULL));
    StrandEventTracker noCreateTime = StrandEventTracker.createIfEnabled(noCreateTimeCtx);
    noCreateTime.onCreated();
    noCreateTime.onStarted();
    noCreateTime.onCompleted(State.SUCCEEDED, /* guaranteeStartBeforeComplete= */ false);
    assertThat(noCreateTimeEvents).hasSize(3);
    assertThat(noCreateTimeEvents.get(0)).isEqualTo("create");
    assertThat(noCreateTimeEvents.get(1)).isEqualTo("start:-1");
    assertThat(noCreateTimeEvents.get(2)).startsWith("complete:SUCCEEDED:");
    assertThat(Long.parseLong(noCreateTimeEvents.get(2).substring("complete:SUCCEEDED:".length())))
        .isAtLeast(0L);

    List<String> preCancelledEvents = Collections.synchronizedList(new ArrayList<>());
    ExecutionContext preCancelledCtx =
        ExecutionContext.createForNewTree(
            envWith(recordingListener(preCancelledEvents), TimingMode.FULL));
    StrandEventTracker preCancelled = StrandEventTracker.createIfEnabled(preCancelledCtx);
    preCancelled.onCreated();
    preCancelled.onCompleted(State.CANCELLED, /* guaranteeStartBeforeComplete= */ false);
    preCancelled.onStarted(); // Must be ignored after completion.
    assertThat(preCancelledEvents).containsExactly("create", "complete:CANCELLED:-1").inOrder();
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
      record Escalation(UnhandledSource source, Throwable cause) {}
      List<Escalation> escalations = new CopyOnWriteArrayList<>();
      List<String> events = Collections.synchronizedList(new ArrayList<>());
      AtomicBoolean bodyRan = new AtomicBoolean(false);
      AtomicBoolean installRan = new AtomicBoolean(false);
      AtomicInteger discardCalls = new AtomicInteger();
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
                          throw new RuntimeException(discardBoom);
                        }
                      }));

      StrandsFuture<String> future =
          Strands.concurrent(
              env,
              () -> {
                bodyRan.set(true);
                return "never";
              });
      assertThat(taskQueued.await(5, SECONDS)).isTrue();
      assertThat(future.cancel(false)).isTrue();

      released.set(true);
      for (Runnable r : new ArrayList<>(queued)) {
        pool.execute(r);
      }

      assertThat(future.awaitTermination(Duration.ofSeconds(5))).isTrue();
      assertThat(bodyRan.get()).isFalse();
      assertThat(installRan.get()).isFalse();
      assertThat(discardCalls.get()).isEqualTo(1);
      assertThat(events).containsExactly("scopeCreate", "scopeClose:-1").inOrder();
      assertThat(escalations).hasSize(1);
      assertThat(escalations.get(0).source())
          .isEqualTo(UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE);
      assertThat(escalations.get(0).cause()).hasCauseThat().isSameInstanceAs(discardBoom);
    } finally {
      pool.shutdownNow();
      assertThat(pool.awaitTermination(5, SECONDS)).isTrue();
    }
  }

  @Test
  @SuppressWarnings("Finally") // Intentionally throws from finally to test Stage 4 restore.
  public void topLevelScope_stage2InstallAndStage4RestoreFailures_routeAndEscalateCleanly()
      throws Exception {
    record Escalation(UnhandledSource source, Throwable cause) {}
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
    CountDownLatch entered = new CountDownLatch(1);
    IllegalStateException cleanupBoom = new IllegalStateException("cancelled body cleanup boom");
    Environment cancelledStage4Env =
        Environment.configureOverlay()
            .unhandledExceptionHandler(
                (source, cause) -> escalations.add(new Escalation(source, cause)))
            .overlay(
                envWithContextOp(task ->
                    () -> {
                      try {
                        task.run();
                      } finally {
                        throw Exceptions.sneakyThrow(new InterruptedException("stage4 restore ie"));
                      }
                    }));

    StrandsFuture<String> cancelledFuture =
        Strands.concurrent(
            cancelledStage4Env,
            () -> {
              entered.countDown();
              try {
                new CountDownLatch(1).await();
                return "never";
              } finally {
                throw cleanupBoom;
              }
            });
    assertThat(entered.await(5, SECONDS)).isTrue();
    assertThat(cancelledFuture.cancel(false)).isTrue();
    assertThat(cancelledFuture.awaitTermination(Duration.ofSeconds(5))).isTrue();
    assertThat(escalations).hasSize(1);
    assertThat(escalations.get(0).source())
        .isEqualTo(UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE);
    assertThat(escalations.get(0).cause()).isSameInstanceAs(cleanupBoom);
    assertThat(cleanupBoom.getSuppressed()).isEmpty();

    // 4. Externally cancelled top-level scope with Stage 3 IE + Stage 4 non-IE restoreBoom
    // escalates restoreBoom; Stage 3 cleanupBoom + Stage 4 non-IE restoreBoom escalates
    // cleanupBoom with restoreBoom suppressed.
    escalations.clear();
    CountDownLatch entered4a = new CountDownLatch(1);
    IOException restoreBoom4a = new IOException("cancelled stage4 non-ie");
    Environment cancelledStage4NonIeEnv =
        Environment.configureOverlay()
            .unhandledExceptionHandler(
                (source, cause) -> escalations.add(new Escalation(source, cause)))
            .overlay(
                envWithContextOp(task ->
                    () -> {
                      try {
                        task.run();
                      } finally {
                        throw Exceptions.sneakyThrow(restoreBoom4a);
                      }
                    }));
    StrandsFuture<String> cancelled4a =
        Strands.concurrent(
            cancelledStage4NonIeEnv,
            () -> {
              entered4a.countDown();
              new CountDownLatch(1).await();
              return "never";
            });
    assertThat(entered4a.await(5, SECONDS)).isTrue();
    assertThat(cancelled4a.cancel(false)).isTrue();
    assertThat(cancelled4a.awaitTermination(Duration.ofSeconds(5))).isTrue();
    assertThat(escalations).hasSize(1);
    assertThat(escalations.get(0).source())
        .isEqualTo(UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE);
    assertThat(escalations.get(0).cause()).isSameInstanceAs(restoreBoom4a);

    escalations.clear();
    CountDownLatch entered4b = new CountDownLatch(1);
    IllegalStateException cleanupBoom4b = new IllegalStateException("cleanup 4b");
    StrandsFuture<String> cancelled4b =
        Strands.concurrent(
            cancelledStage4NonIeEnv,
            () -> {
              entered4b.countDown();
              try {
                new CountDownLatch(1).await();
                return "never";
              } finally {
                throw cleanupBoom4b;
              }
            });
    assertThat(entered4b.await(5, SECONDS)).isTrue();
    assertThat(cancelled4b.cancel(false)).isTrue();
    assertThat(cancelled4b.awaitTermination(Duration.ofSeconds(5))).isTrue();
    assertThat(escalations).hasSize(1);
    assertThat(escalations.get(0).cause()).isSameInstanceAs(cleanupBoom4b);
    assertThat(cleanupBoom4b.getSuppressed()).asList().containsExactly(restoreBoom4a);

    // 5. Non-invoking ContextPropagationOperator on Top-Level Scope fails with
    // IllegalStateException
    // and terminates cleanly instead of hanging.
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
    // and when future.cancel(false) arrives while parked.
    List<String> events = Collections.synchronizedList(new ArrayList<>());
    CountDownLatch inScopeCreate = new CountDownLatch(1);
    CountDownLatch releaseScopeCreate = new CountDownLatch(1);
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
                      assertThat(releaseScopeCreate.await(5, SECONDS)).isTrue();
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
    Thread launcher =
        Thread.ofPlatform()
            .daemon(true)
            .start(() ->
                futureRef.set(
                    Strands.concurrent(
                        slowCreateEnv, () -> "after-create:interrupted=" + Thread.interrupted())));
    try {
      assertThat(inScopeCreate.await(5, SECONDS)).isTrue();
      long deadline = System.nanoTime() + SECONDS.toNanos(5);
      while ((rootVtRef.get() == null || rootVtRef.get().getState() != Thread.State.WAITING)
          && System.nanoTime() < deadline) {
        Thread.onSpinWait();
      }
      assertThat(rootVtRef.get()).isNotNull();
      assertThat(rootVtRef.get().getState()).isEqualTo(Thread.State.WAITING);
      // Root VT is parked inside awaitCreateEmitted(); scopeOpen must not have fired yet.
      assertThat(events).containsExactly("scopeCreate");
      // Interrupt root VT while parked inside awaitCreateEmitted(); it must absorb/re-park and
      // restore the interrupt bit upon waking so the body sees isInterrupted() == true.
      Thread rootVt = rootVtRef.get();
      rootVt.interrupt();
      long reParkDl = System.nanoTime() + SECONDS.toNanos(5);
      while ((rootVt.isInterrupted() || rootVt.getState() != Thread.State.WAITING)
          && System.nanoTime() < reParkDl) {
        Thread.onSpinWait();
      }
      assertThat(rootVt.isInterrupted()).isFalse();
      assertThat(rootVt.getState()).isEqualTo(Thread.State.WAITING);
      releaseScopeCreate.countDown();
      assertThat(launcher.join(Duration.ofSeconds(5))).isTrue();
      assertThat(futureRef.get().get(5, SECONDS)).isEqualTo("after-create:interrupted=true");
      assertThat(events).containsExactly("scopeCreate", "scopeOpen", "scopeClose").inOrder();
    } finally {
      releaseScopeCreate.countDown();
      launcher.join(5_000);
    }

    // 2. ExecutionContext rollback gate termination: tryExecuteCallbackTurn is false before
    // launch (-1), true while active (1), and false after launch rollback or normal exit (0).
    RejectedExecutionException reject = new RejectedExecutionException("rollback-gate");
    Environment rejectingEnv =
        Environment.configureOverlay()
            .backingExecutor(cmd -> {
              throw reject;
            })
            .overlay(Environment.defaultEnvironment());
    ExecutionContext rollbackCtx = ExecutionContext.createForNewTree(rejectingEnv);
    assertThat(rollbackCtx.tryExecuteCallbackTurn(() -> {})).isFalse();
    assertThrows(
        RejectedExecutionException.class, () -> rollbackCtx.launchInitialTopLevelScope(() -> 1));
    assertThat(rollbackCtx.tryExecuteCallbackTurn(() -> {})).isFalse();
    assertThat(rollbackCtx.sequentialExecutor().tryExecuteCallbackTurn(() -> {})).isFalse();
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

  private static Environment recordingStrandEventsEnv(List<String> events) {
    return envWith(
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
          public void strandComplete(long runtimeNanos, State state) {
            events.add("complete:" + state + ":" + runtimeNanos);
          }
        },
        TimingMode.FULL);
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
