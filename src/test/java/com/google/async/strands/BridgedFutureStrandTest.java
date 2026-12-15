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

import static com.google.async.strands.Strands.scope;
import static com.google.async.strands.Strands.toStrand;
import static com.google.common.truth.Truth.assertThat;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import com.google.async.strands.Environment.UnhandledSource;
import com.google.async.strands.testing.StrandsRule;
import com.google.async.strands.testing.StrandsRule.InStrand;
import com.google.common.util.concurrent.AbstractFuture;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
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
public final class BridgedFutureStrandTest {

  @Rule public final StrandsRule strands = StrandsRule.create();

  // Conformance: [CORE-STRAND-1] [CORE-STRAND-3] [CORE-FAIL-1]
  @Test
  @InStrand
  public void toStrand_immediateFutures_stateAndOutcomeContracts() throws Exception {
    Strand<String> ok = toStrand(Futures.immediateFuture("done"));
    assertThat(ok.state()).isEqualTo(Strand.State.SUCCEEDED);
    assertThat(ok.await()).isEqualTo("done");

    // Externally cancelled future enters general State.FAILED with CancellationException!
    Strand<String> cancelled = toStrand(Futures.immediateCancelledFuture());
    assertThat(cancelled.state()).isEqualTo(Strand.State.FAILED);
    Result<String> cancelRes = cancelled.awaitResult();
    assertThat(cancelRes.isFailed()).isTrue();
    assertThat(cancelRes.failure()).isInstanceOf(CancellationException.class);

    IOException io = new IOException("io");
    Strand<String> failed = toStrand(Futures.immediateFailedFuture(io));
    assertThat(failed.state()).isEqualTo(Strand.State.FAILED);
    assertThat(failed.awaitResult().failure()).isSameInstanceAs(io);
  }

  // Conformance: [CORE-STRAND-3] [CORE-FAIL-1]
  @Test
  @InStrand
  public void toStrand_runningListenableFuture_normalCompletionNullValueFailureAndCovariance()
      throws Exception {
    // 1. Running ListenableFuture completing normally (covariant subtype).
    SettableFuture<String> subFuture = SettableFuture.create();
    Strand<CharSequence> adapted = toStrand(subFuture);
    assertThat(adapted.state()).isEqualTo(Strand.State.RUNNING);
    subFuture.set("adapted-async");
    assertThat(adapted.state()).isEqualTo(Strand.State.SUCCEEDED);
    assertThat((Object) adapted.await()).isEqualTo("adapted-async");

    // 2. Running ListenableFuture completing with null value.
    SettableFuture<@Nullable String> nullFuture = SettableFuture.create();
    Strand<@Nullable String> nullStrand = toStrand(nullFuture);
    assertThat(nullStrand.state()).isEqualTo(Strand.State.RUNNING);
    nullFuture.set(null);
    assertThat(nullStrand.state()).isEqualTo(Strand.State.SUCCEEDED);
    assertThat(nullStrand.await()).isNull();

    // 3. Running ListenableFuture failing with checked exception unwraps ExecutionException.
    SettableFuture<String> failingFuture = SettableFuture.create();
    Strand<String> failingStrand = toStrand(failingFuture);
    IOException boom = new IOException("lf-boom");
    failingFuture.setException(boom);
    assertThat(failingStrand.state()).isEqualTo(Strand.State.FAILED);
    assertThat(failingStrand.awaitResult().failure()).isSameInstanceAs(boom);

    // 4. Running ListenableFuture whose get() throws an unchecked exception directly (unwrapped).
    IllegalStateException directBoom = new IllegalStateException("direct-lf-get-boom");
    AtomicReference<Runnable> directListener = new AtomicReference<>();
    ListenableFuture<String> directThrowLf =
        new AbstractFuture<>() {
          @Override
          public void addListener(Runnable r, Executor e) {
            directListener.set(r);
          }

          @Override
          public String get() {
            throw directBoom;
          }
        };
    Strand<String> directStrand = toStrand(directThrowLf);
    directListener.get().run();
    assertThat(directStrand.state()).isEqualTo(Strand.State.FAILED);
    assertThat(directStrand.awaitResult().failure()).isSameInstanceAs(directBoom);
  }

  // Conformance: [CORE-STRAND-3] [CORE-FAIL-1]
  @Test
  @InStrand
  public void
      toStrand_externalCancellation_preservesCancellationDetailsAndHandlesNonStandardFuture()
          throws Exception {
    // 1. Running ListenableFuture throwing rich CancellationException preserves message/cause/supp.
    IOException cancelCause = new IOException("cancel-cause");
    IOException cancelSupp = new IOException("cancel-suppressed");
    CancellationException richCancel = new CancellationException("rich-lf-cancel");
    richCancel.initCause(cancelCause);
    richCancel.addSuppressed(cancelSupp);
    AtomicReference<Runnable> lfListener = new AtomicReference<>();
    ListenableFuture<String> richCancelLf =
        new AbstractFuture<>() {
          @Override
          public void addListener(Runnable r, Executor e) {
            lfListener.set(r);
          }

          @Override
          public boolean isCancelled() {
            return true;
          }

          @Override
          public String get() {
            throw richCancel;
          }
        };
    Strand<String> richLfStrand = toStrand(richCancelLf);
    lfListener.get().run();
    assertThat(richLfStrand.state()).isEqualTo(Strand.State.FAILED);
    Throwable actualLfCancel = richLfStrand.awaitResult().failure();
    assertThat(actualLfCancel).isSameInstanceAs(richCancel);
    assertThat(actualLfCancel).hasMessageThat().isEqualTo("rich-lf-cancel");
    assertThat(actualLfCancel).hasCauseThat().isSameInstanceAs(cancelCause);
    assertThat(actualLfCancel.getSuppressed()).asList().containsExactly(cancelSupp);

    // 2. Non-standard ListenableFuture where isCancelled() is true but get() returns normally ->
    // synthesizes blank CancellationException per [CORE-STRAND-3].
    AtomicReference<Runnable> oddLfListener = new AtomicReference<>();
    ListenableFuture<String> oddCancelledLf =
        new AbstractFuture<>() {
          @Override
          public void addListener(Runnable r, Executor e) {
            oddLfListener.set(r);
          }

          @Override
          public boolean isCancelled() {
            return true;
          }

          @Override
          public String get() {
            return "ignored-value";
          }
        };
    Strand<String> oddLfStrand = toStrand(oddCancelledLf);
    oddLfListener.get().run();
    assertThat(oddLfStrand.state()).isEqualTo(Strand.State.FAILED);
    assertThat(oddLfStrand.awaitResult().failure()).isInstanceOf(CancellationException.class);

    // 3. ListenableFuture where isCancelled() throws unchecked exception fails strand cleanly
    // (never wedges in RUNNING).
    IllegalStateException isCancelledBoom = new IllegalStateException("isCancelled-boom");
    AtomicReference<Runnable> throwingIsCancelledListener = new AtomicReference<>();
    ListenableFuture<String> throwingIsCancelledLf =
        new AbstractFuture<>() {
          @Override
          public void addListener(Runnable r, Executor e) {
            throwingIsCancelledListener.set(r);
          }

          @Override
          public boolean isCancelled() {
            throw isCancelledBoom;
          }

          @Override
          public String get() {
            return "ok";
          }
        };
    Strand<String> throwingIsCancelledStrand = toStrand(throwingIsCancelledLf);
    throwingIsCancelledListener.get().run();
    assertThat(throwingIsCancelledStrand.state()).isEqualTo(Strand.State.FAILED);
    assertThat(throwingIsCancelledStrand.awaitResult().failure()).isSameInstanceAs(isCancelledBoom);

    // 4. Plain Future throwing rich CancellationException + non-standard isCancelled()==true with
    // normal get() + direct unchecked throw + direct InterruptedException without early stop.
    CancellationException plainRichCancel = new CancellationException("rich-plain-cancel");
    Future<String> plainCancelFuture =
        plainFuture(
            () -> {
              throw plainRichCancel;
            },
            false);
    Strand<String> plainCancelStrand = toStrand(plainCancelFuture);
    assertThat(plainCancelStrand.awaitResult().failure()).isSameInstanceAs(plainRichCancel);
    assertThat(plainCancelStrand.state()).isEqualTo(Strand.State.FAILED);

    Future<String> oddPlainFuture = plainFuture(() -> "ignored", true);
    Strand<String> oddPlainStrand = toStrand(oddPlainFuture);
    assertThat(oddPlainStrand.awaitResult().failure()).isInstanceOf(CancellationException.class);
    assertThat(oddPlainStrand.state()).isEqualTo(Strand.State.FAILED);

    IllegalStateException plainDirectBoom = new IllegalStateException("plain-direct-boom");
    Future<String> plainDirectThrow =
        plainFuture(
            () -> {
              throw plainDirectBoom;
            },
            false);
    Strand<String> plainDirectStrand = toStrand(plainDirectThrow);
    assertThat(plainDirectStrand.awaitResult().failure()).isSameInstanceAs(plainDirectBoom);
    assertThat(plainDirectStrand.state()).isEqualTo(Strand.State.FAILED);

    InterruptedException directIe = new InterruptedException("plain-get-ie");
    Future<String> plainIeFuture =
        plainFuture(
            () -> {
              throw directIe;
            },
            false);
    Strand<String> plainIeStrand = toStrand(plainIeFuture);
    assertThat(plainIeStrand.awaitResult().failure()).isSameInstanceAs(directIe);
    assertThat(plainIeStrand.state()).isEqualTo(Strand.State.FAILED);
  }

  // Conformance: [CORE-STRAND-3] [CORE-FAIL-4]
  @Test
  @InStrand
  public void toStrand_runningListenableFuture_throwsOnCancelAttachedAsSuppressedAndReentrantSafe()
      throws Exception {
    RuntimeException cancelBoom = new RuntimeException("cancel hook threw");
    AtomicReference<Strand<String>> strandRef = new AtomicReference<>();
    AtomicBoolean reentrantObservedEmpty = new AtomicBoolean(false);
    AtomicReference<Throwable> reentrantError = new AtomicReference<>();
    AbstractFuture<String> throwingCancelFuture =
        new AbstractFuture<>() {
          @Override
          public boolean cancel(boolean mayInterruptIfRunning) {
            // Re-entering cancel() and observeResultCancellingAfter() from inside non-deferred
            // cancel(true) must return promptly without blocking or double-cancelling.
            Strand<String> s = strandRef.get();
            s.cancel();
            try {
              reentrantObservedEmpty.set(
                  s.observeResultCancellingAfter(Duration.ofMillis(20)).isEmpty());
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              reentrantError.set(e);
            }
            throw cancelBoom;
          }
        };

    Strand<String> strand = toStrand(throwingCancelFuture);
    strandRef.set(strand);
    assertThat(strand.state()).isEqualTo(Strand.State.RUNNING);

    // cancel() catches non-interruption throws from future.cancel(true), attaches as suppressed
    // onto CancellationException, and transitions synchronously to CANCELLED before returning!
    strand.cancel();
    assertThat(reentrantError.get()).isNull();
    assertThat(reentrantObservedEmpty.get()).isTrue();
    assertThat(strand.state()).isEqualTo(Strand.State.CANCELLED);
    Result<String> result = strand.awaitResult();
    assertThat(result.failure()).isInstanceOf(CancellationException.class);
    assertThat(result.failure().getSuppressed()).asList().containsExactly(cancelBoom);
  }

  // Conformance: [CORE-STRAND-3] [CORE-STRAND-6] [CORE-SCOPE-3]
  @Test
  public void toStrand_deadlineTimeout_keepsCancelOffTimerThreadAndAppliesImplicitOptOut()
      throws Exception {
    List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler((source, cause) -> sources.add(source))
            .overlay(Environment.defaultEnvironment());

    AtomicReference<String> cancelThreadName = new AtomicReference<>();
    AbstractFuture<String> slowFuture =
        new AbstractFuture<>() {
          @Override
          public boolean cancel(boolean mayInterruptIfRunning) {
            cancelThreadName.set(Thread.currentThread().getName());
            return super.cancel(mayInterruptIfRunning);
          }
        };

    // Unawaited timed-out strand must implicitly opt out via Cancel and Discard (no
    // UndeliveredStrandOutcomeException at normal Scope exit!).
    Strands.concurrent(
            env,
            () -> {
              Strand<String> strand = toStrand(slowFuture);
              assertThat(strand.observeResultCancellingAfter(Duration.ofMillis(20))).isEmpty();
              assertThat(strand.state()).isEqualTo(Strand.State.TIMED_OUT);
              assertThat(slowFuture.isCancelled()).isTrue();
              // Do NOT call await()/awaitResult() — verifies implicit Cancel and Discard opt-out!
              return null;
            })
        .get(5, SECONDS);

    assertThat(cancelThreadName.get()).isNotNull();
    assertThat(cancelThreadName.get()).doesNotContain("Deadline-Timer");
    assertThat(sources).isEmpty();
  }

  // Conformance: [CORE-SCOPE-3] [CORE-STRAND-6]
  @Test
  @InStrand
  public void toStrand_hasImplicitCancelAndDiscard_rejectsAwaitAndReportDuringCancellingTimeout()
      throws Exception {
    CountDownLatch enteredCancel = new CountDownLatch(1);
    CountDownLatch releaseCancel = new CountDownLatch(1);
    AtomicBoolean awaitOk = new AtomicBoolean(false);
    AbstractFuture<String> slowCancelFuture =
        new AbstractFuture<>() {
          @Override
          protected void interruptTask() {
            enteredCancel.countDown();
            try {
              awaitOk.set(releaseCancel.await(5, SECONDS));
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
        };

    AbstractStrand<String> strand = (AbstractStrand<String>) toStrand(slowCancelFuture);
    try {
      var _ = strand.initiateTimeoutFromTimer();
      assertThat(enteredCancel.await(5, SECONDS)).isTrue();
      assertThat(strand.state()).isEqualTo(Strand.State.CANCELLING);
      assertThat(strand.hasImplicitCancelAndDiscard()).isTrue();
      // Even while still CANCELLING(TIMED_OUT), onScopeExitAwaitAndReport MUST reject with ISE!
      IllegalStateException ise =
          assertThrows(IllegalStateException.class, strand::onScopeExitAwaitAndReport);
      assertThat(ise).hasMessageThat().contains("Cancel and Discard");
      assertThat(strand.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
    } finally {
      releaseCancel.countDown();
    }
    assertThat(strand.awaitResult().failure()).isInstanceOf(TimeoutException.class);
    assertThat(strand.state()).isEqualTo(Strand.State.TIMED_OUT);
    assertThat(awaitOk.get()).isTrue();
  }

  // Conformance: [CORE-STRAND-3] [CORE-SCOPE-2] [ENV-CTX-1]
  @Test
  public void toStrand_runningPlainFuture_contextFreeScopeFreeForwardsCancelAndInterruptsAdapter()
      throws Exception {
    ThreadLocal<String> callerCtx = new ThreadLocal<>();
    callerCtx.set("caller-ctx");
    AtomicInteger ctxApplyCalls = new AtomicInteger();
    AtomicReference<String> adapterSeenCtx = new AtomicReference<>("unset");
    AtomicBoolean adapterSawInScope = new AtomicBoolean(true);
    AtomicBoolean cancelCalled = new AtomicBoolean(false);
    AtomicBoolean adapterInterrupted = new AtomicBoolean(false);
    CountDownLatch getEntered = new CountDownLatch(1);
    CountDownLatch adapterExited = new CountDownLatch(1);
    RuntimeException cancelBoom = new RuntimeException("plain cancel boom");

    Environment env =
        new Environment() {
          @Override
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            return Optional.of(r -> {
              ctxApplyCalls.incrementAndGet();
              String snap = callerCtx.get();
              return () -> {
                String prev = callerCtx.get();
                callerCtx.set(snap);
                try {
                  r.run();
                } finally {
                  callerCtx.set(prev);
                }
              };
            });
          }
        };

    @SuppressWarnings("ShouldNotSubclass") // Intentional plain non-ListenableFuture test double.
    Future<String> plainFuture =
        new Future<>() {
          @Override
          public boolean cancel(boolean mayInterruptIfRunning) {
            cancelCalled.set(true);
            throw cancelBoom;
          }

          @Override
          public boolean isCancelled() {
            return cancelCalled.get();
          }

          @Override
          public boolean isDone() {
            return cancelCalled.get();
          }

          @Override
          public String get() throws InterruptedException {
            adapterSeenCtx.set(callerCtx.get());
            adapterSawInScope.set(Strands.inScope());
            getEntered.countDown();
            try {
              var _ = new CountDownLatch(1).await(5, SECONDS);
              return "never";
            } catch (InterruptedException e) {
              adapterInterrupted.set(true);
              throw e;
            } finally {
              adapterExited.countDown();
            }
          }

          @Override
          public String get(long timeout, TimeUnit unit)
              throws InterruptedException, ExecutionException, TimeoutException {
            return get();
          }
        };

    try {
      Strands.concurrent(
              env,
              () -> {
                int applyBefore = ctxApplyCalls.get();
                Strand<String> strand = toStrand(plainFuture);
                assertThat(strand.state()).isEqualTo(Strand.State.RUNNING);
                assertThat(getEntered.await(5, SECONDS)).isTrue();
                // Plain Future adapter VT MUST NOT invoke ContextPropagationOperator!
                assertThat(ctxApplyCalls.get()).isEqualTo(applyBefore);

                strand.cancel();
                assertThat(cancelCalled.get()).isTrue();
                assertThat(strand.state()).isEqualTo(Strand.State.CANCELLED);
                // Cancelling must interrupt adapter VT directly BEFORE Scope exit!
                assertThat(adapterExited.await(5, SECONDS)).isTrue();
                assertThat(adapterInterrupted.get()).isTrue();

                Result<String> res = strand.awaitResult();
                assertThat(res.failure()).isInstanceOf(CancellationException.class);
                assertThat(res.failure().getSuppressed()).asList().containsExactly(cancelBoom);
                return null;
              })
          .get(5, SECONDS);
    } finally {
      callerCtx.remove();
    }
    assertThat(adapterSeenCtx.get()).isNull();
    assertThat(adapterSawInScope.get()).isFalse();
  }

  // Conformance: [CORE-STRAND-3] [CORE-SCOPE-4]
  @Test
  public void toStrand_scopeShutdownCancelsBridgedFutureAndTransitionsToScopeShutdown()
      throws Exception {
    List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler((source, cause) -> sources.add(source))
            .overlay(Environment.defaultEnvironment());
    SettableFuture<Integer> lf = SettableFuture.create();
    CompletableFuture<Integer> cf = new CompletableFuture<>();
    AtomicReference<Strand<Integer>> lfStrandRef = new AtomicReference<>();
    AtomicReference<Strand<Integer>> cfStrandRef = new AtomicReference<>();

    var _ =
        Strands.concurrent(
                env,
                () ->
                    scope(() -> {
                      Strand<Integer> s1 = toStrand(lf);
                      s1.onScopeExitCancelAndDiscard();
                      lfStrandRef.set(s1);

                      Strand<Integer> s2 = toStrand(cf);
                      cfStrandRef.set(s2);
                      return null;
                    }))
            .get(5, SECONDS);

    assertThat(lf.isCancelled()).isTrue();
    assertThat(lfStrandRef.get().state()).isEqualTo(Strand.State.CANCELLED);
    assertThat(cf.isCancelled()).isTrue();
    assertThat(cfStrandRef.get().state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
    assertThat(sources).containsExactly(UnhandledSource.UNDELIVERED_STRAND_OUTCOME);
  }

  // Conformance: [ENV-OBS-1] [CORE-STRAND-3]
  @Test
  public void toStrand_eventListenerCausalOrderingAndTimingForListenableInlineAndPlainFutures()
      throws Exception {
    List<String> events = Collections.synchronizedList(new ArrayList<>());
    List<Long> startDelays = Collections.synchronizedList(new ArrayList<>());
    List<Long> completeRuntimes = Collections.synchronizedList(new ArrayList<>());
    EventListener listener =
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
        };
    Environment env =
        Environment.configureOverlay()
            .eventListener(listener)
            .timingMode(TimingMode.FULL)
            .overlay(Environment.defaultEnvironment());

    Strands.concurrent(
            env,
            () -> {
              // 1. Running ListenableFuture completing asynchronously.
              events.clear();
              SettableFuture<String> lf = SettableFuture.create();
              Strand<String> s1 = toStrand(lf);
              assertThat(events).containsExactly("create", "start").inOrder();
              lf.set("ok");
              assertThat(s1.await()).isEqualTo("ok");
              assertThat(events).containsExactly("create", "start", "complete:SUCCEEDED").inOrder();

              // 2. Synchronous inline addListener completion (isDone()==false when toStrand checks,
              // then addListener invokes callback synchronously inline on creator thread!).
              events.clear();
              AtomicBoolean inlineDone = new AtomicBoolean(false);
              ListenableFuture<String> inlineLf =
                  new AbstractFuture<>() {
                    @Override
                    public boolean isDone() {
                      return inlineDone.get();
                    }

                    @Override
                    public void addListener(Runnable r, Executor e) {
                      inlineDone.set(true);
                      r.run();
                    }

                    @Override
                    public String get() {
                      return "inline";
                    }
                  };
              Strand<String> s2 = toStrand(inlineLf);
              assertThat(s2.await()).isEqualTo("inline");
              assertThat(events).containsExactly("create", "start", "complete:SUCCEEDED").inOrder();

              // 3. Running plain Future completing normally + cancelled plain Future (50 races) ->
              // NEVER emits strandComplete before strandStart!
              events.clear();
              CountDownLatch releasePlain = new CountDownLatch(1);
              Future<String> plainOk =
                  plainFuture(
                      () -> {
                        if (!releasePlain.await(5, SECONDS)) {
                          throw new AssertionError("timeout");
                        }
                        return "plain-ok";
                      },
                      false);
              Strand<String> s3 = toStrand(plainOk);
              assertThat(events).containsExactly("create", "start").inOrder();
              releasePlain.countDown();
              assertThat(s3.await()).isEqualTo("plain-ok");
              assertThat(events).containsExactly("create", "start", "complete:SUCCEEDED").inOrder();

              for (int i = 0; i < 50; i++) {
                events.clear();
                CountDownLatch gate = new CountDownLatch(1);
                Future<String> blockingPlain =
                    plainFuture(
                        () -> {
                          var _ = gate.await(5, SECONDS);
                          return "never";
                        },
                        false);
                Strand<String> sCancel = toStrand(blockingPlain);
                sCancel.cancel();
                assertThat(events)
                    .containsExactly("create", "start", "complete:CANCELLED")
                    .inOrder();
              }

              // 4. Throwing addListener rolls back cleanly without emitting any EventListener
              // callbacks or leaving the strand tracked in Scope!
              events.clear();
              int beforeTracked = Scope.current().trackedOwnedStrandCount();
              IllegalStateException addBoom = new IllegalStateException("addListener-boom");
              ListenableFuture<String> throwingAddLf =
                  new AbstractFuture<>() {
                    @Override
                    public void addListener(Runnable r, Executor e) {
                      throw addBoom;
                    }
                  };
              IllegalStateException thrown =
                  assertThrows(IllegalStateException.class, () -> toStrand(throwingAddLf));
              assertThat(thrown).isSameInstanceAs(addBoom);
              assertThat(events).isEmpty();
              assertThat(Scope.current().trackedOwnedStrandCount()).isEqualTo(beforeTracked);

              // 5. Inline completion inside addListener followed by addListener throwing (or
              // Scope rejection) MUST still emit zero EventListener callbacks ([ENV-OBS-1]).
              events.clear();
              IllegalStateException postInlineBoom = new IllegalStateException("post-inline-boom");
              AtomicBoolean inlineThrowDone = new AtomicBoolean(false);
              ListenableFuture<String> inlineThenThrowLf =
                  new AbstractFuture<>() {
                    @Override
                    public boolean isDone() {
                      return inlineThrowDone.get();
                    }

                    @Override
                    public void addListener(Runnable r, Executor e) {
                      inlineThrowDone.set(true);
                      r.run();
                      throw postInlineBoom;
                    }

                    @Override
                    public String get() {
                      return "inline-then-throw";
                    }
                  };
              IllegalStateException thrown2 =
                  assertThrows(IllegalStateException.class, () -> toStrand(inlineThenThrowLf));
              assertThat(thrown2).isSameInstanceAs(postInlineBoom);
              assertThat(events).isEmpty();
              assertThat(Scope.current().trackedOwnedStrandCount()).isEqualTo(beforeTracked);
              return null;
            })
        .get(5, SECONDS);

    assertThat(startDelays).isNotEmpty();
    for (long delay : startDelays) {
      assertThat(delay).isEqualTo(EventListener.UNTIMED_NANOS);
    }
    assertThat(completeRuntimes).hasSize(startDelays.size());
    for (long runtime : completeRuntimes) {
      assertThat(runtime).isAtLeast(0L);
    }
  }

  // Conformance: [CORE-SCOPE-2]
  @Test
  @InStrand
  public void toStrand_cancelAndDiscardReleasesScopeTrackingForBoundedRetention() throws Exception {
    Scope current = Scope.current();
    int baseline = current.trackedOwnedStrandCount();
    for (int i = 0; i < 32; i++) {
      SettableFuture<Integer> lf = SettableFuture.create();
      Strand<Integer> s = toStrand(lf).onScopeExitCancelAndDiscard();
      lf.set(i);
      assertThat(s.state()).isEqualTo(Strand.State.SUCCEEDED);
    }
    assertThat(current.trackedOwnedStrandCount()).isEqualTo(baseline);
  }

  // Conformance: [CORE-STRAND-3] [CORE-STRAND-6]
  @Test
  @InStrand
  public void observeResultCancellingAfter_alreadyCancellingZeroVt_doesNotStealNonDeferredCancel()
      throws Exception {
    CountDownLatch enteredCancel = new CountDownLatch(1);
    CountDownLatch releaseCancel = new CountDownLatch(1);
    AtomicBoolean awaitOk = new AtomicBoolean(false);
    AtomicInteger cancelInvocations = new AtomicInteger();
    AbstractFuture<String> blockingCancelFuture =
        new AbstractFuture<>() {
          @Override
          protected void interruptTask() {
            cancelInvocations.incrementAndGet();
            enteredCancel.countDown();
            try {
              awaitOk.set(releaseCancel.await(5, SECONDS));
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
        };

    AbstractStrand<String> strand = (AbstractStrand<String>) toStrand(blockingCancelFuture);
    AtomicReference<Throwable> cancellerError = new AtomicReference<>();

    Thread canceller =
        Thread.ofPlatform()
            .daemon(true)
            .start(() -> {
              try {
                var _ = strand.initiateScopeShutdown();
              } catch (Throwable t) {
                cancellerError.set(t);
              }
            });
    try {
      assertThat(enteredCancel.await(5, SECONDS)).isTrue();
      assertThat(strand.state()).isEqualTo(Strand.State.CANCELLING);
      assertThat(strand.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.UNASSIGNED);

      // Concurrent Duration.ZERO AND positive-duration deadline observe while CANCELLING from
      // non-deferred shutdown return Optional.empty() promptly without stealing/re-invoking cancel
      // or blocking uninterruptibly on cancelTerminalLatch, apply Cancel and Discard, and do not
      // mark the outcome delivered.
      assertThat(strand.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
      assertThat(strand.observeResultCancellingAfter(Duration.ofMillis(20))).isEmpty();
      assertThat(strand.scopeExitPolicy()).isEqualTo(ScopeExitPolicy.CANCEL_AND_DISCARD);
      assertThat(strand.isOutcomeDelivered()).isFalse();
      assertThat(cancelInvocations.get()).isEqualTo(1);
    } finally {
      releaseCancel.countDown();
      canceller.join(5_000);
    }
    assertThat(canceller.isAlive()).isFalse();
    assertThat(cancellerError.get()).isNull();
    assertThat(awaitOk.get()).isTrue();
    assertThat(strand.state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
    assertThat(strand.isOutcomeDelivered()).isFalse();
  }

  // Conformance: [ENV-OBS-1] [CORE-STRAND-3]
  @Test
  public void toStrand_abortBeforeCreated_unparksOffThreadWaiterAndClosedScopePlainFutureRejects()
      throws Exception {
    List<String> events = Collections.synchronizedList(new ArrayList<>());
    EventListener listener =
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
            events.add("complete:" + state);
          }
        };
    Environment env =
        Environment.configureOverlay()
            .eventListener(listener)
            .overlay(Environment.defaultEnvironment());

    // 1. Off-thread completion arrives during addListener() and parks in
    // StrandEventTracker.awaitInitDone(); throwing from addListener() calls abortBeforeCreated(),
    // unparking the external thread cleanly with zero EventListener callbacks emitted.
    AtomicReference<Thread> offThreadRef = new AtomicReference<>();
    AtomicBoolean offThreadParked = new AtomicBoolean(false);
    AtomicReference<Throwable> offThreadError = new AtomicReference<>();
    IllegalStateException addBoom = new IllegalStateException("add-after-offthread-park");
    AtomicReference<Scope> closedScopeRef = new AtomicReference<>();

    Strands.concurrent(
            env,
            () -> {
              closedScopeRef.set(Scope.current());
              ListenableFuture<String> racingLf =
                  new AbstractFuture<>() {
                    @Override
                    public void addListener(Runnable r, Executor e) {
                      CountDownLatch started = new CountDownLatch(1);
                      Thread offThread =
                          Thread.ofPlatform()
                              .daemon(true)
                              .start(() -> {
                                started.countDown();
                                try {
                                  r.run();
                                } catch (Throwable t) {
                                  offThreadError.set(t);
                                }
                              });
                      offThreadRef.set(offThread);
                      try {
                        if (!started.await(5, SECONDS)) {
                          throw new AssertionError("offThread start timeout");
                        }
                      } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(ie);
                      }
                      long deadline = System.nanoTime() + SECONDS.toNanos(5);
                      while (offThread.getState() != Thread.State.WAITING
                          && offThread.isAlive()
                          && System.nanoTime() < deadline) {
                        LockSupport.parkNanos(100_000L);
                      }
                      offThreadParked.set(offThread.getState() == Thread.State.WAITING);
                      throw addBoom;
                    }

                    @Override
                    public String get() {
                      return "off-thread-done";
                    }
                  };
              IllegalStateException thrown =
                  assertThrows(IllegalStateException.class, () -> toStrand(racingLf));
              assertThat(thrown).isSameInstanceAs(addBoom);
              return null;
            })
        .get(5, SECONDS);

    Thread offThread = offThreadRef.get();
    assertThat(offThread).isNotNull();
    assertThat(offThreadParked.get()).isTrue();
    offThread.join(5_000);
    assertThat(offThread.isAlive()).isFalse();
    assertThat(offThreadError.get()).isNull();
    assertThat(events).isEmpty();

    // 2. Starting a plain-Future BridgedFutureStrand on an already-closed Scope rejects cleanly
    // via abortUnstarted() with zero EventListener callbacks.
    Scope closedScope = closedScopeRef.get();
    BridgedFutureStrand<String> closedPlain =
        new BridgedFutureStrand<>(closedScope, plainFuture(() -> "never", false));
    assertThrows(IllegalStateException.class, closedPlain::start);
    assertThat(closedPlain.state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
    assertThat(events).isEmpty();
  }

  // Conformance: [ENV-OBS-1] [CORE-STRAND-1] [CORE-STRAND-3]
  @Test
  public void toStrand_finishingSnapshotReservesCompletionDuringStrandCompleteCallback()
      throws Exception {
    CountDownLatch enteredComplete = new CountDownLatch(1);
    CountDownLatch releaseComplete = new CountDownLatch(1);
    AtomicBoolean completeAwaitOk = new AtomicBoolean(false);
    AtomicInteger cancelCalls = new AtomicInteger();

    EventListener listener =
        new EventListener() {
          @Override
          public void strandComplete(long runtimeNanos, Strand.State state) {
            enteredComplete.countDown();
            try {
              completeAwaitOk.set(releaseComplete.await(5, SECONDS));
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
        };
    Environment env =
        Environment.configureOverlay()
            .eventListener(listener)
            .overlay(Environment.defaultEnvironment());

    var future =
        new AbstractFuture<String>() {
          @Override
          public boolean cancel(boolean mayInterruptIfRunning) {
            cancelCalls.incrementAndGet();
            return super.cancel(mayInterruptIfRunning);
          }

          boolean finish(String value) {
            return set(value);
          }
        };

    AtomicReference<Throwable> completerError = new AtomicReference<>();
    try {
      Strands.concurrent(
              env,
              () -> {
                Strand<String> strand = toStrand(future);
                Thread t =
                    Thread.ofPlatform()
                        .daemon(true)
                        .start(() -> {
                          try {
                            var _ = future.finish("natural-winner");
                          } catch (Throwable err) {
                            completerError.set(err);
                          }
                        });
                assertThat(enteredComplete.await(5, SECONDS)).isTrue();
                try {
                  // Pre-visibility: while strandComplete() is in flight under FINISHING_SNAPSHOT,
                  // state() MUST still report RUNNING, observeResultNow() MUST be empty, and
                  // cancel() MUST fail the CAS without calling future.cancel(true) or overwriting
                  // SUCCEEDED.
                  assertThat(strand.state()).isEqualTo(Strand.State.RUNNING);
                  assertThat(strand.observeResultNow()).isEmpty();
                  strand.cancel();
                  assertThat(cancelCalls.get()).isEqualTo(0);
                } finally {
                  releaseComplete.countDown();
                  t.join(5_000);
                }
                assertThat(t.isAlive()).isFalse();
                assertThat(strand.state()).isEqualTo(Strand.State.SUCCEEDED);
                assertThat(strand.await()).isEqualTo("natural-winner");
                return null;
              })
          .get(5, SECONDS);
    } finally {
      releaseComplete.countDown();
    }
    assertThat(completerError.get()).isNull();
    assertThat(completeAwaitOk.get()).isTrue();
  }

  // Conformance: [CORE-SCOPE-2] [CORE-STRAND-3]
  @Test
  public void toStrand_plainFutureAdapterThread_drainedByScopeExitBarrier() throws Exception {
    CountDownLatch enteredGet = new CountDownLatch(1);
    CountDownLatch cancelCalled = new CountDownLatch(1);
    CountDownLatch releaseAdapter = new CountDownLatch(1);
    CountDownLatch adapterExited = new CountDownLatch(1);
    AtomicBoolean adapterAwaitOk = new AtomicBoolean(false);

    @SuppressWarnings("ShouldNotSubclass") // Plain Future ignoring interrupt until released.
    Future<String> uninterruptiblePlain =
        new Future<>() {
          @Override
          public boolean cancel(boolean mayInterruptIfRunning) {
            cancelCalled.countDown();
            return true;
          }

          @Override
          public boolean isCancelled() {
            return cancelCalled.getCount() == 0;
          }

          @Override
          public boolean isDone() {
            return isCancelled();
          }

          @Override
          public String get() {
            enteredGet.countDown();
            boolean interrupted = false;
            try {
              long deadline = System.nanoTime() + SECONDS.toNanos(5);
              while (true) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                  return "timeout";
                }
                try {
                  if (releaseAdapter.await(remaining, TimeUnit.NANOSECONDS)) {
                    adapterAwaitOk.set(true);
                    throw new CancellationException();
                  }
                  return "timeout";
                } catch (InterruptedException e) {
                  interrupted = true;
                }
              }
            } finally {
              if (interrupted) {
                Thread.currentThread().interrupt();
              }
              adapterExited.countDown();
            }
          }

          @Override
          public String get(long timeout, TimeUnit unit) {
            return get();
          }
        };

    StrandsFuture<String> main =
        Strands.concurrent(() -> {
          var _ = toStrand(uninterruptiblePlain).onScopeExitCancelAndDiscard();
          assertThat(enteredGet.await(5, SECONDS)).isTrue();
          return "body-done";
        });
    try {
      // Scope exit cancels the strand immediately, yet MUST stay parked in the Exit Barrier until
      // the plain-Future adapter VT unregisters from ScopeThreadFlock.
      assertThat(cancelCalled.await(5, SECONDS)).isTrue();
      assertThat(main.isDone()).isFalse();
      releaseAdapter.countDown();
      assertThat(main.get(5, SECONDS)).isEqualTo("body-done");
      assertThat(adapterExited.await(5, SECONDS)).isTrue();
      assertThat(adapterAwaitOk.get()).isTrue();
    } finally {
      releaseAdapter.countDown();
    }
  }

  // Conformance: [CORE-STRAND-6] [CORE-STRAND-3]
  @Test
  @InStrand
  public void toStrand_deferredTimeout_waiterBlocksOnCancelTerminalLatchWhenTimerVtClaimsCancel()
      throws Exception {
    CountDownLatch enteredCancel = new CountDownLatch(1);
    CountDownLatch releaseCancel = new CountDownLatch(1);
    AtomicBoolean awaitOk = new AtomicBoolean(false);
    AtomicBoolean reentrantReturned = new AtomicBoolean(false);
    AtomicReference<AbstractStrand<String>> strandRef = new AtomicReference<>();
    AbstractFuture<String> slowCancelFuture =
        new AbstractFuture<>() {
          @Override
          protected void interruptTask() {
            // Re-entering finishDeferredTimeoutOnWaiter(true) on the forwarding thread itself must
            // hit cancelForwardState == currentThread and return without self-deadlocking.
            strandRef.get().finishDeferredTimeoutOnWaiter(/* waitIfClaimed= */ true);
            reentrantReturned.set(true);
            enteredCancel.countDown();
            try {
              awaitOk.set(releaseCancel.await(5, SECONDS));
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
        };

    AbstractStrand<String> strand = (AbstractStrand<String>) toStrand(slowCancelFuture);
    strandRef.set(strand);
    AtomicReference<Throwable> waiterError = new AtomicReference<>();
    Thread waiter = null;
    try {
      var _ = strand.initiateTimeoutFromTimer();
      assertThat(enteredCancel.await(5, SECONDS)).isTrue();
      assertThat(reentrantReturned.get()).isTrue();
      assertThat(strand.state()).isEqualTo(Strand.State.CANCELLING);

      waiter =
          Thread.ofPlatform()
              .daemon(true)
              .start(() -> {
                try {
                  strand.finishDeferredTimeoutOnWaiter(/* waitIfClaimed= */ true);
                } catch (Throwable t) {
                  waiterError.set(t);
                }
              });
      long deadline = System.nanoTime() + SECONDS.toNanos(5);
      while (waiter.getState() != Thread.State.WAITING
          && waiter.isAlive()
          && System.nanoTime() < deadline) {
        LockSupport.parkNanos(100_000L);
      }
      assertThat(waiter.getState()).isEqualTo(Thread.State.WAITING);
      assertThat(strand.state()).isEqualTo(Strand.State.CANCELLING);

      releaseCancel.countDown();
      waiter.join(5_000);
      assertThat(waiter.isAlive()).isFalse();
      assertThat(waiterError.get()).isNull();
      assertThat(strand.state()).isEqualTo(Strand.State.TIMED_OUT);
    } finally {
      releaseCancel.countDown();
      if (waiter != null) {
        waiter.join(5_000);
      }
    }
    assertThat(awaitOk.get()).isTrue();
  }

  // Conformance: [CORE-STRAND-1] [CORE-STRAND-3] [ENV-OBS-1]
  @Test
  public void toStrand_concurrentCompletionAndCancelRaces_alwaysPublishSingleTerminalState()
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
                for (int i = 0; i < 50; i++) {
                  roundEvents.clear();
                  SettableFuture<Integer> lf = SettableFuture.create();
                  Strand<Integer> s = toStrand(lf).onScopeExitCancelAndDiscard();
                  int val = i;
                  CountDownLatch ready = new CountDownLatch(2);
                  CountDownLatch go = new CountDownLatch(1);
                  var f1 =
                      racers.submit(() -> {
                        ready.countDown();
                        try {
                          if (go.await(5, SECONDS)) {
                            lf.set(val);
                          }
                        } catch (InterruptedException e) {
                          Thread.currentThread().interrupt();
                        }
                      });
                  var f2 =
                      racers.submit(() -> {
                        ready.countDown();
                        try {
                          if (go.await(5, SECONDS)) {
                            s.cancel();
                          }
                        } catch (InterruptedException e) {
                          Thread.currentThread().interrupt();
                        }
                      });
                  assertThat(ready.await(5, SECONDS)).isTrue();
                  go.countDown();
                  Result<Integer> res = s.awaitResult();
                  var _ = f1.get(5, SECONDS);
                  var _ = f2.get(5, SECONDS);
                  assertThat(s.state().isTerminal()).isTrue();
                  assertThat(roundEvents)
                      .containsExactly("create", "start", "complete:" + s.state())
                      .inOrder();
                  if (s.state() == Strand.State.SUCCEEDED) {
                    assertThat(res.value()).isEqualTo(val);
                  } else {
                    assertThat(s.state()).isEqualTo(Strand.State.CANCELLED);
                    assertThat(res.failure()).isInstanceOf(CancellationException.class);
                  }
                }
                return null;
              })
          .get(15, SECONDS);
    } finally {
      racers.shutdownNow();
      assertThat(racers.awaitTermination(5, SECONDS)).isTrue();
    }
  }

  // Conformance: [CORE-SCOPE-1]
  @Test
  public void toStrand_nullAndOutOfScope_validateEagerly() {
    // Out-of-scope null still throws NullPointerException eagerly before Scope check.
    assertThrows(NullPointerException.class, () -> toStrand(null));
    ListenableFuture<String> done = Futures.immediateFuture("done");
    assertThrows(IllegalStateException.class, () -> toStrand(done));
  }

  @Test
  @InStrand
  public void toStrand_nullFuture_throwsNullPointerException() {
    assertThrows(NullPointerException.class, () -> toStrand(null));
  }

  @FunctionalInterface
  private interface ThrowingSupplier<T> {
    T get() throws Exception;
  }

  @SuppressWarnings("ShouldNotSubclass") // Intentional plain non-ListenableFuture test double.
  private static <T> Future<T> plainFuture(ThrowingSupplier<T> supplier, boolean cancelled) {
    AtomicBoolean cancelFlag = new AtomicBoolean(cancelled);
    return new Future<>() {
      @Override
      public boolean cancel(boolean mayInterruptIfRunning) {
        cancelFlag.set(true);
        return true;
      }

      @Override
      public boolean isCancelled() {
        return cancelFlag.get();
      }

      @Override
      public boolean isDone() {
        return false;
      }

      @Override
      public T get() throws InterruptedException, ExecutionException {
        try {
          return supplier.get();
        } catch (InterruptedException | ExecutionException | RuntimeException | Error e) {
          throw e;
        } catch (Exception e) {
          throw new ExecutionException(e);
        }
      }

      @Override
      public T get(long timeout, TimeUnit unit) throws InterruptedException, ExecutionException {
        return get();
      }
    };
  }
}
