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
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.SettableFuture;
import com.google.common.util.concurrent.Uninterruptibles;
import com.google.errorprone.annotations.ThreadSafe;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

/**
 * Shared real-code conformance suite (Layer 1) exercising the core {@link Strand} {@code (State ×
 * Event)} lifecycle, policy lattice, deadline, Scope exit drain, and open-Scope retention
 * invariants uniformly across every {@link AbstractStrand} implementation.
 *
 * <p><b>Maintenance / 3-Layer Sync Rule:</b> If a test here fails, first distinguish a regression
 * (fix production code) from an intentional spec/protocol evolution (update the governing {@code
 * spec/*.md} {@code [ID]} clause first, then update this Layer 1 contract suite alongside any
 * companion review/breaker state-machine checklists so all verification layers stay synchronized).
 */
@RunWith(Parameterized.class)
public final class StrandLifecycleContractTest {

  /** Controllable handle for driving a single {@link Strand} implementation under test. */
  interface ControlledStrand {
    Strand<String> strand();

    void completeWithValue(String value);

    void completeWithFailure(Throwable cause);

    /**
     * Ensures the strand has reached {@link Strand.State#RUNNING} before exercising transitions.
     */
    default void awaitRunning() throws InterruptedException {}
  }

  /** Factory for each concrete {@link AbstractStrand} implementation covered by this contract. */
  enum Implementation {
    ASYNC_STRAND {
      @Override
      ControlledStrand launch() {
        CountDownLatch started = new CountDownLatch(1);
        SettableFuture<Result<String>> gate = SettableFuture.create();
        Strand<String> strand =
            Strands.async(() -> {
              started.countDown();
              Result<String> outcome;
              try {
                outcome = gate.get();
              } catch (ExecutionException e) {
                throw new AssertionError(e);
              }
              if (outcome.isFailed()) {
                Throwable f = outcome.failure();
                if (f instanceof Exception ex) {
                  throw ex;
                }
                if (f instanceof Error err) {
                  throw err;
                }
                throw new AssertionError(f);
              }
              return outcome.value();
            });
        return new ControlledStrand() {
          @Override
          public Strand<String> strand() {
            return strand;
          }

          @Override
          public void completeWithValue(String value) {
            gate.set(Result.ofValue(value));
          }

          @Override
          public void completeWithFailure(Throwable cause) {
            gate.set(Result.ofFailure(cause));
          }

          @Override
          public void awaitRunning() throws InterruptedException {
            assertThat(started.await(5, SECONDS)).isTrue();
          }
        };
      }
    },
    CALLBACK_STRAND {
      @Override
      ControlledStrand launch() {
        ContractCallbackStrand strand = new ContractCallbackStrand(Scope.current());
        Scope.current().registerOwnedStrand(strand);
        strand.completeStartupEvents();
        return new ControlledStrand() {
          @Override
          public Strand<String> strand() {
            return strand;
          }

          @Override
          public void completeWithValue(String value) {
            if (strand.claimNaturalFinishing()) {
              strand.publishTerminal(Strand.State.SUCCEEDED, Result.ofValue(value));
            }
          }

          @Override
          public void completeWithFailure(Throwable cause) {
            if (strand.claimNaturalFinishing()) {
              strand.publishTerminal(Strand.State.FAILED, Result.ofFailure(cause));
            }
          }
        };
      }
    };

    abstract ControlledStrand launch();
  }

  @ThreadSafe
  private static final class ContractCallbackStrand extends CallbackStrand<String> {
    ContractCallbackStrand(Scope owningScope) {
      super(owningScope);
    }

    @Override
    void onEarlyTermination(
        State stopState, Throwable stopCause, boolean restoreAbsorbedInterrupt) {}
  }

  @Parameters(name = "{0}")
  public static ImmutableList<Implementation> parameters() {
    return ImmutableList.copyOf(Implementation.values());
  }

  @Rule public final StrandsRule strands = StrandsRule.create();

  private final Implementation impl;

  public StrandLifecycleContractTest(Implementation impl) {
    this.impl = impl;
  }

  // Conformance: [CORE-STRAND-1], [CORE-STRAND-4], [CORE-STRAND-6], [CORE-SCOPE-2]
  @Test
  @InStrand
  public void running_succeed_deliversValueAndReleasesFromOpenScope() throws Exception {
    ControlledStrand cs = impl.launch();
    Strand<String> s = cs.strand();
    cs.completeWithValue("ok");
    assertThat(s.await()).isEqualTo("ok");
    assertThat(s.state()).isEqualTo(Strand.State.SUCCEEDED);
    assertThat(s.observeResultNow()).hasValue(Result.ofValue("ok"));
    awaitOwnedStrandCountZero();
  }

  // Conformance: [CORE-FAIL-1], [CORE-SCOPE-3], [CORE-SCOPE-4]
  @Test
  public void running_fail_dispositionRespectsAwaitAndReportUnassignedAndCancelAndDiscard()
      throws Exception {
    // 1. Await-and-Report failure propagates out of normal Scope exit.
    IOException awrBoom = new IOException("contract-awr-boom");
    StrandsFuture<String> awrRun =
        Strands.concurrent(() -> {
          ControlledStrand cs = impl.launch();
          cs.strand().onScopeExitAwaitAndReport();
          cs.completeWithFailure(awrBoom);
          return "normal-body";
        });
    ExecutionException ex = assertThrows(ExecutionException.class, () -> awrRun.get(5, SECONDS));
    assertThat(ex).hasCauseThat().isSameInstanceAs(awrBoom);

    // 2. Unassigned failure preserves normal Scope return and escalates
    // UndeliveredStrandOutcomeException to UnhandledExceptionHandler.
    IOException unassignedBoom = new IOException("contract-unassigned-boom");
    List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
    List<Throwable> causes = Collections.synchronizedList(new ArrayList<>());
    Environment uehEnv =
        Environment.configureOverlay()
            .unhandledExceptionHandler((src, cause) -> {
              sources.add(src);
              causes.add(cause);
            })
            .overlay(Environment.defaultEnvironment());
    String unassignedResult =
        Strands.concurrent(
                uehEnv,
                () -> {
                  ControlledStrand cs = impl.launch();
                  cs.awaitRunning();
                  cs.completeWithFailure(unassignedBoom);
                  // Wait for failure deterministically without delivering the outcome.
                  ((AbstractStrand<?>) cs.strand()).awaitTerminalUninterruptibly();
                  assertThat(cs.strand().state()).isEqualTo(Strand.State.FAILED);
                  return "unassigned-body";
                })
            .get(5, SECONDS);
    assertThat(unassignedResult).isEqualTo("unassigned-body");
    assertThat(sources).containsExactly(UnhandledSource.UNDELIVERED_STRAND_OUTCOME);
    assertThat(causes).hasSize(1);
    assertThat(causes.get(0)).isInstanceOf(UndeliveredStrandOutcomeException.class);
    assertThat(causes.get(0).getSuppressed()).asList().containsExactly(unassignedBoom);

    // 3. Cancel-and-Discard failure preserves normal Scope return with zero UEH escalation.
    sources.clear();
    causes.clear();
    String result =
        Strands.concurrent(
                uehEnv,
                () -> {
                  ControlledStrand cs = impl.launch();
                  cs.awaitRunning();
                  cs.strand().onScopeExitCancelAndDiscard();
                  cs.completeWithFailure(new IOException("discarded-boom"));
                  ((AbstractStrand<?>) cs.strand()).awaitTerminalUninterruptibly();
                  assertThat(cs.strand().state()).isEqualTo(Strand.State.FAILED);
                  return "discard-ok";
                })
            .get(5, SECONDS);
    assertThat(result).isEqualTo("discard-ok");
    assertThat(sources).isEmpty();
    assertThat(causes).isEmpty();
  }

  // Conformance: [CORE-STRAND-1], [CORE-STRAND-5], [CORE-SCOPE-3], [CORE-SCOPE-2]
  @Test
  @InStrand
  public void running_cancel_isIdempotentRejectsAwaitAndReportAndUnlinks() throws Exception {
    ControlledStrand cs = impl.launch();
    cs.awaitRunning();
    Strand<String> s = cs.strand();
    assertThat(s.state()).isEqualTo(Strand.State.RUNNING);
    s.cancel();
    s.cancel();
    Result<String> outcome = s.awaitResult();
    assertThat(s.state()).isEqualTo(Strand.State.CANCELLED);
    assertThat(outcome.failure()).isInstanceOf(CancellationException.class);
    assertThat(outcome.failure().getSuppressed()).isEmpty();
    IllegalStateException ise =
        assertThrows(IllegalStateException.class, s::onScopeExitAwaitAndReport);
    assertThat(ise).hasMessageThat().contains("Cancel and Discard");
    awaitOwnedStrandCountZero();
  }

  // Conformance: [CORE-STRAND-6], [CORE-EXEC-2], [CORE-SCOPE-3]
  @Test
  @InStrand
  public void running_zeroDeadline_doesNotSuspendAppliesCancelAndDiscardAndTimesOut()
      throws Exception {
    ControlledStrand cs = impl.launch();
    cs.awaitRunning();
    Strand<String> s = cs.strand();
    assertThat(s.state()).isEqualTo(Strand.State.RUNNING);
    s.onScopeExitAwaitAndReport();
    AtomicBoolean canaryRan = new AtomicBoolean(false);
    var _ = Strands.launch(() -> canaryRan.set(true));

    assertThat(s.observeResultCancellingAfter(Duration.ZERO)).isEmpty();
    assertThat(canaryRan.get()).isFalse();
    IllegalStateException ise =
        assertThrows(IllegalStateException.class, s::onScopeExitAwaitAndReport);
    assertThat(ise).hasMessageThat().contains("Cancel and Discard");

    Result<String> outcome = s.awaitResult();
    assertThat(s.state()).isEqualTo(Strand.State.TIMED_OUT);
    assertThat(outcome.failure()).isInstanceOf(TimeoutException.class);
  }

  // Conformance: [CORE-STRAND-6], [CORE-SCOPE-3]
  @Test
  @InStrand
  public void running_positiveDeadline_timesOutAndRejectsAwaitAndReport() throws Exception {
    ControlledStrand cs = impl.launch();
    cs.awaitRunning();
    Strand<String> s = cs.strand();
    assertThat(s.state()).isEqualTo(Strand.State.RUNNING);
    assertThat(s.observeResultCancellingAfter(Duration.ofMillis(15))).isEmpty();
    assertThat(((AbstractStrand<?>) s).isOutcomeDelivered()).isFalse();
    IllegalStateException ise =
        assertThrows(IllegalStateException.class, s::onScopeExitAwaitAndReport);
    assertThat(ise).hasMessageThat().contains("Cancel and Discard");
    Result<String> outcome = s.awaitResult();
    assertThat(s.state()).isEqualTo(Strand.State.TIMED_OUT);
    assertThat(outcome.failure()).isInstanceOf(TimeoutException.class);
    assertThat(outcome.failure().getSuppressed()).isEmpty();
  }

  // Conformance: [CORE-SCOPE-1], [CORE-SCOPE-2], [CORE-SCOPE-4], [CORE-STRAND-1]
  @Test
  public void running_scopeExitUnderInterruptedOwner_drainsToScopeShutdownAndPreservesInterrupt()
      throws Exception {
    List<Strand<String>> captured = Collections.synchronizedList(new ArrayList<>());
    AtomicBoolean ownerInterruptedAfterNested = new AtomicBoolean(false);
    IllegalStateException bodyBoom = new IllegalStateException("scope-body-boom");
    Strands.concurrent(() -> {
          try {
            IllegalStateException thrown =
                assertThrows(
                    IllegalStateException.class,
                    () ->
                        Strands.scope(() -> {
                          ControlledStrand cs = impl.launch();
                          cs.awaitRunning();
                          assertThat(cs.strand().state()).isEqualTo(Strand.State.RUNNING);
                          cs.strand().onScopeExitCancelAndDiscard();
                          captured.add(cs.strand());
                          Thread.currentThread().interrupt();
                          throw bodyBoom;
                        }));
            assertThat(thrown).isSameInstanceAs(bodyBoom);
            ownerInterruptedAfterNested.set(Thread.interrupted());
            assertThat(captured).hasSize(1);
            Strand<String> s = captured.get(0);
            assertThat(s.state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
            assertThat(((AbstractStrand<String>) s).terminalResult().failure())
                .isInstanceOf(ScopeShutdownException.class);
            IllegalStateException outsideIse =
                assertThrows(IllegalStateException.class, s::observeResultNow);
            assertThat(outsideIse).hasMessageThat().contains("outside its scope");
          } finally {
            var _ = Thread.interrupted();
          }
          return null;
        })
        .get(5, SECONDS);

    assertThat(ownerInterruptedAfterNested.get()).isTrue();
  }

  // Conformance: [CORE-STRAND-1], [CORE-STRAND-5], [CORE-STRAND-6]
  @Test
  @InStrand
  public void terminal_allMutatorsAreNoOpsPreservingOutcome() throws Exception {
    ControlledStrand cs = impl.launch();
    Strand<String> s = cs.strand();
    cs.completeWithValue("stable");
    assertThat(s.await()).isEqualTo("stable");

    assertThat(s.observeResultCancellingAfter(Duration.ZERO)).hasValue(Result.ofValue("stable"));
    // Terminal Duration.ZERO observation does not opt out of Await and Report.
    s.onScopeExitAwaitAndReport();
    s.cancel();
    // Post-terminal cancel() still applies Cancel and Discard ([CORE-STRAND-5] / [CORE-SCOPE-3]).
    IllegalStateException ise =
        assertThrows(IllegalStateException.class, s::onScopeExitAwaitAndReport);
    assertThat(ise).hasMessageThat().contains("Cancel and Discard");
    assertThat(((AbstractStrand<String>) s).initiateScopeShutdown())
        .isEqualTo(AbstractStrand.EarlyTerminationResult.ALREADY_TERMINAL);
    assertThat(s.state()).isEqualTo(Strand.State.SUCCEEDED);
    assertThat(s.await()).isEqualTo("stable");
  }

  // Conformance: [CORE-SCOPE-3]
  @Test
  @InStrand
  public void running_scopeExitPolicyLattice_isMonotonic() throws Exception {
    ControlledStrand cs = impl.launch();
    cs.awaitRunning();
    Strand<String> s = cs.strand();
    assertThat(s.state()).isEqualTo(Strand.State.RUNNING);
    s.onScopeExitAwaitAndReport();
    s.onScopeExitAwaitAndReport(); // Idempotent.
    s.onScopeExitCancelAndDiscard(); // AWR -> CAD permitted.
    s.onScopeExitCancelAndDiscard(); // Idempotent.
    IllegalStateException ise =
        assertThrows(IllegalStateException.class, s::onScopeExitAwaitAndReport);
    assertThat(ise).hasMessageThat().contains("Cancel and Discard");
    cs.completeWithValue("done");
    assertThat(s.await()).isEqualTo("done");
  }

  // Conformance: [CORE-SCOPE-2]
  @Test
  @InStrand
  public void openScope_unlinksCompletedCancelledAndTimedOutStrands() throws Exception {
    for (int i = 0; i < 30; i++) {
      ControlledStrand ok = impl.launch();
      ok.completeWithValue("v" + i);
      assertThat(ok.strand().await()).isEqualTo("v" + i);

      // Undelivered CANCELLED and TIMED_OUT strands must unlink via Cancel-and-Discard release
      // (without calling awaitResult(), which would take the outcomeDelivered release path).
      ControlledStrand cancelled = impl.launch();
      cancelled.awaitRunning();
      AbstractStrand<?> cancelledStrand = (AbstractStrand<?>) cancelled.strand();
      cancelledStrand.cancel();
      cancelledStrand.awaitTerminalUninterruptibly();
      assertThat(cancelledStrand.state()).isEqualTo(Strand.State.CANCELLED);
      assertThat(cancelledStrand.isOutcomeDelivered()).isFalse();

      ControlledStrand timedOut = impl.launch();
      timedOut.awaitRunning();
      AbstractStrand<?> timedOutStrand = (AbstractStrand<?>) timedOut.strand();
      var _ = timedOutStrand.observeResultCancellingAfter(Duration.ZERO);
      timedOutStrand.awaitTerminalUninterruptibly();
      assertThat(timedOutStrand.state()).isEqualTo(Strand.State.TIMED_OUT);
      assertThat(timedOutStrand.isOutcomeDelivered()).isFalse();
    }
    awaitOwnedStrandCountZero();
  }

  private static void awaitOwnedStrandCountZero() {
    long deadline = System.nanoTime() + SECONDS.toNanos(5);
    while (Scope.current().trackedOwnedStrandCount() > 0 && System.nanoTime() < deadline) {
      Uninterruptibles.sleepUninterruptibly(Duration.ofMillis(2));
    }
    assertThat(Scope.current().trackedOwnedStrandCount()).isEqualTo(0);
  }
}
