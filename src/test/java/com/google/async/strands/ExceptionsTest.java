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

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class ExceptionsTest {

  private static RuntimeException suppressionDisabledException(String message) {
    return new RuntimeException(
        message,
        /* cause= */ null,
        /* enableSuppression= */ false,
        /* writableStackTrace= */ true) {};
  }

  @Test
  public void unwrap_stripsWrappersTransfersSuppressedFlatAndIsIdempotent() {
    assertThrows(NullPointerException.class, () -> Exceptions.unwrap(null));
    assertThrows(NullPointerException.class, () -> Exceptions.unwrapFailedTaskException(null));

    IOException root = new IOException("root");
    assertThat(Exceptions.unwrap(root)).isSameInstanceAs(root);

    // Zero-allocation fast path (single wrapper with no suppressed) and idempotence.
    FailedTaskException singleWrapper = new FailedTaskException(root);
    assertThat(Exceptions.unwrap(singleWrapper)).isSameInstanceAs(root);
    assertThat(Exceptions.unwrap(Exceptions.unwrap(singleWrapper))).isSameInstanceAs(root);

    // unwrapFailedTaskException leaves ExecutionException intact (both primary and suppressed)
    // while unwrap strips both wrapper types.
    ExecutionException ee = new ExecutionException(root);
    assertThat(Exceptions.unwrapFailedTaskException(ee)).isSameInstanceAs(ee);
    assertThat(Exceptions.unwrapFailedTaskException(new FailedTaskException(ee)))
        .isSameInstanceAs(ee);
    assertThat(
            Exceptions.unwrapFailedTaskException(
                new FailedTaskException(new FailedTaskException(ee))))
        .isSameInstanceAs(ee);
    IOException fteRoot = new IOException("fte-root");
    ExecutionException suppressedEe = new ExecutionException(new IOException("inner-ee-cause"));
    FailedTaskException fteCarryingEe = new FailedTaskException(fteRoot);
    fteCarryingEe.addSuppressed(suppressedEe);
    assertThat(Exceptions.unwrapFailedTaskException(fteCarryingEe)).isSameInstanceAs(fteRoot);
    assertThat(fteRoot.getSuppressed()).asList().containsExactly(suppressedEe);
    assertThat(Exceptions.unwrap(ee)).isSameInstanceAs(root);

    // Nested wrappers transfer suppressed entries flat in outer-to-inner DFS order without mutating
    // intermediate exceptions, and remain idempotent.
    IOException nestedRoot = new IOException("nested-root");
    ExecutionException inner = new ExecutionException(nestedRoot);
    IllegalStateException innerSup = new IllegalStateException("inner-sup");
    inner.addSuppressed(innerSup);

    IOException secondaryCause = new IOException("secondary-cause");
    IllegalStateException secondaryAppSup = new IllegalStateException("secondary-app-sup");
    secondaryCause.addSuppressed(secondaryAppSup);
    IllegalArgumentException nestedWrapperExtra = new IllegalArgumentException("nested-extra");
    FailedTaskException wrappedSecondary = new FailedTaskException(secondaryCause);
    wrappedSecondary.addSuppressed(nestedWrapperExtra);

    IOException eeSupCause = new IOException("ee-sup-cause");
    IOException eeSupExtra = new IOException("ee-sup-extra");
    ExecutionException wrappedEeSup = new ExecutionException(eeSupCause);
    wrappedEeSup.addSuppressed(eeSupExtra);

    FailedTaskException outer = new FailedTaskException(inner);
    outer.addSuppressed(wrappedSecondary);
    outer.addSuppressed(wrappedEeSup);

    Throwable unwrapped = Exceptions.unwrap(outer);
    assertThat(unwrapped).isSameInstanceAs(nestedRoot);
    assertThat(nestedRoot.getSuppressed())
        .asList()
        .containsExactly(secondaryCause, nestedWrapperExtra, eeSupCause, eeSupExtra, innerSup)
        .inOrder();
    // Non-wrapper application suppressed entries on secondaryCause remain untouched.
    assertThat(secondaryCause.getSuppressed()).asList().containsExactly(secondaryAppSup);
    assertThat(Exceptions.unwrap(outer)).isSameInstanceAs(nestedRoot);
    assertThat(nestedRoot.getSuppressed())
        .asList()
        .containsExactly(secondaryCause, nestedWrapperExtra, eeSupCause, eeSupExtra, innerSup)
        .inOrder();

    // Wrapper with null cause stops cleanly on both the 0-suppressed fast path and slow path.
    ExecutionException nullCauseEmpty = new ExecutionException("no cause empty", null);
    assertThat(Exceptions.unwrap(nullCauseEmpty)).isSameInstanceAs(nullCauseEmpty);
    ExecutionException nullCause = new ExecutionException("no cause", null);
    IOException nullCauseSup = new IOException("null-cause-sup");
    nullCause.addSuppressed(nullCauseSup);
    assertThat(Exceptions.unwrap(nullCause)).isSameInstanceAs(nullCause);
    assertThat(nullCause.getSuppressed()).asList().containsExactly(nullCauseSup);
  }

  @Test
  public void unwrap_isIdempotentOnPureCyclesLollipopsAndSuppressedCycles() {
    // 3-node pure wrapper cycle: unwrap(cycleA) == cycleA and unwrap(unwrap(cycleA)) == cycleA,
    // keeping cycle-entry, mid-cycle, and tail-cycle suppressed entries untouched (kills
    // cycle-prefix trim deletion and off-by-one i+1 trim).
    ExecutionException cycleA = new ExecutionException("cycleA") {};
    FailedTaskException cycleASupWrapper = new FailedTaskException(new IOException("cycleA-sup"));
    cycleA.addSuppressed(cycleASupWrapper);
    FailedTaskException cycleB = new FailedTaskException(cycleA);
    IOException cycleBSup = new IOException("cycleB-sup");
    cycleB.addSuppressed(cycleBSup);
    FailedTaskException cycleC = new FailedTaskException(cycleB);
    IOException cycleCSup = new IOException("cycleC-sup");
    cycleC.addSuppressed(cycleCSup);
    cycleA.initCause(cycleC);
    assertThat(Exceptions.unwrap(cycleA)).isSameInstanceAs(cycleA);
    assertThat(Exceptions.unwrap(Exceptions.unwrap(cycleA))).isSameInstanceAs(cycleA);
    assertThat(cycleA.getSuppressed()).asList().containsExactly(cycleASupWrapper);
    assertThat(cycleB.getSuppressed()).asList().containsExactly(cycleBSup);
    assertThat(cycleC.getSuppressed()).asList().containsExactly(cycleCSup);

    // 3-node lollipop wrapper cycle: outer -> cycleEntry -> cycleMid -> cycleTail -> cycleEntry
    // unwraps idempotently to cycleEntry, transferring only outer's suppressed entry while leaving
    // cycleEntry's existing suppressed wrapper, cycleMid, and cycleTail untouched.
    ExecutionException cycleEntry = new ExecutionException("cycle-entry") {};
    FailedTaskException entrySupWrapper = new FailedTaskException(new IOException("entry-sup"));
    cycleEntry.addSuppressed(entrySupWrapper);
    FailedTaskException cycleTail = new FailedTaskException(cycleEntry);
    IOException tailSup = new IOException("tail-sup");
    cycleTail.addSuppressed(tailSup);
    FailedTaskException cycleMid = new FailedTaskException(cycleTail);
    IOException midSup = new IOException("mid-sup");
    cycleMid.addSuppressed(midSup);
    cycleEntry.initCause(cycleMid);
    IOException lollipopSup = new IOException("lollipop-sup");
    FailedTaskException lollipopOuter = new FailedTaskException(cycleEntry);
    lollipopOuter.addSuppressed(lollipopSup);
    assertThat(Exceptions.unwrap(lollipopOuter)).isSameInstanceAs(cycleEntry);
    assertThat(Exceptions.unwrap(Exceptions.unwrap(lollipopOuter))).isSameInstanceAs(cycleEntry);
    assertThat(cycleEntry.getSuppressed())
        .asList()
        .containsExactly(entrySupWrapper, lollipopSup)
        .inOrder();
    assertThat(cycleMid.getSuppressed()).asList().containsExactly(midSup);
    assertThat(cycleTail.getSuppressed()).asList().containsExactly(tailSup);

    // Self-cause ExecutionException subclass terminates cleanly without stripping itself.
    ExecutionException selfCause =
        new ExecutionException("self-cause") {
          @Override
          public Throwable getCause() {
            return this;
          }
        };
    assertThat(Exceptions.unwrap(selfCause)).isSameInstanceAs(selfCause);

    // Mutual suppressed cycle across wrappers targeting the same root terminates cleanly.
    IOException sharedRoot = new IOException("shared-root");
    FailedTaskException w1 = new FailedTaskException(sharedRoot);
    FailedTaskException w2 = new FailedTaskException(sharedRoot);
    w1.addSuppressed(w2);
    w2.addSuppressed(w1);
    assertThat(Exceptions.unwrap(w1)).isSameInstanceAs(sharedRoot);
    assertThat(sharedRoot.getSuppressed()).isEmpty();

    // Mutual suppressed cycle across wrappers targeting distinct roots preserves rootB on rootA
    // without creating a cycle back onto rootB.
    IOException rootA = new IOException("rootA");
    IOException rootB = new IOException("rootB");
    FailedTaskException wrapA = new FailedTaskException(rootA);
    FailedTaskException wrapB = new FailedTaskException(rootB);
    wrapA.addSuppressed(wrapB);
    wrapB.addSuppressed(wrapA);
    assertThat(Exceptions.unwrap(wrapA)).isSameInstanceAs(rootA);
    assertThat(rootA.getSuppressed()).asList().containsExactly(rootB);
    assertThat(rootB.getSuppressed()).isEmpty();

    // Back-edge suppressed cycle (outer -> inner -> root, inner.addSuppressed(outer)) terminates.
    IOException chainRoot = new IOException("chain-root");
    FailedTaskException innerWrap = new FailedTaskException(chainRoot);
    FailedTaskException outerWrap = new FailedTaskException(innerWrap);
    innerWrap.addSuppressed(outerWrap);
    assertThat(Exceptions.unwrap(outerWrap)).isSameInstanceAs(chainRoot);
    assertThat(chainRoot.getSuppressed()).isEmpty();
  }

  @Test
  public void addSuppressedSafe_nullValidationSelfDedupAndFlatWrapperTransfer() {
    RuntimeException primary = new RuntimeException("primary");
    IOException secondary = new IOException("secondary");
    assertThrows(NullPointerException.class, () -> Exceptions.addSuppressedSafe(null, secondary));
    assertThrows(NullPointerException.class, () -> Exceptions.addSuppressedSafe(primary, null));
    assertThrows(NullPointerException.class, () -> Exceptions.addSuppressedSafe(null, null));

    // Self-suppression (direct or via wrapper) is ignored.
    Exceptions.addSuppressedSafe(primary, primary);
    Exceptions.addSuppressedSafe(primary, new FailedTaskException(primary));
    assertThat(primary.getSuppressed()).isEmpty();

    // Wrapped secondary attaches its unwrapped cause and wrapper-carried suppressed entries flat
    // onto primary without mutating secondary.
    IOException extra1 = new IOException("extra-1");
    FailedTaskException wrappedSecondary = new FailedTaskException(secondary);
    wrappedSecondary.addSuppressed(extra1);
    Exceptions.addSuppressedSafe(primary, wrappedSecondary);
    assertThat(primary.getSuppressed()).asList().containsExactly(secondary, extra1).inOrder();
    assertThat(secondary.getSuppressed()).isEmpty();

    // Re-attaching a wrapper around an already-attached secondary deduplicates existing entries and
    // appends only new wrapper-carried failures flat onto primary.
    IOException extra2 = new IOException("extra-2");
    FailedTaskException wrappedSecondaryAgain = new FailedTaskException(secondary);
    wrappedSecondaryAgain.addSuppressed(extra1);
    wrappedSecondaryAgain.addSuppressed(extra2);
    Exceptions.addSuppressedSafe(primary, wrappedSecondaryAgain);

    // Direct ExecutionException and suppressed ExecutionException are both stripped flat.
    IOException eeRoot = new IOException("ee-root");
    IOException eeExtra = new IOException("ee-extra");
    ExecutionException directEe = new ExecutionException(eeRoot);
    directEe.addSuppressed(eeExtra);
    Exceptions.addSuppressedSafe(primary, directEe);

    IOException nestedEeRoot = new IOException("nested-ee-root");
    IOException nestedEeExtra = new IOException("nested-ee-extra");
    ExecutionException nestedEe = new ExecutionException(nestedEeRoot);
    nestedEe.addSuppressed(nestedEeExtra);
    FailedTaskException fteCarryingEe = new FailedTaskException(secondary);
    fteCarryingEe.addSuppressed(nestedEe);
    Exceptions.addSuppressedSafe(primary, fteCarryingEe);

    assertThat(primary.getSuppressed())
        .asList()
        .containsExactly(secondary, extra1, extra2, eeRoot, eeExtra, nestedEeRoot, nestedEeExtra)
        .inOrder();
    assertThat(secondary.getSuppressed()).isEmpty();
    assertThat(eeRoot.getSuppressed()).isEmpty();
    assertThat(nestedEeRoot.getSuppressed()).isEmpty();
  }

  @Test
  public void addSuppressedSafe_doesNotStripPrimaryOrPrimaryCauseChainWrappers() {
    // Case A: wrapper primary (e.g., FailedTaskException escaping a Scope) with a pre-existing
    // application-attached suppressed wrapper is not stripped when wrapped by secondary.
    IOException root = new IOException("root");
    ExecutionException appSup = new ExecutionException(new IOException("app-root"));
    FailedTaskException wrapperPrimary = new FailedTaskException(root);
    wrapperPrimary.addSuppressed(appSup);
    FailedTaskException wrappingPrimary = new FailedTaskException(wrapperPrimary);
    IOException outerCleanup = new IOException("outer-cleanup");
    wrappingPrimary.addSuppressed(outerCleanup);

    Exceptions.addSuppressedSafe(wrapperPrimary, wrappingPrimary);
    assertThat(wrapperPrimary.getSuppressed())
        .asList()
        .containsExactly(appSup, outerCleanup)
        .inOrder();

    // Case B: primary with an ExecutionException on its cause chain carrying a suppressed entry
    // does not strip that cause wrapper or duplicate its suppressed entry onto primary.
    IOException causeRoot = new IOException("cause-root");
    IOException causeSup = new IOException("cause-sup");
    ExecutionException appEe = new ExecutionException(causeRoot);
    appEe.addSuppressed(causeSup);
    RuntimeException domainPrimary = new RuntimeException("domain", appEe);

    Exceptions.addSuppressedSafe(domainPrimary, appEe);
    assertThat(domainPrimary.getSuppressed()).isEmpty();

    IOException externalCleanup = new IOException("external-cleanup");
    FailedTaskException wrappingCauseEe = new FailedTaskException(appEe);
    wrappingCauseEe.addSuppressed(externalCleanup);
    Exceptions.addSuppressedSafe(domainPrimary, wrappingCauseEe);
    assertThat(domainPrimary.getSuppressed()).asList().containsExactly(externalCleanup);
    assertThat(appEe.getSuppressed()).asList().containsExactly(causeSup);
  }

  @Test
  public void addSuppressedSafe_preventsDirectMultiHopAndCyclicSubgraphCycles() {
    RuntimeException primary = new RuntimeException("primary");

    // 1-hop cause and suppressed cycles are rejected.
    RuntimeException childWithPrimaryCause = new RuntimeException("child", primary);
    Exceptions.addSuppressedSafe(primary, childWithPrimaryCause);
    RuntimeException holder = new RuntimeException("holder");
    holder.addSuppressed(primary);
    Exceptions.addSuppressedSafe(primary, holder);

    // Multi-hop reachability (cause -> suppressed -> primary and suppressed -> cause -> primary).
    RuntimeException midSup = new RuntimeException("mid-sup");
    midSup.addSuppressed(primary);
    RuntimeException multiHopCauseToSup = new RuntimeException("cause-to-sup", midSup);
    Exceptions.addSuppressedSafe(primary, multiHopCauseToSup);

    RuntimeException midCause = new RuntimeException("mid-cause", primary);
    RuntimeException multiHopSupToCause = new RuntimeException("sup-to-cause");
    multiHopSupToCause.addSuppressed(midCause);
    Exceptions.addSuppressedSafe(primary, multiHopSupToCause);

    // 3-hop reachability across both cause and suppressed middle edges.
    RuntimeException hop3CauseB = new RuntimeException("hop3-cause-b", primary);
    RuntimeException hop3CauseA = new RuntimeException("hop3-cause-a", hop3CauseB);
    RuntimeException hop3CauseStart = new RuntimeException("hop3-cause-start", hop3CauseA);
    Exceptions.addSuppressedSafe(primary, hop3CauseStart);

    RuntimeException hop3SupB = new RuntimeException("hop3-sup-b");
    hop3SupB.addSuppressed(primary);
    RuntimeException hop3SupA = new RuntimeException("hop3-sup-a");
    hop3SupA.addSuppressed(hop3SupB);
    RuntimeException hop3SupStart = new RuntimeException("hop3-sup-start");
    hop3SupStart.addSuppressed(hop3SupA);
    Exceptions.addSuppressedSafe(primary, hop3SupStart);
    assertThat(primary.getSuppressed()).isEmpty();

    // Non-reaching cyclic subgraph terminates and still attaches cleanly onto primary.
    IOException cycA = new IOException("cyc-a");
    IOException cycB = new IOException("cyc-b");
    cycA.addSuppressed(cycB);
    cycB.addSuppressed(cycA);
    Exceptions.addSuppressedSafe(primary, cycA);
    assertThat(primary.getSuppressed()).asList().containsExactly(cycA);
  }

  @Test
  public void addSuppressedSafe_preservesWrapperCleanupAcrossCyclesCauseChainsAndDisabledSup() {
    // Secondary wrapper suppressing primary attaches its unwrapped root without mutating root.
    RuntimeException primaryForWrap = new RuntimeException("primary-for-wrap");
    IOException secondaryRoot = new IOException("secondary-root");
    FailedTaskException secondaryWrapSuppressingPrimary = new FailedTaskException(secondaryRoot);
    secondaryWrapSuppressingPrimary.addSuppressed(primaryForWrap);
    Exceptions.addSuppressedSafe(primaryForWrap, secondaryWrapSuppressingPrimary);
    assertThat(primaryForWrap.getSuppressed()).asList().containsExactly(secondaryRoot);
    assertThat(secondaryRoot.getSuppressed()).isEmpty();

    // Nested mutual wrapper cycle (primary <- FTE(rootB) <-> FTE(rootC)) attaches both flat on
    // primary without creating a cycle or mutating rootB/rootC.
    RuntimeException mutualPrimary = new RuntimeException("mutual-primary");
    IOException rootB = new IOException("root-b");
    IOException rootC = new IOException("root-c");
    FailedTaskException wrapB = new FailedTaskException(rootB);
    FailedTaskException wrapC = new FailedTaskException(rootC);
    wrapB.addSuppressed(wrapC);
    wrapC.addSuppressed(wrapB);
    Exceptions.addSuppressedSafe(mutualPrimary, wrapB);
    assertThat(mutualPrimary.getSuppressed()).asList().containsExactly(rootB, rootC).inOrder();
    assertThat(rootB.getSuppressed()).isEmpty();
    assertThat(rootC.getSuppressed()).isEmpty();

    // Inner wrapper suppressing a cause wrapper around secondary attaches both flat onto primary
    // (DAG without cycles or mutating secondary).
    RuntimeException innerWrapPrimary = new RuntimeException("inner-wrap-primary");
    IOException innerSecondary = new IOException("inner-secondary");
    RuntimeException wrapsSecondary = new RuntimeException("wraps-secondary", innerSecondary);
    FailedTaskException wrappedInner = new FailedTaskException(innerSecondary);
    wrappedInner.addSuppressed(wrapsSecondary);
    Exceptions.addSuppressedSafe(innerWrapPrimary, wrappedInner);
    assertThat(innerWrapPrimary.getSuppressed())
        .asList()
        .containsExactly(innerSecondary, wrapsSecondary)
        .inOrder();
    assertThat(innerSecondary.getSuppressed()).isEmpty();

    // Wrapper whose cause reaches primary still attaches its unrelated cleanup onto primary.
    RuntimeException basePrimary = new RuntimeException("base-primary");
    RuntimeException secondaryReachingPrimary =
        new RuntimeException("reaches-primary", basePrimary);
    IOException wrapperCleanup = new IOException("wrapper-cleanup");
    FailedTaskException reachingWrap = new FailedTaskException(secondaryReachingPrimary);
    reachingWrap.addSuppressed(wrapperCleanup);
    Exceptions.addSuppressedSafe(basePrimary, reachingWrap);
    assertThat(basePrimary.getSuppressed()).asList().containsExactly(wrapperCleanup);

    // Cause-chain ancestor dedup (3-hop chains including wrapper causes) skips ancestors of
    // primary while preserving wrapper-carried cleanup.
    IOException sharedRoot = new IOException("shared-root");
    ExecutionException deepCauseEe = new ExecutionException(sharedRoot);
    RuntimeException midDomain = new RuntimeException("mid-domain", deepCauseEe);
    ExecutionException multiHopPrimary = new ExecutionException(midDomain);
    Exceptions.addSuppressedSafe(multiHopPrimary, sharedRoot);
    Exceptions.addSuppressedSafe(multiHopPrimary, deepCauseEe);
    assertThat(multiHopPrimary.getSuppressed()).isEmpty();
    IOException peerCleanup = new IOException("peer-cleanup");
    FailedTaskException peerWrapper = new FailedTaskException(sharedRoot);
    peerWrapper.addSuppressed(peerCleanup);
    Exceptions.addSuppressedSafe(multiHopPrimary, peerWrapper);
    assertThat(multiHopPrimary.getSuppressed()).asList().containsExactly(peerCleanup);

    RuntimeException plainWithCause = new RuntimeException("plain", sharedRoot);
    Exceptions.addSuppressedSafe(plainWithCause, sharedRoot);
    IOException otherFailure = new IOException("other-failure");
    FailedTaskException wrapperCarryingPrimaryCause = new FailedTaskException(otherFailure);
    wrapperCarryingPrimaryCause.addSuppressed(sharedRoot);
    Exceptions.addSuppressedSafe(plainWithCause, wrapperCarryingPrimaryCause);
    assertThat(plainWithCause.getSuppressed()).asList().containsExactly(otherFailure);

    // Cyclic primary wrapper terminates cleanly when attaching an unrelated failure.
    ExecutionException cyclePrimaryA = new ExecutionException("cycle-primary-a") {};
    FailedTaskException cyclePrimaryB = new FailedTaskException(cyclePrimaryA);
    cyclePrimaryA.initCause(cyclePrimaryB);
    IOException unrelated = new IOException("unrelated");
    Exceptions.addSuppressedSafe(cyclePrimaryA, unrelated);
    assertThat(cyclePrimaryA.getSuppressed()).asList().containsExactly(unrelated);

    // 2-level suppression-disabled chain preserves all unwrapped causes and deep cleanup flat on
    // primary without mutating either suppression-disabled exception.
    RuntimeException primaryAcceptsSup = new RuntimeException("accepts-sup");
    RuntimeException midNoSup = suppressionDisabledException("mid-no-sup");
    RuntimeException leafNoSup = suppressionDisabledException("leaf-no-sup");
    IOException deepCleanup = new IOException("deep-cleanup");
    FailedTaskException wrappedLeaf = new FailedTaskException(leafNoSup);
    wrappedLeaf.addSuppressed(deepCleanup);
    FailedTaskException wrappedMid = new FailedTaskException(midNoSup);
    wrappedMid.addSuppressed(wrappedLeaf);
    Exceptions.addSuppressedSafe(primaryAcceptsSup, wrappedMid);
    assertThat(primaryAcceptsSup.getSuppressed())
        .asList()
        .containsExactly(midNoSup, leafNoSup, deepCleanup)
        .inOrder();
    assertThat(midNoSup.getSuppressed()).isEmpty();
    assertThat(leafNoSup.getSuppressed()).isEmpty();
  }

  @Test
  public void addSuppressedSafe_concurrentCallsDeduplicateByIdentity() throws Exception {
    int pairs = 50;
    RuntimeException[] primaries = new RuntimeException[pairs];
    IOException[] secondaries = new IOException[pairs];
    for (int p = 0; p < pairs; p++) {
      primaries[p] = new RuntimeException("shared-primary-" + p);
      secondaries[p] = new IOException("shared-secondary-" + p);
    }
    int workerCount = 4;
    CyclicBarrier barrier = new CyclicBarrier(workerCount);
    AtomicReference<Throwable> workerFailure = new AtomicReference<>();
    Thread[] workers = new Thread[workerCount];
    try {
      for (int i = 0; i < workerCount; i++) {
        workers[i] =
            Thread.ofVirtual()
                .start(() -> {
                  try {
                    for (int p = 0; p < pairs; p++) {
                      barrier.await(5, SECONDS);
                      Exceptions.addSuppressedSafe(primaries[p], secondaries[p]);
                    }
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    workerFailure.compareAndSet(null, e);
                    barrier.reset();
                  } catch (Throwable t) {
                    workerFailure.compareAndSet(null, t);
                    barrier.reset();
                  }
                });
      }
      for (Thread worker : workers) {
        assertThat(worker.join(Duration.ofSeconds(5))).isTrue();
      }
    } finally {
      barrier.reset();
      for (Thread worker : workers) {
        if (worker != null && worker.isAlive()) {
          worker.interrupt();
          var _ = worker.join(Duration.ofSeconds(1));
        }
      }
    }
    if (workerFailure.get() != null) {
      throw new AssertionError("Concurrent addSuppressedSafe worker failed", workerFailure.get());
    }
    for (int p = 0; p < pairs; p++) {
      assertThat(primaries[p].getSuppressed()).asList().containsExactly(secondaries[p]);
    }
  }

  @Test
  public void combineFailures_handlesNullsIdentityWrappedDuplicatesAndCycles() {
    RuntimeException primary = new RuntimeException("primary");
    IOException secondary = new IOException("secondary");
    RuntimeException tertiary = new RuntimeException("tertiary");
    IOException wrapperCleanup = new IOException("wrapper-cleanup");
    FailedTaskException wrappedSecondary = new FailedTaskException(secondary);
    wrappedSecondary.addSuppressed(wrapperCleanup);
    RuntimeException cycleOnPrimary = new RuntimeException("cycle", primary);

    assertThat(Exceptions.combineFailures(null, null)).isNull();
    assertThat(Exceptions.combineFailures(null, wrappedSecondary))
        .isSameInstanceAs(wrappedSecondary);
    assertThat(Exceptions.combineFailures(primary, null)).isSameInstanceAs(primary);
    assertThat(Exceptions.combineFailures(primary, primary)).isSameInstanceAs(primary);
    assertThat(Exceptions.combineFailures(primary, wrappedSecondary)).isSameInstanceAs(primary);
    assertThat(Exceptions.combineFailures(primary, secondary)).isSameInstanceAs(primary);
    assertThat(Exceptions.combineFailures(primary, cycleOnPrimary)).isSameInstanceAs(primary);
    assertThat(Exceptions.combineFailures(primary, tertiary)).isSameInstanceAs(primary);
    assertThat(primary.getSuppressed())
        .asList()
        .containsExactly(secondary, wrapperCleanup, tertiary)
        .inOrder();
  }

  @Test
  public void packagePrivateHelpers_isReachableAddSuppressedIfAbsentAndSneakyThrow() {
    IOException leaf = new IOException("leaf");
    RuntimeException hop2 = new RuntimeException("hop2", leaf);
    RuntimeException hop1 = new RuntimeException("hop1", hop2);
    RuntimeException top = new RuntimeException("top");
    top.addSuppressed(hop1);
    RuntimeException supHop2 = new RuntimeException("sup-hop2");
    supHop2.addSuppressed(leaf);
    RuntimeException supHop1 = new RuntimeException("sup-hop1");
    supHop1.addSuppressed(supHop2);
    RuntimeException supTop = new RuntimeException("sup-top");
    supTop.addSuppressed(supHop1);
    IOException unrelated = new IOException("unrelated");

    assertThrows(NullPointerException.class, () -> Exceptions.isReachable(null, leaf));
    assertThrows(NullPointerException.class, () -> Exceptions.isReachable(leaf, null));
    assertThat(Exceptions.isReachable(leaf, leaf)).isTrue();
    assertThat(Exceptions.isReachable(leaf, unrelated)).isFalse();
    assertThat(Exceptions.isReachable(hop2, leaf)).isTrue();
    assertThat(Exceptions.isReachable(top, hop1)).isTrue();
    assertThat(Exceptions.isReachable(top, leaf)).isTrue();
    assertThat(Exceptions.isReachable(supTop, leaf)).isTrue();
    assertThat(Exceptions.isReachable(top, unrelated)).isFalse();

    // Non-reaching suppressed and cause cycles both terminate cleanly.
    IOException cyc1 = new IOException("cyc1");
    IOException cyc2 = new IOException("cyc2");
    cyc1.addSuppressed(cyc2);
    cyc2.addSuppressed(cyc1);
    assertThat(Exceptions.isReachable(cyc1, unrelated)).isFalse();
    assertThat(Exceptions.isReachable(cyc1, cyc2)).isTrue();

    ExecutionException causeCyc1 = new ExecutionException("cause-cyc-1") {};
    ExecutionException causeCyc2 = new ExecutionException("cause-cyc-2", causeCyc1);
    causeCyc1.initCause(causeCyc2);
    assertThat(Exceptions.isReachable(causeCyc1, unrelated)).isFalse();
    assertThat(Exceptions.isReachable(causeCyc1, causeCyc2)).isTrue();

    RuntimeException target = new RuntimeException("target");
    IOException candidate1 = new IOException("candidate-1");
    IOException candidate2 = new IOException("candidate-2");
    assertThrows(NullPointerException.class, () -> Exceptions.addSuppressedIfAbsent(null, leaf));
    assertThrows(NullPointerException.class, () -> Exceptions.addSuppressedIfAbsent(target, null));
    Exceptions.addSuppressedIfAbsent(target, candidate1);
    // Duplicate is a no-op.
    Exceptions.addSuppressedIfAbsent(target, candidate1);
    Exceptions.addSuppressedIfAbsent(target, candidate2);
    assertThat(target.getSuppressed()).asList().containsExactly(candidate1, candidate2).inOrder();
    RuntimeException noSup = suppressionDisabledException("no-sup");
    Exceptions.addSuppressedIfAbsent(noSup, candidate1);
    assertThat(noSup.getSuppressed()).isEmpty();

    assertThrows(NullPointerException.class, () -> Exceptions.sneakyThrow(null));
    IOException checked = new IOException("checked");
    IOException thrown = assertThrows(IOException.class, () -> Exceptions.sneakyThrow(checked));
    assertThat(thrown).isSameInstanceAs(checked);
  }

  private static Throwable[] randomGraph(Random random, int trial) {
    int nodeCount = 4 + random.nextInt(7);
    Throwable[] nodes = new Throwable[nodeCount];
    for (int i = 0; i < nodeCount; i++) {
      Throwable cause = (i > 0 && random.nextInt(3) == 0) ? nodes[random.nextInt(i)] : null;
      int kind = random.nextInt(5);
      if (kind == 0 && cause != null) {
        nodes[i] = new FailedTaskException(cause);
      } else if (kind == 1) {
        nodes[i] =
            cause == null && random.nextInt(2) == 0
                ? new ExecutionException("ee-cyc-" + trial + "-" + i) {}
                : new ExecutionException("ee-" + trial + "-" + i, cause);
      } else if (kind == 2) {
        nodes[i] = new InterruptedException("ie-" + trial + "-" + i);
      } else if (kind == 3) {
        nodes[i] = suppressionDisabledException("nosup-" + trial + "-" + i);
      } else {
        nodes[i] = new RuntimeException("re-" + trial + "-" + i, cause);
      }
    }
    for (int i = 0; i < nodeCount; i++) {
      if (nodes[i] instanceof ExecutionException ee
          && ee.getCause() == null
          && random.nextInt(2) == 0) {
        int target = random.nextInt(nodeCount);
        if (target != i) {
          try {
            ee.initCause(nodes[target]);
          } catch (IllegalStateException ignored) {
            // Expected if cause was already initialized via 2-arg constructor.
          }
        }
      }
    }
    int extraEdges = random.nextInt(nodeCount * 2);
    for (int e = 0; e < extraEdges; e++) {
      int from = random.nextInt(nodeCount);
      int to = random.nextInt(nodeCount);
      if (from != to) {
        nodes[from].addSuppressed(nodes[to]);
      }
    }
    return nodes;
  }

  private static Map<Throwable, Integer> identityCounts(Throwable[] items) {
    Map<Throwable, Integer> counts = new IdentityHashMap<>();
    for (Throwable item : items) {
      counts.merge(item, 1, Integer::sum);
    }
    return counts;
  }

  @SuppressWarnings("ReferenceEquality")
  private static boolean oracleReachable(Throwable start, Throwable target) {
    Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    ArrayDeque<Throwable> queue = new ArrayDeque<>();
    visited.add(start);
    queue.add(start);
    while (!queue.isEmpty()) {
      Throwable node = queue.remove();
      if (node == target) {
        return true;
      }
      Throwable cause = node.getCause();
      if (cause != null && visited.add(cause)) {
        queue.add(cause);
      }
      for (Throwable sup : node.getSuppressed()) {
        if (visited.add(sup)) {
          queue.add(sup);
        }
      }
    }
    return false;
  }

  @SuppressWarnings("ReferenceEquality")
  private static boolean oracleOnCauseChain(Throwable start, Throwable candidate) {
    Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable cur = start; cur != null && visited.add(cur); cur = cur.getCause()) {
      if (cur == candidate) {
        return true;
      }
    }
    return false;
  }

  @Test
  @SuppressWarnings("ReferenceEquality")
  public void randomizedGraphProperty_unwrapIdempotenceAndSuppressionAcyclicity() {
    Random random = new Random(0x57A1D5L);
    for (int trial = 0; trial < 200; trial++) {
      // Property 1: unwrap and unwrapFailedTaskException are idempotent and leave non-root nodes
      // unmutated.
      Throwable[] unwrapNodes = randomGraph(random, trial);
      Throwable[][] unwrapPreSup = new Throwable[unwrapNodes.length][];
      for (int i = 0; i < unwrapNodes.length; i++) {
        unwrapPreSup[i] = unwrapNodes[i].getSuppressed();
      }
      Throwable unwrapRoot = unwrapNodes[unwrapNodes.length - 1];
      Throwable first =
          (trial % 2 == 0)
              ? Exceptions.unwrap(unwrapRoot)
              : Exceptions.unwrapFailedTaskException(unwrapRoot);
      Throwable[] supAfterFirst = first.getSuppressed();
      Throwable second =
          (trial % 2 == 0) ? Exceptions.unwrap(first) : Exceptions.unwrapFailedTaskException(first);
      Throwable repeatRoot =
          (trial % 2 == 0)
              ? Exceptions.unwrap(unwrapRoot)
              : Exceptions.unwrapFailedTaskException(unwrapRoot);
      assertThat(second).isSameInstanceAs(first);
      assertThat(repeatRoot).isSameInstanceAs(first);
      assertThat(second.getSuppressed())
          .asList()
          .containsExactlyElementsIn(Arrays.asList(supAfterFirst))
          .inOrder();
      for (int i = 0; i < unwrapNodes.length; i++) {
        if (unwrapNodes[i] != first) {
          assertThat(unwrapNodes[i].getSuppressed())
              .asList()
              .containsExactlyElementsIn(Arrays.asList(unwrapPreSup[i]))
              .inOrder();
        }
      }

      // Property 2: addSuppressedSafe targeting an existing graph node never creates a cycle,
      // never attaches a cause-chain ancestor, never duplicates any identity (including
      // pre-existing entries), and never mutates other nodes in the graph.
      Throwable[] supNodes = randomGraph(random, trial + 1000);
      Throwable targetPrimary = supNodes[0];
      Map<Throwable, Integer> preCounts = identityCounts(targetPrimary.getSuppressed());
      Throwable[][] otherPreSup = new Throwable[supNodes.length][];
      for (int i = 1; i < supNodes.length; i++) {
        otherPreSup[i] = supNodes[i].getSuppressed();
      }
      for (int k = 0; k < 3; k++) {
        Exceptions.addSuppressedSafe(targetPrimary, supNodes[random.nextInt(supNodes.length)]);
      }
      Throwable[] attached = targetPrimary.getSuppressed();
      Map<Throwable, Integer> postCounts = identityCounts(attached);
      for (Map.Entry<Throwable, Integer> entry : postCounts.entrySet()) {
        Throwable sup = entry.getKey();
        int before = preCounts.getOrDefault(sup, 0);
        if (before > 0) {
          assertThat(entry.getValue()).isEqualTo(before);
        } else {
          assertThat(entry.getValue()).isEqualTo(1);
          assertThat(oracleReachable(sup, targetPrimary)).isFalse();
          assertThat(oracleOnCauseChain(targetPrimary, sup)).isFalse();
        }
      }
      for (int i = 1; i < supNodes.length; i++) {
        assertThat(supNodes[i].getSuppressed())
            .asList()
            .containsExactlyElementsIn(Arrays.asList(otherPreSup[i]))
            .inOrder();
      }
    }
  }
}
