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

import com.google.common.collect.Sets;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Phaser;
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
    // A suppressed-free wrapper whose cause is itself an ExecutionException must not take the
    // single-wrapper fast path under unwrap.
    assertThat(Exceptions.unwrap(new FailedTaskException(ee))).isSameInstanceAs(root);
    assertThat(Exceptions.unwrap(new ExecutionException(ee))).isSameInstanceAs(root);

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

    // Mixed wrapper + non-wrapper cycle: wrapper -> root -> wrapper retains wrapper on root's
    // cause chain and must NOT drain wrapper's suppressed entries onto root.
    RuntimeException mixedRoot = new RuntimeException("mixed-root");
    FailedTaskException mixedWrapper = new FailedTaskException(mixedRoot);
    FailedTaskException mixedWrapperSup =
        new FailedTaskException(new IOException("retained-mixed-sup"));
    mixedWrapper.addSuppressed(mixedWrapperSup);
    mixedRoot.initCause(mixedWrapper);
    assertThat(Exceptions.unwrap(mixedWrapper)).isSameInstanceAs(mixedRoot);
    assertThat(Exceptions.unwrap(Exceptions.unwrap(mixedWrapper))).isSameInstanceAs(mixedRoot);
    assertThat(mixedRoot.getSuppressed()).isEmpty();
    assertThat(mixedWrapper.getSuppressed()).asList().containsExactly(mixedWrapperSup);

    // Mixed lollipop cycle: outer -> inner -> root -> inner drains only outer's suppressed while
    // keeping inner (retained on root's cause chain) untouched.
    RuntimeException mixedLollipopRoot = new RuntimeException("mixed-lollipop-root");
    FailedTaskException mixedLollipopInner = new FailedTaskException(mixedLollipopRoot);
    IOException mixedInnerSup = new IOException("mixed-inner-sup");
    mixedLollipopInner.addSuppressed(mixedInnerSup);
    mixedLollipopRoot.initCause(mixedLollipopInner);
    FailedTaskException mixedLollipopOuter = new FailedTaskException(mixedLollipopInner);
    IOException mixedOuterSup = new IOException("mixed-outer-sup");
    mixedLollipopOuter.addSuppressed(mixedOuterSup);
    assertThat(Exceptions.unwrap(mixedLollipopOuter)).isSameInstanceAs(mixedLollipopRoot);
    assertThat(mixedLollipopRoot.getSuppressed()).asList().containsExactly(mixedOuterSup);
    assertThat(mixedLollipopInner.getSuppressed()).asList().containsExactly(mixedInnerSup);

    // Mixed FTE + EE cycle under unwrapFailedTaskException (where EE acts as a non-wrapper):
    // fte -> ee -> fte retains fte on ee's cause chain and does not drain fte's suppressed.
    ExecutionException mixedEe = new ExecutionException("mixed-ee") {};
    FailedTaskException mixedFte = new FailedTaskException(mixedEe);
    IOException mixedFteSup = new IOException("mixed-fte-sup");
    mixedFte.addSuppressed(mixedFteSup);
    mixedEe.initCause(mixedFte);
    assertThat(Exceptions.unwrapFailedTaskException(mixedFte)).isSameInstanceAs(mixedEe);
    assertThat(mixedEe.getSuppressed()).isEmpty();
    assertThat(mixedFte.getSuppressed()).asList().containsExactly(mixedFteSup);

    // 2-hop mixed cycle (w -> r1 -> r2 -> w) exercises multi-hop mixed-cycle loop traversal.
    RuntimeException mixedHop2B = new RuntimeException("mixed-hop2-b");
    RuntimeException mixedHop2A = new RuntimeException("mixed-hop2-a", mixedHop2B);
    FailedTaskException mixedHop2Wrap = new FailedTaskException(mixedHop2A);
    IOException mixedHop2Sup = new IOException("mixed-hop2-sup");
    mixedHop2Wrap.addSuppressed(mixedHop2Sup);
    mixedHop2B.initCause(mixedHop2Wrap);
    assertThat(Exceptions.unwrap(mixedHop2Wrap)).isSameInstanceAs(mixedHop2A);
    assertThat(mixedHop2A.getSuppressed()).isEmpty();
    assertThat(mixedHop2Wrap.getSuppressed()).asList().containsExactly(mixedHop2Sup);

    // Stripped wrapper over a non-wrapper cause cycle (w -> r1 -> r2 -> r1) terminates and still
    // transfers w's suppressed entry onto r1.
    RuntimeException nonWrapCycB = new RuntimeException("non-wrap-cyc-b");
    RuntimeException nonWrapCycA = new RuntimeException("non-wrap-cyc-a", nonWrapCycB);
    nonWrapCycB.initCause(nonWrapCycA);
    FailedTaskException wrapOverNonWrapCyc = new FailedTaskException(nonWrapCycA);
    IOException wrapOverNonWrapSup = new IOException("wrap-over-non-wrap-sup");
    wrapOverNonWrapCyc.addSuppressed(wrapOverNonWrapSup);
    assertThat(Exceptions.unwrap(wrapOverNonWrapCyc)).isSameInstanceAs(nonWrapCycA);
    assertThat(nonWrapCycA.getSuppressed()).asList().containsExactly(wrapOverNonWrapSup);
  }

  @Test
  public void addSuppressedSafe_nullValidationSelfDedupAndFlatWrapperTransfer() {
    RuntimeException primary = new RuntimeException("primary");
    IOException secondary = new IOException("secondary");
    var nullPrimary =
        assertThrows(
            NullPointerException.class, () -> Exceptions.addSuppressedSafe(null, secondary));
    assertThat(nullPrimary).hasMessageThat().isEqualTo("primary");
    var nullSecondary =
        assertThrows(NullPointerException.class, () -> Exceptions.addSuppressedSafe(primary, null));
    assertThat(nullSecondary).hasMessageThat().isEqualTo("secondary");
    var nullBoth =
        assertThrows(NullPointerException.class, () -> Exceptions.addSuppressedSafe(null, null));
    assertThat(nullBoth).hasMessageThat().isEqualTo("primary");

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

    // Batch dedup against a primary that already carries suppressed entries appends only the new
    // wrapper-carried failure.
    IOException batchNew = new IOException("batch-new");
    FailedTaskException batchWrapper = new FailedTaskException(secondary);
    batchWrapper.addSuppressed(extra1);
    batchWrapper.addSuppressed(batchNew);
    Exceptions.addSuppressedSafe(primary, batchWrapper);
    assertThat(primary.getSuppressed())
        .asList()
        .containsExactly(
            secondary, extra1, extra2, eeRoot, eeExtra, nestedEeRoot, nestedEeExtra, batchNew)
        .inOrder();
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

    // Cause-chain ancestor dedup (3-hop chains including wrapper causes) skips primary (hop 0),
    // midDomain (hop 1), deepCauseEe (hop 2), and sharedRoot (hop 3) without stripping primary or
    // its cause-chain wrappers, while preserving external wrapper-carried cleanup.
    IOException sharedRoot = new IOException("shared-root");
    ExecutionException deepCauseEe = new ExecutionException(sharedRoot);
    IOException deepCauseSup = new IOException("deep-cause-sup");
    deepCauseEe.addSuppressed(deepCauseSup);
    RuntimeException midDomain = new RuntimeException("mid-domain", deepCauseEe);
    ExecutionException multiHopPrimary = new ExecutionException(midDomain);
    ExecutionException primaryAppSup = new ExecutionException(new IOException("primary-app-root"));
    multiHopPrimary.addSuppressed(primaryAppSup);
    Exceptions.addSuppressedSafe(multiHopPrimary, new FailedTaskException(multiHopPrimary));
    Exceptions.addSuppressedSafe(multiHopPrimary, new FailedTaskException(midDomain));
    Exceptions.addSuppressedSafe(multiHopPrimary, sharedRoot);
    Exceptions.addSuppressedSafe(multiHopPrimary, deepCauseEe);
    assertThat(multiHopPrimary.getSuppressed()).asList().containsExactly(primaryAppSup);
    assertThat(deepCauseEe.getSuppressed()).asList().containsExactly(deepCauseSup);
    IOException peerCleanup = new IOException("peer-cleanup");
    FailedTaskException peerWrapper = new FailedTaskException(sharedRoot);
    peerWrapper.addSuppressed(peerCleanup);
    Exceptions.addSuppressedSafe(multiHopPrimary, peerWrapper);
    assertThat(multiHopPrimary.getSuppressed())
        .asList()
        .containsExactly(primaryAppSup, peerCleanup)
        .inOrder();

    // Shared knownUnreachable cache hit: parentWithChild is checked first (caching child as
    // unreachable from primary), then child itself is popped and must still attach onto primary.
    RuntimeException memoPrimary = new RuntimeException("memo-primary");
    IOException memoChild = new IOException("memo-child");
    RuntimeException memoParent = new RuntimeException("memo-parent", memoChild);
    FailedTaskException memoWrap = new FailedTaskException(memoParent);
    memoWrap.addSuppressed(memoChild);
    Exceptions.addSuppressedSafe(memoPrimary, memoWrap);
    assertThat(memoPrimary.getSuppressed())
        .asList()
        .containsExactly(memoParent, memoChild)
        .inOrder();

    // Wrapped 3-hop reachability inside drainToPrimary skips the reaching candidate while keeping
    // unrelated wrapper cleanup.
    RuntimeException wrapHop3B = new RuntimeException("wrap-hop3-b", memoPrimary);
    RuntimeException wrapHop3A = new RuntimeException("wrap-hop3-a", wrapHop3B);
    RuntimeException wrapHop3Start = new RuntimeException("wrap-hop3-start", wrapHop3A);
    IOException wrapHop3Cleanup = new IOException("wrap-hop3-cleanup");
    FailedTaskException wrapHop3 = new FailedTaskException(wrapHop3Start);
    wrapHop3.addSuppressed(wrapHop3Cleanup);
    Exceptions.addSuppressedSafe(memoPrimary, wrapHop3);
    assertThat(memoPrimary.getSuppressed())
        .asList()
        .containsExactly(memoParent, memoChild, wrapHop3Cleanup)
        .inOrder();

    // Same through 3 hops of suppressed edges.
    RuntimeException wrapSupHop3B = new RuntimeException("wrap-sup-hop3-b");
    wrapSupHop3B.addSuppressed(memoPrimary);
    RuntimeException wrapSupHop3A = new RuntimeException("wrap-sup-hop3-a");
    wrapSupHop3A.addSuppressed(wrapSupHop3B);
    RuntimeException wrapSupHop3Start = new RuntimeException("wrap-sup-hop3-start");
    wrapSupHop3Start.addSuppressed(wrapSupHop3A);
    IOException wrapSupHop3Cleanup = new IOException("wrap-sup-hop3-cleanup");
    FailedTaskException wrapSupHop3 = new FailedTaskException(wrapSupHop3Start);
    wrapSupHop3.addSuppressed(wrapSupHop3Cleanup);
    Exceptions.addSuppressedSafe(memoPrimary, wrapSupHop3);
    assertThat(memoPrimary.getSuppressed())
        .asList()
        .containsExactly(memoParent, memoChild, wrapHop3Cleanup, wrapSupHop3Cleanup)
        .inOrder();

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
    int pairs = 60;
    RuntimeException[] primaries = new RuntimeException[pairs];
    IOException[] secondaries = new IOException[pairs];
    // Built before the barrier so workers contend on attachment rather than on stack capture.
    // Sharing one wrapper per pair is safe because addSuppressedSafe never mutates secondary.
    Throwable[] attempts = new Throwable[pairs];
    IOException[] preSeeded = new IOException[5];
    Arrays.setAll(preSeeded, i -> new IOException("pre-seeded-" + i));
    for (int p = 0; p < pairs; p++) {
      primaries[p] = new RuntimeException("shared-primary-" + p);
      secondaries[p] = new IOException("shared-secondary-" + p);
      attempts[p] = (p % 3 == 0) ? secondaries[p] : new FailedTaskException(secondaries[p]);
      if (p % 3 == 2) {
        for (IOException seed : preSeeded) {
          primaries[p].addSuppressed(seed);
        }
      }
    }
    int workerCount = 4;
    Phaser phaser = new Phaser(workerCount);
    AtomicReference<Throwable> workerFailure = new AtomicReference<>();
    Thread[] workers = new Thread[workerCount];
    boolean allJoined = true;
    try {
      for (int i = 0; i < workerCount; i++) {
        workers[i] =
            Thread.ofVirtual()
                .start(() -> {
                  try {
                    for (int p = 0; p < pairs; p++) {
                      int phase = phaser.arrive();
                      if (phase < 0) {
                        return;
                      }
                      if (phaser.awaitAdvanceInterruptibly(phase, 5, SECONDS) < 0) {
                        return;
                      }
                      // Race both unwrapped (addSuppressedIfAbsent) and wrapped
                      // (addAllSuppressedIfAbsent) paths across empty and pre-seeded primaries.
                      Exceptions.addSuppressedSafe(primaries[p], attempts[p]);
                    }
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    workerFailure.compareAndSet(null, e);
                    phaser.forceTermination();
                  } catch (Throwable t) {
                    workerFailure.compareAndSet(null, t);
                    phaser.forceTermination();
                  }
                });
      }
      for (Thread worker : workers) {
        if (!worker.join(Duration.ofSeconds(15))) {
          allJoined = false;
          break;
        }
      }
    } finally {
      phaser.forceTermination();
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
    assertThat(allJoined).isTrue();
    for (int p = 0; p < pairs; p++) {
      if (p % 3 == 2) {
        assertThat(primaries[p].getSuppressed())
            .asList()
            .containsExactly(
                preSeeded[0],
                preSeeded[1],
                preSeeded[2],
                preSeeded[3],
                preSeeded[4],
                secondaries[p])
            .inOrder();
      } else {
        assertThat(primaries[p].getSuppressed()).asList().containsExactly(secondaries[p]);
      }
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

    NullPointerException nullStart =
        assertThrows(NullPointerException.class, () -> Exceptions.isReachable(null, leaf));
    assertThat(nullStart).hasMessageThat().isEqualTo("start");
    NullPointerException nullTarget =
        assertThrows(NullPointerException.class, () -> Exceptions.isReachable(leaf, null));
    assertThat(nullTarget).hasMessageThat().isEqualTo("target");
    NullPointerException nullBothReachable =
        assertThrows(NullPointerException.class, () -> Exceptions.isReachable(null, null));
    assertThat(nullBothReachable).hasMessageThat().isEqualTo("start");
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
    NullPointerException nullAddTarget =
        assertThrows(
            NullPointerException.class, () -> Exceptions.addSuppressedIfAbsent(null, leaf));
    assertThat(nullAddTarget).hasMessageThat().isEqualTo("target");
    NullPointerException nullAddCandidate =
        assertThrows(
            NullPointerException.class, () -> Exceptions.addSuppressedIfAbsent(target, null));
    assertThat(nullAddCandidate).hasMessageThat().isEqualTo("candidate");
    Exceptions.addSuppressedIfAbsent(target, candidate1);
    // Duplicate is a no-op.
    Exceptions.addSuppressedIfAbsent(target, candidate1);
    Exceptions.addSuppressedIfAbsent(target, candidate2);
    assertThat(target.getSuppressed()).asList().containsExactly(candidate1, candidate2).inOrder();
    RuntimeException noSup = suppressionDisabledException("no-sup");
    Exceptions.addSuppressedIfAbsent(noSup, candidate1);
    assertThat(noSup.getSuppressed()).isEmpty();

    NullPointerException nullSneaky =
        assertThrows(NullPointerException.class, () -> Exceptions.sneakyThrow(null));
    assertThat(nullSneaky).hasMessageThat().isEqualTo("throwable");
    IOException checked = new IOException("checked");
    IOException thrown = assertThrows(IOException.class, () -> Exceptions.sneakyThrow(checked));
    assertThat(thrown).isSameInstanceAs(checked);
  }

  private static Throwable[] randomGraph(Random random, int trial) {
    int nodeCount = 4 + random.nextInt(7);
    Throwable[] nodes = new Throwable[nodeCount];
    for (int i = 0; i < nodeCount; i++) {
      Throwable cause = (i > 0 && random.nextInt(4) != 0) ? nodes[random.nextInt(i)] : null;
      int kind = random.nextInt(6);
      if (kind <= 1 && cause != null) {
        nodes[i] = new FailedTaskException(cause);
      } else if (kind == 2) {
        nodes[i] =
            cause == null && random.nextInt(2) == 0
                ? new ExecutionException("ee-cyc-" + trial + "-" + i) {}
                : new ExecutionException("ee-" + trial + "-" + i, cause);
      } else if (kind == 3) {
        nodes[i] = new InterruptedException("ie-" + trial + "-" + i);
      } else if (kind == 4) {
        nodes[i] = suppressionDisabledException("nosup-" + trial + "-" + i);
      } else if (cause == null) {
        // Use 1-arg constructor so initCause can form mixed wrapper/non-wrapper cycles below.
        nodes[i] = new RuntimeException("re-cyc-" + trial + "-" + i);
      } else {
        nodes[i] = new RuntimeException("re-" + trial + "-" + i, cause);
      }
    }
    for (int i = 0; i < nodeCount; i++) {
      if ((nodes[i] instanceof ExecutionException || nodes[i] instanceof RuntimeException)
          && nodes[i].getCause() == null
          && random.nextInt(2) == 0) {
        int target = random.nextInt(nodeCount);
        if (target != i) {
          try {
            nodes[i].initCause(nodes[target]);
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

  private static void assertTargetSuppressedInvariants(
      Throwable target, IdentityHashMap<Throwable, Integer> preCounts, boolean includeEe) {
    IdentityHashMap<Throwable, Integer> postCounts = identityCounts(target.getSuppressed());
    for (Map.Entry<Throwable, Integer> entry : postCounts.entrySet()) {
      Throwable sup = entry.getKey();
      int before = preCounts.getOrDefault(sup, 0);
      if (before > 0) {
        assertThat(entry.getValue()).isEqualTo(before);
      } else {
        assertThat(entry.getValue()).isEqualTo(1);
        assertThat(oracleReachable(sup, target)).isFalse();
        assertThat(oracleOnCauseChain(target, sup)).isFalse();
        assertNormalized(sup, includeEe);
      }
    }
  }

  // Reference identity is intentional: Throwable cycles are checked by object identity.
  @SuppressWarnings("ReferenceEquality")
  private static void assertNormalized(Throwable node, boolean includeEe) {
    if (!(node instanceof FailedTaskException
        || (includeEe && node instanceof ExecutionException))) {
      return;
    }
    // A wrapper that remains unstripped must either have a null/self cause or sit on a pure
    // wrapper cycle (otherwise stripping should have advanced past it).
    Throwable cur = node.getCause();
    if (cur == null || cur == node) {
      return;
    }
    Set<Throwable> seen = Sets.newIdentityHashSet();
    seen.add(node);
    while (cur != null
        && (cur instanceof FailedTaskException
            || (includeEe && cur instanceof ExecutionException))) {
      if (cur == node) {
        return;
      }
      if (!seen.add(cur)) {
        break;
      }
      cur = cur.getCause();
    }
    throw new AssertionError("Expected normalized Throwable, but got strippable wrapper: " + node);
  }

  private static IdentityHashMap<Throwable, Integer> identityCounts(Throwable[] items) {
    IdentityHashMap<Throwable, Integer> counts = new IdentityHashMap<>();
    for (Throwable item : items) {
      counts.merge(item, 1, Integer::sum);
    }
    return counts;
  }

  // Reference identity is intentional: Throwable reachability graphs are keyed by object identity.
  @SuppressWarnings("ReferenceEquality")
  private static boolean oracleReachable(Throwable start, Throwable target) {
    Set<Throwable> visited = Sets.newIdentityHashSet();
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

  // Reference identity is intentional: compare cause chain nodes by object identity.
  @SuppressWarnings("ReferenceEquality")
  private static boolean oracleOnCauseChain(Throwable start, Throwable candidate) {
    Set<Throwable> visited = Sets.newIdentityHashSet();
    for (Throwable cur = start; cur != null && visited.add(cur); cur = cur.getCause()) {
      if (cur == candidate) {
        return true;
      }
    }
    return false;
  }

  @Test
  // Reference identity is intentional: compare Throwable graph nodes by object identity.
  @SuppressWarnings("ReferenceEquality")
  public void randomizedGraphProperty_unwrapIdempotenceAndSuppressionAcyclicity() {
    Random random = new Random(0x57A1D5L);
    for (int trial = 0; trial < 200; trial++) {
      // Property 1: unwrap and unwrapFailedTaskException are idempotent, preserve acyclicity /
      // dedup / cause-chain / normalization invariants on the returned root, and leave non-root
      // nodes unmutated.
      Throwable[] unwrapNodes = randomGraph(random, trial);
      boolean includeEe = (trial % 2 == 0);
      Throwable unwrapRoot = unwrapNodes[unwrapNodes.length - 1];
      for (int i = unwrapNodes.length - 1; i >= 0; i--) {
        Throwable candidate = unwrapNodes[i];
        if (candidate instanceof FailedTaskException
            || (includeEe && candidate instanceof ExecutionException)) {
          unwrapRoot = candidate;
          break;
        }
      }
      Throwable[][] unwrapPreSup = new Throwable[unwrapNodes.length][];
      IdentityHashMap<Throwable, IdentityHashMap<Throwable, Integer>> preCountsByNode =
          new IdentityHashMap<>();
      for (int i = 0; i < unwrapNodes.length; i++) {
        unwrapPreSup[i] = unwrapNodes[i].getSuppressed();
        preCountsByNode.put(unwrapNodes[i], identityCounts(unwrapPreSup[i]));
      }
      Throwable first =
          includeEe
              ? Exceptions.unwrap(unwrapRoot)
              : Exceptions.unwrapFailedTaskException(unwrapRoot);
      assertNormalized(first, includeEe);
      assertTargetSuppressedInvariants(
          first, preCountsByNode.getOrDefault(first, new IdentityHashMap<>()), includeEe);
      Throwable[] supAfterFirst = first.getSuppressed();
      Throwable second =
          includeEe ? Exceptions.unwrap(first) : Exceptions.unwrapFailedTaskException(first);
      Throwable repeatRoot =
          includeEe
              ? Exceptions.unwrap(unwrapRoot)
              : Exceptions.unwrapFailedTaskException(unwrapRoot);
      assertThat(second).isSameInstanceAs(first);
      assertThat(repeatRoot).isSameInstanceAs(first);
      assertThat(second.getSuppressed())
          .asList()
          .containsExactlyElementsIn(supAfterFirst)
          .inOrder();
      for (int i = 0; i < unwrapNodes.length; i++) {
        if (unwrapNodes[i] != first) {
          assertThat(unwrapNodes[i].getSuppressed())
              .asList()
              .containsExactlyElementsIn(unwrapPreSup[i])
              .inOrder();
        }
      }

      // Property 2: addSuppressedSafe targeting a random graph node never creates a cycle, never
      // attaches a cause-chain ancestor, never duplicates any identity (including pre-existing
      // entries), and never mutates other nodes in the graph.
      Throwable[] supNodes = randomGraph(random, trial + 1000);
      int targetIdx = random.nextInt(supNodes.length);
      Throwable targetPrimary = supNodes[targetIdx];
      IdentityHashMap<Throwable, Integer> preCounts = identityCounts(targetPrimary.getSuppressed());
      Throwable[][] otherPreSup = new Throwable[supNodes.length][];
      for (int i = 0; i < supNodes.length; i++) {
        if (i != targetIdx) {
          otherPreSup[i] = supNodes[i].getSuppressed();
        }
      }
      for (int k = 0; k < 3; k++) {
        Exceptions.addSuppressedSafe(targetPrimary, supNodes[random.nextInt(supNodes.length)]);
      }
      assertTargetSuppressedInvariants(targetPrimary, preCounts, /* includeEe= */ true);
      for (int i = 0; i < supNodes.length; i++) {
        if (i != targetIdx) {
          assertThat(supNodes[i].getSuppressed())
              .asList()
              .containsExactlyElementsIn(otherPreSup[i])
              .inOrder();
        }
      }
    }
  }
}
