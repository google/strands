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
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Sets;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Phaser;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class ExceptionsTest {

  @After
  public void assertNoLeakedInterrupt() {
    boolean leaked = Thread.interrupted();
    assertThat(leaked).isFalse();
  }

  private static void attachAndAssertInterrupted(Throwable stopCause, Throwable unwinding) {
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
    try {
      Exceptions.attachUnwindingFailure(stopCause, unwinding);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  private static List<Throwable> escalate(UnhandledSource expectedSource, Throwable unwinding) {
    return escalate(expectedSource, unwinding, /* interruptStateDuringHandler= */ null);
  }

  private static List<Throwable> escalate(
      UnhandledSource expectedSource,
      Throwable unwinding,
      @Nullable List<Boolean> interruptStateDuringHandler) {
    List<UnhandledSource> sources = new ArrayList<>();
    List<Throwable> escalated = new ArrayList<>();
    Exceptions.escalateUnwindingFailure(
        (source, cause) -> {
          sources.add(source);
          escalated.add(cause);
          if (interruptStateDuringHandler != null) {
            interruptStateDuringHandler.add(Thread.currentThread().isInterrupted());
          }
        },
        expectedSource,
        unwinding);
    for (UnhandledSource recorded : sources) {
      assertThat(recorded).isEqualTo(expectedSource);
    }
    return escalated;
  }

  private static List<Throwable> escalateAndAssertInterrupted(
      UnhandledSource expectedSource, Throwable unwinding) {
    return escalateAndAssertInterrupted(
        expectedSource, unwinding, /* interruptStateDuringHandler= */ null);
  }

  private static List<Throwable> escalateAndAssertInterrupted(
      UnhandledSource expectedSource,
      Throwable unwinding,
      @Nullable List<Boolean> interruptStateDuringHandler) {
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
    try {
      List<Throwable> escalated = escalate(expectedSource, unwinding, interruptStateDuringHandler);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
      return escalated;
    } finally {
      var _ = Thread.interrupted();
    }
  }

  private static List<Throwable> escalatePair(
      UnhandledSource expectedSource,
      @Nullable Throwable primary,
      @Nullable Throwable secondary,
      @Nullable List<Boolean> interruptStateDuringHandler) {
    List<UnhandledSource> sources = new ArrayList<>();
    List<Throwable> escalated = new ArrayList<>();
    Exceptions.escalateUnwindingFailures(
        (source, cause) -> {
          sources.add(source);
          escalated.add(cause);
          if (interruptStateDuringHandler != null) {
            interruptStateDuringHandler.add(Thread.currentThread().isInterrupted());
          }
        },
        expectedSource,
        primary,
        secondary);
    for (UnhandledSource recorded : sources) {
      assertThat(recorded).isEqualTo(expectedSource);
    }
    return escalated;
  }

  private static List<Throwable> escalatePairAndAssertInterrupted(
      UnhandledSource expectedSource,
      @Nullable Throwable primary,
      @Nullable Throwable secondary,
      @Nullable List<Boolean> interruptStateDuringHandler) {
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
    try {
      List<Throwable> escalated =
          escalatePair(expectedSource, primary, secondary, interruptStateDuringHandler);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
      return escalated;
    } finally {
      var _ = Thread.interrupted();
    }
  }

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

    // A mixed cycle through an InterruptedException behaves the same here: unwrap and
    // addSuppressedSafe keep interrupts rather than absorbing them, so the wrapper stays retained
    // on the interrupt's cause chain and its entries are not transferred.
    InterruptedException mixedIe = new InterruptedException("mixed-ie");
    FailedTaskException mixedIeWrapper = new FailedTaskException(mixedIe);
    mixedIeWrapper.addSuppressed(new IOException("mixed-ie-wrapper-sup"));
    mixedIe.initCause(mixedIeWrapper);
    assertThat(Exceptions.unwrap(mixedIeWrapper)).isSameInstanceAs(mixedIe);
    assertThat(mixedIe.getSuppressed()).isEmpty();
    RuntimeException mixedIePrimary = new RuntimeException("mixed-ie-primary");
    Exceptions.addSuppressedSafe(mixedIePrimary, mixedIeWrapper);
    assertThat(mixedIePrimary.getSuppressed()).asList().containsExactly(mixedIe);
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

    // Intra-call dedup onto a fresh empty primary exercises drainToPrimary's seenCandidates on the
    // addAllSuppressedIfAbsent(existing.length == 0) fast path.
    IOException emptyPrimary = new IOException("empty-primary");
    IOException dupInCall = new IOException("dup-in-call");
    FailedTaskException dupWrapper = new FailedTaskException(dupInCall);
    dupWrapper.addSuppressed(dupInCall);
    Exceptions.addSuppressedSafe(emptyPrimary, dupWrapper);
    assertThat(emptyPrimary.getSuppressed()).asList().containsExactly(dupInCall);
  }

  @Test
  public void addAllSuppressedSafe_batchesOrderDedupUnwrapAndCycleGuards() {
    IOException primary = new IOException("primary");
    ImmutableList<Throwable> emptySecondaries = ImmutableList.of();
    assertThat(
            assertThrows(
                NullPointerException.class,
                () -> Exceptions.addAllSuppressedSafe(null, emptySecondaries)))
        .hasMessageThat()
        .isEqualTo("primary");
    assertThat(
            assertThrows(
                NullPointerException.class, () -> Exceptions.addAllSuppressedSafe(primary, null)))
        .hasMessageThat()
        .isEqualTo("secondaries");
    assertThat(
            assertThrows(
                NullPointerException.class, () -> Exceptions.addAllSuppressedSafe(null, null)))
        .hasMessageThat()
        .isEqualTo("primary");
    List<Throwable> nullOnly = Collections.singletonList(null);
    assertThat(
            assertThrows(
                NullPointerException.class,
                () -> Exceptions.addAllSuppressedSafe(primary, nullOnly)))
        .hasMessageThat()
        .isEqualTo("secondary");

    Exceptions.addAllSuppressedSafe(primary, emptySecondaries);
    assertThat(primary.getSuppressed()).isEmpty();

    IOException first = new IOException("first");
    List<Throwable> firstThenNull = Arrays.asList(first, null);
    assertThat(
            assertThrows(
                NullPointerException.class,
                () -> Exceptions.addAllSuppressedSafe(primary, firstThenNull)))
        .hasMessageThat()
        .isEqualTo("secondary");
    List<Throwable> nullThenFirst = Arrays.asList(null, first);
    assertThat(
            assertThrows(
                NullPointerException.class,
                () -> Exceptions.addAllSuppressedSafe(primary, nullThenFirst)))
        .hasMessageThat()
        .isEqualTo("secondary");
    assertThat(primary.getSuppressed()).isEmpty();

    Exceptions.addAllSuppressedSafe(primary, ImmutableList.of(first));
    assertThat(primary.getSuppressed()).asList().containsExactly(first);

    IOException second = new IOException("second");
    IOException wrappedRoot = new IOException("wrapped-root");
    IOException wrappedExtra = new IOException("wrapped-extra");
    FailedTaskException wrapped = new FailedTaskException(wrappedRoot);
    wrapped.addSuppressed(wrappedExtra);
    IOException eeRoot = new IOException("ee-root");
    IOException eeExtra = new IOException("ee-extra");
    ExecutionException wrappedEe = new ExecutionException(eeRoot);
    wrappedEe.addSuppressed(eeExtra);
    IOException cycle = new IOException("cycle", primary);
    IOException third = new IOException("third");

    Exceptions.addAllSuppressedSafe(
        primary,
        ImmutableList.of(second, primary, first, wrapped, wrappedEe, second, cycle, third));
    assertThat(primary.getSuppressed())
        .asList()
        .containsExactly(first, second, wrappedRoot, wrappedExtra, eeRoot, eeExtra, third)
        .inOrder();
    assertThat(wrappedRoot.getSuppressed()).isEmpty();
    assertThat(eeRoot.getSuppressed()).isEmpty();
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
    // Duplicates at index 0 and index >= 1 are both no-ops.
    Exceptions.addSuppressedIfAbsent(target, candidate1);
    Exceptions.addSuppressedIfAbsent(target, candidate2);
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
      if ((nodes[i] instanceof ExecutionException
              || nodes[i] instanceof RuntimeException
              || nodes[i] instanceof InterruptedException)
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

  @Test
  public void attachUnwindingFailure_nullValidationFastPathsAndNonInterruptAttachments() {
    RuntimeException stopRoot = new RuntimeException("stop-root");
    RuntimeException stopMid = new RuntimeException("stop-mid", stopRoot);
    RuntimeException stopCause = new RuntimeException("stop", stopMid);

    // Eager null checks run before mutating thread interrupt status.
    InterruptedException ie = new InterruptedException("ie");
    NullPointerException nullStopCause =
        assertThrows(NullPointerException.class, () -> Exceptions.attachUnwindingFailure(null, ie));
    assertThat(nullStopCause).hasMessageThat().isEqualTo("stopCause");
    NullPointerException nullUnwinding =
        assertThrows(
            NullPointerException.class, () -> Exceptions.attachUnwindingFailure(stopCause, null));
    assertThat(nullUnwinding).hasMessageThat().isEqualTo("unwinding");
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    // Bare InterruptedException fast path absorbs and restores interrupt status.
    attachAndAssertInterrupted(stopCause, new InterruptedException("bare-ie"));
    assertThat(stopCause.getSuppressed()).isEmpty();

    // 3-arg attachUnwindingFailure(..., restoreInterrupt = false): absorbs bare IE fast path and
    // wrapped/suppressed traversal path without setting interrupt, while preserving pre-existing
    // interrupt status.
    RuntimeException deferredStop = new RuntimeException("deferred-stop");
    Exceptions.attachUnwindingFailure(
        deferredStop, new InterruptedException("bare-deferred-ie"), /* restoreInterrupt= */ false);
    assertThat(deferredStop.getSuppressed()).isEmpty();
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    IOException deferredCleanup = new IOException("deferred-cleanup");
    InterruptedException supDeferredIe = new InterruptedException("sup-deferred-ie");
    supDeferredIe.addSuppressed(deferredCleanup);
    Exceptions.attachUnwindingFailure(deferredStop, supDeferredIe, /* restoreInterrupt= */ false);
    IOException wrappedDeferredCleanup = new IOException("wrapped-deferred-cleanup");
    FailedTaskException wrappedDeferredIe =
        new FailedTaskException(new InterruptedException("wrapped-deferred-ie"));
    wrappedDeferredIe.addSuppressed(wrappedDeferredCleanup);
    Exceptions.attachUnwindingFailure(
        deferredStop, wrappedDeferredIe, /* restoreInterrupt= */ false);
    assertThat(deferredStop.getSuppressed())
        .asList()
        .containsExactly(deferredCleanup, wrappedDeferredCleanup)
        .inOrder();
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    Thread.currentThread().interrupt();
    try {
      Exceptions.attachUnwindingFailure(
          deferredStop,
          new InterruptedException("pre-int-deferred"),
          /* restoreInterrupt= */ false);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Plain non-IE fast path attaches without setting interrupt; self, 2-hop cause-chain ancestor,
    // and reachable cycle are skipped while wrapper-carried cleanup is preserved.
    IOException plain = new IOException("plain");
    Exceptions.attachUnwindingFailure(stopCause, plain);
    Exceptions.attachUnwindingFailure(stopCause, stopCause);
    Exceptions.attachUnwindingFailure(stopCause, stopRoot);
    IOException ancestorWrapCleanup = new IOException("ancestor-wrap-cleanup");
    FailedTaskException ancestorWrap = new FailedTaskException(stopRoot);
    ancestorWrap.addSuppressed(ancestorWrapCleanup);
    Exceptions.attachUnwindingFailure(stopCause, ancestorWrap);
    Exceptions.attachUnwindingFailure(stopCause, new RuntimeException("cycle", stopCause));
    IOException wrappedCycleCleanup = new IOException("wrapped-cycle-cleanup");
    FailedTaskException wrappedCycle =
        new FailedTaskException(new RuntimeException("wrapped-cycle", stopCause));
    wrappedCycle.addSuppressed(wrappedCycleCleanup);
    Exceptions.attachUnwindingFailure(stopCause, wrappedCycle);

    // Direct ExecutionException and wrapper-carried ExecutionException are both stripped flat.
    IOException directEeCause = new IOException("direct-ee-cause");
    IOException nestedEeCause = new IOException("nested-ee-cause");
    IOException nestedEeExtra = new IOException("nested-ee-extra");
    ExecutionException nestedEe = new ExecutionException(nestedEeCause);
    nestedEe.addSuppressed(nestedEeExtra);
    ExecutionException directEe = new ExecutionException(directEeCause);
    directEe.addSuppressed(nestedEe);
    Exceptions.attachUnwindingFailure(stopCause, directEe);

    // Non-wrapper failure carrying an InterruptedException cause and application-attached
    // suppressed entries (including an IE) is attached untouched without flattening or setting
    // interrupt status.
    IOException nonWrapperAppSup = new IOException("non-wrapper-app-sup");
    InterruptedException nonWrapperAppIe = new InterruptedException("non-wrapper-app-ie");
    IOException nonWrapper = new IOException("non-wrapper", new InterruptedException("ie-cause"));
    nonWrapper.addSuppressed(nonWrapperAppSup);
    nonWrapper.addSuppressed(nonWrapperAppIe);
    Exceptions.attachUnwindingFailure(stopCause, nonWrapper);

    assertThat(stopCause.getSuppressed())
        .asList()
        .containsExactly(
            plain,
            ancestorWrapCleanup,
            wrappedCycleCleanup,
            directEeCause,
            nestedEeCause,
            nestedEeExtra,
            nonWrapper)
        .inOrder();
    assertThat(directEeCause.getSuppressed()).isEmpty();
    assertThat(nonWrapper.getSuppressed())
        .asList()
        .containsExactly(nonWrapperAppSup, nonWrapperAppIe)
        .inOrder();
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    // A failure reached twice within one call, as a wrapper's cause and as an entry that wrapper
    // carries, is attached once. Attaching it again afterwards adds nothing.
    RuntimeException dedupStop = new RuntimeException("dedup-stop");
    IOException reachedTwice = new IOException("reached-twice");
    FailedTaskException reachedTwiceWrapper = new FailedTaskException(reachedTwice);
    reachedTwiceWrapper.addSuppressed(reachedTwice);
    Exceptions.attachUnwindingFailure(dedupStop, reachedTwiceWrapper);
    assertThat(dedupStop.getSuppressed()).asList().containsExactly(reachedTwice);
    Exceptions.attachUnwindingFailure(dedupStop, reachedTwice);
    Exceptions.attachUnwindingFailure(dedupStop, reachedTwiceWrapper);
    assertThat(dedupStop.getSuppressed()).asList().containsExactly(reachedTwice);

    // 2-hop wrapper ancestor on stopCause's cause chain is not stripped or drained onto stopCause.
    IOException ancestorWrapperSup = new IOException("ancestor-wrapper-sup");
    ExecutionException wrapperAncestor = new ExecutionException(new IOException("leaf-root"));
    wrapperAncestor.addSuppressed(ancestorWrapperSup);
    wrapperAncestor.addSuppressed(new InterruptedException("ancestor-wrapper-ie"));
    RuntimeException stopWrapperMid = new RuntimeException("stop-wrap-mid", wrapperAncestor);
    RuntimeException stopWithWrapperAncestor = new RuntimeException("stop-wrap", stopWrapperMid);
    IOException outerWrapperCleanup = new IOException("outer-wrapper-cleanup");
    FailedTaskException wrappingAncestor = new FailedTaskException(wrapperAncestor);
    wrappingAncestor.addSuppressed(outerWrapperCleanup);
    Exceptions.attachUnwindingFailure(stopWithWrapperAncestor, wrappingAncestor);
    assertThat(stopWithWrapperAncestor.getSuppressed())
        .asList()
        .containsExactly(outerWrapperCleanup);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
  }

  @Test
  public void attachUnwindingFailure_absorbsWrappedNestedAndWrapperCarriedInterrupts() {
    // Lone wrapped 0-suppressed InterruptedExceptions restore interrupt without attaching.
    RuntimeException bareWrapStop = new RuntimeException("bare-wrap-stop");
    attachAndAssertInterrupted(
        bareWrapStop, new FailedTaskException(new InterruptedException("fte-bare-ie")));
    attachAndAssertInterrupted(
        bareWrapStop, new ExecutionException(new InterruptedException("ee-bare-ie")));
    IOException loneA = new IOException("lone-a");
    FailedTaskException wrapLoneA = new FailedTaskException(loneA);
    wrapLoneA.addSuppressed(new FailedTaskException(new InterruptedException("sup-bare-ie")));
    attachAndAssertInterrupted(bareWrapStop, wrapLoneA);
    assertThat(bareWrapStop.getSuppressed()).asList().containsExactly(loneA);
    assertThat(loneA.getSuppressed()).isEmpty();

    // Multi-wrapper FTE(EE(IE)) preserves IE's own suppressed first, then outer-to-inner wrapper
    // suppressed entries.
    RuntimeException multiStop = new RuntimeException("multi-stop");
    IOException outerSup = new IOException("outer-sup");
    IOException innerSup = new IOException("inner-sup");
    IOException ieSup = new IOException("ie-sup");
    IOException ieSup2 = new IOException("ie-sup-2");
    InterruptedException wrappedIe = new InterruptedException("wrapped-ie");
    wrappedIe.addSuppressed(ieSup);
    wrappedIe.addSuppressed(ieSup2);
    ExecutionException innerWrap = new ExecutionException(wrappedIe);
    innerWrap.addSuppressed(innerSup);
    FailedTaskException outerWrap = new FailedTaskException(innerWrap);
    outerWrap.addSuppressed(outerSup);
    attachAndAssertInterrupted(multiStop, outerWrap);
    assertThat(multiStop.getSuppressed())
        .asList()
        .containsExactly(ieSup, ieSup2, outerSup, innerSup)
        .inOrder();

    // InterruptedException stopCause and FailedTaskException(IE) stopCause restore interrupt status
    // without draining or mutating stopCause's own pre-existing/cause-chain suppressed entries.
    ExecutionException ieStopAppSup = new ExecutionException(new IOException("ie-stop-inner"));
    InterruptedException ieStopCause = new InterruptedException("ie-stop");
    ieStopCause.addSuppressed(ieStopAppSup);
    attachAndAssertInterrupted(ieStopCause, ieStopCause);
    assertThat(ieStopCause.getSuppressed()).asList().containsExactly(ieStopAppSup);

    IOException causeIeAppSup = new IOException("cause-ie-app-sup");
    InterruptedException causeIe = new InterruptedException("cause-ie");
    causeIe.addSuppressed(causeIeAppSup);
    FailedTaskException fteIeStopCause = new FailedTaskException(causeIe);
    IOException externalOnIeWrap = new IOException("external-on-ie-wrap");
    FailedTaskException outerAroundCauseIe = new FailedTaskException(causeIe);
    outerAroundCauseIe.addSuppressed(externalOnIeWrap);
    attachAndAssertInterrupted(fteIeStopCause, causeIe);
    assertThat(fteIeStopCause.getSuppressed()).isEmpty();
    attachAndAssertInterrupted(fteIeStopCause, outerAroundCauseIe);
    assertThat(fteIeStopCause.getSuppressed()).asList().containsExactly(externalOnIeWrap);
    assertThat(causeIe.getSuppressed()).asList().containsExactly(causeIeAppSup);

    // 2-hop InterruptedException ancestor on stopCause's cause chain also restores interrupt
    // without draining causeIe's own suppressed entries.
    IOException deepIeAppSup = new IOException("deep-ie-app-sup");
    InterruptedException deepCauseIe = new InterruptedException("deep-cause-ie");
    deepCauseIe.addSuppressed(deepIeAppSup);
    RuntimeException deepIeStopCause =
        new RuntimeException("deep-ie-stop", new RuntimeException("deep-ie-mid", deepCauseIe));
    IOException externalOnDeepIeWrap = new IOException("external-on-deep-ie-wrap");
    FailedTaskException wrapAroundDeepCauseIe = new FailedTaskException(deepCauseIe);
    wrapAroundDeepCauseIe.addSuppressed(externalOnDeepIeWrap);
    attachAndAssertInterrupted(deepIeStopCause, wrapAroundDeepCauseIe);
    assertThat(deepIeStopCause.getSuppressed()).asList().containsExactly(externalOnDeepIeWrap);
    assertThat(deepCauseIe.getSuppressed()).asList().containsExactly(deepIeAppSup);

    // FTE(primary) suppressing FTE(stopCause) carrying IE(innerCleanup) absorbs IE, restores
    // interrupt status, and attaches [primary, innerCleanup] onto stopCause (no IE attached).
    RuntimeException stopCause = new RuntimeException("stop");
    IOException primary = new IOException("primary");
    IOException innerCleanup = new IOException("inner-cleanup");
    InterruptedException supIe = new InterruptedException("sup-ie");
    supIe.addSuppressed(innerCleanup);
    FailedTaskException wrapStop = new FailedTaskException(stopCause);
    wrapStop.addSuppressed(supIe);
    FailedTaskException wrapPrimary = new FailedTaskException(primary);
    wrapPrimary.addSuppressed(wrapStop);
    attachAndAssertInterrupted(stopCause, wrapPrimary);
    assertThat(stopCause.getSuppressed()).asList().containsExactly(primary, innerCleanup).inOrder();
    assertThat(primary.getSuppressed()).isEmpty();

    // FTE(a) suppressing bare IE(cleanup1) and FTE(IE) carrying cleanup2 absorbs both IEs without
    // mutating a or IE.
    RuntimeException stopForWrapperIe = new RuntimeException("stop-wrapper-ie");
    IOException a = new IOException("a");
    IOException cleanup1 = new IOException("cleanup-1");
    IOException cleanup2 = new IOException("cleanup-2");
    InterruptedException bareIe = new InterruptedException("bare-ie");
    bareIe.addSuppressed(cleanup1);
    InterruptedException nestedWrappedIe = new InterruptedException("nested-wrapped-ie");
    FailedTaskException fteIe = new FailedTaskException(nestedWrappedIe);
    fteIe.addSuppressed(cleanup2);
    FailedTaskException wrapA = new FailedTaskException(a);
    wrapA.addSuppressed(bareIe);
    wrapA.addSuppressed(fteIe);
    attachAndAssertInterrupted(stopForWrapperIe, wrapA);
    assertThat(stopForWrapperIe.getSuppressed())
        .asList()
        .containsExactly(a, cleanup1, cleanup2)
        .inOrder();
    assertThat(a.getSuppressed()).isEmpty();
    assertThat(nestedWrappedIe.getSuppressed()).isEmpty();

    // Cycles across absorbed IEs, wrapped IEs, and wrappers targeting stopCause terminate cleanly.
    RuntimeException cycleStop = new RuntimeException("cycle-stop");
    InterruptedException ie1 = new InterruptedException("ie-1");
    InterruptedException ie2 = new InterruptedException("ie-2");
    IOException ieCycleCleanup = new IOException("ie-cycle-cleanup");
    ie1.addSuppressed(ie2);
    ie2.addSuppressed(ie1);
    ie2.addSuppressed(ieCycleCleanup);
    attachAndAssertInterrupted(cycleStop, ie1);

    FailedTaskException w1 = new FailedTaskException(cycleStop);
    FailedTaskException w2 = new FailedTaskException(cycleStop);
    IOException stopWrapCleanup = new IOException("stop-wrap-cleanup");
    w1.addSuppressed(w2);
    w2.addSuppressed(w1);
    w2.addSuppressed(stopWrapCleanup);
    Exceptions.attachUnwindingFailure(cycleStop, w1);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    // Suppression-disabled wrapped cause preserves cleanup and absorbs nested IE.
    RuntimeException noSup = suppressionDisabledException("no-sup");
    IOException noSupCleanup = new IOException("no-sup-cleanup");
    IOException noSupIeCleanup = new IOException("no-sup-ie-cleanup");
    InterruptedException noSupIe = new InterruptedException("no-sup-ie");
    noSupIe.addSuppressed(noSupIeCleanup);
    FailedTaskException wrapNoSup = new FailedTaskException(noSup);
    wrapNoSup.addSuppressed(noSupCleanup);
    wrapNoSup.addSuppressed(noSupIe);
    attachAndAssertInterrupted(cycleStop, wrapNoSup);

    assertThat(cycleStop.getSuppressed())
        .asList()
        .containsExactly(ieCycleCleanup, stopWrapCleanup, noSup, noSupCleanup, noSupIeCleanup)
        .inOrder();
    assertThat(noSup.getSuppressed()).isEmpty();

    // A suppression-disabled stopCause accepts nothing, but an absorbed IE still restores
    // interrupt status.
    RuntimeException noSupStop = suppressionDisabledException("no-sup-stop");
    InterruptedException ieForNoSupStop = new InterruptedException("ie-for-no-sup-stop");
    ieForNoSupStop.addSuppressed(new IOException("dropped-on-no-sup-stop"));
    attachAndAssertInterrupted(noSupStop, ieForNoSupStop);
    assertThat(noSupStop.getSuppressed()).isEmpty();
  }

  @Test
  public void escalateUnwindingFailure_nullValidationFastPathsAndSourceForwarding() {
    Environment.UnhandledExceptionHandler noop = (source, cause) -> {};
    InterruptedException ie = new InterruptedException("ie");
    NullPointerException nullHandler =
        assertThrows(
            NullPointerException.class,
            () ->
                Exceptions.escalateUnwindingFailure(
                    null, UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE, ie));
    assertThat(nullHandler).hasMessageThat().isEqualTo("handler");
    NullPointerException nullSource =
        assertThrows(
            NullPointerException.class, () -> Exceptions.escalateUnwindingFailure(noop, null, ie));
    assertThat(nullSource).hasMessageThat().isEqualTo("source");
    NullPointerException nullUnwinding =
        assertThrows(
            NullPointerException.class,
            () ->
                Exceptions.escalateUnwindingFailure(
                    noop, UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE, null));
    assertThat(nullUnwinding).hasMessageThat().isEqualTo("unwinding");
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    // Bare InterruptedException fast path absorbs without invoking handler.
    assertThat(
            escalateAndAssertInterrupted(
                UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
                new InterruptedException("bare-ie")))
        .isEmpty();

    // Plain non-IE fast path forwards exact UnhandledSource across distinct enum values without
    // setting interrupt status, isolates throwing/interrupt-clearing handlers, and leaves
    // application-attached suppressed entries and IE causes on non-wrappers untouched.
    IOException plain1 = new IOException("plain-1");
    assertThat(escalate(UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE, plain1))
        .containsExactly(plain1);
    IOException plain2 = new IOException("plain-2");
    assertThat(escalate(UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE, plain2))
        .containsExactly(plain2);

    IOException nonWrapperAppSup = new IOException("non-wrapper-app-sup");
    InterruptedException nonWrapperAppIe = new InterruptedException("non-wrapper-app-ie");
    IOException nonWrapper = new IOException("non-wrapper", new InterruptedException("ie-cause"));
    nonWrapper.addSuppressed(nonWrapperAppSup);
    nonWrapper.addSuppressed(nonWrapperAppIe);
    assertThat(escalate(UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE, nonWrapper))
        .containsExactly(nonWrapper);
    assertThat(nonWrapper.getSuppressed())
        .asList()
        .containsExactly(nonWrapperAppSup, nonWrapperAppIe)
        .inOrder();
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    List<UnhandledSource> fastPathSources = new ArrayList<>();
    List<Throwable> fastPathCauses = new ArrayList<>();
    Thread.currentThread().interrupt();
    try {
      Exceptions.escalateUnwindingFailure(
          (source, cause) -> {
            fastPathSources.add(source);
            fastPathCauses.add(cause);
            var _ = Thread.interrupted();
            throw new IllegalStateException("fast-path handler boom");
          },
          UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE,
          plain1);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
    assertThat(fastPathSources)
        .containsExactly(UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE);
    assertThat(fastPathCauses).containsExactly(plain1);

    // Multi-wrapper FTE(EE(primary)) with a suppressed ExecutionException escalates primary once,
    // carrying the stripped wrappers' entries flat (outer wrapper first).
    IOException primary = new IOException("primary");
    IOException outerSup = new IOException("outer-sup");
    IOException innerEeCause = new IOException("inner-ee-cause");
    IOException innerEeExtra = new IOException("inner-ee-extra");
    ExecutionException innerEe = new ExecutionException(innerEeCause);
    innerEe.addSuppressed(innerEeExtra);
    ExecutionException inner = new ExecutionException(primary);
    inner.addSuppressed(innerEe);
    FailedTaskException outer = new FailedTaskException(inner);
    outer.addSuppressed(outerSup);
    assertThat(escalate(UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE, outer))
        .containsExactly(primary);
    assertThat(primary.getSuppressed())
        .asList()
        .containsExactly(outerSup, innerEeCause, innerEeExtra)
        .inOrder();
    assertThat(innerEeCause.getSuppressed()).isEmpty();
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    // An outer wrapper that also carries its own inner wrapper: the inner wrapper is drained once,
    // in its turn, so the entries arrive in the same order unwrap gives an open scope.
    for (boolean viaEscalate : new boolean[] {false, true}) {
      IOException innermost = new IOException("innermost");
      IOException outerCarried = new IOException("outer-carried");
      IOException innerCarried = new IOException("inner-carried");
      FailedTaskException innerWrapper = new FailedTaskException(innermost);
      innerWrapper.addSuppressed(innerCarried);
      ExecutionException outerWrapper = new ExecutionException(innerWrapper);
      outerWrapper.addSuppressed(innerWrapper);
      outerWrapper.addSuppressed(outerCarried);
      if (viaEscalate) {
        assertThat(escalate(UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE, outerWrapper))
            .containsExactly(innermost);
      } else {
        assertThat(Exceptions.unwrap(outerWrapper)).isSameInstanceAs(innermost);
      }
      assertThat(innermost.getSuppressed())
          .asList()
          .containsExactly(outerCarried, innerCarried)
          .inOrder();
    }

    // Scope boundary: a surviving failure with suppression disabled is still escalated once, and
    // the entries its wrapper carried are dropped rather than escalated separately.
    RuntimeException noSupFailure = suppressionDisabledException("no-sup-failure");
    FailedTaskException noSupWrapper = new FailedTaskException(noSupFailure);
    noSupWrapper.addSuppressed(new IOException("dropped-close-failure"));
    assertThat(escalate(UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE, noSupWrapper))
        .containsExactly(noSupFailure);
    assertThat(noSupFailure.getSuppressed()).isEmpty();
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
  }

  @Test
  public void escalateUnwindingFailure_absorbsInterruptsDeduplicatesAndIsolatesHandler() {
    // Lone wrapped 0-suppressed InterruptedExceptions restore interrupt without invoking handler.
    assertThat(
            escalateAndAssertInterrupted(
                UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
                new FailedTaskException(new InterruptedException("fte-bare-ie"))))
        .isEmpty();
    assertThat(
            escalateAndAssertInterrupted(
                UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
                new ExecutionException(new InterruptedException("ee-bare-ie"))))
        .isEmpty();
    IOException loneA = new IOException("lone-a");
    FailedTaskException wrapLoneA = new FailedTaskException(loneA);
    wrapLoneA.addSuppressed(new FailedTaskException(new InterruptedException("sup-bare-ie")));
    assertThat(
            escalateAndAssertInterrupted(
                UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE, wrapLoneA))
        .containsExactly(loneA);
    assertThat(loneA.getSuppressed()).isEmpty();

    // Non-IE root whose wrapper carries a bare IE and a wrapped IE sets interrupt (not
    // stage-masked by an outer IE), absorbs both, and is escalated once with their cleanup
    // attached in their place.
    IOException a = new IOException("a");
    IOException cleanup1 = new IOException("cleanup-1");
    IOException cleanup2 = new IOException("cleanup-2");
    InterruptedException bareIe = new InterruptedException("bare-ie");
    bareIe.addSuppressed(cleanup1);
    InterruptedException wrappedIe = new InterruptedException("wrapped-ie");
    FailedTaskException fteIe = new FailedTaskException(wrappedIe);
    fteIe.addSuppressed(cleanup2);
    FailedTaskException wrapA = new FailedTaskException(a);
    wrapA.addSuppressed(bareIe);
    wrapA.addSuppressed(fteIe);
    assertThat(
            escalateAndAssertInterrupted(
                UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE, wrapA))
        .containsExactly(a);
    assertThat(a.getSuppressed()).asList().containsExactly(cleanup1, cleanup2).inOrder();
    assertThat(bareIe.getSuppressed()).asList().containsExactly(cleanup1);
    assertThat(wrappedIe.getSuppressed()).isEmpty();

    // Wrapped-IE diamond (wA -> wIe -> cleanup; ie -> [a, wIe]) escalates a once and attaches
    // cleanup once, without attaching a onto itself.
    IOException diamondA = new IOException("diamond-a");
    IOException diamondCleanup = new IOException("diamond-cleanup");
    InterruptedException diamondIe = new InterruptedException("diamond-ie");
    FailedTaskException wIe = new FailedTaskException(diamondIe);
    wIe.addSuppressed(diamondCleanup);
    diamondIe.addSuppressed(diamondA);
    diamondIe.addSuppressed(wIe);
    FailedTaskException wA = new FailedTaskException(diamondA);
    wA.addSuppressed(wIe);
    assertThat(
            escalateAndAssertInterrupted(
                UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE, wA))
        .containsExactly(diamondA);
    assertThat(diamondA.getSuppressed()).asList().containsExactly(diamondCleanup);

    // Cyclic wrappers around a failure that an absorbed IE also carries directly terminate
    // cleanly: shared is escalated once and collects the wrappers' cleanup.
    IOException shared = new IOException("shared");
    IOException cycCleanup = new IOException("cyc-cleanup");
    FailedTaskException w1 = new FailedTaskException(shared);
    FailedTaskException w2 = new FailedTaskException(shared);
    w1.addSuppressed(w2);
    w2.addSuppressed(w1);
    w2.addSuppressed(cycCleanup);
    InterruptedException outerIe = new InterruptedException("outer-ie");
    outerIe.addSuppressed(shared);
    outerIe.addSuppressed(w1);
    assertThat(
            escalateAndAssertInterrupted(
                UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE, outerIe))
        .containsExactly(shared);
    assertThat(shared.getSuppressed()).asList().containsExactly(cycCleanup);

    // Throwing handler on the slow path still receives all subsequent failures and preserves both
    // absorbed-IE and pre-existing thread interrupts (assertions run outside passive isolation).
    IOException first = new IOException("first");
    IOException second = new IOException("second");
    InterruptedException throwingTestIe = new InterruptedException("throwing-test-ie");
    throwingTestIe.addSuppressed(first);
    throwingTestIe.addSuppressed(second);
    List<UnhandledSource> recordedSources = new ArrayList<>();
    List<Throwable> delivered = new ArrayList<>();
    List<Boolean> handlerSawInterrupted = new ArrayList<>();
    try {
      Exceptions.escalateUnwindingFailure(
          (source, cause) -> {
            recordedSources.add(source);
            delivered.add(cause);
            handlerSawInterrupted.add(Thread.currentThread().isInterrupted());
            throw new IllegalStateException("handler boom");
          },
          UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
          throwingTestIe);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
    assertThat(recordedSources)
        .containsExactly(
            UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
            UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE);
    assertThat(delivered).containsExactly(first, second).inOrder();
    assertThat(handlerSawInterrupted).containsExactly(false, false);

    // Pre-interrupted non-IE wrapped failure on the slow path (Exceptions.java:293): a throwing
    // handler that clears Thread.interrupted() must still have the pre-existing interrupt restored.
    IOException preIntSlowRoot = new IOException("preint-slow-root");
    FailedTaskException preIntSlowWrapped = new FailedTaskException(preIntSlowRoot);
    List<UnhandledSource> preIntSlowSources = new ArrayList<>();
    List<Throwable> preIntSlowDelivered = new ArrayList<>();
    List<Boolean> preIntSlowCleared = new ArrayList<>();
    Thread.currentThread().interrupt();
    try {
      Exceptions.escalateUnwindingFailure(
          (source, cause) -> {
            preIntSlowSources.add(source);
            preIntSlowDelivered.add(cause);
            preIntSlowCleared.add(Thread.interrupted());
            throw new IllegalStateException("preint-slow-handler-boom");
          },
          UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
          preIntSlowWrapped);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
    assertThat(preIntSlowSources)
        .containsExactly(UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE);
    assertThat(preIntSlowDelivered).containsExactly(preIntSlowRoot);
    assertThat(preIntSlowCleared).containsExactly(true);

    // Absorbing an InterruptedException does not drain its non-null cause and does not expose
    // traversal-order-dependent interruption inside handler.handle(...), while still restoring
    // interruption before escalateUnwindingFailure / attachUnwindingFailure returns.
    IOException ieCause = new IOException("ie-cause-untouched");
    InterruptedException ieWithCause = new InterruptedException("ie-with-cause");
    ieWithCause.initCause(ieCause);
    IOException siblingCleanup = new IOException("sibling-cleanup");
    ieWithCause.addSuppressed(siblingCleanup);

    List<Boolean> handlerObservedInterrupted = new ArrayList<>();
    assertThat(
            escalateAndAssertInterrupted(
                UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
                ieWithCause,
                handlerObservedInterrupted))
        .containsExactly(siblingCleanup);
    assertThat(handlerObservedInterrupted).containsExactly(false);

    RuntimeException stopForIeCause = new RuntimeException("stop-for-ie-cause");
    attachAndAssertInterrupted(stopForIeCause, ieWithCause);
    assertThat(stopForIeCause.getSuppressed()).asList().containsExactly(siblingCleanup);

    // The handler is also shielded when the absorbed IE was among the entries carried by a
    // surviving failure's wrapper.
    IOException carrier = new IOException("carrier");
    FailedTaskException carrierWrapper = new FailedTaskException(carrier);
    carrierWrapper.addSuppressed(new InterruptedException("carried-ie"));
    List<Boolean> carrierHandlerObservedInterrupted = new ArrayList<>();
    assertThat(
            escalateAndAssertInterrupted(
                UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
                carrierWrapper,
                carrierHandlerObservedInterrupted))
        .containsExactly(carrier);
    assertThat(carrierHandlerObservedInterrupted).containsExactly(false);
    assertThat(carrier.getSuppressed()).isEmpty();
  }

  @Test
  public void escalateUnwindingFailure_absorbedInterruptRootsAndMixedCycles() {
    UnhandledSource cleanupSource = UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE;

    // An absorbed IE leaves nothing to attach to, so everything suppressed on it or on its
    // stripped wrappers is escalated independently (the IE's own entries first), each normalized
    // the same way.
    IOException ieOwnSup = new IOException("ie-own-sup");
    IOException nestedRoot = new IOException("nested-root");
    IOException nestedCleanup = new IOException("nested-cleanup");
    FailedTaskException nestedWrapper = new FailedTaskException(nestedRoot);
    nestedWrapper.addSuppressed(nestedCleanup);
    IOException ieWrapperSup = new IOException("ie-wrapper-sup");
    InterruptedException rootIe = new InterruptedException("root-ie");
    rootIe.addSuppressed(ieOwnSup);
    rootIe.addSuppressed(nestedWrapper);
    FailedTaskException rootIeWrapper = new FailedTaskException(rootIe);
    rootIeWrapper.addSuppressed(ieWrapperSup);
    assertThat(escalateAndAssertInterrupted(cleanupSource, rootIeWrapper))
        .containsExactly(ieOwnSup, nestedRoot, ieWrapperSup)
        .inOrder();
    assertThat(nestedRoot.getSuppressed()).asList().containsExactly(nestedCleanup);
    assertThat(ieOwnSup.getSuppressed()).isEmpty();
    assertThat(ieWrapperSup.getSuppressed()).isEmpty();

    // The same failure reached through two wrappers under an absorbed IE is escalated once, and
    // only after both wrappers' entries are attached.
    IOException twice = new IOException("twice");
    IOException firstCarried = new IOException("first-carried");
    IOException secondCarried = new IOException("second-carried");
    FailedTaskException firstWrapper = new FailedTaskException(twice);
    firstWrapper.addSuppressed(firstCarried);
    FailedTaskException secondWrapper = new FailedTaskException(twice);
    secondWrapper.addSuppressed(secondCarried);
    InterruptedException twiceIe = new InterruptedException("twice-ie");
    twiceIe.addSuppressed(firstWrapper);
    twiceIe.addSuppressed(secondWrapper);
    List<Throwable> twiceEscalated = new ArrayList<>();
    List<Throwable[]> suppressedSeenByHandler = new ArrayList<>();
    try {
      Exceptions.escalateUnwindingFailure(
          (source, cause) -> {
            twiceEscalated.add(cause);
            suppressedSeenByHandler.add(cause.getSuppressed());
          },
          cleanupSource,
          twiceIe);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
    assertThat(twiceEscalated).containsExactly(twice);
    assertThat(suppressedSeenByHandler.get(0))
        .asList()
        .containsExactly(firstCarried, secondCarried)
        .inOrder();

    // Mixed wrapper/IE cause cycle (wrapper -> ie -> wrapper): the IE is absorbed, so nothing
    // retains the wrapper it points back to and that wrapper's entries are still delivered.
    IOException cycleCleanup = new IOException("mixed-ie-cycle-cleanup");
    InterruptedException cycleIe = new InterruptedException("mixed-cycle-ie");
    FailedTaskException cycleWrapper = new FailedTaskException(cycleIe);
    cycleWrapper.addSuppressed(cycleCleanup);
    cycleIe.initCause(cycleWrapper);
    assertThat(escalateAndAssertInterrupted(cleanupSource, cycleWrapper))
        .containsExactly(cycleCleanup);

    // Lollipop (outer -> inner -> ie -> inner) delivers both wrappers' entries, outer first.
    IOException lollipopOuterCleanup = new IOException("lollipop-outer-cleanup");
    IOException lollipopInnerCleanup = new IOException("lollipop-inner-cleanup");
    InterruptedException lollipopIe = new InterruptedException("lollipop-ie");
    FailedTaskException lollipopInner = new FailedTaskException(lollipopIe);
    lollipopInner.addSuppressed(lollipopInnerCleanup);
    lollipopIe.initCause(lollipopInner);
    FailedTaskException lollipopOuter = new FailedTaskException(lollipopInner);
    lollipopOuter.addSuppressed(lollipopOuterCleanup);
    assertThat(escalateAndAssertInterrupted(cleanupSource, lollipopOuter))
        .containsExactly(lollipopOuterCleanup, lollipopInnerCleanup)
        .inOrder();

    // Interrupts that suppress each other are each absorbed once.
    InterruptedException mutualIe1 = new InterruptedException("mutual-ie-1");
    InterruptedException mutualIe2 = new InterruptedException("mutual-ie-2");
    IOException mutualCleanup = new IOException("mutual-cleanup");
    mutualIe1.addSuppressed(mutualIe2);
    mutualIe2.addSuppressed(mutualIe1);
    mutualIe2.addSuppressed(mutualCleanup);
    assertThat(escalateAndAssertInterrupted(cleanupSource, mutualIe1))
        .containsExactly(mutualCleanup);

    // The scope boundary documented on escalateUnwindingFailure: a failure carried both by the
    // absorbed interrupt and by another failure's wrapper is escalated on its own and also
    // attached to that other failure.
    IOException carriedTwice = new IOException("carried-twice");
    IOException otherFailure = new IOException("other-failure");
    FailedTaskException otherWrapper = new FailedTaskException(otherFailure);
    otherWrapper.addSuppressed(carriedTwice);
    InterruptedException carryingIe = new InterruptedException("carrying-ie");
    carryingIe.addSuppressed(carriedTwice);
    carryingIe.addSuppressed(otherWrapper);
    assertThat(escalateAndAssertInterrupted(cleanupSource, carryingIe))
        .containsExactly(carriedTwice, otherFailure)
        .inOrder();
    assertThat(otherFailure.getSuppressed()).asList().containsExactly(carriedTwice);

    // attachUnwindingFailure drains the same cycles onto its stop cause.
    RuntimeException mixedCycleStop = new RuntimeException("mixed-cycle-stop");
    attachAndAssertInterrupted(mixedCycleStop, cycleWrapper);
    attachAndAssertInterrupted(mixedCycleStop, lollipopOuter);
    assertThat(mixedCycleStop.getSuppressed())
        .asList()
        .containsExactly(cycleCleanup, lollipopOuterCleanup, lollipopInnerCleanup)
        .inOrder();

    // By contrast, a mixed cycle through a surviving failure keeps the wrapper on that failure's
    // cause chain, so its entries are not transferred (matching Exceptions.unwrap).
    RuntimeException retainedRoot = new RuntimeException("retained-root");
    FailedTaskException retainedWrapper = new FailedTaskException(retainedRoot);
    retainedWrapper.addSuppressed(new IOException("retained-wrapper-sup"));
    retainedRoot.initCause(retainedWrapper);
    assertThat(escalate(cleanupSource, retainedWrapper)).containsExactly(retainedRoot);
    assertThat(retainedRoot.getSuppressed()).isEmpty();
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
  }

  private record OracleUnwindingResult(boolean interrupted, Set<Throwable> nonInterruptFailures) {}

  /**
   * Independent model of wrapper stripping: appends the stripped wrappers to {@code wrappers} and
   * returns the node the walk ends at.
   */
  // Reference identity is intentional: Throwable graphs are keyed by object identity.
  @SuppressWarnings("ReferenceEquality")
  private static Throwable oracleStrip(
      Throwable item, @Nullable Throwable stopCause, List<Throwable> wrappers) {
    Set<Throwable> causeSeen = Sets.newIdentityHashSet();
    Throwable current = item;
    boolean exitedToNonWrapper = true;
    while (current instanceof FailedTaskException || current instanceof ExecutionException) {
      if (stopCause != null && oracleOnCauseChain(stopCause, current)) {
        exitedToNonWrapper = false;
        break;
      }
      Throwable cause = current.getCause();
      if (cause == null || cause == current) {
        exitedToNonWrapper = false;
        break;
      }
      causeSeen.add(current);
      wrappers.add(current);
      if (causeSeen.contains(cause)) {
        for (int i = 0; i < wrappers.size(); i++) {
          if (wrappers.get(i) == cause) {
            wrappers.subList(i, wrappers.size()).clear();
            break;
          }
        }
        current = cause;
        exitedToNonWrapper = false;
        break;
      }
      current = cause;
    }
    // A wrapper that the end node's cause chain leads back to is still retained by that node, so
    // it does not count as stripped. An absorbed interrupt retains nothing.
    boolean absorbed =
        current instanceof InterruptedException
            && (stopCause == null || !oracleOnCauseChain(stopCause, current));
    if (exitedToNonWrapper && !absorbed && !wrappers.isEmpty()) {
      Set<Throwable> tailSeen = Sets.newIdentityHashSet();
      tailSeen.add(current);
      for (Throwable tail = current.getCause();
          tail != null && tailSeen.add(tail);
          tail = tail.getCause()) {
        if (causeSeen.contains(tail)) {
          for (int i = 0; i < wrappers.size(); i++) {
            if (wrappers.get(i) == tail) {
              wrappers.subList(i, wrappers.size()).clear();
              break;
            }
          }
          break;
        }
      }
    }
    return current;
  }

  private static OracleUnwindingResult oracleTraverseUnwinding(
      Throwable root, @Nullable Throwable stopCause) {
    boolean interrupted = false;
    Set<Throwable> visited = Sets.newIdentityHashSet();
    Set<Throwable> results = Sets.newIdentityHashSet();
    ArrayDeque<Throwable> queue = new ArrayDeque<>();
    queue.add(root);
    while (!queue.isEmpty()) {
      Throwable item = queue.remove();
      List<Throwable> wrappers = new ArrayList<>();
      Throwable current = oracleStrip(item, stopCause, wrappers);
      for (Throwable w : wrappers) {
        if (visited.add(w)) {
          Collections.addAll(queue, w.getSuppressed());
        }
      }
      if (current instanceof InterruptedException) {
        interrupted = true;
        if ((stopCause == null || !oracleOnCauseChain(stopCause, current))
            && visited.add(current)) {
          Collections.addAll(queue, current.getSuppressed());
        }
      } else {
        results.add(current);
      }
    }
    return new OracleUnwindingResult(interrupted, results);
  }

  private record OracleEscalation(
      boolean interrupted,
      Set<Throwable> survivors,
      IdentityHashMap<Throwable, Set<Throwable>> carriedCandidates) {}

  /**
   * Independent model of {@code escalateUnwindingFailure}. Survivors are the non-interruption
   * failures left after stripping wrappers and absorbing interrupts. Each survivor's carried
   * candidates are everything {@code attachUnwindingFailure} would consider attaching to it from
   * the suppressed entries of its stripped wrappers.
   */
  private static OracleEscalation oracleEscalate(Throwable root) {
    boolean interrupted = false;
    Set<Throwable> drained = Sets.newIdentityHashSet();
    Set<Throwable> survivors = Sets.newIdentityHashSet();
    IdentityHashMap<Throwable, Set<Throwable>> carried = new IdentityHashMap<>();
    ArrayDeque<Throwable> queue = new ArrayDeque<>();
    queue.add(root);
    while (!queue.isEmpty()) {
      Throwable item = queue.remove();
      List<Throwable> wrappers = new ArrayList<>();
      Throwable current = oracleStrip(item, /* stopCause= */ null, wrappers);
      if (current instanceof InterruptedException) {
        interrupted = true;
        for (Throwable w : wrappers) {
          if (drained.add(w)) {
            Collections.addAll(queue, w.getSuppressed());
          }
        }
        if (drained.add(current)) {
          Collections.addAll(queue, current.getSuppressed());
        }
      } else {
        survivors.add(current);
        Set<Throwable> candidates =
            carried.computeIfAbsent(current, unused -> Sets.newIdentityHashSet());
        for (Throwable w : wrappers) {
          if (drained.add(w)) {
            for (Throwable sup : w.getSuppressed()) {
              OracleUnwindingResult attached = oracleTraverseUnwinding(sup, current);
              interrupted |= attached.interrupted();
              candidates.addAll(attached.nonInterruptFailures());
            }
          }
        }
      }
    }
    return new OracleEscalation(interrupted, survivors, carried);
  }

  /**
   * Adds the shapes the unwinding helpers exist for, which {@code randomGraph} alone rarely
   * produces in a form that changes the outcome: wrappers and interrupts that carry a fresh
   * failure, and a fresh failure reached through two wrappers that each carry another. Returns
   * {@code nodes} plus everything added.
   */
  private static Throwable[] withCarriedFailures(
      Random random, Throwable[] nodes, Throwable root, int trial) {
    List<Throwable> all = new ArrayList<>(nodes.length);
    Collections.addAll(all, nodes);
    for (Throwable node : nodes) {
      boolean drained =
          node instanceof FailedTaskException
              || node instanceof ExecutionException
              || node instanceof InterruptedException;
      if (drained && random.nextInt(3) == 0) {
        IOException carried = new IOException("carried-" + trial + "-" + all.size());
        node.addSuppressed(carried);
        all.add(carried);
      }
    }
    if (random.nextBoolean()) {
      IOException shared = new IOException("shared-" + trial);
      all.add(shared);
      for (int i = 0; i < 2; i++) {
        FailedTaskException carrier = new FailedTaskException(shared);
        IOException carried = new IOException("shared-carried-" + trial + "-" + i);
        carrier.addSuppressed(carried);
        root.addSuppressed(carrier);
        all.add(carrier);
        all.add(carried);
      }
    }
    return all.toArray(new Throwable[0]);
  }

  /**
   * Picks the node to unwind from. Most trials prefer a wrapper or interrupt so the traversal is
   * exercised; the rest keep whatever the last node is so the plain fast paths stay covered.
   */
  private static Throwable pickUnwindingRoot(Throwable[] nodes, int trial) {
    if (trial % 5 != 0) {
      for (int i = nodes.length - 1; i >= 0; i--) {
        if (nodes[i] instanceof FailedTaskException
            || nodes[i] instanceof ExecutionException
            || nodes[i] instanceof InterruptedException) {
          return nodes[i];
        }
      }
    }
    return nodes[nodes.length - 1];
  }

  @Test
  public void randomizedGraphProperty_unwindingAttachmentAndEscalation() {
    Random random = new Random(0x57A1D5EL);
    // How many trials exercised the shapes these properties are for; checked after the loop so
    // that a change to the generator cannot quietly reduce them to comparing empty sets.
    int escalationsThatAttached = 0;
    int escalationsThatAttachedSeveral = 0;
    int escalationsWithSeveralSurvivors = 0;
    int attachmentsThatAttached = 0;
    for (int trial = 0; trial < 200; trial++) {
      // Property 3: escalateUnwindingFailure forwards the exact source, matches the exact interrupt
      // status, and delivers exactly the surviving normalized non-IE failures, once each. A
      // delivered failure gains exactly the eligible entries its stripped wrappers carried (never
      // an IE, a cause-chain ancestor, a duplicate, or a cycle), keeping its existing entries in
      // place. No other graph node is mutated.
      Throwable[] escGraph = randomGraph(random, trial + 2000);
      Throwable escRoot = pickUnwindingRoot(escGraph, trial);
      Throwable[] escNodes = withCarriedFailures(random, escGraph, escRoot, trial + 2000);
      Throwable[][] escPreSup = new Throwable[escNodes.length][];
      for (int i = 0; i < escNodes.length; i++) {
        escPreSup[i] = escNodes[i].getSuppressed();
      }
      OracleEscalation expectedEsc = oracleEscalate(escRoot);
      List<Throwable> delivered;
      boolean escInterrupted;
      try {
        delivered = escalate(UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE, escRoot);
        escInterrupted = Thread.currentThread().isInterrupted();
      } finally {
        var _ = Thread.interrupted();
      }
      assertThat(escInterrupted).isEqualTo(expectedEsc.interrupted());
      Set<Throwable> uniqueDelivered = Sets.newIdentityHashSet();
      for (Throwable cause : delivered) {
        assertThat(cause).isNotInstanceOf(InterruptedException.class);
        assertThat(uniqueDelivered.add(cause)).isTrue();
        assertNormalized(cause, /* includeEe= */ true);
      }
      assertThat(uniqueDelivered).isEqualTo(expectedEsc.survivors());
      if (uniqueDelivered.size() > 1) {
        escalationsWithSeveralSurvivors++;
      }
      int mostAttachedToOneFailure = 0;
      for (int i = 0; i < escNodes.length; i++) {
        Throwable node = escNodes[i];
        Throwable[] pre = escPreSup[i];
        Throwable[] post = node.getSuppressed();
        assertThat(post.length).isAtLeast(pre.length);
        Set<Throwable> preSet = Sets.newIdentityHashSet();
        for (int j = 0; j < pre.length; j++) {
          assertThat(post[j]).isSameInstanceAs(pre[j]);
          preSet.add(pre[j]);
        }
        Set<Throwable> added = Sets.newIdentityHashSet();
        for (int j = pre.length; j < post.length; j++) {
          assertThat(added.add(post[j])).isTrue();
          assertThat(post[j]).isNotInstanceOf(InterruptedException.class);
          assertNormalized(post[j], /* includeEe= */ true);
        }
        Set<Throwable> expectedAdded = Sets.newIdentityHashSet();
        if (uniqueDelivered.contains(node) && !node.getMessage().startsWith("nosup-")) {
          // Reachability is checked on the final graph: an attached entry must not lead back to
          // the failure it was attached to, and a skipped one must.
          for (Throwable candidate : expectedEsc.carriedCandidates().get(node)) {
            if (!preSet.contains(candidate)
                && !oracleOnCauseChain(node, candidate)
                && !oracleReachable(candidate, node)) {
              expectedAdded.add(candidate);
            }
          }
        }
        assertThat(added).isEqualTo(expectedAdded);
        mostAttachedToOneFailure = Math.max(mostAttachedToOneFailure, added.size());
      }
      if (mostAttachedToOneFailure > 0) {
        escalationsThatAttached++;
      }
      if (mostAttachedToOneFailure > 1) {
        escalationsThatAttachedSeveral++;
      }

      // Property 4: attachUnwindingFailure targeting an in-graph stopCause (including multi-hop
      // cause chains) matches exact interrupt status, never creates cycles, never attaches IEs or
      // cause-chain ancestors, never duplicates identities, attaches all eligible non-IE failures
      // when suppression is enabled, and never mutates any other graph node.
      Throwable[] attachGraph = randomGraph(random, trial + 3000);
      Throwable attachRoot = pickUnwindingRoot(attachGraph, trial);
      Throwable[] attachNodes = withCarriedFailures(random, attachGraph, attachRoot, trial + 3000);
      int stopIdx = random.nextInt(attachNodes.length);
      Throwable stopCause = attachNodes[stopIdx];
      OracleUnwindingResult expectedAttach = oracleTraverseUnwinding(attachRoot, stopCause);
      IdentityHashMap<Throwable, Integer> preCounts = identityCounts(stopCause.getSuppressed());
      Set<Throwable> expectedNewAttachments = Sets.newIdentityHashSet();
      for (Throwable candidate : expectedAttach.nonInterruptFailures()) {
        if (!preCounts.containsKey(candidate)
            && !oracleOnCauseChain(stopCause, candidate)
            && !oracleReachable(candidate, stopCause)) {
          expectedNewAttachments.add(candidate);
        }
      }
      Throwable[][] otherPreSup = new Throwable[attachNodes.length][];
      for (int i = 0; i < attachNodes.length; i++) {
        if (i != stopIdx) {
          otherPreSup[i] = attachNodes[i].getSuppressed();
        }
      }
      boolean attachInterrupted;
      try {
        Exceptions.attachUnwindingFailure(stopCause, attachRoot);
        attachInterrupted = Thread.currentThread().isInterrupted();
      } finally {
        var _ = Thread.interrupted();
      }
      assertThat(attachInterrupted).isEqualTo(expectedAttach.interrupted());
      IdentityHashMap<Throwable, Integer> postCounts = identityCounts(stopCause.getSuppressed());
      Set<Throwable> actualNewAttachments = Sets.newIdentityHashSet();
      for (Map.Entry<Throwable, Integer> entry : postCounts.entrySet()) {
        Throwable sup = entry.getKey();
        int before = preCounts.getOrDefault(sup, 0);
        if (before > 0) {
          assertThat(entry.getValue()).isEqualTo(before);
        } else {
          assertThat(entry.getValue()).isEqualTo(1);
          assertThat(sup).isNotInstanceOf(InterruptedException.class);
          assertThat(oracleReachable(sup, stopCause)).isFalse();
          assertThat(oracleOnCauseChain(stopCause, sup)).isFalse();
          assertNormalized(sup, /* includeEe= */ true);
          actualNewAttachments.add(sup);
        }
      }
      if (!stopCause.getMessage().startsWith("nosup-")) {
        assertThat(actualNewAttachments).isEqualTo(expectedNewAttachments);
        if (!actualNewAttachments.isEmpty()) {
          attachmentsThatAttached++;
        }
      } else {
        assertThat(actualNewAttachments).isEmpty();
      }
      for (int i = 0; i < attachNodes.length; i++) {
        if (i != stopIdx) {
          assertThat(attachNodes[i].getSuppressed())
              .asList()
              .containsExactlyElementsIn(otherPreSup[i])
              .inOrder();
        }
      }
    }
    // With this seed the counts are 84, 70, 45 and 110 of 200. The floors are about half of that:
    // loose enough to survive small generator changes, tight enough to notice a collapse.
    assertThat(escalationsThatAttached).isAtLeast(40);
    assertThat(escalationsThatAttachedSeveral).isAtLeast(35);
    assertThat(escalationsWithSeveralSurvivors).isAtLeast(20);
    assertThat(attachmentsThatAttached).isAtLeast(55);
  }

  @Test
  public void runIsolated_isolatesActionAndLoggerFailuresAndPreservesInterrupt() {
    NullPointerException nullAction =
        assertThrows(NullPointerException.class, () -> Exceptions.runIsolated(null, failure -> {}));
    assertThat(nullAction).hasMessageThat().isEqualTo("action");
    AtomicBoolean nullLoggerActionRan = new AtomicBoolean(false);
    NullPointerException nullLogger =
        assertThrows(
            NullPointerException.class,
            () -> Exceptions.runIsolated(() -> nullLoggerActionRan.set(true), null));
    assertThat(nullLogger).hasMessageThat().isEqualTo("failureLogger");
    assertThat(nullLoggerActionRan.get()).isFalse();

    // The logger receives exactly what the action threw (RuntimeException or Error), and a normal
    // return logs nothing.
    RuntimeException actionFailure = new RuntimeException("action failure");
    AssertionError actionError = new AssertionError("action error");
    List<Throwable> logged = new ArrayList<>();
    Exceptions.runIsolated(
        () -> {
          throw actionFailure;
        },
        logged::add);
    Exceptions.runIsolated(
        () -> {
          throw actionError;
        },
        logged::add);
    Exceptions.runIsolated(() -> {}, logged::add);
    assertThat(logged).containsExactly(actionFailure, actionError).inOrder();
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    // Pre-existing interrupt is visible to action and survives an action that clears it (both on
    // normal return and throw).
    AtomicBoolean normalActionSawInterrupt = new AtomicBoolean(false);
    Thread.currentThread().interrupt();
    try {
      Exceptions.runIsolated(() -> normalActionSawInterrupt.set(Thread.interrupted()), logged::add);
      assertThat(normalActionSawInterrupt.get()).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
    assertThat(logged).hasSize(2);
    AtomicBoolean throwingActionSawInterrupt = new AtomicBoolean(false);
    Thread.currentThread().interrupt();
    try {
      Exceptions.runIsolated(
          () -> {
            throwingActionSawInterrupt.set(Thread.interrupted());
            throw new RuntimeException("clears-preexisting-interrupt");
          },
          failure -> {
            var _ = Thread.interrupted();
          });
      assertThat(throwingActionSawInterrupt.get()).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Action sets interrupt then throws; hostile logger sees it, clears it, and throws an Error.
    AtomicBoolean loggerSawActionInterrupt = new AtomicBoolean(false);
    try {
      Exceptions.runIsolated(
          () -> {
            Thread.currentThread().interrupt();
            throw new RuntimeException("set-int-then-throw");
          },
          failure -> {
            loggerSawActionInterrupt.set(Thread.interrupted());
            throw new AssertionError("hostile logger");
          });
      assertThat(loggerSawActionInterrupt.get()).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Action interrupts on a clean thread and returns normally: interrupt status remains set.
    try {
      Exceptions.runIsolated(() -> Thread.currentThread().interrupt(), logged::add);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
    assertThat(logged).hasSize(2);

    // Action throws on a clean thread; logger interrupts without throwing InterruptedException.
    try {
      Exceptions.runIsolated(
          () -> {
            throw new RuntimeException("throw");
          },
          failure -> Thread.currentThread().interrupt());
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Action throws on a clean thread; logger sneaky-throws InterruptedException.
    try {
      Exceptions.runIsolated(
          () -> {
            throw new RuntimeException("throw");
          },
          failure -> {
            throw Exceptions.sneakyThrow(new InterruptedException("logger ie"));
          });
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }

    // Action sneaky-throws InterruptedException; the logger receives the exact IE while the thread
    // is still uninterrupted, and the interrupt is restored strictly after logging.
    InterruptedException actionIe = new InterruptedException("action ie");
    List<Throwable> loggedActionIe = new ArrayList<>();
    AtomicBoolean loggerSawInterruptedOnActionIe = new AtomicBoolean(true);
    try {
      Exceptions.runIsolated(
          () -> {
            throw Exceptions.sneakyThrow(actionIe);
          },
          failure -> {
            loggedActionIe.add(failure);
            loggerSawInterruptedOnActionIe.set(Thread.currentThread().isInterrupted());
          });
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
    assertThat(loggedActionIe).containsExactly(actionIe);
    assertThat(loggerSawInterruptedOnActionIe.get()).isFalse();

    // Nothing interrupts and the logger throws a non-interruption failure: the thread stays
    // uninterrupted whether that failure is an Error or a RuntimeException.
    Exceptions.runIsolated(
        () -> {
          throw new RuntimeException("throw");
        },
        failure -> {
          throw new AssertionError("logger error");
        });
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
    Exceptions.runIsolated(
        () -> {
          throw new RuntimeException("throw");
        },
        failure -> {
          throw new IllegalStateException("logger runtime failure");
        });
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
  }

  @Test
  public void escalateUnwindingFailures_unifiesDualFailuresDeduplicatesAndDelaysInterruptRestore() {
    Environment.UnhandledExceptionHandler noOpHandler = (source, cause) -> {};

    // 0. Eager null validation on (null, null) inputs (so single-failure delegation cannot mask
    // missing checks) and on InterruptedException inputs without leaking interrupt.
    assertThat(
            assertThrows(
                NullPointerException.class,
                () ->
                    Exceptions.escalateUnwindingFailures(
                        null,
                        UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
                        null,
                        null)))
        .hasMessageThat()
        .isEqualTo("handler");
    assertThat(
            assertThrows(
                NullPointerException.class,
                () -> Exceptions.escalateUnwindingFailures(noOpHandler, null, null, null)))
        .hasMessageThat()
        .isEqualTo("source");
    InterruptedException validationIe = new InterruptedException("validation-ie");
    assertThat(
            assertThrows(
                NullPointerException.class,
                () ->
                    Exceptions.escalateUnwindingFailures(
                        null,
                        UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
                        validationIe,
                        null)))
        .hasMessageThat()
        .isEqualTo("handler");
    assertThat(
            assertThrows(
                NullPointerException.class,
                () -> Exceptions.escalateUnwindingFailures(noOpHandler, null, validationIe, null)))
        .hasMessageThat()
        .isEqualTo("source");
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    assertThat(escalatePair(UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE, null, null, null))
        .isEmpty();

    IOException onlySec = new IOException("only-secondary");
    assertThat(
            escalatePair(UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE, null, onlySec, null))
        .containsExactly(onlySec);
    assertThat(
            escalatePairAndAssertInterrupted(
                UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE,
                null,
                new InterruptedException("only-sec-ie"),
                null))
        .isEmpty();

    IOException onlyPri = new IOException("only-primary");
    assertThat(escalatePair(UnhandledSource.UNDELIVERED_STRAND_OUTCOME, onlyPri, null, null))
        .containsExactly(onlyPri);
    assertThat(
            escalatePairAndAssertInterrupted(
                UnhandledSource.UNDELIVERED_STRAND_OUTCOME,
                new InterruptedException("only-pri-ie"),
                null,
                null))
        .isEmpty();

    IOException sameInstance = new IOException("same-instance");
    assertThat(
            escalatePair(
                UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE,
                sameInstance,
                sameInstance,
                null))
        .containsExactly(sameInstance);
    assertThat(sameInstance.getSuppressed()).isEmpty();
    InterruptedException sameIe = new InterruptedException("same-ie");
    assertThat(
            escalatePairAndAssertInterrupted(
                UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE, sameIe, sameIe, null))
        .isEmpty();

    // 1. Coexisting Stage 3 + Stage 4 non-IE failures: attaches secondary onto primary, escalates
    // once with exact source.
    IOException primary1 = new IOException("stage3");
    IllegalStateException secondary1 = new IllegalStateException("stage4");
    assertThat(
            escalatePair(
                UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE, primary1, secondary1, null))
        .containsExactly(primary1);
    assertThat(primary1.getSuppressed()).asList().containsExactly(secondary1);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();

    // 1b. Nested wrapped primary (outer -> inner -> root) carrying [inner, outerSup] alongside
    // secondary preserves [outerSup, innerSup, secNormal] order by skipping already-drained
    // stripped wrappers (kills strippedWrappers -> ImmutableList.of() at alreadyDrained).
    IOException wrappedRoot = new IOException("wrapped-root");
    IllegalStateException innerSup = new IllegalStateException("inner-wrapper-sup");
    IllegalStateException outerSup = new IllegalStateException("outer-wrapper-sup");
    FailedTaskException innerWrapper = new FailedTaskException(wrappedRoot);
    innerWrapper.addSuppressed(innerSup);
    ExecutionException outerWrapper = new ExecutionException(innerWrapper);
    outerWrapper.addSuppressed(innerWrapper);
    outerWrapper.addSuppressed(outerSup);
    IllegalArgumentException secNormal = new IllegalArgumentException("sec-normal");
    ExecutionException secWrapper = new ExecutionException(secNormal);
    secWrapper.addSuppressed(outerWrapper);
    assertThat(
            escalatePair(
                UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
                outerWrapper,
                secWrapper,
                null))
        .containsExactly(wrappedRoot);
    assertThat(wrappedRoot.getSuppressed())
        .asList()
        .containsExactly(outerSup, innerSup, secNormal)
        .inOrder();

    // 1b-ii. ExecutionException wrapping an absorbed InterruptedException is unwrapped too.
    InterruptedException eeIe = new InterruptedException("ee-ie");
    IOException eeSec = new IOException("ee-sec");
    assertThat(
            escalatePairAndAssertInterrupted(
                UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE,
                new ExecutionException(eeIe),
                eeSec,
                null))
        .containsExactly(eeSec);

    // 1c. Cycle-forming secondary (pointing back to primary) is skipped cleanly.
    IOException cyclePrimary = new IOException("cycle-primary");
    RuntimeException secCycle = new RuntimeException("sec-cycle", cyclePrimary);
    assertThat(
            escalatePair(
                UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
                cyclePrimary,
                secCycle,
                null))
        .containsExactly(cyclePrimary);
    assertThat(cyclePrimary.getSuppressed()).isEmpty();

    // 2. Stage 3 non-IE + Stage 4 InterruptedException (carrying suppressed cleanup): absorbs IE,
    // attaches its suppressed cleanup onto primary, escalates primary once while thread is NOT
    // interrupted, then restores interrupt status strictly after handler returns.
    IOException primary2 = new IOException("stage3-with-restore-ie");
    InterruptedException secondaryIe = new InterruptedException("stage4-ie");
    IllegalStateException secIeCleanup = new IllegalStateException("stage4-ie-cleanup");
    secondaryIe.addSuppressed(secIeCleanup);
    List<Boolean> interruptStateDuringHandler = new ArrayList<>();
    assertThat(
            escalatePairAndAssertInterrupted(
                UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
                primary2,
                secondaryIe,
                interruptStateDuringHandler))
        .containsExactly(primary2);
    assertThat(primary2.getSuppressed()).asList().containsExactly(secIeCleanup);
    assertThat(interruptStateDuringHandler).containsExactly(false);

    // 3. Stage 3 absorbed IE (with suppressed + wrapper-suppressed) + Stage 4 non-IE: preserves
    // exact escalation order [ieSup, wrapSup, secondary3] with interrupt restored strictly after.
    InterruptedException primaryIe = new InterruptedException("stage3-ie");
    IllegalArgumentException ieSup = new IllegalArgumentException("ie-sup");
    primaryIe.addSuppressed(ieSup);
    FailedTaskException wrappedPrimaryIe = new FailedTaskException(primaryIe);
    IOException wrapSup = new IOException("wrap-sup");
    wrappedPrimaryIe.addSuppressed(wrapSup);
    IllegalStateException secondary3 = new IllegalStateException("stage4-boom");
    interruptStateDuringHandler.clear();
    assertThat(
            escalatePairAndAssertInterrupted(
                UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE,
                wrappedPrimaryIe,
                secondary3,
                interruptStateDuringHandler))
        .containsExactly(ieSup, wrapSup, secondary3)
        .inOrder();
    assertThat(interruptStateDuringHandler).containsExactly(false, false, false);

    // 4. Cross-argument identity deduplication through wrapper stripping and absorbed-IE draining.
    IOException shared = new IOException("shared");
    assertThat(
            escalatePair(
                UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
                new FailedTaskException(shared),
                shared,
                null))
        .containsExactly(shared);

    InterruptedException ieWithShared = new InterruptedException("ie-with-shared");
    ieWithShared.addSuppressed(shared);
    assertThat(
            escalatePairAndAssertInterrupted(
                UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
                ieWithShared,
                shared,
                null))
        .containsExactly(shared);

    // 4b. Absorbed-IE primary paired with distinct absorbed-IE secondary (wrapped & carrying
    // suppressed cleanup): absorbs both IEs and escalates their cleanups in order with delayed
    // interrupt restoration.
    InterruptedException dualIe1 = new InterruptedException("dual-ie-1");
    IOException dualIe1Sup = new IOException("dual-ie-1-sup");
    dualIe1.addSuppressed(dualIe1Sup);
    InterruptedException dualIe2 = new InterruptedException("dual-ie-2");
    IllegalStateException dualIe2Sup = new IllegalStateException("dual-ie-2-sup");
    dualIe2.addSuppressed(dualIe2Sup);
    interruptStateDuringHandler.clear();
    assertThat(
            escalatePairAndAssertInterrupted(
                UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE,
                dualIe1,
                new FailedTaskException(dualIe2),
                interruptStateDuringHandler))
        .containsExactly(dualIe1Sup, dualIe2Sup)
        .inOrder();
    assertThat(interruptStateDuringHandler).containsExactly(false, false);

    // 4c. Absorbed-IE primary paired with wrapped secondary carrying both a non-IE cleanup and a
    // nested InterruptedException: escalates shared root once with non-IE cleanup attached and
    // nested IE absorbed (never attached).
    IOException sharedRoot = new IOException("shared-root");
    InterruptedException iePrimaryForShared = new InterruptedException("ie-primary-shared");
    iePrimaryForShared.addSuppressed(sharedRoot);
    FailedTaskException wrappedSharedSec = new FailedTaskException(sharedRoot);
    IllegalArgumentException extraCleanup = new IllegalArgumentException("extra-cleanup");
    wrappedSharedSec.addSuppressed(extraCleanup);
    wrappedSharedSec.addSuppressed(new InterruptedException("nested-sec-ie"));
    interruptStateDuringHandler.clear();
    assertThat(
            escalatePairAndAssertInterrupted(
                UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE,
                iePrimaryForShared,
                wrappedSharedSec,
                interruptStateDuringHandler))
        .containsExactly(sharedRoot);
    assertThat(sharedRoot.getSuppressed()).asList().containsExactly(extraCleanup);
    assertThat(interruptStateDuringHandler).containsExactly(false);

    // 5. Passive hook isolation on the dual-failure slow path: a throwing handler that clears
    // Thread.interrupted() is contained per survivor so later survivors still run and both
    // absorbed-IE and pre-existing interrupts are preserved after return.
    InterruptedException isolatedIe = new InterruptedException("dual-isolated-ie");
    IOException isolatedSup1 = new IOException("dual-isolated-sup1");
    isolatedIe.addSuppressed(isolatedSup1);
    IllegalStateException isolatedSup2 = new IllegalStateException("dual-isolated-sup2");
    List<UnhandledSource> isolatedSources = new ArrayList<>();
    List<Throwable> isolatedCauses = new ArrayList<>();
    List<Boolean> isolatedSawInterrupted = new ArrayList<>();
    try {
      Exceptions.escalateUnwindingFailures(
          (source, cause) -> {
            isolatedSources.add(source);
            isolatedCauses.add(cause);
            isolatedSawInterrupted.add(Thread.currentThread().isInterrupted());
            throw new IllegalStateException("hostile-dual-handler");
          },
          UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE,
          isolatedIe,
          isolatedSup2);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
    assertThat(isolatedSources)
        .containsExactly(
            UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE,
            UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE);
    assertThat(isolatedCauses).containsExactly(isolatedSup1, isolatedSup2).inOrder();
    assertThat(isolatedSawInterrupted).containsExactly(false, false);

    IOException preIntPrimary = new IOException("dual-preint-primary");
    IllegalStateException preIntSecondary = new IllegalStateException("dual-preint-secondary");
    List<UnhandledSource> preIntSources = new ArrayList<>();
    List<Throwable> preIntCauses = new ArrayList<>();
    Thread.currentThread().interrupt();
    try {
      Exceptions.escalateUnwindingFailures(
          (source, cause) -> {
            preIntSources.add(source);
            preIntCauses.add(cause);
            var _ = Thread.interrupted();
            throw new IllegalStateException("hostile-preint-dual-handler");
          },
          UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE,
          preIntPrimary,
          preIntSecondary);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
    }
    assertThat(preIntSources).containsExactly(UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE);
    assertThat(preIntCauses).containsExactly(preIntPrimary);
    assertThat(preIntPrimary.getSuppressed()).asList().containsExactly(preIntSecondary);
  }
}
