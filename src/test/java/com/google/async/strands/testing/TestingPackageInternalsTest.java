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

package com.google.async.strands.testing;

import static com.google.async.strands.testing.StrandsAsserts.assertStrandFails;
import static com.google.common.truth.Truth.assertThat;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import com.google.async.strands.FailedTaskException;
import com.google.common.collect.ImmutableList;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class TestingPackageInternalsTest {

  @Test
  public void assertStrandFails_directHarnessError_propagatesAcrossAllExpectedTypes() {
    StrandsHarnessAssertionError harnessError =
        new StrandsHarnessAssertionError("harness timeout", null);

    for (Class<? extends Throwable> expectedType :
        ImmutableList.of(
            StrandsHarnessAssertionError.class,
            AssertionError.class,
            Throwable.class,
            IOException.class)) {
      StrandsHarnessAssertionError thrown =
          assertThrows(
              StrandsHarnessAssertionError.class,
              () ->
                  assertStrandFails(
                      expectedType,
                      () -> {
                        throw harnessError;
                      }));
      assertThat(thrown).isSameInstanceAs(harnessError);
    }
  }

  @Test
  public void assertStrandFails_wrappedHarnessError_unwrapsTransfersSuppressedAndPropagates() {
    for (Class<? extends Throwable> expectedType :
        ImmutableList.of(
            FailedTaskException.class, AssertionError.class, Throwable.class, IOException.class)) {
      StrandsHarnessAssertionError harnessError =
          new StrandsHarnessAssertionError("harness interrupted", new InterruptedException());
      IllegalStateException cleanup = new IllegalStateException("wrapper-cleanup");
      FailedTaskException wrapper = new FailedTaskException(harnessError);
      wrapper.addSuppressed(cleanup);

      StrandsHarnessAssertionError thrown =
          assertThrows(
              StrandsHarnessAssertionError.class,
              () ->
                  assertStrandFails(
                      expectedType,
                      () -> {
                        throw wrapper;
                      }));

      assertThat(thrown).isSameInstanceAs(harnessError);
      assertThat(thrown.getSuppressed()).asList().containsExactly(cleanup);
    }
  }

  @Test
  public void addSuppressedSafe_normalizesWrappedSecondaryAndPreservesCleanupWhenWrapperHitsRoot() {
    IOException primary = new IOException("primary");
    IllegalStateException cleanup = new IllegalStateException("cleanup-on-inner-wrapper");
    // Secondary is a FailedTaskException wrapping primary, carrying a suppressed cleanup failure:
    // wrapper must be stripped so cleanup is preserved flat onto primary rather than dropped.
    FailedTaskException innerWrapper = new FailedTaskException(primary);
    innerWrapper.addSuppressed(cleanup);
    ExecutionException outerWrapper = new ExecutionException(innerWrapper);
    IllegalArgumentException outerCleanup = new IllegalArgumentException("outer-cleanup");
    outerWrapper.addSuppressed(outerCleanup);

    TestingExceptions.addSuppressedSafe(primary, outerWrapper);

    assertThat(primary.getSuppressed()).asList().containsExactly(outerCleanup, cleanup).inOrder();

    // Null arguments throw NullPointerException (matching Exceptions.addSuppressedSafe), including
    // (null, null) before the primary == secondary fast path.
    assertThrows(NullPointerException.class, () -> TestingExceptions.addSuppressedSafe(null, null));
    assertThrows(
        NullPointerException.class, () -> TestingExceptions.addSuppressedSafe(null, primary));
    assertThrows(
        NullPointerException.class, () -> TestingExceptions.addSuppressedSafe(primary, null));
  }

  @Test
  public void addSuppressedSafe_skipsCauseChainAncestorsAndMultiHopReachabilityCycles() {
    // Cause-chain ancestor skip (depth 1 and depth 2).
    IOException rootCause = new IOException("root-cause");
    IllegalStateException midCause = new IllegalStateException("mid-cause", rootCause);
    RuntimeException primary = new RuntimeException("primary", midCause);

    TestingExceptions.addSuppressedSafe(primary, midCause);
    TestingExceptions.addSuppressedSafe(primary, rootCause);
    assertThat(primary.getSuppressed()).isEmpty();

    // Wrapper draining path (drainToPrimary -> causeChainOf): skips ancestors on primary's cause
    // chain even when carried as wrapper cause or wrapper suppressed exceptions.
    ExecutionException wrapperCarryingAncestors = new ExecutionException(midCause);
    wrapperCarryingAncestors.addSuppressed(rootCause);
    TestingExceptions.addSuppressedSafe(primary, wrapperCarryingAncestors);
    assertThat(primary.getSuppressed()).isEmpty();

    // Multi-hop reachability cycle via cause -> suppressed -> primary (kills isReachable -> false).
    RuntimeException hop2 = new RuntimeException("hop2");
    hop2.addSuppressed(primary);
    RuntimeException hop1 = new RuntimeException("hop1", hop2);

    TestingExceptions.addSuppressedSafe(primary, hop1);
    assertThat(primary.getSuppressed()).isEmpty();

    // Non-cyclic sibling attaches cleanly.
    RuntimeException sibling = new RuntimeException("sibling");
    TestingExceptions.addSuppressedSafe(primary, sibling);
    assertThat(primary.getSuppressed()).asList().containsExactly(sibling);
  }

  @Test
  public void addSuppressedSafe_handlesPureWrapperAndMixedWrapperCyclesWithoutDrainingRetained() {
    // Pure wrapper cycle: w1 -> w2 -> w1, with w1 carrying sup1; w1 is retained, not drained.
    RuntimeException primary = new RuntimeException("primary");
    ExecutionException w1 = new ExecutionException("w1") {};
    ExecutionException w2 = new ExecutionException("w2", w1);
    w1.initCause(w2);
    IllegalStateException w1Sup = new IllegalStateException("w1-sup");
    w1.addSuppressed(w1Sup);

    TestingExceptions.addSuppressedSafe(primary, w1);

    // w1 itself is attached (retained cycle entry), and w1Sup stays on w1 rather than drained flat.
    assertThat(primary.getSuppressed()).asList().containsExactly(w1);

    // Mixed cycle: outerW -> midW -> nonWrapper -> midW; outerW is stripped (draining outerSup),
    // while midW is retained on nonWrapper's cause chain (not drained).
    RuntimeException primary2 = new RuntimeException("primary2");
    RuntimeException nonWrapper = new RuntimeException("non-wrapper");
    ExecutionException midW = new ExecutionException("midW", nonWrapper);
    nonWrapper.initCause(midW);
    IllegalStateException midSup = new IllegalStateException("mid-sup");
    midW.addSuppressed(midSup);
    ExecutionException outerW = new ExecutionException("outerW", midW);
    IllegalArgumentException outerSup = new IllegalArgumentException("outer-sup");
    outerW.addSuppressed(outerSup);

    TestingExceptions.addSuppressedSafe(primary2, outerW);

    assertThat(primary2.getSuppressed()).asList().containsExactly(nonWrapper, outerSup).inOrder();

    // Stripped wrapper around a cycle strictly among non-wrappers: re-entered node is not in
    // strippedWrappers, so trimRetainedSuffix must exit cleanly and outerW3 is still drained.
    RuntimeException primary3 = new RuntimeException("primary3");
    RuntimeException cycleA = new RuntimeException("cycle-a");
    RuntimeException cycleB = new RuntimeException("cycle-b", cycleA);
    cycleA.initCause(cycleB);
    ExecutionException outerW3 = new ExecutionException("outerW3", cycleA);
    IllegalArgumentException outerSup3 = new IllegalArgumentException("outer-sup-3");
    outerW3.addSuppressed(outerSup3);

    TestingExceptions.addSuppressedSafe(primary3, outerW3);

    assertThat(primary3.getSuppressed()).asList().containsExactly(cycleA, outerSup3).inOrder();
  }

  @Test
  public void addSuppressedSafe_concurrentSameSecondary_deduplicatesAtomically() throws Exception {
    int threads = 4;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      for (int trial = 0; trial < 20; trial++) {
        RuntimeException primary = new RuntimeException("primary-" + trial);
        IllegalStateException shared = new IllegalStateException("shared-" + trial);
        CyclicBarrier barrier = new CyclicBarrier(threads);
        List<Future<?>> futures = new ArrayList<>(threads);
        for (int i = 0; i < threads; i++) {
          futures.add(
              pool.submit(() -> {
                try {
                  barrier.await(5, SECONDS);
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new AssertionError(e);
                } catch (BrokenBarrierException | TimeoutException e) {
                  throw new AssertionError(e);
                }
                TestingExceptions.addSuppressedSafe(primary, shared);
              }));
        }
        for (Future<?> f : futures) {
          f.get(5, SECONDS);
        }
        assertThat(primary.getSuppressed()).asList().containsExactly(shared);
      }
    } finally {
      pool.shutdownNow();
      assertThat(pool.awaitTermination(5, SECONDS)).isTrue();
    }
  }
}
