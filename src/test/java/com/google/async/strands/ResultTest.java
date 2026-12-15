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
import static org.junit.Assert.assertThrows;

import com.google.common.collect.ImmutableList;
import com.google.common.testing.EqualsTester;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.sql.SQLException;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class ResultTest {

  @Test
  public void ok_stateAndAccessors() {
    Result<Integer> result = Result.ofValue(0);

    assertThat(result.isOk()).isTrue();
    assertThat(result.isFailed()).isFalse();
    assertThat(result.value()).isEqualTo(0);
    assertThat(result.get()).isEqualTo(0);
    assertThrows(IllegalStateException.class, result::failure);
  }

  @Test
  public void ok_preservesNullValue() throws Exception {
    Result<String> result = Result.ofValue(null);

    assertThat(result.isOk()).isTrue();
    assertThat(result.isFailed()).isFalse();
    assertThat(result.value()).isNull();
    assertThat(result.get()).isNull();
    assertThat(result.getOrDefault("fallback")).isNull();

    AtomicReference<String> tappedValue = new AtomicReference<>("unset");
    assertThat(result.ifOk(tappedValue::set)).isSameInstanceAs(result);
    assertThat(tappedValue.get()).isNull();

    assertThat(result.map(v -> v == null ? "was-null" : v)).isEqualTo(Result.ofValue("was-null"));
    assertThat(result.flatMap(v -> Result.ofValue(v == null ? "flat-null" : v)))
        .isEqualTo(Result.ofValue("flat-null"));
    assertThat(result.getOrElse(ResultTest::unreachedString)).isNull();
    assertThat(result.getOrThrow(ResultTest::unreachedException)).isNull();
    String folded = result.fold(v -> v == null ? "fold-null" : v, ResultTest::unreachedString);
    assertThat(folded).isEqualTo("fold-null");
  }

  @Test
  public void failed_stateAndAccessors() {
    IllegalArgumentException runtime = new IllegalArgumentException("bad");
    Result<Integer> result = Result.ofFailure(runtime);

    assertThat(result.isOk()).isFalse();
    assertThat(result.isFailed()).isTrue();
    assertThat(result.failure()).isSameInstanceAs(runtime);

    IllegalStateException valueEx = assertThrows(IllegalStateException.class, result::value);
    assertThat(valueEx).hasCauseThat().isSameInstanceAs(runtime);

    FailedTaskException getEx = assertThrows(FailedTaskException.class, result::get);
    assertThat(getEx).hasCauseThat().isSameInstanceAs(runtime);

    IOException checked = new IOException("checked");
    assertThat(assertThrows(FailedTaskException.class, () -> Result.ofFailure(checked).get()))
        .hasCauseThat()
        .isSameInstanceAs(checked);

    AssertionError error = new AssertionError("err");
    assertThat(assertThrows(FailedTaskException.class, () -> Result.ofFailure(error).get()))
        .hasCauseThat()
        .isSameInstanceAs(error);
  }

  @Test
  public void ofFailure_andFailedConstructor_null_throwNullPointerException() {
    assertThrows(NullPointerException.class, () -> Result.ofFailure(null));
    assertThrows(NullPointerException.class, () -> new Result.Failed<>(null));
  }

  @Test
  public void equalsAndHashCode_distinguishOkAndFailedVariants() {
    IOException io1 = new IOException("one");
    IOException io2 = new IOException("two");

    new EqualsTester()
        .addEqualityGroup(Result.ofValue("a"), new Result.Ok<>("a"))
        .addEqualityGroup(Result.ofValue("b"))
        .addEqualityGroup(Result.ofValue(null), new Result.Ok<>(null))
        .addEqualityGroup(Result.ofValue(io1))
        .addEqualityGroup(Result.ofFailure(io1), new Result.Failed<>(io1))
        .addEqualityGroup(Result.ofFailure(io2))
        .testEquals();
  }

  @Test
  public void runCatching_capturesValuesAndNonInterruptedFailures() throws Exception {
    assertThat(Result.runCatching(() -> "hello")).isEqualTo(Result.ofValue("hello"));
    assertThat(Result.runCatching(() -> null)).isEqualTo(Result.ofValue(null));

    IOException ioEx = new IOException("disk");
    Result<String> checkedFailed =
        Result.runCatching(() -> {
          throw ioEx;
        });
    assertThat(checkedFailed.isFailed()).isTrue();
    assertThat(checkedFailed.failure()).isSameInstanceAs(ioEx);

    IllegalStateException runtimeEx = new IllegalStateException("boom");
    Result<String> runtimeFailed =
        Result.runCatching(() -> {
          throw runtimeEx;
        });
    assertThat(runtimeFailed.failure()).isSameInstanceAs(runtimeEx);

    AssertionError error = new AssertionError("non-interrupted-error");
    Result<String> errorFailed =
        Result.runCatching(() -> {
          throw error;
        });
    assertThat(errorFailed.failure()).isSameInstanceAs(error);
  }

  @Test
  public void runCatching_neverSwallowsInterruptedException() {
    InterruptedException ie = new InterruptedException("stop");
    assertThrowsSame(
        ie,
        () ->
            Result.runCatching(() -> {
              throw ie;
            }));
  }

  @Test
  public void runCatching_unwrapsFailedTaskExceptionAndPreservesSuppressed() throws Exception {
    IOException ioEx = new IOException("disk");
    Result<String> single =
        Result.runCatching(() -> {
          throw new FailedTaskException(ioEx);
        });
    assertThat(single.failure()).isSameInstanceAs(ioEx);
    assertThat(single.recover(IOException.class, e -> "recovered:" + e.getMessage()))
        .isEqualTo(Result.ofValue("recovered:disk"));

    // Single-layer FailedTaskException carrying a suppressed exception preserves it.
    IOException singleWithSupRoot = new IOException("single-root");
    IllegalStateException singleCleanup = new IllegalStateException("single-cleanup");
    FailedTaskException singleWithSup = new FailedTaskException(singleWithSupRoot);
    singleWithSup.addSuppressed(singleCleanup);
    Result<String> singleSupResult =
        Result.runCatching(() -> {
          throw singleWithSup;
        });
    assertThat(singleSupResult.failure()).isSameInstanceAs(singleWithSupRoot);
    assertThat(singleWithSupRoot.getSuppressed()).asList().containsExactly(singleCleanup);

    // Nested FailedTaskException with zero suppressed entries unwraps cleanly without NPE.
    IOException nestedCleanRoot = new IOException("nested-clean");
    Result<String> nestedClean =
        Result.runCatching(() -> {
          throw new FailedTaskException(new FailedTaskException(nestedCleanRoot));
        });
    assertThat(nestedClean.failure()).isSameInstanceAs(nestedCleanRoot);
    assertThat(nestedCleanRoot.getSuppressed()).isEmpty();

    // Wrapped FailedTaskException(InterruptedException) (single and nested) is captured as
    // Result.Failed(IE) rather than rethrown as caller interruption.
    InterruptedException childIe = new InterruptedException("child-interrupted");
    Result<String> wrappedIe =
        Result.runCatching(() -> {
          throw new FailedTaskException(childIe);
        });
    assertThat(wrappedIe.failure()).isSameInstanceAs(childIe);
    assertThrowsSame(childIe, () -> wrappedIe.throwIf(InterruptedException.class));

    Result<String> nestedWrappedIe =
        Result.runCatching(() -> {
          throw new FailedTaskException(new FailedTaskException(childIe));
        });
    assertThat(nestedWrappedIe.failure()).isSameInstanceAs(childIe);

    // Nested wrappers transfer suppressed entries without duplicates, self-suppression, or
    // duplicating an ancestor in root's cause chain.
    IllegalStateException deepCause = new IllegalStateException("deep-cause");
    IllegalStateException midCause = new IllegalStateException("mid-cause", deepCause);
    IllegalStateException existingSuppressed = new IllegalStateException("existing");
    IllegalStateException sharedSuppressed = new IllegalStateException("shared");
    IllegalStateException innerSuppressed = new IllegalStateException("inner");
    IllegalStateException outerSuppressed = new IllegalStateException("outer");
    IOException root = new IOException("root", midCause);
    root.addSuppressed(existingSuppressed);
    FailedTaskException inner = new FailedTaskException(root);
    inner.addSuppressed(innerSuppressed);
    inner.addSuppressed(existingSuppressed);
    inner.addSuppressed(sharedSuppressed);
    FailedTaskException outer = new FailedTaskException(inner);
    outer.addSuppressed(outerSuppressed);
    outer.addSuppressed(sharedSuppressed);
    outer.addSuppressed(deepCause);
    outer.addSuppressed(root);

    Result<String> nested =
        Result.runCatching(() -> {
          throw outer;
        });
    assertThat(nested.failure()).isSameInstanceAs(root);
    assertThat(root.getSuppressed())
        .asList()
        .containsExactly(existingSuppressed, outerSuppressed, sharedSuppressed, innerSuppressed)
        .inOrder();
  }

  @Test
  public void runCatching_normalizesSuppressedWrappersAndPreventsCycles() throws Exception {
    // 1. try-with-resources: FTE(primary) suppressing FTE(cleanup) unwraps cleanup and transfers
    //    wrapper-carried cleanupExtra flat onto primary without mutating cleanup.
    IOException primary = new IOException("primary");
    IOException cleanup = new IOException("cleanup");
    IllegalStateException cleanupExtra = new IllegalStateException("cleanup-extra");
    FailedTaskException fteCleanup = new FailedTaskException(cleanup);
    fteCleanup.addSuppressed(cleanupExtra);
    FailedTaskException ftePrimary = new FailedTaskException(primary);
    ftePrimary.addSuppressed(fteCleanup);

    Result<String> twr =
        Result.runCatching(() -> {
          throw ftePrimary;
        });
    assertThat(twr.failure()).isSameInstanceAs(primary);
    assertThat(primary.getSuppressed()).asList().containsExactly(cleanup, cleanupExtra).inOrder();
    assertThat(cleanup.getSuppressed()).isEmpty();

    // 2. Same underlying failure wrapped twice: FTE(same) suppressing FTE(same, suppressed=[extra])
    //    avoids self-wrapping cycle while transferring extra onto same.
    IOException same = new IOException("same");
    IllegalStateException extra = new IllegalStateException("extra");
    FailedTaskException dupWrapper = new FailedTaskException(same);
    dupWrapper.addSuppressed(extra);
    FailedTaskException outerSame = new FailedTaskException(same);
    outerSame.addSuppressed(dupWrapper);

    Result<String> sameResult =
        Result.runCatching(() -> {
          throw outerSame;
        });
    assertThat(sameResult.failure()).isSameInstanceAs(same);
    assertThat(same.getSuppressed()).asList().containsExactly(extra);

    // 3. Stripped-wrapper suppression cycles (outer suppressing inner, inner suppressing outer).
    IOException cycleRoot = new IOException("cycle-root");
    FailedTaskException innerCycle = new FailedTaskException(cycleRoot);
    FailedTaskException outerCycle = new FailedTaskException(innerCycle);
    outerCycle.addSuppressed(innerCycle);
    innerCycle.addSuppressed(outerCycle);

    Result<String> cycleResult =
        Result.runCatching(() -> {
          throw outerCycle;
        });
    assertThat(cycleResult.failure()).isSameInstanceAs(cycleRoot);
    assertThat(cycleRoot.getSuppressed()).isEmpty();

    // 4. Mutual suppressed cycle between two sibling wrappers terminates without cycle.
    IOException ioA = new IOException("a");
    IOException ioB = new IOException("b");
    FailedTaskException fteA = new FailedTaskException(ioA);
    FailedTaskException fteB = new FailedTaskException(ioB);
    fteA.addSuppressed(fteB);
    fteB.addSuppressed(fteA);

    Result<String> mutualResult =
        Result.runCatching(() -> {
          throw fteA;
        });
    assertThat(mutualResult.failure()).isSameInstanceAs(ioA);
    assertThat(ioA.getSuppressed()).asList().containsExactly(ioB);
    assertThat(ioB.getSuppressed()).isEmpty();

    // 5. Shared diamond suppressed wrapper resolves to its unwrapped causes flat on the root
    //    without mutating intermediate exceptions.
    IOException diamondRoot = new IOException("diamond-root");
    IOException branchCause = new IOException("branch");
    IOException leafCause = new IOException("leaf");
    FailedTaskException sharedLeaf = new FailedTaskException(leafCause);
    FailedTaskException branch = new FailedTaskException(branchCause);
    branch.addSuppressed(sharedLeaf);
    FailedTaskException diamondOuter = new FailedTaskException(diamondRoot);
    diamondOuter.addSuppressed(branch);
    diamondOuter.addSuppressed(sharedLeaf);

    Result<String> diamondResult =
        Result.runCatching(() -> {
          throw diamondOuter;
        });
    assertThat(diamondResult.failure()).isSameInstanceAs(diamondRoot);
    assertThat(diamondRoot.getSuppressed())
        .asList()
        .containsExactly(branchCause, leafCause)
        .inOrder();
    assertThat(branchCause.getSuppressed()).isEmpty();

    // 6. Suppressed wrapper whose cause chain enters an in-progress stripped wrapper resolves to
    //    the underlying cause without leaking the stripped wrapper or dropping its suppressed.
    IOException inProgRoot = new IOException("in-prog-root");
    FailedTaskException inProgInner = new FailedTaskException(inProgRoot);
    FailedTaskException inProgSide = new FailedTaskException(inProgInner);
    IllegalStateException inProgCleanup = new IllegalStateException("in-prog-cleanup");
    inProgSide.addSuppressed(inProgCleanup);
    inProgInner.addSuppressed(inProgSide);

    Result<String> inProgResult =
        Result.runCatching(() -> {
          throw inProgInner;
        });
    assertThat(inProgResult.failure()).isSameInstanceAs(inProgRoot);
    assertThat(inProgRoot.getSuppressed()).asList().containsExactly(inProgCleanup);

    // 7. Distinct wrappers around mutually suppressing underlying causes avoid ioA <-> ioB cycle
    //    while preserving suppressed entries on the inner duplicate wrapper flat on the root.
    IOException distinctA = new IOException("distinct-a");
    IOException distinctB = new IOException("distinct-b");
    IllegalStateException distinctExtra = new IllegalStateException("distinct-extra");
    FailedTaskException wrapA1 = new FailedTaskException(distinctA);
    FailedTaskException wrapB = new FailedTaskException(distinctB);
    FailedTaskException wrapA2 = new FailedTaskException(distinctA);
    wrapA2.addSuppressed(distinctExtra);
    wrapB.addSuppressed(wrapA2);
    wrapA1.addSuppressed(wrapB);

    Result<String> distinctResult =
        Result.runCatching(() -> {
          throw wrapA1;
        });
    assertThat(distinctResult.failure()).isSameInstanceAs(distinctA);
    assertThat(distinctA.getSuppressed())
        .asList()
        .containsExactly(distinctB, distinctExtra)
        .inOrder();
    assertThat(distinctB.getSuppressed()).isEmpty();

    // 8. Pre-existing reachability paths (direct cause, direct suppressed, multi-hop mixed
    //    cause/suppressed) do not form cycles, while pre-existing cycles in non-reaching
    //    subgraphs terminate cleanly and still attach.
    IOException reachRoot = new IOException("reach-root");
    IllegalStateException directCauseCycle = new IllegalStateException("wraps-root", reachRoot);
    IllegalStateException directSupCycle = new IllegalStateException("sup-root");
    directSupCycle.addSuppressed(reachRoot);
    IllegalStateException multiHopMidCause = new IllegalStateException("mid-cause", reachRoot);
    IllegalStateException multiHopSupToCause = new IllegalStateException("sup-to-cause");
    multiHopSupToCause.addSuppressed(multiHopMidCause);
    IllegalStateException multiHopMidSup = new IllegalStateException("mid-sup");
    multiHopMidSup.addSuppressed(reachRoot);
    IllegalStateException multiHopCauseToSup =
        new IllegalStateException("cause-to-sup", multiHopMidSup);
    IllegalStateException unrelatedCyc1 = new IllegalStateException("cyc-1");
    IllegalStateException unrelatedCyc2 = new IllegalStateException("cyc-2");
    unrelatedCyc1.addSuppressed(unrelatedCyc2);
    unrelatedCyc2.addSuppressed(unrelatedCyc1);
    FailedTaskException reachFte = new FailedTaskException(reachRoot);
    reachFte.addSuppressed(directCauseCycle);
    reachFte.addSuppressed(directSupCycle);
    reachFte.addSuppressed(multiHopSupToCause);
    reachFte.addSuppressed(multiHopCauseToSup);
    reachFte.addSuppressed(unrelatedCyc1);

    Result<String> reachResult =
        Result.runCatching(() -> {
          throw reachFte;
        });
    assertThat(reachResult.failure()).isSameInstanceAs(reachRoot);
    assertThat(reachRoot.getSuppressed()).asList().containsExactly(unrelatedCyc1);

    // 9. Nested suppressed wrapper carrying an entry that transitively reaches the outer root
    //    skips the cyclic entry while preserving unrelated cleanup flat on the root.
    IOException outerPrimary = new IOException("outer-primary");
    IOException innerSibling = new IOException("inner-sibling");
    IllegalStateException wrapsOuter = new IllegalStateException("wraps-outer", outerPrimary);
    IllegalStateException siblingCleanup = new IllegalStateException("sibling-cleanup");
    FailedTaskException fteSibling = new FailedTaskException(innerSibling);
    fteSibling.addSuppressed(wrapsOuter);
    fteSibling.addSuppressed(siblingCleanup);
    FailedTaskException fteOuterPrimary = new FailedTaskException(outerPrimary);
    fteOuterPrimary.addSuppressed(fteSibling);

    Result<String> outerResult =
        Result.runCatching(() -> {
          throw fteOuterPrimary;
        });
    assertThat(outerResult.failure()).isSameInstanceAs(outerPrimary);
    assertThat(outerPrimary.getSuppressed())
        .asList()
        .containsExactly(innerSibling, siblingCleanup)
        .inOrder();
    assertThat(innerSibling.getSuppressed()).isEmpty();

    // 10. Result.runCatching strips only FailedTaskException, leaving ExecutionException intact
    //     both as direct/wrapped primary causes and as suppressed entries on stripped wrappers.
    IOException eeCause = new IOException("ee-cause");
    ExecutionException directEe = new ExecutionException(eeCause);
    Result<String> directEeResult =
        Result.runCatching(() -> {
          throw directEe;
        });
    assertThat(directEeResult.failure()).isSameInstanceAs(directEe);

    Result<String> wrappedEeResult =
        Result.runCatching(() -> {
          throw new FailedTaskException(directEe);
        });
    assertThat(wrappedEeResult.failure()).isSameInstanceAs(directEe);

    IOException supEeRoot = new IOException("sup-ee-root");
    ExecutionException suppressedEe = new ExecutionException(new IOException("sup-ee-cause"));
    FailedTaskException fteWithSupEe = new FailedTaskException(supEeRoot);
    fteWithSupEe.addSuppressed(suppressedEe);
    Result<String> supEeResult =
        Result.runCatching(() -> {
          throw fteWithSupEe;
        });
    assertThat(supEeResult.failure()).isSameInstanceAs(supEeRoot);
    assertThat(supEeRoot.getSuppressed()).asList().containsExactly(suppressedEe);
  }

  @Test
  public void ifOkAndIfFailed_chainableTaps() {
    AtomicInteger okVal = new AtomicInteger();
    AtomicReference<Throwable> failVal = new AtomicReference<>();

    Result<Integer> ok = Result.ofValue(7);
    assertThat(ok.ifOk(okVal::set).ifFailed(failVal::set)).isSameInstanceAs(ok);
    assertThat(okVal.get()).isEqualTo(7);
    assertThat(failVal.get()).isNull();

    IllegalStateException err = new IllegalStateException("err");
    Result<Integer> failed = Result.ofFailure(err);
    assertThat(failed.ifOk(_ -> okVal.set(99)).ifFailed(failVal::set)).isSameInstanceAs(failed);
    assertThat(okVal.get()).isEqualTo(7);
    assertThat(failVal.get()).isSameInstanceAs(err);
  }

  @Test
  public void mapAndFlatMap_transformOkAndPreserveFailed() throws Exception {
    Result<Integer> ok = Result.ofValue(3);
    assertThat(ok.map(v -> "n=" + v)).isEqualTo(Result.ofValue("n=3"));
    assertThat(ok.flatMap(v -> Result.ofValue(v * 2))).isEqualTo(Result.ofValue(6));

    IOException err = new IOException("fail");
    assertThat(ok.flatMap(_ -> Result.ofFailure(err)).failure()).isSameInstanceAs(err);

    Result<Integer> failed = Result.ofFailure(err);
    assertThat(failed.map(ResultTest::unreachedString)).isSameInstanceAs(failed);
    assertThat(failed.flatMap(ResultTest::unreachedResult)).isSameInstanceAs(failed);
  }

  @Test
  public void recover_allThreeFilterForms() throws Exception {
    FileNotFoundException io = new FileNotFoundException("io-msg");
    Result<String> failed = Result.ofFailure(io);

    assertThat(failed.recover(t -> "any:" + t.getMessage()))
        .isEqualTo(Result.ofValue("any:io-msg"));
    assertThat(failed.recover(IOException.class, e -> "io:" + e.getMessage()))
        .isEqualTo(Result.ofValue("io:io-msg"));
    assertThat(failed.recover(IllegalArgumentException.class, ResultTest::unreachedString))
        .isSameInstanceAs(failed);
    assertThat(
            failed.recover(
                t -> Objects.equals(t.getMessage(), "io-msg"), t -> "pred:" + t.getMessage()))
        .isEqualTo(Result.ofValue("pred:io-msg"));
    assertThat(failed.recover(_ -> false, ResultTest::unreachedString)).isSameInstanceAs(failed);

    Result<String> ok = Result.ofValue("good");
    assertThat(ok.recover(ResultTest::unreachedString)).isSameInstanceAs(ok);
    assertThat(ok.recover(IOException.class, ResultTest::unreachedString)).isSameInstanceAs(ok);
    assertThat(ok.recover(ResultTest::unreachedPredicate, ResultTest::unreachedString))
        .isSameInstanceAs(ok);
  }

  @Test
  public void flatRecover_allThreeFilterForms() throws Exception {
    FileNotFoundException io = new FileNotFoundException("io-msg");
    RuntimeException secondary = new RuntimeException("secondary");
    Result<String> failed = Result.ofFailure(io);

    // 1-arg: returns both Ok and Failed.
    assertThat(failed.flatRecover(t -> Result.ofValue("any:" + t.getMessage())))
        .isEqualTo(Result.ofValue("any:io-msg"));
    assertThat(failed.flatRecover(_ -> Result.ofFailure(secondary)).failure())
        .isSameInstanceAs(secondary);

    // Class<E>: returns both Ok and Failed; non-matching skips callback.
    assertThat(failed.flatRecover(IOException.class, e -> Result.ofValue("io:" + e.getMessage())))
        .isEqualTo(Result.ofValue("io:io-msg"));
    assertThat(
            failed
                .flatRecover(
                    IOException.class,
                    e -> {
                      assertThat(e).isSameInstanceAs(io);
                      return Result.ofFailure(secondary);
                    })
                .failure())
        .isSameInstanceAs(secondary);
    assertThat(failed.flatRecover(IllegalArgumentException.class, ResultTest::unreachedResult))
        .isSameInstanceAs(failed);

    // Predicate: returns both Ok and Failed; non-matching skips callback.
    assertThat(
            failed.flatRecover(
                Predicate.isEqual(io),
                t -> {
                  assertThat(t).isSameInstanceAs(io);
                  return Result.ofValue("pred:" + t.getMessage());
                }))
        .isEqualTo(Result.ofValue("pred:io-msg"));
    assertThat(
            failed.flatRecover(Predicate.isEqual(io), _ -> Result.ofFailure(secondary)).failure())
        .isSameInstanceAs(secondary);
    assertThat(failed.flatRecover(_ -> false, ResultTest::unreachedResult))
        .isSameInstanceAs(failed);

    Result<String> ok = Result.ofValue("ok");
    assertThat(ok.flatRecover(ResultTest::unreachedResult)).isSameInstanceAs(ok);
    assertThat(ok.flatRecover(IOException.class, ResultTest::unreachedResult)).isSameInstanceAs(ok);
    assertThat(ok.flatRecover(ResultTest::unreachedPredicate, ResultTest::unreachedResult))
        .isSameInstanceAs(ok);
  }

  @Test
  public void throwIf_allThreeForms() throws Exception {
    FileNotFoundException io = new FileNotFoundException("io-msg");
    Result<String> failed = Result.ofFailure(io);

    // 1-arg typed rethrow (subclass match)
    assertThrowsSame(io, () -> failed.throwIf(IOException.class));
    assertThat(failed.throwIf(IllegalArgumentException.class)).isSameInstanceAs(failed);

    // 2-arg typed translate (subclass match + checked exception X)
    IOException translated =
        assertThrows(
            IOException.class,
            () ->
                failed.throwIf(
                    IOException.class, e -> new IOException("wrapped:" + e.getMessage(), e)));
    assertThat(translated).hasMessageThat().isEqualTo("wrapped:io-msg");
    assertThat(translated).hasCauseThat().isSameInstanceAs(io);
    assertThat(failed.throwIf(IllegalArgumentException.class, ResultTest::unreachedException))
        .isSameInstanceAs(failed);

    // Predicate translate (checked exception X + exact failure passed)
    Predicate<Throwable> matchesIo = Predicate.isEqual(io);
    IOException predThrown =
        assertThrows(
            IOException.class,
            () -> failed.throwIf(matchesIo, t -> new IOException("pred:" + t.getMessage(), t)));
    assertThat(predThrown).hasMessageThat().isEqualTo("pred:io-msg");
    assertThat(predThrown).hasCauseThat().isSameInstanceAs(io);
    assertThat(failed.throwIf(_ -> false, ResultTest::unreachedException)).isSameInstanceAs(failed);

    // Ok passes through all forms without running callbacks or predicates
    Result<String> ok = Result.ofValue("fine");
    assertThat(ok.throwIf(IOException.class)).isSameInstanceAs(ok);
    assertThat(ok.throwIf(IOException.class, ResultTest::unreachedException)).isSameInstanceAs(ok);
    assertThat(ok.throwIf(ResultTest::unreachedPredicate, ResultTest::unreachedException))
        .isSameInstanceAs(ok);
  }

  @Test
  public void terminalUnwrappers_getOrDefault_getOrElse_getOrThrow_fold() throws Exception {
    Result<String> ok = Result.ofValue("val");
    IOException io = new IOException("boom");
    Result<String> failed = Result.ofFailure(io);

    assertThat(ok.getOrDefault("def")).isEqualTo("val");
    assertThat(failed.getOrDefault("def")).isEqualTo("def");

    assertThat(ok.getOrElse(ResultTest::unreachedString)).isEqualTo("val");
    assertThat(failed.getOrElse(t -> "else:" + t.getMessage())).isEqualTo("else:boom");

    assertThat(ok.getOrThrow(ResultTest::unreachedException)).isEqualTo("val");
    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class, () -> failed.getOrThrow(IllegalStateException::new));
    assertThat(thrown).hasCauseThat().isSameInstanceAs(io);
    IOException checkedThrown =
        assertThrows(
            IOException.class, () -> failed.getOrThrow(t -> new IOException("checked", t)));
    assertThat(checkedThrown).hasCauseThat().isSameInstanceAs(io);

    String okFolded = ok.fold(s -> "ok:" + s, ResultTest::unreachedString);
    String failedFolded = failed.fold(ResultTest::unreachedString, t -> "fail:" + t.getMessage());
    assertThat(okFolded).isEqualTo("ok:val");
    assertThat(failedFolded).isEqualTo("fail:boom");

    // Distinct checked exception type parameters X and Y in a single fold call.
    IOException ioBoom = new IOException("fold-ok-boom");
    SQLException sqlBoom = new SQLException("fold-fail-boom");
    Transform<String, String, IOException> okThrowsIo =
        _ -> {
          throw ioBoom;
        };
    Transform<Throwable, String, SQLException> failThrowsSql =
        _ -> {
          throw sqlBoom;
        };
    assertThrowsSame(ioBoom, () -> ok.fold(okThrowsIo, failThrowsSql));
    assertThrowsSame(sqlBoom, () -> failed.fold(okThrowsIo, failThrowsSql));
  }

  @Test
  public void pecsCompliance() throws Exception {
    Result<Integer> intOk = Result.ofValue(1);
    AtomicReference<Number> captured = new AtomicReference<>();
    Consumer<Number> action = captured::set;

    intOk.ifOk(action);
    assertThat(captured.get()).isEqualTo(1);

    Transform<Number, String, Exception> mapTransform = n -> "number " + n;
    assertThat(intOk.map(mapTransform).value()).isEqualTo("number 1");

    // Covariant Result<? extends R> widening in flatMap and flatRecover.
    Transform<Number, Result<Integer>, Exception> flatMapTransform =
        n -> Result.ofValue(n.intValue() + 10);
    Result<Number> widenedFlatMap = intOk.flatMap(flatMapTransform);
    assertThat(widenedFlatMap.value()).isEqualTo(11);

    Result<Number> failedNumber = Result.ofFailure(new IOException("num-fail"));
    Transform<Throwable, Result<Integer>, Exception> flatRecoverTransform = _ -> Result.ofValue(42);
    Result<Number> widenedRecover = failedNumber.flatRecover(flatRecoverTransform);
    assertThat(widenedRecover.value()).isEqualTo(42);
    assertThat(
            failedNumber
                .flatRecover(IOException.class, (IOException _) -> Result.ofValue(7))
                .value())
        .isEqualTo(7);
    assertThat(failedNumber.flatRecover(_ -> true, flatRecoverTransform).value()).isEqualTo(42);
  }

  @Test
  public void nullCallbackReturns_throwNullPointerException() {
    Result<String> ok = Result.ofValue("val");
    Result<String> failed = Result.ofFailure(new IOException("boom"));

    assertThat(assertThrows(NullPointerException.class, () -> ok.flatMap(_ -> null)))
        .hasMessageThat()
        .contains("transform returned null");
    assertThat(assertThrows(NullPointerException.class, () -> failed.flatRecover(_ -> null)))
        .hasMessageThat()
        .contains("recovery returned null");
    assertThat(
            assertThrows(
                NullPointerException.class, () -> failed.flatRecover(IOException.class, _ -> null)))
        .hasMessageThat()
        .contains("recovery returned null");
    assertThat(
            assertThrows(
                NullPointerException.class, () -> failed.flatRecover(_ -> true, _ -> null)))
        .hasMessageThat()
        .contains("recovery returned null");
    assertThat(
            assertThrows(
                NullPointerException.class, () -> failed.throwIf(IOException.class, _ -> null)))
        .hasMessageThat()
        .contains("exceptionTransform returned null");
    assertThat(assertThrows(NullPointerException.class, () -> failed.throwIf(_ -> true, _ -> null)))
        .hasMessageThat()
        .contains("exceptionTransform returned null");
    assertThat(assertThrows(NullPointerException.class, () -> failed.getOrThrow(_ -> null)))
        .hasMessageThat()
        .contains("exceptionTransform returned null");
  }

  @Test
  public void callbacks_propagateThrownExceptionsDirectlyWithoutCapturing() {
    Result<String> ok = Result.ofValue("val");
    Result<String> failed = Result.ofFailure(new IOException("original"));
    IOException checkedBoom = new IOException("callback-checked");
    IllegalStateException uncheckedBoom = new IllegalStateException("callback-unchecked");

    Transform<Object, String, IOException> throwChecked =
        _ -> {
          throw checkedBoom;
        };
    Transform<Object, Result<String>, IOException> throwCheckedResult =
        _ -> {
          throw checkedBoom;
        };
    Transform<Object, String, RuntimeException> throwUnchecked =
        _ -> {
          throw uncheckedBoom;
        };
    Transform<Object, Result<String>, RuntimeException> throwUncheckedResult =
        _ -> {
          throw uncheckedBoom;
        };
    Predicate<Throwable> throwPredicate =
        _ -> {
          throw uncheckedBoom;
        };
    Function<Throwable, RuntimeException> throwFunction =
        _ -> {
          throw uncheckedBoom;
        };

    assertThrowsSame(
        uncheckedBoom,
        () ->
            ok.ifOk(_ -> {
              throw uncheckedBoom;
            }));
    assertThrowsSame(
        uncheckedBoom,
        () ->
            failed.ifFailed(_ -> {
              throw uncheckedBoom;
            }));

    assertThrowsSame(checkedBoom, () -> ok.map(throwChecked));
    assertThrowsSame(uncheckedBoom, () -> ok.map(throwUnchecked));
    assertThrowsSame(checkedBoom, () -> ok.flatMap(throwCheckedResult));
    assertThrowsSame(uncheckedBoom, () -> ok.flatMap(throwUncheckedResult));

    assertThrowsSame(checkedBoom, () -> failed.recover(throwChecked));
    assertThrowsSame(checkedBoom, () -> failed.recover(IOException.class, throwChecked));
    assertThrowsSame(checkedBoom, () -> failed.recover(_ -> true, throwChecked));
    assertThrowsSame(uncheckedBoom, () -> failed.recover(throwPredicate, _ -> "unused"));

    assertThrowsSame(checkedBoom, () -> failed.flatRecover(throwCheckedResult));
    assertThrowsSame(checkedBoom, () -> failed.flatRecover(IOException.class, throwCheckedResult));
    assertThrowsSame(checkedBoom, () -> failed.flatRecover(_ -> true, throwCheckedResult));
    assertThrowsSame(uncheckedBoom, () -> failed.flatRecover(throwPredicate, _ -> ok));

    assertThrowsSame(uncheckedBoom, () -> failed.throwIf(IOException.class, throwFunction));
    assertThrowsSame(
        uncheckedBoom, () -> failed.throwIf(throwPredicate, _ -> new RuntimeException("unused")));
    assertThrowsSame(uncheckedBoom, () -> failed.throwIf(_ -> true, throwFunction));

    assertThrowsSame(checkedBoom, () -> failed.getOrElse(throwChecked));
    assertThrowsSame(uncheckedBoom, () -> failed.getOrThrow(throwFunction));

    assertThrowsSame(checkedBoom, () -> ok.fold(throwChecked, _ -> "unused"));
    assertThrowsSame(checkedBoom, () -> failed.fold(_ -> "unused", throwChecked));
  }

  @Test
  public void nullArguments_throwNullPointerExceptionEagerlyOnBothBranches() {
    Result<String> ok = Result.ofValue("val");
    Result<String> failed = Result.ofFailure(new IOException("boom"));

    assertThrows(NullPointerException.class, () -> Result.runCatching(null));

    for (Result<String> r : ImmutableList.of(ok, failed)) {
      assertThrows(NullPointerException.class, () -> r.ifOk(null));
      assertThrows(NullPointerException.class, () -> r.ifFailed(null));
      assertThrows(NullPointerException.class, () -> r.map(null));
      assertThrows(NullPointerException.class, () -> r.flatMap(null));

      assertThrows(NullPointerException.class, () -> r.recover(null));
      assertThrows(
          NullPointerException.class, () -> r.recover((Class<IOException>) null, _ -> "unused"));
      assertThrows(NullPointerException.class, () -> r.recover(IOException.class, null));
      assertThrows(
          NullPointerException.class, () -> r.recover(IllegalArgumentException.class, null));
      assertThrows(
          NullPointerException.class, () -> r.recover((Predicate<Throwable>) null, _ -> "unused"));
      assertThrows(NullPointerException.class, () -> r.recover(_ -> true, null));
      assertThrows(NullPointerException.class, () -> r.recover(_ -> false, null));
      assertThrows(
          NullPointerException.class, () -> r.recover(ResultTest::unreachedPredicate, null));

      assertThrows(NullPointerException.class, () -> r.flatRecover(null));
      assertThrows(
          NullPointerException.class, () -> r.flatRecover((Class<IOException>) null, _ -> ok));
      assertThrows(NullPointerException.class, () -> r.flatRecover(IOException.class, null));
      assertThrows(
          NullPointerException.class, () -> r.flatRecover(IllegalArgumentException.class, null));
      assertThrows(
          NullPointerException.class, () -> r.flatRecover((Predicate<Throwable>) null, _ -> ok));
      assertThrows(NullPointerException.class, () -> r.flatRecover(_ -> true, null));
      assertThrows(NullPointerException.class, () -> r.flatRecover(_ -> false, null));
      assertThrows(
          NullPointerException.class, () -> r.flatRecover(ResultTest::unreachedPredicate, null));

      assertThrows(NullPointerException.class, () -> r.throwIf(null));
      assertThrows(
          NullPointerException.class,
          () -> r.throwIf((Class<IOException>) null, _ -> new IllegalStateException()));
      assertThrows(NullPointerException.class, () -> r.throwIf(IOException.class, null));
      assertThrows(
          NullPointerException.class, () -> r.throwIf(IllegalArgumentException.class, null));
      assertThrows(
          NullPointerException.class,
          () -> r.throwIf((Predicate<Throwable>) null, _ -> new IllegalStateException()));
      assertThrows(NullPointerException.class, () -> r.throwIf(_ -> true, null));
      assertThrows(NullPointerException.class, () -> r.throwIf(_ -> false, null));
      assertThrows(
          NullPointerException.class, () -> r.throwIf(ResultTest::unreachedPredicate, null));

      assertThrows(NullPointerException.class, () -> r.getOrElse(null));
      assertThrows(NullPointerException.class, () -> r.getOrThrow(null));

      assertThrows(NullPointerException.class, () -> r.fold(null, ResultTest::unreachedString));
      assertThrows(NullPointerException.class, () -> r.fold(ResultTest::unreachedString, null));
    }
  }

  @Test
  public void nullableOutputs_andFailedTaskExceptionIdempotency() throws Exception {
    Result<String> ok = Result.ofValue("val");
    Result<String> failed = Result.ofFailure(new IOException("boom"));

    assertThat(ok.map(_ -> null)).isEqualTo(Result.ofValue(null));
    assertThat(ok.flatMap(_ -> Result.ofValue(null))).isEqualTo(Result.ofValue(null));

    assertThat(failed.recover(_ -> null)).isEqualTo(Result.ofValue(null));
    assertThat(failed.recover(IOException.class, _ -> null)).isEqualTo(Result.ofValue(null));
    assertThat(failed.recover(_ -> true, _ -> null)).isEqualTo(Result.ofValue(null));
    assertThat(failed.flatRecover(_ -> Result.ofValue(null))).isEqualTo(Result.ofValue(null));

    assertThat(failed.getOrDefault(null)).isNull();
    assertThat(failed.getOrElse(_ -> null)).isNull();
    String okFoldedNull = ok.fold(_ -> null, _ -> "unused");
    String failedFoldedNull = failed.fold(_ -> "unused", _ -> null);
    assertThat(okFoldedNull).isNull();
    assertThat(failedFoldedNull).isNull();

    FailedTaskException existingFte = new FailedTaskException(new IOException("wrapped-once"));
    assertThrowsSame(existingFte, () -> Result.ofFailure(existingFte).get());
  }

  @Test
  public void failed_asWrappedException_wrapsIdempotentlyAndWorksInSwitch() {
    IOException checked = new IOException("io");
    assertThat(new Result.Failed<String>(checked).asWrappedException())
        .hasCauseThat()
        .isSameInstanceAs(checked);

    IllegalArgumentException unchecked = new IllegalArgumentException("bad");
    assertThat(new Result.Failed<String>(unchecked).asWrappedException())
        .hasCauseThat()
        .isSameInstanceAs(unchecked);

    AssertionError error = new AssertionError("err");
    assertThat(new Result.Failed<String>(error).asWrappedException())
        .hasCauseThat()
        .isSameInstanceAs(error);

    FailedTaskException existing = new FailedTaskException(checked);
    assertThat(new Result.Failed<String>(existing).asWrappedException()).isSameInstanceAs(existing);

    Result<String> result = Result.ofFailure(checked);
    FailedTaskException thrown =
        assertThrows(FailedTaskException.class, () -> unwrapViaSwitch(result));
    assertThat(thrown).hasCauseThat().isSameInstanceAs(checked);
    assertThat(unwrapViaSwitch(Result.ofValue("ok"))).isTrue();
  }

  private static String unreachedString(Object unused) {
    throw new AssertionError("should not run");
  }

  private static Result<String> unreachedResult(Object unused) {
    throw new AssertionError("should not run");
  }

  private static RuntimeException unreachedException(Object unused) {
    throw new AssertionError("should not run");
  }

  private static boolean unreachedPredicate(Object unused) {
    throw new AssertionError("predicate should not run");
  }

  private static void assertThrowsSame(Throwable expected, ThrowingRunnable action) {
    Throwable thrown = assertThrows(expected.getClass(), action);
    assertThat(thrown).isSameInstanceAs(expected);
  }

  private static boolean unwrapViaSwitch(Result<String> result) {
    return switch (result) {
      case Result.Ok(_) -> true;
      case Result.Failed<?> f -> throw f.asWrappedException();
    };
  }
}
