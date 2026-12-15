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

import static com.google.async.strands.testing.StrandsAsserts.assertStrandFails;
import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.async.strands.testing.StrandsRule;
import com.google.async.strands.testing.StrandsRule.InStrand;
import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class StrandsAssertsTest {

  @Rule public final StrandsRule strands = StrandsRule.create();

  @Test
  public void assertStrandFails_nullExpectedType_throwsNullPointerExceptionBeforeRunningAction() {
    AtomicBoolean ran = new AtomicBoolean(false);
    NullPointerException npe =
        assertThrows(
            NullPointerException.class, () -> assertStrandFails(null, () -> ran.set(true)));
    assertThat(npe).hasMessageThat().isEqualTo("expectedType");
    assertThat(ran.get()).isFalse();
  }

  @Test
  public void assertStrandFails_nullAction_throwsNullPointerExceptionEvenWhenExpectingNpe() {
    // Expecting NullPointerException must still fail eagerly on null action rather than matching.
    NullPointerException npe =
        assertThrows(
            NullPointerException.class, () -> assertStrandFails(NullPointerException.class, null));
    assertThat(npe).hasMessageThat().isEqualTo("action");
  }

  @Test
  public void assertStrandFails_outOfScope_runsInlineOnCallerThreadAndReturnsExactException() {
    assertThat(Strands.inScope()).isFalse();
    Thread callerThread = Thread.currentThread();
    AtomicBoolean sawInScope = new AtomicBoolean(true);
    AtomicReference<@Nullable Thread> actionThread = new AtomicReference<>();
    IOException expected = new IOException("disk full");

    IOException actual =
        assertStrandFails(
            IOException.class,
            () -> {
              sawInScope.set(Strands.inScope());
              actionThread.set(Thread.currentThread());
              throw expected;
            });

    assertThat(actual).isSameInstanceAs(expected);
    assertThat(sawInScope.get()).isFalse();
    assertThat(actionThread.get()).isSameInstanceAs(callerThread);
  }

  @Test
  @InStrand
  public void assertStrandFails_inOpenScope_unwrapsSingleOuterFailedTaskExceptionWithoutNewTree() {
    Scope outerScope = Scope.current();
    IOException expected = new IOException("async failure");
    AtomicReference<@Nullable Scope> actionScope = new AtomicReference<>();

    Strand<String> failed =
        Strands.async(() -> {
          throw expected;
        });

    IOException actual =
        assertStrandFails(
            IOException.class,
            () -> {
              actionScope.set(Scope.current());
              failed.await();
            });

    assertThat(actual).isSameInstanceAs(expected);
    assertThat(actionScope.get()).isSameInstanceAs(outerScope);

    // Direct @CheckReturnValue method reference and single-expression lambda compile cleanly
    // without `var _ = ...` under ThrowingRunnable.
    assertThat(assertStrandFails(IOException.class, failed::await)).isSameInstanceAs(expected);
    assertThat(assertStrandFails(IOException.class, () -> failed.await()))
        .isSameInstanceAs(expected);
  }

  @Test
  public void assertStrandFails_unwrapsAtMostOneOuterFailedTaskExceptionAndDoesNotUnwrapExecEx() {
    IOException inner = new IOException("deep");
    FailedTaskException middle = new FailedTaskException(inner);
    FailedTaskException outer = new FailedTaskException(middle);

    AssertionError error =
        assertThrows(
            AssertionError.class,
            () ->
                assertStrandFails(
                    IOException.class,
                    () -> {
                      throw outer;
                    }));
    assertThat(error).hasCauseThat().isSameInstanceAs(middle);
    assertThat(error).hasMessageThat().contains(IOException.class.getName());

    // ExecutionException is not unwrapped by assertStrandFails.
    ExecutionException execEx = new ExecutionException(inner);
    AssertionError execMismatch =
        assertThrows(
            AssertionError.class,
            () ->
                assertStrandFails(
                    IOException.class,
                    () -> {
                      throw execEx;
                    }));
    assertThat(execMismatch).hasCauseThat().isSameInstanceAs(execEx);
    assertThat(
            assertStrandFails(
                ExecutionException.class,
                () -> {
                  throw execEx;
                }))
        .isSameInstanceAs(execEx);
  }

  @Test
  public void assertStrandFails_expectedTypeIsFailedTaskException_doesNotUnwrapOrTransfer() {
    IOException inner = new IOException("wrapped");
    IllegalStateException wrapperSup = new IllegalStateException("wrapper-sup");
    FailedTaskException wrapper = new FailedTaskException(inner);
    wrapper.addSuppressed(wrapperSup);

    FailedTaskException actual =
        assertStrandFails(
            FailedTaskException.class,
            () -> {
              throw wrapper;
            });

    assertThat(actual).isSameInstanceAs(wrapper);
    assertThat(actual).hasCauseThat().isSameInstanceAs(inner);
    assertThat(inner.getSuppressed()).isEmpty();
  }

  @Test
  @InStrand
  public void assertStrandFails_expectedTypeIsThrowable_stillUnwrapsOuterFailedTaskException() {
    IOException inner = new IOException("inner");
    Strand<String> failed =
        Strands.async(() -> {
          throw inner;
        });

    Throwable actual = assertStrandFails(Throwable.class, failed::await);

    assertThat(actual).isSameInstanceAs(inner);
  }

  @Test
  public void assertStrandFails_unwrappingTransfersSuppressedExceptionsCycleSafely() {
    IOException cause = new IOException("root");
    IllegalStateException sup1 = new IllegalStateException("sup1");
    IllegalArgumentException sup2 = new IllegalArgumentException("sup2");
    cause.addSuppressed(sup1);
    FailedTaskException wrapper = new FailedTaskException(cause);
    wrapper.addSuppressed(sup1); // duplicate should be deduplicated
    wrapper.addSuppressed(sup2);
    wrapper.addSuppressed(cause); // self-suppression on cause must be skipped

    IOException unwrapped =
        assertStrandFails(
            IOException.class,
            () -> {
              throw wrapper;
            });

    assertThat(unwrapped).isSameInstanceAs(cause);
    assertThat(unwrapped.getSuppressed()).asList().containsExactly(sup1, sup2).inOrder();
  }

  @Test
  public void assertStrandFails_normalCompletion_throwsAssertionError() {
    AssertionError error =
        assertThrows(AssertionError.class, () -> assertStrandFails(IOException.class, () -> {}));

    assertThat(error).hasMessageThat().contains(IOException.class.getName());
    assertThat(error).hasMessageThat().contains("completed normally");
  }

  @Test
  public void
      assertStrandFails_nonMatchingTypeAfterUnwrap_transfersSuppressedAndReportsEvaluatedCause() {
    IOException inner = new IOException("wrong type");
    IllegalStateException cleanup = new IllegalStateException("cleanup-on-wrapper");
    FailedTaskException wrapper = new FailedTaskException(inner);
    wrapper.addSuppressed(cleanup);

    AssertionError error =
        assertThrows(
            AssertionError.class,
            () ->
                assertStrandFails(
                    RuntimeException.class,
                    () -> {
                      throw wrapper;
                    }));

    assertThat(error).hasCauseThat().isSameInstanceAs(inner);
    assertThat(error).hasMessageThat().contains(RuntimeException.class.getName());
    assertThat(inner.getSuppressed()).asList().containsExactly(cleanup);
  }

  @Test
  public void assertStrandFails_matchesRegularUserAssertionErrorDirectAndWrapped() {
    AssertionError direct = new AssertionError("user assertion failed");
    assertThat(
            assertStrandFails(
                AssertionError.class,
                () -> {
                  throw direct;
                }))
        .isSameInstanceAs(direct);

    AssertionError wrapped = new AssertionError("wrapped user assertion failed");
    assertThat(
            assertStrandFails(
                AssertionError.class,
                () -> {
                  throw new FailedTaskException(wrapped);
                }))
        .isSameInstanceAs(wrapped);
  }

  @Test
  public void assertStrandFails_strandsRuleHarnessInterruption_propagatesDirectlyWithoutMatching() {
    CountDownLatch blockForever = new CountDownLatch(1);
    Thread.currentThread().interrupt();
    try {
      AssertionError propagated =
          assertThrows(
              AssertionError.class,
              () ->
                  assertStrandFails(
                      AssertionError.class,
                      () ->
                          strands.run(() -> {
                            blockForever.await();
                            return null;
                          })));
      assertThat(propagated).hasMessageThat().contains("Thread was interrupted");
      assertThat(propagated).hasCauseThat().isInstanceOf(InterruptedException.class);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      var _ = Thread.interrupted();
      blockForever.countDown();
    }
  }

  @Test
  public void strandsRule_assertFails_acceptsNullableVoidTaskUnderNullMarked() {
    IOException expected = new IOException("nullable-task-failure");
    Task<@Nullable Void, IOException> task =
        () -> {
          if (true) {
            throw expected;
          }
          return null;
        };

    IOException actual = strands.assertFails(IOException.class, task);
    assertThat(actual).isSameInstanceAs(expected);
  }
}
