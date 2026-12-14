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

import static java.util.Objects.requireNonNull;

import com.google.async.strands.FailedTaskException;
import com.google.errorprone.annotations.CanIgnoreReturnValue;
import org.junit.function.ThrowingRunnable;

/**
 * Inline failure assertions for Strands code (usable with or without {@link StrandsRule}).
 *
 * <p>Methods on this class execute inline on the calling thread without launching a new execution
 * tree and may be called either inside an active Strands scope (for example, inside {@link
 * StrandsRule.InStrand @StrandsRule.InStrand}) or outside any scope.
 */
public final class StrandsAsserts {

  /**
   * Executes {@code action} inline and asserts that it fails with an exception assignable to {@code
   * expectedType}, unwrapping at most one outer {@link FailedTaskException} when {@code
   * expectedType != FailedTaskException.class}.
   *
   * <p>When an outer {@link FailedTaskException} is unwrapped, any suppressed exceptions carried on
   * the stripped wrapper are normalized and transferred onto the unwrapped cause before matching.
   * Test harness infrastructure failures produced by {@link StrandsRule} (such as safety timeouts
   * and test-runner interruptions) are never matched and propagate directly — even if wrapped in a
   * single outer {@link FailedTaskException} or when {@code expectedType} is {@link
   * FailedTaskException}{@code .class}, {@link AssertionError}{@code .class}, or {@link
   * Throwable}{@code .class}.
   *
   * @param <E> the expected failure type
   * @param expectedType the expected exception class
   * @param action the inline action expected to fail
   * @return the exact matched failure instance
   * @throws NullPointerException if {@code expectedType} or {@code action} is {@code null}
   * @throws AssertionError if {@code action} completes normally or fails with a non-matching type
   */
  @CanIgnoreReturnValue
  public static <E extends Throwable> E assertStrandFails(
      Class<E> expectedType, ThrowingRunnable action) {
    requireNonNull(expectedType, "expectedType");
    requireNonNull(action, "action");
    try {
      action.run();
    } catch (Throwable thrown) {
      if (thrown instanceof StrandsHarnessAssertionError harnessError) {
        throw harnessError;
      }
      Throwable evaluated = thrown;
      if (thrown instanceof FailedTaskException fte) {
        Throwable cause = fte.getCause();
        boolean isHarnessError = cause instanceof StrandsHarnessAssertionError;
        if (isHarnessError || expectedType != FailedTaskException.class) {
          for (Throwable suppressed : fte.getSuppressed()) {
            TestingExceptions.addSuppressedSafe(cause, suppressed);
          }
          if (isHarnessError) {
            throw (StrandsHarnessAssertionError) cause;
          }
          evaluated = cause;
        }
      }
      if (expectedType.isInstance(evaluated)) {
        return expectedType.cast(evaluated);
      }
      throw new AssertionError(
          String.format(
              "Expected action to fail with %s, but failed with %s",
              expectedType.getName(), evaluated),
          evaluated);
    }
    throw new AssertionError(
        String.format(
            "Expected action to fail with %s, but it completed normally", expectedType.getName()));
  }

  private StrandsAsserts() {}
}
