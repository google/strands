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

import com.google.errorprone.annotations.CanIgnoreReturnValue;
import java.time.Duration;
import java.util.Optional;
import org.jspecify.annotations.Nullable;

/**
 * Multi-reader handle in an owning scope tracking an asynchronous outcome, an outcome-delivered
 * status, and a monotonic scope-exit policy.
 */
public sealed interface Strand<T extends @Nullable Object> permits AbstractStrand {

  /**
   * Returns the current lifecycle {@link State} of this strand.
   *
   * <p>Passive, unscoped, thread-safe, and non-blocking; never exposes the outcome or marks it
   * delivered.
   */
  State state();

  /**
   * Cooperatively cancels this strand without blocking.
   *
   * <p>Unscoped, thread-safe, and idempotent. Unconditionally transitions this strand's scope-exit
   * policy to {@code Cancel and Discard} (even if already terminal) and initiates {@link
   * State#CANCELLED} via {@link State#CANCELLING} if non-terminal, without marking its outcome
   * delivered.
   */
  void cancel();

  /**
   * Explicitly assigns the {@code Await and Report} scope-exit policy to this strand.
   *
   * <p>Requires the current scope to equal this strand's exact {@code Open} owning scope.
   * Idempotent if already {@code Await and Report}; throws {@link IllegalStateException} if the
   * policy is already {@code Cancel and Discard} or if called outside the exact {@code Open} owning
   * scope.
   *
   * @return {@code this} for fluent chaining
   */
  @CanIgnoreReturnValue
  Strand<T> onScopeExitAwaitAndReport();

  /**
   * Explicitly assigns the {@code Cancel and Discard} scope-exit policy to this strand.
   *
   * <p>Requires the current scope to equal this strand's exact {@code Open} owning scope.
   * Idempotent if already {@code Cancel and Discard}; throws {@link IllegalStateException} if
   * called outside the exact {@code Open} owning scope.
   *
   * @return {@code this} for fluent chaining
   */
  @CanIgnoreReturnValue
  Strand<T> onScopeExitCancelAndDiscard();

  /**
   * Waits indefinitely for this strand to reach a terminal state and returns its result value, or
   * throws {@link FailedTaskException} wrapping its failure cause.
   *
   * <p>Marks this strand's outcome delivered upon delivery. Interrupting the waiting caller
   * detaches cleanly without mutating this strand, clears the caller's interrupted status, and
   * throws {@link InterruptedException}.
   *
   * @throws FailedTaskException if this strand terminated in a failed outcome
   * @throws InterruptedException if the calling thread was interrupted while waiting
   * @throws IllegalStateException if called outside this strand's owning scope or a descendant
   *     scope
   */
  T await() throws InterruptedException;

  /**
   * Waits indefinitely for this strand to reach a terminal state and returns its containerized
   * {@link Result} without throwing the strand's failure.
   *
   * <p>Marks this strand's outcome delivered upon delivery. Interrupting the waiting caller
   * detaches cleanly without mutating this strand, clears the caller's interrupted status, and
   * throws {@link InterruptedException}.
   *
   * @throws InterruptedException if the calling thread was interrupted while waiting
   * @throws IllegalStateException if called outside this strand's owning scope or a descendant
   *     scope
   */
  Result<T> awaitResult() throws InterruptedException;

  /**
   * Waits up to {@code timeout} for this strand to reach a terminal state; if {@code timeout}
   * elapses while non-terminal, transitions its policy to {@code Cancel and Discard}, initiates
   * {@link State#TIMED_OUT}, waits until terminal cleanup completes, and delivers the final outcome
   * in propagating mode.
   *
   * <p>{@link Duration#ZERO} is an immediate 0 ms deadline (never infinite).
   *
   * @throws NullPointerException if {@code timeout} is {@code null}
   * @throws FailedTaskException if this strand terminated in a failed outcome (including timeout)
   * @throws InterruptedException if the calling thread was interrupted while waiting (clearing the
   *     caller's interrupted status per standard Java convention)
   * @throws IllegalArgumentException if {@code timeout} is negative
   * @throws IllegalStateException if called outside this strand's owning scope or a descendant
   *     scope
   */
  T awaitCancellingAfter(Duration timeout) throws InterruptedException;

  /**
   * Waits up to {@code timeout} for this strand to reach a terminal state; if {@code timeout}
   * elapses while non-terminal, transitions its policy to {@code Cancel and Discard}, initiates
   * {@link State#TIMED_OUT}, waits until terminal cleanup completes, and returns its containerized
   * {@link Result}.
   *
   * <p>{@link Duration#ZERO} is an immediate 0 ms deadline (never infinite).
   *
   * @throws NullPointerException if {@code timeout} is {@code null}
   * @throws InterruptedException if the calling thread was interrupted while waiting (clearing the
   *     caller's interrupted status per standard Java convention)
   * @throws IllegalArgumentException if {@code timeout} is negative
   * @throws IllegalStateException if called outside this strand's owning scope or a descendant
   *     scope
   */
  Result<T> awaitResultCancellingAfter(Duration timeout) throws InterruptedException;

  /**
   * Non-mutating immediate check returning this strand's terminal {@link Result} if already
   * terminal (marking its outcome delivered), or {@link Optional#empty()} if still non-terminal
   * (including while {@link State#CANCELLING}).
   *
   * @throws IllegalStateException if called outside this strand's owning scope or a descendant
   *     scope
   */
  Optional<Result<T>> observeResultNow();

  /**
   * Non-mutating bounded wait up to {@code timeout} returning this strand's terminal {@link Result}
   * if it reaches a terminal state within {@code timeout} (marking its outcome delivered), or
   * {@link Optional#empty()} if still non-terminal.
   *
   * <p>Never mutates, cancels, or times out this strand. {@link Duration#ZERO} performs an
   * immediate non-suspending check without checking caller interruption.
   *
   * @throws NullPointerException if {@code timeout} is {@code null}
   * @throws InterruptedException if the calling thread was interrupted while waiting (clearing the
   *     caller's interrupted status per standard Java convention)
   * @throws IllegalArgumentException if {@code timeout} is negative
   * @throws IllegalStateException if called outside this strand's owning scope or a descendant
   *     scope
   */
  Optional<Result<T>> observeResultFor(Duration timeout) throws InterruptedException;

  /**
   * Bounded observation up to {@code timeout} that returns this strand's terminal {@link Result}
   * (marking its outcome delivered) if it completes before the deadline; if the deadline expires
   * first while non-terminal, transitions its policy to {@code Cancel and Discard}, initiates
   * {@link State#TIMED_OUT}, and returns {@link Optional#empty()} without waiting for managed
   * execution unwinding and without marking the outcome delivered.
   *
   * <p>Checks caller interruption even on {@link Duration#ZERO} when non-terminal; if already
   * terminal, returns immediately without checking caller interruption.
   *
   * @throws NullPointerException if {@code timeout} is {@code null}
   * @throws InterruptedException if the calling thread was interrupted before deadline expiry
   *     (clearing the caller's interrupted status per standard Java convention)
   * @throws IllegalArgumentException if {@code timeout} is negative
   * @throws IllegalStateException if called outside this strand's owning scope or a descendant
   *     scope
   */
  Optional<Result<T>> observeResultCancellingAfter(Duration timeout) throws InterruptedException;

  /** Lifecycle state of a {@link Strand}. */
  enum State {
    /**
     * Created in its owning scope and eligible to start executing (for managed execution, awaiting
     * its first permit turn).
     */
    READY(false),
    /** Actively executing or awaiting/coordinating an external or pure-coordination computation. */
    RUNNING(false),
    /**
     * Early termination initiated; unwinding cleanup, forwarding upstream cancellation, or
     * detaching pure-coordination listeners before entering its promised specialized stop state.
     */
    CANCELLING(false),
    /** Completed normally with a value (which may be {@code null}). */
    SUCCEEDED(true),
    /**
     * Completed with an uncaught exception from the task body, a bridged external execution, a
     * shielded target, or a composition candidate (including user-thrown cancellation, timeout,
     * scope-shutdown, or interruption exceptions, or an externally cancelled future).
     */
    FAILED(true),
    /** Stopped early by explicit {@link #cancel()} or {@code Cancel and Discard} scope exit. */
    CANCELLED(true),
    /** Stopped early by a Strands deadline. */
    TIMED_OUT(true),
    /** Stopped early by owning scope shutdown or pre-interrupted before its first permit turn. */
    SCOPE_SHUTDOWN(true);

    private final boolean terminal;

    State(boolean terminal) {
      this.terminal = terminal;
    }

    /** Returns {@code true} if this state is terminal (final outcome permanently fixed). */
    public boolean isTerminal() {
      return terminal;
    }
  }
}
