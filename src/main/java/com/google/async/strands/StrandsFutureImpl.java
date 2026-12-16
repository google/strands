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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

import com.google.common.flogger.GoogleLogger;
import com.google.common.util.concurrent.AbstractFuture;
import com.google.errorprone.annotations.CanIgnoreReturnValue;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;

/** Default package-private implementation of {@link StrandsFuture}. */
final class StrandsFutureImpl<T extends @Nullable Object> extends AbstractFuture<T>
    implements StrandsFuture<T> {

  private static final GoogleLogger logger = GoogleLogger.forEnclosingClass();

  private static final VarHandle GATE_LOCKED_HANDLE;

  static {
    try {
      GATE_LOCKED_HANDLE =
          MethodHandles.lookup()
              .findVarHandle(StrandsFutureImpl.class, "gateLocked", boolean.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  static <T extends @Nullable Object> StrandsFutureImpl<T> immediateCancelled() {
    StrandsFutureImpl<T> future = new StrandsFutureImpl<>();
    future.markTerminated();
    future.cancel(/* mayInterruptIfRunning= */ false);
    return future;
  }

  // Non-unmounting VarHandle spin-gate so calling non-blocking StrandsFuture operations from
  // inside a Strands Virtual Thread never triggers a JEP 491 monitor unmount under contention
  // ([CORE-EXEC-2] / [CORE-SCOPE-7]). Held strictly for O(1) field/pointer updates; zero
  // callbacks, logging, or blocking inside the gate.
  private volatile boolean gateLocked;

  private volatile boolean terminated;

  // Guarded by gateLocked.
  private @Nullable Runnable cancelAction;

  // Set once an installed cancel action has been handed off to run, so that a second
  // setCancelAction on a cancelled but unterminated future is rejected instead of also running.
  // Guarded by gateLocked.
  private boolean cancelActionClaimed;

  // Guarded by gateLocked.
  private @Nullable CountDownLatch terminationLatch;

  // Guarded by gateLocked.
  private @Nullable ListenerNode terminationListeners;

  // Records the cancelling thread when cancelAction interrupts it inside afterDone(), so cancel()'s
  // finally block can restore the interrupt if a subsequent directExecutor() listener clears it.
  private volatile @Nullable Thread cancelActionInterruptedThread;

  @Override
  @CanIgnoreReturnValue
  @SuppressWarnings("Interruption") // Cooperative cancellation is always signalled; see below.
  public boolean cancel(boolean mayInterruptIfRunning) {
    // Preserve pre-existing and cancelAction-raised caller interrupt status across directExecutor()
    // ListenableFuture listeners dispatched inside super.cancel(...), so cancelAndAwaitTermination
    // still observes caller interruption. Cooperative cancellation runs unconditionally inside
    // afterDone(), so always pass true to super.cancel so AbstractFuture.wasInterrupted() reflects
    // that Strands interrupts the backed execution regardless of mayInterruptIfRunning.
    Thread current = Thread.currentThread();
    boolean wasInterrupted = current.isInterrupted();
    boolean alreadyOwned = cancelActionInterruptedThread == current;
    try {
      return super.cancel(/* mayInterruptIfRunning= */ true);
    } finally {
      boolean cancelActionInterrupted = false;
      if (!alreadyOwned && cancelActionInterruptedThread == current) {
        cancelActionInterruptedThread = null;
        cancelActionInterrupted = true;
      }
      if (wasInterrupted || cancelActionInterrupted) {
        current.interrupt();
      }
    }
  }

  @Override
  public void awaitTermination() throws InterruptedException {
    if (isTerminated()) {
      return;
    }
    CountDownLatch latch = getOrCreateTerminationLatch();
    if (latch == null) {
      return;
    }
    latch.await();
  }

  @Override
  public boolean awaitTermination(Duration timeout) throws InterruptedException {
    validateTimeout(timeout);
    return awaitTerminationValidated(timeout);
  }

  @Override
  public void cancelAndAwaitTermination() throws InterruptedException {
    cancel(/* mayInterruptIfRunning= */ false);
    awaitTermination();
  }

  @Override
  public boolean cancelAndAwaitTermination(Duration timeout) throws InterruptedException {
    validateTimeout(timeout);
    cancel(/* mayInterruptIfRunning= */ false);
    return awaitTerminationValidated(timeout);
  }

  @Override
  public void addTerminationListener(Runnable listener, Executor executor) {
    requireNonNull(listener, "listener");
    requireNonNull(executor, "executor");
    if (isTerminated()) {
      dispatchSingle(listener, executor);
      return;
    }
    acquireGate();
    try {
      if (!isTerminated()) {
        terminationListeners = new ListenerNode(listener, executor, terminationListeners);
        return;
      }
    } finally {
      releaseGate();
    }
    dispatchSingle(listener, executor);
  }

  @Override
  protected void afterDone() {
    if (!isCancelled()) {
      markTerminated();
      return;
    }
    Runnable action;
    acquireGate();
    try {
      // markTerminated() clears the action, so a cancel() that lost the race to termination finds
      // nothing to run here.
      action = cancelAction;
      if (action == null) {
        return;
      }
      cancelAction = null;
      cancelActionClaimed = true;
    } finally {
      releaseGate();
    }
    // The action is caller-supplied code, so it runs outside the gate.
    try {
      runIsolated(action, StrandsFutureImpl::logCancelFailure);
    } finally {
      if (Thread.currentThread().isInterrupted()) {
        cancelActionInterruptedThread = Thread.currentThread();
      }
    }
  }

  /**
   * Installs the cooperative cancellation action to invoke when {@link #cancel(boolean)} is called.
   * If this future was already cancelled (and not yet terminated) before the action was installed,
   * invokes {@code action} immediately. If this future has already terminated, discards {@code
   * action} without invoking or retaining it.
   *
   * <p>Exceptions thrown by {@code action} are isolated so cancellation and listener dispatch still
   * complete; because an already-claimed invocation can run concurrently with {@link
   * #markTerminated()}, {@code action} must be safe and idempotent if called concurrently with or
   * after termination.
   *
   * @throws IllegalStateException if a cancellation action was already installed on this active
   *     future
   */
  void setCancelAction(Runnable action) {
    requireNonNull(action, "action");
    acquireGate();
    try {
      if (terminated) {
        return;
      }
      checkState(cancelAction == null && !cancelActionClaimed, "cancelAction already installed");
      if (!isCancelled()) {
        // One of three things follows: no cancel() has won yet; a cancel() has won and its
        // afterDone() will acquire this gate after us and find the action; or the future completed
        // without cancellation and markTerminated() will acquire this gate after us and clear it.
        cancelAction = action;
        return;
      }
      cancelActionClaimed = true;
    } finally {
      releaseGate();
    }
    // Already cancelled: run now, outside the gate because the action is caller-supplied code.
    runIsolated(action, StrandsFutureImpl::logCancelFailure);
  }

  /**
   * Completes this future with {@code value} if not already cancelled, marks termination (via
   * {@link #afterDone()} for non-cancelled completions or {@link #markTerminated()} on a lost
   * cancellation race), unblocks termination waiters, and dispatches termination listeners.
   */
  @CanIgnoreReturnValue
  boolean completeWithValue(T value) {
    if (set(value)) {
      return true;
    }
    markTerminated();
    return false;
  }

  /**
   * Completes this future with the unwrapped cause per {@code [CORE-FAIL-1]} #2 if not already
   * cancelled.
   *
   * <p>The leading {@link #isDone()} check is a best-effort guard to avoid mutating wrapper-carried
   * suppressed exceptions when the future is already cancelled. In the narrow concurrent race where
   * {@link #cancel(boolean)} wins between {@code isDone()} and {@code setException(...)}, {@link
   * Exceptions#unwrap(Throwable)} may attach wrapper-carried suppressed entries (including a
   * wrapper-carried {@link InterruptedException}, which {@link Exceptions#escalateUnwindingFailure}
   * would otherwise absorb rather than attach) onto the unwrapped cause before {@code setException}
   * returns {@code false}. Closing that window is intentionally out of scope: the fallback still
   * absorbs standalone {@code InterruptedException} escalation and restores interrupt status,
   * whereas deferring unwrapping would require storing an internal sentinel {@code Throwable}
   * inside Guava {@link AbstractFuture}'s failure state and intercepting {@code get()}
   * overrides—introducing a more dangerous failure mode (leaking an internal sentinel if any {@code
   * AbstractFuture} path bypasses {@code get()}).
   *
   * @return {@code true} if this call completed the future (and marked it terminated and dispatched
   *     termination listeners), or {@code false} if an external {@link #cancel(boolean)} won the
   *     race (leaving the caller to escalate {@code cause} synchronously before invoking {@link
   *     #markTerminated()})
   */
  boolean completeWithException(Throwable cause) {
    requireNonNull(cause, "cause");
    if (isDone()) {
      return false;
    }
    return setException(Exceptions.unwrap(cause));
  }

  /**
   * Marks an already-resolved (typically externally cancelled) future as terminated, releases any
   * retained cancellation action, unblocks termination waiters, and dispatches termination
   * listeners.
   */
  void markTerminated() {
    if (terminated) {
      return;
    }
    CountDownLatch latchToRelease;
    ListenerNode toRun;
    acquireGate();
    try {
      if (terminated) {
        return;
      }
      // Release any retained cancelAction closure. A later setCancelAction() sees terminated and
      // discards its action, so a later cancel() finds nothing to run.
      cancelAction = null;
      terminated = true;
      toRun = terminationListeners;
      terminationListeners = null;
      latchToRelease = terminationLatch;
      terminationLatch = null;
    } finally {
      releaseGate();
    }
    if (latchToRelease != null) {
      latchToRelease.countDown();
    }
    if (toRun != null) {
      dispatchListenersFifo(toRun);
    }
  }

  // Visible for testing.
  boolean hasRetainedCancelAction() {
    acquireGate();
    try {
      return cancelAction != null;
    } finally {
      releaseGate();
    }
  }

  // Visible for testing: nothing in production reads AbstractFuture.wasInterrupted(), but tests
  // use it to pin that cancel(boolean) always signals cancellation whatever flag the caller passed.
  boolean wasCancelInterrupted() {
    return wasInterrupted();
  }

  // Visible for testing.
  boolean hasRetainedTerminationState() {
    acquireGate();
    try {
      return terminationLatch != null || terminationListeners != null;
    } finally {
      releaseGate();
    }
  }

  /**
   * Returns true once termination has been published, or once a non-cancelled value/exception
   * completion has won {@link AbstractFuture}'s state transition (closing the window between {@code
   * releaseWaiters()} and {@link #afterDone()}).
   */
  private boolean isTerminated() {
    return terminated || (isDone() && !isCancelled());
  }

  private @Nullable CountDownLatch getOrCreateTerminationLatch() {
    acquireGate();
    try {
      if (isTerminated()) {
        return null;
      }
      CountDownLatch latch = terminationLatch;
      if (latch == null) {
        latch = new CountDownLatch(1);
        terminationLatch = latch;
      }
      return latch;
    } finally {
      releaseGate();
    }
  }

  private void acquireGate() {
    while (!GATE_LOCKED_HANDLE.compareAndSet(this, false, true)) {
      while ((boolean) GATE_LOCKED_HANDLE.getOpaque(this)) {
        Thread.onSpinWait();
      }
    }
  }

  private void releaseGate() {
    GATE_LOCKED_HANDLE.setRelease(this, false);
  }

  private static void validateTimeout(Duration timeout) {
    requireNonNull(timeout, "timeout");
    checkArgument(!timeout.isNegative(), "timeout must be non-negative: %s", timeout);
  }

  private boolean awaitTerminationValidated(Duration timeout) throws InterruptedException {
    if (isTerminated()) {
      return true;
    }
    if (timeout.isZero()) {
      return false;
    }
    CountDownLatch latch = getOrCreateTerminationLatch();
    if (latch == null) {
      return true;
    }
    return latch.await(NANOSECONDS.convert(timeout), NANOSECONDS);
  }

  private static void dispatchListenersFifo(ListenerNode reversedHead) {
    ListenerNode head = null;
    for (ListenerNode cur = reversedHead; cur != null; ) {
      ListenerNode next = cur.next;
      cur.next = head;
      head = cur;
      cur = next;
    }
    while (head != null) {
      ListenerNode cur = head;
      head = head.next;
      cur.next = null;
      dispatchSingle(cur.listener, cur.executor);
    }
  }

  private static void dispatchSingle(Runnable listener, Executor executor) {
    runIsolated(
        () -> executor.execute(listener),
        failure -> logDispatchFailure(listener, executor, failure));
  }

  /**
   * Runs caller-supplied {@code action}, handing anything it throws to {@code failureLogger}
   * instead of propagating it. The thread is left interrupted if it was interrupted on entry or if
   * the action or the logger interrupted it.
   *
   * <p>Production always passes one of the Flogger-backed loggers below. The logger is a parameter
   * because those are rate-limited ({@code atMostEvery(1, MINUTES)}), so a test that relies on them
   * to exercise a throwing or interrupt-clearing logger silently stops doing so after the first hit
   * in a shared test JVM. Injecting the logger keeps those isolation tests deterministic.
   */
  static void runIsolated(Runnable action, Consumer<Throwable> failureLogger) {
    boolean wasInterrupted = Thread.currentThread().isInterrupted();
    try {
      action.run();
    } catch (Throwable t) {
      wasInterrupted |= t instanceof InterruptedException || Thread.currentThread().isInterrupted();
      try {
        failureLogger.accept(t);
      } catch (Throwable logFailure) {
        if (logFailure instanceof InterruptedException) {
          wasInterrupted = true;
        }
      }
    } finally {
      if (wasInterrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  // Logs class names only: toString() on a caller-supplied listener or executor is arbitrary code.
  private static void logDispatchFailure(Runnable listener, Executor executor, Throwable failure) {
    logger.atWarning().atMostEvery(1, MINUTES).withCause(failure).log(
        "Exception dispatching termination listener %s on executor %s",
        listener.getClass().getName(), executor.getClass().getName());
  }

  private static void logCancelFailure(Throwable failure) {
    logger.atWarning().atMostEvery(1, MINUTES).withCause(failure).log(
        "Exception while signalling cooperative cancellation");
  }

  private static final class ListenerNode {
    final Runnable listener;
    final Executor executor;
    @Nullable ListenerNode next;

    ListenerNode(Runnable listener, Executor executor, @Nullable ListenerNode next) {
      this.listener = listener;
      this.executor = executor;
      this.next = next;
    }
  }
}
