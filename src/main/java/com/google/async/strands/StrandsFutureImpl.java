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
import com.google.errorprone.annotations.concurrent.GuardedBy;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import org.jspecify.annotations.Nullable;

/** Default package-private implementation of {@link StrandsFuture}. */
final class StrandsFutureImpl<T extends @Nullable Object> extends AbstractFuture<T>
    implements StrandsFuture<T> {

  private static final GoogleLogger logger = GoogleLogger.forEnclosingClass();

  private static final Object CANCELLED_SENTINEL = new Object();
  private static final Object DONE_SENTINEL = new Object();

  private static final VarHandle CANCEL_ACTION_HANDLE;

  static {
    try {
      CANCEL_ACTION_HANDLE =
          MethodHandles.lookup()
              .findVarHandle(StrandsFutureImpl.class, "cancelAction", Object.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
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

  private final Object listenerLock = new Object();

  private volatile @Nullable Object cancelAction;
  private volatile boolean terminated;

  @GuardedBy("listenerLock")
  private @Nullable CountDownLatch terminationLatch;

  @GuardedBy("listenerLock")
  private @Nullable ListenerNode terminationListeners;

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
  @SuppressWarnings("nullness") // VarHandle.compareAndExchange accepts null.
  void setCancelAction(Runnable action) {
    requireNonNull(action, "action");
    Object prev = CANCEL_ACTION_HANDLE.compareAndExchange(this, null, action);
    if (prev == CANCELLED_SENTINEL) {
      // cancel() already swapped in CANCELLED_SENTINEL before setCancelAction ran (and
      // markTerminated() has not yet written DONE_SENTINEL).
      runCancelAction(action);
    } else {
      checkState(!(prev instanceof Runnable), "cancelAction already installed");
    }
  }

  @Override
  @CanIgnoreReturnValue
  public boolean cancel(boolean mayInterruptIfRunning) {
    // Preserve pre-existing caller interrupt status across directExecutor() ListenableFuture
    // listeners dispatched inside super.cancel(...), so cancelAndAwaitTermination still observes
    // caller interruption. Cooperative cancellation runs unconditionally inside afterDone().
    boolean wasInterrupted = Thread.currentThread().isInterrupted();
    try {
      return super.cancel(/* mayInterruptIfRunning= */ false);
    } finally {
      if (wasInterrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  @Override
  @SuppressWarnings("nullness") // VarHandle.compareAndSet accepts null.
  protected void afterDone() {
    if (isCancelled()) {
      // CAS against DONE_SENTINEL so a cancel() losing the race to markTerminated() does not claim
      // cancelAction or clobber DONE_SENTINEL.
      while (true) {
        Object current = cancelAction;
        if (current == DONE_SENTINEL) {
          return;
        }
        if (CANCEL_ACTION_HANDLE.compareAndSet(this, current, CANCELLED_SENTINEL)) {
          if (current instanceof Runnable runnable) {
            runCancelAction(runnable);
          }
          return;
        }
      }
    } else {
      markTerminated();
    }
  }

  // Visible for testing.
  boolean hasRetainedCancelAction() {
    return cancelAction instanceof Runnable;
  }

  // Visible for testing.
  boolean hasRetainedTerminationState() {
    synchronized (listenerLock) {
      return terminationLatch != null || terminationListeners != null;
    }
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
    synchronized (listenerLock) {
      if (terminated) {
        return;
      }
      // Clear any retained cancelAction closure and seal against late or racing cancelAction runs.
      CANCEL_ACTION_HANDLE.setVolatile(this, DONE_SENTINEL);
      terminated = true;
      toRun = terminationListeners;
      terminationListeners = null;
      latchToRelease = terminationLatch;
      terminationLatch = null;
    }
    if (latchToRelease != null) {
      latchToRelease.countDown();
    }
    if (toRun != null) {
      dispatchListenersFifo(toRun);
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
    synchronized (listenerLock) {
      if (isTerminated()) {
        return null;
      }
      CountDownLatch latch = terminationLatch;
      if (latch == null) {
        latch = new CountDownLatch(1);
        terminationLatch = latch;
      }
      return latch;
    }
  }

  private static void validateTimeout(Duration timeout) {
    requireNonNull(timeout, "timeout");
    checkArgument(!timeout.isNegative(), "timeout must be non-negative: %s", timeout);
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

  @Override
  public void cancelAndAwaitTermination() throws InterruptedException {
    var _ = cancel(false);
    awaitTermination();
  }

  @Override
  public boolean cancelAndAwaitTermination(Duration timeout) throws InterruptedException {
    validateTimeout(timeout);
    var _ = cancel(false);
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
    synchronized (listenerLock) {
      if (!isTerminated()) {
        terminationListeners = new ListenerNode(listener, executor, terminationListeners);
        return;
      }
    }
    dispatchSingle(listener, executor);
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
    boolean wasInterrupted = Thread.currentThread().isInterrupted();
    try {
      executor.execute(listener);
    } catch (Throwable t) {
      if (t instanceof InterruptedException) {
        wasInterrupted = true;
      }
      try {
        logger.atWarning().atMostEvery(1, MINUTES).withCause(t).log(
            "Exception dispatching termination listener %s on executor %s",
            listener.getClass().getName(), executor.getClass().getName());
      } catch (Throwable ignored) {
        // Isolate hostile Throwable/logging failures so remaining listeners and AbstractFuture
        // cleanup still execute.
      }
    } finally {
      if (wasInterrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private static void runCancelAction(Runnable action) {
    boolean wasInterrupted = Thread.currentThread().isInterrupted();
    try {
      action.run();
    } catch (Throwable t) {
      if (t instanceof InterruptedException) {
        wasInterrupted = true;
      }
      try {
        logger.atWarning().atMostEvery(1, MINUTES).withCause(t).log(
            "Exception while signalling cooperative cancellation");
      } catch (Throwable ignored) {
        // Isolate hostile Throwable/logging failures so cancellation and listener dispatch still
        // complete.
      }
    } finally {
      if (wasInterrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
