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

import com.google.errorprone.annotations.ThreadSafe;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.locks.LockSupport;
import org.jspecify.annotations.Nullable;

/**
 * Lazy per-strand lifecycle event tracker enforcing causal {@code strandCreate -> [strandStart] ->
 * strandComplete} ordering, single-shot completion emission, and {@link TimingMode} compliance.
 *
 * <p>{@link #createIfEnabled(ExecutionContext)} returns {@code null} when the execution tree uses
 * {@link EventListener#EMPTY} so the default path incurs zero allocation, the compact untimed base
 * class when timing is disabled or not sampled, and {@link Timed} only when timing is active.
 *
 * <p>Uses a lock-free creator-handoff protocol rather than {@code synchronized} methods so the
 * launching virtual thread never contends on a Java monitor (preventing JEP 491 unmounting inside
 * non-blocking launch calls such as cross-tree {@link AsyncStrand#tryStartWithSnapshot} or
 * zero-queue bridged launches per {@code [CORE-EXEC-2]}) and never holds a spin-gate across {@link
 * EventListener} callbacks. Threading contract: {@link #onCreated()} / {@link
 * #onCreatedAndStarted()} execute on the launching thread; for {@code READY} strands, {@link
 * #onStarted()} and {@link #onCompleted(Strand.State, boolean)} execute sequentially on the
 * strand's virtual thread; for zero-queue {@code RUNNING} strands, {@link #onCompleted} may run
 * either synchronously inline on the launching thread (direct-executor callback) or concurrently on
 * an external completion thread.
 */
@ThreadSafe
sealed class StrandEventTracker permits StrandEventTracker.Timed {

  private static final Object INIT_DONE = new Object();
  private static final Object INIT_ABORTED = new Object();

  private static final VarHandle INIT_STATE_HANDLE;
  private static final VarHandle START_CLAIMED_HANDLE;
  private static final VarHandle COMPLETE_CLAIMED_HANDLE;

  static {
    try {
      MethodHandles.Lookup lookup = MethodHandles.lookup();
      INIT_STATE_HANDLE = lookup.findVarHandle(StrandEventTracker.class, "initState", Object.class);
      START_CLAIMED_HANDLE =
          lookup.findVarHandle(StrandEventTracker.class, "startClaimed", boolean.class);
      COMPLETE_CLAIMED_HANDLE =
          lookup.findVarHandle(StrandEventTracker.class, "completeClaimed", boolean.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private static final class Waiter {
    final Thread thread;
    final @Nullable Waiter next;

    Waiter(Thread thread, @Nullable Waiter next) {
      this.thread = thread;
      this.next = next;
    }
  }

  final ExecutionContext ctx;

  // Written on construction thread; compared only by identity against Thread.currentThread() to
  // detect synchronous direct-executor completion before onCreatedAndStarted() returns, then
  // cleared before publishing INIT_DONE so exited threads are never retained.
  @SuppressWarnings("ThreadSafe") // Identity-only self-check on creator thread; cleared at INIT_DONE.
  private volatile @Nullable Thread creatorThread;

  @SuppressWarnings("ThreadSafe") // VarHandle guarded: null -> Waiter stack -> INIT_DONE | INIT_ABORTED.
  private volatile @Nullable Object initState;

  @SuppressWarnings("ThreadSafe") // VarHandle single-shot guard for READY -> RUNNING strandStart.
  private volatile boolean startClaimed;

  @SuppressWarnings("ThreadSafe") // VarHandle single-shot guard for strandComplete.
  private volatile boolean completeClaimed;

  static @Nullable StrandEventTracker createIfEnabled(ExecutionContext ctx) {
    if (!ctx.hasEventListener()) {
      return null;
    }
    return ctx.shouldTime() ? new Timed(ctx) : new StrandEventTracker(ctx);
  }

  private StrandEventTracker(ExecutionContext ctx) {
    this.ctx = ctx;
    this.creatorThread = Thread.currentThread();
  }

  /** Captures the pre-launch timestamp used to compute queue delay when timing is enabled. */
  void recordCreateTime() {}

  /**
   * Emits {@code strandCreate()} on the launching thread for a strand launched in {@code READY} and
   * releases any child thread waiting for causal creation ordering.
   */
  void onCreated() {
    Object state = initState;
    if (state == INIT_DONE || state == INIT_ABORTED) {
      return;
    }
    try {
      ctx.fireStrandCreateEvent();
    } finally {
      publishInitDone();
    }
  }

  /**
   * Emits {@code strandCreate()} followed by {@code strandStart(UNTIMED_NANOS)} on the launching
   * thread for a zero-queue strand launched directly in {@code RUNNING} (no-op if synchronous
   * direct-executor completion already emitted creation on this thread), then releases any external
   * completion thread waiting for causal ordering.
   */
  void onCreatedAndStarted() {
    Object state = initState;
    if (state == INIT_DONE || state == INIT_ABORTED) {
      return;
    }
    try {
      emitCreateAndUntimedStart();
    } finally {
      publishInitDone();
    }
  }

  /**
   * Releases any threads parked in {@link #awaitInitDone()} after a synchronously rejected strand
   * launch without emitting any {@link EventListener} callbacks.
   */
  void abortBeforeCreated() {
    if (initState == INIT_DONE || initState == INIT_ABORTED) {
      return;
    }
    this.creatorThread = null;
    Object prev = INIT_STATE_HANDLE.getAndSet(this, INIT_ABORTED);
    for (Waiter w = prev instanceof Waiter head ? head : null; w != null; w = w.next) {
      LockSupport.unpark(w.thread);
    }
  }

  /**
   * Emits {@code strandStart(delayNanos)} upon transitioning {@code READY -> RUNNING}, parking
   * uninterruptibly only if the launching thread has not yet finished {@link #onCreated()}.
   */
  final void onStarted() {
    if (completeClaimed || !START_CLAIMED_HANDLE.compareAndSet(this, false, true)) {
      return;
    }
    if (!awaitInitDone()) {
      return;
    }
    ctx.fireStrandStartEvent(onStartNanos());
  }

  /**
   * Emits {@code strandComplete(runtimeNanos, finalState)} idempotently at most once.
   *
   * @param guaranteeStartBeforeComplete {@code true} for zero-queue {@code RUNNING} strands that
   *     must emit untimed {@code strandStart} before {@code strandComplete}; {@code false} for
   *     {@code READY} strands whose pre-cancellation omits {@code strandStart}
   */
  final void onCompleted(Strand.State finalState, boolean guaranteeStartBeforeComplete) {
    if (!COMPLETE_CLAIMED_HANDLE.compareAndSet(this, false, true)) {
      return;
    }
    Object state = initState;
    if (state == INIT_ABORTED) {
      return;
    }
    if (state != INIT_DONE) {
      if (Thread.currentThread() == creatorThread) {
        // Synchronous inline completion on the creator thread (e.g., direct-executor listener
        // firing before onCreatedAndStarted() returns): emit causal prefix inline to avoid
        // self-deadlock, then publish INIT_DONE so the trailing onCreatedAndStarted() is a no-op.
        if (guaranteeStartBeforeComplete) {
          onCreatedAndStarted();
        } else {
          onCreated();
        }
      } else if (!awaitInitDone()) {
        return;
      }
    }
    ctx.fireStrandCompleteEvent(onCompleteNanos(), finalState);
  }

  private void emitCreateAndUntimedStart() {
    ctx.fireStrandCreateEvent();
    if (START_CLAIMED_HANDLE.compareAndSet(this, false, true)) {
      onUntimedStart();
      ctx.fireStrandStartEvent(EventListener.UNTIMED_NANOS);
    }
  }

  private void publishInitDone() {
    this.creatorThread = null;
    Object prev = INIT_STATE_HANDLE.getAndSet(this, INIT_DONE);
    for (Waiter w = prev instanceof Waiter head ? head : null; w != null; w = w.next) {
      LockSupport.unpark(w.thread);
    }
  }

  // Restoring the thread's interrupt status after uninterruptible park waiting for strandCreate.
  @SuppressWarnings("Interruption")
  private boolean awaitInitDone() {
    Object cur = initState;
    if (cur == INIT_DONE) {
      return true;
    }
    if (cur == INIT_ABORTED) {
      return false;
    }
    Thread current = Thread.currentThread();
    while (true) {
      cur = initState;
      if (cur == INIT_DONE) {
        return true;
      }
      if (cur == INIT_ABORTED) {
        return false;
      }
      Waiter next = new Waiter(current, cur instanceof Waiter w ? w : null);
      @SuppressWarnings("nullness") // VarHandle.compareAndSet accepts null expected value.
      boolean pushed = INIT_STATE_HANDLE.compareAndSet(this, cur, next);
      if (pushed) {
        break;
      }
    }
    boolean interrupted = false;
    try {
      while (initState != INIT_DONE && initState != INIT_ABORTED) {
        if (Thread.interrupted()) {
          interrupted = true;
        }
        if (initState != INIT_DONE && initState != INIT_ABORTED) {
          LockSupport.park(this);
        }
      }
    } finally {
      if (interrupted) {
        current.interrupt();
      }
    }
    return initState == INIT_DONE;
  }

  long onStartNanos() {
    return EventListener.UNTIMED_NANOS;
  }

  void onUntimedStart() {}

  long onCompleteNanos() {
    return EventListener.UNTIMED_NANOS;
  }

  @ThreadSafe
  static final class Timed extends StrandEventTracker {

    // Intentional scope boundary: raw System.nanoTime() timestamps use EventListener.UNTIMED_NANOS
    // (-1L) as the "unrecorded" sentinel to avoid adding extra boolean fields per timed strand.
    // Aliasing System.nanoTime() == -1L has 1-in-2^64 probability and at worst emits a single
    // untimed telemetry sample without affecting execution.
    @SuppressWarnings("ThreadSafe") // Written once pre-start before child thread launch (happens-before).
    private volatile long createNanos = EventListener.UNTIMED_NANOS;

    @SuppressWarnings("ThreadSafe") // Written once on start before INIT_DONE/completion (happens-before).
    private volatile long startNanos = EventListener.UNTIMED_NANOS;

    private Timed(ExecutionContext ctx) {
      super(ctx);
    }

    @Override
    void recordCreateTime() {
      createNanos = System.nanoTime();
    }

    @Override
    long onStartNanos() {
      long now = System.nanoTime();
      startNanos = now;
      long created = createNanos;
      return created != EventListener.UNTIMED_NANOS
          ? Math.max(0L, now - created)
          : EventListener.UNTIMED_NANOS;
    }

    @Override
    void onUntimedStart() {
      startNanos = System.nanoTime();
    }

    @Override
    long onCompleteNanos() {
      long started = startNanos;
      return started != EventListener.UNTIMED_NANOS
          ? Math.max(0L, System.nanoTime() - started)
          : EventListener.UNTIMED_NANOS;
    }
  }
}
