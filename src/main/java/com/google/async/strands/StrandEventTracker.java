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

import static java.util.concurrent.TimeUnit.MINUTES;

import com.google.common.flogger.GoogleLogger;
import com.google.errorprone.annotations.CanIgnoreReturnValue;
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
 * #onStarted()} and {@link #onCompleted(Strand.State)} execute sequentially on the strand's virtual
 * thread; for zero-queue {@code RUNNING} strands, {@link #onCompleted} may run either synchronously
 * inline on the launching thread (direct-executor callback) or concurrently on an external
 * completion thread.
 */
@ThreadSafe
sealed class StrandEventTracker permits StrandEventTracker.Timed {

  enum InterruptHandling {
    /** Leaves thread interrupt status untouched across {@code strandComplete}. */
    PRESERVE,
    /**
     * Scrubs and discards any pending interrupt before {@code strandComplete} (exiting {@link
     * AsyncStrand} virtual thread in Stage 5 per {@code [CORE-FAIL-4]} #2).
     */
    SCRUB_AND_DISCARD,
    /**
     * Scrubs any pending interrupt strictly across {@code strandComplete} and restores it in {@code
     * finally} so live returning threads preserve concurrent interrupts ({@code [ENV-HOOK-1]}).
     */
    SCRUB_AND_RESTORE
  }

  private static final GoogleLogger logger = GoogleLogger.forEnclosingClass();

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
  // cleared before publishing INIT_DONE / INIT_ABORTED so exited threads are never retained.
  @SuppressWarnings("ThreadSafe") // Identity-only self-check on creator thread; cleared at INIT_DONE/ABORTED.
  private volatile @Nullable Thread creatorThread;

  @SuppressWarnings("ThreadSafe") // VarHandle guarded: null -> Waiter stack -> INIT_DONE | INIT_ABORTED.
  private volatile @Nullable Object initState;

  @SuppressWarnings("ThreadSafe") // VarHandle single-shot guard for READY -> RUNNING strandStart.
  private volatile boolean startClaimed;

  @SuppressWarnings("ThreadSafe") // VarHandle single-shot guard for strandComplete.
  private volatile boolean completeClaimed;

  // Creator-thread-confined slots deferring any synchronous creator-thread onCompleted() before
  // emitStartup() finishes (pre-registration direct-executor callbacks or re-entrant callbacks
  // inside strandCreate/strandStart) until INIT_DONE commits, or discarded on abortBeforeCreated().
  @SuppressWarnings("ThreadSafe") private Strand.@Nullable State pendingInlineCompleteState;
  @SuppressWarnings("ThreadSafe") private @Nullable InterruptHandling pendingInlineInterruptHandling;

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
   * Emits {@code strandCreate()} on the launching thread for a strand launched in {@code READY},
   * releases any child thread waiting for causal creation ordering, and flushes any deferred
   * creator-thread completion.
   */
  void onCreated() {
    var _ = emitStartup(/* emitUntimedStart= */ false);
  }

  /**
   * Emits {@code strandCreate()} followed by {@code strandStart(UNTIMED_NANOS)} on the launching
   * thread for a zero-queue strand launched directly in {@code RUNNING}, releases any external
   * completion thread waiting for causal ordering, and flushes any deferred creator-thread
   * completion.
   *
   * @return {@code true} if a deferred creator-thread {@code strandComplete} was flushed (so no
   *     further tracker events will ever be emitted), {@code false} otherwise
   */
  @CanIgnoreReturnValue
  boolean onCreatedAndStarted() {
    return emitStartup(/* emitUntimedStart= */ true);
  }

  private boolean emitStartup(boolean emitUntimedStart) {
    if (isInitTerminal(initState)) {
      return false;
    }
    try {
      ctx.fireStrandCreateEvent();
      if (emitUntimedStart && START_CLAIMED_HANDLE.compareAndSet(this, false, true)) {
        onUntimedStart();
        ctx.fireStrandStartEvent(EventListener.UNTIMED_NANOS);
      }
    } finally {
      publishInitTerminal(INIT_DONE);
    }
    Strand.State pending = this.pendingInlineCompleteState;
    InterruptHandling pendingInterruptHandling = this.pendingInlineInterruptHandling;
    if (pending != null) {
      this.pendingInlineCompleteState = null;
      this.pendingInlineInterruptHandling = null;
      if (initState == INIT_DONE) {
        fireCompleteWithInterruptHandling(
            pending,
            pendingInterruptHandling != null
                ? pendingInterruptHandling
                : InterruptHandling.PRESERVE);
      }
      return true;
    }
    return false;
  }

  /**
   * Aborts lifecycle tracking when strand launch fails synchronously before creation commits,
   * suppressing any subsequent or deferred {@code strandComplete} emission and unparking any
   * external thread waiting in {@link #awaitInitDone()}.
   */
  final void abortBeforeCreated() {
    this.pendingInlineCompleteState = null;
    this.pendingInlineInterruptHandling = null;
    publishInitTerminal(INIT_ABORTED);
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
   * Emits {@code strandComplete(runtimeNanos, finalState)} idempotently at most once, deferring
   * synchronous creator-thread completions until {@link #onCreated()} / {@link
   * #onCreatedAndStarted()} commits {@code INIT_DONE} (or discarding them on {@link
   * #abortBeforeCreated()}).
   *
   * @return {@code true} when completion finished or was suppressed (caller may release its tracker
   *     reference), or {@code false} when completion was deferred for {@link
   *     #onCreatedAndStarted()} / {@link #onCreated()} to flush on the creator thread
   */
  @CanIgnoreReturnValue
  final boolean onCompleted(Strand.State finalState) {
    return onCompleted(finalState, InterruptHandling.PRESERVE);
  }

  /**
   * Emits {@code strandComplete(runtimeNanos, finalState)} idempotently at most once.
   *
   * @param interruptHandling controls thread interrupt scrubbing around {@code
   *     EventListener.strandComplete} (including after {@link #awaitInitDone()} or deferred inline
   *     flush) per {@code [CORE-FAIL-4]} #2 and {@code [ENV-HOOK-1]}
   * @return {@code true} when completion finished or was suppressed after startup reached a
   *     terminal state (caller may release its tracker reference), or {@code false} when startup
   *     has not yet completed/aborted (e.g. deferred inline completion or an in-flight first call)
   */
  @CanIgnoreReturnValue
  final boolean onCompleted(Strand.State finalState, InterruptHandling interruptHandling) {
    if (!COMPLETE_CLAIMED_HANDLE.compareAndSet(this, false, true)) {
      return isInitTerminal(initState);
    }
    Object state = initState;
    if (state == INIT_ABORTED) {
      return true;
    }
    if (state != INIT_DONE) {
      if (Thread.currentThread() == creatorThread) {
        this.pendingInlineCompleteState = finalState;
        this.pendingInlineInterruptHandling = interruptHandling;
        return false;
      }
      if (!awaitInitDone()) {
        return true;
      }
    }
    fireCompleteWithInterruptHandling(finalState, interruptHandling);
    return true;
  }

  private void fireCompleteWithInterruptHandling(
      Strand.State finalState, InterruptHandling interruptHandling) {
    switch (interruptHandling) {
      case PRESERVE -> ctx.fireStrandCompleteEvent(onCompleteNanos(), finalState);
      case SCRUB_AND_DISCARD -> {
        var _ = Thread.interrupted();
        ctx.fireStrandCompleteEvent(onCompleteNanos(), finalState);
      }
      case SCRUB_AND_RESTORE -> {
        boolean interrupted = Thread.interrupted();
        try {
          ctx.fireStrandCompleteEvent(onCompleteNanos(), finalState);
        } finally {
          if (interrupted) {
            Thread.currentThread().interrupt();
          }
        }
      }
    }
  }

  private static boolean isInitTerminal(@Nullable Object state) {
    return state == INIT_DONE || state == INIT_ABORTED;
  }

  private void publishInitTerminal(Object terminalState) {
    this.creatorThread = null;
    while (true) {
      Object prev = initState;
      if (isInitTerminal(prev)) {
        return;
      }
      @SuppressWarnings("nullness") // VarHandle.compareAndSet accepts null expected value.
      boolean swapped = INIT_STATE_HANDLE.compareAndSet(this, prev, terminalState);
      if (swapped) {
        for (Waiter w = prev instanceof Waiter head ? head : null; w != null; w = w.next) {
          Thread waiter = w.thread;
          Exceptions.runIsolated(
              () -> LockSupport.unpark(waiter), failure -> logUnparkFailure(waiter, failure));
        }
        return;
      }
    }
  }

  // Logs thread name only: Thread.getName() is final, avoiding hostile Thread.toString() overrides.
  private static void logUnparkFailure(Thread waiter, Throwable failure) {
    logger.atSevere().atMostEvery(1, MINUTES).withCause(failure).log(
        "Unexpected exception unparking strand event waiter %s", waiter.getName());
  }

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
      while (!isInitTerminal(initState)) {
        if (Thread.interrupted()) {
          interrupted = true;
        }
        if (!isInitTerminal(initState)) {
          LockSupport.park(this);
        }
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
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
