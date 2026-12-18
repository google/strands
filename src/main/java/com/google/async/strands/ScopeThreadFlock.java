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

import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MINUTES;

import com.google.common.flogger.GoogleLogger;
import com.google.errorprone.annotations.ThreadSafe;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.IdentityHashMap;
import java.util.concurrent.locks.LockSupport;

/**
 * A lightweight grouping of virtual threads for a {@link Scope}.
 *
 * <p>Tracks registered threads and their per-thread interrupt-sealing state in an identity map
 * guarded by a non-unmounting {@link VarHandle} CAS spin-gate (the same pattern as {@link
 * SequentialExecutor}), and parks the owner via {@link LockSupport} while {@link #close()} waits
 * for them to unregister.
 */
@ThreadSafe
final class ScopeThreadFlock implements AutoCloseable {

  private static final GoogleLogger logger = GoogleLogger.forEnclosingClass();

  private static final Object INTERRUPT_SEALED = new Object();

  private static final VarHandle GATE_LOCKED_HANDLE;

  static {
    try {
      GATE_LOCKED_HANDLE =
          MethodHandles.lookup().findVarHandle(ScopeThreadFlock.class, "gateLocked", boolean.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private final Thread owner;

  // Why a spin-gate around an identity map rather than a ConcurrentHashMap:
  //
  // 1. ConcurrentHashMap guards each hash bin with a monitor. A virtual thread that contends on one
  //    (for example a task registering a child while a framework thread, which runs outside the
  //    tree's sequential carrier, unregisters itself) unmounts, which would make registration a
  //    hidden suspension point for strands. Nothing blocks or unmounts while holding this gate.
  // 2. The shutdown check, the map update and the emptiness check happen in one critical section.
  //    A registration therefore either lands before shutdown() or is rejected with nothing to roll
  //    back, and an OutOfMemoryError while inserting leaves the map unchanged (the only allocation
  //    is the backing table growing, which happens before anything is stored).
  // 3. The map compares threads by identity, so a Thread subclass's hashCode() or equals() never
  //    runs, in particular not under the gate.
  //
  // The gate is only ever held for in-memory operations on the map (constant time, apart from the
  // snapshot taken by interruptAll()); anything that can run other code (Thread.interrupt(),
  // LockSupport.unpark(), building an exception message) happens after it is released.
  @SuppressWarnings("ThreadSafe") // Non-unmounting VarHandle spin-gate.
  private volatile boolean gateLocked;

  // Value encoding per registered thread (guarded by gateLocked spin-gate):
  //   Integer 0          : registered, interrupts allowed, 0 in-flight interrupts (JLS-cached)
  //   Integer (+k, k > 0): registered, interrupts allowed, k in-flight interrupts
  //   Integer (-k, k > 0): registered, interrupts sealed, k in-flight interrupts (thread may park)
  //   INTERRUPT_SEALED   : registered, interrupts sealed, 0 in-flight interrupts
  @SuppressWarnings("ThreadSafe") // Guarded by gateLocked spin-gate.
  private final IdentityHashMap<Thread, Object> registeredThreads = new IdentityHashMap<>();

  @SuppressWarnings("ThreadSafe") // Written under the gateLocked spin-gate; volatile for isShutdown().
  private volatile boolean shutdown;

  @SuppressWarnings("ThreadSafe") // Owner-confined write after drain loop completes; volatile for readers.
  private volatile boolean closed;

  ScopeThreadFlock(Thread owner) {
    this.owner = requireNonNull(owner, "owner");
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

  /** Returns the number of active threads in this flock. */
  int threadCount() {
    acquireGate();
    try {
      return registeredThreads.size();
    } finally {
      releaseGate();
    }
  }

  /**
   * Attempts to register a thread with this flock, returning {@code false} if this flock is already
   * shutdown or closed.
   *
   * <p>Registration is atomic with respect to {@link #shutdown()}: a call that returns {@code true}
   * registered {@code thread} before shutdown, so a later {@link #interruptAll()} reaches it and
   * {@link #close()} waits for it. Callers should register each fresh unstarted {@link Thread}
   * instance at most once per flock before starting it.
   *
   * @throws IllegalStateException if {@code thread} is already registered in this flock
   */
  boolean tryRegister(Thread thread) {
    requireNonNull(thread, "thread");
    boolean added;
    acquireGate();
    try {
      if (shutdown) {
        return false;
      }
      added = registeredThreads.putIfAbsent(thread, 0) == null;
    } finally {
      releaseGate();
    }
    checkState(added, "Thread is already registered: %s", thread);
    return true;
  }

  /** Unregisters a thread from this flock; a no-op if {@code thread} is not registered. */
  void unregister(Thread thread) {
    requireNonNull(thread, "thread");
    boolean unparkOwner;
    boolean unparkTarget;
    acquireGate();
    try {
      Object removed = registeredThreads.remove(thread);
      // Wake the owner only for the removal that empties a shut-down flock. close() shuts down
      // before it first checks for emptiness, so the owner cannot be waiting on an open flock, and
      // waking it at any other time would hand it a permit it is not waiting for. The owner can
      // still be left an unused permit if the flock empties after shutdown() but before close()
      // parks; close() re-checks in a loop, and like any park() caller the owner must tolerate a
      // spurious wake-up later.
      unparkOwner = removed != null && shutdown && registeredThreads.isEmpty();
      // Intentionally self-defending beyond Scope's self-unregister discipline: if a direct caller
      // ever unregisters a thread cross-thread while it is parked in sealCurrentThreadInterrupts(),
      // unparking it here prevents an indefinite park without extra state or locks.
      unparkTarget = removed instanceof Integer count && count < 0;
    } finally {
      releaseGate();
    }
    if (unparkTarget) {
      unparkThreadIsolated(thread);
    }
    if (unparkOwner) {
      unparkThreadIsolated(owner);
    }
  }

  /** Transitions this flock to the shutdown state, preventing new threads from being registered. */
  void shutdown() {
    acquireGate();
    try {
      shutdown = true;
    } finally {
      releaseGate();
    }
  }

  /**
   * Shuts down this flock (without interrupting active threads) and waits uninterruptibly until all
   * registered threads have unregistered, preserving the owner thread's interrupted status.
   *
   * <p>Must be called by the flock owner; subsequent calls by the owner are idempotent no-ops.
   *
   * @throws IllegalStateException if the current thread is not the flock owner
   */
  @Override
  public void close() {
    checkState(Thread.currentThread() == owner, "Current thread is not the flock owner");
    if (closed) {
      return;
    }

    shutdown();

    boolean interrupted = false;
    try {
      while (threadCount() > 0) {
        if (Thread.interrupted()) {
          interrupted = true;
          continue;
        }
        LockSupport.park(this);
      }
      closed = true;
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * Interrupts {@code thread} if it is currently registered in this flock and has not sealed
   * interrupts via {@link #sealCurrentThreadInterrupts()}, isolating any throw from {@link
   * Thread#interrupt()}.
   */
  void interruptIfUnsealed(Thread thread) {
    requireNonNull(thread, "thread");
    boolean claimed = false;
    acquireGate();
    try {
      if (registeredThreads.get(thread) instanceof Integer count && count >= 0) {
        registeredThreads.put(thread, count + 1);
        claimed = true;
      }
    } finally {
      releaseGate();
    }
    if (!claimed) {
      return;
    }
    try {
      interruptThreadIsolated(thread);
    } finally {
      releaseInFlightInterrupt(thread);
    }
  }

  /**
   * Permanently seals Strands-internal virtual-thread interruption for the calling thread in this
   * flock and uninterruptibly drains any already in-flight {@link #interruptIfUnsealed(Thread)} or
   * {@link #interruptAll()} calls targeting it, preserving the calling thread's interrupt status.
   *
   * <p>The thread remains registered in this flock until {@link #unregister(Thread)} so {@link
   * #close()} still waits for Stage 5 finalization (listeners or unhandled-exception handlers) to
   * complete.
   */
  void sealCurrentThreadInterrupts() {
    Thread self = Thread.currentThread();
    boolean mustWait = false;
    acquireGate();
    try {
      if (registeredThreads.get(self) instanceof Integer count) {
        if (count == 0) {
          registeredThreads.put(self, INTERRUPT_SEALED);
        } else {
          // Guard count > 0 so abnormal re-entry during SEALING(-k) preserves monotonic sealing
          // instead of negating -k back to +k (unsealing).
          if (count > 0) {
            registeredThreads.put(self, -count);
          }
          mustWait = true;
        }
      }
    } finally {
      releaseGate();
    }
    if (!mustWait) {
      return;
    }
    // Unmountably await in-flight cross-thread interrupt() calls so a sibling VT that unmounts
    // inside an interrupt blocker or logging can remount and release its slot without deadlocking
    // the single-execution permit. Preserve interrupt status around LockSupport.park so callers
    // can observe or explicitly scrub interrupt status after sealing.
    boolean wasInterrupted = false;
    try {
      while (isSealDrainPending(self)) {
        if (Thread.interrupted()) {
          wasInterrupted = true;
          continue;
        }
        LockSupport.park(this);
      }
    } finally {
      if (wasInterrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /** Interrupts all currently registered threads in this flock that have not sealed interrupts. */
  void interruptAll() {
    Thread[] snapshot;
    acquireGate();
    try {
      // Equivalent-mutant fast path: avoids allocating Thread[0] and scanning IdentityHashMap's
      // peak-sized backing table under the spin-gate on the common empty-flock exit path.
      if (registeredThreads.isEmpty()) {
        return;
      }
      snapshot = registeredThreads.keySet().toArray(new Thread[0]);
    } finally {
      releaseGate();
    }
    // Interrupting a virtual thread can resubmit it to its scheduler or invoke an NIO interrupt
    // blocker, so each thread is claimed, interrupted under passive isolation, and released outside
    // the snapshot gate via interruptIfUnsealed(). Threads that seal or unregister before the loop
    // reaches them are skipped cleanly, and any in-flight interrupt is drained by
    // sealCurrentThreadInterrupts().
    for (Thread thread : snapshot) {
      interruptIfUnsealed(thread);
    }
  }

  private boolean isSealDrainPending(Thread thread) {
    acquireGate();
    try {
      return registeredThreads.get(thread) instanceof Integer count && count < 0;
    } finally {
      releaseGate();
    }
  }

  private void releaseInFlightInterrupt(Thread thread) {
    boolean unparkTarget;
    acquireGate();
    try {
      unparkTarget = decrementInFlightLocked(thread);
    } finally {
      releaseGate();
    }
    if (unparkTarget) {
      unparkThreadIsolated(thread);
    }
  }

  private boolean decrementInFlightLocked(Thread thread) {
    // Intentionally self-defending beyond tryRegister's single-use Thread contract: checking
    // count == 0 prevents decrementing past zero if a direct caller unregisters and re-registers
    // the same Thread instance while an interrupt is still in flight.
    if (!(registeredThreads.get(thread) instanceof Integer count) || count == 0) {
      return false;
    }
    if (count > 0) {
      registeredThreads.put(thread, count - 1);
      return false;
    }
    if (count == -1) {
      registeredThreads.put(thread, INTERRUPT_SEALED);
      return true;
    }
    registeredThreads.put(thread, count + 1);
    return false;
  }

  private static void unparkThreadIsolated(Thread thread) {
    Exceptions.runIsolated(
        () -> LockSupport.unpark(thread), failure -> logUnparkFailure(thread, failure));
  }

  @SuppressWarnings("Interruption") // Intentionally interrupting registered flock threads.
  private static void interruptThreadIsolated(Thread thread) {
    Exceptions.runIsolated(thread::interrupt, failure -> logInterruptFailure(thread, failure));
  }

  // Logs thread name only: Thread.getName() is final, avoiding hostile Thread.toString() overrides.
  private static void logUnparkFailure(Thread thread, Throwable failure) {
    logger.atSevere().atMostEvery(1, MINUTES).withCause(failure).log(
        "Unexpected exception unparking thread %s", thread.getName());
  }

  // Logs thread name only: Thread.getName() is final, avoiding hostile Thread.toString() overrides.
  private static void logInterruptFailure(Thread thread, Throwable failure) {
    logger.atSevere().atMostEvery(1, MINUTES).withCause(failure).log(
        "Unexpected exception interrupting flock thread %s", thread.getName());
  }

  boolean isShutdown() {
    return shutdown;
  }

  boolean isClosed() {
    return closed;
  }
}
