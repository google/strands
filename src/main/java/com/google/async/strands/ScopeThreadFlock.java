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
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.concurrent.locks.LockSupport;
import org.jspecify.annotations.Nullable;

/**
 * A lightweight grouping of virtual threads for a {@link Scope}.
 *
 * <p>Tracks registered threads in an identity set guarded by a non-unmounting {@link VarHandle} CAS
 * spin-gate (the same pattern as {@link SequentialExecutor}), and parks the owner via {@link
 * LockSupport} while {@link #close()} waits for them to unregister.
 */
@ThreadSafe
final class ScopeThreadFlock implements AutoCloseable {

  private static final GoogleLogger logger = GoogleLogger.forEnclosingClass();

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

  // Why a spin-gate around an identity set rather than a ConcurrentHashMap key set:
  //
  // 1. ConcurrentHashMap guards each hash bin with a monitor. A virtual thread that contends on one
  //    (for example a task registering a child while a framework thread, which runs outside the
  //    tree's sequential carrier, unregisters itself) unmounts, which would make registration a
  //    hidden suspension point for strands. Nothing blocks or unmounts while holding this gate.
  // 2. The shutdown check, the set update and the emptiness check happen in one critical section.
  //    A registration therefore either lands before shutdown() or is rejected with nothing to roll
  //    back, and an OutOfMemoryError while inserting leaves the set unchanged (the only allocation
  //    is the backing table growing, which happens before anything is stored).
  // 3. The set compares threads by identity, so a Thread subclass's hashCode() or equals() never
  //    runs, in particular not under the gate.
  //
  // The gate is only ever held for in-memory operations on the set (constant time, apart from the
  // snapshot taken by interruptAll()); anything that can run other code (Thread.interrupt(),
  // LockSupport.unpark(), building an exception message) happens after it is released.
  @SuppressWarnings("ThreadSafe") // Non-unmounting VarHandle spin-gate.
  private volatile boolean gateLocked;

  @SuppressWarnings("ThreadSafe") // Guarded by gateLocked spin-gate.
  private final Set<Thread> registeredThreads = Collections.newSetFromMap(new IdentityHashMap<>());

  @SuppressWarnings("ThreadSafe") // Written under the gateLocked spin-gate; volatile for isShutdown().
  private volatile boolean shutdown;

  @SuppressWarnings("ThreadSafe") // Owner-confined write after drain loop completes; volatile for readers.
  private volatile boolean closed;

  ScopeThreadFlock(Thread owner) {
    this.owner = requireNonNull(owner, "owner");
  }

  // Temporary compatibility constructor until Scope migrates to ScopeThreadFlock(Thread).
  ScopeThreadFlock(@Nullable String unusedName) {
    this(Thread.currentThread());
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
   * Registers a thread with this flock.
   *
   * @throws IllegalStateException if this flock is already shutdown or closed, or if {@code thread}
   *     is already registered in this flock
   */
  void register(Thread thread) {
    checkState(tryRegister(thread), "Flock is shutdown or closed");
  }

  /**
   * Attempts to register a thread with this flock, returning {@code false} if this flock is already
   * shutdown or closed.
   *
   * <p>Registration is atomic with respect to {@link #shutdown()}: a call that returns {@code true}
   * registered {@code thread} before shutdown, so a later {@link #interruptAll()} reaches it and
   * {@link #close()} waits for it. Callers should register unstarted threads before starting them.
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
      added = registeredThreads.add(thread);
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
    acquireGate();
    try {
      // Wake the owner only for the removal that empties a shut-down flock. close() shuts down
      // before it first checks for emptiness, so the owner cannot be waiting on an open flock, and
      // waking it at any other time would hand it a permit it is not waiting for. The owner can
      // still be left an unused permit if the flock empties after shutdown() but before close()
      // parks; close() re-checks in a loop, and like any park() caller the owner must tolerate a
      // spurious wake-up later.
      unparkOwner = registeredThreads.remove(thread) && shutdown && registeredThreads.isEmpty();
    } finally {
      releaseGate();
    }
    if (unparkOwner) {
      Exceptions.runIsolated(
          () -> LockSupport.unpark(owner), failure -> logUnparkFailure(owner, failure));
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

  /** Interrupts all active threads currently registered in this flock. */
  @SuppressWarnings("Interruption") // Intentionally interrupting the threads.
  void interruptAll() {
    Thread[] snapshot;
    acquireGate();
    try {
      // Equivalent-mutant fast path: avoids allocating Thread[0] and scanning IdentityHashMap's
      // peak-sized backing table under the spin-gate on the common empty-flock exit path.
      if (registeredThreads.isEmpty()) {
        return;
      }
      snapshot = registeredThreads.toArray(new Thread[0]);
    } finally {
      releaseGate();
    }
    // Interrupting a virtual thread can resubmit it to its scheduler or invoke an NIO interrupt
    // blocker, so it happens outside the gate and isolates per-thread failures so every remaining
    // thread in the snapshot still receives interruption. A thread may therefore be interrupted
    // after its unregister() has returned; Scope tolerates this because unregistering is the last
    // thing each of its threads does.
    for (Thread thread : snapshot) {
      Exceptions.runIsolated(thread::interrupt, failure -> logInterruptFailure(thread, failure));
    }
  }

  // Logs thread name only: Thread.getName() is final, avoiding hostile Thread.toString() overrides.
  private static void logUnparkFailure(Thread owner, Throwable failure) {
    logger.atSevere().atMostEvery(1, MINUTES).withCause(failure).log(
        "Unexpected exception unparking flock owner %s", owner.getName());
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
