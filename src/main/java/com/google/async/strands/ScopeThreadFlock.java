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

import com.google.errorprone.annotations.ThreadSafe;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.LockSupport;
import org.jspecify.annotations.Nullable;

/**
 * A lightweight grouping of virtual threads for a {@link Scope}.
 *
 * <p>Tracks active threads using a concurrent set of {@link Thread} instances and coordinates
 * shutdown and thread completion using a single atomic state word and {@link LockSupport}.
 */
@ThreadSafe
final class ScopeThreadFlock implements AutoCloseable {

  private static final int SHUTDOWN_BIT = Integer.MIN_VALUE;
  private static final int COUNT_MASK = Integer.MAX_VALUE;

  private static final VarHandle STATE_HANDLE;

  static {
    try {
      STATE_HANDLE =
          MethodHandles.lookup().findVarHandle(ScopeThreadFlock.class, "state", int.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private final Thread owner;

  private final ConcurrentHashMap.KeySetView<Thread, Boolean> registeredThreads =
      ConcurrentHashMap.newKeySet();

  // Packs SHUTDOWN_BIT (sign bit) and 31-bit active thread count (bits 0..30).
  @SuppressWarnings("ThreadSafe") // VarHandle guarded.
  private volatile int state;

  @SuppressWarnings("ThreadSafe") // Owner-confined write after drain loop completes; volatile for readers.
  private volatile boolean closed;

  ScopeThreadFlock(Thread owner) {
    this.owner = requireNonNull(owner, "owner");
  }

  // Temporary compatibility constructor until Scope migrates to ScopeThreadFlock(Thread).
  ScopeThreadFlock(@Nullable String unusedName) {
    this(Thread.currentThread());
  }

  /** Returns the number of active threads in this flock. */
  int threadCount() {
    return state & COUNT_MASK;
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
   * <p>Callers should register unstarted threads before starting them (or tolerate a shutdown
   * interrupt if this call races with {@link #shutdown()} and {@link #interruptAll()} during
   * rollback), and must not invoke {@link #unregister(Thread)} for {@code thread} until this call
   * has returned {@code true}.
   *
   * @throws IllegalStateException if {@code thread} is already registered in this flock
   */
  boolean tryRegister(Thread thread) {
    requireNonNull(thread, "thread");
    while (true) {
      int current = state;
      if ((current & SHUTDOWN_BIT) != 0) {
        return false;
      }
      checkState((current & COUNT_MASK) < COUNT_MASK, "Flock thread count overflow");
      if (STATE_HANDLE.compareAndSet(this, current, current + 1)) {
        break;
      }
    }
    boolean added = false;
    boolean registered = false;
    try {
      added = registeredThreads.add(thread);
      if (!added) {
        throw new IllegalStateException("Thread is already registered: " + thread);
      }
      // Re-check SHUTDOWN_BIT after set insertion so shutdown() -> interruptAll() cannot miss a
      // thread whose insertion raced with shutdown().
      if ((state & SHUTDOWN_BIT) == 0) {
        registered = true;
      }
      return registered;
    } finally {
      if (!registered) {
        if (!added || registeredThreads.remove(thread)) {
          decrementThreadCount();
        }
      }
    }
  }

  /** Unregisters a thread from this flock. */
  void unregister(Thread thread) {
    requireNonNull(thread, "thread");
    if (registeredThreads.remove(thread)) {
      decrementThreadCount();
    }
  }

  private void decrementThreadCount() {
    int next = (int) STATE_HANDLE.getAndAdd(this, -1) - 1;
    // Only unpark owner once SHUTDOWN_BIT is set and active count reaches 0 (avoiding spurious
    // wakeups on open-flock 1 -> 0 transitions; close() sets SHUTDOWN_BIT before checking count).
    if (next == SHUTDOWN_BIT) {
      LockSupport.unpark(owner);
    }
  }

  /** Transitions this flock to the shutdown state, preventing new threads from being registered. */
  public void shutdown() {
    var _ = (int) STATE_HANDLE.getAndBitwiseOr(this, SHUTDOWN_BIT);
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
      while ((state & COUNT_MASK) > 0) {
        if (Thread.interrupted()) {
          interrupted = true;
          continue;
        }
        LockSupport.park();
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
  public void interruptAll() {
    for (Thread thread : registeredThreads) {
      thread.interrupt();
    }
  }

  public boolean isShutdown() {
    return (state & SHUTDOWN_BIT) != 0;
  }

  public boolean isClosed() {
    return closed;
  }
}
