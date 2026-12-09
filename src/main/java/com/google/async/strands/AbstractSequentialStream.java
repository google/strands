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

import static java.util.Objects.requireNonNull;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.BaseStream;
import java.util.stream.DoubleStream;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;

/**
 * Shared lifecycle, single-claim, ordering, and close-synchronization base for {@link
 * SequentialOnlyStream} and its primitive stream wrappers.
 *
 * <p>Enforces strictly sequential execution ({@link #parallel()} throws {@link
 * UnsupportedOperationException}), atomic single-traversal claiming via {@link #claimDelegate()},
 * ordering propagation across object and primitive stage transitions, and lock-serialized pipeline
 * teardown via {@link CloseState} without mutating OpenJDK {@code AbstractPipeline} fields.
 */
abstract class AbstractSequentialStream<T extends @Nullable Object, S extends BaseStream<T, S>>
    implements BaseStream<T, S> {

  private static final String PARALLEL_UNSUPPORTED_MESSAGE =
      "Scoped streams do not support parallel execution.";
  private static final String STREAM_LINKED_OR_CONSUMED_MESSAGE =
      "Stream has already been operated upon or closed.";

  /**
   * Shared per-pipeline close synchronization state that owns all registered {@code onClose}
   * handlers (running them at most once in registration order with suppressed-exception composition
   * outside the lock), blocks concurrent {@link #close()} callers uninterruptibly until teardown
   * completes, rejects {@link #onClose(Runnable)} fast once closing begins without deadlocking
   * against in-flight teardown, and rejects post-close operations on any stage with {@link
   * IllegalStateException}.
   */
  static final class CloseState {
    private final @Nullable Runnable preCloseCheck;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition closeDone = lock.newCondition();

    // Written only under lock; volatile for lock-free fast-path checks in checkNotClosing().
    private volatile boolean closing;

    @GuardedBy("lock")
    private @Nullable Thread closingThread;

    @GuardedBy("lock")
    private @Nullable ArrayList<Runnable> closeHandlers;

    CloseState(@Nullable Runnable initialOnClose, @Nullable Runnable preCloseCheck) {
      ArrayList<Runnable> handlers = new ArrayList<>();
      if (initialOnClose != null) {
        handlers.add(initialOnClose);
      }
      this.closeHandlers = handlers;
      this.preCloseCheck = preCloseCheck;
    }

    void checkNotClosing() {
      if (closing) {
        throw new IllegalStateException("Stream has already been closed.");
      }
    }

    void addCloseHandler(Runnable closeHandler) {
      lock.lock();
      try {
        ArrayList<Runnable> handlers = closeHandlers;
        if (handlers == null) {
          throw new IllegalStateException("Stream has already been closed.");
        }
        handlers.add(closeHandler);
      } finally {
        lock.unlock();
      }
    }

    void close() {
      if (preCloseCheck != null) {
        preCloseCheck.run();
      }
      // Hold lock only for O(1) state transitions (never across handler execution) so concurrent
      // onClose() from an unwound producer or helper thread fails fast without deadlock.
      ArrayList<Runnable> handlersToRun = null;
      Thread self = Thread.currentThread();
      lock.lock();
      try {
        if (closeHandlers != null) {
          closing = true;
          closingThread = self;
          handlersToRun = closeHandlers;
          closeHandlers = null;
        } else {
          while (closingThread != null && closingThread != self) {
            closeDone.awaitUninterruptibly();
          }
        }
      } finally {
        lock.unlock();
      }
      if (handlersToRun == null) {
        return;
      }
      Throwable primary = null;
      try {
        for (Runnable handler : handlersToRun) {
          try {
            handler.run();
          } catch (Throwable t) {
            if (primary == null) {
              primary = t;
            } else {
              addSuppressedSafely(primary, t);
            }
          }
        }
      } finally {
        lock.lock();
        try {
          closingThread = null;
          closeDone.signalAll();
        } finally {
          lock.unlock();
        }
      }
      if (primary != null) {
        if (primary instanceof RuntimeException runtimeException) {
          throw runtimeException;
        }
        if (primary instanceof Error error) {
          throw error;
        }
        throw new AssertionError(primary);
      }
    }

    // Reference identity is intentional: Throwable deduplication and cycle checks use identity.
    @SuppressWarnings("ReferenceEquality")
    private static void addSuppressedSafely(Throwable primary, Throwable secondary) {
      if (primary == secondary) {
        return;
      }
      try {
        for (Throwable existing : primary.getSuppressed()) {
          if (existing == secondary) {
            return;
          }
        }
        if (isReachable(secondary, primary)) {
          return;
        }
        primary.addSuppressed(secondary);
      } catch (Throwable ignored) {
        // Match OpenJDK Streams.composeWithExceptions: keep remaining close handlers running.
      }
    }

    // Reference identity is intentional: Throwable reachability graphs are keyed by identity.
    @SuppressWarnings("ReferenceEquality")
    private static boolean isReachable(Throwable start, Throwable target) {
      Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
      ArrayDeque<Throwable> stack = new ArrayDeque<>();
      visited.add(start);
      stack.push(start);
      while (!stack.isEmpty()) {
        Throwable node = stack.pop();
        Throwable cause = node.getCause();
        if (cause != null) {
          if (cause == target) {
            return true;
          }
          if (visited.add(cause)) {
            stack.push(cause);
          }
        }
        for (Throwable sup : node.getSuppressed()) {
          if (sup == target) {
            return true;
          }
          if (visited.add(sup)) {
            stack.push(sup);
          }
        }
      }
      return false;
    }
  }

  private final S delegate;
  final CloseState closeState;
  final boolean ordered;
  private final AtomicBoolean linkedOrConsumed = new AtomicBoolean();

  AbstractSequentialStream(S delegate, CloseState closeState, boolean ordered) {
    this.delegate = delegate;
    this.closeState = closeState;
    this.ordered = ordered;
  }

  abstract S self();

  abstract S wrap(S next, boolean nextOrdered);

  final S wrap(S next) {
    return wrap(next, ordered);
  }

  final <R extends @Nullable Object> Stream<R> wrapObject(Stream<R> next) {
    return new SequentialOnlyStream<>(next, closeState, ordered);
  }

  final IntStream wrapInt(IntStream next) {
    return SequentialOnlyStream.wrapInt(next, closeState, ordered);
  }

  final LongStream wrapLong(LongStream next) {
    return SequentialOnlyStream.wrapLong(next, closeState, ordered);
  }

  final DoubleStream wrapDouble(DoubleStream next) {
    return SequentialOnlyStream.wrapDouble(next, closeState, ordered);
  }

  final S claimDelegate() {
    closeState.checkNotClosing();
    if (!linkedOrConsumed.compareAndSet(false, true)) {
      throw new IllegalStateException(STREAM_LINKED_OR_CONSUMED_MESSAGE);
    }
    return delegate;
  }

  final S requireOpenAndUnlinked() {
    closeState.checkNotClosing();
    if (linkedOrConsumed.get()) {
      throw new IllegalStateException(STREAM_LINKED_OR_CONSUMED_MESSAGE);
    }
    return self();
  }

  static void checkNonNegative(long value) {
    if (value < 0) {
      throw new IllegalArgumentException(Long.toString(value));
    }
  }

  @Override
  public final boolean isParallel() {
    return false;
  }

  @Override
  public final S sequential() {
    return self();
  }

  @Override
  public final S parallel() {
    throw new UnsupportedOperationException(PARALLEL_UNSUPPORTED_MESSAGE);
  }

  @Override
  public final S unordered() {
    if (!ordered) {
      return requireOpenAndUnlinked();
    }
    return wrap(claimDelegate().unordered(), /* nextOrdered= */ false);
  }

  @Override
  public final S onClose(Runnable closeHandler) {
    requireNonNull(closeHandler, "closeHandler");
    if (linkedOrConsumed.get()) {
      throw new IllegalStateException(STREAM_LINKED_OR_CONSUMED_MESSAGE);
    }
    closeState.addCloseHandler(closeHandler);
    return self();
  }

  @Override
  public final void close() {
    closeState.close();
  }
}
