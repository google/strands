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
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;

/**
 * A thread-safe factory for creating the task virtual threads shared by all Strands calls within a
 * single execution tree, plus a static entry point for framework internal virtual threads.
 *
 * <p>Virtual threads created by this class do not inherit {@link InheritableThreadLocal} values or
 * the spawning thread's context class loader (defaulting TCCL to the system class loader,
 * consistent with {@code [ENV-CTX-1]}); callers needing custom class loader or ambient state
 * propagation should configure a {@link ContextPropagationOperator}.
 */
@ThreadSafe
final class VirtualThreadFactory {

  // Created on first use rather than in a static initializer. Where custom virtual-thread
  // scheduling is unavailable, creating the underlying factory throws an actionable
  // UnsupportedOperationException; from a static initializer that would instead poison this whole
  // class, and every later use (including task()) would fail with NoClassDefFoundError.
  private static final AtomicReference<@Nullable ThreadFactory> frameworkThreadFactory =
      new AtomicReference<>();

  /**
   * Constructs a new <i>unstarted</i> virtual thread for framework internal support work. Such
   * threads are scheduled independently of any execution tree and are not bound to its
   * single-execution guarantee.
   *
   * @throws IllegalStateException if the created thread is not actually virtual or if it is
   *     already started
   */
  static Thread newFrameworkVirtualThread(Runnable runnable) {
    requireNonNull(runnable, "runnable");
    ThreadFactory factory = frameworkThreadFactory.get();
    if (factory == null) {
      // All framework threads share the winning factory, and with it one thread-name sequence.
      ThreadFactory created = VirtualThreadSupport.frameworkThreadFactory();
      factory =
          frameworkThreadFactory.compareAndSet(null, created)
              ? created
              : requireNonNull(frameworkThreadFactory.get());
    }
    return newVirtualThread(factory, runnable);
  }

  /** Returns a {@link VirtualThreadFactory} for tasks backed by the default carrier pool. */
  static VirtualThreadFactory task() {
    return taskForBackingExecutor(/* customBackingExecutor= */ null);
  }

  /**
   * Returns a {@link VirtualThreadFactory} for tasks backed by {@code customBackingExecutor} (or
   * the default carrier pool when {@code null}).
   */
  static VirtualThreadFactory taskForBackingExecutor(@Nullable Executor customBackingExecutor) {
    SequentialExecutor scheduler = VirtualThreadSupport.createTaskScheduler(customBackingExecutor);
    return new VirtualThreadFactory(VirtualThreadSupport.taskThreadFactory(scheduler), scheduler);
  }

  @SuppressWarnings("ThreadSafe") // Thread.Builder.OfVirtual.factory() is thread-safe per JDK spec.
  private final ThreadFactory threadFactory;

  private final SequentialExecutor scheduler;

  private VirtualThreadFactory(ThreadFactory threadFactory, SequentialExecutor scheduler) {
    this.threadFactory = threadFactory;
    this.scheduler = scheduler;
  }

  /**
   * Returns the execution tree's {@link SequentialExecutor}, shared by every virtual thread created
   * by this factory.
   *
   * <p>Under normal custom virtual-thread scheduling, virtual threads mount on this executor; when
   * {@link VirtualThreadSupport#ALLOW_UNSAFE} is enabled, virtual threads run on the JDK default
   * scheduler while this executor remains the coordination/lifecycle handle.
   */
  SequentialExecutor scheduler() {
    return scheduler;
  }

  /**
   * Constructs a new <i>unstarted</i> virtual thread to run the given runnable.
   *
   * @throws IllegalStateException if the returned thread is not actually virtual or if it is
   *     already started
   */
  Thread newVirtualThread(Runnable runnable) {
    return newVirtualThread(threadFactory, runnable);
  }

  private static Thread newVirtualThread(ThreadFactory threadFactory, Runnable runnable) {
    Thread thread = requireNonNull(threadFactory.newThread(runnable));
    checkState(
        thread.isVirtual(),
        "VirtualThreadFactory attempted to provide a non-virtual (platform) thread");
    checkState(
        !thread.isAlive(),
        "VirtualThreadFactory attempted to provide a thread that is already started");
    return thread;
  }
}
