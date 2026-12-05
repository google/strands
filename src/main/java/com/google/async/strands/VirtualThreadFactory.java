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
 * A thread-safe factory for creating virtual threads shared by all Strands calls within a single
 * execution tree.
 */
@ThreadSafe
final class VirtualThreadFactory {

  private static final AtomicReference<@Nullable VirtualThreadFactory> framework =
      new AtomicReference<>();

  /**
   * Returns a {@link VirtualThreadFactory} for framework internal support virtual threads unbound
   * from any single-execution guarantee.
   */
  static VirtualThreadFactory framework() {
    VirtualThreadFactory existing = framework.get();
    if (existing != null) {
      return existing;
    }
    VirtualThreadFactory created =
        new VirtualThreadFactory(
            VirtualThreadSupport.frameworkThreadFactory(),
            VirtualThreadSupport.frameworkScheduler());
    return framework.compareAndSet(null, created) ? created : requireNonNull(framework.get());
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

  private final Executor scheduler;

  private VirtualThreadFactory(ThreadFactory threadFactory, Executor scheduler) {
    this.threadFactory = threadFactory;
    this.scheduler = scheduler;
  }

  /**
   * Returns the scheduler {@link Executor} associated with virtual threads created by this factory.
   *
   * <p>Under normal custom virtual-thread scheduling, virtual threads mount on this executor; when
   * {@link VirtualThreadSupport#ALLOW_UNSAFE} is enabled, virtual threads run on the JDK default
   * scheduler while this executor remains the coordination/lifecycle handle.
   */
  Executor scheduler() {
    return scheduler;
  }

  /**
   * Constructs a new <i>unstarted</i> virtual thread to run the given runnable.
   *
   * @throws IllegalStateException if the returned thread is not actually virtual or if it is
   *     already started
   */
  Thread newVirtualThread(Runnable runnable) {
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
