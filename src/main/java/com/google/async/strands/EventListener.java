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

import com.google.async.strands.Strand.State;
import com.google.errorprone.annotations.ThreadSafe;

/**
 * Passive, thread-safe listener receiving symmetric lifecycle count and execution timing events for
 * explicit scopes and strands.
 *
 * <p>Listeners are strictly passive and lightweight: exceptions thrown by callbacks are isolated
 * (never affecting execution or triggering {@link Environment#unhandledExceptionHandler()}), and
 * callbacks must not block or re-enter Strands.
 *
 * <p>All callback methods provide default no-op implementations for source and binary compatibility
 * with future callbacks.
 */
@ThreadSafe
@SuppressWarnings("GoodTime") // Performance-sensitive API using primitive nanosecond durations.
public interface EventListener {
  /**
   * Sentinel value representing an unmeasured/untimed duration (for example, when timing is
   * disabled or unsampled, for zero-queue active entities, or when active entry was skipped).
   */
  long UNTIMED_NANOS = -1L;

  /** Fires once when an explicit scope (top-level or lexical child scope) is created. */
  default void scopeCreate() {}

  /**
   * Fires when an explicit scope enters the {@code Open} state (omitted on short-circuited
   * top-level scopes).
   *
   * @param delayNanos queue delay in nanoseconds from {@link #scopeCreate()} to entering {@code
   *     Open} on top-level scopes when timed, or {@link #UNTIMED_NANOS} for inline child scopes and
   *     untimed trees
   */
  default void scopeOpen(long delayNanos) {}

  /**
   * Legacy zero-argument scope-open callback no longer emitted by the runtime.
   *
   * <p>Replaced by {@link #scopeCreate()} and {@link #scopeOpen(long)}; retained temporarily for
   * source compatibility pending post-rewrite removal.
   */
  default void scopeOpen() {}

  /**
   * Fires once when an explicit scope reaches the {@code Terminated} state.
   *
   * @param runtimeNanos execution duration in nanoseconds from {@link #scopeOpen(long)} to {@code
   *     Terminated} when {@code scopeOpen} ran and timing is enabled, or {@link #UNTIMED_NANOS}
   *     otherwise
   */
  default void scopeClose(long runtimeNanos) {}

  /** Fires once when any {@link Strand} is created (including immediate-terminal strands). */
  default void strandCreate() {}

  /**
   * Legacy strand-ready callback no longer emitted by the runtime.
   *
   * <p>Replaced by {@link #strandStart(long)}; retained temporarily for source compatibility
   * pending post-rewrite removal.
   */
  default void strandReady(long delayNanos) {}

  /**
   * Fires when an active {@link Strand} enters {@link State#RUNNING} (omitted for
   * immediate-terminal strands and {@link State#READY} strands stopped before entering {@link
   * State#RUNNING}).
   *
   * @param delayNanos queue delay in nanoseconds from {@link #strandCreate()} to entering {@link
   *     State#RUNNING} for queued strands (starting in {@link State#READY}) when timed, or {@link
   *     #UNTIMED_NANOS} for non-queued strands and untimed trees
   */
  default void strandStart(long delayNanos) {}

  /**
   * Fires once when any {@link Strand} reaches a terminal {@link State}.
   *
   * @param runtimeNanos execution duration in nanoseconds from {@link #strandStart(long)} to
   *     terminal completion when {@code strandStart} ran and timing is enabled, or {@link
   *     #UNTIMED_NANOS} otherwise
   * @param state the terminal {@link State} of the strand
   */
  default void strandComplete(long runtimeNanos, State state) {}

  /** An {@link EventListener} that does nothing and allows the runtime to skip clock reads. */
  EventListener EMPTY = new EventListener() {};
}
