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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Sets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;

/**
 * Internal utilities for causal exception normalization and cycle-safe suppression.
 *
 * <p>Suppressed entries carried on stripped {@link FailedTaskException} / {@link
 * ExecutionException} wrappers are transferred flat onto the destination exception without mutating
 * intermediate exceptions; application-attached suppressed entries and cause chains on non-wrapper
 * exceptions remain untouched. The unwinding helpers ({@link #attachUnwindingFailure} and {@link
 * #escalateUnwindingFailure}) apply the same normalization while absorbing {@link
 * InterruptedException}s.
 *
 * <p>Design assumptions (intentional scope boundary): assumes non-hostile {@link Throwable}
 * implementations (not throwing from {@link Throwable#getCause()}) and no concurrent cross-thread
 * cycle creation across distinct shared {@link Throwable} primaries (matching {@link Throwable}'s
 * own synchronization model).
 */
final class Exceptions {

  /**
   * Idempotently and cycle-safely strips outer {@link FailedTaskException} and {@link
   * ExecutionException} wrappers with non-null causes, transferring any suppressed exceptions
   * carried on stripped wrappers flat onto the unwrapped cause.
   */
  static Throwable unwrap(Throwable throwable) {
    return unwrap(throwable, /* includeExecutionException= */ true);
  }

  private static Throwable unwrap(Throwable throwable, boolean includeExecutionException) {
    requireNonNull(throwable, "throwable");
    if (!isWrapper(throwable, includeExecutionException)) {
      return throwable;
    }
    Throwable firstCause = throwable.getCause();
    if (firstCause != null
        && !isWrapper(firstCause, includeExecutionException)
        && throwable.getSuppressed().length == 0) {
      return firstCause;
    }
    List<Throwable> strippedWrappers = new ArrayList<>(2);
    Throwable root =
        stripWrappers(
            throwable,
            includeExecutionException,
            /* stopNodes= */ null,
            /* absorbInterrupted= */ false,
            strippedWrappers);
    if (!strippedWrappers.isEmpty()) {
      ArrayDeque<Throwable> worklist = new ArrayDeque<>();
      Set<Throwable> drainedWrappers = Sets.newIdentityHashSet();
      enqueueWrapperSuppressed(strippedWrappers, drainedWrappers, worklist);
      drainToPrimary(root, includeExecutionException, drainedWrappers, worklist);
    }
    return root;
  }

  /**
   * Idempotently and cycle-safely strips outer {@link FailedTaskException} wrappers only (leaving
   * {@link ExecutionException} intact for inline {@link Result#runCatching} callers), transferring
   * any suppressed exceptions carried on stripped wrappers flat onto the unwrapped cause.
   */
  static Throwable unwrapFailedTaskException(Throwable throwable) {
    return unwrap(throwable, /* includeExecutionException= */ false);
  }

  /**
   * Normalizes {@code secondary} by stripping outer {@link FailedTaskException} and {@link
   * ExecutionException} wrappers (without stripping {@code primary} or wrappers on {@code
   * primary}'s cause chain) and attaches the normalized result and any stripped-wrapper suppressed
   * entries flat onto {@code primary}, deduplicated by identity, cycle-safe, and skipping
   * candidates already present on {@code primary}'s cause chain.
   *
   * <p>Note: Intentionally mirrored in {@code com.google.async.strands.testing.TestingExceptions}
   * because the testing artifact lives in a separate JPMS/JAR package; keep both implementations in
   * lockstep.
   */
  // Reference identity is intentional: Throwable self-suppression is by object identity.
  @SuppressWarnings("ReferenceEquality")
  static void addSuppressedSafe(Throwable primary, Throwable secondary) {
    requireNonNull(primary, "primary");
    requireNonNull(secondary, "secondary");
    if (primary == secondary) {
      return;
    }
    if (!isWrapper(secondary, /* includeExecutionException= */ true)) {
      attachIfSafe(primary, secondary);
      return;
    }
    ArrayDeque<Throwable> worklist = new ArrayDeque<>();
    worklist.push(secondary);
    drainToPrimary(
        primary, /* includeExecutionException= */ true, Sets.newIdentityHashSet(), worklist);
  }

  /**
   * Batched variant of {@link #addSuppressedSafe(Throwable, Throwable)} that normalizes and
   * attaches {@code secondaries} onto {@code primary} in order using a single O(N) suppression pass
   * rather than re-scanning {@code primary.getSuppressed()} per element.
   */
  // Reference identity is intentional: Throwable self-suppression is by object identity.
  @SuppressWarnings("ReferenceEquality")
  static void addAllSuppressedSafe(Throwable primary, List<Throwable> secondaries) {
    requireNonNull(primary, "primary");
    requireNonNull(secondaries, "secondaries");
    int size = secondaries.size();
    if (size == 0) {
      return;
    }
    if (size == 1) {
      addSuppressedSafe(primary, secondaries.get(0));
      return;
    }
    ArrayDeque<Throwable> worklist = new ArrayDeque<>(size);
    for (int i = size - 1; i >= 0; i--) {
      Throwable secondary = requireNonNull(secondaries.get(i), "secondary");
      if (secondary != primary) {
        worklist.push(secondary);
      }
    }
    drainToPrimary(
        primary, /* includeExecutionException= */ true, Sets.newIdentityHashSet(), worklist);
  }

  /**
   * Combines an optional {@code primary} and optional {@code secondary} failure: returns {@code
   * secondary} as-is when {@code primary} is {@code null}, otherwise normalizes and attaches {@code
   * secondary} onto {@code primary} via {@link #addSuppressedSafe(Throwable, Throwable)}.
   */
  static @Nullable Throwable combineFailures(
      @Nullable Throwable primary, @Nullable Throwable secondary) {
    if (primary == null) {
      return secondary;
    }
    if (secondary != null) {
      addSuppressedSafe(primary, secondary);
    }
    return primary;
  }

  /**
   * Processes an unwinding or cleanup failure against a specialized {@code stopCause}: absorbs
   * {@link InterruptedException} (restoring the thread's interrupted status before returning),
   * strips outer {@link FailedTaskException} and {@link ExecutionException} wrappers with non-null
   * causes, recursively drains suppressed entries only from stripped wrappers and absorbed {@link
   * InterruptedException}s (leaving {@link InterruptedException#getCause()} and other non-wrappers
   * untouched), and attaches non-interruption failures flat onto {@code stopCause}, deduplicated by
   * identity and cycle-safe.
   *
   * <p>{@code stopCause} and entries on {@code stopCause}'s cause chain are neither stripped nor
   * drained, though encountering an {@link InterruptedException} on {@code stopCause}'s cause chain
   * still restores thread interruption.
   *
   * <p>Pass {@code unwinding} as it was thrown. Once {@link #unwrap} or {@link #combineFailures}
   * has moved a wrapper-carried {@link InterruptedException} onto the failure, it is
   * indistinguishable from an application-attached entry and is left in place: not absorbed, and
   * the interrupted status is not restored for it.
   */
  static void attachUnwindingFailure(Throwable stopCause, Throwable unwinding) {
    attachUnwindingFailure(stopCause, unwinding, /* restoreInterrupt= */ true);
  }

  /**
   * Variant of {@link #attachUnwindingFailure(Throwable, Throwable)} allowing deferred off-timer
   * forwarding ({@code restoreInterrupt == false}) to absorb {@link InterruptedException} without
   * setting the executing thread's interrupt flag so a waking waiter thread is never spuriously
   * interrupted while genuine concurrent interrupts to the waiter remain distinguishable.
   */
  static void attachUnwindingFailure(
      Throwable stopCause, Throwable unwinding, boolean restoreInterrupt) {
    requireNonNull(stopCause, "stopCause");
    requireNonNull(unwinding, "unwinding");
    if (unwinding instanceof InterruptedException) {
      if (unwinding.getSuppressed().length == 0) {
        if (restoreInterrupt) {
          Thread.currentThread().interrupt();
        }
        return;
      }
    } else if (!isWrapper(unwinding, /* includeExecutionException= */ true)) {
      attachIfSafe(stopCause, unwinding);
      return;
    }
    UnwindingTraversal traversal = new UnwindingTraversal();
    try {
      ArrayDeque<Throwable> worklist = new ArrayDeque<>();
      worklist.push(unwinding);
      traversal.attachOnto(stopCause, worklist, /* alreadyDrained= */ ImmutableList.of());
    } finally {
      if (restoreInterrupt) {
        traversal.restoreInterrupt();
      }
    }
  }

  /**
   * Escalates an unwinding or cleanup failure that has no receiver to {@code handler} with {@code
   * source}, under passive hook isolation.
   *
   * <p>{@code unwinding} is normalized the way {@link #unwrap} normalizes it, so {@code handler}
   * sees the same failure whether the scope is open or shutting down: outer {@link
   * FailedTaskException} and {@link ExecutionException} wrappers are stripped, the suppressed
   * entries they carried are attached flat onto the unwrapped failure (deduplicated by identity and
   * cycle-safe), and that failure is escalated once. Unlike {@link #unwrap}, {@link
   * InterruptedException}s are absorbed rather than delivered:
   *
   * <ul>
   *   <li>An {@link InterruptedException} among the carried entries is dropped, and the entries
   *       suppressed on it are attached in its place.
   *   <li>If the unwrapped failure is itself an {@link InterruptedException}, nothing survives to
   *       attach to, so each entry suppressed on it or on its stripped wrappers is escalated
   *       independently by these same rules, with at most one escalation per failure.
   * </ul>
   *
   * <p>The thread's interrupted status is restored only after every {@code handler} invocation has
   * returned, so handlers never observe traversal-order-dependent interruption. {@link
   * InterruptedException#getCause()} and other non-wrappers are left untouched.
   *
   * <p>As with {@link #attachUnwindingFailure}, pass {@code unwinding} as it was thrown rather than
   * after {@link #unwrap} or {@link #combineFailures}.
   *
   * <p>Scope boundaries:
   *
   * <ul>
   *   <li>When the unwrapped failure has suppression disabled, the carried entries are dropped
   *       rather than escalated separately. That is what {@link #unwrap} and try-with-resources
   *       already do, and escalating them here would make a shutting-down scope report differently
   *       from an open one.
   *   <li>A failure that an absorbed interrupt carries directly, and that the wrapper of another
   *       escalated failure also carries, is both escalated on its own and attached to that other
   *       failure. Each report is correct for the path it came by; reconciling them would make the
   *       result depend on traversal order, for a shape that needs the same exception suppressed in
   *       two places.
   * </ul>
   */
  static void escalateUnwindingFailure(
      Environment.UnhandledExceptionHandler handler,
      Environment.UnhandledSource source,
      Throwable unwinding) {
    requireNonNull(handler, "handler");
    requireNonNull(source, "source");
    requireNonNull(unwinding, "unwinding");
    if (unwinding instanceof InterruptedException) {
      if (unwinding.getSuppressed().length == 0) {
        Thread.currentThread().interrupt();
        return;
      }
    } else if (!isWrapper(unwinding, /* includeExecutionException= */ true)) {
      Environment.reportUnhandledException(handler, source, unwinding);
      return;
    }
    UnwindingTraversal traversal = new UnwindingTraversal();
    try {
      // Collect before reporting so that a failure reached through several wrappers is escalated
      // once, carrying every wrapper's entries. reportUnhandledException unwraps again, which is a
      // no-op on these already normalized failures.
      for (Throwable failure : traversal.collectSurvivingFailures(unwinding)) {
        Environment.reportUnhandledException(handler, source, failure);
      }
    } finally {
      traversal.restoreInterrupt();
    }
  }

  /**
   * Unifies and escalates a primary (Stage 3) and optional secondary (Stage 4) unwinding failure in
   * a single {@link UnwindingTraversal}.
   *
   * <p>When {@code primary} unwraps to a non-interruption failure, {@code secondary} is normalized
   * and attached flat onto it (absorbing {@link InterruptedException}s and deduplicating by
   * identity) before escalating once. Otherwise ({@code primary} is {@code null} or unwraps to an
   * absorbed {@link InterruptedException}), surviving non-interruption failures across both
   * arguments are collected and deduplicated before escalating, and any absorbed interrupt is
   * restored once in {@code finally} after all handler calls return.
   */
  static void escalateUnwindingFailures(
      Environment.UnhandledExceptionHandler handler,
      Environment.UnhandledSource source,
      @Nullable Throwable primary,
      @Nullable Throwable secondary) {
    requireNonNull(handler, "handler");
    requireNonNull(source, "source");
    if (primary == null) {
      if (secondary != null) {
        escalateUnwindingFailure(handler, source, secondary);
      }
      return;
    }
    if (secondary == null) {
      escalateUnwindingFailure(handler, source, primary);
      return;
    }
    // Reference identity is intentional: identical primary/secondary escalates once.
    @SuppressWarnings("ReferenceEquality")
    boolean sameFailure = secondary == primary;
    if (sameFailure) {
      escalateUnwindingFailure(handler, source, primary);
      return;
    }
    UnwindingTraversal traversal = new UnwindingTraversal();
    try {
      for (Throwable failure : traversal.collectSurvivingFailures(primary, secondary)) {
        Environment.reportUnhandledException(handler, source, failure);
      }
    } finally {
      traversal.restoreInterrupt();
    }
  }

  /**
   * Thread-confined state for a single {@link #attachUnwindingFailure} or {@link
   * #escalateUnwindingFailure} call. Holding the absorbed-interrupt flag here, rather than
   * returning it, lets the entry points restore the interrupted status in a {@code finally} block
   * even if the traversal throws.
   */
  private static final class UnwindingTraversal {
    private boolean sawInterrupt;

    void restoreInterrupt() {
      if (sawInterrupt) {
        Thread.currentThread().interrupt();
      }
    }

    /**
     * Drains {@code worklist}: absorbs interrupts and attaches every other normalized failure flat
     * onto {@code stopCause}, skipping {@code stopCause}'s own cause chain and anything that would
     * form a cycle.
     *
     * @param alreadyDrained wrappers whose suppressed entries the caller has already put on {@code
     *     worklist}. A carried entry that leads back through one of them must not drain it a second
     *     time, which would attach its entries ahead of their turn and so in a different order than
     *     {@link #unwrap} does.
     */
    void attachOnto(
        Throwable stopCause, ArrayDeque<Throwable> worklist, List<Throwable> alreadyDrained) {
      Set<Throwable> visited = Sets.newIdentityHashSet();
      visited.addAll(alreadyDrained);
      Set<Throwable> stopCauseChain = causeChainOf(stopCause);
      Set<Throwable> knownUnreachable = Sets.newIdentityHashSet();
      List<Throwable> toAttach = new ArrayList<>();
      while (!worklist.isEmpty()) {
        Throwable item = worklist.pop();
        if (visited.contains(item)) {
          continue;
        }
        Throwable unwrapped = item;
        if (isWrapper(item, /* includeExecutionException= */ true)) {
          List<Throwable> strippedWrappers = new ArrayList<>(2);
          unwrapped =
              stripWrappers(
                  item,
                  /* includeExecutionException= */ true,
                  stopCauseChain,
                  /* absorbInterrupted= */ true,
                  strippedWrappers);
          enqueueWrapperSuppressed(strippedWrappers, visited, worklist);
        }
        if (unwrapped instanceof InterruptedException) {
          sawInterrupt = true;
          // An interrupt on stopCause's cause chain stays part of stopCause and is not drained.
          if (!stopCauseChain.contains(unwrapped) && visited.add(unwrapped)) {
            pushInOrder(unwrapped.getSuppressed(), worklist);
          }
        } else if (visited.add(unwrapped)
            && !stopCauseChain.contains(unwrapped)
            && !isReachable(unwrapped, stopCause, knownUnreachable)) {
          toAttach.add(unwrapped);
        }
      }
      addAllSuppressedIfAbsent(stopCause, toAttach);
    }

    /**
     * Normalizes {@code unwinding} and returns the non-interruption failures that survive, in
     * discovery order and unique by identity. Each returned failure has had the suppressed entries
     * of its stripped wrappers attached onto it.
     */
    List<Throwable> collectSurvivingFailures(Throwable unwinding) {
      ArrayDeque<Throwable> worklist = new ArrayDeque<>();
      worklist.push(unwinding);
      return drainSurvivingFailures(worklist);
    }

    /**
     * Normalizes {@code primary} and {@code secondary} together: if {@code primary} unwraps to a
     * non-interruption failure, attaches normalized {@code secondary} flat onto it; otherwise
     * collects surviving failures across both in discovery order with shared identity
     * deduplication.
     */
    List<Throwable> collectSurvivingFailures(Throwable primary, Throwable secondary) {
      List<Throwable> strippedWrappers = new ArrayList<>(2);
      Throwable unwrappedPrimary =
          isWrapper(primary, /* includeExecutionException= */ true)
              ? stripWrappers(
                  primary,
                  /* includeExecutionException= */ true,
                  /* stopNodes= */ null,
                  /* absorbInterrupted= */ true,
                  strippedWrappers)
              : primary;
      if (!(unwrappedPrimary instanceof InterruptedException)) {
        ArrayDeque<Throwable> carried = new ArrayDeque<>();
        // Push secondary first (LIFO) so primary's stripped-wrapper suppressed entries attach
        // first.
        carried.push(secondary);
        enqueueWrapperSuppressed(strippedWrappers, Sets.newIdentityHashSet(), carried);
        attachOnto(unwrappedPrimary, carried, strippedWrappers);
        return ImmutableList.of(unwrappedPrimary);
      }
      ArrayDeque<Throwable> worklist = new ArrayDeque<>();
      worklist.push(secondary);
      worklist.push(primary);
      return drainSurvivingFailures(worklist);
    }

    private List<Throwable> drainSurvivingFailures(ArrayDeque<Throwable> worklist) {
      List<Throwable> survivors = new ArrayList<>();
      Set<Throwable> visited = Sets.newIdentityHashSet();
      while (!worklist.isEmpty()) {
        Throwable item = worklist.pop();
        if (visited.contains(item)) {
          continue;
        }
        List<Throwable> strippedWrappers = new ArrayList<>(2);
        Throwable unwrapped = item;
        if (isWrapper(item, /* includeExecutionException= */ true)) {
          unwrapped =
              stripWrappers(
                  item,
                  /* includeExecutionException= */ true,
                  /* stopNodes= */ null,
                  /* absorbInterrupted= */ true,
                  strippedWrappers);
        }
        if (unwrapped instanceof InterruptedException) {
          // Nothing survives to attach to, so everything suppressed on the absorbed interrupt or
          // on its stripped wrappers becomes an independent candidate.
          sawInterrupt = true;
          enqueueWrapperSuppressed(strippedWrappers, visited, worklist);
          if (visited.add(unwrapped)) {
            pushInOrder(unwrapped.getSuppressed(), worklist);
          }
        } else {
          if (visited.add(unwrapped)) {
            survivors.add(unwrapped);
          }
          ArrayDeque<Throwable> carried = new ArrayDeque<>();
          enqueueWrapperSuppressed(strippedWrappers, visited, carried);
          if (!carried.isEmpty()) {
            attachOnto(unwrapped, carried, strippedWrappers);
          }
        }
      }
      return survivors;
    }
  }

  /**
   * Atomically checks {@code target.getSuppressed()} by identity and calls {@link
   * Throwable#addSuppressed(Throwable)} inside {@code synchronized (target)}. Callers must guard
   * against self-suppression ({@code target == candidate} throws {@link IllegalArgumentException})
   * and reachability cycles beforehand (or use {@link #addSuppressedSafe(Throwable, Throwable)}).
   */
  // Reference identity is intentional: Throwable deduplication is by object identity.
  @SuppressWarnings("ReferenceEquality")
  static void addSuppressedIfAbsent(Throwable target, Throwable candidate) {
    requireNonNull(target, "target");
    requireNonNull(candidate, "candidate");
    synchronized (target) {
      for (Throwable existing : target.getSuppressed()) {
        if (existing == candidate) {
          return;
        }
      }
      target.addSuppressed(candidate);
    }
  }

  /**
   * Returns {@code true} if {@code target} is reachable from {@code start} via any chain of {@link
   * Throwable#getCause()} and {@link Throwable#getSuppressed()} edges.
   */
  static boolean isReachable(Throwable start, Throwable target) {
    requireNonNull(start, "start");
    requireNonNull(target, "target");
    return isReachable(start, target, /* knownUnreachable= */ null);
  }

  // Reference identity is intentional: Throwable reachability graphs are keyed by object identity.
  @SuppressWarnings("ReferenceEquality")
  private static boolean isReachable(
      Throwable start, Throwable target, @Nullable Set<Throwable> knownUnreachable) {
    if (start == target) {
      return true;
    }
    if (knownUnreachable != null && knownUnreachable.contains(start)) {
      return false;
    }
    // Leaf fast path: the common attach candidate has no cause and no suppressed entries, so skip
    // allocating the traversal state.
    if (start.getCause() == null && start.getSuppressed().length == 0) {
      if (knownUnreachable != null) {
        knownUnreachable.add(start);
      }
      return false;
    }
    Set<Throwable> visited = Sets.newIdentityHashSet();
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
        if ((knownUnreachable == null || !knownUnreachable.contains(cause)) && visited.add(cause)) {
          stack.push(cause);
        }
      }
      for (Throwable sup : node.getSuppressed()) {
        if (sup == target) {
          return true;
        }
        if ((knownUnreachable == null || !knownUnreachable.contains(sup)) && visited.add(sup)) {
          stack.push(sup);
        }
      }
    }
    if (knownUnreachable != null) {
      knownUnreachable.addAll(visited);
    }
    return false;
  }

  /** Propagates {@code throwable} directly without requiring a checked-exception declaration. */
  // Unchecked cast implements Java's sneaky-throw idiom for propagating arbitrary Throwables.
  @SuppressWarnings("unchecked")
  static <T extends Throwable> RuntimeException sneakyThrow(Throwable throwable) throws T {
    requireNonNull(throwable, "throwable");
    throw (T) throwable;
  }

  /**
   * Runs {@code action}, handing anything it throws to {@code failureLogger} instead of propagating
   * it (and isolating any failure thrown by {@code failureLogger} itself). The thread is left
   * interrupted if it was interrupted on entry or if {@code action} or {@code failureLogger}
   * interrupted it or threw {@link InterruptedException}.
   *
   * <p>Production callers typically pass a rate-limited Flogger-backed logger ({@code
   * atMostEvery(1, MINUTES)}). Taking {@code failureLogger} as a parameter keeps isolation tests
   * deterministic in a shared test JVM without depending on a static rate limiter.
   */
  static void runIsolated(Runnable action, Consumer<Throwable> failureLogger) {
    requireNonNull(action, "action");
    requireNonNull(failureLogger, "failureLogger");
    boolean wasInterrupted = Thread.currentThread().isInterrupted();
    try {
      action.run();
    } catch (Throwable t) {
      wasInterrupted |= t instanceof InterruptedException || Thread.currentThread().isInterrupted();
      try {
        failureLogger.accept(t);
      } catch (Throwable logFailure) {
        if (logFailure instanceof InterruptedException) {
          wasInterrupted = true;
        }
      }
    } finally {
      if (wasInterrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private static boolean isWrapper(Throwable throwable, boolean includeExecutionException) {
    return throwable instanceof FailedTaskException
        || (includeExecutionException && throwable instanceof ExecutionException);
  }

  /**
   * Strips outer wrappers starting at {@code throwable}, appending each stripped wrapper to {@code
   * strippedWrappers}, and returns the first node that cannot be stripped: a non-wrapper, a wrapper
   * with a null or self cause, a wrapper in {@code stopNodes}, or the re-entered wrapper of a pure
   * wrapper cycle.
   *
   * @param absorbInterrupted whether the caller discards a returned {@link InterruptedException}
   *     instead of retaining it
   */
  // Reference identity is intentional: Throwable wrapper graphs are keyed by object identity.
  @SuppressWarnings("ReferenceEquality")
  private static Throwable stripWrappers(
      Throwable throwable,
      boolean includeExecutionException,
      @Nullable Set<Throwable> stopNodes,
      boolean absorbInterrupted,
      List<Throwable> strippedWrappers) {
    Set<Throwable> visited = Sets.newIdentityHashSet();
    Throwable current = throwable;
    while (isWrapper(current, includeExecutionException)) {
      if (stopNodes != null && stopNodes.contains(current)) {
        return current;
      }
      Throwable cause = current.getCause();
      if (cause == null || cause == current) {
        return current;
      }
      visited.add(current);
      strippedWrappers.add(current);
      if (visited.contains(cause)) {
        // Pure wrapper cycle: the re-entered wrapper and the wrappers after it stay unstripped.
        trimRetainedSuffix(strippedWrappers, cause);
        return cause;
      }
      current = cause;
    }
    // If current's cause chain re-enters a stripped wrapper (mixed wrapper/non-wrapper cycle),
    // that wrapper and its suffix remain retained on current's cause chain and must not be drained.
    // Re-entering any other visited node (a non-wrapper cause cycle) leaves strippedWrappers as-is.
    //
    // None of that applies when the walk ends at an InterruptedException the caller will absorb.
    // An absorbed interrupt is discarded rather than retained, so nothing keeps a re-entered
    // wrapper reachable and its suppressed entries must still be drained. (An interrupt that is
    // instead on the caller's stop chain has its whole cause chain in stopNodes, so no stripped
    // wrapper can be re-entered from it and skipping the trim changes nothing.)
    if (!strippedWrappers.isEmpty()
        && !(absorbInterrupted && current instanceof InterruptedException)) {
      visited.add(current);
      for (Throwable tail = current.getCause(); tail != null; tail = tail.getCause()) {
        if (!visited.add(tail)) {
          trimRetainedSuffix(strippedWrappers, tail);
          break;
        }
      }
    }
    return current;
  }

  // Reference identity is intentional: Throwable wrapper graphs are keyed by object identity.
  @SuppressWarnings("ReferenceEquality")
  private static void trimRetainedSuffix(List<Throwable> strippedWrappers, Throwable reentered) {
    for (int i = 0; i < strippedWrappers.size(); i++) {
      if (strippedWrappers.get(i) == reentered) {
        strippedWrappers.subList(i, strippedWrappers.size()).clear();
        return;
      }
    }
  }

  private static void enqueueWrapperSuppressed(
      List<Throwable> strippedWrappers,
      Set<Throwable> drainedWrappers,
      ArrayDeque<Throwable> worklist) {
    for (Throwable wrapper : strippedWrappers.reversed()) {
      if (drainedWrappers.add(wrapper)) {
        pushInOrder(wrapper.getSuppressed(), worklist);
      }
    }
  }

  /** Pushes {@code items} so that they pop in array order. */
  private static void pushInOrder(Throwable[] items, ArrayDeque<Throwable> worklist) {
    for (int i = items.length - 1; i >= 0; i--) {
      worklist.push(items[i]);
    }
  }

  private static void drainToPrimary(
      Throwable primary,
      boolean includeExecutionException,
      Set<Throwable> drainedWrappers,
      ArrayDeque<Throwable> worklist) {
    if (worklist.isEmpty()) {
      return;
    }
    Set<Throwable> primaryCauseChain = causeChainOf(primary);
    Set<Throwable> seenCandidates = Sets.newIdentityHashSet();
    Set<Throwable> knownUnreachable = Sets.newIdentityHashSet();
    List<Throwable> toAttach = new ArrayList<>();
    while (!worklist.isEmpty()) {
      Throwable item = worklist.pop();
      Throwable normalized;
      if (isWrapper(item, includeExecutionException)) {
        List<Throwable> strippedWrappers = new ArrayList<>(2);
        normalized =
            stripWrappers(
                item,
                includeExecutionException,
                primaryCauseChain,
                /* absorbInterrupted= */ false,
                strippedWrappers);
        enqueueWrapperSuppressed(strippedWrappers, drainedWrappers, worklist);
      } else {
        normalized = item;
      }
      if (seenCandidates.add(normalized)
          && !primaryCauseChain.contains(normalized)
          && !isReachable(normalized, primary, knownUnreachable)) {
        toAttach.add(normalized);
      }
    }
    addAllSuppressedIfAbsent(primary, toAttach);
  }

  private static void attachIfSafe(Throwable primary, Throwable candidate) {
    if (!isOnCauseChain(primary, candidate) && !isReachable(candidate, primary)) {
      addSuppressedIfAbsent(primary, candidate);
    }
  }

  private static void addAllSuppressedIfAbsent(Throwable target, List<Throwable> candidates) {
    if (candidates.isEmpty()) {
      return;
    }
    synchronized (target) {
      Throwable[] existing = target.getSuppressed();
      if (existing.length == 0) {
        for (Throwable candidate : candidates) {
          target.addSuppressed(candidate);
        }
        return;
      }
      Set<Throwable> existingSet = Sets.newIdentityHashSet();
      Collections.addAll(existingSet, existing);
      for (Throwable candidate : candidates) {
        if (existingSet.add(candidate)) {
          target.addSuppressed(candidate);
        }
      }
    }
  }

  /** Returns {@code start} and every node on its cause chain, tolerating cause cycles. */
  private static Set<Throwable> causeChainOf(Throwable start) {
    Set<Throwable> chain = Sets.newIdentityHashSet();
    Throwable current = start;
    while (current != null && chain.add(current)) {
      current = current.getCause();
    }
    return chain;
  }

  // Reference identity is intentional: compare cause chain nodes by object identity.
  @SuppressWarnings("ReferenceEquality")
  private static boolean isOnCauseChain(Throwable start, Throwable candidate) {
    if (start == candidate) {
      return true;
    }
    Throwable next = start.getCause();
    if (next == null) {
      return false;
    }
    if (next == candidate) {
      return true;
    }
    Throwable current = next.getCause();
    if (current == null) {
      return false;
    }
    Set<Throwable> visited = Sets.newIdentityHashSet();
    while (current != null && visited.add(current)) {
      if (current == candidate) {
        return true;
      }
      current = current.getCause();
    }
    return false;
  }

  private Exceptions() {}
}
