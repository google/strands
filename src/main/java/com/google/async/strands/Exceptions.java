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

import com.google.common.collect.Sets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import org.jspecify.annotations.Nullable;

/**
 * Internal utilities for causal exception normalization and cycle-safe suppression.
 *
 * <p>Suppressed entries carried on stripped {@link FailedTaskException} / {@link
 * ExecutionException} wrappers are transferred flat onto the destination exception without mutating
 * intermediate exceptions; application-attached suppressed entries and cause chains on non-wrapper
 * exceptions remain untouched.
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
            throwable, includeExecutionException, /* stopNodes= */ null, strippedWrappers);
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

  private static boolean isWrapper(Throwable throwable, boolean includeExecutionException) {
    return throwable instanceof FailedTaskException
        || (includeExecutionException && throwable instanceof ExecutionException);
  }

  /**
   * Strips outer wrappers starting at {@code throwable}, appending each stripped wrapper to {@code
   * strippedWrappers}, and returns the first node that cannot be stripped: a non-wrapper, a wrapper
   * with a null or self cause, a wrapper in {@code stopNodes}, or the re-entered wrapper of a pure
   * wrapper cycle.
   */
  // Reference identity is intentional: Throwable wrapper graphs are keyed by object identity.
  @SuppressWarnings("ReferenceEquality")
  private static Throwable stripWrappers(
      Throwable throwable,
      boolean includeExecutionException,
      @Nullable Set<Throwable> stopNodes,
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
    if (!strippedWrappers.isEmpty()) {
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
        Throwable[] suppressed = wrapper.getSuppressed();
        for (int j = suppressed.length - 1; j >= 0; j--) {
          worklist.push(suppressed[j]);
        }
      }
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
            stripWrappers(item, includeExecutionException, primaryCauseChain, strippedWrappers);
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
