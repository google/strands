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

package com.google.async.strands.testing;

import com.google.async.strands.FailedTaskException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import org.jspecify.annotations.Nullable;

/**
 * Package-private exception-graph utilities for the Strands testing package.
 *
 * <p>Intentionally mirrors {@code com.google.async.strands.Exceptions.addSuppressedSafe} because
 * {@code com.google.async.strands.testing} ships as a separate test-only JAR/JPMS module and cannot
 * access package-private core helpers without leaking internal exception utilities into the public
 * API. Any behavioral change in {@code Exceptions.addSuppressedSafe} (or here) must be applied to
 * both implementations in lockstep.
 */
final class TestingExceptions {

  // LINT.IfChange(add_suppressed_safe)
  /**
   * Normalizes {@code secondary} by stripping outer {@link FailedTaskException} and {@link
   * ExecutionException} wrappers (without stripping {@code primary} or wrappers on {@code
   * primary}'s cause chain) and attaches the normalized result and any stripped-wrapper suppressed
   * entries flat onto {@code primary}, deduplicated by identity, cycle-safe, and skipping
   * candidates already present on {@code primary}'s cause chain.
   *
   * <p>Must stay behaviorally identical to {@code
   * com.google.async.strands.Exceptions.addSuppressedSafe}.
   */
  // Reference identity is intentional: Throwable self-suppression is by object identity.
  @SuppressWarnings("ReferenceEquality")
  static void addSuppressedSafe(Throwable primary, Throwable secondary) {
    if (primary == secondary) {
      return;
    }
    if (!isWrapper(secondary)) {
      attachIfSafe(primary, secondary);
      return;
    }
    ArrayDeque<Throwable> worklist = new ArrayDeque<>();
    worklist.push(secondary);
    drainToPrimary(primary, newIdentityHashSet(), worklist);
  }

  // LINT.ThenChange(../Exceptions.java:add_suppressed_safe)

  // LINT.IfChange(add_suppressed_safe_helpers)
  private static boolean isWrapper(Throwable throwable) {
    return throwable instanceof FailedTaskException || throwable instanceof ExecutionException;
  }

  // Reference identity is intentional: Throwable wrapper graphs are keyed by object identity.
  @SuppressWarnings("ReferenceEquality")
  private static Throwable stripWrappers(
      Throwable throwable, Set<Throwable> stopNodes, List<Throwable> strippedWrappers) {
    Set<Throwable> visited = newIdentityHashSet();
    Throwable current = throwable;
    while (isWrapper(current)) {
      if (stopNodes.contains(current)) {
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
    for (int i = strippedWrappers.size() - 1; i >= 0; i--) {
      Throwable wrapper = strippedWrappers.get(i);
      if (drainedWrappers.add(wrapper)) {
        Throwable[] items = wrapper.getSuppressed();
        for (int j = items.length - 1; j >= 0; j--) {
          worklist.push(items[j]);
        }
      }
    }
  }

  private static void drainToPrimary(
      Throwable primary, Set<Throwable> drainedWrappers, ArrayDeque<Throwable> worklist) {
    Set<Throwable> primaryCauseChain = causeChainOf(primary);
    Set<Throwable> seenCandidates = newIdentityHashSet();
    Set<Throwable> knownUnreachable = newIdentityHashSet();
    List<Throwable> toAttach = new ArrayList<>();
    while (!worklist.isEmpty()) {
      Throwable item = worklist.pop();
      Throwable normalized;
      if (isWrapper(item)) {
        List<Throwable> strippedWrappers = new ArrayList<>(2);
        normalized = stripWrappers(item, primaryCauseChain, strippedWrappers);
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
    if (!isOnCauseChain(primary, candidate)
        && !isReachable(candidate, primary, /* knownUnreachable= */ null)) {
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
      Set<Throwable> existingSet = newIdentityHashSet();
      Collections.addAll(existingSet, existing);
      for (Throwable candidate : candidates) {
        if (existingSet.add(candidate)) {
          target.addSuppressed(candidate);
        }
      }
    }
  }

  private static Set<Throwable> causeChainOf(Throwable start) {
    Set<Throwable> chain = newIdentityHashSet();
    Throwable current = start;
    while (current != null && chain.add(current)) {
      current = current.getCause();
    }
    return chain;
  }

  // Reference identity is intentional: compare cause chain nodes by object identity.
  @SuppressWarnings("ReferenceEquality")
  private static boolean isOnCauseChain(Throwable start, Throwable candidate) {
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
    Set<Throwable> visited = newIdentityHashSet();
    visited.add(start);
    visited.add(next);
    while (current != null && visited.add(current)) {
      if (current == candidate) {
        return true;
      }
      current = current.getCause();
    }
    return false;
  }

  // LINT.ThenChange(../Exceptions.java:add_suppressed_safe_helpers)

  // LINT.IfChange(add_suppressed_safe_attach)
  // Reference identity is intentional: Throwable deduplication is by object identity.
  @SuppressWarnings("ReferenceEquality")
  private static void addSuppressedIfAbsent(Throwable target, Throwable candidate) {
    synchronized (target) {
      for (Throwable existing : target.getSuppressed()) {
        if (existing == candidate) {
          return;
        }
      }
      target.addSuppressed(candidate);
    }
  }

  // LINT.ThenChange(../Exceptions.java:add_suppressed_safe_attach)

  // LINT.IfChange(add_suppressed_safe_reachability)
  // Reference identity is intentional: Throwable reachability graphs are keyed by object identity.
  @SuppressWarnings("ReferenceEquality")
  private static boolean isReachable(
      Throwable start, Throwable target, @Nullable Set<Throwable> knownUnreachable) {
    if (knownUnreachable != null && knownUnreachable.contains(start)) {
      return false;
    }
    // Leaf fast path: the common attach candidate has no cause and no suppressed entries.
    if (start.getCause() == null && start.getSuppressed().length == 0) {
      if (knownUnreachable != null) {
        knownUnreachable.add(start);
      }
      return false;
    }
    Set<Throwable> visited = newIdentityHashSet();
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

  // LINT.ThenChange(../Exceptions.java:add_suppressed_safe_reachability)

  private static Set<Throwable> newIdentityHashSet() {
    return Collections.newSetFromMap(new IdentityHashMap<>());
  }

  private TestingExceptions() {}
}
