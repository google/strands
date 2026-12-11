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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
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
 * exceptions remain untouched. Unwinding escalation ({@link #escalateUnwindingFailure}) delivers
 * each unique unwrapped non-interruption failure independently without mutating exceptions in
 * place.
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
            throwable, includeExecutionException, /* stopPrimary= */ null, strippedWrappers);
    if (!strippedWrappers.isEmpty()) {
      ArrayDeque<Throwable> worklist = new ArrayDeque<>();
      Set<Throwable> drainedWrappers = newIdentitySet();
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
   * primary}'s cause chain) and attaches {@code secondary} and any stripped-wrapper suppressed
   * entries flat onto {@code primary}, deduplicated by identity and cycle-safe.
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
    drainToPrimary(primary, /* includeExecutionException= */ true, newIdentitySet(), worklist);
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
   * Processes an unwinding or cleanup failure against a specialized stop cause: absorbs {@link
   * InterruptedException} (restoring the thread's interrupted status) while stripping wrappers and
   * attaching any non-interruption unwinding or suppressed failures flat onto {@code stopCause}.
   */
  static void attachUnwindingFailure(Throwable stopCause, Throwable unwinding) {
    requireNonNull(stopCause, "stopCause");
    requireNonNull(unwinding, "unwinding");
    drainUnwinding(stopCause, /* handler= */ null, /* source= */ null, unwinding);
  }

  /**
   * Processes an unwinding or cleanup failure when no receiver exists: absorbs {@link
   * InterruptedException} (restoring the thread's interrupted status) while stripping wrappers and
   * escalating each unique non-interruption unwinding or suppressed failure independently to {@code
   * handler} without mutating exceptions in place.
   */
  static void escalateUnwindingFailure(
      Environment.UnhandledExceptionHandler handler,
      Environment.UnhandledSource source,
      Throwable unwinding) {
    requireNonNull(handler, "handler");
    requireNonNull(source, "source");
    requireNonNull(unwinding, "unwinding");
    drainUnwinding(/* stopCause= */ null, handler, source, unwinding);
  }

  private static void drainUnwinding(
      @Nullable Throwable stopCause,
      Environment.@Nullable UnhandledExceptionHandler handler,
      Environment.@Nullable UnhandledSource source,
      Throwable unwinding) {
    if (unwinding instanceof InterruptedException) {
      if (unwinding.getSuppressed().length == 0) {
        Thread.currentThread().interrupt();
        return;
      }
    } else if (!isWrapper(unwinding, /* includeExecutionException= */ true)) {
      if (stopCause != null) {
        attachIfSafe(stopCause, unwinding);
      } else {
        Environment.reportUnhandledException(
            requireNonNull(handler), requireNonNull(source), unwinding);
      }
      return;
    }

    ArrayDeque<Throwable> worklist = new ArrayDeque<>();
    Set<Throwable> visited = newIdentitySet();
    worklist.push(unwinding);
    while (!worklist.isEmpty()) {
      Throwable item = worklist.pop();
      Throwable unwrapped;
      if (isWrapper(item, /* includeExecutionException= */ true)) {
        List<Throwable> strippedWrappers = new ArrayList<>(2);
        unwrapped =
            stripWrappers(item, /* includeExecutionException= */ true, stopCause, strippedWrappers);
        enqueueWrapperSuppressed(strippedWrappers, visited, worklist);
      } else {
        unwrapped = item;
      }
      if (unwrapped instanceof InterruptedException) {
        Thread.currentThread().interrupt();
        if (stopCause == null || !isOnCauseChain(stopCause, unwrapped)) {
          Throwable[] suppressed = unwrapped.getSuppressed();
          if (suppressed.length > 0 && visited.add(unwrapped)) {
            for (int i = suppressed.length - 1; i >= 0; i--) {
              worklist.push(suppressed[i]);
            }
          }
        }
      } else if (stopCause != null) {
        attachIfSafe(stopCause, unwrapped);
      } else if (visited.add(unwrapped)) {
        Environment.reportUnhandledException(
            requireNonNull(handler), requireNonNull(source), unwrapped);
      }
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
  // Reference identity is intentional: Throwable reachability graphs are keyed by object identity.
  @SuppressWarnings("ReferenceEquality")
  static boolean isReachable(Throwable start, Throwable target) {
    requireNonNull(start, "start");
    requireNonNull(target, "target");
    if (start == target) {
      return true;
    }
    if (start.getCause() == null && start.getSuppressed().length == 0) {
      return false;
    }
    Set<Throwable> visited = newIdentitySet();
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

  // Reference identity is intentional: Throwable wrapper graphs are keyed by object identity.
  @SuppressWarnings("ReferenceEquality")
  private static Throwable stripWrappers(
      Throwable throwable,
      boolean includeExecutionException,
      @Nullable Throwable stopPrimary,
      List<Throwable> strippedWrappers) {
    Set<Throwable> causeVisited = null;
    Throwable current = throwable;
    while (isWrapper(current, includeExecutionException)) {
      if (stopPrimary != null && isOnCauseChain(stopPrimary, current)) {
        break;
      }
      Throwable cause = current.getCause();
      if (cause == null) {
        break;
      }
      if (cause == current) {
        return current;
      }
      if (!strippedWrappers.isEmpty()) {
        if (causeVisited == null) {
          causeVisited = newIdentitySet();
          causeVisited.add(strippedWrappers.get(0));
        }
        causeVisited.add(current);
      }
      strippedWrappers.add(current);
      if (causeVisited != null && causeVisited.contains(cause)) {
        for (int i = 0; i < strippedWrappers.size(); i++) {
          if (strippedWrappers.get(i) == cause) {
            strippedWrappers.subList(i, strippedWrappers.size()).clear();
            break;
          }
        }
        return cause;
      }
      current = cause;
    }
    return current;
  }

  private static void enqueueWrapperSuppressed(
      List<Throwable> strippedWrappers,
      Set<Throwable> drainedWrappers,
      ArrayDeque<Throwable> worklist) {
    for (int i = strippedWrappers.size() - 1; i >= 0; i--) {
      Throwable wrapper = strippedWrappers.get(i);
      Throwable[] suppressed = wrapper.getSuppressed();
      if (suppressed.length > 0 && drainedWrappers.add(wrapper)) {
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
    while (!worklist.isEmpty()) {
      Throwable item = worklist.pop();
      Throwable normalized;
      if (isWrapper(item, includeExecutionException)) {
        List<Throwable> strippedWrappers = new ArrayList<>(2);
        normalized = stripWrappers(item, includeExecutionException, primary, strippedWrappers);
        enqueueWrapperSuppressed(strippedWrappers, drainedWrappers, worklist);
      } else {
        normalized = item;
      }
      attachIfSafe(primary, normalized);
    }
  }

  private static void attachIfSafe(Throwable primary, Throwable candidate) {
    if (!isOnCauseChain(primary, candidate) && !isReachable(candidate, primary)) {
      addSuppressedIfAbsent(primary, candidate);
    }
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
    Set<Throwable> visited = newIdentitySet();
    while (current != null && visited.add(current)) {
      if (current == candidate) {
        return true;
      }
      current = current.getCause();
    }
    return false;
  }

  private static Set<Throwable> newIdentitySet() {
    return Collections.newSetFromMap(new IdentityHashMap<>());
  }

  private Exceptions() {}
}
