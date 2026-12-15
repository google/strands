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

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

import com.google.common.collect.Iterables;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.Uninterruptibles;
import com.google.errorprone.annotations.CanIgnoreReturnValue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.Future;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;

/** Entry points for starting execution trees, structured scopes, and strands. */
public final class Strands {

  /**
   * Returns {@code true} if the calling thread is currently executing within any Strands scope
   * ({@code Open} or {@code Shutting Down}).
   */
  public static boolean inScope() {
    return Scope.isBound();
  }

  /**
   * Starts a managed-execution {@link Strand} in the current {@code Open} scope with default
   * ({@code Unassigned}) scope-exit policy.
   *
   * @throws NullPointerException if {@code task} is {@code null}
   * @throws IllegalStateException if called outside an {@code Open} Strands scope
   */
  public static <T extends @Nullable Object> Strand<T> async(Task<T, ? extends Throwable> task) {
    requireNonNull(task, "task");
    Scope currentScope = Scope.currentOpen();
    return new AsyncStrand<T>(
            currentScope, task, ScopeExitPolicy.UNASSIGNED, /* uniformlyUndelivered= */ false)
        .start();
  }

  /**
   * Starts a managed-execution {@link Strand} for {@code task} in the current {@code Open} scope
   * preset to the {@code Await and Report} scope-exit policy.
   *
   * @throws NullPointerException if {@code task} is {@code null}
   * @throws IllegalStateException if called outside an {@code Open} Strands scope
   */
  @CanIgnoreReturnValue
  public static Strand<@Nullable Void> launch(VoidTask<? extends Throwable> task) {
    requireNonNull(task, "task");
    Scope currentScope = Scope.currentOpen();
    return new AsyncStrand<@Nullable Void>(
            currentScope,
            task.asTask(),
            ScopeExitPolicy.AWAIT_AND_REPORT,
            /* uniformlyUndelivered= */ false)
        .start();
  }

  /**
   * Adapts an external {@link Future} into a {@link Strand} owned by the current {@code Open} scope
   * with default ({@code Unassigned}) scope-exit policy.
   *
   * <p>Already-completed futures return an immediate-terminal strand; running {@link
   * ListenableFuture}s bridge purely via callbacks without allocating a virtual thread; running
   * plain {@link Future}s use a context-free, scope-free internal adapter virtual thread drained on
   * scope exit.
   *
   * @throws NullPointerException if {@code future} is {@code null}
   * @throws IllegalStateException if called outside an {@code Open} Strands scope
   */
  public static <T extends @Nullable Object> Strand<T> toStrand(Future<? extends T> future) {
    requireNonNull(future, "future");
    Scope currentScope = Scope.currentOpen();
    if (future.isDone()) {
      // Assumes compliant Future semantics: once isDone() is true, get() completes immediately
      // without blocking and without looping on InterruptedException once the interrupt flag is
      // cleared (same contract as Guava Futures.getDone / Uninterruptibles.getUninterruptibly).
      // Calling getUninterruptibly once avoids JDK Future.state()/exceptionNow(), which
      // double-invoke get() on custom Futures, drop ExecutionException-carried suppressed
      // exceptions, replace ExecutionException(null), and let direct unchecked throws escape.
      try {
        T value = Uninterruptibles.getUninterruptibly(future);
        if (future.isCancelled()) {
          return ImmediateStrand.failed(currentScope, new CancellationException());
        }
        return ImmediateStrand.succeeded(currentScope, value);
      } catch (Throwable t) {
        return ImmediateStrand.failed(currentScope, t);
      }
    }
    return new BridgedFutureStrand<T>(currentScope, future).start();
  }

  /**
   * Returns a pure-coordination cancellation-shielded {@link Strand} in the current {@code Open}
   * scope (default policy {@code Unassigned}) mirroring {@code strand}'s terminal outcome ({@link
   * Strand.State#SUCCEEDED}, or general {@link Strand.State#FAILED} with unwrapped cause) and
   * marking {@code strand}'s outcome delivered strictly when the shield's own mirrored outcome
   * becomes delivered.
   *
   * <p>Cancelling, timing out, or discarding an undelivered shield affects only the shield, leaving
   * {@code strand}, its scope-exit policy, and its outcome-delivered status untouched.
   *
   * @throws NullPointerException if {@code strand} is {@code null}
   * @throws IllegalStateException if called outside an {@code Open} Strands scope
   * @throws IllegalArgumentException if {@code strand} is outside the current scope's downward
   *     visibility
   */
  public static <T extends @Nullable Object> Strand<T> shield(Strand<? extends T> strand) {
    requireNonNull(strand, "strand");
    Scope currentScope = Scope.currentOpen();
    AbstractStrand<? extends T> target = (AbstractStrand<? extends T>) strand;
    checkArgument(
        currentScope.isDescendantOf(target.scope()),
        "Cannot shield a strand outside the current scope's downward visibility.");
    return ShieldStrand.create(currentScope, target);
  }

  /**
   * Returns a {@link BoundedComposer} that is used to compose one or more candidate {@code Strands}
   * into a single {@code Strand}.
   */
  @SafeVarargs
  public static <T extends @Nullable Object> BoundedComposer<T> compose(Strand<T>... candidates) {
    requireNonNull(candidates, "candidates");
    return new BoundedComposer<T>(Scope.currentOpen(), candidates);
  }

  /**
   * Returns a {@link BoundedComposer} that is used to compose an {@link Iterable} of one or more
   * candidate {@code Strands} into a single {@code Strand}.
   */
  public static <T extends @Nullable Object> BoundedComposer<T> compose(
      Iterable<Strand<T>> candidates) {
    return compose(toArray(candidates));
  }

  /**
   * Returns a {@link BoundedComposer} that is used to compose a {@link Stream} of one or more
   * candidate {@code Strands} into a single {@code Strand}.
   */
  public static <T extends @Nullable Object> BoundedComposer<T> compose(
      Stream<Strand<T>> candidates) {
    return compose(toArray(candidates));
  }

  /**
   * Returns a builder for creating a {@link java.util.stream.Gatherer} that executes tasks
   * concurrently using Strands.
   */
  public static FluentGatherer gather() {
    return new FluentGatherer(Scope.currentOpen());
  }

  /**
   * Opens an explicit lexical child scope synchronously on the calling virtual thread and executes
   * {@code task} inside it.
   *
   * @throws NullPointerException if {@code task} is {@code null}
   * @throws IllegalStateException if called outside an {@code Open} Strands scope
   * @throws FailedTaskException if an undelivered {@code Await and Report} child strand fails or
   *     the calling thread is interrupted during normal-exit policy actions
   * @throws X if {@code task} throws {@code X}
   */
  public static <T extends @Nullable Object, X extends Throwable> T scope(Task<T, X> task)
      throws X {
    return Scope.runInlineChild(task);
  }

  /**
   * Starts a new isolated execution tree running {@code task} in its main top-level scope and
   * returns its {@link StrandsFuture}.
   *
   * <p>Inherits the enclosing scope's {@link Environment} if called in-scope, or resolves {@link
   * Environment#defaultEnvironment()} otherwise.
   *
   * @throws NullPointerException if {@code task} is {@code null}
   * @throws IllegalStateException if the resolved environment supplies a backing executor while the
   *     unsafe parallel override is active
   * @throws UnsupportedOperationException if custom virtual thread scheduling is required and
   *     unavailable
   */
  public static <T extends @Nullable Object> StrandsFuture<T> concurrent(
      Task<T, ? extends Throwable> task) {
    return concurrent(null, task);
  }

  /**
   * Starts a new isolated execution tree running {@code task} in its main top-level scope using
   * {@code environment} (or inheriting/defaulting if {@code null}) and returns its {@link
   * StrandsFuture}.
   *
   * @throws NullPointerException if {@code task} is {@code null}
   * @throws IllegalStateException if the resolved environment supplies a backing executor while the
   *     unsafe parallel override is active
   * @throws UnsupportedOperationException if custom virtual thread scheduling is required and
   *     unavailable
   */
  public static <T extends @Nullable Object> StrandsFuture<T> concurrent(
      @Nullable Environment environment, Task<T, ? extends Throwable> task) {
    requireNonNull(task, "task");
    Environment resolved =
        environment != null
            ? environment
            : (Scope.isBound()
                ? Scope.current().context().environment()
                : Environment.defaultEnvironment());
    ExecutionContext context = ExecutionContext.createForNewTree(resolved);
    return context.launchInitialTopLevelScope(task);
  }

  // Generic array creation via Strand.class; elements are exclusively Strand<T>.
  @SuppressWarnings("unchecked")
  private static <T extends @Nullable Object> Strand<T>[] toArray(Iterable<Strand<T>> candidates) {
    return Iterables.toArray(candidates, Strand.class);
  }

  // Generic array creation via Strand[]::new; elements are exclusively Strand<T>.
  @SuppressWarnings("unchecked")
  private static <T extends @Nullable Object> Strand<T>[] toArray(Stream<Strand<T>> candidates) {
    return candidates.toArray(Strand[]::new);
  }

  private Strands() {}
}
