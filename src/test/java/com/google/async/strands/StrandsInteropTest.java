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

import static com.google.common.truth.Truth.assertThat;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import com.google.async.strands.Environment.UnhandledSource;
import com.google.async.strands.StrandsInterop.ExecutionTreeHandle;
import com.google.async.strands.StrandsInterop.ScopeHandle;
import com.google.common.util.concurrent.MoreExecutors;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class StrandsInteropTest {

  @Test
  public void scopeHandle_captureTryAsyncAndTryDispatchContracts() throws Exception {
    // Out of scope -> empty without invoking captureCurrent
    assertThat(StrandsInterop.tryCaptureOpenScopeHandle()).isEmpty();
    assertThat(StrandsInterop.findCurrentExecutionTreeHandle()).isEmpty();
    assertThat(StrandsInterop.findCurrentEnvironment()).isEmpty();

    List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
    List<Throwable> causes = Collections.synchronizedList(new ArrayList<>());
    AtomicInteger captureCurrentCalls = new AtomicInteger();
    AtomicInteger discardCalls = new AtomicInteger();
    ThreadLocal<String> ctxLocal = new ThreadLocal<>();

    Environment env =
        new Environment() {
          @Override
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            return Optional.of(
                new ContextPropagationOperator() {
                  @Override
                  public Runnable apply(Runnable runnable) {
                    String val = ctxLocal.get();
                    return () -> {
                      String prev = ctxLocal.get();
                      ctxLocal.set(val);
                      try {
                        runnable.run();
                      } finally {
                        ctxLocal.set(prev);
                      }
                    };
                  }

                  @Override
                  public ContextPropagationOperator captureCurrent() {
                    captureCurrentCalls.incrementAndGet();
                    String snap = ctxLocal.get();
                    return new ContextPropagationOperator() {
                      @Override
                      public Runnable apply(Runnable r) {
                        return () -> {
                          String prev = ctxLocal.get();
                          ctxLocal.set(snap);
                          try {
                            r.run();
                          } finally {
                            ctxLocal.set(prev);
                          }
                        };
                      }

                      @Override
                      public void discard(Runnable wrapped) {
                        discardCalls.incrementAndGet();
                      }
                    };
                  }

                  @Override
                  public void discard(Runnable wrapped) {
                    discardCalls.incrementAndGet();
                  }
                });
          }

          @Override
          public UnhandledExceptionHandler unhandledExceptionHandler() {
            return (s, c) -> {
              sources.add(s);
              causes.add(c);
            };
          }
        };

    AtomicReference<ScopeHandle> capturedRef = new AtomicReference<>();
    IOException sliceBoom = new IOException("slice boom");

    StrandsFuture<String> root =
        Strands.concurrent(
            env,
            () -> {
              ctxLocal.set("callsite-ctx");
              ScopeHandle handle = StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
              capturedRef.set(handle);
              assertThat(StrandsInterop.findCurrentEnvironment()).hasValue(env);

              // Null validation before lifecycle check
              assertThrows(NullPointerException.class, () -> handle.tryAsync(null));
              assertThrows(NullPointerException.class, () -> handle.tryDispatch(null));

              // Change thread-local after capture; deferred work must see captured snapshot!
              ctxLocal.set("mutated-later");

              StrandsFuture<String> child = handle.tryAsync(() -> ctxLocal.get()).orElseThrow();
              assertThat(child.get(5, SECONDS)).isEqualTo("callsite-ctx");

              // tryDispatch runs in captured scope with snapshot and escalates exceptions
              CountDownLatch sliceRan = new CountDownLatch(1);
              AtomicBoolean sliceInScope = new AtomicBoolean(false);
              AtomicReference<String> sliceCtx = new AtomicReference<>();
              assertThat(
                      handle.tryDispatch(() -> {
                        sliceInScope.set(Strands.inScope());
                        sliceCtx.set(ctxLocal.get());
                        sliceRan.countDown();
                        throw Exceptions.sneakyThrow(sliceBoom);
                      }))
                  .isTrue();
              assertThat(sliceRan.await(5, SECONDS)).isTrue();
              assertThat(sliceInScope.get()).isTrue();
              assertThat(sliceCtx.get()).isEqualTo("callsite-ctx");
              return "done";
            });

    assertThat(root.get(5, SECONDS)).isEqualTo("done");
    assertThat(captureCurrentCalls.get()).isEqualTo(1);
    // Reusable snapshots are never discarded!
    assertThat(discardCalls.get()).isEqualTo(0);
    assertThat(sources).containsExactly(UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE);
    assertThat(causes).containsExactly(sliceBoom);

    // After scope exits, submissions return Conditional Submission Refusal (empty / false)
    ScopeHandle closedHandle = capturedRef.get();
    assertThat(closedHandle.tryAsync(() -> 1)).isEmpty();
    assertThat(closedHandle.tryDispatch(() -> {})).isFalse();
    // Reusable snapshots are never discarded, even after post-shutdown refusals!
    assertThat(discardCalls.get()).isEqualTo(0);
    // Null args STILL reject with NPE even after shutdown!
    assertThrows(NullPointerException.class, () -> closedHandle.tryAsync(null));
    assertThrows(NullPointerException.class, () -> closedHandle.tryDispatch(null));
  }

  @Test
  public void scopeHandle_tryDispatch_interruptedExceptionEscalatedWhenOpenAbsorbedOnShutdown()
      throws Exception {
    List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
    List<Throwable> causes = Collections.synchronizedList(new ArrayList<>());
    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler((s, c) -> {
              sources.add(s);
              causes.add(c);
            })
            .overlay(Environment.defaultEnvironment());

    InterruptedException openIe = new InterruptedException("thrown-while-open");
    CountDownLatch openSliceDone = new CountDownLatch(1);
    CountDownLatch shutdownSliceStarted = new CountDownLatch(1);

    Strands.concurrent(
            env,
            () -> {
              ScopeHandle handle = StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
              // Slice 1 throws InterruptedException while Scope is still Open -> MUST escalate!
              assertThat(
                      handle.tryDispatch(() -> {
                        try {
                          throw Exceptions.sneakyThrow(openIe);
                        } finally {
                          openSliceDone.countDown();
                        }
                      }))
                  .isTrue();
              assertThat(openSliceDone.await(5, SECONDS)).isTrue();

              // Slice 2 parks until Scope Shutdown interrupts it -> IE MUST be absorbed!
              assertThat(
                      handle.tryDispatch(() -> {
                        shutdownSliceStarted.countDown();
                        try {
                          new CountDownLatch(1).await();
                        } catch (InterruptedException e) {
                          throw Exceptions.sneakyThrow(e);
                        }
                      }))
                  .isTrue();
              assertThat(shutdownSliceStarted.await(5, SECONDS)).isTrue();
              return null;
            })
        .get(5, SECONDS);

    assertThat(sources).containsExactly(UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE);
    assertThat(causes).containsExactly(openIe);
  }

  @Test
  public void executionTreeHandle_peerTopLevelScopesIndependentAnd2StateTreeLifecycle()
      throws Exception {
    AtomicReference<ExecutionTreeHandle> treeHandleRef = new AtomicReference<>();
    CountDownLatch peerStarted = new CountDownLatch(1);
    CountDownLatch releasePeer = new CountDownLatch(1);
    AtomicReference<StrandsFuture<String>> peerFutureRef = new AtomicReference<>();

    try {
      StrandsFuture<String> mainFuture =
          Strands.concurrent(() -> {
            ExecutionTreeHandle treeHandle =
                StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow();
            treeHandleRef.set(treeHandle);
            assertThrows(
                NullPointerException.class, () -> treeHandle.tryRunIndependentTopLevelScope(null));
            assertThrows(
                NullPointerException.class, () -> treeHandle.tryExecuteOnTaskScheduler(null));

            StrandsFuture<String> peer =
                treeHandle
                    .tryRunIndependentTopLevelScope(() -> {
                      peerStarted.countDown();
                      releasePeer.await();
                      return "peer-ok";
                    })
                    .orElseThrow();
            peerFutureRef.set(peer);
            assertThat(peerStarted.await(5, SECONDS)).isTrue();
            return "main-ok";
          });

      // Main finishes while peer is still active: Main resolves, tree stays Active!
      assertThat(mainFuture.get(5, SECONDS)).isEqualTo("main-ok");

      // Tree is still Active -> can launch another peer & run permit-sharing callback turns!
      CountDownLatch turnRan = new CountDownLatch(1);
      AtomicBoolean turnInScope = new AtomicBoolean(true);
      assertThat(
              treeHandleRef
                  .get()
                  .tryExecuteOnTaskScheduler(() -> {
                    turnInScope.set(Strands.inScope());
                    turnRan.countDown();
                  }))
          .isTrue();
      assertThat(turnRan.await(5, SECONDS)).isTrue();
      assertThat(turnInScope.get()).isFalse();

      // Now let peer finish -> last Top-Level Scope transitions tree to Terminated!
      releasePeer.countDown();
      assertThat(peerFutureRef.get().get(5, SECONDS)).isEqualTo("peer-ok");
    } finally {
      releasePeer.countDown();
    }

    // After Terminated: both submissions refuse without throwing, and null args still reject!
    ExecutionTreeHandle terminatedHandle = treeHandleRef.get();
    assertThat(terminatedHandle.tryRunIndependentTopLevelScope(() -> 1)).isEmpty();
    assertThat(terminatedHandle.tryExecuteOnTaskScheduler(() -> {})).isFalse();
    assertThrows(
        NullPointerException.class, () -> terminatedHandle.tryRunIndependentTopLevelScope(null));
    assertThrows(
        NullPointerException.class, () -> terminatedHandle.tryExecuteOnTaskScheduler(null));
  }

  @Test
  public void permitSharingCallbackTurn_exceptionPreservesLivenessAndZeroPostTerminatedSubmits()
      throws Exception {
    AtomicInteger backingSubmissions = new AtomicInteger();
    AtomicReference<RuntimeException> propagatedFromTurn1 = new AtomicReference<>();
    AtomicInteger eventCount = new AtomicInteger();
    ThreadLocal<String> ctxLocal = new ThreadLocal<>();
    ExecutorService pool = Executors.newSingleThreadExecutor();
    CountDownLatch allowMainExit = new CountDownLatch(1);
    try {
      Environment env =
          Environment.configureOverlay()
              .eventListener(
                  new EventListener() {
                    @Override
                    public void scopeCreate() {
                      eventCount.incrementAndGet();
                    }

                    @Override
                    public void scopeOpen(long delayNanos) {
                      eventCount.incrementAndGet();
                    }

                    @Override
                    public void scopeClose(long runtimeNanos) {
                      eventCount.incrementAndGet();
                    }

                    @Override
                    public void strandCreate() {
                      eventCount.incrementAndGet();
                    }

                    @Override
                    public void strandStart(long delayNanos) {
                      eventCount.incrementAndGet();
                    }

                    @Override
                    public void strandComplete(long runtimeNanos, Strand.State state) {
                      eventCount.incrementAndGet();
                    }
                  })
              .backingExecutor(r -> {
                backingSubmissions.incrementAndGet();
                pool.execute(() -> {
                  try {
                    r.run();
                  } catch (RuntimeException expectedFromCallbackTurn) {
                    propagatedFromTurn1.set(expectedFromCallbackTurn);
                  }
                });
              })
              .overlay(
                  new Environment() {
                    @Override
                    public Optional<ContextPropagationOperator> contextPropagationOperator() {
                      return Optional.of(runnable -> {
                        String val = ctxLocal.get();
                        return () -> {
                          String prev = ctxLocal.get();
                          ctxLocal.set(val);
                          try {
                            runnable.run();
                          } finally {
                            ctxLocal.set(prev);
                          }
                        };
                      });
                    }
                  });

      CountDownLatch secondTurnRan = new CountDownLatch(1);
      AtomicBoolean secondTurnSawInterrupted = new AtomicBoolean(true);
      AtomicReference<String> secondTurnCtx = new AtomicReference<>("unset");
      AtomicReference<ExecutionTreeHandle> handleRef = new AtomicReference<>();

      ctxLocal.set("launcher-ctx");
      StrandsFuture<Void> main;
      try {
        main =
            Strands.concurrent(
                env,
                () -> {
                  ExecutionTreeHandle h =
                      StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow();
                  handleRef.set(h);
                  // Turn 1 sets carrier interrupt and throws; Turn 2 must still run cleanly with
                  // carrier interrupt scrubbed and without Logical Context propagation!
                  assertThat(
                          h.tryExecuteOnTaskScheduler(() -> {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException("turn1 boom");
                          }))
                      .isTrue();
                  assertThat(
                          h.tryExecuteOnTaskScheduler(() -> {
                            secondTurnSawInterrupted.set(Thread.currentThread().isInterrupted());
                            secondTurnCtx.set(ctxLocal.get());
                            secondTurnRan.countDown();
                          }))
                      .isTrue();
                  allowMainExit.await();
                  return null;
                });
      } finally {
        ctxLocal.remove();
      }

      assertThat(secondTurnRan.await(5, SECONDS)).isTrue();
      assertThat(propagatedFromTurn1.get()).isNotNull();
      assertThat(propagatedFromTurn1.get()).hasMessageThat().isEqualTo("turn1 boom");
      assertThat(secondTurnSawInterrupted.get()).isFalse();
      assertThat(secondTurnCtx.get()).isNull();
      allowMainExit.countDown();
      assertThat(main.awaitTermination(Duration.ofSeconds(5))).isTrue();
      // Only Main's scopeCreate + scopeOpen + scopeClose = 3 events; callback turns emit 0 events.
      assertThat(eventCount.get()).isEqualTo(3);

      int submissionsAtTermination = backingSubmissions.get();
      // Post-Terminated attempts must return false and NEVER submit to backing executor.
      assertThat(handleRef.get().tryExecuteOnTaskScheduler(() -> {})).isFalse();
      assertThat(backingSubmissions.get()).isEqualTo(submissionsAtTermination);
    } finally {
      allowMainExit.countDown();
      pool.shutdownNow();
      assertThat(pool.awaitTermination(5, SECONDS)).isTrue();
    }
  }

  @Test
  public void ambientExecutionTree_outOfScopeOnlyAndDelegatesToProtectedHook() throws Exception {
    assertThrows(NullPointerException.class, () -> StrandsInterop.ambientExecutionTree(null));
    // Zero-arg out-of-scope lookup delegates to DefaultEnvironment's default hook (empty).
    assertThat(StrandsInterop.ambientExecutionTree()).isEmpty();

    AtomicReference<ExecutionTreeHandle> boundHandle = new AtomicReference<>();
    AtomicInteger hookCalls = new AtomicInteger();
    Environment envWithAmbient =
        new Environment() {
          @Override
          protected Optional<ExecutionTreeHandle> findAmbientExecutionTree() {
            hookCalls.incrementAndGet();
            return Optional.ofNullable(boundHandle.get());
          }
        };
    Environment overlaidEnv =
        Environment.configureOverlay().timingMode(TimingMode.OFF).overlay(envWithAmbient);
    Environment nullReturningEnv =
        new Environment() {
          @Override
          @SuppressWarnings("nullness") // Deliberately violating @NullMarked to test rejection.
          protected Optional<ExecutionTreeHandle> findAmbientExecutionTree() {
            return null;
          }
        };

    IllegalStateException hookBoom = new IllegalStateException("ambient-hook-boom");
    Environment throwingEnv =
        new Environment() {
          @Override
          protected Optional<ExecutionTreeHandle> findAmbientExecutionTree() {
            throw hookBoom;
          }
        };
    Environment delegatingEnv =
        new Environment() {
          @Override
          protected Optional<ExecutionTreeHandle> findAmbientExecutionTree() {
            return StrandsInterop.ambientExecutionTree(envWithAmbient);
          }
        };

    // Out-of-scope lookup works directly, through policy overlays, and via acyclic delegation;
    // throwing hooks propagate synchronously as Active Hooks.
    assertThat(StrandsInterop.ambientExecutionTree(envWithAmbient)).isEmpty();
    assertThat(StrandsInterop.ambientExecutionTree(overlaidEnv)).isEmpty();
    assertThat(StrandsInterop.ambientExecutionTree(delegatingEnv)).isEmpty();
    assertThat(hookCalls.get()).isEqualTo(3);
    assertThrows(
        NullPointerException.class, () -> StrandsInterop.ambientExecutionTree(nullReturningEnv));
    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class, () -> StrandsInterop.ambientExecutionTree(throwingEnv));
    assertThat(thrown).isSameInstanceAs(hookBoom);

    // In-scope: null argument still throws NPE BEFORE scope check; non-null throws ISE BEFORE
    // consulting findAmbientExecutionTree().
    Strands.concurrent(
            envWithAmbient,
            () -> {
              ExecutionTreeHandle h = StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow();
              boundHandle.set(h);
              assertThrows(
                  NullPointerException.class, () -> StrandsInterop.ambientExecutionTree(null));
              assertThrows(IllegalStateException.class, StrandsInterop::ambientExecutionTree);
              assertThrows(
                  IllegalStateException.class,
                  () -> StrandsInterop.ambientExecutionTree(envWithAmbient));
              assertThrows(
                  IllegalStateException.class,
                  () -> StrandsInterop.ambientExecutionTree(overlaidEnv));
              return null;
            })
        .get(5, SECONDS);

    assertThat(hookCalls.get()).isEqualTo(3);
    assertThat(StrandsInterop.ambientExecutionTree(envWithAmbient)).hasValue(boundHandle.get());
    assertThat(StrandsInterop.ambientExecutionTree(overlaidEnv)).hasValue(boundHandle.get());
    assertThat(StrandsInterop.ambientExecutionTree(delegatingEnv)).hasValue(boundHandle.get());
    assertThat(hookCalls.get()).isEqualTo(6);
  }

  @Test
  public void shuttingDownScope_enforcesOpenOnlyVsAnyScopeVisibilityContracts() throws Exception {
    AtomicInteger captureCurrentCalls = new AtomicInteger();
    List<Throwable> sliceFailures = Collections.synchronizedList(new ArrayList<>());
    Environment env =
        new Environment() {
          @Override
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            return Optional.of(
                new ContextPropagationOperator() {
                  @Override
                  public Runnable apply(Runnable runnable) {
                    return runnable;
                  }

                  @Override
                  public ContextPropagationOperator captureCurrent() {
                    captureCurrentCalls.incrementAndGet();
                    return r -> r;
                  }
                });
          }

          @Override
          public UnhandledExceptionHandler unhandledExceptionHandler() {
            return (source, cause) -> sliceFailures.add(cause);
          }
        };

    CountDownLatch sliceParked = new CountDownLatch(1);
    AtomicBoolean finallyVerified = new AtomicBoolean(false);

    Strands.concurrent(
            env,
            () -> {
              Strand<Integer> completedVisible = Strands.async(() -> 55);
              assertThat(completedVisible.await()).isEqualTo(55);
              ScopeHandle handle = StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
              assertThat(captureCurrentCalls.get()).isEqualTo(1);

              assertThat(
                      handle.tryDispatch(() -> {
                        sliceParked.countDown();
                        try {
                          new CountDownLatch(1).await();
                        } catch (InterruptedException e) {
                          // Now running inside the Shutting Down scope during Exit Barrier!
                          assertThat(Strands.inScope()).isTrue();
                          // Open-only operations rejected / empty BEFORE captureCurrent()!
                          assertThat(StrandsInterop.tryCaptureOpenScopeHandle()).isEmpty();
                          assertThat(captureCurrentCalls.get()).isEqualTo(1);
                          assertThat(handle.tryAsync(() -> 1)).isEmpty();
                          assertThat(handle.tryDispatch(() -> {})).isFalse();
                          // Out-of-scope-only ambient lookup also rejects inside Shutting Down.
                          assertThrows(
                              NullPointerException.class,
                              () -> StrandsInterop.ambientExecutionTree(null));
                          assertThrows(
                              IllegalStateException.class, StrandsInterop::ambientExecutionTree);
                          assertThrows(
                              IllegalStateException.class,
                              () -> StrandsInterop.ambientExecutionTree(env));
                          assertThrows(IllegalStateException.class, () -> Strands.async(() -> 1));
                          assertThrows(IllegalStateException.class, () -> Strands.scope(() -> 1));
                          assertThrows(
                              IllegalStateException.class,
                              completedVisible::onScopeExitCancelAndDiscard);
                          // Any-current-Scope operations succeed!
                          assertThat(StrandsInterop.findCurrentExecutionTreeHandle()).isPresent();
                          assertThat(StrandsInterop.findCurrentEnvironment()).hasValue(env);
                          try {
                            assertThat(completedVisible.await()).isEqualTo(55);
                          } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(ie);
                          }
                          finallyVerified.set(true);
                        }
                      }))
                  .isTrue();
              assertThat(sliceParked.await(5, SECONDS)).isTrue();
              return null;
            })
        .get(5, SECONDS);

    assertThat(sliceFailures).isEmpty();
    assertThat(finallyVerified.get()).isTrue();
  }

  private static Environment envWithStage4RestoreThrow(
      Throwable restoreFailure, List<UnhandledSource> sources, List<Throwable> causes) {
    return new Environment() {
      @Override
      public Optional<ContextPropagationOperator> contextPropagationOperator() {
        return Optional.of(
            new ContextPropagationOperator() {
              @Override
              public Runnable apply(Runnable runnable) {
                return runnable;
              }

              @Override
              public ContextPropagationOperator captureCurrent() {
                // Intentionally throwing from finally to simulate Stage-4 context restore failure.
                @SuppressWarnings("Finally")
                ContextPropagationOperator snapshot =
                    r ->
                        () -> {
                          try {
                            r.run();
                          } finally {
                            throw Exceptions.sneakyThrow(restoreFailure);
                          }
                        };
                return snapshot;
              }
            });
      }

      @Override
      public UnhandledExceptionHandler unhandledExceptionHandler() {
        return (s, c) -> {
          sources.add(s);
          causes.add(c);
        };
      }
    };
  }

  @Test
  public void scopeHandle_tryDispatchStage4RestoreThrows_escalatesAsSliceFailure()
      throws Exception {
    IOException restoreBoom = new IOException("slice restore boom");
    List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
    List<Throwable> causes = Collections.synchronizedList(new ArrayList<>());
    Environment env = envWithStage4RestoreThrow(restoreBoom, sources, causes);

    CountDownLatch sliceRan = new CountDownLatch(1);
    Strands.concurrent(
            env,
            () -> {
              ScopeHandle handle = StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
              assertThat(handle.tryDispatch(sliceRan::countDown)).isTrue();
              assertThat(sliceRan.await(5, SECONDS)).isTrue();
              return null;
            })
        .get(5, SECONDS);

    assertThat(sources).containsExactly(UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE);
    assertThat(causes).containsExactly(restoreBoom);
  }

  @Test
  public void
      scopeHandle_tryDispatchDuringShutdown_stage3FailureAndStage4Interrupt_absorbsInterrupt()
          throws Exception {
    IllegalStateException bodyBoom = new IllegalStateException("slice-body-boom");
    InterruptedException restoreIe = new InterruptedException("stage4-restore-ie");
    List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
    List<Throwable> causes = Collections.synchronizedList(new ArrayList<>());
    Environment env = envWithStage4RestoreThrow(restoreIe, sources, causes);

    CountDownLatch sliceStarted = new CountDownLatch(1);
    IllegalStateException scopeAbort = new IllegalStateException("scope-abort");
    StrandsFuture<Void> future =
        Strands.concurrent(
            env,
            () -> {
              ScopeHandle handle = StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
              assertThat(
                      handle.tryDispatch(() -> {
                        sliceStarted.countDown();
                        try {
                          new CountDownLatch(1).await();
                        } catch (InterruptedException ignored) {
                          throw bodyBoom;
                        }
                      }))
                  .isTrue();
              assertThat(sliceStarted.await(5, SECONDS)).isTrue();
              throw scopeAbort;
            });

    ExecutionException ex = assertThrows(ExecutionException.class, () -> future.get(5, SECONDS));
    assertThat(ex).hasCauseThat().isSameInstanceAs(scopeAbort);
    assertThat(sources).containsExactly(UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE);
    assertThat(causes).containsExactly(bodyBoom);
    assertThat(bodyBoom.getSuppressed()).isEmpty();
  }

  @Test
  public void scopeHandle_tryAsyncUniformlyUndelivered_escalatesCleanupFailureAfterFutureCancelled()
      throws Exception {
    IOException cleanupBoom = new IOException("tryAsync unwinding boom");
    List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
    List<Throwable> causes = Collections.synchronizedList(new ArrayList<>());

    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler((s, c) -> {
              sources.add(s);
              causes.add(c);
            })
            .overlay(Environment.defaultEnvironment());

    CountDownLatch childStarted = new CountDownLatch(1);
    AtomicReference<StrandsFuture<String>> childFutureRef = new AtomicReference<>();

    // Intentionally throwing from finally to simulate an unwinding cleanup failure.
    @SuppressWarnings("Finally")
    Task<String, IOException> unwindingCleanupTask =
        () -> {
          childStarted.countDown();
          try {
            new CountDownLatch(1).await();
            return "never";
          } finally {
            throw cleanupBoom;
          }
        };

    Strands.concurrent(
            env,
            () -> {
              ScopeHandle handle = StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
              StrandsFuture<String> childFuture =
                  handle.tryAsync(unwindingCleanupTask).orElseThrow();
              childFutureRef.set(childFuture);
              assertThat(childStarted.await(5, SECONDS)).isTrue();
              // Cancel and await the returned StrandsFuture inside the scope: because tryAsync
              // strands are Uniformly Undelivered + Cancel and Discard, the unwinding cleanupBoom
              // MUST STILL escalate at Scope exit as UNDELIVERED_CANCELLATION_CLEANUP_FAILURE!
              assertThat(childFuture.cancelAndAwaitTermination(Duration.ofSeconds(5))).isTrue();
              return "scope-normal";
            })
        .get(5, SECONDS);

    assertThat(childFutureRef.get().isCancelled()).isTrue();
    assertThat(sources).containsExactly(UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE);
    assertThat(causes).containsExactly(cleanupBoom);
  }

  @Test
  public void scopeHandle_tryAsyncRacingWithScopeExit_neverDeadlocksOrLeaksEvents()
      throws Exception {
    AtomicInteger strandCreates = new AtomicInteger();
    AtomicInteger strandStarts = new AtomicInteger();
    AtomicInteger strandCompletes = new AtomicInteger();
    List<Throwable> unhandled = Collections.synchronizedList(new ArrayList<>());

    Environment env =
        Environment.configureOverlay()
            .eventListener(
                new EventListener() {
                  @Override
                  public void strandCreate() {
                    strandCreates.incrementAndGet();
                  }

                  @Override
                  public void strandStart(long delayNanos) {
                    strandStarts.incrementAndGet();
                  }

                  @Override
                  public void strandComplete(long runtimeNanos, Strand.State state) {
                    strandCompletes.incrementAndGet();
                  }
                })
            .unhandledExceptionHandler((source, cause) -> unhandled.add(cause))
            .overlay(Environment.defaultEnvironment());

    ExecutorService callers = Executors.newFixedThreadPool(4);
    AtomicInteger refusedCount = new AtomicInteger();
    AtomicBoolean postExitViolation = new AtomicBoolean(false);
    try {
      Strands.concurrent(
              env,
              () -> {
                for (int round = 0; round < 150; round++) {
                  CountDownLatch workersReady = new CountDownLatch(4);
                  CountDownLatch startRace = new CountDownLatch(1);
                  CountDownLatch firstAttemptDone = new CountDownLatch(1);
                  AtomicBoolean scopeExited = new AtomicBoolean(false);
                  List<Future<?>> submissions = new ArrayList<>(4);
                  try {
                    var _ =
                        Strands.scope(() -> {
                          ScopeHandle handle =
                              StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
                          for (int t = 0; t < 4; t++) {
                            submissions.add(
                                callers.submit(() -> {
                                  workersReady.countDown();
                                  try {
                                    if (!startRace.await(5, SECONDS)) {
                                      throw new AssertionError("startRace timeout");
                                    }
                                  } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    return;
                                  }
                                  for (int k = 0; k < 4; k++) {
                                    Optional<StrandsFuture<String>> launched =
                                        handle.tryAsync(() -> {
                                          if (scopeExited.get()) {
                                            postExitViolation.set(true);
                                          }
                                          return "ok";
                                        });
                                    if (k == 0) {
                                      firstAttemptDone.countDown();
                                    }
                                    if (launched.isPresent()) {
                                      try {
                                        assertThat(
                                                launched
                                                    .get()
                                                    .awaitTermination(Duration.ofSeconds(5)))
                                            .isTrue();
                                      } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                        return;
                                      }
                                    } else {
                                      refusedCount.incrementAndGet();
                                    }
                                  }
                                }));
                          }
                          assertThat(workersReady.await(5, SECONDS)).isTrue();
                          startRace.countDown();
                          assertThat(firstAttemptDone.await(5, SECONDS)).isTrue();
                          return null;
                        });
                    scopeExited.set(true);
                  } finally {
                    startRace.countDown();
                    for (Future<?> submission : submissions) {
                      var _ = submission.get(5, SECONDS);
                    }
                  }
                }
                return null;
              })
          .get(15, SECONDS);
    } finally {
      callers.shutdownNow();
      assertThat(callers.awaitTermination(5, SECONDS)).isTrue();
    }

    assertThat(postExitViolation.get()).isFalse();
    assertThat(unhandled).isEmpty();
    assertThat(strandCreates.get()).isGreaterThan(0);
    assertThat(refusedCount.get()).isGreaterThan(0);
    assertThat(strandCompletes.get()).isEqualTo(strandCreates.get());
    assertThat(strandStarts.get()).isAtMost(strandCreates.get());
  }

  @Test
  public void
      executionTreeHandle_externalSubmissionsRacingWithActiveVtsAndTermination_neverDeadlocks()
          throws Exception {
    ExecutorService callers = Executors.newFixedThreadPool(4);
    AtomicInteger acceptedTurns = new AtomicInteger();
    AtomicBoolean permitViolation = new AtomicBoolean(false);
    AtomicBoolean turnInScopeViolation = new AtomicBoolean(false);
    try {
      for (int round = 0; round < 40; round++) {
        boolean requireConcurrentTurn = (round == 0);
        AtomicReference<ExecutionTreeHandle> handleRef = new AtomicReference<>();
        AtomicInteger inPermit = new AtomicInteger();
        CountDownLatch handleReady = new CountDownLatch(1);
        CountDownLatch workersReady = new CountDownLatch(4);
        CountDownLatch startRace = new CountDownLatch(1);
        CountDownLatch firstTurnAccepted = new CountDownLatch(1);
        List<Future<?>> externalTasks = new ArrayList<>(4);

        try {
          StrandsFuture<String> main =
              Strands.concurrent(() -> {
                handleRef.set(StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow());
                handleReady.countDown();
                assertThat(startRace.await(5, SECONDS)).isTrue();
                List<Strand<Integer>> children = new ArrayList<>(4);
                for (int i = 0; i < 4; i++) {
                  int idx = i;
                  children.add(
                      Strands.async(() -> {
                        if (inPermit.incrementAndGet() != 1) {
                          permitViolation.set(true);
                        }
                        try {
                          Thread.onSpinWait();
                          return idx;
                        } finally {
                          inPermit.decrementAndGet();
                        }
                      }));
                }
                int sum = 0;
                for (Strand<Integer> child : children) {
                  sum += child.await();
                }
                if (requireConcurrentTurn) {
                  assertThat(firstTurnAccepted.await(5, SECONDS)).isTrue();
                }
                return "sum=" + sum;
              });

          assertThat(handleReady.await(5, SECONDS)).isTrue();
          ExecutionTreeHandle treeHandle = handleRef.get();

          for (int t = 0; t < 4; t++) {
            int worker = t;
            externalTasks.add(
                callers.submit(() -> {
                  workersReady.countDown();
                  try {
                    if (!startRace.await(5, SECONDS)) {
                      throw new AssertionError("startRace timeout");
                    }
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                  }
                  for (int k = 0; k < 25; k++) {
                    if ((worker + k) % 2 == 0) {
                      boolean accepted =
                          treeHandle.tryExecuteOnTaskScheduler(() -> {
                            if (inPermit.incrementAndGet() != 1) {
                              permitViolation.set(true);
                            }
                            try {
                              if (Strands.inScope()) {
                                turnInScopeViolation.set(true);
                              }
                            } finally {
                              inPermit.decrementAndGet();
                            }
                          });
                      if (accepted) {
                        acceptedTurns.incrementAndGet();
                        firstTurnAccepted.countDown();
                      }
                    } else {
                      Optional<StrandsFuture<Integer>> peer =
                          treeHandle.tryRunIndependentTopLevelScope(() -> 1);
                      if (peer.isPresent()) {
                        try {
                          assertThat(peer.get().awaitTermination(Duration.ofSeconds(5))).isTrue();
                        } catch (InterruptedException e) {
                          Thread.currentThread().interrupt();
                          return;
                        }
                      }
                    }
                  }
                }));
          }

          assertThat(workersReady.await(5, SECONDS)).isTrue();
          startRace.countDown();
          assertThat(main.get(5, SECONDS)).isEqualTo("sum=6");
          for (Future<?> f : externalTasks) {
            var _ = f.get(10, SECONDS);
          }
          assertThat(main.awaitTermination(Duration.ofSeconds(5))).isTrue();
          assertThat(treeHandle.tryExecuteOnTaskScheduler(() -> {})).isFalse();
          assertThat(treeHandle.tryRunIndependentTopLevelScope(() -> 1)).isEmpty();
        } finally {
          startRace.countDown();
          firstTurnAccepted.countDown();
        }
      }
    } finally {
      callers.shutdownNow();
      assertThat(callers.awaitTermination(5, SECONDS)).isTrue();
    }
    assertThat(permitViolation.get()).isFalse();
    assertThat(turnInScopeViolation.get()).isFalse();
    assertThat(acceptedTurns.get()).isGreaterThan(0);
  }

  @Test
  public void scopeHandle_tryAsyncCancelRacingWithNormalCompletion_alwaysTerminates()
      throws Exception {
    List<Throwable> unhandled = Collections.synchronizedList(new ArrayList<>());
    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler((source, cause) -> unhandled.add(cause))
            .overlay(Environment.defaultEnvironment());
    ExecutorService cancellers = Executors.newFixedThreadPool(2);
    AtomicInteger cancelledCount = new AtomicInteger();
    try {
      Strands.concurrent(
              env,
              () -> {
                ScopeHandle handle = StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
                for (int i = 0; i < 200; i++) {
                  boolean allowCancelWindow = (i % 20 == 0);
                  CountDownLatch cancellerReady = new CountDownLatch(1);
                  CountDownLatch started = new CountDownLatch(1);
                  StrandsFuture<String> future =
                      handle
                          .tryAsync(() -> {
                            started.countDown();
                            if (allowCancelWindow) {
                              LockSupport.parkNanos(5_000_000L);
                            }
                            return "ok";
                          })
                          .orElseThrow();
                  Future<?> cancelTask =
                      cancellers.submit(() -> {
                        cancellerReady.countDown();
                        try {
                          if (!started.await(5, SECONDS)) {
                            throw new AssertionError("started timeout");
                          }
                        } catch (InterruptedException e) {
                          Thread.currentThread().interrupt();
                          return;
                        }
                        if (future.cancel(true)) {
                          cancelledCount.incrementAndGet();
                        }
                      });
                  assertThat(cancellerReady.await(5, SECONDS)).isTrue();
                  assertThat(future.awaitTermination(Duration.ofSeconds(5))).isTrue();
                  var _ = cancelTask.get(5, SECONDS);
                }
                return null;
              })
          .get(15, SECONDS);
    } finally {
      cancellers.shutdownNow();
      assertThat(cancellers.awaitTermination(5, SECONDS)).isTrue();
    }
    assertThat(cancelledCount.get()).isGreaterThan(0);
    assertThat(unhandled).isEmpty();
  }

  @Test
  public void tryRunIndependentTopLevelScope_captureRacesWithTreeTermination_discardsAndRefuses()
      throws Exception {
    CountDownLatch mainEntered = new CountDownLatch(1);
    CountDownLatch releaseMain = new CountDownLatch(1);
    AtomicReference<ExecutionTreeHandle> treeHandleRef = new AtomicReference<>();
    AtomicInteger applyCalls = new AtomicInteger();
    AtomicInteger discardCalls = new AtomicInteger();
    AtomicReference<StrandsFuture<String>> mainFutureRef = new AtomicReference<>();

    Environment env =
        new Environment() {
          @Override
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            return Optional.of(
                new ContextPropagationOperator() {
                  @Override
                  public Runnable apply(Runnable runnable) {
                    if (applyCalls.incrementAndGet() == 2) {
                      // Second capture is from tryRunIndependentTopLevelScope: let Main finish
                      // and transition the tree to Terminated while capture is in flight.
                      releaseMain.countDown();
                      try {
                        assertThat(mainFutureRef.get().awaitTermination(Duration.ofSeconds(5)))
                            .isTrue();
                      } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                      }
                    }
                    return runnable;
                  }

                  @Override
                  public void discard(Runnable wrapped) {
                    discardCalls.incrementAndGet();
                  }
                });
          }
        };

    try {
      StrandsFuture<String> mainFuture =
          Strands.concurrent(
              env,
              () -> {
                treeHandleRef.set(StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow());
                mainEntered.countDown();
                releaseMain.await();
                return "main-done";
              });
      mainFutureRef.set(mainFuture);
      assertThat(mainEntered.await(5, SECONDS)).isTrue();

      // Tree terminates during op.apply() (proving capture ran before registering active scope),
      // invokes discard() once, and returns Optional.empty() (Conditional Submission Refusal):
      assertThat(treeHandleRef.get().tryRunIndependentTopLevelScope(() -> "late")).isEmpty();
      assertThat(mainFuture.get(5, SECONDS)).isEqualTo("main-done");
      assertThat(discardCalls.get()).isEqualTo(1);
    } finally {
      releaseMain.countDown();
    }
  }

  @Test
  public void scopeHandle_tryAsyncFailedStrandLostToDirectHandleCancel_escalatesOnce()
      throws Exception {
    List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
    List<Throwable> causes = Collections.synchronizedList(new ArrayList<>());
    IOException domainBoom = new IOException("domain-failure-lost-to-cancel");
    AtomicInteger escalationsSeenAtTermination = new AtomicInteger(-1);
    AtomicBoolean listenerSawInterrupted = new AtomicBoolean(true);

    Environment env =
        new Environment() {
          @Override
          public UnhandledExceptionHandler unhandledExceptionHandler() {
            return (source, cause) -> {
              sources.add(source);
              causes.add(cause);
            };
          }
        };

    Strands.concurrent(
            env,
            () -> {
              Scope current = Scope.current();
              // Create a Cancel-and-Discard Uniformly Undelivered AsyncStrand whose failure races
              // with direct handle cancellation before onTerminal delivers the failure to future:
              CountDownLatch strandFailed = new CountDownLatch(1);
              AsyncStrand<String> strand =
                  new AsyncStrand<>(
                      current,
                      () -> {
                        throw domainBoom;
                      },
                      ScopeExitPolicy.CANCEL_AND_DISCARD,
                      /* uniformlyUndelivered= */ true);
              assertThat(strand.tryStartWithSnapshot(/* reusableSnapshot= */ null)).isTrue();
              // Register a listener that cancels the bridged future before bridge's onTerminal
              // completes the future (deterministic race reproduction):
              AtomicReference<StrandsFuture<String>> futureRef = new AtomicReference<>();
              var _ =
                  strand.registerListener(() -> {
                    StrandsFuture<String> f = futureRef.get();
                    if (f != null) {
                      var _ = f.cancel(true);
                    }
                    strandFailed.countDown();
                  });
              StrandsFuture<String> bridged = ScopeHandle.bridgeStrandToFuture(strand);
              bridged.addTerminationListener(
                  () -> {
                    escalationsSeenAtTermination.set(sources.size());
                    listenerSawInterrupted.set(Thread.currentThread().isInterrupted());
                  },
                  MoreExecutors.directExecutor());
              futureRef.set(bridged);
              assertThat(strandFailed.await(5, SECONDS)).isTrue();
              assertThat(bridged.awaitTermination(Duration.ofSeconds(5))).isTrue();
              assertThat(bridged.isCancelled()).isTrue();
              assertThat(strand.state()).isEqualTo(Strand.State.FAILED);
              return null;
            })
        .get(5, SECONDS);

    // Domain failure lost to direct handle cancel must escalate synchronously BEFORE
    // markTerminated() and exactly once (never dropped, never double-reported on Scope exit):
    assertThat(escalationsSeenAtTermination.get()).isEqualTo(1);
    assertThat(listenerSawInterrupted.get()).isFalse();
    assertThat(sources).containsExactly(UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE);
    assertThat(causes).containsExactly(domainBoom);
  }

  @Test
  public void scopeHandle_tryAsync_nonCancelledFailureAndCancelAndDiscardOnScopeExit()
      throws Exception {
    IOException domainBoom = new IOException("direct-tryAsync-failure");
    IOException uncancelledBoom = new IOException("uncancelled-tryAsync-failure");
    List<Throwable> unhandled = Collections.synchronizedList(new ArrayList<>());
    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler((source, cause) -> unhandled.add(cause))
            .overlay(Environment.defaultEnvironment());

    CountDownLatch blockedStarted = new CountDownLatch(1);
    CountDownLatch blockedInterrupted = new CountDownLatch(1);
    AtomicReference<StrandsFuture<String>> uncancelledFailedRef = new AtomicReference<>();

    String result =
        Strands.concurrent(
                env,
                () -> {
                  ScopeHandle handle = StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
                  // 1. Non-cancelled failing tryAsync delivers unwrapped cause via future.get().
                  StrandsFuture<String> failing =
                      handle
                          .<String>tryAsync(() -> {
                            throw domainBoom;
                          })
                          .orElseThrow();
                  ExecutionException ex =
                      assertThrows(ExecutionException.class, () -> failing.get(5, SECONDS));
                  assertThat(ex).hasCauseThat().isSameInstanceAs(domainBoom);

                  // 2. Uncancelled blocked child is cancelled & discarded at normal Scope exit
                  // (would deadlock exit if policy were AWAIT_AND_REPORT).
                  var _ =
                      handle
                          .tryAsync(() -> {
                            blockedStarted.countDown();
                            try {
                              new CountDownLatch(1).await();
                              return "never";
                            } catch (InterruptedException e) {
                              blockedInterrupted.countDown();
                              throw e;
                            }
                          })
                          .orElseThrow();
                  assertThat(blockedStarted.await(5, SECONDS)).isTrue();

                  // 3. Uncancelled failing child is discarded at normal Scope exit without failing
                  // the owning Scope or escalating (Cancel and Discard FAILED disposition).
                  StrandsFuture<String> uncancelledFailed =
                      handle
                          .<String>tryAsync(() -> {
                            throw uncancelledBoom;
                          })
                          .orElseThrow();
                  assertThat(uncancelledFailed.awaitTermination(Duration.ofSeconds(5))).isTrue();
                  uncancelledFailedRef.set(uncancelledFailed);
                  return "scope-ok";
                })
            .get(5, SECONDS);

    assertThat(result).isEqualTo("scope-ok");
    assertThat(blockedInterrupted.await(5, SECONDS)).isTrue();
    ExecutionException ex =
        assertThrows(ExecutionException.class, () -> uncancelledFailedRef.get().get(5, SECONDS));
    assertThat(ex).hasCauseThat().isSameInstanceAs(uncancelledBoom);
    assertThat(unhandled).isEmpty();
  }

  @Test
  public void scopeHandle_bridgeStrandToFuture_scrubsAsyncVtInterruptAndPreservesInlineInterrupt()
      throws Exception {
    AtomicBoolean cancelListenerSawInterrupted = new AtomicBoolean(true);
    AtomicBoolean ieCompletionListenerSawInterrupted = new AtomicBoolean(true);
    AtomicBoolean ieTerminationListenerSawInterrupted = new AtomicBoolean(true);
    CountDownLatch childStarted = new CountDownLatch(1);
    CountDownLatch listenersDone = new CountDownLatch(3);

    Strands.concurrent(() -> {
          ScopeHandle handle = StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();

          // 1. Direct handle cancel interrupts child VT; directExecutor termination listener
          // must still observe isInterrupted() == false.
          StrandsFuture<String> cancelled =
              handle
                  .tryAsync(() -> {
                    childStarted.countDown();
                    new CountDownLatch(1).await();
                    return "never";
                  })
                  .orElseThrow();
          cancelled.addTerminationListener(
              () -> {
                cancelListenerSawInterrupted.set(Thread.currentThread().isInterrupted());
                listenersDone.countDown();
              },
              MoreExecutors.directExecutor());
          assertThat(childStarted.await(5, SECONDS)).isTrue();
          assertThat(cancelled.cancelAndAwaitTermination(Duration.ofSeconds(5))).isTrue();

          // 2. Child throwing InterruptedException restores VT interrupt before publishTerminal;
          // directExecutor completion and termination listeners must see isInterrupted()==false.
          StrandsFuture<String> ieFuture =
              handle
                  .<String>tryAsync(() -> {
                    throw new InterruptedException("body-ie");
                  })
                  .orElseThrow();
          ieFuture.addListener(
              () -> {
                ieCompletionListenerSawInterrupted.set(Thread.currentThread().isInterrupted());
                listenersDone.countDown();
              },
              MoreExecutors.directExecutor());
          ieFuture.addTerminationListener(
              () -> {
                ieTerminationListenerSawInterrupted.set(Thread.currentThread().isInterrupted());
                listenersDone.countDown();
              },
              MoreExecutors.directExecutor());
          assertThat(ieFuture.awaitTermination(Duration.ofSeconds(5))).isTrue();

          // 3. Inline already-terminal fast path (registerListener == null) preserves the
          // calling thread's pre-existing interrupt status.
          AsyncStrand<String> alreadyDone =
              new AsyncStrand<>(
                  Scope.current(),
                  () -> "already-done",
                  ScopeExitPolicy.CANCEL_AND_DISCARD,
                  /* uniformlyUndelivered= */ true);
          assertThat(alreadyDone.tryStartWithSnapshot(/* reusableSnapshot= */ null)).isTrue();
          assertThat(alreadyDone.await()).isEqualTo("already-done");
          Thread.currentThread().interrupt();
          try {
            StrandsFuture<String> inlineBridged = ScopeHandle.bridgeStrandToFuture(alreadyDone);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            assertThat(inlineBridged.isDone()).isTrue();
            assertThat(inlineBridged.awaitTermination(Duration.ZERO)).isTrue();
          } finally {
            var _ = Thread.interrupted();
          }
          return null;
        })
        .get(5, SECONDS);

    assertThat(listenersDone.await(5, SECONDS)).isTrue();
    assertThat(cancelListenerSawInterrupted.get()).isFalse();
    assertThat(ieCompletionListenerSawInterrupted.get()).isFalse();
    assertThat(ieTerminationListenerSawInterrupted.get()).isFalse();
  }

  @Test
  public void
      scopeHandle_bridgeStrandToFuture_lostNestedInterruptedException_escalatesOnceAndScrubs()
          throws Exception {
    List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
    List<Throwable> causes = Collections.synchronizedList(new ArrayList<>());
    IOException nestedCleanupBoom = new IOException("nested-cleanup-boom");
    AtomicInteger escalationsAtTermination = new AtomicInteger(-1);
    AtomicBoolean terminationListenerSawInterrupted = new AtomicBoolean(true);

    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler((s, c) -> {
              sources.add(s);
              causes.add(c);
            })
            .overlay(Environment.defaultEnvironment());

    Strands.concurrent(
            env,
            () -> {
              Scope current = Scope.current();
              // Case A: IE1 -> suppressed IE2 -> suppressed nestedCleanupBoom + duplicate wrapped
              // FailedTaskException(nestedCleanupBoom) lost to direct cancel -> single escalation
              // before markTerminated() with clean interrupt status on termination listener.
              CountDownLatch nestedDone = new CountDownLatch(1);
              AsyncStrand<String> nestedStrand =
                  new AsyncStrand<>(
                      current,
                      () -> {
                        InterruptedException ie1 = new InterruptedException("ie-outer");
                        InterruptedException ie2 = new InterruptedException("ie-inner");
                        ie2.addSuppressed(nestedCleanupBoom);
                        ie1.addSuppressed(ie2);
                        ie1.addSuppressed(new FailedTaskException(nestedCleanupBoom));
                        throw ie1;
                      },
                      ScopeExitPolicy.CANCEL_AND_DISCARD,
                      /* uniformlyUndelivered= */ true);
              assertThat(nestedStrand.tryStartWithSnapshot(/* reusableSnapshot= */ null)).isTrue();
              AtomicReference<StrandsFuture<String>> nestedFutureRef = new AtomicReference<>();
              var _ =
                  nestedStrand.registerListener(() -> {
                    StrandsFuture<String> f = nestedFutureRef.get();
                    if (f != null) {
                      var _ = f.cancel(true);
                    }
                    nestedDone.countDown();
                  });
              StrandsFuture<String> nestedBridged = ScopeHandle.bridgeStrandToFuture(nestedStrand);
              nestedBridged.addTerminationListener(
                  () -> {
                    escalationsAtTermination.set(sources.size());
                    terminationListenerSawInterrupted.set(Thread.currentThread().isInterrupted());
                  },
                  MoreExecutors.directExecutor());
              nestedFutureRef.set(nestedBridged);
              assertThat(nestedDone.await(5, SECONDS)).isTrue();
              assertThat(nestedBridged.awaitTermination(Duration.ofSeconds(5))).isTrue();

              // Case B: bare InterruptedException lost to direct cancel -> absorbed, 0 escalations,
              // clean interrupt status on termination listener.
              CountDownLatch bareDone = new CountDownLatch(1);
              CountDownLatch bareListenerDone = new CountDownLatch(1);
              AtomicBoolean bareListenerSawInterrupted = new AtomicBoolean(true);
              AsyncStrand<String> bareStrand =
                  new AsyncStrand<>(
                      current,
                      () -> {
                        throw new InterruptedException("bare-ie");
                      },
                      ScopeExitPolicy.CANCEL_AND_DISCARD,
                      /* uniformlyUndelivered= */ true);
              assertThat(bareStrand.tryStartWithSnapshot(/* reusableSnapshot= */ null)).isTrue();
              AtomicReference<StrandsFuture<String>> bareFutureRef = new AtomicReference<>();
              var _ =
                  bareStrand.registerListener(() -> {
                    StrandsFuture<String> f = bareFutureRef.get();
                    if (f != null) {
                      var _ = f.cancel(true);
                    }
                    bareDone.countDown();
                  });
              StrandsFuture<String> bareBridged = ScopeHandle.bridgeStrandToFuture(bareStrand);
              bareBridged.addTerminationListener(
                  () -> {
                    bareListenerSawInterrupted.set(Thread.currentThread().isInterrupted());
                    bareListenerDone.countDown();
                  },
                  MoreExecutors.directExecutor());
              bareFutureRef.set(bareBridged);
              assertThat(bareDone.await(5, SECONDS)).isTrue();
              assertThat(bareBridged.awaitTermination(Duration.ofSeconds(5))).isTrue();
              assertThat(bareListenerDone.await(5, SECONDS)).isTrue();
              assertThat(bareBridged.isCancelled()).isTrue();
              assertThat(bareStrand.state()).isEqualTo(Strand.State.FAILED);
              assertThat(bareListenerSawInterrupted.get()).isFalse();
              return null;
            })
        .get(5, SECONDS);

    assertThat(escalationsAtTermination.get()).isEqualTo(1);
    assertThat(terminationListenerSawInterrupted.get()).isFalse();
    assertThat(sources).containsExactly(UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE);
    assertThat(causes).containsExactly(nestedCleanupBoom);
  }

  @Test
  public void scopeHandle_tryAsync_synchronousLaunchFailure_zeroLeakAndHandleReusable()
      throws Exception {
    AtomicBoolean failApply = new AtomicBoolean(false);
    AtomicBoolean rejectBacking = new AtomicBoolean(false);
    AtomicInteger discardCalls = new AtomicInteger();
    AtomicInteger strandCreates = new AtomicInteger();
    AtomicInteger strandCompletes = new AtomicInteger();
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      Environment env =
          Environment.configureOverlay()
              .eventListener(
                  new EventListener() {
                    @Override
                    public void strandCreate() {
                      strandCreates.incrementAndGet();
                    }

                    @Override
                    public void strandComplete(long runtimeNanos, Strand.State state) {
                      strandCompletes.incrementAndGet();
                    }
                  })
              .backingExecutor(cmd -> {
                if (rejectBacking.get()) {
                  throw new RejectedExecutionException("reject-tryAsync");
                }
                pool.execute(cmd);
              })
              .overlay(
                  new Environment() {
                    @Override
                    public Optional<ContextPropagationOperator> contextPropagationOperator() {
                      return Optional.of(
                          new ContextPropagationOperator() {
                            @Override
                            public Runnable apply(Runnable runnable) {
                              return runnable;
                            }

                            @Override
                            public ContextPropagationOperator captureCurrent() {
                              return new ContextPropagationOperator() {
                                @Override
                                public Runnable apply(Runnable r) {
                                  if (failApply.get()) {
                                    throw new IllegalStateException("snapshot-apply-boom");
                                  }
                                  return r;
                                }

                                @Override
                                public void discard(Runnable wrapped) {
                                  discardCalls.incrementAndGet();
                                }
                              };
                            }

                            @Override
                            public void discard(Runnable wrapped) {
                              discardCalls.incrementAndGet();
                            }
                          });
                    }
                  });

      CountDownLatch mainReady = new CountDownLatch(1);
      CountDownLatch allowMainExit = new CountDownLatch(1);
      AtomicReference<ScopeHandle> handleRef = new AtomicReference<>();
      try {
        StrandsFuture<String> main =
            Strands.concurrent(
                env,
                () -> {
                  handleRef.set(StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow());
                  mainReady.countDown();
                  allowMainExit.await();
                  return "main-done";
                });

        assertThat(mainReady.await(5, SECONDS)).isTrue();
        // Wait for the single-threaded backing pool to finish draining Main's VT unmount so
        // SequentialExecutor is guaranteed idle before testing synchronous backing rejection.
        var _ = pool.submit(() -> {}).get(5, SECONDS);
        ScopeHandle handle = handleRef.get();

        // 1. Snapshot apply() throws -> synchronous reject, 0 events, 0 discards.
        failApply.set(true);
        IllegalStateException applyEx =
            assertThrows(IllegalStateException.class, () -> handle.tryAsync(() -> "a"));
        assertThat(applyEx).hasMessageThat().isEqualTo("snapshot-apply-boom");
        failApply.set(false);
        assertThat(strandCreates.get()).isEqualTo(0);

        // 2. External thread submits while Main is parked (SequentialExecutor idle) -> backing
        // executor throws synchronously -> 0 events, 0 discards.
        rejectBacking.set(true);
        RejectedExecutionException backingEx =
            assertThrows(RejectedExecutionException.class, () -> handle.tryAsync(() -> "b"));
        assertThat(backingEx).hasMessageThat().isEqualTo("reject-tryAsync");
        rejectBacking.set(false);
        assertThat(strandCreates.get()).isEqualTo(0);

        // 3. ScopeHandle remains reusable after failed launches.
        String ok = handle.tryAsync(() -> "recovered").orElseThrow().get(5, SECONDS);
        assertThat(ok).isEqualTo("recovered");
        allowMainExit.countDown();
        assertThat(main.get(5, SECONDS)).isEqualTo("main-done");
      } finally {
        allowMainExit.countDown();
      }
      assertThat(strandCreates.get()).isEqualTo(1);
      assertThat(strandCompletes.get()).isEqualTo(1);
      assertThat(discardCalls.get()).isEqualTo(0);
    } finally {
      pool.shutdownNow();
      assertThat(pool.awaitTermination(5, SECONDS)).isTrue();
    }
  }

  @Test
  public void scopeHandle_tryCaptureOpenScopeHandle_rejectsNullSnapshot() throws Exception {
    Environment nullSnapshotEnv =
        new Environment() {
          @Override
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            return Optional.of(
                new ContextPropagationOperator() {
                  @Override
                  public Runnable apply(Runnable runnable) {
                    return runnable;
                  }

                  @Override
                  @SuppressWarnings("nullness") // Deliberately testing null snapshot rejection.
                  public ContextPropagationOperator captureCurrent() {
                    return null;
                  }
                });
          }
        };

    Strands.concurrent(
            nullSnapshotEnv,
            () -> {
              assertThrows(NullPointerException.class, StrandsInterop::tryCaptureOpenScopeHandle);
              return null;
            })
        .get(5, SECONDS);
  }

  @Test
  public void
      tryRunIndependentTopLevelScope_launchFailureRollback_survivesNToNMinus1AndTerminates1To0()
          throws Exception {
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      // Part 1: 2 -> 1 rollback (Main still active when peer's backingExecutor rejects).
      AtomicInteger scopeCreates = new AtomicInteger();
      AtomicInteger discardCalls = new AtomicInteger();
      AtomicBoolean rejectNext = new AtomicBoolean(false);
      Environment env1 =
          Environment.configureOverlay()
              .eventListener(
                  new EventListener() {
                    @Override
                    public void scopeCreate() {
                      scopeCreates.incrementAndGet();
                    }
                  })
              .backingExecutor(cmd -> {
                if (rejectNext.compareAndSet(true, false)) {
                  throw new RejectedExecutionException("reject-peer-2-to-1");
                }
                pool.execute(cmd);
              })
              .overlay(
                  new Environment() {
                    @Override
                    public Optional<ContextPropagationOperator> contextPropagationOperator() {
                      return Optional.of(
                          new ContextPropagationOperator() {
                            @Override
                            public Runnable apply(Runnable runnable) {
                              return runnable;
                            }

                            @Override
                            public void discard(Runnable wrapped) {
                              discardCalls.incrementAndGet();
                            }
                          });
                    }
                  });

      AtomicReference<ExecutionTreeHandle> handle1Ref = new AtomicReference<>();
      CountDownLatch main1Ready = new CountDownLatch(1);
      CountDownLatch allowMain1Exit = new CountDownLatch(1);
      try {
        StrandsFuture<String> main1 =
            Strands.concurrent(
                env1,
                () -> {
                  handle1Ref.set(StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow());
                  main1Ready.countDown();
                  allowMain1Exit.await();
                  return "main1-done";
                });
        assertThat(main1Ready.await(5, SECONDS)).isTrue();
        var _ = pool.submit(() -> {}).get(5, SECONDS);
        ExecutionTreeHandle h1 = handle1Ref.get();
        // External thread launches while Main is parked (SequentialExecutor idle) -> backing
        // executor rejects synchronously -> 2 -> 1 rollback with discard, tree stays Active.
        rejectNext.set(true);
        RejectedExecutionException peerReject =
            assertThrows(
                RejectedExecutionException.class,
                () -> h1.tryRunIndependentTopLevelScope(() -> "x"));
        assertThat(peerReject).hasMessageThat().isEqualTo("reject-peer-2-to-1");
        String peerRes =
            h1.tryRunIndependentTopLevelScope(() -> "peer-after-rollback")
                .orElseThrow()
                .get(5, SECONDS);
        assertThat(peerRes).isEqualTo("peer-after-rollback");
        allowMain1Exit.countDown();
        assertThat(main1.get(5, SECONDS)).isEqualTo("main1-done");
      } finally {
        allowMain1Exit.countDown();
      }
      assertThat(discardCalls.get()).isEqualTo(1);
      // 1 Main + 1 successful peer = 2 scopeCreate events (failed peer emitted 0).
      assertThat(scopeCreates.get()).isEqualTo(2);
      assertThat(handle1Ref.get().tryRunIndependentTopLevelScope(() -> "post-term")).isEmpty();

      // Part 2: 1 -> 0 rollback from an external thread when Main exits after external thread
      // registers activeTopLevelScopes (1 -> 2) and before vt.start() hits backing rejection.
      AtomicInteger peerScopeCreates = new AtomicInteger();
      AtomicInteger peerDiscardCalls = new AtomicInteger();
      AtomicBoolean rejectPeerSubmission = new AtomicBoolean(false);
      CountDownLatch registered = new CountDownLatch(1);
      CountDownLatch blockAfterRegister = new CountDownLatch(1);
      CountDownLatch allowMainExit = new CountDownLatch(1);
      CountDownLatch mainReady = new CountDownLatch(1);
      AtomicReference<ExecutionContext> context2Ref = new AtomicReference<>();
      AtomicReference<ExecutionTreeHandle> handle2Ref = new AtomicReference<>();

      Executor rejectableBacking =
          cmd -> {
            if (rejectPeerSubmission.get()) {
              throw new RejectedExecutionException("reject-peer-1-to-0");
            }
            pool.execute(cmd);
          };

      Environment env2 =
          Environment.configureOverlay()
              .eventListener(
                  new EventListener() {
                    @Override
                    public void scopeCreate() {
                      peerScopeCreates.incrementAndGet();
                    }
                  })
              .backingExecutor(rejectableBacking)
              .overlay(
                  new Environment() {
                    @Override
                    public Optional<ContextPropagationOperator> contextPropagationOperator() {
                      return Optional.of(
                          new ContextPropagationOperator() {
                            @Override
                            public Runnable apply(Runnable runnable) {
                              return runnable;
                            }

                            @Override
                            public void discard(Runnable wrapped) {
                              peerDiscardCalls.incrementAndGet();
                            }
                          });
                    }
                  });

      Thread external = null;
      try {
        StrandsFuture<String> main =
            Strands.concurrent(
                env2,
                () -> {
                  context2Ref.set(Scope.current().context());
                  handle2Ref.set(StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow());
                  mainReady.countDown();
                  allowMainExit.await();
                  return "main-done";
                });
        assertThat(mainReady.await(5, SECONDS)).isTrue();

        AtomicReference<Throwable> extError = new AtomicReference<>();
        external =
            Thread.ofPlatform()
                .start(() -> {
                  try {
                    var _ =
                        context2Ref
                            .get()
                            .tryStartIndependentTopLevelScope(
                                () -> "never",
                                () -> {
                                  registered.countDown();
                                  try {
                                    if (!blockAfterRegister.await(5, SECONDS)) {
                                      throw new AssertionError("Timed out in afterRegisterHook");
                                    }
                                  } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                  }
                                });
                  } catch (Throwable t) {
                    extError.set(t);
                  }
                });

        assertThat(registered.await(5, SECONDS)).isTrue();
        // Main finishes (activeTopLevelScopes 2 -> 1); tree remains Active while peer launch is
        // still pending! Drain pool so SequentialExecutor is guaranteed idle before peer vt.start.
        allowMainExit.countDown();
        assertThat(main.get(5, SECONDS)).isEqualTo("main-done");
        var _ = pool.submit(() -> {}).get(5, SECONDS);

        // Release external thread -> backingExecutor throws -> rollback 1 -> 0 drives tree AND
        // SequentialExecutor to Terminated cleanly!
        rejectPeerSubmission.set(true);
        blockAfterRegister.countDown();
        external.join(5000);
        assertThat(external.isAlive()).isFalse();
        assertThat(extError.get()).isInstanceOf(RejectedExecutionException.class);
        assertThat(extError.get()).hasMessageThat().isEqualTo("reject-peer-1-to-0");
        assertThat(peerDiscardCalls.get()).isEqualTo(1);
        assertThat(peerScopeCreates.get()).isEqualTo(1);
        assertThat(handle2Ref.get().tryRunIndependentTopLevelScope(() -> "after-term")).isEmpty();
        assertThat(handle2Ref.get().tryExecuteOnTaskScheduler(() -> {})).isFalse();
        // Verify SequentialExecutor itself was terminated via terminateFromRollback (not merely
        // gated by treeClosingCheck).
        SequentialExecutor exec2 = context2Ref.get().sequentialExecutor();
        assertThrows(IllegalStateException.class, () -> exec2.terminateFromRollback(() -> {}));
      } finally {
        allowMainExit.countDown();
        blockAfterRegister.countDown();
        if (external != null) {
          external.join(5000);
        }
      }
    } finally {
      pool.shutdownNow();
      assertThat(pool.awaitTermination(5, SECONDS)).isTrue();
    }
  }

  @Test
  public void tryRunIndependentTopLevelScope_contextPropagationPreCaptureRefusalAndPeerIsolation()
      throws Exception {
    ThreadLocal<String> ctxLocal = new ThreadLocal<>();
    AtomicInteger applyCalls = new AtomicInteger();
    AtomicBoolean failApply = new AtomicBoolean(false);
    Environment env =
        new Environment() {
          @Override
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            return Optional.of(runnable -> {
              applyCalls.incrementAndGet();
              if (failApply.get()) {
                throw new IllegalStateException("apply-capture-boom");
              }
              String val = ctxLocal.get();
              return () -> {
                String prev = ctxLocal.get();
                ctxLocal.set(val);
                try {
                  runnable.run();
                } finally {
                  ctxLocal.set(prev);
                }
              };
            });
          }
        };

    AtomicReference<ExecutionTreeHandle> handleRef = new AtomicReference<>();
    CountDownLatch mainReady = new CountDownLatch(1);
    CountDownLatch releaseMain = new CountDownLatch(1);
    IOException peerBoom = new IOException("isolated-peer-boom");

    try {
      ctxLocal.set("main-launcher-ctx");
      StrandsFuture<String> main;
      try {
        main =
            Strands.concurrent(
                env,
                () -> {
                  handleRef.set(StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow());
                  mainReady.countDown();
                  releaseMain.await();
                  return ctxLocal.get();
                });
      } finally {
        ctxLocal.remove();
      }
      assertThat(mainReady.await(5, SECONDS)).isTrue();

      // 1. Successful peer launch captures the SUBMITTING thread's Logical Context (not Main's).
      ctxLocal.set("peer-submitter-ctx");
      StrandsFuture<String> ctxPeer;
      try {
        ctxPeer =
            handleRef.get().tryRunIndependentTopLevelScope(() -> ctxLocal.get()).orElseThrow();
      } finally {
        ctxLocal.remove();
      }
      assertThat(ctxPeer.get(5, SECONDS)).isEqualTo("peer-submitter-ctx");

      // 2. Failing and cancelled peers do NOT fail or cancel Main ([CORE-SCOPE-6] #1-#2).
      StrandsFuture<String> failingPeer =
          handleRef
              .get()
              .<String>tryRunIndependentTopLevelScope(() -> {
                throw peerBoom;
              })
              .orElseThrow();
      ExecutionException ex =
          assertThrows(ExecutionException.class, () -> failingPeer.get(5, SECONDS));
      assertThat(ex).hasCauseThat().isSameInstanceAs(peerBoom);

      CountDownLatch cancelPeerStarted = new CountDownLatch(1);
      StrandsFuture<String> cancelledPeer =
          handleRef
              .get()
              .tryRunIndependentTopLevelScope(() -> {
                cancelPeerStarted.countDown();
                new CountDownLatch(1).await();
                return "never";
              })
              .orElseThrow();
      assertThat(cancelPeerStarted.await(5, SECONDS)).isTrue();
      assertThat(cancelledPeer.cancelAndAwaitTermination(Duration.ofSeconds(5))).isTrue();

      // 3. Throwing op.apply() rejects without mutating activeTopLevelScopes (tree stays Active).
      failApply.set(true);
      ExecutionTreeHandle treeHandle = handleRef.get();
      IllegalStateException applyBoom =
          assertThrows(
              IllegalStateException.class,
              () -> treeHandle.tryRunIndependentTopLevelScope(() -> "never"));
      assertThat(applyBoom).hasMessageThat().isEqualTo("apply-capture-boom");
      failApply.set(false);

      releaseMain.countDown();
      assertThat(main.get(5, SECONDS)).isEqualTo("main-launcher-ctx");
      assertThat(main.awaitTermination(Duration.ofSeconds(5))).isTrue();

      // 4. Pre-capture refusal on already-Terminated tree skips op.apply() completely!
      int applyCountAtTermination = applyCalls.get();
      assertThat(handleRef.get().tryRunIndependentTopLevelScope(() -> "post-term")).isEmpty();
      assertThat(applyCalls.get()).isEqualTo(applyCountAtTermination);
    } finally {
      releaseMain.countDown();
    }
  }

  // Conformance: [INTEROP-SPI-SCOPE-1] [CORE-SCOPE-7] [CORE-FAIL-4]
  @Test
  public void scopeHandle_tryAsync_concurrentCancelNeverLeaksInterruptIntoTerminationListeners()
      throws Exception {
    AtomicBoolean listenerSawInterrupted = new AtomicBoolean(false);
    AtomicInteger cancelledCount = new AtomicInteger();
    ExecutorService cancellers = Executors.newFixedThreadPool(2);
    try {
      Strands.concurrent(() -> {
            ScopeHandle handle = StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
            for (int i = 0; i < 400; i++) {
              boolean allowCancelWindow = (i % 40 == 0);
              CountDownLatch cancellerReady = new CountDownLatch(1);
              CountDownLatch entered = new CountDownLatch(1);
              CountDownLatch listenerDone = new CountDownLatch(1);
              StrandsFuture<String> future =
                  handle
                      .tryAsync(() -> {
                        entered.countDown();
                        if (allowCancelWindow) {
                          LockSupport.parkNanos(5_000_000L);
                        }
                        return "done";
                      })
                      .orElseThrow();
              future.addTerminationListener(
                  () -> {
                    if (Thread.currentThread().isInterrupted()) {
                      listenerSawInterrupted.set(true);
                    }
                    listenerDone.countDown();
                  },
                  MoreExecutors.directExecutor());
              Future<?> cancelTask =
                  cancellers.submit(() -> {
                    cancellerReady.countDown();
                    try {
                      if (!entered.await(5, SECONDS)) {
                        throw new AssertionError("entered timeout");
                      }
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                      return;
                    }
                    if (future.cancel(true)) {
                      cancelledCount.incrementAndGet();
                    }
                  });
              assertThat(cancellerReady.await(5, SECONDS)).isTrue();
              assertThat(future.awaitTermination(Duration.ofSeconds(5))).isTrue();
              assertThat(listenerDone.await(5, SECONDS)).isTrue();
              var _ = cancelTask.get(5, SECONDS);
            }
            return null;
          })
          .get(20, SECONDS);
    } finally {
      cancellers.shutdownNow();
      assertThat(cancellers.awaitTermination(5, SECONDS)).isTrue();
    }
    assertThat(cancelledCount.get()).isGreaterThan(0);
    assertThat(listenerSawInterrupted.get()).isFalse();
  }

  // Conformance: [INTEROP-SPI-TOPLEVEL-1] [INTEROP-SPI-PAIRED-1] [INTEROP-SPI-SCOPE-1]
  @Test
  public void preLaunchTreeHandleAndCaptureFailures_obeyRefusalAndPropagationContracts()
      throws Exception {
    // 1. Pre-launch tree handle (activeTopLevelScopes == -1) refuses both submissions before
    // initial launch commits.
    ExecutionContext preLaunch =
        ExecutionContext.createForNewTree(Environment.defaultEnvironment());
    ExecutionTreeHandle preLaunchHandle = preLaunch.treeHandle();
    assertThat(preLaunchHandle.tryRunIndependentTopLevelScope(() -> "pre")).isEmpty();
    assertThat(preLaunchHandle.tryExecuteOnTaskScheduler(() -> {})).isFalse();

    // 2. captureCurrent() throwing propagates synchronously out of tryCaptureOpenScopeHandle().
    IllegalStateException captureBoom = new IllegalStateException("captureCurrent-boom");
    Environment throwingCaptureEnv =
        new Environment() {
          @Override
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            return Optional.of(
                new ContextPropagationOperator() {
                  @Override
                  public Runnable apply(Runnable runnable) {
                    return runnable;
                  }

                  @Override
                  public ContextPropagationOperator captureCurrent() {
                    throw captureBoom;
                  }
                });
          }
        };
    Strands.concurrent(
            throwingCaptureEnv,
            () -> {
              IllegalStateException thrown =
                  assertThrows(
                      IllegalStateException.class, StrandsInterop::tryCaptureOpenScopeHandle);
              assertThat(thrown).isSameInstanceAs(captureBoom);
              return null;
            })
        .get(5, SECONDS);

    // 3. Throwing op.discard() during capture-vs-termination refusal propagates synchronously.
    IllegalStateException discardBoom = new IllegalStateException("discard-boom");
    CountDownLatch mainEntered = new CountDownLatch(1);
    CountDownLatch releaseMain = new CountDownLatch(1);
    AtomicInteger applyCalls = new AtomicInteger();
    AtomicReference<ExecutionTreeHandle> handleRef = new AtomicReference<>();
    AtomicReference<StrandsFuture<String>> mainFutureRef = new AtomicReference<>();
    Environment throwingDiscardEnv =
        new Environment() {
          @Override
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            return Optional.of(
                new ContextPropagationOperator() {
                  @Override
                  public Runnable apply(Runnable runnable) {
                    if (applyCalls.incrementAndGet() == 2) {
                      releaseMain.countDown();
                      try {
                        assertThat(mainFutureRef.get().awaitTermination(Duration.ofSeconds(5)))
                            .isTrue();
                      } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                      }
                    }
                    return runnable;
                  }

                  @Override
                  public void discard(Runnable wrapped) {
                    throw discardBoom;
                  }
                });
          }
        };
    try {
      StrandsFuture<String> main =
          Strands.concurrent(
              throwingDiscardEnv,
              () -> {
                handleRef.set(StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow());
                mainEntered.countDown();
                releaseMain.await();
                return "done";
              });
      mainFutureRef.set(main);
      assertThat(mainEntered.await(5, SECONDS)).isTrue();
      ExecutionTreeHandle treeHandle = handleRef.get();
      IllegalStateException thrown =
          assertThrows(
              IllegalStateException.class,
              () -> treeHandle.tryRunIndependentTopLevelScope(() -> "late"));
      assertThat(thrown).isSameInstanceAs(discardBoom);
      assertThat(main.get(5, SECONDS)).isEqualTo("done");
    } finally {
      releaseMain.countDown();
    }
  }

  // Conformance: [INTEROP-SPI-SCOPE-1] [CORE-FAIL-4]
  @Test
  public void scopeHandle_tryDispatch_stage5UehNeverInheritsVtInterruptOnShutdownOrOpen()
      throws Exception {
    List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
    List<Throwable> causes = Collections.synchronizedList(new ArrayList<>());
    AtomicBoolean uehSawInterrupted = new AtomicBoolean(false);

    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler((source, cause) -> {
              if (Thread.currentThread().isInterrupted()) {
                uehSawInterrupted.set(true);
              }
              sources.add(source);
              causes.add(cause);
            })
            .overlay(Environment.defaultEnvironment());

    IOException suppressedCleanupBoom = new IOException("shutdown-ie-suppressed-boom");
    IOException rethrownCleanupBoom = new IOException("shutdown-restore-interrupt-boom");
    InterruptedException openIe = new InterruptedException("open-slice-ie");

    CountDownLatch openSliceDone = new CountDownLatch(1);
    CountDownLatch shutdownSlice1Started = new CountDownLatch(1);
    CountDownLatch shutdownSlice2Started = new CountDownLatch(1);

    Strands.concurrent(
            env,
            () -> {
              ScopeHandle handle = StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
              // 1. Open scope: slice throws InterruptedException -> UEH runs with clean interrupt.
              assertThat(
                      handle.tryDispatch(() -> {
                        openSliceDone.countDown();
                        throw Exceptions.sneakyThrow(openIe);
                      }))
                  .isTrue();
              assertThat(openSliceDone.await(5, SECONDS)).isTrue();

              // 2. Scope shutdown: slice unwinds with IE carrying suppressed cleanupBoom.
              assertThat(
                      handle.tryDispatch(() -> {
                        shutdownSlice1Started.countDown();
                        try {
                          new CountDownLatch(1).await();
                        } catch (InterruptedException ie) {
                          ie.addSuppressed(suppressedCleanupBoom);
                          throw Exceptions.sneakyThrow(ie);
                        }
                      }))
                  .isTrue();

              // 3. Scope shutdown: slice catches IE, restores interrupt bit, and throws
              // cleanupBoom.
              assertThat(
                      handle.tryDispatch(() -> {
                        shutdownSlice2Started.countDown();
                        try {
                          new CountDownLatch(1).await();
                        } catch (InterruptedException ie) {
                          Thread.currentThread().interrupt();
                          throw Exceptions.sneakyThrow(rethrownCleanupBoom);
                        }
                      }))
                  .isTrue();

              assertThat(shutdownSlice1Started.await(5, SECONDS)).isTrue();
              assertThat(shutdownSlice2Started.await(5, SECONDS)).isTrue();
              return null;
            })
        .get(5, SECONDS);

    assertThat(uehSawInterrupted.get()).isFalse();
    assertThat(sources)
        .containsExactly(
            UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE,
            UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE,
            UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE);
    assertThat(causes).containsExactly(openIe, suppressedCleanupBoom, rethrownCleanupBoom);
  }
}
