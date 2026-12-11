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

import static com.google.async.strands.Strands.async;
import static com.google.async.strands.Strands.launch;
import static com.google.async.strands.Strands.scope;
import static com.google.common.truth.Truth.assertThat;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import com.google.async.strands.Environment.UnhandledSource;
import com.google.async.strands.testing.StrandsRule;
import com.google.common.util.concurrent.Uninterruptibles;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class ScopeTest {

  private final StrandsRule strands = StrandsRule.create();

  @Test
  public void nestedScopes_currentScopeBinding_correctlyScoped() {
    var _ =
        strands.run(() -> {
          Scope outerScope = Scope.current();
          assertThat(Scope.current()).isSameInstanceAs(outerScope);

          var unusedScopeResult =
              scope(() -> {
                Scope innerScope = Scope.current();
                assertThat(innerScope).isNotSameInstanceAs(outerScope);

                Strand<Integer> innerStrand = async(() -> 1);
                assertThat(((AsyncStrand<Integer>) innerStrand).scope())
                    .isSameInstanceAs(innerScope);
                return innerStrand.await();
              });

          assertThat(Scope.current()).isSameInstanceAs(outerScope);
          return null;
        });
  }

  @Test
  public void scopeCurrent_outsideConcurrentScope_throwsIllegalStateException() {
    assertThrows(IllegalStateException.class, Scope::current);
  }

  @Test
  public void contextPropagationOperator_wrapsTaskExecutionOnVirtualThread() throws Exception {
    AtomicInteger wrapperRuns = new AtomicInteger(0);
    AtomicBoolean allRanOnVirtualThread = new AtomicBoolean(true);

    Environment customEnv =
        new Environment() {
          @Override
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            return Optional.of(runnable ->
                () -> {
                  if (!Thread.currentThread().isVirtual()) {
                    allRanOnVirtualThread.set(false);
                  }
                  wrapperRuns.incrementAndGet();
                  runnable.run();
                });
          }
        };

    var _ =
        Strands.concurrent(
                customEnv,
                () -> {
                  Strand<Integer> strand = async(() -> 42);
                  assertThat(strand.await()).isEqualTo(42);
                  return null;
                })
            .get(5, SECONDS);

    assertThat(wrapperRuns.get()).isEqualTo(2);
    assertThat(allRanOnVirtualThread.get()).isTrue();
  }

  @Test
  public void highVolumeSpawning_nestedScopes_allCompleteSuccessfully() {
    int count =
        strands.run(() -> {
          AtomicInteger sum = new AtomicInteger(0);
          int numSubScopes = 20;
          int strandsPerScope = 50;
          for (int i = 0; i < numSubScopes; i++) {
            var unusedScope =
                scope(() -> {
                  List<Strand<Integer>> strandsList = new ArrayList<>();
                  for (int j = 0; j < strandsPerScope; j++) {
                    final int val = j;
                    strandsList.add(async(() -> val));
                  }
                  for (Strand<Integer> strand : strandsList) {
                    sum.addAndGet(strand.await());
                  }
                  return null;
                });
          }
          return sum.get();
        });

    // 20 * (0 + 1 + ... + 49) = 20 * (49 * 50 / 2) = 20 * 1225 = 24500
    assertThat(count).isEqualTo(24500);
  }

  @Test
  public void scopeOwnerInterrupted_childStrandsCancelledAndInterrupted() {
    AtomicInteger startedCount = new AtomicInteger(0);
    AtomicInteger interruptedCount = new AtomicInteger(0);
    CountDownLatch readyLatch = new CountDownLatch(5);
    List<Strand<Void>> captured = new ArrayList<>();

    strands.assertFails(
        InterruptedException.class,
        () -> {
          List<Strand<Void>> strandsList = new ArrayList<>();
          for (int i = 0; i < 5; i++) {
            strandsList.add(
                async(() -> {
                  startedCount.incrementAndGet();
                  readyLatch.countDown();
                  try {
                    new CountDownLatch(1).await();
                  } catch (InterruptedException e) {
                    interruptedCount.incrementAndGet();
                    throw e;
                  }
                  return null;
                }));
          }
          captured.addAll(strandsList);
          assertThat(readyLatch.await(5, SECONDS)).isTrue();
          Thread.currentThread().interrupt(); // Interrupt owner thread
          for (Strand<Void> strand : strandsList) {
            strand.await();
          }
          return null;
        });

    assertThat(startedCount.get()).isEqualTo(5);
    assertThat(interruptedCount.get()).isEqualTo(5);
    for (Strand<Void> strand : captured) {
      assertThat(strand.state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
    }
  }

  @Test
  public void eventListenerThrows_scopeCloseCleansUpWithoutNPE() throws Exception {
    AtomicInteger createCalls = new AtomicInteger();
    AtomicInteger openCalls = new AtomicInteger();
    AtomicInteger closeCalls = new AtomicInteger();
    EventListener throwingListener =
        new EventListener() {
          @Override
          public void scopeCreate() {
            createCalls.incrementAndGet();
            throw new RuntimeException("Simulated scopeCreate failure");
          }

          @Override
          public void scopeOpen(long delayNanos) {
            openCalls.incrementAndGet();
            throw new RuntimeException("Simulated scopeOpen failure");
          }

          @Override
          public void scopeClose(long durationNanos) {
            closeCalls.incrementAndGet();
            throw new RuntimeException("Simulated scopeClose failure");
          }
        };

    Environment customEnv =
        Environment.configureOverlay()
            .eventListener(throwingListener)
            .overlay(Environment.defaultEnvironment());

    // Verify top-level and inline child scopes run cleanly when listener throws on every callback.
    int result =
        Strands.concurrent(customEnv, () -> scope(() -> async(() -> 42).await())).get(5, SECONDS);
    assertThat(result).isEqualTo(42);
    assertThat(createCalls.get()).isEqualTo(2);
    assertThat(openCalls.get()).isEqualTo(2);
    assertThat(closeCalls.get()).isEqualTo(2);
  }

  @Test
  public void frameworkThread_trackedInScope_interruptedOnScopeExit() throws Exception {
    CountDownLatch readyLatch = new CountDownLatch(1);
    CountDownLatch interruptLatch = new CountDownLatch(1);
    AtomicBoolean wasInScope = new AtomicBoolean(true);
    AtomicInteger contextOpCalls = new AtomicInteger();
    AtomicReference<@Nullable Thread> internalThreadRef = new AtomicReference<>();
    AtomicReference<@Nullable Scope> closedScopeRef = new AtomicReference<>();

    Environment env =
        new Environment() {
          @Override
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            return Optional.of(r -> {
              contextOpCalls.incrementAndGet();
              return r;
            });
          }
        };

    Strands.concurrent(
            env,
            () -> {
              Scope scope = Scope.current();
              closedScopeRef.set(scope);
              int callsBefore = contextOpCalls.get();
              Thread t =
                  scope.startContextFreeInternalThread(() -> {
                    wasInScope.set(Strands.inScope());
                    readyLatch.countDown();
                    try {
                      new CountDownLatch(1).await();
                    } catch (InterruptedException e) {
                      interruptLatch.countDown();
                    }
                  });
              internalThreadRef.set(t);
              assertThat(readyLatch.await(5, SECONDS)).isTrue();
              assertThat(contextOpCalls.get()).isEqualTo(callsBefore);
              return null;
            })
        .get(5, SECONDS);

    assertThat(wasInScope.get()).isFalse();
    assertThat(interruptLatch.getCount()).isEqualTo(0);
    assertThat(internalThreadRef.get()).isNotNull();
    Uninterruptibles.joinUninterruptibly(internalThreadRef.get(), Duration.ofSeconds(5));
    assertThat(internalThreadRef.get().isAlive()).isFalse();
    Scope closedScope = closedScopeRef.get();
    assertThrows(
        NullPointerException.class, () -> closedScope.startContextFreeInternalThread(null));
    assertThrows(
        IllegalStateException.class, () -> closedScope.startContextFreeInternalThread(() -> {}));
  }

  @Test
  public void isDescendantOf_multiLevelAndInlineChildScopeContracts() throws Exception {
    assertThrows(NullPointerException.class, () -> scope(null));

    strands.run(() -> {
      Thread outerThread = Thread.currentThread();
      Strand<String> grandparentStrand = async(() -> "grandparent");
      CountDownLatch parentStrandStarted = new CountDownLatch(1);
      CountDownLatch releaseParentStrand = new CountDownLatch(1);
      Strand<String> parentActive =
          async(() -> {
            parentStrandStarted.countDown();
            assertThat(releaseParentStrand.await(5, SECONDS)).isTrue();
            return "parent-alive";
          });
      assertThat(parentStrandStarted.await(5, SECONDS)).isTrue();

      try {
        // 2-hop nesting: grandchild scope can await grandparent strand; inline scope preserves
        // thread identity and does not cancel parent scope's active strand on exit.
        String value =
            scope(() -> {
              assertThat(Thread.currentThread()).isSameInstanceAs(outerThread);
              Strand<String> siblingScopeStrand = async(() -> "sibling");
              String fromGrandchild =
                  scope(() -> {
                    assertThat(Thread.currentThread()).isSameInstanceAs(outerThread);
                    return grandparentStrand.await();
                  });
              assertThat(siblingScopeStrand.await()).isEqualTo("sibling");
              return fromGrandchild;
            });
        assertThat(value).isEqualTo("grandparent");
        assertThat(parentActive.state()).isEqualTo(Strand.State.RUNNING);

        // Cross-tree Strands.concurrent cannot observe outer tree's strand.
        Strands.concurrent(() -> {
              assertThrows(IllegalStateException.class, grandparentStrand::observeResultNow);
              return null;
            })
            .get(5, SECONDS);
      } finally {
        releaseParentStrand.countDown();
      }
      assertThat(parentActive.await()).isEqualTo("parent-alive");

      // Pre-interrupted entry into inline scope() preserves interrupt bit; Part 1.3 Exit Join
      // defers owner interruption without discarding normal return value and restores bit on exit.
      CountDownLatch childEntered = new CountDownLatch(1);
      CountDownLatch childCleanupDone = new CountDownLatch(1);
      AtomicBoolean enteredWithInterrupt = new AtomicBoolean(false);
      Thread.currentThread().interrupt();
      try {
        String normalReturn =
            scope(() -> {
              enteredWithInterrupt.set(Thread.currentThread().isInterrupted());
              // Clear interrupt so childStarted.await() doesn't immediately throw, then re-set
              // right before normal return after child is running in Cancel-and-Discard.
              var _ = Thread.interrupted();
              var _ =
                  Strands.<Void>async(() -> {
                        childEntered.countDown();
                        try {
                          new CountDownLatch(1).await();
                        } finally {
                          childCleanupDone.countDown();
                        }
                        return null;
                      })
                      .onScopeExitCancelAndDiscard();
              assertThat(childEntered.await(5, SECONDS)).isTrue();
              Thread.currentThread().interrupt();
              return "preserved-normal";
            });
        assertThat(normalReturn).isEqualTo("preserved-normal");
        assertThat(enteredWithInterrupt.get()).isTrue();
        assertThat(childCleanupDone.getCount()).isEqualTo(0);
        assertThat(Thread.currentThread().isInterrupted()).isTrue();
      } finally {
        var _ = Thread.interrupted();
      }
      return null;
    });
  }

  @Test
  public void tryDispatchSlice_fullContractAndBackingRejectionRollback() throws Exception {
    record Escalation(UnhandledSource source, Throwable cause) {}
    List<Escalation> escalations = new CopyOnWriteArrayList<>();
    AtomicInteger listenerEvents = new AtomicInteger();
    EventListener countingListener =
        new EventListener() {
          @Override
          public void strandCreate() {
            listenerEvents.incrementAndGet();
          }

          @Override
          public void strandStart(long delayNanos) {
            listenerEvents.incrementAndGet();
          }

          @Override
          public void strandComplete(long runtimeNanos, Strand.State state) {
            listenerEvents.incrementAndGet();
          }
        };
    Environment env =
        Environment.configureOverlay()
            .eventListener(countingListener)
            .unhandledExceptionHandler(
                (source, cause) -> escalations.add(new Escalation(source, cause)))
            .overlay(Environment.defaultEnvironment());

    AtomicReference<@Nullable Scope> closedScopeRef = new AtomicReference<>();
    AtomicBoolean sliceCompletedBeforeExit = new AtomicBoolean(false);
    AtomicBoolean snapshotAppliedOnOpen = new AtomicBoolean(false);
    AtomicBoolean sliceSawExactScope = new AtomicBoolean(false);
    IllegalStateException openRuntimeBoom = new IllegalStateException("open-slice-boom");
    InterruptedException openIeBoom = new InterruptedException("open-slice-ie");
    IOException shutdownCleanupBoom = new IOException("shutdown-slice-cleanup");

    Strands.concurrent(
            env,
            () -> {
              Scope current = Scope.current();
              closedScopeRef.set(current);
              assertThrows(NullPointerException.class, () -> current.tryDispatchSlice(null, null));

              // 1. Open slice runs with CURRENT_SCOPE == current, applies snapshot, emits 0 strand
              // events, and is joined by the Exit Barrier before scope exit returns.
              CountDownLatch openSliceDone = new CountDownLatch(1);
              boolean accepted1 =
                  current.tryDispatchSlice(
                      () -> {
                        sliceSawExactScope.set(Scope.current() == current);
                        sliceCompletedBeforeExit.set(true);
                        openSliceDone.countDown();
                      },
                      r -> {
                        snapshotAppliedOnOpen.set(true);
                        return r;
                      });
              assertThat(accepted1).isTrue();
              assertThat(openSliceDone.await(5, SECONDS)).isTrue();

              // 2. Open slice throwing RuntimeException or sneaky InterruptedException escalates
              // unwrapped via UNHANDLED_CONTINUATION_SLICE_FAILURE.
              CountDownLatch openBoomDone = new CountDownLatch(1);
              assertThat(
                      current.tryDispatchSlice(
                          () -> {
                            openBoomDone.countDown();
                            throw openRuntimeBoom;
                          },
                          null))
                  .isTrue();
              assertThat(openBoomDone.await(5, SECONDS)).isTrue();

              CountDownLatch openIeDone = new CountDownLatch(1);
              assertThat(
                      current.tryDispatchSlice(
                          () -> {
                            openIeDone.countDown();
                            throw Exceptions.sneakyThrow(openIeBoom);
                          },
                          null))
                  .isTrue();
              assertThat(openIeDone.await(5, SECONDS)).isTrue();

              // 3. Non-invoking ContextPropagationOperator escalates IllegalStateException.
              CountDownLatch noOpDone = new CountDownLatch(1);
              assertThat(
                      current.tryDispatchSlice(
                          () -> {},
                          ignoredInner ->
                              () -> {
                                noOpDone.countDown();
                              }))
                  .isTrue();
              assertThat(noOpDone.await(5, SECONDS)).isTrue();

              // 4. Slices blocked until Shutdown: bare InterruptedException is absorbed, while a
              // non-IE cleanup failure escalates.
              CountDownLatch bothShutdownSlicesStarted = new CountDownLatch(2);
              assertThat(
                      current.tryDispatchSlice(
                          () -> {
                            bothShutdownSlicesStarted.countDown();
                            try {
                              new CountDownLatch(1).await();
                            } catch (InterruptedException e) {
                              throw Exceptions.sneakyThrow(e);
                            }
                          },
                          null))
                  .isTrue();
              assertThat(
                      current.tryDispatchSlice(
                          () -> {
                            bothShutdownSlicesStarted.countDown();
                            try {
                              new CountDownLatch(1).await();
                            } catch (InterruptedException e) {
                              throw Exceptions.sneakyThrow(shutdownCleanupBoom);
                            }
                          },
                          null))
                  .isTrue();
              assertThat(bothShutdownSlicesStarted.await(5, SECONDS)).isTrue();
              return null;
            })
        .get(5, SECONDS);

    assertThat(sliceSawExactScope.get()).isTrue();
    assertThat(sliceCompletedBeforeExit.get()).isTrue();
    assertThat(snapshotAppliedOnOpen.get()).isTrue();
    assertThat(listenerEvents.get()).isEqualTo(0);

    // Closed scope: null still throws NPE; non-null returns false without applying snapshot.
    Scope closed = closedScopeRef.get();
    assertThat(closed).isNotNull();
    assertThrows(NullPointerException.class, () -> closed.tryDispatchSlice(null, null));
    AtomicBoolean appliedAfterClose = new AtomicBoolean(false);
    assertThat(
            closed.tryDispatchSlice(
                () -> {},
                r -> {
                  appliedAfterClose.set(true);
                  return r;
                }))
        .isFalse();
    assertThat(appliedAfterClose.get()).isFalse();

    assertThat(escalations).hasSize(4);
    for (Escalation e : escalations) {
      assertThat(e.source()).isEqualTo(UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE);
    }
    List<Throwable> causes = escalations.stream().map(Escalation::cause).toList();
    assertThat(causes).containsAtLeast(openRuntimeBoom, openIeBoom, shutdownCleanupBoom);
    assertThat(
            causes.stream()
                .anyMatch(c ->
                    c instanceof IllegalStateException
                        && c.getMessage() != null
                        && c.getMessage().contains("returned without invoking")))
        .isTrue();

    // 5. BackingExecutor rejecting tryDispatchSlice rolls back flock.unregister(thread) so the
    // enclosing Scope still exits cleanly without Exit Barrier deadlock.
    ExecutorService backingPool =
        Executors.newSingleThreadExecutor(r -> {
          Thread t = new Thread(r, "slice-rollback-carrier");
          t.setDaemon(true);
          return t;
        });
    AtomicBoolean rejectNext = new AtomicBoolean(false);
    RejectedExecutionException rejectBoom = new RejectedExecutionException("reject slice");
    CountDownLatch parkedInScope = new CountDownLatch(1);
    CountDownLatch releaseScope = new CountDownLatch(1);
    AtomicReference<@Nullable Scope> openScopeRef = new AtomicReference<>();
    AtomicReference<@Nullable Thread> rootVtRef = new AtomicReference<>();
    Environment rejectingEnv =
        Environment.configureOverlay()
            .backingExecutor(cmd -> {
              if (rejectNext.compareAndSet(true, false)) {
                throw rejectBoom;
              }
              backingPool.execute(cmd);
            })
            .overlay(Environment.defaultEnvironment());
    try {
      StrandsFuture<String> future =
          Strands.concurrent(
              rejectingEnv,
              () -> {
                openScopeRef.set(Scope.current());
                rootVtRef.set(Thread.currentThread());
                parkedInScope.countDown();
                assertThat(releaseScope.await(5, SECONDS)).isTrue();
                return "closed-cleanly";
              });
      assertThat(parkedInScope.await(5, SECONDS)).isTrue();
      Scope openScope = openScopeRef.get();
      Thread rootVt = rootVtRef.get();
      assertThat(openScope).isNotNull();
      assertThat(rootVt).isNotNull();
      // Wait until the root VT parks on releaseScope.await() and yields the permit so
      // tryDispatchSlice triggers backingExecutor.execute() directly on thread.start().
      long deadline = System.nanoTime() + SECONDS.toNanos(5);
      while (rootVt.getState() != Thread.State.TIMED_WAITING && System.nanoTime() < deadline) {
        Thread.onSpinWait();
      }
      assertThat(rootVt.getState()).isEqualTo(Thread.State.TIMED_WAITING);
      // Also flush one trivial task through backingPool so drainQueue() has exited and released
      // permitHeld before we arm rejectNext.
      CountDownLatch carrierIdle = new CountDownLatch(1);
      backingPool.execute(carrierIdle::countDown);
      assertThat(carrierIdle.await(5, SECONDS)).isTrue();
      rejectNext.set(true);
      RejectedExecutionException thrown =
          assertThrows(
              RejectedExecutionException.class, () -> openScope.tryDispatchSlice(() -> {}, null));
      assertThat(thrown).isSameInstanceAs(rejectBoom);
      releaseScope.countDown();
      assertThat(future.get(5, SECONDS)).isEqualTo("closed-cleanly");
    } finally {
      releaseScope.countDown();
      backingPool.shutdownNow();
      assertThat(backingPool.awaitTermination(5, SECONDS)).isTrue();
    }
  }

  @Test
  public void spinGate_concurrentSliceAdmissionAndCancelVsShutdown_preservesContainment()
      throws Exception {
    for (int round = 0; round < 50; round++) {
      CyclicBarrier overlap = new CyclicBarrier(3);
      AtomicBoolean scopeExited = new AtomicBoolean(false);
      AtomicBoolean postExitViolation = new AtomicBoolean(false);
      AtomicInteger acceptedCount = new AtomicInteger(0);
      AtomicInteger completedCount = new AtomicInteger(0);
      AtomicReference<@Nullable Scope> scopeRef = new AtomicReference<>();
      AtomicReference<@Nullable Strand<Void>> strandRef = new AtomicReference<>();
      AtomicReference<@Nullable Throwable> externalErr = new AtomicReference<>();
      CountDownLatch ready = new CountDownLatch(1);

      Thread externalSliceSubmitter =
          Thread.ofPlatform()
              .daemon(true)
              .start(() -> {
                try {
                  assertThat(ready.await(5, SECONDS)).isTrue();
                  overlap.await(5, SECONDS);
                  Scope s = scopeRef.get();
                  assertThat(s).isNotNull();
                  boolean accepted =
                      s.tryDispatchSlice(
                          () -> {
                            if (scopeExited.get()) {
                              postExitViolation.set(true);
                            }
                            completedCount.incrementAndGet();
                          },
                          null);
                  if (accepted) {
                    acceptedCount.incrementAndGet();
                  }
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  externalErr.compareAndSet(null, e);
                } catch (Throwable t) {
                  externalErr.compareAndSet(null, t);
                }
              });

      Thread externalCanceller =
          Thread.ofPlatform()
              .daemon(true)
              .start(() -> {
                try {
                  assertThat(ready.await(5, SECONDS)).isTrue();
                  overlap.await(5, SECONDS);
                  Strand<Void> st = strandRef.get();
                  assertThat(st).isNotNull();
                  st.cancel();
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  externalErr.compareAndSet(null, e);
                } catch (Throwable t) {
                  externalErr.compareAndSet(null, t);
                }
              });

      try {
        Strands.concurrent(() -> {
              var _ =
                  scope(() -> {
                    scopeRef.set(Scope.current());
                    // Leave s in AWAIT_AND_REPORT so externalCanceller contends on Scope's
                    // spin-gate and normalExitPruneQueue while Scope enters closeOnExit().
                    Strand<Void> s =
                        launch(() -> {
                          new CountDownLatch(1).await();
                        });
                    strandRef.set(s);
                    ready.countDown();
                    overlap.await(5, SECONDS);
                    return null;
                  });
              scopeExited.set(true);
              return null;
            })
            .get(5, SECONDS);
      } finally {
        ready.countDown();
        Uninterruptibles.joinUninterruptibly(externalSliceSubmitter, Duration.ofSeconds(5));
        Uninterruptibles.joinUninterruptibly(externalCanceller, Duration.ofSeconds(5));
        assertThat(externalSliceSubmitter.isAlive()).isFalse();
        assertThat(externalCanceller.isAlive()).isFalse();
      }

      assertThat(externalErr.get()).isNull();
      assertThat(postExitViolation.get()).isFalse();
      // Every accepted slice either ran before exit (and incremented completedCount) or was
      // skipped at Stage 1 because shutdown won; a refused slice never ran.
      assertThat(completedCount.get()).isAtMost(acceptedCount.get());
    }
  }

  @Test
  @SuppressWarnings("Finally") // Intentionally throws from finally to test Stage 4 slice restore.
  public void tryDispatchSlice_stage1PreCancelAndStage2Stage4ContextFailures() throws Exception {
    record Escalation(UnhandledSource source, Throwable cause) {}
    List<Escalation> escalations = new CopyOnWriteArrayList<>();
    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler(
                (source, cause) -> escalations.add(new Escalation(source, cause)))
            .overlay(Environment.defaultEnvironment());

    // 1. Stage 1 pre-cancel guard: dispatching a slice with no suspension point before scope exit
    // ensures the root VT shuts down and interrupts the slice before its first permit turn,
    // skipping Stage 2 install and slice body without calling snapshot.discard().
    AtomicBoolean stage1InstallRan = new AtomicBoolean(false);
    AtomicBoolean stage1SliceRan = new AtomicBoolean(false);
    AtomicInteger stage1DiscardCalls = new AtomicInteger(0);
    ContextPropagationOperator stage1Snapshot =
        new ContextPropagationOperator() {
          @Override
          public Runnable apply(Runnable task) {
            return () -> {
              stage1InstallRan.set(true);
              task.run();
            };
          }

          @Override
          public void discard(Runnable wrapped) {
            stage1DiscardCalls.incrementAndGet();
          }
        };
    Strands.concurrent(
            env,
            () -> {
              assertThat(
                      Scope.current()
                          .tryDispatchSlice(() -> stage1SliceRan.set(true), stage1Snapshot))
                  .isTrue();
              return null;
            })
        .get(5, SECONDS);
    assertThat(stage1InstallRan.get()).isFalse();
    assertThat(stage1SliceRan.get()).isFalse();
    assertThat(stage1DiscardCalls.get()).isEqualTo(0);
    assertThat(escalations).isEmpty();

    // 2. Synchronous snapshot.apply throwing / returning null rejects without leaking flock state;
    // Stage 2 install throw escalates; Stage 3 + Stage 4 throws combine while Open; Stage 3 IE +
    // Stage 4 non-IE while Shutting Down absorbs IE and escalates Stage 4 failure unwrapped.
    IllegalStateException applyBoom = new IllegalStateException("slice apply boom");
    IllegalStateException installBoom = new IllegalStateException("slice install boom");
    IllegalStateException openSliceBoom = new IllegalStateException("open slice boom");
    IOException openRestoreBoom = new IOException("open restore boom");
    IOException shutdownRestoreBoom = new IOException("shutdown restore boom");
    CountDownLatch openRestoreDone = new CountDownLatch(1);
    CountDownLatch installDone = new CountDownLatch(1);
    CountDownLatch shutdownSliceEntered = new CountDownLatch(1);

    Strands.concurrent(
            env,
            () -> {
              Scope current = Scope.current();
              assertThrows(
                  IllegalStateException.class,
                  () ->
                      current.tryDispatchSlice(
                          () -> {},
                          r -> {
                            throw applyBoom;
                          }));
              @SuppressWarnings("nullness") // Deliberately returning null from snapshot.apply.
              ContextPropagationOperator nullSnapshot = r -> null;
              assertThrows(
                  NullPointerException.class,
                  () -> current.tryDispatchSlice(() -> {}, nullSnapshot));

              // Stage 2 install throw.
              assertThat(
                      current.tryDispatchSlice(
                          () -> {},
                          r ->
                              () -> {
                                installDone.countDown();
                                throw installBoom;
                              }))
                  .isTrue();
              assertThat(installDone.await(5, SECONDS)).isTrue();

              // Open scope: slice throw + Stage 4 restore throw -> primary with restore suppressed.
              assertThat(
                      current.tryDispatchSlice(
                          () -> {
                            throw openSliceBoom;
                          },
                          r ->
                              () -> {
                                try {
                                  r.run();
                                } finally {
                                  openRestoreDone.countDown();
                                  throw Exceptions.sneakyThrow(openRestoreBoom);
                                }
                              }))
                  .isTrue();
              assertThat(openRestoreDone.await(5, SECONDS)).isTrue();

              // Shutting Down scope: slice absorbs InterruptedException, Stage 4 non-IE escalates.
              assertThat(
                      current.tryDispatchSlice(
                          () -> {
                            shutdownSliceEntered.countDown();
                            try {
                              new CountDownLatch(1).await();
                            } catch (InterruptedException e) {
                              throw Exceptions.sneakyThrow(e);
                            }
                          },
                          r ->
                              () -> {
                                try {
                                  r.run();
                                } finally {
                                  throw Exceptions.sneakyThrow(shutdownRestoreBoom);
                                }
                              }))
                  .isTrue();
              assertThat(shutdownSliceEntered.await(5, SECONDS)).isTrue();
              return null;
            })
        .get(5, SECONDS);

    assertThat(escalations).hasSize(3);
    for (Escalation e : escalations) {
      assertThat(e.source()).isEqualTo(UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE);
    }
    List<Throwable> causes = escalations.stream().map(Escalation::cause).toList();
    assertThat(causes).containsExactly(installBoom, openSliceBoom, shutdownRestoreBoom);
    assertThat(openSliceBoom.getSuppressed()).asList().containsExactly(openRestoreBoom);
  }

  @Test
  public void inScope_outsideScope_returnsFalse() {
    assertThat(Strands.inScope()).isFalse();
  }

  @Test
  public void inScope_insideScope_returnsTrue() {
    var _ =
        strands.run(() -> {
          assertThat(Strands.inScope()).isTrue();
          return null;
        });
  }
}
