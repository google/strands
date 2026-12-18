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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import org.jspecify.annotations.Nullable;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class ScopeTest {

  private record Escalation(UnhandledSource source, Throwable cause, boolean interrupted) {}

  private final StrandsRule strands = StrandsRule.create();

  private static Environment recordingEnv(
      @Nullable EventListener listener, List<Escalation> escalations) {
    EnvironmentOverlayConfig builder =
        Environment.configureOverlay()
            .unhandledExceptionHandler((source, cause) ->
                escalations.add(
                    new Escalation(source, cause, Thread.currentThread().isInterrupted())));
    if (listener != null) {
      builder = builder.eventListener(listener);
    }
    return builder.overlay(Environment.defaultEnvironment());
  }

  private static List<Throwable> assertAllSliceEscalationsAndExtractCauses(
      List<Escalation> escalations, int expectedSize) {
    assertThat(escalations).hasSize(expectedSize);
    for (Escalation e : escalations) {
      assertThat(e.source()).isEqualTo(UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE);
      assertThat(e.interrupted()).isFalse();
    }
    return escalations.stream().map(Escalation::cause).toList();
  }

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
  public void currentScopeAndInScope_outsideAndInsideScope() {
    assertThat(Strands.inScope()).isFalse();
    assertThrows(IllegalStateException.class, Scope::current);

    AtomicReference<@Nullable Scope> closedRef = new AtomicReference<>();
    var _ =
        strands.run(() -> {
          assertThat(Strands.inScope()).isTrue();
          Scope current = Scope.current();
          closedRef.set(current);
          assertThat(current.isOpen()).isTrue();
          assertThat(current.isShuttingDown()).isFalse();
          return null;
        });
    Scope closed = closedRef.get();
    assertThat(closed).isNotNull();
    assertThat(closed.isOpen()).isFalse();
    assertThat(closed.isShuttingDown()).isTrue();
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
  public void inlineChildScope_exceptionalExit_emitsScopeCreateOpenAndCloseEvents()
      throws Exception {
    AtomicInteger createCalls = new AtomicInteger();
    List<Long> openDelays = new CopyOnWriteArrayList<>();
    AtomicInteger closeCalls = new AtomicInteger();
    EventListener listener =
        new EventListener() {
          @Override
          public void scopeCreate() {
            createCalls.incrementAndGet();
          }

          @Override
          public void scopeOpen(long delayNanos) {
            openDelays.add(delayNanos);
          }

          @Override
          public void scopeClose(long runtimeNanos) {
            closeCalls.incrementAndGet();
          }
        };
    Environment env =
        Environment.configureOverlay()
            .eventListener(listener)
            .overlay(Environment.defaultEnvironment());
    IllegalStateException boom = new IllegalStateException("inline-scope-boom");

    ExecutionException ex =
        assertThrows(
            ExecutionException.class,
            () ->
                Strands.concurrent(
                        env,
                        () ->
                            scope(() -> {
                              throw boom;
                            }))
                    .get(5, SECONDS));
    assertThat(ex).hasCauseThat().isSameInstanceAs(boom);
    assertThat(createCalls.get()).isEqualTo(2);
    assertThat(openDelays).hasSize(2);
    assertThat(openDelays.get(1)).isEqualTo(EventListener.UNTIMED_NANOS);
    assertThat(closeCalls.get()).isEqualTo(2);
  }

  @Test
  public void frameworkThread_trackedInScope_interruptedOnScopeExit() throws Exception {
    CountDownLatch readyLatch = new CountDownLatch(1);
    CountDownLatch interruptLatch = new CountDownLatch(1);
    AtomicBoolean cleanupFinished = new AtomicBoolean(false);
    AtomicBoolean wasInScope = new AtomicBoolean(true);
    AtomicInteger contextOpCalls = new AtomicInteger();
    AtomicInteger backingSubmissions = new AtomicInteger();
    AtomicReference<@Nullable Thread> internalThreadRef = new AtomicReference<>();
    AtomicReference<@Nullable Scope> closedScopeRef = new AtomicReference<>();
    ExecutorService backingPool =
        Executors.newSingleThreadExecutor(r -> {
          Thread t = new Thread(r, "framework-thread-test-backing");
          t.setDaemon(true);
          return t;
        });

    Environment env =
        new Environment() {
          @Override
          public Optional<Executor> backingExecutor() {
            return Optional.of(r -> {
              backingSubmissions.incrementAndGet();
              backingPool.execute(r);
            });
          }

          @Override
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            return Optional.of(r -> {
              contextOpCalls.incrementAndGet();
              return r;
            });
          }
        };

    StrandsFuture<Void> future = null;
    boolean succeeded = false;
    try {
      future =
          Strands.concurrent(
              env,
              () -> {
                Scope scope = Scope.current();
                closedScopeRef.set(scope);
                int callsBefore = contextOpCalls.get();
                int backingBefore = backingSubmissions.get();
                Thread t =
                    scope.startContextFreeInternalThread(() -> {
                      wasInScope.set(Strands.inScope());
                      readyLatch.countDown();
                      try {
                        new CountDownLatch(1).await();
                      } catch (InterruptedException e) {
                        interruptLatch.countDown();
                        cleanupFinished.set(true);
                      }
                    });
                internalThreadRef.set(t);
                // Spin without parking the root VT so any unexpected backingExecutor submission
                // from startContextFreeInternalThread would be observed immediately.
                long deadlineNanos = System.nanoTime() + SECONDS.toNanos(5);
                while (readyLatch.getCount() > 0 && System.nanoTime() < deadlineNanos) {
                  Thread.onSpinWait();
                }
                assertThat(readyLatch.getCount()).isEqualTo(0);
                assertThat(contextOpCalls.get()).isEqualTo(callsBefore);
                assertThat(backingSubmissions.get()).isEqualTo(backingBefore);
                return null;
              });
      future.get(5, SECONDS);
      assertThat(future.awaitTermination(Duration.ofSeconds(5))).isTrue();

      assertThat(wasInScope.get()).isFalse();
      assertThat(interruptLatch.getCount()).isEqualTo(0);
      assertThat(cleanupFinished.get()).isTrue();
      Thread internalThread = internalThreadRef.get();
      assertThat(internalThread).isNotNull();
      assertThat(internalThread.isVirtual()).isTrue();
      Uninterruptibles.joinUninterruptibly(internalThread, Duration.ofSeconds(5));
      assertThat(internalThread.isAlive()).isFalse();
      Scope closedScope = closedScopeRef.get();
      assertThrows(
          NullPointerException.class, () -> closedScope.startContextFreeInternalThread(null));
      assertThrows(
          IllegalStateException.class, () -> closedScope.startContextFreeInternalThread(() -> {}));
      succeeded = true;
    } finally {
      if (!succeeded && future != null) {
        future.cancel(true);
        var _ = future.awaitTermination(Duration.ofSeconds(5));
      }
      backingPool.shutdownNow();
      boolean poolTerminated =
          Uninterruptibles.awaitTerminationUninterruptibly(backingPool, 5, SECONDS);
      if (succeeded) {
        assertThat(poolTerminated).isTrue();
      }
    }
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

        // Exceptional exit from inline child scope must run child.closeOnExit(bodyFailure):
        // shuts down running children, attaches undelivered failed child cause as suppressed on
        // bodyFailure, and leaves parentActive RUNNING in the enclosing scope.
        IllegalStateException bodyBoom = new IllegalStateException("inline-body-boom");
        IOException childFailBoom = new IOException("inline-child-fail");
        CountDownLatch blockedInInlineStarted = new CountDownLatch(1);
        AtomicReference<@Nullable Strand<Void>> blockedInInlineRef = new AtomicReference<>();
        IllegalStateException thrownBody =
            assertThrows(
                IllegalStateException.class,
                () ->
                    scope(() -> {
                      Strand<Void> blocked =
                          async(() -> {
                            blockedInInlineStarted.countDown();
                            new CountDownLatch(1).await();
                            return null;
                          });
                      blockedInInlineRef.set(blocked);
                      Strand<Void> failedChild =
                          async(() -> {
                            throw childFailBoom;
                          });
                      assertThat(blockedInInlineStarted.await(5, SECONDS)).isTrue();
                      // Wait for failedChild to terminate without delivering its outcome.
                      ((AbstractStrand<?>) failedChild).awaitTerminalUninterruptibly();
                      assertThat(failedChild.state()).isEqualTo(Strand.State.FAILED);
                      throw bodyBoom;
                    }));
        assertThat(thrownBody).isSameInstanceAs(bodyBoom);
        assertThat(thrownBody.getSuppressed()).asList().containsExactly(childFailBoom);
        assertThat(blockedInInlineRef.get()).isNotNull();
        assertThat(blockedInInlineRef.get().state()).isEqualTo(Strand.State.SCOPE_SHUTDOWN);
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
    List<Escalation> escalations = new CopyOnWriteArrayList<>();
    AtomicInteger strandEvents = new AtomicInteger();
    AtomicInteger scopeCreateEvents = new AtomicInteger();
    AtomicInteger scopeOpenEvents = new AtomicInteger();
    AtomicInteger scopeCloseEvents = new AtomicInteger();
    EventListener countingListener =
        new EventListener() {
          @Override
          public void scopeCreate() {
            scopeCreateEvents.incrementAndGet();
          }

          @Override
          public void scopeOpen(long delayNanos) {
            scopeOpenEvents.incrementAndGet();
          }

          @Override
          public void scopeClose(long runtimeNanos) {
            scopeCloseEvents.incrementAndGet();
          }

          @Override
          public void strandCreate() {
            strandEvents.incrementAndGet();
          }

          @Override
          public void strandStart(long delayNanos) {
            strandEvents.incrementAndGet();
          }

          @Override
          public void strandComplete(long runtimeNanos, Strand.State state) {
            strandEvents.incrementAndGet();
          }
        };
    Environment env = recordingEnv(countingListener, escalations);

    AtomicReference<@Nullable Scope> closedScopeRef = new AtomicReference<>();
    AtomicBoolean sliceCompletedBeforeExit = new AtomicBoolean(false);
    AtomicBoolean snapshotAppliedOnOpen = new AtomicBoolean(false);
    AtomicBoolean sliceSawExactScope = new AtomicBoolean(false);
    AtomicBoolean shuttingDownContextNonNull = new AtomicBoolean(false);
    AtomicBoolean shuttingDownSliceAccepted = new AtomicBoolean(true);
    AtomicBoolean shuttingDownSnapshotApplied = new AtomicBoolean(false);
    AtomicBoolean shuttingDownStrandStarted = new AtomicBoolean(true);
    IllegalStateException openRuntimeBoom = new IllegalStateException("open-slice-boom");
    InterruptedException openIeBoom = new InterruptedException("open-slice-ie");
    IOException shutdownCleanupBoom = new IOException("shutdown-slice-cleanup");

    Strands.concurrent(
            env,
            () -> {
              Scope current = Scope.current();
              closedScopeRef.set(current);
              assertThrows(NullPointerException.class, () -> current.tryDispatchSlice(null, null));

              // 1. Open slice runs with CURRENT_SCOPE == current, applies snapshot, and emits 0
              // strand events.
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
              // non-IE cleanup failure escalates. Also verify Conditional Submission Refusal while
              // Shutting Down (!isOpen() && context != null) refuses without calling
              // snapshot.apply.
              CountDownLatch bothShutdownSlicesStarted = new CountDownLatch(2);
              assertThat(
                      current.tryDispatchSlice(
                          () -> {
                            bothShutdownSlicesStarted.countDown();
                            try {
                              new CountDownLatch(1).await();
                            } catch (InterruptedException e) {
                              shuttingDownContextNonNull.set(current.contextOrNull() != null);
                              shuttingDownSliceAccepted.set(
                                  current.tryDispatchSlice(
                                      () -> {},
                                      r -> {
                                        shuttingDownSnapshotApplied.set(true);
                                        return r;
                                      }));
                              shuttingDownStrandStarted.set(
                                  current.tryRegisterAndStartOwnedStrand(null, () -> {}) != null);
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
    assertThat(shuttingDownContextNonNull.get()).isTrue();
    assertThat(shuttingDownSliceAccepted.get()).isFalse();
    assertThat(shuttingDownSnapshotApplied.get()).isFalse();
    assertThat(shuttingDownStrandStarted.get()).isFalse();
    assertThat(strandEvents.get()).isEqualTo(0);
    assertThat(scopeCreateEvents.get()).isEqualTo(1);
    assertThat(scopeOpenEvents.get()).isEqualTo(1);
    assertThat(scopeCloseEvents.get()).isEqualTo(1);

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

    List<Throwable> causes = assertAllSliceEscalationsAndExtractCauses(escalations, 4);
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
    try {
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
      AtomicInteger snapshotDiscardCalls = new AtomicInteger();
      ContextPropagationOperator reusableSnapshot =
          new ContextPropagationOperator() {
            @Override
            public Runnable apply(Runnable task) {
              return task;
            }

            @Override
            public void discard(Runnable wrapped) {
              snapshotDiscardCalls.incrementAndGet();
            }
          };
      AtomicBoolean rejectedSliceRan = new AtomicBoolean(false);
      rejectNext.set(true);
      RejectedExecutionException thrown =
          assertThrows(
              RejectedExecutionException.class,
              () -> openScope.tryDispatchSlice(() -> rejectedSliceRan.set(true), reusableSnapshot));
      assertThat(thrown).isSameInstanceAs(rejectBoom);
      assertThat(snapshotDiscardCalls.get()).isEqualTo(0);
      releaseScope.countDown();
      assertThat(future.get(5, SECONDS)).isEqualTo("closed-cleanly");
      assertThat(rejectedSliceRan.get()).isFalse();
    } finally {
      rejectNext.set(false);
      releaseScope.countDown();
      future.cancel(true);
      assertThat(future.awaitTermination(Duration.ofSeconds(5))).isTrue();
      backingPool.shutdownNow();
      assertThat(backingPool.awaitTermination(5, SECONDS)).isTrue();
    }
  }

  @Test
  public void spinGate_concurrentSliceAdmissionAndCancelVsShutdown_preservesContainment()
      throws Exception {
    List<Escalation> escalations = new CopyOnWriteArrayList<>();
    Environment env = recordingEnv(/* listener= */ null, escalations);
    int totalAccepted = 0;
    int totalRefused = 0;
    int totalCompleted = 0;
    for (int round = 0; round < 50; round++) {
      CyclicBarrier overlap = new CyclicBarrier(3);
      CountDownLatch submitterDone = new CountDownLatch(1);
      AtomicBoolean scopeExited = new AtomicBoolean(false);
      AtomicBoolean postExitViolation = new AtomicBoolean(false);
      AtomicInteger acceptedCount = new AtomicInteger(0);
      AtomicInteger refusedCount = new AtomicInteger(0);
      AtomicInteger completedCount = new AtomicInteger(0);
      AtomicReference<@Nullable Scope> scopeRef = new AtomicReference<>();
      AtomicReference<@Nullable Strand<Void>> strandRef = new AtomicReference<>();
      AtomicReference<@Nullable Throwable> externalErr = new AtomicReference<>();

      Thread externalSliceSubmitter =
          Thread.ofPlatform()
              .daemon(true)
              .start(() -> {
                try {
                  overlap.await(5, SECONDS);
                  Scope s = scopeRef.get();
                  assertThat(s).isNotNull();
                  long submitDeadline = System.nanoTime() + SECONDS.toNanos(5);
                  while (System.nanoTime() < submitDeadline) {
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
                      int acceptedSoFar = acceptedCount.incrementAndGet();
                      if (acceptedSoFar < 32) {
                        Thread.yield();
                      } else {
                        LockSupport.parkNanos(50_000L);
                      }
                    } else {
                      refusedCount.incrementAndGet();
                      break;
                    }
                  }
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  externalErr.compareAndSet(null, e);
                } catch (Throwable t) {
                  externalErr.compareAndSet(null, t);
                } finally {
                  submitterDone.countDown();
                }
              });

      Thread externalCanceller =
          Thread.ofPlatform()
              .daemon(true)
              .start(() -> {
                try {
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

      boolean scopeSucceeded = false;
      StrandsFuture<Void> future = null;
      try {
        future =
            Strands.concurrent(
                env,
                () -> {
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
                        overlap.await(5, SECONDS);
                        return null;
                      });
                  scopeExited.set(true);
                  // Keep the execution tree open and yield the Single-Execution Permit after
                  // submitterDone so any leaked slice VT admitted after closeOnExit() actually runs
                  // while scopeExited == true and trips postExitViolation.
                  assertThat(submitterDone.await(5, SECONDS)).isTrue();
                  var _ = async(() -> null).await();
                  return null;
                });
        future.get(5, SECONDS);
        scopeSucceeded = true;
      } finally {
        if (!scopeSucceeded) {
          overlap.reset();
          externalSliceSubmitter.interrupt();
          externalCanceller.interrupt();
          if (future != null) {
            future.cancel(true);
            var _ = future.awaitTermination(Duration.ofSeconds(5));
          }
        }
        Uninterruptibles.joinUninterruptibly(externalSliceSubmitter, Duration.ofSeconds(5));
        Uninterruptibles.joinUninterruptibly(externalCanceller, Duration.ofSeconds(5));
      }
      assertThat(externalSliceSubmitter.isAlive()).isFalse();
      assertThat(externalCanceller.isAlive()).isFalse();

      assertThat(externalErr.get()).isNull();
      assertThat(postExitViolation.get()).isFalse();
      assertThat(refusedCount.get()).isEqualTo(1);
      // Every accepted slice either ran before exit (and incremented completedCount) or was
      // skipped at Stage 1 because shutdown won; a refused slice never ran.
      assertThat(completedCount.get()).isAtMost(acceptedCount.get());
      totalAccepted += acceptedCount.get();
      totalRefused += refusedCount.get();
      totalCompleted += completedCount.get();
    }
    assertThat(totalAccepted).isGreaterThan(0);
    assertThat(totalRefused).isEqualTo(50);
    assertThat(totalCompleted).isAtMost(totalAccepted);
    assertThat(escalations).isEmpty();
  }

  @Test
  @SuppressWarnings("Finally") // Intentionally throws from finally to test Stage 4 slice restore.
  public void tryDispatchSlice_stage1PreCancelAndStage2Stage4ContextFailures() throws Exception {
    List<Escalation> escalations = new CopyOnWriteArrayList<>();
    Environment env = recordingEnv(/* listener= */ null, escalations);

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
    InterruptedException openStage4Ie = new InterruptedException("open-stage4-ie");
    IllegalStateException shutdownStage3NonIe = new IllegalStateException("shutdown-stage3-non-ie");
    CountDownLatch openRestoreDone = new CountDownLatch(1);
    CountDownLatch installDone = new CountDownLatch(1);
    CountDownLatch shutdownSliceEntered = new CountDownLatch(1);
    CountDownLatch shutdownStage3NonIeEntered = new CountDownLatch(1);
    AtomicBoolean stage4SawRestoredInterrupt = new AtomicBoolean(false);

    Strands.concurrent(
            env,
            () -> {
              Scope current = Scope.current();
              IllegalStateException thrownApply =
                  assertThrows(
                      IllegalStateException.class,
                      () ->
                          current.tryDispatchSlice(
                              () -> {},
                              r -> {
                                throw applyBoom;
                              }));
              assertThat(thrownApply).isSameInstanceAs(applyBoom);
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

              // Shutting Down scope: slice absorbs InterruptedException (restoring interrupt bit
              // before Stage 4 restore), Stage 4 non-IE escalates unwrapped with empty suppressed
              // and clean Stage 5 UEH interrupt state ([CORE-FAIL-4] #2).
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
                                  stage4SawRestoredInterrupt.set(
                                      Thread.currentThread().isInterrupted());
                                  throw Exceptions.sneakyThrow(shutdownRestoreBoom);
                                }
                              }))
                  .isTrue();
              // Open scope: Stage 4 Restore throwing InterruptedException escalates unwrapped with
              // clean Stage 5 UEH interrupt state; Shutting Down scope absorbs Stage 4 Restore IE.
              CountDownLatch openStage4IeDone = new CountDownLatch(1);
              assertThat(
                      current.tryDispatchSlice(
                          () -> {},
                          r ->
                              () -> {
                                try {
                                  r.run();
                                } finally {
                                  openStage4IeDone.countDown();
                                  throw Exceptions.sneakyThrow(openStage4Ie);
                                }
                              }))
                  .isTrue();
              assertThat(openStage4IeDone.await(5, SECONDS)).isTrue();

              CountDownLatch shutdownStage4IeEntered = new CountDownLatch(1);
              assertThat(
                      current.tryDispatchSlice(
                          () -> {
                            shutdownStage4IeEntered.countDown();
                            try {
                              new CountDownLatch(1).await();
                            } catch (InterruptedException e) {
                              // Absorb and let Stage 4 Restore throw sneaky InterruptedException.
                            }
                          },
                          r ->
                              () -> {
                                try {
                                  r.run();
                                } finally {
                                  throw Exceptions.sneakyThrow(
                                      new InterruptedException("shutdown-stage4-ie"));
                                }
                              }))
                  .isTrue();

              // Shutting Down scope: Stage 3 non-IE + Stage 4 Restore IE absorbs the secondary IE
              // and escalates Stage 3 non-IE with empty suppressed list.
              assertThat(
                      current.tryDispatchSlice(
                          () -> {
                            shutdownStage3NonIeEntered.countDown();
                            try {
                              new CountDownLatch(1).await();
                            } catch (InterruptedException e) {
                              throw shutdownStage3NonIe;
                            }
                          },
                          r ->
                              () -> {
                                try {
                                  r.run();
                                } finally {
                                  throw Exceptions.sneakyThrow(
                                      new InterruptedException("shutdown-stage3-non-ie-stage4-ie"));
                                }
                              }))
                  .isTrue();
              assertThat(shutdownSliceEntered.await(5, SECONDS)).isTrue();
              assertThat(shutdownStage4IeEntered.await(5, SECONDS)).isTrue();
              assertThat(shutdownStage3NonIeEntered.await(5, SECONDS)).isTrue();
              return null;
            })
        .get(5, SECONDS);

    List<Throwable> causes = assertAllSliceEscalationsAndExtractCauses(escalations, 5);
    assertThat(causes)
        .containsExactly(
            installBoom, openSliceBoom, shutdownRestoreBoom, openStage4Ie, shutdownStage3NonIe);
    assertThat(openSliceBoom.getSuppressed()).asList().containsExactly(openRestoreBoom);
    assertThat(shutdownRestoreBoom.getSuppressed()).isEmpty();
    assertThat(openStage4Ie.getSuppressed()).isEmpty();
    assertThat(shutdownStage3NonIe.getSuppressed()).isEmpty();
    assertThat(stage4SawRestoredInterrupt.get()).isTrue();
  }

  @Test
  public void scopeCloseAndListenerNode_detachContextParentAndListenerRefs() throws Exception {
    AtomicReference<Scope> rootScopeRef = new AtomicReference<>();
    AtomicReference<Scope> childScopeRef = new AtomicReference<>();
    AtomicReference<AsyncStrand<String>> closedScopeStrandRef = new AtomicReference<>();
    AtomicReference<AbstractStrand.ListenerNode> headRegRef = new AtomicReference<>();
    AtomicReference<AbstractStrand.ListenerNode> middleClosedRegRef = new AtomicReference<>();
    AtomicReference<AbstractStrand.ListenerNode> tailRegRef = new AtomicReference<>();
    CountDownLatch releaseRunning = new CountDownLatch(1);
    AtomicInteger firedCalls = new AtomicInteger();
    AtomicBoolean taskRetainedDuringBody = new AtomicBoolean(true);
    Environment env =
        Environment.configureOverlay()
            .eventListener(new EventListener() {})
            .overlay(Environment.defaultEnvironment());

    StrandsFuture<Void> run = null;
    boolean succeeded = false;
    try {
      run =
          Strands.concurrent(
              env,
              () -> {
                Scope root = Scope.current();
                rootScopeRef.set(root);
                assertThat(root.contextOrNull()).isNotNull();
                assertThat(root.parent()).isNull();

                var _ =
                    scope(() -> {
                      Scope child = Scope.current();
                      childScopeRef.set(child);
                      assertThat(child.contextOrNull()).isNotNull();
                      assertThat(child.parent()).isSameInstanceAs(root);

                      // Construct an unstarted strand while child is Open with an active
                      // EventListener so both task and events are initially populated, then start
                      // it after child closes to prove start() clears both references.
                      AsyncStrand<String> closedScopeStrand =
                          new AsyncStrand<>(child, () -> "x", ScopeExitPolicy.UNASSIGNED, false);
                      assertThat(closedScopeStrand.hasTaskForTesting()).isTrue();
                      assertThat(closedScopeStrand.hasEventsForTesting()).isTrue();
                      closedScopeStrandRef.set(closedScopeStrand);

                      AtomicReference<AsyncStrand<String>> selfRef = new AtomicReference<>();
                      CountDownLatch selfPublished = new CountDownLatch(1);
                      AsyncStrand<String> s =
                          (AsyncStrand<String>)
                              async(() -> {
                                selfPublished.await();
                                taskRetainedDuringBody.set(selfRef.get().hasTaskForTesting());
                                releaseRunning.await();
                                return "ok";
                              });
                      selfRef.set(s);
                      selfPublished.countDown();

                      // Register three listeners so closing the middle node exercises prev/next
                      // unlink.
                      AbstractStrand.ListenerNode headNode =
                          (AbstractStrand.ListenerNode)
                              s.registerListener(firedCalls::incrementAndGet);
                      AbstractStrand.ListenerNode middleNode =
                          (AbstractStrand.ListenerNode) s.registerListener(() -> {});
                      AbstractStrand.ListenerNode tailNode =
                          (AbstractStrand.ListenerNode)
                              s.registerListener(firedCalls::incrementAndGet);
                      assertThat(headNode).isNotNull();
                      assertThat(middleNode).isNotNull();
                      assertThat(tailNode).isNotNull();
                      assertThat(middleNode.hasOwnerForTesting()).isTrue();
                      assertThat(middleNode.callback).isNotNull();
                      assertThat(middleNode.prev).isSameInstanceAs(headNode);
                      assertThat(middleNode.next).isSameInstanceAs(tailNode);
                      headRegRef.set(headNode);
                      middleClosedRegRef.set(middleNode);
                      tailRegRef.set(tailNode);

                      // Detaching middle node clears owner, callback, prev, and next; double-close
                      // is a no-op and preserves head <-> tail links.
                      middleNode.close();
                      assertThat(middleNode.hasOwnerForTesting()).isFalse();
                      assertThat(middleNode.callback).isNull();
                      assertThat(middleNode.prev).isNull();
                      assertThat(middleNode.next).isNull();
                      assertThat(headNode.next).isSameInstanceAs(tailNode);
                      assertThat(tailNode.prev).isSameInstanceAs(headNode);
                      middleNode.close();

                      releaseRunning.countDown();
                      assertThat(s.await()).isEqualTo("ok");
                      assertThat(taskRetainedDuringBody.get()).isFalse();
                      // Normal completion fires remaining listeners and clears all node references.
                      assertThat(firedCalls.get()).isEqualTo(2);
                      assertThat(headNode.hasOwnerForTesting()).isFalse();
                      assertThat(headNode.callback).isNull();
                      assertThat(headNode.prev).isNull();
                      assertThat(headNode.next).isNull();
                      assertThat(tailNode.hasOwnerForTesting()).isFalse();
                      assertThat(tailNode.callback).isNull();
                      assertThat(tailNode.prev).isNull();
                      assertThat(tailNode.next).isNull();
                      return null;
                    });

                // Closed child scope immediately clears both context and parent, and starting a new
                // AsyncStrand against it throws IllegalStateException (never NPE) while clearing
                // task and events references.
                Scope child = childScopeRef.get();
                assertThat(child.contextOrNull()).isNull();
                assertThat(child.parent()).isNull();
                assertThat(child.tryDispatchSlice(() -> {}, /* capturedSnapshot= */ null))
                    .isFalse();
                assertThat(child.tryRegisterAndStartOwnedStrand(null, () -> {})).isNull();
                AsyncStrand<String> closedScopeStrand = closedScopeStrandRef.get();
                IllegalStateException regEx =
                    assertThrows(
                        IllegalStateException.class,
                        () -> child.registerOwnedStrand(closedScopeStrand));
                assertThat(regEx).hasMessageThat().contains("shutting down or terminated");
                assertThrows(IllegalStateException.class, closedScopeStrand::start);
                assertThat(closedScopeStrand.hasTaskForTesting()).isFalse();
                assertThat(closedScopeStrand.hasEventsForTesting()).isFalse();
                return null;
              });

      run.get(5, SECONDS);
      assertThat(run.awaitTermination(Duration.ofSeconds(5))).isTrue();
      succeeded = true;
      Scope root = rootScopeRef.get();
      assertThat(root.contextOrNull()).isNull();
      assertThat(root.parent()).isNull();
      assertThat(root.tryDispatchSlice(() -> {}, /* capturedSnapshot= */ null)).isFalse();
      assertThat(headRegRef.get().hasOwnerForTesting()).isFalse();
      assertThat(middleClosedRegRef.get().hasOwnerForTesting()).isFalse();
      assertThat(tailRegRef.get().hasOwnerForTesting()).isFalse();
    } finally {
      releaseRunning.countDown();
      if (!succeeded && run != null) {
        run.cancel(true);
        var _ = run.awaitTermination(Duration.ofSeconds(5));
      }
    }
  }

  @Test
  public void unparkOwner_isolatesRejectingBackingExecutor_soCancelProceeds() throws Exception {
    ExecutorService ownerPool = Executors.newSingleThreadExecutor();
    AtomicBoolean rejectOwner = new AtomicBoolean(false);
    AtomicInteger ownerRuns = new AtomicInteger();
    AtomicInteger ownerRejectCount = new AtomicInteger();
    CountDownLatch ownerUnmounted = new CountDownLatch(1);
    AtomicReference<@Nullable Runnable> rejectedOwnerContinuation = new AtomicReference<>();
    Executor ownerScheduler =
        r -> {
          if (rejectOwner.get()) {
            ownerRejectCount.incrementAndGet();
            rejectedOwnerContinuation.set(r);
            throw new RejectedExecutionException("owner-scheduler-down");
          }
          int runIndex = ownerRuns.incrementAndGet();
          ownerPool.execute(() -> {
            try {
              r.run();
            } finally {
              if (runIndex == 1) {
                ownerUnmounted.countDown();
              }
            }
          });
        };
    ThreadFactory ownerVtFactory = VirtualThreadSupport.taskThreadFactory(ownerScheduler);

    CountDownLatch ctxReady = new CountDownLatch(1);
    CountDownLatch releaseCtx = new CountDownLatch(1);
    AtomicReference<@Nullable ExecutionContext> ctxRef = new AtomicReference<>();
    StrandsFuture<@Nullable Void> ctxHolder =
        Strands.concurrent(() -> {
          ctxRef.set(Scope.current().context());
          ctxReady.countDown();
          assertThat(releaseCtx.await(5, SECONDS)).isTrue();
          return null;
        });

    CountDownLatch childStarted = new CountDownLatch(1);
    CountDownLatch scopeReady = new CountDownLatch(1);
    AtomicReference<@Nullable AsyncStrand<String>> strandRef = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> closeResultRef = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();

    Thread ownerVt =
        ownerVtFactory.newThread(() -> {
          try {
            ExecutionContext ctx = ctxRef.get();
            assertThat(ctx).isNotNull();
            Scope localScope = new Scope(ctx, /* parent= */ null);
            AsyncStrand<String> pendingStrand =
                new AsyncStrand<>(
                    localScope,
                    () -> {
                      childStarted.countDown();
                      new CountDownLatch(1).await();
                      return "unreachable";
                    },
                    ScopeExitPolicy.AWAIT_AND_REPORT,
                    /* uniformlyUndelivered= */ false);
            var _ = pendingStrand.start();
            strandRef.set(pendingStrand);
            scopeReady.countDown();
            closeResultRef.set(localScope.closeOnExit(/* bodyFailure= */ null));
          } catch (Throwable t) {
            workerError.set(t);
          }
        });

    try {
      assertThat(ctxReady.await(5, SECONDS)).isTrue();
      ownerVt.start();
      assertThat(scopeReady.await(5, SECONDS)).isTrue();
      assertThat(childStarted.await(5, SECONDS)).isTrue();
      assertThat(ownerUnmounted.await(5, SECONDS)).isTrue();
      long deadline = System.nanoTime() + SECONDS.toNanos(5);
      while (ownerVt.getState() != Thread.State.WAITING
          && workerError.get() == null
          && System.nanoTime() < deadline) {
        LockSupport.parkNanos(100_000L);
      }
      assertThat(workerError.get()).isNull();
      assertThat(ownerVt.getState()).isEqualTo(Thread.State.WAITING);

      AsyncStrand<String> pendingStrand = strandRef.get();
      assertThat(pendingStrand).isNotNull();

      // Cancelling pendingStrand prunes it from awaitAndReportSet and calls Scope.unparkOwner()
      // BEFORE initiateEarlyTermination(). Rejection from ownerScheduler must be isolated so
      // cancel() completes and interrupts pendingStrand to CANCELLED.
      rejectOwner.set(true);
      pendingStrand.cancel();
      assertThat(ownerRejectCount.get()).isEqualTo(1);
      pendingStrand.awaitTerminalUninterruptibly();
      assertThat(pendingStrand.state()).isEqualTo(Strand.State.CANCELLED);

      rejectOwner.set(false);
      Runnable continuation = rejectedOwnerContinuation.getAndSet(null);
      assertThat(continuation).isNotNull();
      ownerPool.execute(continuation);
      Uninterruptibles.joinUninterruptibly(ownerVt, Duration.ofSeconds(5));
      assertThat(ownerVt.isAlive()).isFalse();
      assertThat(workerError.get()).isNull();
      assertThat(closeResultRef.get()).isNull();
    } finally {
      rejectOwner.set(false);
      Runnable stray = rejectedOwnerContinuation.getAndSet(null);
      if (stray != null) {
        ownerPool.execute(stray);
      }
      AsyncStrand<String> s = strandRef.get();
      if (s != null) {
        s.cancel();
      }
      Uninterruptibles.joinUninterruptibly(ownerVt, Duration.ofSeconds(5));
      releaseCtx.countDown();
      ctxHolder.cancel(true);
      assertThat(ctxHolder.awaitTermination(Duration.ofSeconds(5))).isTrue();
      ownerPool.shutdownNow();
      assertThat(ownerPool.awaitTermination(5, SECONDS)).isTrue();
    }
  }

  @Test
  public void closeOnExit_exceptionalExitDrivesDeferredTimeoutHookBeforeFlockJoin()
      throws Exception {
    CountDownLatch bodyEntered = new CountDownLatch(1);
    CountDownLatch releaseBody = new CountDownLatch(1);
    AtomicInteger cancelCalls = new AtomicInteger();
    AtomicReference<@Nullable Thread> cancelThread = new AtomicReference<>();
    AtomicReference<@Nullable Thread> ownerThread = new AtomicReference<>();
    AtomicReference<@Nullable AsyncStrand<String>> strandRef = new AtomicReference<>();
    IOException scopeBoom = new IOException("scope-boom");

    StrandsFuture<String> run =
        Strands.concurrent(() -> {
          ownerThread.set(Thread.currentThread());
          AsyncStrand.CancellableTask<String, RuntimeException> task =
              new AsyncStrand.CancellableTask<>() {
                @Override
                public String run() {
                  bodyEntered.countDown();
                  Uninterruptibles.awaitUninterruptibly(releaseBody);
                  return "unblocked";
                }

                @Override
                public void cancel() {
                  cancelCalls.incrementAndGet();
                  cancelThread.set(Thread.currentThread());
                  // Simulate a concurrent external interrupt arriving on the scope owner during
                  // deferred cancel(): Scope.closeOnExit() Part 1 must preserve it across exit.
                  Thread.currentThread().interrupt();
                  releaseBody.countDown();
                }
              };
          AsyncStrand<String> strand =
              new AsyncStrand<>(Scope.current(), task, ScopeExitPolicy.UNASSIGNED, false);
          strandRef.set(strand);
          var _ = strand.start();
          assertThat(bodyEntered.await(5, SECONDS)).isTrue();
          assertThat(strand.initiateTimeoutFromTimer())
              .isEqualTo(AbstractStrand.EarlyTerminationResult.WON_INITIATION);
          // Timer-initiated timeout defers cancel() off the timer thread.
          assertThat(cancelCalls.get()).isEqualTo(0);
          throw scopeBoom;
        });

    try {
      ExecutionException ex = assertThrows(ExecutionException.class, () -> run.get(5, SECONDS));
      assertThat(ex).hasCauseThat().isSameInstanceAs(scopeBoom);
      assertThat(run.awaitTermination(Duration.ofSeconds(5))).isTrue();
      assertThat(cancelCalls.get()).isEqualTo(1);
      assertThat(cancelThread.get()).isSameInstanceAs(ownerThread.get());
      assertThat(strandRef.get().state()).isEqualTo(Strand.State.TIMED_OUT);
    } finally {
      releaseBody.countDown();
      run.cancel(true);
      assertThat(run.awaitTermination(Duration.ofSeconds(5))).isTrue();
    }

    // Inline child Scope.closeOnExit() claiming a deferred timeout hook must preserve an external
    // interrupt delivered to the owner during cancel() upon returning to the enclosing scope
    // ([CORE-SCOPE-4] Part 1 #3).
    CountDownLatch inlineEntered = new CountDownLatch(1);
    CountDownLatch inlineRelease = new CountDownLatch(1);
    AtomicBoolean ownerSawInterruptAfterChildClose = new AtomicBoolean(false);
    StrandsFuture<@Nullable Void> inlineRun =
        Strands.concurrent(() -> {
          IOException inlineBoom = new IOException("inline-scope-boom");
          IOException caught =
              assertThrows(
                  IOException.class,
                  () ->
                      scope(() -> {
                        AsyncStrand.CancellableTask<String, RuntimeException> inlineTask =
                            new AsyncStrand.CancellableTask<>() {
                              @Override
                              public String run() {
                                inlineEntered.countDown();
                                Uninterruptibles.awaitUninterruptibly(inlineRelease);
                                return "done";
                              }

                              @Override
                              public void cancel() {
                                Thread.currentThread().interrupt();
                                inlineRelease.countDown();
                              }
                            };
                        AsyncStrand<String> s =
                            new AsyncStrand<>(
                                Scope.current(), inlineTask, ScopeExitPolicy.UNASSIGNED, false);
                        var _ = s.start();
                        assertThat(inlineEntered.await(5, SECONDS)).isTrue();
                        var _ = s.initiateTimeoutFromTimer();
                        throw inlineBoom;
                      }));
          assertThat(caught).isSameInstanceAs(inlineBoom);
          ownerSawInterruptAfterChildClose.set(Thread.interrupted());
          return null;
        });
    try {
      inlineRun.get(5, SECONDS);
      assertThat(ownerSawInterruptAfterChildClose.get()).isTrue();
    } finally {
      inlineRelease.countDown();
      inlineRun.cancel(true);
      assertThat(inlineRun.awaitTermination(Duration.ofSeconds(5))).isTrue();
    }
  }
}
