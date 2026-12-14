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
import com.google.async.strands.StrandsInterop.Attachment;
import com.google.async.strands.StrandsInterop.ExecutionTreeHandle;
import com.google.async.strands.StrandsInterop.ScopeHandle;
import com.google.common.util.concurrent.MoreExecutors;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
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
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class StrandsInteropTest {

  private static final String TEST_FRAMEWORK_ID = "test-framework-id";

  @After
  public void cleanUpDefaultAttachmentFactory() {
    StrandsInterop.registerDefaultAttachmentFactory(TEST_FRAMEWORK_ID, null);
    assertThat(Thread.interrupted()).isFalse();
  }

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
    AtomicInteger attachmentCloses = new AtomicInteger();
    AtomicReference<StrandsFuture<String>> peerFutureRef = new AtomicReference<>();

    Environment env =
        StrandsInterop.withAttachmentFactory(
            Environment.defaultEnvironment(), _ -> attachmentCloses::incrementAndGet);

    try {
      StrandsFuture<String> mainFuture =
          Strands.concurrent(
              env,
              () -> {
                ExecutionTreeHandle treeHandle =
                    StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow();
                treeHandleRef.set(treeHandle);
                assertThrows(
                    NullPointerException.class,
                    () -> treeHandle.tryRunIndependentTopLevelScope(null));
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

      // Main finishes while peer is still active: Main resolves, tree stays Active, Attachment NOT
      // closed yet!
      assertThat(mainFuture.get(5, SECONDS)).isEqualTo("main-ok");
      assertThat(attachmentCloses.get()).isEqualTo(0);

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

      // Now let peer finish -> last Top-Level Scope closes Attachment once and transitions tree to
      // Terminated!
      releasePeer.countDown();
      assertThat(peerFutureRef.get().get(5, SECONDS)).isEqualTo("peer-ok");
      assertThat(attachmentCloses.get()).isEqualTo(1);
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

  // Conformance: [INTEROP-SPI-ATTACH-1]
  @Test
  public void companionAttachment_precedenceClaimingAndCloseEscalation() throws Exception {
    // Out-of-Scope currentAttachment() throws IllegalStateException!
    assertThrows(IllegalStateException.class, StrandsInterop::currentAttachment);
    // Clearing when unclaimed is a no-op.
    StrandsInterop.registerDefaultAttachmentFactory("any-unclaimed-fw", null);

    // Mode 2 validation: null / empty / blank frameworkId rejected
    assertThrows(
        NullPointerException.class,
        () -> StrandsInterop.registerDefaultAttachmentFactory(null, _ -> null));
    assertThrows(
        IllegalArgumentException.class,
        () -> StrandsInterop.registerDefaultAttachmentFactory("", _ -> null));
    assertThrows(
        IllegalArgumentException.class,
        () -> StrandsInterop.registerDefaultAttachmentFactory("   ", _ -> null));

    // Register Mode 2 default factory
    Attachment defaultAtt = () -> {};
    StrandsInterop.registerDefaultAttachmentFactory(TEST_FRAMEWORK_ID, _ -> defaultAtt);

    // Distinct frameworkId rejected while claimed (both register and clear)
    assertThrows(
        IllegalStateException.class,
        () -> StrandsInterop.registerDefaultAttachmentFactory("other-fw", _ -> defaultAtt));
    assertThrows(
        IllegalStateException.class,
        () -> StrandsInterop.registerDefaultAttachmentFactory("other-fw", null));

    // New tree sees Mode 2 attachment; replacing/clearing Mode 2 applies strictly to newly started
    // trees and never mutates already-Active trees or their peers!
    CountDownLatch activeTreeEntered = new CountDownLatch(1);
    CountDownLatch allowActiveTreeExit = new CountDownLatch(1);
    AtomicReference<Attachment> peerSeenAtt = new AtomicReference<>();
    Attachment replacementAtt = () -> {};
    StrandsFuture<Attachment> activeTree = null;
    try {
      activeTree =
          Strands.concurrent(() -> {
            assertThat(StrandsInterop.currentAttachment()).isSameInstanceAs(defaultAtt);
            activeTreeEntered.countDown();
            allowActiveTreeExit.await();
            peerSeenAtt.set(
                StrandsInterop.findCurrentExecutionTreeHandle()
                    .orElseThrow()
                    .tryRunIndependentTopLevelScope(StrandsInterop::currentAttachment)
                    .orElseThrow()
                    .get(5, SECONDS));
            return StrandsInterop.currentAttachment();
          });
      assertThat(activeTreeEntered.await(5, SECONDS)).isTrue();

      // Idempotent replacement under the claiming frameworkId takes effect for new trees only.
      StrandsInterop.registerDefaultAttachmentFactory(TEST_FRAMEWORK_ID, _ -> replacementAtt);
      assertThat(Strands.concurrent(StrandsInterop::currentAttachment).get(5, SECONDS))
          .isSameInstanceAs(replacementAtt);

      allowActiveTreeExit.countDown();
      assertThat(activeTree.get(5, SECONDS)).isSameInstanceAs(defaultAtt);
      assertThat(peerSeenAtt.get()).isSameInstanceAs(defaultAtt);
    } finally {
      allowActiveTreeExit.countDown();
      if (activeTree != null && !activeTree.isDone()) {
        var _ = activeTree.cancelAndAwaitTermination(Duration.ofSeconds(5));
      }
    }

    // Mode 2 returning null binds no attachment.
    StrandsInterop.registerDefaultAttachmentFactory(TEST_FRAMEWORK_ID, _ -> null);
    assertThat(Strands.concurrent(StrandsInterop::currentAttachment).get(5, SECONDS)).isNull();
    AtomicInteger mode2ShadowCalls = new AtomicInteger();
    StrandsInterop.registerDefaultAttachmentFactory(
        TEST_FRAMEWORK_ID,
        _ -> {
          mode2ShadowCalls.incrementAndGet();
          return defaultAtt;
        });

    // Mode 1 unconditionally shadows Mode 2 even when returning null (never invokes Mode 2)!
    Environment shadowNullEnv =
        StrandsInterop.withAttachmentFactory(Environment.defaultEnvironment(), _ -> null);
    assertThat(Strands.concurrent(shadowNullEnv, StrandsInterop::currentAttachment).get(5, SECONDS))
        .isNull();
    assertThat(mode2ShadowCalls.get()).isEqualTo(0);

    // Mode 1 close failure escalates as COMPANION_ATTACHMENT_CLOSE_FAILURE before handle resolves!
    List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
    List<Throwable> causes = Collections.synchronizedList(new ArrayList<>());
    IOException closeBoom = new IOException("attachment close boom");
    Environment failingCloseEnv =
        StrandsInterop.withAttachmentFactory(
            Environment.configureOverlay()
                .unhandledExceptionHandler((s, c) -> {
                  sources.add(s);
                  causes.add(c);
                })
                .overlay(Environment.defaultEnvironment()),
            _ ->
                () -> {
                  throw closeBoom;
                });

    assertThat(Strands.concurrent(failingCloseEnv, () -> "result-preserved").get(5, SECONDS))
        .isEqualTo("result-preserved");
    assertThat(sources).containsExactly(UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE);
    assertThat(causes).containsExactly(closeBoom);

    // Clearing under claiming frameworkId releases the claim so another frameworkId can claim!
    StrandsInterop.registerDefaultAttachmentFactory(TEST_FRAMEWORK_ID, null);
    assertThat(Strands.concurrent(StrandsInterop::currentAttachment).get(5, SECONDS)).isNull();
    Attachment secondAtt = () -> {};
    try {
      StrandsInterop.registerDefaultAttachmentFactory("second-fw", _ -> secondAtt);
      assertThat(Strands.concurrent(StrandsInterop::currentAttachment).get(5, SECONDS))
          .isSameInstanceAs(secondAtt);
    } finally {
      StrandsInterop.registerDefaultAttachmentFactory("second-fw", null);
    }
  }

  @Test
  public void shuttingDownScope_enforcesOpenOnlyVsAnyScopeVisibilityContracts() throws Exception {
    AtomicInteger captureCurrentCalls = new AtomicInteger();
    List<Throwable> sliceFailures = Collections.synchronizedList(new ArrayList<>());
    Attachment att = () -> {};
    Environment env =
        StrandsInterop.withAttachmentFactory(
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
            },
            _ -> att);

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
                          assertThat(StrandsInterop.currentAttachment()).isSameInstanceAs(att);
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

  // Conformance: [INTEROP-SPI-ATTACH-1] [CORE-FAIL-4]
  @Test
  public void initialLaunchFailureRollback_interruptedAttachmentClose_restoresInterruptStatus() {
    List<Throwable> unhandled = Collections.synchronizedList(new ArrayList<>());
    IllegalStateException captureBoom = new IllegalStateException("capture-boom");
    InterruptedException closeInterrupted = new InterruptedException("close-interrupted");
    Environment ieCloseEnv =
        StrandsInterop.withAttachmentFactory(
            new Environment() {
              @Override
              public Optional<ContextPropagationOperator> contextPropagationOperator() {
                return Optional.of(r -> {
                  throw captureBoom;
                });
              }

              @Override
              public UnhandledExceptionHandler unhandledExceptionHandler() {
                return (source, cause) -> unhandled.add(cause);
              }
            },
            treeHandle ->
                () -> {
                  throw closeInterrupted;
                });

    try {
      IllegalStateException thrown =
          assertThrows(
              IllegalStateException.class, () -> Strands.concurrent(ieCloseEnv, () -> "x"));
      assertThat(thrown).isSameInstanceAs(captureBoom);
      assertThat(thrown.getSuppressed()).asList().containsExactly(closeInterrupted);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
      assertThat(unhandled).isEmpty();
    } finally {
      var _ = Thread.interrupted();
    }

    // Normal non-throwing close on rollback also preserves pre-existing caller interrupt status.
    IllegalStateException captureBoom2 = new IllegalStateException("capture-boom-2");
    AtomicInteger normalCloseCount = new AtomicInteger();
    Environment normalCloseEnv =
        StrandsInterop.withAttachmentFactory(
            new Environment() {
              @Override
              public Optional<ContextPropagationOperator> contextPropagationOperator() {
                return Optional.of(r -> {
                  throw captureBoom2;
                });
              }

              @Override
              public UnhandledExceptionHandler unhandledExceptionHandler() {
                return (source, cause) -> unhandled.add(cause);
              }
            },
            treeHandle ->
                () -> {
                  var _ = Thread.interrupted();
                  normalCloseCount.incrementAndGet();
                });
    Thread.currentThread().interrupt();
    try {
      IllegalStateException thrown =
          assertThrows(
              IllegalStateException.class, () -> Strands.concurrent(normalCloseEnv, () -> "x"));
      assertThat(thrown).isSameInstanceAs(captureBoom2);
      assertThat(thrown.getSuppressed()).isEmpty();
      assertThat(normalCloseCount.get()).isEqualTo(1);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
      assertThat(unhandled).isEmpty();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  // Conformance: [INTEROP-SPI-ATTACH-1]
  @Test
  public void attachmentFactory_preLaunchHandleEscape_refusedBeforeCommitAndTerminatedOnThrow()
      throws Exception {
    AtomicReference<ExecutionTreeHandle> escapedHandle = new AtomicReference<>();
    AtomicBoolean preLaunchPeerRefused = new AtomicBoolean(false);
    AtomicBoolean preLaunchTurnRefused = new AtomicBoolean(false);
    AtomicReference<Throwable> workerError = new AtomicReference<>();
    AtomicInteger applyCalls = new AtomicInteger();
    AtomicInteger scopeCreateCalls = new AtomicInteger();
    IllegalStateException createBoom = new IllegalStateException("create-boom");

    Environment env =
        StrandsInterop.withAttachmentFactory(
            new Environment() {
              @Override
              public Optional<ContextPropagationOperator> contextPropagationOperator() {
                return Optional.of(r -> {
                  applyCalls.incrementAndGet();
                  return r;
                });
              }

              @Override
              public EventListener eventListener() {
                return new EventListener() {
                  @Override
                  public void scopeCreate() {
                    scopeCreateCalls.incrementAndGet();
                  }
                };
              }
            },
            treeHandle -> {
              escapedHandle.set(treeHandle);
              // Simulate publishing treeHandle to an external thread before create() returns:
              CountDownLatch checked = new CountDownLatch(1);
              Thread external =
                  Thread.ofPlatform()
                      .daemon(true)
                      .start(() -> {
                        try {
                          preLaunchPeerRefused.set(
                              treeHandle
                                  .tryRunIndependentTopLevelScope(() -> "pre-launch")
                                  .isEmpty());
                          preLaunchTurnRefused.set(!treeHandle.tryExecuteOnTaskScheduler(() -> {}));
                        } catch (Throwable t) {
                          workerError.set(t);
                        } finally {
                          checked.countDown();
                        }
                      });
              try {
                assertThat(checked.await(5, SECONDS)).isTrue();
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
              } finally {
                try {
                  external.join(5000);
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                }
              }
              assertThat(external.isAlive()).isFalse();
              throw createBoom;
            });

    IllegalStateException thrown =
        assertThrows(IllegalStateException.class, () -> Strands.concurrent(env, () -> "never"));
    assertThat(thrown).isSameInstanceAs(createBoom);
    assertThat(workerError.get()).isNull();
    assertThat(preLaunchPeerRefused.get()).isTrue();
    assertThat(preLaunchTurnRefused.get()).isTrue();
    assertThat(applyCalls.get()).isEqualTo(0);
    assertThat(scopeCreateCalls.get()).isEqualTo(0);

    // Escaped handle AND underlying SequentialExecutor must be permanently Terminated:
    ExecutionTreeHandle handle = escapedHandle.get();
    assertThat(handle).isNotNull();
    assertThat(handle.tryRunIndependentTopLevelScope(() -> "zombie")).isEmpty();
    assertThat(handle.tryExecuteOnTaskScheduler(() -> {})).isFalse();
    SequentialExecutor exec = handle.context().sequentialExecutor();
    assertThrows(IllegalStateException.class, () -> exec.terminateFromRollback(() -> {}));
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
      AtomicInteger peerAttachmentCloses = new AtomicInteger();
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
                  StrandsInterop.withAttachmentFactory(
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
                      },
                      _ -> peerAttachmentCloses::incrementAndGet));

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
        AtomicInteger closesSeenAtCatch = new AtomicInteger(-1);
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
                    closesSeenAtCatch.set(peerAttachmentCloses.get());
                    extError.set(t);
                  }
                });

        assertThat(registered.await(5, SECONDS)).isTrue();
        // Main finishes (activeTopLevelScopes 2 -> 1); tree remains Active and attachment NOT
        // closed yet! Drain pool so SequentialExecutor is guaranteed idle before peer vt.start.
        allowMainExit.countDown();
        assertThat(main.get(5, SECONDS)).isEqualTo("main-done");
        var _ = pool.submit(() -> {}).get(5, SECONDS);
        assertThat(peerAttachmentCloses.get()).isEqualTo(0);

        // Release external thread -> backingExecutor throws -> rollback 1 -> 0 closes attachment
        // once synchronously before throwing and terminates SequentialExecutor cleanly!
        rejectPeerSubmission.set(true);
        blockAfterRegister.countDown();
        external.join(5000);
        assertThat(external.isAlive()).isFalse();
        assertThat(extError.get()).isInstanceOf(RejectedExecutionException.class);
        assertThat(extError.get()).hasMessageThat().isEqualTo("reject-peer-1-to-0");
        assertThat(closesSeenAtCatch.get()).isEqualTo(1);
        assertThat(peerAttachmentCloses.get()).isEqualTo(1);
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

  // Conformance: [INTEROP-SPI-ATTACH-1] [CORE-FAIL-4]
  @Test
  public void launchInitialTopLevelScope_preLaunchEscapeDuringStartCaptured_refusesAndClosesSync()
      throws Exception {
    AtomicReference<ExecutionTreeHandle> escapedHandle = new AtomicReference<>();
    AtomicInteger discardCalls = new AtomicInteger();
    AtomicInteger closeCount = new AtomicInteger();
    List<Throwable> unhandled = Collections.synchronizedList(new ArrayList<>());
    IOException closeBoom = new IOException("start-rollback-close-boom");
    RejectedExecutionException backingReject = new RejectedExecutionException("initial-vt-reject");

    AtomicBoolean externalPeerRefused = new AtomicBoolean(false);
    AtomicBoolean externalTurnRefused = new AtomicBoolean(false);
    AtomicReference<Throwable> workerError = new AtomicReference<>();

    Environment env =
        StrandsInterop.withAttachmentFactory(
            Environment.configureOverlay()
                .unhandledExceptionHandler((s, c) -> unhandled.add(c))
                .backingExecutor(cmd -> {
                  // Inside vt.start() before initial launch commits: an external thread holding
                  // the escaped ExecutionTreeHandle MUST still see Conditional Submission
                  // Refusal (activeTopLevelScopes == -1)!
                  ExecutionTreeHandle h = escapedHandle.get();
                  CountDownLatch checked = new CountDownLatch(1);
                  Thread external =
                      Thread.ofPlatform()
                          .daemon(true)
                          .start(() -> {
                            try {
                              externalPeerRefused.set(
                                  h.tryRunIndependentTopLevelScope(() -> "escaped-peer").isEmpty());
                              externalTurnRefused.set(!h.tryExecuteOnTaskScheduler(() -> {}));
                            } catch (Throwable t) {
                              workerError.set(t);
                            } finally {
                              checked.countDown();
                            }
                          });
                  try {
                    assertThat(checked.await(5, SECONDS)).isTrue();
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                  } finally {
                    try {
                      external.join(5000);
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                    }
                  }
                  assertThat(external.isAlive()).isFalse();
                  throw backingReject;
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
                    }),
            handle -> {
              escapedHandle.set(handle);
              return () -> {
                closeCount.incrementAndGet();
                throw closeBoom;
              };
            });

    RejectedExecutionException thrown =
        assertThrows(
            RejectedExecutionException.class, () -> Strands.concurrent(env, () -> "never"));
    assertThat(thrown).isSameInstanceAs(backingReject);
    assertThat(thrown.getSuppressed()).asList().containsExactly(closeBoom);
    assertThat(workerError.get()).isNull();
    assertThat(externalPeerRefused.get()).isTrue();
    assertThat(externalTurnRefused.get()).isTrue();
    assertThat(discardCalls.get()).isEqualTo(1);
    assertThat(closeCount.get()).isEqualTo(1);
    assertThat(unhandled).isEmpty();
    ExecutionContext rolledBackCtx = escapedHandle.get().context();
    assertThat(rolledBackCtx.attachment()).isNull();
    assertThat(escapedHandle.get().tryRunIndependentTopLevelScope(() -> "after")).isEmpty();
    assertThat(escapedHandle.get().tryExecuteOnTaskScheduler(() -> {})).isFalse();
    SequentialExecutor rolledBackExec = rolledBackCtx.sequentialExecutor();
    assertThrows(IllegalStateException.class, () -> rolledBackExec.terminateFromRollback(() -> {}));

    // Rollback close failure unwraps FailedTaskException and guards against self-suppression.
    IOException wrappedCloseCause = new IOException("wrapped-rollback-close");
    RejectedExecutionException rejectForWrap = new RejectedExecutionException("reject-wrap");
    Environment wrappedRollbackEnv =
        StrandsInterop.withAttachmentFactory(
            Environment.configureOverlay()
                .backingExecutor(cmd -> {
                  throw rejectForWrap;
                })
                .overlay(Environment.defaultEnvironment()),
            _ ->
                () -> {
                  throw new FailedTaskException(wrappedCloseCause);
                });
    RejectedExecutionException wrappedThrown =
        assertThrows(
            RejectedExecutionException.class,
            () -> Strands.concurrent(wrappedRollbackEnv, () -> "never"));
    assertThat(wrappedThrown).isSameInstanceAs(rejectForWrap);
    assertThat(wrappedThrown.getSuppressed()).asList().containsExactly(wrappedCloseCause);

    RejectedExecutionException selfReject = new RejectedExecutionException("reject-self");
    Environment selfSuppressedEnv =
        StrandsInterop.withAttachmentFactory(
            Environment.configureOverlay()
                .backingExecutor(cmd -> {
                  throw selfReject;
                })
                .overlay(Environment.defaultEnvironment()),
            _ ->
                () -> {
                  throw selfReject;
                });
    RejectedExecutionException selfThrown =
        assertThrows(
            RejectedExecutionException.class,
            () -> Strands.concurrent(selfSuppressedEnv, () -> "never"));
    assertThat(selfThrown).isSameInstanceAs(selfReject);
    assertThat(selfThrown.getSuppressed()).isEmpty();
  }

  // Conformance: [INTEROP-SPI-ATTACH-1] [ENV-DEFAULT-1]
  @Test
  public void withAttachmentFactory_forwardingStackingOverlayPreconditionsAndNestedTrees()
      throws Exception {
    // 1. Null argument validation on withAttachmentFactory.
    Environment defaultEnv = Environment.defaultEnvironment();
    assertThrows(
        NullPointerException.class, () -> StrandsInterop.withAttachmentFactory(null, _ -> null));
    assertThrows(
        NullPointerException.class, () -> StrandsInterop.withAttachmentFactory(defaultEnv, null));

    // 2. Forwarding all 6 Environment hooks + stacked withAttachmentFactory + OverlayEnvironment
    // forwarding (overlay(withAttachmentFactory(base, f))).
    EventListener customListener = new EventListener() {};
    Environment.UnhandledExceptionHandler customUeh = (s, c) -> {};
    ContextPropagationOperator customOp = r -> r;
    Executor customBacking = Runnable::run;
    ExecutionTreeHandle sampleAmbient =
        Strands.concurrent(() -> StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow())
            .get(5, SECONDS);
    AtomicInteger ambientCalls = new AtomicInteger();
    Environment richBase =
        new Environment() {
          @Override
          public EventListener eventListener() {
            return customListener;
          }

          @Override
          public TimingMode timingMode() {
            return TimingMode.FULL;
          }

          @Override
          public Optional<ContextPropagationOperator> contextPropagationOperator() {
            return Optional.of(customOp);
          }

          @Override
          public UnhandledExceptionHandler unhandledExceptionHandler() {
            return customUeh;
          }

          @Override
          public Optional<Executor> backingExecutor() {
            return Optional.of(customBacking);
          }

          @Override
          protected Optional<ExecutionTreeHandle> findAmbientExecutionTree() {
            ambientCalls.incrementAndGet();
            return Optional.of(sampleAmbient);
          }
        };

    Attachment innerAtt = () -> {};
    Attachment outerAtt = () -> {};
    Environment attached1 = StrandsInterop.withAttachmentFactory(richBase, _ -> innerAtt);
    Environment attached2 = StrandsInterop.withAttachmentFactory(attached1, _ -> outerAtt);
    Environment overlaid =
        Environment.configureOverlay().timingMode(TimingMode.OFF).overlay(attached2);
    Environment doubleOverlaid =
        Environment.configureOverlay().defaultBackingExecutor().overlay(overlaid);

    assertThat(attached2.eventListener()).isSameInstanceAs(customListener);
    assertThat(attached2.timingMode()).isEqualTo(TimingMode.FULL);
    assertThat(attached2.contextPropagationOperator()).hasValue(customOp);
    assertThat(attached2.unhandledExceptionHandler()).isSameInstanceAs(customUeh);
    assertThat(attached2.backingExecutor()).hasValue(customBacking);
    assertThat(StrandsInterop.ambientExecutionTree(attached2)).hasValue(sampleAmbient);
    assertThat(StrandsInterop.ambientExecutionTree(doubleOverlaid)).hasValue(sampleAmbient);
    assertThat(ambientCalls.get()).isEqualTo(2);
    assertThat(doubleOverlaid.timingMode()).isEqualTo(TimingMode.OFF);
    assertThat(doubleOverlaid.backingExecutor()).isEmpty();

    // Stacked withAttachmentFactory outer shadows inner, and policy overlays forward it!
    assertThat(
            Strands.concurrent(doubleOverlaid, StrandsInterop::currentAttachment).get(5, SECONDS))
        .isSameInstanceAs(outerAtt);

    // 3. No factory configured -> currentAttachment() returns null.
    assertThat(Strands.concurrent(StrandsInterop::currentAttachment).get(5, SECONDS)).isNull();

    // 4. Synchronous preconditions reject BEFORE factory.create(handle) is invoked.
    AtomicInteger factoryCalls = new AtomicInteger();
    Environment nullTaskEnv =
        StrandsInterop.withAttachmentFactory(
            Environment.defaultEnvironment(),
            h -> {
              factoryCalls.incrementAndGet();
              return null;
            });
    assertThrows(NullPointerException.class, () -> Strands.concurrent(nullTaskEnv, null));

    IllegalStateException backingHookBoom = new IllegalStateException("backing-hook-boom");
    Environment throwingBackingEnv =
        StrandsInterop.withAttachmentFactory(
            new Environment() {
              @Override
              public Optional<Executor> backingExecutor() {
                throw backingHookBoom;
              }
            },
            h -> {
              factoryCalls.incrementAndGet();
              return null;
            });
    IllegalStateException bThrown =
        assertThrows(
            IllegalStateException.class, () -> Strands.concurrent(throwingBackingEnv, () -> "x"));
    assertThat(bThrown).isSameInstanceAs(backingHookBoom);

    IllegalStateException ctxHookBoom = new IllegalStateException("ctx-hook-boom");
    Environment throwingCtxEnv =
        StrandsInterop.withAttachmentFactory(
            new Environment() {
              @Override
              public Optional<ContextPropagationOperator> contextPropagationOperator() {
                throw ctxHookBoom;
              }
            },
            h -> {
              factoryCalls.incrementAndGet();
              return null;
            });
    IllegalStateException cThrown =
        assertThrows(
            IllegalStateException.class, () -> Strands.concurrent(throwingCtxEnv, () -> "x"));
    assertThat(cThrown).isSameInstanceAs(ctxHookBoom);
    assertThat(factoryCalls.get()).isEqualTo(0);

    // 5. Nested Execution Tree inherits Environment and provisions its own fresh attachment;
    // Main, child scope/async, and peer top-level scope share one attachment without premature
    // close.
    List<ExecutionTreeHandle> createdHandles = Collections.synchronizedList(new ArrayList<>());
    List<AtomicInteger> closeCounts = Collections.synchronizedList(new ArrayList<>());
    Environment perTreeEnv =
        StrandsInterop.withAttachmentFactory(
            Environment.defaultEnvironment(),
            handle -> {
              createdHandles.add(handle);
              AtomicInteger count = new AtomicInteger();
              closeCounts.add(count);
              return count::incrementAndGet;
            });

    Strands.concurrent(
            perTreeEnv,
            () -> {
              Attachment outerTreeAtt = StrandsInterop.currentAttachment();
              assertThat(outerTreeAtt).isNotNull();
              assertThat(createdHandles).hasSize(1);
              assertThat(createdHandles.get(0))
                  .isSameInstanceAs(StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow());

              // Child scope & async share outerTreeAtt and do NOT close it on exit.
              Attachment childScopeAtt = Strands.scope(StrandsInterop::currentAttachment);
              Attachment childStrandAtt = Strands.async(StrandsInterop::currentAttachment).await();
              assertThat(childScopeAtt).isSameInstanceAs(outerTreeAtt);
              assertThat(childStrandAtt).isSameInstanceAs(outerTreeAtt);
              assertThat(closeCounts.get(0).get()).isEqualTo(0);

              // Nested Strands.concurrent() inherits perTreeEnv and creates a distinct attachment!
              Attachment nestedTreeAtt =
                  Strands.concurrent(StrandsInterop::currentAttachment).get(5, SECONDS);
              assertThat(nestedTreeAtt).isNotNull();
              assertThat(nestedTreeAtt).isNotSameInstanceAs(outerTreeAtt);
              assertThat(createdHandles).hasSize(2);
              assertThat(createdHandles.get(1)).isNotSameInstanceAs(createdHandles.get(0));
              // Nested tree closed its own attachment on termination; outer tree still open!
              assertThat(closeCounts.get(1).get()).isEqualTo(1);
              assertThat(closeCounts.get(0).get()).isEqualTo(0);
              return null;
            })
        .get(5, SECONDS);

    assertThat(closeCounts.get(0).get()).isEqualTo(1);
  }

  // Conformance: [INTEROP-SPI-ATTACH-1] [CORE-FAIL-1] [CORE-FAIL-4]
  @Test
  public void companionAttachment_vLastCloseOrderingUnwrapInterruptAndFailurePaths()
      throws Exception {
    List<String> order = Collections.synchronizedList(new ArrayList<>());
    List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
    List<Throwable> causes = Collections.synchronizedList(new ArrayList<>());
    AtomicBoolean closeSawInScope = new AtomicBoolean(true);
    AtomicBoolean listenerSawInterrupted = new AtomicBoolean(true);
    AtomicInteger escalationsAtListener = new AtomicInteger(-1);
    CountDownLatch listenerDone = new CountDownLatch(1);
    InterruptedException closeIe = new InterruptedException("vlast-close-ie");

    Environment env =
        Environment.configureOverlay()
            .unhandledExceptionHandler((s, c) -> {
              order.add("ueh");
              sources.add(s);
              causes.add(c);
            })
            .overlay(
                StrandsInterop.withAttachmentFactory(
                    new Environment() {
                      @Override
                      public Optional<ContextPropagationOperator> contextPropagationOperator() {
                        return Optional.of(r ->
                            () -> {
                              try {
                                r.run();
                              } finally {
                                order.add("stage4-restore");
                              }
                            });
                      }
                    },
                    _ ->
                        () -> {
                          closeSawInScope.set(Strands.inScope());
                          order.add("attachment-close");
                          throw closeIe;
                        }));

    CountDownLatch listenerRegistered = new CountDownLatch(1);
    AtomicReference<ExecutionContext> vLastCtx = new AtomicReference<>();
    StrandsFuture<String> future = null;
    try {
      future =
          Strands.concurrent(
              env,
              () -> {
                vLastCtx.set(Scope.current().context());
                CountDownLatch turnDone = new CountDownLatch(1);
                assertThat(
                        StrandsInterop.findCurrentExecutionTreeHandle()
                            .orElseThrow()
                            .tryExecuteOnTaskScheduler(() -> {
                              order.add("callback-turn");
                              turnDone.countDown();
                            }))
                    .isTrue();
                assertThat(turnDone.await(5, SECONDS)).isTrue();
                // Wait until termination listener is registered so it always runs on the carrier
                // thread after close() + UEH (never inline on the test thread).
                assertThat(listenerRegistered.await(5, SECONDS)).isTrue();
                return "ok";
              });
      future.addTerminationListener(
          () -> {
            order.add("termination-listener");
            escalationsAtListener.set(sources.size());
            listenerSawInterrupted.set(Thread.currentThread().isInterrupted());
            listenerDone.countDown();
          },
          MoreExecutors.directExecutor());
      listenerRegistered.countDown();

      assertThat(future.get(5, SECONDS)).isEqualTo("ok");
      assertThat(listenerDone.await(5, SECONDS)).isTrue();
    } finally {
      listenerRegistered.countDown();
      if (future != null && !future.isDone()) {
        var _ = future.cancelAndAwaitTermination(Duration.ofSeconds(5));
      }
    }
    assertThat(vLastCtx.get().attachment()).isNull();
    assertThat(closeSawInScope.get()).isFalse();
    assertThat(order)
        .containsExactly(
            "callback-turn", "stage4-restore", "attachment-close", "ueh", "termination-listener")
        .inOrder();
    assertThat(escalationsAtListener.get()).isEqualTo(1);
    assertThat(listenerSawInterrupted.get()).isFalse();
    // InterruptedException thrown by Attachment.close() is escalated (not absorbed!).
    assertThat(sources).containsExactly(UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE);
    assertThat(causes).containsExactly(closeIe);

    // Unwrapped FailedTaskException escalation + failing V_last & cancelled V_last close paths.
    sources.clear();
    causes.clear();
    IOException wrappedInner = new IOException("wrapped-close-cause");
    IOException mainBoom = new IOException("main-boom");
    Environment wrappedCloseEnv =
        Environment.configureOverlay()
            .unhandledExceptionHandler((s, c) -> {
              sources.add(s);
              causes.add(c);
            })
            .overlay(
                StrandsInterop.withAttachmentFactory(
                    Environment.defaultEnvironment(),
                    _ ->
                        () -> {
                          throw new FailedTaskException(wrappedInner);
                        }));

    StrandsFuture<String> failing =
        Strands.concurrent(
            wrappedCloseEnv,
            () -> {
              throw mainBoom;
            });
    ExecutionException ex = assertThrows(ExecutionException.class, () -> failing.get(5, SECONDS));
    assertThat(ex).hasCauseThat().isSameInstanceAs(mainBoom);
    assertThat(sources).containsExactly(UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE);
    assertThat(causes).containsExactly(wrappedInner);

    sources.clear();
    causes.clear();
    CountDownLatch started = new CountDownLatch(1);
    StrandsFuture<String> cancelled =
        Strands.concurrent(
            wrappedCloseEnv,
            () -> {
              started.countDown();
              new CountDownLatch(1).await();
              return "never";
            });
    try {
      assertThat(started.await(5, SECONDS)).isTrue();
      assertThat(cancelled.cancelAndAwaitTermination(Duration.ofSeconds(5))).isTrue();
    } finally {
      if (!cancelled.isDone()) {
        var _ = cancelled.cancelAndAwaitTermination(Duration.ofSeconds(5));
      }
    }
    assertThat(cancelled.isCancelled()).isTrue();
    assertThat(sources).containsExactly(UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE);
    assertThat(causes).containsExactly(wrappedInner);
  }

  // Conformance: [INTEROP-SPI-TOPLEVEL-1] [INTEROP-SPI-ATTACH-1]
  @Test
  public void peerRollback1To0_handedOffToCallbackTurnAndInlineInterruptPreservation()
      throws Exception {
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      // Part 1: Handed-off 1 -> 0 rollback while a CallbackTurn holds the permit -> rollback
      // returns without blocking, attachment closes AFTER turn exits under permit, and close
      // failure escalates as COMPANION_ATTACHMENT_CLOSE_FAILURE (never suppressed on launch throw).
      List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
      List<Throwable> causes = Collections.synchronizedList(new ArrayList<>());
      IOException closeBoom = new IOException("handed-off-rollback-close-boom");
      IllegalStateException launchBoom = new IllegalStateException("peer-launch-boom");
      AtomicInteger closeCount = new AtomicInteger();
      AtomicBoolean closeSawInScope = new AtomicBoolean(true);
      CountDownLatch registered = new CountDownLatch(1);
      CountDownLatch triggerLaunchThrow = new CountDownLatch(1);
      CountDownLatch allowMainExit = new CountDownLatch(1);
      CountDownLatch mainReady = new CountDownLatch(1);
      CountDownLatch turnEntered = new CountDownLatch(1);
      CountDownLatch releaseTurn = new CountDownLatch(1);
      CountDownLatch closeEscalated = new CountDownLatch(1);
      AtomicReference<ExecutionContext> ctxRef = new AtomicReference<>();
      AtomicReference<ExecutionTreeHandle> handleRef = new AtomicReference<>();
      AtomicReference<Thread> turnThread = new AtomicReference<>();
      AtomicReference<Thread> closeThread = new AtomicReference<>();

      Environment env1 =
          Environment.configureOverlay()
              .unhandledExceptionHandler((s, c) -> {
                sources.add(s);
                causes.add(c);
                closeEscalated.countDown();
              })
              .backingExecutor(pool)
              .overlay(
                  StrandsInterop.withAttachmentFactory(
                      Environment.defaultEnvironment(),
                      _ ->
                          () -> {
                            closeThread.set(Thread.currentThread());
                            closeSawInScope.set(Strands.inScope());
                            closeCount.incrementAndGet();
                            throw closeBoom;
                          }));

      Thread external1 = null;
      try {
        StrandsFuture<String> main =
            Strands.concurrent(
                env1,
                () -> {
                  ctxRef.set(Scope.current().context());
                  handleRef.set(StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow());
                  mainReady.countDown();
                  allowMainExit.await();
                  return "main-done";
                });
        assertThat(mainReady.await(5, SECONDS)).isTrue();

        AtomicReference<Throwable> ext1Error = new AtomicReference<>();
        external1 =
            Thread.ofPlatform()
                .start(() -> {
                  try {
                    var _ =
                        ctxRef
                            .get()
                            .tryStartIndependentTopLevelScope(
                                () -> "never",
                                () -> {
                                  registered.countDown();
                                  try {
                                    if (!triggerLaunchThrow.await(5, SECONDS)) {
                                      throw new AssertionError("triggerLaunchThrow timeout");
                                    }
                                  } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                  }
                                  throw launchBoom;
                                });
                  } catch (Throwable t) {
                    ext1Error.set(t);
                  }
                });
        assertThat(registered.await(5, SECONDS)).isTrue();

        // Main finishes (2 -> 1); tree stays Active.
        allowMainExit.countDown();
        assertThat(main.get(5, SECONDS)).isEqualTo("main-done");

        // Enqueue a CallbackTurn that holds the permit while external1 triggers 1 -> 0 rollback.
        assertThat(
                handleRef
                    .get()
                    .tryExecuteOnTaskScheduler(() -> {
                      turnThread.set(Thread.currentThread());
                      turnEntered.countDown();
                      try {
                        if (!releaseTurn.await(5, SECONDS)) {
                          throw new AssertionError("releaseTurn timeout");
                        }
                      } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                      }
                    }))
            .isTrue();
        assertThat(turnEntered.await(5, SECONDS)).isTrue();

        // Trigger launch failure while CallbackTurn holds permit -> external1 returns immediately
        // WITHOUT blocking, attachment not yet closed!
        triggerLaunchThrow.countDown();
        external1.join(5000);
        assertThat(external1.isAlive()).isFalse();
        assertThat(ext1Error.get()).isSameInstanceAs(launchBoom);
        assertThat(ext1Error.get().getSuppressed()).isEmpty();
        assertThat(closeCount.get()).isEqualTo(0);

        // Release CallbackTurn -> carrier runs deferred close under permit and escalates closeBoom!
        releaseTurn.countDown();
        assertThat(closeEscalated.await(5, SECONDS)).isTrue();
        assertThat(closeCount.get()).isEqualTo(1);
        assertThat(closeThread.get()).isSameInstanceAs(turnThread.get());
        assertThat(closeSawInScope.get()).isFalse();
        assertThat(sources).containsExactly(UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE);
        assertThat(causes).containsExactly(closeBoom);
      } finally {
        allowMainExit.countDown();
        triggerLaunchThrow.countDown();
        releaseTurn.countDown();
        if (external1 != null) {
          external1.join(5000);
        }
      }

      // Part 2: Inline 1 -> 0 rollback when close() throws InterruptedException -> escalates IE
      // via UEH (not absorbed, not suppressed on launch throw) AND restores caller interrupt bit.
      sources.clear();
      causes.clear();
      InterruptedException inlineCloseIe = new InterruptedException("inline-rollback-close-ie");
      IllegalStateException inlineLaunchBoom = new IllegalStateException("inline-launch-boom");
      CountDownLatch reg2 = new CountDownLatch(1);
      CountDownLatch trigger2 = new CountDownLatch(1);
      CountDownLatch main2Ready = new CountDownLatch(1);
      CountDownLatch allowMain2Exit = new CountDownLatch(1);
      AtomicReference<ExecutionContext> ctx2Ref = new AtomicReference<>();

      Environment env2 =
          Environment.configureOverlay()
              .unhandledExceptionHandler((s, c) -> {
                sources.add(s);
                causes.add(c);
              })
              .backingExecutor(pool)
              .overlay(
                  StrandsInterop.withAttachmentFactory(
                      Environment.defaultEnvironment(),
                      _ ->
                          () -> {
                            throw inlineCloseIe;
                          }));

      Thread external2 = null;
      AtomicBoolean ext2InterruptedAfterThrow = new AtomicBoolean(false);
      AtomicReference<Throwable> ext2Error = new AtomicReference<>();
      try {
        StrandsFuture<String> main2 =
            Strands.concurrent(
                env2,
                () -> {
                  ctx2Ref.set(Scope.current().context());
                  main2Ready.countDown();
                  allowMain2Exit.await();
                  return "main2-done";
                });
        assertThat(main2Ready.await(5, SECONDS)).isTrue();

        external2 =
            Thread.ofPlatform()
                .start(() -> {
                  try {
                    var _ =
                        ctx2Ref
                            .get()
                            .tryStartIndependentTopLevelScope(
                                () -> "never",
                                () -> {
                                  reg2.countDown();
                                  try {
                                    if (!trigger2.await(5, SECONDS)) {
                                      throw new AssertionError("trigger2 timeout");
                                    }
                                  } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                  }
                                  throw inlineLaunchBoom;
                                });
                  } catch (Throwable t) {
                    ext2InterruptedAfterThrow.set(Thread.currentThread().isInterrupted());
                    ext2Error.set(t);
                  } finally {
                    var _ = Thread.interrupted();
                  }
                });
        assertThat(reg2.await(5, SECONDS)).isTrue();
        allowMain2Exit.countDown();
        assertThat(main2.get(5, SECONDS)).isEqualTo("main2-done");
        var _ = pool.submit(() -> {}).get(5, SECONDS);

        trigger2.countDown();
        external2.join(5000);
        assertThat(external2.isAlive()).isFalse();
        assertThat(ext2Error.get()).isSameInstanceAs(inlineLaunchBoom);
        assertThat(ext2Error.get().getSuppressed()).isEmpty();
        assertThat(ext2InterruptedAfterThrow.get()).isTrue();
        assertThat(sources).containsExactly(UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE);
        assertThat(causes).containsExactly(inlineCloseIe);
      } finally {
        allowMain2Exit.countDown();
        trigger2.countDown();
        if (external2 != null) {
          external2.join(5000);
        }
      }
    } finally {
      pool.shutdownNow();
      assertThat(pool.awaitTermination(5, SECONDS)).isTrue();
    }
  }

  // Conformance: [INTEROP-SPI-ATTACH-1] [INTEROP-SPI-TOPLEVEL-1]
  @Test
  public void preLaunchCommitDualCas_bothLauncherAndCarrierPathsCommitBeforeVisibility()
      throws Exception {
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      // Path A (launcher-side CAS -1 -> 1): backingExecutor pauses before running Main's first
      // carrier turn so runOuterEnvelope() has NOT executed when Strands.concurrent() returns.
      // An escaped ExecutionTreeHandle MUST still accept submissions immediately after return.
      AtomicReference<ExecutionTreeHandle> handleA = new AtomicReference<>();
      ConcurrentLinkedQueue<Runnable> pausedCommands = new ConcurrentLinkedQueue<>();
      AtomicBoolean paused = new AtomicBoolean(true);
      CountDownLatch turnRanA = new CountDownLatch(1);
      Environment pausedEnv =
          StrandsInterop.withAttachmentFactory(
              Environment.configureOverlay()
                  .backingExecutor(cmd -> {
                    if (paused.get()) {
                      pausedCommands.add(cmd);
                    } else {
                      pool.execute(cmd);
                    }
                  })
                  .overlay(Environment.defaultEnvironment()),
              h -> {
                handleA.set(h);
                return () -> {};
              });

      StrandsFuture<String> mainA =
          Strands.concurrent(
              pausedEnv,
              () -> {
                // Suspend so the pre-start queued CallbackTurn runs before Main exits the tree.
                assertThat(turnRanA.await(5, SECONDS)).isTrue();
                return "main-a";
              });
      try {
        // Main has not started yet, yet launcher commit (-1 -> 1) already made the tree Active!
        assertThat(pausedCommands).hasSize(1);
        assertThat(handleA.get().tryExecuteOnTaskScheduler(turnRanA::countDown)).isTrue();
      } finally {
        paused.set(false);
        Runnable cmd;
        while ((cmd = pausedCommands.poll()) != null) {
          pool.execute(cmd);
        }
      }
      assertThat(mainA.get(5, SECONDS)).isEqualTo("main-a");
      assertThat(mainA.awaitTermination(Duration.ofSeconds(5))).isTrue();
      assertThat(turnRanA.getCount()).isEqualTo(0);

      // Path B (carrier-side CAS -1 -> 1 in runOuterEnvelope): backingExecutor dispatches onto
      // pool and blocks until Main finishes submitting a peer + callback turn BEFORE vt.start()
      // returns to launchInitialTopLevelScope(). Proves Main commits -1 -> 1 on its own!
      CountDownLatch mainVerifiedInEnvelope = new CountDownLatch(1);
      AtomicBoolean firstSubmit = new AtomicBoolean(true);
      AtomicBoolean mainTurnAccepted = new AtomicBoolean(false);
      AtomicBoolean mainPeerAccepted = new AtomicBoolean(false);
      Environment carrierFirstEnv =
          Environment.configureOverlay()
              .backingExecutor(cmd -> {
                pool.execute(cmd);
                if (firstSubmit.compareAndSet(true, false)) {
                  try {
                    if (!mainVerifiedInEnvelope.await(5, SECONDS)) {
                      throw new AssertionError("mainVerifiedInEnvelope timeout");
                    }
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                  }
                }
              })
              .overlay(Environment.defaultEnvironment());

      StrandsFuture<String> mainB =
          Strands.concurrent(
              carrierFirstEnv,
              () -> {
                try {
                  ExecutionTreeHandle h =
                      StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow();
                  mainTurnAccepted.set(h.tryExecuteOnTaskScheduler(() -> {}));
                  Optional<StrandsFuture<String>> peer =
                      h.tryRunIndependentTopLevelScope(() -> "peer-b");
                  mainPeerAccepted.set(peer.isPresent());
                  if (peer.isPresent()) {
                    assertThat(peer.get().get(5, SECONDS)).isEqualTo("peer-b");
                  }
                } finally {
                  mainVerifiedInEnvelope.countDown();
                }
                return "main-b";
              });
      assertThat(mainB.get(5, SECONDS)).isEqualTo("main-b");
      assertThat(mainB.awaitTermination(Duration.ofSeconds(5))).isTrue();
      assertThat(mainTurnAccepted.get()).isTrue();
      assertThat(mainPeerAccepted.get()).isTrue();
    } finally {
      pool.shutdownNow();
      assertThat(pool.awaitTermination(5, SECONDS)).isTrue();
    }
  }

  // Conformance: [INTEROP-SPI-ATTACH-1]
  @Test
  public void registerDefaultAttachmentFactory_concurrentClaimAndClearIsLinearizable()
      throws Exception {
    int threads = 8;
    int rounds = 50;
    for (int round = 0; round < rounds; round++) {
      // Phase 1: 8 distinct frameworks race to claim an unclaimed default factory (null ->
      // claimed).
      CyclicBarrier claimBarrier = new CyclicBarrier(threads);
      AtomicInteger claimSuccesses = new AtomicInteger();
      AtomicInteger claimRejections = new AtomicInteger();
      AtomicReference<String> phase1Winner = new AtomicReference<>();
      AtomicReference<Throwable> unexpected = new AtomicReference<>();
      List<Thread> phase1Workers = new ArrayList<>(threads);
      List<Thread> phase2Workers = new ArrayList<>(threads);
      AtomicReference<String> phase2Winner = new AtomicReference<>();
      try {
        for (int i = 0; i < threads; i++) {
          String fwId = "concurrent-fw-" + round + "-" + i;
          phase1Workers.add(
              Thread.ofPlatform()
                  .daemon(true)
                  .start(() -> {
                    try {
                      claimBarrier.await(5, SECONDS);
                      try {
                        StrandsInterop.registerDefaultAttachmentFactory(fwId, _ -> null);
                        claimSuccesses.incrementAndGet();
                        phase1Winner.set(fwId);
                      } catch (IllegalStateException expected) {
                        claimRejections.incrementAndGet();
                      }
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                      unexpected.compareAndSet(null, e);
                    } catch (Throwable t) {
                      unexpected.compareAndSet(null, t);
                    }
                  }));
        }
        for (Thread w : phase1Workers) {
          w.join(5000);
        }
        for (Thread w : phase1Workers) {
          assertThat(w.isAlive()).isFalse();
        }
        assertThat(unexpected.get()).isNull();
        assertThat(claimSuccesses.get()).isEqualTo(1);
        assertThat(claimRejections.get()).isEqualTo(threads - 1);

        // Phase 2: phase1Winner races a clear + idempotent replace (current != null CAS) against
        // distinct challengers trying to claim -> clear succeeds, challengers never double-claim!
        String currentOwner = phase1Winner.get();
        CyclicBarrier clearBarrier = new CyclicBarrier(threads);
        AtomicInteger challengerWins = new AtomicInteger();
        AtomicInteger challengerRejections = new AtomicInteger();
        AtomicBoolean ownerClearSucceeded = new AtomicBoolean(false);
        phase2Workers.add(
            Thread.ofPlatform()
                .daemon(true)
                .start(() -> {
                  try {
                    clearBarrier.await(5, SECONDS);
                    StrandsInterop.registerDefaultAttachmentFactory(currentOwner, _ -> null);
                    StrandsInterop.registerDefaultAttachmentFactory(currentOwner, null);
                    ownerClearSucceeded.set(true);
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    unexpected.compareAndSet(null, e);
                  } catch (Throwable t) {
                    unexpected.compareAndSet(null, t);
                  }
                }));
        for (int i = 1; i < threads; i++) {
          String challengerId = "challenger-fw-" + round + "-" + i;
          phase2Workers.add(
              Thread.ofPlatform()
                  .daemon(true)
                  .start(() -> {
                    try {
                      clearBarrier.await(5, SECONDS);
                      try {
                        StrandsInterop.registerDefaultAttachmentFactory(challengerId, _ -> null);
                        challengerWins.incrementAndGet();
                        phase2Winner.set(challengerId);
                      } catch (IllegalStateException expected) {
                        challengerRejections.incrementAndGet();
                      }
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                      unexpected.compareAndSet(null, e);
                    } catch (Throwable t) {
                      unexpected.compareAndSet(null, t);
                    }
                  }));
        }
        for (Thread w : phase2Workers) {
          w.join(5000);
        }
        for (Thread w : phase2Workers) {
          assertThat(w.isAlive()).isFalse();
        }
        assertThat(unexpected.get()).isNull();
        assertThat(ownerClearSucceeded.get()).isTrue();
        assertThat(challengerWins.get()).isAtMost(1);
        assertThat(challengerWins.get() + challengerRejections.get()).isEqualTo(threads - 1);
      } finally {
        for (Thread w : phase1Workers) {
          w.join(5000);
        }
        for (Thread w : phase2Workers) {
          w.join(5000);
        }
        String p2 = phase2Winner.get();
        if (p2 != null) {
          StrandsInterop.registerDefaultAttachmentFactory(p2, null);
        } else {
          String p1 = phase1Winner.get();
          if (p1 != null) {
            StrandsInterop.registerDefaultAttachmentFactory(p1, null);
          }
        }
      }
    }
  }
}
