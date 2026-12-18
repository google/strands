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
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertThrows;

import com.google.async.strands.Environment.UnhandledSource;
import com.google.async.strands.StrandsInterop.Attachment;
import com.google.async.strands.StrandsInterop.AttachmentFactory;
import com.google.async.strands.StrandsInterop.ExecutionTreeHandle;
import com.google.async.strands.StrandsInterop.ScopeHandle;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.Uninterruptibles;
import com.google.errorprone.annotations.ThreadSafe;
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
import java.util.function.BiConsumer;
import org.jspecify.annotations.Nullable;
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

    RecordingUeh ueh = new RecordingUeh();
    ThreadLocalContextOp ctxOp = new ThreadLocalContextOp();
    Environment env = ueh.overlay(envWithContextOp(ctxOp));

    AtomicReference<ScopeHandle> capturedRef = new AtomicReference<>();
    IOException sliceBoom = new IOException("slice boom");

    StrandsFuture<String> root =
        Strands.concurrent(
            env,
            () -> {
              ctxOp.local.set("callsite-ctx");
              ScopeHandle handle = StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
              capturedRef.set(handle);
              assertThat(StrandsInterop.findCurrentEnvironment()).hasValue(env);

              // Null validation before lifecycle check
              assertThrows(NullPointerException.class, () -> handle.tryAsync(null));
              assertThrows(NullPointerException.class, () -> handle.tryDispatch(null));

              // Change thread-local after capture; deferred work must see captured snapshot!
              ctxOp.local.set("mutated-later");

              StrandsFuture<String> child = handle.tryAsync(() -> ctxOp.local.get()).orElseThrow();
              assertThat(child.get(5, SECONDS)).isEqualTo("callsite-ctx");

              // tryDispatch runs in captured scope with snapshot and escalates exceptions
              CountDownLatch sliceRan = new CountDownLatch(1);
              AtomicBoolean sliceInScope = new AtomicBoolean(false);
              AtomicReference<String> sliceCtx = new AtomicReference<>();
              assertThat(
                      handle.tryDispatch(() -> {
                        sliceInScope.set(Strands.inScope());
                        sliceCtx.set(ctxOp.local.get());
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
    assertThat(ctxOp.captureCurrentCalls.get()).isEqualTo(1);
    // Reusable snapshots are never discarded!
    assertThat(ctxOp.discardCalls.get()).isEqualTo(0);
    assertThat(ueh.sources).containsExactly(UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE);
    assertThat(ueh.causes).containsExactly(sliceBoom);

    // After scope exits, submissions return Conditional Submission Refusal without applying
    // capturedSnapshot or discarding it.
    int applyCallsBeforeClose = ctxOp.snapshotApplyCalls.get();
    ScopeHandle closedHandle = capturedRef.get();
    assertThat(closedHandle.tryAsync(() -> 1)).isEmpty();
    assertThat(closedHandle.tryDispatch(() -> {})).isFalse();
    assertThat(ctxOp.snapshotApplyCalls.get()).isEqualTo(applyCallsBeforeClose);
    assertThat(ctxOp.discardCalls.get()).isEqualTo(0);
    // Null args STILL reject with NPE even after shutdown!
    assertThrows(NullPointerException.class, () -> closedHandle.tryAsync(null));
    assertThrows(NullPointerException.class, () -> closedHandle.tryDispatch(null));
  }

  @Test
  public void executionTreeHandle_peerTopLevelScopesIndependentAnd2StateTreeLifecycle()
      throws Exception {
    AtomicReference<ExecutionTreeHandle> treeHandleRef = new AtomicReference<>();
    CountDownLatch peerStarted = new CountDownLatch(1);
    CountDownLatch releasePeer = new CountDownLatch(1);
    AtomicInteger attachmentCloses = new AtomicInteger();
    AtomicReference<@Nullable StrandsFuture<String>> mainFutureRef = new AtomicReference<>();
    AtomicReference<@Nullable StrandsFuture<String>> peerFutureRef = new AtomicReference<>();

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
      mainFutureRef.set(mainFuture);

      // Main finishes while peer is still active: Main resolves, tree stays Active, Attachment NOT
      // closed yet!
      assertThat(mainFuture.get(5, SECONDS)).isEqualTo("main-ok");
      assertThat(attachmentCloses.get()).isEqualTo(0);

      // Tree is still Active -> can launch another peer (1 -> 2 -> 1) & run callback turns!
      StrandsFuture<String> postMainPeer =
          treeHandleRef
              .get()
              .tryRunIndependentTopLevelScope(() -> "post-main-peer-ok")
              .orElseThrow();
      assertThat(postMainPeer.get(5, SECONDS)).isEqualTo("post-main-peer-ok");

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
      cancelAndAwaitQuietly(mainFutureRef.get());
      cancelAndAwaitQuietly(peerFutureRef.get());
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
    AtomicBoolean rejectBackingOnce = new AtomicBoolean(false);
    RejectedExecutionException backingReject = new RejectedExecutionException("turn-backing-rej");
    AtomicReference<RuntimeException> propagatedFromTurn1 = new AtomicReference<>();
    CountingEventListener eventCounter = new CountingEventListener();
    ThreadLocalContextOp ctxOp = new ThreadLocalContextOp();
    ExecutorService pool = Executors.newSingleThreadExecutor();
    CountDownLatch allowMainExit = new CountDownLatch(1);
    AtomicBoolean postExitTurnRan = new AtomicBoolean(false);
    StrandsFuture<Void> main = null;
    try {
      Environment env =
          Environment.configureOverlay()
              .eventListener(eventCounter)
              .backingExecutor(r -> {
                if (rejectBackingOnce.compareAndSet(true, false)) {
                  throw backingReject;
                }
                backingSubmissions.incrementAndGet();
                pool.execute(() -> {
                  try {
                    r.run();
                  } catch (RuntimeException expectedFromCallbackTurn) {
                    propagatedFromTurn1.set(expectedFromCallbackTurn);
                  }
                });
              })
              .overlay(envWithContextOp(ctxOp));

      CountDownLatch secondTurnRan = new CountDownLatch(1);
      AtomicBoolean secondTurnSawInterrupted = new AtomicBoolean(true);
      AtomicReference<String> secondTurnCtx = new AtomicReference<>("unset");
      AtomicReference<ExecutionTreeHandle> handleRef = new AtomicReference<>();

      ctxOp.local.set("launcher-ctx");
      try {
        main =
            Strands.concurrent(
                env,
                () -> {
                  assertThat(ctxOp.local.get()).isEqualTo("launcher-ctx");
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
                            secondTurnCtx.set(ctxOp.local.get());
                            secondTurnRan.countDown();
                          }))
                      .isTrue();
                  assertThat(allowMainExit.await(5, SECONDS)).isTrue();
                  // Non-retaining unstarted discard: enqueuing a turn right before V_last exits
                  // with no suspension point after enqueue lets the tree terminate immediately and
                  // discards the unstarted turn.
                  assertThat(h.tryExecuteOnTaskScheduler(() -> postExitTurnRan.set(true))).isTrue();
                  return null;
                });
      } finally {
        ctxOp.local.remove();
      }

      assertThat(secondTurnRan.await(5, SECONDS)).isTrue();
      assertThat(propagatedFromTurn1.get()).isNotNull();
      assertThat(propagatedFromTurn1.get()).hasMessageThat().isEqualTo("turn1 boom");
      assertThat(secondTurnSawInterrupted.get()).isFalse();
      assertThat(secondTurnCtx.get()).isNull();

      // Active-tree backingExecutor rejection propagates synchronously out of
      // tryExecuteOnTaskScheduler ([INTEROP-SPI-PAIRED-1]).
      var _ = pool.submit(() -> {}).get(5, SECONDS);
      rejectBackingOnce.set(true);
      RejectedExecutionException thrown =
          assertThrows(
              RejectedExecutionException.class,
              () -> handleRef.get().tryExecuteOnTaskScheduler(() -> {}));
      assertThat(thrown).isSameInstanceAs(backingReject);

      allowMainExit.countDown();
      main.get(5, SECONDS);
      assertThat(main.awaitTermination(Duration.ofSeconds(5))).isTrue();
      assertThat(postExitTurnRan.get()).isFalse();
      // Only Main's scopeCreate + scopeOpen + scopeClose = 3 events; callback turns emit 0 events.
      assertThat(eventCounter.total.get()).isEqualTo(3);

      int submissionsAtTermination = backingSubmissions.get();
      // Post-Terminated attempts must return false and NEVER submit to backing executor.
      assertThat(handleRef.get().tryExecuteOnTaskScheduler(() -> {})).isFalse();
      assertThat(backingSubmissions.get()).isEqualTo(submissionsAtTermination);
    } finally {
      allowMainExit.countDown();
      cancelAndAwaitQuietly(main);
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

    // In-scope: null argument still throws NPE BEFORE scope check; zero-arg rejects BEFORE
    // defaultEnvironment() resolution; non-null rejects BEFORE consulting findAmbientExecutionTree.
    Strands.concurrent(
            envWithAmbient,
            () -> {
              ExecutionTreeHandle h = StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow();
              boundHandle.set(h);
              assertThrows(
                  NullPointerException.class, () -> StrandsInterop.ambientExecutionTree(null));
              IllegalStateException zeroArgEx =
                  assertThrows(IllegalStateException.class, StrandsInterop::ambientExecutionTree);
              assertThat(zeroArgEx).hasMessageThat().contains("ambientExecutionTree()");
              IllegalStateException oneArgEx =
                  assertThrows(
                      IllegalStateException.class,
                      () -> StrandsInterop.ambientExecutionTree(envWithAmbient));
              assertThat(oneArgEx).hasMessageThat().contains("ambientExecutionTree(Environment)");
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
  public void companionAttachment_precedenceAndClaiming() throws Exception {
    // Out-of-Scope currentAttachment() throws IllegalStateException!
    assertThrows(IllegalStateException.class, StrandsInterop::currentAttachment);
    // Clearing when unclaimed is a no-op.
    StrandsInterop.registerDefaultAttachmentFactory("any-unclaimed-fw", null);

    // Mode 2 validation: null / empty / blank frameworkId rejected for both register and clear.
    assertThrows(
        NullPointerException.class,
        () -> StrandsInterop.registerDefaultAttachmentFactory(null, _ -> null));
    assertThrows(
        NullPointerException.class,
        () -> StrandsInterop.registerDefaultAttachmentFactory(null, null));
    assertThrows(
        IllegalArgumentException.class,
        () -> StrandsInterop.registerDefaultAttachmentFactory("", _ -> null));
    assertThrows(
        IllegalArgumentException.class,
        () -> StrandsInterop.registerDefaultAttachmentFactory("   ", _ -> null));
    assertThrows(
        IllegalArgumentException.class,
        () -> StrandsInterop.registerDefaultAttachmentFactory("   ", null));

    // Register Mode 2 default factory
    Attachment defaultAtt = () -> {};
    StrandsInterop.registerDefaultAttachmentFactory(TEST_FRAMEWORK_ID, _ -> defaultAtt);

    // Distinct frameworkId rejected while claimed (both register and clear) with exact message.
    IllegalStateException registerConflict =
        assertThrows(
            IllegalStateException.class,
            () -> StrandsInterop.registerDefaultAttachmentFactory("other-fw", _ -> defaultAtt));
    assertThat(registerConflict).hasMessageThat().contains("register for");
    assertThat(registerConflict).hasMessageThat().contains(TEST_FRAMEWORK_ID);
    IllegalStateException clearConflict =
        assertThrows(
            IllegalStateException.class,
            () -> StrandsInterop.registerDefaultAttachmentFactory("other-fw", null));
    assertThat(clearConflict).hasMessageThat().contains("clear using");
    assertThat(clearConflict).hasMessageThat().contains(TEST_FRAMEWORK_ID);

    // New tree sees Mode 2 attachment; replacing or clearing Mode 2 applies strictly to newly
    // started trees and never mutates already-Active trees or their peers!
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

      // Clearing under the claiming frameworkId while activeTree is open also affects new trees
      // only and never disturbs activeTree or its peer!
      StrandsInterop.registerDefaultAttachmentFactory(TEST_FRAMEWORK_ID, null);
      assertThat(Strands.concurrent(StrandsInterop::currentAttachment).get(5, SECONDS)).isNull();

      allowActiveTreeExit.countDown();
      assertThat(activeTree.get(5, SECONDS)).isSameInstanceAs(defaultAtt);
      assertThat(peerSeenAtt.get()).isSameInstanceAs(defaultAtt);
    } finally {
      allowActiveTreeExit.countDown();
      cancelAndAwaitQuietly(activeTree);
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
    ThreadLocalContextOp ctxOp = new ThreadLocalContextOp();
    RecordingUeh ueh = new RecordingUeh();
    Attachment att = () -> {};
    Environment env =
        StrandsInterop.withAttachmentFactory(ueh.overlay(envWithContextOp(ctxOp)), _ -> att);

    CountDownLatch sliceParked = new CountDownLatch(1);
    AtomicBoolean finallyVerified = new AtomicBoolean(false);

    Strands.concurrent(
            env,
            () -> {
              Strand<Integer> completedVisible = Strands.async(() -> 55);
              assertThat(completedVisible.await()).isEqualTo(55);
              ScopeHandle handle = StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
              assertThat(ctxOp.captureCurrentCalls.get()).isEqualTo(1);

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
                          assertThat(ctxOp.captureCurrentCalls.get()).isEqualTo(1);
                          assertThat(handle.tryAsync(() -> 1)).isEmpty();
                          assertThat(handle.tryDispatch(() -> {})).isFalse();
                          // Out-of-scope-only ambient lookup also rejects inside Shutting Down.
                          assertThrows(
                              NullPointerException.class,
                              () -> StrandsInterop.ambientExecutionTree(null));
                          IllegalStateException zeroArgEx =
                              assertThrows(
                                  IllegalStateException.class,
                                  StrandsInterop::ambientExecutionTree);
                          assertThat(zeroArgEx).hasMessageThat().contains("ambientExecutionTree()");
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

    assertThat(ueh.causes).isEmpty();
    assertThat(finallyVerified.get()).isTrue();
  }

  @Test
  @SuppressWarnings("Finally") // Intentionally throws from finally to simulate Stage-4 restore IE.
  public void
      scopeHandle_tryDispatchDuringShutdown_stage3FailureAndStage4Interrupt_absorbsInterrupt()
          throws Exception {
    IllegalStateException bodyBoom = new IllegalStateException("slice-body-boom");
    InterruptedException restoreIe = new InterruptedException("stage4-restore-ie");
    RecordingUeh ueh = new RecordingUeh();
    Environment env =
        ueh.overlay(
            envWithContextOp(
                new ContextPropagationOperator() {
                  @Override
                  public Runnable apply(Runnable runnable) {
                    return runnable;
                  }

                  @Override
                  public ContextPropagationOperator captureCurrent() {
                    return r ->
                        () -> {
                          try {
                            r.run();
                          } finally {
                            throw Exceptions.sneakyThrow(restoreIe);
                          }
                        };
                  }
                }));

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
    assertThat(ueh.sources).containsExactly(UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE);
    assertThat(ueh.causes).containsExactly(bodyBoom);
    assertThat(bodyBoom.getSuppressed()).isEmpty();
  }

  @Test
  public void scopeHandle_tryAsyncUniformlyUndelivered_escalatesCleanupFailureAfterFutureCancelled()
      throws Exception {
    IOException cleanupBoom = new IOException("tryAsync unwinding boom");
    RecordingUeh ueh = new RecordingUeh();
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
            ueh.overlay(),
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
    assertThat(ueh.sources)
        .containsExactly(UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE);
    assertThat(ueh.causes).containsExactly(cleanupBoom);
  }

  @Test
  public void scopeHandle_tryAsyncRacingWithScopeExit_neverDeadlocksOrLeaksEvents()
      throws Exception {
    CountingEventListener eventCounter = new CountingEventListener();
    RecordingUeh ueh = new RecordingUeh();
    Environment env =
        Environment.configureOverlay().eventListener(eventCounter).overlay(ueh.overlay());

    ExecutorService callers = Executors.newFixedThreadPool(4);
    AtomicInteger refusedCount = new AtomicInteger();
    AtomicBoolean postExitViolation = new AtomicBoolean(false);
    StrandsFuture<Void> root = null;
    try {
      root =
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
              });
      root.get(15, SECONDS);
    } finally {
      cancelAndAwaitQuietly(root);
      callers.shutdownNow();
      assertThat(callers.awaitTermination(5, SECONDS)).isTrue();
    }

    assertThat(postExitViolation.get()).isFalse();
    assertThat(ueh.causes).isEmpty();
    assertThat(eventCounter.strandCreates.get()).isGreaterThan(0);
    assertThat(refusedCount.get()).isGreaterThan(0);
    assertThat(eventCounter.strandCompletes.get()).isEqualTo(eventCounter.strandCreates.get());
    assertThat(eventCounter.strandStarts.get()).isAtMost(eventCounter.strandCreates.get());
  }

  @Test
  public void
      executionTreeHandle_externalSubmissionsRacingWithActiveVtsAndTermination_neverDeadlocks()
          throws Exception {
    ExecutorService callers = Executors.newFixedThreadPool(4);
    AtomicInteger acceptedTurns = new AtomicInteger();
    AtomicInteger executedTurns = new AtomicInteger();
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
        CountDownLatch firstTurnExecuted = new CountDownLatch(1);
        List<Future<?>> externalTasks = new ArrayList<>(4);
        StrandsFuture<String> main = null;

        try {
          main =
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
                  assertThat(firstTurnExecuted.await(5, SECONDS)).isTrue();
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
                            executedTurns.incrementAndGet();
                            firstTurnExecuted.countDown();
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
          firstTurnExecuted.countDown();
          cancelAndAwaitQuietly(main);
          for (Future<?> f : externalTasks) {
            f.cancel(true);
          }
        }
      }
    } finally {
      callers.shutdownNow();
      assertThat(callers.awaitTermination(5, SECONDS)).isTrue();
    }
    assertThat(permitViolation.get()).isFalse();
    assertThat(turnInScopeViolation.get()).isFalse();
    assertThat(acceptedTurns.get()).isGreaterThan(0);
    assertThat(executedTurns.get()).isGreaterThan(0);
  }

  // Conformance: [INTEROP-SPI-ATTACH-1] [CORE-FAIL-4]
  @Test
  public void initialLaunchFailureRollback_interruptedAttachmentClose_restoresInterruptStatus() {
    RecordingUeh ueh = new RecordingUeh();
    IllegalStateException captureBoom = new IllegalStateException("capture-boom");
    InterruptedException closeInterrupted = new InterruptedException("close-interrupted");
    Environment ieCloseEnv =
        StrandsInterop.withAttachmentFactory(
            ueh.overlay(
                envWithContextOp(r -> {
                  throw captureBoom;
                })),
            _ ->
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
      assertThat(ueh.causes).isEmpty();
    } finally {
      var _ = Thread.interrupted();
    }

    // Normal non-throwing close on rollback also preserves pre-existing caller interrupt status.
    IllegalStateException captureBoom2 = new IllegalStateException("capture-boom-2");
    AtomicInteger normalCloseCount = new AtomicInteger();
    Environment normalCloseEnv =
        StrandsInterop.withAttachmentFactory(
            ueh.overlay(
                envWithContextOp(r -> {
                  throw captureBoom2;
                })),
            _ ->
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
      assertThat(ueh.causes).isEmpty();
    } finally {
      var _ = Thread.interrupted();
    }
  }

  // Conformance: [INTEROP-SPI-ATTACH-1]
  @Test
  public void attachmentFactory_preLaunchHandleEscape_refusedBeforeCommitAndTerminatedOnThrow()
      throws Exception {
    AtomicReference<ExecutionTreeHandle> escapedHandle = new AtomicReference<>();
    AtomicReference<ExecutionContext> escapedCtx = new AtomicReference<>();
    AtomicInteger applyCalls = new AtomicInteger();
    CountingEventListener events = new CountingEventListener();
    IllegalStateException createBoom = new IllegalStateException("create-boom");

    Environment env =
        StrandsInterop.withAttachmentFactory(
            Environment.configureOverlay()
                .eventListener(events)
                .overlay(
                    envWithContextOp(r -> {
                      applyCalls.incrementAndGet();
                      return r;
                    })),
            treeHandle -> {
              escapedHandle.set(treeHandle);
              escapedCtx.set(requireNonNull(treeHandle.context()));
              assertExternalPreLaunchRefused(treeHandle);
              throw createBoom;
            });

    IllegalStateException thrown =
        assertThrows(IllegalStateException.class, () -> Strands.concurrent(env, () -> "never"));
    assertThat(thrown).isSameInstanceAs(createBoom);
    assertThat(applyCalls.get()).isEqualTo(0);
    assertThat(events.scopeCreates.get()).isEqualTo(0);

    // Escaped handle AND underlying SequentialExecutor must be permanently Terminated & detached:
    ExecutionTreeHandle handle = escapedHandle.get();
    assertThat(handle).isNotNull();
    assertThat(handle.context()).isNull();
    assertThat(handle.tryRunIndependentTopLevelScope(() -> "zombie")).isEmpty();
    assertThat(handle.tryExecuteOnTaskScheduler(() -> {})).isFalse();
    SequentialExecutor exec = requireNonNull(escapedCtx.get()).sequentialExecutor();
    IllegalStateException alreadyTerm =
        assertThrows(IllegalStateException.class, () -> exec.terminateFromRollback(() -> {}));
    assertThat(alreadyTerm).hasMessageThat().contains("already terminated");
  }

  @Test
  public void tryRunIndependentTopLevelScope_captureRacesWithTreeTermination_discardsAndRefuses()
      throws Exception {
    // 1. Non-throwing discard: invokes discard(wrapped) once with exact wrapped runnable and
    // returns Optional.empty() (Conditional Submission Refusal).
    runCaptureRacingWithTermination(/* discardBoom= */ null);

    // 2. Throwing op.discard() during capture-vs-termination refusal propagates synchronously.
    runCaptureRacingWithTermination(new IllegalStateException("discard-boom"));
  }

  @Test
  public void scopeHandle_bridgeStrandToFuture_lostFailuresToDirectCancel_escalatesOnceAndScrubs()
      throws Exception {
    RecordingUeh ueh = new RecordingUeh();
    IOException domainBoom = new IOException("domain-failure-lost-to-cancel");
    IOException nestedCleanupBoom = new IOException("nested-cleanup-boom");

    Strands.concurrent(
            ueh.overlay(),
            () -> {
              Scope current = Scope.current();
              // Case A: plain IOException lost to direct cancel escalates synchronously once
              // before markTerminated().
              runLostToCancelBridge(
                  current,
                  () -> {
                    throw domainBoom;
                  },
                  ueh,
                  /* expectedEscalationsAtTerm= */ 1);

              // Case B: IE1 -> suppressed IE2 -> suppressed nestedCleanupBoom + duplicate wrapped
              // FailedTaskException(nestedCleanupBoom) lost to direct cancel -> single escalation
              // before markTerminated() with clean interrupt status on termination listener.
              runLostToCancelBridge(
                  current,
                  () -> {
                    InterruptedException ie1 = new InterruptedException("ie-outer");
                    InterruptedException ie2 = new InterruptedException("ie-inner");
                    ie2.addSuppressed(nestedCleanupBoom);
                    ie1.addSuppressed(ie2);
                    ie1.addSuppressed(new FailedTaskException(nestedCleanupBoom));
                    throw ie1;
                  },
                  ueh,
                  /* expectedEscalationsAtTerm= */ 2);
              assertThat(nestedCleanupBoom.getSuppressed()).isEmpty();

              // Case C: bare InterruptedException lost to direct cancel -> absorbed, 0 new
              // escalations, clean interrupt status on termination listener.
              runLostToCancelBridge(
                  current,
                  () -> {
                    throw new InterruptedException("bare-ie");
                  },
                  ueh,
                  /* expectedEscalationsAtTerm= */ 2);
              return null;
            })
        .get(5, SECONDS);

    assertThat(ueh.sawInterrupted.get()).isFalse();
    assertThat(ueh.sources)
        .containsExactly(
            UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
            UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE);
    assertThat(ueh.causes).containsExactly(domainBoom, nestedCleanupBoom).inOrder();
  }

  @Test
  public void scopeHandle_tryAsync_nonCancelledFailureAndCancelAndDiscardOnScopeExit()
      throws Exception {
    IOException domainBoom = new IOException("direct-tryAsync-failure");
    IOException uncancelledBoom = new IOException("uncancelled-tryAsync-failure");
    RecordingUeh ueh = new RecordingUeh();

    CountDownLatch blockedStarted = new CountDownLatch(1);
    CountDownLatch blockedInterrupted = new CountDownLatch(1);
    AtomicReference<StrandsFuture<String>> uncancelledFailedRef = new AtomicReference<>();

    String result =
        Strands.concurrent(
                ueh.overlay(),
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
    assertThat(ueh.causes).isEmpty();
  }

  @Test
  public void scopeHandle_bridgeStrandToFuture_scrubsAsyncVtInterruptAndPreservesInlineInterrupt()
      throws Exception {
    AtomicBoolean cancelListenerSawInterrupted = new AtomicBoolean(true);
    AtomicBoolean ieCompletionListenerSawInterrupted = new AtomicBoolean(true);
    AtomicBoolean ieTerminationListenerSawInterrupted = new AtomicBoolean(true);
    AtomicBoolean okCompletionListenerSawInterrupted = new AtomicBoolean(true);
    AtomicBoolean okTerminationListenerSawInterrupted = new AtomicBoolean(true);
    AtomicReference<@Nullable Thread> parentThreadRef = new AtomicReference<>();
    AtomicReference<@Nullable Thread> ieListenerThreadRef = new AtomicReference<>();
    AtomicReference<@Nullable Thread> okListenerThreadRef = new AtomicReference<>();
    CountDownLatch childStarted = new CountDownLatch(1);
    CountDownLatch ieListenersWired = new CountDownLatch(1);
    CountDownLatch okListenersWired = new CountDownLatch(1);
    CountDownLatch listenersDone = new CountDownLatch(5);

    Strands.concurrent(() -> {
          parentThreadRef.set(Thread.currentThread());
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
          // directExecutor completion and termination listeners must run on child VT with
          // isInterrupted() == false.
          StrandsFuture<String> ieFuture =
              handle
                  .<String>tryAsync(() -> {
                    assertThat(ieListenersWired.await(5, SECONDS)).isTrue();
                    throw new InterruptedException("body-ie");
                  })
                  .orElseThrow();
          ieFuture.addListener(
              () -> {
                ieListenerThreadRef.set(Thread.currentThread());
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
          ieListenersWired.countDown();
          assertThat(ieFuture.awaitTermination(Duration.ofSeconds(5))).isTrue();

          // 3. Child returning SUCCEEDED with self-interrupted VT must still scrub interrupt bit
          // before directExecutor completion & termination listeners run (StrandsInterop:100-108).
          StrandsFuture<String> okInterruptedFuture =
              handle
                  .tryAsync(() -> {
                    assertThat(okListenersWired.await(5, SECONDS)).isTrue();
                    Thread.currentThread().interrupt();
                    return "ok-after-interrupt";
                  })
                  .orElseThrow();
          okInterruptedFuture.addListener(
              () -> {
                okListenerThreadRef.set(Thread.currentThread());
                okCompletionListenerSawInterrupted.set(Thread.currentThread().isInterrupted());
                listenersDone.countDown();
              },
              MoreExecutors.directExecutor());
          okInterruptedFuture.addTerminationListener(
              () -> {
                okTerminationListenerSawInterrupted.set(Thread.currentThread().isInterrupted());
                listenersDone.countDown();
              },
              MoreExecutors.directExecutor());
          okListenersWired.countDown();
          assertThat(okInterruptedFuture.get(5, SECONDS)).isEqualTo("ok-after-interrupt");
          assertThat(okInterruptedFuture.awaitTermination(Duration.ofSeconds(5))).isTrue();

          // 4. Inline already-terminal fast path (registerListener == null) preserves the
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
    assertThat(ieListenerThreadRef.get()).isNotNull();
    assertThat(ieListenerThreadRef.get()).isNotSameInstanceAs(parentThreadRef.get());
    assertThat(okListenerThreadRef.get()).isNotNull();
    assertThat(okListenerThreadRef.get()).isNotSameInstanceAs(parentThreadRef.get());
    assertThat(cancelListenerSawInterrupted.get()).isFalse();
    assertThat(ieCompletionListenerSawInterrupted.get()).isFalse();
    assertThat(ieTerminationListenerSawInterrupted.get()).isFalse();
    assertThat(okCompletionListenerSawInterrupted.get()).isFalse();
    assertThat(okTerminationListenerSawInterrupted.get()).isFalse();
  }

  // Conformance: [CORE-SCOPE-7] / [INTEROP-SPI-SCOPE-1]
  @Test
  public void scopeHandle_tryAsync_scopeCloseDuringStage5DirectExecutorListener_noLateInterrupt()
      throws Exception {
    CountDownLatch listenerRegistered = new CountDownLatch(1);
    Stage5InterruptProbe probe = new Stage5InterruptProbe();
    InterruptCanary canary = new InterruptCanary();
    AtomicReference<Thread> parentThreadRef = new AtomicReference<>();

    StrandsFuture<String> root =
        Strands.concurrent(() -> {
          parentThreadRef.set(Thread.currentThread());
          ScopeHandle handle = StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
          canary.dispatch(handle);

          StrandsFuture<String> child =
              handle
                  .tryAsync(() -> {
                    assertThat(listenerRegistered.await(5, SECONDS)).isTrue();
                    return "child-ok";
                  })
                  .orElseThrow();
          child.addListener(probe::runStage5, MoreExecutors.directExecutor());
          listenerRegistered.countDown();

          assertThat(canary.running.await(5, SECONDS)).isTrue();
          assertThat(probe.entered.await(5, SECONDS)).isTrue();
          return "scope-done";
        });

    boolean completed = false;
    try {
      assertThat(canary.interruptedByFlock.await(5, SECONDS)).isTrue();
      assertThat(root.isDone()).isFalse();
      assertThat(probe.finished.get()).isFalse();
      probe.allowFinish.countDown();
      assertThat(root.get(5, SECONDS)).isEqualTo("scope-done");
      assertThat(root.awaitTermination(Duration.ofSeconds(5))).isTrue();
      completed = true;
    } finally {
      listenerRegistered.countDown();
      probe.allowFinish.countDown();
      canary.release.countDown();
      if (!completed) {
        cancelAndAwaitQuietly(root);
      }
    }

    probe.assertCleanVirtualThreadDifferentFrom(parentThreadRef.get());
  }

  // Conformance: [CORE-SCOPE-7] / [CORE-FAIL-4] / [INTEROP-SPI-SCOPE-1]
  @Test
  public void scopeHandle_tryDispatch_scopeCloseDuringStage5Ueh_noLateInterrupt() throws Exception {
    Stage5InterruptProbe probe = new Stage5InterruptProbe();
    InterruptCanary canary = new InterruptCanary();
    AtomicInteger uehCalls = new AtomicInteger(0);
    AtomicReference<Thread> parentThreadRef = new AtomicReference<>();
    RecordingUeh ueh =
        new RecordingUeh((source, cause) -> {
          uehCalls.incrementAndGet();
          probe.runStage5();
        });
    RuntimeException sliceBoom = new RuntimeException("dispatch-stage5-boom");

    StrandsFuture<String> root =
        Strands.concurrent(
            ueh.overlay(),
            () -> {
              parentThreadRef.set(Thread.currentThread());
              ScopeHandle handle = StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
              canary.dispatch(handle);
              assertThat(
                      handle.tryDispatch(() -> {
                        throw sliceBoom;
                      }))
                  .isTrue();

              assertThat(canary.running.await(5, SECONDS)).isTrue();
              assertThat(probe.entered.await(5, SECONDS)).isTrue();
              return "scope-done";
            });

    boolean completed = false;
    try {
      assertThat(canary.interruptedByFlock.await(5, SECONDS)).isTrue();
      assertThat(root.isDone()).isFalse();
      assertThat(probe.finished.get()).isFalse();
      probe.allowFinish.countDown();
      assertThat(root.get(5, SECONDS)).isEqualTo("scope-done");
      assertThat(root.awaitTermination(Duration.ofSeconds(5))).isTrue();
      completed = true;
    } finally {
      probe.allowFinish.countDown();
      canary.release.countDown();
      if (!completed) {
        cancelAndAwaitQuietly(root);
      }
    }

    probe.assertCleanVirtualThreadDifferentFrom(parentThreadRef.get());
    assertThat(uehCalls.get()).isEqualTo(1);
    assertThat(ueh.sources).containsExactly(UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE);
    assertThat(ueh.causes).containsExactly(sliceBoom);
  }

  // Conformance: [CORE-SCOPE-7] / [ENV-OBS-1]
  @Test
  public void topLevelScopeRun_cancelDuringStage5ScopeCloseEvent_doesNotInterruptScopeClose()
      throws Exception {
    Stage5InterruptProbe probe = new Stage5InterruptProbe();
    EventListener listener =
        new EventListener() {
          @Override
          public void scopeClose(long runtimeNanos) {
            probe.runStage5();
          }
        };
    Environment env =
        Environment.configureOverlay()
            .eventListener(listener)
            .overlay(Environment.defaultEnvironment());

    StrandsFuture<String> root = Strands.concurrent(env, () -> "ok");
    boolean completed = false;
    try {
      assertThat(probe.entered.await(5, SECONDS)).isTrue();
      // Cancel the root future while the root VT is unmounted inside Stage 5 scopeClose().
      // TopLevelScopeRun must have sealed root VT interrupts before fireScopeCloseEvent().
      assertThat(root.cancel(true)).isTrue();
      probe.allowFinish.countDown();
      assertThat(root.awaitTermination(Duration.ofSeconds(5))).isTrue();
      completed = true;
    } finally {
      probe.allowFinish.countDown();
      if (!completed) {
        cancelAndAwaitQuietly(root);
      }
    }

    probe.assertCleanNoInterrupt();
  }

  @Test
  public void scopeHandle_tryAsync_synchronousLaunchFailure_zeroLeakAndHandleReusable()
      throws Exception {
    AtomicBoolean failApply = new AtomicBoolean(false);
    AtomicBoolean returnNullApply = new AtomicBoolean(false);
    AtomicBoolean rejectBacking = new AtomicBoolean(false);
    AtomicInteger discardCalls = new AtomicInteger();
    CountingEventListener eventCounter = new CountingEventListener();
    ExecutorService pool = Executors.newSingleThreadExecutor();
    StrandsFuture<String> main = null;
    try {
      Environment env =
          Environment.configureOverlay()
              .eventListener(eventCounter)
              .backingExecutor(cmd -> {
                if (rejectBacking.get()) {
                  throw new RejectedExecutionException("reject-tryAsync");
                }
                pool.execute(cmd);
              })
              .overlay(
                  envWithContextOp(
                      new ContextPropagationOperator() {
                        @Override
                        public Runnable apply(Runnable runnable) {
                          return runnable;
                        }

                        @Override
                        public ContextPropagationOperator captureCurrent() {
                          return new ContextPropagationOperator() {
                            @Override
                            @SuppressWarnings("nullness") // Deliberately testing null return.
                            public Runnable apply(Runnable r) {
                              if (returnNullApply.get()) {
                                return null;
                              }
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
                      }));

      CountDownLatch mainReady = new CountDownLatch(1);
      CountDownLatch allowMainExit = new CountDownLatch(1);
      AtomicReference<Scope> scopeRef = new AtomicReference<>();
      AtomicReference<ScopeHandle> handleRef = new AtomicReference<>();
      try {
        main =
            Strands.concurrent(
                env,
                () -> {
                  scopeRef.set(Scope.current());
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

        // 1a. Snapshot apply() returning null -> synchronous NPE, 0 events, 0 discards, 0 leaks.
        returnNullApply.set(true);
        assertThrows(NullPointerException.class, () -> handle.tryAsync(() -> "null-apply"));
        returnNullApply.set(false);
        assertThat(eventCounter.strandCreates.get()).isEqualTo(0);
        assertThat(scopeRef.get().trackedOwnedStrandCount()).isEqualTo(0);

        // 1b. Snapshot apply() throws -> synchronous reject, 0 events, 0 discards, 0 leaks.
        failApply.set(true);
        IllegalStateException applyEx =
            assertThrows(IllegalStateException.class, () -> handle.tryAsync(() -> "a"));
        assertThat(applyEx).hasMessageThat().isEqualTo("snapshot-apply-boom");
        failApply.set(false);
        assertThat(eventCounter.strandCreates.get()).isEqualTo(0);
        assertThat(scopeRef.get().trackedOwnedStrandCount()).isEqualTo(0);

        // 2. External thread submits while Main is parked (SequentialExecutor idle) -> backing
        // executor throws synchronously -> 0 events, 0 discards, 0 leaks.
        rejectBacking.set(true);
        RejectedExecutionException backingEx =
            assertThrows(RejectedExecutionException.class, () -> handle.tryAsync(() -> "b"));
        assertThat(backingEx).hasMessageThat().isEqualTo("reject-tryAsync");
        rejectBacking.set(false);
        assertThat(eventCounter.strandCreates.get()).isEqualTo(0);
        assertThat(scopeRef.get().trackedOwnedStrandCount()).isEqualTo(0);

        // 3. ScopeHandle remains reusable after failed launches.
        String ok = handle.tryAsync(() -> "recovered").orElseThrow().get(5, SECONDS);
        assertThat(ok).isEqualTo("recovered");
        allowMainExit.countDown();
        assertThat(main.get(5, SECONDS)).isEqualTo("main-done");
      } finally {
        allowMainExit.countDown();
        cancelAndAwaitQuietly(main);
      }
      assertThat(eventCounter.strandCreates.get()).isEqualTo(1);
      assertThat(eventCounter.strandCompletes.get()).isEqualTo(1);
      assertThat(discardCalls.get()).isEqualTo(0);
    } finally {
      pool.shutdownNow();
      assertThat(pool.awaitTermination(5, SECONDS)).isTrue();
    }
  }

  @Test
  public void scopeHandle_tryCaptureOpenScopeHandle_rejectsNullAndPropagatesThrowingSnapshot()
      throws Exception {
    Environment nullSnapshotEnv =
        envWithContextOp(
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

    Strands.concurrent(
            nullSnapshotEnv,
            () -> {
              assertThrows(NullPointerException.class, StrandsInterop::tryCaptureOpenScopeHandle);
              return null;
            })
        .get(5, SECONDS);

    IllegalStateException captureBoom = new IllegalStateException("captureCurrent-boom");
    Environment throwingCaptureEnv =
        envWithContextOp(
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
  }

  @Test
  public void
      tryRunIndependentTopLevelScope_launchFailureRollback_survivesNToNMinus1AndTerminates1To0()
          throws Exception {
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      // Part 1: 2 -> 1 rollback (Main still active when peer's backingExecutor rejects),
      // including throwing op.discard() suppressed onto launchFailure without skipping decrement.
      CountingEventListener eventCounter1 = new CountingEventListener();
      AtomicInteger discardCalls = new AtomicInteger();
      AtomicBoolean rejectNext = new AtomicBoolean(false);
      IllegalStateException discardBoom1 = new IllegalStateException("peer-2-to-1-discard-boom");
      Environment env1 =
          Environment.configureOverlay()
              .eventListener(eventCounter1)
              .backingExecutor(cmd -> {
                if (rejectNext.compareAndSet(true, false)) {
                  throw new RejectedExecutionException("reject-peer-2-to-1");
                }
                pool.execute(cmd);
              })
              .overlay(
                  envWithContextOp(
                      new ContextPropagationOperator() {
                        @Override
                        public Runnable apply(Runnable runnable) {
                          return runnable;
                        }

                        @Override
                        public void discard(Runnable wrapped) {
                          discardCalls.incrementAndGet();
                          throw discardBoom1;
                        }
                      }));

      AtomicReference<ExecutionTreeHandle> handle1Ref = new AtomicReference<>();
      CountDownLatch main1Ready = new CountDownLatch(1);
      CountDownLatch allowMain1Exit = new CountDownLatch(1);
      StrandsFuture<String> main1 = null;
      try {
        main1 =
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
        // executor rejects synchronously -> 2 -> 1 rollback with suppressed discardBoom1.
        rejectNext.set(true);
        RejectedExecutionException peerReject =
            assertThrows(
                RejectedExecutionException.class,
                () -> h1.tryRunIndependentTopLevelScope(() -> "x"));
        assertThat(peerReject).hasMessageThat().isEqualTo("reject-peer-2-to-1");
        assertThat(peerReject.getSuppressed()).asList().containsExactly(discardBoom1);
        String peerRes =
            h1.tryRunIndependentTopLevelScope(() -> "peer-after-rollback")
                .orElseThrow()
                .get(5, SECONDS);
        assertThat(peerRes).isEqualTo("peer-after-rollback");
        allowMain1Exit.countDown();
        assertThat(main1.get(5, SECONDS)).isEqualTo("main1-done");
      } finally {
        allowMain1Exit.countDown();
        cancelAndAwaitQuietly(main1);
      }
      assertThat(discardCalls.get()).isEqualTo(1);
      // 1 Main + 1 successful peer = 2 scopeCreate events (failed peer emitted 0).
      assertThat(eventCounter1.scopeCreates.get()).isEqualTo(2);
      assertThat(handle1Ref.get().tryRunIndependentTopLevelScope(() -> "post-term")).isEmpty();

      // Part 2: 1 -> 0 rollback from an external thread when Main exits after external thread
      // registers activeTopLevelScopes (1 -> 2) and before vt.start() hits backing rejection,
      // with throwing op.discard() still driving activeTopLevelScopes 1 -> 0 and termination.
      CountingEventListener eventCounter2 = new CountingEventListener();
      AtomicInteger peerDiscardCalls = new AtomicInteger();
      AtomicInteger peerAttachmentCloses = new AtomicInteger();
      AtomicBoolean rejectPeerSubmission = new AtomicBoolean(false);
      IllegalStateException discardBoom2 = new IllegalStateException("peer-1-to-0-discard-boom");
      InterruptedException inlineCloseIe = new InterruptedException("inline-rollback-close-ie");
      RecordingUeh ueh2 = new RecordingUeh();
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
              .eventListener(eventCounter2)
              .backingExecutor(rejectableBacking)
              .overlay(
                  ueh2.overlay(
                      StrandsInterop.withAttachmentFactory(
                          envWithContextOp(
                              new ContextPropagationOperator() {
                                @Override
                                public Runnable apply(Runnable runnable) {
                                  return runnable;
                                }

                                @Override
                                public void discard(Runnable wrapped) {
                                  peerDiscardCalls.incrementAndGet();
                                  throw discardBoom2;
                                }
                              }),
                          _ ->
                              () -> {
                                peerAttachmentCloses.incrementAndGet();
                                throw inlineCloseIe;
                              })));

      Thread external = null;
      StrandsFuture<String> main = null;
      try {
        main =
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
        AtomicBoolean extInterruptedAfterThrow = new AtomicBoolean(false);
        external =
            Thread.ofPlatform()
                .daemon(true)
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
                    extInterruptedAfterThrow.set(Thread.currentThread().isInterrupted());
                    closesSeenAtCatch.set(peerAttachmentCloses.get());
                    extError.set(t);
                  } finally {
                    var _ = Thread.interrupted();
                  }
                });

        assertThat(registered.await(5, SECONDS)).isTrue();
        // Main finishes (activeTopLevelScopes 2 -> 1); tree remains Active and attachment NOT
        // closed yet! Drain pool so SequentialExecutor is guaranteed idle before peer vt.start.
        allowMainExit.countDown();
        assertThat(main.get(5, SECONDS)).isEqualTo("main-done");
        var _ = pool.submit(() -> {}).get(5, SECONDS);
        assertThat(peerAttachmentCloses.get()).isEqualTo(0);

        // Release external thread -> backingExecutor throws -> inline rollback 1 -> 0 closes
        // attachment synchronously before throwing, escalates inlineCloseIe via UEH (never
        // absorbed, never suppressed on launch throw), restores caller interrupt bit, attaches
        // discardBoom2 as suppressed, and terminates SequentialExecutor cleanly!
        rejectPeerSubmission.set(true);
        blockAfterRegister.countDown();
        Uninterruptibles.joinUninterruptibly(external, Duration.ofSeconds(5));
        assertThat(external.isAlive()).isFalse();
        assertThat(extError.get()).isInstanceOf(RejectedExecutionException.class);
        assertThat(extError.get()).hasMessageThat().isEqualTo("reject-peer-1-to-0");
        assertThat(extError.get().getSuppressed()).asList().containsExactly(discardBoom2);
        assertThat(extInterruptedAfterThrow.get()).isTrue();
        assertThat(closesSeenAtCatch.get()).isEqualTo(1);
        assertThat(peerAttachmentCloses.get()).isEqualTo(1);
        assertThat(ueh2.sources)
            .containsExactly(UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE);
        assertThat(ueh2.causes).containsExactly(inlineCloseIe);
        assertThat(peerDiscardCalls.get()).isEqualTo(1);
        assertThat(eventCounter2.scopeCreates.get()).isEqualTo(1);
        assertThat(handle2Ref.get().tryRunIndependentTopLevelScope(() -> "after-term")).isEmpty();
        assertThat(handle2Ref.get().tryExecuteOnTaskScheduler(() -> {})).isFalse();
        // Verify SequentialExecutor itself was terminated via terminateFromRollback (not merely
        // gated by treeClosingCheck).
        SequentialExecutor exec2 = context2Ref.get().sequentialExecutor();
        IllegalStateException alreadyTerm =
            assertThrows(IllegalStateException.class, () -> exec2.terminateFromRollback(() -> {}));
        assertThat(alreadyTerm).hasMessageThat().contains("already terminated");
      } finally {
        allowMainExit.countDown();
        blockAfterRegister.countDown();
        cancelAndAwaitQuietly(main);
        if (external != null) {
          Uninterruptibles.joinUninterruptibly(external, Duration.ofSeconds(5));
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
    AtomicBoolean returnNullApply = new AtomicBoolean(false);
    Environment env =
        envWithContextOp(
            new ContextPropagationOperator() {
              @Override
              @SuppressWarnings("nullness") // Deliberately testing null return from apply().
              public Runnable apply(Runnable runnable) {
                applyCalls.incrementAndGet();
                if (returnNullApply.get()) {
                  return null;
                }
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
              }
            });

    AtomicReference<ExecutionTreeHandle> handleRef = new AtomicReference<>();
    CountDownLatch mainReady = new CountDownLatch(1);
    CountDownLatch releaseMain = new CountDownLatch(1);
    IOException peerBoom = new IOException("isolated-peer-boom");
    StrandsFuture<String> main = null;

    try {
      ctxLocal.set("main-launcher-ctx");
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
      assertThat(cancelledPeer.isCancelled()).isTrue();

      // 3. Throwing or null-returning op.apply() rejects synchronously without mutating
      // activeTopLevelScopes (tree stays Active).
      ExecutionTreeHandle treeHandle = handleRef.get();
      returnNullApply.set(true);
      assertThrows(
          NullPointerException.class,
          () -> treeHandle.tryRunIndependentTopLevelScope(() -> "null-apply"));
      returnNullApply.set(false);

      failApply.set(true);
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
      cancelAndAwaitQuietly(main);
    }
  }

  // Conformance: [INTEROP-SPI-SCOPE-1] [CORE-SCOPE-7] [CORE-FAIL-4]
  @Test
  public void scopeHandle_tryAsync_concurrentCancelNeverLeaksInterruptOrEscalations()
      throws Exception {
    RecordingUeh ueh = new RecordingUeh();
    AtomicBoolean listenerSawInterrupted = new AtomicBoolean(false);
    AtomicInteger cancelledCount = new AtomicInteger();
    ExecutorService cancellers = Executors.newFixedThreadPool(2);
    StrandsFuture<Void> root = null;
    try {
      root =
          Strands.concurrent(
              ueh.overlay(),
              () -> {
                ScopeHandle handle = StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
                for (int i = 0; i < 400; i++) {
                  boolean allowCancelWindow = (i % 40 == 0);
                  boolean returnNormallyOnInterrupt = (i % 80 == 0);
                  CountDownLatch cancellerReady = new CountDownLatch(1);
                  CountDownLatch entered = new CountDownLatch(1);
                  CountDownLatch listenerDone = new CountDownLatch(1);
                  StrandsFuture<String> future =
                      handle
                          .tryAsync(() -> {
                            entered.countDown();
                            if (allowCancelWindow) {
                              if (returnNormallyOnInterrupt) {
                                // Unblocks deterministically on future.cancel(true) interrupt and
                                // returns normally (exercises finalizeCancelling(null, null)).
                                LockSupport.parkNanos(SECONDS.toNanos(5));
                              } else {
                                // Unblocks deterministically with InterruptedException.
                                var _ = new CountDownLatch(1).await(5, SECONDS);
                              }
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
              });
      root.get(20, SECONDS);
    } finally {
      cancelAndAwaitQuietly(root);
      cancellers.shutdownNow();
      assertThat(cancellers.awaitTermination(5, SECONDS)).isTrue();
    }
    assertThat(cancelledCount.get()).isGreaterThan(0);
    assertThat(listenerSawInterrupted.get()).isFalse();
    assertThat(ueh.causes).isEmpty();
  }

  // Conformance: [INTEROP-SPI-SCOPE-1] [CORE-FAIL-4]
  @Test
  public void scopeHandle_tryDispatch_stage5UehNeverInheritsVtInterruptOnShutdownOrOpen()
      throws Exception {
    IOException suppressedCleanupBoom = new IOException("shutdown-ie-suppressed-boom");
    IOException rethrownCleanupBoom = new IOException("shutdown-restore-interrupt-boom");
    InterruptedException openIe = new InterruptedException("open-slice-ie");

    CountDownLatch openUehRan = new CountDownLatch(1);
    RecordingUeh ueh =
        new RecordingUeh((source, cause) -> {
          if (cause == openIe) {
            openUehRan.countDown();
          }
        });

    CountDownLatch shutdownSlice1Started = new CountDownLatch(1);
    CountDownLatch shutdownSlice2Started = new CountDownLatch(1);
    CountDownLatch shutdownBareIeStarted = new CountDownLatch(1);

    Strands.concurrent(
            ueh.overlay(),
            () -> {
              ScopeHandle handle = StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
              // 1. Open scope: slice throws InterruptedException -> UEH runs with clean interrupt.
              assertThat(
                      handle.tryDispatch(() -> {
                        throw Exceptions.sneakyThrow(openIe);
                      }))
                  .isTrue();
              assertThat(openUehRan.await(5, SECONDS)).isTrue();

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

              // 4. Scope shutdown: slice unwinds with bare IE -> absorbed cleanly (0 escalations).
              assertThat(
                      handle.tryDispatch(() -> {
                        shutdownBareIeStarted.countDown();
                        try {
                          new CountDownLatch(1).await();
                        } catch (InterruptedException ie) {
                          throw Exceptions.sneakyThrow(ie);
                        }
                      }))
                  .isTrue();

              assertThat(shutdownSlice1Started.await(5, SECONDS)).isTrue();
              assertThat(shutdownSlice2Started.await(5, SECONDS)).isTrue();
              assertThat(shutdownBareIeStarted.await(5, SECONDS)).isTrue();
              return null;
            })
        .get(5, SECONDS);

    assertThat(ueh.sawInterrupted.get()).isFalse();
    assertThat(ueh.sources)
        .containsExactly(
            UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE,
            UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE,
            UnhandledSource.UNHANDLED_CONTINUATION_SLICE_FAILURE);
    assertThat(ueh.causes).containsExactly(openIe, suppressedCleanupBoom, rethrownCleanupBoom);
  }

  @Test
  public void executionTreeHandle_detachesExecutionContextOnTerminationAndRollback()
      throws Exception {
    // 1. Normal termination detaches ExecutionContext so external holders never pin it.
    AtomicReference<ExecutionTreeHandle> normalHandleRef = new AtomicReference<>();
    StrandsFuture<String> normal =
        Strands.concurrent(() -> {
          ExecutionTreeHandle handle =
              StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow();
          assertThat(handle.context()).isNotNull();
          normalHandleRef.set(handle);
          return "ok";
        });
    assertThat(normal.get(5, SECONDS)).isEqualTo("ok");
    assertThat(normal.awaitTermination(Duration.ofSeconds(5))).isTrue();
    ExecutionTreeHandle normalHandle = normalHandleRef.get();
    assertThat(normalHandle.context()).isNull();
    assertThat(normalHandle.tryRunIndependentTopLevelScope(() -> "after")).isEmpty();
    assertThat(normalHandle.tryExecuteOnTaskScheduler(() -> {})).isFalse();
    assertThrows(
        NullPointerException.class, () -> normalHandle.tryRunIndependentTopLevelScope(null));
    assertThrows(NullPointerException.class, () -> normalHandle.tryExecuteOnTaskScheduler(null));

    // 2. Initial launch rollback detaches ExecutionTreeHandle synchronously.
    RejectedExecutionException reject = new RejectedExecutionException("detach-init-reject");
    ExecutionContext initCtx =
        ExecutionContext.createForNewTree(
            Environment.configureOverlay()
                .backingExecutor(cmd -> {
                  throw reject;
                })
                .overlay(Environment.defaultEnvironment()));
    ExecutionTreeHandle initHandle = initCtx.treeHandle();
    assertThat(initHandle.context()).isSameInstanceAs(initCtx);
    RejectedExecutionException thrown =
        assertThrows(
            RejectedExecutionException.class, () -> initCtx.launchInitialTopLevelScope(() -> "x"));
    assertThat(thrown).isSameInstanceAs(reject);
    assertThat(initHandle.context()).isNull();
    assertThat(initHandle.tryRunIndependentTopLevelScope(() -> "after")).isEmpty();
    assertThat(initHandle.tryExecuteOnTaskScheduler(() -> {})).isFalse();

    // 3. Peer 1 -> 0 rollback detaches ExecutionTreeHandle synchronously.
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      AtomicBoolean rejectPeer = new AtomicBoolean(false);
      CountDownLatch mainReady = new CountDownLatch(1);
      CountDownLatch allowMainExit = new CountDownLatch(1);
      CountDownLatch registered = new CountDownLatch(1);
      CountDownLatch releasePeerHook = new CountDownLatch(1);
      AtomicReference<ExecutionContext> peerCtxRef = new AtomicReference<>();
      AtomicReference<ExecutionTreeHandle> peerHandleRef = new AtomicReference<>();
      Environment peerEnv =
          Environment.configureOverlay()
              .backingExecutor(cmd -> {
                if (rejectPeer.get()) {
                  throw new RejectedExecutionException("detach-peer-reject");
                }
                pool.execute(cmd);
              })
              .overlay(Environment.defaultEnvironment());
      StrandsFuture<String> main = null;
      Thread external = null;
      try {
        main =
            Strands.concurrent(
                peerEnv,
                () -> {
                  peerCtxRef.set(Scope.current().context());
                  peerHandleRef.set(StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow());
                  mainReady.countDown();
                  allowMainExit.await();
                  return "main-done";
                });
        assertThat(mainReady.await(5, SECONDS)).isTrue();
        AtomicReference<@Nullable Throwable> extErr = new AtomicReference<>();
        external =
            Thread.ofPlatform()
                .daemon(true)
                .start(() -> {
                  try {
                    var _ =
                        peerCtxRef
                            .get()
                            .tryStartIndependentTopLevelScope(
                                () -> "never",
                                () -> {
                                  registered.countDown();
                                  try {
                                    assertThat(releasePeerHook.await(5, SECONDS)).isTrue();
                                  } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                  }
                                });
                  } catch (Throwable t) {
                    extErr.set(t);
                  }
                });
        assertThat(registered.await(5, SECONDS)).isTrue();
        allowMainExit.countDown();
        assertThat(main.get(5, SECONDS)).isEqualTo("main-done");
        var _ = pool.submit(() -> {}).get(5, SECONDS);
        // Active count is 1 (peer launch pending); handle must still be attached.
        assertThat(peerHandleRef.get().context()).isSameInstanceAs(peerCtxRef.get());

        rejectPeer.set(true);
        releasePeerHook.countDown();
        Uninterruptibles.joinUninterruptibly(external, Duration.ofSeconds(5));
        assertThat(external.isAlive()).isFalse();
        assertThat(extErr.get()).isInstanceOf(RejectedExecutionException.class);
        assertThat(peerHandleRef.get().context()).isNull();
      } finally {
        allowMainExit.countDown();
        releasePeerHook.countDown();
        cancelAndAwaitQuietly(main);
        if (external != null) {
          Uninterruptibles.joinUninterruptibly(external, Duration.ofSeconds(5));
        }
      }
    } finally {
      pool.shutdownNow();
      assertThat(pool.awaitTermination(5, SECONDS)).isTrue();
    }
  }

  @Test
  public void topLevelScopeRun_sealRootThreadInterrupts_drainsInFlightAndPreservesInterrupt()
      throws Exception {
    ExecutionContext ctx = ExecutionContext.createForNewTree(Environment.defaultEnvironment());
    ExecutionContext.TopLevelScopeRun<String> run = ctx.new TopLevelScopeRun<>(() -> "unused");

    CountDownLatch enteredInterrupt = new CountDownLatch(1);
    CountDownLatch releaseInterrupt = new CountDownLatch(1);
    AtomicInteger interruptCalls = new AtomicInteger();
    AtomicBoolean interruptAwaitOk = new AtomicBoolean(false);
    AtomicBoolean sealSawInterrupted = new AtomicBoolean(false);
    AtomicReference<@Nullable Throwable> rootErr = new AtomicReference<>();
    AtomicReference<@Nullable Throwable> cancellerErr = new AtomicReference<>();

    // Custom platform Thread whose interrupt() pauses mid-flight to deterministically exercise
    // ROOT_INTERRUPT_IN_FLIGHT -> ROOT_INTERRUPT_SEALED_WAITING park, mid-park interrupt
    // preservation, and LockSupport.unpark() wakeup.
    final class BlockingInterruptThread extends Thread {
      BlockingInterruptThread() {
        setDaemon(true);
      }

      void interruptDirectly() {
        super.interrupt();
      }

      @Override
      public void interrupt() {
        if (Thread.currentThread() == this) {
          super.interrupt();
          return;
        }
        interruptCalls.incrementAndGet();
        enteredInterrupt.countDown();
        try {
          interruptAwaitOk.set(releaseInterrupt.await(5, SECONDS));
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        // Intentionally omit super.interrupt() here so rootThread can only wake via
        // LockSupport.unpark(vt) and can only observe sealSawInterrupted == true via
        // sealRootThreadInterrupts()'s finally restoration of interruptDirectly().
      }

      @Override
      public void run() {
        try {
          assertThat(enteredInterrupt.await(5, SECONDS)).isTrue();
          run.sealRootThreadInterrupts();
          sealSawInterrupted.set(Thread.interrupted());
        } catch (Throwable t) {
          rootErr.set(t);
        } finally {
          var _ = Thread.interrupted();
        }
      }
    }

    BlockingInterruptThread rootThread = new BlockingInterruptThread();
    Thread canceller = null;
    try {
      rootThread.start();
      canceller =
          Thread.ofPlatform()
              .daemon(true)
              .start(() -> {
                try {
                  run.interruptRootThreadIfUnsealed(rootThread);
                } catch (Throwable t) {
                  cancellerErr.set(t);
                }
              });

      assertThat(enteredInterrupt.await(5, SECONDS)).isTrue();
      // Wait for rootThread to transition IN_FLIGHT -> SEALED_WAITING and park on `run`.
      long deadline = System.nanoTime() + SECONDS.toNanos(5);
      while ((rootThread.getState() != Thread.State.WAITING
              || LockSupport.getBlocker(rootThread) != run)
          && rootThread.isAlive()
          && System.nanoTime() < deadline) {
        LockSupport.parkNanos(100_000L);
      }
      assertThat(rootErr.get()).isNull();
      assertThat(cancellerErr.get()).isNull();
      assertThat(rootThread.getState()).isEqualTo(Thread.State.WAITING);
      assertThat(LockSupport.getBlocker(rootThread)).isSameInstanceAs(run);

      // Interrupt rootThread while parked in SEALED_WAITING: sealRootThreadInterrupts() must
      // absorb the interrupt, re-park on `run` until canceller publishes ROOT_INTERRUPT_SEALED, and
      // restore the interrupt flag upon returning!
      rootThread.interruptDirectly();
      long reParkDeadline = System.nanoTime() + SECONDS.toNanos(5);
      while ((rootThread.isInterrupted()
              || rootThread.getState() != Thread.State.WAITING
              || LockSupport.getBlocker(rootThread) != run)
          && rootThread.isAlive()
          && System.nanoTime() < reParkDeadline) {
        LockSupport.parkNanos(100_000L);
      }
      assertThat(rootErr.get()).isNull();
      assertThat(rootThread.isInterrupted()).isFalse();
      assertThat(rootThread.getState()).isEqualTo(Thread.State.WAITING);
      assertThat(LockSupport.getBlocker(rootThread)).isSameInstanceAs(run);

      releaseInterrupt.countDown();
      Uninterruptibles.joinUninterruptibly(canceller, Duration.ofSeconds(5));
      Uninterruptibles.joinUninterruptibly(rootThread, Duration.ofSeconds(5));
    } finally {
      releaseInterrupt.countDown();
      if (canceller != null) {
        Uninterruptibles.joinUninterruptibly(canceller, Duration.ofSeconds(5));
      }
      Uninterruptibles.joinUninterruptibly(rootThread, Duration.ofSeconds(5));
    }

    assertThat(canceller.isAlive()).isFalse();
    assertThat(rootThread.isAlive()).isFalse();
    assertThat(cancellerErr.get()).isNull();
    assertThat(rootErr.get()).isNull();
    assertThat(interruptAwaitOk.get()).isTrue();
    assertThat(sealSawInterrupted.get()).isTrue();
    assertThat(interruptCalls.get()).isEqualTo(1);

    // Post-seal calls must be immediate no-ops without invoking interrupt() again.
    run.interruptRootThreadIfUnsealed(rootThread);
    assertThat(interruptCalls.get()).isEqualTo(1);
  }

  @Test
  public void scopeHandle_detachesBoundScopeOnFirstPostCloseRefusalAndPreservesPreconditions()
      throws Exception {
    AtomicReference<ScopeHandle> asyncHandleRef = new AtomicReference<>();
    AtomicReference<ScopeHandle> dispatchHandleRef = new AtomicReference<>();
    StrandsFuture<Void> run =
        Strands.concurrent(() -> {
          ScopeHandle h1 = StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
          ScopeHandle h2 = StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
          assertThat(h1.isDetached()).isFalse();
          assertThat(h2.isDetached()).isFalse();
          asyncHandleRef.set(h1);
          dispatchHandleRef.set(h2);
          return null;
        });
    run.get(5, SECONDS);
    assertThat(run.awaitTermination(Duration.ofSeconds(5))).isTrue();

    // 1. tryAsync post-close refusal detaches BoundScope and preserves null validation.
    ScopeHandle asyncHandle = asyncHandleRef.get();
    assertThat(asyncHandle.isDetached()).isFalse();
    assertThat(asyncHandle.tryAsync(() -> "after")).isEmpty();
    assertThat(asyncHandle.isDetached()).isTrue();
    assertThat(asyncHandle.tryAsync(() -> "after-2")).isEmpty();
    assertThat(asyncHandle.tryDispatch(() -> {})).isFalse();
    assertThrows(NullPointerException.class, () -> asyncHandle.tryAsync(null));
    assertThrows(NullPointerException.class, () -> asyncHandle.tryDispatch(null));

    // 2. tryDispatch post-close refusal detaches BoundScope and preserves null validation.
    ScopeHandle dispatchHandle = dispatchHandleRef.get();
    assertThat(dispatchHandle.isDetached()).isFalse();
    assertThat(dispatchHandle.tryDispatch(() -> {})).isFalse();
    assertThat(dispatchHandle.isDetached()).isTrue();
    assertThat(dispatchHandle.tryAsync(() -> "after")).isEmpty();
    assertThrows(NullPointerException.class, () -> dispatchHandle.tryDispatch(null));

    // 3. tryAsync racing refusal (scope closes during capturedSnapshot.apply) detaches BoundScope.
    CountDownLatch racingEntered = new CountDownLatch(1);
    CountDownLatch releaseRacingScope = new CountDownLatch(1);
    AtomicReference<ScopeHandle> racingHandleRef = new AtomicReference<>();
    AtomicReference<@Nullable StrandsFuture<Void>> racingFutureRef = new AtomicReference<>();
    Environment racingEnv =
        envWithContextOp(
            new ContextPropagationOperator() {
              @Override
              public Runnable apply(Runnable runnable) {
                return runnable;
              }

              @Override
              public ContextPropagationOperator captureCurrent() {
                return r -> {
                  releaseRacingScope.countDown();
                  try {
                    assertThat(racingFutureRef.get().awaitTermination(Duration.ofSeconds(5)))
                        .isTrue();
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                  }
                  return r;
                };
              }
            });
    try {
      StrandsFuture<Void> racingRun =
          Strands.concurrent(
              racingEnv,
              () -> {
                racingHandleRef.set(StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow());
                racingEntered.countDown();
                releaseRacingScope.await();
                return null;
              });
      racingFutureRef.set(racingRun);
      assertThat(racingEntered.await(5, SECONDS)).isTrue();

      ScopeHandle racingHandle = racingHandleRef.get();
      assertThat(racingHandle.isDetached()).isFalse();
      assertThat(racingHandle.tryAsync(() -> "late")).isEmpty();
      assertThat(racingHandle.isDetached()).isTrue();
      racingRun.get(5, SECONDS);
    } finally {
      releaseRacingScope.countDown();
      cancelAndAwaitQuietly(racingFutureRef.get());
    }

    // 4. Open-scope tryDispatch failure in capturedSnapshot.apply does NOT detach BoundScope.
    CountDownLatch openEntered = new CountDownLatch(1);
    CountDownLatch releaseOpenScope = new CountDownLatch(1);
    CountDownLatch secondSliceRan = new CountDownLatch(1);
    AtomicReference<ScopeHandle> openHandleRef = new AtomicReference<>();
    AtomicReference<@Nullable StrandsFuture<Void>> openFutureRef = new AtomicReference<>();
    AtomicInteger openApplyCalls = new AtomicInteger();
    RuntimeException applyBoom = new RuntimeException("snapshot-apply-boom");
    Environment openEnv =
        envWithContextOp(
            new ContextPropagationOperator() {
              @Override
              public Runnable apply(Runnable runnable) {
                return runnable;
              }

              @Override
              public ContextPropagationOperator captureCurrent() {
                return r -> {
                  if (openApplyCalls.incrementAndGet() == 1) {
                    throw applyBoom;
                  }
                  return r;
                };
              }
            });
    try {
      StrandsFuture<Void> openRun =
          Strands.concurrent(
              openEnv,
              () -> {
                openHandleRef.set(StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow());
                openEntered.countDown();
                releaseOpenScope.await();
                return null;
              });
      openFutureRef.set(openRun);
      assertThat(openEntered.await(5, SECONDS)).isTrue();

      ScopeHandle openHandle = openHandleRef.get();
      RuntimeException thrown =
          assertThrows(RuntimeException.class, () -> openHandle.tryDispatch(() -> {}));
      assertThat(thrown).isSameInstanceAs(applyBoom);
      assertThat(openHandle.isDetached()).isFalse();
      assertThat(openHandle.tryDispatch(secondSliceRan::countDown)).isTrue();
      assertThat(secondSliceRan.await(5, SECONDS)).isTrue();
      releaseOpenScope.countDown();
      openRun.get(5, SECONDS);
    } finally {
      releaseOpenScope.countDown();
      cancelAndAwaitQuietly(openFutureRef.get());
    }
  }

  // Conformance: [INTEROP-SPI-ATTACH-1] [CORE-FAIL-4]
  @Test
  public void launchInitialTopLevelScope_preLaunchEscapeDuringStartCaptured_refusesAndClosesSync()
      throws Exception {
    AtomicReference<ExecutionTreeHandle> escapedHandle = new AtomicReference<>();
    AtomicReference<ExecutionContext> escapedCtx = new AtomicReference<>();
    AtomicInteger discardCalls = new AtomicInteger();
    AtomicInteger closeCount = new AtomicInteger();
    RecordingUeh ueh = new RecordingUeh();
    IOException closeBoom = new IOException("start-rollback-close-boom");
    RejectedExecutionException backingReject = new RejectedExecutionException("initial-vt-reject");

    Environment env =
        StrandsInterop.withAttachmentFactory(
            Environment.configureOverlay()
                .backingExecutor(cmd -> {
                  // Inside vt.start() before initial launch commits: an external thread holding
                  // the escaped ExecutionTreeHandle MUST still see Conditional Submission
                  // Refusal (activeTopLevelScopes == -1)!
                  assertExternalPreLaunchRefused(escapedHandle.get());
                  throw backingReject;
                })
                .overlay(
                    ueh.overlay(
                        envWithContextOp(
                            new ContextPropagationOperator() {
                              @Override
                              public Runnable apply(Runnable runnable) {
                                return runnable;
                              }

                              @Override
                              public void discard(Runnable wrapped) {
                                discardCalls.incrementAndGet();
                              }
                            }))),
            handle -> {
              escapedHandle.set(handle);
              escapedCtx.set(requireNonNull(handle.context()));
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
    assertThat(discardCalls.get()).isEqualTo(1);
    assertThat(closeCount.get()).isEqualTo(1);
    assertThat(ueh.causes).isEmpty();
    assertThat(escapedHandle.get().context()).isNull();
    ExecutionContext rolledBackCtx = requireNonNull(escapedCtx.get());
    assertThat(rolledBackCtx.attachment()).isNull();
    assertThat(escapedHandle.get().tryRunIndependentTopLevelScope(() -> "after")).isEmpty();
    assertThat(escapedHandle.get().tryExecuteOnTaskScheduler(() -> {})).isFalse();
    SequentialExecutor rolledBackExec = rolledBackCtx.sequentialExecutor();
    IllegalStateException alreadyTerm =
        assertThrows(
            IllegalStateException.class, () -> rolledBackExec.terminateFromRollback(() -> {}));
    assertThat(alreadyTerm).hasMessageThat().contains("already terminated");

    // Rollback close failure unwraps FailedTaskException and guards against self-suppression.
    IOException wrappedCloseCause = new IOException("wrapped-rollback-close");
    RejectedExecutionException rejectForWrap = new RejectedExecutionException("reject-wrap");
    assertThat(
            runRejectedStartWithCloseFailure(
                    rejectForWrap, new FailedTaskException(wrappedCloseCause))
                .getSuppressed())
        .asList()
        .containsExactly(wrappedCloseCause);

    RejectedExecutionException selfReject = new RejectedExecutionException("reject-self");
    assertThat(runRejectedStartWithCloseFailure(selfReject, selfReject).getSuppressed()).isEmpty();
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

              // Child scope, child async, and peer top-level scope share outerTreeAtt and do NOT
              // close it on exit.
              Attachment childScopeAtt = Strands.scope(StrandsInterop::currentAttachment);
              Attachment childStrandAtt = Strands.async(StrandsInterop::currentAttachment).await();
              Attachment peerScopeAtt =
                  StrandsInterop.findCurrentExecutionTreeHandle()
                      .orElseThrow()
                      .tryRunIndependentTopLevelScope(StrandsInterop::currentAttachment)
                      .orElseThrow()
                      .get(5, SECONDS);
              assertThat(childScopeAtt).isSameInstanceAs(outerTreeAtt);
              assertThat(childStrandAtt).isSameInstanceAs(outerTreeAtt);
              assertThat(peerScopeAtt).isSameInstanceAs(outerTreeAtt);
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
    RecordingUeh ueh = new RecordingUeh((_, _) -> order.add("ueh"));
    AtomicBoolean closeSawInScope = new AtomicBoolean(true);
    AtomicBoolean listenerSawInterrupted = new AtomicBoolean(true);
    AtomicInteger escalationsAtListener = new AtomicInteger(-1);
    CountDownLatch listenerDone = new CountDownLatch(1);
    InterruptedException closeIe = new InterruptedException("vlast-close-ie");

    Environment env =
        ueh.overlay(
            StrandsInterop.withAttachmentFactory(
                envWithContextOp(r ->
                    () -> {
                      try {
                        r.run();
                      } finally {
                        order.add("stage4-restore");
                      }
                    }),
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
            escalationsAtListener.set(ueh.sources.size());
            listenerSawInterrupted.set(Thread.currentThread().isInterrupted());
            listenerDone.countDown();
          },
          MoreExecutors.directExecutor());
      listenerRegistered.countDown();

      assertThat(future.get(5, SECONDS)).isEqualTo("ok");
      assertThat(listenerDone.await(5, SECONDS)).isTrue();
    } finally {
      listenerRegistered.countDown();
      cancelAndAwaitQuietly(future);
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
    assertThat(ueh.sources).containsExactly(UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE);
    assertThat(ueh.causes).containsExactly(closeIe);

    // Unwrapped FailedTaskException escalation + failing V_last & cancelled V_last close paths.
    RecordingUeh ueh2 = new RecordingUeh();
    IOException wrappedInner = new IOException("wrapped-close-cause");
    IOException mainBoom = new IOException("main-boom");
    Environment wrappedCloseEnv =
        ueh2.overlay(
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
    assertThat(mainBoom.getSuppressed()).isEmpty();
    assertThat(ueh2.sources).containsExactly(UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE);
    assertThat(ueh2.causes).containsExactly(wrappedInner);

    ueh2.sources.clear();
    ueh2.causes.clear();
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
      cancelAndAwaitQuietly(cancelled);
    }
    assertThat(cancelled.isCancelled()).isTrue();
    assertThat(ueh2.sources).containsExactly(UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE);
    assertThat(ueh2.causes).containsExactly(wrappedInner);
  }

  // Conformance: [INTEROP-SPI-TOPLEVEL-1] [INTEROP-SPI-ATTACH-1]
  @Test
  public void peerRollback1To0_handedOffToCallbackTurn_closesAfterTurnUnderPermit()
      throws Exception {
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      // Handed-off 1 -> 0 rollback while a CallbackTurn holds the permit -> rollback returns
      // without blocking, attachment closes AFTER turn exits under permit, and close failure
      // escalates as COMPANION_ATTACHMENT_CLOSE_FAILURE (never suppressed on launch throw).
      CountDownLatch closeEscalated = new CountDownLatch(1);
      RecordingUeh ueh = new RecordingUeh((_, _) -> closeEscalated.countDown());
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
      AtomicReference<ExecutionContext> ctxRef = new AtomicReference<>();
      AtomicReference<ExecutionTreeHandle> handleRef = new AtomicReference<>();
      AtomicReference<Thread> turnThread = new AtomicReference<>();
      AtomicReference<Thread> closeThread = new AtomicReference<>();
      AtomicReference<@Nullable Throwable> turnError = new AtomicReference<>();

      Environment env1 =
          Environment.configureOverlay()
              .backingExecutor(pool)
              .overlay(
                  ueh.overlay(
                      StrandsInterop.withAttachmentFactory(
                          Environment.defaultEnvironment(),
                          _ ->
                              () -> {
                                closeThread.set(Thread.currentThread());
                                closeSawInScope.set(Strands.inScope());
                                closeCount.incrementAndGet();
                                throw closeBoom;
                              })));

      Thread external1 = null;
      StrandsFuture<String> main = null;
      try {
        main =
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
                .daemon(true)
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
                          turnError.set(new AssertionError("releaseTurn timeout"));
                        }
                      } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        turnError.set(e);
                      }
                    }))
            .isTrue();
        assertThat(turnEntered.await(5, SECONDS)).isTrue();

        // Trigger launch failure while CallbackTurn holds permit -> external1 returns immediately
        // WITHOUT blocking, attachment not yet closed!
        triggerLaunchThrow.countDown();
        Uninterruptibles.joinUninterruptibly(external1, Duration.ofSeconds(5));
        assertThat(external1.isAlive()).isFalse();
        assertThat(ext1Error.get()).isSameInstanceAs(launchBoom);
        assertThat(ext1Error.get().getSuppressed()).isEmpty();
        assertThat(closeCount.get()).isEqualTo(0);

        // Release CallbackTurn -> carrier runs deferred close under permit and escalates closeBoom!
        releaseTurn.countDown();
        assertThat(closeEscalated.await(5, SECONDS)).isTrue();
        assertThat(turnError.get()).isNull();
        assertThat(closeCount.get()).isEqualTo(1);
        assertThat(closeThread.get()).isSameInstanceAs(turnThread.get());
        assertThat(closeSawInScope.get()).isFalse();
        assertThat(ueh.sources).containsExactly(UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE);
        assertThat(ueh.causes).containsExactly(closeBoom);
      } finally {
        allowMainExit.countDown();
        triggerLaunchThrow.countDown();
        releaseTurn.countDown();
        cancelAndAwaitQuietly(main);
        if (external1 != null) {
          Uninterruptibles.joinUninterruptibly(external1, Duration.ofSeconds(5));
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

      StrandsFuture<String> mainA = null;
      try {
        mainA =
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
      } finally {
        paused.set(false);
        Runnable cmd;
        while ((cmd = pausedCommands.poll()) != null) {
          pool.execute(cmd);
        }
        turnRanA.countDown();
        cancelAndAwaitQuietly(mainA);
      }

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
                boolean shouldBlock = firstSubmit.compareAndSet(true, false);
                pool.execute(cmd);
                if (shouldBlock) {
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
    AtomicInteger totalChallengerWins = new AtomicInteger();
    for (int round = 0; round < rounds; round++) {
      // Phase 1: 8 distinct frameworks race to claim an unclaimed default factory (null ->
      // claimed).
      CyclicBarrier claimBarrier = new CyclicBarrier(threads);
      AtomicInteger claimSuccesses = new AtomicInteger();
      AtomicInteger claimRejections = new AtomicInteger();
      AtomicReference<String> phase1Winner = new AtomicReference<>();
      AtomicReference<AttachmentFactory> phase1WinnerFactory = new AtomicReference<>();
      AtomicReference<Throwable> unexpected = new AtomicReference<>();
      List<String> roundFrameworkIds = new ArrayList<>();
      List<Thread> phase1Workers = new ArrayList<>(threads);
      List<Thread> phase2Workers = new ArrayList<>(threads);
      try {
        for (int i = 0; i < threads; i++) {
          String fwId = "concurrent-fw-" + round + "-" + i;
          AttachmentFactory factory = _ -> null;
          roundFrameworkIds.add(fwId);
          phase1Workers.add(
              Thread.ofPlatform()
                  .daemon(true)
                  .start(() -> {
                    try {
                      claimBarrier.await(5, SECONDS);
                      try {
                        StrandsInterop.registerDefaultAttachmentFactory(fwId, factory);
                        claimSuccesses.incrementAndGet();
                        phase1Winner.set(fwId);
                        phase1WinnerFactory.set(factory);
                      } catch (IllegalStateException expected) {
                        assertThat(expected).hasMessageThat().contains("already claimed by");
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
          Uninterruptibles.joinUninterruptibly(w, Duration.ofSeconds(5));
        }
        for (Thread w : phase1Workers) {
          assertThat(w.isAlive()).isFalse();
        }
        assertThat(unexpected.get()).isNull();
        assertThat(claimSuccesses.get()).isEqualTo(1);
        assertThat(claimRejections.get()).isEqualTo(threads - 1);
        assertThat(StrandsInterop.currentDefaultFactory())
            .isSameInstanceAs(phase1WinnerFactory.get());

        // Phase 2: Two currentOwner threads concurrently race idempotent replace (current != null
        // CAS) and clear (null) against distinct challengers -> clear always succeeds, challengers
        // never double-claim, and the surviving factory matches the linearizable winner!
        String currentOwner = phase1Winner.get();
        AttachmentFactory replacedFactory = _ -> null;
        CyclicBarrier clearBarrier = new CyclicBarrier(threads);
        AtomicInteger challengerWins = new AtomicInteger();
        AtomicInteger challengerRejections = new AtomicInteger();
        AtomicReference<AttachmentFactory> winningChallengerFactory = new AtomicReference<>();
        AtomicBoolean ownerClearSucceeded = new AtomicBoolean(false);
        AtomicBoolean ownerReplaceSucceeded = new AtomicBoolean(false);
        AtomicBoolean ownerReplaceRejected = new AtomicBoolean(false);
        phase2Workers.add(
            Thread.ofPlatform()
                .daemon(true)
                .start(() -> {
                  try {
                    clearBarrier.await(5, SECONDS);
                    StrandsInterop.registerDefaultAttachmentFactory(currentOwner, null);
                    ownerClearSucceeded.set(true);
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    unexpected.compareAndSet(null, e);
                  } catch (Throwable t) {
                    unexpected.compareAndSet(null, t);
                  }
                }));
        phase2Workers.add(
            Thread.ofPlatform()
                .daemon(true)
                .start(() -> {
                  try {
                    clearBarrier.await(5, SECONDS);
                    try {
                      StrandsInterop.registerDefaultAttachmentFactory(
                          currentOwner, replacedFactory);
                      ownerReplaceSucceeded.set(true);
                    } catch (IllegalStateException expected) {
                      assertThat(expected).hasMessageThat().contains("already claimed by");
                      ownerReplaceRejected.set(true);
                    }
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    unexpected.compareAndSet(null, e);
                  } catch (Throwable t) {
                    unexpected.compareAndSet(null, t);
                  }
                }));
        int challengers = threads - 2;
        for (int i = 0; i < challengers; i++) {
          String challengerId = "challenger-fw-" + round + "-" + i;
          AttachmentFactory challengerFactory = _ -> null;
          roundFrameworkIds.add(challengerId);
          phase2Workers.add(
              Thread.ofPlatform()
                  .daemon(true)
                  .start(() -> {
                    try {
                      clearBarrier.await(5, SECONDS);
                      try {
                        StrandsInterop.registerDefaultAttachmentFactory(
                            challengerId, challengerFactory);
                        challengerWins.incrementAndGet();
                        totalChallengerWins.incrementAndGet();
                        winningChallengerFactory.set(challengerFactory);
                      } catch (IllegalStateException expected) {
                        assertThat(expected).hasMessageThat().contains("already claimed by");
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
          Uninterruptibles.joinUninterruptibly(w, Duration.ofSeconds(5));
        }
        for (Thread w : phase2Workers) {
          assertThat(w.isAlive()).isFalse();
        }
        assertThat(unexpected.get()).isNull();
        assertThat(ownerClearSucceeded.get()).isTrue();
        assertThat(ownerReplaceSucceeded.get() ^ ownerReplaceRejected.get()).isTrue();
        assertThat(challengerWins.get()).isAtMost(1);
        assertThat(challengerWins.get() + challengerRejections.get()).isEqualTo(challengers);
        AttachmentFactory finalFactory = StrandsInterop.currentDefaultFactory();
        if (challengerWins.get() == 1) {
          assertThat(finalFactory).isSameInstanceAs(winningChallengerFactory.get());
        } else {
          assertThat(finalFactory).isAnyOf(null, replacedFactory);
        }
      } finally {
        for (Thread w : phase1Workers) {
          Uninterruptibles.joinUninterruptibly(w, Duration.ofSeconds(5));
        }
        for (Thread w : phase2Workers) {
          Uninterruptibles.joinUninterruptibly(w, Duration.ofSeconds(5));
        }
        for (String fwId : roundFrameworkIds) {
          try {
            StrandsInterop.registerDefaultAttachmentFactory(fwId, null);
          } catch (IllegalStateException ignored) {
            // Another frameworkId in this round holds the claim; keep clearing until unclaimed.
          }
        }
      }
    }
    assertThat(totalChallengerWins.get()).isGreaterThan(0);
    assertThat(StrandsInterop.currentDefaultFactory()).isNull();
  }

  private static RejectedExecutionException runRejectedStartWithCloseFailure(
      RejectedExecutionException reject, Throwable closeFailure) {
    Environment env =
        StrandsInterop.withAttachmentFactory(
            Environment.configureOverlay()
                .backingExecutor(cmd -> {
                  throw reject;
                })
                .overlay(Environment.defaultEnvironment()),
            _ ->
                () -> {
                  throw Exceptions.sneakyThrow(closeFailure);
                });
    RejectedExecutionException thrown =
        assertThrows(
            RejectedExecutionException.class, () -> Strands.concurrent(env, () -> "never"));
    assertThat(thrown).isSameInstanceAs(reject);
    return thrown;
  }

  private static void assertExternalPreLaunchRefused(ExecutionTreeHandle handle) {
    AtomicBoolean peerRefused = new AtomicBoolean(false);
    AtomicBoolean turnRefused = new AtomicBoolean(false);
    AtomicReference<@Nullable Throwable> workerError = new AtomicReference<>();
    CountDownLatch checked = new CountDownLatch(1);
    Thread external =
        Thread.ofPlatform()
            .daemon(true)
            .start(() -> {
              try {
                peerRefused.set(
                    handle.tryRunIndependentTopLevelScope(() -> "pre-launch").isEmpty());
                turnRefused.set(!handle.tryExecuteOnTaskScheduler(() -> {}));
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
      Uninterruptibles.joinUninterruptibly(external, Duration.ofSeconds(5));
    }
    assertThat(external.isAlive()).isFalse();
    assertThat(workerError.get()).isNull();
    assertThat(peerRefused.get()).isTrue();
    assertThat(turnRefused.get()).isTrue();
  }

  private static void runCaptureRacingWithTermination(@Nullable RuntimeException discardBoom)
      throws Exception {
    CountDownLatch mainEntered = new CountDownLatch(1);
    CountDownLatch releaseMain = new CountDownLatch(1);
    AtomicReference<ExecutionTreeHandle> treeHandleRef = new AtomicReference<>();
    AtomicInteger applyCalls = new AtomicInteger();
    AtomicInteger discardCalls = new AtomicInteger();
    AtomicReference<@Nullable Runnable> capturedWrappedRef = new AtomicReference<>();
    AtomicReference<@Nullable Runnable> discardedWrappedRef = new AtomicReference<>();
    AtomicReference<@Nullable StrandsFuture<String>> mainFutureRef = new AtomicReference<>();

    Environment env =
        envWithContextOp(
            new ContextPropagationOperator() {
              @Override
              public Runnable apply(Runnable runnable) {
                if (applyCalls.incrementAndGet() == 2) {
                  // Second capture is from tryRunIndependentTopLevelScope: let Main finish and
                  // transition the tree to Terminated while capture is in flight.
                  releaseMain.countDown();
                  try {
                    assertThat(mainFutureRef.get().awaitTermination(Duration.ofSeconds(5)))
                        .isTrue();
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                  }
                  Runnable wrapped = () -> runnable.run();
                  capturedWrappedRef.set(wrapped);
                  return wrapped;
                }
                return runnable;
              }

              @Override
              public void discard(Runnable wrapped) {
                discardCalls.incrementAndGet();
                discardedWrappedRef.set(wrapped);
                if (discardBoom != null) {
                  throw discardBoom;
                }
              }
            });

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

      ExecutionTreeHandle treeHandle = treeHandleRef.get();
      if (discardBoom == null) {
        assertThat(treeHandle.tryRunIndependentTopLevelScope(() -> "late")).isEmpty();
      } else {
        RuntimeException thrown =
            assertThrows(
                RuntimeException.class,
                () -> treeHandle.tryRunIndependentTopLevelScope(() -> "late"));
        assertThat(thrown).isSameInstanceAs(discardBoom);
      }
      assertThat(mainFuture.get(5, SECONDS)).isEqualTo("main-done");
      assertThat(discardCalls.get()).isEqualTo(1);
      assertThat(discardedWrappedRef.get()).isSameInstanceAs(capturedWrappedRef.get());
    } finally {
      releaseMain.countDown();
      cancelAndAwaitQuietly(mainFutureRef.get());
    }
  }

  private static void runLostToCancelBridge(
      Scope current,
      Task<String, ? extends Throwable> failingTask,
      RecordingUeh ueh,
      int expectedEscalationsAtTerm)
      throws Exception {
    CountDownLatch readyToRun = new CountDownLatch(1);
    CountDownLatch strandFailed = new CountDownLatch(1);
    CountDownLatch termListenerDone = new CountDownLatch(1);
    AtomicInteger escalationsAtTermination = new AtomicInteger(-1);
    AtomicBoolean listenerSawInterrupted = new AtomicBoolean(true);

    AsyncStrand<String> strand =
        new AsyncStrand<>(
            current,
            () -> {
              assertThat(readyToRun.await(5, SECONDS)).isTrue();
              return failingTask.run();
            },
            ScopeExitPolicy.CANCEL_AND_DISCARD,
            /* uniformlyUndelivered= */ true);
    assertThat(strand.tryStartWithSnapshot(/* reusableSnapshot= */ null)).isTrue();
    AtomicReference<StrandsFuture<String>> futureRef = new AtomicReference<>();
    assertThat(
            strand.registerListener(() -> {
              var _ = futureRef.get().cancel(true);
              strandFailed.countDown();
            }))
        .isNotNull();
    StrandsFuture<String> bridged = ScopeHandle.bridgeStrandToFuture(strand);
    bridged.addTerminationListener(
        () -> {
          escalationsAtTermination.set(ueh.sources.size());
          listenerSawInterrupted.set(Thread.currentThread().isInterrupted());
          termListenerDone.countDown();
        },
        MoreExecutors.directExecutor());
    futureRef.set(bridged);
    readyToRun.countDown();

    assertThat(strandFailed.await(5, SECONDS)).isTrue();
    assertThat(bridged.awaitTermination(Duration.ofSeconds(5))).isTrue();
    assertThat(termListenerDone.await(5, SECONDS)).isTrue();
    assertThat(bridged.isCancelled()).isTrue();
    assertThat(strand.state()).isEqualTo(Strand.State.FAILED);
    assertThat(escalationsAtTermination.get()).isEqualTo(expectedEscalationsAtTerm);
    assertThat(listenerSawInterrupted.get()).isFalse();
  }

  private static void cancelAndAwaitQuietly(@Nullable StrandsFuture<?> future) {
    if (future == null) {
      return;
    }
    if (!future.isDone()) {
      var _ = future.cancel(true);
    }
    boolean interrupted = false;
    try {
      while (true) {
        try {
          var _ = future.awaitTermination(Duration.ofSeconds(5));
          return;
        } catch (InterruptedException e) {
          interrupted = true;
        }
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private static Environment envWithContextOp(ContextPropagationOperator op) {
    return new Environment() {
      @Override
      public Optional<ContextPropagationOperator> contextPropagationOperator() {
        return Optional.of(op);
      }
    };
  }

  private static final class RecordingUeh {
    final List<UnhandledSource> sources = Collections.synchronizedList(new ArrayList<>());
    final List<Throwable> causes = Collections.synchronizedList(new ArrayList<>());
    final AtomicBoolean sawInterrupted = new AtomicBoolean(false);
    private final @Nullable BiConsumer<UnhandledSource, Throwable> hook;

    RecordingUeh() {
      this(null);
    }

    RecordingUeh(@Nullable BiConsumer<UnhandledSource, Throwable> hook) {
      this.hook = hook;
    }

    Environment overlay() {
      return overlay(Environment.defaultEnvironment());
    }

    Environment overlay(Environment base) {
      return Environment.configureOverlay()
          .unhandledExceptionHandler((source, cause) -> {
            if (Thread.currentThread().isInterrupted()) {
              sawInterrupted.set(true);
            }
            sources.add(source);
            causes.add(cause);
            if (hook != null) {
              hook.accept(source, cause);
            }
          })
          .overlay(base);
    }
  }

  @ThreadSafe
  private static final class CountingEventListener implements EventListener {
    final AtomicInteger total = new AtomicInteger();
    final AtomicInteger scopeCreates = new AtomicInteger();
    final AtomicInteger strandCreates = new AtomicInteger();
    final AtomicInteger strandStarts = new AtomicInteger();
    final AtomicInteger strandCompletes = new AtomicInteger();

    @Override
    public void scopeCreate() {
      total.incrementAndGet();
      scopeCreates.incrementAndGet();
    }

    @Override
    public void scopeOpen(long delayNanos) {
      total.incrementAndGet();
    }

    @Override
    public void scopeClose(long runtimeNanos) {
      total.incrementAndGet();
    }

    @Override
    public void strandCreate() {
      total.incrementAndGet();
      strandCreates.incrementAndGet();
    }

    @Override
    public void strandStart(long delayNanos) {
      total.incrementAndGet();
      strandStarts.incrementAndGet();
    }

    @Override
    public void strandComplete(long runtimeNanos, Strand.State state) {
      total.incrementAndGet();
      strandCompletes.incrementAndGet();
    }
  }

  @ThreadSafe
  private static final class ThreadLocalContextOp implements ContextPropagationOperator {
    @SuppressWarnings("ThreadSafe") // ThreadLocal is per-thread confined by definition.
    final ThreadLocal<String> local = new ThreadLocal<>();
    final AtomicInteger captureCurrentCalls = new AtomicInteger();
    final AtomicInteger snapshotApplyCalls = new AtomicInteger();
    final AtomicInteger discardCalls = new AtomicInteger();

    @Override
    public Runnable apply(Runnable runnable) {
      String val = local.get();
      return () -> {
        String prev = local.get();
        local.set(val);
        try {
          runnable.run();
        } finally {
          local.set(prev);
        }
      };
    }

    @Override
    public ContextPropagationOperator captureCurrent() {
      captureCurrentCalls.incrementAndGet();
      String snap = local.get();
      return new ContextPropagationOperator() {
        @Override
        public Runnable apply(Runnable r) {
          snapshotApplyCalls.incrementAndGet();
          return () -> {
            String prev = local.get();
            local.set(snap);
            try {
              r.run();
            } finally {
              local.set(prev);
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
  }

  private static final class InterruptCanary {
    final CountDownLatch running = new CountDownLatch(1);
    final CountDownLatch interruptedByFlock = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);

    void dispatch(ScopeHandle handle) {
      // A tryDispatch slice is only interrupted by ScopeThreadFlock.interruptAll() during
      // Scope.closeOnExit(), serving as a deterministic barrier proving interruptAll() ran.
      assertThat(
              handle.tryDispatch(() -> {
                running.countDown();
                try {
                  var _ = release.await(5, SECONDS);
                } catch (InterruptedException e) {
                  interruptedByFlock.countDown();
                }
              }))
          .isTrue();
    }
  }

  private static final class Stage5InterruptProbe {
    final CountDownLatch entered = new CountDownLatch(1);
    final CountDownLatch allowFinish = new CountDownLatch(1);
    final AtomicBoolean interruptedBefore = new AtomicBoolean(true);
    final AtomicBoolean interruptedDuringWait = new AtomicBoolean(false);
    final AtomicBoolean interruptedAfter = new AtomicBoolean(true);
    final AtomicBoolean timedOut = new AtomicBoolean(false);
    final AtomicBoolean finished = new AtomicBoolean(false);
    final AtomicReference<@Nullable Thread> threadRef = new AtomicReference<>();

    void runStage5() {
      threadRef.set(Thread.currentThread());
      interruptedBefore.set(Thread.currentThread().isInterrupted());
      entered.countDown();
      try {
        if (!allowFinish.await(5, SECONDS)) {
          timedOut.set(true);
        }
      } catch (InterruptedException e) {
        interruptedDuringWait.set(true);
      }
      interruptedAfter.set(Thread.currentThread().isInterrupted());
      finished.set(true);
    }

    void assertCleanNoInterrupt() {
      assertThat(timedOut.get()).isFalse();
      assertThat(finished.get()).isTrue();
      assertThat(interruptedBefore.get()).isFalse();
      assertThat(interruptedDuringWait.get()).isFalse();
      assertThat(interruptedAfter.get()).isFalse();
    }

    void assertCleanVirtualThreadDifferentFrom(Thread parentThread) {
      assertCleanNoInterrupt();
      Thread t = threadRef.get();
      assertThat(t).isNotNull();
      assertThat(t).isNotSameInstanceAs(parentThread);
      assertThat(t.isVirtual()).isTrue();
    }
  }
}
