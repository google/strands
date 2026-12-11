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
import static org.junit.Assert.fail;

import com.google.common.util.concurrent.ListenableFuture;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class ContextPropagationOperatorTest {

  private static final ThreadLocal<@Nullable String> CONTEXT_TAG = new ThreadLocal<>();
  private static final ThreadLocal<@Nullable String> SECOND_TAG = new ThreadLocal<>();

  @After
  public void tearDown() {
    CONTEXT_TAG.remove();
    SECOND_TAG.remove();
  }

  private static ContextPropagationOperator threadLocalOperator(
      ThreadLocal<@Nullable String> local, AtomicInteger applyCalls) {
    return runnable -> {
      applyCalls.incrementAndGet();
      String captured = local.get();
      return () -> {
        String previous = local.get();
        if (captured == null) {
          local.remove();
        } else {
          local.set(captured);
        }
        try {
          runnable.run();
        } finally {
          if (previous == null) {
            local.remove();
          } else {
            local.set(previous);
          }
        }
      };
    };
  }

  private static ContextPropagationOperator captureWith(
      ThreadLocal<@Nullable String> local,
      @Nullable String value,
      ContextPropagationOperator operator) {
    if (value == null) {
      local.remove();
    } else {
      local.set(value);
    }
    try {
      return operator.captureCurrent();
    } finally {
      local.remove();
    }
  }

  private static @Nullable String runAndRead(
      ContextPropagationOperator operator, ThreadLocal<@Nullable String> local) {
    AtomicBoolean ran = new AtomicBoolean();
    AtomicReference<@Nullable String> seen = new AtomicReference<>();
    operator
        .apply(() -> {
          ran.set(true);
          seen.set(local.get());
        })
        .run();
    assertThat(ran.get()).isTrue();
    return seen.get();
  }

  private static void cleanupThread(@Nullable Thread thread) {
    if (thread != null && thread.isAlive()) {
      thread.interrupt();
      try {
        var _ = thread.join(Duration.ofSeconds(1));
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  @Test
  public void identity_andDefaultDiscard_validateNullsAndDoNotInvokeTarget() {
    Runnable target = () -> fail("target must not execute");

    ContextPropagationOperator identity = ContextPropagationOperator.identity();
    assertThat(identity.apply(target)).isSameInstanceAs(target);
    assertThat(identity.captureCurrent()).isSameInstanceAs(identity);
    assertThrows(NullPointerException.class, () -> identity.apply(null));
    assertThrows(NullPointerException.class, () -> identity.discard(null));

    identity.discard(target);
  }

  @Test
  public void captureCurrent_replaysSameThreadNestedNullMaskingAndExceptionRestore() {
    AtomicInteger applyCalls = new AtomicInteger();
    ContextPropagationOperator operator = threadLocalOperator(CONTEXT_TAG, applyCalls);

    ContextPropagationOperator snapshot = captureWith(CONTEXT_TAG, "req-1", operator);
    assertThat(applyCalls.get()).isEqualTo(1);
    assertThat(snapshot.captureCurrent()).isSameInstanceAs(snapshot);
    snapshot.discard(() -> fail("discarded runnable must not execute"));

    // Mutate current thread context after capture; same wrapped Runnable can also be reused safely.
    CONTEXT_TAG.set("outer-thread");
    AtomicInteger reuseRuns = new AtomicInteger();
    Runnable reusableWrapped =
        snapshot.apply(() -> {
          assertThat(CONTEXT_TAG.get()).isEqualTo("req-1");
          reuseRuns.incrementAndGet();
        });
    reusableWrapped.run();
    reusableWrapped.run();
    assertThat(reuseRuns.get()).isEqualTo(2);
    assertThat(CONTEXT_TAG.get()).isEqualTo("outer-thread");

    // Nested re-invocation on the same thread replays cleanly and restores intermediate mutations.
    AtomicReference<@Nullable String> observedNested = new AtomicReference<>();
    snapshot
        .apply(() -> {
          CONTEXT_TAG.set("mutated-inner");
          observedNested.set(runAndRead(snapshot, CONTEXT_TAG));
          assertThat(CONTEXT_TAG.get()).isEqualTo("mutated-inner");
        })
        .run();
    assertThat(observedNested.get()).isEqualTo("req-1");
    assertThat(CONTEXT_TAG.get()).isEqualTo("outer-thread");

    // Background (null) context snapshot masks an active outer context and restores it afterward.
    ContextPropagationOperator backgroundSnapshot = captureWith(CONTEXT_TAG, null, operator);
    CONTEXT_TAG.set("outer-thread");
    assertThat(runAndRead(backgroundSnapshot, CONTEXT_TAG)).isNull();
    assertThat(CONTEXT_TAG.get()).isEqualTo("outer-thread");

    // Context restoration holds when the target runnable throws.
    IllegalStateException boom = new IllegalStateException("boom");
    Runnable throwingWrapped =
        snapshot.apply(() -> {
          throw boom;
        });
    IllegalStateException thrown = assertThrows(IllegalStateException.class, throwingWrapped::run);
    assertThat(thrown).isSameInstanceAs(boom);
    assertThat(CONTEXT_TAG.get()).isEqualTo("outer-thread");
    assertThat(applyCalls.get()).isEqualTo(2);
  }

  @Test
  public void captureCurrent_replaysConcurrentlyWithCrossThreadApplyAndPreDereferenceOverlap()
      throws Exception {
    int workerCount = 4;
    CountDownLatch allArrived = new CountDownLatch(workerCount);
    AtomicInteger applyCalls = new AtomicInteger();

    // Operator synchronizes all workers AFTER install and BEFORE dereferencing the trampoline,
    // deterministically catching any non-thread-local shared task slot.
    ContextPropagationOperator overlappingOperator =
        runnable -> {
          applyCalls.incrementAndGet();
          String captured = CONTEXT_TAG.get();
          return () -> {
            String previous = CONTEXT_TAG.get();
            CONTEXT_TAG.set(captured);
            try {
              allArrived.countDown();
              assertThat(allArrived.await(5, SECONDS)).isTrue();
              runnable.run();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new AssertionError(e);
            } finally {
              if (previous == null) {
                CONTEXT_TAG.remove();
              } else {
                CONTEXT_TAG.set(previous);
              }
            }
          };
        };

    ContextPropagationOperator snapshot = captureWith(CONTEXT_TAG, "req-1", overlappingOperator);

    // Apply on the submitting thread under an unrelated ambient context, then execute each wrapper
    // on a separate virtual thread with its own initial context and distinct task assertion.
    CONTEXT_TAG.set("submitting-thread");
    AtomicReference<@Nullable Throwable> workerFailure = new AtomicReference<>();
    int[] observedWorkerIds = new int[workerCount];
    String[] observedContexts = new String[workerCount];
    Runnable[] wrappedTasks = new Runnable[workerCount];
    for (int i = 0; i < workerCount; i++) {
      int workerId = i;
      wrappedTasks[i] =
          snapshot.apply(() -> {
            observedWorkerIds[workerId] = workerId + 1;
            observedContexts[workerId] = CONTEXT_TAG.get();
          });
    }
    CONTEXT_TAG.remove();

    Thread[] workers = new Thread[workerCount];
    try {
      for (int i = 0; i < workerCount; i++) {
        int workerId = i;
        workers[i] =
            Thread.ofVirtual()
                .start(() -> {
                  String initial = "worker-" + workerId;
                  CONTEXT_TAG.set(initial);
                  try {
                    wrappedTasks[workerId].run();
                    assertThat(CONTEXT_TAG.get()).isEqualTo(initial);
                  } catch (Throwable t) {
                    workerFailure.compareAndSet(null, t);
                    // Unblock any remaining workers waiting on the latch.
                    for (int k = 0; k < workerCount; k++) {
                      allArrived.countDown();
                    }
                  }
                });
      }
      boolean allJoined = true;
      for (Thread worker : workers) {
        if (!worker.join(Duration.ofSeconds(5))) {
          allJoined = false;
        }
      }
      if (workerFailure.get() != null) {
        throw new AssertionError("Concurrent replay worker failed", workerFailure.get());
      }
      assertThat(allJoined).isTrue();
    } finally {
      for (int k = 0; k < workerCount; k++) {
        allArrived.countDown();
      }
      for (Thread worker : workers) {
        cleanupThread(worker);
      }
    }
    for (int i = 0; i < workerCount; i++) {
      assertThat(observedWorkerIds[i]).isEqualTo(i + 1);
      assertThat(observedContexts[i]).isEqualTo("req-1");
    }
    assertThat(applyCalls.get()).isEqualTo(1);
  }

  @Test
  public void captureCurrent_interleavesDistinctSnapshotsAndPreservesScopeForking()
      throws Exception {
    AtomicInteger applyCalls = new AtomicInteger();
    ContextPropagationOperator operator = threadLocalOperator(CONTEXT_TAG, applyCalls);
    ContextPropagationOperator snapshotA = captureWith(CONTEXT_TAG, "req-A", operator);
    ContextPropagationOperator snapshotB = captureWith(CONTEXT_TAG, "req-B", operator);

    // Interleave two distinct snapshots across a suspension point on a single-carrier Strands tree
    // and fork a child strand inside snapshot.apply(...) to verify Scope.CURRENT_SCOPE
    // compatibility.
    CountDownLatch strandAParked = new CountDownLatch(1);
    CountDownLatch allowStrandAResume = new CountDownLatch(1);
    ListenableFuture<String> future =
        Strands.concurrent(() -> {
          Strand<String> strandA =
              Strands.async(() -> {
                AtomicReference<String> seen = new AtomicReference<>();
                try {
                  snapshotA
                      .apply(() -> {
                        assertThat(CONTEXT_TAG.get()).isEqualTo("req-A");
                        strandAParked.countDown();
                        try {
                          assertThat(allowStrandAResume.await(5, SECONDS)).isTrue();
                        } catch (InterruptedException e) {
                          Thread.currentThread().interrupt();
                          throw new AssertionError(e);
                        }
                        assertThat(CONTEXT_TAG.get()).isEqualTo("req-A");
                        try {
                          seen.set(Strands.async(() -> "child-ok").await());
                        } catch (InterruptedException e) {
                          Thread.currentThread().interrupt();
                          throw new AssertionError(e);
                        }
                      })
                      .run();
                  assertThat(CONTEXT_TAG.get()).isNull();
                  return seen.get();
                } finally {
                  strandAParked.countDown();
                }
              });
          Strand<String> strandB =
              Strands.async(() -> {
                try {
                  assertThat(strandAParked.await(5, SECONDS)).isTrue();
                  AtomicReference<@Nullable String> seen = new AtomicReference<>();
                  snapshotB
                      .apply(() -> {
                        seen.set(CONTEXT_TAG.get());
                        allowStrandAResume.countDown();
                      })
                      .run();
                  assertThat(CONTEXT_TAG.get()).isNull();
                  return seen.get();
                } finally {
                  allowStrandAResume.countDown();
                }
              });
          String bResult = strandB.await();
          String aResult = strandA.await();
          return aResult + ":" + bResult;
        });
    try {
      assertThat(future.get(5, SECONDS)).isEqualTo("child-ok:req-B");
    } finally {
      future.cancel(true);
    }
    assertThat(applyCalls.get()).isEqualTo(2);
  }

  @Test
  public void captureCurrent_supportsCompositionNestingAndPreDereferenceFrameRestoration() {
    AtomicInteger applyA = new AtomicInteger();
    AtomicInteger applyB = new AtomicInteger();
    ContextPropagationOperator opA = threadLocalOperator(CONTEXT_TAG, applyA);
    ContextPropagationOperator opB = threadLocalOperator(SECOND_TAG, applyB);

    ContextPropagationOperator snapshotA = captureWith(CONTEXT_TAG, "req-A", opA);
    ContextPropagationOperator snapshotB = captureWith(CONTEXT_TAG, "req-B", opA);

    // Composing a snapshot with another operator in both orders and capturing again must not
    // StackOverflowError or collide on trampoline frames.
    ContextPropagationOperator composedSnapshot =
        captureWith(SECOND_TAG, "sec-2", runnable -> snapshotA.apply(opB.apply(runnable)));
    ContextPropagationOperator reverseComposedSnapshot =
        captureWith(SECOND_TAG, "sec-2", runnable -> opB.apply(snapshotA.apply(runnable)));

    for (ContextPropagationOperator candidate :
        new ContextPropagationOperator[] {composedSnapshot, reverseComposedSnapshot}) {
      AtomicReference<@Nullable String> first = new AtomicReference<>();
      AtomicReference<@Nullable String> second = new AtomicReference<>();
      candidate
          .apply(() -> {
            first.set(CONTEXT_TAG.get());
            second.set(SECOND_TAG.get());
          })
          .run();
      assertThat(first.get()).isEqualTo("req-A");
      assertThat(second.get()).isEqualTo("sec-2");
      assertThat(CONTEXT_TAG.get()).isNull();
      assertThat(SECOND_TAG.get()).isNull();
    }

    // Two distinct snapshots nested via apply-composition and nested run() do not interfere.
    AtomicReference<@Nullable String> composedInner = new AtomicReference<>();
    snapshotA.apply(snapshotB.apply(() -> composedInner.set(CONTEXT_TAG.get()))).run();
    assertThat(composedInner.get()).isEqualTo("req-B");

    AtomicReference<@Nullable String> nestedInner = new AtomicReference<>();
    AtomicReference<@Nullable String> outerAfterInner = new AtomicReference<>();
    snapshotA
        .apply(() -> {
          assertThat(CONTEXT_TAG.get()).isEqualTo("req-A");
          nestedInner.set(runAndRead(snapshotB, CONTEXT_TAG));
          outerAfterInner.set(CONTEXT_TAG.get());
        })
        .run();
    assertThat(nestedInner.get()).isEqualTo("req-B");
    assertThat(outerAfterInner.get()).isEqualTo("req-A");
    assertThat(CONTEXT_TAG.get()).isNull();

    // Invoking an inner snapshot (both normal and throwing-then-caught, plus same-snapshot
    // re-entry) BEFORE the outer trampoline dereferences must restore the outer TaskFrame rather
    // than wiping ACTIVE_TASKS.
    AtomicInteger innerRuns = new AtomicInteger();
    AtomicInteger sameSnapshotInnerRuns = new AtomicInteger();
    AtomicInteger outerRuns = new AtomicInteger();
    AtomicReference<ContextPropagationOperator> selfSnapshotRef = new AtomicReference<>();
    AtomicBoolean reentered = new AtomicBoolean();
    ContextPropagationOperator preDereferenceNestingOp =
        trampoline ->
            () -> {
              if (reentered.compareAndSet(false, true)) {
                snapshotB.apply(innerRuns::incrementAndGet).run();
                IllegalStateException innerBoom = new IllegalStateException("inner boom");
                Runnable throwingInner =
                    snapshotB.apply(() -> {
                      throw innerBoom;
                    });
                assertThat(assertThrows(IllegalStateException.class, throwingInner::run))
                    .isSameInstanceAs(innerBoom);
                selfSnapshotRef.get().apply(sameSnapshotInnerRuns::incrementAndGet).run();
              }
              trampoline.run();
            };
    ContextPropagationOperator outerSnapshot = preDereferenceNestingOp.captureCurrent();
    selfSnapshotRef.set(outerSnapshot);
    outerSnapshot.apply(outerRuns::incrementAndGet).run();
    assertThat(innerRuns.get()).isEqualTo(1);
    assertThat(sameSnapshotInnerRuns.get()).isEqualTo(1);
    assertThat(outerRuns.get()).isEqualTo(1);
    assertThat(applyA.get()).isEqualTo(2);
    assertThat(applyB.get()).isEqualTo(2);
  }

  @Test
  public void captureCurrent_unwindsTaskFrameAfterNormalTargetThrowAndInstallFailure() {
    // Capture the internal trampoline passed to operator.apply(...) to verify frame unwinding
    // strictly through public API behavior (without touching private fields).
    AtomicReference<Runnable> capturedTrampoline = new AtomicReference<>();
    AtomicBoolean failInstall = new AtomicBoolean();
    IllegalStateException installBoom = new IllegalStateException("install boom");
    ContextPropagationOperator probeOp =
        trampoline -> {
          capturedTrampoline.set(trampoline);
          return () -> {
            if (failInstall.get()) {
              throw installBoom;
            }
            trampoline.run();
          };
        };
    ContextPropagationOperator snapshot = probeOp.captureCurrent();
    Runnable staleTrampoline = capturedTrampoline.get();

    // 1. After normal completion, task frame is unwound so stale trampoline fails fast.
    AtomicInteger runs = new AtomicInteger();
    snapshot.apply(runs::incrementAndGet).run();
    assertThat(runs.get()).isEqualTo(1);
    assertThat(assertThrows(IllegalStateException.class, staleTrampoline::run))
        .hasMessageThat()
        .contains("outside snapshot execution");

    // 2. After target throw, task frame is unwound.
    IllegalStateException targetBoom = new IllegalStateException("target boom");
    Runnable throwingTarget =
        snapshot.apply(() -> {
          throw targetBoom;
        });
    assertThat(assertThrows(IllegalStateException.class, throwingTarget::run))
        .isSameInstanceAs(targetBoom);
    assertThat(assertThrows(IllegalStateException.class, staleTrampoline::run))
        .hasMessageThat()
        .contains("outside snapshot execution");

    // 3. After install failure (before trampoline.run()), task frame is still unwound.
    failInstall.set(true);
    Runnable neverRun = snapshot.apply(() -> fail("target must not run on install failure"));
    assertThat(assertThrows(IllegalStateException.class, neverRun::run))
        .isSameInstanceAs(installBoom);
    assertThat(assertThrows(IllegalStateException.class, staleTrampoline::run))
        .hasMessageThat()
        .contains("outside snapshot execution");
  }

  @Test
  public void captureCurrent_rejectsNullsAndPropagatesCaptureFailures() {
    ContextPropagationOperator returnsNull = runnable -> null;
    NullPointerException npe =
        assertThrows(NullPointerException.class, returnsNull::captureCurrent);
    assertThat(npe).hasMessageThat().contains("returned null");

    IllegalStateException captureFailure = new IllegalStateException("capture boom");
    ContextPropagationOperator throwsOnCapture =
        runnable -> {
          throw captureFailure;
        };
    assertThat(assertThrows(IllegalStateException.class, throwsOnCapture::captureCurrent))
        .isSameInstanceAs(captureFailure);

    // Invoking the trampoline outside snapshot execution (e.g., eagerly in apply) fails fast.
    ContextPropagationOperator eagerInvoker =
        runnable -> {
          runnable.run();
          return runnable;
        };
    IllegalStateException eagerError =
        assertThrows(IllegalStateException.class, eagerInvoker::captureCurrent);
    assertThat(eagerError).hasMessageThat().contains("outside snapshot execution");

    ContextPropagationOperator snapshot = ((ContextPropagationOperator) r -> r).captureCurrent();
    assertThrows(NullPointerException.class, () -> snapshot.apply(null));
    assertThrows(NullPointerException.class, () -> snapshot.discard(null));
  }
}
