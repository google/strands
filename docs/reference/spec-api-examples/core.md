# Strands Core — Illustrative Java API Examples

> [!IMPORTANT]
> **Non-Normative — Illustrative Only:** These Java API examples illustrate the
> behavior defined in [`spec/core.md`](../spec/core.md) using the Java API design
> ([`api-design.md`](../api-design.md)). They are **not** authoritative; if any example
> conflicts with [`spec/core.md`](../spec/core.md), the specification always wins.

---

## 1. Execution Model & Mutual Exclusion (`[CORE-EXEC-*]`)

### `[CORE-EXEC-1..3]` Single-Execution Permit & Cooperative Interleaving

Within one Execution Tree, Strands interleave **only** at Suspension Points
(blocking I/O, contended locks, `await()`). Mutable local state shared across
sibling Strands in the same tree needs no locks because permit handoff
establishes *happens-before* visibility (`[CORE-EXEC-3]` #5), while scheduling
order between ready Strands remains non-deterministic (`[CORE-EXEC-5]`):

```java
StrandsFuture<List<String>> future = Strands.concurrent(() -> {
  List<String> log = new ArrayList<>(); // Safe within one Execution Tree.

  Strands.launch(() -> {
    log.add("a-1");
    fetchRemoteA(); // Blocking I/O Suspension Point -> yields permit
    log.add("a-2");
  });
  Strands.launch(() -> {
    // Serialized on the same permit; never races with 'a' and observes prior
    // permit-holder writes via Permit Handoff ([CORE-EXEC-3] #5, [CORE-EXEC-5]).
    // Anti-pattern: do NOT assert log.equals(List.of("a-1", "b-1", "a-2"))
    // because ready-Strand scheduling order is non-deterministic.
    log.add("b-1");
  });

  // Both launched Strands are Await and Report; normal Scope exit awaits both.
  return log;
});
// Calling future.get() after completion observes all mutations via [CORE-EXEC-3] #2.
// Note ([CORE-EXEC-2]): never call blocking Strands waits (e.g., await()) inside
// carrier-pinning frames (JNI/FFI callbacks or static <clinit> initializers),
// which would self-deadlock the Execution Tree.
```

### `[CORE-EXEC-4]` Separate Execution Trees Run in Parallel

Calling `Strands.concurrent(...)` inside an existing Scope creates an
**independent** Execution Tree with its own permit. Mutable state shared across
trees **does** require synchronization:

```java
AtomicInteger sharedCounter = new AtomicInteger(); // Synchronization required.

StrandsFuture<Integer> outer = Strands.concurrent(() -> {
  StrandsFuture<Integer> innerTree = Strands.concurrent(() -> {
    // Runs on a separate permit in parallel with 'outer'.
    return sharedCounter.incrementAndGet();
  });
  sharedCounter.incrementAndGet();
  Strands.toStrand(innerTree).await();
  return sharedCounter.get(); // Deterministically 2 after both trees complete
});
Integer total = outer.get();
```

---

## 2. Scopes, Visibility & Scope-Exit Policies (`[CORE-SCOPE-*]`)

### `[CORE-SCOPE-1]` Current Scope, Downward Visibility & Exact-Owning-Scope Policy

```java
// 1. External-Thread instantiation (outside any current Scope) is rejected:
assertThrows(IllegalStateException.class, () -> Strands.async(() -> 1));

// 2. Downward Outcome Access is allowed; upward and sibling access are rejected:
Strands.concurrent(() -> {
  Strand<String> parentStrand = Strands.async(() -> "from-parent");
  AtomicReference<Strand<String>> childRef = new AtomicReference<>();

  String seenInChild = Strands.scope(() -> {
    // OK: Child Scope can read an ancestor's Strand.
    Strand<String> inner = Strands.async(() -> "inner");
    childRef.set(inner);
    inner.await();
    return parentStrand.await();
  });

  // Upward access (reading a Child Scope's Strand from its parent) is rejected:
  assertThrows(IllegalStateException.class, () -> childRef.get().observeResultNow());

  // Sibling access (reading another sibling Child Scope's Strand) is also rejected:
  Strands.scope(() -> {
    assertThrows(IllegalStateException.class, () -> childRef.get().observeResultNow());
    return null;
  });

  // Exact-Owning-Scope Policy assignment is rejected from a Child Scope:
  Strand<String> outerStrand = Strands.async(() -> "outer");
  Strands.scope(() -> {
    assertThrows(IllegalStateException.class, outerStrand::onScopeExitAwaitAndReport);
    return null;
  });
  outerStrand.await();
  return seenInChild;
}).get();
```

### `[CORE-SCOPE-3..4]` The Three Scope-Exit Policies (`Unassigned`, `Await and Report`, `Cancel and Discard`)

```java
// 1. Unassigned (default on Strands.async): forgetting to deliver escalates
//    ONE aggregated UndeliveredStrandOutcomeException on Normal Scope Exit
//    ([ENV-ERR-1]):
Strands.scope(() -> {
  Strands.async(() -> "forgot to await"); // Undelivered Unassigned.
  return "normal-return"; // Return value preserved; UEH receives UNDELIVERED_STRAND_OUTCOME.
});

// 2. Await and Report (Strands.launch or .onScopeExitAwaitAndReport()):
//    Non-eager during body; fail-fast await on normal exit.
Strands.scope(() -> {
  Strands.launch(() -> {
    throw new IOException("background failure");
  });
  Strand<String> slowWork = Strands.async(this::fetchSlowReport)
      .onScopeExitAwaitAndReport();

  // Suspension Point yields the permit; body runs normally even if the
  // launched Strand already failed (non-eager).
  return fetchMainResponse();
  // On normal Scope exit: Normal-Exit Policy Actions fail fast on the failed
  // launched Strand (throws FailedTaskException(IOException)), immediately
  // aborting to Scope Shutdown which interrupts and joins slowWork.
});

// 3. Cancel and Discard (.onScopeExitCancelAndDiscard() or .cancel()):
//    Primary Outcome is discarded symmetrically on BOTH Normal and Exceptional
//    Scope Exits, while unexpected finally-block cleanup failures STILL surface.
Strands.scope(() -> {
  Strands.async(() -> {
    try {
      return warmCache();
    } finally {
      // If this throws IllegalStateException while unwinding, it is NOT discarded:
      // - Normal Scope Exit -> escalated via [ENV-ERR-1]
      //   UNDELIVERED_CANCELLATION_CLEANUP_FAILURE.
      // - Exceptional Scope Exit -> attached via addSuppressed onto the exiting
      //   failure here in Strands.scope(...) (in general per [CORE-SCOPE-4]
      //   Part 2: attached onto the exiting failure or a Cancelling Strand's
      //   promised stop cause, escalating only when an externally cancelled
      //   Top-Level Scope returns normally).
    }
  }).onScopeExitCancelAndDiscard();

  // Suspension Point yields the permit so warmCache() starts (and is still
  // running when the Scope returns):
  return handleRequest();
});

// 4. Monotonic Scope-Exit Policy lattice (Unassigned -> Await and Report ->
//    Cancel and Discard): repeating the same policy is idempotent, while
//    promoting Cancel and Discard back to Await and Report is rejected with ISE:
Strands.scope(() -> {
  Strand<String> s = Strands.async(() -> "x")
      .onScopeExitAwaitAndReport()
      .onScopeExitAwaitAndReport() // Idempotent
      .onScopeExitCancelAndDiscard();
  assertThrows(IllegalStateException.class, s::onScopeExitAwaitAndReport);
  return null;
});
```

### `[CORE-SCOPE-4]` Exceptional Scope Exit, Scope Shutdown & `Cancel and Discard` Symmetry

```java
// Exceptional Scope Exit attaches Undelivered Unassigned/Await-and-Report
// failures as suppressed, while discarding primary outcomes of Cancel and
// Discard Strands symmetrically on BOTH Normal and Exceptional Scope Exits:
try {
  Strands.scope(() -> {
    Strand<String> unassignedFail = Strands.async(() -> {
      throw new IOException("child-io-error");
    });
    Strand<String> discardedFail = Strands.<String>async(() -> {
      throw new IllegalArgumentException("discarded-speculative-error");
    }).onScopeExitCancelAndDiscard();
    Strand<String> inFlight = Strands.async(this::fetchSlowReport);

    // Suspends on unrelated I/O; assume unassignedFail and discardedFail have failed
    // while inFlight is still running before throw:
    doBlockingServiceCall();
    throw new IllegalStateException("body-failed");
    // Scope Shutdown transitions the closing Scope to Shutting Down (rejecting
    // further instantiation on it) and transitions inFlight ->
    // State.SCOPE_SHUTDOWN (cause: ScopeShutdownException).
  });
} catch (IllegalStateException primary) {
  // primary.getSuppressed() contains IOException("child-io-error"),
  // NOT IllegalArgumentException("discarded-speculative-error").
}
```

### `[CORE-SCOPE-5]` Inline Child Scopes: Thread/Lock Identity, Typed Checked `X` & Teardown Isolation

```java
ReentrantLock lock = new ReentrantLock();
Strands.concurrent(() -> {
  Thread outerThread = Thread.currentThread();
  Strand<String> outerWork = Strands.async(this::fetchOuterWork);
  lock.lock();
  try {
    // Escaping checked exception X propagates unwrapped directly out of Strands.scope:
    assertThrows(IOException.class, () -> Strands.scope(() -> {
      // Same Virtual Thread, same ReentrantLock ownership, same Logical Context.
      assert outerThread == Thread.currentThread();
      assert lock.isHeldByCurrentThread();
      // Downward visibility lets the Child Scope observe and await ancestor 'outerWork':
      Optional<Result<String>> outerPeek = outerWork.observeResultNow();
      assert outerPeek.isEmpty();
      Strands.async(outerWork::await); // Child waiter is stopped by Child Scope Shutdown (SCOPE_SHUTDOWN)
      // Suspend so the child Strand acquires the permit and begins awaiting 'outerWork':
      doBlockingServiceCall();
      throw new IOException("child-checked-error");
    }));
  } finally {
    lock.unlock();
  }
  // Teardown Isolation: Child Scope Shutdown stopped the inner waiter, NOT 'outerWork':
  return outerWork.await();
}).get();
```

### `[CORE-SCOPE-6..7]` `StrandsFuture<T>`: Cancellation, Termination Joins, Listeners & Escaped `CancellationException`

```java
AtomicBoolean cleanupDone = new AtomicBoolean(false);

StrandsFuture<String> handle = Strands.concurrent(() -> {
  try {
    return doLongRunningWork();
  } finally {
    cleanupDone.set(true);
  }
});

// Assume the Top-Level Scope is currently running inside its try-block:

// Non-blocking termination listener: unlike ListenableFuture.addListener (which
// fires immediately on cancel()), addTerminationListener fires once finally
// finishes and the Scope reaches Terminated ([CORE-EXEC-3] #2):
handle.addTerminationListener(() -> {
  assert cleanupDone.get();
}, directExecutor());

// Bounded joining cancellation (unconditionally interrupts; idempotent in a retry loop):
boolean finished = handle.cancelAndAwaitTermination(Duration.ofSeconds(2));
if (!finished) {
  handle.awaitTermination(); // Wait unboundedly for Terminated
}
assert cleanupDone.get(); // Guaranteed true via [CORE-EXEC-3] #2 happens-before.
assert handle.isCancelled();

// Escaped internal CancellationException FAILS the handle rather than cancelling it:
StrandsFuture<String> internalCancel = Strands.concurrent(() -> {
  throw new CancellationException("internal-failure");
});
ExecutionException ee = assertThrows(ExecutionException.class, internalCancel::get);
assert internalCancel.isDone() && !internalCancel.isCancelled();
assert ee.getCause() instanceof CancellationException;
// Note ([CORE-SCOPE-6]): cancelling Main's StrandsFuture cancels ONLY Main; any
// peer Independent Top-Level Scope on the same tree continues uncancelled until done.
```

---

## 3. Strand Lifecycle, Await, Observe & Control (`[CORE-STRAND-*]`)

### `[CORE-STRAND-1]` Eight Public States, `CANCELLING` Unwinding & User-Thrown `CancellationException`

```java
// 1. User-thrown CancellationException / TimeoutException / InterruptedException /
//    ScopeShutdownException enters general State.FAILED (never CANCELLED/TIMED_OUT/SCOPE_SHUTDOWN):
Strand<String> userCancel = Strands.async(() -> {
  throw new CancellationException("downstream RPC cancelled");
});
Result<String> r = userCancel.awaitResult();
assert userCancel.state() == Strand.State.FAILED;
assert r.failure() instanceof CancellationException;

// 2. Cancelling a VT-backed Strand moves it through State.CANCELLING while
//    unwinding its finally block, entering State.CANCELLED only once settled:
Strand<@Nullable Void> unwinding = Strands.async(() -> {
  try {
    awaitBackendStream();
  } finally {
    closeSocketGracefully(); // While running: state() == CANCELLING, isTerminal() == false
  }
  return null;
});
// Suspends on unrelated I/O; assume 'unwinding' is RUNNING inside its try-block:
doBlockingServiceCall();
unwinding.cancel(); // Non-blocking. Returns immediately (policy -> Cancel and Discard).
// observeResultNow() returns Optional.empty() until finally completes.
Result<@Nullable Void> finalOutcome = unwinding.awaitResult(); // Joins until Terminal.
assert unwinding.state() == Strand.State.CANCELLED;
assert unwinding.state().isTerminal();

// 3. Multi-caller repeatability:
Strand<Object> repeatable = Strands.async(Object::new);
Object firstRef = repeatable.await();
Object secondRef = repeatable.await();
assert firstRef == secondRef; // Identical memoized reference.

// 4. First early-termination trigger wins atomically while CANCELLING:
Strand<String> cancelled = Strands.async(this::callBackend);
cancelled.cancel(); // Non-blocking: immediately locks CANCELLING (CANCELLED).
cancelled.observeResultCancellingAfter(Duration.ZERO); // Losing trigger: keeps CANCELLED.

Result<String> cancelledResult = cancelled.awaitResult();
assert cancelledResult.failure() instanceof CancellationException;
assert cancelled.state() == Strand.State.CANCELLED;
```

### `[CORE-STRAND-2]` Implicit Child Scope Confines Nested Work

```java
Strand<String> parent = Strands.async(() -> {
  // Nested Strands spawned inside 'parent' are owned by parent's implicit
  // Child Scope - they are guaranteed to terminate BEFORE 'parent' becomes Terminal.
  Strands.launch(() -> writeAuditEntry());
  return "ok";
});
String value = parent.await();
// Audit entry is guaranteed finished before parent.await() returns ([CORE-EXEC-3] #4).
```

### `[CORE-STRAND-3]` Bridging External Execution (`Strands.toStrand`)

```java
// 1. Failed Future unwraps ExecutionException into exact root cause:
CompletableFuture<String> failedFuture = CompletableFuture.failedFuture(new IOException("rpc"));
Result<String> bridgedFail = Strands.toStrand(failedFuture).awaitResult();
assert bridgedFail.failure() instanceof IOException;

// 2. Externally cancelled Future enters general State.FAILED (NOT State.CANCELLED):
CompletableFuture<String> externallyCancelled = new CompletableFuture<>();
externallyCancelled.cancel(true);
Strand<String> extStrand = Strands.toStrand(externallyCancelled);
Result<String> extResult = extStrand.awaitResult();
assert extResult.failure() instanceof CancellationException;
assert extStrand.state() == Strand.State.FAILED;

// 3. Strands-initiated cancel forwards future.cancel(true) synchronously (non-joining);
//    finalization may complete asynchronously, so await before observing CANCELLED:
CompletableFuture<String> pending = new CompletableFuture<>();
Strand<String> bridged = Strands.toStrand(pending);
bridged.cancel();
assert pending.isCancelled();
Result<String> cancelledResult = bridged.awaitResult();
assert cancelledResult.isFailed();
assert bridged.state() == Strand.State.CANCELLED;
```

### `[CORE-STRAND-4..6]` Await vs. Observe vs. Deadline-Cancelling Operations

```java
Strand<@Nullable String> slow = Strands.async(() -> fetchFromRemote());

// 1. Pure passive observation (NEVER mutates 'slow' or its policy):
Optional<Result<@Nullable String>> peek = slow.observeResultNow();
Optional<Result<@Nullable String>> polled = slow.observeResultFor(Duration.ofMillis(20));
// If still running: polled is Optional.empty(), slow keeps running untouched.
// If Succeeded with null: polled is Optional.of(Result.ofValue(null)) (no NPE).

// 2. Bounded Deadline Observe (waits up to 50 ms; on expiry initiates TIMED_OUT
//    and returns empty without waiting for unwinding):
Optional<Result<@Nullable String>> bounded =
    slow.observeResultCancellingAfter(Duration.ofMillis(50));
// On expiry: policy -> Cancel and Discard, initiates TIMED_OUT (CANCELLING),
// returns Optional.empty() immediately.

// 3. Blocking Deadline Await (composes observeResultCancellingAfter + await):
Strand<String> rpc = Strands.async(() -> callBackend());
try {
  String resp = rpc.awaitCancellingAfter(Duration.ofMillis(100));
} catch (FailedTaskException e) {
  // On timeout: waited until rpc finished CANCELLING unwinding.
  // rpc.state() == State.TIMED_OUT, e.getCause() instanceof TimeoutException,
  // and any non-absorbed finally-block cleanup failure ([CORE-FAIL-4] #2) is in
  // e.getCause().getSuppressed().
}

// 4. Duration.ZERO is ALWAYS an immediate 0 ms deadline (never "infinite"):
Strand<String> pending = Strands.async(this::callBackend);
Result<String> immediateTimeout = pending.awaitResultCancellingAfter(Duration.ZERO);
assert pending.state() == Strand.State.TIMED_OUT;
```

### `[CORE-STRAND-5]` Cancellation Shield (`Strands.shield`)

```java
Strand<Config> sharedConfig = Strands.async(this::loadExpensiveConfig);

// Wrap sharedConfig in a strictly one-way pure-coordination shield before
// handing to a timeout-bounded caller:
Strand<Config> shielded = Strands.shield(sharedConfig);
Optional<Result<Config>> quick = shielded.observeResultCancellingAfter(Duration.ofMillis(5));
// Strictly one-way: accessing, delivering, cancelling, timing out, or discarding
// 'shielded' never mutates 'sharedConfig', its policy, or its Outcome Delivered
// status (the caller / Owning Scope remains responsible for accounting for it):
Config config = sharedConfig.await();
```

---

## 4. Failure Wrapping, Interruption & `Result<T>` (`[CORE-FAIL-*]`)

### `[CORE-FAIL-1]` Single-Layer `FailedTaskException` Wrapping & Unwrap Normalization

```java
Strand<String> inner = Strands.async(() -> {
  throw new IOException("disk full");
});
Strand<String> outer = Strands.async(() -> inner.await()); // Throws FailedTaskException(IOException)

// Boundary unwrap prevents FailedTaskException(FailedTaskException(IOException)):
Result<String> outerResult = outer.awaitResult();
assert outerResult.failure() instanceof IOException; // Unwrapped directly.

try {
  outer.await();
} catch (FailedTaskException e) {
  assert e.getCause() instanceof IOException; // Exactly one wrapper layer.
}
```

### `[CORE-FAIL-2]` Cooperative Interruption, Waiter Detachment & Fast Paths

```java
// 1. Waiter interruption detaches cleanly without mutating the target Strand:
Strand<String> target = Strands.async(this::fetchTargetData);

Strand<@Nullable Void> waiter = Strands.async(() -> {
  try {
    target.await(); // Parked waiter
  } catch (InterruptedException e) {
    // Waiter detached cleanly; target was NOT cancelled.
    throw e;
  }
  return null;
});

// Suspends on unrelated I/O; assume 'waiter' is parked inside target.await():
doBlockingServiceCall();
waiter.cancel();
waiter.awaitResult();
assert waiter.state() == Strand.State.CANCELLED;
String targetValue = target.await();
assert targetValue != null; // Target survived untouched.

// 2. Running Strand throwing InterruptedException directly enters State.FAILED
//    preserving that exact instance (not State.CANCELLED or State.SCOPE_SHUTDOWN):
Strand<String> directInterrupt = Strands.async(() -> {
  throw new InterruptedException("explicit-ie");
});
Result<String> ieRes = directInterrupt.awaitResult();
assert directInterrupt.state() == Strand.State.FAILED;
assert "explicit-ie".equals(ieRes.failure().getMessage());

// 3. Pre-interrupted caller: non-cancelling fast paths (observeResultNow, already-
//    Terminal await) succeed without checking interrupt, whereas mutating
//    observeResultCancellingAfter(Duration.ZERO) checks interrupt BEFORE timing out:
Thread.currentThread().interrupt();
try {
  Optional<Result<String>> peeked = directInterrupt.observeResultNow();
  assert peeked.isPresent(); // Already Terminal: succeeds.
  Result<String> fastResult = directInterrupt.awaitResult();
  assert fastResult.isFailed(); // Already Terminal: skips interrupt check.

  Strand<String> nonTerminal = Strands.async(this::fetchTargetData);
  assertThrows(InterruptedException.class,
      () -> nonTerminal.observeResultCancellingAfter(Duration.ZERO));
  assert !Thread.currentThread().isInterrupted(); // Flag cleared on throw; 'nonTerminal' NOT timed out.
  nonTerminal.cancel();
} finally {
  Thread.interrupted();
}
```

### `[CORE-FAIL-3]` Containerized Pure `Result<T>` Combinators, `runCatching` & `get*` Terminals

```java
// Result.runCatching captures failures into Result.Failed (stripping outer
// FailedTaskException wrappers) while rethrowing direct InterruptedException:
Result<String> local = Result.runCatching(() -> parsePayload(rawBytes));
String recovered = local
    .ifOk(v -> recordSuccess(v))
    .recover(IllegalArgumentException.class, _ -> "fallback-parsed")
    .fold(v -> v, e -> "failed:" + e.getMessage());

Result<String> primary = Strands.async(this::fetchPrimary)
    .awaitResultCancellingAfter(Duration.ofMillis(50));

// Pure Result<T> chaining (ifFailed / throwIf / flatRecover / flatMap) + get* terminal:
String finalValue = primary
    .ifFailed(e -> logPrimaryFailure(e))
    .throwIf(IllegalArgumentException.class) // 1-arg: rethrows matched type directly
    .throwIf(SecurityException.class, e -> new IllegalStateException("auth failed", e))
    .flatRecover(
        TimeoutException.class,
        _ -> Strands.async(this::fetchFallback).awaitResultCancellingAfter(Duration.ofMillis(50)))
    .flatMap(v -> Strands.async(() -> enrich(v)).awaitResultCancellingAfter(Duration.ofMillis(30)))
    .getOrElse(e -> "fallback:" + e.getClass().getSimpleName());

// Direct factory construction & custom exception translation via getOrThrow:
Result<String> syntheticFailure = Result.ofFailure(new IOException("unavailable"));
assertThrows(
    IllegalStateException.class,
    () -> syntheticFailure.getOrThrow(e -> new IllegalStateException("fetch failed", e)));

// Exhaustive switch pattern matching over Result.Ok / Result.Failed, propagating
// unmatched failures via Result.Failed.asWrappedException():
boolean exists =
    switch (Strands.async(this::statEntry).awaitResultCancellingAfter(Duration.ofMillis(50))) {
      case Result.Ok(_) -> true;
      case Result.Failed(FileNotFoundException _) -> false;
      case Result.Failed<?> f -> throw f.asWrappedException();
    };
```

### `[CORE-FAIL-4]` Absorbed Cancellation Signifiers vs. Suppressed Cleanup Failures While `CANCELLING`

```java
// While a Strand is CANCELLING, expected cancellation signifiers
// (InterruptedException, ScopeShutdownException, CancellationException) are
// absorbed per [CORE-FAIL-4] #2, while unexpected non-absorbed cleanup failures
// (such as a throwing close() suppressed onto InterruptedException) attach via
// addSuppressed onto the locked stop cause (preserving State.CANCELLED):
Strand<String> cancelling = Strands.async(() -> {
  try (AutoCloseable _ = () -> { throw new IllegalStateException("close-bug"); }) {
    return awaitBackendStream(); // Throws InterruptedException when cancelled (absorbed)
  }
});
// Suspends on unrelated I/O; assume 'cancelling' is running inside its try-block:
doBlockingServiceCall();
cancelling.cancel();
Result<String> r = cancelling.awaitResult();
assert cancelling.state() == Strand.State.CANCELLED;
assert r.failure() instanceof CancellationException;
assert r.failure().getSuppressed()[0] instanceof IllegalStateException;
```

---

## Behaviors Intentionally Not Illustrated With Code

The following normative rules in [`spec/core.md`](../spec/core.md) are runtime-internal,
JVM/GC-dependent, or timing-sensitive, and are intentionally verified via
conformance tests rather than inline user-facing code snippets:

* **`[CORE-EXEC-1]` Fail-closed scheduler rejection & non-starving deadlines:**
  Rejecting Execution Tree or Managed Execution launches when custom Virtual
  Thread scheduling is unavailable (unless explicitly overridden via the opt-in
  unsafe parallel deployment override), and firing off-permit deadline timers
  even under compute-bound loops.
* **`[CORE-EXEC-2]` Carrier-pinning self-deadlock:** Blocking while pinning the
  carrier thread prevents the Single-Execution Permit from yielding (noted
  inline above).
* **`[CORE-EXEC-3]` #1, #3 Memory visibility (*happens-before*):** Low-level
  cross-thread visibility edges across Scope Entry and Execution Entry.
* **`[CORE-EXEC-5]` Non-deterministic Virtual Thread scheduling order:**
  Concurrent Strands are not guaranteed to execute in launch order (flagged in
  the anti-pattern comment above).
* **`[CORE-EXEC-6]` Full 5-stage Managed Execution VT envelope choreography:**
  Exact ordering of pre-cancel check (`discard`), Logical Context install,
  body + Scope close, unconditional context restore, and **Terminal** /
  *Terminated* publication (individual observables are illustrated across
  `core.md` and [`environment.md`](environment.md)).
* **`[CORE-SCOPE-2]` Bounded Runtime Retention:** Releasing runtime tracking
  references to Terminal Strands with no remaining Scope-exit obligation before
  Scope close, and to completed Top-Level Scopes before Execution Tree
  termination.
* **`[CORE-SCOPE-4]` Part 1 #3 Uninterruptible Exit Join interrupt deferral:**
  Deferring and restoring a thread interrupt on the Scope's Virtual Thread
  across uninterruptible Scope Exit Join until all child Strands settle.
