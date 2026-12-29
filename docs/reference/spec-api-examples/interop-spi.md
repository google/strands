# Strands Cross-Runtime Interoperability SPI — Illustrative Java API Examples

> [!IMPORTANT]
> **Non-Normative — Illustrative Only:** These Java API examples illustrate the
> behavior defined in [`spec/interop-spi.md`](../spec/interop-spi.md) using the Java API design
> ([`api-design.md`](../api-design.md)). They are **not** authoritative; if any example
> conflicts with [`spec/interop-spi.md`](../spec/interop-spi.md), the specification always wins.

---

## 1. Scope-Bound Managed Execution (`[INTEROP-SPI-SCOPE-1]`)

### `[INTEROP-SPI-SCOPE-1]` `ScopeHandle`: Bridged Child Strands (`tryAsync`) & Raw Continuation Slices (`tryDispatch`)

`StrandsInterop.tryCaptureOpenScopeHandle()` conditionally captures the current
*Open* Scope and a construction-time **Logical Context Snapshot** (returning
`Optional.empty()` when called on an `External-Thread` or inside a *Shutting
Down* Scope), allowing external adapters to submit work into that Scope from
any thread:

```java
// External-Thread capture returns Optional.empty() cleanly:
assert StrandsInterop.tryCaptureOpenScopeHandle().isEmpty();

AtomicReference<StrandsInterop.ScopeHandle> capturedRef = new AtomicReference<>();

Strands.concurrent(() -> {
  StrandsInterop.ScopeHandle scopeHandle =
      StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();
  capturedRef.set(scopeHandle);

  // 1. Bridged Child Strand (Cancel and Discard, Uniformly Undelivered):
  //    Submitted from an external adapter/callback thread into this Open Scope;
  //    returns Optional<StrandsFuture<T>> (empty once the Scope enters Shutting Down):
  CompletableFuture<String> deliveredFromExternal = new CompletableFuture<>();
  externalAdapterExecutor.execute(() -> {
    scopeHandle.tryAsync(() -> "bridged-child-result")
        .ifPresent(f -> f.addListener(() -> completeFromFuture(deliveredFromExternal, f), directExecutor()));
  });
  String bridgedResult = Strands.toStrand(deliveredFromExternal).await();
  assert "bridged-child-result".equals(bridgedResult);

  // 2. Raw Continuation Slice (Scope-owned Managed Execution without a Strand):
  //    Runs on a Scope-owned VT with the captured Scope as current Scope, emitting
  //    no [ENV-OBS-1] events; any non-absorbed throw (excluding stage-3
  //    Absorbable Cancellation Signifiers during Scope Shutdown per
  //    [CORE-FAIL-4] #2) escalates as UNHANDLED_CONTINUATION_SLICE_FAILURE.
  boolean dispatched = scopeHandle.tryDispatch(() -> {
    assert Strands.inScope(); // Executes inside the captured Scope.
    resumeContinuation();
  });
  assert dispatched;
  // Suspends on unrelated I/O while the Scope stays Open; assume the dispatched
  // slice runs before the Scope returns (returning early closes the Scope and
  // skips unstarted slices):
  doBlockingServiceCall();
  return null;
}).get();

// 3. Conditional Submission Refusal once the captured Scope is Shutting Down / Terminated:
assert capturedRef.get().tryAsync(() -> "too-late").isEmpty();
assert !capturedRef.get().tryDispatch(() -> {});
```

### `[INTEROP-SPI-SCOPE-1]` Uniformly Undelivered `tryAsync` Preserves `finally` Cleanup Bugs

Observing or attaching listeners to a `ScopeHandle.tryAsync` `StrandsFuture<T>`
never marks the underlying `Cancel and Discard` Child Strand **Delivered**, so
unexpected `finally` unwinding cleanup exceptions still surface via
`[ENV-ERR-1]`:

```java
// Inside an Environment capturing UEH escalations:
Strands.scope(() -> {
  StrandsInterop.ScopeHandle handle =
      StrandsInterop.tryCaptureOpenScopeHandle().orElseThrow();

  StrandsFuture<String> future = handle.tryAsync(() -> {
    try {
      return doBlockingWork();
    } finally {
      flushAndThrowCleanupBug(); // Throws IllegalStateException("cleanup-bug")
    }
  }).orElseThrow();

  // Even when an external adapter calls non-joining cancel(true) and attaches a listener:
  future.addListener(() -> {
    if (future.isCancelled()) {
      // Direct cancel(true) resolves ListenableFuture immediately before finally runs.
      cancelDownstreamAdapter();
    }
  }, directExecutor());

  // Suspends on unrelated I/O; assume the bridged Child Strand entered its try-block:
  doBlockingServiceCall();
  future.cancel(true); // Resolves future immediately and interrupts Child Strand (unwinds at Scope exit join)
  return "early-return";
  // Scope exit joins the Child Strand; "cleanup-bug" escalates to [ENV-ERR-1]
  // as UNDELIVERED_CANCELLATION_CLEANUP_FAILURE rather than being silently lost.
});
```

---

## 2. Independent Top-Level Scopes & Permit-Sharing Callback Turns (`[INTEROP-SPI-TOPLEVEL-1]`, `[INTEROP-SPI-PAIRED-1]`)

### `[INTEROP-SPI-TOPLEVEL-1]` `ExecutionTreeHandle`: Snapshot-Free Capture & Outliving Main

`StrandsInterop.findCurrentExecutionTreeHandle()` returns a handle from **any**
current Scope (even an inner *Shutting Down* Child Scope whose enclosing
Execution Tree is still *Active*, returning `Optional.empty()` on an
`External-Thread`) and captures **no** Logical Context Snapshot (each
`tryRunIndependentTopLevelScope` captures the submitting thread's Logical
Context at submission time):

```java
AtomicReference<StrandsFuture<String>> backgroundRef = new AtomicReference<>();
AtomicReference<StrandsInterop.ExecutionTreeHandle> treeRef = new AtomicReference<>();

StrandsFuture<String> mainFuture = Strands.concurrent(() -> {
  StrandsInterop.ExecutionTreeHandle treeHandle =
      StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow();
  treeRef.set(treeHandle);

  // Pure O(1) lookup of the current tree's resolved Environment (empty on External-Thread):
  Environment activeEnv = StrandsInterop.findCurrentEnvironment().orElseThrow();

  // Open an Independent Top-Level Scope sharing this Execution Tree's permit:
  StrandsFuture<String> extra =
      treeHandle.tryRunIndependentTopLevelScope(() -> {
        writePostResponseAudit(activeEnv);
        return "outlived-main";
      }).orElseThrow();
  backgroundRef.set(extra);

  // Main Scope returns immediately; Execution Tree stays Active until 'extra' finishes.
  return "main-response";
});

String mainResult = mainFuture.get();
String backgroundResult = backgroundRef.get().get();
assert "main-response".equals(mainResult);
assert "outlived-main".equals(backgroundResult);

// Conditional Submission Refusal once the Execution Tree reaches Terminated:
assert treeRef.get().tryRunIndependentTopLevelScope(() -> "too-late").isEmpty();
assert !treeRef.get().tryExecuteOnTaskScheduler(() -> {});
```

### `[INTEROP-SPI-PAIRED-1]` Unscoped Permit-Sharing Callback Turns

A companion runtime sharing an Execution Tree can conditionally enqueue
non-retaining synchronous unscoped turns onto the tree's Single-Execution Permit
via `tryExecuteOnTaskScheduler` (synchronously rejecting with
`IllegalStateException` under an unsafe parallel deployment override before
checking *Terminated* refusal, and escalating any unexpected escaping throw as
`UNHANDLED_CALLBACK_TURN_FAILURE`):

```java
Strands.concurrent(() -> {
  StrandsInterop.ExecutionTreeHandle treeHandle =
      StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow();
  List<String> sharedState = new ArrayList<>(); // Protected by Single-Execution Permit

  boolean enqueued = treeHandle.tryExecuteOnTaskScheduler(() -> {
    // Runs serialized under the tree's permit, outside any Strands Scope:
    assert !Strands.inScope();
    sharedState.add("from-permit-turn");
  });
  assert enqueued;
  // Suspends on unrelated I/O while the tree is Active; assume the queued turn runs
  // (non-retaining: turns still queued at Execution Tree Terminated are discarded):
  doBlockingServiceCall();
  return null;
}).get();
```

---

## 3. Tree-Owned Companion Attachments (`[INTEROP-SPI-ATTACH-1]`)

A tree-owned `Attachment` (`extends AutoCloseable`) is created once per
Execution Tree and closed once when the tree enters *Terminated* (after
all Top-Level Scopes finish):

```java
final class CompanionState implements StrandsInterop.Attachment {
  final AtomicBoolean closed = new AtomicBoolean(false);
  final StrandsInterop.ExecutionTreeHandle treeHandle;

  CompanionState(StrandsInterop.ExecutionTreeHandle treeHandle) {
    this.treeHandle = treeHandle;
  }

  @Override
  public void close() {
    closed.set(true);
  }
}

AtomicReference<CompanionState> observed = new AtomicReference<>();
Environment envWithAttachment =
    StrandsInterop.withAttachmentFactory(
        Environment.defaultEnvironment(), CompanionState::new);

Strands.concurrent(envWithAttachment, () -> {
  CompanionState state = (CompanionState) StrandsInterop.currentAttachment();
  assert state != null && !state.closed.get();
  observed.set(state);
  return "done";
}).get();

// All Top-Level Scopes terminated -> Execution Tree closed Attachment exactly once
// (any exception thrown by Attachment.close() during teardown escalates as
// COMPANION_ATTACHMENT_CLOSE_FAILURE):
assert observed.get().closed.get();
// Outside any current Scope, currentAttachment() throws IllegalStateException:
assertThrows(IllegalStateException.class, StrandsInterop::currentAttachment);

// Process-wide default attachment factory for newly started trees
// (unconditionally shadowed by Environment-configured withAttachmentFactory):
StrandsInterop.registerDefaultAttachmentFactory("companion-framework", CompanionState::new);
// Registering or clearing a distinct non-null, non-blank frameworkId while claimed
// throws IllegalStateException (null -> NPE, blank -> IAE);
// pass null with the claiming frameworkId to deregister and release the claim:
StrandsInterop.registerDefaultAttachmentFactory("companion-framework", null);
```

---

## 4. Pure External-Thread Ambient Execution Tree Discovery (`[INTEROP-SPI-DISCOVERY-1]`)

Host server frameworks expose their request Execution Tree read-only by
overriding `protected Environment.findAmbientExecutionTree()` (cross-package
delegating wrappers forward via `StrandsInterop.ambientExecutionTree(delegate)`).
Portable adapters check `StrandsInterop.findCurrentExecutionTreeHandle()` first
and fall back to `StrandsInterop.ambientExecutionTree([Environment])` only on
an `External-Thread` (which enforces `!Strands.inScope()`), owning their own
fallback or cancellation policy:

```java
// Provider side (inside a custom server Environment subclass):
final class RequestAwareEnvironment extends Environment {
  @Override
  protected Optional<StrandsInterop.ExecutionTreeHandle> findAmbientExecutionTree() {
    return Optional.ofNullable(REQUEST_TREE_LOCAL.get());
  }
}

// Caller side (portable adapter):
static <T extends @Nullable Object> StrandsFuture<T> submitAdaptive(
    @Nullable Environment explicitEnv, Task<T, ? extends Throwable> work) {
  Optional<StrandsInterop.ExecutionTreeHandle> targetTree =
      StrandsInterop.findCurrentExecutionTreeHandle()
          .or(() -> explicitEnv != null
              ? StrandsInterop.ambientExecutionTree(explicitEnv)
              : StrandsInterop.ambientExecutionTree());

  if (targetTree.isEmpty()) {
    // External-Thread with no ambient tree -> caller chooses standalone Execution Tree:
    return explicitEnv != null
        ? Strands.concurrent(explicitEnv, work)
        : Strands.concurrent(work);
  }
  // Strands-Thread or ambient tree exists -> join if Active, or choose policy on refusal:
  return targetTree.get()
      .tryRunIndependentTopLevelScope(work)
      .orElseGet(StrandsFuture::immediateCancelled);
}

// Calling ambientExecutionTree() on a Strands-Thread is rejected immediately
// (before [ENV-DEFAULT-2] resolution; pass an explicit Environment to concurrent()
// so tree launch itself does not resolve [ENV-DEFAULT-2] first):
Strands.concurrent(
    new Environment() {},
    () -> {
      assertThrows(IllegalStateException.class, StrandsInterop::ambientExecutionTree);
      return StrandsInterop.findCurrentExecutionTreeHandle().orElseThrow();
    }).get();
```

---

## Behaviors Intentionally Not Illustrated With Code

The following normative rules in [`spec/interop-spi.md`](../spec/interop-spi.md) are concurrency-race
or thread-interrupt-isolation invariants and are intentionally verified via
conformance tests rather than inline user-facing code snippets:

* **`[INTEROP-SPI-PAIRED-1]` Concurrent termination discard race & turn-thread
  interrupt isolation:** Atomically discarding already-enqueued Permit-Sharing
  Callback Turns if the Execution Tree enters *Terminated* before they acquire
  the Single-Execution Permit, and scrubbing executing-thread interrupt status
  between turns and carrier interrupt status on release.
