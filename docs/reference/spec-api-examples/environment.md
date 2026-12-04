# Strands Environment, Context & Observability — Illustrative Java API Examples

> [!IMPORTANT]
> **Non-Normative — Illustrative Only:** These Java API examples illustrate the
> behavior defined in [`spec/environment.md`](../spec/environment.md) using the Java API design
> ([`api-design.md`](../api-design.md)). They are **not** authoritative; if any example
> conflicts with [`spec/environment.md`](../spec/environment.md), the specification always wins.

---

## 1. Environment Selection & Priority Discovery (`[ENV-DEFAULT-*]`)

### `[ENV-DEFAULT-1]` Three-Level Selection Precedence

Selection order for every new Execution Tree is **explicit `Environment` →
current enclosing Scope's `Environment` → Default `Environment`**:

```java
Environment customEnv = new Environment() {
  @Override
  public TimingMode timingMode() {
    return TimingMode.FULL;
  }
};

// 1. Explicit Environment supersedes everything (never resolves Default Environment):
Strands.concurrent(customEnv, () -> {
  // 2. Nested Strands.concurrent(task) inherits 'customEnv' from the enclosing Scope
  //    while running on an independent Execution Tree ([CORE-EXEC-4]):
  StrandsFuture<String> nested = Strands.concurrent(() -> "inherits-customEnv");
  return Strands.toStrand(nested).await();
}).get();

// 3. Out-of-Scope call with no explicit Environment resolves the process-wide Default:
StrandsFuture<String> defaultTree = Strands.concurrent(() -> "uses-default-env");

// 4. Single-Base Policy Overlay (replaces selected knobs while forwarding the
//    atomic platform bundle: ContextPropagationOperator, findAmbientExecutionTree,
//    and attachment factory from the resolved base):
Environment fullTimingOverlay = Environment.configureOverlay()
    .timingMode(TimingMode.FULL)
    .unhandledExceptionHandler((source, cause) -> recordEscalation(source, cause))
    .overlay(Environment.defaultEnvironment());
Strands.concurrent(fullTimingOverlay, () -> "inherits-platform-context-with-full-timing").get();

// Overlays can also reset listener or escalation hooks back to built-in defaults:
Environment silentResetOverlay = Environment.configureOverlay()
    .eventListener(EventListener.EMPTY)
    .unhandledExceptionHandler(Environment.UnhandledExceptionHandler.DEFAULT)
    .overlay(fullTimingOverlay);
```

### `[ENV-DEFAULT-2]` Registering an `EnvironmentProvider` & Override Property

```java
// Registered in META-INF/services/com.google.async.strands.EnvironmentProvider
// (registering Environment directly is rejected with IllegalStateException):
public final class AppEnvironmentProvider implements EnvironmentProvider {
  @Override
  public Priority priority() {
    // Priority tiers: APPLICATION > FRAMEWORK > PLATFORM.
    // Multiple providers at the winning (highest non-empty) tier fail resolution
    // unless overridden; collisions in superseded lower tiers are ignored.
    return Priority.APPLICATION;
  }

  @Override
  public Environment get() {
    return MY_APP_ENVIRONMENT;
  }
}

// JVM flag overrides (evaluated before priority selection):
// -Dcom.google.async.strands.defaultEnvironmentProvider=none
// -Dcom.google.async.strands.defaultEnvironmentProvider=com.example.AppEnvironmentProvider
```

---

## 2. Logical Context Propagation (`[ENV-CTX-1]`)

### `[ENV-CTX-1]` Direct Launch, Deferred Snapshots (`captureCurrent`) & Unconditional Restore

```java
// Custom Logical Context carrier backed by a ThreadLocal:
static final ThreadLocal<@Nullable String> REQUEST_ID = new ThreadLocal<>();

ContextPropagationOperator requestIdPropagator = new ContextPropagationOperator() {
  @Override
  public Runnable apply(Runnable runnable) {
    // Phase 1 (Capture): runs synchronously on initiating thread before VT creation.
    return wrapWithId(REQUEST_ID.get(), runnable);
  }

  @Override
  public ContextPropagationOperator captureCurrent() {
    // Produces a reusable Logical Context Snapshot for deferred execution
    // (e.g., StrandsInterop ScopeHandle):
    @Nullable String snapshot = REQUEST_ID.get();
    return runnable -> wrapWithId(snapshot, runnable);
  }

  private Runnable wrapWithId(@Nullable String captured, Runnable runnable) {
    return () -> {
      // Phase 2 (Install): runs on target VT AFTER [CORE-EXEC-6] #1 pre-cancel check.
      @Nullable String previous = REQUEST_ID.get();
      if (captured == null) {
        REQUEST_ID.remove();
      } else {
        REQUEST_ID.set(captured);
      }
      try {
        runnable.run();
      } finally {
        // Phase 3 (Unconditional Restore): runs BEFORE Strand Terminal / Scope Terminated.
        if (previous == null) {
          REQUEST_ID.remove();
        } else {
          REQUEST_ID.set(previous);
        }
      }
    };
  }
};

Environment ctxEnv = new Environment() {
  @Override
  public Optional<ContextPropagationOperator> contextPropagationOperator() {
    return Optional.of(requestIdPropagator);
  }
};

REQUEST_ID.set("req-42");
try {
  @Nullable String observed = Strands.concurrent(ctxEnv, () -> {
    // Child Managed Execution Strand captures "req-42" synchronously at launch:
    Strand<@Nullable String> child = Strands.async(() -> REQUEST_ID.get());

    // Explicit lexical Child Scope stays on the same VT (no capture/install overhead):
    @Nullable String inline = Strands.scope(() -> REQUEST_ID.get());
    assert "req-42".equals(inline);

    return child.await();
  }).get();
  assert "req-42".equals(observed);
} finally {
  REQUEST_ID.remove();
}
```

### `[ENV-CTX-1]` #1–#3 Failure Semantics Across Phases

```java
// 1. Capture throws synchronously -> launch is rejected without mutating Scope state:
Environment failingCapture = new Environment() {
  @Override
  public Optional<ContextPropagationOperator> contextPropagationOperator() {
    return Optional.of(r -> { throw new IllegalStateException("capture failed"); });
  }
};
assertThrows(IllegalStateException.class, () -> Strands.concurrent(failingCapture, () -> "x"));

// 2. Install throws on target VT -> fails the Strand identically to line-1 body throw.
//    If pre-cancelled before its first permit turn, Install is skipped and
//    ContextPropagationOperator.discard(wrapped) runs to release capture-time refs:
ContextPropagationOperator refCountedPropagator = new ContextPropagationOperator() {
  @Override
  public Runnable apply(Runnable runnable) {
    RefCountedSpan retained = acquireCurrentSpanRef();
    return new RefCountedRunnable(retained, runnable);
  }

  @Override
  public ContextPropagationOperator captureCurrent() {
    // Reference-counted operators must override captureCurrent() to snapshot once
    // without retaining a per-execution ref count (see api-design.md §9.2):
    SpanContext snapshot = currentSpanContext();
    return runnable -> wrapWithSpanContext(snapshot, runnable);
  }

  @Override
  public void discard(Runnable wrapped) {
    // Runs on pre-cancelled or post-capture-failed launches (never on captureCurrent snapshots).
    ((RefCountedRunnable) wrapped).releaseWithoutRunning();
  }
};
// For no-op context propagation, use ContextPropagationOperator.identity().

// 3. Restore throws on normal exit -> fails the Strand;
//    Restore throws on exceptional/Cancelling exit -> attaches via addSuppressed;
//    Restore throws on externally cancelled Top-Level Scope -> escalates to [ENV-ERR-1]
//    as UNDELIVERED_CANCELLATION_CLEANUP_FAILURE.
```

---

## 3. Optional Custom Backing Executor (`[ENV-SCHED-1]`)

```java
// Custom backing Executor via Single-Base Policy Overlay (for deterministic test harnesses;
// must dispatch asynchronously - NEVER pass an inline Runnable::run executor;
// fails closed with IllegalStateException if the unsafe parallel override is enabled;
// call .defaultBackingExecutor() on a derived overlay to reset back to host default):
ExecutorService customExecutor = Executors.newSingleThreadExecutor();
try {
  Environment customExecEnv = Environment.configureOverlay()
      .backingExecutor(customExecutor)
      .overlay(Environment.defaultEnvironment());
  Environment resetToDefault = Environment.configureOverlay()
      .defaultBackingExecutor()
      .overlay(customExecEnv);

  StrandsFuture<String> onCustom =
      Strands.concurrent(customExecEnv, () -> "custom-carrier");
  try {
    assert "custom-carrier".equals(onCustom.get());
  } finally {
    // Ensures cancellation + Terminated even on timeout, interrupt, or async cancel:
    onCustom.cancelAndAwaitTermination();
  }
} finally {
  customExecutor.shutdown(); // Safe now: zero post-Terminated submissions ([ENV-SCHED-1]).
}
```

---

## 4. Passive Lifecycle Observability (`[ENV-OBS-1]`, `[ENV-HOOK-1]`)

### `[ENV-OBS-1]` Lifecycle Counts vs. Execution Timing Milestones

All methods on `EventListener` have `default` no-op implementations so listeners
override only the milestones they care about. Exceptions thrown by a listener
are isolated (**Passive Hook Isolation**, `[ENV-HOOK-1]`) and never disrupt
execution or trigger `[ENV-ERR-1]`:

```java
AtomicInteger scopesCreated = new AtomicInteger();
AtomicInteger scopesCompleted = new AtomicInteger();
AtomicInteger strandsCreated = new AtomicInteger();
AtomicInteger strandsStarted = new AtomicInteger();
AtomicInteger strandsCompleted = new AtomicInteger();
AtomicInteger timedSamples = new AtomicInteger();

EventListener listener = new EventListener() {
  @Override public void scopeCreate() { scopesCreated.incrementAndGet(); }
  @Override public void scopeClose(long runtimeNanos) { scopesCompleted.incrementAndGet(); }

  @Override
  public void strandCreate() {
    // Fires for EVERY Strand - including Immediate-Terminal Strands.
    strandsCreated.incrementAndGet();
  }

  @Override
  public void strandStart(long delayNanos) {
    // Fires for Active Strands only (omitted on Immediate-Terminal fast path).
    strandsStarted.incrementAndGet();
  }

  @Override
  public void strandComplete(long runtimeNanos, Strand.State state) {
    // Fires for EVERY Strand on reaching Terminal (after CANCELLING finishes).
    strandsCompleted.incrementAndGet();
    if (runtimeNanos != EventListener.UNTIMED_NANOS) {
      timedSamples.incrementAndGet();
    }
  }
};

Environment observedEnv = new Environment() {
  @Override public EventListener eventListener() { return listener; }
  @Override public TimingMode timingMode() { return TimingMode.FULL; }
};

Strands.concurrent(observedEnv, () -> {
  // Active Strand: emits strandCreate, strandStart(>= 0), strandComplete(>= 0, SUCCEEDED).
  // Its implicit Child Scope does NOT emit separate scopeCreate/scopeClose events.
  Strands.async(() -> "active").await();

  // Explicit lexical Child Scope emits scopeCreate, scopeOpen(UNTIMED_NANOS), scopeClose(>= 0):
  Strands.scope(() -> "explicit-child");

  // Optional Immediate-Terminal fast path: when taken for an already-completed
  // future, emits strandCreate + strandComplete(UNTIMED_NANOS, SUCCEEDED) with
  // NO strandStart Active Entry milestone.
  Strands.toStrand(CompletableFuture.completedFuture("fast")).await();
  return null;
}).get();

assert scopesCreated.get() == 2 && scopesCompleted.get() == 2; // Top-Level + explicit Child
assert strandsCreated.get() == 2 && strandsCompleted.get() == 2;
// Under the optional Immediate-Terminal fast path, only the Active Strand recorded runtime:
assert strandsStarted.get() == 1 && timedSamples.get() == 1;

// Passive Hook Isolation ([ENV-HOOK-1]): exceptions thrown by an EventListener are
// isolated without failing execution or invoking [ENV-ERR-1]:
Environment throwingListenerEnv = Environment.configureOverlay()
    .eventListener(new EventListener() {
      @Override public void strandCreate() { throw new RuntimeException("observer-bug"); }
    })
    .overlay(Environment.defaultEnvironment());
assert "unaffected".equals(
    Strands.concurrent(throwingListenerEnv, () -> Strands.async(() -> "unaffected").await()).get());
```

### `[ENV-OBS-1]` Tree-Coherent Probabilistic Sampling

```java
// Under TimingMode.SAMPLE, one sampling decision is made once per Execution Tree:
// either ALL explicit Scopes and Active Strands in that tree receive >= 0 execution
// durations (and start delays where queued), or ALL receive EventListener.UNTIMED_NANOS (-1L).
Environment sampledEnv = new Environment() {
  @Override public EventListener eventListener() { return myMetricsListener; }
  @Override public TimingMode timingMode() { return TimingMode.SAMPLE; }
};
```

---

## 5. Unhandled Exception Handler (`[ENV-ERR-1]`, `[CORE-FAIL-4]` #3)

### `[ENV-ERR-1]` Receiving Out-of-Band Escalations Without Crashing

All four `Environment.UnhandledSource` escalation categories route unwrapped
causes (`[CORE-FAIL-1]` #2) to `Environment.unhandledExceptionHandler()` (a
**Passive Hook** per `[ENV-HOOK-1]` with `source` first, `cause` second):

```java
record Escalation(Environment.UnhandledSource source, Throwable cause) {}
List<Escalation> escalations = new CopyOnWriteArrayList<>();

Environment monitoredEnv = new Environment() {
  @Override
  public UnhandledExceptionHandler unhandledExceptionHandler() {
    return (source, cause) -> escalations.add(new Escalation(source, cause));
  }
};

Strands.concurrent(monitoredEnv, () -> {
  // 1. UNDELIVERED_STRAND_OUTCOME: Undelivered Unassigned Strand
  Strands.scope(() -> {
    Strands.async(() -> "leaked");
    return "scope-still-returns-normally";
  });

  // 2. UNDELIVERED_CANCELLATION_CLEANUP_FAILURE: Undelivered Cancel and Discard cleanup throw
  Strands.scope(() -> {
    CountDownLatch started = new CountDownLatch(1);
    Strands.async(() -> {
      try {
        started.countDown();
        return warmCache();
      } finally {
        throw new IllegalStateException("cleanup-crash");
      }
    }).onScopeExitCancelAndDiscard();
    // Suspend so the child Strand acquires the permit and enters its try-block before exit:
    started.await();
    return "scope-still-returns-normally";
  });

  return null;
}).get();

// escalations contains:
// 1. (UNDELIVERED_STRAND_OUTCOME, UndeliveredStrandOutcomeException)
// 2. (UNDELIVERED_CANCELLATION_CLEANUP_FAILURE, IllegalStateException("cleanup-crash"))
// (COMPANION_ATTACHMENT_CLOSE_FAILURE and UNHANDLED_CONTINUATION_SLICE_FAILURE
//  fire from StrandsInterop companion attachments and raw continuation slices)
```

---

## Behaviors Intentionally Not Illustrated With Code

The following normative rules in [`spec/environment.md`](../spec/environment.md) depend on JVM-global
initialization state or thread-scheduling invariants and are intentionally
verified via conformance tests rather than inline user-facing code snippets:

* **`[ENV-DEFAULT-2]` Retained first-resolution failure caching & re-entrancy
  rejection:** Caching the exact failure thrown by a broken default
  `EnvironmentProvider` across subsequent `Environment.defaultEnvironment()`
  calls, and rejecting re-entrant `defaultEnvironment()` calls from inside a
  provider's constructor or `get()`.
* **`[ENV-HOOK-1]` / `[ENV-SCHED-1]` Hook non-blocking & non-reentrancy
  mandate:** Requiring `EventListener`, `UnhandledExceptionHandler`,
  `ContextPropagationOperator`, and custom backing `Executor` implementations
  not to block indefinitely, re-enter Strands synchronously, or run tasks inline
  on the submitting thread (flagged in the `Runnable::run` anti-pattern comment
  above).
