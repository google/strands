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

