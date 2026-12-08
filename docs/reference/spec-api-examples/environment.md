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

// Overlays can also reset policy knobs back to built-in defaults:
Environment silentResetOverlay = Environment.configureOverlay()
    .eventListener(EventListener.EMPTY)
    .unhandledExceptionHandler(Environment.UnhandledExceptionHandler.DEFAULT)
    .defaultBackingExecutor()
    .overlay(fullTimingOverlay);
```

### `[ENV-DEFAULT-2]` Registering an `EnvironmentProvider` & Override Property

```java
// Registered in META-INF/services/com.google.async.strands.EnvironmentProvider
// (registering Environment directly is rejected with IllegalStateException during unoverridden discovery):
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

### `[ENV-CTX-1]` Direct Launch & Unconditional Restore

```java
// Custom stateless Logical Context carrier backed by a ThreadLocal
// (stateless, re-entrant wrappers work with the default captureCurrent() trampoline):
static final ThreadLocal<@Nullable String> REQUEST_ID = new ThreadLocal<>();

ContextPropagationOperator requestIdPropagator = runnable -> {
  // Phase 1 (Capture): runs synchronously on initiating thread before VT creation.
  @Nullable String captured = REQUEST_ID.get();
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

### `[ENV-CTX-1]` #1–#2 Failure & Discard Semantics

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
    // Runs at most once on unexecuted direct apply() wrappers (never on captureCurrent snapshots):
    if (wrapped instanceof RefCountedRunnable ref) {
      ref.releaseWithoutRunning();
    }
  }
};
```

---

## 3. Optional Custom Backing Executor (`[ENV-SCHED-1]`)

```java
// Custom backing Executor via Single-Base Policy Overlay (for deterministic test harnesses;
// must dispatch asynchronously - NEVER pass an inline Runnable::run executor;
// fails closed with IllegalStateException if the unsafe parallel override is enabled (checked first),
// or UnsupportedOperationException otherwise if custom VT scheduling is unavailable):
ExecutorService customExecutor = Executors.newSingleThreadExecutor();
StrandsFuture<String> onCustom;
try {
  Environment customExecEnv = Environment.configureOverlay()
      .backingExecutor(customExecutor)
      .overlay(Environment.defaultEnvironment());

  onCustom = Strands.concurrent(customExecEnv, () -> "custom-carrier");
} catch (Throwable t) {
  customExecutor.shutdown(); // Launch failed before an Active tree existed.
  throw t;
}
// Sole Top-Level Scope (no nested trees inheriting customExecEnv);
// fires once Terminated is visible with zero post-Terminated submissions ([ENV-SCHED-1]):
onCustom.addTerminationListener(customExecutor::shutdown, directExecutor());
try {
  String result = onCustom.get();
  assert "custom-carrier".equals(result);
} catch (Throwable t) {
  onCustom.cancel(true); // Unwinds to Terminated; the listener shuts down customExecutor.
  throw t;
}
```

> [!NOTE]
> Tests that must synchronously wait for `customExecutor` to drain before
> returning should cancel and join via `cancelAndAwaitTermination()` (or
> `awaitTermination(...)`) before calling `customExecutor.shutdown()` and
> `customExecutor.awaitTermination(...)`.

