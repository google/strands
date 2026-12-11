# Strands API Design & Java Surface Binding

This document specifies how the domain concepts and normative invariants in
[`spec/core.md`](spec/core.md), [`spec/composition.md`](spec/composition.md),
[`spec/environment.md`](spec/environment.md),
[`spec/interop-spi.md`](spec/interop-spi.md),
[`spec/streams.md`](spec/streams.md), and [`spec/testing.md`](spec/testing.md)
map onto concrete Java types, method signatures, exception contracts, and
configuration hooks in Strands. Illustrative non-normative Java snippets for the
locked specifications live in [`spec-api-examples/`](spec-api-examples/index.md).

Separating semantic invariants (`spec/*.md`) from Java surface design (this
document) and internal implementation mechanics
(`architecture.md`) keeps the concurrency model clear of
accidental syntax choices while preserving exact API contracts and design
rationale.

---

## 1. Three-Tier Layering, Naming Conventions & Document Map

### 1.1 Three-Tier Layering

The normative specifications define three semantic tiers (Guiding Principle #4
in [`spec/core.md`](spec/core.md)); this document binds Java types onto each
tier:

1. **Foundation** ([`core.md`](spec/core.md),
   [`environment.md`](spec/environment.md),
   [`interop-spi.md`](spec/interop-spi.md) — Execution Trees, Scopes, Strands,
   Outcomes, Environment hooks, and Cross-Runtime Interop SPI) → Java surface:
   `Strands`, `Strand<T>`, `StrandsFuture<T>`, `Result<T>`, `Environment`,
   `EventListener`, `TimingMode`, `ContextPropagationOperator`, and
   `StrandsInterop`.
2. **Core-Conserving Facilities** ([`streams.md`](spec/streams.md),
   [`composition.md`](spec/composition.md), [`testing.md`](spec/testing.md) —
   Scoped Streams, Concurrent Stream Gatherers, Multi-Strand Composition, and
   the external JUnit 4 testing harness built strictly on Foundation invariants)
   → Java surface: `StrandStreams`, `StrandGatherers`, `StrandCompositions`,
   `StrandsRule`, `StrandsRuleConfig`, and `StrandsAsserts`.
3. **Ecosystem Adapters** *(planned `interop-*.md` — language and framework
   bridges built on Foundation + Interop SPI)*.

### 1.2 Cross-Concept Java API Conventions

Across all public types and factory classes (`Strands`, `StrandCompositions`,
`StrandStreams`, `StrandGatherers`, `Environment`, `StrandsInterop`,
`StrandsRule`), Strands enforces nine cross-cutting conventions:

1. **Concept-Scoped Static Factories**: Static entry points group by domain
   (`Strands`, `StrandCompositions`, `StrandStreams`, `StrandGatherers`), so
   typing `Strand` in an IDE surfaces all four together while allowing each
   domain to evolve independently.
2. **Two-Road Recipe vs. Instantiation**:
   * **One-Liner Policy**: The only direct one-liner overload takes the final
     instantiation input(s) with all recipe defaults (no positional
     configuration-knob overloads).
   * **Immutable `configure<Concept>()` Recipes**: All non-default configuration
     starts with an explicit `configure<Concept>()` method (never bare
     `configure()`), returns an immutable, `@CheckReturnValue`,
     Scope-independent, branchable recipe where every knob returns a new
     instance, and ends with the **exact same terminal method name** as the
     one-liner where a default one-liner exists (omitted for
     `Environment.configureOverlay().overlay(base)`, where an empty overlay is a
     no-op) — e.g., `StrandStreams.fromEmitter(task)` vs.
     `StrandStreams.configureEmittedStream().buffer(128).fromEmitter(task)`, and
     `StrandGatherers.map(fn)` vs.
     `StrandGatherers.configureGatherer().concurrency(16).map(fn)`.
3. **Consistent Unwrapped vs. `Result<T>` Naming**: Unwrapped propagating
   operations use the bare verb (`Strand.await()`, `StrandGatherers.map(fn)`);
   containerized `Result`-returning counterparts carry `Result` explicitly
   (`Strand.awaitResult()`, `StrandGatherers.mapToResult(fn)`).
4. **Universal `Duration.ZERO` Semantics**: Across all timed APIs and config
   knobs, **`Duration.ZERO` never means "infinite"** — it is an immediate 0 ms
   duration on waits, deadlines, and grace periods (`*CancellingAfter`,
   `observeResultFor`, `awaitTermination`, `elementTimeout`,
   `teardownGracePeriod`), and is rejected where strictly positive bounds apply
   (`StrandsRuleConfig.runTimeout`); unbounded waits omit `Duration` or call
   `noElementTimeout()`.
5. **`try*` / `findCurrent*` vs. Precondition-Enforced `Optional` Returns**: On
   `StrandsInterop`, **`try*`** prefixes active capture/submission operations
   (`tryCaptureOpenScopeHandle`, `tryAsync`, `tryDispatch`,
   `tryRunIndependentTopLevelScope`, `tryExecuteOnTaskScheduler`) and
   **`findCurrent*`** prefixes pure O(1) current-Scope lookups
   (`findCurrentExecutionTreeHandle`, `findCurrentEnvironment`) — both return
   `Optional.empty()` or `false` instead of throwing `IllegalStateException`
   when the caller or target is outside the required Scope/Tree lifecycle state
   (with no duplicate throwing pair). Other methods still enforce Scope
   preconditions with `IllegalStateException` even when they return `Optional`
   for normal absence (e.g.,
   `StrandsInterop.ambientExecutionTree([Environment])` throws `ISE` in-Scope
   and returns `Optional.empty()` when no ambient tree is bound;
   `Strand.observeResultNow()` throws `ISE` outside visibility and returns
   `Optional.empty()` while running).
6. **Eager Validation Order & `ISE`-vs.-`IAE` Scope Boundary**: Required
   arguments (`NullPointerException`) and domain bounds
   (`IllegalArgumentException`) are validated **before** lifecycle state checks
   (so `try*` methods throw `NPE` on `null` rather than returning empty, and
   `cancelAndAwaitTermination(Duration)` rejects negative durations before
   cancelling). Wrong caller Scope state throws `IllegalStateException`, whereas
   passing a foreign/invisible candidate argument (e.g., `Strands.shield`,
   `StrandCompositions`) throws `IllegalArgumentException`.
7. **Null-Preserving Generics (`<T extends @Nullable Object>`)**: All
   value-bearing APIs preserve `null` values/elements faithfully and avoid bare
   `Optional<T>` where `null` is a valid result (hence `observeResultNow()`
   returns `Optional<Result<T>>`, not `Optional<T>`).
8. **PECS Inputs, Wildcard-Free Payload Returns**: Input parameters accept
   covariant/contravariant wildcards (`Strand<? extends T>`,
   `Transform<? super T, ? extends R, ?>`, `Supplier<? extends Environment>`),
   keeping type parameters invariant where needed for lambda/nullability
   ergonomics (`Task`, `EmitterTask`) or to preserve a wildcard-free return
   type (e.g., `Stream<Strand<T>>`). Return types remain wildcard-free on
   payload and element types (`Strand<List<T>>`, `Stream<Strand<T>>`,
   `Result<R>`), aside from JDK `Gatherer<T, ?, R>`'s opaque accumulator state
   `?`.
9. **Checked-Exception Functional Interfaces for User Work**: Task bodies and
   value transforms accept Strands's throwing functional interfaces (`Task`,
   `VoidTask`, `Transform`, `EmitterTask`) so checked exceptions compose without
   `try`/`catch` boilerplate; predicates, listeners/taps, suppliers, exception
   factories, and raw `Runnable` hooks use standard JDK functional types (JUnit
   4 failure assertions `assertRunFails` / `assertStrandFails` accept
   `org.junit.function.ThrowingRunnable` to match `Assert.assertThrows`).

### 1.3 Document Map

Ordered from everyday application APIs to specialized hooks and interop SPI:

| Section | Primary Java Types | Normative Spec |
| :--- | :--- | :--- |
| **§2. Execution Trees & Scopes** | `Strands` (`concurrent`, `scope`, `launch`, `inScope`), `StrandsFuture<T>` | [`spec/core.md`](spec/core.md) |
| **§3–§4. Strands, Await & Observe** | `Strands` (`async`, `toStrand`, `shield`), `Strand<T>`, `Strand.State`, `Task`, `VoidTask`, `Transform`, `EmitterTask` | [`spec/core.md`](spec/core.md) |
| **§5. Outcomes & `Result<T>`** | `Result<T>` (`Ok`, `Failed`), `FailedTaskException`, `ScopeShutdownException`, `UndeliveredStrandOutcomeException` | [`spec/core.md`](spec/core.md) |
| **§6. Multi-Strand Composition** | `StrandCompositions` (`allSuccessful`, `firstSuccessful`, `allCompleted`) | [`spec/composition.md`](spec/composition.md) |
| **§7. Streams & Gatherers** | `StrandStreams`, `Emitter<T>`, `EmitterStreamConfig`, `StrandGatherers`, `GathererConfig` | [`spec/streams.md`](spec/streams.md) |
| **§8. JUnit 4 Testing Harness** | `StrandsRule` (`@StrandsRule.InStrand`), `StrandsRuleConfig`, `StrandsAsserts` | [`spec/testing.md`](spec/testing.md) |
| **§9. Environment & Hooks** | `Environment`, `EnvironmentOverlayConfig`, `EnvironmentProvider`, `ContextPropagationOperator`, `EventListener`, `TimingMode` | [`spec/environment.md`](spec/environment.md) |
| **§10. Cross-Runtime Interop SPI** | `StrandsInterop` (`ScopeHandle`, `ExecutionTreeHandle`, `Attachment`, `AttachmentFactory`) | [`spec/interop-spi.md`](spec/interop-spi.md) |

---

## 2. Execution Trees & Structured Scopes

### 2.1 Execution Trees & `StrandsFuture<T>`: `Strands.concurrent`

`Strands.concurrent(...)` starts a new Execution Tree on its own Virtual Thread
and immediately returns a `StrandsFuture<T>` (`[CORE-EXEC-4]`, `[CORE-SCOPE-7]`,
`[CORE-SCOPE-6]`):

```java
public final class Strands {
  public static <T extends @Nullable Object> StrandsFuture<T> concurrent(
      Task<T, ? extends Throwable> task);
  public static <T extends @Nullable Object> StrandsFuture<T> concurrent(
      @Nullable Environment environment, Task<T, ? extends Throwable> task);
  public static boolean inScope();
  public static <T extends @Nullable Object, X extends Throwable> T scope(
      Task<T, X> task) throws X;
}

public sealed interface StrandsFuture<T extends @Nullable Object>
    extends ListenableFuture<T> {
  static <T extends @Nullable Object> StrandsFuture<T> immediateCancelled();
  void awaitTermination() throws InterruptedException;
  boolean awaitTermination(Duration timeout) throws InterruptedException;
  void cancelAndAwaitTermination() throws InterruptedException;
  boolean cancelAndAwaitTermination(Duration timeout) throws InterruptedException;
  void addTerminationListener(Runnable listener, Executor executor);
}
```

* **Unified Handle Across Core & SPI**: `StrandsFuture<T>` is the single
  external completion handle returned by `Strands.concurrent(...)`,
  `ExecutionTreeHandle.tryRunIndependentTopLevelScope(...)`, and
  `ScopeHandle.tryAsync(...)`. Using `ExecutorService`-style
  `awaitTermination([Duration])` avoids ambiguity with
  `CompletableFuture<T>.join()`'s value-returning signature.
* **`Strands.concurrent` `environment` Argument (`[ENV-DEFAULT-1]`)**:
  * Non-null `environment`: used directly for the new tree (never triggering
    Default Environment resolution).
  * `null` (or the 1-arg `Strands.concurrent(task)` overload) while
    `Strands.inScope() == true`: inherits the enclosing scope's `Environment`
    while starting an independent Execution Tree.
  * `null` while `Strands.inScope() == false`: resolves the JVM-wide default
    `Environment` (`[ENV-DEFAULT-2]`).
* **`StrandsFuture<T>` `ListenableFuture` Result & Cancellation Contract
  (`[CORE-SCOPE-7]`, `[CORE-FAIL-1]` #2)**:
  * Resolves with `@Nullable T` on success or with the unwrapped failure cause
    (outer `FailedTaskException` / `ExecutionException` wrappers stripped).
  * **Internal `CancellationException` vs. External `Future.cancel`**: An
    uncaught `CancellationException` escaping `task.run()` completes the
    `StrandsFuture<T>` exceptionally (`isDone() == true`,
    `isCancelled() == false`, `get()` throws
    `ExecutionException(CancellationException)`). `isCancelled() == true` holds
    **only** when `cancel(...)` or `cancelAndAwaitTermination(...)` was called
    directly on the `StrandsFuture<T>`, or for a handle returned by
    `StrandsFuture.immediateCancelled()`.
* **Non-Joining `cancel(boolean)` vs. `awaitTermination` /
  `cancelAndAwaitTermination` / `addTerminationListener`**:
  * `cancel(boolean)` exists for standard non-blocking `Future` callers: it
    marks the handle cancelled immediately while **unconditionally
    interrupting** the backed execution (ignoring `mayInterruptIfRunning`, and
    on a root handle leaving peer Independent Top-Level Scopes uncancelled per
    `[CORE-SCOPE-6]`), without waiting for cleanup to finish.
  * `awaitTermination([Duration])` waits interruptibly for *Terminated* without
    cancelling, and `cancelAndAwaitTermination([Duration])` combines
    cancellation with a termination join so callers that need post-unwinding
    *happens-before* visibility (`[CORE-EXEC-3]` #2) do not have to poll. The
    `Duration` overloads reject `null` (`NullPointerException`) and negative
    durations (`IllegalArgumentException`); following standard Java convention,
    all four methods clear the caller's interrupted status when throwing
    `InterruptedException` (leaving cancellation in effect) and are safe to
    retry in a loop.
  * `addTerminationListener(Runnable, Executor)` is the non-blocking
    counterpart for reactive/adapter bridges: on normal or failure completion it
    fires at the same *Terminated* milestone as `ListenableFuture.addListener`,
    whereas on direct `cancel(...)` it waits until unwinding finishes and the
    backed execution reaches *Terminated* (or **Terminal** for
    `ScopeHandle.tryAsync`) rather than firing immediately on cancel.
    (Post-cancel cleanup escalation follows `[CORE-SCOPE-7]` and `[CORE-FAIL-4]`
    #3 for Top-Level Scope handles, and `[INTEROP-SPI-SCOPE-1]` #1 /
    `[CORE-SCOPE-4]` Part 2 on the captured Owning Scope for
    `ScopeHandle.tryAsync` handles.)

### 2.2 Current Scope Affinity & Recipe vs. Instantiation: `Strands.inScope`

`Strands.inScope()` returns `true` if and only if the calling thread is
executing inside any current Strands Scope (*Open* or *Shutting Down*,
`[CORE-SCOPE-1]`). Calling any direct scope-bound instantiation when
`Strands.inScope() == false` — or when the current Scope is already *Shutting
Down* (`[CORE-SCOPE-4]`) — throws `IllegalStateException`:

* `Strands.scope(Task)`
* `Strands.async(Task)`, `Strands.launch(VoidTask)`, `Strands.toStrand(Future)`,
  `Strands.shield(Strand)`
* `StrandCompositions.allSuccessful(...)`, `firstSuccessful(...)`,
  `allCompleted(...)`
* `StrandStreams.fromEmitter(EmitterTask)`,
  `EmitterStreamConfig.fromEmitter(...)`, `StrandStreams.inCompletionOrder(...)`
* Evaluating a `Stream` pipeline containing a `StrandGatherers` `Gatherer`

`StrandsInterop`'s Scope-affinity rules (read-only lookup, conditional
`Optional.empty()` capture, and out-of-Scope-only ambient discovery) follow
§1.2 #5 and §10. Stateless reusable recipes
(`StrandStreams.configureEmittedStream()`, `StrandGatherers.configureGatherer()`,
`Environment.configureOverlay()`, `StrandsRule.configureRule()`, and constructed
`Gatherer` instances) hold no Scope at construction and may be created anywhere
(`[CORE-SCOPE-1]` #1).

### 2.3 Lexical Child Scopes: `Strands.scope`

`Strands.scope(Task<T, X>)` opens an explicit lexical Child Scope synchronously
on the calling Virtual Thread (`[CORE-SCOPE-5]`):

* Checked or unchecked exceptions `X` thrown directly by `task.run()` propagate
  out of `Strands.scope(task)` with their static type `X` unwrapped (with any
  undelivered reportable child failures attached via `addSuppressed`,
  `[CORE-SCOPE-4]`, `[CORE-FAIL-4]` #1).
* Failures arising during Normal-Exit Policy Actions (a failing undelivered
  `Await and Report` Strand, or external interruption while awaiting) propagate
  via `FailedTaskException.wrap(cause)` (restoring the calling thread's
  interrupted status on interruption; `[CORE-SCOPE-4]`, `[CORE-FAIL-1]` #1).

### 2.4 Scope-Exit Policy & `Strands.launch` (`[CORE-SCOPE-3]`, `[CORE-SCOPE-4]`)

Every `Strand<T>` carries a **Scope-Exit Policy** controlling what happens if
its Outcome is still **Undelivered** when its Owning Scope exits (full close
choreography in `[CORE-SCOPE-4]`):

| Policy | How Assigned | Normal Exit (if Undelivered) | Exceptional Exit (if Undelivered) |
| :--- | :--- | :--- | :--- |
| **`Unassigned`** *(default)* | Default on `async`, `toStrand`, `shield`, `StrandCompositions.*` | Stopped by Scope Shutdown; escalates one `UndeliveredStrandOutcomeException` per Scope (`UNDELIVERED_STRAND_OUTCOME`) with reportable failures attached | Stopped by Scope Shutdown; attaches reportable failure onto exiting failure |
| **`Await and Report`** | `Strands.launch(VoidTask)` or `strand.onScopeExitAwaitAndReport()` | Fail-fast propagating await; first failure aborts normal exit via `FailedTaskException` | Stopped by Scope Shutdown; attaches reportable failure onto exiting failure |
| **`Cancel and Discard`** | `strand.onScopeExitCancelAndDiscard()`, `ScopeHandle.tryAsync`, or implicitly via `cancel()` / `*CancellingAfter` expiry | Cancelled after `Await and Report` completes and Scope enters *Shutting Down*; primary Outcome discarded (unexpected cleanup failures escalate as `UNDELIVERED_CANCELLATION_CLEANUP_FAILURE`) | Stopped by Scope Shutdown; primary Outcome discarded (unexpected cleanup failures attached onto exiting failure) |

* **Explicit Policy Methods on `Strand<T>` (Event-First, Monotonic,
  *Open*-Only)**: Using the `onScopeExit*` prefix separates deferred policy
  registration from immediate `await*()` and `cancel()` actions in both code
  reading and IDE autocomplete. Policies advance monotonically in one direction
  — `Unassigned → Await and Report → Cancel and Discard` (or directly
  `Unassigned → Cancel and Discard`), never backward:
  * `@CanIgnoreReturnValue Strand<T> onScopeExitAwaitAndReport()` — requires the
    exact *Open* Owning Scope and fails with `IllegalStateException` if already
    `Cancel and Discard`; idempotent once `Await and Report`; returns `this` for
    fluent chaining.
  * `@CanIgnoreReturnValue Strand<T> onScopeExitCancelAndDiscard()` — requires
    the exact *Open* Owning Scope (during *Shutting Down*, use unscoped
    `strand.cancel()`, which also sets `Cancel and Discard`); idempotent once
    `Cancel and Discard`; returns `this` for fluent chaining.
  * No `scopeExitPolicy()` getter is exposed; once a Strand's Outcome is
    **Delivered**, its policy has no effect at Scope exit.
* **`Strands.launch(VoidTask<? extends Throwable>)`**: Annotated
  `@CanIgnoreReturnValue` so fire-and-join side-effecting work does not trigger
  unused-return warnings; spawns a `Strand<@Nullable Void>` preset to
  `Await and Report` while still returning the handle so callers can opt out via
  `cancel()` or `onScopeExitCancelAndDiscard()`.

> [!WARNING]
> **Primary-Outcome Discard Warning (`Cancel and Discard`):** Calling
> `strand.cancel()` or `strand.onScopeExitCancelAndDiscard()` discards the
> Strand's primary Outcome symmetrically on **both** normal and exceptional
> Scope exit (even if the Strand had already completed in `State.FAILED` before
> Scope exit), retaining only suppressed unwinding cleanup failures on a Core
> Early-Termination Failure stop cause (an already-`State.FAILED` Strand has no
> reportable failures per `[CORE-FAIL-4]`). Use `Strands.launch(...)` or
> `onScopeExitAwaitAndReport()` for side-effecting work whose failures must
> surface.

---

## 3. Work Interfaces & `Strand<T>` Surface

### 3.1 Checked-Exception Functional Interfaces

Strands defines four functional interfaces parameterized over a thrown
`Throwable` type parameter `X` so checked exceptions compose cleanly inside
lambdas without boilerplate `try`/`catch` wrappers. `Task<T, X>` and
`Transform<I, O, X>` are **general throwing functional interfaces** (not
inherently async — they execute inline on the calling thread when passed to
`Strands.scope` or `Result`, and asynchronously on a Virtual Thread when passed
to Virtual-Thread-spawning operations such as `Strands.concurrent` or
`Strands.async`):

| Functional Interface | Signature | Purpose |
| :--- | :--- | :--- |
| `Task<T extends @Nullable Object, X extends Throwable>` | `T run() throws X` | General throwing supplier (`Callable` with exact thrown type `X`) for `concurrent`, `scope`, `async`, `Result.runCatching`, and `StrandsRule.run`. |
| `VoidTask<X extends Throwable>` | `void run() throws X` | Side-effecting computation for `Strands.launch` and `StrandsRule.runVoid`. |
| `Transform<I extends @Nullable Object, O extends @Nullable Object, X extends Throwable>` | `O apply(I input) throws X` | General throwing function for `StrandGatherers` and `Result` combinators. |
| `EmitterTask<T extends @Nullable Object, X extends Throwable>` | `void run(Emitter<T> emitter) throws X, InterruptedException` | Backpressured element producer for `StrandStreams.fromEmitter`. |

* **Standard-Library & Inter-Interface Adapters:** `Task.of(Runnable)` adapts a
  non-null `Runnable` to `Task<@Nullable Void, RuntimeException>`,
  `Task.of(Callable<? extends T>)` adapts a non-null `Callable` to
  `Task<T, Exception>`, and `VoidTask.asTask()` adapts a `VoidTask<X>` to
  `Task<@Nullable Void, X>`.

### 3.2 `Strand.State` & Core Early-Termination Failures (`[CORE-STRAND-1]`)

`Strand.state()` returns one of **eight** public `Strand.State` enum constants.
`Strand.State.isTerminal()` returns `false` for `READY`, `RUNNING`, `CANCELLING`
and `true` for the five terminal states:

| `Strand.State` | `isTerminal()` | Binary Outcome | Cause / Origin Rule |
| :--- | :---: | :--- | :--- |
| `READY` *(Schedulable)* | `false` | — | Created and awaiting execution. |
| `RUNNING` | `false` | — | Actively executing or awaiting an external/composed computation. |
| `CANCELLING` | `false` | — | Early termination initiated; unwinding cleanup before entering its promised specialized stop state. |
| `SUCCEEDED` | `true` | **Succeeded** | Completed normally with `@Nullable T`. |
| `FAILED` | `true` | **Failed** *(general)* | Computation failed with **any** exception — including user-thrown `CancellationException`, `TimeoutException`, `InterruptedException`, `ScopeShutdownException`, or an externally cancelled `Future`. |
| `CANCELLED` | `true` | **Failed** *(specialized)* | Stopped early by Strands `cancel()` or `Cancel and Discard` — synthesized `CancellationException`. |
| `TIMED_OUT` *(Timed Out)* | `true` | **Failed** *(specialized)* | Stopped early by a Strands deadline (`*CancellingAfter` or Gatherer `elementTimeout`) — synthesized `TimeoutException`. |
| `SCOPE_SHUTDOWN` *(Scope Shutdown)* | `true` | **Failed** *(specialized)* | Stopped early by Owning Scope **Scope Shutdown** or pre-interrupted before first permit turn — synthesized unchecked `ScopeShutdownException`. |

Specialized stop states (`CANCELLED`, `TIMED_OUT`, `SCOPE_SHUTDOWN`) are
reserved strictly for Strands-initiated early termination — never inferred from
an exception class thrown by user code or a bridged `Future`. The three **Core
Early-Termination Failures** (`CancellationException`, `TimeoutException`,
`ScopeShutdownException`) are mutually distinct from each other and from JVM
`InterruptedException` (used strictly for cooperative Virtual Thread
interruption and waiter interruption), keeping waiter interruption, task
failures, explicit cancellation, deadlines, and Scope Shutdown unambiguous.

### 3.3 `Strands` Strand Factories & `Strand<T>` Surface

```java
public final class Strands {
  public static <T extends @Nullable Object> Strand<T> async(
      Task<T, ? extends Throwable> task);
  @CanIgnoreReturnValue
  public static Strand<@Nullable Void> launch(VoidTask<? extends Throwable> task);
  public static <T extends @Nullable Object> Strand<T> toStrand(
      Future<? extends T> future);
  public static <T extends @Nullable Object> Strand<T> shield(
      Strand<? extends T> strand);
}

public sealed interface Strand<T extends @Nullable Object> {
  State state();
  void cancel();
  @CanIgnoreReturnValue Strand<T> onScopeExitAwaitAndReport();
  @CanIgnoreReturnValue Strand<T> onScopeExitCancelAndDiscard();

  T await() throws InterruptedException;
  Result<T> awaitResult() throws InterruptedException;
  T awaitCancellingAfter(Duration timeout) throws InterruptedException;
  Result<T> awaitResultCancellingAfter(Duration timeout) throws InterruptedException;
  Optional<Result<T>> observeResultNow();
  Optional<Result<T>> observeResultFor(Duration timeout) throws InterruptedException;
  Optional<Result<T>> observeResultCancellingAfter(Duration timeout)
      throws InterruptedException;
}
```

* **`Strands.async(Task<T, ? extends Throwable>)`** (`[CORE-STRAND-2]`): Starts
  a Managed Execution `Strand<T>` in the current *Open* Owning Scope (default
  policy `Unassigned`).
* **`Strands.toStrand(Future<? extends T>)`** (`[CORE-STRAND-3]`): Adapts an
  external `Future<? extends T>` into a `Strand<T>` in the current *Open* Owning
  Scope (default policy `Unassigned`), unwrapping `ExecutionException` causes
  (`[CORE-FAIL-1]` #2), mapping externally cancelled futures to `State.FAILED`
  with `CancellationException`, and forwarding early termination via
  `future.cancel(true)`.
* **`Strands.shield(Strand<? extends T> strand)`** (`[CORE-STRAND-1]`,
  `[CORE-STRAND-5]`, `[COMP-RULES-1.2]`): Returns a pure-coordination
  cancellation-shielded `Strand<T>` in the current *Open* Owning Scope (default
  policy `Unassigned`; synchronously rejects `null` with `NullPointerException`
  and targets outside `[CORE-SCOPE-1]` downward visibility with
  `IllegalArgumentException`) that mirrors `strand`'s Terminal Outcome
  (`SUCCEEDED`, or general `FAILED` with unwrapped cause) and marks `strand`'s
  Outcome **Delivered** strictly when the shield's own mirrored Outcome becomes
  **Delivered**. Cancelling, timing out, or discarding an undelivered shield
  affects only the shield — leaving `strand`, its Scope-Exit Policy, and its
  **Outcome Delivered** status untouched.
* **`Strand.cancel()`** (`[CORE-STRAND-5]`): Unscoped, thread-safe, idempotent,
  and non-blocking; atomically transitions the Strand's policy to
  `Cancel and Discard` and initiates `CANCELLED` if Non-Terminal (no-op on
  state once Terminal), without marking the Outcome **Delivered**.
* **Scope Visibility Enforcement (`[CORE-SCOPE-1]`)**: All Outcome Access
  methods (`await*`, `observeResult*`) require the calling Virtual Thread to be
  in the Strand's Owning Scope or a Descendant Scope (*Open* or *Shutting
  Down*); otherwise they throw `IllegalStateException`. Only `state()` and
  `cancel()` are unscoped.

---

## 4. Await vs. Observe API Design (`[CORE-STRAND-4]`, `[CORE-STRAND-6]`)

### 4.1 Two-Tier Primitive Layering & Naming Rationale

Timed waiting on an asynchronous handle can express two opposite intents:

1. **Non-mutating observation** ("Wait up to 50 ms to see if it finished; if
   not, leave the Strand running untouched").
2. **Lifecycle-mutating deadline** ("Wait up to 50 ms; if still running, cancel
   the Strand with `TIMED_OUT`").

Overloading `await(Duration)` hides the destructive side effect on multi-reader
Strands. Strands therefore structures `Strand<T>` into **Tier 1 pure
primitives** and **Tier 2 explicit cancelling combinations**, and omits bare
`Optional<@NonNull T>` observe methods (avoiding Java `Optional` NPE traps on
`null` / `Void` Strands):

* **Tier 1 — Core Primitives**:
  * Pure read-only Outcome Access: `await()`, `awaitResult()`,
    `observeResultNow()`, `observeResultFor(Duration)`
  * Pure non-blocking early termination: `cancel()`
* **Tier 2 — Concise Deadline-Cancelling Combinations**:
  * `observeResultCancellingAfter(Duration)` — bounded Containerized observation
    that initiates `TIMED_OUT` (`Cancel and Discard`) and returns
    `Optional.empty()` non-blockingly on expiry.
  * `awaitCancellingAfter(Duration)` / `awaitResultCancellingAfter(Duration)` —
    semantically composes `observeResultCancellingAfter(timeout)` followed by
    `await()` / `awaitResult()` if empty, waiting until `isTerminal()` (after
    `CANCELLING` cleanup finishes) before delivering the final Outcome.

### 4.2 Complete `Strand<T>` Outcome Access Matrix

All `Duration` methods reject `null` (`NullPointerException`) and negative
durations (`IllegalArgumentException`) before checking Scope visibility
(`IllegalStateException`) or termination, and treat **`Duration.ZERO` as an
immediate `0 ms` deadline/window** (never "infinite"). Interrupting a waiting
caller on any suspending wait always detaches cleanly without mutating the
target Strand (beyond any deadline that already expired before interruption),
clears the caller's interrupted status per standard Java convention, and throws
`InterruptedException` (`[CORE-FAIL-2]`).

| Method | Mutates Strand / Policy? | `SUCCEEDED` | `FAILED` / `CANCELLED` / `TIMED_OUT` / `SCOPE_SHUTDOWN` | Non-Terminal / Expiry | Marks Delivered? |
| :--- | :---: | :--- | :--- | :--- | :---: |
| `T await() throws InterruptedException` | No | `@Nullable T` | Throws `FailedTaskException` | Parks until Terminal | On delivery |
| `Result<T> awaitResult() throws InterruptedException` | No | `Result.Ok<T>` | `Result.Failed<T>` | Parks until Terminal | On delivery |
| `T awaitCancellingAfter(Duration) throws InterruptedException` | On expiry (`Cancel and Discard` + `TIMED_OUT`) | `@Nullable T` | Throws `FailedTaskException` | Initiates `TIMED_OUT` (`CANCELLING`), then waits until Terminal & delivers | On delivery |
| `Result<T> awaitResultCancellingAfter(Duration) throws InterruptedException` | On expiry (`Cancel and Discard` + `TIMED_OUT`) | `Result.Ok<T>` | `Result.Failed<T>` | Initiates `TIMED_OUT` (`CANCELLING`), then waits until Terminal & delivers | On delivery |
| `Optional<Result<T>> observeResultNow()` *(no `InterruptedException`)* | No | `Optional.of(Ok)` | `Optional.of(Failed)` | `Optional.empty()` immediately (incl. `CANCELLING`) | Only when present |
| `Optional<Result<T>> observeResultFor(Duration) throws InterruptedException` | No | `Optional.of(Ok)` | `Optional.of(Failed)` | Parks up to window (`ZERO` = immediate, no interrupt check); returns `Optional.empty()` | Only when present |
| `Optional<Result<T>> observeResultCancellingAfter(Duration) throws InterruptedException` | On expiry (`Cancel and Discard` + `TIMED_OUT`) | `Optional.of(Ok)` | `Optional.of(Failed)` | Checks interrupt even on `ZERO`; on expiry sets `Cancel and Discard`, initiates `TIMED_OUT`, returns `Optional.empty()` without waiting for unwinding | Only when present |

---

## 5. Failure Wrapping, `ScopeShutdownException`, `UndeliveredStrandOutcomeException` & Pure `Result<T>`

### 5.1 `FailedTaskException`, `ScopeShutdownException` & `UndeliveredStrandOutcomeException`

* **`FailedTaskException`** (`public final class ... extends RuntimeException`,
  `[CORE-FAIL-1]`): Single-layer unchecked propagation wrapper thrown by
  `await()`, `awaitCancellingAfter()`, `Result.get()`, Scope Normal-Exit Policy
  Actions, and failing/interrupted streaming operations.
  `FailedTaskException.wrap(Throwable)` returns an existing
  `FailedTaskException` unchanged. At execution-capture, Top-Level
  handle-delivery, suppression, and Unhandled Exception Handler escalation
  boundaries, Strands idempotently strips outer `FailedTaskException` and
  `ExecutionException` wrappers while preserving any wrapper-carried suppressed
  exceptions (`[CORE-FAIL-1]` #2).
* **`ScopeShutdownException`** (`public final class ... extends
  RuntimeException`, `[CORE-STRAND-1]`, `[CORE-SCOPE-7]`): Synthesized unchecked
  **Core Early-Termination Failure** for Strands stopped early by Owning Scope
  **Scope Shutdown** and for Strands or Top-Level Scopes pre-interrupted before
  their first permit turn, distinct from `CancellationException`,
  `TimeoutException`, and JVM `InterruptedException`.
* **`UndeliveredStrandOutcomeException`** (`public final class ... extends
  RuntimeException`, `[CORE-SCOPE-4]` Part 2): Escalated once per normal Scope
  exit to `[ENV-ERR-1]` (`UNDELIVERED_STRAND_OUTCOME`) whenever one or more
  **Undelivered** `Unassigned` Strands remain after the Exit Barrier, with those
  Strands' **Reportable Failure(s)** attached as suppressed exceptions.

### 5.2 Pure `Result<T>` Sealed Union & Kotlin `Result` Alignment (`[CORE-FAIL-3]`)

`Result<T extends @Nullable Object>` is a **pure, Scope-independent** immutable
sealed union with two record implementations: `Result.Ok<T>(T value)`
(`Result.ofValue(T)`) and `Result.Failed<T>(Throwable failure)`
(`Result.ofFailure(Throwable)`). Because Strands Virtual Threads are uncolored,
`Result<T>` embeds **zero** async/Scope-coupled methods — callers compose
`Strands.async(...).awaitResultCancellingAfter(...)` or `Result.runCatching(...)`
directly inside `flatMap` / `flatRecover` without spawning hidden Virtual
Threads or coupling a value type to the current Scope.

**Chaining vs. `get*` Terminal Unwrappers & `kotlin.Result` Alignment (Guiding
Principle #3):** On `Result<T>`, chaining combinators always return
`Result<...>` (using the `flat*` prefix whenever a callback returns a `Result`
to incorporate: `map`/`flatMap` on success, `recover`/`flatRecover` and
`throwIf` on failure, plus chainable `ifOk`/`ifFailed` taps), whereas terminal
unwrappers returning `T` cluster under `get*` (`get`, `getOrDefault`,
`getOrElse`, `getOrThrow`, plus `fold`). This mirrors `kotlin.Result` while
addressing three gaps for Java Virtual Threads:

1. `Result.runCatching(Task)` declares `throws InterruptedException`, **never
   swallows direct `InterruptedException`**, and unwraps outer
   `FailedTaskException` wrappers per `[CORE-FAIL-1]` #2 (preserving
   wrapper-carried suppressed exceptions) so Strands failures remain matchable
   without conflating a child Strand's wrapped `InterruptedException` with
   caller interruption (`[CORE-FAIL-2]`). *(Prefer containerized access such as
   `awaitResult()` over `Result.runCatching(strand::await)`. Around
   `[CORE-FAIL-1]` #1 boundaries that wrap waiter interruption in
   `FailedTaskException` while restoring the thread's interrupted status — such
   as `Strands.scope` Normal-Exit Policy Actions or streaming operations — avoid
   wrapping them directly in `Result.runCatching`, or rethrow caller
   interruption via `.throwIf(e -> e instanceof InterruptedException &&
   Thread.interrupted(), e -> (InterruptedException) e)`.)*
2. Exposes symmetric **`flatMap`** and **`flatRecover`**.
3. Supports typed `Class<E>` and `Predicate` failure filters on `recover`,
   `flatRecover`, and `throwIf`, passing the caught exception (typed to `E` on
   `Class<E>` overloads; use Java 22+ `_ -> ...` when ignoring it).

**Callback Propagation & Null-Return Contract:** Combinator and tap callbacks
(`map`, `flatMap`, `recover`, `flatRecover`, `throwIf`, `ifOk`, `ifFailed`,
`getOrElse`, `getOrThrow`, `fold`) **propagate thrown exceptions directly**
rather than silently capturing them into `Result.Failed` (compose
`Result.runCatching(...)` inside `flatMap` or `flatRecover` to capture inline
non-`InterruptedException` failures). `map` and `recover` accept `null` returns
as `Result.Ok(null)`, whereas `flatMap`, `flatRecover`, `throwIf`, and
`getOrThrow` reject `null` callback returns with `NullPointerException`. `ifOk`
and `ifFailed` take non-throwing `Consumer` as lightweight taps per §1.2 #9.

| Category | Method(s) | Return Type & Contract |
| :--- | :--- | :--- |
| **Factories** | `Result.ofValue(T)`, `Result.ofFailure(Throwable)`, `Result.runCatching(Task<T, ?>) throws InterruptedException` | Pure constructors (`ofValue`/`ofFailure`), plus `runCatching` executing `task.run()` inline, rethrowing direct `InterruptedException`, and capturing other failures into `Result.Failed` (unwrapping outer `FailedTaskException` per `[CORE-FAIL-1]` #2). |
| **State & Direct Access** | `isOk()`, `isFailed()`, `value()`, `failure()` | `isOk()` is `true` on `Ok`; `isFailed()` (`!isOk()`) is `true` for all failed outcomes. `value()` throws `IllegalStateException(failure)` on `Failed`; `failure()` throws `IllegalStateException` on `Ok`. |
| **Chainable Taps** | `@CanIgnoreReturnValue Result<T> ifOk(Consumer<? super T>)`<br>`@CanIgnoreReturnValue Result<T> ifFailed(Consumer<? super Throwable>)` | Invokes action when matching and returns `this` for fluent chaining. |
| **Chaining: Success** | `Result<R> map(Transform<? super T, ? extends R, X>) throws X`<br>`Result<R> flatMap(Transform<? super T, ? extends Result<? extends R>, X>) throws X` | Transforms `Ok` (incorporating returned `Result` in `flatMap`) and preserves `Failed`. |
| **Chaining: Failure Recovery** | `Result<T> recover(Transform<? super Throwable, ? extends T, X>) throws X`<br>`Result<T> recover(Class<E>, Transform<? super E, ? extends T, X>) throws X`<br>`Result<T> recover(Predicate<? super Throwable>, Transform<? super Throwable, ? extends T, X>) throws X`<br>`Result<T> flatRecover(...)` *(same 3 filter forms returning `? extends Result<? extends T>`)* | On matching failure, passes the caught exception (typed `E` for `Class<E>`, `Throwable` otherwise) to the recovery transform; `recover` wraps returned `T` into `Ok`, while `flatRecover` incorporates returned `Result`. Returns `this` on `Ok` or non-matching failure. |
| **Chaining: Selective Rethrow** | `@CanIgnoreReturnValue Result<T> throwIf(Class<E>) throws E`<br>`@CanIgnoreReturnValue Result<T> throwIf(Class<E>, Function<? super E, ? extends X>) throws X`<br>`@CanIgnoreReturnValue Result<T> throwIf(Predicate<? super Throwable>, Function<? super Throwable, ? extends X>) throws X` | On matching failure, rethrows the matched `E` directly (1-arg) or throws the exception returned by the function (2-arg); returns `this` on `Ok` or non-matching failure. |
| **Terminal Unwrappers (`get*` & `fold`)** | `T get()`<br>`T getOrDefault(T defaultValue)`<br>`T getOrElse(Transform<? super Throwable, ? extends T, X>) throws X`<br>`T getOrThrow(Function<? super Throwable, ? extends X>) throws X`<br>`R fold(Transform<? super T, ? extends R, X>, Transform<? super Throwable, ? extends R, Y>) throws X, Y` | Exit `Result<T>` directly to `T` (or `R`): `get()` throws `FailedTaskException.wrap(failure())`; `getOrDefault` / `getOrElse` return fallback `T`; `getOrThrow` throws translated `X`; `fold` collapses both branches into `R`. |
| **Pattern-Match Helper (`Result.Failed`)** | `FailedTaskException asWrappedException()` | Returns `FailedTaskException.wrap(failure())` for fallback arms in exhaustive `switch` expressions (`case Result.Failed<?> f -> throw f.asWrappedException();`), matching `get()` without requiring callers to import or manually invoke `FailedTaskException.wrap`. |

---

## 6. Multi-Strand Composition API (`StrandCompositions`, `[COMP-*]`)

`StrandCompositions` exposes direct static factory methods combining finite
sequences of visible candidate Strands into an ordinary derived `Strand`
(default policy `Unassigned`; no intermediate one-shot composer or
`Stream<Strand<T>>` overloads):

```java
public final class StrandCompositions {
  @SafeVarargs
  public static <T extends @Nullable Object> Strand<List<T>> allSuccessful(
      Strand<? extends T>... candidates);
  public static <T extends @Nullable Object> Strand<List<T>> allSuccessful(
      Iterable<? extends Strand<? extends T>> candidates);

  @SafeVarargs
  public static <T extends @Nullable Object> Strand<T> firstSuccessful(
      Strand<? extends T>... candidates);
  public static <T extends @Nullable Object> Strand<T> firstSuccessful(
      Iterable<? extends Strand<? extends T>> candidates);

  @SafeVarargs
  public static <T extends @Nullable Object> Strand<List<Result<T>>> allCompleted(
      Strand<? extends T>... candidates);
  public static <T extends @Nullable Object> Strand<List<Result<T>>> allCompleted(
      Iterable<? extends Strand<? extends T>> candidates);
}
```

* **Covariant Inputs & Eager Preconditions (`[COMP-RULES-1.1]`,
  `[STREAM-ORDER-1]` #1)**: Accepts covariant `Strand<? extends T>` inputs
  returning wildcard-free `Strand` types (§1.2 #8; e.g.,
  `firstSuccessful(dogStrand, catStrand)` → `Strand<Animal>`). Following §1.2
  #6, rejects `null` collections or elements (`NullPointerException`), duplicate
  Strand identities (with element `null`/duplicate checks evaluated in input
  order per `[STREAM-ORDER-1]` #1) and empty sequences on `firstSuccessful`
  (`IllegalArgumentException`), out-of-*Open*-Scope calls
  (`IllegalStateException`), and invisible candidates
  (`IllegalArgumentException`). Empty sequences on `allSuccessful` and
  `allCompleted` succeed with an unmodifiable empty `List` that accepts null
  queries (such as `contains(null)` / `indexOf(null)` returning `false` / `-1`,
  e.g. `Collections.emptyList()`).
* **Immutable Repeatable Outputs**: `allSuccessful` returns an unmodifiable
  input-order `List<T>` preserving `null` elements and tolerating null queries
  (e.g. `Collections.unmodifiableList(Arrays.asList(...))`), and `allCompleted`
  returns an unmodifiable input-order `List<Result<T>>`. Both are safely
  re-readable across multiple `await()` / `observeResult*()` calls.
* **Delegated Lifecycle Control (`[COMP-RULES-1.1..1.2]`)**: Supplying a
  Candidate Strand delegates cancellation and discard control to the Composition
  (without transferring Owning Scope containment): on short-circuit or direct
  `CANCELLED` / `TIMED_OUT`, `cancel()` is invoked on all non-deciding
  candidates (including already-Terminal ones, setting `Cancel and Discard`); on
  Owning-Scope `SCOPE_SHUTDOWN`, `cancel()` is forwarded to ancestor-Scope
  candidates only (including already-Terminal ones). Callers protecting a shared
  candidate wrap it explicitly in `Strands.shield(shared)`.

---

## 7. Streaming & Concurrent Gatherers API (`[STREAM-*]`)

Both `StrandStreams.fromEmitter` and `StrandGatherers` follow §1.2's **Two-Road
Recipe vs. Instantiation** convention. Strands-owned **Scoped Streams**
(`StrandStreams.fromEmitter` and `StrandStreams.inCompletionOrder`) are strictly
sequential single-traversal streams (`[STREAM-RULES-1]` #2–#3):
`Stream.parallel()` synchronously throws `UnsupportedOperationException`;
off-Scope pulls, overlapping pulls, second traversals, and starting a traversal
after `close()` synchronously throw `IllegalStateException`; and interrupting a
consumer thread at a suspending pull restores interrupt status and throws
`FailedTaskException.wrap(InterruptedException)`.

### 7.1 Emitted Streams (`StrandStreams.fromEmitter`, `[STREAM-EMIT-1..4]`)

```java
public final class StrandStreams {
  public static <T extends @Nullable Object> Stream<T> fromEmitter(
      EmitterTask<T, ? extends Throwable> producer);
  @CheckReturnValue
  public static EmitterStreamConfig configureEmittedStream();
}

@CheckReturnValue
@ThreadSafe
public final class EmitterStreamConfig {
  public EmitterStreamConfig buffer(int size); // default: 32
  public <T extends @Nullable Object> Stream<T> fromEmitter(
      EmitterTask<T, ? extends Throwable> producer);
}

@FunctionalInterface
public interface Emitter<T extends @Nullable Object> {
  void emit(T element) throws InterruptedException;
}
```

* **`EmitterStreamConfig`**: Immutable, Scope-independent recipe with
  `buffer(int size)` (`size >= 1`, default `32`, else
  `IllegalArgumentException`) and `fromEmitter(...)`, which instantiates a
  sequential `Stream<T>` bound to the current *Open* Scope and starts its
  producer Strand eagerly (`[STREAM-EMIT-1..4]`).
* **Producer & `Stream.close()` Surface (`[STREAM-EMIT-1..4]`)**:
  * `emitter.emit(T)` is callable from the Producer Child Scope or its
    Descendant Scopes (else `IllegalStateException`) and preserves `null`
    elements.
  * `Stream.close()` is unscoped, synchronously rejects self-close from inside
    the Producer Child Scope or its Descendant Scopes (`IllegalStateException`),
    and otherwise cancels and joins the producer until Terminal without throwing
    `FailedTaskException` (preserving caller interrupt status and routing
    unexpected cleanup failures through the Owning Scope per `[STREAM-EMIT-4]`).
  * During **stream consumption** (terminal operations, `iterator()`, or
    `spliterator()` pulls — never from `Stream.close()`), unhandled producer
    exceptions (after draining prior buffered elements) are thrown via
    `FailedTaskException.wrap` (`[STREAM-EMIT-3]`; pull interruption follows §7
    above).

### 7.2 Completion-Order Streams (`StrandStreams.inCompletionOrder`, `[STREAM-ORDER-1]`)

```java
// On StrandStreams:
@SafeVarargs
public static <T extends @Nullable Object> Stream<Strand<T>> inCompletionOrder(
    Strand<T>... candidates);
public static <T extends @Nullable Object> Stream<Strand<T>> inCompletionOrder(
    Iterable<Strand<T>> candidates);
```

* Pure, non-mutating **Scoped Stream** over a snapshotted finite sequence of
  distinct visible Strands (`Strand<T>` is invariant so the return type stays a
  wildcard-free `Stream<Strand<T>>`; no `Stream<Strand<T>>` overload).
* Accepts empty candidate sequences (returning an empty stream); following §1.2
  #6, rejects `null` collections or elements (`NullPointerException`), duplicate
  Strand identities (`IllegalArgumentException`), out-of-*Open*-Scope calls
  (`IllegalStateException`), and invisible candidates
  (`IllegalArgumentException`).
* Yields each Strand once in FIFO completion order without mutating candidates,
  and `close()` is non-blocking (`[STREAM-ORDER-1]`).

> [!NOTE]
> **Caller Accounting Warning:** Because `StrandStreams.inCompletionOrder` is
> strictly non-mutating, direct callers remain responsible for awaiting,
> observing, or cancelling (`cancel()` / `onScopeExitCancelAndDiscard()`) every
> supplied Strand before its Owning Scope exits to avoid
> `UndeliveredStrandOutcomeException`.

### 7.3 Concurrent Stream Gatherers (`StrandGatherers` & `GathererConfig`, `[STREAM-GATHER-1..3]`)

```java
public final class StrandGatherers {
  public static <T extends @Nullable Object, R extends @Nullable Object>
      Gatherer<T, ?, R> map(Transform<? super T, ? extends R, ?> mapper);
  public static <T extends @Nullable Object, R extends @Nullable Object>
      Gatherer<T, ?, Result<R>> mapToResult(
          Transform<? super T, ? extends R, ?> mapper);
  @CheckReturnValue
  public static GathererConfig configureGatherer();
}

@CheckReturnValue
@ThreadSafe
public final class GathererConfig {
  public GathererConfig concurrency(int limit); // default: 8
  public GathererConfig ordered();              // default
  public GathererConfig unordered();
  public GathererConfig elementTimeout(Duration timeout); // default: unset
  public GathererConfig noElementTimeout();

  public <T extends @Nullable Object, R extends @Nullable Object>
      Gatherer<T, ?, R> map(Transform<? super T, ? extends R, ?> mapper);
  public <T extends @Nullable Object, R extends @Nullable Object>
      Gatherer<T, ?, Result<R>> mapToResult(
          Transform<? super T, ? extends R, ?> mapper);
}
```

* **Validation & Knobs (`[STREAM-GATHER-1]`, `[STREAM-GATHER-3]`)**:
  `concurrency(limit)` rejects `limit < 1` (`IllegalArgumentException`);
  `elementTimeout(timeout)` rejects `null` (`NullPointerException`) and negative
  durations (`IllegalArgumentException`, with `Duration.ZERO` as an immediate
  0 ms deadline per §1.2 #4; `noElementTimeout()` clears an inherited deadline);
  `map` and `mapToResult` reject `null` `mapper` (`NullPointerException`).
  Concurrent flattening composes orthogonally via standard `Stream.flatMap`.
* **Sequential Scope Binding (`Gatherer.ofSequential`)**: Returned `Gatherer`s
  bind eagerly to the current *Open* Evaluation Scope at stream evaluation
  (throwing `IllegalStateException` outside an *Open* Scope, even on empty
  upstreams), do not support `stream.parallel()`, and cancel remaining element
  Strands before throwing `IllegalStateException` on any off-Scope or
  concurrent/re-entrant integrator or finisher callback
  (`[STREAM-GATHER-1..2]`).
* **Failure Surface (`[STREAM-GATHER-2]`)**: `map` (Fail-Fast) emits `@Nullable
  R` and aborts on element failure via `FailedTaskException.wrap(failure)`,
  whereas `mapToResult` (Resilient) emits `Result<R>` without cancelling sibling
  Strands (§1.2 #3). Consumer interruption at suspending waits restores
  interrupt status and throws `FailedTaskException.wrap(InterruptedException)`,
  while direct downstream exceptions, synchronous spawn failures, and off-Scope
  or concurrent/re-entrant `IllegalStateException` propagate unwrapped — all
  after non-blocking `cancel()` of remaining element Strands.

---

## 8. JUnit 4 Testing Harness API: `StrandsRule` & `@InStrand` (`[TEST-RULE-*]`)

`com.google.async.strands.testing.StrandsRule` implements JUnit 4
`org.junit.rules.TestRule`, following the **Two-Road Recipe vs. Instantiation**
convention (§1.2) so teams can share an immutable `StrandsRuleConfig` across
suites while each `@Rule` field receives a fresh, isolated per-test instance:

### 8.1 Two-Road `StrandsRule` Construction (`[TEST-RULE-2]`)

```java
public final class StrandsRule implements TestRule {
  public static StrandsRule create();
  @CheckReturnValue public static StrandsRuleConfig configureRule();
}

@CheckReturnValue
@ThreadSafe
public final class StrandsRuleConfig {
  public StrandsRuleConfig environment(Environment environment);
  public StrandsRuleConfig environment(
      Supplier<? extends Environment> environmentSupplier);
  public StrandsRuleConfig runTimeout(Duration timeout); // default: 10s
  public StrandsRuleConfig teardownGracePeriod(Duration gracePeriod); // default: 2s
  public StrandsRule create();
}
```

* **`StrandsRuleConfig` Knobs** (immutable, `@CheckReturnValue`, each returning
  a new instance):
  * `environment(Environment)` / `environment(Supplier<? extends Environment>)`
    — explicit base Environment (eager instance or lazy per-Execution-Tree
    supplier, e.g., for outer Guice `@Rule` / `RuleChain` test fixtures;
    last-write-wins on the immutable recipe; rejects `null` eagerly at config
    time and rejects `null` supplier return at launch time with
    `NullPointerException`; skipped when a per-call explicit `Environment` is
    supplied; never resolves `[ENV-DEFAULT-2]` when set).
  * `runTimeout(Duration)` — per-launch Test Safety Timeout covering each
    `@InStrand` test or `run` / `runVoid` / `assertRunFails` block (`> 0`,
    rejecting `null`, zero, or negative; default **`10 seconds`**;
    automatically extended to **`30 minutes`** under interactive JDWP debugging
    (`-agentlib:jdwp` or `-Xrunjdwp`) or an extended-timeout test environment
    such as Bazel `TEST_TIMEOUT=9999` **only when using the default timeout**,
    never overriding an explicit `runTimeout(...)` or
    `teardownGracePeriod(...)`).
  * `teardownGracePeriod(Duration)` — bounded grace period (`>= 0`, rejecting
    `null` or negative; `Duration.ZERO` valid; default **`2 seconds`**) passed
    to `StrandsFuture.cancelAndAwaitTermination(Duration)` on Test Safety
    Timeout.
  * `create()` — constructs a fresh, isolated `StrandsRule` instance.

### 8.2 Declarative `@StrandsRule.InStrand` & Inline `StrandsAsserts` (`[TEST-RULE-1]`, `[TEST-RULE-3]` #3)

`@StrandsRule.InStrand` opts a test class or individual `@Test` method into
executing declaratively inside a Strands Execution Tree, paired with
`StrandsAsserts.assertStrandFails` for inline unwrapped failure assertions:

```java
// Nested on StrandsRule:
@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.METHOD, ElementType.TYPE})
public @interface InStrand {
  boolean value() default true; // method overrides class; @InStrand(false) opts out
}

// com.google.async.strands.testing.StrandsAsserts (static-importable alongside Assert.assertThrows):
public final class StrandsAsserts {
  @CanIgnoreReturnValue
  public static <E extends Throwable> E assertStrandFails(
      Class<E> expectedType, org.junit.function.ThrowingRunnable action);
}
```

* **What `@InStrand` Does (`[TEST-RULE-1]`, `[TEST-RULE-2]` #2)**: On a test
  suite with a `@Rule StrandsRule`, runs the `@Test` lifecycle (setup, test
  body, and teardown) inside a fresh Execution Tree's *Open* Main Top-Level
  Scope using `StrandsRule`'s configured Environment, `runTimeout`, and
  escalation collector (throwing `IllegalStateException` if entered while
  already inside any current Scope or while another launch is active on the same
  `StrandsRule` instance). Any uncaught failure unwraps and propagates verbatim
  to JUnit (including checked exceptions), subject to §8.4 failure precedence.
* **Placement, Inheritance & JUnit 4 Constraints (`[TEST-RULE-1]`)**: Valid on
  the test class (`@Target(TYPE)`) to opt all tests in the suite in, or on
  individual `@Test` methods (`@Target(METHOD)`). Method-level annotations
  override class-level annotations — annotate a method with `@InStrand(false)`
  to opt it out so it runs unscoped on the JUnit runner thread alongside scoped
  tests (e.g., to test out-of-Strands-Scope rejections or imperative
  `StrandsRule.run` calls). Unannotated tests default to unscoped execution.
  `@InStrand` is **not** `@Inherited` (subclasses must declare `@InStrand`
  explicitly).
  `StrandsRule` is strictly a per-test `@Rule`: `apply(...)` synchronously
  throws `IllegalStateException` if installed as a `@ClassRule` (suite
  description) or if `@InStrand` is combined with JUnit 4's `@Test(timeout =
  ...)` (whose `FailOnTimeout` runs on a separate platform thread inside the
  rule; use `StrandsRuleConfig.runTimeout(...)` instead). Likewise, JUnit 4's
  `@Test(expected = ...)` runs inside the Main Top-Level Scope before Scope
  close and without unwrapping `FailedTaskException`; prefer
  `StrandsAsserts.assertStrandFails` or `StrandsRule.assertRunFails`.
* **Pairing With `StrandsAsserts.assertStrandFails` (`[TEST-RULE-3]` #3)**:
  * Callable **inside any current Strands Scope (*Open* or *Shutting Down*) or
    outside any Strands Scope** without launching a new Execution Tree (using
    `org.junit.function.ThrowingRunnable`, matching `Assert.assertThrows`, so
    both void lambdas and `@CheckReturnValue` expressions/method refs like
    `strand::await` compile cleanly without `[CheckReturnValue]` errors).
  * Unwraps a single outer `FailedTaskException` (`[CORE-FAIL-1]` #1) when it
    has a non-null cause and `expectedType != FailedTaskException.class`
    (preserving any wrapper-carried suppressed exceptions per `[CORE-FAIL-1]`
    #2), insulating `@InStrand` unit tests from sync ↔ `Strands.async`
    refactors; throws `AssertionError` on normal return or non-matching failure
    type (attaching the evaluated non-matching failure as cause). Use standard
    `org.junit.Assert.assertThrows` when strict exact-type / wrapper
    verification is required.
  * Never matches a `StrandsRule` Test Harness Failure (`[TEST-RULE-4]`)
    regardless of `expectedType` (`AssertionError.class`,
    `FailedTaskException.class`, or `Throwable.class`): rethrows direct Test
    Harness Failures unchanged, and unwraps a single outer `FailedTaskException`
    carrying a Test Harness Failure (transferring wrapper-carried suppressed
    exceptions per `[CORE-FAIL-1]` #2) before rethrowing the unwrapped Test
    Harness Failure directly.

### 8.3 Out-of-Strands-Scope Imperative Run Surface (`StrandsRule`, `[TEST-RULE-2..3]`)

For unscoped `@Test` methods (including `@InStrand(false)` opt-outs),
`StrandsRule` exposes three out-of-Strands-Scope imperative methods designed to
avoid Java lambda ambiguity between `Task<T, ?>` and `VoidTask<?>` while
eliminating `throws Exception` boilerplate on `@Test` methods. Each also accepts
an optional
leading non-null `Environment` overload (passing `null` throws
`NullPointerException` per `[TEST-RULE-2]`), and all throw
`IllegalStateException` synchronously if invoked while `Strands.inScope() ==
true` or while another launch is active on the same `StrandsRule` instance:

| Method on `StrandsRule` | Signature | Contract |
| :--- | :--- | :--- |
| **Direct Value Run** | `@CanIgnoreReturnValue <T extends @Nullable Object> T run([Environment,] Task<T, ?>)` | Runs in a fresh Execution Tree's Main Top-Level Scope and returns `T` (preserving `null`); unwraps `ExecutionException` / `FailedTaskException` and rethrows the exact failure instance verbatim — including checked exceptions — so `@Test` methods do not require `throws Exception`. |
| **Direct Void Run** | `void runVoid([Environment,] VoidTask<?>)` | Void counterpart of `run(...)` (same zero-wrapper verbatim rethrow). |
| **Out-of-Strands-Scope Assert Fails** | `@CanIgnoreReturnValue <E extends Throwable> E assertRunFails([Environment,] Class<E>, ThrowingRunnable)` | Single-lambda out-of-Strands-Scope failure assertion accepting void lambdas and `@CheckReturnValue` expressions via `ThrowingRunnable` (directing in-Scope callers to `StrandsAsserts.assertStrandFails`, §8.2). Enforces `[TEST-RULE-3]` #2 and `[TEST-RULE-4]` precedence, returning the exact matched failure instance `E` or throwing `AssertionError` on normal return or non-matching failure type (attaching the actual failure as cause). |

### 8.4 Escalation Capture, Failure Precedence & Safety Timeouts (`[TEST-RULE-2]` #3, `[TEST-RULE-4]`)

`StrandsRule` overlays a fresh per-launch Escalation Collector onto the resolved
base `Environment` and binds `[TEST-RULE-2]` #3 and `[TEST-RULE-4]` to JUnit 4
`AssertionError` failures:

```java
// On StrandsRule (thread-safe; callable before or during execution):
public void expectUnhandledException(Environment.UnhandledSource source);
public void expectUnhandledException(
    Environment.UnhandledSource source, Class<? extends Throwable> type);
public void expectUnhandledException(
    Environment.UnhandledSource source, Predicate<? super Throwable> matcher);

public void allowUnhandledExceptions(Environment.UnhandledSource source);
public void allowUnhandledExceptions(
    Environment.UnhandledSource source, Class<? extends Throwable> type);
public void allowUnhandledExceptions(
    Environment.UnhandledSource source, Predicate<? super Throwable> matcher);
```

* **Scoping, Matching & Failure Precedence (`[TEST-RULE-4]`)**: All six methods
  are thread-safe, reject `null` with `NullPointerException`, and follow
  `[TEST-RULE-4]`'s atomic pending-rule claim (on both `@InStrand` and
  imperative launches), exhaustive non-consuming set matching, and five-level
  failure precedence — surfacing Test Harness Failures as `AssertionError` with
  secondary failures attached via `addSuppressed`. Post-cutoff declarations from
  inside any Scope bound to an already-cut-off Escalation Collector of this
  `StrandsRule` are ignored, while any other declaration arriving during
  post-cutoff evaluation (from a matcher predicate or a concurrent external
  thread) throws `IllegalStateException`. Late post-cutoff escalations forward
  permanently to the launch's captured pre-overlay base
  `Environment.unhandledExceptionHandler()`.
* **Safety Timeout & Runner Interruption (`[TEST-RULE-2]` #3)**:
  * On `runTimeout` expiry, invokes
    `StrandsFuture.cancelAndAwaitTermination(teardownGracePeriod)` on the **Main
    Top-Level Scope**'s `StrandsFuture` (aborting the grace wait if interrupted
    during teardown), restores `Thread.currentThread().interrupt()` upon exit if
    interrupted during teardown, and fails with `AssertionError` reporting
    whether teardown completed within the grace period.
  * On test-runner interruption (including pre-interrupted entry before launch),
    invokes non-blocking `StrandsFuture.cancel(true)` on the **Main Top-Level
    Scope**'s `StrandsFuture` (if launched), restores
    `Thread.currentThread().interrupt()` upon exit (after post-cutoff evaluation
    completes), and fails with `AssertionError`.

---

## 9. `Environment`, Discovery, Context, Observability & UEH (`[ENV-*]`)

### 9.1 `Environment`, Discovery, Backing Executor & Single-Base Policy Overlays (`[ENV-DEFAULT-1..2]`, `[ENV-SCHED-1]`)

`Environment` is the immutable per-Execution-Tree configuration base class
(`[ENV-DEFAULT-1]`, `[ENV-HOOK-1]`):

```java
@ThreadSafe
public abstract class Environment {
  protected Environment() {}

  public static Environment defaultEnvironment();
  @CheckReturnValue public static EnvironmentOverlayConfig configureOverlay();

  public EventListener eventListener();                        // default: EventListener.EMPTY
  public TimingMode timingMode();                              // default: TimingMode.OFF
  public Optional<ContextPropagationOperator> contextPropagationOperator(); // default: empty
  public UnhandledExceptionHandler unhandledExceptionHandler(); // default: DEFAULT (host UEH)
  public Optional<Executor> backingExecutor();                 // default: empty
  protected Optional<StrandsInterop.ExecutionTreeHandle> findAmbientExecutionTree(); // default: empty

  @FunctionalInterface
  @ThreadSafe
  public interface UnhandledExceptionHandler {
    UnhandledExceptionHandler DEFAULT = ...;
    void handle(UnhandledSource source, Throwable cause);
  }

  public enum UnhandledSource {
    UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
    COMPANION_ATTACHMENT_CLOSE_FAILURE,
    UNDELIVERED_STRAND_OUTCOME,
    UNHANDLED_CONTINUATION_SLICE_FAILURE
  }
}
```

* **Passive vs. Active Accessor Fallbacks**: Passive accessors
  (`eventListener()`, `timingMode()`, `unhandledExceptionHandler()`) are
  snapshotted at most once at Execution Tree creation under `[ENV-HOOK-1]`
  Passive Hook Isolation (`timingMode()` may be skipped when `eventListener()`
  resolves to `EventListener.EMPTY`), catching throws and treating `null`
  returns as each accessor's built-in default above. Active accessors
  (`contextPropagationOperator()`, `backingExecutor()`,
  `findAmbientExecutionTree()`) propagate throws synchronously and reject `null`
  returns with `NullPointerException`.
* **`backingExecutor()` (`[ENV-SCHED-1]`)**: Optional custom asynchronous
  backing `Executor` for the tree's Virtual Thread scheduler (default
  `Optional.empty()`). Launching an Execution Tree with a present
  `backingExecutor()` fails closed with `IllegalStateException` if the unsafe
  parallel deployment override is active (checked before scheduling
  availability), or `UnsupportedOperationException` otherwise if custom Virtual
  Thread scheduling is unavailable (`[CORE-EXEC-1]`).
* **`protected findAmbientExecutionTree()` (`[INTEROP-SPI-DISCOVERY-1]`)**:
  `Environment` is an `abstract class` (not an `interface`) so this
  out-of-Scope-only SPI hook can be `protected` — preventing external callers
  from invoking it directly and routing every lookup exclusively through
  `StrandsInterop.ambientExecutionTree([Environment])` after verifying
  `!Strands.inScope()` (invoked per lookup rather than snapshotted at Execution
  Tree creation). Subclasses in any package override this method; a custom
  cross-package delegating `Environment` wrapper forwards via
  `return StrandsInterop.ambientExecutionTree(delegate);` (the sole permitted
  non-cyclic re-entrant call under `[ENV-HOOK-1]`).

**Default `Environment` Discovery (`[ENV-DEFAULT-2]`):**
`Environment.defaultEnvironment()` resolves lazily at most once per JVM via
`java.util.ServiceLoader`. Classpath providers register `public` classes
implementing `EnvironmentProvider` with a public no-argument constructor under
`META-INF/services/com.google.async.strands.EnvironmentProvider`; JPMS named
modules register via `provides` with either a public no-argument constructor or
a `public static <ConcreteProvider> provider()` factory returning the concrete
`EnvironmentProvider` subtype (so `ServiceLoader.Provider#type()` preserves its
class name for system-property selection):

```java
@ThreadSafe
public interface EnvironmentProvider {
  enum Priority { PLATFORM, FRAMEWORK, APPLICATION }
  Priority priority();
  Environment get();
}
```

* **System Property Override**:
  `-Dcom.google.async.strands.defaultEnvironmentProvider` selects either
  `"none"` (built-in minimal `Environment`) or a registered
  `EnvironmentProvider` FQCN; unset or blank/whitespace-only is unoverridden.
* **Registration & Precedence Bindings**: Unoverridden discovery validates
  `META-INF/services/com.google.async.strands.EnvironmentProvider` and JPMS
  `provides` registrations (`EnvironmentProvider.Priority`: `APPLICATION` >
  `FRAMEWORK` > `PLATFORM`) and rejects misdeclared `Environment` services
  (under either `META-INF/services/com.google.async.strands.Environment` or JPMS
  `provides`) and `ServiceConfigurationError`.
* **Failure & Re-Entrancy Bindings**: Resolution errors (including re-entrant
  `Environment.defaultEnvironment()` calls during resolution, which immediately
  poison resolution even if caught, causing the outer call to fail with a fresh
  `IllegalStateException` wrapping the retained failure) throw
  `IllegalStateException`; any first-resolution failure is retained and
  reported as a fresh `IllegalStateException` wrapping the retained cause on
  all subsequent lookups (`[ENV-DEFAULT-2]`).

**Single-Base Policy Overlay (`Environment.configureOverlay()`):** Follows the
Two-Road recipe pattern (§1.2) for `[ENV-DEFAULT-1]`:

```java
@CheckReturnValue
@ThreadSafe
public final class EnvironmentOverlayConfig {
  public EnvironmentOverlayConfig timingMode(TimingMode timingMode);
  public EnvironmentOverlayConfig eventListener(EventListener eventListener);
  public EnvironmentOverlayConfig unhandledExceptionHandler(
      Environment.UnhandledExceptionHandler handler);
  public EnvironmentOverlayConfig backingExecutor(Executor backingExecutor);
  public EnvironmentOverlayConfig defaultBackingExecutor();
  public Environment overlay(Environment base);
}
```

* Every knob rejects `null` (`NullPointerException`), and all four knobs support
  explicit reset to built-in defaults (`TimingMode.OFF`, `EventListener.EMPTY`,
  `UnhandledExceptionHandler.DEFAULT`, `defaultBackingExecutor()`).
* `.overlay(Environment base)` validates `base != null` and returns an immutable
  `Environment` replacing configured knobs and forwarding unconfigured knobs —
  plus the atomic platform bundle (`contextPropagationOperator()`,
  `findAmbientExecutionTree()`, and `StrandsInterop.AttachmentFactory`) —
  directly to `base` (replace-or-forward only; no multi-listener teeing in v1).

### 9.2 `ContextPropagationOperator` (`[ENV-CTX-1]`)

Active Hook (`[ENV-HOOK-1]`) applied to newly started Managed Execution Virtual
Threads and deferred continuations:

```java
@FunctionalInterface
@ThreadSafe
public interface ContextPropagationOperator extends UnaryOperator<Runnable> {
  static ContextPropagationOperator identity();
  @Override Runnable apply(Runnable runnable);
  default ContextPropagationOperator captureCurrent();
  default void discard(Runnable wrapped);
}
```

* `apply(Runnable)`: Captures Logical Context on the calling thread and returns
  a non-null wrapper that installs it around the target `Runnable` and restores
  the previous context unconditionally before returning (returning `null` from
  `apply`, or passing `null` to `identity().apply`, throws
  `NullPointerException`).
* `captureCurrent()`: Captures a reusable non-null **Logical Context Snapshot**
  for deferred execution (`StrandsInterop` `ScopeHandle`; returning `null` or
  passing `null` to the default snapshot's `apply` throws
  `NullPointerException`). The default implementation invokes `apply(Runnable)`
  once on the calling thread over an internal delegating trampoline and reuses
  that wrapped `Runnable` across zero or more (potentially concurrent or
  suspension-interleaved) deferred executions; operators whose `apply` returns a
  one-shot, reference-counted, or non-reentrant/non-thread-safe `Runnable` must
  override `captureCurrent()` to snapshot once and construct a fresh,
  non-discard-requiring wrapper on each `apply(Runnable)` call (`[ENV-CTX-1]`
  #2).
* `discard(Runnable)`: Optional release hook (default validates `wrapped !=
  null` with `NullPointerException` and performs no other work, preserving
  `@FunctionalInterface`) called at most once on unexecuted **direct**
  `this.apply(Runnable)` results (for example, pre-cancelled, synchronously
  failed, or post-capture conditionally refused launches) so reference-counted
  tracers release capture-time references cleanly (`[ENV-CTX-1]` #1–#2).
  Mutually exclusive with entering `wrapped.run()`, and never invoked on
  wrappers produced by `captureCurrent().apply(Runnable)`.

### 9.3 `EventListener` & `TimingMode` (`[ENV-OBS-1]`)

Passive Hook (`[ENV-HOOK-1]`). `EventListener.UNTIMED_NANOS` equals `-1L`;
`EventListener.EMPTY` is the no-op singleton. **All methods on `EventListener`
provide `default` no-op implementations** so future observability hooks remain
source- and binary-compatible. Both explicit Scopes and Strands follow one
symmetric 3-event lifecycle (**Created → [Active Entry] → Completed**,
guaranteeing `created == completed`; details in `[ENV-OBS-1]`):

| Callback | Fired When | Duration Argument |
| :--- | :--- | :--- |
| `scopeCreate()` | Explicit Scope created (synchronously rejected or conditionally refused launches emit 0 events) | — |
| `scopeOpen(long delayNanos)` | Explicit Scope enters *Open* (omitted on short-circuited Top-Level Scopes) | Queue delay nanos on Top-Level Scopes, or `UNTIMED_NANOS` (inline Child Scopes & untimed trees) |
| `scopeClose(long runtimeNanos)` | Explicit Scope reaches *Terminated* | Execution nanos if `scopeOpen` ran in a timed tree, else `UNTIMED_NANOS` |
| `strandCreate()` | Any Strand created (synchronously rejected or conditionally refused launches emit 0 events) | — |
| `strandStart(long delayNanos)` | Active Strand enters `RUNNING` (omitted on Immediate-Terminal Strands & `READY` Strands stopped before `RUNNING`) | Queue delay nanos on queued Strands, or `UNTIMED_NANOS` (non-queued & untimed trees) |
| `strandComplete(long runtimeNanos, Strand.State state)` | Any Strand reaches Terminal `state` | Execution nanos if `strandStart` ran in a timed tree, else `UNTIMED_NANOS` |

* **`TimingMode`**: `TimingMode.OFF` passes `UNTIMED_NANOS`; `TimingMode.FULL`
  measures every timed explicit Scope and Active Strand phase (per the table
  above); `TimingMode.SAMPLE` samples once per Execution Tree (approximately
  `1 / 128` probability).

### 9.4 `UnhandledExceptionHandler` & `UnhandledSource` (`[ENV-ERR-1]`)

Passive Hook (`[ENV-HOOK-1]`) declared on `Environment` (§9.1) with `source`
first and `cause` second (matching `Thread.UncaughtExceptionHandler`), receiving
the unwrapped `cause` (`[CORE-FAIL-1]` #2) without exposing live Scope or Strand
handles. `UnhandledExceptionHandler.DEFAULT` validates non-null `source` and
`cause` (`NullPointerException`) and dispatches to
`Thread.currentThread().getUncaughtExceptionHandler()` (falling back to
`Thread.getDefaultUncaughtExceptionHandler()`, or `System.err` if null).

---

## 10. Cross-Runtime Interoperability SPI (`StrandsInterop`)

`StrandsInterop` consolidates cross-runtime interoperability into **two
thread-safe handles** (`ScopeHandle` and `ExecutionTreeHandle`), pure read-only
out-of-Scope ambient discovery, and tree-owned **Companion Attachments**
(following §1.2 #5–#6's refusal and validation rules).

### 10.1 Scope-Bound Handle (`ScopeHandle`, `[INTEROP-SPI-SCOPE-1]`)

```java
@ThreadSafe
public final class StrandsInterop {
  public static Optional<ScopeHandle> tryCaptureOpenScopeHandle();

  @ThreadSafe
  public static final class ScopeHandle {
    public <T extends @Nullable Object> Optional<StrandsFuture<T>> tryAsync(
        Task<T, ? extends Throwable> task);
    @CanIgnoreReturnValue
    public boolean tryDispatch(Runnable slice);
  }
}
```

* **`tryCaptureOpenScopeHandle()`**: Returns `Optional.empty()` when called
  out-of-Scope or inside a *Shutting Down* Scope; otherwise captures the
  current *Open* Scope together with a reusable Logical Context Snapshot.
* **`tryAsync(Task)`**: Spawns a `Cancel and Discard`, Uniformly Undelivered
  Child Strand in the captured Scope and returns a unified
  `Optional<StrandsFuture<T>>` (or `Optional.empty()` once the Scope enters
  *Shutting Down*).
* **`tryDispatch(Runnable)`**: Schedules a Raw Continuation Slice in the
  captured Scope (returning `false` once *Shutting Down*; non-absorbed throws
  escalate as `UNHANDLED_CONTINUATION_SLICE_FAILURE`).

### 10.2 Execution-Tree Handle, Environment Lookup & Ambient Discovery

Covers `[INTEROP-SPI-TOPLEVEL-1]`, `[INTEROP-SPI-PAIRED-1]`, and
`[INTEROP-SPI-DISCOVERY-1]`:

```java
// On StrandsInterop:
public static Optional<ExecutionTreeHandle> findCurrentExecutionTreeHandle();
public static Optional<Environment> findCurrentEnvironment();
public static Optional<ExecutionTreeHandle> ambientExecutionTree();
public static Optional<ExecutionTreeHandle> ambientExecutionTree(
    Environment environment);

@ThreadSafe
public static final class ExecutionTreeHandle {
  public <T extends @Nullable Object> Optional<StrandsFuture<T>>
      tryRunIndependentTopLevelScope(Task<T, ? extends Throwable> task);
  @CanIgnoreReturnValue
  public boolean tryExecuteOnTaskScheduler(Runnable turn);
}
```

* **In-Scope Lookups (`findCurrentExecutionTreeHandle`,
  `findCurrentEnvironment`)**: Pure O(1) read-only lookups accepting **any**
  current Scope (including an inner *Shutting Down* Child Scope) and returning
  `Optional.empty()` out-of-Scope. `findCurrentExecutionTreeHandle()` is
  Snapshot-free; `findCurrentEnvironment()` returns the current Scope's
  immutable `Environment` (enabling
  `findCurrentEnvironment().orElseGet(Environment::defaultEnvironment)` for
  nested overlays or attachment factories).
* **Out-of-Scope Ambient Discovery (`ambientExecutionTree([Environment])`)**:
  Rejects `null` `environment` with `NullPointerException` before checking Scope
  state (§1.2 #6), throws `IllegalStateException` if called while
  `Strands.inScope() == true` (before consulting `environment` or resolving
  `[ENV-DEFAULT-2]` on the 0-arg overload), then delegates to `protected
  Environment.findAmbientExecutionTree()`, returning `Optional.empty()` when no
  ambient Execution Tree is bound.
* **`ExecutionTreeHandle` Submissions**:
  * `tryRunIndependentTopLevelScope(Task)` opens a peer Independent Top-Level
    Scope returning `Optional<StrandsFuture<T>>`, or `Optional.empty()` before
    initial launch commits (`[INTEROP-SPI-ATTACH-1]`) or once *Terminated*.
  * `tryExecuteOnTaskScheduler(Runnable)` conditionally enqueues an unscoped
    Permit-Sharing Callback Turn serialized on the tree's Single-Execution
    Permit, returning `false` before initial launch commits
    (`[INTEROP-SPI-ATTACH-1]`) or once *Terminated* (see
    `[INTEROP-SPI-PAIRED-1]` and `architecture.md`).

### 10.3 Tree-Owned Companion Attachments (`[INTEROP-SPI-ATTACH-1]`)

```java
// On StrandsInterop:
@ThreadSafe
public interface Attachment extends AutoCloseable {}

@FunctionalInterface
@ThreadSafe
public interface AttachmentFactory {
  @Nullable Attachment create(ExecutionTreeHandle treeHandle);
}

public static Environment withAttachmentFactory(
    Environment base, AttachmentFactory factory);
public static void registerDefaultAttachmentFactory(
    String frameworkId, @Nullable AttachmentFactory factory);
public static @Nullable Attachment currentAttachment();
```

* **Registration**: `withAttachmentFactory(base, factory)` attaches a reusable
  per-tree factory to `base` (unconditionally shadowing the process-wide
  default; stacking replaces any inner factory on `base`,
  `Environment.configureOverlay()` forwards the configured factory
  automatically, while custom cross-package delegating `Environment` subclasses
  do not inherit `base`'s factory — apply `withAttachmentFactory` outermost or
  use `Environment.configureOverlay()`).
  `registerDefaultAttachmentFactory(frameworkId, factory)` registers a
  process-wide default for newly started trees (passing `null` clears and
  releases the claim; throwing `NullPointerException` on `null` `frameworkId`,
  `IllegalArgumentException` on blank `frameworkId`, and
  `IllegalStateException` when registering or clearing under a distinct
  `frameworkId` while claimed).
* **Lookup & Lifecycle**: `currentAttachment()` returns the current Execution
  Tree's attachment (or `null` if none was created) from any current Scope,
  throwing `IllegalStateException` outside any Scope so *"out-of-Scope"* stays
  distinct from *"no attachment"*. Attachments are bound 1:1 to their Execution
  Tree and closed at most once (`[INTEROP-SPI-ATTACH-1]`; post-launch teardown
  close failures escalate as `COMPANION_ATTACHMENT_CLOSE_FAILURE`, whereas
  synchronous launch-failure rollback attaches close failures as suppressed).
