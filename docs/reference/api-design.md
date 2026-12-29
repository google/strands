# Strands API Design & Java Surface Binding

This document specifies how the domain concepts and normative invariants in
[`spec/core.md`](spec/core.md), [`spec/composition.md`](spec/composition.md),
[`spec/environment.md`](spec/environment.md),
[`spec/interop-spi.md`](spec/interop-spi.md),
[`spec/streams.md`](spec/streams.md), and [`spec/testing.md`](spec/testing.md)
map onto concrete Java types, method signatures, exception contracts, and
configuration hooks in Strands (within the integration boundaries in
[`integration-assumptions.md`](integration-assumptions.md)). Illustrative
non-normative Java snippets for the locked specifications live in
[`spec-api-examples/`](spec-api-examples/index.md).

Separating semantic invariants (`spec/*.md`) from Java surface design (this
document) and internal implementation mechanics
(`architecture.md`) keeps the concurrency model clear of
accidental syntax choices while preserving exact API contracts and design
rationale.

---

## 1. Cross-Concept Conventions, Three-Tier Layering & Document Map

### 1.1 Cross-Concept Java API Conventions

Across all public types and factory classes, Strands enforces ten cross-cutting
conventions:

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
   duration on waits, deadlines, and grace periods over already-started work
   (e.g., `*CancellingAfter`, `awaitTermination`), and is rejected where
   strictly positive execution-timeout bounds apply to not-yet-started work
   (`StrandsRuleConfig.runTimeout`, `GathererConfig.elementTimeout`); unbounded
   waits omit `Duration` (or reset an inherited timeout via
   `noElementTimeout()`).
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
   `StrandsInterop.ambientExecutionTree([Environment])` throws `ISE` on a
   `Strands-Thread` and returns `Optional.empty()` when no ambient tree is
   bound; `Strand.observeResultNow()` throws `ISE` outside visibility and
   returns `Optional.empty()` while **Non-Terminal**).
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
10. **Calling Context & Positive Guarantee Tags (`spec/core.md` §1.3–§1.4)**:
    * **Normative Inheritance**: Every Java method inherits its Calling Context
      (`Strands-Thread`, `External-Thread`, `Any-Thread`) and positive guarantee
      tags from [`spec/core.md`](spec/core.md) §1.3–§1.4 or its governing
      companion specification's §1.
    * **Java-Only Value, Recipe & Adapter Surfaces**: Pure Java-only value,
      exception, enum, adapter, immediate-handle, and stateless recipe/builder
      operations that neither bind a Scope nor invoke a caller callback (e.g.,
      `configure*()` builders/knobs, non-callback `Result.*` methods, exception
      constructors/`FailedTaskException.wrap`, `Task.of`,
      `StrandsFuture.immediateCancelled()`, `StrandsRule.create()`) are
      **`Any-Thread`** · **`Non-Suspending`**, **`Interrupt-Tolerant`**
      *(Scope-bound terminal instantiations such as
      `EmitterStreamConfig.fromEmitter(...)` inherit their governing companion
      specification's tags)*. Pure value combinators that invoke caller
      callbacks inline (e.g., `Result.runCatching`, `map`, `recover`, `fold`)
      are **`Any-Thread`** *(unmarked — blocking and interrupt behavior follows
      the supplied callback)*.

### 1.2 Three-Tier Layering & Document Map

Ordered from everyday application APIs to specialized hooks and interop SPI,
mapping each section to its semantic tier (Guiding Principle #4 in
[`spec/core.md`](spec/core.md); Tier 3 **Ecosystem Adapters** live in separate
`interop-*.md` specifications built on Tier 1 Foundation):

| Section | Tier | Primary Java Types | Normative Spec |
| :--- | :--- | :--- | :--- |
| **§2. Execution Trees & Scopes** | 1. Foundation | `Strands` (`concurrent`, `scope`, `launch`, `inScope`), `StrandsFuture<T>` | [`spec/core.md`](spec/core.md) |
| **§3. Strands, Await & Observe** | 1. Foundation | `Strands` (`async`, `toStrand`, `shield`), `Strand<T>`, `Strand.State`, `Task`, `VoidTask`, `Transform`, `EmitterTask` | [`spec/core.md`](spec/core.md) |
| **§4. Outcomes & `Result<T>`** | 1. Foundation | `Result<T>` (`Ok`, `Failed`), `FailedTaskException`, `ScopeShutdownException`, `UndeliveredStrandOutcomeException` | [`spec/core.md`](spec/core.md) |
| **§5. Multi-Strand Composition** | 2. Core-Conserving | `StrandCompositions` (`allSuccessful`, `firstSuccessful`, `allCompleted`) | [`spec/composition.md`](spec/composition.md) |
| **§6. Streams & Gatherers** | 2. Core-Conserving | `StrandStreams`, `Emitter<T>`, `EmitterStreamConfig`, `StrandGatherers`, `GathererConfig` | [`spec/streams.md`](spec/streams.md) |
| **§7. JUnit 4 Testing Harness** | 2. Core-Conserving | `StrandsRule` (`@StrandsRule.InStrand`), `StrandsRuleConfig`, `StrandsAsserts` | [`spec/testing.md`](spec/testing.md) |
| **§8. Environment & Hooks** | 1. Foundation | `Environment`, `EnvironmentOverlayConfig`, `EnvironmentProvider`, `ContextPropagationOperator`, `EventListener`, `TimingMode` | [`spec/environment.md`](spec/environment.md) |
| **§9. Cross-Runtime Interop SPI** | 1. Foundation | `StrandsInterop` (`ScopeHandle`, `ExecutionTreeHandle`, `Attachment`, `AttachmentFactory`) | [`spec/interop-spi.md`](spec/interop-spi.md) |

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
  @Override @CanIgnoreReturnValue boolean cancel(boolean mayInterruptIfRunning);
  void awaitTermination() throws InterruptedException;
  boolean awaitTermination(Duration timeout) throws InterruptedException;
  void cancelAndAwaitTermination() throws InterruptedException;
  boolean cancelAndAwaitTermination(Duration timeout) throws InterruptedException;
  void addTerminationListener(Runnable listener, Executor executor);
}
```

* **Unified Handle & Scheduling Exceptions (`[CORE-EXEC-1]`, `[CORE-SCOPE-7]`,
  `[ENV-SCHED-1]`)**: `StrandsFuture<T>` is the single external completion
  handle across `Strands.concurrent`,
  `ExecutionTreeHandle.tryRunIndependentTopLevelScope`, and
  `ScopeHandle.tryAsync`. `Strands.concurrent` throws
  `UnsupportedOperationException` if required custom Virtual Thread scheduling
  is unavailable (see §8.1 for `IllegalStateException` with a custom
  `backingExecutor()` under the unsafe parallel deployment override). Passing
  `null` for
  `environment` (or the 1-arg overload) selects the enclosing Scope's
  `Environment` when `Strands.inScope()` is `true`, or
  `Environment.defaultEnvironment()` otherwise (`[ENV-DEFAULT-1]`).
* **Java `ListenableFuture` & Termination Bindings (`[CORE-SCOPE-7]`,
  `[CORE-FAIL-1]` #2)**:
  * Resolves with `@Nullable T` or the unwrapped failure cause. An uncaught
    `CancellationException` completes exceptionally with `isCancelled() ==
    false`; `isCancelled() == true` holds only on direct handle cancellation or
    `StrandsFuture.immediateCancelled()`. `StrandsFuture.immediateCancelled()`
    returns a handle that is already both cancelled (`isCancelled() == true`)
    and *Terminated* (so `awaitTermination*` returns immediately and
    `addTerminationListener` fires immediately).
  * `cancel(boolean)` is non-joining and ignores `mayInterruptIfRunning`
    (unconditionally interrupting); `awaitTermination([Duration])` and
    `cancelAndAwaitTermination([Duration])` clear caller interrupt status when
    throwing `InterruptedException` (rejecting `null` / `< 0` per §1.1 #6);
    `addTerminationListener(Runnable, Executor)` fires once at *Terminated*. For
    `ScopeHandle.tryAsync`, `awaitTermination`, `cancelAndAwaitTermination`, and
    `addTerminationListener` bind to the child Strand's **Terminal** boundary.
    Inherited `ListenableFuture.addListener(Runnable, Executor)` delegates
    dispatch and exception handling to `ListenableFuture` (Guava
    `AbstractFuture`), while `addTerminationListener` isolates all
    listener-dispatch failures across transition-time and post-*Terminated*
    dispatch.

### 2.2 Current Scope Affinity & Recipe vs. Instantiation: `Strands.inScope`

`Strands.inScope()` returns `true` iff the calling thread is executing inside
any current Strands Scope (*Open* or *Shutting Down*, `[CORE-SCOPE-1]`). All
direct scope-bound instantiations (`Strands`, `StrandCompositions`,
`StrandStreams`, and `StrandGatherers` pipeline evaluation per
`[CORE-SCOPE-1]` #1) synchronously throw `IllegalStateException` outside a
current *Open* Scope; stateless reusable recipes (`configure*()` builders and
constructed `Gatherer` instances) hold no Scope and may be created anywhere.
`StrandsInterop`'s Scope-affinity rules follow §1.1 #5 and §9.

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

Java binds `[CORE-SCOPE-3]`'s monotonic policy lattice (`Unassigned → Await and
Report → Cancel and Discard`, no `scopeExitPolicy()` getter) to fluent
`@CanIgnoreReturnValue` methods using the `onScopeExit*` prefix (distinguishing
deferred policy registration from immediate `await*()`/`cancel()` actions):

| Policy (`[CORE-SCOPE-3]`) | Java Assignment / Default | Normal-Exit Java Exception / Escalation (`[CORE-SCOPE-4]`) |
| :--- | :--- | :--- |
| **`Unassigned`** | Default on `async`, `toStrand`, `shield`, `StrandCompositions.*` | `UndeliveredStrandOutcomeException` via `UNDELIVERED_STRAND_OUTCOME` |
| **`Await and Report`** | `Strands.launch(VoidTask)` or `strand.onScopeExitAwaitAndReport()` | Throws `FailedTaskException` on first snapshotted failure / interrupt *(post-snapshot undelivered non-`SUCCEEDED` Strands escalate via `UNDELIVERED_STRAND_OUTCOME`)* |
| **`Cancel and Discard`** | `strand.onScopeExitCancelAndDiscard()`, `ScopeHandle.tryAsync`, or implicitly via `cancel()` / `*CancellingAfter` expiry | Primary Outcome discarded; unexpected cleanup failures escalate via `UNDELIVERED_CANCELLATION_CLEANUP_FAILURE` |

* Both `onScopeExit*` methods return `this` and throw `IllegalStateException`
  outside the exact *Open* Owning Scope or when calling
  `onScopeExitAwaitAndReport()` after `Cancel and Discard`.
* `Strands.launch(VoidTask<? extends Throwable>)` is `@CanIgnoreReturnValue` and
  returns a `Strand<@Nullable Void>` preset to `Await and Report`.

---

## 3. Work Interfaces & `Strand<T>` Surface

### 3.1 Checked-Exception Functional Interfaces

Strands defines four functional interfaces — three parameterized over a thrown
`Throwable` type parameter `X` so checked exceptions compose cleanly inside
lambdas without boilerplate `try`/`catch` wrappers, plus `EmitterTask<T>` for
asynchronous stream producers. `Task<T, X>` and `Transform<I, O, X>` are
**general throwing functional interfaces**. They are not inherently async: they
execute inline on the calling thread when passed to `Strands.scope` or `Result`,
and asynchronously on a Virtual Thread when passed to Virtual-Thread-spawning
operations such as `Strands.concurrent` or `Strands.async`.

| Functional Interface | Signature | Purpose |
| :--- | :--- | :--- |
| `Task<T extends @Nullable Object, X extends Throwable>` | `T run() throws X` | General throwing supplier (`Callable` with exact thrown type `X`) for `concurrent`, `scope`, `async`, `Result.runCatching`, and `StrandsRule.run`. |
| `VoidTask<X extends Throwable>` | `void run() throws X` | Side-effecting computation for `Strands.launch` and `StrandsRule.runVoid`. |
| `Transform<I extends @Nullable Object, O extends @Nullable Object, X extends Throwable>` | `O apply(I input) throws X` | General throwing function for `StrandGatherers` and `Result` combinators. |
| `EmitterTask<T extends @Nullable Object>` | `void run(Emitter<T> emitter) throws Throwable` | Backpressured element producer for `StrandStreams.fromEmitter`. |

* **Standard-Library & Void-to-`Task` Adaptation:** `Task.of(VoidTask<X>)`
  adapts any non-null `VoidTask<X>` (including checked or unchecked void
  lambdas, or an existing `Runnable` via `Task.of(runnable::run)`) to
  `Task<@Nullable Void, X>`; an existing `Callable<T>` converts directly via
  `callable::call`.

### 3.2 `Strand.State` & Core Early-Termination Failures (`[CORE-STRAND-1]`)

`Strand.state()` returns one of eight public `Strand.State` constants (with
`isTerminal()` returning `true` for the five terminal states) binding
`[CORE-STRAND-1]`'s lifecycle states and mutually distinct Core
Early-Termination Failures to concrete Java exception types:

| `Strand.State` | `isTerminal()` | Spec State (`[CORE-STRAND-1]`) & Java Cause Binding |
| :--- | :---: | :--- |
| `READY` | `false` | *Schedulable* |
| `RUNNING` | `false` | *Running* |
| `CANCELLING` | `false` | *Cancelling* |
| `SUCCEEDED` | `true` | *Succeeded* (`@Nullable T`) |
| `FAILED` | `true` | General *Failed* (any unwrapped `Throwable`) |
| `CANCELLED` | `true` | *Cancelled* — synthesized `CancellationException` |
| `TIMED_OUT` | `true` | *Timed Out* — synthesized `TimeoutException` |
| `SCOPE_SHUTDOWN` | `true` | *Scope Shutdown* — synthesized unchecked `ScopeShutdownException` |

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

* **Factory & Method Bindings**: `Strands.async` (`[CORE-STRAND-2]`),
  `Strands.toStrand` (`[CORE-STRAND-3]`, forwarding `future.cancel(true)`), and
  `Strands.shield` (`[CORE-STRAND-5]`, rejecting invisible targets with
  `IllegalArgumentException`) all require a current *Open* Scope
  (`IllegalStateException` otherwise) and default to `Unassigned`.
* **Visibility & Await vs. Observe Bindings (`[CORE-SCOPE-1]`,
  `[CORE-STRAND-4]`, `[CORE-STRAND-6]`)**: All Outcome Access methods
  (`await*`, `observeResult*`) throw `IllegalStateException` outside downward
  visibility of the Owning Scope; only `state()` and `cancel()` are unscoped.
  Because overloading `await(Duration)` hides destructive timeout cancellation
  on multi-reader Strands and bare `Optional<@NonNull T>` traps `null`/`Void`
  values, `Strand<T>` separates non-cancelling Outcome Access primitives
  (`await`, `awaitResult`, `observeResultNow`, `observeResultFor`), standalone
  non-blocking cancellation (`cancel`), and explicit cancelling deadline
  combinations (`*CancellingAfter`) — all following §1.1 #4 (`Duration.ZERO` =
  immediate 0 ms), §1.1 #6 (`NullPointerException` / `IllegalArgumentException`
  / `IllegalStateException`), and `[CORE-FAIL-2]` (clearing caller interrupt
  status on `InterruptedException`):

| Spec Action (`[CORE-STRAND-4]`, `[CORE-STRAND-6]`) | Java Method(s) *(all throw `InterruptedException` except `observeResultNow`)* | Return / Failure Binding (§1.1 #3) |
| :--- | :--- | :--- |
| **Await** | `await()` / `awaitResult()` | `@Nullable T` or `FailedTaskException` / `Result<T>` |
| **Deadline Await** | `awaitCancellingAfter(Duration)` / `awaitResultCancellingAfter(Duration)` | `@Nullable T` or `FailedTaskException` / `Result<T>` |
| **Immediate Observe** | `observeResultNow()` *(no `IE`)* | `Optional<Result<T>>` |
| **Timed Observe** | `observeResultFor(Duration)` | `Optional<Result<T>>` |
| **Deadline Observe** | `observeResultCancellingAfter(Duration)` | `Optional<Result<T>>` |

---

## 4. Failure Wrapping, `ScopeShutdownException`, `UndeliveredStrandOutcomeException` & Pure `Result<T>`

### 4.1 `FailedTaskException`, `ScopeShutdownException` & `UndeliveredStrandOutcomeException`

* **`FailedTaskException`** (`public final class ... extends RuntimeException`,
  `[CORE-FAIL-1]`): Single-layer unchecked propagation wrapper thrown by
  `await()`, `awaitCancellingAfter()`, `Result.get()`, Scope Normal-Exit Policy
  Actions, and failing/interrupted streaming operations. Exposes
  `public FailedTaskException(Throwable cause)` (rejecting `null` with
  `NullPointerException`), `public static FailedTaskException wrap(Throwable)`
  (returning an existing `FailedTaskException` unchanged), and a non-null
  `public Throwable getCause()` override. At execution-capture, Top-Level
  handle-delivery, suppression, and Unhandled Exception Handler escalation
  boundaries, Strands idempotently strips outer `FailedTaskException` and
  `ExecutionException` wrappers while preserving any wrapper-carried suppressed
  exceptions (`[CORE-FAIL-1]` #2).
* **`ScopeShutdownException`** (`public final class ... extends
  RuntimeException`, `[CORE-STRAND-1]`, `[CORE-SCOPE-4]`): Synthesized unchecked
  **Core Early-Termination Failure** for Strands stopped early by Owning Scope
  **Scope Shutdown**, distinct from `CancellationException`,
  `TimeoutException`, and JVM `InterruptedException`. Exposes public
  `ScopeShutdownException()` and `ScopeShutdownException(@Nullable String)`
  constructors.
* **`UndeliveredStrandOutcomeException`** (`public final class ... extends
  RuntimeException`, `[CORE-SCOPE-4]` Part 2; package-private constructor,
  runtime-instantiated only): Escalated once per Normal Scope
  Exit to `[ENV-ERR-1]` (`UNDELIVERED_STRAND_OUTCOME`) whenever one or more
  **Undelivered** `Unassigned` Strands — or post-snapshot **Undelivered**
  `Await and Report` Strands not in `SUCCEEDED` — remain after the Exit Barrier,
  with those Strands' **Reportable Failure(s)** attached as suppressed
  exceptions.

### 4.2 Pure `Result<T>` Sealed Union & Kotlin `Result` Alignment (`[CORE-FAIL-3]`)

`Result<T extends @Nullable Object>` is a **pure, Scope-independent** immutable
sealed union with two record implementations: `Result.Ok<T>(T value)`
(`Result.ofValue(T)`) and `Result.Failed<T>(Throwable failure)`
(`Result.ofFailure(Throwable)`). Because Strands Virtual Threads are uncolored,
`Result<T>` embeds **zero** async/Scope-coupled methods — callers compose
`Strands.async(...).awaitResultCancellingAfter(...)` or `Result.runCatching(...)`
directly inside `flatMap` / `flatRecover`.

**Naming & `kotlin.Result` Alignment (Guiding Principle #3):** Chaining
combinators return `Result<...>` (`flat*` when the callback returns a `Result`,
with `Class<E>` and `Predicate` filters on failure combinators), while terminal
unwrappers exit to `T` under `get*` (plus `fold`). Unlike `kotlin.Result`,
`Result.runCatching(Task)` declares `throws InterruptedException`, **never
swallows direct `InterruptedException`** (`[CORE-FAIL-2]`), and strips outer
`FailedTaskException` wrappers only, leaving `ExecutionException` intact while
preserving wrapper-carried suppressed exceptions (`[CORE-FAIL-4]` #1). Prefer
`awaitResult()` over `Result.runCatching(strand::await)`, and avoid wrapping
`[CORE-FAIL-1]` #1 boundaries that wrap waiter interruption in
`FailedTaskException` directly in `Result.runCatching` without rethrowing caller
interruption.

**Callback Propagation & Null-Return Contract:** Combinator and tap callbacks
**propagate thrown exceptions directly** rather than capturing them into
`Result.Failed`. `map` and `recover` accept `null` returns as `Result.Ok(null)`,
whereas `flatMap`, `flatRecover`, `throwIf`, and `getOrThrow` reject `null`
callback returns with `NullPointerException`. `ifOk` and `ifFailed` take
non-throwing `Consumer` taps per §1.1 #9.

| Category | Method(s) | Return Type & Contract |
| :--- | :--- | :--- |
| **Factories** | `Result.ofValue(T)`, `Result.ofFailure(Throwable)`, `Result.runCatching(Task<T, ?>) throws InterruptedException` | Pure constructors (`ofValue`/`ofFailure`), plus `runCatching` executing `task.run()` inline, rethrowing direct `InterruptedException`, and capturing other failures into `Result.Failed` (stripping outer `FailedTaskException` wrappers only, leaving `ExecutionException` intact). |
| **State & Direct Access** | `isOk()`, `isFailed()`, `value()`, `failure()` | `isOk()` is `true` on `Ok`; `isFailed()` (`!isOk()`) is `true` for all failed outcomes. `value()` throws `IllegalStateException(failure)` on `Failed`; `failure()` throws `IllegalStateException` on `Ok`. |
| **Chainable Taps** | `@CanIgnoreReturnValue Result<T> ifOk(Consumer<? super T>)`<br>`@CanIgnoreReturnValue Result<T> ifFailed(Consumer<? super Throwable>)` | Invokes action when matching and returns `this` for fluent chaining. |
| **Chaining: Success** | `Result<R> map(Transform<? super T, ? extends R, X>) throws X`<br>`Result<R> flatMap(Transform<? super T, ? extends Result<? extends R>, X>) throws X` | Transforms `Ok` (incorporating returned `Result` in `flatMap`) and preserves `Failed`. |
| **Chaining: Failure Recovery** | `Result<T> recover(Transform<? super Throwable, ? extends T, X>) throws X`<br>`Result<T> recover(Class<E>, Transform<? super E, ? extends T, X>) throws X`<br>`Result<T> recover(Predicate<? super Throwable>, Transform<? super Throwable, ? extends T, X>) throws X`<br>`Result<T> flatRecover(...)` *(same 3 filter forms returning `? extends Result<? extends T>`)* | On matching failure, passes the caught exception (typed `E` for `Class<E>`, `Throwable` otherwise) to the recovery transform; `recover` wraps returned `T` into `Ok`, while `flatRecover` incorporates returned `Result`. Returns `this` on `Ok` or non-matching failure. |
| **Chaining: Selective Rethrow** | `@CanIgnoreReturnValue Result<T> throwIf(Class<E>) throws E`<br>`@CanIgnoreReturnValue Result<T> throwIf(Class<E>, Function<? super E, ? extends X>) throws X`<br>`@CanIgnoreReturnValue Result<T> throwIf(Predicate<? super Throwable>, Function<? super Throwable, ? extends X>) throws X` | On matching failure, rethrows the matched `E` directly (1-arg) or throws the exception returned by the function (2-arg); returns `this` on `Ok` or non-matching failure. |
| **Terminal Unwrappers (`get*` & `fold`)** | `T get()`<br>`T getOrDefault(T defaultValue)`<br>`T getOrElse(Transform<? super Throwable, ? extends T, X>) throws X`<br>`T getOrThrow(Function<? super Throwable, ? extends X>) throws X`<br>`R fold(Transform<? super T, ? extends R, X>, Transform<? super Throwable, ? extends R, Y>) throws X, Y` | Exit `Result<T>` directly to `T` (or `R`): `get()` throws `FailedTaskException.wrap(failure())`; `getOrDefault` / `getOrElse` return fallback `T`; `getOrThrow` throws translated `X`; `fold` collapses both branches into `R`. |
| **Pattern-Match Helper (`Result.Failed`)** | `FailedTaskException asWrappedException()` | Returns `FailedTaskException.wrap(failure())` for fallback arms in exhaustive `switch` expressions (`case Result.Failed<?> f -> throw f.asWrappedException();`), matching `get()` without requiring callers to import or manually invoke `FailedTaskException.wrap`. |

---

## 5. Multi-Strand Composition API (`StrandCompositions`, `[COMP-*]`)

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

* **Java Types, Exceptions & Outputs (`[COMP-RULES-1.1..1.2]`,
  `[STREAM-ORDER-1]` #1)**: Accepts covariant `Strand<? extends T>` inputs
  returning wildcard-free `Strand` types (§1.1 #8). Following §1.1 #6, rejects
  `null` collections/elements (`NullPointerException`), duplicate Strand
  identities and empty `firstSuccessful` sequences (`IllegalArgumentException`),
  out-of-*Open*-Scope calls (`IllegalStateException`), and invisible candidates
  (`IllegalArgumentException`). Multi-element outputs (`allSuccessful`,
  `allCompleted`) return immutable, repeatable, null-query-tolerant `List`s
  (e.g., `Collections.emptyList()` or
  `Collections.unmodifiableList(Arrays.asList(...))`), with `allSuccessful`
  preserving `null` elements. Callers protecting a shared candidate from
  delegated cancellation wrap it explicitly in `Strands.shield(shared)`
  (`[CORE-STRAND-5]`).

---

## 6. Streaming & Concurrent Gatherers API (`[STREAM-*]`)

Both `StrandStreams.fromEmitter` and `StrandGatherers` follow §1.1's **Two-Road
Recipe vs. Instantiation** convention. Strands-owned **Scoped Streams**
(`StrandStreams.fromEmitter` and `StrandStreams.inCompletionOrder`) bind
`[STREAM-RULES-1]` #2–#3 to standard JDK `Stream`: evaluating a parallel Scoped
Stream throws `UnsupportedOperationException` at or before traversal start
(`IA-EXT-6`); off-Scope pulls, second traversals, and starting a traversal after
`close()` throw `IllegalStateException`; and consumer interruption at suspending
waits restores interrupt status and throws
`FailedTaskException.wrap(InterruptedException)`.

### 6.1 Emitted Streams (`StrandStreams.fromEmitter`, `[STREAM-EMIT-1..4]`)

```java
public final class StrandStreams {
  public static <T extends @Nullable Object> Stream<T> fromEmitter(
      EmitterTask<T> producer);
  @CheckReturnValue
  public static EmitterStreamConfig configureEmittedStream();
}

@CheckReturnValue
@ThreadSafe
public final class EmitterStreamConfig {
  public EmitterStreamConfig buffer(int size); // default: 32
  public <T extends @Nullable Object> Stream<T> fromEmitter(
      EmitterTask<T> producer);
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
  * `Stream.close()` requires downward visibility of the Owning Scope
    (`Strands-Thread`) and synchronously rejects calls outside that visibility
    or self-close from inside the Producer Child Scope or its Descendant Scopes
    (`IllegalStateException`; subject to `IA-EXT-6`); otherwise it cancels and
    joins the producer uninterruptibly (deferring and restoring caller
    interruption) until Terminal without throwing Producer primary or unwinding
    cleanup failures (`[STREAM-EMIT-4]`).
  * During **stream consumption** (terminal operations, `iterator()`, or
    `spliterator()` pulls — never from `Stream.close()`), unhandled producer
    exceptions (after draining prior buffered elements) are thrown via
    `FailedTaskException.wrap` (`[STREAM-EMIT-3]`; pull interruption follows §6
    above).

### 6.2 Completion-Order Streams (`StrandStreams.inCompletionOrder`, `[STREAM-ORDER-1]`)

```java
// On StrandStreams:
@SafeVarargs
public static <T extends @Nullable Object> Stream<Strand<T>> inCompletionOrder(
    Strand<T>... candidates);
public static <T extends @Nullable Object> Stream<Strand<T>> inCompletionOrder(
    Iterable<Strand<T>> candidates);
```

* **Java Bindings (`[STREAM-ORDER-1]`)**: Invariant `Strand<T>` keeps the return
  type wildcard-free (`Stream<Strand<T>>`); no `Stream<Strand<T>>` input
  overload is provided. Precondition exceptions follow §5
  (`NullPointerException`, `IllegalArgumentException`,
  `IllegalStateException`); `close()` is unmarked `Strands-Thread` requiring
  downward visibility of the Owning Scope (else `IllegalStateException`;
  subject to `IA-EXT-6`; see `[STREAM-ORDER-1]` #3–#4).

### 6.3 Concurrent Stream Gatherers (`StrandGatherers` & `GathererConfig`, `[STREAM-GATHER-1..3]`)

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

* **Java Bindings (`[STREAM-GATHER-1..3]`)**: `concurrency(limit)` rejects `< 1`
  and `elementTimeout(timeout)` rejects `<= 0` with `IllegalArgumentException`;
  `noElementTimeout()` clears an inherited deadline. Concurrent flattening
  composes via `Stream.flatMap`. Returned sequential `Gatherer`s throw
  `IllegalStateException` outside an *Open* Evaluation Scope or on off-Scope
  callbacks (`[STREAM-RULES-1]` #1–#2; raw `Gatherer` misuse and post-abort
  off-Scope callbacks follow `IA-EXT-6`). `map` throws
  `FailedTaskException.wrap(failure)` (Fail-Fast), `mapToResult` emits
  `Result<R>` (Resilient), consumer interruption follows §6 above, and direct
  downstream throws and synchronous element-Strand spawn failures propagate
  unwrapped (`[STREAM-GATHER-2]`).

---

## 7. JUnit 4 Testing Harness API: `StrandsRule` & `@InStrand` (`[TEST-RULE-*]`)

`com.google.async.strands.testing.StrandsRule` implements JUnit 4
`org.junit.rules.TestRule`, following the **Two-Road Recipe vs. Instantiation**
convention (§1.1) so teams can share an immutable `StrandsRuleConfig` across
suites while each `@Rule` field receives a fresh, isolated per-test instance:

### 7.1 Two-Road `StrandsRule` Construction (`[TEST-RULE-2]`)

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

* **`StrandsRuleConfig` Knobs** (§1.1 #2; `@ThreadSafe` assumes any
  caller-supplied `Supplier` is safe if shared across threads):
  * `environment(Environment)` / `environment(Supplier<? extends Environment>)`
    — explicit base `Environment`, supplied either as an eager instance or a
    lazy per-launch supplier for outer `@Rule`/`RuleChain` fixtures. Calling
    either overload uses last-write-wins semantics and rejects `null` eagerly,
    and a `null` supplier return at launch throws `NullPointerException`.
  * `runTimeout(Duration)` — per-launch Test Safety Timeout (`> 0`, default
    **`10 seconds`**). When using the default timeout, it is extended to **`30
    minutes`** under interactive JDWP debugging (`-agentlib:jdwp`/`-Xrunjdwp`)
    or Bazel `TEST_TIMEOUT=9999`.
  * `teardownGracePeriod(Duration)` — bounded grace period (`>= 0`, default
    **`2 seconds`**) passed to `StrandsFuture.cancelAndAwaitTermination(Duration)`
    on timeout.
  * `create()` — constructs a fresh, isolated `StrandsRule` instance.

### 7.2 Declarative `@StrandsRule.InStrand` & Inline `StrandsAsserts` (`[TEST-RULE-1]`, `[TEST-RULE-3]` #3)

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

* **Placement, Inheritance & JUnit 4 Constraints (`[TEST-RULE-1]`,
  `[TEST-RULE-2]` #2)**: `@InStrand` is valid on test classes or `@Test`
  methods, where a method-level annotation overrides a class-level annotation
  and `@InStrand(false)` opts out to run unscoped on the JUnit runner thread.
  Unannotated tests default to unscoped, and `@InStrand` is **not**
  `@Inherited`. Entering while already in-Scope or with an active launch throws
  `IllegalStateException`, and uncaught failures unwrap and propagate verbatim
  subject to §7.4 precedence. `StrandsRule` is strictly a per-test `@Rule`:
  `apply(...)` throws `IllegalStateException` if installed as a `@ClassRule` or
  if `@InStrand` is combined with JUnit 4's `@Test(timeout = ...)` (use
  `StrandsRuleConfig.runTimeout(...)` instead). Prefer
  `StrandsAsserts.assertStrandFails` or `StrandsRule.assertRunFails` over JUnit
  4's `@Test(expected = ...)`.
* **Pairing With `StrandsAsserts.assertStrandFails` (`[TEST-RULE-3]` #3)**:
  Takes `org.junit.function.ThrowingRunnable` (matching `Assert.assertThrows` so
  void lambdas and `@CheckReturnValue` method refs like `strand::await` compile
  cleanly). Unwraps a single outer `FailedTaskException` strictly when
  `expectedType != FailedTaskException.class` (`[TEST-RULE-3]` #3; `IA-EXT-7`)
  and throws `AssertionError` on normal return or mismatch (attaching the
  evaluated non-matching failure as cause). Use `org.junit.Assert.assertThrows`
  for strict wrapper
  verification, and `StrandsRule.assertRunFails` (§7.3) for harness-launch
  failure assertions.

### 7.3 External-Thread Imperative Run Surface (`StrandsRule`, `[TEST-RULE-2..3]`)

For unscoped `@Test` methods (including `@InStrand(false)` opt-outs),
`StrandsRule` exposes three **`External-Thread`** imperative methods (avoiding
lambda ambiguity between `Task<T, ?>` and `VoidTask<?>` and `throws Exception`
boilerplate). Each accepts an optional leading non-null `Environment` overload
(`NullPointerException` on `null`), throwing `IllegalStateException` if
`Strands.inScope()` is `true` or another launch is active on the same instance:

| Method on `StrandsRule` | Signature | Contract |
| :--- | :--- | :--- |
| **Direct Value Run** | `@CanIgnoreReturnValue <T extends @Nullable Object> T run([Environment,] Task<T, ?>)` | Runs in a fresh Main Top-Level Scope, returning `@Nullable T`; unwraps and rethrows the exact failure instance verbatim (including checked exceptions). |
| **Direct Void Run** | `void runVoid([Environment,] VoidTask<?>)` | Void counterpart of `run(...)` (same zero-wrapper verbatim rethrow). |
| **External-Thread Assert Fails** | `@CanIgnoreReturnValue <E extends Throwable> E assertRunFails([Environment,] Class<E>, ThrowingRunnable)` | Single-lambda **`External-Thread`** failure assertion (`Strands-Thread` callers use `StrandsAsserts.assertStrandFails`, §7.2), enforcing `[TEST-RULE-3]` #2 and `[TEST-RULE-4]` and throwing `AssertionError` on normal return or mismatch. |

### 7.4 Escalation Capture, Failure Precedence & Safety Timeouts (`[TEST-RULE-2]` #3, `[TEST-RULE-4]`)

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

* **JUnit 4 Binding (`[TEST-RULE-2]` #3, `[TEST-RULE-4]`)**: All six rule
  methods are thread-safe and reject `null` (`NullPointerException`). All Test
  Harness Failures (`[TEST-RULE-2]` #3, `[TEST-RULE-4]`) surface as JUnit
  `AssertionError` with secondary failures attached via `addSuppressed`;
  test-runner interruption binds to non-joining `StrandsFuture.cancel(true)`.

---

## 8. `Environment`, Discovery, Context, Observability & UEH (`[ENV-*]`)

### 8.1 `Environment`, Discovery, Backing Executor & Single-Base Policy Overlays (`[ENV-DEFAULT-1..2]`, `[ENV-SCHED-1]`)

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
    UNHANDLED_CONTINUATION_SLICE_FAILURE,
    UNHANDLED_CALLBACK_TURN_FAILURE
  }
}
```

* **Fail-Loud Accessors & Scheduling (`[ENV-HOOK-1]`, `[ENV-SCHED-1]`)**:
  Configuration accessors reject `null` returns with `NullPointerException`.
  Launching an Execution Tree with a present `backingExecutor()` throws
  `IllegalStateException` if the unsafe parallel deployment override
  (`-Dcom.google.async.strands.allowUnsafeConcurrentExecution=true`, `IA-SPI-6`)
  is active (checked first), or `UnsupportedOperationException` otherwise if
  custom Virtual Thread scheduling is unavailable.
* **`protected findAmbientExecutionTree()` (`[INTEROP-SPI-DISCOVERY-1]`)**:
  `Environment` is an `abstract class` so this hook can be `protected`, routing
  all calls through `StrandsInterop.ambientExecutionTree([Environment])` after
  verifying `!Strands.inScope()`. Cross-package delegating subclasses forward
  via `return StrandsInterop.ambientExecutionTree(delegate);` (`IA-SPI-4`).

**Default `Environment` Discovery (`[ENV-DEFAULT-2]`):**
`Environment.defaultEnvironment()` resolves via `java.util.ServiceLoader`,
supporting classpath
`META-INF/services/com.google.async.strands.EnvironmentProvider` with a public
no-arg constructor or JPMS `provides` with a public no-arg constructor or
`public static <ConcreteProvider> provider()`. System property
`-Dcom.google.async.strands.defaultEnvironmentProvider` selects `"none"` or a
provider FQCN (unset/blank = unoverridden). Any `[ENV-DEFAULT-2]` discovery or
resolution failure (including `ServiceConfigurationError` and misdeclared
`Environment` services during unoverridden discovery) throws a fresh
`IllegalStateException` wrapping the retained cause:

```java
@ThreadSafe
public interface EnvironmentProvider {
  enum Priority { PLATFORM, FRAMEWORK, APPLICATION }
  Priority priority();
  Environment get();
}
```

**Single-Base Policy Overlay (`Environment.configureOverlay()`,
`[ENV-DEFAULT-1]`):**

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

* Knobs and `base` reject `null` (`NullPointerException`), support explicit
  reset (`TimingMode.OFF`, `EventListener.EMPTY`,
  `UnhandledExceptionHandler.DEFAULT`, `defaultBackingExecutor()`), and forward
  unreplaced knobs plus the atomic platform bundle
  (`contextPropagationOperator()`, `findAmbientExecutionTree()`, and
  `StrandsInterop.AttachmentFactory`) to `base` (no multi-listener teeing in
  v1).

### 8.2 `ContextPropagationOperator` (`[ENV-CTX-1]`)

Active Hook (`[ENV-HOOK-1]`) applied to newly started Managed Execution Virtual
Threads and deferred user-supplied Managed Execution:

```java
@FunctionalInterface
@ThreadSafe
public interface ContextPropagationOperator {
  Runnable apply(Runnable runnable);
  default ContextPropagationOperator captureCurrent();
  default void discard(Runnable wrapped);
}
```

* Strands rejects `null` returns from `apply(Runnable)` and `captureCurrent()`
  with `NullPointerException`. Default `captureCurrent()` invokes
  `apply(Runnable)` once over an internal delegating trampoline — rejecting a
  `null` return from `apply(Runnable)` and returning a reusable snapshot whose
  `apply(Runnable)` rejects `null` arguments with `NullPointerException`;
  operators whose `apply` returns a one-shot, reference-counted, non-reentrant,
  or non-thread-safe `Runnable` must override `captureCurrent()` (`[ENV-CTX-1]`
  #2).
* Default `discard(Runnable)` validates `wrapped != null`
  (`NullPointerException`) and is otherwise a no-op (preserving
  `@FunctionalInterface`).

### 8.3 `EventListener` & `TimingMode` (`[ENV-OBS-1]`)

Passive Hook (`[ENV-HOOK-1]`). `EventListener.UNTIMED_NANOS` equals `-1L`;
`EventListener.EMPTY` is the no-op singleton; all methods provide `default`
no-op implementations for source/binary evolution. `TimingMode` selects
`TimingMode.OFF`, `TimingMode.FULL`, or `TimingMode.SAMPLE` (~`1 / 128` per
Execution Tree):

```java
@ThreadSafe
public interface EventListener {
  long UNTIMED_NANOS = -1L;
  EventListener EMPTY = new EventListener() {};

  default void scopeOpen(long delayNanos) {}
  default void scopeClose(long runtimeNanos) {}
  default void scopeShortCircuited() {}
  default void strandStart(long delayNanos) {}
  default void strandComplete(long runtimeNanos, Strand.State state) {}
  default void strandCompletedWithoutStarting(Strand.State state) {}
}

@ThreadSafe
public enum TimingMode { OFF, FULL, SAMPLE }
```

| `EventListener` Callback | `[ENV-OBS-1]` Path & Duration Binding |
| :--- | :--- |
| `scopeOpen(long delayNanos)` | Path 1 Explicit Scope **Active Entry** (`delayNanos` or `UNTIMED_NANOS`) |
| `scopeClose(long runtimeNanos)` | Path 1 Explicit Scope **Completed** (`runtimeNanos` or `UNTIMED_NANOS`) |
| `scopeShortCircuited()` | Path 2 **Short-Circuited Top-Level Scope** (single terminal event; never entered *Open*) |
| `strandStart(long delayNanos)` | Path 1 Strand **Active Entry** (`delayNanos` or `UNTIMED_NANOS`) |
| `strandComplete(long runtimeNanos, Strand.State state)` | Path 1 Strand **Completed** (`runtimeNanos` or `UNTIMED_NANOS`, terminal `state`) |
| `strandCompletedWithoutStarting(Strand.State state)` | Path 2 **Never-Started Strand** (single terminal event; terminal `state` for a `READY` Strand stopped before entering `RUNNING` or an Immediate-Terminal Strand) |

### 8.4 `UnhandledExceptionHandler` & `UnhandledSource` (`[ENV-ERR-1]`)

Passive Hook (`[ENV-HOOK-1]`) declared on `Environment` (§8.1) with `source`
first and `cause` second (matching `Thread.UncaughtExceptionHandler`), receiving
the unwrapped `cause` (`[CORE-FAIL-1]` #2) without exposing live Scope or Strand
handles. `UnhandledExceptionHandler.DEFAULT` validates non-null `source` and
`cause` (`NullPointerException`) and dispatches to
`Thread.currentThread().getUncaughtExceptionHandler()` (which, via
`ThreadGroup`, delegates to `Thread.getDefaultUncaughtExceptionHandler()` or
`System.err` when no per-thread handler is set).

---

## 9. Cross-Runtime Interoperability SPI (`StrandsInterop`)

`StrandsInterop` consolidates cross-runtime interoperability into **two
thread-safe handles** (`ScopeHandle` and `ExecutionTreeHandle`), pure read-only
**`External-Thread`** ambient discovery, and tree-owned **Companion
Attachments** (following §1.1 #5–#6's refusal and validation rules).

### 9.1 Scope-Bound Handle (`ScopeHandle`, `[INTEROP-SPI-SCOPE-1]`)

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

* **`tryCaptureOpenScopeHandle()`**: Returns `Optional.empty()` when called on
  an `External-Thread` or inside a *Shutting Down* Scope; otherwise captures the
  current *Open* Scope together with a reusable Logical Context Snapshot.
* **`tryAsync(Task)`**: Spawns a `Cancel and Discard`, Uniformly Undelivered
  Child Strand in the captured Scope and returns a unified
  `Optional<StrandsFuture<T>>` (or `Optional.empty()` once the Scope enters
  *Shutting Down*).
* **`tryDispatch(Runnable)`**: Schedules a Raw Continuation Slice in the
  captured Scope (returning `false` once *Shutting Down*; non-absorbed throws
  escalate as `UNHANDLED_CONTINUATION_SLICE_FAILURE`).

### 9.2 Execution-Tree Handle, Environment Lookup & Ambient Discovery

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

* **Java Bindings (`[INTEROP-SPI-TOPLEVEL-1]`, `[INTEROP-SPI-PAIRED-1]`,
  `[INTEROP-SPI-DISCOVERY-1]`)**:
  * `findCurrentExecutionTreeHandle()` / `findCurrentEnvironment()` are O(1)
    read-only lookups accepting any current Scope (`Optional.empty()` outside
    any current Scope).
  * `ambientExecutionTree([Environment])` throws `IllegalStateException` when
    `Strands.inScope()` is `true` (after `null` validation per §1.1 #6).
  * `tryRunIndependentTopLevelScope(Task)` returns `Optional.empty()` once
    *Terminated*; `tryExecuteOnTaskScheduler(Runnable)` throws
    `IllegalStateException` if the unsafe parallel deployment override is active
    or `UnsupportedOperationException` if custom VT scheduling is unavailable —
    both checked before *Terminated* refusal — returns `false` once
    *Terminated*, and escalates unexpected escaping throws via
    `UNHANDLED_CALLBACK_TURN_FAILURE`.

### 9.3 Tree-Owned Companion Attachments (`[INTEROP-SPI-ATTACH-1]`)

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

* **Java Bindings (`[INTEROP-SPI-ATTACH-1]`)**: Returning `null` from
  `AttachmentFactory.create(...)` represents absent (binding no attachment while
  still shadowing any process-wide default). `withAttachmentFactory` replaces
  any inner factory on `base`; `Environment.configureOverlay()` forwards it, so
  custom cross-package `Environment` wrappers must apply `withAttachmentFactory`
  outermost. `registerDefaultAttachmentFactory` accepts `null` `factory` to
  clear and release the claim, rejecting `null` `frameworkId`
  (`NullPointerException`), blank `frameworkId` (`IllegalArgumentException`),
  and conflicting `frameworkId` claims (`IllegalStateException`).
  `currentAttachment()` returns `@Nullable Attachment` inside any current Scope
  and throws `IllegalStateException` outside any current Scope; teardown close
  failures escalate via `COMPANION_ATTACHMENT_CLOSE_FAILURE`.
