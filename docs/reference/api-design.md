# Strands API Design & Java Surface Binding

This document specifies how the domain concepts and normative invariants in
[`spec/core.md`](spec/core.md), `spec/composition.md`,
`spec/environment.md`,
`spec/interop-spi.md`,
`spec/streams.md`, and `spec/testing.md`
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
   `environment.md`,
   `interop-spi.md` — Execution Trees, Scopes, Strands,
   Outcomes, Environment hooks, and Cross-Runtime Interop SPI) → Java surface:
   `Strands`, `Strand<T>`, `StrandsFuture<T>`, `Result<T>`, `Environment`,
   `EventListener`, `TimingMode`, `ContextPropagationOperator`, and
   `StrandsInterop`.
2. **Core-Conserving Facilities** (`streams.md`,
   `composition.md` — Scoped Streams, Concurrent Stream
   Gatherers, and Multi-Strand Composition built strictly on Foundation
   invariants) → Java surface: `StrandStreams`, `StrandGatherers`, and
   `StrandCompositions`.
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
     scope-bound instantiation input(s) with all recipe defaults (no positional
     configuration-knob overloads).
   * **Immutable `configure<Concept>()` Recipes**: All non-default configuration
     starts with an explicit `configure<Concept>()` method (never bare
     `configure()`), returns an immutable, `@CheckReturnValue`,
     Scope-independent, branchable recipe where every knob returns a new
     instance, and ends with the **exact same terminal method name** as the
     one-liner — e.g., `StrandStreams.fromEmitter(task)` vs.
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
   passing a foreign/invisible candidate argument (`StrandCompositions`,
   `inCompletionOrder`) throws `IllegalArgumentException`.
7. **Null-Preserving Generics (`<T extends @Nullable Object>`)**: All
   value-bearing APIs preserve `null` values/elements faithfully and avoid bare
   `Optional<T>` where `null` is a valid result (hence `observeResultNow()`
   returns `Optional<Result<T>>`, not `Optional<T>`).
8. **PECS Inputs, Wildcard-Free Returns**: Input parameters accept covariant/
   contravariant wildcards (`Strand<? extends T>`,
   `Transform<? super T, ? extends R, ?>`, `Supplier<? extends Environment>`),
   while return types remain wildcard-free (`Strand<List<T>>`,
   `Stream<Strand<T>>`, `Result<R>`).
9. **Checked-Exception Functional Interfaces Everywhere**: All user-lambda entry
   points accept Strands's throwing functional interfaces (`Task`, `VoidTask`,
   `Transform`, `EmitterTask`) so checked exceptions compose without `try`/
   `catch` boilerplate.

### 1.3 Document Map

Ordered from everyday application APIs to specialized hooks and interop SPI:

| Section | Primary Java Types | Normative Spec |
| :--- | :--- | :--- |
| **§2. Execution Trees & Scopes** | `Strands` (`concurrent`, `scope`, `launch`, `inScope`), `StrandsFuture<T>` | [`spec/core.md`](spec/core.md) |
| **§3–§4. Strands, Await & Observe** | `Strands` (`async`, `toStrand`, `shield`), `Strand<T>`, `Strand.State`, `Task`, `VoidTask`, `Transform`, `EmitterTask` | [`spec/core.md`](spec/core.md) |
| **§5. Outcomes & `Result<T>`** | `Result<T>` (`Ok`, `Failed`), `FailedTaskException`, `ScopeShutdownException`, `UndeliveredStrandOutcomeException` | [`spec/core.md`](spec/core.md) |
| **§6. Multi-Strand Composition** | `StrandCompositions` (`allSuccessful`, `firstSuccessful`, `allCompleted`) | `spec/composition.md` |
| **§7. Streams & Gatherers** | `StrandStreams`, `Emitter<T>`, `EmitterStreamConfig`, `StrandGatherers`, `GathererConfig` | `spec/streams.md` |
| **§8. JUnit 4 Testing Harness** | `StrandsRule` (`@StrandsRule.InStrand`), `StrandsRuleConfig`, `StrandsAsserts` | `spec/testing.md` |
| **§9. Environment & Hooks** | `Environment`, `EnvironmentOverlayConfig`, `EnvironmentProvider`, `ContextPropagationOperator`, `EventListener`, `TimingMode` | `spec/environment.md` |
| **§10. Cross-Runtime Interop SPI** | `StrandsInterop` (`ScopeHandle`, `ExecutionTreeHandle`, `Attachment`, `AttachmentFactory`) | `spec/interop-spi.md` |

