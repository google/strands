# Strands Environment, Logical Context & Observability Specification

This document is the normative semantic specification (`[ENV-*]`) for
**Environments**, **Logical Context** propagation, **Lifecycle Observers**,
**Timing Policies**, **Unhandled Exception Handlers**, and **Backing Executors**
in **Strands**, building on the [Core Specification](core.md) (`[CORE-*]`).
Concrete Java signatures, callback shapes, and service-discovery properties are
documented in [`api-design.md`](../api-design.md), illustrative non-normative Java examples in
[`spec-api-examples/environment.md`](../spec-api-examples/environment.md), internal runtime mechanics in
`architecture.md`, and companion specifications in the
[Specification Index](index.md).

---

## 1. Conceptual Model & Terminology

| Environment Concept | Normative Definition |
| :--- | :--- |
| **Environment** | The immutable per-tree configuration bound to an **Execution Tree** (`[CORE-SCOPE-6]`), supplying optional **Logical Context** propagation, **Lifecycle Observer**, **Timing Policy**, **Unhandled Exception Handler**, **Backing Executor**, and companion-specification hooks obeying `[ENV-HOOK-1]`. |
| **Default Environment** | The single process-wide fallback **Environment** resolved lazily once per process (`[ENV-DEFAULT-1]`, `[ENV-DEFAULT-2]`), also directly retrievable for constructing **Single-Base Policy Overlays**. |
| **Single-Base Policy Overlay** | An immutable **Environment** derived over one resolved base **Environment**, replacing or resetting selected policy knobs while forwarding all unreplaced hooks to that base (`[ENV-DEFAULT-1]`). |
| **Logical Context** & **Logical Context Snapshot** | **Logical Context** is ambient state for a logical unit of work propagated across newly started Virtual Threads executing user-supplied **Managed Execution** via an Environment-supplied hook (`[ENV-CTX-1]`). A **Logical Context Snapshot** is a reusable capture of the initiating thread's Logical Context produced by that hook for deferred user-supplied Managed Execution. |
| **Lifecycle Observer** & **Timing Policy** | A **Lifecycle Observer** is a passive, thread-safe listener recording **Lifecycle Counts** and **Execution Timing Milestones**; a **Timing Policy** governs per-tree timing enablement and sampling (`[ENV-OBS-1]`). |
| **Unhandled Exception Handler** | A passive, thread-safe callback receiving `[CORE-FAIL-4]` #3 escalated exceptions (origin category and unwrapped exception) without affecting execution (`[ENV-ERR-1]`). |
| **Backing Executor** | An optional asynchronous task-submission executor mounting an Execution Tree's single-execution Virtual Thread scheduler in place of the default carrier pool (`[ENV-SCHED-1]`). |

---

## 2. Environment Invariants (`[ENV-*]`)

### `[ENV-HOOK-1]` Environment Hook Contracts

Every Environment-supplied runtime hook (whether defined in this specification
or in companion specifications such as [`interop-spi.md`](interop-spi.md)) must
be thread-safe, **non-blocking** (must neither block carrier threads nor reach a
**Suspension Point** per `[CORE-EXEC-2]`), and must not re-enter Strands
(except non-cyclic ambient-tree discovery forwarding where explicitly permitted
by companion specifications). Each hook obeys one of two open contracts declared
by its owning invariant:

* **Passive Hook (Passive Hook Isolation)**: Strictly observational or reactive
  — cannot affect Strands execution, state transitions, outcomes, or
  `[CORE-SCOPE-2]` joins, and must not self-interrupt or throw
  `InterruptedException`. Any exception raised by a Passive Hook is caught and
  isolated (never propagating to callers and never triggering `[ENV-ERR-1]`)
  while preserving the current thread's interrupted condition (both pre-existing
  and concurrently delivered interrupts, so concurrent Strands cancellation
  interrupts are never dropped). Isolation traps thrown exceptions only and does
  not isolate shared global or thread state.
* **Active Hook**: Participates in execution, provisioning, or teardown;
  exceptions raised by an Active Hook follow the rejection, failure, or
  escalation rules explicitly defined by its owning invariant.

### `[ENV-DEFAULT-1]` Process-Wide Default Environment, Per-Tree Override & Policy Overlays

The **Default Environment** supplies the lowest-precedence process-wide fallback
under the per-tree selection order **explicit Environment → current enclosing
Scope's Environment → Default Environment** (`[CORE-SCOPE-6]`):

* **When the Default Environment Applies**: Used when starting an Execution Tree
  with **neither** an explicit Environment **nor** a current enclosing Scope, or
  when explicitly requested by callers (for example, to build a policy overlay
  or query companion-specification hooks). Neither explicit-Environment launches
  nor launches inside a current enclosing Scope trigger Default Environment
  resolution.
* **Per-Tree Explicit Override**: Passing an explicit **Environment** when
  starting an Execution Tree (`[CORE-SCOPE-6]`) supersedes both any current
  enclosing Scope's Environment and the Default Environment for that Execution
  Tree and all Scopes and Strands within it (for example, in tests or isolated
  subsystems), without affecting other Execution Trees in the process.
* **Single-Base Policy Overlay**: Callers (such as test harnesses or subsystem
  wrappers) may derive an immutable **Environment** overlaying one resolved base
  **Environment** — selectively replacing or resetting back to built-in defaults
  any combination of four orthogonal policy knobs (**Lifecycle Observer**,
  **Timing Policy**, **Unhandled Exception Handler**, or **Backing Executor**)
  while forwarding all unreplaced hooks directly to that base Environment.
  **Logical Context** propagation and companion-specification hooks always
  forward together from the base Environment as an atomic platform bundle so
  overlays cannot inadvertently split coupled platform context and discovery
  hooks. Overlays may be chained transitively over an existing overlay;
  configuring a knob replaces rather than composes with the base's knob. Passing
  null for the base Environment or any knob argument is synchronously rejected
  ([`core.md`](core.md) §1.4).

### `[ENV-DEFAULT-2]` Deterministic Default Environment Resolution

When the runtime first needs the process-wide **Default Environment**
(`[ENV-DEFAULT-1]`), it resolves it lazily, thread-safely, and at most once per
process, validating strictly along the **selected resolution path** so explicit
overrides serve as a reliable operational escape hatch (any re-entrant request
for the Default Environment during active resolution immediately poisons
resolution — even if caught — so both the outer resolution call and all
subsequent lookups fail with a fresh rejection wrapping the retained failure):

1. **Explicit Override to Built-In Minimal Environment**: If a non-blank
   configuration override selects the built-in minimal Environment (unset or
   blank/whitespace-only is treated as unoverridden), return the built-in
   minimal Environment immediately without discovering or validating registered
   providers.
2. **Explicit Override to Named Provider**: If a non-blank configuration
   override names a specific registered provider, resolve and validate **only**
   that named provider (rejecting if unknown, malformed, or ambiguous, while
   ignoring unrelated broken or colliding provider registrations).
3. **Unoverridden Priority-Tier Selection**: When unoverridden, discover
   registered Environment providers (rejecting any unreadable, malformed, or
   invalid registration — including a missing/invalid priority tier — since its
   winning-tier eligibility cannot be determined). If
   no providers are registered, select the built-in minimal Environment.
   Otherwise, select the **highest non-empty priority tier** (*Application* >
   *Framework* > *Platform*) and reject if **that winning tier** has more than
   one claimant (ignoring collisions in superseded lower tiers).
4. **Instantiate Environment from Selected Provider**: Construct an Environment
   from **only** the selected provider (rejecting a thrown exception or null
   return).

* **Built-In Minimal Environment**: Performs no Logical Context propagation,
  attaches a no-op Lifecycle Observer, disables timing measurement, routes
  `[ENV-ERR-1]` escalations to host JVM uncaught-exception handling, uses the
  default carrier pool (no custom **Backing Executor**), and leaves optional
  companion-specification hooks unconfigured.
* **Retained Resolution Failure**: If any step of Default Environment resolution
  fails on first use, that failure is retained and reported as a fresh rejection
  wrapping the retained cause on all subsequent attempts.

### `[ENV-CTX-1]` Logical Context Propagation

An Execution Tree's Environment may supply a **Logical Context** propagation
hook obeying `[ENV-HOOK-1]` (**Active Hook**). Capture and installation apply
whenever Strands starts a new Virtual Thread executing **user-supplied Managed
Execution** (`[CORE-EXEC-6]`):

* **Direct Launch vs. Deferred Snapshot**: For direct user-supplied Managed
  Execution (Top-Level Scopes and direct Managed Execution Strands per
  `[CORE-STRAND-2]`), Strands captures the initiating thread's active Logical
  Context synchronously at the launch site and installs it strictly around that
  execution. For deferred
  user-supplied Managed Execution submitted with a pre-captured **Logical
  Context Snapshot** (such as deferred interop child Strands or **Outcome-Less
  Managed Execution** in [`interop-spi.md`](interop-spi.md)), Strands installs
  that snapshot strictly around the execution rather than capturing the
  submitting thread's ambient context. Non-propagating boundaries — inline
  lexical Child Scopes (`[CORE-SCOPE-5]`), bridged External Execution
  (`[CORE-STRAND-3]`), and internal runtime coordination or bridging machinery
  running no user code — never invoke capture or install.
* **3-Phase Lifecycle & Failure Semantics (`[CORE-EXEC-6]`)**:
  1. **Capture (Initiating Thread)**: Scope and Execution Tree state
     precondition checks run before Capture where possible; Capture runs
     synchronously before creating or registering the target Virtual Thread. If
     Capture throws or returns null, the launch is synchronously rejected
     without mutating Scope or Execution Tree state ([`core.md`](core.md) §1.4).
     If a post-capture synchronous launch failure occurs (such as **Backing
     Executor** rejection or Virtual Thread creation/start failure), Strands
     invokes the optional **discard/release** callback below at most once on the
     direct per-execution captured context binding before rejecting (attaching
     any discard throw as suppressed per `[CORE-FAIL-4]` #1). Likewise, if a
     post-capture non-throwing **Conditional Submission Refusal** occurs
     ([`core.md`](core.md) §1.4), Strands invokes **discard/release** at most
     once before returning empty (propagating any discard throw synchronously
     per `[ENV-HOOK-1]` **Active Hook** semantics).
  2. **Install (`[CORE-EXEC-6]` #2) & Pre-Cancel Discard**: Runs after
     `[CORE-EXEC-6]` #1's First Permit Turn pre-cancellation check.
     * *Pre-Cancel Discard*: If `[CORE-EXEC-6]` #1 skips Install on a
       pre-cancelled or pre-interrupted direct Managed Execution, Strands
       invokes the hook's optional **discard/release** callback (default no-op)
       at most once on the direct per-execution captured context binding on the
       target Virtual Thread under the permit **before** stage 5 (**Finalize**)
       so reference-counted carriers release capture-time references without
       leaking (`[CORE-EXEC-3]` #2/#4). **discard/release** is mutually
       exclusive with entering Install/execution and is never invoked on a
       reusable **Logical Context Snapshot** or on deferred per-execution
       captured context bindings produced from one. Any exception thrown by
       **discard/release** follows `[CORE-FAIL-4]` #1–#3.
     * *Install Failure*: If Install throws, user code does not run, neither
       Stage 4 Restore nor **discard/release** is invoked (Install must release
       any partial state before throwing), and the failure routes identically to
       user code throwing before its first statement (`[CORE-STRAND-2]`,
       `[CORE-SCOPE-7]`, `[CORE-FAIL-4]` #1–#3).
  3. **Unconditional Restore (`[CORE-EXEC-6]` #4)**: Installed Logical Context
     is unconditionally restored on every exit path after `[CORE-EXEC-6]` #3
     completes and **before** stage 5 (**Finalize**). If restoration throws:
     * on a **normal exit** (stage 3 returned normally and the execution remains
       uncancelled / *Running* entering stage 5) with an active receiver → it
       fails the execution;
     * on an **exceptional exit**, cooperative stop (*Cancelling*), externally
       cancelled Top-Level Scope, or **Outcome-Less Managed Execution** → it
       follows `[CORE-FAIL-4]` #1–#3.
* **Logical-Context-Defined Sharing Semantics**: Strands governs only *when*
  Logical Context is captured and installed; whether propagated state is
  immutable, stack-scoped, copied, or shared by mutable reference is defined by
  the **Logical Context** implementation itself.
* **Non-Logical-Context JVM Thread State**: Strands does not guarantee automatic
  propagation of JVM thread-attached state (such as thread-local, inheritable
  thread-local, or dynamically scoped thread bindings) across newly started
  Virtual Threads outside the Logical Context hook; callers requiring
  propagation of such state across Managed Execution must bridge it through
  Logical Context.

### `[ENV-OBS-1]` Non-Interfering Lifecycle Observability & Coherent Sampling

An Execution Tree's Environment may attach a **Lifecycle Observer** and a
**Timing Policy** obeying `[ENV-HOOK-1]` (**Passive Hook**). Observer callbacks
never expose live Scope or Strand handles; **Outcome-Less Managed Execution**
and synchronously rejected or conditionally refused launches
([`core.md`](core.md) §1.4) emit no Scope or Strand events.

**Explicit Scopes** (**Top-Level Scopes** and explicit lexical **Child Scopes**;
a Managed Execution Strand's implicit Child Scope per `[CORE-STRAND-2]` is
accounted for through its Strand's own events) and **all Strands** (including
**Immediate-Terminal** Strands per `[CORE-STRAND-1]`) follow one symmetric
three-event lifecycle (**Created → [Active Entry] → Completed**), combining
universal **Lifecycle Counts** (**Created** and **Completed**) with **Execution
Timing Milestones** (timed **Active Entry** start delays and **Completed**
execution durations):

1. **Created** *(Lifecycle Count — emitted once per entity on successful
   creation, keeping **Created** and **Completed** counts balanced across all
   paths)*: Emitted synchronously when an Explicit Scope or Strand is created.
2. **Active Entry** *(Execution Timing Milestone — emitted **iff** the entity
   enters Active execution: *Open* for Explicit Scopes, *Running* for Strands)*:
   * **Queued Entities** (Top-Level Scopes and Strands starting in
     *Schedulable*): supplies elapsed start delay from **Created** to entering
     *Open* / *Running* when timing is enabled, or an untimed indicator when
     timing is disabled.
   * **Entities Entering *Open* / *Running* Directly** (inline lexical Child
     Scopes per `[CORE-SCOPE-5]` and Strands starting directly in *Running* per
     `[CORE-STRAND-1]`): supplies an untimed indicator.
   * **Short-Circuited & Immediate-Terminal Entities** (Top-Level Scopes
     skipping *Open* per `[CORE-SCOPE-7]`, *Schedulable* Strands stopped before
     entering *Running*, and **Immediate-Terminal** Strands): **Active Entry**
     is **skipped**.
3. **Completed** *(Lifecycle Count + Execution Timing Milestone — emitted once
   per entity on reaching *Terminated* / **Terminal**)*: Emits a single
   completion event (carrying the Strand's **Terminal** lifecycle state for
   Strands) with elapsed execution duration from **Active Entry** to completion
   when **Active Entry** ran and timing is enabled, or an untimed indicator when
   **Active Entry** was skipped or timing is disabled.

*(Intermediate teardown states such as Scope *Shutting Down* and Strand
*Cancelling* are diagnostic timing boundaries not required in the baseline
event set.)*

* **Per-Entity Ordering & Completion Visibility**: Observer events for any
  single Explicit Scope or Strand are delivered in strict causal lifecycle order
  (**Created → [Active Entry] → Completed**, including for bridged External
  Execution completing on external threads), and **Completed** emits
  synchronously **before** completion visibility (`[CORE-EXEC-3]` #2 / #4).
  Relative ordering between **Completed** and `[ENV-ERR-1]` escalations is
  unspecified (both execute synchronously before *Terminated* visibility).
* **Per-Tree Accessor Snapshotting, Monotonic Durations & Coherent Sampling**:
  At each **Execution Tree**'s creation, Strands snapshots the Environment's
  **Lifecycle Observer** once and its **Timing Policy** at most once (may be
  omitted when only the built-in no-op observer is attached) under
  `[ENV-HOOK-1]` **Passive Hook Isolation**, falling back to the built-in no-op
  observer and disabled timing on throws or missing/null returns. When timing is
  enabled for an Execution Tree, Strands supplies monotonic non-negative
  durations (supplying an untimed indicator when timing is disabled or
  unsampled). Under probabilistic timing sampling, a single sampling decision is
  made once at Execution Tree creation — shared across all Top-Level Scopes
  (`[CORE-SCOPE-7]`), Child Scopes, and Strands in that tree, and evaluated
  independently for separate Execution Trees (`[CORE-EXEC-4]`) even when
  inheriting a current enclosing Scope's Environment.

### `[ENV-ERR-1]` Unhandled Exception Handler

An Execution Tree's Environment may configure an **Unhandled Exception Handler**
obeying `[ENV-HOOK-1]` (**Passive Hook**) to receive all `[CORE-FAIL-4]` #3
escalations:

* **Snapshot-Once Resolution**: Strands snapshots the Environment's **Unhandled
  Exception Handler** once at each **Execution Tree**'s creation under
  `[ENV-HOOK-1]` **Passive Hook Isolation** (falling back to host JVM
  uncaught-exception handling on throws or missing/null returns).
* **Invocation Inputs & Synchronous Delivery**: Receives the `[CORE-FAIL-4]` #3
  origin category and the unwrapped escalated exception (`[CORE-FAIL-1]` #2)
  without exposing live Scope or Strand handles. Escalations execute
  synchronously **before** the triggering Scope exit, **Outcome-Less Managed
  Execution** completion, or Execution Tree *Terminated* boundary completes
  (relative ordering with `[ENV-OBS-1]` **Completed** events is unspecified).
* **Default Routing**: When not explicitly configured (including in the built-in
  minimal Environment per `[ENV-DEFAULT-2]`), escalations route to host JVM
  uncaught-exception handling under `[ENV-HOOK-1]` **Passive Hook Isolation**
  (catching and isolating any exception thrown by the host handler while
  preserving thread interruption).

### `[ENV-SCHED-1]` Optional Custom Backing Executor

An **Environment** (or **Single-Base Policy Overlay**) may supply an optional
custom **Backing Executor** obeying `[ENV-HOOK-1]` (**Active Hook**) to mount an
Execution Tree's single-execution Virtual Thread scheduler in place of the
runtime's default carrier pool (for deterministic test harnesses and specialized
single-threaded runtime bridges, not general production thread-pool tuning):

* **Fail-Closed Guard**: Launching an Execution Tree with a custom **Backing
  Executor** requires custom Virtual Thread scheduling to be active
  (`[CORE-EXEC-1]`) and is synchronously rejected otherwise.
* **Asynchronous Dispatch & Failure Semantics**: A custom **Backing Executor**
  must dispatch submitted tasks asynchronously (never executing them inline on
  the calling thread, which would violate `[ENV-HOOK-1]` non-reentrancy and can
  self-deadlock `[CORE-EXEC-1]`). If submission throws at Execution Tree launch,
  launch is synchronously rejected without leaking an *Active* tree (invoking
  `[ENV-CTX-1]` #1 **discard/release** if context was already captured).
  Mid-tree submission failure (for example, rejecting a subsequent scheduling
  submission after launch) violates the caller liveness precondition below and
  fails the launching call or aborts containment.
* **Caller Lifecycle & Inheritance Guidance**: The supplied **Backing Executor**
  must remain live and accepting submissions until every Execution Tree using it
  (including any independent Execution Tree inheriting the enclosing Scope's
  Environment per `[ENV-DEFAULT-1]`) reaches *Terminated* (`[CORE-SCOPE-6]` #2).
  Conversely, before the last Top-Level Scope's *Terminated* state becomes
  visible (`[CORE-SCOPE-6]` #2, `[CORE-EXEC-3]` #2 — including before its
  **Termination Listeners** run), the Execution Tree has transitioned to
  *Terminated*, all prior task-submission calls have returned, and Strands
  submits no further tasks to the **Backing Executor** (allowing callers to
  shut down the executor safely immediately upon observing *Terminated*,
  provided no other Execution Tree still uses it).

> [!NOTE]
> *Non-Normative:* Launching an Execution Tree with a custom **Backing
> Executor** remains synchronously rejected even if an implementation's
> non-conformant parallel deployment override (`[CORE-EXEC-1]`) is enabled.
