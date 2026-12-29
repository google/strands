# Strands Environment, Logical Context & Observability Specification

This document is the normative semantic specification (`[ENV-*]`) for
**Environments**, **Logical Context** propagation, **Lifecycle Observers**,
**Timing Policies**, **Unhandled Exception Handlers**, and **Backing Executors**
in **Strands**, building on the [Core Specification](core.md) (`[CORE-*]`).
Concrete Java signatures, callback shapes, and service-discovery properties are
documented in [`api-design.md`](../api-design.md), integration assumptions and
non-goals in [`integration-assumptions.md`](../integration-assumptions.md),
illustrative non-normative Java examples in
[`spec-api-examples/environment.md`](../spec-api-examples/environment.md), internal runtime mechanics in
`architecture.md`, and companion specifications in the
[Specification Index](index.md).

---

## 1. Conceptual Model & Terminology

| Environment Concept | Normative Definition |
| :--- | :--- |
| **Environment** | The immutable per-tree configuration bound to an **Execution Tree** (`[CORE-SCOPE-6]`), supplying optional **Logical Context** propagation, **Lifecycle Observer**, **Timing Policy**, **Unhandled Exception Handler**, **Backing Executor**, and companion-specification hooks obeying `[ENV-HOOK-1]`. |
| **Default Environment** | The single process-wide fallback **Environment** resolved lazily once per process (`[ENV-DEFAULT-1]`, `[ENV-DEFAULT-2]`), also directly retrievable for constructing **Single-Base Policy Overlays**. When unconfigured or explicitly overridden to the Built-In Minimal Environment (`[ENV-DEFAULT-2]` #3, #1), resolution selects the **Built-In Minimal Environment**. |
| **Single-Base Policy Overlay** | An immutable **Environment** derived over one resolved base **Environment**, replacing or resetting selected policy knobs while forwarding all unreplaced hooks to that base (`[ENV-DEFAULT-1]`). |
| **Active Hook** & **Passive Hook** | A **Passive Hook** (`[ENV-OBS-1]`, `[ENV-ERR-1]`) is strictly observational or reactive and obeys **Passive Hook Isolation** (`[ENV-HOOK-1]`); any other Environment hook is an **Active Hook** participating in Strands's operational behavior or lifecycle, routing thrown exceptions per its owning invariant. |
| **Logical Context** & **Logical Context Snapshot** | **Logical Context** is ambient state for a logical unit of work propagated across newly started Virtual Threads executing user-supplied **Managed Execution** via an Environment-supplied hook, with an optional **discard/release** callback for unused direct captures (`[ENV-CTX-1]`). A **Logical Context Snapshot** is a reusable capture of the initiating thread's Logical Context produced by that hook for deferred user-supplied Managed Execution. |
| **Lifecycle Observer** & **Timing Policy** | A **Lifecycle Observer** is a passive, thread-safe listener recording **Lifecycle Counts** (paired Active Entry / Completed counts plus single terminal events for short-circuited or never-started entities) and **Execution Timing Milestones** (elapsed start delay and execution duration); a **Timing Policy** governs per-tree timing enablement and sampling (`[ENV-OBS-1]`). |
| **Unhandled Exception Handler** | A passive, thread-safe callback receiving `[CORE-FAIL-4]` #3 escalated exceptions (origin category and unwrapped exception) without affecting execution (`[ENV-ERR-1]`). |
| **Backing Executor** | An optional asynchronous task-submission executor mounting an Execution Tree's single-execution Virtual Thread scheduler in place of the default carrier pool (`[ENV-SCHED-1]`). |

Calling contexts and guarantee tags ([`core.md`](core.md) §1.4) for Environment
operations:

* **Default Environment Lookup (`[ENV-DEFAULT-2]`)**: **`Any-Thread`**
  *(unmarked — may perform one-time cold provider discovery/I/O, cached once per
  process)*.
* **Single-Base Policy Overlay Construction (`[ENV-DEFAULT-1]`)**:
  **`Any-Thread`** · **`Non-Suspending`**, **`Interrupt-Tolerant`**.

---

## 2. Environment Invariants (`[ENV-*]`)

### `[ENV-HOOK-1]` Environment Hook Handling

Strands invokes Environment-supplied hooks (defined here and in companion
specifications such as [`interop-spi.md`](interop-spi.md)) under the implementer
preconditions in [`integration-assumptions.md`](../integration-assumptions.md).
Strands handles Environment configuration accessors and runtime hooks under
three uniform rules:

* **Fail-Loud Configuration Accessors & Snapshot-Once**: Every per-tree
  **Environment** configuration accessor is snapshotted once at **Execution
  Tree** creation — except **`External-Thread`** ambient lookup hooks
  (`[INTEROP-SPI-DISCOVERY-1]`), which are invoked per lookup — and fails loud:
  any exception or null return synchronously rejects the launching or lookup
  operation ([`core.md`](core.md) §1.4) rather than silently falling back.
* **Passive Hook (Passive Hook Isolation)**: Applies strictly to observational
  or reactive runtime callbacks (`[ENV-OBS-1]` **Lifecycle Observer** callbacks
  and `[ENV-ERR-1]` **Unhandled Exception Handler** invocations). Strands
  catches and isolates any exception raised by a Passive Hook — never
  propagating it to callers, never triggering `[ENV-ERR-1]`, and never affecting
  execution, state transitions, outcomes, or `[CORE-SCOPE-2]` joins — while
  Strands's own isolation wrapper never clears the calling thread's interrupted
  condition (isolation covers thrown exceptions only per `IA-SPI-3`).
* **Active Hook**: Any non-passive Environment hook participating in Strands's
  operational behavior or lifecycle; Strands routes exceptions raised by an
  Active Hook according to the rejection, failure, or escalation rules
  explicitly defined by its owning invariant.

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
  configuring a knob replaces rather than composes with the base's knob;
  passing null for the base Environment or any knob argument is synchronously
  rejected ([`core.md`](core.md) §1.4).

### `[ENV-DEFAULT-2]` Deterministic Default Environment Resolution

When the runtime first needs the process-wide **Default Environment**
(`[ENV-DEFAULT-1]`), it resolves it lazily, thread-safely, and at most once per
process (`Any-Thread`, unmarked per §1; `Non-Blocking`, `Interrupt-Tolerant`
launch and lookup operations without an explicit Environment exclude cold
first-time resolution), validating strictly along the **selected resolution
path** so explicit overrides serve as a reliable operational escape hatch:

1. **Explicit Override to Built-In Minimal Environment**: Unset or
   blank/whitespace-only configuration overrides are treated as unoverridden. If
   a non-blank override selects the **Built-In Minimal Environment**, return the
   **Built-In Minimal Environment** immediately without discovering or
   validating registered providers.
2. **Explicit Override to Named Provider**: If a non-blank configuration
   override names a specific registered provider, resolve and instantiate
   **only** that named provider without consulting priority tiers — rejecting if
   unknown, malformed, or ambiguous, while ignoring unrelated broken or
   colliding provider registrations.
3. **Unoverridden Priority-Tier Selection**: When unoverridden, discover
   registered Environment providers, rejecting any unreadable, malformed, or
   invalid registration (including a missing/invalid priority tier) since its
   winning-tier eligibility cannot be determined. If no providers are
   registered, select the **Built-In Minimal Environment**. Otherwise, select
   the **highest non-empty priority tier** (*Application* > *Framework* >
   *Platform*) and reject if **that winning tier** has more than one claimant,
   ignoring collisions in superseded lower tiers.
4. **Instantiate Environment from Selected Provider**: Construct an Environment
   from **only** the selected provider, rejecting a thrown exception or null
   return.

* **Built-In Minimal Environment**: Performs no Logical Context propagation,
  attaches a no-op Lifecycle Observer, disables timing measurement, routes
  `[ENV-ERR-1]` escalations to host JVM uncaught-exception handling, uses the
  default carrier pool (no custom **Backing Executor**), and leaves optional
  companion-specification hooks unconfigured.
* **Retained Resolution Failure**: If any step of Default Environment resolution
  fails on first use, that failure is retained and reported as a fresh rejection
  wrapping the retained cause on both the initial failing attempt and all
  subsequent attempts (`IA-SPI-4`).

### `[ENV-CTX-1]` Logical Context Propagation

An Execution Tree's Environment may supply a **Logical Context** propagation
hook (obeying `[ENV-HOOK-1]` **Active Hook** semantics). Capture and
installation apply whenever Strands starts a new Virtual Thread executing
**user-supplied Managed Execution** (`[CORE-EXEC-6]`):

* **Direct Launch vs. Deferred Snapshot**: For direct user-supplied Managed
  Execution (Top-Level Scopes and direct Managed Execution Strands per
  `[CORE-STRAND-2]`), Strands captures the initiating thread's active Logical
  Context synchronously at the launch site and installs it strictly around that
  execution. For deferred
  user-supplied Managed Execution submitted with a pre-captured **Logical
  Context Snapshot** (such as **Bridged Child Strands** or **Raw Continuation
  Slices** in [`interop-spi.md`](interop-spi.md)), Strands installs that snapshot
  strictly around the execution rather than capturing the submitting thread's
  ambient context. All other boundaries — those not starting a new Virtual
  Thread for user-supplied **Managed Execution** (such as explicit lexical Child
  Scopes per `[CORE-SCOPE-5]`, bridged External Execution per `[CORE-STRAND-3]`,
  internal pure-coordination or bridging machinery, and unscoped
  Permit-Sharing Callback Turns (`[INTEROP-SPI-PAIRED-1]`)) — are
  non-propagating and never invoke capture or install.
* **3-Phase Lifecycle & Failure Semantics (`[CORE-EXEC-6]`, under `IA-EXT-7` and
  `IA-SPI-2`)**: Virtual Thread interrupted status is unspecified during
  target-Virtual-Thread **discard/release** and restoration (and during stage 5
  per `[CORE-EXEC-6]` #5); **install**, **restore**, and **discard/release** are
  **`Interrupt-Tolerant`** and **non-throwing** per `IA-SPI-2`:
  1. **Capture (Initiating Thread)**: Scope and Execution Tree state
     precondition checks run before Capture where possible (Execution Tree
     launch phase ordering and rollback follow `[CORE-SCOPE-6]` #1); Capture
     runs synchronously before creating or registering the target Virtual
     Thread. If Capture throws or returns null, the launch is synchronously
     rejected without mutating Scope or Execution Tree state
     ([`core.md`](core.md) §1.4); snapshot creation and snapshot application
     failures (`[INTEROP-SPI-SCOPE-1]`) likewise synchronously reject without
     mutating Scope or Execution Tree state. Excluding mid-tree `[ENV-SCHED-1]`
     **Backing Executor** rejections, if any post-capture synchronous launch
     failure or rejection occurs (`[CORE-SCOPE-6]` #1), or if a post-capture
     non-throwing **Conditional Submission Refusal** occurs
     ([`interop-spi.md`](interop-spi.md) §1), Strands invokes the hook's
     optional **discard/release** callback below **once** on the direct
     per-execution captured context binding before rejecting
     (`[CORE-SCOPE-6]` #1) or returning a refusal indicator
     (`[INTEROP-SPI-TOPLEVEL-1]`).
  2. **Install (`[CORE-EXEC-6]` #2) & Pre-Cancel Discard**: Runs after
     `[CORE-EXEC-6]` #1's First Permit Turn pre-cancellation check.
     * *Pre-Cancel Discard*: If `[CORE-EXEC-6]` #1 skips Install on a
       pre-cancelled direct Managed Execution, Strands invokes the hook's
       optional **discard/release** callback (default no-op) **once** on the
       direct per-execution captured context binding on the target Virtual
       Thread under the permit **before** stage 5 (**Finalize**) so
       reference-counted carriers release capture-time references without
       leaking (`[CORE-EXEC-3]` #2/#4). **discard/release** is mutually
       exclusive with entering Install/execution and is never invoked on a
       reusable **Logical Context Snapshot** or on deferred per-execution
       captured context bindings produced from one.
     * *Install*: Installs the captured binding and invokes its wrapped
       execution once (`IA-SPI-2`).
  3. **Unconditional Restore (`[CORE-EXEC-6]` #4)**: Installed Logical Context
     is unconditionally restored on every exit path after `[CORE-EXEC-6]` #3
     completes and **before** stage 5 (**Finalize**; non-throwing per
     `IA-SPI-2`).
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

An Execution Tree's Environment may attach a **Lifecycle Observer** (obeying
`[ENV-HOOK-1]` **Passive Hook**) and a **Timing Policy**. Observer callbacks
never expose live Scope or Strand handles; synchronously rejected or
conditionally refused launches ([`core.md`](core.md) §1.4) emit no Scope or
Strand events.

Lifecycle observability applies exclusively to **Explicit Scopes**
([`core.md`](core.md) §1.2) and **Strands** (including **Immediate-Terminal**
Strands per `[CORE-STRAND-1]`); a Managed Execution Strand's implicit Child
Scope (`[CORE-STRAND-2]`) is accounted for through its Strand's own events.
Every observed entity follows exactly one of two symmetric paths — combining
**Lifecycle Counts** with **Execution Timing Milestones** without a separate
pre-start creation event:

1. **Entered Active Execution (Paired Active Entry → Completed)**: Applies to
   every Explicit Scope that enters *Open* and every Strand that enters
   *Running*:
   * **Active Entry**: Emitted once when the entity enters *Open* (Explicit
     Scopes) or *Running* (Strands). For queued entities (Top-Level Scopes and
     Strands starting in *Schedulable*), supplies elapsed start delay from
     launch to Active Entry when timing is enabled, or an untimed indicator when
     timing is disabled. For entities entering *Open* / *Running* directly
     (explicit lexical Child Scopes per `[CORE-SCOPE-5]` and zero-queue Strands
     starting directly in *Running* per `[CORE-STRAND-1]`), supplies an untimed
     indicator.
   * **Completed**: Emitted once on reaching *Terminated* (Explicit Scopes) or
     **Terminal** (Strands, carrying the Strand's **Terminal** lifecycle state),
     supplying elapsed execution duration from Active Entry to completion when
     timing is enabled, or an untimed indicator when timing is disabled.
2. **Completed Without Entering Active Execution (Single Terminal Event)**:
   Applies to entities that reach *Terminated* / **Terminal** without ever
   entering *Open* or *Running* — emitting a single dedicated terminal event
   (with neither Active Entry nor timing durations):
   * **Short-Circuited Top-Level Scope**: Emitted once when a Top-Level Scope
     skips *Open* per `[CORE-EXEC-6]` #1.
   * **Never-Started Strand**: Emitted once carrying the Strand's **Terminal**
     lifecycle state for a *Schedulable* Strand stopped before entering
     *Running* (`[CORE-EXEC-6]` #1, `[CORE-STRAND-1]`) or an
     **Immediate-Terminal** Strand (`[CORE-STRAND-1]`).

(Intermediate teardown states such as Scope *Shutting Down* and Strand
*Cancelling* are diagnostic timing boundaries not required in the baseline
event set.)

* **Per-Entity Ordering & Completion Visibility**: On Path 1, **Active Entry**
  strictly precedes **Completed** in causal lifecycle order for all Explicit
  Scopes and Strands, except that if a zero-queue Strand's **Active Entry**
  callback unmounts concurrently with Owning Scope shutdown, callback ordering
  between **Active Entry** and **Completed** is unspecified (`IA-SPI-3`). On
  both paths, the final completion event emits synchronously **before**
  completion visibility (`[CORE-EXEC-3]` #2 / #4; see `[ENV-ERR-1]` for relative
  ordering with escalations).
* **Monotonic Durations & Coherent Sampling**: When timing is enabled for an
  Execution Tree, Strands supplies monotonic non-negative durations (supplying
  an untimed indicator when timing is disabled or unsampled). Under
  probabilistic timing sampling, a single sampling decision is made once at
  Execution Tree creation — shared across all Top-Level Scopes
  (`[CORE-SCOPE-7]`), Child Scopes, and Strands in that tree, and evaluated
  independently for separate Execution Trees (`[CORE-EXEC-4]`) even when
  inheriting a current enclosing Scope's Environment.

### `[ENV-ERR-1]` Unhandled Exception Handler

An Execution Tree's Environment may configure an **Unhandled Exception Handler**
obeying `[ENV-HOOK-1]` (**Passive Hook**) to receive all `[CORE-FAIL-4]` #3
escalations:

* **Invocation Inputs & Synchronous Delivery**: Receives the `[CORE-FAIL-4]` #3
  origin category and the unwrapped escalated exception (`[CORE-FAIL-1]` #2)
  without exposing live Scope or Strand handles. Escalations execute
  synchronously **before** the triggering lifecycle boundary completes (for
  example, Strand **Terminal**, Scope exit, or any Top-Level Scope's visible
  *Terminated*). Relative ordering with same-entity `[ENV-OBS-1]` completion
  events is unspecified except where ordered by the `[CORE-EXEC-6]` execution
  envelope (stages 3–5).
* **Default Routing**: When not explicitly configured (including in the
  **Built-In Minimal Environment** per `[ENV-DEFAULT-2]`), escalations route to
  host JVM uncaught-exception handling under `[ENV-HOOK-1]` **Passive Hook
  Isolation**.

### `[ENV-SCHED-1]` Optional Custom Backing Executor

An **Environment** (or **Single-Base Policy Overlay**) may supply an optional
custom **Backing Executor** (obeying `[ENV-HOOK-1]` **Active Hook** semantics)
to mount an Execution Tree's single-execution Virtual Thread scheduler in place
of the runtime's default carrier pool (for deterministic test harnesses and
specialized single-threaded runtime bridges, not general production thread-pool
tuning):

* **Fail-Closed Guard**: Launching an Execution Tree with a custom **Backing
  Executor** requires custom Virtual Thread scheduling to be active
  (`[CORE-EXEC-1]`) and is synchronously rejected otherwise (including under an
  opt-in non-conformant unsafe parallel deployment override per `IA-SPI-6`).
* **Asynchronous Dispatch & Failure Semantics**: A custom **Backing Executor**
  must dispatch submitted tasks asynchronously (never executing them inline on
  the calling thread, which violates
  [`integration-assumptions.md`](../integration-assumptions.md) `IA-EXT-5` and
  breaks `[CORE-EXEC-1]`/`[CORE-STRAND-2]` single-permit and `Self-Causal`
  guarantees). If submission throws at Execution Tree launch, launch is
  synchronously rejected without leaking an *Active* tree (`[CORE-SCOPE-6]` #1,
  `[ENV-CTX-1]` #1). Mid-tree submission failures
  after Execution Tree launch violate the caller liveness precondition below
  (`IA-EXT-5`) and propagate directly across all mid-tree launch and enqueue
  sites without per-site rollback or conversion to **Conditional Submission
  Refusal**
  ([`interop-spi.md`](interop-spi.md) §1; failing the launching call or aborting
  containment).
* **Caller Lifecycle & Inheritance Guidance**: The supplied **Backing Executor**
  must remain live and accepting submissions until every Execution Tree using it
  (including any independent Execution Tree inheriting the enclosing Scope's
  Environment per `[ENV-DEFAULT-1]`) reaches visible *Terminated*
  (`[CORE-SCOPE-6]` #3, `[CORE-EXEC-3]` #2). Conversely, before the last
  Top-Level Scope's *Terminated* state becomes visible (`[CORE-SCOPE-6]` #3,
  `[CORE-EXEC-3]` #2 — including before its **Termination Listeners** run), the
  Execution Tree has transitioned to *Terminated*, any in-flight Permit-Sharing
  Callback Turn has drained, all prior submissions have already dispatched, and
  Strands initiates no further task-submission calls to the **Backing Executor**
  — allowing callers to shut down standard executors safely immediately upon
  observing *Terminated* per `IA-EXT-5`, provided no other Execution Tree still
  uses it.
