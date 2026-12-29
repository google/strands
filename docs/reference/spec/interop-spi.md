# Strands Cross-Runtime Interoperability SPI Specification

This document is the normative semantic specification (`[INTEROP-SPI-*]`) for
the **Strands Cross-Runtime Interoperability SPI**, building on the
[Core Specification](core.md) (`[CORE-*]`) and
[Environment Specification](environment.md) (`[ENV-*]`). Concrete Java SPI
signatures are documented in [`api-design.md`](../api-design.md), integration
assumptions and non-goals in
[`integration-assumptions.md`](../integration-assumptions.md), illustrative
non-normative Java examples in
[`spec-api-examples/interop-spi.md`](../spec-api-examples/interop-spi.md),
internal runtime mechanics in `architecture.md`, and companion specifications in
the [Specification Index](index.md).

---

## 1. Conceptual Model & Terminology

| SPI Concept | Normative Definition |
| :--- | :--- |
| **Captured Scope Handle** | A thread-safe handle bound at construction time to the current *Open* **Scope** (`[CORE-SCOPE-1]` #1) and its callsite **Logical Context Snapshot** (`[ENV-CTX-1]`), permitting deferred **Managed Execution** submissions into that Scope from any thread (`[INTEROP-SPI-SCOPE-1]`). |
| **Bridged Child Strand** (`Uniformly Undelivered`) | A Child Strand spawned on a **Captured Scope Handle** (`[INTEROP-SPI-SCOPE-1]` #1) with atomic **Scope-Exit Policy** `Cancel and Discard`, exposed via an **External Completion Handle**, and **Uniformly Undelivered** (observing, awaiting, or listening on that handle never marks the Strand's Outcome **Delivered**). |
| **Raw Continuation Slice** | Scope-owned **Managed Execution** submitted on a **Captured Scope Handle** with its construction-time **Logical Context Snapshot**, running directly in the captured Scope without a Strand, implicit Child Scope, Outcome, or `[ENV-OBS-1]` events, escalating non-absorbed escaping exceptions to `[ENV-ERR-1]` (`[INTEROP-SPI-SCOPE-1]` #2). |
| **Captured Execution Tree Handle** | A thread-safe handle bound at construction time **only** to its target **Execution Tree** (holding no **Logical Context Snapshot**), permitting conditional **Independent Top-Level Scope** submissions (`[INTEROP-SPI-TOPLEVEL-1]`) and conditional unscoped **Permit-Sharing Callback Turns** (`[INTEROP-SPI-PAIRED-1]`); once the target Execution Tree is *Terminated* (`[CORE-SCOPE-6]` #3), conditional handle submissions perform **Conditional Submission Refusal** (subject to `[INTEROP-SPI-PAIRED-1]`'s fail-closed guard). |
| **Permit-Sharing Callback Turn** | An unscoped synchronous callback conditionally enqueued onto a **Captured Execution Tree Handle** so an external single-threaded runtime executes as a **Permit Holder** serialized under that Execution Tree's **Single-Execution Permit** (`[INTEROP-SPI-PAIRED-1]`). |
| **Companion Attachment** | An optional thread-safe, tree-owned closeable cross-framework resource bound 1:1 to an **Execution Tree** (never to an individual Scope) for the lifetime of that Execution Tree (`[INTEROP-SPI-ATTACH-1]`). |
| **Ambient Execution Tree** | An **Execution Tree** bound by a host server framework into its native platform/request context and exposed read-only outside any current Scope via the **Environment**'s ambient lookup hook (`[INTEROP-SPI-DISCOVERY-1]`). |
| **Conditional Submission Refusal** | Non-throwing refusal on conditional handle submissions **after** required argument validation ([`core.md`](core.md) §1.4) and any fail-closed scheduling guard (`[INTEROP-SPI-PAIRED-1]`) when the target is outside its accepting lifecycle state, returning a refusal indicator without starting execution, installing Logical Context, emitting `[ENV-OBS-1]` events, submitting to a **Backing Executor**, or mutating state. Pre-capture refusal skips Logical Context capture or **Logical Context Snapshot** application; concurrent post-capture refusal on direct per-execution captures obeys `[ENV-CTX-1]` #1 **discard/release**, whereas Snapshot-derived submissions never invoke **discard/release** (`[ENV-CTX-1]` #2; contrasted with **Synchronous Rejection** in [`core.md`](core.md) §1.4). |

Unless narrowed below, all Interop SPI operations are **`Any-Thread`** ·
**`Non-Blocking`**, **`Interrupt-Tolerant`** ([`core.md`](core.md) §1.4):

* **Pure Current-Context Lookups & Per-Environment Companion Attachment
  Configuration**: Strengthen **`Non-Blocking`** to **`Non-Suspending`**.
  Current Execution Tree handle lookup, current Environment lookup
  (`[INTEROP-SPI-TOPLEVEL-1]`), and per-Environment Companion Attachment
  configuration (`[INTEROP-SPI-ATTACH-1]` #1) remain **`Any-Thread`**, while
  current Companion Attachment lookup (`[INTEROP-SPI-ATTACH-1]`) requires
  **`Strands-Thread`**.
* **Ambient Execution Tree Discovery (`[INTEROP-SPI-DISCOVERY-1]`)**: Requires
  **`External-Thread`** · **`Non-Blocking`**, **`Interrupt-Tolerant`**
  *(excluding cold first-time `[ENV-DEFAULT-2]` resolution when no explicit
  Environment is supplied)*.

---

## 2. Interoperability SPI Invariants (`[INTEROP-SPI-*]`)

### `[INTEROP-SPI-SCOPE-1]` Scope-Bound Managed Execution

An external runtime may conditionally capture a **Captured Scope Handle** from
the current *Open* Scope (`[CORE-SCOPE-1]`) — returning absent **before**
invoking Logical Context capture whenever outside any Scope or when the current
Scope is *Shutting Down*, and otherwise capturing a reusable construction-time
**Logical Context Snapshot** (`[ENV-CTX-1]`) — to submit **Managed Execution**
owned by that Scope from any thread. That snapshot is never invalidated by
submission refusal, launch failure, or pre-cancellation; snapshot capture
exceptions or null returns synchronously reject per [`core.md`](core.md) §1.4:

* **Execution Modes (Conditional Only)**: Both modes execute on Scope-owned
  Virtual Threads governed by `[CORE-EXEC-1..3]`, `[CORE-EXEC-6]`,
  `[CORE-SCOPE-2]`, and `[CORE-SCOPE-4]`, deterministically installing the
  handle's construction-time **Logical Context Snapshot** (`[ENV-CTX-1]`):
  1. **Bridged Child Strands (`Cancel and Discard`, Uniformly Undelivered)**:
     Spawns a Child Strand owned by the captured Scope, atomically assigned
     **Scope-Exit Policy = `Cancel and Discard`** (`[CORE-SCOPE-3]`), executing
     the `[CORE-EXEC-6]` envelope inside an implicit **Child Scope**
     (`[CORE-STRAND-2]`), and bridged to a unified **External Completion
     Handle** (`[CORE-SCOPE-7]`). Direct non-joining handle cancellation
     atomically resolves the handle as cancelled and, strictly **after** winning
     that commit and strictly **before** returning and dispatching
     pre-registered ordinary completion listeners, synchronously invokes
     `[CORE-STRAND-5]` **Cancel** (`[CORE-SCOPE-7]`). Handle termination
     operations bind unconditionally to the Child Strand's **Terminal**
     boundary (`[CORE-EXEC-3]` #4); only handle completion resolution bypasses
     **Terminal** on direct non-joining handle cancellation. Once the Child
     Strand reaches **Terminal**, handle finalization atomically resolves the
     handle (if not already cancelled) together with publishing visible
     *Terminated* before dispatching completion and termination listeners, and
     finishes before the Owning Scope's **Exit Join** (`[CORE-SCOPE-4]` Part 1
     #3) completes. Unless resolved by direct handle cancellation
     (`[CORE-SCOPE-7]`), the handle delivers the return value or fails with the
     unwrapped cause — including the unwrapped stop cause when stopped by
     Owning-Scope *Cancelled* or *Scope Shutdown*.
     * **Uniformly Undelivered & Part 2 Disposition**: Observing, awaiting, or
       attaching listeners to the bridged External Completion Handle **never**
       marks the underlying Child Strand's Outcome **Delivered**
       (`[CORE-SCOPE-4]`). Accordingly, primary Outcomes and any suppressed
       non-absorbed unwinding or cleanup failures on specialized stop states
       (*Cancelled* / *Scope Shutdown*) are owned exclusively by
       `[CORE-SCOPE-4]` Part 2 and `[CORE-FAIL-4]` disposition for
       **Undelivered** `Cancel and Discard` Strands — intentionally preferring
       conservative reporting over silent loss when external completion-handle
       listeners ignore cancellation (`IA-SPI-5`).
  2. **Raw Continuation Slices**: Runs directly inside the captured Scope
     without an associated Strand, implicit Child Scope, Outcome, Scope-Exit
     Policy, External Completion Handle, or `[ENV-OBS-1]` observer events.
     Slices obey `[CORE-SCOPE-4]` Part 1 #2–#3 interruption/Exit Join, absorb
     `[CORE-FAIL-4]` #2 signifiers **only** when unwinding under **Scope
     Shutdown**, and escalate all non-absorbed escaping exceptions (including
     unwinding cleanup failures) synchronously to `[ENV-ERR-1]` as **Unhandled
     Continuation Slice Failure** (`[CORE-FAIL-4]` #3).
* **Conditional Shutdown Refusal & Zero-Leak Launch Failure**: Once the captured
  Scope enters *Shutting Down*, both submission modes perform **Conditional
  Submission Refusal**. If any pre-registration synchronous launch failure
  occurs while the Scope is *Open* (for example, **Logical Context Snapshot**
  application; mid-tree **Backing Executor** rejections follow `[ENV-SCHED-1]`),
  submission synchronously rejects without emitting `[ENV-OBS-1]` events,
  mutating Scope state, or leaving any leaked owned work.

### `[INTEROP-SPI-PAIRED-1]` Permit-Sharing Callback Turns

On any **Captured Execution Tree Handle** (`[INTEROP-SPI-TOPLEVEL-1]`), an
external single-threaded runtime (such as a **Companion Attachment** sharing the
Execution Tree) may conditionally enqueue an unscoped **Permit-Sharing Callback
Turn** so its callbacks and Strands **Managed Execution** share one
**Single-Execution Permit**:

* **Fail-Closed Guard, Conditional Non-Retaining Enqueue & Permit-Acquisition
  Gate**:
  * **Fail-Closed Guard**: Enqueuing a **Permit-Sharing Callback Turn** requires
    custom Virtual Thread scheduling to be active (`[CORE-EXEC-1]`, matching
    `[ENV-SCHED-1]`) and is synchronously rejected otherwise — checked
    **before** *Terminated* Conditional Submission Refusal, including under an
    opt-in unsafe parallel deployment override (`IA-SPI-6`).
  * Enqueue atomically checks whether the target Execution Tree is *Active*
    (performing **Conditional Submission Refusal** once *Terminated* per §1) and
    upholds `[ENV-SCHED-1]` **Backing Executor** quiescence: any racing enqueue
    whose tree transitions before submission either refuses or silently drops
    the turn without calling the **Backing Executor**. While *Active*, enqueue
    dispatches asynchronously (never executing inline on the calling thread) and
    returns accepted **without** retaining the Execution Tree in *Active*
    (`[CORE-SCOPE-6]` #3; mid-tree **Backing Executor** submission failures
    follow `[ENV-SCHED-1]`).
  * **Permit-Acquisition Gate**: Because accepted turns do not keep the
    Execution Tree *Active*, an accepted turn acquires the **Single-Execution
    Permit** **if and only if** the Execution Tree is still *Active* (prior to
    `[CORE-EXEC-6]` #5's atomic *Active* → *Terminated* transition); once a turn
    acquires the permit, it runs to completion strictly before Companion
    Attachment teardown (`[INTEROP-SPI-ATTACH-1]`) and visible Execution Tree
    termination (`[CORE-EXEC-3]` #2, `[CORE-EXEC-6]` #5; if the tree transitions
    to *Terminated* while that turn is unmounted mid-execution, its remaining
    work completes before teardown while any tree-handle submissions return
    **Conditional Submission Refusal**). Any accepted turn that has not yet
    acquired the permit when the tree transitions to *Terminated* is silently
    discarded without executing, obeying `[ENV-SCHED-1]` Backing Executor
    quiescence.
* **Unscoped Asynchronous Permit-Holder Serialization & Visibility**:
  * For every executed Permit-Sharing Callback Turn, enqueue *happens-before*
    callback start (`[CORE-EXEC-3]` #3 **Execution Entry**), execution runs as a
    **Permit Holder** obeying `[CORE-EXEC-1]` mutual exclusion and
    `[CORE-EXEC-3]` #5 **Permit Handoff** across the tree, and callback
    completion *happens-before* Companion Attachment teardown
    (`[INTEROP-SPI-ATTACH-1]`) and visible Execution Tree termination
    (`[CORE-EXEC-3]` #2, `[CORE-EXEC-6]` #5).
  * Permit-Sharing Callback Turns execute **outside** any current Scope (so
    `[CORE-SCOPE-1]` rejects Scope-bound creation during raw turns; structured
    Strands work opens an Independent Top-Level Scope per
    `[INTEROP-SPI-TOPLEVEL-1]`), are a non-propagating `[ENV-CTX-1]` boundary
    (never installing Logical Context), and emit no `[ENV-OBS-1]` events.
* **Non-Blocking Safety, Mutual Non-Overlap, Interrupt Isolation & Exception
  Escalation**:
  * Permit-Sharing Callback Turns execute on a Virtual Thread that cooperatively
    yields the **Single-Execution Permit** at **Suspension Points**
    ([`core.md`](core.md) `[CORE-EXEC-2]`,
    [`integration-assumptions.md`](../integration-assumptions.md) §2), and are
    **strictly non-overlapping** with one another: at most one Permit-Sharing
    Callback Turn is in-flight at any instant even across unmounts. Every turn
    must obey **`Non-Blocking`** (`IA-SPI-5`; blocking delays subsequent turns
    and tree termination, and waiting on Execution Tree termination or on work
    requiring a subsequent Permit-Sharing Callback Turn self-deadlocks).
  * Before entering and on every exit (normal or exceptional) of a turn, the
    executing thread's interrupted status is isolated/cleared so interrupts
    never leak across turns or back to the carrier thread (`IA-SPI-5`). Any
    unexpected exception escaping a turn is isolated from the scheduler loop —
    escalating unwrapped (`[CORE-FAIL-1]` #2) synchronously to the Execution
    Tree's **Unhandled Exception Handler** as **Unhandled Callback Turn
    Failure** (`[CORE-FAIL-4]` #3, `[ENV-ERR-1]`) before completing the turn
    (and before Companion Attachment teardown and visible Execution Tree
    termination) — unconditionally preserving scheduler liveness for remaining
    queued Permit Holders.

### `[INTEROP-SPI-ATTACH-1]` Tree-Owned Companion Attachment

Every **Execution Tree** (`[CORE-SCOPE-6]`) binds at most one thread-safe,
tree-owned closeable **Companion Attachment**, provisioned eagerly on the
initiating thread at tree creation by an attachment provider (receiving the
tree's **Captured Execution Tree Handle**) and closed on launch rollback or tree
teardown by its close hook — with both obeying `[ENV-HOOK-1]` (**Active Hook**)
and [`integration-assumptions.md`](../integration-assumptions.md) `IA-SPI-5`.
Looking up the current Execution Tree's Companion Attachment is valid from any
current Scope on that tree (returning absent when the tree has no bound
attachment) and is synchronously rejected per [`core.md`](core.md) §1.4 when
invoked outside any current Scope:

* **Provisioning Precedence, Launch Order & Launch-Failure Rollback**:
  Synchronous Execution Tree launch phase ordering and launch-failure rollback
  follow `[CORE-SCOPE-6]` #1 (`IA-SPI-5`): attachment provisioning runs after
  `[ENV-CTX-1]` #1 Logical Context capture and before initial launch commit, and
  provisioning plus initial launch commit *happen-before* the initial Main
  Top-Level Scope begins `[CORE-EXEC-6]` execution and before launch returns
  (and therefore before any attachment lookup or close). Across both providers
  below, returning absent binds no attachment, and throwing synchronously
  rejects tree creation (`[CORE-SCOPE-6]` #1, `[ENV-CTX-1]` #1). On
  post-provisioning synchronous launch failure, Strands closes the newly created
  attachment **once** per `[CORE-SCOPE-6]` #1 and `IA-SPI-5`:
  1. **Tree-Owned Environment Attachment**: Consulted when starting an Execution
     Tree (`[CORE-SCOPE-6]`) whose resolved Environment configures an attachment
     provider (`[ENV-DEFAULT-1]`, `[ENV-DEFAULT-2]`). Configuring an attachment
     provider over a base Environment returns an immutable derived Environment
     mirroring `[ENV-DEFAULT-1]` — forwarding all other hooks to the base
     Environment, replacing (rather than composing with) any inner provider,
     preserving the configured provider across subsequent **Single-Base Policy
     Overlays**, and synchronously rejecting null arguments
     ([`core.md`](core.md) §1.4).
     Because nested Execution Trees inherit their enclosing Scope's Environment
     (`[ENV-DEFAULT-1]`, `[CORE-EXEC-4]`), an Environment attachment provider
     must be a **reusable per-tree factory** (creating a fresh attachment per
     tree or returning absent, never binding a single mutable attachment
     instance to multiple Execution Trees). When configured on the resolved
     Environment, this provider **unconditionally shadows** the process-wide
     default attachment provider below — even when it returns absent (never
     falling back to the process-wide default).
  2. **Tree-Owned Process-Wide Default Attachment**: Consulted **only** on
     Execution Trees whose resolved Environment does not configure (1), via at
     most one process-wide default attachment provider keyed by a required
     non-null, non-blank framework identifier (missing/null/blank identifiers
     are synchronously rejected per [`core.md`](core.md) §1.4). Registration,
     replacement, deregistration, and tree-start lookup are thread-safe and
     atomic, with registration *happening-before* any tree-start lookup that
     observes that provider:
     * **Newly Started Trees Only**: Registering or clearing the process-wide
       default provider applies **strictly to newly started Execution Trees**
       and never mutates, initializes, or replaces attachments on already-
       *Active* Execution Trees.
     * **Claiming, Idempotent Replacement & Deregistration**: Registering under
       the currently claiming framework identifier replaces the provider
       idempotently; clearing under the claiming framework identifier
       deregisters the provider and **releases the framework-identifier claim**
       (clearing when unclaimed is a no-op); registering or clearing under a
       distinct framework identifier while another framework identifier holds
       the claim is synchronously rejected ([`core.md`](core.md) §1.4).
* **Teardown Ordering, Happens-Before & Single Close**: Every Top-Level Scope's
  `[CORE-EXEC-6]` stages 1–4 and `[ENV-OBS-1]` completion event — together with
  the `[CORE-SCOPE-6]` #3 *Active* → *Terminated* transition and every executed
  **Permit-Sharing Callback Turn** (`[INTEROP-SPI-PAIRED-1]`) — *happen-before*
  (`[CORE-EXEC-3]`) single Companion Attachment close during `[CORE-EXEC-6]`
  #5's off-Virtual-Thread post-exit finalization (`IA-SPI-5`), which
  *happens-before* visible *Terminated* (`[CORE-EXEC-3]` #2). Except during
  synchronous post-provisioning launch-failure rollback above, any exception
  thrown when closing a tree-owned attachment during teardown is isolated from
  callers and External Completion Handles and escalated unwrapped
  (`[CORE-FAIL-1]` #2) synchronously to the Execution Tree's **Unhandled
  Exception Handler** as **Companion Attachment Close Failure**
  (`[CORE-FAIL-4]` #3, `[ENV-ERR-1]`) before visible *Terminated*.

### `[INTEROP-SPI-TOPLEVEL-1]` Independent Top-Level Scopes

External frameworks and background-work facilities may conditionally capture a
**Captured Execution Tree Handle** (or read the current immutable
**Environment**) from any **current Scope** — including a *Shutting Down*
Scope, whose enclosing Execution Tree remains *Active* — returning absent
outside any current Scope:

* **Conditional Independent Top-Level Scope Launch**: Performs **Conditional
  Submission Refusal** once *Terminated* (§1). While *Active*, submission
  captures the **submitting thread's** active Logical Context at submission time
  (`[ENV-CTX-1]` #1, matching direct `[CORE-SCOPE-7]` Top-Level Scope launches;
  capture throw or null return synchronously rejects without mutating Execution
  Tree state) **before** registering the active Top-Level Scope; atomically
  verifies the Execution Tree is still *Active* and registers the active
  Top-Level Scope (performing **Conditional Submission Refusal** per §1 with
  `[ENV-CTX-1]` #1 **discard/release** if *Terminated* concurrently); and then
  launches an **Independent Top-Level Scope** (`[CORE-SCOPE-7]`, obeying
  `[CORE-SCOPE-6]` #2–#3 peer isolation; mid-tree **Backing Executor**
  rejections follow `[ENV-SCHED-1]`) to execute `[CORE-EXEC-6]` with that
  captured context and returns a unified **External Completion Handle**
  (`[CORE-SCOPE-7]`).

### `[INTEROP-SPI-DISCOVERY-1]` Pure External-Thread Ambient Execution Tree Discovery

Strands separates **server-framework context binding** from
**`External-Thread` read-only discovery** so portable adapters can rejoin an
active request tree without coupling the core SPI to any specific server or RPC
framework:

* **Framework-Owned Binding (No Core Write Hook)**: Strands does not define a
  request-binding write hook in the core SPI. A host server framework starts a
  standard Execution Tree (`[CORE-SCOPE-6]`), binds its **Captured Execution
  Tree Handle** (`[INTEROP-SPI-TOPLEVEL-1]`) into its native platform/request
  context, and exposes it read-only through its **Environment**'s optional
  **`External-Thread`** ambient Execution Tree lookup hook — a
  companion-specification **Active Hook** obeying `[ENV-HOOK-1]`,
  `[ENV-DEFAULT-1]`, `[ENV-DEFAULT-2]`, and `IA-SPI-4`. As a narrow re-entrancy
  exemption, the lookup hook may forward acyclically to an explicit delegate
  Environment's ambient lookup, while Default-Environment ambient lookup and all
  other Strands re-entry outside `IA-SPI-4`'s **`Any-Thread`** ·
  **`Non-Suspending`** baseline remain forbidden.
* **Pure External-Thread Lookup**: Required argument validation runs first
  ([`core.md`](core.md) §1.4), and invoking ambient Execution Tree lookup while
  inside **any** current Scope (*Open* or *Shutting Down*) is synchronously
  rejected **before** consulting an explicit Environment or (when no Environment
  is supplied) triggering `[ENV-DEFAULT-2]` Default Environment resolution.
  Outside any current Scope, an adapter queries the explicit Environment if
  provided or `[ENV-DEFAULT-1]`'s Default Environment otherwise, receiving an
  optional **Captured Execution Tree Handle** — absent if no Ambient Execution
  Tree is bound, while `[ENV-DEFAULT-2]` or `[ENV-HOOK-1]` failures
  synchronously reject the lookup.
* **Explicit Call-Site Shutdown & Fallback Policy**: Because discovery is pure,
  the calling adapter explicitly owns what to do when ambient lookup is empty or
  when launching an **Independent Top-Level Scope** (`[INTEROP-SPI-TOPLEVEL-1]`)
  returns **Conditional Submission Refusal** (for example: refuse the
  submission, return an already-cancelled handle, or start a new standalone
  Execution Tree via `[CORE-SCOPE-6]`).
