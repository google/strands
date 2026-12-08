# Strands Cross-Runtime Interoperability SPI Specification

This document is the normative semantic specification (`[INTEROP-SPI-*]`) for
the **Strands Cross-Runtime Interoperability SPI**, building on the
[Core Specification](core.md) (`[CORE-*]`) and
[Environment Specification](environment.md) (`[ENV-*]`). Concrete Java SPI
signatures are documented in [`api-design.md`](../api-design.md), illustrative non-normative
Java examples in [`spec-api-examples/interop-spi.md`](../spec-api-examples/interop-spi.md), internal runtime
mechanics in `architecture.md`, and companion specifications in the
[Specification Index](index.md).

---

## 1. Conceptual Model & Terminology

| SPI Concept | Normative Definition |
| :--- | :--- |
| **Captured Scope Handle** | A thread-safe handle bound at construction time to the current *Open* **Scope** (`[CORE-SCOPE-1]` #1) and its callsite **Logical Context Snapshot** (`[ENV-CTX-1]` #1), permitting deferred **Managed Execution** submissions into that Scope from any thread (`[INTEROP-SPI-SCOPE-1]`). |
| **Captured Execution Tree Handle** | A thread-safe handle bound at construction time **only** to the current **Execution Tree** (holding no **Logical Context Snapshot**), permitting conditional **Independent Top-Level Scope** submissions (`[INTEROP-SPI-TOPLEVEL-1]`) and conditional unscoped **Permit-Sharing Callback Turns** (`[INTEROP-SPI-PAIRED-1]`). |
| **Permit-Sharing Callback Turn** | An unscoped synchronous callback conditionally enqueued onto a **Captured Execution Tree Handle** so an external single-threaded runtime executes as a **Permit Holder** serialized under that Execution Tree's **Single-Execution Permit** (`[INTEROP-SPI-PAIRED-1]`). |
| **Companion Attachment** | An optional thread-safe, tree-owned closeable cross-framework resource bound 1:1 to an **Execution Tree** (never to an individual Scope) for the lifetime of that Execution Tree (`[INTEROP-SPI-ATTACH-1]`). |
| **Ambient Execution Tree** | An **Execution Tree** bound by a host server framework into its native platform/request context and exposed read-only outside any current Scope via the **Environment**'s ambient lookup hook (`[INTEROP-SPI-DISCOVERY-1]`). |
| **Conditional Submission Refusal** | Non-throwing refusal on conditional handle submissions **after** required argument validation ([`core.md`](core.md) §1.4) when the target is outside its accepting lifecycle state, returning a refusal indicator without starting execution, installing Logical Context, emitting `[ENV-OBS-1]` events, submitting to a **Backing Executor**, or mutating state. Pre-capture refusal skips Logical Context capture; concurrent post-capture refusal obeys `[ENV-CTX-1]` #1 **discard/release** (contrasted with **Synchronous Rejection** in [`core.md`](core.md) §1.4). |

---

## 2. Interoperability SPI Invariants (`[INTEROP-SPI-*]`)

### `[INTEROP-SPI-SCOPE-1]` Scope-Bound Managed Execution

An external runtime may conditionally capture a **Captured Scope Handle** from
the current *Open* Scope (`[CORE-SCOPE-1]`) — returning absent **before**
invoking Logical Context capture whenever outside any Scope or when the current
Scope is *Shutting Down*, and otherwise capturing a reusable construction-time
**Logical Context Snapshot** (`[ENV-CTX-1]`, never invalidated by submission
refusal, launch failure, or pre-cancellation; snapshot capture exceptions
propagate synchronously per [`core.md`](core.md) §1.4) — to submit **Managed
Execution** owned by that Scope from any thread:

* **Execution Modes (Conditional Only)**: Both modes execute on Scope-owned
  Virtual Threads governed by `[CORE-EXEC-1..3]`, `[CORE-EXEC-6]`,
  `[CORE-SCOPE-2]`, and `[CORE-SCOPE-4]`, deterministically installing the
  handle's construction-time **Logical Context Snapshot** (`[ENV-CTX-1]`):
  1. **Bridged Child Strands (`Cancel and Discard`, Uniformly Undelivered)**:
     Spawns a Child Strand owned by the captured Scope, atomically assigned
     **Scope-Exit Policy = `Cancel and Discard`** (`[CORE-SCOPE-3]`), executing
     the `[CORE-EXEC-6]` envelope inside an implicit **Child Scope**
     (`[CORE-STRAND-2]`), and bridged to a unified **External Completion
     Handle** (`[CORE-SCOPE-7]`, with non-joining cancellation forwarding to
     `[CORE-STRAND-5]` **Cancel** and all handle completion and termination
     operations bound to the Child Strand's **Terminal** boundary per
     `[CORE-EXEC-3]` #4 unless already resolved by non-joining handle
     cancellation).
     * **Uniformly Undelivered**: Observing, awaiting, or attaching listeners to
       the bridged External Completion Handle **never** marks the underlying
       Child Strand's Outcome **Delivered** (`[CORE-SCOPE-4]`). Accordingly,
       primary Outcomes and any suppressed non-interruption unwinding, cleanup,
       or Logical Context restoration failures follow `[CORE-SCOPE-4]` Part 2
       and `[CORE-FAIL-4]` disposition for **Undelivered** `Cancel and Discard`
       Strands — intentionally preferring conservative reporting over silent
       loss when external completion-handle listeners ignore cancellation. If
       non-joining handle cancellation resolves the bridged handle before a
       *Failed* Child Strand's non-interruption failure is delivered to that
       handle (including any non-interruption suppressed failure on an absorbed
       `InterruptedException`), that undelivered failure escalates unwrapped as
       **Undelivered Cancellation Cleanup Failure** (`[CORE-FAIL-4]` #3,
       `[ENV-ERR-1]`, matching `[CORE-SCOPE-7]`) synchronously before the Child
       Strand reaches **Terminal** (and thus before Owning Scope exit and handle
       termination visibility).
  2. **Raw Continuation Slices** (**Outcome-Less Managed Execution**,
     [`core.md`](core.md) §1.2): Runs `[CORE-EXEC-6]` directly with the captured
     Scope installed as current Scope — without creating a Strand, implicit
     Child Scope, or `[ENV-OBS-1]` events — absorbing bare
     `InterruptedException` **only** when unwinding under **Scope Shutdown**;
     all other escaping, suppressed, or Logical Context install/restore failures
     (including any `InterruptedException` escaping while the captured Scope is
     still *Open*) escalate as **Unhandled Continuation Slice Failure** per
     `[CORE-FAIL-4]` #2–#3 and `[ENV-ERR-1]`.
* **Conditional Shutdown Refusal & Zero-Leak Launch Failure**: Once the captured
  Scope enters *Shutting Down*, both submission modes perform **Conditional
  Submission Refusal**. If any synchronous launch failure occurs while the Scope
  is *Open* (for example, **Logical Context Snapshot** application, Virtual
  Thread creation, or custom **Backing Executor** submission per
  `[ENV-SCHED-1]`), submission synchronously rejects without emitting
  `[ENV-OBS-1]` events, mutating Scope state, or leaving any leaked owned work.

### `[INTEROP-SPI-PAIRED-1]` Permit-Sharing Callback Turns

On any **Captured Execution Tree Handle** (`[INTEROP-SPI-TOPLEVEL-1]`), an
external single-threaded runtime (such as a **Companion Attachment** sharing the
Execution Tree) may conditionally enqueue an unscoped **Permit-Sharing Callback
Turn** so its callbacks and Strands **Managed Execution** share one
**Single-Execution Permit**:

* **Conditional Non-Retaining Enqueue & Permit-Acquisition Gate**:
  * Enqueue atomically checks whether the target Execution Tree is *Active*.
    When the target Execution Tree is not yet *Active*
    (`[INTEROP-SPI-ATTACH-1]`) or is *Terminated* (`[CORE-SCOPE-6]` #2),
    enqueue performs **Conditional Submission Refusal**.
  * While *Active*, enqueue dispatches asynchronously (never executing inline on
    the calling thread) and returns accepted **without** retaining the Execution
    Tree in *Active* (`[CORE-SCOPE-6]` #2; if a custom **Backing Executor**
    throws during submission while *Active*, enqueue synchronously rejects per
    `[ENV-SCHED-1]` rather than returning **Conditional Submission Refusal**).
  * **Permit-Acquisition Gate**: Because accepted turns do not keep the
    Execution Tree *Active*, an accepted turn executes **if and only if** the
    Execution Tree is still *Active* when that turn acquires the
    **Single-Execution Permit** (once it holds the permit, it runs to completion
    under the permit before tree teardown — Companion Attachment close and
    Backing Executor drain — and final *Terminated* visibility can complete).
    Any accepted turn that has not yet acquired the permit when the Execution
    Tree transitions to *Terminated* (via `[CORE-SCOPE-6]` #2 or a
    `[INTEROP-SPI-TOPLEVEL-1]` launch-failure rollback) is silently discarded
    without executing, obeying `[ENV-SCHED-1]` Backing Executor quiescence
    (including on `[INTEROP-SPI-TOPLEVEL-1]` rollback-triggered teardown).
* **Unscoped Asynchronous Permit-Holder Serialization & Visibility**:
  * For every executed Permit-Sharing Callback Turn, enqueue *happens-before*
    callback start (`[CORE-EXEC-3]` #3 **Execution Entry**), execution runs as a
    **Permit Holder** obeying `[CORE-EXEC-1]` mutual exclusion and
    `[CORE-EXEC-3]` #5 **Permit Handoff** across the tree, and callback
    completion *happens-before* Companion Attachment close
    (`[INTEROP-SPI-ATTACH-1]`) and *Terminated* visibility (`[CORE-SCOPE-6]`
    #2).
  * Permit-Sharing Callback Turns execute **outside** any current Scope (so
    `[CORE-SCOPE-1]` rejects Scope-bound creation during raw turns; structured
    Strands work opens an Independent Top-Level Scope per
    `[INTEROP-SPI-TOPLEVEL-1]`), are a non-propagating `[ENV-CTX-1]` boundary
    (never installing Logical Context), and emit no `[ENV-OBS-1]` events.
* **Non-Blocking Safety, Carrier Hygiene & Exception Isolation**:
  * Because a Permit-Sharing Callback Turn is a non-suspending Permit Holder, it
    must be **non-blocking** (it must neither block carrier threads nor reach a
    **Suspension Point** per `[CORE-EXEC-2]`; blocking retains the
    **Single-Execution Permit** without unmounting and self-deadlocks if waiting
    on uncompleted execution in the same Execution Tree).
  * On every turn exit (normal or exceptional), carrier-thread interrupted
    status must be isolated/cleared before any subsequent execution runs on that
    carrier (including handed-off teardown) and before releasing the carrier
    thread. Any unhandled exception escaping a turn must unconditionally release
    the **Single-Execution Permit** and preserve scheduler liveness for
    remaining queued Permit Holders before propagating to the carrier scheduler
    or configured **Backing Executor** (`[ENV-SCHED-1]`).

### `[INTEROP-SPI-ATTACH-1]` Tree-Owned Companion Attachment

Every **Execution Tree** (`[CORE-SCOPE-6]`) binds at most one thread-safe,
tree-owned closeable **Companion Attachment**, provisioned eagerly on the
initiating thread at tree creation by attachment providers and close hooks
obeying `[ENV-HOOK-1]` (**Active Hook**, receiving the tree's **Captured
Execution Tree Handle** and forbidden from re-entering Strands). Looking up the
current Execution Tree's Companion Attachment is valid from any current Scope on
that tree (returning absent when the tree has no bound attachment) and is
synchronously rejected per [`core.md`](core.md) §1.4 when invoked outside any
current Scope:

* **Provisioning Precedence & Launch-Failure Rollback**: Synchronous tree-launch
  preconditions (required argument validation per [`core.md`](core.md) §1.4,
  Environment resolution, and `[CORE-EXEC-1]`/`[ENV-SCHED-1]` fail-closed
  scheduling checks) run **before** attachment provisioning. Until attachment
  provisioning completes and initial launch commits, submissions on the
  pre-launch **Captured Execution Tree Handle** perform **Conditional Submission
  Refusal** (so external threads can neither observe an unpublished attachment
  nor race with launch-failure rollback). Across both providers below, returning
  absent binds no attachment, and throwing transitions the unlaunched Execution
  Tree irreversibly to *Terminated* before synchronously rejecting tree creation
  ([`core.md`](core.md) §1.4; if provisioning throws after Logical Context
  capture, `[ENV-CTX-1]` #1 **discard/release** runs). If any post-provisioning
  synchronous launch failure occurs (such as Logical Context capture throwing,
  Virtual Thread creation failure, or **Backing Executor** rejection per
  `[ENV-SCHED-1]`), the unlaunched Execution Tree transitions irreversibly to
  *Terminated* **before** the newly created attachment is synchronously closed
  and launch rejects (attaching any close throw as suppressed per
  `[CORE-FAIL-4]` #1):
  1. **Tree-Owned Environment Attachment**: Consulted when starting an Execution
     Tree (`[CORE-SCOPE-6]`) whose resolved Environment configures an attachment
     provider (unconfigured in the built-in minimal Environment per
     `[ENV-DEFAULT-2]` and forwarded as part of the atomic platform bundle on a
     **Single-Base Policy Overlay** per `[ENV-DEFAULT-1]`). Because nested
     Execution Trees inherit their enclosing Scope's Environment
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
     are synchronously rejected per [`core.md`](core.md) §1.4):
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
* **Teardown Ordering, Happens-Before & Single Close**: Completion of
  `[CORE-EXEC-6]` stages 1–4 for all Top-Level Scopes and every executed
  **Permit-Sharing Callback Turn** (`[INTEROP-SPI-PAIRED-1]`) *happens-before*
  (`[CORE-EXEC-3]`) Companion Attachment close. When the last Top-Level Scope
  finishes, the Execution Tree transitions to *Terminated* (`[CORE-SCOPE-6]`
  #2) and closes any tree-owned attachment **at most once** (**Active Hook**,
  serialized under the Single-Execution Permit) — delivering any resulting
  `[ENV-ERR-1]` escalation synchronously — **before** that last Top-Level Scope
  commits visible *Terminated* (`[CORE-SCOPE-6]` #2, `[CORE-SCOPE-7]`). Except
  during synchronous post-provisioning launch-failure rollback above (where
  close throws attach as suppressed per `[CORE-FAIL-4]` #1), any exception
  thrown when closing a tree-owned attachment during teardown is isolated from
  callers and External Completion Handles (preserving the current thread's
  interrupted condition if set) and escalated unwrapped (`[CORE-FAIL-1]` #2) to
  the Execution Tree's **Unhandled Exception Handler** as **Companion Attachment
  Close Failure** (`[CORE-FAIL-4]` #3, `[ENV-ERR-1]`).

### `[INTEROP-SPI-TOPLEVEL-1]` Independent Top-Level Scopes

External frameworks and background-work facilities may conditionally capture a
**Captured Execution Tree Handle** (or read the current immutable
**Environment**) from any **current Scope** (including a *Shutting Down* Scope,
whose enclosing Execution Tree remains *Active*; returning absent outside any
current Scope):

* **Conditional Independent Top-Level Scope Launch**: When the target Execution
  Tree is not yet *Active* (`[INTEROP-SPI-ATTACH-1]`) or is *Terminated*
  (`[CORE-SCOPE-6]` #2), submission performs **Conditional Submission Refusal**.
  While *Active*, submission captures the **submitting thread's** active Logical
  Context at submission time (`[ENV-CTX-1]` #1, matching direct `[CORE-SCOPE-7]`
  Top-Level Scope launches) **before** registering the active Top-Level Scope
  (so a capture throw rejects without mutating Execution Tree state, and a
  concurrent tree termination during capture performs **Conditional Submission
  Refusal** per §1), then atomically opens an **Independent Top-Level Scope**
  (`[CORE-SCOPE-7]`, obeying `[CORE-SCOPE-6]` #1–#2 peer isolation), runs
  `[CORE-EXEC-6]` with that captured context installed, and returns a unified
  **External Completion Handle** (`[CORE-SCOPE-7]`).
* **Post-Registration Launch-Failure Rollback**: If any synchronous launch
  failure occurs after registering the active Top-Level Scope (for example,
  Virtual Thread creation or custom **Backing Executor** submission per
  `[ENV-SCHED-1]`), submission synchronously rejects, executes `[ENV-CTX-1]` #1
  **discard/release**, and rolls back the active Top-Level Scope registration
  without emitting `[ENV-OBS-1]` events. If that rollback leaves no other
  Top-Level Scopes active on the already-started tree, the Execution Tree
  transitions irreversibly to *Terminated* immediately (obeying `[ENV-SCHED-1]`
  and `[INTEROP-SPI-PAIRED-1]` Backing Executor quiescence) and performs
  rollback teardown — in-flight Backing Executor drain and closing any
  tree-owned Companion Attachment (routing any close failure via
  `[INTEROP-SPI-ATTACH-1]` teardown escalation) — serialized under the target
  tree's **Single-Execution Permit** without submitting to any **Backing
  Executor**: if the target tree's permit is currently held by any active
  **Permit Holder**, teardown (both in-flight Backing Executor drain and any
  Companion Attachment close) hands off to run under that permit immediately
  after that Permit Holder exits (normally or exceptionally) and before it
  releases the permit (completing asynchronously at that Permit Holder exit
  boundary to avoid cross-tree blocking while preserving
  `[INTEROP-SPI-PAIRED-1]` and `[INTEROP-SPI-ATTACH-1]` *happens-before*);
  otherwise teardown completes synchronously before the rejected call throws.

### `[INTEROP-SPI-DISCOVERY-1]` Pure Out-of-Scope Ambient Execution Tree Discovery

Strands separates **server-framework context binding** from **out-of-Scope
read-only discovery** so portable adapters can rejoin an active request tree
without coupling the core SPI to any specific server or RPC framework:

* **Framework-Owned Binding (No Core Write Hook)**: Strands does not define a
  request-binding write hook in the core SPI. A host server framework starts a
  standard Execution Tree (`[CORE-SCOPE-6]`), binds its **Captured Execution
  Tree Handle** (`[INTEROP-SPI-TOPLEVEL-1]`) into its native platform/request
  context, and exposes it read-only through its **Environment**'s optional
  out-of-Scope ambient Execution Tree lookup hook (a companion-specification
  **Active Hook** obeying `[ENV-HOOK-1]`, `[ENV-DEFAULT-1]`, and
  `[ENV-DEFAULT-2]`, with one narrow `[ENV-HOOK-1]` re-entrancy exemption: the
  lookup hook may forward acyclically to an explicit delegate Environment's
  ambient lookup, while Default-Environment ambient lookup and all other Strands
  re-entry remain forbidden).
* **Pure Out-of-Scope Lookup**: Supplying null for an explicit Environment is
  synchronously rejected **before** checking Scope state ([`core.md`](core.md)
  §1.4), and invoking ambient Execution Tree lookup while inside **any**
  current Scope (*Open* or *Shutting Down*) is synchronously rejected **before**
  consulting an explicit Environment or (when no Environment is supplied)
  triggering `[ENV-DEFAULT-2]` Default Environment resolution. Outside any
  current Scope, an adapter queries
  the explicit Environment if provided or `[ENV-DEFAULT-1]`'s Default
  Environment otherwise, receiving an optional **Captured Execution Tree
  Handle** (absent if no Ambient Execution Tree is bound; any `[ENV-DEFAULT-2]`
  Default Environment resolution failure or lookup hook exception propagates
  synchronously to the caller).
* **Explicit Call-Site Shutdown & Fallback Policy**: Because discovery is pure,
  the calling adapter explicitly owns what to do when ambient lookup is empty or
  when launching an **Independent Top-Level Scope** (`[INTEROP-SPI-TOPLEVEL-1]`)
  returns **Conditional Submission Refusal** (for example: refuse the
  submission, return an already-cancelled handle, or start a new standalone
  Execution Tree via `[CORE-SCOPE-6]`).
