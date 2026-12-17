# Strands Core Specification

This document is the normative semantic specification (`[CORE-*]`) for
**Strands**, a structured concurrency model for JVM Virtual Threads in which
each isolated **Execution Tree** serializes concurrent execution under a single
permit. Concrete Java signatures are documented in [`api-design.md`](../api-design.md),
illustrative non-normative Java examples in [`spec-api-examples/core.md`](../spec-api-examples/core.md),
design rationale and Kotlin Coroutines comparisons in
`design-decisions.md`, internal runtime mechanics in
`architecture.md`, and companion specifications in the
[Specification Index](index.md):

* [Multi-Strand Composition](composition.md) (`[COMP-*]`)
* [Environment, Logical Context & Observability](environment.md) (`[ENV-*]`)
* [Cross-Runtime Interoperability SPI](interop-spi.md) (`[INTEROP-SPI-*]`)
* [Streaming & Gatherers](streams.md) (`[STREAM-*]`)
* [Testing](testing.md) (`[TEST-RULE-*]`)

---

## Guiding Principles *(Non-Normative)*

The following principles guide semantic trade-offs across the Strands
specifications:

1. **Consistency, Predictability & Fail-Fast Safety**: Prefer uniform,
   non-surprising rules over special cases, guarantee structured containment
   with no leaked work, and surface misconfiguration or failure loudly rather
   than degrading silently.
2. **Expressiveness for Real-World Async Workloads**: Provide clean, composable
   semantic primitives for practical concurrency patterns (structured
   fan-out/fan-in, hedging, backpressured streaming, and cross-runtime interop)
   that enable ergonomic language APIs.
3. **Alignment With Kotlin Coroutines Where Appropriate**: Align with Kotlin
   Coroutines concepts where they fit Strands's uncolored Virtual Thread model
   and do not conflict with better safety or ergonomic choices (such as
   explicit-await failure propagation over eager scope cancellation), with
   detailed rationale and cross-framework comparisons kept in accompanying
   design documentation.
4. **Semantic Conservation Across Specifications**: Higher-level facilities and
   ecosystem adapters are defined semantically on top of Core, Environment, and
   Interop SPI invariants — without introducing parallel Strand states,
   weakening Scope or **Outcome Delivered** contracts, or patching one-off
   exceptions into core rules. When a higher-level facility genuinely requires a
   capability, it is consciously generalized once in the foundational
   specifications.

---

## 1. Conceptual Model & Terminology

### 1.1 JVM Platform Concepts

Strands builds on four JVM platform primitives (`[CORE-EXEC-1]`,
`[CORE-FAIL-2]`):

| JVM Concept | Definition |
| :--- | :--- |
| **Virtual Thread** | A lightweight JVM thread executing sequential code that can bind to a **Custom Virtual-Thread Scheduler** rather than holding an OS carrier thread while suspended. |
| **Custom Virtual-Thread Scheduler** | Host-JVM capability to bind a `Thread.Builder.OfVirtual` to a custom `java.util.concurrent.Executor` scheduler rather than the default carrier pool (`[CORE-EXEC-1]`). *(Non-normative portability note: standard OpenJDK currently requires `--add-opens java.base/java.lang=...` until a public pluggable-scheduler API ships; see `architecture.md` for reflective vs. native binding mechanics.)* |
| **Suspension Point** | Any virtual-thread unmount point — blocking waits (thread joins, lock or monitor waits, or non-pinning I/O) or explicit cooperative yields — where the JVM unmounts a non-pinned Virtual Thread from its carrier thread. *(CPU-intensive code without unmount points and carrier-pinning native foreign-function or class-initialization frames do not unmount and are not Suspension Points.)* |
| **`InterruptedException`** | Java's standard cooperative thread-interruption exception (`java.lang.InterruptedException`) raised by `Thread.interrupt()` during waiter interruption (`[CORE-FAIL-2]`) or blocking unwinding (`[CORE-FAIL-4]`). |

### 1.2 Strands Concepts

| Strands Concept | Normative Definition |
| :--- | :--- |
| **Execution Tree** | An isolated concurrency domain governed by one **Single-Execution Permit** and one immutable **Environment** ([`environment.md`](environment.md)), hosting a root **Top-Level Scope** (`[CORE-SCOPE-6]`; see [`interop-spi.md`](interop-spi.md) for SPI multi-root trees and permit-sharing callback turns). |
| **Single-Execution Permit** & **Permit Holder** | The mutual-exclusion token of an Execution Tree. Every **Permit Holder** (**Managed Execution**, plus permit-sharing callback turns in [`interop-spi.md`](interop-spi.md)) must hold its tree's permit to execute instructions; reaching a **Suspension Point** yields the permit to another runnable Permit Holder. |
| **Managed Execution** | Code run by Strands on a **Virtual Thread** governed by an Execution Tree's **Single-Execution Permit**, **Scope** lifetime, and **Environment** (`[CORE-EXEC-6]`). |
| **Outcome-Less Managed Execution** | **Managed Execution** running on a **Scope**-owned **Virtual Thread** without an associated **Strand** **Outcome** or **External Completion Handle** (such as deferred continuation slices in [`interop-spi.md`](interop-spi.md)), whose escaping exceptions escalate via `[CORE-FAIL-4]` #3 (**Unhandled Continuation Slice Failure**). |
| **External Execution** | Asynchronous work running outside Strands's permit, Suspension Points, and **Logical Context** ([`environment.md`](environment.md)); when bridged (`[CORE-STRAND-3]`), a **Strand** tracks its **Outcome** and forwards cancellation. |
| **Scope** | A structured concurrency unit that owns child Scopes, Strands, and Managed Execution so no owned child outlives it (`[CORE-SCOPE-2]`, `[CORE-SCOPE-4]`). |
| **Top-Level Scope** & **Child Scope** | A **Top-Level Scope** (`[CORE-SCOPE-7]`) roots an independent Scope hierarchy on an Execution Tree. A **Child Scope** nests inside an ancestor Scope — either an explicit (lexical) Child Scope executing synchronously on the calling Virtual Thread (`[CORE-SCOPE-5]`) or an implicit Child Scope opened for a Managed Execution Strand on its Virtual Thread (`[CORE-STRAND-2]`). A **Descendant Scope** is any Child Scope nested directly or transitively inside an ancestor Scope. |
| **External Completion Handle** | The thread-safe handle returned when starting a **Top-Level Scope** (`[CORE-SCOPE-7]`) or bridged child Strand (`[INTEROP-SPI-SCOPE-1]`), exposing completion, cooperative cancellation, and *Terminated* observation. |
| **Owning Scope** | The Scope to which a Strand is permanently bound at creation (`[CORE-SCOPE-1]`), fixing its maximum lifetime and visibility. |
| **Strand** | A multi-reader handle in an **Owning Scope** tracking an asynchronous **Outcome**, an **Outcome Delivered** status, and a **Scope-Exit Policy** — backed by **Managed Execution** running in an implicit **Child Scope** (`[CORE-STRAND-2]`), **External Execution** (`[CORE-STRAND-3]`), or pure-coordination Strands (`[CORE-STRAND-5]` and companion specifications). |
| **Terminal** | A Strand is **Terminal** once any associated **Managed Execution** Virtual Thread, implicit **Child Scope** close, and cleanup (or synchronous upstream cancellation forwarding for bridged **External Execution** per `[CORE-STRAND-3]`) have finished and its final state and **Outcome** are permanently fixed (`[CORE-STRAND-1]`, `[CORE-EXEC-3]`). |
| **Outcome** | A Strand's memoized binary result (`[CORE-STRAND-1]`, `[CORE-FAIL-3]`): **Succeeded** (carrying a value, which may be null or void) or **Failed** (carrying an unwrapped failure cause per `[CORE-FAIL-1]`, telescoping into general *Failed* plus three specialized Strands-initiated stop states: *Cancelled*, *Timed Out*, and *Scope Shutdown*). |
| **Core Early-Termination Failures** | The three concurrency-control failure categories synthesized by Strands **Early-Termination Initiation** (`[CORE-STRAND-1]`): **Cancellation Failure**, **Timeout Failure**, and **Scope Shutdown Failure** (applying uniformly to any Scope shutting down — Child or Top-Level) — explicitly excluding domain or I/O exceptions. These three categories and JVM **`InterruptedException`** (§1.1) must be **mutually distinct** (never conflated into a shared subtype hierarchy) so callers and observers can unambiguously distinguish waiter interruption, task failure, explicit cancellation, Strands deadlines, and Scope Shutdown; exact JVM exception bindings are specified in [`api-design.md`](../api-design.md). |
| **Outcome Delivered** & **Scope-Exit Policy** | A Strand's Outcome becomes **Delivered** once received by a caller via **Outcome Access** (**Await**, **Deadline Await**, present **Observe**, present **Deadline Observe**, or consumed by companion-specification multi-Strand coordination). A Strand's monotonic **Scope-Exit Policy** (`[CORE-SCOPE-3]`: **`Unassigned`** default, **`Await and Report`**, or **`Cancel and Discard`**) governs automatic normal-exit actions while **Undelivered** and `[CORE-SCOPE-4]` Post-Barrier Outcome Disposition. |
| **Deadline** & **Observation Window** | Non-negative durations relative to operation entry: a **Deadline** (`[CORE-STRAND-4]`, `[CORE-STRAND-6]`) bounds the wait before triggering an early-terminating timeout via **Deadline Observe** or **Deadline Await**; an **Observation Window** (`[CORE-STRAND-6]`) bounds a non-mutating **Observe** check. |
| **Environment**, **Logical Context** & **Unhandled Exception Handler** | Per-tree configuration supplying ambient **Logical Context** propagation, **Lifecycle Observer**, **Timing Policy**, optional **Unhandled Exception Handler**, optional **Backing Executor**, and interop hooks ([`environment.md`](environment.md)). |

### 1.3 Strand Actions (`Outcome Access`, `Early-Terminating Control Action` & `Scope-Exit Policy`)

Contracts on base concepts apply uniformly unless restricted. Strand operations
carry zero, one, or more of three orthogonal traits (higher-level operations in
companion specifications that compose these traits obey all of them):

* **Outcome Access**: Reads or combines a Strand's memoized **Terminal**
  **Outcome** in either **Propagating** mode (returning the value or throwing
  the wrapped failure) or **Containerized** mode (returning an inspectable
  Outcome container without throwing the Strand's failure), as specified in
  `[CORE-FAIL-3]`. Outcome Access is repeatable (`[CORE-STRAND-1]`),
  downward-scoped (`[CORE-SCOPE-1]`), ordered per `[CORE-EXEC-3]` #4, and marks
  the Strand's Outcome **Delivered** upon receiving it. **Await** operations
  always wait until **Terminal**; **Observe** operations are allowed to return
  an empty indicator before **Terminal**.
* **Early-Terminating Control Action**: Cooperatively stops a **Non-Terminal**
  Strand via `[CORE-STRAND-1]` **Early-Termination Initiation** (entering
  *Cancelling* before its promised specialized stop state; no state change once
  **Terminal**) — applied unconditionally to the target Strand by **Cancel**
  (`[CORE-STRAND-5]`), **Deadline Observe** expiry (`[CORE-STRAND-6]`),
  **Deadline Await** expiry (`[CORE-STRAND-4]`), and companion-specification
  control operations.
* **Scope-Exit Policy**: Monotonically configures automatic normal-exit actions
  for **Undelivered** Strands and `[CORE-SCOPE-4]` Post-Barrier Outcome
  Disposition without eagerly interrupting or failing the Owning Scope during
  its body (`[CORE-SCOPE-3]`). Explicit assignment requires the exact *Open*
  Owning Scope; **Implicit Scope-Exit Opt-Out** unconditionally transitions the
  policy to **`Cancel and Discard`** on every *Cancelled* and *Timed Out*
  initiation.

| Strand Action | Outcome Access | Early-Terminating Control | Scope-Exit Policy | Summary |
| :--- | :---: | :---: | :---: | :--- |
| **Lifecycle State Inspection** (`[CORE-STRAND-1]`) | — | — | — | Passive, unscoped, non-blocking state read; never exposes Outcome or marks Delivered. |
| **Observe** (`[CORE-STRAND-6]`) | Yes | — | — | Non-mutating check of a **Terminal** Outcome (now or up to an **Observation Window**); returns empty if Non-Terminal; marks Delivered when present. |
| **Deadline Observe** (`[CORE-STRAND-6]`) | Yes | Yes | Implicit | Bounded check returning empty on **Deadline** expiry while setting **`Cancel and Discard`** and initiating *Timed Out* (*Cancelling*); marks Delivered only when present. |
| **Await** (`[CORE-STRAND-4]`) | Yes | — | — | Pure unbounded wait for a **Terminal** Outcome; marks Delivered on delivery; detaches on waiter interrupt. |
| **Deadline Await** (`[CORE-STRAND-4]`) | Yes | Yes | Implicit | Waits up to **Deadline** for **Terminal**; on expiry, sets **`Cancel and Discard`**, initiates *Timed Out*, and continues waiting until **Terminal** before delivering the Outcome (marks Delivered). |
| **Cancel** (`[CORE-STRAND-5]`) | — | Yes | Implicit | Thread-safe, unscoped, non-blocking action setting **`Cancel and Discard`** and initiating *Cancelled* (*Cancelling*); never marks Delivered. |
| **Policy Assignment** (`[CORE-SCOPE-3]`) | — | — | Explicit | Explicitly assigns **`Await and Report`** or **`Cancel and Discard`** monotonically within the exact *Open* Owning Scope. |

### 1.4 Normative Conventions

* **Synchronous Rejection**: Stating that an invalid operation *"is rejected"*
  means it fails synchronously by raising an error without mutating Scope,
  Strand, Execution Tree, or Environment state. Passing null for any required
  argument (such as a duration, task body, external handle, or policy) is
  likewise synchronously rejected before inspecting termination or mutating
  state. *(Non-throwing shutdown refusals in [`interop-spi.md`](interop-spi.md)
  specify **Conditional Submission Refusal** explicitly.)*

---

## 2. Execution Model & Single-Execution Permit (`[CORE-EXEC-*]`)

### `[CORE-EXEC-1]` Mutual Exclusion of Managed Execution

Within one Execution Tree, **Permit Holders** are strictly serialized: at most
one Permit Holder in the tree executes instructions at any instant. **External
Execution** runs outside the tree and is not governed by its permit *(requiring
external synchronization if sharing mutable state)*.

* **Fail-Closed Custom Virtual-Thread Scheduling**: Single-execution mutual
  exclusion requires binding a **Custom Virtual-Thread Scheduler** (§1.1) to the
  tree's Virtual Threads. Without host-JVM custom Virtual Thread scheduling,
  initiating an Execution Tree or Managed Execution is rejected rather than
  violating mutual exclusion.
* **Non-Starving Deadlines**: Deadlines (`[CORE-STRAND-4]`, `[CORE-STRAND-6]`)
  must not be starved by compute-bound Managed Execution holding the
  Single-Execution Permit.

> [!NOTE]
> *Non-Normative:* An implementation may offer an explicit, opt-in
> non-conformant parallel deployment override (see `architecture.md`) that
> disables `[CORE-EXEC-1]` mutual exclusion and `[CORE-EXEC-3]` Permit Handoff;
> companion specifications (such as `[ENV-SCHED-1]` custom **Backing
> Executors**) may still reject this override where strict serialization is
> required.

### `[CORE-EXEC-2]` Cooperative Permit Release & Carrier-Pinning Hazards

Whenever **Managed Execution** reaches a **Suspension Point**, its Virtual
Thread unmounts and yields the Execution Tree's Single-Execution Permit so
another runnable Permit Holder in that tree can acquire it and advance; Permit
Holders in the same Execution Tree interleave **only** at Suspension Points.

* **Compute-Bound Execution**: Loops or otherwise CPU-intensive code without
  Suspension Points retain the permit and delay other runnable Permit Holders
  in the tree until the active Virtual Thread reaches a Suspension Point or
  terminates.
* **Carrier-Pinning Hazard**: Blocking while a carrier-pinning frame is on the
  call stack (such as a native foreign-function call frame or a
  class-initialization frame) retains both the OS carrier thread and the
  Single-Execution Permit for the entire wait, stalling all other Permit Holders
  in the Execution Tree. Depending on the blocking operation and target, waiting
  under a carrier-pinning frame on uncompleted work in the *same* Execution Tree
  **may self-deadlock** the tree (and **will permanently self-deadlock** on an
  uninterruptible **Scope** exit join waiting on uncompleted Managed Execution).
* **Host Exception Synchronization Boundary**: Strands's own non-blocking state,
  policy, and retention operations never synchronize on `Throwable` instances;
  however, failure normalization and suppression (`[CORE-FAIL-1]` #2,
  `[CORE-FAIL-4]` #1) inherit the host JVM's synchronization on `Throwable`
  cause and suppressed lists, so holding an external monitor on a shared
  `Throwable` undergoing normalization or suppression may act as a standard
  monitor-wait **Suspension Point**.

### `[CORE-EXEC-3]` Sequential Memory Visibility (Happens-Before Model)

An Execution Tree establishes five *happens-before* relationships:

1. **Scope Entry**: Actions on the initiating thread prior to opening a Scope
   *happen-before* the first action inside that Scope.
2. **Scope Exit**: All actions inside a Scope (its primary body and owned
   children, subject to item 4's non-joining upstream cancellation caveat for
   bridged **External Execution**) prior to Scope termination *happen-before*
   any action observing or continuing past that Scope's exit (including any
   `[CORE-SCOPE-7]` External Completion Handle operation or listener that
   observes *Terminated*), with one boundary case:
   * *Non-Joining External Completion Handle Cancellation (`[CORE-SCOPE-7]`)*:
     Non-joining direct cancellation resolves the handle immediately before the
     Top-Level Scope finishes Scope Shutdown and Exit Join (`[CORE-SCOPE-4]`)
     and reaches *Terminated*.
3. **Execution Entry**: Actions on the initiating thread prior to starting
   **Managed Execution** or enqueuing a **Permit-Sharing Callback Turn**
   ([`interop-spi.md`](interop-spi.md)) *happen-before* the first action of that
   execution. *(External Execution start visibility is governed externally prior
   to bridging.)*
4. **Strand Termination**: All actions by Managed Execution or pure-coordination
   completion prior to a Strand becoming **Terminal** (including cleanup and
   Outcome publication), as well as creation actions prior to returning an
   **Immediate-Terminal** Strand, *happen-before* any caller receives its
   Outcome via **Outcome Access** or observes its **Terminal** state
   (`[CORE-STRAND-1]`). *(For bridged **External Execution** per
   `[CORE-STRAND-3]`, post-**Terminal** memory visibility of external state
   holds only when the External Execution resolved prior to non-joining upstream
   cancellation.)*
5. **Permit Handoff**: Every action by a Permit Holder while holding an
   Execution Tree's Single-Execution Permit prior to yielding or releasing it
   *happens-before* every action by any Permit Holder after subsequently
   acquiring that tree's permit.

### `[CORE-EXEC-4]` Isolation Across Independent Execution Trees

Separate Execution Trees — including one initiated inside a current Scope —
possess distinct Single-Execution Permits and execute in parallel. Mutable state
shared across Execution Trees requires external synchronization.

### `[CORE-EXEC-5]` Non-Deterministic Execution Ordering

Within an Execution Tree, the Single-Execution Permit guarantees *mutual
exclusion* (`[CORE-EXEC-1]`) and *memory visibility* (`[CORE-EXEC-3]`), **not**
deterministic scheduling order: runnable readiness and continuation wakeup order
are delegated to the JVM. Deterministic ordering exists only sequentially within
one execution flow or across explicit `[CORE-EXEC-3]` boundaries (**Terminal**
**Outcome Access** and **Scope** exit joins).

### `[CORE-EXEC-6]` Managed Execution Virtual Thread Envelope

Every newly started Virtual Thread executing user-supplied **Managed Execution**
— a Managed Execution **Strand** (`[CORE-STRAND-2]`), a **Top-Level Scope**
(`[CORE-SCOPE-7]`), or **Outcome-Less Managed Execution** — runs one uniform
five-stage envelope under the Execution Tree's Single-Execution Permit
(`[CORE-EXEC-1]`):

1. **First Permit Turn Pre-Cancellation Check**: When the Virtual Thread first
   acquires the permit, if its execution was already cancelled/stopped prior to
   starting or its Virtual Thread is already interrupted, **Logical Context**
   install, the user body, and any Scope body are skipped, any **direct**
   per-execution captured **Logical Context** (never Snapshot-derived bindings)
   is released per `[ENV-CTX-1]` #2, and the envelope proceeds directly to stage
   5 (**Finalize**).
2. **Logical Context Install**: Installs the captured **Logical Context** (or
   **Logical Context Snapshot**) per `[ENV-CTX-1]` #2. If install throws, user
   code and stages 3 and 4 (including Scope entry/close, Stage 4 Restore, and
   **discard/release**) do not run; the envelope proceeds directly to stage 5
   (**Finalize**) with its failure outcome routing identically to user code
   throwing before its first statement (with Top-Level Scopes skipping *Open*
   and `[ENV-OBS-1]` Active Entry per `[CORE-SCOPE-7]` and `[ENV-OBS-1]`).
3. **Body & Scope Drain**: Runs the user body (inside its Top-Level Scope per
   `[CORE-SCOPE-7]`, its implicit Child Scope per `[CORE-STRAND-2]`, or its
   captured Owning Scope for **Outcome-Less Managed Execution** per
   `[INTEROP-SPI-SCOPE-1]`) and completes any associated Scope close and
   Post-Barrier Outcome Disposition (`[CORE-SCOPE-4]` Part 1 and Part 2).
4. **Unconditional Logical Context Restore**: Restores installed **Logical
   Context** per `[ENV-CTX-1]` #3 after stage 3 completes and **before** stage 5
   (**Finalize**).
5. **Finalize**: Commits final termination — transitioning a Strand to
   **Terminal** (`[CORE-STRAND-1]`, `[CORE-STRAND-2]`), transitioning a
   Top-Level Scope to *Terminated* and resolving its External Completion Handle
   (`[CORE-SCOPE-7]`, after `[CORE-SCOPE-6]` #2 tree termination and Companion
   Attachment close for the last active Top-Level Scope), or completing
   **Outcome-Less Managed Execution** — emitting final `[ENV-OBS-1]`
   **Completed** milestones for Scopes and Strands (none for **Outcome-Less
   Managed Execution**) and establishing `[CORE-EXEC-3]` #2 / #4
   *happens-before* visibility. *(A Top-Level Scope's External Completion
   Handle resolution and visible *Terminated* transition may publish atomically
   together immediately after the Virtual Thread exits and releases the permit
   — before notifying completion or termination waiters and listeners — while
   preserving `[CORE-EXEC-3]` #2 *happens-before*.)*

---

## 3. Structured Scope Hierarchy & Lifetime Containment (`[CORE-SCOPE-*]`)

### `[CORE-SCOPE-1]` Current Scope Requirement & Visibility Boundaries

Strands enforces Scope containment and downward-only Outcome visibility:

1. **No Floating Concurrent Work (Recipe vs. Instantiation)**: Every direct
   scope-bound instantiation — opening a Child Scope, creating a Strand, or
   instantiating any other scope-bound facility defined in companion
   specifications — requires a current *Open* Scope on the calling Virtual
   Thread; calling outside a current *Open* Scope is rejected. Stateless,
   reusable configuration recipes defined in companion specifications hold no
   Scope at construction and bind to a current *Open* Scope only upon
   instantiation (creating a live Scope-bound resource or starting evaluation).
2. **Scope-Bounded Strand Operations**: Every Strand is permanently bound to its
   **Owning Scope**:
   * **Downward-Only Outcome Access**: **Outcome Access** is permitted **only**
     when executing in the Strand's Owning Scope or a **Descendant Scope**
     (*Open* or *Shutting Down*); Outcome Access from any other Scope or outside
     a Scope is rejected.
   * **Exact-Owning-Scope Operations**: **Explicit Scope-Exit Policy**
     assignment (`[CORE-SCOPE-3]`) and any companion-specification
     exact-Owning-Scope configuration require the current Scope to equal the
     exact *Open* Owning Scope. (Implicit scope-exit opt-out to **`Cancel and
     Discard`** per `[CORE-SCOPE-3]` follows the triggering operation's
     visibility rules.)
   * **Unscoped Operations**: Only **Cancel** (`[CORE-STRAND-5]`) and
     **Lifecycle State Inspection** (`[CORE-STRAND-1]`) may be called from any
     thread or Scope.

### `[CORE-SCOPE-2]` Total Lifetime Containment & Bounded Retention

A Scope never reaches *Terminated* or exits — normally or exceptionally — until
**all** child Scopes, child Strands, and Managed Execution owned by that Scope
have terminated (including teardown cleanup). No owned Managed Execution or
child Scope outlives its Scope (bridged **External Execution** receives
non-joining upstream cancellation per `[CORE-STRAND-3]`).

* **Bounded Runtime Retention**: Runtime tracking structures must not retain
  strong references to **Terminal** Strands with no remaining Scope-exit
  obligation (**Delivered**, `Await and Report` in *Succeeded* — excluding
  undelivered `[CORE-STRAND-5]` cancellation shields whose target (directly
  or transitively) still has a Scope-exit obligation when the shield settles
  or receives that policy — or `Cancel and Discard` with no **Reportable
  Failure(s)** per `[CORE-FAIL-4]`), or completed Top-Level Scopes beyond what
  is required to satisfy active Scope and Outcome invariants.

### `[CORE-SCOPE-3]` Scope-Exit Policy (Normal-Exit Actions & Outcome Disposition)

Every Strand has a mutable **Scope-Exit Policy** — distinct from its lifecycle
state (`[CORE-STRAND-1]`) — governing both (a) the automatic action its Owning
Scope executes for it on a **normal** Scope exit while **Undelivered** (on an
**exceptional** Scope exit, **Scope Shutdown** interrupts all remaining
Non-Terminal Strands regardless of policy), and (b) whether its **Undelivered**
primary Outcome is reported or discarded at `[CORE-SCOPE-4]` Post-Barrier
Outcome Disposition across **both** normal and exceptional exits:

* **Policy Values & Defaults**:
  1. **`Unassigned`** *(Default)*: Default for general Managed Execution,
     bridged External Execution, and pure-coordination Strands. Defines no
     automatic normal-exit action; if still **Undelivered**, escalates as
     **Undelivered Strand Outcome** on normal Scope exit and reports failures on
     exceptional Scope exit (`[CORE-SCOPE-4]`).
  2. **`Await and Report`**: Default for background tasks launched for automatic
     Scope awaiting. On normal Scope exit, the Owning Scope performs fail-fast
     **Propagating Await** on the Strand; on exceptional Scope exit, **Scope
     Shutdown** interrupts it if Non-Terminal and attaches any reportable
     failure as suppressed (`[CORE-SCOPE-4]`).
  3. **`Cancel and Discard`**: On normal Scope exit (after `Await and Report`
     completes), the Owning Scope performs **Cancel** (`[CORE-STRAND-5]`) on the
     Strand; at `[CORE-SCOPE-4]` Post-Barrier Outcome Disposition (both normal
     and exceptional exits), its primary Outcome is discarded while preserving
     any suppressed unwinding cleanup failures on a specialized stop cause
     (`[CORE-FAIL-4]`).
* **Monotonic Policy Assignment & Transitions**:
  * **Explicit Assignment (`[CORE-SCOPE-1]`)**: Within the exact *Open* Owning
    Scope, callers may explicitly assign **`Await and Report`** or **`Cancel and
    Discard`** on an owned Strand along a strictly monotonic lattice:
    `Unassigned → Await and Report → Cancel and Discard`, or `Unassigned →
    Cancel and Discard` (never returning to `Unassigned` and never flipping back
    from `Cancel and Discard` to `Await and Report`). Repeating the current
    policy is idempotent; assignment returns normally without synchronously
    evaluating Outcome (even if the Strand is already **Terminal**; if already
    **Delivered**, the policy has no effect on exit). Explicit assignment from a
    foreign or Descendant Scope, once the Owning Scope is no longer *Open*, or
    attempting to assign **`Await and Report`** after **`Cancel and Discard`**
    is rejected.
  * **Implicit Scope-Exit Opt-Out**: Every *Cancelled* and *Timed Out*
    **Early-Termination Initiation** (`[CORE-STRAND-1]` — including **Cancel**,
    expiring **Deadline Observe**, expiring **Deadline Await**, and
    companion-specification deadlines) unconditionally transitions the target
    Strand's policy to **`Cancel and Discard`** atomically before or with
    initiation (taking effect if applied before `[CORE-SCOPE-4]` Part 2
    Disposition reads the Strand's policy; harmless no-op once the Owning Scope
    is *Terminated*).
* **Non-Eager Execution**: Under all policies, a Strand failing while the
  primary body runs does **not** interrupt or abort its Owning Scope early;
  automatic exit actions and Post-Barrier Outcome Disposition run strictly at
  `[CORE-SCOPE-4]`.

### `[CORE-SCOPE-4]` Deterministic Scope Close (Exit Barrier & Outcome Disposition)

Every Scope progresses monotonically from *Open* (accepting new work) through
*Shutting Down* (rejecting new work while interrupting and draining children) to
*Terminated* *(except a Top-Level Scope short-circuited before entering *Open*
due to `[CORE-EXEC-6]` #1 pre-cancellation/pre-interruption or #2 Logical
Context install failure, which transitions directly to *Terminated* per
`[CORE-SCOPE-7]`)*.
Once a Scope's primary body finishes (including its cleanup blocks), Scope close
executes in two parts — propagating the **first exception thrown** in execution
order:

#### Part 1 — Policy Actions & Exit Barrier

1. **Normal-Exit Policy Actions** (normal body return only, while *Open*): If
   the primary body exited with an unhandled exception, this stage is skipped
   and that exception is the Scope's exit failure. Otherwise, the Scope remains
   *Open* and executes automatic **`Await and Report`** joins for its
   **Undelivered** owned Strands:
   * **`Await and Report`**: Awaits every **Undelivered** owned Strand with this
     policy until **Terminal** — including any newly assigned while others run —
     marking each awaited Strand's Outcome **Delivered** as it is received and
     **failing fast** on any **Failed** Outcome (breaking ties among Strands
     already **Terminal** in a **Failed** Outcome upon entry in order of
     assignment to `Await and Report` and in completion order otherwise;
     discarding **Succeeded** values; skipping any Strand whose Outcome becomes
     **Delivered** or whose policy transitions to `Cancel and Discard`
     mid-wait). The first **Failed** Outcome
     aborts this stage immediately (wrapped per `[CORE-FAIL-1]` #1) and proceeds
     to **Scope Shutdown** as an exceptional Scope exit. Interruption of the
     Scope's thread during this wait discards the primary body's return value,
     aborts this stage, restores the interrupted condition, and propagates
     wrapped per `[CORE-FAIL-1]` #1 as an exceptional Scope exit.
   * **`Unassigned`**: Performs no automatic action; these Strands remain
     **Undelivered** entering Scope Shutdown and the Exit Barrier.
2. **Scope Shutdown** (all exits; atomic *Open* → *Shutting Down*):
   Transitions the Scope atomically from *Open* to *Shutting Down*, rejecting
   new Child Scopes, Strands, Managed Execution, and explicit **Scope-Exit
   Policy** assignments (`[CORE-SCOPE-3]`). On normal exit (after **`Await and
   Report`** completed without aborting), invokes **Cancel** (`[CORE-STRAND-5]`)
   on every **Undelivered** owned Strand with the **`Cancel and Discard`**
   policy so any still-*Schedulable* or *Running* ones transition to *Cancelled*
   (leaving already-*Cancelling* or **Terminal** Strands in their existing
   promised or final state per `[CORE-STRAND-1]`). Then invokes
   `[CORE-STRAND-1]` **Early-Termination Initiation** (*Scope Shutdown*) on
   every remaining **Non-Terminal** owned Strand (and cooperatively interrupts
   any remaining **Outcome-Less Managed Execution**), regardless of delivery
   status or policy.
3. **Uninterruptible Exit Join** (all exits; Exit Barrier):
   Waits until all owned **Managed Execution** has terminated, every owned
   Strand has reached **Terminal**, and any internal runtime resources are
   reclaimed (`[CORE-SCOPE-2]`); if interrupted during this join, defers the
   interrupt until the join completes and restores its interrupted condition
   before exiting. (Child Scopes — explicit and implicit — enter *Terminated*
   upon completing Part 2 below; Top-Level Scopes enter *Terminated* at stage 5
   of `[CORE-EXEC-6]` after Logical Context restoration.)

#### Part 2 — Post-Barrier Outcome Disposition *(All Owned Strands Terminal)*

Once the Exit Barrier completes, any owned Strand whose Outcome was
**Delivered** requires no further action. For each remaining **Undelivered**
owned Strand, Scope close reads its final **Scope-Exit Policy** once and applies
`[CORE-FAIL-4]` **Reportable Failure(s)** — attaching reportable failures onto
an exiting failure when one exists, and escalating hidden failures to
`[ENV-ERR-1]` otherwise:

* **Exceptional Scope Exit (Suppressed Attachment)**: Whether the failure came
  from the primary body or aborted **Normal-Exit Policy Actions**, attach onto
  the exiting failure per `[CORE-FAIL-4]` #1 (without invoking `[ENV-ERR-1]`)
  the **Reportable Failure(s)** of every remaining **Undelivered** owned Strand
  (for **`Cancel and Discard`**, primary Outcomes are discarded and only
  suppressed unwinding/cancellation cleanup failures on a specialized stop cause
  are reportable).
* **Normal Scope Exit (Hidden-Error Escalation)**: Preserve the normal return
  value, and:
  * **Undelivered Strand Outcome**: If one or more **Undelivered** `Unassigned`
    Strands remain, escalate **one aggregated** undelivered-strand-outcome
    exception (**Undelivered Strand Outcome**) per Scope exit to `[ENV-ERR-1]`
    (`[CORE-FAIL-4]` #3), attaching via `[CORE-FAIL-4]` #1 the **Reportable
    Failure(s)** of those Strands.
  * **Undelivered Cancellation Cleanup Failure**: For each remaining
    **Undelivered** `Cancel and Discard` Strand, its primary Outcome is
    discarded; escalate each **Reportable Failure** (any non-interruption
    unwinding or cancellation cleanup failure suppressed on its stop cause)
    directly to `[ENV-ERR-1]` (`[CORE-FAIL-4]` #3).

### `[CORE-SCOPE-5]` Child Scopes (Inline Nesting & Failure Isolation)

An explicit (lexical) **Child Scope** opened in an *Open* parent Scope belongs
to its parent's **Execution Tree** and **Environment** and executes its body
synchronously on the calling Virtual Thread — preserving thread identity,
reentrant lock ownership, interrupted condition, and active **Logical Context**
without re-capturing ([`environment.md`](environment.md)) — until reaching
*Terminated* (`[CORE-SCOPE-4]`):

* **Non-Suspending Entry & Pre-Interruption**: Entering an explicit Child Scope
  is **not** a **Suspension Point** (`[CORE-EXEC-2]`); suspension occurs only at
  internal Suspension Points, **Normal-Exit Policy Actions**, or **Exit Join**
  (`[CORE-SCOPE-4]`). A pre-interrupted caller enters with its interrupted
  condition preserved, and parent **Scope Shutdown** (`[CORE-SCOPE-4]`)
  interrupts the calling Virtual Thread directly.
* **Failure Propagation**: Escaping exceptions propagate to the caller as-is
  (`[CORE-FAIL-1]` #3).
* **Teardown Isolation**: Child Scope teardown interrupts and joins only its own
  owned children — never ancestor Scopes, Strands owned by ancestor Scopes, or
  the calling Virtual Thread (aside from **Early-Terminating Control Actions**
  invoked by the body or cancellation forwarded by an aggregating
  pure-coordination Strand per `[CORE-STRAND-1]`).

### `[CORE-SCOPE-6]` Execution Tree Lifecycle

Every **Execution Tree** owns an isolated Single-Execution Permit
(`[CORE-EXEC-4]`), resolves its **Environment** per `[ENV-DEFAULT-1]`, starts
in *Active* with its initial **Main Top-Level Scope** (`[CORE-SCOPE-7]`), and
progresses monotonically in two states from *Active* to *Terminated* (additional
**Independent Top-Level Scopes** and permit-sharing callback turns are specified
in [`interop-spi.md`](interop-spi.md)):

1. **True Peer Top-Level Scopes (Shared vs. Isolated State)**: Every Top-Level
   Scope on an Execution Tree (the initial Main Top-Level Scope and any
   Independent Top-Level Scopes) is an independent peer with its own **External
   Completion Handle** (`[CORE-SCOPE-7]`):
   * *Tree-Shared State*: All Top-Level Scopes on the same tree share the tree's
     Single-Execution Permit (`[CORE-EXEC-1..3]`), immutable Environment,
     Lifecycle Observer, timing-sampling decision, and any Companion Attachment
     ([`environment.md`](environment.md), [`interop-spi.md`](interop-spi.md)).
   * *Scope-Isolated Lifecycle*: Each Top-Level Scope is isolated in Scope
     hierarchy, entry Logical Context, `[CORE-SCOPE-1]` visibility,
     `[CORE-SCOPE-3]` Scope-Exit Policy, and `[CORE-SCOPE-4]` close. Each handle
     resolves as soon as its own Top-Level Scope reaches *Terminated*, and
     cancelling or joining a handle (including Main's) affects and awaits
     **only** that Top-Level Scope — no Top-Level Scope awaits, fails, or
     cancels another (whichever caller or framework launches a Top-Level Scope
     owns its handle and cancellation tie-in).
2. **Tree Termination**: An Execution Tree remains *Active* while one or more
   Top-Level Scopes on the tree remain active (accepting any additional
   Top-Level Scopes; see [`interop-spi.md`](interop-spi.md)). Once the last
   active Top-Level Scope enters `[CORE-EXEC-6]` stage 5 (**Finalize**), the
   Execution Tree transitions irreversibly to *Terminated* — refusing new
   Top-Level Scopes and closing any tree-owned Companion Attachment under the
   Single-Execution Permit ([`interop-spi.md`](interop-spi.md)) — **before**
   that last Top-Level Scope commits visible *Terminated* (`[CORE-SCOPE-7]`).

### `[CORE-SCOPE-7]` Top-Level Scopes & External Completion Handles

An *Active* Execution Tree (`[CORE-SCOPE-6]`) hosts one or more peer **Top-Level
Scopes**, each bound to an **External Completion Handle**:

* **Launch & Finalization**:
  * *Launch*: Starting a Top-Level Scope on an *Active* Execution Tree spawns a
    new Virtual Thread running the `[CORE-EXEC-6]` **Managed Execution Virtual
    Thread Envelope** — establishing an independent root Scope hierarchy
    (`[CORE-SCOPE-4]`) with its own initial Logical Context
    ([`environment.md`](environment.md)) — and returns an **External Completion
    Handle**.
  * *Normal & Failure Finalization (`[CORE-EXEC-6]` #5)*: All Top-Level Scope
    completion paths finalize through `[CORE-EXEC-6]` stage 5 (completing
    `[CORE-SCOPE-6]` #2 tree termination and Companion Attachment close for the
    last active Top-Level Scope before visible *Terminated*). After Scope Exit
    Join, Post-Barrier Outcome Disposition, and unconditional Logical Context
    restoration, the Top-Level Scope enters visible *Terminated* and its handle
    resolves atomically together — delivering its return value, or bridging any
    unwrapped escaping failure (`[CORE-FAIL-1]`) into the handle's failure
    delivery mechanism — unless already resolved by direct non-joining
    cancellation.
  * *Pre-Start Cancellation & Pre-Interruption (`[CORE-EXEC-6]` #1)*: If
    cancelled or pre-interrupted before its Virtual Thread's first permit turn,
    stage 1 skips install and body, performs `[CORE-EXEC-6]` #1
    **discard/release**, and enters stage 5 — failing its handle with a
    synthesized **Scope Shutdown Failure** if pre-interrupted without direct
    handle cancellation.
  * *Logical Context Install Failure (`[CORE-EXEC-6]` #2)*: If Logical Context
    install throws, the Top-Level Scope skips *Open* and enters stage 5 —
    failing its handle with the unwrapped install failure, or escalating per
    `[CORE-FAIL-4]` #3 if already resolved by direct external cancellation.
  * *Internal Failure vs. External Cancellation*: An unhandled **Cancellation
    Failure** escaping a Top-Level Scope fails its handle with that cause; the
    handle reports external cancellation **only** when cancellation is requested
    directly on that handle.
* **External Completion Handle Operations**:

| Operation | Argument Validation | Cancels | Completion & Ordering Contract |
| :--- | :--- | :---: | :--- |
| **Non-Joining Cancellation** | — | Yes (unconditional) | Non-blocking and non-suspending: resolves the handle immediately (permanently winning over later *Terminated* resolution; `[CORE-EXEC-3]` #2 boundary case) and cooperatively interrupts the Top-Level Scope regardless of caller hint. |
| **Termination Join** *(unbounded / bounded `>= 0`)* | Rejects null or `< 0` before inspecting termination | — | Returns immediately without suspending or checking caller interruption when already *Terminated* or on a `0`-duration non-mutating check; otherwise waits interruptibly until *Terminated* without cancelling, establishing `[CORE-EXEC-3]` #2 *happens-before* (returns a completion indicator on bounded waits for idempotent retry; clears the caller's interrupted condition on waiter interrupt). |
| **Termination Listener** | Rejects null listener or target (§1.4) | — | Non-blocking and non-suspending registration: runs **once** after *Terminated* (immediately if already *Terminated*), without inheriting Strands-internal or absorbed Virtual Thread interruption state, establishing `[CORE-EXEC-3]` #2 *happens-before* across all paths (normal, failure, direct cancellation unwinding, Stage 1 pre-cancel, Stage 2 install failure) — contrasting with ordinary handle completion listeners, which fire immediately on direct handle cancellation before unwinding finishes while firing at *Terminated* on normal or failure completion. |
| **Joining Cancellation** *(unbounded / bounded `>= 0`)* | Rejects null or `< 0` before cancelling (§1.4) | Yes (unconditional) | Performs **Non-Joining Cancellation** followed by an unbounded or bounded **Termination Join** on that handle's own backed execution (clears the caller's interrupted condition and raises interruption if interrupted while waiting, while cancellation remains in effect). |

* **Unwinding Cleanup & Listener Isolation**:
  * *Post-Cancel Unwinding*: Once a Top-Level Scope handle has been resolved by
    direct external cancellation, any `InterruptedException` while unwinding is
    absorbed (`[CORE-FAIL-4]` #2), whereas any unexpected non-interruption
    unwinding or Logical Context install, restoration, or discard/release
    failure (including non-interruption suppressed failures) escalates to
    `[ENV-ERR-1]` as **Undelivered Cancellation Cleanup Failure**
    (`[CORE-FAIL-4]` #3).
  * *Listener Exception Isolation*: Listener-dispatch exceptions are trapped so
    remaining registered termination listeners still run. Isolation covers
    thrown exceptions only; Strands does not isolate shared global or thread
    state (such as thread-locals or caller-mutated thread interruption status)
    across listeners executing on the same thread (for example, via a direct
    executor).

---

## 4. Strand Lifecycle, Outcome Access & Control (`[CORE-STRAND-*]`)

### `[CORE-STRAND-1]` State Machine, Early-Termination Initiation & Repeatability

Every Strand progresses monotonically to **exactly one** **Terminal** state,
falling into two binary **Outcome** classes (**Succeeded** vs. **Failed**),
where **Failed** telescopes into general *Failed* plus three specialized
Strands-initiated early-stop states for observability and semantics:

| Lifecycle State | Terminal | Binary Outcome | Semantic Meaning |
| :--- | :---: | :--- | :--- |
| **Schedulable** | No | — | Created in its Owning Scope and awaiting execution. |
| **Running** | No | — | Actively in progress (including while suspended) and not yet Cancelling or Terminal. |
| **Cancelling** | No | — | Early-termination initiated on a Non-Terminal Strand; unwinding or forwarding cancellation before entering its promised specialized stop state. |
| **Succeeded** | Yes | **Succeeded** | Completed normally with a result value (which may be null or void). |
| **Failed** | Yes | **Failed** *(general)* | Completed with any unwrapped exception (including user-thrown cancellation, timeout, scope-shutdown, or interruption exceptions, or an externally cancelled bridged execution). |
| **Cancelled** | Yes | **Failed** *(specialized)* | Stopped early by explicit **Cancel** (`[CORE-STRAND-5]`) or `Cancel and Discard` (`[CORE-SCOPE-4]`). |
| **Timed Out** | Yes | **Failed** *(specialized)* | Stopped early by a Strands deadline (**Deadline Observe** `[CORE-STRAND-6]`, **Deadline Await** `[CORE-STRAND-4]`, or companion-specification deadlines). |
| **Scope Shutdown** | Yes | **Failed** *(specialized)* | Stopped early by its Owning Scope's **Scope Shutdown** (`[CORE-SCOPE-4]`) or pre-interrupted before its first permit turn (`[CORE-STRAND-2]`). |

#### Creation Paths, Early-Termination Initiation & Immutability

* Every Strand follows one of two state-transition paths:
  1. **Active Strand Creation**: **Managed Execution** Strands
     (`[CORE-STRAND-2]`) start in *Schedulable* under the Single-Execution
     Permit (`[CORE-EXEC-1]`, `[CORE-EXEC-5]`); bridged **External Execution**
     (`[CORE-STRAND-3]`) and pure-coordination Strands start in either
     *Schedulable* or directly in *Running*. Every Active Strand obeys one
     uniform transition graph:
     * *Schedulable* → *Running* | *Cancelling*
     * *Running* → *Succeeded* | *Failed* | *Cancelling*
     * *Cancelling* → *Cancelled* | *Timed Out* | *Scope Shutdown* *(promised
       specialized stop state)*
  2. **Immediate-Terminal Fast Path (Optional)**: When a Strand's Outcome is
     already fixed at creation without requiring Virtual Thread execution, an
     implementation **may** return an **Immediate-Terminal** Strand directly in
     its **Terminal** state (*Succeeded*, or *Failed* with unwrapped cause per
     `[CORE-FAIL-1]`), satisfying all **Terminal** Strand invariants and
     contributing to **Lifecycle Counts** without emitting **Execution Timing
     Milestones** (`[ENV-OBS-1]`).
* **Early-Termination Initiation**: Initiating an early stop (*Cancelled*,
  *Timed Out*, or *Scope Shutdown*) on a **Non-Terminal** Active Strand
  atomically transitions it into *Cancelling* and locks its promised specialized
  stop state and synthesized non-null **Core Early-Termination Failure** cause
  (first trigger wins atomically; subsequent triggers while *Cancelling* or
  **Terminal** leave state and promised cause unchanged; *Cancelled* and *Timed
  Out* initiations apply `[CORE-SCOPE-3]` **Implicit Scope-Exit Opt-Out**
  atomically before or with initiation), forwards cancellation to any
  downstream execution owned or aggregated by the Strand, and returns without
  waiting for Managed Execution unwinding:
  * **Managed Execution** Strands cooperatively interrupt their Virtual Thread
    and transition from *Cancelling* to their promised **Terminal** state once
    unwinding and cleanup finish (at stage 5 of `[CORE-EXEC-6]` per
    `[CORE-STRAND-2]`, attaching unexpected unwinding failures as suppressed per
    `[CORE-FAIL-4]` #1).
  * **Bridged External Execution** Strands forward cancellation synchronously
    while in *Cancelling* and transition immediately to their promised
    **Terminal** state before initiation returns (`[CORE-STRAND-3]`).
    **Pure-Coordination** Strands either finalize synchronously before
    initiation returns (when starting in *Running*) or unwind asynchronously
    before entering their promised **Terminal** state (when starting in
    *Schedulable*).
* **Multi-Caller Reference Repeatability**: Any number of callers within
  `[CORE-SCOPE-1]` visibility may perform **Outcome Access** repeatedly and
  receive the identical memoized value reference or failure cause *(Strands
  memoizes the reference itself without cloning or resetting mutable or
  single-use values such as streams or iterators)*.
* **Passive Lifecycle State Inspection**: Reading lifecycle state is unscoped,
  thread-safe, non-blocking (reporting *Cancelling* while unwinding and
  **Terminal** only once cleanup finishes per `[CORE-EXEC-3]` #4), and never
  exposes the Outcome or marks it **Delivered**.

### `[CORE-STRAND-2]` Starting Managed Execution Strands

Creating a **Managed Execution** Strand binds the Strand handle to the caller's
*Open* **Owning Scope** (`[CORE-SCOPE-1]`), starts a Virtual Thread running the
`[CORE-EXEC-6]` envelope, and returns the Strand in *Schedulable* while the
caller retains the permit:

* **First Permit Turn (`[CORE-EXEC-6]` #1)**: If the Strand already entered
  *Cancelling* while *Schedulable* or if its Virtual Thread is already
  interrupted before starting (initiating `[CORE-STRAND-1]` *Scope Shutdown*,
  transitioning *Schedulable* → *Cancelling*), stages 2–4 are skipped and stage
  5 transitions the Strand from *Cancelling* to its promised **Terminal** state;
  otherwise it enters *Running*.
* **Implicit Child Scope & Finalization (`[CORE-EXEC-6]` #2–#5)**: While
  *Running*, the Strand executes its body inside an implicit **Child Scope** of
  the Owning Scope — inheriting downward visibility (`[CORE-SCOPE-1]`) while
  confining all child Strands, Child Scopes, and scope-bound facilities created
  inside the body to that implicit Child Scope. Stage 5 commits *Succeeded* or
  *Failed* if the Strand remained *Running* through stages 2–4 (`[CORE-FAIL-1]`,
  `[ENV-CTX-1]`), or its promised **Terminal** stop state if it entered
  *Cancelling* (`[CORE-FAIL-4]`, `[CORE-EXEC-3]` #4).

### `[CORE-STRAND-3]` Bridging External Execution

Bridging **External Execution** binds a Strand to the current *Open* **Owning
Scope** (`[CORE-SCOPE-1]`), resolving to *Succeeded* or *Failed* with unwrapped
cause per `[CORE-STRAND-1]` and `[CORE-FAIL-1]`:

* **Cause Unwrapping**: External execution wrappers with a non-null cause and
  nested failure-propagation wrappers are normalized at the bridge boundary per
  `[CORE-FAIL-1]`. Externally cancelled `Future`s preserve the
  `CancellationException` thrown by `Future.get()` (including its message,
  cause, and suppressed exceptions), synthesizing a blank
  `CancellationException` only if `isCancelled()` is true and `get()` returns
  normally without throwing. Compliant already-done `Future`s (`isDone() ==
  true`) must complete immediately from `get()` without blocking (if `get()`
  checks caller interruption first, it must clear the interrupted condition so a
  single retry completes without looping).
* **Upstream Cancellation Forwarding & Synchronous Finalization**: When an
  early-termination trigger first transitions a **Non-Terminal** bridged Strand
  into *Cancelling* (`[CORE-STRAND-1]` — duplicate or post-**Terminal** triggers
  do not re-forward cancellation or alter state, while **Cancel** (including
  post-**Terminal**) and *Timed Out* while *Cancelling* still apply
  `[CORE-SCOPE-3]` **Implicit Scope-Exit Opt-Out**), the Strand:
  * *Non-Joining Upstream Forwarding*: forwards cooperative interrupting
    cancellation upstream non-joiningly (without waiting for the external
    runtime's own execution or cleanup to finish per `[CORE-EXEC-3]` #4).
  * *Failure Isolation*: catches any exception thrown by upstream cancellation
    forwarding — absorbing `InterruptedException` while restoring the calling
    thread's interrupted condition, and attaching any non-interruption exception
    as suppressed onto the promised stop cause per `[CORE-FAIL-4]` #1 so
    cancellation and **Scope Shutdown** loops never abort.
  * *Synchronous Finalization*: transitions immediately from *Cancelling* to its
    promised **Terminal** state before initiation returns (while any internal
    bridge resources are still cleaned up before the Owning Scope exits per
    `[CORE-SCOPE-2]`).
* **External Boundary**: External Execution runs outside the Single-Execution
  Permit (`[CORE-EXEC-1]`) and receives no retroactive Logical Context
  ([`environment.md`](environment.md)).

### `[CORE-STRAND-4]` Awaiting (`Await` & `Deadline Await`)

Both **Await** (unbounded pure **Outcome Access**) and **Deadline Await**
(bounded **Outcome Access** + **Early-Terminating Control Action** with
non-negative **Deadline** `>= 0`) wait for a **Terminal** Outcome, follow
`[CORE-FAIL-2]` **Blocking Wait Protocol**, deliver the Strand's Outcome in
**Propagating** or **Containerized** mode (`[CORE-FAIL-3]`), and mark the
Outcome **Delivered** upon delivery:

* **Unbounded Await (`Outcome Access` Only)**: Parks at a **Suspension Point**
  (`[CORE-EXEC-2]`) until **Terminal** and delivers the Outcome. Interrupting
  the waiting caller detaches cleanly without mutating the target Strand
  (`[CORE-FAIL-2]`).
* **Deadline Await (`Outcome Access` + `Early-Terminating Control Action`)**:
  Semantically composes **Deadline Observe** (`[CORE-STRAND-6]`) with the
  supplied non-negative **Deadline** (`>= 0`) followed by **Await** if
  **Deadline Observe** returns empty — so if the Deadline expires before
  **Terminal** (including for a `0` Deadline on a Non-Terminal Strand), Strands
  initiates *Timed Out* (`[CORE-STRAND-1]`) and then enters **Await** until
  **Terminal** before delivering the Strand's final Outcome (including any
  unwinding/cancellation cleanup failures suppressed per `[CORE-FAIL-4]` #1).
  Interrupting the waiting caller before the Deadline detaches cleanly without
  mutating the target Strand; interrupting the caller after the Deadline already
  initiated *Timed Out* detaches from the post-timeout **Await** while the
  initiated timeout stands (`[CORE-FAIL-2]`).

### `[CORE-STRAND-5]` Non-Blocking Cancellation & Cancellation Shielding

* **Non-Blocking Cancellation (`Early-Terminating Control Action` Only)**:
  **Cancel** is unscoped (`[CORE-SCOPE-1]`), thread-safe, idempotent, and
  non-blocking: it applies `[CORE-SCOPE-3]` **Implicit Scope-Exit Opt-Out**
  (even if the Strand is already **Terminal** or called outside the Owning
  Scope, without marking Outcome **Delivered**) and invokes `[CORE-STRAND-1]`
  **Early-Termination Initiation** into *Cancelled*, returning without waiting
  for Managed Execution unwinding.
* **Cancellation Shielding**: Creating a cancellation shield for a visible
  target Strand in the current *Open* **Owning Scope** (synchronously rejecting
  null or targets outside `[CORE-SCOPE-1]` downward visibility per §1.4) returns
  a pure-coordination Strand (`[CORE-STRAND-1]`, default policy `Unassigned`)
  that mirrors the target's **Terminal** Outcome (*Succeeded*, or general
  *Failed* with unwrapped cause per `[CORE-FAIL-1]`) and marks the target's
  Outcome **Delivered** strictly when the shield's own mirrored Outcome becomes
  **Delivered**. Initiating early termination (*Cancelled*, *Timed Out*, or
  *Scope Shutdown*) or discarding an undelivered shield affects only the shield
  — leaving the target Strand, its **Scope-Exit Policy**, and its **Outcome
  Delivered** status untouched. Once a shield's **Owning Scope** enters
  *Shutting Down* (`[CORE-SCOPE-4]` Part 1 #2), a **Non-Terminal** shield must
  not mirror subsequent target completions (including same-Scope targets
  stopping ahead of it), so its terminal state is determined solely by
  `[CORE-STRAND-1]` **Early-Termination Initiation**.

### `[CORE-STRAND-6]` Observing (`Observe` & `Deadline Observe`)

Both **Observe** and **Deadline Observe** are **Containerized** **Outcome
Access** (`[CORE-FAIL-3]`) operations allowed to return an empty indicator
before **Terminal**, following `[CORE-FAIL-2]` **Blocking Wait Protocol**:

* **Observe (`Outcome Access` Only, `Observation Window >= 0`)**:
  * **If Terminal**: Returns the **Terminal** Outcome container (uniformly
    supporting **Succeeded** null/void values as well as **Failed** Outcomes)
    and marks the Outcome **Delivered**.
  * **If Non-Terminal**: For a `0` Observation Window, returns an empty
    indicator immediately without suspending; for a positive Observation Window,
    parks up to the window and returns the Outcome container (marking
    **Delivered**) if the Strand becomes **Terminal** before expiry, or returns
    an empty indicator without throwing and without marking **Delivered** if
    still Non-Terminal (including while *Cancelling*).
  * **Zero Lifecycle Side Effects**: An expiring Observation Window or
    interrupted waiter **never** times out, interrupts, cancels, or changes the
    policy of the observed Strand.
* **Deadline Observe (`Outcome Access` + `Early-Terminating Control Action`,
  `Deadline >= 0`)**:
  * **If already Terminal**: Returns the Outcome container immediately without
    suspending or checking caller interruption (`[CORE-FAIL-2]`) and marks the
    Outcome **Delivered**.
  * **If Non-Terminal**: Checks caller interruption (even for a `0` **Deadline**
    per `[CORE-FAIL-2]`) and parks up to the non-negative **Deadline** (for `0`,
    expires immediately without suspending once confirmed non-interrupted).
    Termination vs. Deadline expiry is decided atomically: if the Strand becomes
    visibly **Terminal** before the Deadline fires, returns the Outcome
    container and marks the Outcome **Delivered**; if the Deadline fires while
    still visibly Non-Terminal, invokes `[CORE-STRAND-1]` **Early-Termination
    Initiation** (*Timed Out*), ensures `[CORE-SCOPE-3]` **Implicit Scope-Exit
    Opt-Out** (`Cancel and Discard`) is applied, and returns an empty indicator
    without suspending or waiting for unwinding or pre-terminal finalization and
    without marking the Outcome **Delivered** (even if the target commits
    **Terminal** synchronously during initiation or before the caller resumes).
    An empty return therefore guarantees that the Strand was not yet visibly
    **Terminal** at expiry and that `Cancel and Discard` is set so the caller
    may safely move on; it does not guarantee that the Strand's eventual
    **Terminal** state will be *Timed Out* if *Cancelled*, *Scope Shutdown*, or
    a natural outcome's pre-terminal finalization had already been claimed.
    Interrupting the waiting caller before Deadline expiry detaches cleanly
    without mutating the target Strand or its policy (`[CORE-FAIL-2]`).

---

## 5. Failure Model, Interruption & Outcomes (`[CORE-FAIL-*]`)

### `[CORE-FAIL-1]` Causal Exception Fidelity (No Nested Wrapper Inflation)

Strands distinguishes its **failure-propagation wrapper** (transporting failures
across Strands wrapping boundaries) from **external execution wrappers** (used
by bridged external handles) and prevents wrapper nesting across boundaries:

1. **Single-Layer Wrapping at Strands Wrapping Boundaries**: Wrapping a failure
   at a Strands wrapping boundary — cross-execution failure propagation (such as
   **Propagating** Outcome Access per `[CORE-FAIL-3]` and companion-spec
   cross-execution delivery) or waiter interruption at boundaries that cannot
   raise raw interruption directly (such as `[CORE-SCOPE-4]` **Normal-Exit
   Policy Actions**) — wraps a non-wrapper cause in **exactly one**
   failure-propagation wrapper (reusing an existing one without nesting).
2. **Idempotent Unwrap Normalization**: At every execution-capture,
   handle-delivery, suppression, or escalation boundary — Strand Outcome capture
   (`[CORE-STRAND-1..3]`), suppressed exception attachment (`[CORE-FAIL-4]` #1),
   Top-Level Scope External Completion Handle delivery (`[CORE-SCOPE-7]`), and
   **Unhandled Exception Handler** escalation (`[CORE-FAIL-4]` #3) — Strands
   iteratively and cycle-safely strips outer failure-propagation and external
   execution wrappers with non-null causes, transferring any suppressed
   exceptions carried on a stripped wrapper onto the unwrapped cause via
   `[CORE-FAIL-4]` #1 (deduplicated and cycle-safe) while preserving the
   application exception's own cause chain. *(Failure-propagation wrappers
   therefore surface only on direct synchronous throws at Strands wrapping
   boundaries and enclosing Scope exits per items 1 and 3 — never persisted as
   the top-level cause of a Strand's memoized Outcome, Top-Level External
   Completion Handle, or Unhandled Exception Handler escalation, or as a
   Strands-attached `[CORE-FAIL-4]` #1 suppressed entry; application-attached
   suppressed entries and cause chains on non-wrapper exceptions remain
   untouched.)*
3. **Scope Exit Propagation**: Every Scope propagates its exit failure
   (`[CORE-SCOPE-4]`) as-is — directly thrown exceptions remain unwrapped, while
   failures from **Propagating** Outcome Access or **Normal-Exit Policy
   Actions** carry item 1's single-layer failure-propagation wrapper (normalized
   at the Top-Level Scope External Completion Handle boundary per item 2).

### `[CORE-FAIL-2]` Cooperative Interruption & Blocking Wait Protocol

**Early-Terminating Control Actions** and **Scope Shutdown** signal active work
through cooperative JVM thread interruption:

* **Blocking Wait Protocol**: Every blocking **Outcome Access** operation
  (**Await**, **Deadline Await**, **Observe**, and **Deadline Observe**)
  executes in three steps:
  1. Validate required arguments (§1.4) and non-negative duration bounds
     (`< 0` rejected) before `[CORE-SCOPE-1]` visibility, and all of these
     before inspecting termination.
  2. Non-mutating fast paths (already **Terminal**, or `0`-duration non-mutating
     **Observe**) complete immediately without suspending or checking caller
     interruption. For **Deadline Observe** (and **Deadline Await** composing it
     per `[CORE-STRAND-4]`) with a `0` **Deadline** on a **Non-Terminal**
     Strand, Strands checks caller interruption before initiating *Timed Out*
     (if already interrupted, detaching cleanly per step 3 without mutating the
     target Strand or its policy).
  3. If the calling Virtual Thread enters a suspending wait already interrupted
     or is interrupted while parked, it detaches without mutating the target
     Strand (beyond any Deadline already expired before interruption) or marking
     its Outcome **Delivered**, clears its interrupted condition, and raises
     interruption directly — or restores its interrupted condition when wrapping
     interruption at boundaries that cannot raise raw interruption
     (`[CORE-FAIL-1]` #1).
* **Managed Execution Interruption vs. Normal Return**: Throwing an
  `InterruptedException` from a Strand body restores the Virtual Thread's
  interrupted condition and enters *Failed* with that cause (unless
  *Cancelling*, in which case unwinding follows `[CORE-FAIL-4]` and enters the
  promised **Terminal** stop state per `[CORE-STRAND-1]`). Normal return of a
  Strand body followed by normal completion of its implicit Child Scope
  (`[CORE-STRAND-2]`, `[CORE-SCOPE-4]`) and `[CORE-EXEC-6]` #4 Logical Context
  restoration (`[ENV-CTX-1]` #3) while *Running* transitions to *Succeeded* even
  if the interrupted condition remains set (a set interrupted condition still
  aborts any suspending `[CORE-SCOPE-4]` `Await and Report` wait during implicit
  Child Scope close, failing the Strand).
* **Strand vs. Waiter Interruption**: A non-interrupted caller accessing a
  Strand **Terminal** in *Scope Shutdown* (or *Failed* with an
  `InterruptedException`) receives that Strand's **Failed** Outcome via
  `[CORE-FAIL-3]`, distinct from waiter interruption under the Blocking Wait
  Protocol above.

### `[CORE-FAIL-3]` Propagating vs. Containerized Outcome Access

**Outcome Access** delivers a Strand's memoized binary **Outcome** (ordered per
`[CORE-EXEC-3]` #4) in one of two delivery modes:

* **Propagating Outcome Access**: Directly returns the Strand's **Succeeded**
  value (including null or void), or raises its **Failed** Outcome (*Failed*,
  *Cancelled*, *Timed Out*, or *Scope Shutdown*) wrapped in a single
  failure-propagation wrapper (`[CORE-FAIL-1]`).
* **Containerized Outcome Access**: Wraps the Strand's **Outcome** in an
  inspectable container — a mutually exclusive binary union of **Succeeded**
  (carrying the value, including null or void) and **Failed** (carrying the
  unwrapped failure cause per `[CORE-FAIL-1]`, covering *Failed*, *Cancelled*,
  *Timed Out*, and *Scope Shutdown*) — allowing callers to inspect, transform,
  or recover from the Outcome prior to consumption without throwing the Strand's
  failure on access *(waiter interruption still follows `[CORE-FAIL-2]`)*.

### `[CORE-FAIL-4]` Secondary, Unwinding Cleanup & Hidden Exceptions

Once a Strand becomes **Terminal** (`[CORE-STRAND-1]`), its state and memoized
**Outcome** reference are permanently fixed (the Strand's own execution never
mutates them after **Terminal**, though standard suppressed-exception attachment
may still mutate a re-propagated or rethrown exception instance — for example,
when transferring suppressed exceptions during `[CORE-FAIL-1]` #2 unwrap
normalization). Secondary and unwinding cleanup exceptions are attached *before*
a Strand enters **Terminal** or *before* a failure exits an enclosing Scope
(`[CORE-SCOPE-4]` Post-Barrier Outcome Disposition):

* **Reportable Failure(s) of a Terminal Strand**: Used uniformly by
  `[CORE-SCOPE-4]` Post-Barrier Outcome Disposition for **Undelivered** Strands
  (under `[CORE-SCOPE-3]` monotonic policy and Implicit Scope-Exit Opt-Out,
  *Cancelled* and *Timed Out* occur strictly under `Cancel and Discard`):
  * *Failed* under **`Unassigned`** or **`Await and Report`** → the Strand's
    unwrapped primary cause;
  * *Cancelled*, *Timed Out*, or *Scope Shutdown* (under any policy) → any
    non-interruption unwinding or cancellation cleanup failure(s) suppressed on
    its stop cause (excluding bare *Cancelled*, *Timed Out*, or *Scope Shutdown*
    causes themselves);
  * *Succeeded*, or *Failed* under **`Cancel and Discard`** → none.

Secondary, unwinding, and hidden failures follow three dispositions:

1. **Before Terminal or Enclosing Scope Exit — Attached as Suppressed**:
   Whenever a primary exception or promised stop cause exists (before a Strand
   reaches **Terminal** or before a failure exits an enclosing Scope), any
   additional non-absorbed (item 2) secondary, unwinding, cleanup, rollback, or
   wrapper-transferred failure is normalized per `[CORE-FAIL-1]` #2 and attached
   as a suppressed exception onto that primary exception or stop cause —
   deduplicated by identity (never attaching an exception to itself or repeating
   an already-attached instance) and cycle-safe — preserving the primary
   exception or promised stop state and top-level stop cause. This covers
   *Cancelling* and pre-interrupted unwinding or cleanup failures across stages
   1–4 (including `[CORE-STRAND-3]` upstream cancellation forwarding and
   `[ENV-CTX-1]` context discard/restoration), exceptional Scope exit and
   aggregated **Undelivered Strand Outcome** escalations (`[CORE-SCOPE-4]`),
   wrapper-unwrap suppressed transfer (`[CORE-FAIL-1]` #2), synchronous launch
   rollback, and companion-specification failure aggregation.
2. **While Cancelling — Expected Cooperative Interruption (Absorbed)**: When a
   *Cancelling* Strand, a Top-Level Scope whose own External Completion Handle
   was already resolved by direct external cancellation or pre-interrupted at
   `[CORE-EXEC-6]` #1 (`[CORE-SCOPE-7]`), or an **Outcome-Less Managed
   Execution** interrupted by Scope Shutdown unwinds with an
   `InterruptedException` (directly or after `[CORE-FAIL-1]` #2 unwrap
   normalization), that exception is absorbed (restoring the unwinding Virtual
   Thread's interrupted condition while it is still executing, without leaking
   interruption into post-exit finalization or listener dispatch), while
   suppressed entries carried on it (including any
   transferred during unwrap normalization) are normalized per `[CORE-FAIL-1]`
   #2 and traversed recursively and cycle-safely — absorbing nested
   `InterruptedException`s while routing all non-interruption suppressed
   failures to items 1 and 3.
3. **Hidden Errors Without a Receiver — Escalated to Unhandled Exception
   Handler**: Four escalation categories preserve any **Terminal** Outcome or
   normal Scope return value and escalate unwrapped exceptions (`[CORE-FAIL-1]`
   #2) to the Execution Tree's **Unhandled Exception Handler** (`[ENV-ERR-1]`)
   without bypassing `[CORE-SCOPE-2]` Scope exit joins:
   * **Undelivered Cancellation Cleanup Failure**: Unexpected non-interruption
     unwinding, cancellation-forwarding, or Logical Context install,
     restoration, or discard/release failures with neither an Outcome receiver
     nor an exiting Scope failure to attach to — such as **Undelivered**
     `Cancel and Discard` Strands at normal Scope close (`[CORE-SCOPE-4]`),
     externally cancelled Top-Level Scopes (`[CORE-SCOPE-7]`), and abandoned or
     closed companion-specification scoped resources.
   * **Companion Attachment Close Failure**: Exceptions thrown when closing a
     tree-owned **Companion Attachment** (`[INTEROP-SPI-ATTACH-1]`).
   * **Undelivered Strand Outcome**: Aggregated normal-exit escalation when one
     or more **Undelivered** `Unassigned` Strands remain at `[CORE-SCOPE-4]`
     Post-Barrier Outcome Disposition.
   * **Unhandled Continuation Slice Failure**: All non-absorbed exceptions
     escaping **Outcome-Less Managed Execution** (§1.2, `[INTEROP-SPI-SCOPE-1]`,
     including Stage 2 Logical Context install, Stage 4 restoration, and
     unwinding cleanup failures).

   *(Passive Environment hooks per `[ENV-HOOK-1]` obey Passive Hook Isolation.)*
