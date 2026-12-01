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

* Multi-Strand Composition (`composition.md`, `[COMP-*]`)
* Environment, Logical Context & Observability (`environment.md`, `[ENV-*]`)
* Cross-Runtime Interoperability SPI (`interop-spi.md`, `[INTEROP-SPI-*]`)
* Streaming & Gatherers (`streams.md`, `[STREAM-*]`)
* Testing (`testing.md`, `[TEST-RULE-*]`)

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
| **Custom Virtual-Thread Scheduler** | Host-JVM capability to bind a `Thread.Builder.OfVirtual` to a custom `java.util.concurrent.Executor` scheduler rather than the default carrier pool (`[CORE-EXEC-1]`). Standard OpenJDK (JDK 25–28) does not yet expose a public API for this; Strands relies on reflective access to `java.lang.ThreadBuilders$VirtualThreadBuilder(Executor)` (requiring `--add-opens java.base/java.lang=...`) until a public OpenJDK pluggable-scheduler API ships. |
| **Suspension Point** | Any virtual-thread unmount point — blocking waits (thread joins, lock or monitor waits, or non-pinning I/O) or explicit cooperative yields — where the JVM unmounts a non-pinned Virtual Thread from its carrier thread. *(CPU-intensive code without unmount points and carrier-pinning native foreign-function or class-initialization frames do not unmount and are not Suspension Points.)* |
| **`InterruptedException`** | Java's standard cooperative thread-interruption exception (`java.lang.InterruptedException`) raised by `Thread.interrupt()` during waiter interruption (`[CORE-FAIL-2]`) or blocking unwinding (`[CORE-FAIL-4]`). |

### 1.2 Strands Concepts

| Strands Concept | Normative Definition |
| :--- | :--- |
| **Execution Tree** | An isolated concurrency domain governed by one **Single-Execution Permit** and one immutable **Environment** (`environment.md`), hosting a root **Top-Level Scope** (`[CORE-SCOPE-6]`; see `interop-spi.md` for SPI multi-root trees and permit-sharing callback turns). |
| **Single-Execution Permit** & **Permit Holder** | The mutual-exclusion token of an Execution Tree. Every **Permit Holder** (**Managed Execution**, plus permit-sharing callback turns in `interop-spi.md`) must hold its tree's permit to execute instructions; reaching a **Suspension Point** yields the permit to another runnable Permit Holder. |
| **Managed Execution** | Code run by Strands on a **Virtual Thread** governed by an Execution Tree's **Single-Execution Permit**, **Scope** lifetime, and **Environment** (`[CORE-EXEC-6]`). |
| **Outcome-Less Managed Execution** | **Managed Execution** running on a **Scope**-owned **Virtual Thread** without an associated **Strand** **Outcome** or **External Completion Handle** (such as deferred continuation slices in `interop-spi.md`), whose escaping exceptions escalate via `[CORE-FAIL-4]` #3 (**Unhandled Continuation Slice Failure**). |
| **External Execution** | Asynchronous work running outside Strands's permit, Suspension Points, and **Logical Context** (`environment.md`); when bridged (`[CORE-STRAND-3]`), a **Strand** tracks its **Outcome** and forwards cancellation. |
| **Scope** | A structured concurrency unit that owns child Scopes, Strands, and Managed Execution so no owned child outlives it (`[CORE-SCOPE-2]`, `[CORE-SCOPE-4]`). |
| **Top-Level Scope** & **Child Scope** | A **Top-Level Scope** (`[CORE-SCOPE-7]`) roots an independent Scope hierarchy on an Execution Tree. A **Child Scope** nests inside an ancestor Scope — either an explicit (lexical) Child Scope executing synchronously on the calling Virtual Thread (`[CORE-SCOPE-5]`) or an implicit Child Scope opened for a Managed Execution Strand on its Virtual Thread (`[CORE-STRAND-2]`). A **Descendant Scope** is any Child Scope nested directly or transitively inside an ancestor Scope. |
| **External Completion Handle** | The thread-safe handle returned outside a Scope when starting a **Top-Level Scope** (`[CORE-SCOPE-7]`) or bridged child Strand (`[INTEROP-SPI-SCOPE-1]`), exposing asynchronous completion, non-joining cooperative cancellation, and unbounded or bounded interruptible termination joins. |
| **Owning Scope** | The Scope to which a Strand is permanently bound at creation (`[CORE-SCOPE-1]`), fixing its maximum lifetime and visibility. |
| **Strand** | A multi-reader handle in an **Owning Scope** tracking an asynchronous **Outcome**, an **Outcome Delivered** status, and a **Scope-Exit Policy** — backed by **Managed Execution** running in an implicit **Child Scope** (`[CORE-STRAND-2]`), **External Execution** (`[CORE-STRAND-3]`), or pure-coordination Strands defined by companion specifications. |
| **Terminal** | A Strand is **Terminal** once any associated **Managed Execution** Virtual Thread, implicit **Child Scope** close, and cleanup (or synchronous upstream cancellation forwarding for bridged **External Execution** per `[CORE-STRAND-3]`) have finished and its final state and **Outcome** are permanently fixed (`[CORE-STRAND-1]`, `[CORE-EXEC-3]`). |
| **Outcome** | A Strand's memoized binary result (`[CORE-STRAND-1]`, `[CORE-FAIL-3]`): **Succeeded** (carrying a value, which may be null or void) or **Failed** (carrying an unwrapped failure cause per `[CORE-FAIL-1]`, telescoping into general *Failed* plus three specialized Strands-initiated stop states: *Cancelled*, *Timed Out*, and *Scope Shutdown*). |
| **Core Early-Termination Failures** | The three concurrency-control failure categories synthesized by Strands **Early-Termination Initiation** (`[CORE-STRAND-1]`): **Cancellation Failure**, **Timeout Failure**, and **Scope Shutdown Failure** (applying uniformly to any Scope shutting down — Child or Top-Level) — explicitly excluding domain or I/O exceptions. These three categories and JVM **`InterruptedException`** (§1.1) must be **mutually distinct** (never conflated into a shared subtype hierarchy) so callers and observers can unambiguously distinguish waiter interruption, task failure, explicit cancellation, Strands deadlines, and Scope Shutdown; exact JVM exception bindings are specified in [`api-design.md`](../api-design.md). |
| **Outcome Delivered** & **Scope-Exit Policy** | A Strand's Outcome becomes **Delivered** once received by a caller via **Outcome Access** (**Await**, **Deadline Await**, present **Observe**, present **Deadline Observe**, or consumed by companion-specification multi-Strand coordination). A Strand's monotonic **Scope-Exit Policy** (`[CORE-SCOPE-3]`: **`Unassigned`** default, **`Await and Report`**, or **`Cancel and Discard`**) governs automatic normal-exit actions while **Undelivered** and `[CORE-SCOPE-4]` Post-Barrier Outcome Disposition. |
| **Deadline** & **Observation Window** | Non-negative durations relative to operation entry: a **Deadline** (`[CORE-STRAND-4]`, `[CORE-STRAND-6]`) bounds the wait before triggering an early-terminating timeout via **Deadline Observe** or **Deadline Await**; an **Observation Window** (`[CORE-STRAND-6]`) bounds a non-mutating **Observe** check. |
| **Environment**, **Logical Context** & **Unhandled Exception Handler** | Per-tree configuration supplying ambient **Logical Context** propagation, **Lifecycle Observer**, optional **Unhandled Exception Handler**, and interop hooks (`environment.md`). |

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
  state. *(Non-throwing shutdown refusals in `interop-spi.md`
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

### `[CORE-EXEC-3]` Sequential Memory Visibility (Happens-Before Model)

An Execution Tree establishes five *happens-before* relationships:

1. **Scope Entry**: Actions on the initiating thread prior to opening a Scope
   *happen-before* the first action inside that Scope.
2. **Scope Exit**: All actions inside a Scope (its primary body and owned
   children) prior to Scope termination *happen-before* any action observing or
   continuing past that Scope's exit (including completion of a **termination
   join** or **joining cancellation** on an External Completion Handle that
   observes *Terminated* per `[CORE-SCOPE-7]`), with one boundary case:
   * *Non-Joining External Completion Handle Cancellation (`[CORE-SCOPE-7]`)*:
     Non-joining direct cancellation resolves the handle immediately before the
     Top-Level Scope finishes Scope Shutdown and Exit Join (`[CORE-SCOPE-4]`)
     and reaches *Terminated*.
3. **Execution Entry**: Actions on the initiating thread prior to starting
   Managed Execution *happen-before* the first action on its Virtual Thread.
   *(External Execution start visibility is governed externally prior to
   bridging.)*
4. **Strand Termination**: All actions by Managed Execution prior to a Strand
   becoming **Terminal** (including cleanup), as well as creation actions prior
   to returning an **Immediate-Terminal** Strand, *happen-before* any caller
   receives its Outcome via **Outcome Access** or observes its **Terminal**
   state (`[CORE-STRAND-1]`). *(For bridged **External Execution** per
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
   install, the user body, and any Scope body are skipped, any per-execution
   captured **Logical Context** is released per `[ENV-CTX-1]` #2, and the
   envelope proceeds directly to stage 5 (**Finalize**).
2. **Logical Context Install**: Installs the captured **Logical Context** (or
   **Logical Context Snapshot**) per `[ENV-CTX-1]` #2. If install throws, user
   code does not run and the failure routes identically to user code throwing
   before its first statement.
3. **Body & Scope Drain**: Runs the user body (inside its Top-Level Scope per
   `[CORE-SCOPE-7]`, its implicit Child Scope per `[CORE-STRAND-2]`, or the
   current Scope for **Outcome-Less Managed Execution**) and completes any
   associated Scope close and Post-Barrier Outcome Disposition (`[CORE-SCOPE-4]`
   Part 1 and Part 2).
4. **Unconditional Logical Context Restore**: Restores installed **Logical
   Context** per `[ENV-CTX-1]` #3 after stage 3 completes and **before** stage 5
   (**Finalize**).
5. **Finalize**: Commits final termination — transitioning a Strand to
   **Terminal** (`[CORE-STRAND-1]`, `[CORE-STRAND-2]`), transitioning a
   Top-Level Scope to *Terminated* and resolving its External Completion Handle
   (`[CORE-SCOPE-7]`), or completing **Outcome-Less Managed Execution** —
   emitting final `[ENV-OBS-1]` milestones and establishing `[CORE-EXEC-3]` #2 /
   #4 *happens-before* visibility.

