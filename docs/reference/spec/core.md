# Strands Core Specification

This document is the normative semantic specification (`[CORE-*]`) for
**Strands**, a structured concurrency model for JVM Virtual Threads in which
each isolated **Execution Tree** serializes concurrent execution under a single
permit. Concrete Java signatures are documented in [`api-design.md`](../api-design.md),
integration assumptions, engineering policy postures, and non-goals in
[`integration-assumptions.md`](../integration-assumptions.md) *(check cited
`IA-*` Expected Behavior and Key Scope Boundaries under §1's Default Scope
Rule before implementing or testing any guarded edge case)*,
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

### 1.1 JVM & JDK Platform Concepts

Strands builds on four JVM and JDK platform primitives (`[CORE-EXEC-1]`,
`[CORE-FAIL-2]`, and
[`integration-assumptions.md`](../integration-assumptions.md)). Across the
normative specifications, host JVM/JDK and external platform types documented
here and in [`integration-assumptions.md`](../integration-assumptions.md) §2
(such as `Future`, `Executor`, `Stream`, `Gatherer`, `Throwable`, and
`InterruptedException`) may be referenced directly when stating observable
host-interoperability semantics, while Strands's own concrete Java API
signatures live exclusively in [`api-design.md`](../api-design.md):

| Platform Concept | Definition |
| :--- | :--- |
| **Virtual Thread** | A lightweight JVM thread executing sequential code that can bind to a **Custom Virtual-Thread Scheduler** rather than holding an OS carrier thread while suspended. |
| **Custom Virtual-Thread Scheduler** | Host-JVM capability to bind a `Thread.Builder.OfVirtual` to a custom `java.util.concurrent.Executor` scheduler rather than the default carrier pool (`[CORE-EXEC-1]`). *(Non-normative portability note: standard OpenJDK currently requires `--add-opens java.base/java.lang=...` until a public pluggable-scheduler API ships; see `architecture.md` for reflective vs. native binding mechanics.)* |
| **Suspension Point** | Any virtual-thread unmount point — blocking waits (e.g., thread joins, sleeps, parks, contended lock or monitor acquisitions, monitor waits, or non-pinning I/O) or explicit cooperative yields — where the JVM unmounts a non-pinned Virtual Thread from its carrier thread. *(CPU-intensive code without unmount points and carrier-pinning native foreign-function or class-initialization frames do not unmount and are not Suspension Points.)* |
| **`InterruptedException`** | Java's standard cooperative thread-interruption exception (`java.lang.InterruptedException`) raised by `Thread.interrupt()` during waiter interruption (`[CORE-FAIL-2]`) or blocking unwinding (`[CORE-FAIL-4]`). |

### 1.2 Strands Concepts

| Strands Concept | Normative Definition |
| :--- | :--- |
| **Execution Tree** | An isolated concurrency domain governed by one **Single-Execution Permit** and one immutable **Environment** ([`environment.md`](environment.md)), hosting a root **Top-Level Scope** (`[CORE-SCOPE-6]`; see [`interop-spi.md`](interop-spi.md) for SPI multi-root trees and permit-sharing callback turns). |
| **Single-Execution Permit** & **Permit Holder** | The mutual-exclusion token of an Execution Tree. Every **Permit Holder** (**Managed Execution**, plus permit-sharing callback turns in [`interop-spi.md`](interop-spi.md)) must hold its tree's permit to execute instructions; reaching a **Suspension Point** yields the permit to another Permit Holder. |
| **Memory-Safe** & **Pure-Block Atomic** | **Memory-Safe** means in-tree state shared across **Permit Holders** has zero parallel data races or torn writes (`[CORE-EXEC-1]`, `[CORE-EXEC-3]`). **Pure-Block Atomic** means a contiguous sequence of user code containing no **Suspension Points** — plus **`Non-Suspending`** Strands operations (§1.4) — executes with zero interleaving from other Permit Holders (`[CORE-EXEC-2]`). |
| **Managed Execution** | Code run by Strands on a **Virtual Thread** governed by an Execution Tree's **Single-Execution Permit**, **Scope** lifetime, and **Environment** (`[CORE-EXEC-6]`; companion specifications may define additional Scope-owned Managed Execution forms such as Raw Continuation Slices in [`interop-spi.md`](interop-spi.md)). |
| **External Execution** | Asynchronous work running outside Strands's permit, Suspension Points, and **Logical Context** ([`environment.md`](environment.md)); when bridged (`[CORE-STRAND-3]`), a **Strand** tracks its **Outcome** and forwards cancellation. |
| **Scope** | A structured concurrency unit that owns child Scopes, Strands, and Managed Execution so no owned child outlives it (`[CORE-SCOPE-2]`, `[CORE-SCOPE-4]`). |
| **Top-Level Scope** & **Child Scope** | A **Top-Level Scope** (`[CORE-SCOPE-7]`) roots an independent Scope hierarchy on an Execution Tree; an Execution Tree launches with an initial **Main Top-Level Scope** (`[CORE-SCOPE-6]`) and may host peer **Independent Top-Level Scopes** ([`interop-spi.md`](interop-spi.md)). A **Child Scope** nests inside an ancestor Scope — either an explicit lexical Child Scope executing synchronously on the calling Virtual Thread (`[CORE-SCOPE-5]`) or an implicit Child Scope opened for a Managed Execution Strand on its Virtual Thread (`[CORE-STRAND-2]`). Top-Level Scopes and explicit lexical Child Scopes are collectively **Explicit Scopes** (distinct from a Managed Execution Strand's implicit Child Scope). A **Descendant Scope** is any Child Scope nested directly or transitively inside an ancestor Scope. |
| **External Completion Handle** | The thread-safe handle returned when starting a **Top-Level Scope** (`[CORE-SCOPE-7]`) or bridged child Strand (`[INTEROP-SPI-SCOPE-1]`), exposing completion, cooperative cancellation, and *Terminated* / **Terminal** observation. |
| **Owning Scope** | The Scope to which a Strand is permanently bound at creation (`[CORE-SCOPE-1]`), fixing its maximum lifetime and visibility. |
| **Strand** | A multi-reader handle in an **Owning Scope** tracking an asynchronous **Outcome**, an **Outcome Delivered** status, and a **Scope-Exit Policy** — backed by **Managed Execution** running in an implicit **Child Scope** (`[CORE-STRAND-2]`), **External Execution** (`[CORE-STRAND-3]`), or **pure-coordination Strands** (Strands with no user body, Logical Context, or implicit Child Scope that coordinate other Strands, such as `[CORE-STRAND-5]` **Cancellation Shields** and [`composition.md`](composition.md) Compositions). |
| **Terminal**, **Non-Terminal** & **Immediate-Terminal** | A Strand is **Terminal** once its associated pre-terminal execution, implicit **Child Scope** close, unwinding, cancellation forwarding, and cleanup have finished and its final state and **Outcome** are permanently fixed (`[CORE-STRAND-1]`, `[CORE-EXEC-3]` #4); prior to that point it is **Non-Terminal** (*Schedulable*, *Running*, or *Cancelling*). An **Immediate-Terminal** Strand is created directly in a **Terminal** state when its Outcome is already fixed without Virtual Thread execution (`[CORE-STRAND-1]`). |
| **Outcome** | A Strand's memoized binary result (`[CORE-STRAND-1]`, `[CORE-FAIL-3]`): **Succeeded** (carrying a value, which may be null or void) or **Failed** (carrying an unwrapped failure cause per `[CORE-FAIL-1]`, telescoping into general *Failed* plus three specialized Strands-initiated stop states: *Cancelled*, *Timed Out*, and *Scope Shutdown*). |
| **Core Early-Termination Failures** | The three concurrency-control failure categories synthesized by Strands **Early-Termination Initiation** (`[CORE-STRAND-1]`): **Cancellation Failure**, **Timeout Failure**, and **Scope Shutdown Failure** (applying uniformly to any Scope shutting down — Child or Top-Level) — explicitly excluding domain or I/O exceptions; exact JVM exception bindings are specified in [`api-design.md`](../api-design.md). |
| **Early-Termination Initiation** & **Outcome Claim** | **Outcome Claim** is the atomic commitment by a **Non-Terminal** Active Strand to natural pre-terminal finalization (`[CORE-STRAND-1]`). **Early-Termination Initiation** competes atomically with Outcome Claim to transition a **Non-Terminal** Strand into *Cancelling*, lock its promised specialized stop state (*Cancelled*, *Timed Out*, or *Scope Shutdown*) and synthesized **Core Early-Termination Failure**, and forward cancellation non-joiningly. |
| **Reportable Failure(s)** & **Absorbable Cancellation Signifier** | **Reportable Failure(s)** are the failures of an **Undelivered** **Terminal** Strand that `[CORE-SCOPE-4]` attaches or escalates: the primary cause of general *Failed* under `Unassigned` or `Await and Report`, or non-absorbed unwinding/cleanup failures suppressed on a specialized stop cause (`[CORE-FAIL-4]`). An **Absorbable Cancellation Signifier** (`InterruptedException`, **Scope Shutdown Failure**, or **Cancellation Failure**) is expected cooperative unwinding noise absorbed while cancelling (`[CORE-FAIL-4]` #2). |
| **Outcome Delivered** & **Scope-Exit Policy** | A Strand's Outcome starts **Undelivered** and becomes **Delivered** once received by a caller via §1.3 **Outcome Access** or companion-specification coordination (`[CORE-STRAND-5]` shields never deliver their target). A Strand's monotonic **Scope-Exit Policy** (`[CORE-SCOPE-3]`: **`Unassigned`** default, **`Await and Report`**, or **`Cancel and Discard`**) governs automatic normal-exit actions while **Undelivered** and `[CORE-SCOPE-4]` Post-Barrier Outcome Disposition. |
| **Abandonment Opt-Out** | The implicit monotonic transition of a Strand's **Scope-Exit Policy** to **`Cancel and Discard`** performed automatically by abandonment operations (**Cancel** and triggered **Deadlines**), opting the Strand out of Owning Scope accounting without requiring explicit policy assignment (`[CORE-SCOPE-3]`). |
| **Scope Close** | Deterministic Scope teardown (`[CORE-SCOPE-4]`) running in either **Normal Scope Exit** (normal body return without active cancellation) or **Exceptional Scope Exit** (unhandled failure or active cancellation). Part 1 runs **Normal-Exit Policy Actions** (normal exit only), **Scope Shutdown** (atomic *Open* → *Shutting Down* transition cancelling remaining children — distinct from the *Scope Shutdown* Strand state), and uninterruptible **Exit Join** (the **Exit Barrier** awaiting all owned children); Part 2 runs **Post-Barrier Outcome Disposition** on remaining **Undelivered** owned Strands. |
| **Deadline** & **Observation Window** | Non-negative durations relative to operation entry (bounds validated per §1.4; companion-specification deadlines may require strictly positive `> 0` durations): a **Deadline** (`[CORE-STRAND-4]`, `[CORE-STRAND-6]`) bounds the wait before triggering an early-terminating timeout via **Deadline Observe** or **Deadline Await**; an **Observation Window** (`[CORE-STRAND-6]`) bounds a non-cancelling **Observe** check. |
| **Environment**, **Logical Context** & **Unhandled Exception Handler** | Immutable per-tree configuration supplying optional **Logical Context** propagation, observability, **Unhandled Exception Handler**, **Backing Executor**, and companion-specification hooks ([`environment.md`](environment.md)). |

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
  Owning Scope; **Cancel** and *Timed Out* initiation apply **Abandonment
  Opt-Out** per `[CORE-SCOPE-3]`.

| Strand Action | Outcome Access | Early-Terminating Control | Scope-Exit Policy | Calling Context & Guarantee Tags (§1.4) | Summary |
| :--- | :---: | :---: | :---: | :--- | :--- |
| **Lifecycle State Inspection** (`[CORE-STRAND-1]`) | — | — | — | `Any-Thread` · `Non-Suspending`, `Interrupt-Tolerant` | Passive, unscoped state read; never exposes Outcome or marks Delivered. |
| **Immediate Observe** (`[CORE-STRAND-6]`) | Yes | — | — | `Strands-Thread` · `Non-Suspending`, `Interrupt-Tolerant` | Non-cancelling immediate check of a **Terminal** Outcome; returns empty if Non-Terminal; marks Delivered when present. |
| **Timed Observe** (`[CORE-STRAND-6]`) | Yes | — | — | `Strands-Thread` | Non-cancelling check up to an **Observation Window**; returns empty if Non-Terminal; marks Delivered when present. |
| **Deadline Observe** (`[CORE-STRAND-6]`) | Yes | Yes | Implicit | `Strands-Thread` | Bounded check returning empty on **Deadline** expiry while setting **`Cancel and Discard`** and initiating *Timed Out* (*Cancelling*); marks Delivered only when present. |
| **Await** (`[CORE-STRAND-4]`) | Yes | — | — | `Strands-Thread` | Pure unbounded wait for a **Terminal** Outcome; marks Delivered on delivery; detaches on waiter interrupt. |
| **Deadline Await** (`[CORE-STRAND-4]`) | Yes | Yes | Implicit | `Strands-Thread` | Waits up to **Deadline** for **Terminal**; on expiry, sets **`Cancel and Discard`**, initiates *Timed Out*, and continues waiting until **Terminal** before delivering the Outcome (marks Delivered). |
| **Cancel** (`[CORE-STRAND-5]`) | — | Yes | Implicit | `Any-Thread` · `Non-Blocking`, `Interrupt-Tolerant` | Thread-safe, unscoped action setting **`Cancel and Discard`** and initiating *Cancelled* (*Cancelling*); never marks Delivered. |
| **Policy Assignment** (`[CORE-SCOPE-3]`) | — | — | Explicit | `Strands-Thread` · `Non-Suspending`, `Interrupt-Tolerant` | Explicitly assigns **`Await and Report`** or **`Cancel and Discard`** monotonically within the exact *Open* Owning Scope. |

Core Scope, Strand, and External Completion Handle operations likewise declare
their Calling Context and positive guarantee tags once here (unmarked operations
may wait, block, or suspend):

* **Pure Current-Context Inspection** (`[CORE-SCOPE-1]` #3): **`Any-Thread`** ·
  **`Non-Suspending`**, **`Interrupt-Tolerant`**.
* **Explicit Child Scope** (`[CORE-SCOPE-5]`): **`Strands-Thread`** *(unmarked —
  executes body inline on the calling Virtual Thread with non-waiting,
  interrupt-tolerant entry)*.
* **Strand & Shield Creation** (`[CORE-STRAND-2]`, `[CORE-STRAND-3]`,
  `[CORE-STRAND-5]`): **`Strands-Thread`** · **`Interrupt-Tolerant`** *(adding
  **`Self-Causal`** whenever creation starts **Managed Execution** per
  `[CORE-STRAND-2]`)*.
* **Pure Read-Only External Completion Handle Inspection** (`[CORE-SCOPE-7]`):
  **`Any-Thread`** · **`Non-Suspending`**, **`Interrupt-Tolerant`**.
* **Execution Tree Launch, Non-Joining Handle Cancellation & Listener
  Registration** (`[CORE-SCOPE-6]`, `[CORE-SCOPE-7]`): **`Any-Thread`** ·
  **`Non-Blocking`**, **`Interrupt-Tolerant`** *(excluding cold
  `[ENV-DEFAULT-2]` bootstrap on Execution Tree launch when no explicit
  Environment is supplied)*.
* **External Completion Handle Waits & Joins** (`[CORE-SCOPE-7]`):
  **`Any-Thread`** *(unmarked — completion/result waits, **Termination Join**,
  and **Joining Cancellation** may block or wait)*.

### 1.4 Normative Conventions, Calling Contexts & Guarantee Tags

* **Synchronous Rejection**: Stating that an invalid operation *"is rejected"*
  means it fails synchronously by raising an error without mutating Scope,
  Strand, Execution Tree, or Environment state. All required argument and
  domain-bound preconditions (such as non-null arguments, numeric/duration
  bounds, non-blank identifiers, and valid collection arguments) are
  synchronously rejected before Environment resolution (`[ENV-DEFAULT-2]`) or
  checking Scope, visibility, Execution Tree lifecycle state, cancellation, or
  termination, and without mutating state. *(Non-throwing shutdown refusals in
  [`interop-spi.md`](interop-spi.md) specify **Conditional Submission
  Refusal** explicitly.)*
* **Synchronous Mutation Visibility**: Every Strand, Scope, and External
  Completion Handle state, **Scope-Exit Policy**, **Outcome Delivered**, or
  handle-resolution mutation commits target-locally and is visible before the
  mutating operation returns (or detaches on post-mutation waiter
  interruption). When an operation also triggers downstream cancellation
  forwarding (`[CORE-STRAND-3]`, `[CORE-STRAND-5]`, `[CORE-STRAND-6]`,
  `[CORE-SCOPE-7]`, `[COMP-RULES-1.2]`), only the **winning** trigger performs
  that downstream forwarding synchronously before returning (or detaching on
  post-mutation waiter interruption).
* **Calling Contexts**: Every Strands operation belongs to one of three calling
  contexts:
  * **`Strands-Thread`**: Requires a Strands Virtual Thread executing inside a
    current **Scope** (`[CORE-SCOPE-1]`, *Open* or *Shutting Down*; rejected
    outside a current Scope). Because Virtual Threads are designed to suspend
    and block, `Strands-Thread` operations omit `Non-Blocking` and tag only
    positive Virtual-Thread guarantees below.
  * **`Any-Thread`**: Safe to call from both external threads (such as RPC event
    loops, platform threads, carrier threads, Permit-Sharing Callback Turns, and
    non-Strands Virtual Threads) and Strands Virtual Threads (inside any current
    Scope).
  * **`External-Thread`**: Requires a thread executing outside any current
    Strands **Scope** (such as platform threads, event loops, non-Strands
    Virtual Threads, or unscoped Permit-Sharing Callback Turns);
    synchronously rejected inside any current Strands Scope (*Open* or *Shutting
    Down*).
* **Positive Guarantee Tags**: Guarantee tags are **per-operation** (uniform
  across all arguments, including zero durations — never argument-sensitive or
  split across entry and exit). Unmarked operations may wait, block, or suspend:
  * **`Non-Blocking`** *(used strictly on **`Any-Thread`**,
    **`External-Thread`**, and `IA-*` external/SPI boundaries)*: Safe to call on
    a platform thread, event loop, carrier thread, or timer thread — returns
    promptly without waiting on asynchronous execution, unwinding, I/O,
    Scope/Strand completion, or backpressure (excluding one-time cold
    `[ENV-DEFAULT-2]` bootstrap where documented). Permits brief internal, SPI,
    or off-tree synchronization and bounded diagnostic logging; does **not**
    imply `Non-Suspending` when called from a Virtual Thread.
  * **`Non-Suspending`** *(strongest isolation; strictly implies
    **Pure-Block Atomic** and **`Non-Blocking`**)*: Never unmounts the calling
    Virtual Thread or yields the Execution Tree's Single-Execution Permit —
    zero blocking locks, zero SPI/external calls, zero waits — so no other
    Permit Holder can interleave during the call. Pure value and configuration
    operations (outside inline caller callbacks) are naturally
    `Non-Suspending`.
  * **`Self-Causal`**: On **`Strands-Thread`** same-tree Managed Execution
    launches, the newly created child begins in *Schedulable* and its body
    *happens-after* the launch method returns; even if an SPI hook or internal
    lock briefly unmounts during launch and allows an earlier Permit Holder to
    run, the newly created child itself cannot begin running before the handle
    is returned.
  * **`Interrupt-Tolerant`**: Neither fails or alters behavior because the
    calling thread is already interrupted nor clears/mutates the calling
    thread's interrupted condition — except where interrupting the calling
    thread is the operation's own requested effect (self-cancellation), or where
    a governing invariant or integration assumption explicitly documents a
    one-time bootstrap or callback-turn interrupt-isolation exemption.

---

## 2. Execution Model & Single-Execution Permit (`[CORE-EXEC-*]`)

### `[CORE-EXEC-1]` Mutual Exclusion of Managed Execution

Within one Execution Tree, **Permit Holders** are strictly serialized: at most
one Permit Holder in the tree executes instructions at any instant, making
in-tree shared state **Memory-Safe** (zero parallel data races or torn writes
across Permit Holders when paired with `[CORE-EXEC-3]` *happens-before*
visibility). **External Execution** runs outside the tree and is not governed by
its permit *(requiring external synchronization if sharing mutable state)*.

* **Fail-Closed Custom Virtual-Thread Scheduling**: Single-execution mutual
  exclusion requires binding a **Custom Virtual-Thread Scheduler** (§1.1) to the
  tree's Virtual Threads. Without host-JVM custom Virtual Thread scheduling,
  initiating an Execution Tree or Managed Execution is rejected rather than
  violating mutual exclusion.
* **Non-Starving Deadlines**: Deadlines (`[CORE-STRAND-4]`, `[CORE-STRAND-6]`)
  must not be starved by compute-bound Managed Execution holding the
  Single-Execution Permit.

> [!NOTE]
> *Non-Normative:* An implementation may offer an opt-in non-conformant unsafe
> parallel deployment override; see
> [`integration-assumptions.md`](../integration-assumptions.md) (`IA-SPI-6`) and
> `architecture.md` for disabled invariants and fail-closed rejections.

### `[CORE-EXEC-2]` Cooperative Permit Release & Carrier-Pinning Hazards

Whenever a **Permit Holder** (including **Managed Execution** and
**Permit-Sharing Callback Turns** per [`interop-spi.md`](interop-spi.md))
reaches a **Suspension Point**, its Virtual Thread unmounts and yields the
Execution Tree's Single-Execution Permit so another Permit Holder in that tree
can acquire it and advance; Permit Holders in the same Execution Tree interleave
**only** at Suspension Points.

* **Compute-Bound Execution**: Loops or otherwise CPU-intensive code without
  Suspension Points retain the permit and delay other Permit Holders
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
* **Pure-Block Atomic Execution & `Non-Suspending` Boundary**: Any contiguous
  sequence of user code without **Suspension Points** (§1.1) — together with
  Strands operations explicitly tagged **`Non-Suspending`** (§1.3–§1.4) —
  executes **Pure-Block Atomic** with zero interleaving from other Permit
  Holders. Operations not tagged **`Non-Suspending`** may unmount at contended
  synchronization (including across host-platform, external, or SPI boundaries
  per [`integration-assumptions.md`](../integration-assumptions.md) §2) and
  allow other Permit Holders to interleave, while still preserving
  **Memory-Safe** (`[CORE-EXEC-1]`, `[CORE-EXEC-3]`) and any explicit §1.4
  positive guarantees.

### `[CORE-EXEC-3]` Sequential Memory Visibility (Happens-Before Model)

An Execution Tree establishes five *happens-before* relationships:

1. **Scope Entry**: Actions on the initiating thread prior to opening a Scope
   *happen-before* the first action inside that Scope.
2. **Scope Exit**: All actions executed as part of a Scope — its primary body,
   owned children (subject to item 4's non-joining upstream cancellation caveat
   for bridged **External Execution**), and `[CORE-EXEC-6]` / `[CORE-SCOPE-4]`
   lifecycle finalization up to visible *Terminated* — *happen-before* any
   action observing or continuing past that Scope's exit (including
   `[CORE-SCOPE-7]` External Completion Handle operations or listeners that
   observe *Terminated*), with one boundary case:
   * *Non-Joining External Completion Handle Cancellation (`[CORE-SCOPE-7]`)*:
     Non-joining direct cancellation resolves the handle immediately before the
     Top-Level Scope finishes Scope Shutdown and Exit Join (`[CORE-SCOPE-4]`)
     and reaches *Terminated*.
3. **Execution Entry**: Actions on the initiating thread prior to starting
   **Managed Execution** or enqueuing a **Permit-Sharing Callback Turn**
   ([`interop-spi.md`](interop-spi.md)) *happen-before* the first action of that
   execution. *(External Execution start visibility is governed externally prior
   to bridging.)*
4. **Strand Termination**: All actions performed to complete a Strand prior to
   it becoming **Terminal** (including execution, cleanup, cancellation
   forwarding, and Outcome publication — or creation actions for an
   **Immediate-Terminal** Strand) *happen-before* any caller receives its
   Outcome via **Outcome Access** or observes its **Terminal** state
   (`[CORE-STRAND-1]`). *(For bridged **External Execution** per
   `[CORE-STRAND-3]`, memory visibility of external work holds only when that
   work resolved prior to non-joining upstream cancellation.)*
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
(`[CORE-SCOPE-7]`), or companion-specification Scope-owned **Managed Execution**
([`interop-spi.md`](interop-spi.md)) — runs one uniform five-stage envelope
under the Execution Tree's Single-Execution Permit (`[CORE-EXEC-1]`):

1. **First Permit Turn Pre-Cancellation Check**: When the Virtual Thread first
   acquires the permit, if its execution was already cancelled/stopped prior to
   starting — or if its **Owning Scope** (stopping an unclaimed Managed
   Execution Strand in *Scope Shutdown* per `[CORE-SCOPE-4]` Part 1 #2) or
   companion-specification target **Scope** is already *Shutting Down* —
   **Logical Context** install, the user body, and any Scope body are skipped,
   any **direct** per-execution captured **Logical Context** (never
   Snapshot-derived bindings) is released per `[ENV-CTX-1]` #2, and the
   envelope proceeds directly to stage 5 (**Finalize**).
2. **Logical Context Install**: Installs the captured **Logical Context** (or
   **Logical Context Snapshot**) per `[ENV-CTX-1]` #2 (non-throwing per
   `IA-SPI-2`).
3. **Body & Scope Drain**: Runs the user body (inside its Top-Level Scope per
   `[CORE-SCOPE-7]`, its implicit Child Scope per `[CORE-STRAND-2]`, or its
   companion-specification target Scope per [`interop-spi.md`](interop-spi.md))
   and completes any associated Scope close and Post-Barrier Outcome Disposition
   (`[CORE-SCOPE-4]` Part 1 and Part 2) where applicable.
4. **Unconditional Logical Context Restore**: Restores installed **Logical
   Context** per `[ENV-CTX-1]` #3 after stage 3 completes and **before** stage 5
   (**Finalize**; non-throwing per `IA-SPI-2`).
5. **Finalize**: Dying Virtual Thread interruption status during stage 5 is
   unspecified normatively; stage 5 Virtual-Thread and off-Virtual-Thread
   teardown hooks obey the **`Interrupt-Tolerant`** boundaries in
   [`integration-assumptions.md`](../integration-assumptions.md) §2–§3. Emits
   final `[ENV-OBS-1]` completion events for Explicit Scopes and Strands, and
   commits final termination — transitioning a Strand to **Terminal**
   (`[CORE-STRAND-1]`, `[CORE-STRAND-2]`), completing companion-specification
   Scope-owned **Managed Execution**, or finalizing a Top-Level Scope
   (`[CORE-SCOPE-7]`) — establishing `[CORE-EXEC-3]` #2 / #4 *happens-before*
   visibility. For a Top-Level Scope, after emitting `[ENV-OBS-1]` completion,
   the last active Top-Level Scope performs `[CORE-SCOPE-6]` #3 Execution Tree
   termination and scheduler quiescence strictly **before** exiting its Virtual
   Thread. After exiting its Virtual Thread, Top-Level Scope post-exit
   finalization runs off the Execution Tree's Virtual Threads without holding
   the Single-Execution Permit against any remaining peer Permit Holders and
   without initiating new **Backing Executor** submissions per `[ENV-SCHED-1]`:
   * for the last active Top-Level Scope, closes any tree-owned Companion
     Attachment **once** per `[INTEROP-SPI-ATTACH-1]`;
   * then commits handle finalization per `[CORE-EXEC-3]` #2 and
     `[CORE-SCOPE-7]`: on non-cancelled completion, atomically resolving its
     External Completion Handle and publishing visible *Terminated* together
     before dispatching completion and termination listeners; or, if direct
     non-joining handle cancellation already won (whose cancelled handle
     resolution is visibly committed before *Terminated* is published),
     delivering any `[CORE-SCOPE-7]` lost-race `[ENV-ERR-1]` escalation
     synchronously before publishing visible *Terminated* and dispatching
     termination listeners.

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
     assignment (`[CORE-SCOPE-3]`) requires the current Scope to equal the exact
     *Open* Owning Scope. (**Abandonment Opt-Out** to **`Cancel and Discard`**
     per `[CORE-SCOPE-3]` follows the triggering operation's visibility rules.)
   * **Unscoped Operations**: Only **Cancel** (`[CORE-STRAND-5]`) and
     **Lifecycle State Inspection** (`[CORE-STRAND-1]`) may be called from any
     thread or Scope.
3. **Pure Current-Context Inspection**: Querying whether the calling thread is
   executing inside a current Scope (*Open* or *Shutting Down*) is
   **`Any-Thread`** · **`Non-Suspending`**, **`Interrupt-Tolerant`** (§1.3–§1.4)
   and never exposes live Scope handles or mutates state.

### `[CORE-SCOPE-2]` Total Lifetime Containment & Bounded Retention

A Scope never reaches *Terminated* or exits — normally or exceptionally — until
**all** child Scopes, child Strands, and Managed Execution owned by that Scope
have terminated (including teardown cleanup). No owned Managed Execution or
child Scope outlives its Scope (bridged **External Execution** receives
non-joining upstream cancellation per `[CORE-STRAND-3]`).

* **Bounded Runtime Retention**: Runtime tracking structures must not retain
  strong references to completed Scopes, completed Managed Execution, reclaimed
  Scope-tracked runtime resources, or **Terminal** Strands with no remaining
  Scope-exit obligation (**Delivered**, `Await and Report` in *Succeeded*, or
  `Cancel and Discard` with no **Reportable Failure(s)** per `[CORE-FAIL-4]`)
  beyond what is required to satisfy current Scope and Outcome invariants.

### `[CORE-SCOPE-3]` Scope-Exit Policy (Normal-Exit Actions & Outcome Disposition)

Every Strand has a mutable **Scope-Exit Policy** — distinct from its lifecycle
state (`[CORE-STRAND-1]`) — governing both (a) the automatic action its Owning
Scope executes for it on a **Normal Scope Exit** while **Undelivered**
(`[CORE-SCOPE-4]`), and (b) whether its **Undelivered** primary Outcome is
reported or discarded at `[CORE-SCOPE-4]` Post-Barrier Outcome Disposition
across both normal and exceptional exits:

* **Policy Values & Defaults**:
  1. **`Unassigned`** *(Default)*: Default for general Managed Execution,
     bridged External Execution, and pure-coordination Strands. Defines no
     automatic normal-exit action; if still **Undelivered**, escalates as
     **Undelivered Strand Outcome** on Normal Scope Exit and reports failures on
     Exceptional Scope Exit (`[CORE-SCOPE-4]`).
  2. **`Await and Report`**: Default for background tasks launched for automatic
     Scope awaiting. On Normal Scope Exit, the Owning Scope performs fail-fast
     **Propagating Await** on Strands present in `[CORE-SCOPE-4]` Part 1 #1's
     entry snapshot (any post-snapshot **Undelivered** Strand follows
     `[CORE-SCOPE-4]` Part 2); on Exceptional Scope Exit, **Scope Shutdown**
     initiates *Scope Shutdown* early termination if Non-Terminal and routes any
     reportable failure per `[CORE-SCOPE-4]`.
  3. **`Cancel and Discard`**: On Normal Scope Exit (after `Await and Report`
     completes), the Owning Scope performs **Cancel** (`[CORE-STRAND-5]`) on the
     Strand; at `[CORE-SCOPE-4]` Post-Barrier Outcome Disposition across both
     normal and exceptional exits, its primary Outcome is discarded while
     preserving any suppressed unwinding cleanup failures on a specialized stop
     cause (`[CORE-FAIL-4]`).
* **Monotonic Policy Assignment & Transitions**:
  * **Explicit Assignment (`[CORE-SCOPE-1]`)**: Within the exact *Open* Owning
    Scope, callers may explicitly assign **`Await and Report`** or **`Cancel and
    Discard`** on an owned Strand along a strictly monotonic lattice:
    `Unassigned → Await and Report → Cancel and Discard`, or `Unassigned →
    Cancel and Discard` (never returning to `Unassigned` and never flipping back
    from `Cancel and Discard` to `Await and Report`). Repeating the current
    policy is idempotent; assignment returns normally without synchronously
    evaluating Outcome, even if the Strand is already **Terminal**, and if
    already **Delivered**, the policy has no effect on exit. Explicit assignment
    from a foreign or Descendant Scope, once the Owning Scope is no longer
    *Open*, or attempting to assign **`Await and Report`** after **`Cancel and
    Discard`** is rejected.
  * **Abandonment Opt-Out (Implicit Scope-Exit Policy Transition)**: Unlike
    explicit policy configuration above (which leaves a Strand running while
    changing its Owning Scope's exit contract), abandonment operations opt a
    Strand out of Owning Scope accounting automatically (callers sharing a
    Strand who wish to opt out of delegated abandonment wrap it in a
    `[CORE-STRAND-5]` Cancellation Shield):
    * **Cancel (`[CORE-STRAND-5]`)**: Always abandons the Strand without
      delivering its Outcome, so it unconditionally transitions the target
      Strand's policy to **`Cancel and Discard`** — even if the Strand is
      already **Terminal** or called from outside the Owning Scope.
    * **Deadlines (*Timed Out* `[CORE-STRAND-1]`, `[CORE-STRAND-4]`,
      `[CORE-STRAND-6]`, and companion-specification deadlines)**: When the
      target is already visibly **Terminal** at initiation, no abandonment
      occurs and policy is left untouched (for Outcome-Access deadlines such as
      `[CORE-STRAND-4]` and `[CORE-STRAND-6]`, Outcome Access delivers the
      Outcome and marks it **Delivered**). When triggered while the target is
      visibly **Non-Terminal** (including after `[CORE-STRAND-1]` **Outcome
      Claim**), abandonment transitions the target Strand's policy to **`Cancel
      and Discard`** without requiring atomic ordering ahead of a racing natural
      *Succeeded* or *Failed* commit.
    * **Visibility**: In both cases, the transition obeys §1.4 **Synchronous
      Mutation Visibility** — visible before the initiating operation returns
      and before any Strand stopped by that initiation commits a *Cancelled* or
      *Timed Out* **Terminal** state. The transition takes effect if applied
      before `[CORE-SCOPE-4]` Part 2 Disposition reads the Strand's policy, and
      is a harmless no-op once the Owning Scope is *Terminated*.
* **Non-Eager Execution**: Under all policies, a Strand failing while the
  primary body runs does **not** interrupt or abort its Owning Scope early;
  automatic exit actions and Post-Barrier Outcome Disposition run strictly at
  `[CORE-SCOPE-4]`.

### `[CORE-SCOPE-4]` Deterministic Scope Close (Exit Barrier & Outcome Disposition)

Every Scope progresses monotonically from *Open* (accepting new work) through
*Shutting Down* (rejecting new work while interrupting and draining children) to
*Terminated* (unless short-circuited before *Open* per `[CORE-EXEC-6]` #1).
Once a Scope's primary body finishes (including its cleanup blocks), Scope close
executes in two parts in either **Normal Scope Exit** or **Exceptional Scope
Exit** mode — propagating the **first exception thrown** in execution order.
Under one uniform rule across all Scope forms, a Scope takes **Normal Scope
Exit** on normal body return and **Exceptional Scope Exit** if its primary
body throws, Part 1 #1 aborts, or **that Scope itself has an active cancellation
stop cause**. An active cancellation stop cause applies only to handle-owned
Top-Level Scopes (`[CORE-SCOPE-7]`) and implicit Child Scopes of *Cancelling*
Managed Execution Strands (`[CORE-STRAND-2]`); explicit lexical Child Scopes
(`[CORE-SCOPE-5]`) have no independent cancellation handle and therefore exit
strictly by their own body or Part 1 #1 outcome. A normal body return begins on
the **Normal Scope Exit** path and switches to **Exceptional Scope Exit** if
Part 1 #1 aborts or if that Scope is under active cancellation before Part 1
completes (checked at Part 1 #1 entry, Part 1 #2 entry, and Part 2 entry);
cancellation arriving strictly after Part 2 entry leaves an already-committed
**Normal Scope Exit** disposition intact.

#### Part 1 — Policy Actions & Exit Barrier

1. **Normal-Exit Policy Actions (`Await and Report`, Normal Scope Exit only,
   while *Open*)**: If already in **Exceptional Scope Exit**, this stage is
   skipped and Scope close proceeds directly to **Scope Shutdown** below.
   Otherwise, the Scope remains *Open* and snapshots its **Undelivered** owned
   Strands currently assigned **`Await and Report`** once upon entering this
   stage (`Unassigned` Strands receive no automatic action here; post-body
   `[INTEROP-SPI-SCOPE-1]` #2 Raw Continuation Slices follow `IA-SPI-1`). For
   that snapshot, Scope close awaits each Strand until **Terminal** — skipping
   any Strand that is **Delivered** or `Cancel and Discard` when checked at
   entry or completion (implementations may also stop waiting earlier once a
   Strand transitions to `Cancel and Discard`) — marking each awaited Strand's
   Outcome **Delivered** as it is received and **failing fast** on any
   **Failed** Outcome. Strands already **Terminal** upon entry are processed in
   unspecified order up to the first **Failed** Strand while marking observed
   **Succeeded** ones **Delivered**, subsequent completions are processed in
   completion order, and **Succeeded** values are discarded. The first
   **Failed** Outcome aborts this stage immediately (wrapped per `[CORE-FAIL-1]`
   #1) and switches to **Exceptional Scope Exit**, proceeding to **Scope
   Shutdown**. Interruption of the Scope's thread during this wait discards the
   primary body's return value, aborts this stage, restores the interrupted
   condition, and propagates wrapped per `[CORE-FAIL-1]` #1 as an **Exceptional
   Scope Exit**.
2. **Scope Shutdown** (all exits; atomic *Open* → *Shutting Down*):
   Transitions from Part 1 #1 completion through atomically moving the Scope
   from *Open* to *Shutting Down* (rejecting new Child Scopes, Strands, Managed
   Execution, and explicit **Scope-Exit Policy** assignments per
   `[CORE-SCOPE-3]`) and initiating child cancellation below without waiting on
   child unwinding.
   * **Two-Pass Shutdown & Stop-State Selection**:
     * *Pass 1 (Normal Scope Exit only)*: When Part 1 #1 completed without
       aborting and the Scope has not entered active cancellation on Part 1 #2
       entry, invokes **Cancel** (`[CORE-STRAND-5]`) on every **Undelivered**
       owned Strand with **`Cancel and Discard`** — putting unclaimed
       **Non-Terminal** ones into *Cancelled* and allowing `Cancel and Discard`
       Compositions to forward **Cancel** to same-Scope candidates per
       `[COMP-RULES-1.2]` before Pass 2 stops remaining Strands. On
       **Exceptional Scope Exit**, Pass 1 is skipped.
     * *Pass 2 (with Same-Scope Composition Forwarding Barrier)*: Invokes
       `[CORE-STRAND-1]` **Early-Termination Initiation** (*Scope Shutdown*) on
       every remaining **Non-Terminal** owned Strand and cooperatively
       interrupts any other remaining Scope-owned **Managed Execution**,
       regardless of delivery status or policy (stopping all remaining unclaimed
       **Non-Terminal** owned Strands in *Scope Shutdown*, subject to
       `IA-EXT-4`). Across both Normal and Exceptional Scope Exit, Pass 2 must
       initiate *Scope Shutdown* on each owned Composition (detaching it without
       forwarding per `[COMP-RULES-1.2]`) — or, if direct early termination or
       short-circuit already won on that Composition, drain its in-flight
       cancellation forwarding via a permit-yielding, uninterruptible wait
       (matching Part 1 #3's interrupt deferral and restoration without waiting
       on child unwinding) — strictly before initiating *Scope Shutdown* on any
       of that Composition's same-Scope candidates (transitively across nested
       same-Scope Compositions).
   * **Shutdown Order Independence**: Once a Scope enters *Shutting Down*,
     stopping its children is semantically independent of iteration order
     (subject to `IA-EXT-4`, the *Schedulable* first-permit-turn unmount rule
     below, and the external/observer hook or Pass 2 Composition forwarding
     drain unmount boundaries): an unclaimed **Non-Terminal** pure-coordination
     or bridged Strand suppresses new natural completions once it observes its
     **Owning Scope** in *Shutting Down* (including inline completions triggered
     by stopping a sibling Strand or shared `Future` earlier in the same
     shutdown pass), leaving it **Non-Terminal** for **Scope Shutdown** Pass 1
     (`Cancel`) or Pass 2 (*Scope Shutdown*) to select its final stop state.
     Furthermore, inline completion notifications dispatched to
     pure-coordination Strands in still-*Open* **Descendant Scopes**
     synchronously during **Scope Shutdown** Pass 1 or Pass 2 must not preempt
     Pass 2's **Early-Termination Initiation** (*Scope Shutdown*) on remaining
     owned Strands of the shutting-down Scope (so remaining sibling Strands
     deterministically receive *Scope Shutdown* — and sibling Compositions
     detach per `[COMP-RULES-1.2]` — before any Descendant-Scope Composition
     short-circuit forwards **Cancel** onto them, subject to Pass 2 Composition
     forwarding drain unmounts and the external and observer hook unmounting
     boundary in [`integration-assumptions.md`](../integration-assumptions.md)
     §2). An
     unclaimed *Schedulable* **Managed Execution** Strand whose first permit
     turn (`[CORE-EXEC-6]` #1) observes its **Owning Scope** in *Shutting Down*
     skips starting and terminates in *Scope Shutdown* — including whenever
     Normal-Exit Pass 1 (for example, on an external or observer hook unmount)
     or a Pass 2 Composition forwarding drain (on either Normal or Exceptional
     Scope Exit) unmounts before **Cancel** reaches it (regardless of policy;
     Pass 1 or drained forwarding still ensures `Cancel and Discard` policy
     before Part 2, preserving Part 2 disposition). Already-*Running*
     **Managed Execution** finishes normally unless stopped by
     **Early-Termination Initiation**, and any natural completion already
     claimed (`[CORE-STRAND-1]` **Outcome Claim**) finishes per
     `[CORE-STRAND-1]`.
3. **Uninterruptible Exit Join** (all exits; Exit Barrier):
   Waits until all owned **Managed Execution** has terminated, every owned
   Strand has reached **Terminal**, and any internal runtime resources are
   reclaimed (`[CORE-SCOPE-2]`); if interrupted during this join, defers the
   interrupt until the join completes and restores its interrupted condition
   before exiting. Child Scopes — explicit and implicit — enter *Terminated*
   upon completing Part 2 below; Top-Level Scopes enter *Terminated* at stage 5
   of `[CORE-EXEC-6]` after Logical Context restoration.

#### Part 2 — Post-Barrier Outcome Disposition *(All Owned Strands Terminal)*

Once the Exit Barrier completes (re-checking active cancellation on Part 2 entry
so a normal body return cancelled during Part 1 switches to **Exceptional Scope
Exit**), any owned Strand whose Outcome was **Delivered** requires no further
action. For each remaining **Undelivered** owned Strand, Scope close reads its
final **Scope-Exit Policy** once and applies `[CORE-FAIL-4]` **Reportable
Failure(s)** — attaching reportable failures onto an exiting failure or stop
cause when one exists, and escalating hidden failures to `[ENV-ERR-1]`
otherwise:

* **Exceptional Scope Exit**: Route every remaining **Undelivered** owned
  Strand's `[CORE-FAIL-4]` **Reportable Failure(s)** as unwinding failures
  (applying `[CORE-FAIL-4]` #2 absorption whenever exiting under active
  cancellation): attach non-absorbed failures per `[CORE-FAIL-4]` #1 onto the
  exiting failure — or onto the Strand's promised stop cause without invoking
  `[ENV-ERR-1]` when a *Cancelling* Strand returned normally — or escalate them
  unwrapped to `[ENV-ERR-1]` as **Undelivered Cancellation Cleanup Failure**
  (`[CORE-FAIL-4]` #3) when an externally cancelled Top-Level Scope returned
  normally (no exiting failure to attach to).
* **Normal Scope Exit (Hidden-Error Escalation)**: Preserve the normal return
  value, and:
  * **Undelivered Strand Outcome**: If one or more **Undelivered** `Unassigned`
    Strands — or post-snapshot **Undelivered** `Await and Report` Strands not in
    *Succeeded* (`[CORE-SCOPE-2]`) — remain, escalate **one aggregated**
    undelivered-strand-outcome exception (**Undelivered Strand Outcome**) per
    Scope exit to `[ENV-ERR-1]` (`[CORE-FAIL-4]` #3), attaching via
    `[CORE-FAIL-4]` #1 the **Reportable Failure(s)** of those Strands (any
    post-snapshot **Undelivered** `Await and Report` Strand in *Succeeded*
    requires no action per `[CORE-SCOPE-2]`).
  * **Undelivered Cancellation Cleanup Failure**: For each remaining
    **Undelivered** `Cancel and Discard` Strand, its primary Outcome is
    discarded; escalate each **Reportable Failure** (any non-absorbed
    unwinding or cancellation cleanup failure suppressed on its stop cause)
    directly to `[ENV-ERR-1]` (`[CORE-FAIL-4]` #3).

### `[CORE-SCOPE-5]` Child Scopes (Inline Nesting & Failure Isolation)

An explicit (lexical) **Child Scope** opened in an *Open* parent Scope belongs
to its parent's **Execution Tree** and **Environment** and executes its body
**inline** synchronously on the calling Virtual Thread — preserving thread
identity, reentrant lock ownership, interrupted condition, and active **Logical
Context** without re-capturing ([`environment.md`](environment.md)) — until
reaching *Terminated* (`[CORE-SCOPE-4]`):

* **Entry & Pre-Interruption**: Entering an explicit Child Scope is non-waiting
  and interrupt-tolerant (it may still unmount across SPI hooks per
  `[CORE-EXEC-2]` and `IA-SPI-3`); waiting/suspension occurs only at internal
  Suspension Points, **Normal-Exit Policy Actions**, **Scope Shutdown**'s
  forwarding drain, or **Exit Join** (`[CORE-SCOPE-4]`). A pre-interrupted
  caller enters with its interrupted condition preserved, and parent **Scope
  Shutdown** (`[CORE-SCOPE-4]`) interrupts the calling Virtual Thread directly.
* **Failure Propagation**: Escaping exceptions propagate to the caller as-is
  (`[CORE-FAIL-1]` #3).
* **Teardown Isolation**: Child Scope teardown interrupts and joins only its own
  owned children — never ancestor Scopes, Strands owned by ancestor Scopes, or
  the calling Virtual Thread, aside from explicit **Early-Terminating Control
  Actions** invoked by the body or `[COMP-RULES-1.2]` cancellation forwarding.

### `[CORE-SCOPE-6]` Execution Tree Lifecycle

Every **Execution Tree** owns an isolated Single-Execution Permit
(`[CORE-EXEC-4]`), resolves its **Environment** per `[ENV-DEFAULT-1]`, enters
*Active* upon synchronous launch commit with its initial **Main Top-Level
Scope** (`[CORE-SCOPE-7]`), and progresses monotonically from *Active* to
*Terminated* (additional **Independent Top-Level Scopes**, **Companion
Attachments**, and **Permit-Sharing Callback Turns** are specified in
[`interop-spi.md`](interop-spi.md)):

1. **Synchronous Execution Tree Launch & Rollback**: Starting an Execution Tree
   executes six sequential synchronous phases before returning the initial
   **Main Top-Level Scope**'s External Completion Handle: (1) required argument
   and domain-bound validation (§1.4); (2) **Environment** resolution
   (`[ENV-DEFAULT-1]`, `[ENV-DEFAULT-2]`); (3) hook snapshotting and fail-closed
   runtime/scheduling validation (`[CORE-EXEC-1]`, `[ENV-SCHED-1]`,
   `[ENV-HOOK-1]`); (4) initial **Logical Context** capture (`[ENV-CTX-1]` #1);
   (5) **Companion Attachment** provisioning (`[INTEROP-SPI-ATTACH-1]`, if
   configured); and (6) starting the root Virtual Thread and completing the
   atomic launch commit into *Active* (`[CORE-SCOPE-7]`). If any launch phase
   fails synchronously (including launch-time root Virtual Thread start or
   Backing Executor rejection per `[ENV-SCHED-1]`), the Execution Tree never
   enters *Active* (no External Completion Handle is returned, no `[ENV-OBS-1]`
   events are emitted, and no `[ENV-ERR-1]` handler is invoked), any
   already-captured **Logical Context** is released per `[ENV-CTX-1]` #1
   (`IA-SPI-2`), and any already-provisioned **Companion Attachment** is closed
   synchronously per `[INTEROP-SPI-ATTACH-1]` (`IA-SPI-5`; relative `[close,
   discard]` rollback order is unspecified), propagating the triggering launch
   failure synchronously to the caller.
2. **True Peer Top-Level Scopes (Shared vs. Isolated State)**: Every Top-Level
   Scope on an Execution Tree (the initial Main Top-Level Scope and any
   Independent Top-Level Scopes) is an independent peer with its own **External
   Completion Handle** (`[CORE-SCOPE-7]`):
   * *Tree-Shared State*: All Top-Level Scopes on the same tree share the tree's
     Single-Execution Permit (`[CORE-EXEC-1..3]`), immutable Environment and its
     tree-snapshotted hooks and timing-sampling decision
     ([`environment.md`](environment.md)), and any Companion Attachment
     ([`interop-spi.md`](interop-spi.md)).
   * *Scope-Isolated Lifecycle*: Each Top-Level Scope is isolated in Scope
     hierarchy, entry Logical Context, `[CORE-SCOPE-1]` visibility,
     `[CORE-SCOPE-3]` Scope-Exit Policy, and `[CORE-SCOPE-4]` close. Each handle
     resolves as soon as its own Top-Level Scope reaches *Terminated*, and
     cancelling or joining a handle (including Main's) affects and awaits
     **only** that Top-Level Scope — no Top-Level Scope awaits, fails, or
     cancels another (whichever caller or framework launches a Top-Level Scope
     owns its handle and cancellation tie-in).
3. **Tree Termination**: An Execution Tree remains *Active* while one or more
   Top-Level Scopes on the tree remain active (accepting any additional
   Top-Level Scopes; see [`interop-spi.md`](interop-spi.md)). When the last
   active Top-Level Scope executes `[CORE-EXEC-6]` stage 5 (**Finalize**), it
   atomically transitions the Execution Tree irreversibly from *Active* to
   *Terminated* — closing admission so new Independent Top-Level Scopes and
   Permit-Sharing Callback Turns perform **Conditional Submission Refusal**, and
   barring and discarding any unstarted queued turns from acquiring the permit
   per `[INTEROP-SPI-PAIRED-1]` — then drains any single already-started
   in-flight Permit-Sharing Callback Turn to completion via a permit-yielding,
   uninterruptible wait (during which tree-handle submissions from the resuming
   turn return refusal), and commits scheduler quiescence (no further **Backing
   Executor** submissions per `[ENV-SCHED-1]`) strictly before exiting its
   Virtual Thread and running off-Virtual-Thread Companion Attachment teardown
   (`[INTEROP-SPI-ATTACH-1]`) and visible *Terminated* (`[CORE-EXEC-3]` #2).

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
  * *Normal, Failure & Short-Circuited Finalization (`[CORE-EXEC-6]` #5)*: All
    Top-Level Scope completion paths finalize through `[CORE-EXEC-6]` stage 5
    (short-circuited launches skip *Open* and `[ENV-OBS-1]` Active Entry per
    `[CORE-EXEC-6]` #1). On non-cancelled completion, stage 5's atomic handle
    resolution delivers the Top-Level Scope's return value or bridges any
    unwrapped escaping failure (`[CORE-FAIL-1]`) into the handle's failure
    delivery mechanism.
  * *Internal Failure vs. External Cancellation*: An unhandled **Cancellation
    Failure** escaping a Top-Level Scope fails its handle with that cause; the
    handle reports external cancellation **only** when cancellation is requested
    directly on that handle.
* **External Completion Handle Operations** *(All operations obey their
  §1.3–§1.4 Calling Context, Synchronous Mutation Visibility, and guarantee
  tags; argument and bound preconditions validate per §1.4)*:

| Operation | Cancels | Completion & Ordering Contract |
| :--- | :---: | :--- |
| **Non-Joining Cancellation** | Yes (unconditional) | Thread-safe, idempotent: atomically resolves the handle as cancelled (competing atomically with non-cancelled handle resolution; `[CORE-EXEC-3]` #2 boundary case) and, for a Top-Level Scope, atomically records active cancellation in that same commit (visible immediately to `[CORE-EXEC-6]` #1 and `[CORE-SCOPE-4]`), regardless of caller hint; strictly **after** winning that commit, and strictly **before** returning and dispatching pre-registered ordinary completion listeners, the **winning** cancellation synchronously initiates cooperative interruption of the Top-Level Scope (or `[CORE-STRAND-5]` **Cancel** on a bridged child Strand per `[INTEROP-SPI-SCOPE-1]` #1). |
| **Termination Join** *(unbounded / bounded `>= 0`)* | — | Returns immediately without checking caller interruption when already *Terminated* or on a `0`-duration non-mutating check; otherwise waits interruptibly until *Terminated* without cancelling, establishing `[CORE-EXEC-3]` #2 *happens-before* and preserving any concurrent caller interruption whenever the wait resolves without raising interruption. Bounded waits return a completion indicator for idempotent retry, and waiter interruption clears the caller's interrupted condition. |
| **Termination Listener** | — | Runs **once** after *Terminated* (immediately if already *Terminated*), establishing `[CORE-EXEC-3]` #2 *happens-before* across all completion and short-circuit paths (`[CORE-EXEC-6]` #5) — contrasting with ordinary handle completion listeners, which fire immediately on direct handle cancellation before unwinding finishes while firing at *Terminated* on normal or failure completion. Synchronous caller-thread listener execution is permitted on direct cancellation or on post-resolution / post-*Terminated* registration. |
| **Joining Cancellation** *(unbounded / bounded `>= 0`)* | Yes (unconditional) | Performs **Non-Joining Cancellation** followed by an unbounded or bounded **Termination Join** on that handle's own backed execution; if interrupted while waiting, clears the caller's interrupted condition and raises interruption while cancellation remains in effect. |

* **Unwinding Cleanup & Listener Isolation**:
  * *Post-Cancel & Lost-Race Escalation*: Whenever direct non-joining
    cancellation resolves a Top-Level Scope's **External Completion Handle**
    before an escaping failure is delivered to that handle, **Absorbable
    Cancellation Signifiers** are absorbed per `[CORE-FAIL-4]` #2 (per
    `IA-EXT-7`), whereas any remaining non-absorbed failure (including
    non-absorbed suppressed entries) escalates unwrapped to `[ENV-ERR-1]` as
    **Undelivered Cancellation Cleanup Failure** (`[CORE-FAIL-4]` #3)
    synchronously before visible *Terminated*.
  * *Termination-Listener Exception Isolation*: Termination-listener dispatch
    exceptions are trapped uniformly across both transition-time and
    post-*Terminated* immediate dispatch without propagating to registering
    callers or triggering `[ENV-ERR-1]`, so remaining registered termination
    listeners still run (isolation covers thrown exceptions only per
    `IA-EXT-7`). Ordinary completion-listener dispatch and exception handling
    (including on direct cancellation and post-resolution registration) follow
    the underlying host completion-handle contract.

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
| **Scope Shutdown** | Yes | **Failed** *(specialized)* | Stopped early by its Owning Scope's **Scope Shutdown** (`[CORE-SCOPE-4]`). |

#### Creation Paths, Early-Termination Initiation & Immutability

* Every Strand follows one of two state-transition paths:
  1. **Active Strand Creation** *(non-Immediate-Terminal lifecycle-tracked
     Strands)*: **Managed Execution** Strands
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
* **Outcome Claim**: For any Active Strand, claiming natural pre-terminal
  finalization (such as entering `[CORE-EXEC-6]` stage 5 or claiming a
  `[COMP-RULES-1.1]` Composition decision) — while passive state inspection
  still reports *Running* until **Terminal** commits — and winning
  **Early-Termination Initiation** below compete atomically with **exactly one**
  winner. For every **Active** Strand (Managed Execution, bridged External
  Execution, and pure-coordination Strands), **Outcome Claim** and natural
  pre-terminal finalization through committing **Terminal** execute under the
  Execution Tree's Single-Execution Permit (`[CORE-EXEC-1]`, `[CORE-FAIL-4]` #1)
  — never claiming **Outcome Claim** off-permit — whereas winning
  **Early-Termination Initiation** on bridged or pure-coordination Strands may
  finalize synchronously off-permit.
* **Early-Termination Initiation**: The three **Core Early-Termination
  Failure** categories (**Cancellation Failure**, **Timeout Failure**, and
  **Scope Shutdown Failure**) and JVM **`InterruptedException`** (§1.1) must be
  **mutually distinct** (never conflated into a shared subtype hierarchy) so
  callers and observers can unambiguously distinguish waiter interruption, task
  failure, explicit cancellation, Strands deadlines, and Scope Shutdown.
  Initiating an early stop (*Cancelled*, *Timed Out*, or *Scope Shutdown*) on a
  **Non-Terminal** Active Strand that has not yet won **Outcome Claim**
  atomically transitions the Strand into *Cancelling* and locks its promised
  specialized stop state and synthesized non-null **Core Early-Termination
  Failure** cause. Losing triggers while *Cancelling*, after natural **Outcome
  Claim**, or once **Terminal** leave state and outcome unchanged; **Abandonment
  Opt-Out** follows `[CORE-SCOPE-3]`. The winning initiation forwards
  cancellation without waiting on unwinding to any downstream execution owned or
  aggregated by the Strand (e.g., `[CORE-STRAND-2]`, `[CORE-STRAND-3]`,
  `[COMP-RULES-1.2]`) and returns without requiring callers to wait for
  finalization. Finalization from *Cancelling* to the promised **Terminal**
  state completes either synchronously or asynchronously (after Managed
  Execution unwinding and Stage 5 per `[CORE-EXEC-6]`/`[CORE-STRAND-2]`), always
  before the Owning Scope exits (`[CORE-SCOPE-2]`).
* **Multi-Caller Reference Repeatability**: Any number of callers within
  `[CORE-SCOPE-1]` visibility may perform **Outcome Access** repeatedly and
  receive the identical memoized value reference or failure cause *(Strands
  memoizes the reference itself without cloning or resetting mutable or
  single-use values such as streams or iterators)*.
* **Passive Lifecycle State Inspection**: Reading lifecycle state (§1.3–§1.4)
  is thread-safe and unscoped, reporting *Cancelling* while unwinding or
  forwarding early-termination cancellation and **Terminal** only once cleanup
  finishes (`[CORE-EXEC-3]` #4); it never exposes the Outcome or marks it
  **Delivered**.

### `[CORE-STRAND-2]` Starting Managed Execution Strands

Creating a **Managed Execution** Strand (§1.3–§1.4) binds the Strand handle to
the caller's *Open* **Owning Scope** (`[CORE-SCOPE-1]`), registers it in
*Schedulable*, starts a Virtual Thread running the `[CORE-EXEC-6]` envelope, and
returns its handle strictly before the newly created child's body can begin
executing (§1.4 **`Self-Causal`**; if the Owning Scope enters *Shutting Down*
during a launch unmount before return, the returned Strand may already be
*Cancelling* or **Terminal** in *Cancelled* or *Scope Shutdown* without having
entered *Running*):

* **First Permit Turn (`[CORE-EXEC-6]` #1)**: If the Strand already entered
  *Cancelling* while *Schedulable* — or if its **Owning Scope** is already
  *Shutting Down* (entering *Scope Shutdown* per `[CORE-SCOPE-4]` Part 1 #2) —
  stages 2–4 are skipped and stage 5 transitions the Strand from *Cancelling* to
  its promised **Terminal** state; otherwise it enters *Running*.
* **Implicit Child Scope & Finalization (`[CORE-EXEC-6]` #2–#5)**: While
  *Running*, the Strand executes its body inside an implicit **Child Scope** of
  the Owning Scope — inheriting downward visibility (`[CORE-SCOPE-1]`) while
  confining all child Strands, Child Scopes, and scope-bound facilities created
  inside the body to that implicit Child Scope. Stage 5 commits *Succeeded* or
  *Failed* if the Strand remained *Running* through stages 2–4
  (`[CORE-FAIL-1]`), or its promised **Terminal** stop state if it entered
  *Cancelling* (`[CORE-SCOPE-4]` Part 1 #2, `[CORE-FAIL-4]`, `[CORE-EXEC-3]`
  #4).

### `[CORE-STRAND-3]` Bridging External Execution

Bridging **External Execution** binds a Strand to the current *Open* **Owning
Scope** (`[CORE-SCOPE-1]`), resolving to *Succeeded* or *Failed* with unwrapped
cause per `[CORE-STRAND-1]` and `[CORE-FAIL-1]`:

* **Cause Unwrapping, Permit Serialization & Owning-Scope Shutdown**: External
  execution wrappers with a non-null cause and nested failure-propagation
  wrappers are normalized at the bridge boundary per `[CORE-FAIL-1]`, preserving
  any **Cancellation Failure** thrown by an externally cancelled bridged
  `Future` (including its message, cause, and suppressed exceptions) under
  [`integration-assumptions.md`](../integration-assumptions.md) (`IA-EXT-4`).
  Natural completion of an **Active** bridged Strand (**Outcome Claim** through
  committing **Terminal** per `[CORE-STRAND-1]`) executes under the Execution
  Tree's Single-Execution Permit (`[CORE-EXEC-1]`, `[CORE-FAIL-4]` #1), and
  obeys `[CORE-SCOPE-4]` Part 1 #2's **Shutdown Order Independence** rule when
  observing its **Owning Scope** in *Shutting Down*.
* **Upstream Cancellation Forwarding & Finalization**: Only when
  `[CORE-STRAND-1]` **Early-Termination Initiation** wins on a bridged Strand
  does it forward cooperative interrupting cancellation upstream synchronously,
  **`Non-Blocking`**, non-joiningly (without waiting for the external runtime's
  own execution or cleanup to finish), and before initiation returns and before
  committing **Terminal** (`[CORE-EXEC-3]` #4, `IA-EXT-4`). Finalization from
  *Cancelling* to its promised **Terminal** state completes either synchronously
  or asynchronously before Owning Scope exit (`[CORE-STRAND-1]`,
  `[CORE-SCOPE-2]`), discarding any concurrent external `Future` result or
  exception observed once *Cancelling* wins rather than attaching it as a
  `[CORE-FAIL-4]` #1 unwinding failure.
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
  **Cancel** (§1.3–§1.4) is unscoped (`[CORE-SCOPE-1]`), thread-safe, and
  idempotent: it applies `[CORE-SCOPE-3]` **Abandonment Opt-Out** (even if the
  Strand is already **Terminal** or called outside the Owning Scope, without
  marking Outcome **Delivered**) and invokes `[CORE-STRAND-1]`
  **Early-Termination Initiation** into *Cancelled*, returning without waiting
  for Managed Execution unwinding.
* **Cancellation Shielding (Strictly One-Way Mirror)**: Creating a cancellation
  shield validates required arguments (§1.4), then requires a current *Open*
  **Owning Scope**, then checks `[CORE-SCOPE-1]` downward visibility of the
  target against that resolved *Open* Owning Scope, returning a
  pure-coordination Strand (`[CORE-STRAND-1]`, default policy `Unassigned`) that
  mirrors the target's **Terminal** Outcome (*Succeeded*, or general *Failed*
  with unwrapped cause per `[CORE-FAIL-1]`). A cancellation shield is strictly
  one-way: it **never** mutates the target Strand's lifecycle state,
  **Scope-Exit Policy**, or **Outcome Delivered** status — across access,
  delivery, early termination (*Cancelled*, *Timed Out*, or *Scope Shutdown*),
  discard, or Scope exit (obeying `[CORE-SCOPE-4]` Part 1 #2 **Shutdown Order
  Independence** when the shield's Owning Scope enters *Shutting Down*). Callers
  and the target's Owning Scope
  remain responsible for accounting for the target Strand (`[CORE-SCOPE-3]`,
  `[CORE-SCOPE-4]`). A shield mirrors the target's unwrapped failure cause
  reference (`[CORE-STRAND-1]`) without cloning it and does not prevent standard
  `[CORE-FAIL-4]` #1 suppressed-exception attachment onto that instance. Before
  committing visible **Terminal** state (`[CORE-EXEC-3]` #4), a shield releases
  strong references to its target Strand (retaining only its memoized
  **Terminal** Outcome) and, on early termination, detaches any completion
  listener from a still-**Non-Terminal** target (`[CORE-SCOPE-2]`).

### `[CORE-STRAND-6]` Observing (`Observe` & `Deadline Observe`)

Both **Observe** and **Deadline Observe** are **Containerized** **Outcome
Access** (`[CORE-FAIL-3]`) operations allowed to return an empty indicator
before **Terminal**, following `[CORE-FAIL-2]` **Blocking Wait Protocol**:

* **Observe (`Outcome Access` Only, `Observation Window >= 0`)**:
  * **Immediate Observe (`0`-window dedicated operation)**: Returns the
    **Terminal** Outcome container (marking **Delivered**) if already
    **Terminal**, or an empty indicator immediately if still **Non-Terminal**
    (including while *Cancelling*).
  * **Timed Observe (`Observation Window >= 0`)**: Returns the Outcome container
    (marking **Delivered**) if **Terminal** before the window expires, or an
    empty indicator without throwing and without marking **Delivered** if still
    **Non-Terminal** (including while *Cancelling*).
  * **Zero Lifecycle Side Effects**: An expiring Observation Window or
    interrupted waiter **never** times out, interrupts, cancels, or changes the
    policy of the observed Strand.
* **Deadline Observe (`Outcome Access` + `Early-Terminating Control Action`,
  `Deadline >= 0`)**:
  * **If already Terminal**: Returns the Outcome container immediately
    (`[CORE-FAIL-2]`) and marks the Outcome **Delivered** without mutating
    policy.
  * **If Non-Terminal**: Checks caller interruption (even for a `0` **Deadline**
    per `[CORE-FAIL-2]`) and waits up to the non-negative **Deadline** (for `0`,
    expires immediately once confirmed non-interrupted). **Visible
    Termination**, **Deadline expiry**, and **Waiter Detach** are arbitrated
    atomically:
    * if the Strand becomes visibly **Terminal** before the Deadline fires,
      returns the Outcome container and marks the Outcome **Delivered** without
      mutating policy;
    * if Waiter Detach wins (before or after throwing waiter interruption per
      `[CORE-FAIL-2]`), the Deadline never mutates the target Strand or its
      policy;
    * if the Deadline fires while still visibly Non-Terminal, applies
      `[CORE-SCOPE-3]` **Abandonment Opt-Out** (`Cancel and Discard`), invokes
      `[CORE-STRAND-1]` **Early-Termination Initiation** (*Timed Out*, per
      §1.4), and returns an empty indicator without waiting for unwinding or
      pre-terminal finalization and without marking the Outcome **Delivered**
      (even if the target commits **Terminal** synchronously during initiation
      or concurrently before the caller resumes).
    An empty return therefore guarantees that the Strand was not yet visibly
    **Terminal** at expiry and that `Cancel and Discard` is set so the caller
    may safely move on; it does not guarantee that the Strand's eventual
    **Terminal** state will be *Timed Out* if *Cancelled*, *Scope Shutdown*, or
    a natural **`[CORE-STRAND-1]` Outcome Claim** had already won.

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
   Policy Actions**) — wraps any cause that is not already a failure-propagation
   wrapper in **exactly one** failure-propagation wrapper (reusing an existing
   one without nesting).
2. **Idempotent Unwrap Normalization**: At every execution-capture,
   handle-delivery, suppression, or escalation boundary — Strand Outcome capture
   (`[CORE-STRAND-1..3]`), suppressed exception attachment (`[CORE-FAIL-4]` #1),
   Top-Level Scope External Completion Handle delivery (`[CORE-SCOPE-7]`), and
   **Unhandled Exception Handler** escalation (`[CORE-FAIL-4]` #3) — Strands
   iteratively strips outer failure-propagation and external execution wrappers
   with non-null causes (assuming standard acyclic exception graphs per
   [`integration-assumptions.md`](../integration-assumptions.md) `IA-EXT-3`),
   transferring any suppressed exceptions carried on a stripped wrapper onto the
   unwrapped cause per `[CORE-FAIL-4]` #1 while preserving the application
   exception's own cause chain and suppressed entries (so failure-propagation
   wrappers surface only on direct synchronous throws at items 1 and 3, never
   persisted as a normalized Outcome, handle, suppressed, or escalated top-level
   cause).
3. **Scope Exit Propagation**: Every Scope propagates its exit failure
   (`[CORE-SCOPE-4]`) as-is — directly thrown exceptions remain unwrapped, while
   failures from **Propagating** Outcome Access or **Normal-Exit Policy
   Actions** carry item 1's single-layer failure-propagation wrapper (normalized
   at the Top-Level Scope External Completion Handle boundary per item 2).

### `[CORE-FAIL-2]` Cooperative Interruption & Blocking Wait Protocol

**Early-Terminating Control Actions** and **Scope Shutdown** signal active work
through cooperative JVM thread interruption:

* **Blocking Wait Protocol**: Every **Outcome Access** operation (**Await**,
  **Deadline Await**, **Observe**, and **Deadline Observe**) executes in three
  steps:
  1. Validate required argument and bound preconditions (§1.4) before
     `[CORE-SCOPE-1]` visibility, and all of these before inspecting
     termination.
  2. Non-cancelling fast paths (already **Terminal**, or `0`-duration
     non-cancelling **Observe**) complete immediately without checking caller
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
     (`[CORE-FAIL-1]` #1). Conversely, whenever a suspending wait resolves
     without raising waiter interruption (because Visible Termination,
     Observation Window expiry, or Deadline expiry won), any concurrent caller
     interruption must be preserved rather than silently cleared.
* **Managed Execution Interruption vs. Normal Return**: Throwing an
  `InterruptedException` from a Strand body enters *Failed* with that cause —
  unless *Cancelling*, in which case unwinding follows `[CORE-FAIL-4]` and
  enters the promised **Terminal** stop state (`[CORE-STRAND-1]`). Normal return
  of a Strand body followed by normal completion of its implicit Child Scope
  (`[CORE-STRAND-2]`, `[CORE-SCOPE-4]`) and `[CORE-EXEC-6]` #4 Logical Context
  restoration (`[ENV-CTX-1]` #3) while *Running* transitions to *Succeeded* even
  if the interrupted condition remains set (whereas interruption during
  `[CORE-SCOPE-4]` Part 1 #1's suspending wait aborts the Scope).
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
**Outcome** reference are permanently fixed. The Strand's own execution never
mutates them after **Terminal**, though standard suppressed-exception attachment
may still mutate a re-propagated, rethrown, or aggregated exception instance
(for example, during `[CORE-FAIL-1]` #2 unwrap normalization or
companion-specification failure aggregation such as `[COMP-FIRST-1]`). Secondary
and unwinding cleanup exceptions are attached *before* a Strand enters
**Terminal** or *before* a failure exits an enclosing Scope (`[CORE-SCOPE-4]`
Post-Barrier Outcome Disposition):

* **Reportable Failure(s) of a Terminal Strand**: Used uniformly by
  `[CORE-SCOPE-4]` Post-Barrier Outcome Disposition for **Undelivered** Strands
  (under `[CORE-SCOPE-3]` monotonic policy and **Abandonment Opt-Out**,
  *Cancelled* and *Timed Out* occur strictly under `Cancel and Discard`):
  * *Failed* under **`Unassigned`** or **`Await and Report`** → the Strand's
    unwrapped primary cause;
  * Any specialized stop state (`[CORE-STRAND-1]`, under any policy) → fixed
    when the Strand enters **Terminal** as strictly its own non-absorbed
    unwinding or cancellation cleanup failure(s) attached onto its stop cause
    *before* **Terminal** (excluding the synthesized **Core Early-Termination
    Failure** itself and any post-**Terminal** suppressed exceptions later
    attached onto a shared cause instance via `[CORE-STRAND-5]` or
    `[COMP-FIRST-1]`, so a `Cancel and Discard` (or **Delivered**) Strand with
    none at **Terminal** is immediately eligible for `[CORE-SCOPE-2]` eviction);
  * *Succeeded*, or *Failed* under **`Cancel and Discard`** → none.

Secondary, unwinding, and hidden failures follow three dispositions:

1. **Before Terminal or Enclosing Scope Exit — Attached as Suppressed**:
   Whenever a primary exception or promised stop cause exists (before a Strand
   reaches **Terminal** or before a failure exits an enclosing Scope), any
   additional non-absorbed (item 2) secondary, unwinding, cleanup, or
   wrapper-transferred failure is normalized per `[CORE-FAIL-1]` #2 and attached
   as a suppressed exception onto that primary exception or stop cause —
   deduplicated, cycle-preventing, and serialized with on-permit execution
   within a single Execution Tree (outside off-permit `[CORE-EXEC-6]` #5
   Top-Level Scope post-exit finalization; see `IA-EXT-3`) — preserving the
   primary exception or promised stop state and top-level stop cause. Attachment
   never attaches an exception already on the target's `cause` chain (including
   the target itself), repeats an already-attached direct suppressed entry, or
   attaches an exception from which the target is reachable via `cause` or
   `suppressed` edges (under standard acyclic caller-supplied exception graphs
   without external or
   cross-tree mutation per `IA-EXT-3`).
   This covers *Cancelling* unwinding or cleanup failures, exceptional Scope
   exit and aggregated **Undelivered Strand Outcome** escalations
   (`[CORE-SCOPE-4]`), wrapper-unwrap suppressed transfer (`[CORE-FAIL-1]` #2),
   and companion-specification failure aggregation.
2. **While Cancelling — Expected Cooperative Cancellation & Interruption
   (Absorbed)**: When stage 3 execution or Scope unwinding under active
   cancellation or Scope Shutdown — including active-cancellation normal body
   return (`[CORE-SCOPE-4]` Part 2), lost-race stage 3 escaping failures on an
   externally cancelled External Completion Handle (`[CORE-SCOPE-7]`), or
   companion-specification Scope-owned **Managed Execution** interrupted by
   Scope Shutdown ([`interop-spi.md`](interop-spi.md)) — unwinds or escapes with
   an **Absorbable Cancellation Signifier** (`InterruptedException`, **Scope
   Shutdown Failure**, or **Cancellation Failure**, directly or after
   `[CORE-FAIL-1]` #2 unwrap normalization), that signifier is absorbed (keeping
   **Timeout Failure** reportable so bounded cleanup timeouts still surface),
   while suppressed entries carried on it (including any transferred during
   unwrap normalization) are normalized per `[CORE-FAIL-1]` #2 and traversed
   recursively and deduplicated — absorbing nested **Absorbable Cancellation
   Signifiers** while routing all remaining non-absorbed suppressed failures to
   items 1 and 3. *(Uncancelled* Running *Strands and ordinary non-cancelled
   Exceptional Scope Exits never run absorption.)*
3. **Hidden Errors Without a Receiver — Escalated to Unhandled Exception
   Handler**: Escalation origin categories preserve any **Terminal** Outcome or
   normal Scope return value and escalate unwrapped exceptions (`[CORE-FAIL-1]`
   #2) to the Execution Tree's **Unhandled Exception Handler** (`[ENV-ERR-1]`)
   without bypassing `[CORE-SCOPE-2]` Scope exit joins:
   * **Undelivered Cancellation Cleanup Failure**: Unexpected non-absorbed
     unwinding or lost-race escaping failures with neither an Outcome receiver
     nor an exiting Scope failure to attach to — such as **Undelivered** `Cancel
     and Discard` Strands at Normal Scope Exit (`[CORE-SCOPE-4]`), externally
     cancelled Top-Level Scope **External Completion Handles**
     (`[CORE-SCOPE-7]`), and abandoned or closed companion-specification scoped
     resources.
   * **Companion Attachment Close Failure**: Exceptions thrown when closing a
     tree-owned **Companion Attachment** (`[INTEROP-SPI-ATTACH-1]`).
   * **Undelivered Strand Outcome**: Aggregated normal-exit escalation when one
     or more **Undelivered** `Unassigned` Strands (or post-snapshot
     **Undelivered** `Await and Report` Strands not in *Succeeded*) remain at
     `[CORE-SCOPE-4]` Post-Barrier Outcome Disposition.
   * **Unhandled Continuation Slice Failure**: All non-absorbed exceptions
     escaping a **Raw Continuation Slice** (`[INTEROP-SPI-SCOPE-1]` #2,
     including unwinding cleanup failures).
   * **Unhandled Callback Turn Failure**: Unexpected exceptions escaping a
     **Permit-Sharing Callback Turn** (`[INTEROP-SPI-PAIRED-1]`).

   *(Passive Environment hooks per `[ENV-HOOK-1]` obey Passive Hook Isolation.)*
