# Strands Streaming & Gatherers Specification

This document is the normative semantic specification (`[STREAM-*]`) for
**Scoped Streams** (**Emitted Streams** and **Completion-Order Streams**) and
**Concurrent Stream Gatherers** in **Strands**, building on the
[Core Specification](core.md) (`[CORE-*]`) and
[Environment Specification](environment.md) (`[ENV-*]`). Concrete Java
signatures are documented in [`api-design.md`](../api-design.md), illustrative non-normative
Java examples in [`spec-api-examples/streams.md`](../spec-api-examples/streams.md), internal runtime mechanics
in `architecture.md`, and companion specifications in the
[Specification Index](index.md).

---

## 1. Conceptual Model & Terminology

| Streaming Concept | Normative Definition |
| :--- | :--- |
| **Scoped Stream** | A sequential, single-traversal, pull-consumed stream bound at instantiation to the current *Open* **Owning Scope** (`[CORE-SCOPE-1]`), such as an **Emitted Stream** (`[STREAM-EMIT-*]`) or a **Completion-Order Stream** (`[STREAM-ORDER-1]`). |
| **Emitted Stream** & **Stream Producer** | A **Scoped Stream** whose elements are pushed through an **Emitter** by a user-supplied **Stream Producer** running on an eagerly started internal **Managed Execution** **Strand** (`[CORE-STRAND-2]`, `[CORE-EXEC-6]`) in the stream's **Owning Scope**, whose implicit **Child Scope** serves as the **Producer Child Scope**. |
| **Emitter** | The backpressured FIFO emission channel supplied to a **Stream Producer**, usable within the **Producer Child Scope** or its **Descendant Scopes** (`[CORE-SCOPE-1]`), suspending the calling **Virtual Thread** (`[CORE-EXEC-2]`) when the bounded buffer is full. |
| **Completion-Order Stream** | A pure, non-mutating **Scoped Stream** over a finite sequence of distinct visible **Strands** (`[STREAM-ORDER-1]`) yielding each Strand once as it reaches **Terminal** (`[CORE-EXEC-3]` #4). |
| **Stream Gatherer** | A **Scope-independent, stateless, reusable configuration recipe** (`[CORE-SCOPE-1]` #1, `[STREAM-GATHER-*]`) instantiated per sequential pipeline evaluation in the current *Open* **Evaluation Scope**, mapping upstream elements concurrently across element Strands subject to a **Concurrency Limit**, an ordering mode (**Ordered** vs. **Unordered**), an error mode (**Resilient** vs. **Fail-Fast**), and an optional per-element **Deadline**. |
| **Concurrency Limit** | A positive bound (`>= 1`, uniform across **Ordered** and **Unordered** modes) bounding total **Non-Terminal** plus unemitted **Terminal** element Strands in a **Stream Gatherer**. |

---

## 2. General Streaming Rules (`[STREAM-RULES-*]`)

### `[STREAM-RULES-1]` Common Streaming & Gatherer Invariants

All **Scoped Streams**, **Stream Gatherers**, and future streaming constructs
obey four shared invariants:

1. **Recipe vs. Instantiation & Logical Context (`[CORE-SCOPE-1]` #1,
   `[ENV-CTX-1]`)**: **Scoped Streams** bind the current *Open* **Owning Scope**
   at instantiation; stateless reusable stage recipes (**Stream Gatherers**)
   hold no Scope at construction and instantiate eagerly in the current *Open*
   **Evaluation Scope** when a sequential pipeline begins evaluating (even on
   empty upstreams). Constructs executing user-supplied **Managed Execution**
   (`[CORE-EXEC-6]`) propagate **Logical Context** per `[ENV-CTX-1]`;
   constructs running no user-supplied Managed Execution (such as
   Completion-Order Streams) capture no Logical Context.
2. **Sequential, Pull-Driven Consumption, Single-Traversal & Nullable
   Elements**: All streaming constructs consume elements sequentially and on
   demand via pull-driven traversal (while an **Emitted Stream**'s Producer
   Strand starts eagerly at instantiation per `[STREAM-EMIT-1]` and may buffer
   up to capacity ahead of pulls once the calling Virtual Thread suspends).
   Parallel evaluation is unsupported: **Scoped Streams** synchronously reject
   parallel mode, and **Stream Gatherers** are sequential-only stages whose
   per-element and completion callbacks require `[CORE-SCOPE-1]` downward
   visibility of the **Evaluation Scope** and reject off-Scope or
   concurrent/re-entrant invocations (checked before post-abort stop fast paths,
   cancelling in-flight element Strands per `[STREAM-GATHER-2]`). Every **Scoped
   Stream** is
   single-traversal (a second traversal, starting a traversal after close, or
   overlapping concurrent pulls on the same stream are synchronously rejected;
   advancing an active traversal after close immediately signals normal
   end-of-stream) and consumable only within `[CORE-SCOPE-1]` downward
   visibility of its **Owning Scope** (checked on every pull before closed or
   empty fast paths). Element-producing streams and gatherers preserve null
   elements faithfully.
3. **Finite Async Bounds & Non-Blocking Pull Interruption**: Asynchronous
   streaming boundaries enforce explicit positive finite bounds (`>= 1`).
   Whenever a consumer Virtual Thread enters a suspending wait already
   interrupted or is interrupted while parked, Strands detaches promptly via
   non-blocking abort/cancellation (never blocking to join at a pull site) and
   signals interruption per `[CORE-FAIL-2]` (clearing the interrupted condition
   if raising raw `InterruptedException`, or restoring the consumer Virtual
   Thread's interrupted condition and wrapping `InterruptedException` in a
   single failure-propagation wrapper per `[CORE-FAIL-1]` #1 where the streaming
   boundary cannot raise raw interruption).
4. **Internal Strand Containment & Unscoped Stream Close**: Every internally
   spawned **Managed Execution** Strand (`[CORE-STRAND-2]`) uses **Scope-Exit
   Policy** **`Cancel and Discard`** (`[CORE-SCOPE-3]`), marking its Outcome
   **Delivered** (`[CORE-SCOPE-4]`) strictly upon accessing that Strand's
   Outcome for downstream delivery or Fail-Fast abort (unconsumed internal
   Strands remain **Undelivered** and follow `[CORE-SCOPE-4]` Part 2). Explicit
   **Scoped Stream** close is unscoped (callable from any thread, subject to
   self-close rejection for resource-owning streams per `[STREAM-EMIT-4]` #1),
   idempotent, never throws Strand unwinding cleanup failures, and releases
   internal stream resources for `[CORE-SCOPE-2]` Bounded Runtime Retention
   (resource-owning stream close joins its Producer Strand uninterruptibly per
   `[STREAM-EMIT-4]`; non-owning stream close is non-blocking per
   `[STREAM-ORDER-1]` #4).

---

## 3. Emitted Streams (`[STREAM-EMIT-*]`)

### `[STREAM-EMIT-1]` Instantiation, Eager Producer Strand & Containment

Following `[STREAM-RULES-1]`, instantiating an **Emitted Stream** validates all
preconditions — non-null Stream Producer, positive buffer capacity (`>= 1`), and
current *Open* Scope — **before** invoking `[ENV-CTX-1]` #1 Logical Context
capture (failing any precondition or capture synchronously rejects without
mutating Scope state per [`core.md`](core.md) §1.4):

1. **Eager *Schedulable* Producer Strand Start**: Instantiation eagerly starts
   an internal **Managed Execution** **Strand** (`[CORE-STRAND-2]`,
   `[CORE-EXEC-6]`, `[ENV-CTX-1]` #1–#3 direct per-execution capture and
   **discard/release**) in *Schedulable* in the **Owning Scope** with **`Cancel
   and Discard`** (`[STREAM-RULES-1]` #4). Because the caller holds the
   Single-Execution Permit (`[CORE-EXEC-1]`), no producer code runs during
   synchronous pipeline assembly; as soon as the calling Virtual Thread yields
   at a **Suspension Point**, the Producer Strand may begin running and
   buffering up to buffer capacity elements ahead of consumer pulls before
   parking on backpressure (`[STREAM-EMIT-2]`).
2. **Producer Child Scope**: The Producer Strand's implicit **Child Scope**
   (`[CORE-STRAND-2]`) serves as the **Producer Child Scope**. The producer
   Virtual Thread and any child Strands or **Descendant Scopes** of it may emit
   through the **Emitter** while the Producer Child Scope remains *Open*
   (including during `[CORE-SCOPE-4]` **Normal-Exit Policy Actions**); once it
   enters *Shutting Down* (`[CORE-SCOPE-4]` **Scope Shutdown**), the Emitter
   stops accepting new emissions and the Producer Child Scope completes
   `[CORE-SCOPE-4]` close before the Producer Strand enters **Terminal**.
3. **Owning Scope Containment & Bounded Retention Without Explicit Close**:
   When exiting the **Owning Scope** (`[CORE-SCOPE-2]`, `[CORE-SCOPE-4]`)
   reaches its **`Cancel and Discard`** step (on normal exit, *after* `Await and
   Report` siblings complete) or **Scope Shutdown** step (on exceptional exit),
   for any unclosed stream whose Producer Strand is still **Non-Terminal**, it
   initiates early termination on the Producer Strand, marks the stream
   closed/stopped, unblocks suspended emitters and any suspended consumer, and
   joins the Producer Strand prior to Owning Scope termination
   (`[STREAM-EMIT-4]` #2–#3).
   Closed or completed Emitted Streams must be eligible for `[CORE-SCOPE-2]`
   Bounded Runtime Retention before Owning Scope exit.

### `[STREAM-EMIT-2]` Bounded FIFO Backpressure, Scope Guard & Pre-Interrupt

Emitting elements through an **Emitter** enforces Producer-Scope containment,
FIFO ordering, null fidelity (`[STREAM-RULES-1]` #2), and bounded backpressure,
evaluated strictly in the following precedence order:

1. **Downward Producer-Scope Visibility**: Invoking the **Emitter** outside the
   **Producer Child Scope** or its **Descendant Scopes** (`[CORE-SCOPE-1]`) is
   synchronously rejected without mutating stream state.
2. **Closed or Shutting-Down Emissions**: Emissions parked or attempted after
   stream cancellation/shutdown stops emission (explicit stream close per
   `[STREAM-EMIT-4]` #2, pull-site interruption per `[STREAM-EMIT-3]`, Owning
   Scope exit per `[STREAM-EMIT-1]` #3, or the Producer Child Scope entering
   *Shutting Down*) clear the caller's interrupted condition (`[CORE-FAIL-2]`)
   and raise `InterruptedException` directly without buffering.
3. **Pre-Interrupt Check**: While the stream and Producer Child Scope remain
   open, emission checks caller interruption **before** buffering even when
   below capacity (`[CORE-FAIL-2]`): if already interrupted, emission clears
   its interrupted condition and raises `InterruptedException` directly without
   buffering or closing the stream.
4. **Immediate Enqueue (below buffer capacity)**: While open, non-interrupted,
   and below capacity, emission enqueues in FIFO order, unblocks any suspended
   consumer, and returns without suspending.
5. **Backpressured Suspension (at buffer capacity)**: When buffered unconsumed
   elements equal buffer capacity, emission parks the calling Virtual Thread at
   a **Suspension Point** (`[CORE-EXEC-2]`, `[CORE-EXEC-3]` #5) until downstream
   consumption frees buffer space or the stream closes/stops. If interrupted
   while parked and the stream remains open, emission clears its interrupted
   condition and raises `InterruptedException` directly (`[CORE-FAIL-2]`)
   without closing the stream (ensuring any other non-interrupted parked
   emitter still unblocks when buffer capacity frees).

### `[STREAM-EMIT-3]` Consumer Suspension, Drain-Before-Failure & Pull Interruption

Consuming an **Emitted Stream** obeys `[STREAM-RULES-1]` #2–#3:

| Stream & Producer State | Normative Consumer Behavior |
| :--- | :--- |
| **Buffer non-empty (stream open)** | Dequeues the oldest buffered element in FIFO order, unblocks a backpressured emitter (ensuring a remaining non-interrupted parked emitter still unblocks even if another aborts on interruption), and delivers the element without suspending. |
| **Buffer empty, Producer Strand Non-Terminal (stream open)** | Parks the consumer Virtual Thread at a **Suspension Point** (`[CORE-EXEC-2]`) until an element is emitted, the Producer Strand reaches **Terminal**, or the stream closes. |
| **Stream closed mid-traversal** | Discards any remaining buffered elements and signals normal end-of-stream (`[STREAM-EMIT-4]`). |
| **Producer Strand reaches Terminal (stream open)** | Delivers all elements buffered prior to termination in FIFO order first; once the buffer is empty, performs `[CORE-FAIL-3]` **Propagating Outcome Access** on the Producer Strand (ordered per `[CORE-EXEC-3]` #4 and marking its Outcome **Delivered**): signals normal end-of-stream if **Succeeded**, or propagates the **Failed** Outcome wrapped per `[CORE-FAIL-1]` #1 (any subsequent pull after observing Producer termination signals normal end-of-stream). |
| **Consumer interrupted at suspending wait** | Performs the non-blocking consumer closure, ordered Producer **Cancel**, and emission-stop / emitter-unblock of `[STREAM-EMIT-4]` #2 (without blocking to join) and detaches per `[STREAM-RULES-1]` #3. |

### `[STREAM-EMIT-4]` Unscoped Stream Close, Uninterruptible Producer Join & Uniform Cleanup

Explicitly closing an **Emitted Stream** is unscoped (callable from any thread
outside the Producer Child Scope hierarchy), idempotent, and tears down its
Producer Strand:

1. **Fail-Fast Self-Close Rejection**: Explicitly closing an Emitted Stream from
   a Virtual Thread executing in the **Producer Child Scope** or any
   **Descendant Scope** of it is synchronously rejected without mutating stream
   state ([`core.md`](core.md) §1.4) — even if the stream is already closed —
   preventing self-deadlock and keeping stream close's termination postcondition
   uniform.
2. **Consumer Closure, Ordered Cancellation & Uninterruptible Producer Join**:
   Marks the stream closed to consumers (discarding unconsumed buffered elements
   and unblocking any suspended consumer so subsequent pulls cannot observe
   Producer termination as open or mark the Producer Strand **Delivered**),
   invokes **Cancel** (`[CORE-STRAND-5]`) on the Producer Strand, and stops
   emission — both rejecting new emissions (`[STREAM-EMIT-2]` #2) and unblocking
   suspended emitters — only once the Producer Strand has entered *Cancelling*
   (or is already **Terminal**), ensuring emitter-observed close never races
   ahead of Producer cancellation to commit a Producer unwinding cleanup failure
   as *Failed* instead of *Cancelled* or *Scope Shutdown*. *(This ordering
   guarantee governs the Producer Strand; independently spawned child Strands
   emitting inside the Producer Child Scope may observe emission stop before the
   Producer Child Scope enters Shutting Down.)* Every non-rejected explicit
   stream close — including concurrent close calls and an explicit close
   following `[STREAM-EMIT-3]` pull-site interruption — waits uninterruptibly
   (at a **Suspension Point** per `[CORE-EXEC-2]` when on a Virtual Thread in
   the tree, deferring and restoring caller interruption per `[CORE-SCOPE-4]`
   **Exit Join**) until the Producer Strand reaches **Terminal**, establishing
   `[CORE-EXEC-3]` #4 *happens-before* visibility and releasing stream
   references for `[CORE-SCOPE-2]` Bounded Runtime Retention.
3. **Uniform Owning-Scope Cleanup Disposition**: Explicit stream close never
   marks the Producer Strand **Delivered** and never throws Producer unwinding
   cleanup failures. An unconsumed Producer Strand remains **Undelivered** with
   **`Cancel and Discard`**, so `[CORE-SCOPE-4]` Part 2 handles any unexpected
   non-absorbed unwinding cleanup failure uniformly across explicit close, pull
   interruption, and abandoned streams (`[CORE-FAIL-4]` #1 attachment on
   exceptional Owning Scope exit; `[ENV-ERR-1]` **Undelivered Cancellation
   Cleanup Failure** escalation on normal Owning Scope exit).
4. **Short-Circuiting Without Close**: Stopping consumption early without
   closing the stream leaves the Producer Strand running or parked until the
   stream is closed or its **Owning Scope** exits (`[STREAM-EMIT-1]`).

---

## 4. Completion-Order Streams (`[STREAM-ORDER-*]`)

### `[STREAM-ORDER-1]` Pure Non-Mutating Completion-Order Stream

Following `[STREAM-RULES-1]`, instantiating a **Completion-Order Stream** binds
a **Scoped Stream** over a finite sequence of candidate Strands to the current
*Open* **Owning Scope**:

1. **Instantiation Preconditions & Candidate Snapshot**: Supplying a null
   candidate collection, supplying any null candidate, supplying **duplicate
   Strand identities**, calling outside a current *Open* Scope, or supplying
   any candidate lacking `[CORE-SCOPE-1]` downward **Outcome Access** visibility
   in the Owning Scope is synchronously rejected ([`core.md`](core.md) §1.4;
   argument validation precedes Scope-state checks with element preconditions
   evaluated in input order, and visibility checked against the resolved *Open*
   Scope). Supplying an **empty** candidate sequence
   is permitted and returns an immediately empty stream without suspending. The
   candidate sequence is snapshotted at instantiation (subsequent mutations to a
   caller-owned collection have no effect).
2. **Yield Order & Input-Order Ties**: Obeying `[STREAM-RULES-1]` #2, each
   supplied Strand is yielded **once** in completion order
   (earliest-**Terminal** first, establishing `[CORE-EXEC-3]` #4 happens-before
   visibility). Completion order is observed from instantiation; candidates
   already **Terminal** at instantiation break ties deterministically in
   **input order**. When unyielded candidates remain and none is **Terminal**,
   the consumer parks at a **Suspension Point** (`[CORE-EXEC-2]`) until a
   candidate reaches **Terminal**, the stream closes, or the consumer is
   interrupted.
3. **Strict Non-Mutation**: A Completion-Order Stream spawns no Managed
   Execution Strands and **never** reads candidate Outcomes, marks candidates
   **Delivered**, alters candidate **Scope-Exit Policies**, or cancels, times
   out, or interrupts any candidate Strand — across traversal, short-circuiting,
   explicit close, consumer interruption, or Owning Scope exit. Callers remain
   responsible for accounting for all supplied Strands (`[CORE-SCOPE-3]`,
   `[CORE-SCOPE-4]`).
4. **Close, Consumer Interruption & Bounded Retention**: Explicitly closing a
   Completion-Order Stream is idempotent and non-blocking (`[STREAM-RULES-1]`
   #4): it marks the stream closed, unblocks any suspended pull
   (`[STREAM-RULES-1]` #2), releases strong references to candidate Strands,
   detaches all candidate completion listeners, and releases Owning Scope
   tracking references (`[CORE-SCOPE-2]` Bounded Runtime Retention). Consumer
   interruption at a suspending wait performs the same non-blocking close and
   cleanup, and detaches per `[STREAM-RULES-1]` #3. For unclosed streams, Owning
   Scope tracking references must be released once all candidates reach
   **Terminal** ahead of Scope exit, and any remaining candidate completion
   listeners and Owning Scope tracking references are released upon the Owning
   Scope reaching *Terminated* (`[CORE-SCOPE-4]`, `[CORE-SCOPE-2]`).

---

## 5. Concurrent Stream Gatherers (`[STREAM-GATHER-*]`)

### `[STREAM-GATHER-1]` Recipes, Bounded Concurrency, Opportunistic Draining & Modes

Following `[STREAM-RULES-1]`, a **Stream Gatherer** configures concurrent
element mapping instantiated per sequential pipeline evaluation in the current
*Open* **Evaluation Scope**:

1. **Recipe Preconditions & Evaluation-Scope Instantiation**: Configuring a
   non-positive **Concurrency Limit** (`< 1`), a null or negative per-element
   **Deadline**, or a null transformation function is synchronously rejected
   ([`core.md`](core.md) §1.4). Pipeline instantiation and per-element /
   completion callbacks obey `[STREAM-RULES-1]` #1–#2 (requiring
   `[CORE-SCOPE-1]` downward visibility of the **Evaluation Scope**, while
   spawning each element Strand binds to the **Evaluation Scope** and requires
   it to remain *Open*) and `[STREAM-GATHER-2]`.
2. **Concurrency-Gated Strand Creation & Ordering Modes**: For each upstream
   input element (nullable per `[STREAM-RULES-1]` #2), the gatherer spawns an
   **Active** **Managed Execution** **Strand** (`[CORE-STRAND-2]`,
   `[CORE-EXEC-6]`) in the **Evaluation Scope** (capturing the evaluating
   Virtual Thread's active Logical Context per `[ENV-CTX-1]` #1–#3) with
   **`Cancel and Discard`** (`[STREAM-RULES-1]` #4), mapping the element to one
   output value (which may be null). Outcome **Delivered** semantics follow
   `[STREAM-RULES-1]` #4 uniformly across **Ordered** and **Unordered** modes:
   * **Single Concurrency Bound, Opportunistic Draining & Post-Spawn Gating**:
     Total **Non-Terminal** plus unemitted **Terminal** element Strands never
     exceeds **Concurrency Limit**. On every upstream element ingestion
     (opportunistically **before** spawning the incoming element Strand) and at
     upstream end-of-stream, the gatherer drains eligible already-**Terminal**
     element Strands (ordered per `[CORE-EXEC-3]` #4). If spawning an incoming
     element fills **Concurrency Limit**, the consumer immediately parks at a
     **Suspension Point** (`[CORE-EXEC-2]`) until at least one eligible element
     reaches **Terminal** and drains (dropping active/unemitted count below
     **Concurrency Limit**) before requesting the next upstream element —
     avoiding extra upstream pull-ahead on short-circuit and preventing slow or
     blocking upstreams from stalling delivery of completed elements. Otherwise
     the consumer parks only when draining remaining elements at upstream
     end-of-stream.
   * **Ordered (Encounter-Order Default)**: Drains consecutive
     already-**Terminal** head-of-line element Strands in encounter order,
     parking on head-of-line **Terminal** completion when gating at
     **Concurrency Limit** or draining at upstream end-of-stream.
   * **Unordered**: Drains already-**Terminal** element Strands in completion
     order (earliest-**Terminal** first), parking until any **Non-Terminal**
     element Strand reaches **Terminal** when gating at **Concurrency Limit** or
     draining at upstream end-of-stream.
3. **Error Modes**:
   * **Resilient Mode (Containerized Outcomes)**: Emits one **Containerized**
     **Outcome** (`[CORE-FAIL-3]`) per input element without cancelling sibling
     element Strands when an individual element fails.
   * **Fail-Fast Mode (Propagating Outcomes)**: Performs **Propagating
     Outcome Access** (`[CORE-FAIL-3]`), emitting unwrapped **Succeeded** values
     downstream and aborting the pipeline upon flushing the first **Failed**
     element (`[STREAM-GATHER-2]`).

### `[STREAM-GATHER-2]` Abort Cancellation, Post-Abort State & Failure Propagation

Stream Gatherers enforce structured non-blocking **Cancel** propagation
(`[CORE-STRAND-5]`) and an irreversible post-abort state across in-flight
element Strands:

* **Abort Cancellation & Irreversible Post-Abort State**: Whenever evaluation
  aborts early — due to **Propagating Outcome Access** (`[CORE-FAIL-3]`) of a
  **Failed** element Strand in **Fail-Fast Mode** (head-of-line in **Ordered**
  mode; completion order in **Unordered** mode), an unhandled exception while
  delivering elements downstream (aborting both **Fail-Fast** and **Resilient**
  modes), downstream short-circuiting, consumer interruption at a suspending
  wait (`[STREAM-RULES-1]` #3), a synchronous element-Strand spawn failure, or a
  mid-evaluation off-Scope or concurrent/re-entrant per-element or completion
  callback (`[STREAM-RULES-1]` #2; unlike pure precondition rejection in
  [`core.md`](core.md) §1.4, mid-evaluation callback rejection cancels
  already-spawned element Strands before throwing) — the per-pipeline gatherer
  instance transitions irreversibly into a terminal aborted state serialized
  atomically with element-Strand registration (so no concurrently spawning
  Strand can escape uncancelled), invokes non-blocking **Cancel**
  (`[CORE-STRAND-5]`) on all remaining buffered and active element Strands,
  releases tracking references and completion listeners for `[CORE-SCOPE-2]`
  Bounded Runtime Retention, and unblocks any currently parked consumer Virtual
  Thread without marking any unconsumed element Strand **Delivered**. Off-Scope
  and concurrent/re-entrant callback checks run before the post-abort fast path
  (`[STREAM-RULES-1]` #2); once aborted, any subsequent in-Scope, non-concurrent
  per-element or completion callback (such as end-of-stream finalization invoked
  after downstream short-circuit) and any resuming callback stop normally
  without further spawning, awaiting, **Delivered** marking, or downstream
  emission.
* **Failure Wrapping & Unobserved Aborts**: Fail-Fast element failures
  (`[CORE-FAIL-3]`) and consumer interruption (`[STREAM-RULES-1]` #3) propagate
  wrapped per `[CORE-FAIL-1]` #1; direct downstream exceptions, synchronous
  spawn failures, and off-Scope or concurrent/re-entrant callback rejections
  propagate unwrapped (not a wrapping boundary under `[CORE-FAIL-1]` #1).
  Upstream exceptions or abandoned partial traversals rely on **Evaluation
  Scope** exit (`[CORE-SCOPE-2]`, `[CORE-SCOPE-4]`) to cancel and join remaining
  `Cancel and Discard` element Virtual Threads.

### `[STREAM-GATHER-3]` Non-Starving Per-Element Deadlines

Configuring a non-negative per-element **Deadline** (`>= 0`) on a **Stream
Gatherer** defines a companion-specification deadline (`[CORE-STRAND-1]`)
bounding the lifetime of each started element Strand (`0` initiates *Timed Out*
synchronously before the newly started **Active** element Strand can enter
*Running* — never indicating "no timeout" — ensuring `[CORE-EXEC-6]` #1 skips
Logical Context installation and user transformation code and runs
`[ENV-CTX-1]` #2 **discard/release**):

* Each element's Deadline starts when its element Strand is started (after
  acquiring a **Concurrency Limit** slot per `[STREAM-GATHER-1]`, so pre-launch
  backpressure does not consume the element's Deadline).
* Per-element Deadlines obey **Non-Starving Deadlines** (`[CORE-EXEC-1]`) and
  `[CORE-SCOPE-2]` Bounded Runtime Retention once the element Strand reaches
  **Terminal**. If the element Strand is still **Non-Terminal** when its
  Deadline expires, Strands invokes `[CORE-STRAND-1]` **Early-Termination
  Initiation** (*Timed Out*), and the gatherer waits for **Terminal** (ordered
  per `[CORE-EXEC-3]` #4) before downstream delivery or Fail-Fast abort
  (`[STREAM-GATHER-1]`, `[STREAM-GATHER-2]`).
