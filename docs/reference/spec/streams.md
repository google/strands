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
| **Scoped Stream** | A sequential, single-traversal, pull-consumed stream bound at instantiation to the current *Open* **Owning Scope** (`[CORE-SCOPE-1]`) — either an **Emitted Stream** (`[STREAM-EMIT-*]`) or a **Completion-Order Stream** (`[STREAM-ORDER-1]`). |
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
   per-element and completion callbacks synchronously reject off-Scope or
   concurrent invocations (`[CORE-SCOPE-1]`). Every **Scoped Stream** is
   single-traversal (a second traversal, starting a traversal after close, or
   overlapping concurrent pulls on the same stream are synchronously rejected)
   and consumable only within `[CORE-SCOPE-1]` downward visibility of its
   **Owning Scope** (checked on every pull before closed or empty fast paths).
   Element-producing streams and gatherers preserve null elements faithfully.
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
   **Scoped Stream** close is unscoped (callable from any thread), idempotent,
   and never throws Strand unwinding cleanup failures: resource-owning stream
   close joins its Producer Strand uninterruptibly to establish `[CORE-EXEC-3]`
   #4 *happens-before* (synchronously rejecting self-close per
   `[STREAM-EMIT-4]`); non-owning stream close is non-blocking and releases
   candidate references for `[CORE-SCOPE-2]` Bounded Runtime Retention.

---

## 3. Emitted Streams (`[STREAM-EMIT-*]`)

### `[STREAM-EMIT-1]` Instantiation, Eager Producer Strand & Containment

Following `[STREAM-RULES-1]`, instantiating an **Emitted Stream** validates all
preconditions — current *Open* Scope, positive buffer capacity (`>= 1`), and
non-null Stream Producer — **before** invoking `[ENV-CTX-1]` #1 Logical Context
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
   closed/stopped, unblocks suspended emitters and consumers, and joins the
   Producer Strand prior to Owning Scope termination (`[STREAM-EMIT-4]` #2–#3).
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
   the stream closes or the Producer Child Scope enters *Shutting Down* clear
   the caller's interrupted condition (`[CORE-FAIL-2]`) and raise
   `InterruptedException` directly without buffering.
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
| **Consumer interrupted at suspending wait** | Performs the non-blocking buffer-clearing, unblocking, and **Cancel** portion of `[STREAM-EMIT-4]` #2 (without joining) and detaches per `[STREAM-RULES-1]` #3. |

### `[STREAM-EMIT-4]` Unscoped Stream Close, Uninterruptible Producer Join & Uniform Cleanup

Explicitly closing an **Emitted Stream** is unscoped (callable from any thread
outside the Producer Child Scope hierarchy), idempotent, and tears down its
Producer Strand:

1. **Fail-Fast Self-Close Rejection**: Explicitly closing an Emitted Stream from
   a Virtual Thread executing in the **Producer Child Scope** or any
   **Descendant Scope** of it is synchronously rejected without mutating stream
   state ([`core.md`](core.md) §1.4), preventing self-deadlock and keeping
   stream close's termination postcondition uniform.
2. **Buffer Clearing, Non-Blocking Cancellation & Uninterruptible Producer
   Join**: Marks the stream closed, discards unconsumed buffered elements,
   unblocks suspended emitters and consumers, invokes **Cancel**
   (`[CORE-STRAND-5]`) on the Producer Strand, and waits uninterruptibly (at a
   **Suspension Point** per `[CORE-EXEC-2]` when on a Virtual Thread in the
   tree, deferring and restoring caller interruption per `[CORE-SCOPE-4]` **Exit
   Join**) until the Producer Strand reaches **Terminal** — establishing
   `[CORE-EXEC-3]` #4 *happens-before* visibility and releasing stream
   references for `[CORE-SCOPE-2]` Bounded Runtime Retention. Advancing an
   active traversal after stream close immediately signals normal end-of-stream
   (while starting a new traversal on an already-closed stream is rejected per
   `[STREAM-RULES-1]` #2). *(Pull-site interruption in `[STREAM-EMIT-3]`
   performs only the non-blocking buffer-clearing, unblocking, and **Cancel**
   portion without joining.)*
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

1. **Instantiation Preconditions & Candidate Snapshot**: Calling outside a
   current *Open* Scope, supplying a null candidate collection, supplying any
   null candidate, supplying any candidate lacking `[CORE-SCOPE-1]` downward
   **Outcome Access** visibility in the Owning Scope, or supplying **duplicate
   Strand identities**
   is synchronously rejected ([`core.md`](core.md) §1.4). Supplying an **empty**
   candidate sequence is permitted and returns an immediately empty stream
   without suspending. The candidate sequence is snapshotted at instantiation
   (subsequent mutations to a caller-owned collection have no effect).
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
   #4): it marks the stream closed, unblocks any suspended pull (so both woken
   pulls and subsequent pulls on that traversal signal normal end-of-stream;
   starting a new traversal after close is rejected per `[STREAM-RULES-1]` #2),
   and releases strong references to candidate Strands (`[CORE-SCOPE-2]`
   Bounded Runtime Retention). Consumer interruption at a suspending wait marks
   the stream closed, releases candidate references, and detaches per
   `[STREAM-RULES-1]` #3. Upon the Owning Scope reaching *Terminated*
   (`[CORE-SCOPE-4]`), any remaining candidate completion listeners and Owning
   Scope tracking references for unclosed streams are released
   (`[CORE-SCOPE-2]`; once all candidates are **Terminal**, Owning Scope
   tracking references may already be released ahead of Scope termination).

---

## 5. Concurrent Stream Gatherers (`[STREAM-GATHER-*]`)

### `[STREAM-GATHER-1]` Recipes, Bounded Concurrency, Opportunistic Draining & Modes

Following `[STREAM-RULES-1]`, constructing a **Stream Gatherer** produces a
stateless, reusable configuration recipe instantiated per sequential pipeline
evaluation in the current *Open* **Evaluation Scope**:

1. **Recipe Preconditions & Evaluation-Scope Instantiation**: Constructing or
   configuring a Stream Gatherer requires no current Scope and is safely
   reusable across sequential pipelines and Scopes. Configuring a non-positive
   **Concurrency Limit** (`< 1`), configuring a null or negative per-element
   **Deadline**, or supplying a null transformation function is synchronously
   rejected ([`core.md`](core.md) §1.4). Pipeline instantiation obeys
   `[STREAM-RULES-1]` #1–#2 (rejecting out-of-Scope evaluation or non-*Open*
   Evaluation Scopes eagerly even on empty upstreams), and per-element and
   completion callbacks validate `[CORE-SCOPE-1]` downward visibility and reject
   concurrent or re-entrant invocations per `[STREAM-GATHER-2]`.
2. **Concurrency-Gated Strand Creation & Ordering Modes**: For each upstream
   input element (nullable per `[STREAM-RULES-1]` #2), the gatherer spawns an
   **Active** **Managed Execution** **Strand** (`[CORE-STRAND-2]`,
   `[CORE-EXEC-6]`) in the **Evaluation Scope** (capturing the evaluating
   Virtual Thread's active Logical Context per `[ENV-CTX-1]` #1–#3) with
   **`Cancel and Discard`** (`[STREAM-RULES-1]` #4), mapping the element to one
   output value (which may be null). Outcome **Delivered** semantics follow
   `[STREAM-RULES-1]` #4 uniformly across **Ordered** and **Unordered** modes:
   * **Single Concurrency Bound**: Total **Non-Terminal** plus unemitted
     **Terminal** element Strands never exceeds **Concurrency Limit**. The
     consumer parks at a **Suspension Point** (`[CORE-EXEC-2]`) only when at
     **Concurrency Limit** or draining remaining elements at upstream
     end-of-stream.
   * **Ordered (Encounter-Order Default)**: Buffers up to **Concurrency Limit**
     element Strands in encounter order. On every upstream element ingestion
     (opportunistically **before** spawning the incoming element Strand) and at
     upstream end-of-stream, drains consecutive already-**Terminal**
     head-of-line Strands in encounter order (ordered per `[CORE-EXEC-3]` #4).
     When at **Concurrency Limit** or draining at upstream end-of-stream, awaits
     **Terminal** head-of-line completion.
   * **Unordered**: On every upstream element ingestion (opportunistically
     **before** spawning the incoming element Strand) and at upstream
     end-of-stream, drains **Terminal** element Strands in completion order
     (earliest-**Terminal** first, ordered per `[CORE-EXEC-3]` #4). When at
     **Concurrency Limit** or draining at upstream end-of-stream, parks until
     any **Non-Terminal** element Strand reaches **Terminal**.
3. **Error Modes**:
   * **Resilient Mode (Containerized Outcomes)**: Never aborts sibling
     elements when an element Strand fails; emits one **Containerized**
     **Outcome** (`[CORE-FAIL-3]`) per input element.
   * **Fail-Fast Mode (Propagating Outcomes)**: Performs **Propagating
     Outcome Access** (`[CORE-FAIL-3]`), emitting unwrapped **Succeeded** values
     downstream and aborting the pipeline upon flushing the first **Failed**
     element (`[STREAM-GATHER-2]`).

### `[STREAM-GATHER-2]` Failure, Short-Circuit & Interruption Cancellation

Stream Gatherers enforce structured non-blocking **Cancel** propagation
(`[CORE-STRAND-5]`) across in-flight element Strands:

* **Resilient Isolation**: In **Resilient Mode**, an element transformation
  failure transitions only that element's Strand to a **Failed** Outcome
  (`[CORE-STRAND-1]`, `[CORE-FAIL-1]`) without cancelling sibling element
  Strands.
* **Abort & Short-Circuit Cancellation**: Whenever evaluation aborts early — due
  to (a) **Propagating Outcome Access** (`[CORE-FAIL-3]`) of a **Failed**
  element Strand in **Fail-Fast Mode** (at head-of-line in **Ordered** mode or
  in completion order in **Unordered** mode), (b) an unhandled exception while
  delivering elements downstream (aborting both **Fail-Fast** and **Resilient**
  modes), (c) downstream short-circuiting, (d) consumer interruption at a
  suspending wait (`[STREAM-RULES-1]` #3), (e) a synchronous element-Strand
  spawn failure (such as `[ENV-CTX-1]` #1 Logical Context capture failure,
  **Backing Executor** rejection per `[ENV-SCHED-1]`, or **Evaluation Scope** no
  longer *Open*), or (f) an off-Scope or concurrent/re-entrant per-element or
  completion callback (`[STREAM-RULES-1]` #2) — the gatherer unconditionally
  invokes non-blocking **Cancel** (`[CORE-STRAND-5]`) on all remaining buffered
  and active element Strands (unlike pure precondition rejection in
  [`core.md`](core.md) §1.4, mid-evaluation callback rejection (f) cancels
  already-spawned element Strands before throwing). For (a) Fail-Fast element
  Strand failures (`[CORE-FAIL-3]`) and (d) consumer interruption
  (`[STREAM-RULES-1]` #3), the failure propagates wrapped per `[CORE-FAIL-1]`
  #1; for (b) direct downstream exceptions, (e) synchronous spawn failures, and
  (f) off-Scope or concurrent/re-entrant callback rejections, the exception
  propagates as-is without additional wrapping (not a wrapping boundary under
  `[CORE-FAIL-1]` #1). Upstream exceptions or abandoned partial traversals rely
  on **Evaluation Scope** exit (`[CORE-SCOPE-2]`, `[CORE-SCOPE-4]`) to cancel
  and join remaining `Cancel and Discard` element Virtual Threads.

### `[STREAM-GATHER-3]` Non-Starving Per-Element Deadlines

Configuring a non-negative per-element **Deadline** (`>= 0`) on a **Stream
Gatherer** defines a companion-specification deadline (`[CORE-STRAND-1]`)
bounding the lifetime of each started element Strand (`0` immediately initiates
*Timed Out* on the newly started Active element Strand — never indicating "no
timeout"):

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
