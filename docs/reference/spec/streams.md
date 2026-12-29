# Strands Streaming & Gatherers Specification

This document is the normative semantic specification (`[STREAM-*]`) for
**Scoped Streams** (**Emitted Streams** and **Completion-Order Streams**) and
**Concurrent Stream Gatherers** in **Strands**, building on the
[Core Specification](core.md) (`[CORE-*]`) and
[Environment Specification](environment.md) (`[ENV-*]`). Concrete Java
signatures are documented in [`api-design.md`](../api-design.md), integration
assumptions and non-goals in
[`integration-assumptions.md`](../integration-assumptions.md), illustrative
non-normative Java examples in
[`spec-api-examples/streams.md`](../spec-api-examples/streams.md), internal
runtime mechanics in `architecture.md`, and companion specifications in the
[Specification Index](index.md).

---

## 1. Conceptual Model & Terminology

| Streaming Concept | Normative Definition |
| :--- | :--- |
| **Scoped Stream** | A sequential, single-traversal, pull-consumed stream bound at instantiation to the current *Open* **Owning Scope** (`[CORE-SCOPE-1]`), such as an **Emitted Stream** (`[STREAM-EMIT-*]`) or a **Completion-Order Stream** (`[STREAM-ORDER-1]`). |
| **Emitted Stream** & **Stream Producer** | A **Scoped Stream** whose elements are pushed through an **Emitter** by a user-supplied **Stream Producer** running on an eagerly started internal **Managed Execution** **Strand** (`[CORE-STRAND-2]`, `[CORE-EXEC-6]`) in the stream's **Owning Scope**, whose implicit **Child Scope** serves as the **Producer Child Scope**. |
| **Emitter** | The backpressured FIFO emission channel supplied to a **Stream Producer**, usable within the **Producer Child Scope** or its **Descendant Scopes** (`[CORE-SCOPE-1]`), suspending the calling **Virtual Thread** (`[CORE-EXEC-2]`) when the bounded buffer is full. |
| **Completion-Order Stream** | A pure, non-mutating **Scoped Stream** over a finite sequence of distinct visible **Strands** (`[STREAM-ORDER-1]`) yielding each Strand once as it reaches **Terminal** (`[CORE-EXEC-3]` #4). |
| **Stream Gatherer** | A **Scope-independent, stateless, reusable configuration recipe** (`[CORE-SCOPE-1]` #1, `[STREAM-GATHER-*]`) instantiated per sequential pipeline evaluation in the current *Open* Scope active at evaluation start (its **Evaluation Scope**), mapping upstream elements concurrently across element Strands subject to a **Concurrency Limit**, an ordering mode (**Ordered** encounter-order vs. **Unordered** completion-order), an error mode (**Resilient** Containerized vs. **Fail-Fast** Propagating Outcomes), and an optional per-element **Deadline**. |
| **Concurrency Limit** | A positive bound (`>= 1`, uniform across **Ordered** and **Unordered** modes) bounding total **Non-Terminal** plus unemitted **Terminal** element Strands in a **Stream Gatherer**. |

Calling contexts and guarantee tags ([`core.md`](core.md) §1.4) for streaming
operations:

* **Stateless Recipe Configuration & Gatherer Factory**: **`Any-Thread`** ·
  **`Non-Suspending`**, **`Interrupt-Tolerant`**.
* **Scoped Stream Instantiation**: **`Strands-Thread`** ·
  **`Interrupt-Tolerant`** *(adding **`Self-Causal`** whenever instantiation
  starts an internal **Managed Execution** Strand, as in `[STREAM-EMIT-1]`)*.
* **Explicit Scoped Stream Close, Emission, Pulls & Gatherer Evaluation**:
  **`Strands-Thread`** *(unmarked — may wait/suspend; for close rules see
  `[STREAM-RULES-1]` #4, `[STREAM-EMIT-4]`, `[STREAM-ORDER-1]` #3–#4)*.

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
   empty upstreams, subject to `IA-EXT-6`). Constructs executing user-supplied
   **Managed Execution** (`[CORE-EXEC-6]`) propagate **Logical Context** per
   `[ENV-CTX-1]`; constructs running no user-supplied Managed Execution (such as
   Completion-Order Streams) capture no Logical Context.
2. **Sequential, Pull-Driven Consumption, Single-Traversal & Nullable
   Elements**: All streaming constructs consume elements sequentially and on
   demand via pull-driven traversal (except that an **Emitted Stream**'s
   Producer Strand starts eagerly per `[STREAM-EMIT-1]`). Parallel evaluation is
   unsupported: **Scoped Streams** synchronously reject parallel evaluation at
   or before traversal start
   ([`integration-assumptions.md`](../integration-assumptions.md) `IA-EXT-6`),
   and **Stream Gatherers** are sequential-only stages (`IA-EXT-6`) whose
   per-element and completion callbacks require `[CORE-SCOPE-1]` downward
   visibility of the **Evaluation Scope** and synchronously reject off-Scope
   invocations (subject to `[STREAM-GATHER-2]` and `IA-EXT-6`). Every **Scoped
   Stream** is single-traversal (with an active traversal beginning on the first
   pull per `IA-EXT-6`): a second traversal or starting a traversal after close
   is synchronously rejected, whereas advancing an active traversal after close
   immediately signals normal end-of-stream (`IA-EXT-6`). Every **Scoped
   Stream** is consumable only within `[CORE-SCOPE-1]` downward visibility of
   its **Owning Scope**, checked on every pull before closed or empty fast
   paths. Element-producing streams and gatherers preserve null elements
   faithfully.
3. **Finite Async Bounds & Non-Blocking Pull Interruption**: Asynchronous
   streaming boundaries enforce explicit positive finite bounds (`>= 1`).
   Whenever a consumer Virtual Thread enters a suspending wait already
   interrupted or is interrupted while parked, Strands detaches promptly via
   non-blocking abort/cancellation (never blocking to join at a pull site) and
   signals interruption per `[CORE-FAIL-2]` and `[CORE-FAIL-1]` #1. Except where
   `[STREAM-EMIT-2]` #2–#3 specifies eager interruption checks on emission,
   streaming operations follow `[CORE-FAIL-2]` caller-interrupt preservation
   whenever they complete without raising interruption.
4. **Internal Strand Containment & Scoped Stream Close**: Every internally
   spawned **Managed Execution** Strand (`[CORE-STRAND-2]`) is atomically
   assigned **Scope-Exit Policy** **`Cancel and Discard`** at registration
   (`[CORE-SCOPE-3]`), marking its Outcome **Delivered** (`[CORE-SCOPE-4]`)
   strictly upon accessing that Strand's Outcome for downstream delivery or
   Fail-Fast abort (unconsumed internal Strands remain **Undelivered** and
   follow `[CORE-SCOPE-4]` Part 2). Explicit **Scoped Stream** close is
   **`Strands-Thread`** and requires `[CORE-SCOPE-1]` downward visibility of its
   **Owning Scope** (subject to `[STREAM-EMIT-4]` #1 and `IA-EXT-6`), is
   idempotent, never throws Strand failures (whether primary or unwinding
   cleanup failures), and releases internal stream resources for
   `[CORE-SCOPE-2]` Bounded Runtime Retention (`[STREAM-EMIT-4]`,
   `[STREAM-ORDER-1]` #3–#4).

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
   **discard/release**) in *Schedulable* in the **Owning Scope**, atomically
   assigned **Scope-Exit Policy** **`Cancel and Discard`** at registration
   (`[STREAM-RULES-1]` #4). Because instantiation is
   **`Self-Causal`** ([`core.md`](core.md) §1.4), no producer code runs before
   instantiation returns; once the calling Virtual Thread yields at a
   **Suspension Point**, the Producer Strand may begin running and buffering up
   to buffer capacity elements ahead of consumer pulls before parking on
   backpressure (`[STREAM-EMIT-2]`).
2. **Producer Child Scope**: The Producer Strand's implicit **Child Scope**
   (`[CORE-STRAND-2]`) serves as the **Producer Child Scope**. The producer
   Virtual Thread and any child Strands or **Descendant Scopes** of it may emit
   through the **Emitter** while the Producer Child Scope remains *Open*
   (including during `[CORE-SCOPE-4]` **Normal-Exit Policy Actions**); once it
   enters *Shutting Down* (`[CORE-SCOPE-4]` **Scope Shutdown**), the Emitter
   stops accepting new emissions (`[STREAM-EMIT-2]` #2), while already-parked
   emitters unblock via standard `[CORE-SCOPE-4]` hierarchical Scope Shutdown
   interruption (`IA-SPI-1`), and the Producer Child Scope completes
   `[CORE-SCOPE-4]` close before the Producer Strand enters **Terminal**.
3. **Owning Scope Containment & Bounded Retention Without Explicit Close**:
   When exiting the **Owning Scope** (`[CORE-SCOPE-2]`, `[CORE-SCOPE-4]`)
   reaches **Scope Shutdown** (`[CORE-SCOPE-4]` Part 1 #2), any unclosed
   stream's `Cancel and Discard` Producer Strand undergoes standard
   `[CORE-SCOPE-4]` early termination and uninterruptible **Exit Join** prior to
   Owning Scope termination (`[STREAM-EMIT-2]` #2, `[STREAM-EMIT-4]` #3,
   `IA-SPI-1`). Closed or completed Emitted Streams must be eligible for
   `[CORE-SCOPE-2]` Bounded Runtime Retention before Owning Scope exit.

### `[STREAM-EMIT-2]` Bounded FIFO Backpressure, Scope Guard & Pre-Interrupt

Emitting elements through an **Emitter** enforces Producer-Scope containment,
FIFO ordering, null fidelity (`[STREAM-RULES-1]` #2), and bounded backpressure,
evaluated strictly in the following precedence order:

1. **Downward Producer-Scope Visibility**: Invoking the **Emitter** outside the
   **Producer Child Scope** or its **Descendant Scopes** (`[CORE-SCOPE-1]`) is
   synchronously rejected without mutating stream state.
2. **Closed, Cancelling or Shutting-Down Emissions**: Emissions attempted (or
   waking from suspension) after the stream closes, after the Producer Strand
   enters *Cancelling*, or after the Producer Child Scope enters *Shutting Down*
   — as well as emitters already parked when stream closure stops emission
   (explicit stream close per `[STREAM-EMIT-4]` #2 or pull-site interruption per
   `[STREAM-EMIT-3]`) — clear the caller's interrupted condition
   (`[CORE-FAIL-2]`) and raise `InterruptedException` directly without buffering
   (integrating with `[CORE-FAIL-4]` #2 cooperative unwinding absorption and
   avoiding single-permit livelocks in catch-all producer loops). Already-parked
   emitters during Owning Scope shutdown (`[STREAM-EMIT-1]` #3) or Producer
   Child Scope shutdown (`[STREAM-EMIT-1]` #2) unblock via standard
   `[CORE-SCOPE-4]` hierarchical cancellation or Scope Shutdown interruption
   (`IA-SPI-1`).
3. **Pre-Interrupt Check**: While item #2 does not apply, emission checks
   caller interruption **before** buffering even when below capacity
   (`[CORE-FAIL-2]`): if already interrupted, emission clears its interrupted
   condition and raises `InterruptedException` directly without buffering or
   closing the stream.
4. **Immediate Enqueue (below buffer capacity)**: While open, non-interrupted,
   and below capacity, emission enqueues in FIFO order, unblocks any suspended
   consumer, and returns without waiting for downstream consumption.
5. **Backpressured Suspension (at buffer capacity)**: When buffered unconsumed
   elements equal buffer capacity, emission parks the calling Virtual Thread at
   a **Suspension Point** (`[CORE-EXEC-2]`, `[CORE-EXEC-3]` #5) until downstream
   consumption frees buffer space, stream closure stops emission
   (`[STREAM-EMIT-3]`, `[STREAM-EMIT-4]` #2), or the parked emitter is
   interrupted (including via `[CORE-SCOPE-4]` hierarchical cancellation or
   Scope Shutdown per `[STREAM-EMIT-1]` #2–#3 and `IA-SPI-1`). Upon waking from
   suspension, emission re-checks item #2 before buffering. If interrupted while
   parked while item #2 does not apply, emission clears its interrupted
   condition and raises `InterruptedException` directly (`[CORE-FAIL-2]`)
   without closing the stream, and any other non-interrupted parked emitter
   still unblocks when buffer capacity frees.

### `[STREAM-EMIT-3]` Consumer Suspension, Drain-Before-Failure & Pull Interruption

Consuming an **Emitted Stream** obeys `[STREAM-RULES-1]` #2–#3:

| Stream & Producer State | Normative Consumer Behavior |
| :--- | :--- |
| **Buffer non-empty (stream open)** | Dequeues the oldest buffered element in FIFO order, unblocks a backpressured emitter, and delivers the element immediately. |
| **Buffer empty, Producer Strand Non-Terminal (stream open)** | Parks the consumer Virtual Thread at a **Suspension Point** (`[CORE-EXEC-2]`) until an element is emitted or the Producer Strand reaches **Terminal**. |
| **Stream closed mid-traversal** | Discards any remaining buffered elements and signals normal end-of-stream (`[STREAM-EMIT-4]`). |
| **Producer Strand reaches Terminal (stream open)** | Delivers all elements buffered prior to termination in FIFO order first; once the buffer is empty, performs `[CORE-FAIL-3]` **Propagating Outcome Access** on the Producer Strand (ordered per `[CORE-EXEC-3]` #4 and marking its Outcome **Delivered**): signals normal end-of-stream if **Succeeded**, or propagates the **Failed** Outcome wrapped per `[CORE-FAIL-1]` #1. Any subsequent pull after observing Producer termination signals normal end-of-stream. |
| **Consumer interrupted at suspending wait** | Performs the non-blocking ordered Producer **Cancel** and stream closure (discarding buffered elements, stopping emission, and unblocking emitters) of `[STREAM-EMIT-4]` #2 (without blocking to join) and detaches per `[STREAM-RULES-1]` #3. |

### `[STREAM-EMIT-4]` Scoped Stream Close, Uninterruptible Producer Join & Uniform Cleanup

Explicitly closing an **Emitted Stream** obeys `[STREAM-RULES-1]` #4 and tears
down its Producer Strand:

1. **Downward Owning-Scope Visibility & Fail-Fast Self-Close Rejection**:
   Explicitly closing an Emitted Stream requires `[CORE-SCOPE-1]` downward
   visibility of its **Owning Scope** (`[STREAM-RULES-1]` #4) and additionally
   forbids self-close from the **Producer Child Scope** or any **Descendant
   Scope** of it — calls violating either guard are synchronously rejected
   ([`core.md`](core.md) §1.4; subject to `IA-EXT-6`, which also requires
   acyclic cross-stream explicit close across distinct Producer Child Scope
   hierarchies).
2. **Ordered Cancellation, Stream Closure & Uninterruptible Producer Join**:
   Invokes **Cancel** (`[CORE-STRAND-5]`) on the Producer Strand first, and
   only once `[CORE-STRAND-5]` **Cancel** has completed marks the stream closed
   — discarding unconsumed buffered elements, rejecting new emissions
   (`[STREAM-EMIT-2]` #2), and unblocking suspended emitters — ensuring
   emitter-observed close never races ahead of Producer cancellation to commit a
   Producer unwinding cleanup failure as *Failed* instead of *Cancelled* or
   *Scope Shutdown*. This ordering guarantee governs the Producer Strand;
   independently spawned child Strands emitting inside the Producer Child Scope
   may observe emission stop before the Producer Child Scope enters *Shutting
   Down*. Every non-rejected explicit stream close (subject to `IA-EXT-6` after
   a prior rejected close) — including an explicit close following
   `[STREAM-EMIT-3]` pull-site interruption — waits uninterruptibly at a
   **Suspension Point** (`[CORE-EXEC-2]`, deferring and restoring caller
   interruption per `[CORE-SCOPE-4]` **Exit Join**) until the Producer Strand
   reaches **Terminal**, establishing `[CORE-EXEC-3]` #4 *happens-before*
   visibility and releasing stream references for `[CORE-SCOPE-2]` Bounded
   Runtime Retention.
3. **Uniform Owning-Scope Cleanup Disposition**: Explicit stream close never
   marks the Producer Strand **Delivered** and never throws Producer failures
   (whether primary or unwinding cleanup failures). An unconsumed Producer
   Strand remains **Undelivered** with **`Cancel and Discard`**, so
   `[CORE-SCOPE-4]` Part 2 handles any unexpected non-absorbed unwinding cleanup
   failure (and discards any primary Producer failure) uniformly across explicit
   close, pull interruption, and abandoned streams.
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
   in the Owning Scope is synchronously rejected ([`core.md`](core.md) §1.4),
   with candidate visibility checked against the resolved *Open* Scope.
   Supplying an **empty** candidate sequence is permitted and returns an
   immediately empty stream. The candidate sequence is snapshotted at
   instantiation (subsequent mutations to a caller-owned collection have no
   effect).
2. **Yield Order & Input-Order Ties**: Obeying `[STREAM-RULES-1]` #2, each
   supplied Strand is yielded **once** in completion order
   (earliest-**Terminal** first, establishing `[CORE-EXEC-3]` #4 happens-before
   visibility). Completion order is observed from instantiation; candidates
   already **Terminal** at instantiation break ties deterministically in
   **input order**. When unyielded candidates remain and none is **Terminal**,
   the consumer parks at a **Suspension Point** (`[CORE-EXEC-2]`) until a
   candidate reaches **Terminal** or the consumer is interrupted.
3. **Strict Non-Mutation**: A Completion-Order Stream spawns no Managed
   Execution Strands and **never** reads candidate Outcomes, marks candidates
   **Delivered**, alters candidate **Scope-Exit Policies**, or cancels, times
   out, or interrupts any candidate Strand — across traversal, short-circuiting,
   explicit close, consumer interruption, or Owning Scope exit. Callers remain
   responsible for accounting for all supplied Strands (`[CORE-SCOPE-3]`,
   `[CORE-SCOPE-4]`).
4. **Close, Consumer Interruption & Bounded Retention**: Explicitly closing a
   Completion-Order Stream requires `[CORE-SCOPE-1]` downward visibility of its
   **Owning Scope** and is idempotent (`[STREAM-RULES-1]` #4; subject to
   `IA-EXT-6`): Strands's own stream teardown is non-joining
   and non-mutating (#3) — marking the stream closed, releasing strong
   references to candidate Strands, detaching all candidate completion
   listeners, and releasing Owning Scope tracking references (`[CORE-SCOPE-2]`
   Bounded Runtime Retention; overall close remains unmarked per §1). Consumer
   interruption at a suspending wait performs the same non-joining close and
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
   non-positive **Concurrency Limit** (`< 1`), a null or non-positive
   per-element **Deadline** (`<= 0`), or a null transformation function is
   synchronously rejected ([`core.md`](core.md) §1.4). Pipeline instantiation and
   per-element / completion callbacks obey `[STREAM-RULES-1]` #1–#2 and
   `[STREAM-GATHER-2]`; spawning each element Strand binds to the **Evaluation
   Scope** and requires it to remain *Open*.
2. **Concurrency-Gated Strand Creation & Ordering Modes**: For each upstream
   input element (nullable per `[STREAM-RULES-1]` #2), the gatherer spawns a
   **Managed Execution** **Strand** (`[CORE-STRAND-2]`, `[CORE-EXEC-6]`) in the
   **Evaluation Scope** (capturing the evaluating Virtual Thread's active
   Logical Context per `[ENV-CTX-1]` #1–#3), atomically assigned **Scope-Exit
   Policy** **`Cancel and Discard`** at registration (`[STREAM-RULES-1]` #4),
   mapping the element to one output value (which may be null). Outcome
   **Delivered** semantics follow `[STREAM-RULES-1]` #4 uniformly across
   **Ordered** and **Unordered** modes:
   * **Single Concurrency Bound, Opportunistic Draining & Post-Spawn Gating**:
     Total **Non-Terminal** plus unemitted **Terminal** element Strands never
     exceeds **Concurrency Limit**. On every upstream element ingestion
     (opportunistically **before** spawning the incoming element Strand) and at
     upstream end-of-stream, the gatherer drains all eligible
     already-**Terminal** element Strands (ordered per `[CORE-EXEC-3]` #4). If
     spawning an incoming element fills **Concurrency Limit**, the consumer
     parks at a **Suspension Point** (`[CORE-EXEC-2]`) when no eligible element
     is already **Terminal** until at least one eligible element reaches
     **Terminal** and then drains all eligible already-**Terminal** elements
     (dropping active/unemitted count below **Concurrency Limit**) before
     requesting the next upstream element — avoiding extra upstream pull-ahead
     on short-circuit and preventing slow or blocking upstreams from stalling
     delivery of completed elements. Otherwise the consumer parks only when
     draining remaining elements at upstream end-of-stream while no eligible
     element is already **Terminal**.
   * **Ordered (Encounter-Order Default)**: Drains consecutive
     already-**Terminal** head-of-line element Strands in encounter order,
     parking on head-of-line **Terminal** completion while the head-of-line
     element Strand is **Non-Terminal** when gating at **Concurrency Limit** or
     draining at upstream end-of-stream.
   * **Unordered**: Drains already-**Terminal** element Strands in completion
     order (earliest-**Terminal** first), parking while no unemitted element
     Strand is already **Terminal** until any remaining element Strand reaches
     **Terminal** when gating at **Concurrency Limit** or draining at upstream
     end-of-stream.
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
  delivering elements downstream in either **Fail-Fast** or **Resilient** mode,
  downstream short-circuiting, or consumer interruption at a suspending wait
  (`[STREAM-RULES-1]` #3) — the per-pipeline gatherer instance transitions
  irreversibly into a terminal aborted state, invokes non-blocking **Cancel**
  (`[CORE-STRAND-5]`) on all remaining buffered and active element Strands, and
  releases tracking references and completion listeners for `[CORE-SCOPE-2]`
  Bounded Runtime Retention without marking any unconsumed element Strand
  **Delivered**. Once aborted, any subsequent in-Scope per-element or completion
  callback (such as end-of-stream finalization invoked after downstream
  short-circuit) stops normally without further spawning, awaiting,
  **Delivered** marking, or downstream emission; whether a post-abort off-Scope
  callback stops normally or rejects off-Scope is unspecified (`IA-EXT-6`).
* **Failure Wrapping & Unobserved Aborts**: Fail-Fast element failures
  (`[CORE-FAIL-3]`) and consumer interruption (`[STREAM-RULES-1]` #3) propagate
  wrapped per `[CORE-FAIL-1]` #1; direct downstream exceptions, synchronous
  element-Strand spawn failures, and off-Scope callback rejections
  (`[STREAM-RULES-1]` #2) propagate unwrapped (not a wrapping boundary under
  `[CORE-FAIL-1]` #1). Upstream exceptions, synchronous element-Strand spawn
  failures, or abandoned partial traversals rely on **Evaluation Scope** exit
  (`[CORE-SCOPE-2]`, `[CORE-SCOPE-4]`) to cancel and join remaining `Cancel and
  Discard` element Strands.

### `[STREAM-GATHER-3]` Non-Starving Per-Element Deadlines

Configuring a strictly positive per-element **Deadline** (`> 0`) on a **Stream
Gatherer** defines a companion-specification deadline (`[CORE-STRAND-1]`)
bounding the lifetime of each started element Strand:

* Each element's Deadline starts when its element Strand is spawned in
  *Schedulable* (after acquiring a **Concurrency Limit** slot per
  `[STREAM-GATHER-1]`, so pre-launch backpressure does not consume the element's
  Deadline).
* Per-element Deadlines obey **Non-Starving Deadlines** (`[CORE-EXEC-1]`) and
  `[CORE-SCOPE-2]` Bounded Runtime Retention once the element Strand reaches
  **Terminal**. If the element Strand is still **Non-Terminal** when its
  Deadline expires, Strands invokes `[CORE-STRAND-1]` **Early-Termination
  Initiation** (*Timed Out*), and the gatherer waits for **Terminal** (ordered
  per `[CORE-EXEC-3]` #4) before downstream delivery or Fail-Fast abort
  (`[STREAM-GATHER-1]`, `[STREAM-GATHER-2]`).
