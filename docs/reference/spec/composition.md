# Strands Multi-Strand Composition Specification

This document is the normative semantic specification (`[COMP-*]`) for
**Multi-Strand Composition** in **Strands**, building on the
[Core Specification](core.md) (`[CORE-*]`), the
[Environment Specification](environment.md) (`[ENV-*]`), and
**Completion-Order Streams** in the
[Streaming & Gatherers Specification](streams.md) (`[STREAM-ORDER-1]`).
Concrete Java signatures are documented in [`api-design.md`](../api-design.md),
integration assumptions and non-goals in
[`integration-assumptions.md`](../integration-assumptions.md), illustrative
non-normative Java examples in
[`spec-api-examples/composition.md`](../spec-api-examples/composition.md),
internal runtime mechanics in `architecture.md`, and companion specifications in
the [Specification Index](index.md).

---

## 1. Conceptual Model & Terminology

| Composition Concept | Normative Definition |
| :--- | :--- |
| **Composition** | An operation instantiated in the current *Open* **Owning Scope** (`[CORE-SCOPE-1]`) that combines a finite sequence of distinct visible **Candidate Strands** into an ordinary derived **Strand** (default **Scope-Exit Policy** `Unassigned` per `[CORE-SCOPE-3]`), carrying **Outcome Access**, **Early-Terminating Control Action**, and implicit **Scope-Exit Policy** opt-out traits ([`core.md`](core.md) §1.3) across its candidates. |
| **Candidate Strand** | An input **Strand** supplied to a **Composition** satisfying `[CORE-SCOPE-1]` downward **Outcome Access** visibility in the Composition's Owning Scope (`[COMP-RULES-1.1]`). |
| **Composition Mode** | The aggregation policy governing how candidate **Outcomes** decide the derived Strand: **Conjunctive** (All-Successful, `[COMP-ALL-1]`), **Disjunctive** (First-Successful, `[COMP-FIRST-1]`), or **Settlement** (All-Completed, `[COMP-SETTLE-1]`). |

Calling contexts and guarantee tags ([`core.md`](core.md) §1.4) for Composition
operations:

* **Composition Instantiation (`[COMP-RULES-1.1]`)**: **`Strands-Thread`** ·
  **`Interrupt-Tolerant`** *(operations on the returned derived **Strand** obey
  [`core.md`](core.md) §1.3–§1.4)*.

---

## 2. General Composition Rules (`[COMP-RULES-*]`)

### `[COMP-RULES-1]` Shared Composition Invariants

All **Composition Modes** (`[COMP-ALL-1]`, `[COMP-FIRST-1]`,
`[COMP-SETTLE-1]`) obey `[COMP-RULES-1.1]` and `[COMP-RULES-1.2]`:

#### `[COMP-RULES-1.1]` Layering, Execution Envelope, Validation, Retention & Strict Delivery

* **Semantic Layering Over Completion-Order Stream**: Candidate completion-order
  observation, `[CORE-EXEC-3]` #4 happens-before visibility, and deterministic
  **input-order** tie-breaking for candidates already **Terminal** at
  instantiation layer semantically on **Completion-Order Stream**
  (`[STREAM-ORDER-1]`).
* **Ordinary Strand, Specialized-State Reservation & Pure-Coordination
  Lifecycle (`[CORE-STRAND-1]`)**: The composed result is an ordinary **Strand**
  without restricting other callers from accessing or controlling Candidate
  Strands. All candidate **Failed** Outcomes (general or specialized) are
  treated as candidate failures and never place the composed Strand in a
  specialized stop state (`[CORE-STRAND-1]`).
  * *Immediate-Terminal Fast Path*: When already decidable solely from
    candidates already **Terminal** at instantiation evaluated in
    `[STREAM-ORDER-1]` input order, instantiation **may** return an
    **Immediate-Terminal** Strand (`[CORE-STRAND-1]`), synchronously executing
    all pre-terminal decision actions below **before** returning.
  * *Active Pure-Coordination Lifecycle*: Otherwise, instantiation returns an
    **Active** pure-coordination Strand (`[CORE-STRAND-1]`, `[ENV-CTX-1]`),
    whose natural deciding completion (**Outcome Claim** through committing
    **Terminal** per `[CORE-STRAND-1]`) executes under the Single-Execution
    Permit (`[CORE-EXEC-1]`, `[CORE-FAIL-4]` #1) and whose direct
    early-termination finalization commits **Terminal** synchronously or
    asynchronously per `[CORE-STRAND-1]`.
* **Eager Validation & Instantiation (`Strands-Thread` · `Interrupt-Tolerant`
  per [`core.md`](core.md) §1.4)**: Instantiation enforces `[STREAM-ORDER-1]` #1
  eager candidate validation and snapshotting in the current *Open* **Owning
  Scope** before mutating state ([`core.md`](core.md) §1.4; mid-tree **Backing
  Executor** rejections follow `[ENV-SCHED-1]`). Multi-element modes
  (`[COMP-ALL-1]`, `[COMP-SETTLE-1]`) accept empty candidate sequences
  (succeeding with an empty immutable sequence), whereas `[COMP-FIRST-1]`
  rejects empty candidate sequences.
* **Repeatable Sequence Outputs (`[CORE-STRAND-1]`)**: Any multi-element
  Composition mode (`[COMP-ALL-1]`, `[COMP-SETTLE-1]`) resolves to an
  **immutable, repeatable** ordered sequence in **input order** (preserving
  null values where applicable) that remains safely readable across repeated
  **Outcome Access** calls.
* **Decision-Only Candidate Mutation, Pre-Terminal Ordering & Strict Delivery**:
  Instantiating a Composition never alters any candidate's lifecycle state,
  **Scope-Exit Policy**, or **Outcome Delivered** status prior to deciding or
  early termination (`[COMP-RULES-1.2]`). Claiming a Composition decision and
  winning `[CORE-STRAND-1]` Early-Termination Initiation are mutually exclusive.
  Across all paths (**Active** and **Immediate-Terminal**), every pre-terminal
  side effect must complete **before** committing visible **Terminal** state
  (`[CORE-EXEC-3]` #4): on decided paths, `[COMP-FIRST-1]` deferred suppression,
  marking incorporated candidates **Delivered** (`[CORE-SCOPE-4]`) — all
  candidates on full-collection decision, or only the single deciding candidate
  on short-circuit decision, and never if early-terminated before deciding — and
  short-circuit non-joining **Cancel** forwarding (`[COMP-RULES-1.2]`); on
  direct early-termination paths (*Cancelled* or *Timed Out*), non-joining
  **Cancel** forwarding to all snapshotted candidates (`[COMP-RULES-1.2]`); and
  on all paths, **Bounded Runtime Retention** (`[CORE-SCOPE-2]`) — detaching
  completion listeners from still-**Non-Terminal** candidates and releasing
  strong references to Candidate Strands and discarded intermediate outcomes,
  retaining only the memoized **Terminal** Outcome — and `[ENV-OBS-1]`
  completion. Non-deciding candidates are not marked **Delivered** by the
  Composition and follow `[COMP-RULES-1.2]`.

#### `[COMP-RULES-1.2]` Delegated Lifecycle Control & Cancellation Forwarding

Supplying a **Candidate Strand** directly to a **Composition** delegates
cancellation and discard control over that Strand to the Composition (while
`[CORE-SCOPE-2]` structural containment and **Exit Join** remain permanently
with the candidate's **Owning Scope**). Composition never automatically shields
same-Scope or ancestor-Scope candidates; callers retaining an independent
lifecycle for a shared Strand wrap it in a strictly one-way cancellation shield
(`[CORE-STRAND-5]`), so the Composition operates solely on the shield without
affecting the shared Strand's lifecycle state, **Scope-Exit Policy**, or
**Outcome Delivered** status.

Across all Composition modes, candidate **Cancel** forwarding propagates
non-joiningly by Strand identity and synchronously without waiting on unwinding
— before a winning `[CORE-STRAND-1]` **Early-Termination Initiation** returns or
before short-circuit commits **Terminal** (`[CORE-STRAND-1]`):

* **Short-Circuit & Direct Early-Termination Forwarding**: Whenever a
  Composition short-circuits (`[COMP-ALL-1]` first failure, `[COMP-FIRST-1]`
  first success), or on a winning `[CORE-STRAND-1]` **Early-Termination
  Initiation** of the **Non-Terminal** composed Strand into *Cancelled*
  (including Normal-Exit `Cancel and Discard` per `[CORE-SCOPE-4]` Part 1 #2) or
  *Timed Out*, Composition invokes non-joining **Cancel** (`[CORE-STRAND-5]`) on
  **every** candidate (excluding the single deciding candidate on
  short-circuit), regardless of each candidate's **Owning Scope** and including
  any candidate already **Terminal** (transitioning its **Scope-Exit Policy** to
  `Cancel and Discard`).
* **Owning-Scope Shutdown Detachment (No Candidate Cancellation Forwarding)**:
  Obeying `[CORE-SCOPE-5]` **Teardown Isolation** and `[CORE-SCOPE-4]` Part 1 #2
  **Shutdown Order Independence** (suppressing natural decisions on *Shutting
  Down* without prematurely initiating *Scope Shutdown* and deferring
  termination to Pass 1 or Pass 2, with Pass 2 initiating *Scope Shutdown* on
  each owned Composition (detaching without forwarding) — or draining its
  already-won direct early-termination or short-circuit **Cancel** forwarding —
  strictly before initiating *Scope Shutdown* on any of its same-Scope
  candidates, transitively across nested same-Scope Compositions), on a winning
  `[CORE-STRAND-1]` **Early-Termination Initiation** (*Scope Shutdown*) of a
  **Non-Terminal** composed Strand from its Owning Scope's **Scope Shutdown**,
  Composition detaches from all candidates without forwarding **Cancel** to any
  candidate (neither same-Scope nor ancestor-Scope) — allowing the Owning
  Scope's own **Scope Shutdown** to stop same-Scope **Non-Terminal** candidates
  directly into *Scope Shutdown*, preserving any already-**Terminal**
  same-Scope candidates' `[CORE-FAIL-4]` **Reportable Failure(s)** for
  `[CORE-SCOPE-4]` Part 2 Disposition, and leaving ancestor-Scope candidates
  under their own Owning Scope's lifecycle control.

---

## 3. Composition Modes (`[COMP-ALL-*]`, `[COMP-FIRST-*]`, `[COMP-SETTLE-*]`)

### `[COMP-ALL-1]` Conjunctive Composition (All-Successful)

Following `[COMP-RULES-1]`, conjunctive Composition resolves once every
candidate is **Terminal** in *Succeeded* to the repeatable ordered sequence of
all candidates' *Succeeded* values in **input order**:

* **Fail-Fast Short-Circuit**: As soon as any candidate is observed **Terminal**
  in a **Failed** Outcome (per `[COMP-RULES-1.1]`), Composition forwards
  non-joining **Cancel** (`[COMP-RULES-1.2]`) to all other candidates and enters
  general *Failed* with that deciding candidate's unwrapped failure cause
  (`[CORE-FAIL-1]` #2).

### `[COMP-FIRST-1]` Disjunctive Composition (First-Successful)

Following `[COMP-RULES-1]`, disjunctive Composition resolves to the value of the
first candidate observed **Terminal** in *Succeeded*:

* **Empty Candidate Sequence**: Synchronously rejected as an argument
  precondition ([`core.md`](core.md) §1.4).
* **Winner Short-Circuit**: As soon as any candidate is observed **Terminal** in
  *Succeeded* (per `[COMP-RULES-1.1]`), Composition forwards non-joining
  **Cancel** (`[COMP-RULES-1.2]`) to all other candidates and succeeds with that
  winner's value.
* **Deferred All-Candidates-Failed Aggregation**: Candidate **Failed** Outcomes
  do not abort a disjunctive Composition while other candidates remain
  **Non-Terminal** or succeeded, and must **not** attach suppressed exceptions
  onto any candidate's failure cause while another candidate can still succeed.
  Strictly upon deciding to fail (once **every** candidate is **Terminal** in a
  **Failed** Outcome), Composition attaches each remaining candidate's unwrapped
  failure cause in observation order via `[CORE-FAIL-4]` #1 onto the unwrapped
  primary failure cause instance of the first candidate observed **Terminal** in
  a **Failed** Outcome and enters general *Failed* with that primary cause. This
  mutates that cause's suppressed list in place even if the candidate was
  wrapped in a `[CORE-STRAND-5]` Cancellation Shield; callers requiring
  completely isolated per-candidate failure instances across shared Strands use
  `[COMP-SETTLE-1]`.

### `[COMP-SETTLE-1]` Settlement Composition (All-Completed)

Following `[COMP-RULES-1]`, settlement Composition waits until every candidate
is **Terminal** and resolves to the repeatable ordered sequence of
**Containerized** candidate **Outcomes** (`[CORE-FAIL-3]`) in **input order**:

* **Failure Isolation**: Candidate **Failed** Outcomes never fail a settlement
  Composition or cancel sibling candidates (only direct early termination
  (*Cancelled* or *Timed Out*) of the composed Strand itself forwards
  cancellation per `[COMP-RULES-1.2]`).
