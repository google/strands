# Strands Multi-Strand Composition Specification

This document is the normative semantic specification (`[COMP-*]`) for
**Multi-Strand Composition** in **Strands**, building on the
[Core Specification](core.md) (`[CORE-*]`), the
[Environment Specification](environment.md) (`[ENV-*]`), and
**Completion-Order Streams** in the
[Streaming & Gatherers Specification](streams.md) (`[STREAM-ORDER-1]`).
Concrete Java signatures are documented in [`api-design.md`](../api-design.md),
illustrative non-normative Java examples in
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

---

## 2. General Composition Rules (`[COMP-RULES-*]`)

### `[COMP-RULES-1]` Shared Composition Invariants

All **Composition Modes** (`[COMP-ALL-1]`, `[COMP-FIRST-1]`,
`[COMP-SETTLE-1]`) obey `[COMP-RULES-1.1]` and `[COMP-RULES-1.2]`:

#### `[COMP-RULES-1.1]` Layering, Execution Envelope, Validation, Retention & Strict Delivery

* **Semantic Layering Over Completion-Order Stream**: Candidate completion
  observation, `[CORE-EXEC-3]` #4 happens-before visibility, FIFO
  completion-notification ordering, and deterministic **input-order**
  tie-breaking for candidates already **Terminal** at instantiation layer
  semantically on **Completion-Order Stream** (`[STREAM-ORDER-1]`).
* **Ordinary Strand, Specialized-State Reservation & Pure-Coordination
  Lifecycle (`[CORE-STRAND-1]`)**: The composed result is an ordinary **Strand**
  without restricting other callers from accessing or controlling Candidate
  Strands. All candidate **Failed** Outcomes (general or specialized) are
  treated as candidate failures and never place the composed Strand in a
  specialized stop state (*Cancelled*, *Timed Out*, *Scope Shutdown* are
  reserved strictly for Strands-initiated early termination of the composed
  Strand itself).
  * *Immediate-Terminal Fast Path*: When already decidable solely from
    candidates already **Terminal** at instantiation evaluated in
    `[STREAM-ORDER-1]` input order (*Cancelling* candidates are **Non-Terminal**
    per `[CORE-STRAND-1]`), instantiation **may** return an
    **Immediate-Terminal** Strand — synchronously executing all pre-terminal
    decision actions below and `[ENV-OBS-1]` **Created** → untimed **Completed**
    (skipping **Active Entry**) **before** returning.
  * *Active Pure-Coordination Lifecycle*: Otherwise, instantiation returns an
    **Active** pure-coordination Strand with no user body, no **Logical
    Context** capture/installation (`[ENV-CTX-1]`), and no implicit Child Scope.
    An Active pure-coordination Strand starts either directly in *Running*
    (committing **Terminal** synchronously on the deciding completion or before
    Early-Termination Initiation returns after forwarding cancellation while in
    *Cancelling*, emitting untimed **Active Entry** per `[ENV-OBS-1]` #2) or in
    *Schedulable* (governed by `[CORE-EXEC-1]`, `[CORE-EXEC-2]`, and
    `[CORE-SCOPE-4]` **Exit Join**, transitioning through *Running* or
    *Cancelling* per `[CORE-STRAND-1]` and `[ENV-OBS-1]` #2–#3).
* **Eager Validation, Non-Blocking Instantiation & Launch-Failure Rollback**:
  Instantiation is non-blocking (never suspending and preserving without
  checking or clearing any caller interrupted condition), enforces
  `[STREAM-ORDER-1]` #1 eager candidate validation and snapshotting in the
  current *Open* **Owning Scope** ([`core.md`](core.md) §1.4), and accepts empty
  candidate sequences by default (succeeding with an empty immutable sequence;
  overridden by `[COMP-FIRST-1]`). If instantiation fails synchronously,
  instantiation is synchronously rejected ([`core.md`](core.md) §1.4) with zero
  observable side effects (no candidate mutation, no Owning Scope registration,
  and no `[ENV-OBS-1]` events).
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
  On every decided path (Active or Immediate-Terminal), all decision side
  effects — `[COMP-FIRST-1]` deferred suppression, marking incorporated
  candidates **Delivered** (`[CORE-SCOPE-4]` — all candidates on full-collection
  decision, or only the single deciding candidate on short-circuit decision;
  never if early-terminated before deciding), short-circuit non-joining
  **Cancel** forwarding (`[COMP-RULES-1.2]`), candidate reference release, and
  `[ENV-OBS-1]` **Completed** — must complete **before** committing visible
  **Terminal** state (`[CORE-EXEC-3]` #4). Non-deciding candidates remain
  **Undelivered** and follow `[COMP-RULES-1.2]`.
* **Bounded Runtime Retention (`[CORE-SCOPE-2]`)**: Before or upon entering
  **Terminal** (on decision, early termination, or Immediate-Terminal return), a
  Composition must release strong references to Candidate Strands and discarded
  intermediate outcomes, retaining only its memoized **Terminal** Outcome.

#### `[COMP-RULES-1.2]` Delegated Lifecycle Control & Cancellation Forwarding

Supplying a **Candidate Strand** directly to a **Composition** delegates
cancellation and discard control over that Strand to the Composition (while
`[CORE-SCOPE-2]` structural containment and **Exit Join** remain permanently
with the candidate's **Owning Scope**). Composition never automatically shields
same-Scope or ancestor-Scope candidates; callers retaining an independent
lifecycle for a shared Strand wrap it in a pure-coordination cancellation shield
(`[CORE-STRAND-5]`), so cancelling or discarding an undelivered shield leaves
the shared Strand, its **Scope-Exit Policy**, and its **Outcome Delivered**
status untouched.

Across all Composition modes, cancellation propagates non-joiningly by Strand
identity. Only the **winning** `[CORE-STRAND-1]` **Early-Termination
Initiation** forwards cancellation (losing triggers while *Cancelling* or
**Terminal** do not re-trigger forwarding), and it must forward non-joining
**Cancel** to the applicable snapshotted candidates **synchronously before
initiation returns**:

* **Short-Circuit & Direct Early-Termination Forwarding**: Whenever a
  Composition short-circuits (`[COMP-ALL-1]` first failure, `[COMP-FIRST-1]`
  first success), or on a winning `[CORE-STRAND-1]` **Early-Termination
  Initiation** of the **Non-Terminal** composed Strand into *Cancelled* or
  *Timed Out*, Composition invokes non-joining **Cancel** (`[CORE-STRAND-5]`) on
  **every** candidate by Strand identity (excluding the single deciding
  candidate on short-circuit), regardless of each candidate's **Owning Scope**
  and including any candidate already **Terminal** (transitioning its
  **Scope-Exit Policy** to `Cancel and Discard`).
* **Owning-Scope Shutdown Forwarding**: Once a Composition's **Owning Scope**
  has entered *Shutting Down* (`[CORE-SCOPE-4]` Part 1.2), a **Non-Terminal**
  Composition must not claim a natural decision (short-circuit or
  full-collection) in reaction to subsequent candidate completions (including
  same-Scope candidates transitioning to *Scope Shutdown* ahead of the
  Composition) and must instead transition to *Scope Shutdown* under
  Owning-Scope Shutdown Forwarding. On a winning `[CORE-STRAND-1]`
  **Early-Termination Initiation** (*Scope Shutdown*) of the **Non-Terminal**
  composed Strand from its Owning Scope's **Scope Shutdown** (`[CORE-SCOPE-4]`),
  Composition forwards non-joining **Cancel** (`[CORE-STRAND-5]`) to
  **ancestor-Scope** candidates only (including any already **Terminal**), while
  allowing the Owning Scope's **Scope Shutdown** to interrupt same-Scope
  **Non-Terminal** candidates directly into *Scope Shutdown* (preserving
  pre-shutdown same-Scope `[CORE-FAIL-4]` **Reportable Failure(s)** for
  `[CORE-SCOPE-4]` Part 2 Disposition).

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

* **Empty Candidate Sequence**: Synchronously rejected ([`core.md`](core.md)
  §1.4).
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
  primary failure cause of the first candidate observed **Terminal** in a
  **Failed** Outcome, and enters general *Failed* with that primary cause.

### `[COMP-SETTLE-1]` Settlement Composition (All-Completed)

Following `[COMP-RULES-1]`, settlement Composition waits until every candidate
is **Terminal** and resolves to the repeatable ordered sequence of
**Containerized** candidate **Outcomes** (`[CORE-FAIL-3]`) in **input order**:

* **Failure Isolation**: Candidate **Failed** Outcomes never fail a settlement
  Composition or cancel sibling candidates (only early termination of the
  composed Strand itself forwards cancellation per `[COMP-RULES-1.2]`).
