# Strands Testing Specification

This document is the normative semantic specification (`[TEST-RULE-*]`) for the
**Strands Test Harness**, building on the [Core Specification](core.md)
(`[CORE-*]`), [Environment Specification](environment.md) (`[ENV-*]`), and
[Interoperability SPI Specification](interop-spi.md) (`[INTEROP-SPI-*]`). This
specification is intentionally test-runner-agnostic and API-agnostic; concrete
Java harness types, annotations, and JUnit bindings are documented in
[`api-design.md`](../api-design.md), illustrative non-normative Java examples in
[`spec-api-examples/testing.md`](../spec-api-examples/testing.md), internal
runtime mechanics in `architecture.md`, and companion specifications in the
[Specification Index](index.md).

> [!NOTE]
> **Explicit Non-Goal (No Virtual Clocks or Deterministic Scheduling):** The
> Strands Test Harness intentionally does **not** provide virtual clocks,
> simulated time, or deterministic Virtual Thread scheduling. `[CORE-EXEC-5]`
> non-deterministic execution ordering remains preserved in tests; callers must
> synchronize on explicit `[CORE-EXEC-3]` boundaries rather than timing
> assumptions.

---

## 1. Conceptual Model & Terminology

| Testing Concept | Normative Definition |
| :--- | :--- |
| **Test Harness** | A test-runner integration and imperative block-execution helper configured with an optional explicit base **Environment**, safety timeout, and teardown grace period that executes test bodies or isolated blocks inside a fresh **Execution Tree** (`[CORE-SCOPE-6]`). |
| **Scoped Test Execution** | Declarative configuration instructing the **Test Harness** to run an individual test's lifecycle inside an *Open* **Main Top-Level Scope** (`[CORE-SCOPE-7]`, `[CORE-SCOPE-6]`, `[TEST-RULE-1]`). |
| **Test Safety Timeout** & **Teardown Grace Period** | An external wall-clock deadlock guard enforced by the **Test Harness** while awaiting a **Main Top-Level Scope**'s **External Completion Handle** (`[CORE-SCOPE-7]`), paired with a bounded grace period for joining teardown after timeout cancellation (`[TEST-RULE-2]`). |
| **Escalation Collector** | A fresh per-launch **Unhandled Exception Handler** (`[ENV-ERR-1]`) overlaid onto the resolved base **Environment** (`[ENV-DEFAULT-1]`) that records `[CORE-FAIL-4]` #3 escalations during execution, evaluates declared expected or allowed rules post-close, and enforces `[TEST-RULE-4]` failure precedence. |
| **Test Harness Failure** | Any failure synthesized by the **Test Harness** itself rather than thrown by user code under test — namely `[TEST-RULE-2]` #3 timeout or runner-interruption failures and `[TEST-RULE-4]` matcher-predicate evaluation, unexpected-escalation, or unmet-expectation failures. |

---

## 2. Test Harness Invariants (`[TEST-RULE-*]`)

### `[TEST-RULE-1]` Declarative Scoped vs. Unscoped Test Execution

Installing a **Test Harness** on a test suite controls per-test Scope execution
declaratively (concrete suite/test opt-in and opt-out declaration syntax is
defined in [`api-design.md`](../api-design.md)):

1. **Scoped Tests**: When an individual test is configured to run scoped, the
   Test Harness executes the test lifecycle (setup, test body, and teardown) as
   **Managed Execution** (`[CORE-EXEC-6]`) inside the **Main Top-Level Scope**
   of a fresh **Execution Tree** (`[CORE-SCOPE-7]`, `[CORE-SCOPE-6]`), blocking
   the external test-runner thread until the Main Top-Level Scope's **External
   Completion Handle** resolves per `[TEST-RULE-2]`.
2. **Unscoped Tests**: When an individual test is not configured to run scoped,
   the Test Harness leaves execution on the test-runner thread outside any
   current Scope (`[CORE-SCOPE-1]`), allowing out-of-Strands-Scope rejection
   tests and scoped tests to coexist in one suite.

### `[TEST-RULE-2]` Environment Overlay, Imperative Execution, Safety Timeouts & Grace Period

Harness configuration and entry points validate preconditions synchronously
([`core.md`](core.md) §1.4): **Test Safety Timeout** must be strictly positive
(`> 0`), **Teardown Grace Period** must be non-negative (`>= 0`, matching
`[CORE-SCOPE-7]`), and explicit Environments and executable blocks must be
non-null. Every Execution Tree launched by a **Test Harness** — via scoped test
execution (`[TEST-RULE-1]`) or imperative block execution — enforces
deterministic Environment selection, escalation capture, and external deadlock
protection:

1. **Environment Selection & Escalation Overlay**: Resolves the base
   **Environment** in order: **per-call explicit Environment → Test
   Harness-configured Environment → `[ENV-DEFAULT-1]`** (synchronously rejecting
   null and skipping harness-level Environment resolution whenever a per-call
   explicit Environment is supplied). Capturing the pre-overlay base
   **Unhandled Exception Handler** obeys `[ENV-ERR-1]` Snapshot-Once Resolution
   and `[ENV-HOOK-1]` Passive Hook Isolation (falling back to the host's default
   **Unhandled Exception Handler** if the accessor throws or returns null). The
   Test Harness then applies a **Single-Base Policy Overlay**
   (`[ENV-DEFAULT-1]`) replacing **only** the **Unhandled Exception Handler**
   (`[ENV-ERR-1]`) with a fresh dedicated **Escalation Collector**
   (`[TEST-RULE-4]`), never triggering `[ENV-DEFAULT-2]` Default Environment
   resolution when an explicit Environment is supplied, at harness construction,
   or during unscoped tests that do not launch an Execution Tree.
2. **Out-of-Strands-Scope Launch Exclusivity & Entry Order**: Every Test Harness
   **Execution Tree** launch — whether via declarative **Scoped Test Execution**
   (`[TEST-RULE-1]`) or an imperative harness call returning a value (which may
   be null or void) or asserting an expected failure (`[TEST-RULE-3]` #2) — must
   begin **outside any current Scope** (`[CORE-SCOPE-1]`) and while **no other
   launch is active on the same Test Harness instance**. Entry validates
   non-null arguments, out-of-Strands-Scope entry (rejecting any *Open* or
   *Shutting Down* current Scope), and single-active-launch exclusivity
   (rejecting
   concurrent calls from other threads or re-entrant calls during Environment
   resolution or post-cutoff evaluation) **synchronously** first
   ([`core.md`](core.md) §1.4 — in-Scope code opens child Scopes per
   `[CORE-SCOPE-5]` or nested Execution Trees per `[CORE-EXEC-4]` directly),
   with zero side effects (without triggering `[ENV-DEFAULT-2]`, harness-level
   Environment resolution, pending-rule claiming, or mutation of any active
   **Escalation Collector**). Only after all synchronous preconditions succeed
   does the launch atomically claim and reset pending rules (`[TEST-RULE-4]`),
   check test-runner pre-interruption, resolve the base Environment, and start
   the Execution Tree.
3. **Test Safety Timeout (Bounded Joining Cancellation) & Runner Interruption**:
   Waiting on the **Main Top-Level Scope**'s **External Completion Handle**
   (`[CORE-SCOPE-7]`) is bounded by the configured **Test Safety Timeout**:
   * **On Pre-Interrupted Test-Runner Thread**: If the test-runner thread is
     already interrupted upon passing synchronous precondition validation (after
     claiming pending rules and before resolving the base Environment or
     launching the Execution Tree), the Test Harness does not launch an
     Execution Tree, preserves the test-runner thread's interrupted condition
     (`[CORE-FAIL-2]`), and fails immediately with an interruption **Test
     Harness Failure** per `[TEST-RULE-4]`.
   * **On Timeout**: Invokes **bounded joining cancellation** (`[CORE-SCOPE-7]`)
     on the **Main Top-Level Scope**'s External Completion Handle up to the
     configured **Teardown Grace Period** (if the waiting thread is interrupted
     during the grace-period wait, aborts waiting), establishes the atomic
     evaluation cutoff (`[TEST-RULE-4]`), restores the test-runner thread's
     interrupted condition upon exit if interrupted during teardown, and fails
     the test with a timeout **Test Harness Failure** per `[TEST-RULE-4]`.
   * **On Test-Runner Interruption**: Invokes **non-joining cancellation**
     (`[CORE-SCOPE-7]`) on the Main Top-Level Scope's External Completion
     Handle, establishes the atomic evaluation cutoff (`[TEST-RULE-4]`),
     restores the test-runner thread's interrupted condition upon exit
     (after post-cutoff evaluation completes), and fails the test with an
     interruption **Test Harness Failure** per `[TEST-RULE-4]`.

> [!NOTE]
> **Non-Normative Notes (Teardown Visibility & Debugger Timeout Extension):**
>
> * Because the Test Harness awaits the Main Top-Level Scope's External
>   Completion Handle, normal or failing return automatically inherits
>   `[CORE-SCOPE-7]`, `[CORE-SCOPE-6]` #2, `[CORE-EXEC-6]` #4–#5,
>   `[CORE-EXEC-3]` #2, and `[INTEROP-SPI-ATTACH-1]`: Main has restored Logical
>   Context and reached *Terminated*, and when no outliving **Independent
>   Top-Level Scopes** remain active, the Execution Tree has reached
>   *Terminated* and closed any tree-owned **Companion Attachment** before
>   return (outliving Independent Top-Level Scopes or timed-out/interrupted runs
>   finish tree termination and attachment close once all Top-Level Scopes
>   complete).
> * Implementations may extend the **default** Test Safety Timeout when an
>   interactive debugger or extended-timeout test environment is active, without
>   overriding explicitly configured timeouts or the **Teardown Grace Period**.

### `[TEST-RULE-3]` Root-Cause Transparency & Expected-Failure Assertions

The **Test Harness** strips async execution wrappers so test assertions and test
runners observe exact failure instances directly:

1. **Zero-Wrapper Rethrow**: Synchronous launch rejections propagate directly.
   When a scoped test or direct imperative block fails, the Test Harness unwraps
   the **Main Top-Level Scope**'s External Completion Handle wrapper
   (`[CORE-SCOPE-7]`, `[CORE-FAIL-1]` #2) and rethrows the **exact underlying
   exception instance** directly subject to `[TEST-RULE-4]` failure precedence.
2. **Out-of-Strands-Scope Expected-Failure Block Assertion**: Validates non-null
   arguments, out-of-Strands-Scope, and single-active-launch preconditions
   synchronously
   ([`core.md`](core.md) §1.4, `[TEST-RULE-2]` #2), executes the imperative
   block, and fails directly without matching on any `[TEST-RULE-4]` #1–#3
   **Test Harness Failure** or any propagated **Test Harness Failure** (whether
   from launch hooks or the block). Otherwise, asserts that the resulting thrown
   failure (including synchronous launch rejections or unwrapped **Main
   Top-Level Scope** failures) matches the expected failure type — treating a
   match as normal assertion completion that enforces `[TEST-RULE-4]` #5 unmet
   expectations before returning the **exact** typed unwrapped failure instance,
   or failing with a test failure on normal return or non-matching failure type
   (attaching the non-matching actual failure as cause, and taking precedence
   over unmet expectations).
3. **Inline Unwrapped Failure Assertion**: Provides a standalone inline failure
   assertion (callable inside any current Scope (*Open* or *Shutting Down*) or
   outside any Strands Scope without launching a new Execution Tree) that
   validates non-null
   arguments synchronously ([`core.md`](core.md) §1.4), executes the supplied
   block, and never matches a **Test Harness Failure** regardless of expected
   type: if the thrown failure is a **Test Harness Failure**, rethrows it
   directly; if the thrown failure is a failure-propagation wrapper
   (`[CORE-FAIL-1]` #1) whose cause is a **Test Harness Failure**, unwraps that
   single outer wrapper (transferring any wrapper-carried suppressed exceptions
   onto that **Test Harness Failure** per `[CORE-FAIL-1]` #2 and `[CORE-FAIL-4]`
   #1) and rethrows the unwrapped **Test Harness Failure** directly. Otherwise,
   when the thrown failure is a failure-propagation wrapper (`[CORE-FAIL-1]` #1)
   with a non-null cause and the expected failure type is not the
   failure-propagation wrapper type itself, unwraps that single outer wrapper
   (transferring any suppressed exceptions carried on the stripped wrapper onto
   the unwrapped cause per `[CORE-FAIL-1]` #2 and `[CORE-FAIL-4]` #1); returns
   the exact matched failure instance on match, or fails with a test failure on
   normal return or non-matching failure type (attaching the evaluated
   non-matching failure as cause).

### `[TEST-RULE-4]` Unhandled Exception Escalation Capture & Failure Precedence

To ensure hidden errors (`[CORE-FAIL-4]` #3, `[ENV-ERR-1]`) fail tests loudly
rather than passing silently, every Test Harness Execution Tree launch overlays
a **fresh, dedicated Escalation Collector** with an atomic, irreversible
evaluation cutoff (preventing cross-test late-escalation pollution). The
collector's `[ENV-ERR-1]` **Passive Hook** (`[ENV-HOOK-1]`) strictly records
`(origin category, unwrapped cause)` thread-safely without evaluating user
predicates. Callers may thread-safely declare non-null rules
([`core.md`](core.md) §1.4) to **expect** (must occur at least once) or
**allow** (may occur zero or more times) escalations matching an **origin
category** (`[ENV-ERR-1]`, with an optional failure type or predicate):

* **Rule Scoping Across Scoped Tests & Sequential Imperative Calls**:
  * On **every** Execution Tree launch — both declarative scoped tests
    (`[TEST-RULE-1]`, e.g., rules registered by an outer fixture before test
    entry) and top-level out-of-Strands-Scope imperative calls (`[TEST-RULE-2]`
    #2) —
    once synchronous precondition validation succeeds, entry atomically claims
    and resets all pending **expect** and **allow** declarations registered
    prior to that launch.
  * Any **expect** or **allow** declarations made *during* that launch's
    execution **prior to its atomic evaluation cutoff** bind to that launch's
    active **Escalation Collector**, enforcing the failure precedence below
    before returning so sequential imperative calls stay isolated and unmet
    expectations from an earlier call fail immediately without bleeding into
    subsequent calls.
  * Declarations arriving **after** a launch's atomic evaluation cutoff from
    inside any Scope whose Execution Tree is bound to an already-cut-off
    **Escalation Collector** of this Test Harness (e.g., an outliving
    Independent Top-Level Scope, timed-out cleanup still unwinding past the
    **Teardown Grace Period**, or a nested Execution Tree inheriting that
    collector per `[ENV-DEFAULT-1]`) are ignored so they never mutate
    in-progress evaluation, leak into pending rules, or bind to a subsequent
    launch; any other declaration arriving during post-cutoff evaluation (from
    a matcher predicate on the test-runner thread or a concurrent external
    thread while active-launch exclusivity is still held) is **synchronously
    rejected** ([`core.md`](core.md) §1.4).
  * Any unused pending **expect** declarations remaining when an unscoped test
    completes **normally** fail the test with a **Test Harness Failure** (if an
    unscoped test throws a primary failure, that primary failure takes
    precedence, and all pending **expect** and **allow** declarations are
    cleared between tests).
* **Atomic Cutoff, Exhaustive Non-Consuming Matching & Failure Precedence**:
  Upon Main Top-Level Scope completion, timeout/interruption (`[TEST-RULE-2]`
  #3), or post-precondition synchronous launch rejection, the Test Harness
  establishes an atomic, irreversible evaluation cutoff snapshotting both
  recorded escalations and declared rules together (and releases active-launch
  exclusivity once post-cutoff evaluation exits): every `[ENV-ERR-1]` escalation
  reaching the collector is atomically linearized either strictly before the
  cutoff (recorded and evaluated by the test) or strictly after the cutoff
  (forwarded permanently to that launch's captured pre-overlay base **Unhandled
  Exception Handler** — e.g., from an outliving Independent Top-Level Scope or a
  timed-out Execution Tree still unwinding past the **Teardown Grace Period** —
  so late escalations are never silently dropped, duplicated, or leaked into a
  subsequent test). Matching uses **exhaustive, non-consuming set semantics**:
  every declared **expect** and **allow** rule with a matching origin category
  is evaluated exhaustively for each recorded escalation without
  short-circuiting (a throwing predicate neither matches that escalation nor
  satisfies its **expect** rule), an escalation is matched if any matching rule
  returns true, and an **expect** rule is satisfied if any recorded escalation
  matches it — so one escalation may satisfy multiple overlapping **expect**
  rules regardless of declaration or `[CORE-EXEC-5]` execution order, and an
  **allow** rule never starves an **expect** rule.
  Outcomes follow a strict five-level failure precedence (highest to lowest):
  1. **Test Safety Timeout or Test-Runner Interruption (`[TEST-RULE-2]` #3)**:
     Takes highest precedence, attaching any unexpected escalations or
     matcher-predicate failures as suppressed (`[CORE-FAIL-4]` #1).
  2. **Matcher-Predicate Evaluation Failure**: If one or more user-supplied
     matcher predicates throw during evaluation, the Test Harness fails the test
     with a **Test Harness Failure** wrapping the first predicate failure
     (attaching any additional predicate failures, unexpected escalations, or
     primary failure as suppressed per `[CORE-FAIL-4]` #1).
  3. **Unexpected Escalations**: If one or more captured `[ENV-ERR-1]`
     escalations match neither an expected nor an allowed declaration, the Test
     Harness fails the test with a **Test Harness Failure** wrapping the first
     unexpected cause and attaching any additional unexpected causes — as well
     as any primary test failure — as suppressed exceptions (`[CORE-FAIL-4]`
     #1).
     *(Because exceptional Scope exit attaches **Undelivered** reportable
     failures as suppressed without invoking `[ENV-ERR-1]` per `[CORE-SCOPE-4]`,
     ordinary failing tests do not trigger false-positive **Undelivered Strand
     Outcome** preemptions from the Main Top-Level Scope.)*
  4. **Primary Test Failure**: When all escalations are matched or allowed, any
     primary failure propagates directly (taking precedence over unmet
     expectations).
  5. **Unmet Expectations**: When the test returned normally and all escalations
     were matched or allowed, one or more unsatisfied **expect** declarations
     fail the test with a **Test Harness Failure** describing the unmet
     expectations.
