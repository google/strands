# Strands Testing Specification

This document is the normative semantic specification (`[TEST-RULE-*]`) for the
**Strands Test Harness**, building on the [Core Specification](core.md)
(`[CORE-*]`) and [Environment Specification](environment.md) (`[ENV-*]`). This
specification is intentionally test-runner-agnostic and API-agnostic; concrete
Java harness types, annotations, and JUnit bindings are documented in
[`api-design.md`](../api-design.md), integration assumptions and non-goals in
[`integration-assumptions.md`](../integration-assumptions.md), illustrative
non-normative Java examples in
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
| **Escalation Collector** | A fresh per-launch **Unhandled Exception Handler** (`[ENV-ERR-1]`) overlaid onto the resolved base **Environment** (`[ENV-DEFAULT-1]`) that records `[CORE-FAIL-4]` #3 escalations during execution, establishes an atomic cutoff, and evaluates declared rules per `[TEST-RULE-4]`. |
| **Test Harness Failure** | Any failure synthesized by the **Test Harness** itself rather than thrown by user code under test — namely `[TEST-RULE-2]` #3 timeout or runner-interruption failures and `[TEST-RULE-4]` unexpected-escalation or unmet-expectation failures. |

Calling contexts and guarantee tags ([`core.md`](core.md) §1.4) for Test Harness
operations:

* **Test Harness Configuration & Factory**: **`Any-Thread`** ·
  **`Non-Suspending`**, **`Interrupt-Tolerant`**.
* **Escalation Rule Declaration (`expect` / `allow`, `[TEST-RULE-4]`)**:
  **`Any-Thread`** · **`Non-Blocking`**, **`Interrupt-Tolerant`**.
* **Test Harness Execution Tree Launch (`[TEST-RULE-2]` #2, `[TEST-RULE-3]`
  #2)**: **`External-Thread`** *(unmarked — may block or wait)*.
* **Inline Unwrapped Failure Assertion (`[TEST-RULE-3]` #3)**: **`Any-Thread`**
  *(unmarked — executes the supplied block synchronously)*.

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
   current Scope (`[CORE-SCOPE-1]`), allowing tests of `External-Thread`
   behavior (including `Strands-Thread` precondition rejections) and scoped
   tests to coexist in one suite.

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
   **Environment** in order — **per-call explicit Environment → Test
   Harness-configured Environment → `[ENV-DEFAULT-1]`** — skipping harness-level
   Environment resolution whenever a per-call explicit Environment is supplied.
   Capturing the pre-overlay base **Unhandled Exception Handler** obeys
   `[ENV-HOOK-1]` (**Fail-Loud Configuration Accessors & Snapshot-Once**). The
   Test Harness then applies a **Single-Base Policy Overlay**
   (`[ENV-DEFAULT-1]`) replacing **only** the **Unhandled Exception Handler**
   (`[ENV-ERR-1]`) with a fresh dedicated **Escalation Collector**
   (`[TEST-RULE-4]`), never triggering `[ENV-DEFAULT-2]` Default Environment
   resolution when an explicit Environment is supplied, on pre-interrupted
   launch fast-fail (#3), at harness construction, or during unscoped tests that
   do not launch an Execution Tree.
2. **External-Thread Launch Exclusivity & Entry Order**: Every Test Harness
   **Execution Tree** launch (`External-Thread`, unmarked per §1) — whether via
   declarative **Scoped Test Execution** (`[TEST-RULE-1]`) or an imperative
   harness call returning a value (which may be null or void) or asserting an
   expected failure (`[TEST-RULE-3]` #2) — must begin **outside any current
   Scope** (`[CORE-SCOPE-1]`) and while **no other launch is active on the same
   Test Harness instance**. Entry validates non-null arguments,
   **`External-Thread`** entry, and single-active-launch exclusivity
   **synchronously** first ([`core.md`](core.md) §1.4; `IA-EXT-7`, `IA-SPI-4`),
   with zero side effects: a synchronous rejection never triggers
   `[ENV-DEFAULT-2]`, harness-level Environment resolution, pending-rule
   claiming, or mutation of any active launch's rules or collector. Once all
   synchronous entry preconditions succeed, acquiring active-launch exclusivity
   and claiming/resetting harness-owned pending rules (binding both claimed and
   subsequent **expect** and **allow** declarations to that active launch until
   atomic cutoff per `[TEST-RULE-4]`) occur as a single atomic launch-entry
   transition — followed strictly by the pre-interrupted launch check (#3), then
   base Environment and `[ENV-HOOK-1]` base handler resolution (#1), then
   **Escalation Collector** overlay and Execution Tree launch.
3. **Test Safety Timeout (Bounded Joining Cancellation) & Runner Interruption**:
   Waiting on the **Main Top-Level Scope**'s **External Completion Handle**
   (`[CORE-SCOPE-7]`) is bounded by the configured **Test Safety Timeout**:
   * **On Timeout**: Invokes **bounded joining cancellation** (`[CORE-SCOPE-7]`)
     on the **Main Top-Level Scope**'s External Completion Handle up to the
     configured **Teardown Grace Period** (if the waiting thread is interrupted
     during the grace-period wait, aborts waiting immediately), completes the
     atomic exit transition (`[TEST-RULE-4]`), restores the test-runner thread's
     interrupted condition upon exit if interrupted during teardown, and fails
     the test with a timeout **Test Harness Failure** per `[TEST-RULE-4]`.
   * **On Test-Runner Interruption**: If the test-runner thread is already
     interrupted upon entering the launch (strictly after the atomic
     launch-entry transition in #2 and before base Environment resolution and
     Execution Tree launch), the Test Harness deterministically fast-fails —
     skipping base Environment resolution and Execution Tree launch, preserving
     the test-runner thread's interrupted condition (`[CORE-FAIL-2]`),
     completing the atomic exit transition (`[TEST-RULE-4]`, consuming/clearing
     claimed pending rules and releasing active-launch exclusivity), and failing
     the test with an interruption **Test Harness Failure**. If interruption is
     observed while waiting on the External Completion Handle, the Test Harness
     skips the **Teardown Grace Period**, invokes **non-joining cancellation**
     per `[CORE-SCOPE-7]`, preserves the test-runner thread's interrupted
     condition (`[CORE-FAIL-2]`), completes the atomic exit transition
     (`[TEST-RULE-4]`), and fails the test with an interruption **Test Harness
     Failure** *(concurrent asynchronous interruption arriving after the
     pre-launch check may linearize either as interruption failure or as normal
     return with the interrupted condition preserved per `[CORE-FAIL-2]`)*.

> [!NOTE]
> **Non-Normative Notes (Teardown Visibility & Debugger Timeout Extension):**
>
> * Awaiting the Main Top-Level Scope's External Completion Handle automatically
>   inherits `[CORE-SCOPE-7]` and `[CORE-EXEC-6]` #4–#5 teardown visibility
>   (including Logical Context restoration, tree termination, and Companion
>   Attachment close when no outliving Independent Top-Level Scopes remain).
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
2. **External-Thread Expected-Failure Block Assertion**: Validates
   `[TEST-RULE-2]` #2 preconditions synchronously, executes the imperative
   block, and fails directly without matching on any higher-precedence
   `[TEST-RULE-4]` #1–#2 **Test Harness Failure** of this launch. Otherwise,
   asserts that the resulting thrown failure — including post-precondition
   synchronous launch rejections or unwrapped **Main Top-Level Scope** failures
   — matches the expected failure type. A match is treated as normal assertion
   completion that enforces `[TEST-RULE-4]` #4 unmet expectations before
   returning the **exact** typed unwrapped failure instance; a normal return or
   non-matching failure type fails with a test failure, attaching the
   non-matching actual failure as cause and taking precedence over unmet
   expectations.
3. **Inline Unwrapped Failure Assertion**: Provides a standalone inline failure
   assertion (`Any-Thread`, unmarked per §1, without launching a new Execution
   Tree) that validates preconditions synchronously ([`core.md`](core.md) §1.4)
   and executes the supplied block. If the thrown failure is a
   failure-propagation wrapper (`[CORE-FAIL-1]` #1) with a non-null cause and
   the expected failure type is not the failure-propagation wrapper type itself,
   unwraps that single outer wrapper — transferring direct suppressed exceptions
   carried on the stripped wrapper onto the unwrapped cause obeying
   `[CORE-FAIL-4]` #1 cause-chain (including target), direct-suppressed identity
   deduplication, and cycle prevention (`IA-EXT-7`). Returns the exact matched
   failure instance on match, or fails with a test failure on normal return or
   non-matching failure type, attaching the evaluated non-matching failure as
   cause (`IA-EXT-7`).

### `[TEST-RULE-4]` Unhandled Exception Escalation Capture & Failure Precedence

To ensure hidden errors (`[CORE-FAIL-4]` #3, `[ENV-ERR-1]`) fail tests loudly
rather than passing silently, every Test Harness Execution Tree launch overlays
a **fresh, dedicated Escalation Collector** with an atomic, irreversible
evaluation cutoff (preventing cross-test late-escalation pollution). The
collector's `[ENV-ERR-1]` **Passive Hook** (`[ENV-HOOK-1]`) strictly records
`(origin category, unwrapped cause)` thread-safely without evaluating user
predicates. Callers may thread-safely declare non-null rules (`Any-Thread` ·
**`Non-Blocking`**, **`Interrupt-Tolerant`** per §1; [`core.md`](core.md) §1.4)
to **expect** (must occur at least once) or **allow** (may occur zero or more
times) escalations matching an **origin category** (`[ENV-ERR-1]`, with an
optional failure type or predicate):

* **Rule Scoping Across Scoped Tests & Sequential Imperative Calls**:
  * On **every** Execution Tree launch — both declarative scoped tests
    (`[TEST-RULE-1]`, e.g., rules registered by an outer fixture before test
    entry) and top-level `External-Thread` imperative calls (`[TEST-RULE-2]`
    #2) — the harness's atomic launch-entry transition (`[TEST-RULE-2]` #2)
    acquires active-launch exclusivity and binds all pending **expect** and
    **allow** declarations registered prior to that launch to the active launch.
  * Any **expect** or **allow** declarations made *after* that atomic
    launch-entry transition and **prior to the launch's atomic exit transition**
    bind to that active launch, enforcing the failure precedence below before
    returning so sequential imperative calls stay isolated and unmet
    expectations from an earlier call fail immediately without bleeding into
    subsequent calls (`IA-EXT-7`).
  * Any unused pending **expect** declarations remaining when an unscoped test
    completes **normally** fail the test with a **Test Harness Failure** (if an
    unscoped test throws a primary failure, that primary failure takes
    precedence). Unscoped test-method teardown clears all remaining pending
    **expect** and **allow** declarations regardless of outcome so rules never
    bleed across tests (while scoped tests claim and clear rules at launch
    cutoff, leaving pending rules untouched on `[TEST-RULE-2]` #2 launch-entry
    rejections).
* **Atomic Cutoff, Symmetric Exit, Non-Consuming Set Matching & Failure
  Precedence**:
  Upon Main Top-Level Scope completion, timeout/interruption (`[TEST-RULE-2]`
  #3), or post-precondition synchronous launch rejection, the Test Harness
  performs a single symmetric atomic exit transition that **simultaneously**
  establishes an irreversible evaluation cutoff (snapshotting recorded
  escalations and forwarding subsequent escalations to that launch's captured
  pre-overlay base **Unhandled Exception Handler** when an **Escalation
  Collector** was constructed), snapshots and resets the harness's declared
  rules, and releases active-launch exclusivity strictly **before** local-only
  post-cutoff evaluation. Every `[ENV-ERR-1]` escalation reaching the collector
  is atomically linearized either strictly before the cutoff — recorded and
  evaluated by the test — or strictly after the cutoff — forwarded permanently
  to that launch's captured pre-overlay base **Unhandled Exception Handler**
  (e.g., from an outliving Independent Top-Level Scope or a timed-out Execution
  Tree still unwinding past the **Teardown Grace Period**) so late escalations
  are never silently dropped, duplicated, or leaked into a subsequent test. When
  evaluation runs (skipped on Test Safety Timeout or test-runner interruption
  below), matching uses **non-consuming set semantics** over pure matchers
  (`IA-EXT-7`): an escalation is matched if any declared **expect** or **allow**
  rule with a matching origin category matches it, and an **expect** rule is
  satisfied if any recorded escalation matches it — so one escalation may
  satisfy multiple overlapping **expect** rules regardless of declaration or
  `[CORE-EXEC-5]` execution order, and an **allow** rule never starves an
  **expect** rule (implementations may short-circuit redundant **allow** or
  already-satisfied **expect** matchers once an escalation is matched). Outcomes
  follow a strict four-level failure precedence from highest to lowest,
  attaching secondary failures directly onto the freshly constructed **Test
  Harness Failure** deduplicated by identity against the Test Harness Failure's
  cause and already-attached suppressed entries (`IA-EXT-7`):
  1. **Test Safety Timeout or Test-Runner Interruption (`[TEST-RULE-2]` #3)**:
     Takes highest precedence, skipping matcher-predicate evaluation (optionally
     attaching any raw recorded escalations as suppressed diagnostics).
  2. **Unexpected Escalations**: If one or more captured `[ENV-ERR-1]`
     escalations match neither an expected nor an allowed declaration, the Test
     Harness fails the test with a **Test Harness Failure** wrapping the first
     unexpected cause and attaching any additional unexpected causes — as well
     as any primary test failure — as suppressed exceptions. Per
     `[CORE-SCOPE-4]` Part 2, ordinary failing tests do not trigger
     false-positive **Undelivered Strand Outcome** escalations from the Main
     Top-Level Scope.
  3. **Primary Test Failure**: When all escalations are matched or allowed, any
     primary failure propagates directly (taking precedence over unmet
     expectations).
  4. **Unmet Expectations**: When the test returned normally and all escalations
     were matched or allowed, one or more unsatisfied **expect** declarations
     fail the test with a **Test Harness Failure** describing the unmet
     expectations.
