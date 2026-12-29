# Strands Integration Assumptions & Non-Goals

This document states what **Strands** assumes from its integration points —
such as the JVM, OS, callers, `Future` implementations, **Backing Executors**,
and **Environment** hooks — and what Strands **deliberately does not defend
against**.

It serves two audiences:

1.  **Users & Integrators:** Clear contract boundaries for SPI implementers and
    application callers, especially where Strands relies on stricter properties
    than bare JDK interfaces specify.
2.  **Code Review & Testing:** An authoritative scope boundary for contributors
    and reviewers so neither production code nor test suites accumulate
    defensive machinery or synthetic tests for out-of-contract or vanishingly
    rare failure modes.

--------------------------------------------------------------------------------

## 1. Guiding Policy Postures

Every edge case falls into one of four deliberate engineering postures:

| Posture | Production Code | Verification & Tests | When to Use |
| :--- | :--- | :--- | :--- |
| **1. Core Contract** | Full enforcement | Thorough observable-behavior tests | Realistic production failure modes and core structured-concurrency invariants. |
| **2. Lightweight Safeguard** | Minimal inline check with **zero** new fields, locks, allocations, or helper abstractions, plus a concise inline rationale | **Guard soundness verified by code review, and by static concurrency analysis or executable state-space checks where concurrency windows apply** (no synthetic hostile mocks, test-only production hooks, or brittle timing tricks solely to hit the branch) | A practically free guard that prevents a serious hazard (e.g., deadlock or corruption) on a narrow race or bad input, where forcing it in tests costs far more complexity than the guard itself. |
| **3. Explicit Assumption (Non-Goal)** | **No defensive code or catch-and-log wrappers** — let violations fail loud or surface via normal JVM behavior. Diagnostic logging is reserved strictly for explicit isolation boundaries (such as passive runtime callbacks, fan-out listener dispatch, or background scheduler/timer worker loops) where recording a failure breadcrumb or avoiding teardown abort is explicitly justified. | **No tests** | Pathological, contract-violating, or platform-fatal conditions documented as caller/platform preconditions. |
| **4. Fail-Loud Guard** | Fast check throwing immediately at public API boundaries | Compact unit test | High-value misuse catches at public API boundaries (e.g., null arguments or off-Scope calls). |

### Default Scope Rule (Open-Ended Non-Goals)

These rules apply across all rows in §§2–3 (and any platform extensions) so the
tables stay general semantic boundaries rather than closed checklists:

1.  **Assumption violations are automatic Posture 3:** Unless explicitly
    governed by a normative `[ID]` in [`spec/index.md`](spec/index.md),
    whenever an external type, caller, or SPI hook violates its **Expected
    Behavior**, Strands provides no defensive recovery machinery, thread/state
    sandboxing, or synthetic hostile-input tests — whether or not a specific
    violation variant is named below.
2.  **Unstated guarantees are unspecified:** Any ordering, rollback sequence,
    post-misuse recovery, or diagnostic check not mandated by a normative `[ID]`
    in [`spec/index.md`](spec/index.md) is unspecified and outside Strands's
    contract.
3.  **Posture 2 lives in code comments, not here:** Retaining a minimal
    zero-state **Posture 2 Lightweight Safeguard** is an implementation choice
    documented via a concise inline rationale at the production site citing the
    governing `IA-*` row — not enumerated in this document (and never requiring
    synthetic tests).

*(Maintenance rule: when relaxing a spec or removing a defense, update
**Expected Behavior** if caller/SPI preconditions changed, and add a **Key Scope
Boundary** only when a conformant-caller category is not already covered — never
append negations of Expected Behavior, deleted internal mechanisms, or Posture 2
safeguards.)*

### Concurrency Race Litmus Test (Actor Reachability × Consequence Severity)

An **actor** is an independent execution participant capable of invoking or
racing the code: **on-permit** actors (**Permit Holders** per
[`spec/core.md`](spec/core.md) §1.2, such as **Owning Scope** teardown, sibling
**Managed Execution** Strands, and **Permit-Sharing Callback Turns**) are
serialized by the Execution Tree's Single-Execution Permit between Suspension
Points, while **off-permit** actors can execute concurrently (e.g., external
cancellation callers, independent deadline timers, bridged **External
Execution** completion threads, off-permit SPI callers).

When deciding whether a narrow concurrency race warrants production defense:

1.  **Actor Reachability:** *In conformant single-execution mode, can two real
    actors actually reach this window concurrently?*
    -   **No** — only on-permit actors hold the reference **within a Pure-Block
        Atomic / `Non-Suspending` window** with no intervening `[CORE-EXEC-2]`
        Suspension Point and no off-permit-contended external calls unshielded
        from Virtual Thread unmounting (§2), or a thread never escapes → **Do
        not add production defense.** Add a concise inline trailhead comment if
        relevant under the unsafe parallel deployment override; on-permit actors
        still interleave across Suspension Points.
2.  **Consequence Severity** *(when two real actors can reach the window
    concurrently)*:
    -   **Unrecoverable / Severe** (permanent hang/deadlock, resource/thread
        leak, lost failure, state corruption) → **Keep minimal guard in
        production:** default to **Posture 1** when cleanly testable, or
        **Posture 2** when exercising the window requires synthetic mocks,
        test-only hooks, or timing tricks.
    -   **Benign / Cosmetic** (e.g., extra spurious wakeup, redundant
        non-blocking wake signal, minor ordering quirk) → **Do not add
        production machinery**; document the boundary.

--------------------------------------------------------------------------------

## 2. External Concepts Strands Depends On

JDK types (such as `Future`, `Executor`, `Throwable`, `Thread`, and `Stream`)
are intentionally permissive. Throughout this document, **`Non-Blocking`**,
**`Non-Suspending`**, and **`Interrupt-Tolerant`** carry their central
definitions in [`spec/core.md`](spec/core.md) §1.4:

*   **Virtual Thread unmounting boundary (applies across all external and SPI
    boundaries below):** Strands does not shield calling Virtual Threads from
    unmounting caused by any contended host-JDK, external, or user
    synchronization acting as a **Suspension Point**
    ([`spec/core.md`](spec/core.md) §1.1); see `[CORE-EXEC-2]` and
    [`spec/core.md`](spec/core.md) §1.2, §1.4 for **Memory-Safe** preservation,
    loss of local **Pure-Block Atomic** ordering across unmounting calls, and
    the strict **`Non-Suspending`** boundary.
*   **Bare-carrier & scheduler-token contention boundary (applies across all
    external and SPI boundaries below):** Where a constrained or single-carrier
    **Backing Executor** lacks `IA-EXT-1` multi-carrier headroom — or where code
    holds a scheduler permit or dispatch token needed to mount a Virtual Thread
    — Strands assumes external types, inline listeners, and SPI hooks reachable
    from that thread avoid sharing blocking locks or monitors that an unmounted
    Virtual Thread on the same scheduler holds or contends on; Strands does not
    shield or work around such lock contention (§4 #1).

Strands assumes external implementations uphold these behavioral expectations:

| ID | External Concept | Expected Behavior Strands Assumes | Key Scope Boundaries (Non-Exhaustive) |
| :--- | :--- | :--- | :--- |
| **`IA-EXT-1`** | **Host JVM, OS & Logging** | Healthy JDK 25+ host with sufficient memory, stack, and carrier headroom; standard JDK runtime semantics and non-throwing, **`Interrupt-Tolerant`** logging infrastructure. | Fatal `VirtualMachineError` recovery; host-wide default pool starvation. |
| **`IA-EXT-2`** | **`java.lang.Thread` & Virtual Threads** | Standard thread and Virtual Thread semantics; newly created Virtual Threads start uninterrupted with no out-of-band external interruption of Strands-created **Managed Execution** Virtual Threads before their first permit turn; standard Virtual Thread unmounting. | Breaking carrier-pinned waits (e.g., native or class-initialization frames). |
| **`IA-EXT-3`** | **`java.lang.Throwable`** | Standard acyclic `cause`/`suppressed` DAG on caller-supplied instances, identity equality, non-throwing standard methods, standard suppression enabled, and single-tree ownership without external or cross-tree locking, concurrent mutation, or concurrent access (including read-only inspection, logging, or reused/singleton instances) across an exiting Top-Level Scope's off-permit `[CORE-EXEC-6]` #5 post-exit finalization (see `[CORE-FAIL-4]` #1 and §4 #5). | — *(governed by §1 Default Scope Rule)* |
| **`IA-EXT-4`** | **External JDK and Guava types (`java.util.concurrent.Future`, `com.google.common.util.concurrent.ListenableFuture`)** | Monotonic completion/cancellation state consistent with `get()`; `isDone()`, `isCancelled()`, post-completion `Future.state()`, and listener registration and cancellation (including any synchronous hooks or listeners invoked inline) are **`Non-Blocking`**, non-throwing, and **`Interrupt-Tolerant`**; once done, `get()` is **`Non-Blocking`** and either returns the result, throws the failure, or throws `CancellationException` when cancelled without clearing caller interrupt — or checks caller interruption first, clearing caller interrupt and throwing `InterruptedException`; in-flight `get()` is interruptible; listener registration and cancellation do not re-enter Strands on either the calling Execution Tree or the bridged Strand's Execution Tree (reading the `Future` itself or invoking Strands's own hooks/handles on the `Future` is permitted); listener registration eventually invokes the registered listener via the supplied `Executor` strictly after completion is visible to `get()`. | Shielding brief internal synchronization or JDK-internal publication yields inside external implementations or inline listeners (§2 unmounting boundary); guaranteeing *Scope Shutdown* over *Cancelled* stop-state order independence during Pass 2 when a bridged `Future` forwards cancellation onto a same-Scope Bridged Child Strand (`[CORE-SCOPE-4]` Part 1 #2, `[INTEROP-SPI-SCOPE-1]` #1). |
| **`IA-EXT-5`** | **`java.util.concurrent.Executor` (Backing Executor)** | Thread-safe, asynchronous (never inline), **`Non-Blocking`**, **`Interrupt-Tolerant`**, does not re-enter Strands, obeys §2's contention boundary (avoiding blocking submission locks contended by unpinned Virtual Threads running on the same executor), atomic accept-or-throw execution, **remaining live and accepting submissions until all Execution Trees using it (including inherited nested trees) reach *Terminated***, and tolerating already-dispatched `execute()` return epilogues if shut down upon observing *Terminated* (standard `ExecutorService` behavior). | — *(governed by §1 Default Scope Rule)* |
| **`IA-EXT-6`** | **`java.util.stream.Stream` & `Gatherer`** | Sequential, single-threaded, non-overlapping traversal and explicit close under standard JDK `Stream` and `Stream.gather()` lifecycles (without out-of-order close, reuse, or concurrent driving), consistent downstream rejection signals, and acyclic cross-stream explicit close dependencies across distinct Emitted Stream Producer Child Scope hierarchies (no mutual or cyclic explicit close across sibling or unrelated Emitted Streams). | No custom JDK `Stream` wrapper layer or post-misuse recovery beyond Strands's own callback boundaries (first-close teardown, per-pull/evaluation visibility, evaluation-time `.parallel()` and post-close checks, and Owning Scope teardown); no working around JDK pipeline short-circuits that never enter Strands callbacks (e.g., zero-limit or sized count optimizations). |
| **`IA-EXT-7`** | **User Code, Integration Callbacks & Payloads** | Honor standard Java checked-exception contracts (methods not declaring `InterruptedException` do not throw it, except where explicitly governed by a specification); callers own thread-safety of mutable payloads shared across Execution Trees and rely only on explicit happens-before boundaries rather than scheduling order; completion/termination listener target `Executor.execute()` calls and inline listener bodies do not mutate caller thread state and are **`Non-Blocking`** and **`Interrupt-Tolerant`**, permitting non-blocking Strands re-entry (outside bridged `Future` callbacks per `IA-EXT-4` and never triggering cold uncached `[ENV-DEFAULT-2]` bootstrap per `IA-SPI-4`), while off-thread asynchronous listener bodies are unconstrained; `External-Thread` test-harness Environment suppliers and pure (side-effect-free), **`Non-Blocking`**, non-throwing escalation matchers do not mutate caller thread state and do not re-enter Strands outside **`Any-Thread`** · **`Non-Suspending`** operations (plus `[ENV-DEFAULT-2]` Default Environment lookup for suppliers, which also do not wait on Strands completion); test escalation rules are declared by active tests prior to launch cutoff rather than from post-cutoff, outliving, or leaked threads. | Ordering cooperative cancellation initiation ahead of ordinary completion listeners registered concurrently after winning handle cancellation or concurrent `Future.get()` wakeups (`[CORE-SCOPE-7]`); stripping wrapper-carried **Absorbable Cancellation Signifiers** already transferred onto an unwrapped non-absorbable cause when concurrent external handle cancellation wins a Top-Level Scope lost-race escalation (`[CORE-SCOPE-7]`); non-Strands manually wrapped exceptions or test-harness failures outside `[TEST-RULE-3]` #2. |

--------------------------------------------------------------------------------

## 3. Strands Extension Points (Implementer Assumptions & Non-Goals)

Normative Strands behavior lives in [`spec/index.md`](spec/index.md) (concrete
Java bindings are documented in [`api-design.md`](api-design.md)) and is never
duplicated here. This table records **what Strands assumes of implementers and
modes, and its key scope boundaries**:

> **Shared SPI Hook Baseline (`IA-SPI-2..5`):** Unless noted otherwise in the
> table below or the governing specification, hooks governed by `IA-SPI-2..5`
> are assumed to be **thread-safe**, **`Non-Blocking`** (permitting brief
> internal or off-tree locks and bounded diagnostic logging, subject to §2's
> bare-carrier & scheduler-token contention boundary), **not re-entering
> Strands (outside `Any-Thread` · `Non-Suspending` operations)**, and
> **`Interrupt-Tolerant`**.

| ID | Strands Extension Point / Mode | Governing Contract | Expected Implementer Behavior | Key Scope Boundaries (Non-Exhaustive) |
| :--- | :--- | :--- | :--- | :--- |
| **`IA-SPI-1`** | **User Tasks, Continuation Slices & Cooperative Cleanup** | `[CORE-EXEC-*]`, `[CORE-SCOPE-*]`, `[CORE-STRAND-*]`, `[CORE-FAIL-2]`, `[CORE-FAIL-4]`, `[INTEROP-SPI-SCOPE-1]`, `[INTEROP-SPI-TOPLEVEL-1]`, `[STREAM-EMIT-*]` | Respond cooperatively to thread interruption, keep cleanup bounded, and avoid carrier-pinning waits or unbounded CPU loops; post-body Raw Continuation Slices do not rely on post-body policy mutations or newly created Strands participating in `[CORE-SCOPE-4]` Part 1 #1's `Await and Report` snapshot and invoke **Cancel** (`[CORE-STRAND-5]`) to abort a blocked `Await and Report` Strand rather than relying on non-cancelling explicit **`Cancel and Discard`** assignment (`[CORE-SCOPE-3]`). | Force-killing uncooperative tasks; guaranteeing specific dying Virtual Thread interrupt status during Stage 1/4/5 teardown or sealing a dying Virtual Thread against concurrent cancellation or timer interrupts racing Stage 5 callbacks or notifications. |
| **`IA-SPI-2`** | **Logical Context Propagation Hook** | `[CORE-EXEC-6]`, `[ENV-CTX-1]`, `[ENV-HOOK-1]`, `[INTEROP-SPI-SCOPE-1]` | Shared SPI baseline; **install**, **restore**, and **discard/release** are **non-throwing** *(fail-loud rejection applies on capture, snapshot creation, and snapshot application)*; proper snapshot capture and discard delegation; invoke wrapped execution once. | — *(governed by §1 Default Scope Rule)* |
| **`IA-SPI-3`** | **Passive Environment Hooks (Lifecycle Observer & Unhandled Exception Handler)** | `[ENV-OBS-1]`, `[ENV-ERR-1]`, `[ENV-HOOK-1]` | Shared SPI baseline; strictly observational/reactive without affecting execution or thread state. | Guaranteeing **Active Entry** *happens-before* **Completed** when a zero-queue Strand's **Active Entry** callback unmounts concurrently with Owning Scope shutdown (`[ENV-OBS-1]`). |
| **`IA-SPI-4`** | **Environment & Discovery Providers** | `[ENV-HOOK-1]`, `[ENV-DEFAULT-*]`, `[INTEROP-SPI-DISCOVERY-1]` | Shared SPI baseline, except one-time uncached `[ENV-DEFAULT-2]` discovery/instantiation is exempt from **`Non-Blocking`** and **`Interrupt-Tolerant`**, and `[INTEROP-SPI-DISCOVERY-1]` permits acyclic delegate-forwarding re-entry. | — *(governed by §1 Default Scope Rule)* |
| **`IA-SPI-5`** | **Cross-Runtime Interop SPI (Callback Turns, Attachments & Bridged Child Strands)** | `[CORE-EXEC-6]`, `[CORE-SCOPE-6]`, `[CORE-STRAND-2]`, `[INTEROP-SPI-PAIRED-1]`, `[INTEROP-SPI-ATTACH-1]`, `[INTEROP-SPI-SCOPE-1]` | Shared SPI baseline with one delta: **Permit-Sharing Callback Turns** permit **`Non-Blocking`** Strands re-entry (never triggering cold uncached `[ENV-DEFAULT-2]` bootstrap per `IA-SPI-4`), restore any modified `ThreadLocal` state before exiting (as implementations may reuse a Virtual Thread across turns), handle their own user exceptions, and are exempt from **`Interrupt-Tolerant`** (`[INTEROP-SPI-PAIRED-1]`). **Companion Attachment** providers are reusable per-tree factories that do not invoke or publish the supplied handle before Execution Tree launch completes normally, and whose **close** operation is non-throwing during synchronous launch-failure rollback (normal tree-termination close failures route to `[ENV-ERR-1]` per `[INTEROP-SPI-ATTACH-1]`). | Specifying relative `[close, discard]` launch-rollback order (`[CORE-SCOPE-6]` #1, `[INTEROP-SPI-ATTACH-1]`) or off-Virtual-Thread carrier interrupt scrubbing (`[CORE-EXEC-6]` #5); escalating a pre-cancel general *Failed* outcome on a **Bridged Child Strand** (`[INTEROP-SPI-SCOPE-1]` #1) when non-joining handle cancellation wins the narrow post-Outcome-Claim race before handle resolution. |
| **`IA-SPI-6`** | **Unsafe Parallel Deployment Override** | `[CORE-EXEC-1]`, `[CORE-EXEC-2]`, `[CORE-EXEC-3]` #5, `[CORE-EXEC-6]` #5, `[CORE-SCOPE-2]`, `[CORE-STRAND-2]`, `[CORE-FAIL-4]` #1, `[ENV-SCHED-1]`, `[INTEROP-SPI-PAIRED-1]`, `[INTEROP-SPI-ATTACH-1]` | Best-effort opt-in non-conformant deployment override on the default carrier pool without a custom **Backing Executor** or `[INTEROP-SPI-PAIRED-1]` Permit-Sharing Callback Turns; callers accept the disabled `[CORE-EXEC-1]`, `[CORE-EXEC-2]` (**Pure-Block Atomic** / `Non-Suspending`), `[CORE-EXEC-3]` #5 (Permit Handoff), `[CORE-EXEC-6]` #5 (off-Virtual-Thread post-exit finalization, `[INTEROP-SPI-ATTACH-1]`), `[CORE-FAIL-4]` #1 (on-permit suppression serialization), and **`Self-Causal`** (`[CORE-STRAND-2]`) guarantees. | Override-only synchronization or sealing machinery; parallel-override guarantees for Core or companion-specification behaviors or facilities to the extent they rely on those disabled single-execution guarantees (supported and verified in conformant single-execution mode only; basic `[CORE-SCOPE-2]` thread containment and `[ENV-SCHED-1]` / `[INTEROP-SPI-PAIRED-1]` fail-closed rejections remain intact). |

--------------------------------------------------------------------------------

## 4. JDK 25+ / JVM Concurrency Nuances

The JDK 25+ Virtual Thread runtime exhibits several non-obvious behaviors when
code mixes Virtual Threads, custom schedulers, and platform carrier threads.
Implementations and integrators should watch out for these platform mechanics:

1.  **Bare-Carrier & Permit-Holder Lock Contention (JEP 491):** When a Virtual
    Thread contends on a `synchronized` monitor or standard blocking lock (such
    as `ReentrantLock` or `CountDownLatch`), it unmounts onto the lock's wait
    queue and returns its carrier thread to the scheduler. On a multi-carrier
    pool with spare headroom, another carrier simply mounts the Virtual Thread
    once the lock is released.

    Deadlock can occur instead whenever an unmounted Virtual Thread `V` cannot
    mount until a **scheduler-critical thread** `T` makes progress, and `T`
    blocks on a lock or monitor shared with `V`. `T` is scheduler-critical in
    two cases:

    *   `T` is a bare platform carrier (running outside any Virtual Thread) on
        a pool with no spare carriers (for example, a single-threaded executor
        or an exhausted fixed pool).
    *   `T` (a carrier or external submitter) holds a scheduler permit or
        single-dispatch token that `V` needs to be scheduled (for example,
        calling `Backing Executor.execute()` while holding a single-worker
        dispatch flag).

    This deadlock arises in two patterns:

    *   **2-actor held-across-unmount:** `V` acquires a `synchronized` monitor
        or `ReentrantLock` and unmounts across a Suspension Point while still
        holding it (JEP 491), directly blocking `T` when `T` attempts to
        acquire that lock (even on wake-all locks).
    *   **3-actor wake-one queued waiter:** A third thread holds the lock while
        both `V` and `T` queue on it. When the holder releases the lock,
        `synchronized` monitors and AQS locks wake only one queued waiter. That
        waiter can be `V` (regardless of arrival order on `synchronized`, or
        whenever `V` queued ahead of `T` on FIFO locks like `ReentrantLock`).
        `V` cannot mount while `T` is blocked, and `T` is never woken because
        `V` remains the unconsumed successor — even across subsequent lock
        releases on `synchronized` or nonfair `ReentrantLock`.
    *   *What to avoid / look out for:* Prefer avoiding bare-carrier execution
        outside Virtual Threads altogether when practical. Where code does run
        on a bare carrier thread (such as scheduler plumbing or post-exit
        teardown) or while holding a scheduler dispatch token, avoid parking on
        locks or monitors that unpinned Virtual Threads on the same scheduler
        can contend on: use non-unmounting spin-gates for short O(1) internal
        critical sections reachable from bare carriers, and for one-shot
        blocking coordination prefer primitives that wake all waiters directly
        on the completing thread and cooperate with `ForkJoinPool` (such as
        `CompletableFuture`) rather than single-successor handoff primitives
        like `ReentrantLock` or `CountDownLatch`. Note that OpenJDK 25 pins
        Virtual Threads during `start()`/`unpark()` scheduler submission, so
        dedicated `ThreadPoolExecutor` backing executors do not unmount on
        normal Virtual Thread launches or nested trees; avoid reusing a
        lock-based custom **Backing Executor** directly from unpinned Virtual
        Threads running on it (or across trees via unpinned callback-turn
        submissions), preferring a lock-free pool such as `ForkJoinPool` (the
        default carrier pool) if a multi-carrier backing executor must be
        shared.
2.  **`Thread.yield()` Unmounts Virtual Threads:** Calling `Thread.yield()` on a
    Virtual Thread unmounts it and yields its scheduler turn, breaking any code
    path that must remain non-suspending.
    *   *What to avoid / look out for:* In spin-backoff loops that must not
        unmount Virtual Threads, use `Thread.onSpinWait()` unconditionally and
        guard `Thread.yield()` strictly with
        `!Thread.currentThread().isVirtual()`.
3.  **Pre-Interrupted `LockSupport.park()` Does Not Unmount Virtual Threads:**
    Calling `LockSupport.park()` when the current Virtual Thread's interrupt
    flag is already set returns immediately without unmounting or yielding its
    scheduler turn.
    *   *What to avoid / look out for:* Any uninterruptible Virtual Thread wait
        loop waiting on another thread that shares the same scheduler or
        single-execution permit will busy-spin indefinitely unless it clears and
        defers `Thread.interrupted()` before each park and restores the
        interrupt flag in `finally`.
4.  **Virtual Thread Retention When a Scheduler Discards Continuations:**
    Starting a Virtual Thread registers it in the JVM's active thread tracking
    before invoking its scheduler's `execute(Runnable)`. If a custom scheduler
    silently discards that continuation during shutdown before the Virtual
    Thread runs to completion, the Virtual Thread never executes its exit
    cleanup and remains permanently retained.
    *   *What to avoid / look out for:* Custom schedulers that discard general
        submissions on shutdown must still allow already-started internal
        Virtual Threads (and shutdown waiters) to mount and exit cleanly before
        final termination.
5.  **Implicit Synchronization on `java.lang.Throwable`:** Standard JDK
    `Throwable` operations — including read-only inspection, logging, and
    stack-trace decoding (which can hold the monitor across backtrace
    materialization) as well as suppression — implicitly synchronize on the
    exception instance itself, even for reused, stackless, or
    suppression-disabled singletons.
    *   *What to avoid / look out for:* Treat any `Throwable` shared across
        threads as a shared `synchronized` monitor subject to item 1 above;
        avoid concurrently inspecting, logging, or reusing a `Throwable`
        instance across bare-carrier post-exit finalization and Virtual Threads
        on constrained executors.
