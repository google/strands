# Strands Core — Illustrative Java API Examples

> [!IMPORTANT]
> **Non-Normative — Illustrative Only:** These Java API examples illustrate the
> behavior defined in [`spec/core.md`](../spec/core.md) using the Java API design
> ([`api-design.md`](../api-design.md)). They are **not** authoritative; if any example
> conflicts with [`spec/core.md`](../spec/core.md), the specification always wins.

---

## 1. Execution Model & Mutual Exclusion (`[CORE-EXEC-*]`)

### `[CORE-EXEC-1..3]` Single-Execution Permit & Cooperative Interleaving

Within one Execution Tree, Strands interleave **only** at Suspension Points
(blocking I/O, locks, `await()`). Mutable local state shared across sibling
Strands in the same tree needs no locks because permit handoff establishes
*happens-before* visibility (`[CORE-EXEC-3]` #5), while scheduling order between
ready Strands remains non-deterministic (`[CORE-EXEC-5]`):

```java
StrandsFuture<List<String>> future = Strands.concurrent(() -> {
  List<String> log = new ArrayList<>(); // Safe within one Execution Tree.

  Strands.launch(() -> {
    log.add("a-1");
    fetchRemoteA(); // Blocking I/O Suspension Point -> yields permit
    log.add("a-2");
  });
  Strands.launch(() -> {
    // Serialized on the same permit; never races with 'a' and observes prior
    // permit-holder writes via Permit Handoff ([CORE-EXEC-3] #5, [CORE-EXEC-5]).
    // Anti-pattern: do NOT assert log.equals(List.of("a-1", "b-1", "a-2"))
    // because ready-Strand scheduling order is non-deterministic.
    log.add("b-1");
  });

  // Both launched Strands are Await and Report; normal Scope exit awaits both.
  return log;
});
// Calling future.get() after completion observes all mutations via [CORE-EXEC-3] #2.
// Note ([CORE-EXEC-2]): never call blocking Strands waits (e.g., await()) inside
// carrier-pinning frames (JNI/FFI callbacks or static <clinit> initializers),
// which would self-deadlock the Execution Tree.
```

### `[CORE-EXEC-4]` Separate Execution Trees Run in Parallel

Calling `Strands.concurrent(...)` inside an existing Scope creates an
**independent** Execution Tree with its own permit. Mutable state shared across
trees **does** require synchronization:

```java
AtomicInteger sharedCounter = new AtomicInteger(); // Synchronization required.

StrandsFuture<Integer> outer = Strands.concurrent(() -> {
  StrandsFuture<Integer> innerTree = Strands.concurrent(() -> {
    // Runs on a separate permit in parallel with 'outer'.
    return sharedCounter.incrementAndGet();
  });
  sharedCounter.incrementAndGet();
  Strands.toStrand(innerTree).await();
  return sharedCounter.get(); // Deterministically 2 after both trees complete
});
Integer total = outer.get();
```

