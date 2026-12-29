# Strands Multi-Strand Composition — Illustrative Java API Examples

> [!IMPORTANT]
> **Non-Normative — Illustrative Only:** These Java API examples illustrate the
> behavior defined in [`spec/composition.md`](../spec/composition.md) using the
> Java API design ([`api-design.md`](../api-design.md)). They are **not**
> authoritative; if any example conflicts with
> [`spec/composition.md`](../spec/composition.md), the specification always
> wins.

---

## 1. General Composition Rules (`[COMP-RULES-1]`)

### `[COMP-RULES-1.1]` Validation, Covariant Types, Repeatable Outputs & Specialized-State Reservation

```java
// 1. Eager validation: duplicate Strand identities are synchronously rejected:
Strand<String> a = Strands.async(() -> "a");
assertThrows(IllegalArgumentException.class, () ->
    StrandCompositions.allSuccessful(a, a));
String aValue = a.await(); // Account for 'a' before Scope exit
assert "a".equals(aValue);

// 2. Covariant inputs (Strand<? extends T>) compose cleanly without return wildcards:
Strand<Dog> dog = Strands.async(this::fetchDog);
Strand<Cat> cat = Strands.async(this::fetchCat);
Strand<Animal> fastestPet = StrandCompositions.firstSuccessful(dog, cat);
Animal pet = fastestPet.await();

// 3. Immutable repeatable List outputs (preserving null values) may be awaited
//    by multiple callers safely (never a single-use Stream):
Strand<@Nullable String> first = Strands.async(() -> "hello");
Strand<@Nullable String> second = Strands.async(() -> null);
Strand<List<@Nullable String>> combined = StrandCompositions.allSuccessful(first, second);

List<@Nullable String> view1 = combined.await();
List<@Nullable String> view2 = combined.await(); // Identical repeatable List.
assert view1 == view2;
assert view1.size() == 2 && view1.get(1) == null;
assertThrows(UnsupportedOperationException.class, () -> view1.add("mutate"));

// 4. Candidate failures place the composed Strand in general State.FAILED
//    (NEVER State.CANCELLED, State.TIMED_OUT, or State.SCOPE_SHUTDOWN):
Strand<String> cancelledCandidate = Strands.async(this::fetchSlow);
cancelledCandidate.cancel();
Strand<List<String>> all = StrandCompositions.allSuccessful(cancelledCandidate);
Result<List<String>> allResult = all.awaitResult();
assert all.state() == Strand.State.FAILED;
assert allResult.failure() instanceof CancellationException;
```

### `[COMP-RULES-1.2]` Delegated Lifecycle Control, Explicit `Strands.shield` & Scope Shutdown Detachment

```java
// 1. Short-circuit & direct cancel/timeout cancel ALL non-deciding candidates
//    regardless of Owning Scope (including already-Terminal candidates).
//    Protect any shared candidate explicitly with Strands.shield(shared):
Strand<String> sharedExpensive = Strands.async(this::expensiveSharedCall);
Strand<String> fastFallback = Strands.async(() -> "fast-winner");

String winner = StrandCompositions.firstSuccessful(
    Strands.shield(sharedExpensive), // Strictly one-way shield: isolates cancel & delivery.
    fastFallback
).await();
assert "fast-winner".equals(winner);
// sharedExpensive is STILL running untouched (and even if its shield had won,
// the caller / Owning Scope remains responsible for accounting for it):
String sharedResult = sharedExpensive.await();

// 2. Direct cancellation of the Composition cancels all candidates uniformly:
Strand<String> c1 = Strands.async(this::fetchReplicaA);
Strand<String> c2 = Strands.async(this::fetchReplicaB);
Strand<List<Result<String>>> settled = StrandCompositions.allCompleted(c1, c2);
settled.cancel(); // Cancels both c1 and c2 non-joiningly (policy -> Cancel and Discard).
Result<List<Result<String>>> settledResult = settled.awaitResult();
assert settledResult.isFailed();
assert settled.state() == Strand.State.CANCELLED;

// 3. Owning-Scope Scope Shutdown detachment (no candidate cancellation forwarding):
//    If an in-flight Composition in a Child Scope is terminated by Child Scope
//    Shutdown, it detaches from all candidates without forwarding cancel() to
//    either same-Scope or ancestor-Scope candidates (upholding [CORE-SCOPE-5]
//    Teardown Isolation and preserving pre-shutdown same-Scope failures):
Strand<String> ancestor = Strands.async(this::fetchOuter);
try {
  Strands.scope(() -> {
    Strand<String> innerFail = Strands.async(() -> { throw new IOException("inner-io"); });
    // allCompleted stays Non-Terminal while waiting on 'ancestor', so 'innerFail'
    // remains Undelivered + Unassigned when the Child Scope aborts:
    Strand<List<Result<String>>> comp = StrandCompositions.allCompleted(ancestor, innerFail);
    // Suspends on unrelated I/O; assume 'innerFail' has failed while 'ancestor' is still in-flight:
    doBlockingServiceCall();
    throw new IllegalStateException("child-scope-aborted");
    // On Child Scope Shutdown:
    // - 'comp' detaches without forwarding cancel() to 'ancestor' or 'innerFail'
    // - 'innerFail' (same-Scope) keeps its Unassigned policy, so its IOException is
    //   attached as suppressed on IllegalStateException("child-scope-aborted").
  });
} catch (IllegalStateException ex) {
  // ex.getSuppressed() contains IOException("inner-io").
  // 'ancestor' remains owned by the outer Scope and must be accounted for here:
  String ancestorResult = ancestor.await();
}
```

---

## 2. Composition Modes (`[COMP-ALL-1]`, `[COMP-FIRST-1]`, `[COMP-SETTLE-1]`)

### `[COMP-ALL-1]` Conjunctive Composition (`StrandCompositions.allSuccessful`)

```java
// Empty sequence succeeds immediately with an unmodifiable empty List (e.g. Collections.emptyList()):
List<String> empty = StrandCompositions.<String>allSuccessful(List.of()).await();
assert empty.isEmpty() && !empty.contains(null);

// Fan-out / fan-in preserving input order:
Strand<String> a = Strands.async(this::fetchSlowA); // returns "A"
Strand<String> b = Strands.async(() -> "B");
List<String> ordered = StrandCompositions.allSuccessful(a, b).await();
assert ordered.equals(List.of("A", "B")); // Input order, even though 'b' finished first.

// Fail-fast on first failure (in completion order), cancelling non-deciding siblings:
Strand<String> slow = Strands.async(this::fetchSlow);
Strand<String> fastFail = Strands.async(() -> { throw new IOException("boom"); });
FailedTaskException ex = assertThrows(FailedTaskException.class, () ->
    StrandCompositions.allSuccessful(slow, fastFail).await());
assert ex.getCause() instanceof IOException;
// 'slow' was cancelled (policy -> Cancel and Discard), so no UndeliveredStrandOutcomeException.
```

### `[COMP-FIRST-1]` Disjunctive Composition (`StrandCompositions.firstSuccessful`)

```java
// Empty sequence is synchronously rejected:
assertThrows(IllegalArgumentException.class, () ->
    StrandCompositions.<String>firstSuccessful(List.of()));

// 1. Speculative hedge: first Succeeded wins; losing siblings are cancelled:
Strand<String> primary = Strands.async(() -> { throw new IOException("primary down"); });
Strand<String> secondary = Strands.async(() -> { throw new IOException("secondary down"); });
Strand<String> replica = Strands.async(this::fetchReplica); // returns "from-replica"
Strand<String> slowBackup = Strands.async(this::fetchSlowBackup);

String winner =
    StrandCompositions.firstSuccessful(primary, secondary, replica, slowBackup).await();
assert "from-replica".equals(winner);
// Deferred suppression: primary's IOException was NEVER mutated with secondary's failure
// because 'replica' succeeded. All losing candidates received cancel().

// 2. All candidates fail: primary failure is first observed failure in completion order,
//    with remaining failures attached as suppressed in observation order:
Strand<String> f1 = Strands.async(() -> { throw new IOException("first-failure"); });
Strand<String> f2 = Strands.async(() -> { throw new IllegalStateException("second-failure"); });
// Assume 'f1' fails before 'f2':
Result<String> allFailed = StrandCompositions.firstSuccessful(f1, f2).awaitResult();
assert allFailed.isFailed();
assert allFailed.failure() instanceof IOException;
assert allFailed.failure().getSuppressed()[0] instanceof IllegalStateException;
```

### `[COMP-SETTLE-1]` Settlement Composition (`StrandCompositions.allCompleted`)

```java
// Empty sequence succeeds immediately with an unmodifiable empty List (e.g. Collections.emptyList()):
List<Result<String>> emptySettled =
    StrandCompositions.<String>allCompleted(List.of()).await();
assert emptySettled.isEmpty() && !emptySettled.contains(null);

// Waits for ALL candidates without cancelling siblings on failure;
// returns input-order immutable List<Result<T>>:
Strand<String> ok = Strands.async(() -> "value");
Strand<String> bad = Strands.async(() -> { throw new IOException("partial failure"); });

List<Result<String>> results = StrandCompositions.allCompleted(ok, bad).await();
assert results.get(0).isOk() && "value".equals(results.get(0).value());
assert results.get(1).isFailed() && results.get(1).failure() instanceof IOException;
```

---

## Behaviors Intentionally Not Illustrated With Code

The following normative rules in [`spec/composition.md`](../spec/composition.md)
are runtime-internal or GC-dependent and are intentionally verified via
conformance tests rather than inline user-facing code snippets:

* **`[COMP-RULES-1.1]` Optional Immediate-Terminal fast path & Bounded Runtime
  Retention:** Short-circuiting already-decided candidate sets without starting
  a `RUNNING` transition, and detaching/releasing all candidate references
  before committing visible **Terminal** state so long-lived ancestor Strands do
  not retain completed Compositions.
