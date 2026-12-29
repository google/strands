# Strands Streaming & Gatherers — Illustrative Java API Examples

> [!IMPORTANT]
> **Non-Normative — Illustrative Only:** These Java API examples illustrate the
> behavior defined in [`spec/streams.md`](../spec/streams.md) using the Java API design
> ([`api-design.md`](../api-design.md)). They are **not** authoritative; if any example
> conflicts with [`spec/streams.md`](../spec/streams.md), the specification always wins.

---

## 1. Emitted Streams (`[STREAM-RULES-1]`, `[STREAM-EMIT-*]`)

### `[STREAM-EMIT-1..2]` Two-Road Recipe vs. Instantiation, Backpressure & Producer Child Scope

```java
// Road 1 - Direct one-liner (default buffer = 32, bound to current Open Scope):
try (Stream<@Nullable String> pages = StrandStreams.fromEmitter(emitter -> {
  // Eagerly started as a Schedulable Managed Execution Strand in the current Open
  // Scope (using standard [ENV-CTX-1] #1-#3 direct context capture, discard & restore).
  // Child Strands launched inside the producer may also emit while Open
  // (including during [CORE-SCOPE-4] Normal-Exit Policy Actions):
  Strands.launch(() -> {
    emitter.emit("from-child-strand-1");
    emitter.emit(null); // Null elements are faithfully preserved ([STREAM-RULES-1] #2)
  });
  emitter.emit("from-producer");
})) {
  List<@Nullable String> items = pages.toList();
}

// Road 2 - Immutable, Scope-independent recipe (each knob returns a new instance;
// safe to hold in a static final constant):
EmitterStreamConfig largeBuffer =
    StrandStreams.configureEmittedStream().buffer(256);

// Instantiation binds the current Open Scope and eagerly starts the producer Strand:
try (Stream<Row> rows = largeBuffer.fromEmitter(emitter -> {
  for (Row r : fetchNextBatch()) {
    emitter.emit(r); // Parks VT on backpressure when 256 elements are buffered
  }
})) {
  rows.forEach(this::process);
}

// Strands-owned Scoped Streams are strictly sequential and reject parallel
// evaluation at or before traversal start; Emitter.emit(...) enforces Producer
// Child Scope downward visibility, closed-stream interruption, and
// pre-buffering interrupt checks even below capacity:
try (Stream<String> emitted = StrandStreams.fromEmitter(emitter -> {
  Thread.currentThread().interrupt(); // Pre-interrupted emitter throws IE before buffering
  assertThrows(InterruptedException.class, () -> emitter.emit("never-buffered"));
  assert !Thread.currentThread().isInterrupted(); // Flag cleared on throw; stream stays open
  emitter.emit("a");
})) {
  List<String> items = emitted.toList();
  assert items.equals(List.of("a"));
  assertThrows(IllegalStateException.class, emitted::toList); // Single-traversal only
}

try (Stream<String> parallel = StrandStreams.fromEmitter(emitter -> emitter.emit("a"))) {
  assertThrows(UnsupportedOperationException.class, () -> parallel.parallel().toList());
}
```

### `[STREAM-EMIT-3]` Drain-Before-Failure & Pull Interruption

```java
// 1. Buffered elements are delivered in FIFO order BEFORE the producer's failure surfaces:
try (Stream<Integer> numbers = StrandStreams.fromEmitter(emitter -> {
  emitter.emit(1);
  emitter.emit(2);
  throw new IOException("page 3 failed");
})) {
  List<Integer> seen = new ArrayList<>();
  FailedTaskException thrown = assertThrows(FailedTaskException.class, () ->
      numbers.forEach(seen::add));
  assert seen.equals(List.of(1, 2)); // Drained prior buffered elements first.
  assert thrown.getCause() instanceof IOException;
}

// 2. Consumer pull interruption detaches promptly (cancelling producer non-blockingly,
//    restoring the consumer's interrupt flag, and throwing FailedTaskException(IE), which
//    the cancelling consumer Strand absorbs into State.CANCELLED per [CORE-FAIL-4] #2):
try (Stream<String> blocking = StrandStreams.fromEmitter(emitter -> awaitNextPage(emitter))) {
  Strand<List<String>> consumer =
      Strands.async(
          () -> {
            try {
              return blocking.toList();
            } catch (FailedTaskException e) {
              assert e.getCause() instanceof InterruptedException;
              assert Thread.currentThread().isInterrupted();
              throw e;
            }
          });
  // Suspends on unrelated I/O; assume 'consumer' is parked on blocking.toList():
  doBlockingServiceCall();
  consumer.cancel();
  Result<List<String>> res = consumer.awaitResult();
  assert res.isFailed();
  assert consumer.state() == Strand.State.CANCELLED;
}
```

### `[STREAM-EMIT-4]` Scoped Joining `close()`, Short-Circuiting & Self-Close Rejection

```java
// 1. Short-circuiting with try-with-resources: joining close() cancels producer,
//    waits uninterruptibly for Terminal (establishing [CORE-EXEC-3] #4 happens-before),
//    and returns normally without throwing FailedTaskException (discards clean cancels
//    AND undelivered pre-close IOExceptions so .limit(2) is never broken):
try (Stream<Integer> rows = StrandStreams.fromEmitter(emitter -> {
  emitter.emit(1);
  emitter.emit(2);
  throw new IOException("prefetched page 3 failed"); // Discarded on close().
})) {
  List<Integer> firstTwo = rows.limit(2).toList();
  assert firstTwo.equals(List.of(1, 2));
} // close() joins producer uninterruptibly and returns normally.

// 2. Unexpected unwinding cleanup failure routes uniformly via Owning Scope
//    [CORE-SCOPE-4] Part 2 (UNDELIVERED_CANCELLATION_CLEANUP_FAILURE on Normal
//    Scope Exit, or attached/escalated on Exceptional Scope Exit) - never
//    thrown from close():
try (Stream<Integer> rows = StrandStreams.fromEmitter(emitter -> {
  try {
    emitter.emit(1);
    emitRemainingPages(emitter); // Interrupted when try-with-resources closes early
  } finally {
    closeCursorOrThrow(); // Throws IllegalStateException("cursor close failed")
  }
})) {
  rows.limit(1).toList();
} // close() joins producer and returns; Owning Scope close reports "cursor close failed".

// 3. Self-close from inside the Producer Child Scope is synchronously rejected
//    with IllegalStateException (per IA-EXT-6, post-invalid-close Stream
//    pipeline and close() behavior is unspecified -- e.g., a standard JDK
//    Stream pipeline may mark itself closed and clear its close hook even when
//    the close hook throws -- while Owning Scope close still guarantees
//    Producer teardown):
AtomicReference<Stream<String>> selfRef = new AtomicReference<>();
Stream<String> self = StrandStreams.fromEmitter(emitter -> {
  // Non-null: parent sets selfRef before yielding the permit in self.toList()
  // (Self-Causal [STREAM-EMIT-1], [CORE-EXEC-1], [CORE-EXEC-3] #5).
  assertThrows(IllegalStateException.class, () -> selfRef.get().close());
  emitter.emit("ok");
});
selfRef.set(self);
List<String> items = self.toList();
assert items.equals(List.of("ok"));
```

---

## 2. Completion-Order Streams (`[STREAM-ORDER-1]`)

### `[STREAM-ORDER-1]` Pure Non-Mutating Completion Order & Explicit Accounting

```java
Strand<String> slow = Strands.async(this::fetchSlowRpc);
Strand<String> fast = Strands.async(this::fetchFastCache);

// Pure non-mutating: NEVER reads Outcomes, NEVER marks Delivered, NEVER cancels.
try (Stream<Strand<String>> completed = StrandStreams.inCompletionOrder(slow, fast)) {
  // Assume 'fast' completes before 'slow':
  Optional<Strand<String>> first = completed.findFirst();
  assert first.orElseThrow() == fast;
  String fastValue = fast.await(); // Caller marks 'fast' Delivered
} // Strands's close() teardown is non-joining and detaches listeners without cancelling 'slow'.

// IMPORTANT: Because inCompletionOrder never mutates candidates, the caller
// MUST still account for 'slow' before the Owning Scope exits:
slow.cancel(); // Transitions 'slow' to Cancel and Discard.
```

---

## 3. Concurrent Stream Gatherers (`[STREAM-GATHER-*]`)

### `[STREAM-GATHER-1]` Recipes, Bounded Concurrency, Modes & Orthogonal Flattening

```java
// 1. Road 1 direct one-liners (default: concurrency=8, ordered, no element timeout).
//    Both inputs and mapped outputs preserve nulls; flattening composes via Stream.flatMap:
List<@Nullable String> labels = Stream.<@Nullable String>of("a", null, "b")
    .gather(StrandGatherers.map(id -> id == null ? null : fetchLabel(id)))
    .toList();

List<String> expanded = Stream.of("batch-1", "batch-2")
    .gather(StrandGatherers.map(this::fetchItems))
    .flatMap(List::stream)
    .toList();

// 2. Road 2 immutable, Scope-independent GathererConfig & reusable Gatherer recipes:
//    Safe to create outside any Scope (e.g., as static final constants); freely
//    branchable across ordered/unordered and timeouts.
GathererConfig base = StrandGatherers.configureGatherer()
    .concurrency(16)
    .elementTimeout(Duration.ofSeconds(2));
GathererConfig fastUnordered = base.unordered().noElementTimeout();
Gatherer<String, ?, String> reusable = fastUnordered.ordered().map(this::fetchLabel);

// Inside an Open Scope, the same stateless Gatherer binds a fresh Evaluation Scope
// on each pipeline evaluation:
List<String> firstBatch = Strands.scope(() -> Stream.of("x", "y").gather(reusable).toList());
List<String> secondBatch = Strands.scope(() -> Stream.of("z").gather(reusable).toList());
List<Result<String>> bestEffort = Stream.of("p", "q")
    .gather(fastUnordered.mapToResult(this::fetchLabel))
    .toList();

// 3. Eager Evaluation-Scope check even on empty upstreams (run outside any Open Scope):
//    IllegalStateException is thrown before the empty stream returns.
assertThrows(
    IllegalStateException.class,
    () -> Stream.<String>empty().gather(reusable).toList());
```

### `[STREAM-GATHER-2]` Resilient Isolation, Fail-Fast & Short-Circuit Cancellation

```java
// 1. Resilient mode (mapToResult): element failures emit Result.Failed without
//    cancelling sibling element Strands.
List<Result<String>> resilient = Stream.of("ok", "boom", "also-ok")
    .gather(StrandGatherers.mapToResult(id -> {
      if ("boom".equals(id)) {
        throw new IOException("transient");
      }
      return fetchLabel(id);
    }))
    .toList();

// 2. Fail-Fast mode (map): throws FailedTaskException.wrap(cause) and cancels
//    remaining in-flight element Strands without blocking to join them.
//    Ordered mode waits for head-of-line; unordered mode aborts as soon as any
//    element fails in completion order.
FailedTaskException err = assertThrows(
    FailedTaskException.class,
    () -> Stream.of("slow-ok", "fast-boom")
        .gather(StrandGatherers.configureGatherer()
            .concurrency(4)
            .unordered()
            .map(id -> {
              if ("fast-boom".equals(id)) {
                throw new IOException("boom");
              }
              return fetchSlowLabel(id);
            }))
        .toList());
assert err.getCause() instanceof IOException;

// 3. Downstream short-circuiting (.findFirst() / .limit(N)) immediately invokes
//    non-blocking cancel() on all remaining buffered and active element Strands:
Optional<String> firstCompleted = Stream.of("s1", "s2", "s3", "s4")
    .gather(StrandGatherers.configureGatherer()
        .concurrency(4)
        .unordered()
        .map(this::fetchLabel))
    .findFirst();
```

### `[STREAM-GATHER-3]` Non-Starving Per-Element Deadlines (`> 0` Required)

```java
// 1. Each element's timeout starts ONLY after it acquires a concurrency slot
//    (pre-launch backpressure does not consume an element's deadline):
List<Result<String>> bounded = Stream.of("item-1", "item-2", "item-3")
    .gather(StrandGatherers.configureGatherer()
        .concurrency(2)
        .elementTimeout(Duration.ofMillis(250))
        .mapToResult(this::fetchSlowLabel))
    .toList();

// 2. Duration.ZERO (and negative durations) are rejected at configuration time:
assertThrows(IllegalArgumentException.class, () ->
    StrandGatherers.configureGatherer().elementTimeout(Duration.ZERO));
```

---

## Behaviors Intentionally Not Illustrated With Code

The following normative rules in [`spec/streams.md`](../spec/streams.md) are
timing- or GC-dependent invariants and are intentionally verified via
conformance tests rather than inline user-facing code snippets:

* **`[STREAM-EMIT-1]` #3 & `[STREAM-ORDER-1]` #4 Bounded Runtime Retention:**
  Releasing completed stream buffers, Owning Scope tracking references, and
  ancestor-Scope candidate listeners prior to Owning Scope exit.
* **`[STREAM-EMIT-2]` #5 Multi-emitter backpressure wakeup handoff:** Unblocking
  a remaining non-interrupted parked emitter when a woken sibling emitter aborts
  on interruption while the stream remains open.
