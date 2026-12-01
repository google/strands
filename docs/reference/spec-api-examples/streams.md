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

// Strands-owned Scoped Streams are strictly sequential and reject parallel() synchronously;
// Emitter.emit(...) enforces Producer Child Scope downward visibility, closed-stream
// interruption, and pre-buffering interrupt checks even below capacity:
try (Stream<String> emitted = StrandStreams.fromEmitter(emitter -> {
  Thread.currentThread().interrupt(); // Pre-interrupted emitter throws IE before buffering
  assertThrows(InterruptedException.class, () -> emitter.emit("never-buffered"));
  assert !Thread.currentThread().isInterrupted(); // Flag cleared on throw; stream stays open
  emitter.emit("a");
})) {
  assertThrows(UnsupportedOperationException.class, emitted::parallel);
  assert emitted.toList().equals(List.of("a"));
  assertThrows(IllegalStateException.class, emitted::toList); // Single-traversal only
}
// Calling an escaped Emitter outside the Producer Child Scope throws IllegalStateException;
// emitting after stream close/shutdown throws InterruptedException directly.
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
//    restoring the consumer's interrupt flag, and throwing FailedTaskException(IE)):
try (Stream<String> blocking = StrandStreams.fromEmitter(emitter -> awaitNextPage(emitter))) {
  Strand<List<String>> consumer = Strands.async(blocking::toList);
  // Assume 'consumer' is parked awaiting the next element when cancelled:
  consumer.cancel();
  Result<List<String>> res = consumer.awaitResult();
  assert consumer.state() == Strand.State.CANCELLED;
}
```

### `[STREAM-EMIT-4]` Unscoped Joining `close()`, Short-Circuiting & Self-Close Rejection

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
//    [CORE-SCOPE-4] Part 2 (UNDELIVERED_CANCELLATION_CLEANUP_FAILURE on normal
//    Scope exit, or suppressed on exceptional Scope exit) - never thrown from close():
try (Stream<Integer> rows = StrandStreams.fromEmitter(emitter -> {
  try {
    emitter.emit(1);
    emitRemainingPages(emitter); // Interrupted when try-with-resources closes early
  } finally {
    throw new IllegalStateException("cursor close failed");
  }
})) {
  rows.limit(1).toList();
} // close() joins producer and returns; Owning Scope close reports "cursor close failed".

// 3. Self-close from inside the Producer Child Scope is synchronously rejected
//    with IllegalStateException before mutating stream state:
AtomicReference<Stream<String>> selfRef = new AtomicReference<>();
try (Stream<String> self = StrandStreams.fromEmitter(emitter -> {
  // Assume selfRef holds 'self' once the producer runs:
  assertThrows(IllegalStateException.class, () -> selfRef.get().close());
  emitter.emit("ok");
})) {
  selfRef.set(self);
  assert self.toList().equals(List.of("ok"));
}

// 4. Abandoned stream (never closed): Owning Scope exit cancels and joins the
//    internal Cancel and Discard Producer Strand automatically; any unexpected
//    unwinding cleanup failure routes through [CORE-SCOPE-4] Part 2.
```

---

## 2. Completion-Order Streams (`[STREAM-ORDER-1]`)

### `[STREAM-ORDER-1]` Pure Non-Mutating Completion Order & Explicit Accounting

```java
Strand<String> slow = Strands.async(this::fetchSlowRpc);
Strand<String> fast = Strands.async(this::fetchFastCache);

// Pure non-mutating: NEVER reads Outcomes, NEVER marks Delivered, NEVER cancels.
// Duplicate Strand identities are synchronously rejected with IllegalArgumentException;
// empty sequences are permitted and return an immediately empty stream.
try (Stream<Strand<String>> completed = StrandStreams.inCompletionOrder(slow, fast)) {
  // Assume 'fast' completes before 'slow':
  Optional<Strand<String>> first = completed.findFirst();
  assert first.orElseThrow() == fast;
  String fastValue = fast.await(); // Caller marks 'fast' Delivered
} // close() is non-blocking and detaches listeners without cancelling 'slow'.

// IMPORTANT: Because inCompletionOrder never mutates candidates, the caller
// MUST still account for 'slow' before the Owning Scope exits:
slow.cancel(); // Transitions 'slow' to Cancel and Discard.
```

