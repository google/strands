# Strands Normative Specifications

This directory contains the normative semantic specifications for **Strands**
(`com.google.async.strands`), grounded in the non-normative
[Guiding Principles](core.md#guiding-principles-non-normative) in `core.md`.
Each invariant has a stable bracketed identifier (such as `[CORE-EXEC-1]`,
`[COMP-FIRST-1]`, `[ENV-CTX-1]`, `[INTEROP-SPI-SCOPE-1]`, `[STREAM-EMIT-2]`, or
`[TEST-RULE-1]`) for traceability across specifications, implementation reviews,
and conformance tests.

## Specification Documents

| Specification | Invariant Prefixes | Scope |
| :--- | :--- | :--- |
| [**Core Specification**](core.md) | `[CORE-EXEC-*]`, `[CORE-SCOPE-*]`, `[CORE-STRAND-*]`, `[CORE-FAIL-*]` | Execution trees, single-execution permit, structured scopes, strand lifecycle, deadlines, cancellation, and failure/outcome semantics. |
| [**Multi-Strand Composition Specification**](composition.md) | `[COMP-ALL-*]`, `[COMP-FIRST-*]`, `[COMP-SETTLE-*]`, `[COMP-RULES-*]` | Conjunctive (all-successful), disjunctive (first-successful), and settlement (all-completed) composition over multiple strands, plus delegated lifecycle control. |
| [**Environment, Logical Context & Observability Specification**](environment.md) | `[ENV-HOOK-*]`, `[ENV-DEFAULT-*]`, `[ENV-CTX-*]`, `[ENV-OBS-*]`, `[ENV-ERR-*]`, `[ENV-SCHED-*]` | Environment discovery, overlays, logical context propagation, lifecycle observability, unhandled-error escalation, and backing executors. |
| [**Cross-Runtime Interoperability SPI Specification**](interop-spi.md) | `[INTEROP-SPI-SCOPE-*]`, `[INTEROP-SPI-PAIRED-*]`, `[INTEROP-SPI-ATTACH-*]`, `[INTEROP-SPI-TOPLEVEL-*]`, `[INTEROP-SPI-DISCOVERY-*]` | Low-level SPI for bridging external runtimes into scopes, execution trees, companion attachments, and ambient tree discovery. |
| [**Streaming & Gatherers Specification**](streams.md) | `[STREAM-RULES-*]`, `[STREAM-EMIT-*]`, `[STREAM-ORDER-*]`, `[STREAM-GATHER-*]` | Emitted streams with backpressure, completion-order streams, and concurrent stream gatherers. |
| [**Testing Specification**](testing.md) | `[TEST-RULE-*]` | Isolated test execution trees, scoped test opt-in, safety timeouts, failure assertions, and unhandled-error capture. |

*(Planned companion ecosystem adapter specifications — such as Kotlin Coroutines
and RxJava 3 interoperability — will be added to this index as those adapters
graduate.)*

## Companion API Examples *(Non-Normative)*

Illustrative Java API examples anchored to the `[ID]` invariants above live in
[`spec-api-examples/`](../spec-api-examples/index.md) (specs in this directory
remain the sole normative authority):

* [**Core API Examples**](../spec-api-examples/core.md) (`[CORE-*]`)
* [**Environment, Context & Observability Examples**](../spec-api-examples/environment.md)
  (`[ENV-*]`)
* [**Cross-Runtime Interop SPI Examples**](../spec-api-examples/interop-spi.md)
  (`[INTEROP-SPI-*]`)
* [**Streaming & Gatherers Examples**](../spec-api-examples/streams.md)
  (`[STREAM-*]`)
* [**Multi-Strand Composition Examples**](../spec-api-examples/composition.md)
  (`[COMP-*]`)
* [**Testing Harness Examples**](../spec-api-examples/testing.md)
  (`[TEST-RULE-*]`)

## Related Documentation

* [**API Design & Java Surface Binding**](../api-design.md): How the semantic
  constructs in `spec/*.md` map onto Java types and method signatures.
* **Design Decisions & Kotlin Divergences** (`design-decisions.md`, *planned*)
* **Implementation Architecture** (`architecture.md`, *planned*)
* [**Reference Hub**](../index.md): Overview of all Strands reference
  documents.
* **User Guide** (`docs/index.md`): Task-oriented guides and idioms for writing
  concurrent code with Strands.
