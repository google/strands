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

## Related Documentation

* [**Integration Assumptions & Non-Goals**](../integration-assumptions.md):
  External JDK/platform preconditions (`IA-EXT-*`), SPI enforcement vs.
  non-defense boundaries (`IA-SPI-*`), and policy postures. *(Before
  implementing or writing tests for any `[ID]` clause citing `IA-*`, check that
  `IA-*` entry's Expected Behavior and Key Scope Boundaries under §1's Default
  Scope Rule so you do not add Posture 3 defenses or synthetic tests for
  assumed preconditions.)*
* [**API Design & Java Surface Binding**](../api-design.md): How the semantic
  constructs in `spec/*.md` map onto Java types and method signatures.
* [**Companion API Examples *(Non-Normative)***](../spec-api-examples/index.md):
  Illustrative Java examples anchored to the `[ID]` invariants above (specs in
  this directory remain the sole normative authority).
* [**Reference Hub**](../index.md): Overview of all Strands reference documents
  (including planned design-decision and architecture docs).
