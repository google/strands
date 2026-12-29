# Strands Spec API Examples *(Non-Normative)*

> [!IMPORTANT]
> **Non-Normative — Illustrative Only:** These Java API examples illustrate the
> behavioral contracts in [`spec/`](../spec/index.md) using the Java API design
> ([`api-design.md`](../api-design.md)). They are **not** authoritative; if any
> example conflicts with a normative specification in `spec/`, the specification
> always wins.

## Example Documents

| Examples | Invariant Prefixes | Normative Spec |
| :--- | :--- | :--- |
| [**Core API Examples**](core.md) | `[CORE-*]` | [`spec/core.md`](../spec/core.md) |
| [**Environment, Context & Observability Examples**](environment.md) | `[ENV-*]` | [`spec/environment.md`](../spec/environment.md) |
| [**Cross-Runtime Interop SPI Examples**](interop-spi.md) | `[INTEROP-SPI-*]` | [`spec/interop-spi.md`](../spec/interop-spi.md) |
| [**Streaming & Gatherers Examples**](streams.md) | `[STREAM-*]` | [`spec/streams.md`](../spec/streams.md) |
| [**Multi-Strand Composition Examples**](composition.md) | `[COMP-*]` | [`spec/composition.md`](../spec/composition.md) |
| [**Testing Harness Examples**](testing.md) | `[TEST-RULE-*]` | [`spec/testing.md`](../spec/testing.md) |

## Related Documentation

* [**Normative Specifications (`spec/`)**](../spec/index.md): Authoritative
  semantic contracts and invariants.
* [**API Design & Java Surface Binding**](../api-design.md): Concrete Java
  types, method signatures, and configuration hooks.
* [**Integration Assumptions & Non-Goals**](../integration-assumptions.md):
  External JDK/platform preconditions (`IA-EXT-*`), SPI boundaries (`IA-SPI-*`),
  and policy postures.
* [**Reference Hub**](../index.md): Overview of all Strands reference
  documents.
