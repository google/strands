# Strands Reference

This directory contains the technical reference documentation for **Strands**
(`com.google.async.strands`), organized into six reference documents:

## Reference Documents

*   [**Normative Specifications (`spec/`)**](spec/index.md): Pure semantic
    contracts and behavioral invariants (`[CORE-*]`, `[ENV-*]`,
    `[INTEROP-SPI-*]`, `[STREAM-*]`, `[COMP-*]`, `[TEST-RULE-*]`).
    Authoritative whenever any other document differs.
*   [**Integration Assumptions & Non-Goals**](integration-assumptions.md):
    Policy postures, external JDK/platform behavioral expectations
    (`IA-EXT-*`), and Strands SPI enforcement vs. non-defense boundaries
    (`IA-SPI-*`).
*   [**API Design & Java Surface Binding**](api-design.md): Concrete Java types,
    method signatures, `Result<T>` combinators, `Environment` discovery, and
    `StrandsInterop`.
*   [**Spec API Examples (`spec-api-examples/`, Non-Normative)**](spec-api-examples/index.md):
    Illustrative Java snippets anchored to specification `[ID]` invariants.
*   **Design Decisions & Kotlin Divergences** (`design-decisions.md`, *planned*)
*   **Implementation Architecture** (`architecture.md`, *planned*)
