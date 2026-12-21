# normadb-arith

Deterministic fixed-point arithmetic, quantization and hashing. Every score,
weight and hash that must be bit-identical across platforms is computed
here; no floating point reaches a persisted or compared value.

## Entry points

- `int`: checked integer arithmetic, floor division, `div_round`, `isqrt`.
- `bm25`: fixed-point BM25 and its logarithm.
- `rrf`: reciprocal rank fusion.
- `vector`: SQ8 quantization and the `i8` dot product, with an AVX2 kernel
  and a scalar path that must agree exactly.
- `hash`: SHA-256, CRC32C and xxHash64 helpers.
- `bloom`, `roaring_canon`: Bloom filters and canonical Roaring bitmaps.
- `heap`: `CountingAlloc`, a `System` wrapper counting live heap bytes and
  their peak, installed by tests that hold a path to a memory ceiling.

## Unsafe

This crate holds the only `unsafe` in the workspace: the AVX2 dot kernel,
`bytes_as_i8` and the `GlobalAlloc` impl of `CountingAlloc`. Each site carries `#[expect(unsafe_code, reason = "...")]`
and a `// SAFETY:` comment. New `unsafe` needs a design decision.

## Tests

Unit and property tests in `src/` (regressions under
`proptest-regressions/`), plus `conformance/vectors/arithmetic.json`
checked by `conformance/tests/arithmetic.rs`.

## Gates

`just check`, `just miri` (Miri over the whole crate), and `just g3` for any
change: the SIMD and scalar paths must give the same bits on portable x86-64
and `-C target-cpu=native`.

Overview: [ARCHITECTURE.md](../../ARCHITECTURE.md#4-module-map--dependency-boundaries),
[docs/semantics.md](../../docs/semantics.md#4-system-guarantees).
