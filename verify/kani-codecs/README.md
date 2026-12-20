# Kani proofs: codecs

Bounded model-checking harnesses ([Kani](https://model-checking.github.io/kani/))
for NormaDB's byte-level decoders and canonical encoders. The crate declares
its own `[workspace]`, like [`fuzz/`](../../fuzz/README.md), so workspace
lints, `Cargo.lock` and `deny.toml` are untouched, and it reaches production
code only through public APIs (no `#[cfg(kani)]` inside workspace crates).

Every property is stated independently of the implementation: a round trip,
a canonical-form check, the absence of panics, or equality with a small
reference written from the specification.

## Running

Kani 0.68 brings its own nightly toolchain. Run one harness at a time, inside
a memory cap:

```sh
export PATH="$HOME/.cargo/bin:$PATH" CARGO_BUILD_JOBS=2
cd verify/kani-codecs
systemd-run --user --scope -p MemoryMax=3G -- \
  cargo kani -Z stubbing --harness get_var_accepts_only_put_var_bytes
```

`-Z stubbing` is needed by the harnesses that replace `std::fmt::format` (see
below).

## Harnesses

Solver times were measured on a shared 12-CPU machine with a 3 GB cap per
run (plus 512 MB swap), one harness at a time. "Timeout" means no verdict
within the stated limit, and "out of memory" means the run reached the
cap. Neither is a counterexample. The varint and dot-product rows are from
the first round; every other row is from the second round, after the
error-drop and unwind changes below.

| Harness | Property | Bounds | Result |
|---|---|---|---|
| `varint::get_var_accepts_only_put_var_bytes` | `get_var` returns `Some(v)` only when the consumed bytes equal `put_var(v)` | any input of 0..=11 bytes, unwind 12 | verified, 2.6 s |
| `varint::put_var_then_get_var_round_trips_and_leaves_the_tail` | `get_var(put_var(v) ++ [t]) = Some(v)` leaving exactly `[t]`, for every `u64` | all `u64`, any tail byte, unwind 12 | verified, 3.1 s |
| `arith::dot_i8_scalar_equals_the_exact_sum` | `dot_i8_scalar` equals the exact `i64` sum of products (no lane overflow) | two arbitrary `[i8; 9]` (one 8-lane chunk plus tail), unwind 11 | verified, 10.8 s |
| `arith::div_floor_i64_is_floor_division_on_i32_range_operands` | quotient `q` leaves `r = a − q·b` with `|r| < |b|` and the sign of `b`; fails only on `b = 0` | `a`, `b` in the `i32` range | timeout at 900 s, in the SAT solver at 160 MB (symbolic 64-bit `q·b`) |
| `arith::div_floor_i64_fails_on_min_over_minus_one` | `i64::MIN div −1` is an error | concrete | verified, 1.4 s (before the error-drop change: out of memory after 6.5 min) |
| `arith::div_round_i64_rounds_half_away_from_zero_on_i32_range_operands` | `|2(a − q·b)| ≤ b`, ties away from zero, never fails for `b > 0` | `a` in the `i32` range, `0 < b ≤ i32::MAX` | timeout at 900 s, in the SAT solver (symbolic 64-bit `q·b`) |
| `arith::div_round_i64_rejects_non_positive_divisors` | `b ≤ 0` is an error | all `i64` | verified, 1.5 s |
| `arith::div_round_extremes_do_not_overflow` | `MIN` dividends round without overflow | concrete | verified, 1.0 s |
| `arith::checked_shl_u128_fails_exactly_when_a_bit_is_lost` | `Ok(v)` iff `s < 128` and no set bit is shifted out, and then `v >> s = a` | all `u128`, all `u32` shifts | verified, 3.7 s |
| `arith::isqrt_u32_is_floor_square_root` | `r² ≤ n < (r + 1)²` | all `u32` | verified, 203.7 s |
| `nrmx::header_parse_never_panics` | `NrmxLayout::parse_header` never panics; success implies the magic and a known kind version | any 64 bytes, unwind 6 | verified, 1.9 s |
| `nrmx::layout_parse_never_panics_and_places_sections_canonically` | `NrmxLayout::parse` never panics; success implies canonical section placement and `file_len` | any 128 bytes (header plus a 2-entry table), unwind 10 | out of memory after 148 s, in `RawVec` growth |
| `nrmx::reader_open_never_panics` | `NrmxReader::open` never panics | any 128 bytes, CRC32C stubbed to an unconstrained value, unwind 10 | out of memory after 146 s, in `RawVec` growth |
| `roaring_canon::decoders_never_panic_and_canonical_decode_accepts_only_canonical_bytes` | portable and canonical decoders never panic; canonical decode succeeds only on bytes equal to the canonical encoding of its result | any 12 bytes, unwind 16 | out of memory after 467 s, in `roaring`'s `BitmapStore::to_array_store` and `binary_search` |
| `roaring_canon::canonical_encoding_round_trips_sets_of_at_most_two_values` | encode then canonical decode returns the same set | 0..=2 arbitrary `u32` values, unwind 5 | timeout at 900 s, in the same `roaring` code |
| `roaring_canon::canonical_encoding_round_trips_four_consecutive_values` | as above, through a run container | 4 consecutive values from any start, unwind 6 | out of memory after 791 s |
| `jcs::write_jcs_string_escapes_exactly_what_rfc8785_requires` | output equals a per-character RFC 8785 reference encoder | strings of 0..=2 arbitrary `char`s, unwind 10 | out of memory after 930 s |
| `jcs::write_jcs_string_parses_back_to_the_same_string` | a minimal JSON string parser reads the output back to the input | strings of 0..=2 arbitrary `char`s, unwind 16 | timeout at 900 s |
| `jcs::cmp_utf16_equals_utf16_code_unit_order` | `cmp_utf16(a, b) = a.encode_utf16().cmp(b.encode_utf16())` | two strings of 0..=2 arbitrary `char`s, unwind 10 | out of memory after 59 s, while building the formula |

## Modelling choices

- **Error drops.** Every harness that gets a `Result<_, NormaError>` now
  inspects it through `without_drop`, which forgets the result instead of
  dropping it. The drop glue of `NormaError` reaches the `serde_json::Value`
  maps in `ErrorDetail::target`. CBMC could not bound that `BTreeMap`
  traversal loop (more than 2,700 iterations, 3 GB, for the concrete
  `i64::MIN div −1` case), so every harness that dropped an error timed out
  or ran out of memory. No property here is about destructors. With the
  change, the arith harnesses that return errors verify in seconds.
- **Unwind bound on the header.** `header_parse_never_panics` has
  `#[kani::unwind(6)]`. Without a bound, CBMC kept unrolling the loop over
  `stale_kind_versions()` in `classify_kind_version`, which is 0 or 1 long
  for every kind, past 4,500 iterations. Unwinding assertions stay on, so
  the bound is checked, not assumed.

- **Error text.** Error constructors format a message with `format!`, which is
  irrelevant to these properties and very costly for CBMC. Harnesses that
  only inspect `Ok`/`Err` replace `std::fmt::format` with a function returning
  an empty `String` (`format_without_text`).
- **CRC32C.** `crc32c` picks its SSE4.2 kernel through
  `is_x86_feature_detected!`, whose `cpuid` inline assembly Kani does not
  support. `reader_open_never_panics` replaces `normadb_arith::hash::crc32c`
  with an unconstrained `u32`, which covers every checksum outcome.
- **Symbolic lengths.** Slicing a fixed array to a symbolic length made CBMC
  exceed the 3 GB cap (`dot_i8_scalar` at 17 elements) or time out, so later
  harnesses use fixed input lengths.

## Open work

Nine harnesses reach a verdict: both varint harnesses, the dot product, every
arith harness except the two `q·b` division properties, and the NRMX
header. The rest still fail within 3 GB or the time limit, for these
reasons:

- The two division properties are hard for the SAT solver: memory stays
  near 160 MB, so a longer limit or another solver may finish them.
- The NRMX layout and reader harnesses run out of memory in `Vec` growth
  over the symbolic section table.
- The roaring harnesses spend their time in the `roaring` crate's container
  conversions (`to_array_store`, `binary_search`), not in NormaDB code.
- The JCS harnesses build too large a formula from two symbolic `char`s
  (UTF-8 and UTF-16 encoding and `String` growth).

Smaller bounds would fit, but would check less than the rows above say.

## Not verifiable here

- **AVX2 vs scalar dot product.** `dot_i8` dispatches with
  `is_x86_feature_detected!("avx2")`; Kani rejects the `cpuid` inline
  assembly (`TerminatorKind::InlineAsm is not currently supported`), and the
  AVX2 kernel's LLVM intrinsics (`vpmaddwd` and friends) are not modelled
  either. Only the scalar kernel is proven; the SIMD/scalar agreement stays
  covered by `normadb-arith`'s randomized tests.
- **`normadb-sidecar/src/le.rs`.** The fixed-width readers are `pub(crate)`
  in a private module, so they are reachable only through the container
  parsers above, whose no-panic harnesses cover every `rd_*` call they make.
