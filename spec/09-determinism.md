# 09. Determinism and conformance

The same request against the same commit returns the same bytes on any
conforming implementation and hardware (G-REPLAY), and every sidecar can be
rebuilt byte for byte (G-REBUILD). This document states the rules that make
that true.

## 1. What is a function of what

| Output | Is a pure function of |
|---|---|
| A sidecar's bytes | The logical canonical rows live at its build commit, the pack, the layout epoch |
| A state patch's bytes | The same, at its commit |
| A version's shadow records | The canonical state rows of its version key at the build or patch commit (§3.1) |
| An `EvidencePack`'s bytes | The manifest of the pinned commit, the files it names, the request, the caller's labels |

Nothing else may influence them: not the CPU, thread count, order of
concurrent work, wall clock, random source, locale, hash-map iteration
order, or the bytes of a canonical file.

## 2. Encodings

- **Integers** in binary formats are little-endian, two's complement.
- **JSON** that is hashed or stored (manifests, views, EvidencePacks, pack
  hashing, replay tokens) is RFC 8785 canonical JSON. RFC 8785 orders keys
  by UTF-16 code units. An implementation may skip the common UTF-8 byte
  prefix of two keys, back up to the character boundary inside it, and
  transcode only the first differing characters. When escaping a string it
  may copy unescaped runs whole: every byte that needs escaping is ASCII,
  and ASCII bytes never occur inside a multi-byte UTF-8 sequence.
- **Text** is UTF-8. Text is never normalised except inside an analyzer.
- **Hashes:** SHA-256 for files, manifests, packs and results; CRC32C
  (Castagnoli) for sidecar sections; xxHash64 with seed 0 for Bloom
  filters.
- **Unicode data** is version 16.0 for every registry entry that depends
  on it.

## 3. Ordering and ties

Every sort is total. Ties are broken by a permanent ID, never by position
or arrival order.

| Sort | Order |
|---|---|
| Passage candidates in a channel | Score descending, `version_id` ascending, `seq` ascending |
| Versions after reranking | Score descending, `version_id` ascending |
| Vector lists to probe | Centroid score descending, list index ascending |
| Best centroid for a vector | Score descending, centroid index ascending |
| Graph entries in a slice | Pack priority tuple, then `edge_ord` ascending |
| Graph entries merged across segments | Pack priority tuple, then `edge_id` ascending |
| `asserted_at_desc`, `asserted_at_asc` priority components | Known days descending or ascending; unknown after every known day in both (`NULLS LAST`) |
| `lookup` with `history: true` | `valid_from` ascending, `asserted_at` ascending with unknown last (`NULLS LAST`), `version_id` ascending |
| Shadow records of one version | `from` ascending (records are disjoint) |
| Closure targets | Order of discovery under the two rules above |
| Bitmap directory keys, terms, URIs | Byte order |
| Manifest segments | `id` ascending |

No ordering depends on the ingestion order of versions of one version key.
K9 guarantees that overlapping members of a resolution set have distinct,
known `asserted_at`, so supersession never needs a tie-break.

### 3.1 Shadow records

For each member `v` of a resolution set ([01](01-data-model.md) §5), its
shadow records are constructed as follows, considering only the members
`w` of the same set with `w.asserted_at > v.asserted_at` (none if `v` is
undated, since K9 forbids an undated member to overlap any other):

1. Split `v`'s valid interval `[valid_from, valid_to)` at every
   `valid_from` and `valid_to` of such a `w` that lies strictly inside it.
2. For each piece, `a` is the smallest `asserted_at` among such `w` whose
   valid interval covers the piece. Pieces covered by none are dropped.
3. Merge adjacent pieces with equal `a`.
4. Sort the records `(from, to, a)` by `from`.

The result is unique for given rows. `v` is superseded at `(D, A)` exactly when a record has
`from ≤ D < to` and either `A` is unbounded or `a ≤ A`. Members of a kind
with `supersession = false` and versions outside the resolution set have no
records. The construction lives in `normadb-types` and is shared by the
builder, the committer, the query engine for reconstructed reads,
compaction, `verify` and the conformance oracle.

For a new segment, the resolution sets are those of the canonical rows at
its build commit (prior segments plus its own batch), so supersession within
one batch is in the segment's sidecar. Every derived quantity of the temporal sidecar (`eto`, `frag`, `meta`) and of the
state patch (`soff`, `srec`) is a function of these records.

### 3.2 Request hashing

`request_sha256` is the SHA-256 of the canonical JSON of the request after
normalisation. An absent `assertion_cutoff` and `"assertion_cutoff": null`
normalise identically, so they share a `request_sha256` and replay against
each other.

## 4. Integer arithmetic

- All scoring uses integers. Intermediate values use a type wide enough
  that overflow cannot occur within the limits of [00](00-overview.md) §6;
  an implementation MUST treat overflow as a fatal error, not wrap.
- `a div b` is integer division rounded toward negative infinity. In this
  specification it is only applied to non-negative operands unless stated.
- `div_round(a, b)`, for `b > 0`, rounds to nearest with halves away from
  zero: `sign(a) × ((2 × |a| + b) div (2 × b))`. With `|a| = q × b + r`
  this equals `sign(a) × (q + [2r ≥ b])`, which avoids the overflow-prone
  term `2 × |a|`; `q ≤ |a|`, so the negation always fits the type.
- When `a div b` is computed from truncating division, the correction
  `q − 1` applies only when the remainder is non-zero, so `|b| ≥ 2` and
  `q − 1` cannot overflow.
- `isqrt(n)` is the greatest integer whose square is at most `n`.

Floating point is used in exactly one place: quantizing a `float32` vector
(§5), one component at a time, so no ordering or fused-multiply freedom
exists.

## 5. Vectors

**Clip.** For `clip = "auto"`, `clip = 4.0f32 / sqrt(dim as f32)` using
IEEE 754 single-precision division and square root. `dim as f32` is exact
for every valid dimension (at most 8,192), and IEEE 754 square root is
correctly rounded, so the result is the same on every platform.

| `dim` | `clip` | Bytes (little-endian) |
|---|---|---|
| 384 | 0.20412413775920868 | `eb 05 51 3e` |
| 768 | 0.14433756470680237 | `3a cd 13 3e` |
| 1024 | 0.125 | `00 00 00 3e` |
| 1536 | 0.10206206887960434 | `eb 05 d1 3d` |

**Quantization.** `m = 127.0f32 / clip` (one division). For each component
`x`: `q = clamp(round_ties_even(x × m), −127, 127)` as `i8`. `x × m` may
round to ±infinity, which the clamp maps to ±127. Vectors with a
non-finite component are rejected at commit (K10); every component is
checked before any is quantized, and the error names the first non-finite
index.

**Norm.** The K10 norm of a cosine vector is the `f64` square root of the
sum of `f64(x) × f64(x)`, added strictly in index order, so its rounding
is the same on every platform.

**Score.** The dot product of two codes, summed in `i32` (no overflow up to
8,192 dimensions). Integer addition is associative, so any summation order
and any vector instructions are allowed.

**Training** is specified in [04](04-indexes.md) §8.2 and uses only the
operations above.

## 6. BM25 in fixed point

Values with suffix `_q` are unsigned Q32.32: the real value multiplied by
2^32. `ONE = 2^32`.

### 6.1 Logarithm

`log2_q(x)` for `x ≥ ONE`:

```
n    = position of the highest set bit of x          (x ≥ ONE, so n ≥ 32)
m    = x << (63 − n)                                 (64-bit; represents a value in [1, 2))
frac = 0
for i in 1 ..= 32:
    m = (m × m) >> 63                                (128-bit product)
    if m ≥ 2^64:
        frac = frac | (1 << (32 − i))
        m = m >> 1
return ((n − 32) << 32) + frac
```

`ln_q(x) = (log2_q(x) × 2977044472) >> 32`, with a 128-bit product.
The constant is `ln 2 × 2^32` rounded to nearest (`0xB17217F8`).

### 6.2 Term score

For a lexical field with `N` passages and total token length `L` over the
live segments, a term with document frequency `df`, and a passage with term
frequency `tf` and length `dl`; `k1m` and `bm` are the pack's `k1_milli` and
`b_milli`:

```
ratio_q = ((2N − 2df + 1) << 32) div (2df + 1)
idf_q   = ln_q(ONE + ratio_q)

D_q     = (tf << 32)
        + ((k1m × (1000 − bm)) << 32) div 1000000
        + ((k1m × bm × dl × N) << 32) div (1000000 × L)        (0 if L = 0)

tfn_q   = ((tf × (k1m + 1000)) << 64) div (1000 × D_q)
term_q  = (idf_q × tfn_q) >> 32
```

All products are 128-bit. This is BM25 with
`idf = ln(1 + (N − df + 0.5) / (df + 0.5))`.

For `N`, `df` below 2^64, `tf` below 2^32 and the limits below, these
intermediates fit 128 bits: `2(N − df) + 1 < 2^65`;
`k1m × (1000 − bm) < 2^42`, so its shift by 32 fits; `k1m × bm × N < 2^106`;
and `(tf << 32)` plus the second term of `D_q` is below `2^64 + 2^43`. Any
other overflow is the fatal error of §4. The length term may be evaluated as
`(k1m × bm × N) × dl` instead of `(k1m × bm × dl) × N`: integer
multiplication is exact, so both orders give the same product.

A passage's lexical score is `Σ boost × term_q` over fields and distinct
query terms, in `u64`. Limits: at most 64 distinct query terms per field
after analysis (extra terms are dropped, keeping the first 64 in order of
first occurrence), at most 8 lexical fields, `boost` at most 1,000,
`k1_milli` at most 10,000, `b_milli` at most 1,000, `N` below 2^31.

Any evaluation strategy, including dynamic pruning, is allowed if the
returned candidates and scores equal exhaustive evaluation.

### 6.3 Test vectors

| Function | Input | Output |
|---|---|---|
| `ln_q` | `1 × ONE` | 0 |
| `ln_q` | `2 × ONE` | 2977044472 |
| `ln_q` | `3 × ONE` | 4718503850 |
| `ln_q` | `10 × ONE` | 9889527671 |
| `ln_q` | `ONE + ONE div 2` | 1741459378 |
| `ln_q` | `1000001 × ONE` | 59337170322 |

With `N = 1,000,000`, `L = 80,000,000`, `k1m = 1200`, `bm = 750`:

| `df` | `tf` | `dl` | `idf_q` | `tfn_q` | `term_q` |
|---|---|---|---|---|---|
| 1,000 | 3 | 120 | 29666440361 | 6096082614 | 42107205675 |
| 1 | 1 | 80 | 57595710943 | 4294967296 | 57595710943 |
| 500,000 | 2 | 40 | 2977044472 | 6871947674 | 4763271155 |

## 7. Fusion and reranking

`rrf` for rank `r` in one channel is `weight × (2^32 div (rrf_k + r))`.
With `rrf_k = 60`:

| Rank | `2^32 div (60 + r)` |
|---|---|
| 1 | 70409299 |
| 2 | 69273666 |
| 3 | 68174084 |
| 10 | 61356675 |
| 200 | 16519104 |

`rrf_k + r` is computed in `u64` (both are below 2^32), and the quotient
is at most 2^32, so it fits `i64`.

The reranking formula is in [06](06-query.md) §5. All terms are `i64`.

## 8. What may change between commits

Determinism is per commit. Between commits:

| Commit kind | Eligible rows | Exact-mode vector results | Approximate vector results | Lexical scores |
|---|---|---|---|---|
| `ingest`, `state`, `erase`, `rollback` | Change as the data changes | Change as the data changes | Change as the data changes | Change as the data changes |
| `compaction` | Unchanged | Unchanged | May change (lists are retrained) | May change (removed rows leave the statistics) |
| `pack` with layout change | Unchanged | May change (`clip`) | May change | May change (analyzers) |
| `reserve`, `epoch`, `settings` | Unchanged | Unchanged | Unchanged | Unchanged |

A client that needs results stable across compaction uses
`vector_mode = "exact"` and pins a commit.

## 9. Conformance

The conformance suite (`conformance/`) contains:

1. **Golden databases:** small complete databases (canonical files,
   sidecars, manifests) for each reference pack, with the expected SHA-256
   of every sidecar.
2. **Golden queries:** requests with the expected `result_sha256`.
3. **Analyzer vectors:** for every registry entry, input text and the exact
   expected token sequence, in every supported language.
4. **Arithmetic vectors:** the tables of §5 to §7 and several thousand more.
5. **Commit scenarios:** batches with expected outcomes: accepted, or
   rejected with specific violations.
6. **Property tests:** random databases and read contexts checked against
   an **oracle** that evaluates eligibility, traversability and closure
   directly from the canonical tables, sharing no code with the
   query engine, builder or committer. The oracle is the definition of
   G-TIME and G-ACL; it computes supersession by brute force over each
   resolution set, not from shadow records.

The property tests MUST include:

| Property | Statement |
|---|---|
| **Uniqueness** | At most one eligible verified version per version key of a `supersession = true` kind at any `(T, D, A)` |
| **Cutoff equals truncation** | The eligible versions and traversable edges at a bounded cutoff `A` equal those at unbounded cutoff on the same database with every undated item, every item asserted after `A`, and every edge end asserted after `A` removed (the end reopened). This is the definition of the assertion half of G-TIME |
| **Path agreement** | The fast, before-the-segment and straddling in-force paths, patch overrides, overlays and reconstructed reads return the oracle's eligible set, and `omitted.undated_versions` equals the oracle's count |
| **Rebuild** | Sidecars and state patches rebuilt from canonical rows are byte-identical to the recorded ones, before and after compaction, including when `state_history` has pruned rows |
| **WAL equivalence** | A golden history committed through the write-ahead log ([03](03-commits.md) §7.3) answers every golden query like the segment path (same items, closure and evidence; commit numbers differ by the absent `reserve` commits), replays exactly, passes `verify` (every delta patch rebuilt byte for byte), and does so again after the log is flushed into a level-0 segment |
| **WAL erasure** | Content erased while in the log is absent from the flushed segment, and the flushed `wal/` files are deleted despite pins (D28) |

Conformance levels:

| Level | An implementation can |
|---|---|
| **Reader** | Serve every golden query with the expected hash |
| **Builder** | Also rebuild every golden sidecar with the expected hash |
| **Full** | Also pass every commit scenario and property test |

Release gate: the reference implementation passes at Full level on every
supported CPU target (x86-64 with and without AVX2/AVX-512, AArch64), with
one thread and with many. CI enforces this on every change by running the
suite against the committed hashes for portable x86-64 and native SIMD
builds and comparing their fingerprints (G3, [10](10-roadmap.md) §4).

## 10. Freedom left to implementations

An implementation may choose freely its memory layout, caching,
parallelism, I/O strategy, vector instructions, pruning strategies, and the
bytes of canonical files. It may not change any output named in §1.
