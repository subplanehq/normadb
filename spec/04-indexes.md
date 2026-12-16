# 04. Indexes

Every segment carries sidecars built over exactly its own rows, in one
container format under one set of rules. Arithmetic, hashing and ordering
rules are defined in [09](09-determinism.md).

## 1. Sidecar container (`.nrmx`)

All integers are little-endian. All padding and reserved bytes are zero.

```
Header, 64 bytes
  0   4   magic            "NRMX"
  4   2   container_version  = 1
  6   2   kind             (table below)
  8   4   kind_version     accepted per kind (table below)
  12  4   layout_epoch
  16  8   segment_id
  24  4   section_count
  28  4   reserved
  32  32  pack_sha256

Section table, section_count × 32 bytes
  0   8   name             ASCII, zero-padded
  8   8   offset           from start of file; multiple of 64
  16  8   length           bytes
  24  4   crc32c           of the section bytes
  28  4   reserved

Sections, each starting at a 64-byte boundary, in table order
```

| `kind` | Sidecar | File |
|---|---|---|
| 1 | Rows | `index/rows.nrmx` |
| 2 | Temporal | `index/temporal.nrmx` |
| 3 | Bitmaps | `index/bitmaps.nrmx` |
| 4 | Graph | `index/graph.out.nrmx`, `index/graph.in.nrmx` |
| 5 | Hints | `index/hints.nrmx` |
| 6 | Vector | `index/vector.<space>.nrmx` |
| 7 | Lexical | `index/lexical.<field>.nrmx` |
| 8 | URI | `index/uri.nrmx` |
| 9 | State patch | `patches/<segment_id>/<tx>.nrmx` |
| 10 | Delta patch | `wal/<wal_id>.patch.nrmx` |

File names of kinds 1 to 9 are relative to the segment directory;
`index/` stands for `index/e<layout_epoch>/` ([02](02-storage.md) §4.2).
A delta patch lives under the database's `wal/` prefix, and its header
`segment_id` is the WAL entry's `id`.

**Kind versions.** `kind_version` is versioned per kind, not globally. A
writer writes the current version of its kind; a reader accepts exactly the
versions listed for that kind and rejects any other as `corrupt`. A new
layout for one kind (for example lexical positions) adds a version to that
kind's list without changing any other kind or the container.

| `kind` | Written | Accepted |
|---|---|---|
| 1 to 10 | 1 | 1 |

- **Sections.** Exactly the sections listed in each sidecar's definition,
  in that order. An empty section is present with length 0.
- **Canonical placement.** The first section starts at the first 64-byte
  boundary after the section table; each following section at the first
  64-byte boundary after the end of the previous one (an empty section at
  the aligned offset where it would start). The file is zero-padded to a
  multiple of 64 bytes and ends there. A container has one valid byte form
  per content.
- **Validation.** A reader rejects as `corrupt` any file with a bad magic,
  unsupported `container_version`, a `kind_version` not accepted for its
  kind, unknown `kind`, wrong
  section count or names, non-canonical placement, non-zero reserved or
  padding bytes, wrong length, or a section failing its CRC32C. Range
  readers validate the header and table from a prefix and verify each
  fetched section's length and CRC32C.

Section layouts can be memory-mapped or range-read without parsing the
whole file. A reader may also page a large section: it streams the section
once at open, validating every page exactly as a whole-file read does and
checking the section CRC32C, keeps only a sparse fence per page (its first
key and its own CRC32C), and later range-reads single pages, each checked
against its page CRC32C before use. Query readers page rows `eid` and
`eck`, URI `ustr` (pages of 64 `uidx` blocks; `ufilt` is then not held) and
lexical `dlen`. Paging changes residency only; the file format and every
result are unchanged.

## 2. Common rules

- **Derivation.** A sidecar is a pure function of the logical rows of the
  canonical tables live at its build commit, the Domain Pack and the layout
  epoch. Nothing else may influence its bytes (G-REBUILD).
- **Build state.** A sidecar reflects item state as of the commit that
  built its segment. Later changes arrive as state patches (§11).
- **Bloom filters.** `m` bits, where `m` is the smallest power of two not
  less than `10 × n` and not less than 64; `k = 7`. For key bytes `b`,
  `h = xxHash64(b, seed 0)`, `h1 = h mod 2^32`, `h2 = h div 2^32`, and bit
  `i` is `(h1 + i × h2) mod m` for `i` in `0..7`; `h1 + i × h2` is below
  2^35, so it is computed in `u64` without overflow. A `u32` key is its 4
  little-endian bytes; a `u64` key its 8. The section is exactly the bit
  array, `m / 8` bytes: bit `j` is bit `j mod 8` (LSB first) of byte
  `j div 8`.
- **Roaring bitmaps** use the 32-bit Roaring portable serialization in
  canonical form: a container is an array container if its cardinality is
  at most 4096 and a bitmap container otherwise, and is replaced by a run
  container if and only if the run container's serialized size is strictly
  smaller. A reader validates run and array containers record by record, so
  for input that is both malformed and truncated it reports the first
  defect in byte order. Bitmap containers and the descriptor blocks are
  bounds-checked as one block each, which reports the same defect because
  nothing is validated between their records.
- **Bitmap directory.** A set of named bitmaps is two sections: `dir` (a
  `u32` count, then entries
  `key_len: u16, key: bytes, offset: u64, length: u64`, keys strictly
  ascending by bytes) and `data` (the concatenated bitmaps; offsets relative
  to `data`, contiguous in key order and covering it exactly).
- **Sentinels.** Unknown `asserted_at` is `i32::MIN`. `i32::MAX` is never a
  stored assertion day, except where a section defines it (`hast`,
  `assert_lo`).
- **Sorted arrays.** Arrays called "sorted" are strictly ascending unless
  stated otherwise; offset arrays (`vpass`, `vblock`, `offs`, `soff`,
  `loff`) start at 0, are non-decreasing and end at the element count they
  index.

## 3. Rows sidecar

Maps between permanent IDs and segment ordinals.

| Section | Content |
|---|---|
| `vid` | `u64[V]`: `version_id` by `VersionOrd` |
| `vnode` | `u32[V]`: `node_id` by `VersionOrd` |
| `vpass` | `u32[V+1]`: first `PassageOrd` of each version |
| `vblock` | `u32[V+1]`: first `BlockOrd` of each version |
| `vidk`, `vido` | `u64[V]` sorted `version_id`, and `u32[V]` its `VersionOrd` |
| `nvk`, `nvo` | `u32[V]` `node_id` sorted (then by `VersionOrd`), and `u32[V]` the `VersionOrd` |
| `nfilt` | Bloom filter over the distinct `node_id`s in `vnode` |
| `eid` | `u64[E]`: `edge_id` by `EdgeOrd` |
| `eck` | `u64[]`: sorted `edge_id`s of this segment's canonical `edges` rows; position is the row |
| `redir` | `(node_id: u32, redirect_to: u32, tx: u64)[]`, sorted by `node_id`: the latest redirect row per node in this segment |

`V` is the number of versions in the segment; `E` the number of edges it
indexes (§6), `EdgeOrd` being an edge's rank by `edge_id` among them.
`vpass[0] = vblock[0] = 0`; both are non-decreasing; every stored
`VersionOrd` is below `V`.

To find the segment holding an item's content, a reader uses the manifest's
ID ranges, then `vidk` or `eck`.

## 4. Temporal sidecar

Answers "which versions are in force on day `D` under cutoff `A`".

| Section | Content |
|---|---|
| `vfrom` | `i32[V]`: `valid_from` by `VersionOrd`; non-decreasing by the segment sort order |
| `vto` | `i32[V]`: `valid_to` by `VersionOrd`, as asserted |
| `vast` | `i32[V]`: `asserted_at` by `VersionOrd`; `i32::MIN` if unknown |
| `eto` | `i32[V]`: effective end at unbounded cutoff (below) |
| `cto`, `cord` | For versions with `eto ≠ DAY_MAX`, sorted by `(eto, VersionOrd)`: `i32[C]` the `eto` and `u32[C]` the `VersionOrd` |
| `dir`, `data` | Checkpoint bitmaps: key `j` (decimal) for `j ≥ 1` with `j × 65536 ≤ C` holds the set `cord[0 .. j × 65536)` |
| `frag` | `u32[F]`: sorted `VersionOrd`s whose shadow union at unbounded cutoff is not a single suffix |
| `sord` | `u32[S]`: sorted `VersionOrd`s that have at least one shadow record |
| `soff` | `u64[S+1]`: index of the first record of each `sord` entry in `srec`; `soff[S]` is the record count |
| `srec` | Shadow records, 12 bytes each: `from: i32, to: i32, a: i32`; sorted by `from` within each version |
| `meta` | 8 bytes: `assert_lo: i32, assert_hi: i32` |

`vto`, `vast`, `eto` and everything derived from them reflect state at the
segment's build commit (§2). Every `sord` entry has at least one record.
Every derived section (`eto`, `cto`/`cord`, checkpoints, `frag`, `meta`) must
equal its recomputation from `vfrom`, `vto`, `vast` and the shadow records.

**Effective end.** With `U` the union of a version's shadow intervals,
`eto` is:

- `vto` when the version has no shadow record;
- `s` when `U` is the single interval `[s, vto)`, including `s = vfrom`
  when the version is shadowed throughout;
- `vfrom` otherwise; the version is then listed in `frag`.

**Assertion bounds.** `assert_lo` and `assert_hi` are the least and
greatest day over the segment's known `vast` values and all `srec[*].a`.
With no known day, `assert_lo = i32::MAX` and `assert_hi = i32::MIN`.

**In-force base algorithm on day `D`:**

```
a       = number of entries of vfrom that are ≤ D        (binary search)
p       = number of entries of cto   that are ≤ D        (binary search)
j       = p div 65536
ended   = checkpoint[j] (empty if j = 0) ∪ { cord[i] : j × 65536 ≤ i < p }
inforce = [0, a) − ended
        ∪ { f in frag : vfrom[f] ≤ D < vto[f], and no record of f contains D }
```

A record `(from, to, a)` **contains** `D` when `from ≤ D < to`. The cost is
two binary searches, one checkpoint, at most 65,535 residual entries and
the `frag` list, independent of segment size.

**In-force set under cutoff `A`.** `fixed` is the query's filters over
immutable attributes minus the `void` bitmap (§5). `void` is also checked on
every patch override (§11), so no sidecar or patch can admit a void version.
The paths below cover unpatched versions; patched versions are removed and
evaluated from their overrides (§11).

1. **Fast path.** `A` unbounded, or `assert_lo ≤ assert_hi` and
   `A ≥ assert_hi`: the base algorithm; every shadow record is active.
   Under a bounded `A`, versions of `assertion/unknown` that pass `fixed`
   and every other test are counted into `omitted.undated_versions` and
   removed.
2. **Before the segment.** `A` bounded and `A < assert_lo` (including every
   segment with no known day): no unpatched dated version is eligible.
   Patch overrides are still evaluated, and unpatched versions of
   `assertion/unknown` that pass `fixed`, `vfrom ≤ D < vto` and the state
   bitmaps are still counted into `omitted.undated_versions`.
3. **Straddling.** `A` bounded and `assert_lo ≤ A < assert_hi`: take
   `[0, a)`, intersect with `fixed` and the state bitmaps, and test each
   remaining unpatched version: `D < vto`; then, if `vast` is unknown,
   count it into `omitted.undated_versions` and drop it; otherwise keep it
   when `vast ≤ A` and no record with `a ≤ A` contains `D`.

Only straddling segments pay a linear cost. Query-level use is in
[06](06-query.md) §3.

### 4.1 Shadow records

For each member `v` of a resolution set ([01](01-data-model.md) §5.6), its
**shadow records** are disjoint intervals `[from, to)` inside `v`'s valid
interval, each with the earliest assertion day `a` from which `v` is
superseded there. Per version key:

1. Split `v`'s interval at every `valid_from` and `valid_to` of a member
   asserted after `v`.
2. For each piece, `a` is the least `asserted_at` among such members
   covering it. Pieces with no such member are dropped.
3. Merge adjacent pieces with equal `a`. Sort by `from`.

`v` is superseded at `(D, A)` exactly when a record contains `D` and
`a ≤ A`, or `A` is unbounded. A version outside every resolution set, or
whose `asserted_at` is unknown, has no records (K9). Every record is
non-empty, and its `a` is a known day after `v`'s own `asserted_at`.

Shadow records are a pure function of the canonical state rows at a commit.
A segment's records come from the resolution sets at its build commit: the
rows of earlier segments (`tx < seg.tx_max`) with the segment's own rows, so
supersession inside one batch is in the segment itself. Later changes reach
older segments through state patches (§11). Records exist only in sidecars
and patches and are rebuilt from canonical data (G-REBUILD).

## 5. Bitmaps sidecar

Named bitmaps over `VersionOrd` in one bitmap directory; keys are valid
UTF-8.

| Key | Members |
|---|---|
| `kind/<node kind>` | Versions of nodes of that kind |
| `class/<node class>` | Versions of nodes of that class |
| `scope/<path>` | Versions of nodes whose scope equals `<path>` or is under it; present for every prefix of every scope in the segment, and `scope/` for all |
| `variant/<variant>` | Versions with that variant |
| `lifecycle/<state>` | Versions in that lifecycle state |
| `tier/<tier>` | Versions at that tier |
| `acl/<acl_set_id>` | Versions with that ACL set |
| `flag/<flag name>` | Versions with that flag set |
| `auth/<level>` | Versions whose node has that authority level |
| `facet/<facet>/<value>` | Versions with that facet value |
| `void` | Void versions |
| `assertion/unknown` | Versions whose `asserted_at` is unknown |

`lifecycle/`, `tier/`, `acl/`, `flag/` and `assertion/unknown` reflect state
at the build commit and are corrected by patches (§11); the others cover
immutable attributes. Hierarchy is pre-expanded (`scope/us` contains
everything under `us/ny`), so a scope filter is a single lookup.

## 6. Graph sidecars

Two files with the same structure: `graph.out` (edges by source node) and
`graph.in` (edges by target node). A segment indexes edge `e` if and only
if, at the segment's build commit, the latest state row of `e` in the whole
database is in that segment; the entry carries that state. An edge is thus
indexed in exactly one segment at a time, apart from superseded entries
awaiting a tombstone (§11).

Mention targets are resolved with the mention state at build time. An edge
whose mention is unresolved appears in `graph.out` with neighbour 0 and not
in `graph.in`. When a mention's resolution changes, the committer writes a
new state row for each affected edge, re-indexing it in the new segment.

| Section | Content |
|---|---|
| `nodes` | `u32[M]`: sorted node IDs that have adjacency in this file |
| `offs` | `u64[M+1]`: entry offsets |
| `ents` | Entries, 40 bytes each |
| `skip` | Run tables for high-degree nodes |
| `nfilt` | Bloom filter over `nodes` |
| `ment` | `graph.out` only: `(mention_id: u64, EdgeOrd: u32)[]` sorted, for edges with a mention target |

`nodes` never contains 0. In `graph.in`, `ment` is empty.

**Entry:**

```
0   4   neighbour      NodeId of the other endpoint (0 if unresolved)
4   4   edge_ord       EdgeOrd
8   4   valid_from        Day
12  4   valid_to          Day
16  4   asserted_at       Day; i32::MIN if unknown
20  4   end_asserted_at   Day; i32::MIN if none
24  4   acl_set_id
28  4   flags
32  2   kind              edge kind ordinal from the pack
34  2   authority         authority level of the neighbour's node kind
36  1   severity
37  1   lifecycle
38  1   tier              tier rank from the pack
39  1   reserved
```

`lifecycle` is at most 3; `asserted_at` and `end_asserted_at` are never
`i32::MAX`; every `edge_ord` is an indexed edge. A reader tests each entry
against the read context: the edge covers `(D, A)`
([01](01-data-model.md) §5.8) when `valid_from ≤ D`, `asserted_at` passes
the cutoff, and either `D < valid_to` or `end_asserted_at` is known and
after `A`.

**Order.** Within a node, entries are sorted by the pack's priority tuple
([05](05-domain-packs.md) §5), then by `edge_ord` ascending. The tuple puts
the entries a query needs first, for example verified negative treatments
by descending severity, so the controlling entries of any node, however
large, are a prefix of its slice.

**Skip table.** For each node with at least 1,024 entries whose slice
consists of at most 256 maximal runs of equal `(kind, lifecycle)`, `skip`
holds those runs:

```
node_index: u32, run_count: u32,
run_count × { kind: u16, lifecycle: u8, reserved: u8, first: u32, count: u32 }
```

Records are sorted by `node_index` (strictly; each below `M`). A reader
jumps to the run of the edge kind it needs.

**Reading across segments.** A node's adjacency is the union of its slices
in every live segment, minus tombstoned entries (§11). A reader consults
each segment's `nfilt`, then merges the slices it finds in priority order.
The merge is bounded by the number of entries requested, not by degree.

## 7. Hints sidecar

Time-safe pruning summaries for negative treatment.

| Section | Content |
|---|---|
| `hnode` | `u32[H]`: sorted node IDs that have at least one indexed incoming edge of a `negative` kind in this segment |
| `hday` | `i32[H]`: the earliest `valid_from` among those edges |
| `hmask` | `u64[H]`: the OR of the category bits ([05](05-domain-packs.md) §4) of those edges |
| `hast` | `i32[H]`: the earliest known `asserted_at` among those edges, or `i32::MAX` when all of them are undated; never `i32::MIN` |

A hint is **conservative**: it considers edges in any lifecycle state and is
not reduced when an edge is later tombstoned. A reader takes the minimum
`hday` and minimum `hast` for a node across all segments. If `D` is earlier
than the minimum `hday`, or the cutoff is bounded and `A` is earlier than
the minimum `hast`, the node has no negative treatment and the graph is not
read; otherwise the reader inspects the edges. An undated-only node stores
`i32::MAX`, so it never lowers the minimum, and an undated edge never passes
a bounded cutoff. A hint can cause extra work; it can never hide a
treatment.

## 8. Vector sidecar

One file per vector space. Scoring is integer ([09](09-determinism.md) §5).

| Section | Content |
|---|---|
| `meta` | `dim: u32, n: u32, k: u32, clip: f32, metric: u8`, padded to 32 bytes |
| `pord` | `u32[n]`: `PassageOrd` of each slot, in storage order |
| `codes` | `i8[n × dim]`: quantized vectors, in storage order |
| `slot` | `u32[P]`: slot of each `PassageOrd`, or `0xFFFFFFFF` if the passage has no vector |
| `cent` | `i8[k × dim]`: centroids (empty if `k = 0`) |
| `loff` | `u32[k+1]`: first slot of each list (empty if `k = 0`) |

`n` is the number of passages of the segment with a vector; `P` the number
of passages in the segment. Vectors the segment holds for passages of older
segments ([02](02-storage.md) §5.8) have no slot: they are indexed by the
sidecar of the segment that holds their passage from the compaction that
merges the two segments or rehomes the vectors into it
([07](07-maintenance.md) §2.4). `metric` is 0 for cosine, 1 for dot. `dim` is at most 8192,
`clip` is finite and positive, and no code in `codes` or `cent` is `−128`.
`slot` and `pord` are mutual inverses over the `n` passages with a vector.
A reader holding `codes` whole checks the `−128` rule over all of it on
open. A range reader checks it on each code it scores and on nothing else,
so the outcome never depends on how the caller merged ranges, and bytes
fetched only to fill a gap between ranges are never examined.

- **Flat** (`k = 0`): used when `n < 65,536`. Storage order is ascending
  `PassageOrd`.
- **IVF** (`k > 0`): slots are grouped by list; inside a list, ascending
  `PassageOrd`. `loff[0] = 0` and `loff[k] = n`.

### 8.1 Quantization

Each component `x` of a canonical vector is quantized to

```
q = clamp(round_ties_even(x × (127 / clip)), −127, 127)
```

using `float32` operations in exactly that order. `clip` comes from the
pack; its default for a unit-norm space is `4 / sqrt(dim)`.

### 8.2 IVF training

Training uses only the codes and integer arithmetic.

1. `k` is the smallest power of two not less than `isqrt(n)`, clamped to
   `[64, 65536]`.
2. **Sample.** If `n ≤ 262,144` the sample is all vectors in `PassageOrd`
   order. Otherwise it is the vectors at positions `(i × n) div 262,144`
   for `i` in `0 .. 262,144`. Let `s` be the sample size.
3. **Initialise.** Centroid `j` is the sample vector at position
   `(j × s) div k`.
4. **Iterate 10 times:**
   - assign each sample vector to the centroid with the greatest dot
     product (`i32`); ties go to the lowest `j`;
   - for each centroid with at least one member, sum its members per
     component in `i64`, which is exact (`|sum| ≤ 2^18 × 127`, the sample
     holding at most 2^18 vectors) whatever the order of addition; let `M`
     be the greatest absolute component of the
     sum; if `M > 0`, the new component is `div_round(sum × 127, M)`;
     otherwise the centroid is unchanged.
5. **Assign** every vector to its best centroid as in step 4.

### 8.3 Search in one segment

Input: query code `q`, eligible passage set `G`, candidate count `c`.

1. If `k = 0`, or at most `exact_threshold` (default 8,192) passages in `G`
   have a vector: score exactly those passages.
2. Otherwise, score `q` against all centroids, take the `nprobe` best lists
   (ties to the lowest `j`), and score the passages of those lists that are
   in `G`. Default `nprobe = clamp(k div 16, 8, 256)`.
3. Return the `c` best by `(score descending, version_id ascending, seq
   ascending)`.

Both orders are total: list indices are unique, and a passage is scored at
most once. An implementation may therefore select the `nprobe` best lists,
or the `c` best passages, and sort only those; the result equals a full sort
and truncation.

Every segment uses the same quantization, so scores across segments are
directly comparable.

## 9. Lexical sidecar

One file per lexical field declared by the pack. No positions are stored;
phrase queries are not part of v0.1.

| Section | Content |
|---|---|
| `meta` | `docs: u32, terms: u32, total_len: u64`, padded to 32 bytes |
| `dlen` | `u32[P]`: token count of each passage in this field |
| `tidx` | Block index: for every 64th term, `offset: u64` into `tdir` |
| `tdir` | Term dictionary, sorted by term bytes |
| `post` | Posting lists |

`docs = P` and `total_len` is the sum of `dlen`. **Terms** are the UTF-8
bytes of analyzed tokens; a token longer than 255 bytes is discarded.

**Dictionary entry:**

```
shared: u8        bytes shared with the previous term (0 at a block start)
suffix_len: u8
suffix: bytes
df: u32           passages containing the term
post_off: u64
post_len: u32
```

Terms are strictly ascending. `1 ≤ df ≤ docs`, and each list's posting count
equals `df`. Posting lists are contiguous in term order: the first
`post_off` is 0, each next one is the previous `post_off + post_len`, and
together they cover `post` exactly; `tdir` has no trailing bytes.

**Posting list.** Passages are in ascending `PassageOrd`, in blocks of up to
128. Each block:

```
last_doc: u32     greatest PassageOrd in the block
count: u8         postings in the block minus 1
doc_bits: u8
tf_bits: u8
reserved: u8
doc deltas        count+1 values, doc_bits each, packed LSB first, padded to a byte
tf − 1            count+1 values, tf_bits each, packed LSB first, padded to a byte
```

The first delta of a block is relative to the previous block's `last_doc`,
or to −1 for the first block; every delta is at least 1 and every posting is
below `P`. `doc_bits` and `tf_bits` are the minimum widths that hold the
block's greatest value.

A block of up to 128 postings takes at least 8 bytes. A reader treats a
`df` it did not read from the dictionary itself as untrusted and never
pre-allocates more postings than `post_len` bytes can hold at that density.

BM25 scoring is fixed-point ([09](09-determinism.md) §6). A query's global
statistics are sums over live segments: `docs` and `total_len` from the
manifest, `df` from each segment's dictionary.

## 10. URI sidecar

Resolves URIs, including aliases, to node IDs.

| Section | Content |
|---|---|
| `uidx` | For every 32nd URI, `offset: u64` into `ustr` |
| `ustr` | Sorted URIs, front-coded: `shared: u16, suffix_len: u16, suffix, node_id: u32` |
| `ufilt` | Bloom filter over the URIs |

URIs are valid UTF-8 and strictly ascending by bytes; `shared` is 0 at
every `uidx` block start; `node_id` is never 0.

An erased node is listed under `urn:normadb:erased:<node_id>` only, and its
aliases are absent: compaction rewrites its row and drops its alias rows
([07](07-maintenance.md) §2.3). Until then, readers apply the erasure
records, so an erased URI never resolves after the erase commit.

## 11. State patch

A state patch records, for one older segment, every item whose state
changed after the segment was built. It is **cumulative**: a new patch
replaces the previous one for that segment, and at most one patch per
segment is live.

| Section | Content |
|---|---|
| `meta` | `tx: u64`, padded to 32 bytes |
| `vord` | `u32[N]`: sorted `VersionOrd`s whose state is overridden |
| `vstate` | `N` records, 24 bytes each |
| `soff` | `u64[N+1]`: index of the first record of each override in `srec`; `soff[N]` is the record count |
| `srec` | Shadow records, 12 bytes each: `from: i32, to: i32, a: i32` |
| `etomb` | A Roaring bitmap of `EdgeOrd`s that are no longer current |

`tx` is never 0.

**Override record:**

```
0   4   valid_from
4   4   valid_to
8   4   asserted_at   i32::MIN if unknown
12  4   acl_set_id
16  4   flags
20  1   lifecycle
21  1   tier
22  1   gone          1 if the version is erased or withdrawn
23  1   reserved
```

`gone` is 0 or 1; `asserted_at` is never `i32::MAX`.
`srec[soff[i] .. soff[i+1])` is the complete current shadow list of
override `i` (§4.1), sorted by `from`; it is empty when the version has no
records.

**Overrides.** A version in segment `seg` is written as an override
whenever, at the patch's commit:

- its own state changed after `seg.tx_max`;
- it is erased or withdrawn (`gone = 1`); or
- any member of its version key was created, changed or withdrawn after
  `seg.tx_max`, which may change its shadow records without changing its
  own state.

The last rule depends only on canonical state rows, so it holds after
state-history pruning and needs no build-time sidecar.

**Applying a patch.** For a segment with a live patch:

- a `VersionOrd` in `vord` is removed from every result computed from the
  temporal sidecar and from the `lifecycle/`, `tier/`, `acl/`, `flag/` and
  `assertion/unknown` bitmaps, then evaluated on its own from its override
  record and shadow list against the full read context, including the
  cutoff. A void or gone override is never eligible. Overrides are never
  gated by `assert_lo` or `assert_hi`. The bitmaps over immutable attributes
  (`kind/`, `class/`, `scope/`, `variant/`, `auth/`, `facet/`, `void`) stay
  valid;
- an `EdgeOrd` in `etomb` is skipped wherever it appears in a graph slice.

An edge's current state is always indexed in the segment holding its latest
state row, so edge patches are tombstones only. A patch is derivable from
the canonical state tables; compaction folds patches into the merged
segment and removes them.

## 12. Delta patch

A delta patch records the state changes one write-ahead log entry
([03](03-commits.md) §7.3) makes to items indexed elsewhere: in older
segments, in earlier entries, and in the entry itself where its state or
shadows differ from its standalone build. Unlike a state patch (§11) it is
keyed by permanent IDs, so the committer derives it without reading any
older segment's rows sidecar, and it is **not** cumulative: each entry
carries its own patch, and readers layer the patches in log order. It is
omitted from the manifest when it would be empty.

| Section | Content |
|---|---|
| `meta` | `tx: u64`, `wal_id: u64`, 16 reserved zero bytes |
| `vseg` | `u64[N]`: segment or entry ID holding each overridden version |
| `vid` | `u64[N]`: `VersionId` of each overridden version |
| `vstate` | `N` override records, 24 bytes each, laid out as in §11 |
| `soff` | `u64[N+1]`: index of the first record of each override in `srec`; `soff[N]` is the record count |
| `srec` | Shadow records, 12 bytes each: `from: i32, to: i32, a: i32` |
| `eseg` | `u64[M]`: segment or entry ID holding each tombstoned edge |
| `eid` | `u64[M]`: `EdgeId` of each tombstoned edge |

**Validation.** Beyond §1, a reader rejects as `corrupt` a delta patch
whose `pack_sha256` is not the manifest's pack; whose `meta` is not 32
bytes or has non-zero reserved bytes; whose `tx` or `wal_id` is 0, or
differs from the manifest entry that names it; whose `wal_id` differs from
the header's `segment_id`; with any zero segment, version or edge ID; with
overrides not strictly ascending by `(vseg, vid)` or tombstones not
strictly ascending by `(eseg, eid)`; with an override whose `asserted_at`
is `i32::MAX`; or with a shadow list that is not canonical (§4.1: sorted
by `from`, disjoint, inside the override's valid interval, none when
`asserted_at` is unknown). `srec[soff[i] .. soff[i+1])` is the complete
current shadow list of override `i`.

**Derivation.** For an entry with rows `R` committed at `tx`, the patch
holds:

- an override, with its current state and complete shadow list at `tx`,
  for every version outside the entry whose state or resolution set `R`
  changes, under the same rules as a state patch's overrides (§11);
- a self-override for every version of the entry whose state or shadows at
  `tx` differ from those of the entry's standalone build;
- a tombstone for every edge that an older segment or earlier entry
  indexes at a state `R` supersedes.

It is a pure function of the canonical rows of the manifest at `tx`, the
pack and the layout epoch, so `verify rebuild` regenerates it byte for
byte (G-REBUILD).

**Layering.** Readers apply the delta patches of `wal[]` in ascending
entry order. For each target segment or entry still live in the manifest:

- the target is skipped when it is a stored segment whose own state patch
  was written at or after the entry's `tx`, because that patch already
  covers the entry;
- each override is translated to the target's `VersionOrd` and replaces
  any earlier override of that version, then applies exactly as a state
  patch override (§11);
- each tombstone is translated to the target's `EdgeOrd` and is skipped
  wherever it appears in a graph slice.

A version or edge named by a patch but absent from a live target is
`corrupt`. A target no longer in the manifest is ignored. A WAL flush
([07](07-maintenance.md) §3.3) folds the flushed entries' patches into the state
patches of the output and of every segment they targeted, and removes
them.
