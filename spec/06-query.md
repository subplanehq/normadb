# 06. Query and evidence

## 1. Read context

Every read fixes the read context `(T, D, A, labels, L)` before it touches
data:

| Value | Symbol | Source | Default |
|---|---|---|---|
| `tx` | `T` | Request | The head commit when the request arrives |
| `as_of` | `D` | Request | The server's current UTC date |
| `assertion_cutoff` | `A` | Request: `YYYY-MM-DD` or `null` | Absent or `null`: unbounded |
| `labels` | | The caller's identity ([08](08-api.md) §3) | `{public}` |
| `lifecycle`, `min_tier` | `L` | Request | `{verified}`, no minimum tier |

The resolved values are echoed in every response (`context.assertion_cutoff`
is a string or `null`). Clock- and head-dependent defaults are resolved
once; a replayable request carries the resolved values. An unbounded cutoff
is never resolved to a date.

Every stage below applies this one read context and may read only rows
eligible under it ([01](01-data-model.md) §5): a version must be effective
at `(T, D, A)`, not void, in `L`, pass the ACL test, and not be erased or
withdrawn; an edge must cover `(D, A)` and pass the same lifecycle, ACL and
erasure tests. Under a bounded `A`, an item whose `asserted_at` is unknown
is never eligible.

The state at `T` is that of the manifest of `T`: its segments and its
`wal[]` entries, applied in ascending ID order. A reader adopts a WAL entry
by verifying `wal/<id>.parquet` (size and SHA-256), building the entry's
sidecars in memory from its rows and the point rows of older items it
references ([03](03-commits.md) §7.3), and caching them by entry ID and
hash. Delta patches are then layered in log order: an entry's overrides and
tombstones apply to the segments and earlier entries they target, except a
segment whose stored state patch was written at or after the entry's
commit. ACL sets and redirects merge across segments and entries. Exact
replay (§9) requires every file of the manifest, `wal/` files included;
reconstructed reads (§11) apply the entries like segments.

## 2. Query request

```json
{
  "tx": 42, "as_of": "2024-03-01", "assertion_cutoff": null,
  "lifecycle": ["verified"], "min_tier": "reviewed",
  "query": {"text": "termination without notice", "lang": "en",
            "vectors": {"default": [0.013, -0.021, "…"]}},
  "filter": {"scope": ["us/ny"], "kinds": ["statute_section", "holding"],
             "variants": ["en"], "facets": {"issuer": ["legislature"]},
             "nodes": [], "exclude_flags": ["translation"]},
  "retrieval": {"top_k": 10, "candidates": 200, "vector_mode": "auto", "nprobe": null,
                "passages_per_version": 3, "collapse_variants": true},
  "closure": {"profile": "default"},
  "budget": {"max_bytes": 24000},
  "explain": false
}
```

| Field | Rule |
|---|---|
| `assertion_cutoff` | Optional. `YYYY-MM-DD` or `null`; absent and `null` both mean unbounded and hash identically in `request_sha256` ([09](09-determinism.md) §3) |
| `labels` | Optional. A subset of the caller's labels ([08](08-api.md) §3) |
| `overlay` | Optional. A built, uncommitted batch evaluated on top of `tx` ([03](03-commits.md) §13) |
| `query.text` | Optional. Enables the lexical channel |
| `query.lang` | Optional. Selects per-variant analyzers |
| `query.vectors` | Optional. One entry per vector space; each enables a vector channel |
| `filter.*` | Each list is a union; different filters intersect. Empty or absent means no restriction |
| `filter.nodes` | URIs; restricts retrieval to these nodes |
| `retrieval.top_k` | 1 to 100 |
| `retrieval.candidates` | Per-channel candidate count, `top_k` to 2,000 |
| `retrieval.vector_mode` | `auto` or `exact` |
| `closure` | A profile name, or `null` for no closure |
| `budget.max_bytes` | Limit on UTF-8 bytes of returned text; or `max_tokens` with `bytes_per_token_milli` (default 4000), converted as `max_tokens × bytes_per_token_milli div 1000` |

At least one of `query.text` and `query.vectors` MUST be present. The query
pipeline has five stages.

## 3. Stage 1: eligibility

Produces, for each live segment, the set `G` of eligible versions.

**Segment pruning.** A segment is skipped when its zone map shows that no
version can be in force on `as_of`, or when none of its scopes intersects
the scope filter. Under a bounded `A`, it is also skipped when it has no
state patch, its zone map has `has_undated = false`, and either
`min_asserted_at` is `null` or `A < min_asserted_at`
([03](03-commits.md) §2). A segment with undated versions is never pruned on
`A`, because they must still be counted (below). The zone map reflects the
build commit, and a patch or a reconstructed read (§11) may see other
validity or assertion days, so a segment with a state patch is never pruned
on `as_of`, and reconstructed reads prune on scopes only.

**Per segment:**

```
fixed   = (intersection over the filters kind, scope, variant, facet, node
          (each filter is the union of its bitmaps)) − void
inforce = temporal in-force set at (D, A)                  (04 §4; below)
life    = union of lifecycle/<s> for s in the lifecycle filter
tier    = union of tier/<t> for every tier with rank ≥ min_tier
acl     = union of acl/<id> for every ACL set the labels satisfy
flagged = union of flag/<f> for f in exclude_flags
state   = (inforce ∩ life ∩ tier ∩ acl) − flagged

if the segment has a state patch:                           (04 §11)
    state = state − patch.vord
    for each override: add its VersionOrd to state if it is not gone, is
    not void, and passes the same tests using the override's values,
    including the (D, A) test against its own valid interval, asserted_at
    and shadow records (soff/srec)

G = fixed ∩ state
```

The ACL sets a caller satisfies are computed once per request from the
`acl_sets` table. The eligible passages of a segment are the passage ranges
of the versions in `G`.

**Void versions.** `void` is subtracted in `fixed`, and the per-version
check used for patch overrides rejects a void override, so a void version is
never in `G` whatever a sidecar or patch says about its state.

**Temporal in-force set.** The temporal sidecar ([04](04-indexes.md) §4)
holds `vfrom`, `vto`, the asserted day `vast`, the effective end at
unbounded cutoff `eto` with its `cto`/`cord` checkpoints, the list `frag` of
versions with fragmented shadows, the sparse shadow directory
`sord`/`soff`/`srec`, and `meta` with `assert_lo`/`assert_hi`: the least and
greatest known day over the segment's own `asserted_at` values and its
shadow `a` values. A segment with no known day has the empty-known sentinel
`assert_lo = i32::MAX`, `assert_hi = i32::MIN`. Each path computes the set
for unpatched versions; a `VersionOrd` in the patch's `vord` is always
removed and evaluated from its override.

1. **Fast path.** `A` unbounded, or `assert_lo ≤ assert_hi` and
   `A ≥ assert_hi`: the in-force algorithm of [04](04-indexes.md) §4 over
   `eto`, plus each version of `frag` tested individually against `vto` and
   its shadow records. Cost equals an unbounded read. Under a bounded `A`,
   the versions of `assertion/unknown` that also pass `fixed`, `as_of`
   (against `vto`), lifecycle, tier, ACL and `flagged` are counted into
   `omitted.undated_versions` and removed.
2. **Before the segment.** `A` bounded and (`assert_lo > assert_hi` or
   `A < assert_lo`), which includes every empty-known segment: the unpatched
   set is empty. Patch overrides are still evaluated (a patch may have
   backfilled or corrected an item to a day `≤ A`), and unpatched versions of
   a non-empty `assertion/unknown` that pass the path-1 tests are still
   counted into `omitted.undated_versions`.
3. **Straddling.** Otherwise: take the `vfrom` prefix (`vfrom ≤ D`),
   intersect with `fixed` and the state bitmaps, and test each remaining
   unpatched version: `D < vto`; then, if `vast` is unknown, count it into
   `omitted.undated_versions` and drop it; otherwise keep it when
   `vast ≤ A` and no shadow record `[from, to, a)` has `from ≤ D < to` and
   `a ≤ A`.

Only straddling segments pay a linear cost. Patch overrides are never gated
by `assert_lo`/`assert_hi`; they are always evaluated against the read
context directly.

**Patched versions.** The patch's `vord` is removed from the temporal
result and from the `lifecycle/`, `tier/`, `acl/`, `flag/` and
`assertion/unknown` bitmaps. Each override is evaluated from its 24-byte
record and its own shadow list in `soff`/`srec`. An override with unknown
`asserted_at` that passes every other test under a bounded `A` is counted
into `omitted.undated_versions`.

**Undated count.** `omitted.undated_versions` is the number of versions,
summed over segments, that pass every Stage 1 test (`fixed`, `!void`,
`as_of`, lifecycle, tier, ACL, `exclude_flags`, not gone) and are excluded
only because `A` is bounded and their `asserted_at` is unknown. It is `0`
when `A` is unbounded and is reported only in the `EvidencePack` (§8).

`G` is the only gate. Stages 2 to 5 read nothing outside it, apart from
graph entries, which are gated individually by the same tests.

## 4. Stage 2: hybrid retrieval

Each channel returns up to `candidates` passages.

**Vector channel** (one per supplied vector). The query vector is quantized
([04](04-indexes.md) §8.1) and each segment is searched inside `G`
([04](04-indexes.md) §8.3). Segment results are merged by
`(score desc, version_id asc, seq asc)`. `vector_mode = "exact"` scores
every eligible passage with a vector; its results do not depend on how data
is divided into segments.

**Lexical channel.** The query text is analyzed once per lexical field and
terms are combined disjunctively. A passage's score is the sum, over fields
and query terms, of the fixed-point BM25 term score times the field's boost
([09](09-determinism.md) §6). Only passages in `G` are scored. Results are
merged in the same order as the vector channel.

**From passages to versions.** In each channel, a version's rank is the
rank of its best passage; ranks are then renumbered 1, 2, 3 … over
versions. The best `passages_per_version` passages of each version are
kept, ordered by best channel rank, then `seq`.

## 5. Stage 3: authority reranking

For each candidate version, with `r_c` its rank in channel `c` (absent if
not in that channel's candidates):

```
rrf     = Σ over channels  weight_c × (2^32 div (rrf_k + r_c))
base    = rrf
        + authority_bonus(authority level of the node)
        + recency_bonus(as_of − valid_from)
        − Σ flag penalties for flags set on the version
```

- `authority_bonus`: the bonus of the `[[rerank.authority]]` entry with the
  greatest `level` not above the node's level, or 0.
- `recency_bonus`: the bonus of the `[[rerank.recency]]` entry with the
  smallest `max_age_days` not below the age in days, or 0. A version with
  `valid_from = DAY_MIN` gets 0.
- Vector channels use `vector_weight`; the lexical channel uses
  `lexical_weight`.

Candidates are sorted by `(base desc, version_id asc)`. The first
`min(candidates, 4 × top_k)` form the **rerank window**. For each version in
it, the node's negative treatment is checked (§6.1) and

```
final = base − negative_penalty   if the node has traversable negative treatment
final = base                      otherwise
```

The window is sorted by `(final desc, version_id asc)`.

**Variant collapse.** If `collapse_variants` is true, only the best version
of each node is kept; the others are reported under `variants`. Nodes are
compared after redirect resolution ([01](01-data-model.md) §9.2).

The first `top_k` versions are the **seeds**. No neural model runs in the
database; a client that wants a cross-encoder applies it to the returned
pack.

## 6. Stage 4: mandatory closure

Closure attaches the context a seed must not be read without. It reads the
graph only; it never searches.

A graph entry is **traversable** when its edge is eligible under the read
context and its far endpoint is a node with at least one eligible version,
or a `container` or `entity` node. Tombstoned entries are skipped
([04](04-indexes.md) §11). A node's adjacency includes that of every node
redirected to it.

**Edge coverage.** A graph entry carries `valid_from`, `valid_to`,
`asserted_at` and `end_asserted_at` ([04](04-indexes.md) §6). Its edge
covers `(D, A)` when all hold:

1. `valid_from ≤ D`;
2. `A` is unbounded, or `asserted_at` is known and `asserted_at ≤ A`;
3. `D < valid_to`, or (`A` bounded and) `end_asserted_at` is known and
   `end_asserted_at > A`.

At unbounded cutoff this is `valid_from ≤ D < valid_to`. An entry whose end
was asserted after `A` is read as still open.

**Far endpoint.** Its eligible versions are computed under the same
`(T, D, A)` rule as Stage 1, so a void version, a version asserted after
`A`, an undated version under a bounded `A`, or a version superseded on `D`
by a version asserted at or before `A` never makes an edge traversable.

**Priority.** The pack's priority tuple ([05](05-domain-packs.md) §5) may
use `asserted_at_desc` and `asserted_at_asc`. In both, unknown
`asserted_at` sorts after every known day (`NULLS LAST`); remaining ties are
broken as in [09](09-determinism.md) §3.

### 6.1 Negative treatment

For each seed node, and each version in the rerank window:

1. Take, for the node, the minimum `hday` and minimum `hast` across segments
   ([04](04-indexes.md) §7). `hast` is the earliest known `asserted_at`
   among the node's negative incoming edges in a segment, or `i32::MAX`
   when all are undated. In index mode, if `D` is earlier than the minimum
   `hday`, or `A` is bounded and earlier than the minimum `hast`, the node
   has no negative treatment. Stop.
2. Otherwise read the node's incoming entries of negative edge kinds in
   priority order and keep the first `negative_per_seed` traversable ones.

Each kept entry becomes a **treatment**: the edge, its kind, category and
severity, its `valid_from`, `valid_to`, `asserted_at` and `end_asserted_at`,
the treating node and version, and the edge's evidence excerpt if the
version holding it is itself eligible. A negative edge asserted after `A`,
or with unknown `asserted_at` under a bounded `A`, produces no treatment,
no penalty and no closure hop.

Reconstructed reads (§11) do not use hints, which are computed from the
indexed state and so may miss an earlier `valid_from` or `asserted_at`;
they evaluate every entry against the read context. Overlay reads
([03](03-commits.md) §13) are served from the index like exact reads and
use hints.

### 6.2 Closure rules

For each seed, in rank order, and each profile rule, in pack order, whose
`seed_kinds` include the seed's node kind:

1. **Step 1.** Read the seed node's entries of the step's edge kind and
   direction, in priority order, keeping traversable ones.
2. **Step 2**, if any. Take up to 16 distinct far nodes from step 1, in
   order, and read each one's entries for step 2 the same way.
3. Collect distinct target nodes in discovery order, up to `limit`.

A target's **attached version** is its eligible version with the seed's
variant, else the eligible version with the smallest `version_id`.
Eligibility is that of §1 at `(T, D, A)`; a void version is never attached.

| `excerpt` | Text returned |
|---|---|
| `target_span` | The last edge's `target_span` if it lies in the attached version; otherwise as `first_passage` |
| `first_passage` | The passage with `seq = 0`; if none, the first 4,096 bytes ending on a character boundary |
| `full` | The whole text |

A node is attached at most once per response; if reached again, or if it is
a seed, it is referenced, not repeated. Attachment stops at the profile's
`max_nodes`; required context beyond that is reported as omitted (§7). Each
attached node is checked for negative treatment as in §6.1 with a limit of
one.

### 6.3 Hidden context

If a required rule finds an edge eligible in every respect except that the
caller's labels do not satisfy the edge's or target's ACL set, the database
setting `hidden_context` decides:

- `silent` (default): nothing is reported; the response is as if the edge
  did not exist.
- `flag`: the item carries `restricted_context_omitted: true`, with no
  further detail.

## 7. Stage 5: evidence packing

Packing chooses which text fits in `budget.max_bytes`. Only UTF-8 bytes of
returned text count; identifiers and metadata are always returned.

Seeds are processed in rank order. A seed's **required group** is, in
order: (1) its treatment excerpts, each cut to at most 1,024 bytes; (2) the
excerpts of its required closure not yet in the pack; (3) its passages.

- If the group fits in the remaining budget, all of it is added.
- If it does not fit and at least one seed is packed, packing of seeds
  **stops**. This seed and every later one are listed in `omitted.items`
  with identifiers and scores but no text.
- If it does not fit and no seed is packed, the group is added in order,
  each text cut on a character boundary to fit and marked `truncated`.
  Required closure that received no text is listed in `omitted.closure`.

After the seeds, optional closure excerpts are added in
`(seed rank, rule order)` while they fit.

Hence a packed seed always arrives with its treatments and required
context, a lower-ranked seed is never packed in place of a higher-ranked
one, and nothing is dropped without being listed.

## 8. EvidencePack

```json
{
  "normadb": "0.1",
  "context": {
    "db_id": "6f1c…", "tx": 42, "manifest_sha256": "…",
    "pack": {"id": "legal", "version": "1.0.0", "sha256": "…"},
    "as_of": "2024-03-01", "assertion_cutoff": null,
    "lifecycle": ["verified"], "min_tier": "reviewed",
    "labels_sha256": "…", "overlay": null
  },
  "request_sha256": "…",
  "replay": {"level": "exact", "token": "…"},
  "items": [
    {
      "rank": 1, "node": {"uri": "/us/ny/lab/s201", "node_id": 8812, "kind": "statute_section",
               "scope": "us/ny", "authority": 80, "redirected_from": []},
      "version": {"version_id": 220145, "variant": "en", "title": "§ 201",
                  "valid_from": "2019-01-01", "valid_to": null, "asserted_at": "2018-11-20",
                  "effective_from": "2019-01-01", "effective_to": null,
                  "lifecycle": "verified", "tier": "counsel", "flags": [],
                  "text_sha256": "…", "source": {"uri": "…", "locator": "p. 14"}},
      "passages": [{"seq": 0, "span": {"byte_start": 0, "byte_len": 612},
                    "text": "…", "truncated": false}],
      "scores": {"final": 141812345, "base": 141812345, "rrf": 138312345,
                 "channels": {"vector:default": {"rank": 1, "score": 9120},
                              "lexical": {"rank": 3, "score": 51234567890}}},
      "verification_required": true, "reasons": ["negative_treatment"],
      "treatment": [
        {"edge_id": 771200, "kind": "invalidates", "category": 3, "severity": 255,
         "valid_from": "2023-06-30", "valid_to": null,
         "asserted_at": "2023-06-30", "end_asserted_at": null,
         "from": {"uri": "/us/ny/ca/2023/45", "kind": "judgment", "version_id": 300881},
         "excerpt": {"span": {"version_id": 300881, "byte_start": 9040, "byte_len": 380},
                     "text": "…", "truncated": false}}
      ],
      "closure": [{"rule": "definitions", "ref": "a1", "required": true,
                   "via": [650012, 650990]}],
      "variants": [], "restricted_context_omitted": false
    }
  ],
  "attached": [
    {"ref": "a1",
     "node": {"uri": "/us/ny/lab/s190", "node_id": 8790, "kind": "statute_section",
              "scope": "us/ny", "authority": 80, "redirected_from": []},
     "version": {"version_id": 220101, "variant": "en", "title": "§ 190",
                 "valid_from": "2010-04-09", "valid_to": null, "asserted_at": null,
                 "effective_from": "2010-04-09", "effective_to": null,
                 "lifecycle": "verified", "tier": "counsel", "flags": [],
                 "text_sha256": "…", "source": {"uri": "…"}},
     "excerpt": {"mode": "target_span",
                 "span": {"version_id": 220101, "byte_start": 120, "byte_len": 240},
                 "text": "…", "truncated": false},
     "verification_required": false, "reasons": []}
  ],
  "omitted": {"items": [], "closure": [], "undated_versions": 0},
  "budget": {"max_bytes": 24000, "used_bytes": 1232},
  "result_sha256": "…"
}
```

Rules:

- Dates are ISO 8601. `valid_from` is `null` for `DAY_MIN`; `valid_to` is
  `null` for `DAY_MAX`. `asserted_at` and `end_asserted_at` are `null` when
  unknown.
- A version (`items[].version`, `attached[].version`) carries `valid_from`
  and `valid_to` as asserted, plus `effective_from`/`effective_to`: the
  maximal interval containing `as_of` on which it is the effective version
  under `(T, A)`, i.e. covers the day and is superseded by no member of its
  resolution set asserted at or before `A` ([01](01-data-model.md) §5).
  `null` stands for `DAY_MIN`/`DAY_MAX`. For a kind with
  `supersession = false` they equal `valid_from`/`valid_to`.
- A treatment carries the edge's `valid_from`, `valid_to`, `asserted_at` and
  `end_asserted_at` as stored, not as read under `A`.
- `omitted.undated_versions` is the Stage 1 count (§3); `0` when
  `assertion_cutoff` is `null`.
- `verification_required` is true when `reasons` is non-empty. Reasons are
  `negative_treatment`, `reverify_needed` and `context_omitted`.
- `labels_sha256` is the SHA-256 of the caller's sorted labels joined by
  line feeds. The labels themselves are not returned.
- Every `text` is an exact byte range of immutable stored text.
- The pack is RFC 8785 canonical JSON. `result_sha256` is the SHA-256 of
  the pack without the `result_sha256` member.
- Segment ordinals never appear.

## 9. Audit replay

`replay.token` is the base64url encoding of the canonical JSON of
`{db_id, tx, manifest_sha256, request_sha256, labels_sha256}`.
`request_sha256` is computed after normalisation: absent and `null`
`assertion_cutoff` hash identically ([09](09-determinism.md) §3).

To prove later what the database returned, a client stores the request, the
token and `result_sha256`, and replays by submitting the same request with
the token ([08](08-api.md) §5.4). The server:

1. checks that the manifest for `tx` is retained or pinned and has the
   recorded hash;
2. checks that the supplied labels hash to `labels_sha256`;
3. runs the query and returns the pack.

Equal `result_sha256` means the replay is exact (G-REPLAY). If the manifest
is no longer retained, the server may answer in reconstructed mode (§11) or
fail with `replay_unavailable`.

## 10. Other reads

All reads apply a read context. `lookup`, `text` and `traverse` echo
`assertion_cutoff` in `context` but have no `omitted` block and do not
report `undated_versions`.

**Lookup.** Resolves URIs or IDs to their eligible versions on `as_of`
under the full read context, including `assertion_cutoff`. Each version
carries `asserted_at`, `effective_from` and `effective_to` as in §8. Lookup
is the path for a known citation; it does not rank.

With `history: true`, lookup returns every version of the node visible
under the lifecycle filter and labels whose `asserted_at` passes
`assertion_cutoff` (G-TIME), whatever its validity on `as_of`:

- void versions are included, with `void: true`;
- `effective_from` and `effective_to` are omitted;
- each version carries `effective`: the maximal `{from, to}` intervals on
  which it is unsuperseded under `(T, A)`, sorted by `from`, with `null` for
  `DAY_MIN`/`DAY_MAX`. For a void version these are the intervals on which
  the void is unsuperseded. A version superseded everywhere has
  `effective: []`;
- versions are ordered by `(valid_from, asserted_at, version_id)`, unknown
  `asserted_at` last (`NULLS LAST`).

A client can thus explain which version ended a text, and from which cutoff.

**Text.** Returns exact spans of eligible versions.

**Traverse.** Returns the traversable entries of one node for given edge
kinds and direction, in priority order, up to 1,000 per page with a cursor;
one hop per call. Each entry carries the edge's `valid_from`, `valid_to`,
`asserted_at` and `end_asserted_at`.

**Explain.** With `explain: true`, a query also returns per-stage counts:
segments pruned, eligible versions, candidates per channel, lists probed,
entries read. Explain output is outside `result_sha256`. The counts of
segments pruned by zone maps and of nodes pruned by hints measure the index
path itself, so they are not expected to agree between an index read and a
reconstructed read of the same request.

### 10.1 Scan

**Scan.** Returns every version that matches a typed request, in a stable
order, with keyset paging and an optional exact count. It does not rank.

`mode` selects the temporal predicate:

- `in_force` (default): the Stage 1 set on `as_of` (§3), under the full read
  context.
- `timeline`: versions whose validity overlaps `window` (`{from, to}`, the
  half-open `[from, to)`; either end absent means unbounded) and that are
  effective on at least one day of the window under `(T, A)`, using the
  `effective` intervals of §10. With `include_superseded: true`, versions
  superseded on every day of the window are returned too, each with
  `superseded: true`.

Both modes apply `assertion_cutoff`, lifecycle, `min_tier`, labels (G-ACL)
and `filter` (§2), and both drop void and erased versions. `valid_from`
restricts the asserted `valid_from` with `gte` or `gt` and `lte` or `lt`.
`window` and `include_superseded` need `mode: timeline`.

Rows are ordered by `(valid_from, node_id, version_id)`, ascending for
`order: valid_from_asc` (default) and descending for `valid_from_desc`. Each
row carries the node, the version (`valid_from`, `valid_to`, `asserted_at`,
the `effective` intervals of §10, `superseded`, lifecycle, tier, flags,
`text_sha256`, source) and, with `text`, a UTF-8 prefix of at most
`text.max_bytes_per_row` bytes (default 4,096, at most 65,536) with
`truncated`.

`page.limit` is 1 to 1,000 (default 100). A page also stops before the row
that would push the JCS size of its rows past `budget.max_bytes` (default
4 MiB), but always holds at least one row. `next_cursor` is set when rows
remain. A cursor is bound to `tx`, `as_of`, `manifest_sha256`,
`labels_sha256` and the `request_sha256` of the request without its cursor.
It supplies `tx` and `as_of` when the request omits them. A cursor used
with any other request, commit or labels fails with `invalid_request`.
Paging is exhaustive: following `next_cursor` returns each matching version
exactly once.

With `count: true`, `total_count` is the number of matching versions,
independent of the cursor. `result_sha256` is the JCS hash of the response
without itself. The response carries a replay token, as §9 describes.

**Edges and mentions.** `target` selects what a scan lists: `versions`
(default; everything above), `edges` or `mentions`. Review rules cover all
three ([05](05-domain-packs.md) §8), so a review queue lists the
`proposed` items of each with `lifecycle: ["proposed"]`. An edge or mention
scan applies the read context and returns the items whose state at `tx`
matches, ordered by `edge_id` or `mention_id` ascending, with the same
keyset paging, `budget`, `count` and cursor binding as a version scan;
`target` is part of `request_sha256` when it is not `versions`, so a cursor
never crosses targets. Erased items and items from withdrawn batches are
never returned.

- **Edges.** In `in_force` mode an edge matches when it covers `(D, A)`
  ([01](01-data-model.md) §5.8). In `timeline` mode it matches when its
  `asserted_at` passes the cutoff and the days it covers overlap `window`:
  `[valid_from, valid_to)`, or from `valid_from` on when `end_asserted_at`
  is known and after `A`. `valid_from` bounds the edge's `valid_from`.
  Lifecycle and `min_tier` apply to the edge's state, labels to its ACL set
  (G-ACL), `filter.kinds` names edge kinds and `filter.exclude_flags` drops
  edges carrying a flag. Each row carries the edge (`edge_id`, kind,
  `src_node`, `dst_node` or `dst_mention`, severity, `evidence`,
  `target_span`, `attrs`, source, `created_tx` and its state as in
  traverse), `src` and `dst`: the survivor identities of the source and
  of the target, for a mention target the node the mention resolves to at
  `tx` (`null` when none).
- **Mentions.** Mentions have no valid time, tier or flags: `mode` must be
  `in_force`, and `valid_from` and `filter.exclude_flags` are rejected;
  `min_tier` does not apply. Lifecycle applies to the mention's state,
  `filter.kinds` to its `expected_kind`, and a mention is returned only when
  the caller can see the version its span lies in: that version exists at
  `tx`, is neither erased nor withdrawn, and its ACL set is satisfied. Each
  row carries the mention (`mention_id`, `span`, `surface`,
  `expected_kind`, source, `created_tx` and its state: `node_id`,
  lifecycle, confidence) and `node`, the survivor identity of the resolved
  node or `null`.

`text`, `include_superseded`, `order: valid_from_desc` and the `scope`,
`variants`, `facets` and `nodes` filters apply to versions only and fail
with `invalid_request` for another target, as does an unknown edge or node
kind. Predicates on `attrs` are not supported. No sidecar orders edges or
mentions by state: on first use a reader keeps, per segment, the
`graph.out` entries with their `edge_id`s in `edge_id` order and the
mention tables reduced to the fields a scan filters on. A scan then filters
these in memory, stopping after the page unless `count` is set.

## 11. Reconstructed reads

A read at a `tx` whose manifest is no longer retained is served from the
head manifest, using state history:

- Eligibility comes from the canonical state tables: per item, the state row
  with the greatest `tx` not above the requested one. Items created after
  the requested `tx` do not exist.
- Supersession is resolved from the same rows: each version's shadow records
  are derived from its key's resolution set at the requested `tx` by the
  canonical construction ([09](09-determinism.md) §3), and the `(D, A)` test
  is applied to them.
- Graph entries come from the canonical edge rows, gated by each edge's
  state at the requested `tx` from `edge_state`, including `asserted_at`
  and `end_asserted_at`, never from the head's graph sidecars, which miss
  edges withdrawn or erased after `tx` and mention targets that moved after
  it. For outgoing entries (`graph.out`, [04](04-indexes.md) §6), the far
  end of a mention edge is the mention's target at the requested `tx`. At
  most 65,536 entries are examined per node; beyond that the read fails
  with `reconstruction_limit`.
- Index statistics are those of the head.

The assertion cutoff is applied as on the index path, so G-TIME and G-ACL
hold exactly, but candidate order and scores may differ from the original
run. The response has `replay.level = "reconstructed"`. Reconstructed reads
are an audit path, not a serving path, and require `state_history` to cover
the requested `tx` ([07](07-maintenance.md) §1).
