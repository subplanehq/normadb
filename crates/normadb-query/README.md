# normadb-query

Query execution: eligibility, hybrid retrieval, authority reranking,
mandatory closure and evidence packing, over a pinned manifest.

## Entry points

- `QueryEngine`: serves reads of one database: `query`, `lookup`, `text`,
  `traverse`, `scan` and `replay`. `scan.rs` lists versions;
  `scan_items.rs` lists edges and mentions (`target`), with request checks
  and row filters (including endpoint URI lists) in `scan_items/filter.rs`.
- `ReadContext`: the pinned `(tx, as_of, assertion_cutoff, acl_labels,
  lifecycle)`.
- `LoadedCommit`: a manifest loaded with its sidecars. Point reads of
  canonical rows (`take_rows`) clone the rows of an unflushed commit from
  memory; for a stored segment they parse each table's Parquet footer
  once, decode on the blocking pool, and share a `RowCache` across the
  engine's commits: at most `ROW_CACHE_BYTES` (64 MiB) of decoded rows,
  keyed by canonical file SHA-256, row type and row position, least
  recently used out first. Node rows (`read_nodes`) are read the same way,
  their positions found in the file's `node_id` column, itself one entry
  of the cache; a caller that needs many nodes asks for them together
  (`View::node_infos`). The cache holds raw rows; ACL and state filtering
  run on every read.
- A read at an older commit that is no longer served exactly
  (*reconstructed*) loads that commit's state from the head's canonical
  tables. The engine keeps the last such state, keyed by the head
  manifest's hash and the commit, for the next page or caller, and drops
  it when a read finds another head. It holds no labels and no decision:
  ACL filtering and what the head erased or purged apply in every view.
- `result_sha256`, `encode_token`, `decode_token`: result hashing and replay
  tokens.
- `projection.rs`: opt-in metadata (`attrs`, `facets`, `created_by`,
  `created_tx`, `committed_at`, `batch_id`, `reviews`) for versions in query,
  lookup and scan responses and for edges in scans and traverse; commit
  times and batches come from `state/stamps.rs`, one manifest (and at most
  one change log) per distinct commit in the response.
- `stage1.rs` to `stage5.rs`: the five stages. `stage1/cache.rs` keeps
  each segment's eligibility (passages, eligible and undated counts) per
  engine, shared by every query: keyed by the segment (`SegmentKey`, with
  its state patch hash, plus the WAL delta patches layered onto it) and a
  digest of the read (pack, `as_of`, assertion cutoff, satisfied ACL sets,
  lifecycle, `min_tier`, excluded flags, fixed filter and resolved node
  set), so unchanged segments stay warm across commits. Overlay and
  reconstructed views bypass it. At most `DEFAULT_ELIGIBILITY_CACHE_BYTES`
  (64 MiB, serialized bitmap plus a fixed per-entry overhead), least
  recently used out first.

## Tests

`tests/legal.rs`, `clinical.rs`, `tritemporal.rs`, `replay.rs`, `reads.rs`,
`parallel.rs`, `lazy_sidecars.rs`, `lookup_hot_key.rs`, `node_rows.rs`,
`reconstruction.rs`, `adoption.rs`,
`scan_items.rs` (edge and mention scans on the index, range-read and
reconstructed paths), `traverse.rs` (entry provenance and how traverse and
edge scans treat node visibility), `read_metadata.rs` (commit times and
batches for versions, reviews, edges and overlays) and `oracle.rs` (path agreement with the conformance
oracle). Golden query hashes are in `conformance/vectors/golden_queries.json`
and `golden_scans.json`.

`tests/tt.pack.toml` is the small tritemporal test pack: one kind with
supersession, one without, a negative edge kind with optional assertion (so
undated negative edges exist) and a closure edge kind. It has no review
rules, so one approval verifies an item.

## Gates

`just check` and `just g3`: `EvidencePack` bytes must be identical on every
CPU target and thread count.

Overview: [ARCHITECTURE.md](../../ARCHITECTURE.md#read-path),
[docs/semantics.md](../../docs/semantics.md#2-tritemporal-model).
