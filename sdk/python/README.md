# normadb — Python SDK

Typed client for the NormaDB `normad` HTTP API (spec 08 §9), with bulk
ingestion helpers and direct reads of canonical files.

- Python 3.10+, fully annotated (`py.typed`). No runtime dependencies: the
  default transport is stdlib `urllib`, and a custom `Transport` can be
  plugged in. `pip install 'normadb[arrow]'` adds `pyarrow` uploads.
- 64-bit IDs and scores are lossless Python `int`s.
- The SDK never embeds, chunks or reranks.

```python
from normadb import Client

db = Client("http://127.0.0.1:8080", token=TOKEN).database("ny-law")

pack = db.query(
    text="termination without notice",
    vectors={"default": embed(q)},
    as_of="2024-03-01",
    assertion_cutoff="2024-05-01",       # None (default) = unbounded
    filter={"scope": ["us/ny"]},
    top_k=10,
    max_tokens=6000,
)
for item in pack.items:
    print(item.node.uri, item.verification_required)
assert db.replay(pack.audit_record()).match   # request, token, result hash

with db.batch(producer="statute-extractor", producer_version="3.1") as b:
    b.nodes.add(uri="/us/ny/lab/s201", kind="statute_section", scope="us/ny")
    v = b.versions.add(node="/us/ny/lab/s201", variant="en", text=text,
                       valid_from="2019-01-01", asserted_at="2018-11-20",
                       tier="machine", source="https://gazette.example/201")
    b.passages.add(version=v, seq=0, byte_start=0, byte_len=len(text.encode()),
                   vectors={"default": vec})
print(b.result.tx, b.result.id_of(v))   # committed tx and assigned IDs

with db.pin(reason="monthly analytics") as snapshot:
    files = snapshot.canonical_files("versions")   # Parquet paths for DuckDB / Polars
```

## Time axes

Reads use valid time (`as_of`), assertion time (`assertion_cutoff`) and
transaction time (`tx`). `asserted_at` is the day an outside authority
published, issued or filed a version or edge (`None` = unknown); the wire
name is always `asserted_at`, whatever display label the pack uses.

- **Reads.** `query`, `lookup`, `text`, `traverse` and `scan` take
  `assertion_cutoff` (`"YYYY-MM-DD"` or `datetime.date`). A bounded cutoff
  hides rows asserted after it — so versions superseded only by later
  assertions reappear — and excludes undated rows, counted in
  `pack.omitted.undated_versions`. The value used is echoed as
  `result.context.assertion_cutoff`; `replay` resends the recorded cutoff.
- **Responses.** Versions carry `asserted_at`, `valid_from`/`valid_to` as
  asserted, and `effective_from`/`effective_to` (the effective interval
  around `as_of`). Treatments and traverse edge states carry `valid_to`,
  `asserted_at` and `end_asserted_at`.
- **Scan.** `scan(mode="in_force" | "timeline", ...)` returns one page of
  every matching version in `(valid_from, node_id, version_id)` order, with
  `next_cursor` and an optional exact `total_count`; `scan_all(...)` follows
  the cursors. `scan(target="edges" | "mentions", ...)` lists edges or
  mentions instead, in ID order, in `result.edges` / `result.mentions`
  (the review queue: pass `lifecycle=["proposed"]`); edge scans accept
  `filter={"src_uri": ..., "dst_uri": ...}` equality filters or
  `filter={"src_uris": [...], "dst_uris": [...]}` lists of up to 100 URIs
  (any URI of a list matches; source and destination filters intersect), and
  `scan_all_edges(...)` and `scan_all_mentions(...)` follow their cursors.
  `text_max_bytes` is 1 to 65,536 (default 4,096); `None` omits the member,
  never sends `null`.
- **Traverse attrs and source.** `traverse(..., include_attrs=True,
  include_source=True)` adds each edge's `attrs` map and `source` to its
  entries; the default omits them. Every entry carries the edge's
  `created_tx`.
- **Version projections.** `query`, `lookup` (both shapes) and `scan`
  accept opt-in `include_attrs`, `include_facets`, `include_reviews`,
  `include_created_by` and `include_created_tx` flags. With them versions
  carry `attrs`, pack-derived `facets`, canonical `reviews` (`VersionReview`),
  `created_by` (the committing principal, or `source.producer` for
  pre-format-3 rows) and `created_tx` (the commit that created the version);
  default responses are unchanged.
- **Lookup history.** `lookup(..., history=True)` returns every visible
  version asserted by the cutoff, void versions included (`v.void`), each
  with `v.effective: list[EffectiveInterval(from_, to)]`. `v.is_history`
  distinguishes the shapes; `v.effective_on(day)` works on both.

```python
# An amendment published 2024-12-01, retroactive to 2024-01-01.
db.query("overtime premium", as_of="2024-05-01")                              # the amendment
db.query("overtime premium", as_of="2024-05-01", assertion_cutoff="2024-05-01")  # the original
for v in db.lookup(["/us/ny/lab/s301"], history=True).results[0].versions:
    print(v.version_id, v.void, [(e.from_, e.to) for e in v.effective])
```

- **Writes.** `versions.add(..., asserted_at=...)`;
  `edges.add(..., asserted_at=..., end_asserted_at=...)` (`end_asserted_at`
  needs a finite `valid_to`, K14). Some packs require `asserted_at` (`legal`,
  on negative edge kinds). `versions.add(node, void=True, valid_from=...,
  asserted_at=...)` records a repeal, annulment or suspension: empty text, no
  passages or evidence (K15).
- **Corrections.** `state_changes.add(target, ..., correction="note")`.
  Changing `valid_from`, `valid_to`, `asserted_at` or `end_asserted_at` of a
  dated item needs a note (K13), except closing an open edge once with
  `valid_to` and `end_asserted_at` together. Keywords default to
  `normadb.UNSET` (keep the value); `None` sends `null` (`asserted_at=None`
  clears to unknown, `valid_to=None` reopens).

## Batches

- One handle per input table: `nodes`, `versions`, `passages`, `edges`,
  `mentions`, `state_changes`, `reviews`, `resolutions`, `redirects`,
  `erasures`. Each has a typed `add(...)`, plus `add_row(dict)` and
  `extend(rows)`.
- `versions.add`, `edges.add` and `mentions.add` return a `LocalRef`
  (auto-numbered unless given), usable anywhere a reference or review target
  is expected.
- Spans into in-batch versions are checked locally (inside the UTF-8 text,
  on character boundaries); violations raise `NormaValidationError`.
- A string `source=` is the URI; producer fields are filled in.
- `b.upload_table(name, pyarrow_table)` uploads Parquet.
- `b.build()` builds without committing (query it with `overlay=b.batch_id`);
  `b.commit()` commits and polls. Rejections raise the typed error
  (`InvariantViolationError`, `ConflictError`, ...) with every violation in
  `details`.
- Leaving the `with` block normally commits; an exception discards the batch.
- `db.batch(producer=..., import_=True)` opens an import batch (admin
  permission): K7 allows new versions, edges and mention resolutions to start
  `rejected` in that batch; `mutate` has no such opt-in.

## System of Record

Interactive writes commit synchronously and return a `MutationOutcome`
(`tx`, assigned IDs, `state_hashes`, `idempotent_replay`). Pass
`idempotency_key=` (1 to 128 printable ASCII characters, sent as the
`Idempotency-Key` header) to make a retry return the original commit.

```python
client = Client("https://normad.example.org", token=token)
db = client.create_database("ny-law", pack_toml, start_committer=True)
src = {"uri": "https://example.org/s201", "producer": "editor"}
state = {"tier": "machine", "valid_from": "2024-01-01"}
out = db.mutate(
    {
        "nodes": [{"uri": "/us/ny/lab/s201", "kind": "statute_section", "scope": "us/ny"}],
        "versions": [{"ref": "v1", "node": "/us/ny/lab/s201", "text": "Text.", "source": src,
                      "state": state, "passages": [{}]}],
    },
    idempotency_key="ed-7f3a",
)
v1 = out.version("v1")
db.update_version_state(v1, {"valid_to": "2030-01-01"}, expect_state_hash=out.state_hashes.version(v1))
db.reviews([{"target": ("version", v1), "verdict": "approve"}], apply=True, idempotency_key="rv-1")
db.retract_version(v1, note="withdrawn")

draft = db.create_draft({"nodes": [{"uri": "/us/ny/lab/s202", "kind": "statute_section", "scope": "us/ny"}]})
if db.preview_draft(draft.draft_id).valid:
    db.submit_draft(draft.draft_id)

synced = db.sync({"mode": "upsert", "items": [{"uri": "/us/ny/lab/s203", "kind": "statute_section",
                  "scope": "us/ny", "variant": "en", "text": "Synced.", "source": src, "state": state}]},
                 idempotency_key="feed-2024-06-01")

client.unmount_database("ny-law")
client.mount_database("ny-law", "file:///srv/normadb/ny-law")
```

- Databases: `create_database(..., start_committer=)`, `list_databases`,
  `list_all_databases`, `get_database`, `delete_database`, `mount_database`,
  `unmount_database`.
- Interactive: `mutate`, `create_version`, `update_version_state`,
  `update_edge_state`, `retract_version`, `retract_edge`; `reviews` takes
  `idempotency_key=`/`expected_head_tx=` and per-review `expect_tx`/
  `expect_state_hash`; `erase` takes `idempotency_key=` and `node`/`node_attrs`
  targets.
- Drafts: `create_draft`, `list_drafts`, `get_draft`, `save_draft`
  (`expect_rev`), `delete_draft`, `preview_draft`, `preview_draft_query`,
  `submit_draft`.
- Sync: `sync`, `sync_bulk` return a `SyncOutcome` (`counts`, `assigned`,
  `state_hashes`, `dry_run`).
- Head lookups carry `LookupVersion.state_hash` for `expect_state_hash`.
- Passage vectors in `mutate`, `create_version`, `sync`, `sync_bulk` and
  draft payloads are sent as base64 of little-endian `f32` (about half the
  bytes of a JSON array; stored identically). Pass lists, NumPy arrays or an
  already encoded string; `encode_vector` and `decode_vector` convert.

## Errors

All errors derive from `NormaError`. Local input problems raise
`NormaValidationError`; server errors raise a code-specific `NormaApiError`
subclass carrying `status`, `code`, `message`, `details`, `request_id`, `tx`.

## Tests

```sh
python3 -m unittest discover -s sdk/python/tests -v   # no deps; live E2E uses $NORMAD_BIN
cd sdk/python && mypy --strict src
```
