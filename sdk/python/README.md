# normadb — Python SDK

Typed client for the NormaDB `normad` HTTP API `/v1`. It uses the same nouns,
verbs and `snake_case` wire names as the HTTP API and the TypeScript and Rust
SDKs.

Server compatibility: this SDK supports `normad` servers of its own NormaDB
release and later; older servers are not supported, since their responses
lack fields the SDK requires (such as `created_tx` on traverse entries).

- Python 3.10+, fully annotated (`py.typed`). The blocking `NormaClient` has
  no runtime dependency (stdlib `urllib`). Optional extras:
  `normadb[async]` (httpx, for `AsyncNormaClient`), `normadb[arrow]`
  (pyarrow) and `normadb[polars]`.
- 64-bit IDs and scores are lossless Python `int`s.
- Builders (`ChangeSet`, `db.at(...)`) never touch the network; every call
  that does is explicit. The SDK never embeds, and `chunk_paragraphs`,
  `pack.format_context()` and `pinned.to_polars()` run client-side.

```python
from normadb import AsyncNormaClient, ChangeSet, chunk_paragraphs

db = AsyncNormaClient("http://127.0.0.1:8080", token=TOKEN).database("ny-law")

cs = ChangeSet(producer="statute-extractor", producer_version="2.0")
cs.node("/us/ny/lab/s201", kind="statute_section", scope="us/ny")
v = cs.version(
    "/us/ny/lab/s201",
    variant="en",
    text=text,
    valid_from="2019-01-01",
    asserted_at="2018-11-20",
    tier="machine",
    source="https://gazette.example/201",
    passages=chunk_paragraphs(text, embed=embed_fn),
)

out = await db.mutate(cs)          # Idempotency-Key generated, retries are safe
v1 = out.version(v)                # ItemHandle: .id and .state_hash

await db.update_version_state(
    v1.id,
    valid_to="2030-01-01",
    correction="Amended by 2025 session law",
    expect_state_hash=v1.state_hash,
)

snap = db.at(tx=out.tx, as_of="2024-03-01", assertion_cutoff="2024-05-01", min_tier="reviewed")
pack = await snap.query("termination without notice", vector=qvec, scope="us/ny", top_k=10, max_tokens=6000)
prompt = pack.format_context()
assert (await db.replay(pack.audit_record())).match

item = await snap.get("/us/ny/lab/s201")
raw = await snap.with_raw_response.lookup(["/us/ny/lab/s201"])
async for edge in snap.scan(target="edges", lifecycle=["proposed"]):
    print(edge.edge_id, edge.kind)

async with db.pin(reason="monthly-audit", storage="s3://bucket/ny-law") as pinned:
    df = pinned.to_polars("versions")
```

The blocking client is the same without `await`:
`NormaClient(url, token=...).database("ny-law").query("...")`.

## Surface

```text
NormaClient / AsyncNormaClient
├── database(name) -> Database
├── create_database / list_databases (pager) / mount_database / unmount_database / delete_database
└── health / metrics

Database
├── at(tx?, as_of?, assertion_cutoff?, min_tier?, lifecycle?, labels?) -> ReadView   (no request)
├── with_overlay(batch) -> ReadView                                                  (no request)
├── snapshot(as_of?, ...) -> ReadView                                                (one GET /head)
├── with_raw_response.<method>(...) -> RawResponse(tx, request_id, headers, data)
├── query / get / lookup / text / traverse / scan (pager) / changes (pager) / replay
├── mutate / sync / sync_bulk / batch / update_version_state / update_edge_state
│   retract_version / retract_edge / withdraw_version / withdraw_edge / review
│   resolve_mention / redirect_node / erase
├── pin(reason?, storage?) -> context manager yielding PinnedSnapshot
├── drafts.{create, get, update, preview, submit, delete, list}
└── admin.{info, head, settings, update_settings, update_pack, compact, verify,
           rollback, manifest, view, create_pin, list_pins, delete_pin}
```

`ReadView` has only the reads, `at` and `with_raw_response`, so a view is
safe by type to hand to an agent tool.

## Reading

- **Context.** `db.at(...)` returns a view; members left out keep the
  parent's value and `None` widens one back to the server default
  (`snap.at(assertion_cutoff=None)` is unbounded). Every read also takes the
  same members per call, with the same `UNSET`/`None` rules.
  `db.at(tx=out.tx)` reads your own write; `db.snapshot()` pins the head so
  several reads cannot skew.
- **Time axes.** `as_of` is valid time, `assertion_cutoff` assertion time and
  `tx` transaction time. A bounded cutoff hides rows asserted after it and
  excludes undated rows, counted in `pack.omitted.undated_versions`.
- **Query.** `query(text, *, vector, vectors, scope, filter, top_k,
  max_tokens, max_bytes, lang, retrieval, closure, budget, explain,
  include_*)`. `vector` is space `default` of `vectors`; `scope`, `top_k`,
  `max_tokens` and `max_bytes` are shorthands of `filter`, `retrieval` and
  `budget`. `closure` names a profile (left out: the pack's `default`;
  `None`: none).
- **get vs lookup.** `get(uri)` returns one `LookupItem` or `None`;
  `lookup(uris)` always returns the `LookupResult`. `history=True` lists every
  version asserted by the cutoff, void ones included, with `effective`
  intervals. Versions carry their full text only with `include_text=True`
  (off by default in every SDK).
- **Pagers.** `scan(...)` and `changes(...)` return lazy iterators (async
  iterators on `AsyncNormaClient`) that fetch the next page only when needed
  and stop when the server returns no cursor. `with_raw_response.scan(...)`
  returns the first page. Scan rows are `ScanRow`, `ScanEdgeRow` or
  `ScanMentionRow` according to `target`. Edge scans accept
  `filter={"src_uri": ..., "dst_uri": ...}` equality filters or
  `filter={"src_uris": [...], "dst_uris": [...]}` lists of up to 100 URIs
  (any URI of a list matches) or `filter={"src_uri_prefix": ...,
  "dst_uri_prefix": ...}` URI prefixes (every node a URI or alias of which
  starts with it); one form per end, source and destination filters
  intersect.
- **Projections.** `query`, `get`, `lookup` and `scan` accept opt-in
  `include_attrs`, `include_facets`, `include_reviews`, `include_created_by`,
  `include_created_tx`, `include_committed_at` and `include_batch_id`;
  versions then carry `attrs`, pack-derived `facets`, canonical `reviews`,
  `created_by` (the committing principal), `created_tx` (the commit that
  created them), `committed_at` (that commit's time in microseconds; each
  review gets its own) and `batch_id` (the creating batch). `include_attrs`
  also takes a list of up to 100 keys to return only those attributes; a
  query counts the JCS bytes of returned `attrs` toward `max_bytes`. Edge
  scans take the same flags except `include_facets` (`attrs`, narrowed by a key list, and
  `created_tx` are always there), and mention scans take none.
  `traverse(uri, *, direction, kinds, include_attrs, include_source,
  include_reviews, include_created_by, include_committed_at,
  include_batch_id)` adds the same edge metadata (`attrs` all or the listed
  keys); every entry carries the edge's `created_tx`. Its `max_bytes`
  (`budget.max_bytes`) counts whole entries, attrs included, as edge scans
  do; a page the budget cuts short carries `next_cursor`.
  `changes(include_created_by=True)` names who wrote each change where the
  log records it.
- **Batch IDs.** `idempotency_batch_id(principal, key)` and
  `sync_batch_id(key)` return the `batch_id` the server commits a keyed
  write or sync under, so `include_batch_id` or `changes()` can find what a
  key wrote.
- **EvidencePack.** The pack keeps the exact request it answers, so
  `pack.audit_record()` takes no arguments and `db.replay(record).match`
  tells whether a replay is byte-identical. `pack.has_warnings`,
  `pack.has_omissions`, `pack.needs_verification` and
  `pack.contains(uri, version_id=None)` are pure helpers.
  `pack.format_context()` renders the read context, each item's citation,
  intervals, tier, lifecycle, source, negative treatments
  (`WARNING: ...`), verification flags and passages, then omissions, in a text
  identical across the three SDKs.

## Writing

- **ChangeSet.** `node`, `version`, `passage`, `vector`, `edge`, `mention`,
  `state_change`, `review`, `resolution`, `redirect` and `erasure` add rows in
  wire form and return a `LocalRef` for versions, edges and mentions
  (`~v1`, `~e1`, `~m1`; a caller-chosen `ref` may not start with `~`). A
  string `source` is the URI; the change set's producer fills in the rest.
  Each row is checked as it is added, and a refused row leaves the set
  unchanged:
  - K4: spans into versions of the set are inside the UTF-8 text and on
    character boundaries;
  - K13: a correction note, when given, is not blank (whether a change needs
    one depends on the item's earlier dates, so the server checks that);
  - K14: `end_asserted_at` needs a finite `valid_to` and is not before
    `asserted_at`;
  - K15: a void version has empty text, no evidence and no passages.
- **Chunking.** `chunk_paragraphs(text, embed=None)` makes one passage per
  paragraph (split on blank lines, surrounding whitespace excluded) and
  `chunk_text(text, max_bytes)` makes consecutive windows; both compute exact
  UTF-8 `(byte_start, byte_len)` spans. `embed` returns a vector (space
  `default`) or a `{space: vector}` mapping.
- **Outcomes.** `out.version(ref)` / `out.edge(ref)` return an `ItemHandle`
  with `id` and `state_hash`, and raise `KeyError` for an unknown ref. Pass a
  handle as a `review`/`erase` target and its `state_hash` as
  `expect_state_hash`.
- **State changes.** `update_version_state` / `update_edge_state` take
  `valid_from`, `valid_to`, `asserted_at` (and `end_asserted_at` for edges)
  defaulting to `UNSET` (keep); `None` sends `null` (reopen an end, or clear
  an assertion day to unknown).
- **Withdrawing and rejecting.** A `proposed` item cannot be retracted.
  `withdraw_version(id, note=...)` / `withdraw_edge` set it `rejected`:
  on an item you created that is a withdrawal, needing only `write` and
  recording no review. On another principal's item the same call is a
  rejection: it needs `review` (else `ForbiddenError` with rule
  `reject_needs_review`) and records a `reject` review. A reviewer can
  also reject with `review(target, verdict="reject", apply=True)`.
  `retract_version` / `retract_edge` follow the same rule for a `verified`
  item: its creator retracts it with `write` and no review; anyone else
  needs `review` and records a `reject` review.
- **Sync.** `sync(items, *, mode="upsert" | "scoped_reconcile", scope=...)`
  (wire `scope_filter`) reconciles feed items; `sync_bulk` is the same for
  sets beyond the interactive limits.
- **Drafts.** `db.drafts.create(cs)`, `preview`, `update(id, cs,
  expect_rev=...)`, `submit`, `delete`, `list`, `get`.

## Batches

```python
with db.batch(producer="statute-extractor", producer_version="3.1") as batch:
    cs = batch.changeset()            # shares the batch's refs and producer
    cs.node("/us/ny/lab/s201", kind="statute_section", scope="us/ny")
    v = cs.version("/us/ny/lab/s201", text=text, tier="machine",
                   source="https://gazette.example/201", passages=chunk_paragraphs(text))
    batch.add_changeset(cs)
print(batch.result.tx, batch.result.version(v).id)
```

`add_changeset` stages rows locally; `flush()` uploads them as NDJSON,
`upload_table(name, pyarrow_table)` uploads Parquet, `build()` builds without
committing (read it with `db.with_overlay(batch)`) and `commit()` commits and
polls. A rejection raises the typed error with every violation in `details`.
A commit that failed for a reason that is not the batch's own raises its typed
error (`UnavailableError`, `NotCommitterError`) and keeps the uploaded rows:
`commit()` tries again, never writing them twice, but no row can be added.
Leaving the `with` block normally commits; an exception discards the batch,
except one whose commit failed that way: `discard()` it or commit it again.
`import_=True` opens an import batch (admin).

## Pins

`with db.pin(reason, storage=...) as pinned:` pins the head (or `tx=`),
yields a `PinnedSnapshot` and deletes the pin on exit.
`pinned.parquet_files(table)` lists the canonical files (joined onto
`storage`), and `to_arrow(table)` / `to_polars(table)` open them with the
`arrow` / `polars` extras.

## Errors and retries

Every error is a `NormaError` with `status`, `code`, `rule`, `param`, `hint`,
`message`, `details`, `request_id` and `tx`; the subclass follows `code`
(`InvalidRequestError`, `InvariantViolationError`, `ConflictError`,
`NotFoundError`, `UnavailableError`, ...). Local checks raise the same types
with `status=None`.

Before sending, every SDK refuses the same malformed reads with
`invalid_request`, no status, and a `param` naming the wire member:
`as_of` or `assertion_cutoff` not a `YYYY-MM-DD` day; a query without text
or a vector (`query.text`) or with `retrieval.top_k` outside 1 to 100; a
lookup without URIs or node IDs (`uris`); a traverse `limit` outside 1 to
1000; a scan with `page.limit` outside 1 to 1000, a window or
`include_superseded` outside mode `timeline` (`mode`), `window.from` not
before `window.to` (`window`), two lower or two upper `valid_from` bounds,
`text.max_bytes_per_row` outside 1 to 65536 or `budget.max_bytes` 0;
version-only members on another target, or a timeline or `valid_from`
mention scan (`target`); edge endpoint filters on another target (`filter`);
an endpoint list over 100 URIs or beside its single URI
(`filter.src_uris`, `filter.dst_uris`); an empty URI prefix or one beside
another form of its end (`filter.src_uri_prefix`, `filter.dst_uri_prefix`);
and an `include_attrs` list over 100 keys (`include_attrs`).

`max_retries` (default 2, 0 disables) retries with full-jitter exponential
backoff from 0.5 s, doubling up to 8 s, or the integer `Retry-After` (at most
30 s). A 503 is retried only when it carries `Retry-After`, the server's sign
that it clears with time (write-ahead-log backpressure, a committer
starting); a 503 without it (no commit yet, no query role, a stale lease)
fails at once, as do the 500 and 501 of a server defect or an unsupported
store.
Reads and writes carrying an `Idempotency-Key` are retried on transport
errors, timeouts, 429, 502, such a 503 and 504. Other writes are retried only
on 429 and on such a 503 with rule `wal_backpressure`, which the server
refuses before doing any work. 500, other 4xx and `health()` are never
retried. `mutate`, `sync`, `sync_bulk`,
`drafts.submit`, `resolve_mention` and `redirect_node` always send an
`Idempotency-Key` (a new UUIDv4 unless you pass `idempotency_key=`), reused by
every retry of the call.

## Tests

```sh
python3 -m unittest discover -s sdk/python/tests -v   # no deps; live E2E uses $NORMAD_BIN
cd sdk/python && mypy --strict src
```
