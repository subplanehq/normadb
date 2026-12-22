# normadb-client

Official Rust client for the NormaDB `normad` HTTP API (`/v1`, spec 08), with
the same surface as the Python and TypeScript SDKs. IDs are native `u64`
(never rounded). Writes are built as a `ChangeSet` and validated locally
before any request: UTF-8 spans (K4), correction notes (K13), edge ends
(K14) and void versions (K15).

Client-side dependencies only (`reqwest` with rustls, `serde`, `serde_json`,
`tokio` timers, `url`, `uuid`). Rust 1.88+.

Server compatibility: this SDK supports `normad` servers of its own NormaDB
release and later; older servers are not supported, since their responses
lack fields the SDK requires (such as `created_tx` on traverse entries).

```toml
[dependencies]
normadb-client = { path = "sdk/rust" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

## Quickstart

```rust,no_run
use normadb_client::*;

#[tokio::main]
async fn main() -> Result<()> {
    let client = NormaClient::builder("http://127.0.0.1:8080")
        .token("admin-token")
        .max_retries(2)
        .build()?;
    let pack = std::fs::read_to_string("packs/legal.pack.toml").unwrap_or_default();
    client.create_database(&CreateDatabaseRequest::new("ny-law", pack)).await?;
    let db = client.database("ny-law");

    let text = "Notice of termination shall be given thirty days in advance.\n\n\
                The notice shall be in writing.";
    let source = Source::new("https://gazette.example/s201", "statute-extractor");
    let state = InputState::tier("machine").valid_from("2020-01-01").asserted_at("2019-12-01");

    let mut cs = ChangeSet::new("statute-extractor").producer_version("2.0");
    cs.node("/us/ny/lab/s201", "statute_section", "us/ny")?;
    let v = cs
        .version("/us/ny/lab/s201", text, source, state)?
        .variant("en")
        .passages(chunk_paragraphs(text))?;

    let out = db.mutate(&cs).await?;
    let v1 = out.version(&v)?;
    println!("version {} state {}", v1.id, v1.state_hash);

    let snap = db
        .at()
        .tx(out.tx)
        .as_of("2024-03-01")
        .assertion_cutoff("2024-05-01")
        .lifecycle([Lifecycle::Proposed, Lifecycle::Verified]);
    let pack = snap
        .query("termination without notice")
        .scope("us/ny")
        .top_k(10)
        .send()
        .await?;
    println!("{}", pack.format_context());
    if pack.has_warnings() || pack.needs_verification() {
        println!("check the cited sources before relying on them");
    }

    assert_eq!(db.replay(&pack.audit_record()).await?.matches, Some(true));
    Ok(())
}
```

## Read views

`db.at()` returns a `ReadView`: a pure value (no request) carrying the read
context, with only the core reads (`query`, `query_vector`, `get`, `lookup`,
`text`, `traverse`, `scan`, `scan_edges`, `scan_mentions`, `changes`,
`replay`). Writes and admin calls exist only on `Database`, so a view cannot
write by type. Fields left unset keep the parent's value; the `clear_*`
methods widen a field back to unbounded.

`scan`, `scan_edges` and `scan_mentions` are the one `POST /scan` with
`target` `versions`, `edges` and `mentions`. Rust keeps three pagers so that
each yields its own typed row (`ScanRow`, `ScanEdgeRow`, `ScanMentionRow`)
with no union to match on; the method sets `target`, overriding any on the
`ScanRequest`. Python's `scan(target=...)` yields the union `ScanRow |
ScanEdgeRow | ScanMentionRow`, and TypeScript's `scan({ target })` narrows
its row type by overloads; the requests, checks and pages are the same.

```rust,no_run
use normadb_client::*;

async fn views(db: Database) -> Result<()> {
    let snap = db.snapshot().await?;
    let known_then = snap.at().as_of("2024-05-01").assertion_cutoff("2024-05-01");
    let known_now = known_then.at().clear_assertion_cutoff();
    let then = known_then.get("/us/ny/lab/s201").await?;
    let now = known_now.get("/us/ny/lab/s201").history(true).await?;
    println!("{then:?} {now:?}");

    let mut rows = db
        .at()
        .lifecycle([Lifecycle::Proposed])
        .scan(ScanRequest::in_force().count(true));
    while let Some(row) = rows.next().await? {
        println!("{} {}", row.node.uri, row.version.version_id);
    }
    let all = db.changes(0, None).collect_all().await?;
    println!("{} changes", all.len());

    let raw = db.with_raw_response().query("notice").await?;
    println!("served tx {:?} request {:?}", raw.tx, raw.request_id);
    Ok(())
}
```

## Writes

Every write builder is awaited directly or sent with `.send()`. `mutate`,
`sync` and `drafts().submit` send a random UUIDv4 `Idempotency-Key` unless
one is given, and reuse it on every retry; repeating a key returns the
original commit with `idempotent_replay: true`.

```rust,no_run
use normadb_client::*;

async fn editorial(db: Database) -> Result<()> {
    let src = Source::new("https://example.org/s201", "editor");
    let state = InputState::tier("machine").valid_from("2024-01-01");
    let mut cs = ChangeSet::new("editor");
    cs.node("/us/ny/lab/s201", "statute_section", "us/ny")?;
    let v = cs.version("/us/ny/lab/s201", "Text.", src.clone(), state.clone())?.reference();
    let out = db.mutate(&cs).idempotency_key("ed-7f3a").await?;
    let v1 = out.version(&v)?;

    let changed = db
        .update_version_state(v1.id)
        .valid_to("2030-01-01")
        .expect_state_hash(v1.state_hash)
        .await?;
    db.retract_version(v1.id)
        .expect_state_hash(changed.version_state_hash(v1.id)?)
        .note("repealed")
        .await?;
    db.review(ReviewItem::approve(TargetId::version(v1.id))).apply(true).await?;

    let drafts = db.drafts();
    let draft = drafts.create(&cs).await?;
    if drafts.preview(&draft.draft_id).await?.valid {
        drafts.submit(draft.draft_id).await?;
    }

    let item = SyncItem::node("/us/ny/lab/s203", "statute_section", "us/ny")
        .variant("en")
        .version("Synced text.", src, state);
    let synced = db.sync(SyncRequest::upsert(vec![item])).await?;
    println!("{:?}", synced.counts);

    let committed = db
        .batch("statute-extractor")
        .note("nightly")
        .run(async |b: &mut BatchSession| b.add_changeset(&cs))
        .await?;
    println!("batch tx {}", committed.tx);

    let pinned = db.pin().reason("export").await?;
    println!("{:?}", pinned.parquet_files("versions"));
    pinned.release().await
}
```

## API overview

| Area | Methods |
|---|---|
| `NormaClient` | `builder(url).token().timeout().max_retries().header().http_client().build()`, `new`, `health`, `ready`, `metrics`, `create_database`, `list_databases` (follows cursors), `get_database`, `delete_database`, `mount_database`, `unmount_database`, `database` |
| `ReadView` (`db.at()`, `db.snapshot()`, `db.with_overlay(id)`) | builders `tx`, `as_of_tx_time`, `as_of`, `assertion_cutoff`, `lifecycle`, `min_tier`, `labels` and `clear_*`; reads `query`, `query_vector`, `get`, `lookup`, `text`, `traverse`, `scan`, `scan_edges`, `scan_mentions`, `changes`, `replay`; `with_raw_response` |
| `Database` | every `ReadView` read, plus `mutate`, `sync`, `batch`, `attach_batch`, `update_version_state`, `update_edge_state`, `retract_version`, `retract_edge`, `withdraw_version`, `withdraw_edge`, `review`, `erase`, `resolve_mention`, `redirect_node`, `pin`, `drafts()`, `admin()` |
| `db.drafts()` | `create`, `create_with_acl`, `get`, `update`, `preview`, `preview_query`, `submit`, `delete`, `list` |
| `db.admin()` | `info`, `settings`, `update_settings`, `update_pack`, `compact`, `verify`, `rollback`, `manifest`, `view`, `pins` |
| `ChangeSet` | `node` (`attr`, `alias`), `version` / `void_version` (`variant`, `title`, `attr`, `with_ref`, `evidence`, `passages`, `reference`), `passage`, `vector`, `edge`, `mention`, `state_change`, `correction`, `review`, `resolution`, `redirect`, `erasure`, `validate` |
| `BatchSession` | `add_changeset`, `flush`, `commit`, `commit_status`, `build`, `status`, `discard`, `pending_ndjson`, `record_counts` |
| `EvidencePack` | `audit_record`, `format_context`, `has_warnings`, `has_omissions`, `needs_verification`, `contains`, `explain`, `request` |

- Generated local refs start with `~` (`~v1`, `~e2`, `~m3`); a caller-chosen
  ref may not. Handles (`VersionRef`, `EdgeRef`, `MentionRef`) name them
  without strings: `out.version(&v)?` returns the assigned `id` and
  `state_hash`.
- `chunk_paragraphs(text)` (and `chunk_paragraphs_with(text, space, embed)`)
  splits on blank lines and trims each paragraph out of its span;
  `chunk_text(text, max_bytes)` cuts on character boundaries.
- `pack.format_context()` renders the shared cross-SDK template: the read
  context, each item and attached entry with its citation, intervals,
  warnings, verification tags and quoted passages, then what was omitted.
- `with_raw_response()` on a `Database` or `ReadView` makes every call
  return `RawResponse<T>` (`tx`, `request_id`, `headers`, `data`).
- `get` and `lookup` return each version's full text only with
  `.include_text(true)` (off by default in every SDK).
- `query`, `get` and `lookup` take the opt-in projections `include_attrs`,
  `include_facets`, `include_reviews`, `include_created_by`,
  `include_created_tx`, `include_committed_at` (the creating commit's time in
  microseconds, also set on each review) and `include_batch_id` (the
  creating batch), filled into `version.details`; `ScanRequest` has the
  same builders and `traverse(..)` all but `include_facets` (its
  `EdgeProjection` has none). Edges take them all except
  `include_facets` and fill `EdgeDetails`; edge scan rows always carry
  `attrs` (narrowed by a key list) and `created_tx`, and mention scans take no projection. Traverse
  entries always carry `created_tx`; `.include_attrs(true)` and
  `.include_source(true)` add each edge's `attrs` and `source`. Every
  `include_attrs` has an `include_attr_keys(keys)` twin that returns only up
  to 100 listed keys; a query counts the JCS bytes of returned `attrs`
  toward `budget.max_bytes`. `changes(..).include_created_by(true)` names
  who wrote each change where the log records it.
- `idempotency_batch_id(principal, key)` and `sync_batch_id(key)` return the
  `batch_id` the server commits a keyed write or sync under.
  `ScanRequest::src_uri` / `dst_uri` restrict an edge scan to exact endpoint
  URIs, `src_uris` / `dst_uris` to any of up to 100 URIs per end, and
  `src_uri_prefix` / `dst_uri_prefix` to every node a URI or alias of which
  starts with the prefix (one form per end).
- `PatchField<T>` (`Unset` / `Null` / `Set`) separates an omitted field from
  an explicit `null`; `StateUpdate::clear_valid_to` and friends send `null`.
- A `proposed` item cannot be retracted. `withdraw_version(id)` /
  `withdraw_edge(id)` are state updates setting `rejected` (add a note with
  `.state_note(..)`): on an item you created that is a withdrawal, needing
  only `write` and recording no review. On another principal's item the
  same call is a rejection: it needs `review` (else `forbidden` with rule
  `reject_needs_review`) and records a `reject` review. A reviewer can also
  reject with `review(ReviewItem::reject(target)).apply(true)`.
  `retract_version(id)` / `retract_edge(id)` follow the same rule for a
  `verified` item: its creator retracts it with `write` and no review;
  anyone else needs `review` and records a `reject` review.
- Passage vectors are serialized as base64 of little-endian `f32`;
  `encode_vector_base64` and `decode_vector_base64` convert.

## Errors and retries

Every call returns `NormaError` with `kind()` (`Api`, `BatchRejected`,
`BatchCommitFailed`, `Validation`, `Timeout`, `Transport`, `Decode`, `Config`), `status()`,
`code()`, `rule()`, `param()`, `hint()`, `message()`, `details()`,
`request_id()`, `tx()`, `retry_after()`, `has_rule("K13")` and
`is_retryable()`. Local validation errors use the same type, with code
`invalid_request` or `invariant_violation` and the rule.
`BatchCommitFailed` means a batch's commit failed for a reason that is not the
batch's own (`unavailable`, `not_committer`): its rows stay uploaded, no more
can be added, and `commit()` on the session, or on `attach_batch(batch_id)`,
tries again without ever writing them twice.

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

Up to `max_retries` (default 2, `0` disables) retries back off from 0.5 s,
doubling to at most 8 s with full jitter, or wait the server's
`Retry-After` (at most 30 s). A 503 is retried only when it carries
`Retry-After`, the server's sign that it clears with time (write-ahead-log
backpressure, a committer starting); a 503 without it (no commit yet, no
query role, a stale lease) fails at once, as do the 500 and 501 of a server
defect or an unsupported store. Reads, and writes that carry an idempotency key,
retry on transport errors, timeouts, 429, 502, such a 503 and 504. Other
writes retry only on 429 and on such a 503 with rule `wal_backpressure`,
which the server refuses before doing any work. 500, other 4xx and the
health probes never retry; `is_retryable()` follows the same rule.

## Tests

```sh
cargo test -p normadb-client          # unit tests (mock server), doctests, live E2E
NORMAD_BIN=/path/to/normad cargo test -p normadb-client --test live_e2e
```

Live tests run the full tritemporal scenario against the legal and clinical
packs using `$NORMAD_BIN` or `target/debug/normad`, and skip if neither exists.

The client, the database, views, builders, the error and the request and
response types are asserted `Send + Sync` at compile time, so they can be
shared across tasks of a work-stealing runtime. The tests check that the
futures of the async methods are `Send`.
