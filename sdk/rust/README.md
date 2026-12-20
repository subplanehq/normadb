# normadb-client

Official Rust client for the NormaDB `normad` HTTP API (`/v1`, spec 08), at
feature parity with the Python and TypeScript SDKs. IDs are native `u64`
(never rounded). Batches are validated locally before upload: UTF-8 spans
(K4), correction notes (K13), edge ends (K14) and void versions (K15).

Client-side dependencies only (`reqwest` with rustls, `serde`, `serde_json`,
`thiserror`, `tokio` timers, `url`). Rust 1.88+ (`with_batch` takes an
`async` closure).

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
        .timeout(std::time::Duration::from_secs(30))
        .build()?;
    client
        .create_database("ny-law", &std::fs::read_to_string("packs/legal.pack.toml").unwrap(), None)
        .await?;
    let db = client.database("ny-law");
    let s201 = "/us/ny/lab/s201";
    let src = Source::new("https://example.org/gazette", "statute-extractor");
    let original = "Notice of termination shall be given thirty days in advance.";
    let amended = "Notice of termination shall be given sixty days in advance.";

    // 1. Tritemporal ingest: the original, valid from 2020, published 2019-12-01.
    let b1 = db
        .with_batch(OpenBatchRequest::new("statute-extractor"), async |b: &mut BatchClient| {
            b.add_node(InputNode::new(s201, "statute_section", "us/ny"))?;
            let v = b.add_version(
                InputVersion::new(s201, original, src.clone(),
                    InputState::tier("machine").valid_from("2020-01-01").asserted_at("2019-12-01"))
                .with_ref("orig").variant("en"),
            )?;
            b.add_passage(InputPassage::new(v, 0, 0, byte_len(original)))?;
            Ok::<_, NormaClientError>(())
        })
        .await?;

    // 2. A retroactive amendment: valid from 2024-01-01 but published 2024-12-01.
    //    Repeal another section with a void version (no text, no passages: K15).
    db.with_batch(OpenBatchRequest::new("statute-extractor"), async |b: &mut BatchClient| {
        let v = b.add_version(
            InputVersion::new(s201, amended, src.clone(),
                InputState::tier("machine").valid_from("2024-01-01").asserted_at("2024-12-01"))
            .variant("en"),
        )?;
        b.add_passage(InputPassage::new(v, 0, 0, byte_len(amended)))?;
        b.add_void_version(
            InputVersion::void("/us/ny/lab/s199", src.clone(),
                InputState::tier("machine").valid_from("2023-01-01").asserted_at("2022-11-15"))
            .variant("en"),
        )?;
        Ok::<_, NormaClientError>(())
    })
    .await?;

    // 3. Fix a time coordinate of a dated item: K13 requires a correction note.
    db.with_batch(OpenBatchRequest::new("reviewer"), async |b: &mut BatchClient| {
        b.add_correction(
            TargetId::version(b1.version("orig").unwrap()),
            StatePatchSet { valid_to: PatchField::Null, ..Default::default() }, // explicit null
            "valid_to was entered by the extractor",
            None,
        )
    })
    .await?;

    // 4. What did the law say on 2024-05-01, as known on 2024-05-01?
    //    Under this cutoff the amendment is not yet published, so the original wins.
    let q = QueryRequest::text("notice of termination")
        .as_of("2024-05-01")
        .assertion_cutoff(Some("2024-05-01")) // None = unbounded (the default)
        .lifecycle([Lifecycle::Proposed, Lifecycle::Verified]);
    let pack = db.query(&q).await?;
    for item in &pack.items {
        println!("{} v{} effective {:?}..{:?}", item.node.uri, item.version.version_id,
            item.version.effective_from, item.version.effective_to);
    }
    println!("undated versions excluded: {}", pack.omitted.undated_versions);

    // 5. Full version history of the section under a cutoff, with void
    //    versions and per-version effective intervals.
    let hist = db
        .lookup_history(&LookupRequest::uris([s201]).assertion_cutoff(Some("2025-01-01")))
        .await?;
    for v in &hist.results[0].as_ref().unwrap().versions {
        println!("v{} void={} asserted={:?} effective={:?}", v.version_id, v.void, v.asserted_at, v.effective);
    }

    // 6. Prove later what the database returned.
    let record = db.audit_record(&pack, &q); // serde-serializable
    let replay = db.replay_audit(&record).await?;
    assert_eq!(replay.matches, Some(true));
    Ok(())
}
```

## System of Record

Interactive writes commit synchronously through the write-ahead log and
answer with the committed `tx`, assigned IDs and new state hashes. An
idempotency key (1 to 128 printable ASCII characters) is sent as the
`Idempotency-Key` header; repeating it returns the original commit with
`idempotent_replay: true`.

```rust,no_run
use normadb_client::*;

async fn editorial(client: NormaClient) -> Result<()> {
    client
        .create_database_with(
            &CreateDatabaseRequest::new("ny-law", "[pack]").start_committer(true),
        )
        .await?;
    let db = client.database("ny-law");
    let src = Source::new("https://example.org/s201", "editor");
    let state = InputState::tier("machine").valid_from("2024-01-01");
    let out = db
        .mutate(
            &MutateRequest::new()
                .idempotency_key("ed-7f3a")
                .node(InputNode::new("/us/ny/lab/s201", "statute_section", "us/ny"))
                .version(
                    MutateVersion::from(
                        InputVersion::new("/us/ny/lab/s201", "Text.", src.clone(), state.clone())
                            .with_ref("v1"),
                    )
                    .passage(InlinePassage::whole()),
                ),
        )
        .await?;
    let v1 = out.version("v1").unwrap_or_default();
    let hash = out.state_hashes.version(v1).unwrap_or_default().to_owned();
    db.retract_version(v1, &RetractRequest::default().expect_state_hash(hash))
        .await?;

    let draft = db
        .create_draft(&CreateDraftRequest::new(MutateRequest::new().node(InputNode::new(
            "/us/ny/lab/s202",
            "statute_section",
            "us/ny",
        ))))
        .await?;
    if db.preview_draft(&draft.draft_id).await?.valid {
        db.submit_draft(&draft.draft_id, None).await?;
    }

    let item = SyncItem::node("/us/ny/lab/s203", "statute_section", "us/ny")
        .variant("en")
        .version("Synced text.", src, state);
    let synced = db
        .sync(&SyncRequest::upsert(vec![item]).idempotency_key("feed-2024-06-01"))
        .await?;
    println!("{:?}", synced.counts);

    client.unmount_database("ny-law").await?;
    client
        .mount_database("ny-law", &MountDatabaseRequest::new("file:///srv/normadb/ny-law"))
        .await?;
    Ok(())
}
```

`LookupVersion::state_hash()` (and `state_hash` on the typed lookup
versions) carries the current state hash of head reads, for
`expect_state_hash`.

## API overview

| Area | Methods |
|---|---|
| `NormaClient` | `builder(url).token().timeout().header().build()`, `healthz`, `readyz`, `metrics`, `create_database`, `create_database_with`, `list_databases`, `list_all_databases`, `get_database`, `delete_database`, `mount_database`, `unmount_database`, `database` |
| Reads | `query`, `query_with_explain`, `lookup`, `lookup_current`, `lookup_history`, `text`, `traverse`, `traverse_all`, `scan`, `scan_all`, `scan_all_edges`, `scan_all_mentions`, `replay`, `replay_audit`, `audit_record` |
| Inspection | `head`, `changes`, `changes_all`, `manifest`, `view` |
| Writes | `open_batch`, `attach_batch`, `with_batch`, `submit_reviews`, `reviews`, `rollback`, `erase`, `erase_with_key` |
| Interactive | `mutate`, `create_version`, `update_version_state`, `update_edge_state`, `retract_version`, `retract_edge` |
| Drafts | `create_draft`, `list_drafts`, `get_draft`, `save_draft`, `delete_draft`, `preview_draft`, `preview_draft_query`, `submit_draft` |
| Sync | `sync`, `sync_bulk` |
| Admin | `list_pins`, `create_pin`, `delete_pin`, `pack`, `update_pack`, `settings`, `update_settings`, `compact`, `verify` |
| `BatchClient` | `add_node`, `add_alias`, `add_version`, `add_void_version`, `add_passage`, `add_vector`, `add_edge`, `add_mention`, `add_state_change`, `add_correction`, `add_review`, `add_erasure`, `add_resolution`, `add_redirect`, `add_raw`, `flush`, `commit`, `commit_status`, `build`, `status`, `discard` |

- Passage vectors (`InlinePassage`, `InputPassage`, `SyncPassage`) are
  serialized as base64 of little-endian `f32`, about half the bytes of a
  JSON array and stored identically, and read back in either form;
  `encode_vector_base64` and `decode_vector_base64` convert.
- `PatchField<T>` (`Unset` / `Null` / `Set`) separates an omitted field from
  an explicit `null` in `state_changes.set`, `closure` and `resolutions.node`.
- Every read request has read-context builders: `tx`, `as_of`,
  `assertion_cutoff`, `lifecycle`, `min_tier`, `labels`, `overlay`, and for
  `QueryRequest`, `LookupRequest` and `ScanRequest` the opt-in
  `include_attrs`, `include_facets`, `include_reviews`,
  `include_created_by` and `include_created_tx` builders. Projected fields
  appear in `version.details` (`VersionDetails`: `attrs`, `facets`,
  `reviews`, `created_by`, `created_tx`); without the flags responses are
  unchanged. An absent or `None` cutoff is unbounded; both give the same
  `request_sha256`.
- Traverse entries always carry the edge's `created_tx`;
  `TraverseRequest::include_attrs(true)` and `include_source(true)` add each
  edge's `attrs` map and `source` to its entries. `ScanRequest::src_uri` /
  `dst_uri` restrict an edge scan to exact endpoint URIs, and `src_uris` /
  `dst_uris` to any of up to 100 URIs per end (not with the single form of
  the same end), through the URI and graph sidecars.
- `ScanRequest::text(n)` sets `text.max_bytes_per_row` (1 to 65,536; default
  4,096). Omit `text` for no prefix, or leave the field out of `ScanTextOptions`
  for the 4,096 default; `null` is rejected at deserialization.
- `NormaClientError`: `Api { status, code, message, details, request_id, tx }`,
  `BatchRejected`, `Validation`, `Timeout`, `Http`, `Json`, `InvalidUrl`, with
  helpers `code()`, `status()`, `details()`, `has_rule("K13")` and
  `is_retryable()` (429, 503, timeouts, connection failures).
- `with_batch` commits when the closure returns `Ok`; on `Err` it discards
  the batch and returns the closure's error (any type with
  `From<NormaClientError>`).
- `OpenBatchRequest::new(producer).import(true)` opens an import batch (admin
  permission): K7 allows new versions, edges and mentions to start `rejected`
  in that batch; `/mutate` has no such opt-in. The discard is best effort and its own error is
  not reported, because an undiscarded batch is never committed: it expires
  on the server.
- `NormaClientError` is returned by value everywhere, so its size is
  asserted at compile time. `Api` is the largest variant and is not boxed,
  because its fields are public API.

## Tests

```sh
cargo test -p normadb-client          # unit tests (mock server), doctests, live E2E
NORMAD_BIN=/path/to/normad cargo test -p normadb-client --test live_e2e
```

Live tests run the full tritemporal scenario against the legal and clinical
packs using `$NORMAD_BIN` or `target/debug/normad`, and skip if neither exists.

The clients, their builder, the error and the request and response types are
asserted `Send + Sync` at compile time, so they can be shared across tasks of
a work-stealing runtime. The tests check that the futures of the async
methods are `Send`.
