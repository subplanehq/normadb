//! Request-count gate: what one read costs against object storage.
//!
//! Every read goes through a counting layer over the real backend
//! (`ObjectStoreClient::counted`), under the real `TwoTierCache`, reader
//! and query engine. Each scenario prints its requests by kind and the
//! bytes downloaded, and must stay under the ceiling written next to it.
//! Run `cargo test -p normadb-conformance --test requests -- --nocapture`
//! for the table. With `NORMADB_S3_ENDPOINT` and `NORMADB_S3_BUCKET` set
//! (plus `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, optionally
//! `AWS_REGION`) the database lives on that S3 endpoint under a unique
//! prefix instead of a local directory.

#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::fmt::Write as _;
use std::future::Future as _;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use normadb_conformance::golden::{
    empty_db_on, golden_today, golden_vector, reader, GoldenDb, GoldenKind,
};
use normadb_query::{LookupRequest, QueryEngine, QueryRequest, TextRequest};
use normadb_store::{
    DatabaseStore, ObjectStoreClient, RequestCounts, RequestTally, DEFAULT_SMALL_FILE_LIMIT,
};
use normadb_types::Lifecycle;
use object_store::aws::{AmazonS3, AmazonS3Builder};
use object_store::path::Path;
use serde_json::{json, Value};
use tokio::sync::Semaphore;

const ORACLE_PACK: &str = include_str!("../vectors/oracle.pack.toml");
const DOCS: usize = 40;
const BIG_TEXT_BYTES: usize = 6 * 1024 * 1024;
const EXCERPT_AT: usize = 3 * 1024 * 1024;
const VECTOR_DIM: usize = 8;
const PAGED_URIS: usize = 64_000;
const PAGED_TARGET: usize = PAGED_URIS / 3;

const fn ceiling(
    get: u64,
    ranged_get: u64,
    list: u64,
    head: u64,
    downloaded_bytes: u64,
) -> RequestTally {
    RequestTally {
        get,
        ranged_get,
        list,
        head,
        put: 0,
        delete: 0,
        downloaded_bytes,
    }
}

fn s3_target() -> Option<ObjectStoreClient> {
    let endpoint = std::env::var("NORMADB_S3_ENDPOINT")
        .ok()
        .filter(|e| !e.is_empty())?;
    let get =
        |k: &str| std::env::var(k).unwrap_or_else(|_| panic!("NORMADB_S3_ENDPOINT needs {k}"));
    let region = std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".to_owned());
    let s3 = AmazonS3Builder::new()
        .with_allow_http(endpoint.starts_with("http://"))
        .with_endpoint(endpoint)
        .with_bucket_name(get("NORMADB_S3_BUCKET"))
        .with_access_key_id(get("AWS_ACCESS_KEY_ID"))
        .with_secret_access_key(get("AWS_SECRET_ACCESS_KEY"))
        .with_region(region)
        .build()
        .unwrap();
    let s3 = Arc::new(s3);
    let prefix = Path::parse(unique_prefix()).unwrap();
    Some(ObjectStoreClient::new_with_multipart(
        Arc::<AmazonS3>::clone(&s3),
        s3,
        prefix,
    ))
}

#[expect(clippy::disallowed_methods, reason = "test harness wall clock")]
fn unique_prefix() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("normadb-it/requests/{nanos:x}-{}", std::process::id())
}

/// Printable, poorly compressible text, so its `text_blocks.parquet`
/// stays above the 4 MiB small-file limit after zstd.
fn noise(bytes: usize) -> String {
    const ALPHABET: &[u8; 64] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 .";
    let mut state = 0x1234_5678_9ABC_DEF0u64;
    let mut out = Vec::with_capacity(bytes);
    while out.len() < bytes {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        for shift in (0..60).step_by(6) {
            out.push(ALPHABET[usize::try_from((z >> shift) & 63).unwrap()]);
        }
    }
    out.truncate(bytes);
    String::from_utf8(out).unwrap()
}

struct Fixture {
    client: ObjectStoreClient,
    counts: Arc<RequestCounts>,
    head_tx: u64,
    text_blocks_bytes: u64,
    big_version: u64,
    db: GoldenDb,
    _dir: Option<tempfile::TempDir>,
}

async fn fixture() -> Fixture {
    let (client, dir) = match s3_target() {
        Some(client) => (client, None),
        None => {
            let dir = tempfile::tempdir().unwrap();
            (ObjectStoreClient::local_fs(dir.path()).unwrap(), Some(dir))
        }
    };
    let (client, counts) = client.counted();
    let mut db = empty_db_on(client.clone(), GoldenKind::Legal, ORACLE_PACK, true)
        .await
        .unwrap();
    let mut b = db.batch().scope("g");
    for i in 0..DOCS {
        let uri = format!("/doc/{i}");
        let text = format!("Document {i} on employer liability and notice.");
        let len = text.len();
        let r = format!("v{i}");
        b = b
            .node(&uri, "doc", json!({}))
            .version(&r, &uri, &text, json!({}))
            .passage_at(&r, 0, 0, len, Some((i as u64 + 1, VECTOR_DIM)));
    }
    db.commit(b).await.unwrap();
    let b = db
        .batch()
        .scope("g")
        .node("/doc/big", "doc", json!({}))
        .version("big", "/doc/big", &noise(BIG_TEXT_BYTES), json!({}))
        .passage_at("big", 0, 0, 64, None);
    let big = db.commit(b).await.unwrap();
    let big_version = big.assigned.versions["big"].get();
    let b = db
        .batch()
        .scope("g")
        .change("version", "v1", json!({"tier": "reviewed"}));
    db.commit(b).await.unwrap();
    let (head, _) = db.head().await.unwrap();
    let largest_text_blocks = head
        .segments
        .iter()
        .flat_map(|s| &s.canonical)
        .filter(|c| c.table == "text_blocks")
        .map(|c| c.size)
        .max()
        .unwrap();
    assert!(
        largest_text_blocks > DEFAULT_SMALL_FILE_LIMIT,
        "text_blocks.parquet is {largest_text_blocks} bytes, not above the small-file limit"
    );
    Fixture {
        client,
        counts,
        head_tx: head.tx.get(),
        text_blocks_bytes: largest_text_blocks,
        big_version,
        db,
        _dir: dir,
    }
}

fn fresh_engine(client: &ObjectStoreClient) -> QueryEngine {
    QueryEngine::new(Arc::new(DatabaseStore::new(client.clone()))).with_today(golden_today())
}

fn request<T: serde::de::DeserializeOwned>(v: Value) -> T {
    serde_json::from_value(v).unwrap()
}

async fn lookup(engine: &QueryEngine, req: &LookupRequest) {
    let r = Box::pin(engine.lookup(&reader(&[]).unwrap(), req))
        .await
        .unwrap();
    assert_eq!(
        r.results.iter().flatten().count(),
        1,
        "lookup found its node"
    );
}

async fn excerpt(engine: &QueryEngine, req: &TextRequest) -> usize {
    let r = Box::pin(engine.text(&reader(&[]).unwrap(), req))
        .await
        .unwrap();
    r.spans.iter().flatten().map(|s| s.text.len()).sum()
}

async fn hybrid(engine: &QueryEngine, req: &QueryRequest) {
    let r = Box::pin(engine.query(&reader(&[]).unwrap(), req))
        .await
        .unwrap();
    assert!(!r.pack.items.is_empty(), "hybrid query returned items");
}

#[derive(Default)]
struct Table {
    rows: Vec<(&'static str, RequestTally, RequestTally)>,
}

impl Table {
    fn record(
        &mut self,
        counts: &RequestCounts,
        scenario: &'static str,
        max: RequestTally,
    ) -> RequestTally {
        let tally = counts.take();
        self.rows.push((scenario, tally, max));
        tally
    }

    fn render(&self) -> String {
        let mut s = String::new();
        writeln!(
            s,
            "| scenario | GET | ranged GET | LIST | HEAD | PUT | DELETE | requests | downloaded bytes |"
        )
        .unwrap();
        writeln!(s, "|---|---:|---:|---:|---:|---:|---:|---:|---:|").unwrap();
        for (name, t, _) in &self.rows {
            writeln!(
                s,
                "| {name} | {} | {} | {} | {} | {} | {} | {} | {} |",
                t.get,
                t.ranged_get,
                t.list,
                t.head,
                t.put,
                t.delete,
                t.requests(),
                t.downloaded_bytes
            )
            .unwrap();
        }
        s
    }

    fn over_ceiling(&self) -> Vec<String> {
        let mut over = Vec::new();
        for (name, t, max) in &self.rows {
            let fields = [
                ("GET", t.get, max.get),
                ("ranged GET", t.ranged_get, max.ranged_get),
                ("LIST", t.list, max.list),
                ("HEAD", t.head, max.head),
                ("PUT", t.put, max.put),
                ("DELETE", t.delete, max.delete),
                ("downloaded bytes", t.downloaded_bytes, max.downloaded_bytes),
            ];
            for (field, got, cap) in fields {
                if got > cap {
                    over.push(format!("{name}: {field} {got} > ceiling {cap}"));
                }
            }
        }
        over
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn reads_stay_under_request_ceilings() {
    let mut f = fixture().await;
    let (client, counts) = (f.client.clone(), Arc::clone(&f.counts));
    let mut table = Table::default();

    let at_latest: LookupRequest =
        request(json!({"uris": ["/doc/7"], "lifecycle": Lifecycle::ALL}));
    let at_tx: LookupRequest =
        request(json!({"uris": ["/doc/7"], "tx": f.head_tx, "lifecycle": Lifecycle::ALL}));
    let text: TextRequest = request(json!({
        "lifecycle": Lifecycle::ALL,
        "spans": [{"version_id": f.big_version, "byte_start": EXCERPT_AT, "byte_len": 600}]
    }));
    let query: QueryRequest = request(json!({
        "query": {"text": "employer liability", "vectors": {"default": golden_vector(8, VECTOR_DIM)}},
        "lifecycle": Lifecycle::ALL,
    }));

    let engine = fresh_engine(&client);
    counts.take();
    lookup(&engine, &at_latest).await;
    table.record(&counts, "cold point lookup", ceiling(26, 0, 1, 0, 48_000));
    lookup(&engine, &at_latest).await;
    table.record(&counts, "warm lookup at latest", ceiling(0, 0, 1, 0, 0));
    let hold = counts.hold_next_list();
    let [a, b, c, d] = std::array::from_fn(|_| Box::pin(lookup(&engine, &at_latest)));
    let mut reads = [a, b, c, d];
    for read in &mut reads {
        let polled = std::future::poll_fn(|cx| Poll::Ready(read.as_mut().poll(cx))).await;
        assert!(
            polled.is_pending(),
            "each read arrives behind the held listing"
        );
    }
    assert!(hold.release(), "the first read's listing was held");
    let [a, b, c, d] = reads;
    tokio::join!(a, b, c, d);
    let concurrent = table.record(
        &counts,
        "4 concurrent warm lookups at latest",
        ceiling(0, 0, 2, 0, 0),
    );
    assert_eq!(
        concurrent.list, 2,
        "one listing for the first read, one shared by the three that arrived during it"
    );
    lookup(&engine, &at_tx).await;
    table.record(
        &counts,
        "warm lookup at explicit tx",
        ceiling(0, 0, 0, 0, 0),
    );

    let engine = fresh_engine(&client).with_max_staleness(Duration::from_secs(3600));
    lookup(&engine, &at_latest).await;
    counts.take();
    lookup(&engine, &at_latest).await;
    table.record(
        &counts,
        "warm lookup at latest, max_staleness 1 h",
        ceiling(0, 0, 0, 0, 0),
    );

    let engine = fresh_engine(&client);
    counts.take();
    assert_eq!(excerpt(&engine, &text).await, 600, "excerpt length");
    table.record(
        &counts,
        "cold excerpt, text_blocks > 4 MiB",
        ceiling(25, 3, 1, 0, 640_000),
    );

    let engine = fresh_engine(&client);
    hybrid(&engine, &query).await;
    counts.take();
    hybrid(&engine, &query).await;
    table.record(&counts, "warm hybrid query", ceiling(0, 0, 1, 0, 0));

    let engine = QueryEngine::new(Arc::clone(&f.db.store))
        .with_today(golden_today())
        .with_background_adoption(Arc::new(Semaphore::new(1)));
    lookup(&engine, &at_latest).await;
    let b =
        f.db.batch()
            .scope("g")
            .change("version", "v2", json!({"tier": "reviewed"}));
    let tx = f.db.commit(b).await.unwrap().tx;
    let deadline = Instant::now() + Duration::from_secs(30);
    while engine.cached_commit(tx).is_none() {
        assert!(
            Instant::now() < deadline,
            "commit {tx} was not adopted in the background"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let adopted = engine.adoption_stats();
    assert_eq!(
        adopted.background, 1,
        "the local commit was adopted in the background"
    );
    counts.take();
    lookup(&engine, &at_latest).await;
    table.record(
        &counts,
        "lookup at latest after a local commit, adopted in background",
        ceiling(0, 0, 1, 0, 0),
    );
    assert_eq!(
        engine.adoption_stats().on_read,
        adopted.on_read,
        "the read after the commit did no adoption work of its own"
    );

    let rendered = table.render();
    println!(
        "request-count gate on {}, excerpt from a {}-byte text_blocks.parquet:\n{rendered}",
        client.inner(),
        f.text_blocks_bytes
    );
    let over = table.over_ceiling();
    assert!(
        over.is_empty(),
        "over ceiling:\n{}\n{rendered}",
        over.join("\n")
    );
}

fn uri_tail() -> String {
    noise(PAGED_URIS * 64).replace([' ', '.'], "-")
}

async fn paged_uri_fixture() -> (Fixture, u64) {
    let (client, dir) = match s3_target() {
        Some(client) => (client, None),
        None => {
            let dir = tempfile::tempdir().unwrap();
            (ObjectStoreClient::local_fs(dir.path()).unwrap(), Some(dir))
        }
    };
    let (client, counts) = client.counted();
    let mut db = empty_db_on(client.clone(), GoldenKind::Legal, ORACLE_PACK, true)
        .await
        .unwrap();
    let tail = uri_tail();
    let mut b = db.batch().scope("g");
    for i in 0..PAGED_URIS {
        let uri = format!("/many/{i:05}/{}", &tail[i * 64..(i + 1) * 64]);
        b = b.node(&uri, "doc", json!({}));
        if i == PAGED_TARGET {
            b = b.version("target", &uri, "The looked-up document.", json!({}));
        }
    }
    db.commit(b).await.unwrap();
    let (head, _) = db.head().await.unwrap();
    let uri_bytes = head
        .segments
        .iter()
        .flat_map(|s| &s.index)
        .filter(|f| f.name == "uri")
        .map(|f| f.size)
        .max()
        .unwrap();
    assert!(
        uri_bytes > DEFAULT_SMALL_FILE_LIMIT,
        "the URI sidecar is {uri_bytes} bytes, not above the small-file limit"
    );
    let fixture = Fixture {
        client,
        counts,
        head_tx: head.tx.get(),
        text_blocks_bytes: 0,
        big_version: 0,
        db,
        _dir: dir,
    };
    (fixture, uri_bytes)
}

#[tokio::test(flavor = "multi_thread")]
async fn cold_lookup_reads_only_touched_uri_blocks() {
    let (f, uri_bytes) = paged_uri_fixture().await;
    let tail = uri_tail();
    let i = PAGED_TARGET;
    let uri = format!("/many/{i:05}/{}", &tail[i * 64..(i + 1) * 64]);
    let req: LookupRequest = request(json!({"uris": [uri], "lifecycle": Lifecycle::ALL}));
    let mut table = Table::default();
    let engine = fresh_engine(&f.client);
    f.counts.take();
    lookup(&engine, &req).await;
    table.record(
        &f.counts,
        "cold point lookup, paged URI sidecar",
        ceiling(12, 8, 1, 0, 4_700_000),
    );
    lookup(&engine, &req).await;
    table.record(
        &f.counts,
        "warm point lookup, paged URI sidecar",
        ceiling(0, 0, 1, 0, 0),
    );
    let rendered = table.render();
    println!(
        "request-count gate on {}, lookup in a {uri_bytes}-byte URI sidecar:\n{rendered}",
        f.client.inner()
    );
    let over = table.over_ceiling();
    assert!(
        over.is_empty(),
        "over ceiling:\n{}\n{rendered}",
        over.join("\n")
    );
}
