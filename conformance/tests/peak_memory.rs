//! Law 7 peak-memory ceilings: the heap high-water mark of each read below,
//! counted by [`CountingAlloc`], stays under a fixed number of MiB.
//!
//! * A query and an incoming traverse page over a node with 100,000
//!   incoming negative edges, across four segments.
//! * A cold read: a fresh store, cache and engine over the same files look
//!   three nodes up, reading the segments from disk for the first time.
//!
//! The ceilings are the measured peaks plus about 40% headroom; every phase
//! prints its peak. The supernode reads stream a bounded prefix of the
//! node's slices, so their peaks do not grow with its degree.

#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use normadb_arith::heap::CountingAlloc;
use normadb_conformance::golden::{empty_db_on, reader, GoldenDb, GoldenKind};
use normadb_query::{LookupRequest, QueryEngine, QueryRequest, TraverseRequest};
use normadb_store::{DatabaseStore, ObjectStoreClient, TwoTierCache};
use normadb_types::Lifecycle;
use serde_json::json;

#[global_allocator]
static HEAP: CountingAlloc = CountingAlloc::new();

const ORACLE_PACK: &str = include_str!("../vectors/oracle.pack.toml");
const KIB: usize = 1 << 10;
const MIB: usize = 1 << 20;
const SEGMENTS: usize = 4;
const EDGES_PER_SEGMENT: usize = 25_000;
const TARGET: &str = "/doc/target";

const SUPERNODE_QUERY_CEILING: usize = 140 * KIB;
const SUPERNODE_TRAVERSE_CEILING: usize = 7_680 * KIB;
const COLD_READ_CEILING: usize = 16 * MIB;

async fn peak_heap<F: Future>(work: Pin<Box<F>>) -> (F::Output, usize) {
    let base = HEAP.reset_peak();
    let out = work.await;
    (out, HEAP.peak().saturating_sub(base))
}

async fn supernode(dir: &std::path::Path) -> GoldenDb {
    let client = ObjectStoreClient::local_fs(dir).unwrap();
    let mut db = empty_db_on(client, GoldenKind::Legal, ORACLE_PACK, true)
        .await
        .unwrap();
    let b = db
        .batch()
        .scope("g")
        .node(TARGET, "doc", json!({}))
        .version(
            "t",
            TARGET,
            "Target holding on tort liability.",
            json!({"state": {"valid_from": "2000-01-01", "lifecycle": "verified", "tier": "machine"}}),
        )
        .approve_local("version", "t")
        .passage_at("t", 0, 0, 33, None);
    db.commit(b).await.unwrap();
    let mut n = 0usize;
    for _ in 0..SEGMENTS {
        let mut b = db.batch().scope("g");
        for _ in 0..EDGES_PER_SEGMENT {
            n += 1;
            let uri = format!("/ent/{n}");
            let severity = 1 + n % 250;
            b = b.node(&uri, "ent", json!({})).edge(
                &format!("in{n}"),
                "attacks",
                &uri,
                TARGET,
                json!({"severity": severity}),
            );
        }
        db.commit(b).await.unwrap();
    }
    db
}

fn query() -> QueryRequest {
    serde_json::from_value(json!({
        "query": {"text": "tort liability"},
        "lifecycle": Lifecycle::ALL,
        "filter": {"nodes": [TARGET]},
        "closure": null,
        "explain": true,
    }))
    .unwrap()
}

fn traverse() -> TraverseRequest {
    serde_json::from_value(json!({
        "node": TARGET,
        "direction": "in",
        "lifecycle": Lifecycle::ALL,
        "limit": 100,
    }))
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_stay_under_their_peak_heap_ceilings() {
    let dir = tempfile::tempdir().unwrap();
    let db = supernode(dir.path()).await;
    let who = reader(&[]).unwrap();
    let (head, _) = db.head().await.unwrap();
    assert!(
        head.segments.len() >= SEGMENTS,
        "{} segments",
        head.segments.len()
    );

    db.engine.query(&who, &query()).await.unwrap();
    let (resp, query_peak) = peak_heap(Box::pin(db.engine.query(&who, &query()))).await;
    let resp = resp.unwrap();
    let item = resp.pack.items.iter().find(|i| i.node.uri == TARGET);
    assert!(
        item.is_some_and(|i| !i.treatment.is_empty()),
        "the target is returned with its treatment"
    );
    let read = resp.explain.expect("explain").graph_entries_read;
    let (page, traverse_peak) = peak_heap(Box::pin(db.engine.traverse(&who, &traverse()))).await;
    let page = page.unwrap();
    assert_eq!(page.entries.len(), 100);
    assert!(page.next_cursor.is_some());

    let cold = Arc::new(DatabaseStore::with_cache(
        ObjectStoreClient::local_fs(dir.path()).unwrap(),
        Arc::new(TwoTierCache::default()),
    ));
    let lookup: LookupRequest = serde_json::from_value(json!({
        "uris": [TARGET, "/ent/12345", format!("/ent/{}", SEGMENTS * EDGES_PER_SEGMENT)],
        "lifecycle": Lifecycle::ALL,
    }))
    .unwrap();
    let (found, cold_peak) = peak_heap(Box::pin(async {
        let engine = QueryEngine::new(Arc::clone(&cold));
        engine.lookup(&who, &lookup).await
    }))
    .await;
    let found = found.unwrap();
    assert_eq!(found.results.len(), 3);

    println!(
        "peak heap KiB: supernode query {} ({read} graph entries read), supernode traverse {}, cold segment read {}",
        query_peak / 1024,
        traverse_peak / 1024,
        cold_peak / 1024
    );
    for (phase, peak, ceiling) in [
        ("supernode query", query_peak, SUPERNODE_QUERY_CEILING),
        (
            "supernode traverse",
            traverse_peak,
            SUPERNODE_TRAVERSE_CEILING,
        ),
        ("cold segment read", cold_peak, COLD_READ_CEILING),
    ] {
        assert!(
            peak <= ceiling,
            "{phase} peaked at {peak} heap bytes, over its {ceiling}"
        );
    }
}
