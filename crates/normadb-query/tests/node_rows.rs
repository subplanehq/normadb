//! Node rows read through the engine-wide row cache: the held bytes stay
//! within its bound, and every read still finds exactly the wanted rows.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;

use common::*;
use normadb_query::state::RowCache;
use normadb_query::LoadedCommit;
use normadb_store::DatabaseStore;
use normadb_types::NodeId;
use serde_json::json;

const COMMITS: usize = 3;
const PER_COMMIT: usize = 200;

fn uri(commit: usize, i: usize) -> String {
    format!("norma://tn/law/{commit}/{i:04}")
}

async fn adopt(store: &Arc<DatabaseStore>, cache: &Arc<RowCache>) -> LoadedCommit {
    let (manifest, sha) = store.read_head(None).await.unwrap();
    LoadedCommit::load_incremental(
        Arc::clone(store),
        manifest,
        sha,
        &BTreeMap::new(),
        None,
        Arc::clone(cache),
    )
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn node_rows_of_every_segment_share_one_byte_bound() {
    let db = db(LEGAL).await;
    for c in 0..COMMITS {
        let mut b = B::new();
        for i in 0..PER_COMMIT {
            b = b.node(
                &uri(c, i),
                "statute_section",
                json!({"title": "t".repeat(100)}),
            );
        }
        db.ok(&b).await;
    }

    let unbounded = Arc::new(RowCache::new(u64::MAX));
    let commit = adopt(&db.store, &unbounded).await;
    assert_eq!(commit.segments.len(), COMMITS);
    let mut want = Vec::new();
    for (seg, s) in commit.segments.iter().enumerate() {
        assert!(!s.is_in_memory());
        let [lo, hi] = s.entry.ids.node.unwrap();
        let ids: Vec<NodeId> = (lo..=hi).filter_map(NodeId::new).collect();
        let rows = commit.read_nodes(seg, &ids).await.unwrap();
        assert_eq!(rows.len(), PER_COMMIT);
        assert!(rows.iter().all(|(id, r)| *id == r.node_id));
        want.push(rows);
    }
    let all = unbounded.bytes();
    assert!(all > 0, "the node rows read are not counted");

    let bound = all / 4;
    let cache = Arc::new(RowCache::new(bound));
    let commit = adopt(&db.store, &cache).await;
    for _ in 0..2 {
        for (seg, rows) in want.iter().enumerate() {
            let ids: Vec<NodeId> = rows.keys().copied().collect();
            for chunk in ids.chunks(30) {
                let got = commit.read_nodes(seg, chunk).await.unwrap();
                assert!(got.keys().eq(chunk));
                assert!(got.iter().all(|(id, r)| rows[id] == *r));
                assert!(cache.bytes() > 0);
                assert!(cache.bytes() <= bound, "{} > {bound}", cache.bytes());
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn node_reads_skip_absent_nodes_and_read_duplicates_once() {
    let db = db(LEGAL).await;
    let mut b = B::new();
    for i in 0..PER_COMMIT {
        b = b.node(&uri(0, i), "statute_section", json!({}));
    }
    db.ok(&b).await;
    let commit = adopt(&db.store, &Arc::new(RowCache::default())).await;
    let [lo, hi] = commit.segments[0].entry.ids.node.unwrap();
    let n = |id: u32| NodeId::new(id).unwrap();
    let past = n(hi + 1);
    for (ids, want) in [
        (vec![], vec![]),
        (vec![past], vec![]),
        (vec![n(hi), past, n(lo), n(hi)], vec![n(lo), n(hi)]),
        (vec![n(lo + 7)], vec![n(lo + 7)]),
    ] {
        let got = commit.read_nodes(0, &ids).await.unwrap();
        assert!(got.keys().eq(&want), "{ids:?}");
        assert!(got.iter().all(|(id, r)| *id == r.node_id));
    }
}
