//! The v2 format window (D43): Erasure v2 (W9) end to end, and the
//! `prev_drop_tx` liveness walk against a full scan of the window.
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeSet;
use std::sync::Arc;

use bytes::Bytes;
use common::*;
use normadb_canonical::{
    batches_to_rows, AclSetRow, CanonicalFormat, CanonicalRow, ChangeRow, EdgeRow, EdgeStateRow,
    ErasureRow, MentionRow, MentionStateRow, NodeRow, NodeStateRow, ParquetFormat, PassageRow,
    ReviewRow, TextBlockRow, UriAliasRow, VersionRow, VersionStateRow, WithdrawalRow,
};
use normadb_maint::{
    compact_all, compute_liveness, execute_compaction, run_erasure_pipeline, verify, VerifyCheck,
};
use normadb_store::{
    layout, DatabaseStore, Manifest, MANIFEST_FORMAT, MANIFEST_FORMAT_V1, MANIFEST_FORMAT_V2,
};
use normadb_types::{erased_node_uri, TargetType, TimestampUs, Tx};
use normadb_write::build::SnapshotView;
use normadb_write::commit::Committer;
use serde_json::json;

const PII: [&str; 2] = ["zelda", "quinlan"];

fn rows_debug<R: CanonicalRow + std::fmt::Debug>(bytes: &Bytes) -> String {
    let batches = ParquetFormat::new().scan(bytes, None, None).unwrap();
    let rows: Vec<R> = batches_to_rows(&batches).unwrap();
    format!("{rows:?}")
}

/// The decoded text of one object: every row of a Parquet file, else the
/// raw bytes.
fn decoded(path: &str, bytes: &Bytes) -> String {
    if !path.ends_with(".parquet") {
        return String::from_utf8_lossy(bytes).into_owned();
    }
    if path.starts_with("changes/") {
        return rows_debug::<ChangeRow>(bytes);
    }
    let table = path
        .rsplit('/')
        .next()
        .and_then(|f| f.strip_suffix(".parquet"))
        .unwrap();
    match table {
        "nodes" => rows_debug::<NodeRow>(bytes),
        "uri_aliases" => rows_debug::<UriAliasRow>(bytes),
        "node_state" => rows_debug::<NodeStateRow>(bytes),
        "versions" => rows_debug::<VersionRow>(bytes),
        "text_blocks" => rows_debug::<TextBlockRow>(bytes),
        "version_state" => rows_debug::<VersionStateRow>(bytes),
        "passages" => rows_debug::<PassageRow>(bytes),
        "edges" => rows_debug::<EdgeRow>(bytes),
        "edge_state" => rows_debug::<EdgeStateRow>(bytes),
        "mentions" => rows_debug::<MentionRow>(bytes),
        "mention_state" => rows_debug::<MentionStateRow>(bytes),
        "reviews" => rows_debug::<ReviewRow>(bytes),
        "acl_sets" => rows_debug::<AclSetRow>(bytes),
        "erasures" => rows_debug::<ErasureRow>(bytes),
        "withdrawals" => rows_debug::<WithdrawalRow>(bytes),
        other if other.starts_with("vectors.") => String::new(),
        other => panic!("unexpected parquet file {path} ({other})"),
    }
}

/// Every object of the bucket whose decoded content mentions a PII token.
async fn bucket_scan(store: &DatabaseStore) -> Vec<String> {
    let mut hits = Vec::new();
    for m in store.client().list_prefix("").await.unwrap() {
        let bytes = store.client().get(&m.path).await.unwrap();
        let text = decoded(&m.path, &bytes).to_lowercase();
        if PII.iter().any(|p| text.contains(p)) {
            hits.push(m.path);
        }
    }
    hits
}

#[tokio::test(flavor = "multi_thread")]
async fn erasing_a_node_leaves_no_trace_in_the_bucket() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node(
                "/p/zelda-quinlan",
                "statute_section",
                json!({"holder": "Zelda Quinlan"}),
            )
            .vp(
                "z",
                "/p/zelda-quinlan",
                "Rule drafted by Zelda Quinlan.",
                json!({}),
            )
            .node("/s/keep", "statute_section", json!({}))
            .vp("k", "/s/keep", "Public rule on wages.", json!({}))
            .edge("e", "cites", "/p/zelda-quinlan", "/s/keep", json!({})))
        .await;
    let zelda = o.assigned.nodes["/p/zelda-quinlan"];
    let z = vid(&o, "z");
    let mut b = B::new().correct(
        "version",
        z.get(),
        json!({"valid_from": "2001-01-01"}),
        "Moved at the request of Zelda Quinlan",
    );
    b.0.state_changes.push(
        serde_json::from_value(json!({
            "target": {"type": "edge", "id": eid(&o, "e").get()},
            "set": {"tier": "machine"},
            "state_note": "Zelda Quinlan asked for this"
        }))
        .unwrap(),
    );
    db.ok(&b).await;
    assert!(
        !bucket_scan(&db.store).await.is_empty(),
        "the PII is stored"
    );

    let erased =
        db.c.commit_erase(
            &[(TargetType::Node, u64::from(zelda.get()))],
            "court order",
            false,
            &alice(),
        )
        .await
        .unwrap();
    assert!(erased.tx > o.tx);
    {
        let snap = db.c.snapshot().await.unwrap();
        assert!(snap.is_erased(TargetType::Node, u64::from(zelda.get())));
        assert!(snap.is_erased(TargetType::Version, z.get()));
        assert!(snap.is_erased(TargetType::Edge, eid(&o, "e").get()));
        assert!(!snap.is_erased(TargetType::Version, vid(&o, "k").get()));
        assert_eq!(snap.resolve_uri("/p/zelda-quinlan"), None);
        assert_eq!(snap.resolve_uri(&erased_node_uri(zelda)), Some(zelda));
        let n = snap.node(zelda).unwrap();
        assert_eq!(n.row.uri, erased_node_uri(zelda));
        assert!(n.row.attrs.is_empty());
    }
    let fresh = fresh_engine(&db);
    let r = fresh
        .lookup(
            &reader(&[]),
            &serde_json::from_value(json!({
                "uris": ["/p/zelda-quinlan", "/s/keep"], "lifecycle": any_life()
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    assert!(r.results[0].is_none());
    assert!(r.results[1].is_some());

    let report = run_erasure_pipeline(&db.c, true, TimestampUs::now())
        .await
        .unwrap();
    assert!(!report.compactions.is_empty());
    assert!(!report.scrub.changes_rewritten.is_empty());
    let hits = bucket_scan(&db.store).await;
    assert!(hits.is_empty(), "erased content survives in {hits:?}");

    let head = db.head().await;
    assert_eq!(head.format, MANIFEST_FORMAT);
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
    let restarted = Committer::start(Arc::clone(&db.store), "writer-2")
        .await
        .unwrap();
    let snap = restarted.snapshot().await.unwrap();
    assert_eq!(snap.resolve_uri("/p/zelda-quinlan"), None);
    assert_eq!(snap.node(zelda).unwrap().row.uri, erased_node_uri(zelda));
    assert!(snap.resolve_uri("/s/keep").is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn erasing_node_attributes_keeps_the_node() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node(
                "/s/held",
                "statute_section",
                json!({"holder": "Zelda Quinlan"}),
            )
            .vp("v", "/s/held", "Public rule on wages.", json!({})))
        .await;
    let n = o.assigned.nodes["/s/held"];
    db.c.commit_erase(
        &[(TargetType::NodeAttrs, u64::from(n.get()))],
        "privacy",
        false,
        &alice(),
    )
    .await
    .unwrap();
    let snap = db.c.snapshot().await.unwrap();
    assert_eq!(snap.resolve_uri("/s/held"), Some(n));
    assert!(snap.node(n).unwrap().row.attrs.is_empty());
    assert!(!snap.is_erased(TargetType::Version, vid(&o, "v").get()));
    drop(snap);
    run_erasure_pipeline(&db.c, true, TimestampUs::now())
        .await
        .unwrap();
    let hits = bucket_scan(&db.store).await;
    assert!(hits.is_empty(), "erased attributes survive in {hits:?}");
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_regulated_database_writes_no_uris_to_change_logs() {
    let db = db(LEGAL).await;
    let head = db.head().await;
    let settings = normadb_types::DbSettings {
        changelog_uris: false,
        ..head.settings.clone()
    };
    db.c.commit_settings(settings).await.unwrap();
    let o = db
        .ok(&B::new().node("/s/a", "statute_section", json!({})).vp(
            "v",
            "/s/a",
            "Public rule on wages.",
            json!({}),
        ))
        .await;
    let bytes = db
        .store
        .client()
        .get(&layout::change_path(o.tx))
        .await
        .unwrap();
    let batches = ParquetFormat::new().scan(&bytes, None, None).unwrap();
    let rows: Vec<ChangeRow> = batches_to_rows(&batches).unwrap();
    assert!(!rows.is_empty());
    assert!(rows.iter().all(|r| r.uri.is_none()));
}

/// Every file named by a manifest in `[floor, head]` or by a pinned commit,
/// and the views of those commits: liveness by reading every manifest.
async fn full_scan(store: &DatabaseStore, floor: Tx, head: Tx) -> BTreeSet<String> {
    let mut live = BTreeSet::new();
    for t in floor.get()..=head.get() {
        let tx = Tx::new(t).unwrap();
        let (m, _) = store.read_manifest_arc(tx).await.unwrap();
        live.insert(layout::view_path(tx));
        live.extend(m.files().map(|f| f.path));
    }
    live
}

async fn churn(db: &Db, rounds: usize) {
    for i in 0..rounds {
        let uri = format!("/s/{i}");
        db.ok(&B::new().node(&uri, "statute_section", json!({})).vp(
            &format!("v{i}"),
            &uri,
            &format!("Rule {i} on wages."),
            json!({}),
        ))
        .await;
        let head = db.head().await;
        db.c.commit_settings(head.settings.clone()).await.unwrap();
        if i % 2 == 1 {
            execute_compaction(&db.c, &compact_all(&db.head().await).unwrap())
                .await
                .unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_prev_drop_tx_walk_equals_a_full_scan() {
    let db = db(LEGAL).await;
    churn(&db, 6).await;
    let head = db.head().await;
    let mut drops = 0;
    for t in 2..=head.tx.get() {
        let (m, _) = db
            .store
            .read_manifest_arc(Tx::new(t).unwrap())
            .await
            .unwrap();
        let (p, _) = db
            .store
            .read_manifest_arc(Tx::new(t - 1).unwrap())
            .await
            .unwrap();
        if m.drops_files_from(&p) {
            drops += 1;
        }
        assert_eq!(m.format, MANIFEST_FORMAT);
    }
    assert!(drops >= 3, "the history holds several drop commits");
    let lv = compute_liveness(
        &DatabaseStore::new(db.store.client().clone()),
        TimestampUs::now(),
    )
    .await
    .unwrap();
    let floor = lv.floor.unwrap();
    assert_eq!(floor, Tx::MIN, "everything is within retention");
    assert_eq!(lv.live, full_scan(&db.store, floor, head.tx).await);
    let report = verify(&db.store, &[VerifyCheck::Chain]).await.unwrap();
    assert!(report.passed, "{report:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_format_1_history_falls_back_to_the_step_walk() {
    let db = db(LEGAL).await;
    let (genesis, _) = db.store.read_manifest(Tx::MIN).await.unwrap();
    let store = new_store();
    store
        .init_marker(genesis.db_id, genesis.committed_at)
        .await
        .unwrap();
    store.write_pack_if_absent(&db.pack).await.unwrap();
    let v1 = Manifest {
        format: MANIFEST_FORMAT_V1,
        ..genesis.clone()
    };
    store.commit_manifest(&v1).await.unwrap().unwrap();
    let c = Committer::start(Arc::clone(&store), "writer-1")
        .await
        .unwrap();
    let (epoch, _) = store.read_head(None).await.unwrap();
    assert_eq!(epoch.format, MANIFEST_FORMAT);
    assert_eq!(epoch.prev_drop_tx, Some(Tx::MIN));
    let db = Db {
        store: Arc::clone(&store),
        c,
        pack: db.pack.clone(),
        engine: normadb_query::QueryEngine::new(Arc::clone(&store)).with_today(today()),
    };
    churn(&db, 4).await;
    let head = db.head().await;
    let lv = compute_liveness(
        &DatabaseStore::new(store.client().clone()),
        TimestampUs::now(),
    )
    .await
    .unwrap();
    let floor = lv.floor.unwrap();
    assert_eq!(lv.live, full_scan(&store, floor, head.tx).await);
    let report = verify(&store, &[VerifyCheck::Chain]).await.unwrap();
    assert!(report.passed, "{report:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_format_2_history_continues_in_format_3() {
    let db = db(LEGAL).await;
    let (genesis, _) = db.store.read_manifest(Tx::MIN).await.unwrap();
    let store = new_store();
    store
        .init_marker(genesis.db_id, genesis.committed_at)
        .await
        .unwrap();
    store.write_pack_if_absent(&db.pack).await.unwrap();
    let v2 = Manifest {
        format: MANIFEST_FORMAT_V2,
        ..genesis.clone()
    };
    store.commit_manifest(&v2).await.unwrap().unwrap();
    let c = Committer::start(Arc::clone(&store), "writer-1")
        .await
        .unwrap();
    let (epoch, _) = store.read_head(None).await.unwrap();
    assert_eq!(epoch.format, MANIFEST_FORMAT);
    let db = Db {
        store: Arc::clone(&store),
        c,
        pack: db.pack.clone(),
        engine: normadb_query::QueryEngine::new(Arc::clone(&store)).with_today(today()),
    };
    churn(&db, 2).await;
    let (first, _) = store.read_manifest(Tx::MIN).await.unwrap();
    assert_eq!(first.format, MANIFEST_FORMAT_V2);
    assert_eq!(db.head().await.format, MANIFEST_FORMAT);
    let report = verify(&store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
}
