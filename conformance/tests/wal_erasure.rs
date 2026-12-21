//! Physical erasure through the write-ahead log (spec 07 §5, D28, D44):
//! content erased while it lives in `wal/` is flushed into a level-0
//! segment without it, and the WAL files are collected at once, pins and
//! retention notwithstanding.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::collections::BTreeMap;
use std::sync::Arc;

use normadb_conformance::golden::{
    empty_db_with_pack, golden_today, reader, writer, GoldenKind, LEGAL_PACK,
};
use normadb_maint::{
    check_exact_replay, create_pin, get_pin, run_erasure_pipeline, verify, CompactionReason,
    VerifyCheck,
};
use normadb_query::{
    AttrSelection, QueryEngine, ReplayLevel, ScanRequest, ScanTarget, VersionProjection,
};
use normadb_types::{ErrorCode, Lifecycle, TargetType, Tx, VersionId};
use normadb_write::build::segment::{load_segment_data, LoadScope};
use serde_json::json;

const ORACLE_PACK: &str = include_str!("../vectors/oracle.pack.toml");

#[tokio::test]
async fn erasing_logged_content_flushes_it_out_and_deletes_the_wal_files() {
    let mut db = empty_db_with_pack(GoldenKind::Legal, LEGAL_PACK, false)
        .await
        .unwrap();
    db.wal = true;
    let b = db
        .batch()
        .node("/s/1", "statute_section", json!({}))
        .version("secret", "/s/1", "Confidential rule on wages.", json!({}))
        .passage_at("secret", 0, 0, 27, None)
        .node("/s/2", "statute_section", json!({}))
        .version("keep", "/s/2", "Public rule on wages.", json!({}))
        .passage_at("keep", 0, 0, 21, None);
    db.commit(b).await.unwrap();
    let later = db
        .batch()
        .node("/s/3", "statute_section", json!({}))
        .version("other", "/s/3", "Another public rule.", json!({}))
        .passage_at("other", 0, 0, 20, None);
    db.commit(later).await.unwrap();
    let (t, _) = db.head().await.unwrap();
    assert!(t.segments.is_empty());
    assert_eq!(t.wal.len(), 2);
    let held: Vec<String> = t
        .wal
        .iter()
        .flat_map(|w| {
            std::iter::once(w.data.path.clone()).chain(w.delta_patch.iter().map(|p| p.path.clone()))
        })
        .collect();
    create_pin(&db.store, "audit", t.tx, "alice", "evidence", None)
        .await
        .unwrap();

    let secret = db.id("secret").unwrap();
    db.committer
        .commit_erase_wal(
            &[(TargetType::Version, secret)],
            "court order",
            false,
            &writer(),
        )
        .await
        .unwrap();
    let (erased, _) = db.head().await.unwrap();
    assert_eq!(erased.wal.len(), 3, "the erase itself is logged");

    let report = run_erasure_pipeline(&db.committer, true).await.unwrap();
    assert_eq!(report.compactions.len(), 1);
    let flush = &report.compactions[0];
    assert_eq!(flush.removed.len(), 1, "only the entry holding the content");
    assert!(flush.removed_content.versions >= 1);
    assert!(flush.removed_content.text_rows >= 1);

    let (head, _) = db.head().await.unwrap();
    assert_eq!(head.wal.len(), 2, "later entries stay in the log");
    assert_eq!(head.segments.len(), 1);
    let seg = &head.segments[0];
    assert_eq!(Some(seg.id), flush.added);
    let data = load_segment_data(&db.store, seg, LoadScope::All)
        .await
        .unwrap();
    let texts = data.version_texts().unwrap();
    let secret_id = VersionId::new(secret).unwrap();
    assert!(texts.get(&secret_id).is_none_or(String::is_empty));
    assert!(texts.values().any(|t| t == "Public rule on wages."));
    assert!(data.passages.iter().all(|p| p.version_id != secret_id));

    let gone = db.store.client().get_opt(&held[0]).await.unwrap().is_none();
    assert!(gone, "the flushed WAL entry's files are deleted at once");
    for f in &held[1..] {
        assert!(
            db.store.client().get_opt(f).await.unwrap().is_some(),
            "{f}: entries without erased content stay"
        );
    }
    assert!(get_pin(&db.store, "audit").await.is_ok(), "the pin stays");
    let e = check_exact_replay(&db.store, t.tx).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::ReplayUnavailable);

    let v = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    for c in &v.checks {
        assert!(c.passed, "{:?}: {:?}", c.check, c.issues);
    }
    assert_eq!(
        normadb_maint::WalFlushReason::Erasure.compaction_reason(),
        CompactionReason::Erasure
    );
}

/// Every edge an edge scan at `tx` lists, by ID, with its attributes, and
/// the replay level the scan was served at.
async fn edge_attrs_at(
    engine: &QueryEngine,
    tx: Tx,
) -> (BTreeMap<u64, BTreeMap<String, String>>, ReplayLevel) {
    let req = ScanRequest {
        target: ScanTarget::Edges,
        tx: Some(tx),
        lifecycle: Some(Lifecycle::ALL.to_vec()),
        projection: VersionProjection {
            include_attrs: AttrSelection::All,
            ..VersionProjection::default()
        },
        ..ScanRequest::default()
    };
    let resp = engine.scan(&reader(&[]).unwrap(), &req).await.unwrap();
    assert!(resp.next_cursor.is_none());
    let edges = resp
        .edges
        .unwrap_or_default()
        .into_iter()
        .map(|r| (r.edge.edge_id.get(), r.edge.attrs))
        .collect();
    (edges, resp.replay.level)
}

#[tokio::test]
async fn purged_and_erased_content_is_hidden_at_older_commits_from_the_removal_on() {
    let mut db = empty_db_with_pack(GoldenKind::Legal, ORACLE_PACK, false)
        .await
        .unwrap();
    db.wal = true;
    let b = db.batch().scope("o").node("/before", "doc", json!({}));
    db.commit(b).await.unwrap();
    let (before, _) = db.head().await.unwrap();
    let b = db
        .batch()
        .scope("o")
        .node("/a", "doc", json!({}))
        .node("/b", "doc", json!({}))
        .edge("kept", "refs", "/a", "/b", json!({"attrs": {"w": "1"}}))
        .edge("erased", "refs", "/b", "/a", json!({"attrs": {"w": "2"}}));
    db.commit(b).await.unwrap();
    let b = db.batch().scope("o").edge(
        "purged",
        "refs",
        "/a",
        "/before",
        json!({"attrs": {"w": "3"}}),
    );
    let purged_batch = db.commit(b).await.unwrap().batch_id;
    let (old, _) = db.head().await.unwrap();
    let id = |r: &str| db.id(r).unwrap();
    let (kept, erased, purged) = (id("kept"), id("erased"), id("purged"));
    let attrs = |w: &str| BTreeMap::from([("w".to_owned(), w.to_owned())]);

    let engine = QueryEngine::new(Arc::clone(&db.store)).with_today(golden_today());
    let (at_old, level) = edge_attrs_at(&engine, old.tx).await;
    assert_eq!(level, ReplayLevel::Exact);
    assert_eq!(
        at_old,
        BTreeMap::from([
            (kept, attrs("1")),
            (erased, attrs("2")),
            (purged, attrs("3"))
        ])
    );

    db.committer
        .commit_rollback(
            std::slice::from_ref(&purged_batch),
            true,
            "wrong source",
            &writer(),
        )
        .await
        .unwrap();
    db.committer
        .commit_erase(
            &[(TargetType::Edge, erased)],
            "court order",
            false,
            &writer(),
        )
        .await
        .unwrap();
    let hidden = BTreeMap::from([
        (kept, attrs("1")),
        (erased, BTreeMap::new()),
        (purged, BTreeMap::new()),
    ]);
    for engine in [
        &engine,
        &QueryEngine::new(Arc::clone(&db.store)).with_today(golden_today()),
    ] {
        assert_eq!(
            edge_attrs_at(engine, old.tx).await,
            (hidden.clone(), ReplayLevel::Reconstructed),
            "the old commit's files still hold the content, unflushed"
        );
    }
    let e = check_exact_replay(&db.store, old.tx).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::ReplayUnavailable);
    assert_eq!(e.details()[0].rule.as_deref(), Some("erased"));
    check_exact_replay(&db.store, before.tx).await.unwrap();
    assert_eq!(
        edge_attrs_at(&engine, before.tx).await,
        (BTreeMap::new(), ReplayLevel::Exact),
        "no removal reaches a commit older than the removed items"
    );

    run_erasure_pipeline(&db.committer, false).await.unwrap();
    let cold = QueryEngine::new(Arc::clone(&db.store)).with_today(golden_today());
    assert_eq!(
        edge_attrs_at(&cold, old.tx).await,
        (hidden, ReplayLevel::Reconstructed),
        "flushing the log changes nothing a read sees"
    );
}
