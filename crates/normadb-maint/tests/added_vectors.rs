//! Vectors added to passages of older segments (spec 02 §5.8): verify
//! accepts the carrier segment, compaction merges the vector into the
//! passage's segment and search then finds it, and erasure removes it from
//! the carrier.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::*;
use normadb_build::segment::{load_segment_data, LoadScope};
use normadb_build::{DatabaseSnapshot, SnapshotView};
use normadb_maint::{
    compact_all, execute_compaction, run_erasure_pipeline, select_compaction_plan, verify,
    CompactionReason, VerifyCheck,
};
use normadb_types::{ErrorCode, TargetType, TimestampUs, VersionId};
use serde_json::json;

fn added(version: u64, axis: usize) -> B {
    let mut b = B::new();
    b.0.vectors.push(
        serde_json::from_value(json!({
            "version": version, "seq": 0, "space": "default", "vector": unit(axis, 1024)
        }))
        .unwrap(),
    );
    b
}

async fn nearest(db: &Db, axis: usize) -> Vec<u64> {
    let q: normadb_query::QueryRequest = serde_json::from_value(json!({
        "query": {"vectors": {"default": unit(axis, 1024)}},
        "lifecycle": any_life(), "closure": null,
        "retrieval": {"top_k": 5, "vector_mode": "exact", "collapse_variants": false}
    }))
    .unwrap();
    let r = fresh_engine(db).query(&reader(&[]), &q).await.unwrap();
    r.pack
        .items
        .iter()
        .map(|i| i.version.version_id.get())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_added_vector_is_verified_compacted_and_searchable() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node("/s/a", "statute_section", json!({}))
            .vp("a", "/s/a", "Rule on wages.", json!({}))
            .node("/s/b", "statute_section", json!({}))
            .version("b", "/s/b", "Rule on hours.", json!({}))
            .passage("b", 0, 0, 14, Some(json!({"default": unit(1, 1024)}))))
        .await;
    let a = vid(&o, "a").get();
    let b = vid(&o, "b").get();
    assert!(!nearest(&db, 0).await.contains(&a));

    db.ok(&added(a, 0)).await;
    let head = db.head().await;
    assert_eq!(
        head.segments.last().unwrap().ids.added_vectors,
        Some([a, a])
    );
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
    assert!(
        !nearest(&db, 0).await.contains(&a),
        "indexed only once merged with the passage's segment"
    );

    let out = execute_compaction(&db.c, &compact_all(&head).unwrap())
        .await
        .unwrap();
    let after = db.head().await;
    assert_eq!(after.tx, out.tx);
    assert_eq!(after.segments.len(), 1);
    assert_eq!(after.segments[0].ids.added_vectors, None);
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
    assert_eq!(nearest(&db, 0).await.first(), Some(&a));
    assert_eq!(nearest(&db, 1).await.first(), Some(&b));

    let snap = DatabaseSnapshot::load(&db.store, &after).await.unwrap();
    let row = snap
        .version_content(normadb_types::VersionId::new(a).unwrap())
        .unwrap();
    assert_eq!(row.created_by.as_deref(), Some("alice"));

    let e = db.commit(&added(a, 2)).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvariantViolation, "{e:?}");
    assert!(e.details().iter().any(|d| d.rule.as_deref() == Some("K2")));
}

async fn erased_with_added_vector(db: &Db) -> VersionId {
    let o = db
        .ok(&B::new().node("/s/a", "statute_section", json!({})).vp(
            "a",
            "/s/a",
            "Rule on wages.",
            json!({}),
        ))
        .await;
    let a = vid(&o, "a");
    db.ok(&added(a.get(), 0)).await;
    db.c.commit_erase(
        &[(TargetType::Version, a.get())],
        "court order",
        false,
        &alice(),
    )
    .await
    .unwrap();
    a
}

async fn holds_vector_of(db: &Db, v: VersionId) -> bool {
    for s in &db.head().await.segments {
        let d = load_segment_data(&db.store, s, LoadScope::All)
            .await
            .unwrap();
        if d.vectors.values().flatten().any(|r| r.version_id == v) {
            return true;
        }
    }
    false
}

#[tokio::test(flavor = "multi_thread")]
async fn the_erasure_policy_rewrites_the_carrier_once() {
    let db = db(LEGAL).await;
    let a = erased_with_added_vector(&db).await;
    assert!(holds_vector_of(&db, a).await);
    let mut rounds = 0;
    loop {
        let head = db.head().await;
        let snap = DatabaseSnapshot::load(&db.store, &head).await.unwrap();
        let Some(p) = select_compaction_plan(&head, &snap, TimestampUs::now())
            .filter(|p| p.reason == CompactionReason::Erasure)
        else {
            break;
        };
        execute_compaction(&db.c, &p).await.unwrap();
        rounds += 1;
        assert!(rounds <= 3, "the erasure policy does not settle");
    }
    assert!(!holds_vector_of(&db, a).await);
    assert!(verify(&db.store, &VerifyCheck::ALL).await.unwrap().passed);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_erasure_pipeline_removes_added_vectors() {
    let db = db(LEGAL).await;
    let a = erased_with_added_vector(&db).await;
    run_erasure_pipeline(&db.c, true, TimestampUs::now())
        .await
        .unwrap();
    assert!(!holds_vector_of(&db, a).await);
}
