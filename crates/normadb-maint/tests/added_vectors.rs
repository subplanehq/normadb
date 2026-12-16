//! Vectors added to passages of older segments (spec 02 §5.8): verify
//! accepts the carrier segment, compaction merges or rehomes the vector
//! into the passage's segment and search then finds it, and erasure removes
//! it from the carrier.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeMap;

use common::*;
use normadb_maint::{
    compact_all, execute_compaction, run_erasure_pipeline, select_compaction_plan, verify,
    CompactionPlan, CompactionReason, VerifyCheck,
};
use normadb_types::{ErrorCode, TargetType, TimestampUs, VersionId};
use normadb_write::build::segment::{load_segment_data, LoadScope};
use normadb_write::build::{DatabaseSnapshot, SnapshotView};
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

fn added_many(vectors: &[(u64, usize)]) -> B {
    let mut b = B::new();
    for &(version, axis) in vectors {
        b.0.vectors.push(
            serde_json::from_value(json!({
                "version": version, "seq": 0, "space": "default", "vector": unit(axis, 1024)
            }))
            .unwrap(),
        );
    }
    b
}

async fn policy_rounds(db: &Db, max: usize) -> Vec<CompactionReason> {
    let mut reasons = Vec::new();
    loop {
        let head = db.head().await;
        let snap = policy_snapshot(db).await;
        let Some(p) = select_compaction_plan(&head, &snap, TimestampUs::now()) else {
            return reasons;
        };
        execute_compaction(&db.c, &p).await.unwrap();
        reasons.push(p.reason);
        assert!(
            reasons.len() <= max,
            "the policy does not settle: {reasons:?}"
        );
    }
}

async fn vector_rows(db: &Db) -> BTreeMap<(String, u64, u32), Vec<u32>> {
    let mut out = BTreeMap::new();
    for s in &db.head().await.segments {
        let d = load_segment_data(&db.store, s, LoadScope::All)
            .await
            .unwrap();
        for (space, rows) in &d.vectors {
            for r in rows {
                let bits = r.vector.iter().map(|x| x.to_bits()).collect();
                let prev = out.insert((space.clone(), r.version_id.get(), r.seq), bits);
                assert!(prev.is_none(), "two vectors for one passage");
            }
        }
    }
    out
}

async fn search_fingerprint(db: &Db) -> Vec<Vec<u64>> {
    let mut out = Vec::new();
    for axis in 0..4 {
        out.push(nearest(db, axis).await);
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn the_policy_rehomes_vectors_added_to_a_large_high_level_segment() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node("/s/a", "statute_section", json!({}))
            .vp("a", "/s/a", "Rule on wages.", json!({}))
            .node("/s/b", "statute_section", json!({}))
            .version("b", "/s/b", "Rule on hours.", json!({}))
            .passage("b", 0, 0, 14, Some(json!({"default": unit(1, 1024)}))))
        .await;
    let (a, b) = (vid(&o, "a").get(), vid(&o, "b").get());
    db.ok(&B::new().node("/s/d", "statute_section", json!({})).vp(
        "d",
        "/s/d",
        "Rule on leave.",
        json!({}),
    ))
    .await;
    let mut settings = db.head().await.settings;
    settings.compaction.fanout = 2;
    db.c.commit_settings(settings.clone()).await.unwrap();
    assert_eq!(policy_rounds(&db, 1).await, vec![CompactionReason::Fanout]);
    let home = db.head().await.segments[0].clone();
    assert_eq!(home.level, 1);
    assert_eq!(home.rows.passages, 3);

    settings.compaction.max_segment_passages = 1;
    db.c.commit_settings(settings).await.unwrap();
    let o = db
        .ok(&B::new().node("/s/c", "statute_section", json!({})).vp(
            "c",
            "/s/c",
            "Rule on breaks.",
            json!({}),
        ))
        .await;
    let c = vid(&o, "c").get();
    db.ok(&added_many(&[(a, 0), (c, 2)])).await;
    let head = db.head().await;
    let carrier = head.segments.last().unwrap();
    assert_eq!(carrier.ids.added_vectors, Some([a, c]));
    assert!(!nearest(&db, 0).await.contains(&a));
    assert!(!nearest(&db, 2).await.contains(&c));

    let snap = policy_snapshot(&db).await;
    let p = select_compaction_plan(&head, &snap, TimestampUs::now()).unwrap();
    assert_eq!(p.reason, CompactionReason::Rehome, "{p:?}");
    assert_eq!(p.inputs, vec![home.id, carrier.id]);
    let stats = head.lexical_stats.clone();

    assert_eq!(
        policy_rounds(&db, 4).await,
        vec![CompactionReason::Rehome, CompactionReason::Rehome]
    );
    let head = db.head().await;
    assert_eq!(head.lexical_stats, stats);
    assert_eq!(head.segments.len(), 2, "the emptied carrier is dropped");
    assert!(head.segments.iter().all(|s| s.ids.added_vectors.is_none()));
    let rehomed = head.segments.iter().find(|s| s.rows.passages == 3).unwrap();
    assert_eq!(
        (rehomed.level, rehomed.tx_min, rehomed.tx_max),
        (home.level, home.tx_min, home.tx_max)
    );
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
    assert_eq!(nearest(&db, 0).await.first(), Some(&a));
    assert_eq!(nearest(&db, 1).await.first(), Some(&b));
    assert_eq!(nearest(&db, 2).await.first(), Some(&c));
    assert!(policy_rounds(&db, 0).await.is_empty());

    let rows = vector_rows(&db).await;
    let found = search_fingerprint(&db).await;
    execute_compaction(&db.c, &compact_all(&db.head().await).unwrap())
        .await
        .unwrap();
    assert_eq!(vector_rows(&db).await, rows);
    assert_eq!(search_fingerprint(&db).await, found);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rehome_after_erasure_does_not_resurrect_the_vector() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node("/s/a", "statute_section", json!({}))
            .vp("a", "/s/a", "Rule on wages.", json!({}))
            .node("/s/b", "statute_section", json!({}))
            .vp("b", "/s/b", "Rule on hours.", json!({})))
        .await;
    let (a, b) = (vid(&o, "a"), vid(&o, "b"));
    db.ok(&added_many(&[(a.get(), 0), (b.get(), 2)])).await;
    let head = db.head().await;
    let (home, carrier) = (head.segments[0].id, head.segments[1].id);
    db.c.commit_erase(
        &[(TargetType::Version, a.get())],
        "court order",
        false,
        &alice(),
    )
    .await
    .unwrap();

    let head = db.head().await;
    let plan = CompactionPlan {
        reason: CompactionReason::Rehome,
        inputs: vec![home, carrier],
        output_level: 0,
        planned_tx: head.tx,
        planned_at: TimestampUs::now(),
        detail: String::new(),
    };
    let out = execute_compaction(&db.c, &plan).await.unwrap();
    assert_eq!(out.removed, vec![home, carrier]);
    assert!(out.extra_outputs.is_empty(), "{out:?}");
    assert!(out.removed_content.text_rows >= 2, "{out:?}");
    assert!(!holds_vector_of(&db, a).await);
    assert!(holds_vector_of(&db, b).await);
    assert!(!nearest(&db, 0).await.contains(&a.get()));
    assert_eq!(nearest(&db, 2).await.first(), Some(&b.get()));
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");

    let reasons = policy_rounds(&db, 4).await;
    assert!(!reasons.contains(&CompactionReason::Rehome), "{reasons:?}");
    assert!(!holds_vector_of(&db, a).await);
    assert!(verify(&db.store, &VerifyCheck::ALL).await.unwrap().passed);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_policy_erases_then_rehomes_a_carrier() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node("/s/a", "statute_section", json!({}))
            .vp("a", "/s/a", "Rule on wages.", json!({}))
            .node("/s/b", "statute_section", json!({}))
            .vp("b", "/s/b", "Rule on hours.", json!({})))
        .await;
    let (a, b) = (vid(&o, "a"), vid(&o, "b"));
    db.ok(&added_many(&[(a.get(), 0), (b.get(), 2)])).await;
    db.c.commit_erase(
        &[(TargetType::Version, a.get())],
        "court order",
        false,
        &alice(),
    )
    .await
    .unwrap();
    let reasons = policy_rounds(&db, 6).await;
    assert_eq!(
        reasons.first(),
        Some(&CompactionReason::Erasure),
        "{reasons:?}"
    );
    assert_eq!(
        reasons
            .iter()
            .filter(|r| **r == CompactionReason::Rehome)
            .count(),
        1,
        "{reasons:?}"
    );
    assert!(db
        .head()
        .await
        .segments
        .iter()
        .all(|s| s.ids.added_vectors.is_none()));
    assert!(!holds_vector_of(&db, a).await);
    assert!(!nearest(&db, 0).await.contains(&a.get()));
    assert_eq!(nearest(&db, 2).await.first(), Some(&b.get()));
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn one_rehome_serves_every_home_of_a_carrier() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new().node("/s/a", "statute_section", json!({})).vp(
            "a",
            "/s/a",
            "Rule on wages.",
            json!({}),
        ))
        .await;
    let a = vid(&o, "a").get();
    let o = db
        .ok(&B::new().node("/s/c", "statute_section", json!({})).vp(
            "c",
            "/s/c",
            "Rule on breaks.",
            json!({}),
        ))
        .await;
    let c = vid(&o, "c").get();
    db.ok(&added_many(&[(a, 0), (c, 2)])).await;
    let head = db.head().await;
    let ids: Vec<_> = head.segments.iter().map(|s| s.id).collect();
    let snap = policy_snapshot(&db).await;
    let p = select_compaction_plan(&head, &snap, TimestampUs::now()).unwrap();
    assert_eq!(p.reason, CompactionReason::Rehome, "{p:?}");
    assert_eq!(p.inputs, vec![ids[0], ids[2]]);

    let out = execute_compaction(&db.c, &p).await.unwrap();
    assert_eq!(out.removed, ids);
    assert_eq!(out.extra_outputs.len(), 1, "{out:?}");
    let after = db.head().await;
    assert_eq!(after.lexical_stats, head.lexical_stats);
    assert_eq!(after.segments.len(), 2, "the emptied carrier is dropped");
    assert!(after.segments.iter().all(|s| s.ids.added_vectors.is_none()));
    assert_eq!(nearest(&db, 0).await.first(), Some(&a));
    assert_eq!(nearest(&db, 2).await.first(), Some(&c));
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
}
