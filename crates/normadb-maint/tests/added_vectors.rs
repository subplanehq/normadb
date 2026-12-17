//! Vectors added to passages of older segments (spec 02 §5.8): queries
//! serve them from the carrier segment, verify accepts it, compaction
//! merges or rehomes each vector into the passage's segment without changing
//! search results, and erasure removes it from the carrier.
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
    assert_eq!(nearest(&db, 0).await.first(), Some(&a));
    assert_eq!(nearest(&db, 1).await.first(), Some(&b));
    let before = (nearest(&db, 0).await, nearest(&db, 1).await);

    let out = execute_compaction(&db.c, &compact_all(&head).unwrap())
        .await
        .unwrap();
    let after = db.head().await;
    assert_eq!(after.tx, out.tx);
    assert_eq!(after.segments.len(), 1);
    assert_eq!(after.segments[0].ids.added_vectors, None);
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
    assert_eq!((nearest(&db, 0).await, nearest(&db, 1).await), before);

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
    assert_eq!(nearest(&db, 0).await.first(), Some(&a));
    assert_eq!(nearest(&db, 2).await.first(), Some(&c));
    let before = search_fingerprint(&db).await;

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
    assert_eq!(found, before);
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

fn pack_with_space(name: &str, dim: u32) -> normadb_pack::DomainPack {
    let text = format!(
        "{LEGAL}\n[[vector_space]]\nname = \"{name}\"\ndim = {dim}\nmetric = \"cosine\"\nclip = \"auto\"\n"
    );
    normadb_pack::DomainPack::parse(&text).unwrap()
}

fn added_in(version: u64, space: &str, vector: &[f32]) -> B {
    let mut b = B::new();
    b.0.vectors.push(
        serde_json::from_value(json!({
            "version": version, "seq": 0, "space": space, "vector": vector
        }))
        .unwrap(),
    );
    b
}

async fn nearest_in(
    db: &Db,
    space: &str,
    axis: usize,
    dim: usize,
) -> normadb_types::Result<Vec<u64>> {
    let q: normadb_query::QueryRequest = serde_json::from_value(json!({
        "query": {"vectors": {space: unit(axis, dim)}},
        "lifecycle": any_life(), "closure": null,
        "retrieval": {"top_k": 5, "vector_mode": "exact", "collapse_variants": false}
    }))
    .unwrap();
    let r = fresh_engine(db).query(&reader(&[]), &q).await?;
    Ok(r.pack
        .items
        .iter()
        .map(|i| i.version.version_id.get())
        .collect())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_vector_added_on_a_new_space_is_searchable_before_compaction() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node("/s/a", "statute_section", json!({}))
            .vp("a", "/s/a", "Rule on wages.", json!({}))
            .node("/s/b", "statute_section", json!({}))
            .vp("b", "/s/b", "Rule on hours.", json!({})))
        .await;
    let a = vid(&o, "a").get();
    let b = vid(&o, "b").get();
    let next = pack_with_space("alt", 8);
    normadb_maint::apply_pack_change(&db.c, &next)
        .await
        .unwrap();
    db.ok(&added_in(a, "alt", &unit(0, 8))).await;
    let found = nearest_in(&db, "alt", 0, 8).await.unwrap();
    assert_eq!(found.first(), Some(&a), "{found:?}");
    assert!(!nearest_in(&db, "alt", 1, 8).await.unwrap().contains(&b));
}

async fn items_in(
    db: &Db,
    who: &normadb_types::Identity,
    space: &str,
    axis: usize,
    dim: usize,
) -> normadb_types::Result<serde_json::Value> {
    let q: normadb_query::QueryRequest = serde_json::from_value(json!({
        "query": {"vectors": {space: unit(axis, dim)}},
        "lifecycle": any_life(), "closure": null,
        "retrieval": {"top_k": 5, "vector_mode": "exact", "collapse_variants": false}
    }))
    .unwrap();
    let r = fresh_engine(db).query(who, &q).await?;
    Ok(serde_json::to_value(&r.pack.items).unwrap())
}

fn added_many_in(rows: &[(u64, usize)], space: &str, dim: usize) -> B {
    let mut b = B::new();
    for &(version, axis) in rows {
        b.0.vectors.push(
            serde_json::from_value(json!({
                "version": version, "seq": 0, "space": space, "vector": unit(axis, dim)
            }))
            .unwrap(),
        );
    }
    b
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_space_serves_added_vectors_with_compaction_equivalence() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node("/s/a", "statute_section", json!({}))
            .vp("a", "/s/a", "Rule on wages.", json!({}))
            .node("/s/b", "statute_section", json!({}))
            .vp("b", "/s/b", "Rule on hours.", json!({})))
        .await;
    let (a, b) = (vid(&o, "a").get(), vid(&o, "b").get());
    let next = pack_with_space("alt", 8);
    let epoch = db.head().await.layout_epoch;
    normadb_maint::apply_pack_change(&db.c, &next)
        .await
        .unwrap();
    assert_eq!(db.head().await.layout_epoch, epoch);
    assert!(nearest_in(&db, "alt", 0, 8).await.unwrap().is_empty());
    db.ok(&added_many_in(&[(a, 0), (b, 1)], "alt", 8)).await;
    let who = reader(&[]);
    let before_0 = items_in(&db, &who, "alt", 0, 8).await.unwrap();
    let before_1 = items_in(&db, &who, "alt", 1, 8).await.unwrap();
    let ids = |items: &serde_json::Value| -> Vec<u64> {
        items
            .as_array()
            .unwrap()
            .iter()
            .map(|i| i["version"]["version_id"].as_u64().unwrap())
            .collect()
    };
    assert_eq!(ids(&before_0).first(), Some(&a));
    assert_eq!(ids(&before_1).first(), Some(&b));
    execute_compaction(&db.c, &compact_all(&db.head().await).unwrap())
        .await
        .unwrap();
    assert_eq!(items_in(&db, &who, "alt", 0, 8).await.unwrap(), before_0);
    assert_eq!(items_in(&db, &who, "alt", 1, 8).await.unwrap(), before_1);
}

#[tokio::test(flavor = "multi_thread")]
async fn added_vectors_honor_acl_and_erasure_before_compaction() {
    let db = db(LEGAL).await;
    let text = "Rule on wages.";
    let o = db
        .ok(&B::new()
            .node("/s/a", "statute_section", json!({}))
            .version(
                "a",
                "/s/a",
                text,
                json!({"state": {"valid_from": "2000-01-01", "tier": "machine",
                        "acl": {"allow": ["court:sealed"]}}}),
            )
            .passage("a", 0, 0, text.len(), None)
            .node("/s/b", "statute_section", json!({}))
            .vp("b", "/s/b", "Rule on hours.", json!({})))
        .await;
    let (a, b) = (vid(&o, "a").get(), vid(&o, "b").get());
    db.ok(&added_many(&[(a, 0), (b, 0)])).await;
    let open = reader(&[]);
    let sealed = reader(&["court:sealed"]);
    let open_before = items_in(&db, &open, "default", 0, 1024).await.unwrap();
    let sealed_before = items_in(&db, &sealed, "default", 0, 1024).await.unwrap();
    assert!(!open_before
        .to_string()
        .contains(&format!("\"version_id\":{a}")));
    assert!(open_before
        .to_string()
        .contains(&format!("\"version_id\":{b}")));
    assert!(sealed_before
        .to_string()
        .contains(&format!("\"version_id\":{a}")));
    execute_compaction(&db.c, &compact_all(&db.head().await).unwrap())
        .await
        .unwrap();
    assert_eq!(
        items_in(&db, &open, "default", 0, 1024).await.unwrap(),
        open_before
    );
    assert_eq!(
        items_in(&db, &sealed, "default", 0, 1024).await.unwrap(),
        sealed_before
    );

    db.c.commit_erase(&[(TargetType::Version, a)], "court order", false, &alice())
        .await
        .unwrap();
    let erased = items_in(&db, &sealed, "default", 0, 1024).await.unwrap();
    assert!(
        !erased.to_string().contains(&format!("\"version_id\":{a}")),
        "{erased}"
    );
    assert!(erased.to_string().contains(&format!("\"version_id\":{b}")));
    execute_compaction(&db.c, &compact_all(&db.head().await).unwrap())
        .await
        .unwrap();
    assert_eq!(
        items_in(&db, &sealed, "default", 0, 1024).await.unwrap(),
        erased
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_vector_added_through_the_wal_is_searchable_before_compaction() {
    use normadb_write::commit::GroupOp;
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
    let next = pack_with_space("alt", 8);
    normadb_maint::apply_pack_change(&db.c, &next)
        .await
        .unwrap();
    db.c.commit_wal_batch(GroupOp::new(added_in(a, "alt", &unit(3, 8)).0, alice()))
        .await
        .unwrap();
    let head = db.head().await;
    assert!(head.wal.iter().any(|w| w.ids.added_vectors == Some([a, a])));
    let who = reader(&[]);
    let before = items_in(&db, &who, "alt", 3, 8).await.unwrap();
    assert!(
        before.to_string().contains(&format!("\"version_id\":{a}")),
        "{before}"
    );
    execute_compaction(&db.c, &compact_all(&db.head().await).unwrap())
        .await
        .unwrap();
    assert_eq!(items_in(&db, &who, "alt", 3, 8).await.unwrap(), before);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mixed_carrier_segment_serves_its_own_and_added_vectors() {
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
    let mut mixed = B::new()
        .node("/s/c", "statute_section", json!({}))
        .version("c", "/s/c", "Rule on leave.", json!({}))
        .passage("c", 0, 0, 14, None);
    mixed.0.vectors.push(
        serde_json::from_value(json!({
            "version": a, "seq": 0, "space": "default", "vector": unit(0, 1024)
        }))
        .unwrap(),
    );
    let o = db.ok(&mixed).await;
    let c = vid(&o, "c").get();
    db.ok(&added(c, 1)).await;
    assert_eq!(nearest(&db, 0).await.first(), Some(&a));
    assert_eq!(nearest(&db, 1).await.first(), Some(&c));
    let who = reader(&[]);
    let before_0 = items_in(&db, &who, "default", 0, 1024).await.unwrap();
    let before_1 = items_in(&db, &who, "default", 1, 1024).await.unwrap();
    execute_compaction(&db.c, &compact_all(&db.head().await).unwrap())
        .await
        .unwrap();
    assert_eq!(
        items_in(&db, &who, "default", 0, 1024).await.unwrap(),
        before_0
    );
    assert_eq!(
        items_in(&db, &who, "default", 1, 1024).await.unwrap(),
        before_1
    );
}

fn added_seq(version: u64, seq: u32, axis: usize) -> B {
    let mut b = B::new();
    b.0.vectors.push(
        serde_json::from_value(json!({
            "version": version, "seq": seq, "space": "default", "vector": unit(axis, 1024)
        }))
        .unwrap(),
    );
    b
}

#[tokio::test(flavor = "multi_thread")]
async fn an_added_vector_maps_to_the_right_passage_of_a_version() {
    let db = db(LEGAL).await;
    let text = "Rule on wages. Rule on hours.";
    let o = db
        .ok(&B::new()
            .node("/s/a", "statute_section", json!({}))
            .version("a", "/s/a", text, json!({}))
            .passage("a", 0, 0, 14, None)
            .passage("a", 1, 15, 14, None))
        .await;
    let a = vid(&o, "a").get();
    db.ok(&added_seq(a, 1, 0)).await;
    let who = reader(&[]);
    let before = items_in(&db, &who, "default", 0, 1024).await.unwrap();
    let first = &before.as_array().unwrap()[0];
    assert_eq!(first["version"]["version_id"], json!(a));
    assert_eq!(first["passages"].as_array().unwrap().len(), 1);
    assert_eq!(first["passages"][0]["seq"], json!(1));
    assert_eq!(first["passages"][0]["text"], json!("Rule on hours."));
    execute_compaction(&db.c, &compact_all(&db.head().await).unwrap())
        .await
        .unwrap();
    assert_eq!(
        items_in(&db, &who, "default", 0, 1024).await.unwrap(),
        before
    );
}
