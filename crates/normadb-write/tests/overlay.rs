//! Overlay evaluation (spec 03 §13): a built batch evaluated in memory as
//! if committed, with every check and trigger, writing nothing.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeMap;

use common::*;
use normadb_store::DatabaseStore;
use normadb_types::{ErrorCode, TargetType, FLAG_REVERIFY_NEEDED};
use normadb_write::build::{load_segment_data, CommitRequest, LoadScope, SegmentBuilder};
use normadb_write::commit::{
    estimate_ids, evaluate_overlay, evaluate_overlay_on, validate_database_state, OverlayBase,
};
use serde_json::{json, Value};

/// Every object in the store, by key, with its size.
async fn objects(store: &DatabaseStore) -> BTreeMap<String, u64> {
    store
        .client()
        .list_prefix("")
        .await
        .unwrap()
        .into_iter()
        .map(|m| (m.path, m.size))
        .collect()
}

/// Builds `b` on the head without committing it.
async fn build(db: &Db, b: &B) -> CommitRequest {
    let reservation = db.c.reserve_ids(estimate_ids(&b.0)).await.unwrap();
    let head = db.head().await;
    SegmentBuilder::new()
        .build_batch(
            &db.store,
            &b.0,
            head.tx,
            head.tx.checked_next().unwrap(),
            reservation,
            &alice(),
        )
        .await
        .unwrap()
}

fn verified(from: &str) -> Value {
    json!({"state": {"valid_from": from, "lifecycle": "verified", "tier": "machine"}})
}

#[tokio::test]
async fn an_overlay_that_breaks_an_invariant_is_rejected() {
    let db = db(KT).await;
    db.ok(&B::new()
        .node("/s/1", "section", json!({}))
        .version("old", "/s/1", "Old text.", verified("2000-01-01"))
        .approve("version", "old"))
        .await;
    let req = build(
        &db,
        &B::new()
            .version("new", "/s/1", "New text.", verified("2010-01-01"))
            .approve("version", "new")
            .node("/h/1", "holding", json!({}))
            .version("h", "/h/1", "A claim.", json!({})),
    )
    .await;
    let (head, sha) = db.store.read_head(None).await.unwrap();
    let before = objects(&db.store).await;
    let e = evaluate_overlay(&db.store, &head, sha, &req)
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvariantViolation);
    let rules: Vec<_> = e
        .details()
        .iter()
        .filter_map(|d| d.rule.as_deref())
        .collect();
    assert!(rules.contains(&"K9") && rules.contains(&"K12"), "{e:?}");
    assert_eq!(objects(&db.store).await, before, "nothing is written");

    let c = db.c.commit_request(req.clone()).await.unwrap_err();
    assert_eq!(c.details(), e.details());

    let wrong = normadb_types::Sha256::digest(b"not the head");
    assert!(evaluate_overlay(&db.store, &head, wrong, &req)
        .await
        .is_err());
}

fn span(r: &str, start: usize, len: usize) -> Value {
    json!({"version": {"ref": r}, "byte_start": start, "byte_len": len})
}

#[tokio::test]
async fn an_overlay_fires_triggers_in_memory() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node("/us/x/1", "statute_section", json!({}))
            .node("/us/x/2", "statute_section", json!({}))
            .node("/j/1", "judgment", json!({"decision_date": "1990-01-01"}))
            .node("/j/1/h", "holding", json!({}))
            .version("s1", "/us/x/1", "Section 1. Original text.", json!({}))
            .version("s2", "/us/x/2", "Section 2 amends section 1.", json!({}))
            .version("j1", "/j/1", "Judgment one text.", json!({}))
            .version("h1", "/j/1/h", "Holding one.", json!({"evidence": [span("j1", 0, 8)]}))
            .edge("i1", "interprets", "/j/1/h", "/us/x/1",
                  json!({"evidence": span("h1", 0, 7), "state": {"valid_from": "1990-01-01", "tier": "machine"}}))
            .edge("a", "amends", "/us/x/2", "/us/x/1",
                  json!({"evidence": span("s2", 0, 9), "state": {"valid_from": "2001-01-01", "tier": "machine"}})))
        .await;
    let amends = o.assigned.edges["a"].get();
    let interprets = o.assigned.edges["i1"];
    for who in [bob(), carol()] {
        db.reviews(&who, &[(TargetType::Edge, amends, "approve", None)], false)
            .await
            .unwrap();
    }
    let req = build(
        &db,
        &B::new().change("edge", amends, json!({"lifecycle": "verified"})),
    )
    .await;
    let (head, sha) = db.store.read_head(None).await.unwrap();
    let before = objects(&db.store).await;
    let ov = evaluate_overlay(&db.store, &head, sha, &req).await.unwrap();
    assert_eq!(objects(&db.store).await, before, "nothing is written");

    assert_eq!(ov.tx, head.tx.checked_next().unwrap());
    assert_eq!(ov.triggered, 1);
    assert!(ov.rebuilt_main.is_none());
    let (trig_id, trig_rows, trig_sidecars) =
        ov.trigger_segment_data.clone().expect("trigger segment");
    assert_eq!(trig_rows.edge_state.len(), 1);
    assert_eq!(trig_rows.edge_state[0].edge_id, interprets);
    assert!(trig_rows.edge_state[0].flags.contains(FLAG_REVERIFY_NEEDED));
    assert!(
        !ov.patches.is_empty(),
        "the older segment's edges are superseded"
    );
    let base = OverlayBase::load(&db.store, &head, sha).await.unwrap();
    for _ in 0..2 {
        let again = evaluate_overlay_on(&db.store, &base, &req).await.unwrap();
        assert_eq!(format!("{again:?}"), format!("{ov:?}"));
    }

    let out = db.c.commit_request(req).await.unwrap();
    assert_eq!(out.tx, ov.tx);
    assert_eq!(out.triggered, ov.triggered);
    assert_eq!(out.segments, [ov.main_segment.id, trig_id]);
    let head = db.head().await;
    assert_eq!(head.lexical_stats, ov.lexical_stats);
    let committed = head.segment(trig_id).unwrap();
    let rows = load_segment_data(&db.store, committed, LoadScope::All)
        .await
        .unwrap();
    assert_eq!(rows, trig_rows);
    for f in &committed.index {
        assert_eq!(
            Some(f.sha256),
            trig_sidecars.hashes().get(&f.name).copied(),
            "sidecar {}",
            f.name
        );
    }
    for (seg, bytes) in &ov.patches {
        let p = head.segment(*seg).unwrap().patch.as_ref().unwrap();
        let stored = db.store.client().get(&p.path).await.unwrap();
        assert_eq!(&stored[..], &bytes[..], "patch of segment {seg}");
    }
    for seg in &ov.cleared_patches {
        assert!(head.segment(*seg).unwrap().patch.is_none());
    }
    let loaded = db.loaded(&head).await;
    assert!(loaded
        .edge_state(interprets)
        .unwrap()
        .flags
        .contains(FLAG_REVERIFY_NEEDED));
    let errors = validate_database_state(&db.store, &head, &db.pack, &loaded)
        .await
        .unwrap();
    assert!(errors.is_empty(), "{errors:?}");
}
