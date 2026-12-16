//! Kernel invariants K1–K12 (spec 01 §12), each provoked through the
//! builder where it can be and by tampering with a built segment where the
//! builder already refuses the input.

mod common;

use common::*;
use normadb_canonical::{NodeRow, NodeStateRow};
use normadb_types::{ErrorCode, NodeId, Tx};
use normadb_write::build::SegmentData;
use serde_json::json;

const IV: ErrorCode = ErrorCode::InvariantViolation;

async fn base() -> (Db, normadb_write::commit::CommitOutcome) {
    let db = db(KT).await;
    let o = db
        .ok(&B::new()
            .node("/s/1", "section", json!({}))
            .node("/s/2", "section", json!({}))
            .version("v1", "/s/1", "Section one.", json!({}))
            .version("v2", "/s/2", "Section two.", json!({})))
        .await;
    (db, o)
}

fn fresh(uri: &str) -> B {
    B::new()
        .node(uri, "section", json!({}))
        .version("n", uri, "New text.", json!({}))
}

#[tokio::test]
async fn k1_uri_already_taken() {
    let (db, _) = base().await;
    let req = db
        .tampered(&fresh("/s/new"), |d: &mut SegmentData| {
            d.nodes[0].uri = "/s/1".into();
        })
        .await;
    assert_rule(db.c.commit_request(req).await, IV, "K1");
}

#[tokio::test]
async fn k1_invalid_uri() {
    let (db, _) = base().await;
    let req = db
        .tampered(&fresh("/s/new"), |d| d.nodes[0].uri = "not a uri".into())
        .await;
    assert_rule(db.c.commit_request(req).await, IV, "K1");
}

#[tokio::test]
async fn k2_reference_to_unknown_item() {
    let (db, _) = base().await;
    let req = db
        .tampered(&fresh("/s/new"), |d| {
            let mut s = d.version_state[0].clone();
            s.version_id = normadb_types::VersionId::new(999_999).unwrap();
            d.version_state.push(s);
        })
        .await;
    assert_rule(db.c.commit_request(req).await, IV, "K2");
}

#[tokio::test]
async fn k2_id_outside_reservation() {
    let (db, _) = base().await;
    let head = db.head().await;
    let req = db
        .tampered(&fresh("/s/new"), |d| {
            d.nodes[0].node_id = NodeId::new(head.next.node_id + 10_000).unwrap();
            d.versions[0].node_id = d.nodes[0].node_id;
        })
        .await;
    assert_rule(db.c.commit_request(req).await, IV, "K2");
}

#[tokio::test]
async fn k3_committed_rows_are_immutable() {
    let (db, o) = base().await;
    let snap = db.snap().await;
    let existing = snap.resolve_uri("/s/1").unwrap();
    let _ = o;
    let req = db
        .tampered(&fresh("/s/new"), |d| {
            d.nodes.push(NodeRow {
                node_id: existing,
                uri: "/s/rewritten".into(),
                ..d.nodes[0].clone()
            });
        })
        .await;
    assert_rule(db.c.commit_request(req).await, IV, "K3");
}

#[tokio::test]
async fn k4_text_hash_must_match() {
    let (db, _) = base().await;
    let req = db
        .tampered(&fresh("/s/new"), |d| {
            d.versions[0].text_sha256 = normadb_types::Sha256::digest(b"x");
        })
        .await;
    assert_rule(db.c.commit_request(req).await, IV, "K4");
}

#[tokio::test]
async fn k4_evidence_span_out_of_bounds() {
    let (db, o) = base().await;
    let v1 = o.assigned.versions["v1"].get();
    let b = B::new().node("/h/1", "holding", json!({})).version(
        "h",
        "/h/1",
        "Holding.",
        json!({
            "evidence": [{"version": {"id": v1}, "byte_start": 0, "byte_len": 7}]
        }),
    );
    let req = db
        .tampered(&b, |d| {
            d.versions[0].evidence[0] =
                normadb_types::Span::new(normadb_types::VersionId::new(v1).unwrap(), 5, 10_000);
        })
        .await;
    assert_rule(db.c.commit_request(req).await, IV, "K4");
}

#[tokio::test]
async fn k5_empty_valid_interval() {
    let (db, o) = base().await;
    let v1 = o.assigned.versions["v1"].get();
    let b = B::new().change("version", v1, json!({"flags_set": ["disputed"]}));
    let req = db
        .tampered(&b, |d| {
            d.version_state[0].valid_to = d.version_state[0].valid_from;
        })
        .await;
    assert_rule(db.c.commit_request(req).await, IV, "K5");
}

#[tokio::test]
async fn k6_rows_carry_the_committing_tx() {
    let (db, o) = base().await;
    let v1 = o.assigned.versions["v1"].get();
    let b = B::new().change("version", v1, json!({"flags_set": ["disputed"]}));
    let req = db.tampered(&b, |d| d.version_state[0].tx = Tx::MIN).await;
    assert_rule(db.c.commit_request(req).await, IV, "K6");
}

#[tokio::test]
async fn k7_verification_needs_reviews() {
    let (db, _) = base().await;
    let b = B::new().node("/r/1", "rule", json!({})).version(
        "r",
        "/r/1",
        "Rule.",
        json!({"state": {"valid_from": "2000-01-01", "lifecycle": "verified", "tier": "machine"}}),
    );
    assert_rule(db.commit(&b).await, ErrorCode::ReviewRequired, "K7");
    db.ok(&b.clone().approve("version", "r")).await;
}

#[tokio::test]
async fn k7_illegal_lifecycle_transition() {
    let (db, o) = base().await;
    let v1 = o.assigned.versions["v1"].get();
    let e = assert_rule(
        db.commit(&B::new().change("version", v1, json!({"lifecycle": "retracted"})))
            .await,
        IV,
        "K7",
    );
    assert!(e.details()[0].message.contains("cannot change"));
    db.ok(&B::new().change("version", v1, json!({"lifecycle": "rejected"})))
        .await;
    assert_rule(
        db.commit(
            &B::new()
                .change("version", v1, json!({"lifecycle": "verified"}))
                .approve_id("version", v1),
        )
        .await,
        IV,
        "K7",
    );
}

#[tokio::test]
async fn k8_unknown_tier() {
    let (db, o) = base().await;
    let v1 = o.assigned.versions["v1"].get();
    let b = B::new().change("version", v1, json!({"flags_set": ["disputed"]}));
    let req = db
        .tampered(&b, |d| d.version_state[0].tier = "bogus".into())
        .await;
    assert_rule(db.c.commit_request(req).await, IV, "K8");
}

#[tokio::test]
async fn k8_edge_endpoint_kind() {
    let (db, _) = base().await;
    let b = B::new()
        .node("/c/1", "case", json!({"date": "2001-01-01"}))
        .version("c", "/c/1", "Case.", json!({}))
        .edge("e", "implements", "/c/1", "/s/1", json!({}));
    let err = db.commit(&b).await.unwrap_err();
    assert!(
        err.details()
            .iter()
            .any(|d| d.rule.as_deref() == Some("K8"))
            || err.code() == ErrorCode::InvalidRequest,
        "{err:?}"
    );
}

#[tokio::test]
async fn k8_text_requirement() {
    let (db, _) = base().await;
    let b = B::new().node("/g/1", "group", json!({})).version(
        "g",
        "/g/1",
        "Groups have no text.",
        json!({}),
    );
    let err = db.commit(&b).await.unwrap_err();
    assert!(
        matches!(
            err.code(),
            ErrorCode::InvariantViolation | ErrorCode::InvalidRequest
        ),
        "{err:?}"
    );
}

fn verified(from: &str, to: Option<&str>) -> serde_json::Value {
    match to {
        Some(t) => {
            json!({"state": {"valid_from": from, "valid_to": t, "lifecycle": "verified", "tier": "machine"}})
        }
        None => json!({"state": {"valid_from": from, "lifecycle": "verified", "tier": "machine"}}),
    }
}

#[tokio::test]
async fn k9_overlapping_verified_versions_are_rejected() {
    let db = db(KT).await;
    let o = db
        .ok(&B::new()
            .node("/s/1", "section", json!({}))
            .version("old", "/s/1", "Old text.", verified("2000-01-01", None))
            .approve("version", "old"))
        .await;
    let _ = o;
    let b = B::new()
        .version("new", "/s/1", "New text.", verified("2010-01-01", None))
        .approve("version", "new");
    let e = assert_rule(db.commit(&b).await, IV, "K9");
    assert!(e.details().iter().any(|d| d.message.contains("overlaps")));
}

#[tokio::test]
async fn k9_amendment_in_one_commit_is_accepted() {
    let db = db(KT).await;
    let o = db
        .ok(&B::new()
            .node("/s/1", "section", json!({}))
            .version("old", "/s/1", "Old text.", verified("2000-01-01", None))
            .approve("version", "old"))
        .await;
    let old = o.assigned.versions["old"].get();
    let b = B::new()
        .change("version", old, json!({"valid_to": "2010-01-01"}))
        .version("new", "/s/1", "New text.", verified("2010-01-01", None))
        .approve("version", "new");
    db.ok(&b).await;
    let snap = db.snap().await;
    let s = snap
        .version_state(normadb_types::VersionId::new(old).unwrap())
        .unwrap();
    assert_eq!(s.valid_to.to_string(), "2010-01-01");
}

#[tokio::test]
async fn k9_does_not_apply_to_overlapping_kinds() {
    let db = db(KT).await;
    db.ok(&B::new()
        .node("/c/1", "case", json!({"date": "2001-01-01"}))
        .version("a", "/c/1", "Case text.", verified("2000-01-01", None))
        .approve("version", "a"))
        .await;
    db.ok(&B::new()
        .version(
            "b",
            "/c/1",
            "Case text again.",
            verified("2005-01-01", None),
        )
        .approve("version", "b"))
        .await;
}

#[tokio::test]
async fn k10_vectors_must_be_unit_norm() {
    let (db, _) = base().await;
    let b = B::new()
        .node("/s/v", "section", json!({}))
        .version("v", "/s/v", "Vector text.", json!({}))
        .passage(
            json!({"version": {"ref": "v"}, "seq": 0, "byte_start": 0, "byte_len": 6,
                        "vectors": {"default": unit(0, 8)}}),
        );
    let req = db
        .tampered(&b, |d| {
            for r in d.vectors.get_mut("default").unwrap() {
                for x in &mut r.vector {
                    *x *= 3.0;
                }
            }
        })
        .await;
    assert_rule(db.c.commit_request(req).await, IV, "K10");
}

#[tokio::test]
async fn k11_redirect_cycle() {
    let (db, _) = base().await;
    db.ok(&B::new().redirect("/s/1", Some("/s/2"))).await;
    let snap = db.snap().await;
    let s1 = snap.resolve_uri("/s/1").unwrap();
    let s2 = snap.resolve_uri("/s/2").unwrap();
    let req = db
        .tampered(&fresh("/s/other"), |d| {
            d.node_state.push(NodeStateRow {
                node_id: s2,
                tx: d.nodes[0].created_tx,
                redirect_to: Some(s1),
                batch_id: d.version_state[0].batch_id.clone(),
            });
        })
        .await;
    assert_rule(db.c.commit_request(req).await, IV, "K11");
}

#[tokio::test]
async fn k12_claims_need_evidence() {
    let (db, o) = base().await;
    let b = B::new()
        .node("/h/1", "holding", json!({}))
        .version("h", "/h/1", "A claim.", json!({}));
    assert_rule(db.commit(&b).await, IV, "K12");
    let v1 = o.assigned.versions["v1"].get();
    let b = B::new().node("/h/1", "holding", json!({})).version(
        "h",
        "/h/1",
        "A claim.",
        json!({
            "evidence": [{"version": {"id": v1}, "byte_start": 0, "byte_len": 7}]
        }),
    );
    db.ok(&b).await;
}

#[tokio::test]
async fn every_violation_is_reported() {
    let (db, o) = base().await;
    let v1 = o.assigned.versions["v1"].get();
    let b = B::new()
        .change("version", v1, json!({"flags_set": ["disputed"]}))
        .node("/h/1", "holding", json!({}))
        .version("h", "/h/1", "A claim.", json!({}));
    let req = db
        .tampered(&b, |d| {
            for s in &mut d.version_state {
                s.tx = Tx::MIN;
            }
        })
        .await;
    let err = db.c.commit_request(req).await.unwrap_err();
    let rules: std::collections::BTreeSet<_> = err
        .details()
        .iter()
        .filter_map(|d| d.rule.clone())
        .collect();
    assert!(rules.contains("K6") && rules.contains("K12"), "{err:?}");
}
