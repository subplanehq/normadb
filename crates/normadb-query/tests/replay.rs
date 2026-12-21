//! Audit replay (exact and reconstructed) and read overlays.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::sync::Arc;

use common::*;
use normadb_query::{
    decode_token, result_sha256, QueryEngine, QueryRequest, ReplayLevel, ReplayRequest,
    RECONSTRUCTION_MAX_ENTRIES,
};
use normadb_store::{layout, DatabaseStore};
use normadb_types::{ErrorCode, Sha256};
use normadb_write::build::staging::save_built;
use normadb_write::build::SegmentBuilder;
use normadb_write::commit::estimate_ids;
use serde_json::{json, Value};

const S1: &str = "/us/ny/lab/s1";
const S2: &str = "/us/ny/lab/s2";
const S3: &str = "/us/ny/lab/s3";

fn req(v: Value) -> QueryRequest {
    serde_json::from_value(v).unwrap()
}

fn replay_req(request: &QueryRequest, token: &str, expect: Option<Sha256>) -> ReplayRequest {
    ReplayRequest {
        request: request.clone(),
        token: token.to_owned(),
        labels: None,
        expect_result_sha256: expect,
    }
}

async fn base(db: &Db) -> normadb_write::commit::CommitOutcome {
    db.ok(&B::new()
        .node(S1, "statute_section", json!({}))
        .node(S2, "statute_section", json!({}))
        .vp("a", S1, "Minimum wage for hospitality workers.", json!({}))
        .vp(
            "b",
            S2,
            "Minimum wage, sealed annex.",
            json!({"state": {"valid_from": "2000-01-01", "tier": "machine", "acl": {"allow": ["court:sealed"]}}}),
        ))
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn pack_hash_and_token_are_well_formed() {
    let db = db(LEGAL).await;
    base(&db).await;
    let r = db
        .query(json!({"query": {"text": "minimum wage"}, "lifecycle": any_life(), "explain": true}))
        .await;
    let p = &r.pack;
    assert_eq!(p.normadb, "0.1");
    assert_eq!(p.replay.level, ReplayLevel::Exact);
    assert_eq!(result_sha256(p).unwrap(), p.result_sha256);
    let mut v = serde_json::to_value(p).unwrap();
    v.as_object_mut().unwrap().remove("result_sha256");
    assert_eq!(normadb_types::jcs::jcs_sha256(&v).unwrap(), p.result_sha256);
    assert_eq!(
        r.canonical.to_jcs_bytes(),
        normadb_types::jcs::to_jcs_bytes(p).unwrap()
    );
    let t = decode_token(&p.replay.token).unwrap();
    assert_eq!(t.tx, p.context.tx);
    assert_eq!(t.db_id, p.context.db_id);
    assert_eq!(t.manifest_sha256, p.context.manifest_sha256);
    assert_eq!(t.request_sha256, p.request_sha256);
    assert_eq!(t.labels_sha256, p.context.labels_sha256);
    assert!(
        !p.replay.token.contains('=')
            && !p.replay.token.contains('+')
            && !p.replay.token.contains('/')
    );
    let raw = normadb_query::encode_token(&t).unwrap();
    assert_eq!(raw, p.replay.token);
    let r2 = db
        .query(json!({"query": {"text": "minimum wage"}, "lifecycle": any_life()}))
        .await;
    assert_eq!(r2.pack, r.pack);
    assert!(r2.explain.is_none());
    let r3 = db
        .query_as(
            &reader(&["court:sealed"]),
            json!({"query": {"text": "minimum wage"}, "lifecycle": any_life()}),
        )
        .await
        .unwrap();
    assert_eq!(r3.pack.request_sha256, r.pack.request_sha256);
    assert_ne!(r3.pack.result_sha256, r.pack.result_sha256);
    let r4 = db
        .query(json!({"query": {"text": "minimum wage"}, "lifecycle": any_life(),
                      "retrieval": {"top_k": 10}, "closure": "default", "budget": {"max_bytes": 24000},
                      "tx": r.pack.context.tx.get(), "as_of": "2024-06-01"}))
        .await;
    assert_eq!(r4.pack.request_sha256, r.pack.request_sha256);
    assert_eq!(r4.pack.result_sha256, r.pack.result_sha256);
    let s = serde_json::to_string(p).unwrap();
    for k in ["\"vord\"", "\"pord\"", "\"seg\"", "\"ordinal\""] {
        assert!(!s.contains(k), "{k} leaked");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn exact_replay_matches_after_later_commits() {
    let db = db(LEGAL).await;
    let o = base(&db).await;
    let q = req(json!({"query": {"text": "minimum wage"}, "lifecycle": any_life()}));
    let first = db.engine.query(&reader(&[]), &q).await.unwrap().pack;
    db.ok(&B::new().change(
        "version",
        vid(&o, "a").get(),
        json!({"valid_to": "2001-01-01"}),
    ))
    .await;
    db.ok(&B::new().node(S3, "statute_section", json!({})).vp(
        "c",
        S3,
        "Minimum wage for apprentices.",
        json!({}),
    ))
    .await;
    let now = db.engine.query(&reader(&[]), &q).await.unwrap().pack;
    assert_ne!(now.result_sha256, first.result_sha256);
    let rr = replay_req(&q, &first.replay.token, Some(first.result_sha256));
    let rep = db.engine.replay(&reader(&[]), &rr).await.unwrap();
    assert_eq!(rep.matches, Some(true));
    assert_eq!(rep.pack, first);
    assert_eq!(rep.pack.replay.level, ReplayLevel::Exact);
    let rr = replay_req(&q, &first.replay.token, Some(now.result_sha256));
    assert_eq!(
        db.engine.replay(&reader(&[]), &rr).await.unwrap().matches,
        Some(false)
    );
    let other = req(json!({"query": {"text": "apprentices"}, "lifecycle": any_life()}));
    let e = db
        .engine
        .replay(&reader(&[]), &replay_req(&other, &first.replay.token, None))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
    let e = db
        .engine
        .replay(
            &reader(&["court:sealed"]),
            &replay_req(&q, &first.replay.token, None),
        )
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Forbidden);
    let e = db
        .engine
        .replay(&reader(&[]), &replay_req(&q, "!!!", None))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
}

#[tokio::test(flavor = "multi_thread")]
async fn audit_replay_with_supplied_labels() {
    let db = db(LEGAL).await;
    base(&db).await;
    let q = req(json!({"query": {"text": "minimum wage"}, "lifecycle": any_life()}));
    let sealed_reader = reader(&["court:sealed"]);
    let orig = db.engine.query(&sealed_reader, &q).await.unwrap().pack;
    assert_eq!(orig.items.len(), 2);
    let mut rr = replay_req(&q, &orig.replay.token, Some(orig.result_sha256));
    rr.labels = Some(vec!["court:sealed".into()]);
    let rep = db.engine.replay(&auditor(), &rr).await.unwrap();
    assert_eq!(rep.matches, Some(true));
    let e = db.engine.replay(&reader(&[]), &rr).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Forbidden);
    let mut q2 = q.clone();
    q2.labels = Some(vec!["court:sealed".into()]);
    let e = db.engine.query(&auditor(), &q2).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Forbidden);
}

#[tokio::test(flavor = "multi_thread")]
async fn reconstructed_replay_when_the_manifest_is_gone() {
    let db = db(LEGAL).await;
    let o = base(&db).await;
    let q = req(
        json!({"query": {"text": "minimum wage"}, "lifecycle": any_life(), "as_of": "2010-01-01"}),
    );
    let first = db.engine.query(&reader(&[]), &q).await.unwrap().pack;
    let tx1 = first.context.tx;
    assert_eq!(uris_of(&first), vec![S1]);
    db.ok(&B::new().change(
        "version",
        vid(&o, "a").get(),
        json!({"valid_to": "2005-01-01"}),
    ))
    .await;
    db.ok(&B::new().node(S3, "statute_section", json!({})).vp(
        "c",
        S3,
        "Minimum wage for apprentices.",
        json!({}),
    ))
    .await;
    db.store
        .client()
        .delete(&layout::manifest_path(tx1))
        .await
        .unwrap();
    let store = Arc::new(DatabaseStore::new(db.store.client().clone()));
    let engine = QueryEngine::new(store).with_today(today());
    let rr = replay_req(&q, &first.replay.token, Some(first.result_sha256));
    let rep = engine.replay(&reader(&[]), &rr).await.unwrap();
    assert_eq!(rep.pack.replay.level, ReplayLevel::Reconstructed);
    assert_eq!(rep.pack.context.tx, tx1);
    assert_eq!(uris_of(&rep.pack), vec![S1]);
    assert_eq!(rep.pack.items[0].version.valid_to, normadb_types::DAY_MAX);
    let mut q2 = q.clone();
    q2.tx = Some(tx1);
    let r = engine.query(&reader(&[]), &q2).await.unwrap();
    assert_eq!(r.pack.replay.level, ReplayLevel::Reconstructed);
    assert_eq!(uris_of(&r.pack), vec![S1]);
    let r = engine.query(&reader(&["court:sealed"]), &q2).await.unwrap();
    assert_eq!(r.pack.items.len(), 2);
    let lk: normadb_query::LookupRequest = serde_json::from_value(
        json!({"tx": tx1.get(), "uris": [S1, S3], "lifecycle": any_life(), "history": true}),
    )
    .unwrap();
    let r = engine.lookup(&reader(&[]), &lk).await.unwrap();
    assert_eq!(r.results[0].as_ref().unwrap().versions.len(), 1);
    assert_eq!(r.results[1], None);
}

#[tokio::test(flavor = "multi_thread")]
async fn replay_unavailable_without_state_history() {
    let db = db(LEGAL).await;
    base(&db).await;
    let q = req(json!({"query": {"text": "minimum wage"}, "lifecycle": any_life()}));
    let first = db.engine.query(&reader(&[]), &q).await.unwrap().pack;
    let settings = normadb_types::DbSettings {
        state_history: normadb_types::StateHistoryPolicy::Seconds(0),
        ..normadb_types::DbSettings::default()
    };
    db.c.commit_settings(settings).await.unwrap();
    db.store
        .client()
        .delete(&layout::manifest_path(first.context.tx))
        .await
        .unwrap();
    let store = Arc::new(DatabaseStore::new(db.store.client().clone()));
    let engine = QueryEngine::new(store).with_today(today());
    let e = engine
        .replay(&reader(&[]), &replay_req(&q, &first.replay.token, None))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::ReplayUnavailable, "{e:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn reconstructed_reads_are_bounded() {
    let db = db(LEGAL).await;
    let n = RECONSTRUCTION_MAX_ENTRIES + 1;
    let mut b = B::new().node(S1, "statute_section", json!({})).vp(
        "a",
        S1,
        "Hub section on overtime.",
        json!({}),
    );
    for i in 0..n {
        let u = format!("/g/{i}");
        b = b
            .node(&u, "guidance", json!({}))
            .edge(&format!("e{i}"), "cites", &u, S1, json!({}));
    }
    let first = db.ok(&b).await;
    let tx1 = first.tx;
    db.ok(&B::new()
        .node(S2, "statute_section", json!({}))
        .vp("z", S2, "Other.", json!({})))
        .await;
    db.store
        .client()
        .delete(&layout::manifest_path(tx1))
        .await
        .unwrap();
    let store = Arc::new(DatabaseStore::new(db.store.client().clone()));
    let engine = QueryEngine::new(store).with_today(today());
    let tr: normadb_query::TraverseRequest = serde_json::from_value(json!({
        "tx": tx1.get(), "node": S1, "direction": "in", "lifecycle": any_life(), "limit": 10
    }))
    .unwrap();
    let e = engine.traverse(&reader(&[]), &tr).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::ReconstructionLimit);
    let mut tr2 = tr.clone();
    tr2.tx = None;
    let r = db.engine.traverse(&reader(&[]), &tr2).await.unwrap();
    assert!(r.entries.is_empty());
}

fn uris_of(p: &normadb_query::EvidencePack) -> Vec<String> {
    p.items.iter().map(|i| i.node.uri.clone()).collect()
}

/// Builds a batch on the head without committing it.
async fn build_overlay(db: &Db, b: &B) -> normadb_types::BatchId {
    let reservation = db.c.reserve_ids(estimate_ids(&b.0)).await.unwrap();
    let head = db.head().await;
    let target = head.tx.checked_next().unwrap();
    let r = SegmentBuilder::new()
        .build_batch(&db.store, &b.0, head.tx, target, reservation, &alice())
        .await
        .unwrap();
    save_built(&db.store, &r).await.unwrap();
    b.id()
}

#[tokio::test(flavor = "multi_thread")]
async fn overlays_evaluate_an_uncommitted_batch() {
    let db = db(LEGAL).await;
    let o = base(&db).await;
    let head_before = db.head().await.tx;
    let ob = B::new()
        .node(S3, "statute_section", json!({}))
        .vp(
            "c",
            S3,
            "Minimum wage for apprentices, proposed.",
            json!({}),
        )
        .change(
            "version",
            vid(&o, "a").get(),
            json!({"valid_to": "2001-01-01"}),
        );
    let batch = build_overlay(&db, &ob).await;
    let q = json!({"query": {"text": "minimum wage"}, "lifecycle": any_life()});
    assert_eq!(uris(&db.query(q.clone()).await), vec![S1]);
    let mut qo = q.clone();
    qo["overlay"] = json!(batch.to_string());
    let r = db
        .overlay_modes_agree(&reader(&[]), qo.clone())
        .await
        .unwrap();
    assert_eq!(uris(&r), vec![S3]);
    assert_eq!(r.pack.replay.level, ReplayLevel::Overlay);
    assert_eq!(r.pack.context.overlay.as_ref(), Some(&batch));
    assert_eq!(r.pack.context.tx, head_before);
    assert_eq!(db.head().await.tx, head_before);
    assert_eq!(uris(&db.query(q.clone()).await), vec![S1]);
    let rq = req(qo.clone());
    let e = db
        .engine
        .replay(&reader(&[]), &replay_req(&rq, &r.pack.replay.token, None))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
    db.ok(&B::new().node("/x/y", "statute_section", json!({})).vp(
        "y",
        "/x/y",
        "Other.",
        json!({}),
    ))
    .await;
    let e = db.query_as(&reader(&[]), qo.clone()).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Conflict);
    let mut qb = qo.clone();
    qb["tx"] = json!(head_before.get());
    let r = db.overlay_modes_agree(&reader(&[]), qb).await.unwrap();
    assert_eq!(uris(&r), vec![S3]);
    let mut qx = q.clone();
    qx["overlay"] = json!(normadb_types::BatchId::generate().to_string());
    let e = db.query_as(&reader(&[]), qx).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::NotFound);
}
