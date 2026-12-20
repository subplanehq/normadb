//! Opt-in read metadata: `committed_at` and `batch_id` on versions, edges,
//! traverse entries and reviews, and the version projections of edge reads.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeMap;

use common::*;
use normadb_query::{QueryEngine, ScanRequest, ScanResponse, TraverseRequest};
use normadb_store::layout;
use normadb_types::{ErrorCode, TimestampUs, Tx};
use normadb_write::build::staging::save_built;
use normadb_write::build::SegmentBuilder;
use normadb_write::commit::{estimate_ids, GroupOp};
use serde_json::{json, Value};

const A: &str = "/s/a";
const B1: &str = "/s/b";

fn scan_req(v: Value) -> ScanRequest {
    serde_json::from_value(v).unwrap()
}

async fn committed_at(db: &Db, tx: Tx) -> TimestampUs {
    db.store.read_manifest(tx).await.unwrap().0.committed_at
}

fn all_metadata() -> Value {
    json!({
        "lifecycle": any_life(),
        "include_reviews": true,
        "include_created_by": true,
        "include_committed_at": true,
        "include_batch_id": true
    })
}

async fn version_scan(engine: &QueryEngine, extra: Value) -> ScanResponse {
    let mut body = all_metadata();
    if let (Value::Object(a), Value::Object(b)) = (&mut body, extra) {
        a.extend(b);
    }
    engine.scan(&reader(&[]), &scan_req(body)).await.unwrap()
}

fn batches_by_version(r: &ScanResponse) -> BTreeMap<u64, String> {
    r.rows
        .iter()
        .map(|row| {
            (
                row.version.version_id.get(),
                row.version.details.batch_id.clone().unwrap().to_string(),
            )
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn versions_and_reviews_carry_commit_times_and_creating_batches() {
    let db = db(TT).await;
    let first = B::new()
        .node(A, "section", json!({}))
        .node(B1, "section", json!({}))
        .vp("a", A, "Section a.", json!({}))
        .vp("b", B1, "Section b.", json!({}))
        .edge("e", "refers", A, B1, json!({"attrs": {"k": "v"}}));
    let o1 = db.ok(&first).await;
    let (va, vb) = (vid(&o1, "a").get(), vid(&o1, "b").get());
    let c = B::new()
        .node("/s/c", "section", json!({}))
        .vp("c", "/s/c", "Section c.", json!({}));
    let d = B::new()
        .node("/s/d", "section", json!({}))
        .vp("d", "/s/d", "Section d.", json!({}));
    let group =
        db.c.commit_wal_group(&[
            GroupOp::new(c.0.clone(), alice()),
            GroupOp::new(d.0.clone(), alice()),
        ])
        .await;
    let (oc, od) = (group[0].as_ref().unwrap(), group[1].as_ref().unwrap());
    assert_eq!(oc.tx, od.tx, "one commit of two batches");
    assert_eq!(db.head().await.batches.len(), 2);
    let (vc, vd) = (
        oc.assigned.versions["c"].get(),
        od.assigned.versions["d"].get(),
    );
    let review = db.ok(&B::new().approve_id("version", va)).await;
    let r = version_scan(&db.engine, json!({})).await;
    let want: BTreeMap<u64, String> = [
        (va, first.id().to_string()),
        (vb, first.id().to_string()),
        (vc, c.id().to_string()),
        (vd, d.id().to_string()),
    ]
    .into_iter()
    .collect();
    assert_eq!(batches_by_version(&r), want);
    for row in &r.rows {
        let v = &row.version;
        let created = if [vc, vd].contains(&v.version_id.get()) {
            oc.tx
        } else {
            o1.tx
        };
        assert_eq!(
            v.details.committed_at,
            Some(committed_at(&db, created).await)
        );
        assert_eq!(v.details.created_by.as_deref(), Some("alice"));
        assert!(v.details.created_tx.is_none(), "created_tx stays opt-in");
        for rv in v.details.reviews.as_ref().unwrap() {
            assert_eq!(rv.tx, review.tx);
            assert_eq!(rv.committed_at, Some(committed_at(&db, review.tx).await));
        }
    }
    db.store
        .client()
        .delete(&layout::change_path(oc.tx))
        .await
        .unwrap();
    let fresh = QueryEngine::new(std::sync::Arc::clone(&db.store)).with_today(today());
    let recovered = version_scan(&fresh, json!({})).await;
    assert_eq!(
        batches_by_version(&recovered),
        want,
        "the WAL entry stands in for a missing change log"
    );
    let earlier = version_scan(&db.engine, json!({"tx": oc.tx.get()})).await;
    assert_eq!(batches_by_version(&earlier), want);
}

#[tokio::test(flavor = "multi_thread")]
async fn overlay_rows_carry_the_overlay_batch_and_no_commit_time() {
    let db = db(TT).await;
    db.ok(&B::new()
        .node(A, "section", json!({}))
        .vp("a", A, "Section a.", json!({})))
        .await;
    let b = B::new()
        .node(B1, "section", json!({}))
        .vp("b", B1, "Section b.", json!({}));
    let reservation = db.c.reserve_ids(estimate_ids(&b.0)).await.unwrap();
    let head = db.head().await;
    let target = head.tx.checked_next().unwrap();
    let built = SegmentBuilder::new()
        .build_batch(&db.store, &b.0, head.tx, target, reservation, &alice())
        .await
        .unwrap();
    save_built(&db.store, &built).await.unwrap();
    let overlay = b.id().to_string();
    let r = version_scan(&db.engine, json!({"overlay": overlay})).await;
    let mine: Vec<_> = r
        .rows
        .iter()
        .filter(|row| row.node.uri == B1)
        .map(|row| &row.version.details)
        .collect();
    assert_eq!(mine.len(), 1);
    assert_eq!(mine[0].batch_id.as_ref().unwrap().as_str(), overlay);
    assert_eq!(mine[0].committed_at, None);
    let base = r.rows.iter().find(|row| row.node.uri == A).unwrap();
    assert!(base.version.details.committed_at.is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn edge_scans_and_traverse_return_the_version_projections() {
    let db = db(TT).await;
    let first = B::new()
        .node(A, "section", json!({}))
        .node(B1, "section", json!({}))
        .vp("a", A, "Section a.", json!({}))
        .vp("b", B1, "Section b.", json!({}))
        .edge("e", "refers", A, B1, json!({"attrs": {"k": "v"}}));
    let o = db.ok(&first).await;
    let e = eid(&o, "e").get();
    let review = db.ok(&B::new().approve_id("edge", e)).await;
    let who = reader(&[]);
    let edges = |extra: Value| {
        let mut body = json!({"target": "edges", "lifecycle": any_life()});
        if let (Value::Object(a), Value::Object(b)) = (&mut body, extra) {
            a.extend(b);
        }
        scan_req(body)
    };
    let plain = db.engine.scan(&who, &edges(json!({}))).await.unwrap();
    let off = db
        .engine
        .scan(
            &who,
            &edges(json!({"include_reviews": false, "include_batch_id": false})),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_string(&plain).unwrap(),
        serde_json::to_string(&off).unwrap()
    );
    let plain_row = serde_json::to_value(&plain.edges.as_ref().unwrap()[0]).unwrap();
    for key in ["reviews", "created_by", "committed_at", "batch_id"] {
        assert!(plain_row["edge"].get(key).is_none(), "{key}: {plain_row}");
    }
    assert_eq!(plain_row["edge"]["attrs"], json!({"k": "v"}));
    let with_attrs = db
        .engine
        .scan(
            &who,
            &edges(json!({"include_attrs": true, "include_created_tx": true})),
        )
        .await
        .unwrap();
    assert_eq!(with_attrs.edges, plain.edges, "edge rows always carry both");
    let full = db.engine.scan(&who, &edges(all_metadata())).await.unwrap();
    let row = &full.edges.as_ref().unwrap()[0].edge;
    assert_eq!(row.details.created_by.as_deref(), Some("alice"));
    assert_eq!(
        row.details.committed_at,
        Some(committed_at(&db, o.tx).await)
    );
    assert_eq!(
        row.details.batch_id.as_ref().unwrap().as_str(),
        first.id().as_str()
    );
    let reviews = row.details.reviews.as_ref().unwrap();
    assert_eq!(reviews.len(), 1);
    assert_eq!(reviews[0].principal, "alice");
    assert_eq!(
        reviews[0].committed_at,
        Some(committed_at(&db, review.tx).await)
    );
    assert_ne!(full.request_sha256, plain.request_sha256);
    let facets = db
        .engine
        .scan(&who, &edges(json!({"include_facets": true})))
        .await
        .unwrap_err();
    assert_eq!(facets.code(), ErrorCode::InvalidRequest);
    let mentions = scan_req(json!({"target": "mentions", "include_batch_id": true}));
    let err = db.engine.scan(&who, &mentions).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidRequest);

    let hop = |extra: Value| {
        let mut body = json!({"node": A, "direction": "out", "lifecycle": any_life()});
        if let (Value::Object(a), Value::Object(b)) = (&mut body, extra) {
            a.extend(b);
        }
        serde_json::from_value::<TraverseRequest>(body).unwrap()
    };
    let bare = db.engine.traverse(&who, &hop(json!({}))).await.unwrap();
    let bare_entry = serde_json::to_value(&bare.entries[0]).unwrap();
    for key in ["attrs", "reviews", "created_by", "committed_at", "batch_id"] {
        assert!(bare_entry.get(key).is_none(), "{key}: {bare_entry}");
    }
    let rich = db
        .engine
        .traverse(&who, &hop(all_metadata()))
        .await
        .unwrap();
    assert_eq!(rich.entries.len(), 1);
    assert_eq!(rich.entries[0].details, row.details);
    assert!(rich.entries[0].attrs.is_none());
    let err = db
        .engine
        .traverse(&who, &hop(json!({"include_facets": true})))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidRequest);
}
