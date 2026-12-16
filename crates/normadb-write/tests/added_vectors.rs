//! Vectors added to passages of older segments (spec 02 §5.8): one vector
//! per passage and space, never replaced.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::*;
use normadb_types::{ErrorCode, VersionId};
use normadb_write::build::segment::load_wal_data;
use normadb_write::build::{load_segment_data, LoadScope, SnapshotView};
use normadb_write::commit::{validate_database_state, GroupOp};
use serde_json::json;

const IV: ErrorCode = ErrorCode::InvariantViolation;

/// A section whose passage 0 has no vector, and one whose passage has one.
async fn base() -> (Db, u64, u64) {
    let db = db(KT).await;
    let o = db
        .ok(&B::new()
            .node("/s/1", "section", json!({}))
            .version("a", "/s/1", "Section one.", json!({}))
            .passage(json!({"version": {"ref": "a"}, "seq": 0, "byte_start": 0, "byte_len": 7}))
            .node("/s/2", "section", json!({}))
            .version("b", "/s/2", "Section two.", json!({}))
            .passage(
                json!({"version": {"ref": "b"}, "seq": 0, "byte_start": 0, "byte_len": 7,
                            "vectors": {"default": unit(1, 8)}}),
            ))
        .await;
    (
        db,
        o.assigned.versions["a"].get(),
        o.assigned.versions["b"].get(),
    )
}

async fn assert_state_valid(db: &Db) {
    let head = db.head().await;
    let snap = db.c.snapshot().await.unwrap();
    let errors = validate_database_state(&db.store, &head, &db.pack, &*snap)
        .await
        .unwrap();
    assert!(errors.is_empty(), "{errors:?}");
}

#[tokio::test]
async fn a_vector_is_added_to_an_existing_passage() {
    let (db, a, _) = base().await;
    db.ok(&B::new().vector(a, 0, unit(0, 8))).await;
    let head = db.head().await;
    let carrier = head.segments.last().unwrap();
    assert_eq!(carrier.ids.added_vectors, Some([a, a]));
    assert_eq!(carrier.ids.version, None);
    let data = load_segment_data(&db.store, carrier, LoadScope::All)
        .await
        .unwrap();
    let rows = &data.vectors["default"];
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].version_id.get(), a);
    assert_eq!(rows[0].seq, 0);
    assert!(data.passages.is_empty());
    assert_state_valid(&db).await;
}

#[tokio::test]
async fn a_vector_is_never_replaced() {
    let (db, a, b) = base().await;
    assert_rule(
        db.commit(&B::new().vector(b, 0, unit(2, 8))).await,
        IV,
        "K2",
    );
    db.ok(&B::new().vector(a, 0, unit(0, 8))).await;
    let e = assert_rule(
        db.commit(&B::new().vector(a, 0, unit(3, 8))).await,
        IV,
        "K2",
    );
    assert!(e
        .details()
        .iter()
        .any(|d| d.message.contains("never replaced")));
    assert_state_valid(&db).await;
}

#[tokio::test]
async fn a_batch_holds_one_vector_per_passage_and_space() {
    let (db, a, _) = base().await;
    let e = db
        .commit(&B::new().vector(a, 0, unit(0, 8)).vector(a, 0, unit(2, 8)))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest, "{e:?}");
}

#[tokio::test]
async fn an_added_vector_needs_an_existing_passage() {
    let (db, a, _) = base().await;
    assert_rule(
        db.commit(&B::new().vector(a, 5, unit(0, 8))).await,
        IV,
        "K2",
    );
    for bad in [
        B::new().vector(a + 100, 0, unit(0, 8)),
        B::new().vector(a, 0, unit(0, 3)),
        B::new()
            .node("/s/3", "section", json!({}))
            .version("c", "/s/3", "Section three.", json!({}))
            .vector(a + 2, 0, unit(0, 8)),
    ] {
        let e = db.commit(&bad).await.unwrap_err();
        assert_eq!(e.code(), ErrorCode::InvalidRequest, "{e:?}");
    }
    let mut odd = B::new();
    odd.0.vectors.push(
        serde_json::from_value(
            json!({"version": a, "seq": 0, "space": "other", "vector": unit(0, 8)}),
        )
        .unwrap(),
    );
    let e = db.commit(&odd).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest, "{e:?}");
}

#[tokio::test]
async fn added_vectors_go_through_the_wal() {
    let (db, a, _) = base().await;
    let o =
        db.c.commit_wal_batch(GroupOp::new(B::new().vector(a, 0, unit(0, 8)).0, alice()))
            .await
            .unwrap();
    let head = db.head().await;
    let entry = head.wal.iter().find(|w| Some(w.id) == o.wal_id).unwrap();
    assert_eq!(entry.ids.added_vectors, Some([a, a]));
    let data = load_wal_data(&db.store, entry).await.unwrap();
    assert_eq!(data.vectors["default"][0].version_id.get(), a);
    let again =
        db.c.commit_wal_batch(GroupOp::new(B::new().vector(a, 0, unit(3, 8)).0, alice()))
            .await;
    assert_rule(again, IV, "K2");
    assert_state_valid(&db).await;
}

#[tokio::test]
async fn one_group_adds_one_vector_per_passage() {
    let (db, a, _) = base().await;
    let first = GroupOp::new(B::new().vector(a, 0, unit(0, 8)).0, alice());
    let second = GroupOp::new(B::new().vector(a, 0, unit(3, 8)).0, alice());
    let out = db.c.commit_wal_group(&[first, second]).await;
    assert!(out[0].is_ok(), "{:?}", out[0]);
    assert!(out[1].is_err(), "{:?}", out[1]);
    assert_state_valid(&db).await;
}

#[tokio::test]
async fn content_rows_record_the_committing_principal() {
    let (db, a, _) = base().await;
    let snap = db.snap().await;
    let row = snap.version_content(VersionId::new(a).unwrap()).unwrap();
    assert_eq!(row.created_by.as_deref(), Some("alice"));
    assert_eq!(row.source.producer, PRODUCER);
}
