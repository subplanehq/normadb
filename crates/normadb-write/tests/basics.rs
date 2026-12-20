//! Creation, committer start and fencing, ID reservation, idempotency,
//! change log and views.

mod common;

use std::sync::Arc;

use common::*;
use normadb_pack::DomainPack;
use normadb_store::{layout, NextIds};
use normadb_types::{CommitKind, DbSettings, ErrorCode, LayoutEpoch};
use normadb_write::build::ReservationRequest;
use normadb_write::commit::{create_database, Committer};
use serde_json::json;

fn small() -> ReservationRequest {
    ReservationRequest {
        node_id: 3,
        version_id: 3,
        edge_id: 0,
        mention_id: 0,
        review_id: 0,
        acl_set_id: 1,
        segment_id: 1,
    }
}

#[tokio::test]
async fn create_writes_marker_pack_manifest_and_view() {
    let store = new_store();
    let pack = DomainPack::parse(KT).unwrap();
    let (m, sha) = create_database(&store, &pack, None, "creator")
        .await
        .unwrap();
    assert_eq!(m.tx, tx(1));
    assert_eq!(m.kind, CommitKind::Create);
    assert_eq!(m.prev_sha256, None);
    assert_eq!(m.writer.epoch, 1);
    assert_eq!(m.layout_epoch, LayoutEpoch::MIN);
    assert_eq!(m.next, NextIds::default());
    assert!(m.segments.is_empty());
    assert_eq!(m.settings, DbSettings::default());
    assert_eq!(m.sha256().unwrap(), sha);

    let marker = store.read_marker().await.unwrap();
    assert_eq!(marker.db_id, m.db_id);
    assert_eq!(m.pack.path, layout::pack_path(&pack.hash()));
    assert_eq!(store.read_pack(&m.pack).await.unwrap().hash(), pack.hash());
    let view = store.read_view(tx(1)).await.unwrap();
    assert_eq!(view.tx, tx(1));

    let again = create_database(&store, &pack, None, "creator").await;
    assert_eq!(again.unwrap_err().code(), ErrorCode::Conflict);
}

#[tokio::test]
async fn create_honours_settings() {
    let store = new_store();
    let pack = DomainPack::parse(KT).unwrap();
    let settings = DbSettings {
        retention_secs: 60,
        ..DbSettings::default()
    };
    let (m, _) = create_database(&store, &pack, Some(settings.clone()), "c")
        .await
        .unwrap();
    assert_eq!(m.settings, settings);
}

#[tokio::test]
async fn start_commits_an_epoch_manifest() {
    let db = db(KT).await;
    let head = db.head().await;
    assert_eq!(head.tx, tx(2));
    assert_eq!(head.kind, CommitKind::Epoch);
    assert_eq!(head.writer.epoch, 2);
    assert_eq!(head.writer.id, "writer-1");
    assert_eq!(db.c.epoch(), 2);
    assert!(db.store.read_view(tx(2)).await.is_ok());
}

#[tokio::test]
async fn a_newer_committer_fences_the_old_one() {
    let db = db(KT).await;
    let c2 = Committer::start(Arc::clone(&db.store), "writer-2")
        .await
        .unwrap();
    assert_eq!(c2.epoch(), 3);

    let b = B::new()
        .node("/s/1", "section", json!({}))
        .version("v", "/s/1", "Text.", json!({}));
    let err = db.commit(&b).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotCommitter);
    assert!(db.c.is_fenced());
    assert_eq!(
        db.c.reserve_ids(small()).await.unwrap_err().code(),
        ErrorCode::NotCommitter
    );
    assert_eq!(
        db.c.commit_settings(DbSettings::default())
            .await
            .unwrap_err()
            .code(),
        ErrorCode::NotCommitter
    );

    let o = c2.stage_build_and_commit(&b.0, &alice()).await.unwrap();
    let head = db.head().await;
    assert_eq!(head.tx, o.tx);
    assert_eq!(head.writer.epoch, 3);
    assert_eq!(head.writer.id, "writer-2");
}

#[tokio::test]
async fn reserve_raises_marks_before_handing_out_ids() {
    let db = db(KT).await;
    let before = db.head().await;
    let r1 = db.c.reserve_ids(small()).await.unwrap();
    let after = db.head().await;
    assert_eq!(after.tx, before.tx.checked_next().unwrap());
    assert_eq!(after.kind, CommitKind::Reserve);
    assert!(after.next.version_id >= r1.version_id.end);
    assert!(u64::from(after.next.node_id) >= r1.node_id.end);
    assert!(after.next.segment_id >= r1.segment_id.end);
    assert_eq!(r1.version_id.end - r1.version_id.start, 3);

    let r2 = db.c.reserve_ids(small()).await.unwrap();
    assert_eq!(db.head().await.tx, after.tx);
    assert_eq!(r2.version_id.start, r1.version_id.end);
    assert_eq!(r2.segment_id.start, r1.segment_id.end);
    assert!(after.next.version_id >= r2.version_id.end);

    let big = ReservationRequest {
        version_id: 1_000_000,
        ..small()
    };
    let r3 = db.c.reserve_ids(big).await.unwrap();
    let head = db.head().await;
    assert_eq!(head.kind, CommitKind::Reserve);
    assert!(r3.version_id.start >= after.next.version_id);
    assert!(head.next.version_id >= r3.version_id.end);
}

#[tokio::test]
async fn ids_are_never_reused_across_committers() {
    let db = db(KT).await;
    let r1 = db.c.reserve_ids(small()).await.unwrap();
    let c2 = Committer::start(Arc::clone(&db.store), "writer-2")
        .await
        .unwrap();
    let r2 = c2.reserve_ids(small()).await.unwrap();
    assert!(r2.version_id.start >= r1.version_id.end);
    assert!(r2.node_id.start >= r1.node_id.end);
}

#[tokio::test]
async fn ingest_commit_manifest_change_log_and_view() {
    let db = db(KT).await;
    let b = B::new()
        .node("/s/1", "section", json!({}))
        .node("/r/1", "rule", json!({}))
        .version("v1", "/s/1", "Section one.", json!({}))
        .version("v2", "/r/1", "Rule one.", json!({}))
        .edge("e1", "implements", "/r/1", "/s/1", json!({}));
    let o = db.ok(&b).await;
    let head = db.head().await;
    assert_eq!(head.tx, o.tx);
    assert_eq!(head.kind, CommitKind::Ingest);
    assert_eq!(head.batches, vec![b.id()]);
    assert_eq!(head.summary.added.get("versions"), Some(&2));
    assert_eq!(head.summary.added.get("edges"), Some(&1));
    assert_eq!(o.segments.len(), 1);
    assert!(head.segment(o.segments[0]).is_some());
    assert!(head.next.version_id > o.assigned.versions["v2"].get());
    assert!(head.prev_sha256.is_some());

    let view = db.store.read_view(o.tx).await.unwrap();
    assert_eq!(view.tx, o.tx);
    assert_eq!(view.manifest_sha256, o.manifest_sha256);

    let rows = db.changes(o.tx).await;
    assert!(rows
        .iter()
        .all(|r| r.tx == o.tx && r.batch_id == b.id().as_str()));
    assert!(rows.iter().all(|r| r.cause == "request"));
    let has = |op: &str, entity: &str, id: u64| {
        rows.iter()
            .any(|r| r.op == op && r.entity == entity && r.id == id)
    };
    assert!(has("add", "version", o.assigned.versions["v1"].get()));
    assert!(has("add", "version", o.assigned.versions["v2"].get()));
    assert!(has("add", "edge", o.assigned.edges["e1"].get()));
    assert!(rows
        .iter()
        .any(|r| r.op == "add" && r.entity == "node" && r.uri.as_deref() == Some("/s/1")));
    let seqs: Vec<u32> = rows.iter().map(|r| r.seq).collect();
    let mut sorted = seqs.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(seqs, sorted, "seq is strictly increasing");

    let (m, _) =
        db.c.commit_settings(DbSettings {
            grace_secs: 5,
            ..DbSettings::default()
        })
        .await
        .unwrap();
    assert_eq!(m.kind, CommitKind::Settings);
    assert_eq!(db.head().await.settings.grace_secs, 5);
    assert!(!db.has_changes(m.tx).await);
    assert!(db.store.read_view(m.tx).await.is_ok());
}

#[tokio::test]
async fn state_change_is_logged_as_state() {
    let db = db(KT).await;
    let o1 = db
        .ok(&B::new()
            .node("/s/1", "section", json!({}))
            .version("v1", "/s/1", "Text.", json!({})))
        .await;
    let v = o1.assigned.versions["v1"].get();
    let b = B::new().change("version", v, json!({"flags_set": ["disputed"]}));
    let o2 = db.ok(&b).await;
    assert_eq!(db.head().await.kind, CommitKind::State);
    let rows = db.changes(o2.tx).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(
        (rows[0].op.as_str(), rows[0].entity.as_str(), rows[0].id),
        ("state", "version", v)
    );
    assert_eq!(rows[0].uri.as_deref(), Some("/s/1"));
}

#[tokio::test]
async fn batch_ids_are_idempotent() {
    let db = db(KT).await;
    let b = B::new()
        .node("/s/1", "section", json!({}))
        .version("v", "/s/1", "Text.", json!({}));
    let o1 = db.ok(&b).await;
    let o2 = db.ok(&b).await;
    assert!(!o1.idempotent_replay);
    assert!(o2.idempotent_replay, "the second commit is a replay");
    assert_eq!(
        o2,
        normadb_write::commit::CommitOutcome {
            idempotent_replay: true,
            ..o1.clone()
        }
    );
    assert_eq!(db.head().await.tx, o1.tx);
    assert_eq!(db.c.outcome(&b.id()).await, Some(o1));
}

#[tokio::test]
async fn stale_request_is_a_retryable_conflict_and_is_rebuilt() {
    let db = db(KT).await;
    db.ok(&B::new()
        .node("/s/1", "section", json!({}))
        .version("v", "/s/1", "Text.", json!({})))
        .await;
    let b =
        B::new()
            .node("/s/2", "section", json!({}))
            .version("w", "/s/2", "Text two.", json!({}));
    let req = db.tampered(&b, |_| {}).await;
    db.ok(&B::new()
        .node("/s/3", "section", json!({}))
        .version("x", "/s/3", "Three.", json!({})))
        .await;
    let err = assert_rule(
        db.c.commit_request(req).await,
        ErrorCode::Conflict,
        "stale_base",
    );
    assert!(normadb_write::commit::is_retryable_conflict(&err));
    db.ok(&b).await;
}

#[tokio::test]
async fn expect_tx_mismatch_is_a_conflict() {
    let db = db(KT).await;
    let o = db
        .ok(&B::new()
            .node("/s/1", "section", json!({}))
            .version("v", "/s/1", "Text.", json!({})))
        .await;
    let v = o.assigned.versions["v"].get();
    db.ok(&B::new().change("version", v, json!({"flags_set": ["disputed"]})))
        .await;
    let b = B::new().change_raw(json!({
        "target": {"type": "version", "id": v}, "set": {"flags_clear": ["disputed"]},
        "expect_tx": o.tx.get()
    }));
    let err = db.commit(&b).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict, "{err:?}");
    assert!(err
        .details()
        .iter()
        .any(|d| d.rule.as_deref() == Some("expect_tx")));
    assert!(!normadb_write::commit::is_retryable_conflict(&err));
}
