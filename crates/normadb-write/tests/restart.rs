//! Restart-safe `batch_id` idempotency (spec 08 §6.1) and the committer's
//! head snapshot cache.

mod common;

use std::sync::Arc;

use common::*;
use normadb_pack::DomainPack;
use normadb_store::{CommitSummary, DatabaseStore};
use normadb_types::{CommitKind, DbSettings, TargetType, TimestampUs};
use normadb_write::build::{Layered, SegmentBuilder};
use normadb_write::commit::{estimate_ids, validate_database_state, CommitOutcome, Committer};
use serde_json::json;

fn batch() -> B {
    B::new()
        .node("/s/1", "section", json!({}))
        .node("/s/2", "section", json!({}))
        .version("v1", "/s/1", "Section one.", json!({}))
        .version("v2", "/s/2", "Section two.", json!({}))
        .edge("e", "refines", "/s/1", "/s/2", json!({}))
}

#[tokio::test]
async fn a_batch_committed_before_a_restart_is_not_committed_again() {
    let Db { store, c, .. } = db(KT).await;
    let b = batch();
    let o1 = c.stage_build_and_commit(&b.0, &alice()).await.unwrap();
    drop(c);

    let c2 = Committer::start(Arc::clone(&store), "writer-2")
        .await
        .unwrap();
    let after_start = store.read_head(None).await.unwrap().0;
    assert_eq!(after_start.kind, CommitKind::Epoch);

    let o2 = c2.stage_build_and_commit(&b.0, &alice()).await.unwrap();
    assert!(o2.idempotent_replay);
    let replay = CommitOutcome {
        idempotent_replay: true,
        ..o1.clone()
    };
    assert_eq!(o2, replay, "same tx, hash, kind, segments and assigned IDs");
    let head = store.read_head(None).await.unwrap().0;
    assert_eq!(head.tx, after_start.tx, "no new commit");

    let reservation = c2.reserve_ids(estimate_ids(&b.0)).await.unwrap();
    let head = store.read_head(None).await.unwrap().0;
    let req = SegmentBuilder::new()
        .build_batch(
            &store,
            &b.0,
            head.tx,
            head.tx.checked_next().unwrap(),
            reservation,
            &alice(),
        )
        .await
        .unwrap();
    assert_ne!(req.assigned.versions, o1.assigned.versions);
    let o3 = c2.commit_request(req).await.unwrap();
    assert_eq!(o3, replay);
    let after = store.read_head(None).await.unwrap().0;
    assert_eq!(after.tx, head.tx, "still no new commit");
    assert_eq!(c2.outcome(&b.id()).await, Some(o1));

    let o4 = c2
        .stage_build_and_commit(
            &B::new()
                .node("/s/3", "section", json!({}))
                .version("v3", "/s/3", "Section three.", json!({}))
                .0,
            &alice(),
        )
        .await
        .unwrap();
    assert_eq!(o4.tx, after.tx.checked_next().unwrap());
}

#[tokio::test]
async fn the_head_snapshot_follows_every_kind_of_commit() {
    let db = db(KT).await;
    let check = |what: &'static str| {
        let db = &db;
        async move {
            let head = db.head().await;
            let cached = db.c.snapshot().await.unwrap();
            let loaded = db.loaded(&head).await;
            assert!(
                cached.convert::<Layered>() == loaded,
                "snapshot diverged after {what}"
            );
        }
    };
    check("start").await;
    let o = db.ok(&batch()).await;
    check("ingest").await;
    let v1 = o.assigned.versions["v1"].get();
    db.reviews(&bob(), &[(TargetType::Version, v1, "approve", None)], false)
        .await
        .unwrap();
    check("reviews").await;
    db.ok(&B::new().change("version", v1, json!({"tier": "reviewed"})))
        .await;
    check("state change").await;
    db.c.commit_settings(DbSettings::default()).await.unwrap();
    check("settings").await;
    let pack2 =
        DomainPack::parse(&KT.replace("Committer test pack", "Committer test pack v2")).unwrap();
    db.c.commit_pack_change(&pack2, None, None).await.unwrap();
    check("pack change").await;
    let b2 = B::new().node("/s/9", "section", json!({})).version(
        "v9",
        "/s/9",
        "Section nine.",
        json!({}),
    );
    db.ok(&b2).await;
    db.c.commit_rollback(&[b2.id()], false, "test", &alice())
        .await
        .unwrap();
    check("rollback").await;
    db.c.commit_erase(&[(TargetType::Version, v1)], "test", false, &alice())
        .await
        .unwrap();
    check("erase").await;

    let head = db.head().await;
    let snap = db.c.snapshot().await.unwrap();
    let errors = validate_database_state(&db.store, &head, &pack2, &*snap)
        .await
        .unwrap();
    assert!(errors.is_empty(), "{errors:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn starts_sharing_a_writer_id_get_distinct_epochs() {
    for _ in 0..32 {
        let Db { store, c, .. } = db(KT).await;
        drop(c);
        let (head, sha) = store.read_head(None).await.unwrap();
        let mut ahead = (*head).clone();
        ahead.tx = head.tx.checked_next().unwrap();
        ahead.prev_sha256 = Some(sha);
        ahead.committed_at = TimestampUs(TimestampUs::now().0 + 3_600_000_000);
        ahead.writer.epoch += 1;
        ahead.kind = CommitKind::Epoch;
        ahead.batches = Vec::new();
        ahead.summary = CommitSummary::default();
        store.commit_manifest(&ahead).await.unwrap().unwrap();
        let a = Arc::new(DatabaseStore::new(store.client().clone()));
        let b = Arc::new(DatabaseStore::new(store.client().clone()));
        let ta = tokio::spawn(Committer::start(a, "normad"));
        let tb = tokio::spawn(Committer::start(b, "normad"));
        let (ca, cb) = (ta.await.unwrap().unwrap(), tb.await.unwrap().unwrap());
        assert_ne!(ca.epoch(), cb.epoch());
    }
}
