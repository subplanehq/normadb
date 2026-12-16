//! Restart-safe `batch_id` idempotency (spec 08 §6.1) and the committer's
//! head snapshot cache.

mod common;

use std::sync::Arc;

use common::*;
use normadb_pack::DomainPack;
use normadb_types::{CommitKind, DbSettings, TargetType};
use normadb_write::build::{Layered, SegmentBuilder};
use normadb_write::commit::{estimate_ids, validate_database_state, Committer};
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
    assert_eq!(o2, o1, "same tx, hash, kind, segments and assigned IDs");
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
    assert_eq!(o3, o1);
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
