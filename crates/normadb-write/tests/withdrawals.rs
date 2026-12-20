//! Withdrawals and rejections: the creator of a proposed item withdraws it
//! with `write`, while rejecting an item another principal created is a
//! review that needs `review` and records a `reject` review row, on the
//! bulk path, the write-ahead log and sync alike.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::sync::Arc;

use common::*;
use normadb_types::{
    EdgeId, ErrorCode, Identity, Lifecycle, Permission, Result, TargetType, Tx, VersionId,
};
use normadb_write::build::{SnapshotView, REJECT_NEEDS_REVIEW_RULE};
use normadb_write::commit::{execute_sync_wal, GroupCommitter, GroupOp, SyncRequest};
use serde_json::json;

fn principal(name: &str, perms: &[Permission]) -> Identity {
    Identity::new(
        name,
        "human",
        Vec::<String>::new(),
        ["db"],
        perms.iter().copied(),
    )
    .unwrap()
}

/// A writer without the review permission.
fn writer(name: &str) -> Identity {
    principal(name, &[Permission::Read, Permission::Write])
}

/// A writer who may also review.
fn rex() -> Identity {
    principal(
        "rex",
        &[Permission::Read, Permission::Write, Permission::Review],
    )
}

/// How a batch reaches the committer.
#[derive(Copy, Clone, Debug)]
enum Path {
    Bulk,
    Wal,
}

const PATHS: [Path; 2] = [Path::Bulk, Path::Wal];

async fn commit_as(db: &Db, path: Path, b: &B, who: &Identity) -> Result<Tx> {
    match path {
        Path::Bulk => db.c.stage_build_and_commit(&b.0, who).await.map(|o| o.tx),
        Path::Wal => {
            db.c.commit_wal_batch(GroupOp::new(b.0.clone(), who.clone()))
                .await
                .map(|o| o.tx)
        }
    }
}

/// A proposed section version and a proposed edge, both created by
/// `wanda`, a writer without the review permission.
async fn setup() -> (Db, u64, u64) {
    let db = db(KT).await;
    let b = B::new()
        .node("/s/1", "section", json!({}))
        .node("/r/1", "rule", json!({}))
        .version("s", "/s/1", "Section one.", json!({}))
        .edge("e", "implements", "/r/1", "/s/1", json!({}));
    let o =
        db.c.stage_build_and_commit(&b.0, &writer("wanda"))
            .await
            .unwrap();
    (
        db,
        o.assigned.versions["s"].get(),
        o.assigned.edges["e"].get(),
    )
}

fn reject(ty: &str, id: u64) -> B {
    B::new().change(ty, id, json!({"lifecycle": "rejected"}))
}

async fn lifecycle(db: &Db, t: TargetType, id: u64) -> Lifecycle {
    let snap = db.c.snapshot().await.unwrap();
    let l = match t {
        TargetType::Version => snap
            .version_state(VersionId::new(id).unwrap())
            .map(|s| s.lifecycle),
        _ => snap
            .edge_state(EdgeId::new(id).unwrap())
            .map(|s| s.lifecycle),
    };
    l.unwrap()
}

#[tokio::test]
async fn the_creator_withdraws_a_proposal_with_write() {
    for path in PATHS {
        let (db, v, e) = setup().await;
        for (ty, t, id) in [
            ("version", TargetType::Version, v),
            ("edge", TargetType::Edge, e),
        ] {
            commit_as(&db, path, &reject(ty, id), &writer("wanda"))
                .await
                .unwrap_or_else(|err| panic!("{path:?} {ty}: {err:?}"));
            assert_eq!(lifecycle(&db, t, id).await, Lifecycle::Rejected);
            assert!(
                db.c.snapshot().await.unwrap().reviews(t, id).is_empty(),
                "a withdrawal records no review"
            );
        }
    }
}

#[tokio::test]
async fn another_writer_may_not_reject() {
    for path in PATHS {
        let (db, v, e) = setup().await;
        for (ty, t, id) in [
            ("version", TargetType::Version, v),
            ("edge", TargetType::Edge, e),
        ] {
            let r = commit_as(&db, path, &reject(ty, id), &writer("walt")).await;
            let err = assert_rule(r, ErrorCode::Forbidden, REJECT_NEEDS_REVIEW_RULE);
            assert_eq!(err.rule(), Some(REJECT_NEEDS_REVIEW_RULE));
            assert!(err.hint().is_some(), "{err:?}");
            assert_eq!(
                err.details()[0].target,
                Some(json!({"type": ty, "id": id})),
                "{path:?}"
            );
            assert_eq!(lifecycle(&db, t, id).await, Lifecycle::Proposed);
        }
    }
}

#[tokio::test]
async fn a_reviewer_rejects_with_a_reject_review() {
    for path in PATHS {
        let (db, v, e) = setup().await;
        for (ty, t, id) in [
            ("version", TargetType::Version, v),
            ("edge", TargetType::Edge, e),
        ] {
            let tx = commit_as(&db, path, &reject(ty, id), &rex()).await.unwrap();
            assert_eq!(lifecycle(&db, t, id).await, Lifecycle::Rejected);
            let snap = db.c.snapshot().await.unwrap();
            let reviews = snap.reviews(t, id);
            assert_eq!(reviews.len(), 1, "{path:?} {ty}");
            let r = &reviews[0];
            assert_eq!(
                (r.principal.as_str(), r.verdict.as_str(), r.tx),
                ("rex", "reject", tx)
            );
            assert_eq!((r.tier.as_deref(), r.note.as_deref()), (None, None));
        }
    }
}

#[tokio::test]
async fn an_explicit_reject_review_is_not_doubled() {
    let (db, v, _) = setup().await;
    let b = reject("version", v).review(json!({
        "target": {"type": "version", "id": v}, "verdict": "reject", "note": "out of scope"
    }));
    commit_as(&db, Path::Wal, &b, &rex()).await.unwrap();
    let snap = db.c.snapshot().await.unwrap();
    let reviews = snap.reviews(TargetType::Version, v);
    assert_eq!(reviews.len(), 1);
    assert_eq!(reviews[0].note.as_deref(), Some("out of scope"));
}

#[tokio::test]
async fn an_item_rejected_already_needs_no_review_to_change() {
    let (db, v, _) = setup().await;
    commit_as(&db, Path::Wal, &reject("version", v), &rex())
        .await
        .unwrap();
    let again = B::new().change(
        "version",
        v,
        json!({"lifecycle": "rejected", "flags_set": ["disputed"]}),
    );
    commit_as(&db, Path::Wal, &again, &writer("walt"))
        .await
        .unwrap();
    assert_eq!(
        db.c.snapshot()
            .await
            .unwrap()
            .reviews(TargetType::Version, v)
            .len(),
        1
    );
}

#[tokio::test]
async fn writers_without_review_may_not_review_through_a_batch() {
    let (db, v, _) = setup().await;
    for b in [
        B::new().approve_id("version", v),
        B::new().change("version", v, json!({"tier": "reviewed"})),
        B::new().change("version", v, json!({"lifecycle": "verified"})),
    ] {
        for path in PATHS {
            let e = commit_as(&db, path, &b, &writer("walt")).await.unwrap_err();
            assert_eq!(e.code(), ErrorCode::Forbidden, "{path:?}: {e:?}");
        }
    }
    assert!(db
        .c
        .snapshot()
        .await
        .unwrap()
        .reviews(TargetType::Version, v)
        .is_empty());
}

#[tokio::test]
async fn a_legacy_item_is_withdrawn_by_its_producer() {
    let db = db(KT).await;
    let b =
        B::new()
            .node("/s/1", "section", json!({}))
            .version("s", "/s/1", "Section one.", json!({}));
    let req = db
        .tampered(&b, |d| {
            for r in &mut d.versions {
                r.created_by = None;
            }
        })
        .await;
    let v = db.c.commit_request(req).await.unwrap().assigned.versions["s"].get();
    let r = commit_as(&db, Path::Wal, &reject("version", v), &writer("walt")).await;
    assert_rule(r, ErrorCode::Forbidden, REJECT_NEEDS_REVIEW_RULE);
    commit_as(&db, Path::Wal, &reject("version", v), &writer(PRODUCER))
        .await
        .unwrap();
    assert_eq!(
        lifecycle(&db, TargetType::Version, v).await,
        Lifecycle::Rejected
    );
    assert!(db
        .c
        .snapshot()
        .await
        .unwrap()
        .reviews(TargetType::Version, v)
        .is_empty());
}

fn reconcile() -> SyncRequest {
    serde_json::from_value(json!({
        "mode": "scoped_reconcile",
        "scope_filter": {"uri_prefix": "/s/"},
        "missing_policy": {"action": "retract"},
        "items": []
    }))
    .unwrap()
}

#[tokio::test]
async fn sync_rejections_follow_the_same_rule() {
    let (db, v, _) = setup().await;
    let c = Arc::new(db.c);
    let g = GroupCommitter::new(Arc::clone(&c));
    let err = execute_sync_wal(&g, &c, &reconcile(), &writer("walt"))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Forbidden, "{err:?}");
    assert_eq!(err.rule(), Some(REJECT_NEEDS_REVIEW_RULE));
    assert_eq!(err.param(), Some("missing_policy"));
    let out = execute_sync_wal(&g, &c, &reconcile(), &rex())
        .await
        .unwrap();
    assert_eq!(out.counts.versions_retracted, 1);
    let snap = c.snapshot().await.unwrap();
    let vid = VersionId::new(v).unwrap();
    assert_eq!(
        snap.version_state(vid).unwrap().lifecycle,
        Lifecycle::Rejected
    );
    let reviews = snap.reviews(TargetType::Version, v);
    assert_eq!(reviews.len(), 1);
    assert_eq!(
        (reviews[0].principal.as_str(), reviews[0].verdict.as_str()),
        ("rex", "reject")
    );
}

#[tokio::test]
async fn sync_withdraws_the_callers_own_proposals_with_write() {
    let (db, v, _) = setup().await;
    let c = Arc::new(db.c);
    let g = GroupCommitter::new(Arc::clone(&c));
    let out = execute_sync_wal(&g, &c, &reconcile(), &writer("wanda"))
        .await
        .unwrap();
    assert_eq!(out.counts.versions_retracted, 1);
    assert!(c
        .snapshot()
        .await
        .unwrap()
        .reviews(TargetType::Version, v)
        .is_empty());
}
