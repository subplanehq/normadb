//! Review rules (spec 05 §8) and `POST /reviews` (spec 08 §6.4).
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::*;
use normadb_types::{ErrorCode, Lifecycle, TargetType, VersionId};
use normadb_write::build::SnapshotView;
use serde_json::json;

/// A proposed section version (review rule: tier `reviewed` needs two
/// distinct human approvals, not by the producer).
async fn setup() -> (Db, u64) {
    let db = db(KT).await;
    let o = db
        .ok(&B::new().node("/s/1", "section", json!({})).version(
            "s",
            "/s/1",
            "Section text.",
            json!({}),
        ))
        .await;
    (db, o.assigned.versions["s"].get())
}

fn ver(id: u64) -> VersionId {
    VersionId::new(id).unwrap()
}

async fn approve(
    db: &Db,
    who: &normadb_types::Identity,
    v: u64,
) -> normadb_write::commit::ReviewTargetOutcome {
    let r = db
        .reviews(
            who,
            &[(TargetType::Version, v, "approve", Some("reviewed"))],
            true,
        )
        .await
        .unwrap();
    r.targets[0].clone()
}

#[tokio::test]
async fn distinct_principals_are_required() {
    let (db, v) = setup().await;
    let t = approve(&db, &bob(), v).await;
    assert!(!t.verified);
    assert_eq!(t.remaining_approvals, 1);
    let again = db
        .reviews(
            &bob(),
            &[(TargetType::Version, v, "approve", Some("reviewed"))],
            true,
        )
        .await
        .unwrap_err();
    assert_eq!(again.code(), ErrorCode::Conflict, "{again:?}");
    assert_eq!(
        again.details()[0].rule.as_deref(),
        Some(normadb_write::commit::DUPLICATE_REVIEW_RULE)
    );
    let t = approve(&db, &carol(), v).await;
    assert!(t.verified);
    assert_eq!(t.remaining_approvals, 0);
    let snap = db.snap().await;
    let s = snap.version_state(ver(v)).unwrap();
    assert_eq!(s.lifecycle, Lifecycle::Verified);
    assert_eq!(s.tier, "reviewed");
    assert_eq!(snap.reviews(TargetType::Version, v).len(), 2);
}

#[tokio::test]
async fn a_principal_may_review_again_after_the_state_changes() {
    let (db, v) = setup().await;
    approve(&db, &bob(), v).await;
    assert!(approve(&db, &carol(), v).await.verified);
    let again = db
        .reviews(
            &bob(),
            &[(TargetType::Version, v, "approve", Some("reviewed"))],
            false,
        )
        .await
        .unwrap();
    assert_eq!(again.review_ids.len(), 1);
    assert_eq!(db.snap().await.reviews(TargetType::Version, v).len(), 3);
}

#[tokio::test]
async fn one_request_may_not_repeat_a_review() {
    let (db, v) = setup().await;
    let e = db
        .reviews(
            &bob(),
            &[
                (TargetType::Version, v, "approve", Some("reviewed")),
                (TargetType::Version, v, "approve", Some("reviewed")),
            ],
            false,
        )
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Conflict, "{e:?}");
    assert!(db.snap().await.reviews(TargetType::Version, v).is_empty());
}

#[tokio::test]
async fn self_review_is_forbidden() {
    let (db, v) = setup().await;
    let row = db
        .snap()
        .await
        .version_content(ver(v))
        .unwrap()
        .into_owned();
    assert_eq!(row.created_by.as_deref(), Some("alice"));
    assert_ne!(row.source.producer, "alice");
    approve(&db, &alice(), v).await;
    let t = approve(&db, &bob(), v).await;
    assert!(
        !t.verified,
        "the committing principal's approval must not count"
    );
    assert_eq!(t.remaining_approvals, 1);
}

#[tokio::test]
async fn the_producer_is_not_the_author() {
    let (db, v) = setup().await;
    approve(&db, &producer_reviewer(), v).await;
    let t = approve(&db, &bob(), v).await;
    assert!(t.verified, "the producer is free metadata");
}

#[tokio::test]
async fn self_review_is_forbidden_for_wal_rows() {
    let db = db(KT).await;
    let b = B::new().node("/s/1", "section", json!({})).version(
        "s",
        "/s/1",
        "Section text.",
        json!({}),
    );
    let o =
        db.c.commit_wal_batch(normadb_write::commit::GroupOp::new(b.0.clone(), alice()))
            .await
            .unwrap();
    let v = o.assigned.versions["s"].get();
    approve(&db, &alice(), v).await;
    let t = approve(&db, &bob(), v).await;
    assert!(!t.verified);
    assert_eq!(t.remaining_approvals, 1);
}

#[tokio::test]
async fn rows_without_a_recorded_principal_fall_back_to_the_producer() {
    let db = db(KT).await;
    let b = B::new().node("/s/1", "section", json!({})).version(
        "s",
        "/s/1",
        "Section text.",
        json!({}),
    );
    let req = db
        .tampered(&b, |d| {
            for r in &mut d.versions {
                r.created_by = None;
            }
        })
        .await;
    let o = db.c.commit_request(req).await.unwrap();
    let v = o.assigned.versions["s"].get();
    let row = db
        .snap()
        .await
        .version_content(ver(v))
        .unwrap()
        .into_owned();
    assert_eq!(row.created_by, None);
    assert_eq!(row.author(), PRODUCER);
    approve(&db, &producer_reviewer(), v).await;
    let t = approve(&db, &bob(), v).await;
    assert!(!t.verified, "the producer authored a legacy row");
    let t = approve(&db, &alice(), v).await;
    assert!(t.verified);
}

#[tokio::test]
async fn allowed_classes_are_enforced() {
    let (db, v) = setup().await;
    approve(&db, &robo(), v).await;
    let t = approve(&db, &bob(), v).await;
    assert!(!t.verified, "a model-class approval must not count");
    assert_eq!(t.remaining_approvals, 1);
    let t = approve(&db, &carol(), v).await;
    assert!(t.verified);
}

#[tokio::test]
async fn a_reject_blocks_verification() {
    let (db, v) = setup().await;
    approve(&db, &bob(), v).await;
    let r = db
        .reviews(&dave(), &[(TargetType::Version, v, "reject", None)], false)
        .await
        .unwrap();
    assert!(r.targets[0].blocked_by_reject);
    let t = approve(&db, &carol(), v).await;
    assert!(!t.verified);
    assert!(t.blocked_by_reject);
    assert_eq!(
        db.snap().await.version_state(ver(v)).unwrap().lifecycle,
        Lifecycle::Proposed
    );
    let b = B::new().change(
        "version",
        v,
        json!({"lifecycle": "verified", "tier": "reviewed"}),
    );
    assert_rule(db.commit(&b).await, ErrorCode::ReviewRequired, "K7");
}

#[tokio::test]
async fn reviews_without_apply_count_for_a_later_transition() {
    let (db, v) = setup().await;
    let r = db
        .reviews(
            &bob(),
            &[(TargetType::Version, v, "approve", Some("reviewed"))],
            false,
        )
        .await
        .unwrap();
    assert!(!r.targets[0].verified);
    assert_eq!(r.review_ids.len(), 1);
    db.reviews(
        &carol(),
        &[(TargetType::Version, v, "approve", Some("reviewed"))],
        false,
    )
    .await
    .unwrap();
    assert_eq!(
        db.snap().await.version_state(ver(v)).unwrap().lifecycle,
        Lifecycle::Proposed,
        "without apply nothing changes state"
    );
    db.ok(&B::new().change(
        "version",
        v,
        json!({"lifecycle": "verified", "tier": "reviewed"}),
    ))
    .await;
    assert_eq!(
        db.snap().await.version_state(ver(v)).unwrap().tier,
        "reviewed"
    );
}

#[tokio::test]
async fn builder_path_needs_enough_approvals() {
    let db = db(KT).await;
    let b = B::new()
        .node("/s/1", "section", json!({}))
        .version("s", "/s/1", "Section text.", json!({"state": {"valid_from": "2000-01-01", "lifecycle": "verified", "tier": "reviewed"}}))
        .approve("version", "s");
    let e = assert_rule(db.commit(&b).await, ErrorCode::ReviewRequired, "K7");
    assert_eq!(e.code(), ErrorCode::ReviewRequired);
}

#[tokio::test]
async fn several_targets_in_one_request() {
    let db = db(KT).await;
    let o = db
        .ok(&B::new()
            .node("/s/1", "section", json!({}))
            .node("/r/1", "rule", json!({}))
            .version("s", "/s/1", "Section text.", json!({}))
            .version("r", "/r/1", "Rule text.", json!({}))
            .edge("e", "implements", "/r/1", "/s/1", json!({})))
        .await;
    let s = o.assigned.versions["s"].get();
    let r = o.assigned.versions["r"].get();
    let e = o.assigned.edges["e"].get();
    let out = db
        .reviews(
            &bob(),
            &[
                (TargetType::Version, s, "approve", Some("reviewed")),
                (TargetType::Version, r, "approve", None),
                (TargetType::Edge, e, "approve", None),
            ],
            true,
        )
        .await
        .unwrap();
    assert_eq!(out.review_ids.len(), 3);
    let ids: std::collections::BTreeSet<_> = out.review_ids.iter().collect();
    assert_eq!(ids.len(), 3);
    assert!(!out.targets[0].verified, "section needs two approvals");
    assert!(out.targets[1].verified, "default rule: one approval");
    assert!(out.targets[2].verified);
    let head = db.head().await;
    assert!(head.next.review_id > out.review_ids[2].get());
    assert_eq!(head.summary.added.get("reviews"), Some(&3));
    assert_eq!(head.summary.state_changes, 2);

    let again = db
        .reviews(&carol(), &[(TargetType::Version, r, "approve", None)], true)
        .await
        .unwrap();
    assert!(again.targets[0].verified);
    assert_eq!(db.head().await.summary.state_changes, 0);
}

#[tokio::test]
async fn request_validation() {
    let (db, v) = setup().await;
    let no_perm = normadb_types::Identity::new(
        "eve",
        "human",
        Vec::<String>::new(),
        ["db"],
        [normadb_types::Permission::Read],
    )
    .unwrap();
    let e = db
        .reviews(&no_perm, &[(TargetType::Version, v, "approve", None)], true)
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Forbidden);
    let e = db
        .reviews(
            &bob(),
            &[(TargetType::Version, 999_999, "approve", None)],
            true,
        )
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::NotFound);
    let e = db.reviews(&bob(), &[], true).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
}

fn variant_pack() -> String {
    format!(
        "{KT}\n[[review_rule]]\nentity = \"version\"\nkinds = [\"section\"]\nvariants = [\"ar\"]\ntier = \"reviewed\"\nmin_approvals = 1\n"
    )
}

#[tokio::test]
async fn variant_scoped_rule_overrides_the_unscoped_rule() {
    let db = db(&variant_pack()).await;
    let o = db
        .ok(&B::new()
            .node("/s/1", "section", json!({}))
            .version("en", "/s/1", "English.", json!({"variant": "en"}))
            .version("ar", "/s/1", "Arabic.", json!({"variant": "ar"})))
        .await;
    let en = o.assigned.versions["en"].get();
    let ar = o.assigned.versions["ar"].get();
    let out = db
        .reviews(
            &alice(),
            &[
                (TargetType::Version, en, "approve", Some("reviewed")),
                (TargetType::Version, ar, "approve", Some("reviewed")),
            ],
            true,
        )
        .await
        .unwrap();
    assert!(
        !out.targets[0].verified,
        "the unscoped rule still governs the en variant"
    );
    assert_eq!(out.targets[0].remaining_approvals, 2);
    assert!(
        out.targets[1].verified,
        "the ar variant uses only the variant-scoped rule"
    );
    let snap = db.snap().await;
    assert_eq!(
        snap.version_state(ver(en)).unwrap().lifecycle,
        Lifecycle::Proposed
    );
    assert_eq!(
        snap.version_state(ver(ar)).unwrap().lifecycle,
        Lifecycle::Verified
    );
    let t = db
        .reviews(
            &bob(),
            &[(TargetType::Version, en, "approve", Some("reviewed"))],
            true,
        )
        .await
        .unwrap();
    assert!(!t.targets[0].verified);
    assert_eq!(t.targets[0].remaining_approvals, 1);
    let t = db
        .reviews(
            &carol(),
            &[(TargetType::Version, en, "approve", Some("reviewed"))],
            true,
        )
        .await
        .unwrap();
    assert!(t.targets[0].verified);
}

#[tokio::test]
async fn variant_scoped_rule_applies_on_the_builder_path() {
    let db = db(&variant_pack()).await;
    let o = db
        .ok(&B::new()
            .node("/s/1", "section", json!({}))
            .version(
                "ar",
                "/s/1",
                "Arabic.",
                json!({"variant": "ar", "state": {"valid_from": "2000-01-01", "lifecycle": "verified", "tier": "reviewed"}}),
            )
            .approve("version", "ar"))
        .await;
    assert!(o.assigned.versions.contains_key("ar"));
    let b = B::new()
        .node("/s/2", "section", json!({}))
        .version(
            "en",
            "/s/2",
            "English.",
            json!({"variant": "en", "state": {"valid_from": "2000-01-01", "lifecycle": "verified", "tier": "reviewed"}}),
        )
        .approve("version", "en");
    assert_rule(db.commit(&b).await, ErrorCode::ReviewRequired, "K7");
}

fn admin_identity() -> normadb_types::Identity {
    normadb_types::Identity::new(
        "admin",
        "human",
        Vec::<String>::new(),
        ["db"],
        [
            normadb_types::Permission::Read,
            normadb_types::Permission::Write,
            normadb_types::Permission::Review,
            normadb_types::Permission::Admin,
            normadb_types::Permission::Erase,
        ],
    )
    .unwrap()
}

#[tokio::test]
async fn initial_rejected_requires_import_mode_and_admin() {
    let db = db(KT).await;
    let b = B::new().node("/s/1", "section", json!({})).version(
        "v",
        "/s/1",
        "Section text.",
        json!({
            "state": {"valid_from": "2000-01-01", "lifecycle": "rejected", "tier": "reviewed"}
        }),
    );
    let e = assert_rule(db.commit(&b).await, ErrorCode::InvariantViolation, "K7");
    assert!(e.details()[0].message.contains("cannot start rejected"));
    let mut import = b.clone();
    import.0.meta.import = true;
    let e = db.commit(&import).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Forbidden);

    let o =
        db.c.stage_build_and_commit(&import.0, &admin_identity())
            .await
            .unwrap();
    let v = o.assigned.versions["v"].get();
    let vid = VersionId::new(v).unwrap();
    let snap = db.snap().await;
    let row = snap.version_content(vid).unwrap();
    assert_eq!(row.created_by.as_deref(), Some("admin"));
    assert_eq!(row.created_tx, o.tx);
    assert_eq!(row.variant, "en");
    let s = snap.version_state(vid).unwrap();
    assert_eq!(s.lifecycle, Lifecycle::Rejected);
    assert_eq!((s.tx, s.tier.as_str()), (o.tx, "reviewed"));
    assert_eq!(s.batch_id, import.id().as_str());
    assert_eq!(
        (s.correction.as_deref(), s.state_note.as_deref()),
        (None, None)
    );
    assert!(snap.reviews(TargetType::Version, v).is_empty());
    let verify = B::new()
        .change("version", v, json!({"lifecycle": "verified"}))
        .approve_id("version", v);
    assert_rule(
        db.commit(&verify).await,
        ErrorCode::InvariantViolation,
        "K7",
    );
}

#[tokio::test]
async fn import_mode_allows_rejected_edges_too() {
    let db = db(KT).await;
    let mut import = B::new()
        .node("/s/1", "section", json!({}))
        .node("/t/1", "entity", json!({}))
        .edge(
            "e",
            "tags",
            "/s/1",
            "/t/1",
            json!({
                "state": {"valid_from": "2000-01-01", "lifecycle": "rejected", "tier": "machine"}
            }),
        );
    import.0.meta.import = true;
    let o =
        db.c.stage_build_and_commit(&import.0, &admin_identity())
            .await
            .unwrap();
    let eid = normadb_types::EdgeId::new(o.assigned.edges["e"].get()).unwrap();
    let snap = db.snap().await;
    let s = snap.edge_state(eid).unwrap();
    assert_eq!(s.lifecycle, Lifecycle::Rejected);
    assert_eq!(s.tx, o.tx);
    assert_eq!(s.batch_id, import.id().as_str());
    assert_eq!(
        snap.edge_content(eid).unwrap().created_by.as_deref(),
        Some("admin")
    );
}

#[tokio::test]
async fn import_mode_allows_initial_rejected_through_the_wal() {
    let db = db(KT).await;
    let mut import = B::new().node("/s/1", "section", json!({})).version(
        "v",
        "/s/1",
        "Section text.",
        json!({
            "state": {"valid_from": "2000-01-01", "lifecycle": "rejected", "tier": "reviewed"}
        }),
    );
    import.0.meta.import = true;
    let op = normadb_write::commit::GroupOp::new(import.0.clone(), admin_identity());
    let o = db.c.commit_wal_batch(op).await.unwrap();
    let v = o.assigned.versions["v"].get();
    let snap = db.c.snapshot().await.unwrap();
    let s = snap.version_state(VersionId::new(v).unwrap()).unwrap();
    assert_eq!(s.lifecycle, Lifecycle::Rejected);
    assert_eq!(s.tx, o.tx);
    assert_eq!(s.batch_id, import.id().as_str());
}

#[tokio::test]
async fn apply_moves_a_mention_and_keeps_its_resolution() {
    let db = db(KT).await;
    let mention = |r: &str, at: u32| {
        json!({"ref": r, "version": {"ref": "s"}, "byte_start": at, "byte_len": 4,
               "surface": "text", "source": source("https://example.org/m"),
               "resolution": {"node": "/s/1", "confidence": 8000, "lifecycle": "proposed"}})
    };
    let o = db
        .ok(&B::new()
            .node("/s/1", "section", json!({}))
            .version("s", "/s/1", "text text", json!({}))
            .mention(mention("a", 0))
            .mention(mention("b", 5)))
        .await;
    let [a, b] = ["a", "b"].map(|r| o.assigned.mentions[r]);
    let node = db.snap().await.mention_target(a);
    assert!(node.is_some());
    let out = db
        .reviews(
            &bob(),
            &[
                (TargetType::Mention, a.get(), "approve", None),
                (TargetType::Mention, b.get(), "reject", None),
            ],
            true,
        )
        .await
        .unwrap();
    assert!(out.targets[0].verified);
    assert!(out.targets[1].blocked_by_reject);
    assert_eq!(out.rejected.len(), 1);
    let snap = db.snap().await;
    for (m, lifecycle) in [(a, Lifecycle::Verified), (b, Lifecycle::Rejected)] {
        let s = snap.mention_state(m).unwrap();
        assert_eq!(
            (s.lifecycle, s.node_id, s.confidence),
            (lifecycle, node, 8000)
        );
        assert_eq!(snap.reviews(TargetType::Mention, m.get()).len(), 1);
    }
    assert_eq!(db.head().await.summary.state_changes, 2);
}
