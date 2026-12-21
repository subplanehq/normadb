use normadb_client::{
    chunk_paragraphs, ChangeSet, CompactRequest, ErasureTarget, ErrorKind, InputEdge, InputState,
    Lifecycle, MissingPolicy, MutateStateChange, ReviewItem, RollbackRequest, StatePatchSet,
    SyncEdge, SyncItem, SyncRequest, SyncScopeFilter, TargetId, VerifyCheck,
};
use serde_json::{json, Value};

use crate::{not_found, ok, outcome_json, pack_json, src, Mock, BIG};

fn seed(cs: &mut ChangeSet) -> (normadb_client::VersionRef, normadb_client::EdgeRef) {
    cs.node("/s", "statute_section", "us/ny").unwrap();
    let v = cs
        .version("/s", "text", src(), InputState::tier("machine"))
        .unwrap()
        .passages(chunk_paragraphs("text"))
        .unwrap();
    let e = cs
        .edge(InputEdge::new(
            "cites",
            "/s",
            "/t",
            src(),
            InputState::tier("machine"),
        ))
        .unwrap();
    (v, e)
}

#[tokio::test]
async fn mutate_sends_the_changeset_with_a_generated_key() {
    let m = Mock::start(|_| ok(outcome_json(json!({})))).await;
    let db = m.client().database("d");
    let mut cs = ChangeSet::new("alice").expected_head_tx(BIG);
    let (v, e) = seed(&mut cs);
    cs.state_change(
        MutateStateChange::from(normadb_client::InputStateChange::new(
            TargetId::version(BIG),
            StatePatchSet {
                lifecycle: Some(Lifecycle::Retracted),
                ..Default::default()
            },
        ))
        .expect_state_hash("abc"),
    )
    .unwrap();
    let out = db.mutate(&cs).await.unwrap();
    assert_eq!(out.tx, BIG);
    let h = out.version(&v).unwrap();
    assert_eq!((h.id, h.state_hash.as_str()), (BIG, "h1"));
    let eh = out.edge(&e).unwrap();
    assert_eq!((eh.id, eh.state_hash.as_str()), (5, "h2"));
    assert_eq!(out.node("/s"), Some(7));
    assert_eq!(out.version_state_hash(BIG).unwrap(), "h1");
    let other = ChangeSet::new("x")
        .version("/s", "t", src(), InputState::tier("m"))
        .map(|v| v.with_ref("zzz").unwrap().reference());
    assert!(out.version(&other.unwrap()).is_err(), "not of this commit");

    db.mutate(&cs).idempotency_key("ed-7f3a").await.unwrap();
    let seen = m.seen();
    let generated = seen[0].key().unwrap();
    assert_eq!(generated.len(), 36, "a UUIDv4: {generated}");
    assert_eq!(seen[1].key().as_deref(), Some("ed-7f3a"));
    let b = seen[0].json();
    assert!(b.get("idempotency_key").is_none(), "the key is a header");
    assert_eq!(b["producer"], "alice");
    assert_eq!(b["expected_head_tx"], json!(BIG));
    assert_eq!(b["versions"][0]["ref"], "~v1");
    assert_eq!(
        b["versions"][0]["passages"],
        json!([{"byte_start": 0, "byte_len": 4}])
    );
    assert_eq!(b["edges"][0]["ref"], "~e2");
    assert_eq!(
        b["state_changes"][0],
        json!({"target": {"type": "version", "id": BIG}, "set": {"lifecycle": "retracted"},
            "expect_state_hash": "abc"})
    );
}

#[tokio::test]
async fn interactive_writes_send_their_shapes() {
    let m = Mock::start(|s| match (s.method.as_str(), s.path.as_str()) {
        ("PATCH", p) if p.ends_with("/state") => ok(outcome_json(json!({"kind": "state"}))),
        ("POST", p) if p.ends_with("/retract") => ok(outcome_json(json!({"kind": "state"}))),
        ("POST", "/v1/db/d/mutate") => ok(outcome_json(json!({}))),
        ("POST", "/v1/db/d/reviews") => ok(json!({"tx": 9, "manifest_sha256": "m",
            "batch_id": "01JB", "kind": "state", "idempotent_replay": true,
            "review_ids": [BIG], "assigned": {}, "triggered": 0,
            "state_hashes": {"versions": {"1": "h"}, "edges": {}},
            "targets": [{"target_type": "version", "target_id": 1, "verified": true,
                "remaining_approvals": 0, "blocked_by_reject": false}],
            "rejected": [{"type": "edge", "id": 5}]})),
        ("POST", "/v1/db/d/erase") => ok(json!({"tx": 10, "manifest_sha256": "m",
            "batch_id": "01JE", "idempotent_replay": false})),
        _ => not_found(),
    })
    .await;
    let db = m.client().database("d");
    db.update_version_state(BIG)
        .tier("counsel")
        .expect_tx(3)
        .expect_state_hash("h1")
        .await
        .unwrap();
    db.update_edge_state(5)
        .valid_to("2024-10-01")
        .end_asserted_at("2025-02-01")
        .clear_asserted_at()
        .correction("entered open")
        .idempotency_key("pe-1")
        .await
        .unwrap();
    db.retract_version(BIG).note("wrong").await.unwrap();
    db.retract_edge(5).idempotency_key("re-1").await.unwrap();
    let rv = db
        .review(
            ReviewItem::approve(TargetId::version(1))
                .tier("counsel")
                .expect_state_hash("h"),
        )
        .and(ReviewItem::reject(TargetId::edge(5)))
        .apply(true)
        .idempotency_key("rv-1")
        .await
        .unwrap();
    assert!(rv.idempotent_replay);
    assert_eq!(rv.review_ids, vec![BIG]);
    assert_eq!(rv.rejected, vec![TargetId::edge(5)]);
    let er = db
        .erase(
            [ErasureTarget::node(7), ErasureTarget::node_attrs(8)],
            "gdpr",
        )
        .idempotency_key("er-1")
        .await
        .unwrap();
    assert_eq!(er.extra["idempotent_replay"], json!(false));
    db.resolve_mention(5, "/s").await.unwrap();
    db.redirect_node("/old", "/s").await.unwrap();

    let seen = m.seen();
    assert_eq!(seen[0].method, "PATCH");
    assert_eq!(seen[0].path, format!("/v1/db/d/versions/{BIG}/state"));
    assert_eq!(
        seen[0].json(),
        json!({"set": {"tier": "counsel"}, "expect_tx": 3, "expect_state_hash": "h1"})
    );
    assert_eq!(seen[0].key(), None, "no key unless asked");
    assert_eq!(seen[1].path, "/v1/db/d/edges/5/state");
    assert_eq!(
        seen[1].json()["set"],
        json!({"valid_to": "2024-10-01", "asserted_at": null, "end_asserted_at": "2025-02-01"})
    );
    assert_eq!(seen[1].json()["correction"], "entered open");
    assert_eq!(seen[1].key().as_deref(), Some("pe-1"));
    assert_eq!(seen[2].path, format!("/v1/db/d/versions/{BIG}/retract"));
    assert_eq!(seen[2].json(), json!({"note": "wrong"}));
    assert_eq!(seen[3].key().as_deref(), Some("re-1"));
    let r = seen[4].json();
    assert_eq!(r["apply"], true);
    assert_eq!(r["reviews"].as_array().unwrap().len(), 2);
    assert_eq!(seen[4].key().as_deref(), Some("rv-1"));
    assert_eq!(
        seen[5].json(),
        json!({"targets": [{"type": "node", "id": 7}, {"type": "node_attrs", "id": 8}],
            "reason": "gdpr"})
    );
    assert_eq!(seen[5].key().as_deref(), Some("er-1"));
    assert_eq!(
        seen[6].json()["resolutions"],
        json!([{"mention": 5, "node": "/s"}])
    );
    assert!(seen[6].key().is_some(), "one-row mutations are keyed");
    assert_eq!(
        seen[7].json()["redirects"],
        json!([{"node": "/old", "to": "/s"}])
    );
}

#[tokio::test]
async fn withdrawals_patch_the_lifecycle_to_rejected() {
    let m = Mock::start(|s| match (s.method.as_str(), s.path.as_str()) {
        ("PATCH", p) if p.ends_with("/state") => ok(outcome_json(json!({"kind": "state"}))),
        _ => not_found(),
    })
    .await;
    let db = m.client().database("d");
    db.withdraw_version(BIG)
        .state_note("superseded draft")
        .expect_state_hash("h1")
        .idempotency_key("w-1")
        .await
        .unwrap();
    db.withdraw_edge(6).expect_tx(3).await.unwrap();
    let seen = m.seen();
    assert_eq!(seen[0].method, "PATCH");
    assert_eq!(seen[0].path, format!("/v1/db/d/versions/{BIG}/state"));
    assert_eq!(
        seen[0].json(),
        json!({"set": {"lifecycle": "rejected"}, "state_note": "superseded draft",
            "expect_state_hash": "h1", "idempotency_key": "w-1"})
    );
    assert_eq!(seen[0].key().as_deref(), Some("w-1"));
    assert_eq!(seen[1].path, "/v1/db/d/edges/6/state");
    assert_eq!(
        seen[1].json(),
        json!({"set": {"lifecycle": "rejected"}, "expect_tx": 3})
    );
}

#[tokio::test]
async fn writes_validate_locally_before_any_request() {
    let m = Mock::start(|_| {
        (
            409,
            vec![("x-normadb-tx", "41".into())],
            json!({"error": {"code": "conflict", "message": "stale",
                "details": [{"rule": "expect_state_hash", "message": "changed"}]}})
            .to_string(),
        )
    })
    .await;
    let db = m.client().database("d");
    let e = db.mutate(&ChangeSet::new("alice")).await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Validation);
    let mut row = ChangeSet::new("alice");
    row.node("/s", "k", "us").unwrap();
    let long = "k".repeat(129);
    for bad in ["", "tab\there", "é", long.as_str()] {
        let e = db.mutate(&row).idempotency_key(bad).await.unwrap_err();
        assert_eq!(e.kind(), ErrorKind::Validation, "{bad:?}");
    }
    let e = db
        .update_version_state(1)
        .end_asserted_at("2025-01-01")
        .await
        .unwrap_err();
    assert!(e.has_rule("K14"), "{e}");
    let e = db
        .update_version_state(1)
        .valid_to("2024-01-01")
        .correction(" ")
        .await
        .unwrap_err();
    assert_eq!(e.rule(), Some("K13"));
    let e = db
        .update_edge_state(1)
        .clear_valid_to()
        .end_asserted_at("2025-01-01")
        .await
        .unwrap_err();
    assert_eq!(e.code(), "invariant_violation");
    assert!(db.erase([ErasureTarget::node(1)], " ").await.is_err());
    assert!(m.seen().is_empty());

    let e = db
        .retract_version(1)
        .expect_state_hash("h")
        .await
        .unwrap_err();
    assert_eq!((e.status(), e.code()), (Some(409), "conflict"));
    assert!(e.has_rule("expect_state_hash"));
    assert_eq!(e.tx(), Some(41));
    let e = db
        .sync(SyncRequest::upsert(vec![SyncItem::node("/s", "k", "us")]))
        .await
        .unwrap_err();
    assert_eq!(e.code(), "conflict");
}

#[tokio::test]
async fn sync_keys_every_call() {
    let m = Mock::start(|s| {
        let dry = s.path.ends_with("/bulk");
        ok(json!({"tx": if dry { Value::Null } else { json!(BIG) },
            "manifest_sha256": if dry { Value::Null } else { json!("m") },
            "batch_id": "01JS", "dry_run": dry, "idempotent_replay": false,
            "counts": {"nodes_added": 1, "versions_added": 1, "versions_superseded": 0,
                "versions_state_updated": 0, "versions_retracted": 2, "versions_voided": 0,
                "versions_unchanged": 0, "edges_added": 0, "edges_state_updated": 0,
                "edges_retracted": 0, "edges_closed": 0, "edges_unchanged": 0},
            "assigned": {"nodes": {"/s": 7}, "versions": {"/s#en": BIG}, "edges": {},
                "mentions": {}},
            "state_hashes": [{"target_type": "version", "target_id": BIG, "state_hash": "h"}],
            "triggered": 0, "violations": []}))
    })
    .await;
    let db = m.client().database("d");
    let item = SyncItem::node("/s", "statute_section", "us/ny")
        .variant("en")
        .version(
            "text",
            src(),
            InputState::tier("machine").valid_from("2020-01-01"),
        );
    let req = SyncRequest::scoped_reconcile(
        vec![item],
        SyncScopeFilter::uri_prefix("/s"),
        MissingPolicy::CloseValidTo {
            valid_to: "2024-01-01".into(),
            end_asserted_at: None,
            correction: Some("repealed".into()),
        },
    )
    .idempotency_key("sync-1")
    .edge(SyncEdge::new("cites", "/s", "/t", src(), InputState::tier("machine")).sync_key("a"));
    let out = db.sync(req).await.unwrap();
    assert_eq!(out.tx, Some(BIG));
    assert_eq!(out.version("/s", "en"), Some(BIG));
    assert_eq!(out.counts.versions_retracted, 2);
    let dry = db
        .sync(SyncRequest::upsert(Vec::new()).dry_run(true))
        .bulk()
        .await
        .unwrap();
    assert!(dry.dry_run);
    let seen = m.seen();
    assert_eq!(seen[0].path, "/v1/db/d/sync");
    assert_eq!(seen[0].key().as_deref(), Some("sync-1"));
    let b = seen[0].json();
    assert_eq!(b["idempotency_key"], "sync-1");
    assert_eq!(b["mode"], "scoped_reconcile");
    assert_eq!(
        b["missing_policy"],
        json!({"action": "close_valid_to", "valid_to": "2024-01-01", "correction": "repealed"})
    );
    assert_eq!(b["edges"][0]["sync_key"], "a");
    assert_eq!(seen[1].path, "/v1/db/d/sync/bulk");
    let generated = seen[1].key().unwrap();
    assert_eq!(
        seen[1].json(),
        json!({"dry_run": true, "idempotency_key": generated}),
        "a generated key goes in the body and the header"
    );
}

#[tokio::test]
async fn drafts_namespace() {
    let m = Mock::start(|s| match (s.method.as_str(), s.path.as_str()) {
        ("POST", "/v1/db/d/drafts") => (
            201,
            vec![],
            json!({"draft_id": "dr 1", "draft_rev": 1, "owner_principal": "alice",
                "updated_at": 1_700_000_000_000_000i64})
            .to_string(),
        ),
        ("GET", "/v1/db/d/drafts") => ok(json!({"drafts": [{"draft_id": "dr 1", "draft_rev": 2,
            "owner_principal": "alice", "acl": {"allow": ["public"], "deny": ["public"]},
            "updated_at": 5}]})),
        ("GET", "/v1/db/d/drafts/dr%201") => ok(json!({"draft_id": "dr 1", "draft_rev": 2,
            "owner_principal": "alice", "acl": {"allow": ["public"], "deny": []}, "updated_at": 5,
            "payload": {"producer": "alice", "nodes": [{"uri": "/s", "kind": "k", "scope": "us"}]}})),
        ("PUT", "/v1/db/d/drafts/dr%201") => ok(json!({"draft_id": "dr 1", "draft_rev": 3,
            "owner_principal": "alice", "acl": {"allow": ["public"], "deny": []}, "updated_at": 6})),
        ("DELETE", "/v1/db/d/drafts/dr%201") => ok(json!({"draft_id": "dr 1", "deleted": true})),
        ("POST", "/v1/db/d/drafts/dr%201/preview") if s.body.contains("query") => ok(pack_json()),
        ("POST", "/v1/db/d/drafts/dr%201/preview") => ok(json!({"draft_id": "dr 1",
            "draft_rev": 3, "valid": false, "code": "invariant_violation", "message": "bad",
            "violations": [{"rule": "K9", "message": "overlap"}], "triggered": 0})),
        ("POST", "/v1/db/d/drafts/dr%201/submit") => ok(outcome_json(json!({
            "draft_id": "dr 1", "draft_deleted": true}))),
        _ => not_found(),
    })
    .await;
    let db = m.client().database("d");
    let drafts = db.drafts();
    let mut cs = ChangeSet::new("alice");
    cs.node("/s", "k", "us").unwrap();
    assert_eq!(drafts.create(&cs).await.unwrap().draft_rev, 1);
    let list = drafts.list().await.unwrap();
    assert_eq!(list[0].acl.deny, vec!["public".to_owned()]);
    let draft = drafts.get("dr 1").await.unwrap();
    assert_eq!(&draft.mutation().unwrap(), cs.request());
    assert_eq!(drafts.update("dr 1", 2, &cs).await.unwrap().draft_rev, 3);
    let preview = drafts.preview("dr 1").await.unwrap();
    assert!(!preview.valid);
    assert_eq!(preview.violations[0].rule.as_deref(), Some("K9"));
    let q = normadb_client::QueryRequest::text("x");
    let pack = drafts.preview_query("dr 1", &q).await.unwrap();
    assert_eq!(pack.items.len(), 1);
    assert_eq!(pack.request(), &q);
    let submitted = drafts.submit("dr 1").await.unwrap();
    assert_eq!(submitted.draft_deleted, Some(true));
    drafts
        .submit("dr 1")
        .idempotency_key("sub-1")
        .await
        .unwrap();
    assert!(drafts.delete("dr 1").await.unwrap().deleted);
    let e = drafts.create(&ChangeSet::new("alice")).await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Validation);

    let seen = m.seen();
    assert_eq!(
        seen[0].json(),
        json!({"payload": {"producer": "alice",
            "nodes": [{"uri": "/s", "kind": "k", "scope": "us"}]}})
    );
    assert_eq!(seen[3].method, "PUT");
    assert_eq!(seen[3].json()["expect_rev"], json!(2));
    assert_eq!(seen[4].json(), json!({}));
    assert_eq!(seen[5].json()["query"]["query"]["text"], "x");
    assert_eq!(seen[6].key().unwrap().len(), 36, "submit gets a key");
    assert_eq!(seen[6].json(), json!({}));
    assert_eq!(seen[7].key().as_deref(), Some("sub-1"));
    assert_eq!(seen[8].method, "DELETE");
    assert_eq!(seen.len(), 9);
}

#[tokio::test]
async fn admin_namespace() {
    let m = Mock::start(|s| match (s.method.as_str(), s.path.as_str()) {
        ("GET", "/v1/db/d/pins") => ok(json!({"pins": [{"pin_id": "p", "tx": 3,
            "created_by": "alice", "reason": "audit", "created_at": 1, "expires_at": null}]})),
        ("GET", "/v1/db/d/head") => ok(json!({"tx": 6, "manifest_sha256": "m",
            "settings": {"hidden_context": "flag"}})),
        ("PUT", "/v1/db/d/pack") => ok(json!({"tx": 5, "manifest_sha256": "m", "layout_epoch": 1,
            "pack": {"id": "legal", "version": "1.0.1", "sha256": "s"}})),
        ("PATCH", _) => ok(json!({"tx": 6, "manifest_sha256": "m",
            "settings": {"hidden_context": "flag"}})),
        ("POST", "/v1/db/d/compact") => ok(json!({"compacted": true, "tx": 7,
            "manifest_sha256": "m", "base_tx": 6, "reason": "all",
            "removed_segments": ["a", "b"], "added_segments": ["c"], "rows": 10})),
        ("POST", "/v1/db/d/verify") => ok(json!({"passed": true, "tx": 7, "checks": [
            {"check": "chain", "passed": true, "checked": 7, "issues": []}]})),
        ("POST", "/v1/db/d/rollback") => ok(json!({"tx": 8, "manifest_sha256": "m",
            "batch_id": "01JR"})),
        ("GET", "/v1/db/d/manifests/7") => ok(json!({"tx": 7, "segments": []})),
        ("GET", "/v1/db/d/views/7") => ok(json!({"db_id": "db1", "tx": 7,
            "manifest_sha256": "m", "tables": {"versions": [
                {"path": "s3://b/v.parquet", "format": "parquet", "rows": 2}]}})),
        _ => not_found(),
    })
    .await;
    let db = m.client().database("d");
    let admin = db.admin();
    assert_eq!(admin.pins().await.unwrap()[0].pin_id, "p");
    assert_eq!(
        admin.settings().await.unwrap().settings["hidden_context"],
        "flag"
    );
    assert_eq!(
        admin.update_pack("[pack]").await.unwrap().pack.version,
        "1.0.1"
    );
    assert_eq!(
        admin
            .update_settings(&json!({"hidden_context": "flag"}))
            .await
            .unwrap()
            .tx,
        Some(6)
    );
    let c = admin.compact(&CompactRequest::all()).await.unwrap();
    assert!(c.compacted);
    assert_eq!(c.removed_segments.len(), 2);
    assert!(admin.verify(&[VerifyCheck::Chain]).await.unwrap().passed);
    assert_eq!(
        admin
            .rollback(&RollbackRequest {
                batch_ids: vec!["01JB".into()],
                purge: false,
                reason: "bad import".into(),
            })
            .await
            .unwrap()
            .tx,
        8
    );
    assert_eq!(admin.manifest(7).await.unwrap()["tx"], 7);
    let view = admin.view(7).await.unwrap();
    assert_eq!(view.tables["versions"][0].path, "s3://b/v.parquet");
    let seen = m.seen();
    assert_eq!(seen[2].headers["content-type"], "application/toml");
    assert_eq!(seen[2].body, "[pack]");
    assert_eq!(seen[4].json(), json!({"all": true}));
    assert_eq!(seen[5].json(), json!({"checks": ["chain"]}));
    assert_eq!(
        seen[6].json(),
        json!({"batch_ids": ["01JB"], "reason": "bad import"})
    );
    let e = admin
        .rollback(&RollbackRequest {
            batch_ids: Vec::new(),
            purge: false,
            reason: "r".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Validation);
}

#[tokio::test]
async fn pin_reads_the_view_and_releases() {
    let m = Mock::start(|s| match (s.method.as_str(), s.path.as_str()) {
        ("GET", "/v1/db/d/head") => ok(json!({"tx": 7})),
        ("POST", "/v1/db/d/pins") => (
            201,
            vec![],
            json!({"pin_id": s.json()["pin_id"], "tx": 7, "created_by": "alice",
                "reason": "export", "created_at": 1, "expires_at": null})
            .to_string(),
        ),
        ("GET", "/v1/db/d/views/7") => ok(json!({"db_id": "db1", "tx": 7,
            "manifest_sha256": "m", "tables": {
                "versions": [{"path": "s3://b/v1.parquet", "format": "parquet", "rows": 2},
                             {"path": "s3://b/v.nrmx", "format": "nrmx", "rows": 0},
                             {"path": "s3://b/v2.parquet", "format": "parquet", "rows": 1}]}})),
        ("DELETE", _) => (204, vec![], String::new()),
        _ => not_found(),
    })
    .await;
    let db = m.client().database("d");
    let snap = db.pin().reason("export").await.unwrap();
    assert_eq!(snap.tx(), 7);
    assert_eq!(
        snap.parquet_files("versions"),
        vec!["s3://b/v1.parquet", "s3://b/v2.parquet"]
    );
    assert!(snap.parquet_files("edges").is_empty());
    assert_eq!(snap.view().manifest_sha256, "m");
    let pin_id = snap.pin().pin_id.clone();
    assert!(pin_id.starts_with("sdk-"), "{pin_id}");
    snap.release().await.unwrap();
    let seen = m.seen();
    assert_eq!(seen[1].json()["tx"], 7);
    assert_eq!(seen[1].json()["reason"], "export");
    assert_eq!(seen[3].method, "DELETE");
    assert_eq!(seen[3].path, format!("/v1/db/d/pins/{pin_id}"));
}
