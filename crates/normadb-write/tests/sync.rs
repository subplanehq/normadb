//! Declarative scoped sync (D47): upserts, update strategies, scoped
//! reconciliation, dry runs, idempotency and edge reconciliation.

#![expect(
    clippy::unwrap_used,
    reason = "test helpers must abort the test on a failed step"
)]

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use common::{alice, assert_rule, db, source, unit, Db, B, KT};
use normadb_canonical::decode_wal_parquet;
use normadb_pack::DomainPack;
use normadb_store::{DatabaseStore, ObjectStoreClient, RequestCounts, RequestKind};
use normadb_types::{
    CommitKind, Day, EdgeId, ErrorCode, Identity, Lifecycle, NodeId, Result, VersionId, VersionKey,
    DAY_MAX,
};
use normadb_write::build::{
    load_segment_data, row_of, CompactSnapshot, LoadScope, SegmentData, SnapshotView,
};
use normadb_write::commit::{
    create_database, execute_sync_bulk, execute_sync_bulk_with, execute_sync_wal,
    is_retryable_conflict, plan_sync, plan_sync_as, sync_batch_id, sync_request_digest, Committer,
    GroupCommitter, GroupOp, StageOptions, SyncCounts, SyncOutcome, SyncRequest,
    IDEMPOTENCY_MISMATCH_RULE, MAX_IDEMPOTENCY_KEY_BYTES, MAX_WAL_ATTEMPTS,
    REQUEST_DIGESTS_SUMMARY_KEY,
};
use serde_json::{json, Value};

struct Env {
    store: Arc<DatabaseStore>,
    c: Arc<Committer>,
    g: GroupCommitter,
}

impl Env {
    async fn new() -> Self {
        let Db { store, c, .. } = db(KT).await;
        let c = Arc::new(c);
        let g = GroupCommitter::new(Arc::clone(&c));
        Self { store, c, g }
    }

    async fn sync(&self, req: &SyncRequest) -> Result<SyncOutcome> {
        execute_sync_wal(&self.g, &self.c, req, &alice()).await
    }

    async fn ok(&self, req: &SyncRequest) -> SyncOutcome {
        self.sync(req).await.unwrap()
    }

    async fn head_tx(&self) -> u64 {
        self.store.read_head(None).await.unwrap().0.tx.get()
    }

    async fn snap(&self) -> Arc<CompactSnapshot> {
        self.c.snapshot().await.unwrap()
    }
}

fn merged(mut base: Value, extra: Value) -> Value {
    if let (Value::Object(a), Value::Object(b)) = (&mut base, extra) {
        for (k, v) in b {
            a.insert(k, v);
        }
    }
    base
}

fn state(extra: Value) -> Value {
    merged(
        json!({"valid_from": "2000-01-01", "tier": "machine", "lifecycle": "verified"}),
        extra,
    )
}

fn item(uri: &str, text: &str, st: Value) -> Value {
    json!({
        "uri": uri,
        "kind": "section",
        "text": text,
        "source": source(&format!("https://example.org{uri}")),
        "state": state(st),
    })
}

fn edge(kind: &str, src: &str, dst: &str, extra: Value) -> Value {
    merged(
        json!({
            "kind": kind,
            "src_uri": src,
            "dst_uri": dst,
            "source": source("https://example.org/edges"),
            "state": {
                "valid_from": "2000-01-01",
                "asserted_at": "2001-01-01",
                "tier": "machine",
                "lifecycle": "verified"
            },
        }),
        extra,
    )
}

fn req(v: Value) -> SyncRequest {
    serde_json::from_value(v).unwrap()
}

fn day(s: &str) -> Day {
    Day::parse_iso(s).unwrap()
}

fn node(snap: &dyn SnapshotView, uri: &str) -> NodeId {
    snap.resolve_uri(uri).unwrap()
}

fn versions(snap: &dyn SnapshotView, uri: &str) -> Vec<VersionId> {
    let mut v: Vec<VersionId> = snap.versions_of_node(node(snap, uri)).collect();
    v.sort_unstable();
    v
}

fn lifecycle(snap: &dyn SnapshotView, v: VersionId) -> Lifecycle {
    snap.version_state(v).unwrap().lifecycle
}

fn resolution(snap: &CompactSnapshot, uri: &str) -> usize {
    let n = node(snap, uri);
    let key = VersionKey::new(n, "");
    snap.versions_of_key(&key)
        .filter(|&v| {
            snap.version_state(v)
                .is_some_and(|s| s.lifecycle == Lifecycle::Verified)
                && !snap.version_withdrawn(v)
        })
        .count()
}

fn edges_from(snap: &dyn SnapshotView, uri: &str) -> Vec<EdgeId> {
    let n = node(snap, uri);
    let mut out: Vec<EdgeId> = snap
        .edges()
        .filter_map(|(id, e)| row_of(e).filter(|r| r.src_node == n).map(|_| id))
        .collect();
    out.sort_unstable();
    out
}

fn seed(uris: &[&str], st: &Value) -> SyncRequest {
    req(json!({
        "items": uris
            .iter()
            .map(|u| item(u, &format!("Text of {u}."), st.clone()))
            .collect::<Vec<_>>()
    }))
}

#[tokio::test]
async fn upsert_creates_everything_and_identical_repeats_commit_nothing() {
    let env = Env::new().await;
    let r = req(json!({
        "items": [
            merged(
                item("/s/1", "Section one text.", json!({})),
                json!({"passages": [
                    {"seq": 0, "byte_start": 0, "byte_len": 7, "vectors": {"default": unit(0, 8)}},
                    {"seq": 1, "byte_start": 8, "byte_len": 9, "vectors": {"default": unit(1, 8)}}
                ]}),
            ),
            item("/s/2", "Section two text.", json!({})),
            {"uri": "/e/1", "kind": "entity", "node_attrs": {"code": "A"}}
        ],
        "edges": [edge("refines", "/s/1", "/s/2", json!({}))]
    }));
    let first = env.ok(&r).await;
    assert!(first.tx.is_some());
    assert_eq!(first.counts.nodes_added, 3);
    assert_eq!(first.counts.versions_added, 2);
    assert_eq!(first.counts.edges_added, 1);
    assert_eq!(first.assigned.versions.len(), 2);
    assert_eq!(first.assigned.edges.len(), 1);
    assert!(first.violations.is_empty());
    let snap = env.snap().await;
    assert_eq!(versions(&*snap, "/s/1").len(), 1);
    assert_eq!(edges_from(&*snap, "/s/1").len(), 1);
    assert!(snap.resolve_uri("/e/1").is_some());
    assert_eq!(resolution(&snap, "/s/1"), 1);
    let head = env.head_tx().await;
    for _ in 0..10 {
        let again = env.ok(&r).await;
        assert_eq!(again.tx.map(|t| t.get()), Some(head));
        assert!(again.batch_id.is_none());
        assert_eq!(again.counts.versions_unchanged, 2);
        assert_eq!(again.counts.edges_unchanged, 1);
        assert_eq!(again.counts.nodes_added, 0);
        assert_eq!(again.counts.versions_added, 0);
    }
    assert_eq!(env.head_tx().await, head);
    let snap = env.snap().await;
    assert_eq!(resolution(&snap, "/s/1"), 1);
    assert_eq!(resolution(&snap, "/s/2"), 1);
    assert_eq!(versions(&*snap, "/s/1").len(), 1);
    assert_eq!(edges_from(&*snap, "/s/1").len(), 1);
}

#[tokio::test]
async fn a_state_only_change_updates_the_same_version() {
    let env = Env::new().await;
    env.ok(&seed(&["/s/1"], &json!({}))).await;
    let before = versions(&*env.snap().await, "/s/1");
    let out = env
        .ok(&seed(&["/s/1"], &json!({"flags": ["disputed"]})))
        .await;
    assert_eq!(out.counts.versions_state_updated, 1);
    assert_eq!(out.counts.versions_added, 0);
    assert_eq!(out.state_hashes.len(), 1);
    assert_eq!(out.state_hashes[0].target_id, before[0].get());
    let snap = env.snap().await;
    assert_eq!(versions(&*snap, "/s/1"), before);
    let st = snap.version_state(before[0]).unwrap();
    assert_ne!(st.flags.0 & (1 << 8), 0);
    let back = env.ok(&seed(&["/s/1"], &json!({}))).await;
    assert_eq!(back.counts.versions_state_updated, 1);
    let snap = env.snap().await;
    let st = snap.version_state(before[0]).unwrap();
    assert_eq!(st.flags.0 & (1 << 8), 0);
}

#[tokio::test]
async fn supersede_adds_dated_amendments_and_k9_rejects_the_same_day() {
    let env = Env::new().await;
    env.ok(&req(
        json!({"items": [item("/s/1", "Original.", json!({"asserted_at": "2001-01-01"}))]}),
    ))
    .await;
    let out = env
        .ok(&req(json!({"items": [item(
            "/s/1",
            "Amended.",
            json!({"valid_from": "2005-01-01", "asserted_at": "2005-01-01"})
        )]})))
        .await;
    assert_eq!(out.counts.versions_superseded, 1);
    assert_eq!(out.counts.versions_added, 1);
    let snap = env.snap().await;
    assert_eq!(resolution(&snap, "/s/1"), 2);
    assert!(versions(&*snap, "/s/1")
        .iter()
        .all(|v| lifecycle(&*snap, *v) == Lifecycle::Verified));
    let same_day = req(json!({"items": [item(
        "/s/1",
        "Amended again.",
        json!({"valid_from": "2006-01-01", "asserted_at": "2005-01-01"})
    )]}));
    assert_rule(
        env.sync(&same_day).await,
        ErrorCode::InvariantViolation,
        "K9",
    );
    assert_eq!(resolution(&*env.snap().await, "/s/1"), 2);
}

#[tokio::test]
async fn supersede_counts_a_replacement_that_shadows_nothing_as_added() {
    let env = Env::new().await;
    env.ok(&seed(&["/s/1"], &json!({"lifecycle": "proposed"})))
        .await;
    let amended = json!({"valid_from": "2005-01-01", "asserted_at": "2005-01-01"});
    let out = env
        .ok(&req(json!({"items": [item("/s/1", "Amended.", amended)]})))
        .await;
    assert_eq!(out.counts.versions_superseded, 0, "{:?}", out.counts);
    assert_eq!(out.counts.versions_added, 1);

    env.ok(&seed(&["/s/2"], &json!({"asserted_at": "2001-01-01"})))
        .await;
    let proposed = json!({"valid_from": "2005-01-01", "asserted_at": "2005-01-01",
                          "lifecycle": "proposed"});
    let out = env
        .ok(&req(json!({"items": [item("/s/2", "Amended.", proposed)]})))
        .await;
    assert_eq!(out.counts.versions_superseded, 0, "{:?}", out.counts);
    assert_eq!(out.counts.versions_added, 1);
    let snap = env.snap().await;
    assert_eq!(versions(&*snap, "/s/1").len(), 2);
    assert_eq!(versions(&*snap, "/s/2").len(), 2);
}

#[tokio::test]
async fn close_and_replace_closes_undated_versions_and_retracts_on_the_same_day() {
    let env = Env::new().await;
    env.ok(&seed(&["/s/1"], &json!({}))).await;
    let first = versions(&*env.snap().await, "/s/1")[0];
    let out = env
        .ok(&req(json!({
            "update_strategy": "close_and_replace",
            "items": [item("/s/1", "Replaced.", json!({"valid_from": "2010-01-01"}))]
        })))
        .await;
    assert_eq!(out.counts.versions_superseded, 1);
    assert_eq!(out.counts.versions_added, 1);
    let snap = env.snap().await;
    assert_eq!(
        snap.version_state(first).unwrap().valid_to,
        day("2010-01-01")
    );
    let all = versions(&*snap, "/s/1");
    assert_eq!(all.len(), 2);
    let second = all[1];
    let out = env
        .ok(&req(json!({
            "update_strategy": "close_and_replace",
            "items": [item("/s/1", "Replaced again.", json!({"valid_from": "2010-01-01"}))]
        })))
        .await;
    assert_eq!(out.counts.versions_retracted, 1);
    assert_eq!(out.counts.versions_added, 1);
    let snap = env.snap().await;
    assert_eq!(lifecycle(&*snap, second), Lifecycle::Retracted);
    assert_eq!(versions(&*snap, "/s/1").len(), 3);
}

#[tokio::test]
async fn retract_and_replace_survives_ten_same_day_edits() {
    let env = Env::new().await;
    let edit = |n: usize| {
        req(json!({
            "update_strategy": "retract_and_replace",
            "items": [item("/s/1", &format!("Edit {n}."), json!({"asserted_at": "2001-01-01"}))]
        }))
    };
    env.ok(&edit(0)).await;
    for n in 1..=10 {
        let out = env.ok(&edit(n)).await;
        assert_eq!(out.counts.versions_retracted, 1, "edit {n}");
        assert_eq!(out.counts.versions_added, 1, "edit {n}");
    }
    let snap = env.snap().await;
    let all = versions(&*snap, "/s/1");
    assert_eq!(all.len(), 11);
    assert_eq!(resolution(&snap, "/s/1"), 1);
    let live = all
        .iter()
        .filter(|v| lifecycle(&*snap, **v) == Lifecycle::Verified)
        .count();
    assert_eq!(live, 1);
}

#[tokio::test]
async fn scoped_reconcile_retracts_only_within_the_prefix() {
    let env = Env::new().await;
    env.ok(&seed(&["/a/1", "/a/2", "/b/1"], &json!({}))).await;
    let out = env
        .ok(&req(json!({
            "mode": "scoped_reconcile",
            "scope_filter": {"uri_prefix": "/a/"},
            "missing_policy": {"action": "retract"},
            "items": [item("/a/1", "Text of /a/1.", json!({}))]
        })))
        .await;
    assert_eq!(out.counts.versions_unchanged, 1);
    assert_eq!(out.counts.versions_retracted, 1);
    let snap = env.snap().await;
    assert_eq!(
        lifecycle(&*snap, versions(&*snap, "/a/1")[0]),
        Lifecycle::Verified
    );
    assert_eq!(
        lifecycle(&*snap, versions(&*snap, "/a/2")[0]),
        Lifecycle::Retracted
    );
    assert_eq!(
        lifecycle(&*snap, versions(&*snap, "/b/1")[0]),
        Lifecycle::Verified
    );
}

#[tokio::test]
async fn scoped_reconcile_voids_missing_keys_under_k15() {
    let env = Env::new().await;
    env.ok(&seed(
        &["/a/1", "/a/2", "/b/1"],
        &json!({"asserted_at": "2001-01-01"}),
    ))
    .await;
    let reconcile = req(json!({
        "mode": "scoped_reconcile",
        "scope_filter": {"uri_prefix": "/a/"},
        "missing_policy": {"action": "void", "valid_from": "2020-01-01", "asserted_at": "2020-01-01"},
        "items": [item("/a/1", "Text of /a/1.", json!({"asserted_at": "2001-01-01"}))]
    }));
    let out = env.ok(&reconcile).await;
    assert_eq!(out.counts.versions_voided, 1);
    assert_eq!(out.counts.versions_unchanged, 1);
    let snap = env.snap().await;
    assert_eq!(versions(&*snap, "/a/1").len(), 1);
    assert_eq!(versions(&*snap, "/b/1").len(), 1);
    let a2 = versions(&*snap, "/a/2");
    assert_eq!(a2.len(), 2);
    assert!(snap.version_content(a2[1]).unwrap().void);
    let again = env.ok(&reconcile).await;
    assert_eq!(again.counts.versions_voided, 0);
    assert!(again.batch_id.is_none());

    let cases = Env::new().await;
    cases
        .ok(&req(json!({"items": [merged(
            item("/a/c", "A case.", json!({"asserted_at": "2001-01-01"})),
            json!({"kind": "case", "node_attrs": {"date": "2000-01-01"}})
        )]})))
        .await;
    let r = cases
        .sync(&req(json!({
            "mode": "scoped_reconcile",
            "scope_filter": {"uri_prefix": "/a/"},
            "missing_policy": {"action": "void", "valid_from": "2020-01-01", "asserted_at": "2020-01-01"}
        })))
        .await;
    assert_rule(r, ErrorCode::InvariantViolation, "K15");
}

#[tokio::test]
async fn scoped_reconcile_closes_dated_versions_only_with_a_correction() {
    let env = Env::new().await;
    env.ok(&seed(
        &["/a/1", "/a/2", "/b/1"],
        &json!({"asserted_at": "2001-01-01"}),
    ))
    .await;
    let close = |correction: Value| {
        req(json!({
            "mode": "scoped_reconcile",
            "scope_filter": {"uri_prefix": "/a/"},
            "missing_policy": merged(
                json!({"action": "close_valid_to", "valid_to": "2015-01-01"}),
                correction
            ),
            "items": [item("/a/1", "Text of /a/1.", json!({"asserted_at": "2001-01-01"}))]
        }))
    };
    assert_rule(
        env.sync(&close(json!({}))).await,
        ErrorCode::InvariantViolation,
        "K13",
    );
    let out = env
        .ok(&close(json!({"correction": "withdrawn upstream"})))
        .await;
    assert_eq!(out.counts.versions_state_updated, 1);
    let snap = env.snap().await;
    let a2 = versions(&*snap, "/a/2")[0];
    assert_eq!(snap.version_state(a2).unwrap().valid_to, day("2015-01-01"));
    let b1 = versions(&*snap, "/b/1")[0];
    assert_eq!(snap.version_state(b1).unwrap().valid_to, DAY_MAX);
}

#[tokio::test]
async fn scoped_reconcile_needs_a_bounded_scope() {
    let env = Env::new().await;
    let no_filter =
        req(json!({"mode": "scoped_reconcile", "missing_policy": {"action": "retract"}}));
    let e = env.sync(&no_filter).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
    let empty = req(json!({
        "mode": "scoped_reconcile",
        "scope_filter": {"uri_prefix": ""},
        "missing_policy": {"action": "retract"}
    }));
    let e = env.sync(&empty).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
    let full = req(json!({
        "mode": "scoped_reconcile",
        "scope_filter": {"allow_full_scan": true},
        "missing_policy": {"action": "retract"}
    }));
    let out = env.ok(&full).await;
    assert!(out.batch_id.is_none());
}

#[tokio::test]
async fn dry_run_reports_counts_and_violations_without_committing() {
    let env = Env::new().await;
    env.ok(&req(
        json!({"items": [item("/s/1", "Original.", json!({"asserted_at": "2005-01-01"}))]}),
    ))
    .await;
    let head = env.head_tx().await;
    let bad = req(json!({
        "dry_run": true,
        "items": [item(
            "/s/1",
            "Amended.",
            json!({"valid_from": "2006-01-01", "asserted_at": "2005-01-01"})
        )]
    }));
    let out = env.ok(&bad).await;
    assert!(out.dry_run);
    assert!(out.tx.is_none());
    assert_eq!(out.counts.versions_added, 1);
    assert!(out
        .violations
        .iter()
        .any(|d| d.rule.as_deref() == Some("K9")));
    assert_eq!(env.head_tx().await, head);
    let good = req(json!({
        "dry_run": true,
        "items": [item(
            "/s/1",
            "Amended.",
            json!({"valid_from": "2006-01-01", "asserted_at": "2006-01-01"})
        )]
    }));
    let out = env.ok(&good).await;
    assert!(out.violations.is_empty());
    assert_eq!(out.assigned.versions.len(), 1);
    assert_eq!(env.head_tx().await, head);
    assert_eq!(versions(&*env.snap().await, "/s/1").len(), 1);
}

#[tokio::test]
async fn a_dry_run_says_what_the_commit_then_says() {
    let env = Env::new().await;
    env.ok(&req(json!({
        "items": [
            item("/s/1", "Original.", json!({"asserted_at": "2005-01-01"})),
            merged(item("/r/1", "A rule.", json!({})), json!({"kind": "rule"}))
        ],
        "edges": [edge("implements", "/r/1", "/s/1", json!({}))]
    })))
    .await;
    let head = env.head_tx().await;
    let amended = |from: &str, asserted: &str| {
        let dates = json!({"valid_from": from, "asserted_at": asserted});
        json!({"items": [item("/s/1", "Amended.", dates)]})
    };
    let dry = |body: &Value| req(merged(body.clone(), json!({"dry_run": true})));

    let bad = amended("2006-01-01", "2005-01-01");
    let said = env.ok(&dry(&bad)).await;
    assert_eq!(said.assigned.versions.len(), 1);
    let refused = env.sync(&req(bad)).await.unwrap_err();
    assert_eq!(refused.code(), ErrorCode::InvariantViolation);
    assert_eq!(said.violations, refused.details());
    let target = said.violations[0].target.as_ref().unwrap();
    assert_eq!(target["ref"], "/s/1#", "{target}");

    let unplannable = json!({
        "items": [item("/s/3", "New.", json!({"tier": "no-such-tier"}))]
    });
    let said = env.sync(&dry(&unplannable)).await.unwrap_err();
    let refused = env.sync(&req(unplannable)).await.unwrap_err();
    assert_eq!(said.param(), Some("items[0]"));
    assert_eq!(
        (said.code(), said.param(), said.details()),
        (refused.code(), refused.param(), refused.details())
    );
    assert_eq!(env.head_tx().await, head);

    let good = amended("2006-01-01", "2006-01-01");
    let said = env.ok(&dry(&good)).await;
    let done = env.ok(&req(good)).await;
    assert_eq!(said.triggered, 1);
    assert_eq!(
        (said.triggered, said.assigned),
        (done.triggered, done.assigned)
    );
}

#[tokio::test]
async fn source_sha256_matching_dedups_on_the_source_hash() {
    let env = Env::new().await;
    let with_sha = |text: &str, sha: &str| {
        let mut i = item("/s/1", text, json!({"lifecycle": "proposed"}));
        i["source"]["sha256"] = json!(sha);
        req(json!({"match_by": "source_sha256", "items": [i]}))
    };
    let a = "a".repeat(64);
    let b = "b".repeat(64);
    let out = env.ok(&with_sha("First.", &a)).await;
    assert_eq!(out.counts.versions_added, 1);
    let out = env.ok(&with_sha("First, reformatted.", &a)).await;
    assert_eq!(out.counts.versions_unchanged, 1);
    assert!(out.batch_id.is_none());
    let out = env.ok(&with_sha("Second.", &b)).await;
    assert_eq!(out.counts.versions_added, 1);
    assert_eq!(versions(&*env.snap().await, "/s/1").len(), 2);
    let missing = req(json!({
        "match_by": "source_sha256",
        "items": [item("/s/1", "No hash.", json!({}))]
    }));
    let e = env.sync(&missing).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
}

#[tokio::test]
async fn edges_reconcile_by_kind_target_and_sync_key() {
    let env = Env::new().await;
    let items = json!([
        item("/s/1", "Text of /s/1.", json!({})),
        item("/s/2", "Text of /s/2.", json!({})),
        item("/s/3", "Text of /s/3.", json!({}))
    ]);
    let keyed = edge("refines", "/s/1", "/s/2", json!({"sync_key": "a"}));
    let plain = edge("refines", "/s/1", "/s/3", json!({}));
    let first = env
        .ok(&req(json!({"items": items, "edges": [keyed, plain]})))
        .await;
    assert_eq!(first.counts.edges_added, 2);
    let again = env
        .ok(&req(json!({"items": items, "edges": [keyed, plain]})))
        .await;
    assert_eq!(again.counts.edges_unchanged, 2);
    assert!(again.batch_id.is_none());

    let closed = edge(
        "refines",
        "/s/1",
        "/s/2",
        json!({"sync_key": "a", "state": {
            "valid_from": "2000-01-01",
            "valid_to": "2010-01-01",
            "asserted_at": "2001-01-01",
            "end_asserted_at": "2010-01-02",
            "tier": "machine",
            "lifecycle": "verified"
        }}),
    );
    let out = env
        .ok(&req(json!({"items": items, "edges": [closed, plain]})))
        .await;
    assert_eq!(out.counts.edges_state_updated, 1);
    assert_eq!(out.counts.edges_unchanged, 1);
    let snap = env.snap().await;
    let ids = edges_from(&*snap, "/s/1");
    assert_eq!(ids.len(), 2);
    let keyed_id = ids
        .iter()
        .copied()
        .find(|id| {
            snap.edge_content(*id)
                .unwrap()
                .attrs
                .contains_key("sync_key")
        })
        .unwrap();
    assert_eq!(
        snap.edge_state(keyed_id).unwrap().valid_to,
        day("2010-01-01")
    );

    let heavier = edge("refines", "/s/1", "/s/3", json!({"severity": 5}));
    let out = env
        .ok(&req(json!({"items": items, "edges": [closed, heavier]})))
        .await;
    assert_eq!(out.counts.edges_retracted, 1);
    assert_eq!(out.counts.edges_added, 1);
    assert_eq!(edges_from(&*env.snap().await, "/s/1").len(), 3);

    let out = env
        .ok(&req(json!({
            "mode": "scoped_reconcile",
            "scope_filter": {"uri_prefix": "/s/1"},
            "missing_policy": {
                "action": "close_valid_to",
                "valid_to": "2012-01-01",
                "end_asserted_at": "2012-01-02"
            },
            "items": [item("/s/1", "Text of /s/1.", json!({}))],
            "edges": [closed]
        })))
        .await;
    assert_eq!(out.counts.edges_closed, 1);
    assert_eq!(out.counts.edges_unchanged, 1);
    assert_eq!(out.counts.versions_unchanged, 1);
    let snap = env.snap().await;
    let has_open = edges_from(&*snap, "/s/1").into_iter().any(|id| {
        let s = snap.edge_state(id).unwrap();
        s.lifecycle == Lifecycle::Verified && s.valid_to == DAY_MAX
    });
    assert!(!has_open);
}

#[tokio::test]
async fn an_open_edge_with_an_end_assertion_is_rejected_by_k14() {
    let env = Env::new().await;
    let r = req(json!({
        "items": [
            item("/s/1", "Text of /s/1.", json!({})),
            item("/s/2", "Text of /s/2.", json!({}))
        ],
        "edges": [edge("refines", "/s/1", "/s/2", json!({"state": {
            "valid_from": "2000-01-01",
            "asserted_at": "2001-01-01",
            "end_asserted_at": "2002-01-01",
            "tier": "machine"
        }}))]
    }));
    assert_rule(env.sync(&r).await, ErrorCode::InvariantViolation, "K14");
}

#[tokio::test]
async fn idempotency_keys_replay_the_original_commit() {
    let env = Env::new().await;
    let r = req(json!({
        "idempotency_key": "import-42",
        "items": [item("/s/1", "Once.", json!({}))]
    }));
    let first = env.ok(&r).await;
    assert!(!first.idempotent_replay);
    let again = env.ok(&r).await;
    assert!(again.idempotent_replay);
    assert_eq!(again.tx, first.tx);
    assert_eq!(again.batch_id, first.batch_id);
    assert_eq!(env.head_tx().await, first.tx.unwrap().get());
    assert_eq!(
        sync_batch_id(Some("import-42")).unwrap(),
        sync_batch_id(Some("import-42")).unwrap()
    );
    assert_eq!(
        first.batch_id,
        Some(sync_batch_id(Some("import-42")).unwrap())
    );
    for bad in [
        String::new(),
        "x".repeat(MAX_IDEMPOTENCY_KEY_BYTES + 1),
        "tab\there".to_owned(),
    ] {
        let e = sync_batch_id(Some(bad.as_str())).unwrap_err();
        assert_eq!(e.code(), ErrorCode::InvalidRequest);
    }
}

#[tokio::test]
async fn node_kind_and_attribute_drift_follow_k1_and_k3() {
    let env = Env::new().await;
    let with_attrs = |kind: &str, attrs: Value, mismatch: &str| {
        req(json!({
            "node_attrs_mismatch": mismatch,
            "items": [merged(
                item("/s/1", "Text.", json!({})),
                json!({"kind": kind, "node_attrs": attrs})
            )]
        }))
    };
    env.ok(&with_attrs("section", json!({"a": "1"}), "error"))
        .await;
    assert_rule(
        env.sync(&with_attrs("rule", json!({"a": "1"}), "error"))
            .await,
        ErrorCode::InvariantViolation,
        "K1",
    );
    assert_rule(
        env.sync(&with_attrs("section", json!({"a": "2"}), "error"))
            .await,
        ErrorCode::InvariantViolation,
        "K3",
    );
    let out = env
        .ok(&with_attrs("section", json!({"a": "2"}), "ignore"))
        .await;
    assert_eq!(out.counts.versions_unchanged, 1);
    assert!(out.batch_id.is_none());
}

#[tokio::test]
async fn the_bulk_path_plans_the_same_batch() {
    let env = Env::new().await;
    let r = seed(&["/s/1", "/s/2"], &json!({}));
    let snap = env.snap().await;
    let head = env.store.read_head(None).await.unwrap().0;
    let pack = env.store.read_pack(&head.pack).await.unwrap();
    let plan = plan_sync(&pack, &*snap, &r, &alice()).unwrap();
    assert!(!plan.is_empty);
    assert_eq!(plan.counts.versions_added, 2);
    assert_eq!(plan.batch.versions.len(), 2);
    assert_eq!(plan.batch.reviews.len(), 2);
    let out = execute_sync_bulk(&env.c, &r, &alice()).await.unwrap();
    assert_eq!(out.counts, plan.counts);
    assert_eq!(out.state_hashes.len(), 2);
    let again = execute_sync_bulk(&env.c, &r, &alice()).await.unwrap();
    assert_eq!(again.counts.versions_unchanged, 2);
    assert_eq!(again.tx, out.tx);
    assert!(again.batch_id.is_none());
}

fn spread_unit(seed: u32, dim: usize) -> Vec<f32> {
    let raw: Vec<f32> = (1..=dim)
        .map(|i| ((i as f32) * (seed as f32 + 0.37)).sin())
        .collect();
    let norm = raw.iter().map(|x| x * x).sum::<f32>().sqrt();
    raw.iter().map(|x| x / norm).collect()
}

fn base64_le(v: &[f32]) -> String {
    use base64::Engine as _;
    let bytes: Vec<u8> = v.iter().flat_map(|x| x.to_le_bytes()).collect();
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn vector_feed(encode: fn(&[f32]) -> Value) -> SyncRequest {
    let passages = |text: &str, seed: u32| {
        json!({"passages": [
            {"seq": 0, "byte_start": 0, "byte_len": 7, "vectors": {"default": encode(&spread_unit(seed, 8))}},
            {"seq": 1, "byte_start": 8, "byte_len": text.len() - 8, "vectors": {"default": encode(&spread_unit(seed + 1, 8))}}
        ]})
    };
    let a = "Section one text.";
    let b = "Section two body.";
    req(json!({
        "idempotency_key": "wire-vectors",
        "items": [
            merged(item("/s/1", a, json!({"asserted_at": "2001-01-01"})), passages(a, 3)),
            merged(item("/s/2", b, json!({"asserted_at": "2001-01-01"})), passages(b, 11)),
        ]
    }))
}

#[derive(Debug, PartialEq)]
enum Committed {
    Wal(SegmentData),
    Segment(SegmentData),
}

async fn committed_rows(env: &Env) -> Vec<Committed> {
    let head = env.store.read_head(None).await.unwrap().0;
    let mut out = Vec::new();
    for s in &head.segments {
        let rows = load_segment_data(&env.store, s, LoadScope::All)
            .await
            .unwrap();
        out.push(Committed::Segment(rows));
    }
    for w in &head.wal {
        let bytes = env.store.client().get(&w.data.path).await.unwrap();
        out.push(Committed::Wal(decode_wal_parquet(bytes).unwrap()));
    }
    out
}

#[tokio::test]
async fn base64_and_array_vectors_commit_identical_rows_and_hashes() {
    let as_array = vector_feed(|v| json!(v));
    let as_base64 = vector_feed(|v| json!(base64_le(v)));
    assert_eq!(as_array, as_base64);
    let bits = |r: &SyncRequest| -> Vec<u32> {
        r.items
            .iter()
            .flat_map(|i| &i.passages)
            .flat_map(|p| p.vectors.values().flatten())
            .map(|x| x.to_bits())
            .collect()
    };
    assert_eq!(bits(&as_array), bits(&as_base64));
    assert_eq!(bits(&as_array).len(), 32);
    let wire = serde_json::to_string(&as_base64.items[0].passages[0]).unwrap();
    assert!(wire.contains("\"default\":["), "{wire}");
    for bulk in [false, true] {
        let mut runs = Vec::new();
        for r in [&as_array, &as_base64] {
            let env = Env::new().await;
            let snap = env.snap().await;
            let head = env.store.read_head(None).await.unwrap().0;
            let pack = env.store.read_pack(&head.pack).await.unwrap();
            let plan = plan_sync(&pack, &*snap, r, &alice()).unwrap();
            let out = if bulk {
                execute_sync_bulk(&env.c, r, &alice()).await.unwrap()
            } else {
                env.ok(r).await
            };
            assert_eq!(out.counts.versions_added, 2);
            assert!(out.violations.is_empty());
            let rows = committed_rows(&env).await;
            assert!(!rows.is_empty());
            runs.push((
                plan.batch,
                out.batch_id,
                out.assigned,
                out.state_hashes,
                rows,
            ));
        }
        let base64_run = runs.pop().unwrap();
        let array_run = runs.pop().unwrap();
        assert_eq!(array_run.0, base64_run.0, "bulk={bulk}: staged batch");
        assert_eq!(array_run.1, base64_run.1, "bulk={bulk}: batch id");
        assert_eq!(array_run.2, base64_run.2, "bulk={bulk}: assigned ids");
        assert_eq!(array_run.3, base64_run.3, "bulk={bulk}: state hashes");
        assert_eq!(array_run.4, base64_run.4, "bulk={bulk}: committed rows");
    }
}

fn as_principal(name: &str) -> Identity {
    let mut id = alice();
    id.principal = name.to_owned();
    id
}

async fn bulk_with_injected_commit(
    env: &Env,
    r: &SyncRequest,
    injected: &SyncRequest,
) -> (Result<SyncOutcome>, Vec<usize>) {
    let attempts = Mutex::new(Vec::new());
    let out = execute_sync_bulk_with(&env.c, r, &alice(), |attempt| {
        let first = {
            let mut seen = attempts.lock().unwrap();
            seen.push(attempt);
            seen.len() == 1
        };
        let c = &env.c;
        async move {
            if first {
                execute_sync_bulk(c, injected, &alice()).await?;
            }
            Ok(())
        }
    })
    .await;
    (out, attempts.into_inner().unwrap())
}

/// Makes every manifest the committer sends find its number taken by
/// another writer's commit; counts them.
fn lose_every_race(raw: ObjectStoreClient, counts: &RequestCounts) -> Arc<AtomicUsize> {
    let rival = DatabaseStore::new(raw);
    let lost = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&lost);
    counts.set_faults(Some(Arc::new(move |kind, path: &str| {
        if kind == RequestKind::Put && path.contains("manifests/") {
            futures::executor::block_on(async {
                let (head, sha) = rival.read_head(None).await.unwrap();
                let mut m = (*head).clone();
                m.tx = head.tx.checked_next().unwrap();
                m.prev_sha256 = Some(sha);
                m.kind = CommitKind::State;
                m.batches = Vec::new();
                assert!(rival.commit_manifest(&m).await.unwrap().is_some());
            });
            seen.fetch_add(1, Ordering::Relaxed);
        }
        None
    })));
    lost
}

#[tokio::test]
async fn a_write_that_lost_every_race_may_be_sent_again() {
    let raw = ObjectStoreClient::in_memory("db").unwrap();
    let (client, counts) = raw.counted();
    let store = Arc::new(DatabaseStore::new(client));
    let pack = DomainPack::parse(KT).unwrap();
    create_database(&store, &pack, None, "creator")
        .await
        .unwrap();
    let c = Arc::new(Committer::start(Arc::clone(&store), "w").await.unwrap());
    let g = GroupCommitter::new(Arc::clone(&c));
    let env = Env { store, c, g };
    let lost = lose_every_race(raw, &counts);

    let b = B::new().node("/s/1", "section", json!({}));
    let op = GroupOp::new(b.0.clone(), alice());
    let e = env.c.commit_wal_batch(op.clone()).await.unwrap_err();
    assert!(is_retryable_conflict(&e), "{e:?}");
    assert_eq!(lost.swap(0, Ordering::Relaxed), MAX_WAL_ATTEMPTS);

    let feed = req(json!({"items": [item("/s/2", "Text.", json!({}))]}));
    let e = env.sync(&feed).await.unwrap_err();
    assert!(is_retryable_conflict(&e), "{e:?}");
    assert_eq!(e.param(), None);
    assert_eq!(lost.load(Ordering::Relaxed), MAX_WAL_ATTEMPTS);

    counts.set_faults(None);
    assert!(env.snap().await.resolve_uri("/s/1").is_none());
    assert!(env.snap().await.resolve_uri("/s/2").is_none());
    env.c.commit_wal_batch(op).await.unwrap();
    env.ok(&feed).await;
}

#[tokio::test]
async fn a_bulk_sync_that_lost_every_race_may_be_sent_again() {
    let env = Env::new().await;
    let feed = seed(&["/s/1"], &json!({}));
    let out = execute_sync_bulk_with(&env.c, &feed, &alice(), |attempt| {
        let other = seed(&[format!("/other/{attempt}").as_str()], &json!({}));
        let c = &env.c;
        async move { execute_sync_bulk(c, &other, &alice()).await.map(drop) }
    })
    .await;
    let e = out.unwrap_err();
    assert!(is_retryable_conflict(&e), "{e:?}");
    assert!(env.snap().await.resolve_uri("/s/1").is_none());
    execute_sync_bulk(&env.c, &feed, &alice()).await.unwrap();
}

#[tokio::test]
async fn bulk_sync_refuses_a_head_that_moved_after_planning() {
    let env = Env::new().await;
    execute_sync_bulk(&env.c, &seed(&["/s/1"], &json!({})), &alice())
        .await
        .unwrap();
    let planned = env.head_tx().await;
    let wanted = |t: u64| {
        req(json!({
            "expected_head_tx": t,
            "items": [item("/s/1", "Amended text.", json!({"valid_from": "2001-01-01", "asserted_at": "2001-01-01"}))]
        }))
    };
    let other = req(json!({"items": [item("/s/9", "Other.", json!({}))]}));
    let (out, attempts) = bulk_with_injected_commit(&env, &wanted(planned), &other).await;
    assert_rule(out, ErrorCode::Conflict, "expected_head_tx");
    assert_eq!(attempts, vec![0]);
    assert_eq!(env.head_tx().await, planned + 1);
    let snap = env.snap().await;
    assert_eq!(versions(&*snap, "/s/1").len(), 1);
}

#[tokio::test]
async fn bulk_sync_plans_again_on_the_head_that_moved() {
    let env = Env::new().await;
    execute_sync_bulk(
        &env.c,
        &seed(&["/s/1"], &json!({"asserted_at": "2000-01-01"})),
        &alice(),
    )
    .await
    .unwrap();
    let amended = req(json!({
        "items": [item("/s/1", "Amended text.", json!({"valid_from": "2001-01-01", "asserted_at": "2001-01-01"}))]
    }));
    let (out, attempts) = bulk_with_injected_commit(&env, &amended, &amended).await;
    let out = out.unwrap();
    assert_eq!(attempts, vec![0]);
    assert!(out.batch_id.is_none());
    assert_eq!(out.counts.versions_unchanged, 1);
    assert_eq!(out.counts.versions_superseded, 0);
    assert_eq!(out.tx.map(|t| t.get()), Some(env.head_tx().await));
    let snap = env.snap().await;
    assert_eq!(versions(&*snap, "/s/1").len(), 2);
    assert_eq!(resolution(&snap, "/s/1"), 2);

    let again = req(json!({
        "items": [item("/s/1", "Amended twice.", json!({"valid_from": "2002-01-01", "asserted_at": "2002-01-01"}))]
    }));
    let other = req(json!({"items": [item("/s/9", "Other.", json!({}))]}));
    let before = env.head_tx().await;
    let (out, attempts) = bulk_with_injected_commit(&env, &again, &other).await;
    let out = out.unwrap();
    assert_eq!(attempts, vec![0, 1]);
    assert!(out.batch_id.is_some());
    assert_eq!(out.counts.versions_superseded, 1);
    assert!(out.tx.unwrap().get() > before + 1);
    let snap = env.snap().await;
    assert_eq!(versions(&*snap, "/s/1").len(), 3);
    assert!(snap.resolve_uri("/s/9").is_some());
}

#[tokio::test]
async fn a_pinned_staged_commit_is_refused_once_the_head_moves() {
    let env = Env::new().await;
    let snap = env.snap().await;
    let head = env.store.read_head(None).await.unwrap().0;
    let pack = env.store.read_pack(&head.pack).await.unwrap();
    let plan = plan_sync(&pack, &*snap, &seed(&["/s/1"], &json!({})), &alice()).unwrap();
    drop(snap);
    execute_sync_bulk(&env.c, &seed(&["/s/2"], &json!({})), &alice())
        .await
        .unwrap();
    let opts = StageOptions::default().with_expected_head_tx(head.tx);
    assert_rule(
        env.c
            .stage_build_and_commit_with(&plan.batch, &alice(), opts)
            .await,
        ErrorCode::Conflict,
        "expected_head_tx",
    );
    assert!(env.snap().await.resolve_uri("/s/1").is_none());
}

#[tokio::test]
async fn a_reused_key_with_another_body_is_a_conflict_on_both_paths() {
    let env = Env::new().await;
    let keyed = |key: &str, text: &str, extra: Value| {
        req(merged(
            json!({"idempotency_key": key, "items": [item("/s/1", text, json!({}))]}),
            extra,
        ))
    };
    let first = env.ok(&keyed("import-7", "Once.", json!({}))).await;
    let replay = env
        .ok(&keyed(
            "import-7",
            "Once.",
            json!({"expected_head_tx": first.tx, "dry_run": false}),
        ))
        .await;
    assert!(replay.idempotent_replay);
    assert_eq!(replay.tx, first.tx);
    assert_rule(
        env.sync(&keyed("import-7", "Twice.", json!({}))).await,
        ErrorCode::Conflict,
        IDEMPOTENCY_MISMATCH_RULE,
    );
    assert_rule(
        execute_sync_bulk(&env.c, &keyed("import-7", "Twice.", json!({})), &alice()).await,
        ErrorCode::Conflict,
        IDEMPOTENCY_MISMATCH_RULE,
    );
    assert_eq!(env.head_tx().await, first.tx.unwrap().get());

    let bulk = execute_sync_bulk(
        &env.c,
        &keyed(
            "bulk-8",
            "Bulk.",
            json!({"items": [item("/s/8", "Bulk.", json!({}))]}),
        ),
        &alice(),
    )
    .await
    .unwrap();
    assert!(!bulk.idempotent_replay);
    assert_rule(
        execute_sync_bulk(
            &env.c,
            &keyed(
                "bulk-8",
                "Bulk.",
                json!({"items": [item("/s/8", "Other.", json!({}))]}),
            ),
            &alice(),
        )
        .await,
        ErrorCode::Conflict,
        IDEMPOTENCY_MISMATCH_RULE,
    );
    let again = execute_sync_bulk(
        &env.c,
        &keyed(
            "bulk-8",
            "Bulk.",
            json!({"items": [item("/s/8", "Bulk.", json!({}))]}),
        ),
        &alice(),
    )
    .await
    .unwrap();
    assert!(again.idempotent_replay);
    assert_eq!(again.tx, bulk.tx);

    let restarted = Committer::start(Arc::clone(&env.store), "writer-2")
        .await
        .unwrap();
    assert_rule(
        execute_sync_bulk(
            &restarted,
            &keyed(
                "bulk-8",
                "Bulk.",
                json!({"items": [item("/s/8", "Other.", json!({}))]}),
            ),
            &alice(),
        )
        .await,
        ErrorCode::Conflict,
        IDEMPOTENCY_MISMATCH_RULE,
    );
    let g2 = GroupCommitter::new(Arc::new(restarted));
    let c2 = Arc::clone(g2.committer());
    assert_rule(
        execute_sync_wal(&g2, &c2, &keyed("import-7", "Twice.", json!({})), &alice()).await,
        ErrorCode::Conflict,
        IDEMPOTENCY_MISMATCH_RULE,
    );
    let replayed = execute_sync_wal(&g2, &c2, &keyed("import-7", "Once.", json!({})), &alice())
        .await
        .unwrap();
    assert!(replayed.idempotent_replay);
}

#[tokio::test]
async fn shared_sync_keys_replay_across_principals_only_for_the_same_producer() {
    let env = Env::new().await;
    let keyed = |producer: Option<&str>| {
        let mut v =
            json!({"idempotency_key": "feed-1", "items": [item("/s/1", "Once.", json!({}))]});
        if let (Some(p), Value::Object(o)) = (producer, &mut v) {
            o.insert("producer".to_owned(), json!(p));
        }
        req(v)
    };
    let first = env.ok(&keyed(Some("feed"))).await;
    let other = as_principal("mallory");
    let shared = execute_sync_wal(&env.g, &env.c, &keyed(Some("feed")), &other)
        .await
        .unwrap();
    assert!(shared.idempotent_replay);
    assert_eq!(shared.tx, first.tx);
    assert_eq!(
        sync_request_digest(&keyed(None), &as_principal("feed")).unwrap(),
        sync_request_digest(&keyed(Some("feed")), &other).unwrap()
    );
    assert_rule(
        execute_sync_wal(&env.g, &env.c, &keyed(None), &other).await,
        ErrorCode::Conflict,
        IDEMPOTENCY_MISMATCH_RULE,
    );
}

#[tokio::test]
async fn the_digest_is_recorded_in_the_manifest_and_absent_without_a_key() {
    let env = Env::new().await;
    let keyed =
        req(json!({"idempotency_key": "rec-1", "items": [item("/s/1", "Once.", json!({}))]}));
    let out = env.ok(&keyed).await;
    let (m, _) = env.store.read_head(None).await.unwrap();
    let recorded = &m.summary.extra[REQUEST_DIGESTS_SUMMARY_KEY];
    let batch = out.batch_id.unwrap();
    assert_eq!(
        recorded[batch.as_str()],
        json!(sync_request_digest(&keyed, &alice()).unwrap().to_hex())
    );
    env.ok(&seed(&["/s/2"], &json!({}))).await;
    let (m, _) = env.store.read_head(None).await.unwrap();
    assert!(!m.summary.extra.contains_key(REQUEST_DIGESTS_SUMMARY_KEY));
}

#[tokio::test]
async fn a_batch_committed_without_a_digest_still_replays() {
    let env = Env::new().await;
    let r =
        req(json!({"idempotency_key": "legacy-1", "items": [item("/s/1", "Once.", json!({}))]}));
    let batch_id = sync_batch_id(r.idempotency_key.as_deref()).unwrap();
    let snap = env.snap().await;
    let head = env.store.read_head(None).await.unwrap().0;
    let pack = env.store.read_pack(&head.pack).await.unwrap();
    let plan = plan_sync_as(&pack, &*snap, &r, &alice(), batch_id).unwrap();
    drop(snap);
    let legacy = env
        .g
        .submit(GroupOp::new(plan.batch, alice()))
        .await
        .unwrap();
    let replay = env.ok(&r).await;
    assert!(replay.idempotent_replay);
    assert_eq!(replay.tx, Some(legacy.tx));
}

#[tokio::test]
async fn a_pinned_bulk_sync_survives_its_own_id_reservation() {
    let env = Env::new().await;
    let head = env.head_tx().await;
    let pinned = req(json!({
        "expected_head_tx": head,
        "items": [item("/s/2", "Two.", json!({}))]
    }));
    let out = execute_sync_bulk(&env.c, &pinned, &alice()).await.unwrap();
    assert!(out.batch_id.is_some());
    assert_eq!(
        out.tx.map(|t| t.get()),
        Some(head + 2),
        "reserve, then the sync"
    );
    assert!(env.snap().await.resolve_uri("/s/2").is_some());
}

#[tokio::test]
async fn resyncing_an_item_ranked_below_the_current_version_commits_nothing() {
    for earlier in [json!({"asserted_at": "2001-01-01"}), json!({})] {
        let env = Env::new().await;
        let proposed = |extra: Value| merged(json!({"lifecycle": "proposed"}), extra);
        env.ok(&req(json!({"items": [item(
            "/s/1",
            "Current.",
            proposed(json!({"asserted_at": "2005-01-01"}))
        )]})))
        .await;
        let r = req(json!({"items": [item("/s/1", "Earlier.", proposed(earlier.clone()))]}));
        let first = env.ok(&r).await;
        assert_eq!(
            first.counts.versions_added, 1,
            "{earlier}: {:?}",
            first.counts
        );
        let tx = env.head_tx().await;
        for _ in 0..2 {
            let again = env.ok(&r).await;
            assert_eq!(
                again.counts.versions_added, 0,
                "{earlier}: {:?}",
                again.counts
            );
            assert_eq!(again.counts.versions_unchanged, 1, "{earlier}");
        }
        assert_eq!(
            env.head_tx().await,
            tx,
            "{earlier}: a repeated sync commits nothing"
        );
        assert_eq!(versions(&*env.snap().await, "/s/1").len(), 2, "{earlier}");
    }
}

#[tokio::test]
async fn a_keyed_bulk_sync_whose_key_commits_meanwhile_returns_that_commit() {
    let env = Env::new().await;
    let r = req(json!({
        "idempotency_key": "race-1",
        "items": [item("/s/1", "Text.", json!({"asserted_at": "2001-01-01"}))]
    }));
    let (out, attempts) = bulk_with_injected_commit(&env, &r, &r).await;
    let out = out.unwrap();
    assert_eq!(attempts, vec![0]);
    assert_eq!(out.batch_id, Some(sync_batch_id(Some("race-1")).unwrap()));
    assert!(out.idempotent_replay, "{out:?}");
    assert_eq!(
        out.counts,
        SyncCounts::default(),
        "a replay changes nothing"
    );
    assert_eq!(out.tx.map(|t| t.get()), Some(env.head_tx().await));
    assert_eq!(out.assigned.versions.len(), 1, "{out:?}");
    assert_eq!(versions(&*env.snap().await, "/s/1").len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_keyed_syncs_both_report_the_one_commit() {
    for i in 0..30 {
        let env = Arc::new(Env::new().await);
        let r = Arc::new(req(json!({
            "idempotency_key": format!("race-{i}"),
            "items": [item("/s/1", "Text.", json!({"asserted_at": "2001-01-01"}))]
        })));
        let spawn = || {
            let (env, r) = (Arc::clone(&env), Arc::clone(&r));
            tokio::spawn(async move { env.sync(&r).await })
        };
        let (a, b) = (spawn(), spawn());
        let (a, b) = (a.await.unwrap().unwrap(), b.await.unwrap().unwrap());
        assert_eq!(a.batch_id, b.batch_id, "trial {i}");
        assert!(a.batch_id.is_some(), "trial {i}: {a:?}");
        assert_eq!(a.tx, b.tx, "trial {i}");
        assert_eq!(a.assigned, b.assigned, "trial {i}");
        assert!(
            a.idempotent_replay != b.idempotent_replay,
            "trial {i}: exactly one replays"
        );
    }
}

#[test]
fn sync_batch_ids_match_the_shared_vectors() {
    let text = include_str!("../../../conformance/http-contract/batch-ids.json");
    let v: Value = serde_json::from_str(text).unwrap();
    let cases = v["sync"].as_array().unwrap();
    assert!(!cases.is_empty());
    for c in cases {
        let key = c["key"].as_str().unwrap();
        assert_eq!(
            sync_batch_id(Some(key)).unwrap().as_str(),
            c["batch_id"].as_str().unwrap(),
            "{key}"
        );
    }
}
