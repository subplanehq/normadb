//! Compaction: logical neutrality, policy, content removal and state
//! history pruning (spec 07 §2).

#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;

use common::pausing::{pausing_db, PausingStore};
use common::*;
use normadb_maint::{
    apply_pack_change, compact_all, compact_segments, execute_compaction, execute_wal_flush,
    gc_run, run_erasure_pipeline, select_compaction_plan, select_wal_flush_plan, verify,
    CompactionReason, VerifyCheck, VerifyReport, WalFlushTrigger,
};
use normadb_pack::{classify_pack_change, DomainPack, PackChangeResult};
use normadb_query::QueryEngine;
use normadb_store::DatabaseStore;
use normadb_types::{DbSettings, NodeId, StateHistoryPolicy, TargetType, TimestampUs, VersionId};
use normadb_write::build::{DatabaseSnapshot, SnapshotView as _};
use normadb_write::commit::{is_retryable_conflict, Committer, GroupOp};
use serde_json::json;

fn assert_passed(r: &VerifyReport) {
    for c in &r.checks {
        assert!(c.passed, "{:?} failed: {:#?}", c.check, c.issues);
        assert!(c.checked > 0, "{:?} checked nothing", c.check);
    }
    assert!(r.passed);
}

fn assert_same(before: &[String], after: &[String]) {
    assert_eq!(before.len(), after.len());
    for (a, b) in before.iter().zip(after) {
        assert_eq!(a, b);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn full_compaction_is_logically_neutral() {
    let db = db(LEGAL).await;
    let uris = rich_dataset(&db).await;
    let head = db.head().await;
    assert!(head.segments.len() >= 5, "{} segments", head.segments.len());
    assert!(head.segments.iter().any(|s| s.patch.is_some()));
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());

    let before_snap = DatabaseSnapshot::load(&db.store, &head).await.unwrap();
    let before = read_fingerprint(&fresh_engine(&db), &uris).await;
    assert!(before
        .iter()
        .any(|l| l.contains("lookup") && l.contains("/s/0")));

    let plan = compact_all(&head).unwrap();
    assert_eq!(plan.reason, CompactionReason::Forced);
    let out = execute_compaction(&db.c, &plan).await.unwrap();
    let after_head = db.head().await;
    assert_eq!(after_head.tx, out.tx);
    assert_eq!(after_head.segments.len(), 1);
    let seg = &after_head.segments[0];
    assert_eq!(Some(seg.id), out.added);
    assert!(
        head.segments.iter().all(|s| s.id != seg.id),
        "IDs are never reused"
    );
    assert_eq!(out.removed.len(), head.segments.len());
    assert_eq!(out.pruned_state_rows, 0, "state_history is forever");
    assert_eq!(out.removed_content.versions, 1);
    assert!(out.removed_content.text_rows >= 2);
    assert_eq!(out.removed_content.mentions, 1);

    let after_snap = DatabaseSnapshot::load(&db.store, &after_head)
        .await
        .unwrap();
    let ids = |s: &DatabaseSnapshot| {
        (
            s.versions()
                .map(|(v, e)| (v, e.states.len()))
                .collect::<Vec<_>>(),
            s.edges()
                .map(|(e, x)| (e, x.states.len()))
                .collect::<Vec<_>>(),
            s.nodes()
                .map(|n| (n.row.node_id, n.states.len()))
                .collect::<Vec<_>>(),
            s.erasures().count(),
        )
    };
    assert_eq!(ids(&before_snap), ids(&after_snap));
    let erased: Vec<VersionId> = after_snap
        .versions()
        .filter(|(v, _)| after_snap.is_erased(TargetType::Version, v.get()))
        .map(|(v, _)| v)
        .collect();
    assert_eq!(erased.len(), 1);
    let row = after_snap.version(erased[0]).unwrap().row().unwrap();
    assert_eq!(row.text_len, 0);
    assert!(row.title.is_none() && row.evidence.is_empty());

    let after = read_fingerprint(&fresh_engine(&db), &uris).await;
    assert_same(&before, &after);
    let cached = read_fingerprint(&db.engine, &uris).await;
    assert_same(&before, &cached);

    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());

    let v0 = after_snap.resolve_uri("/s/0").unwrap();
    let v = after_snap.versions_of_node(v0).max().unwrap();
    db.ok(&B::new().change("version", v.get(), json!({"tier": "reviewed"})))
        .await;
    let h = db.head().await;
    assert!(h.segments[0].patch.is_some());
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn policy_priorities_and_partial_compaction() {
    let db = db(LEGAL).await;
    let uris = rich_dataset(&db).await;
    let head = db.head().await;
    let snap = DatabaseSnapshot::load(&db.store, &head).await.unwrap();

    let p = select_compaction_plan(&head, &snap, TimestampUs::now()).unwrap();
    assert_eq!(p.reason, CompactionReason::Erasure, "{p:?}");
    assert_eq!(p.inputs.len(), 1);
    let level = head.segment(p.inputs[0]).unwrap().level;
    assert_eq!(p.output_level, level);
    let before = read_fingerprint(&fresh_engine(&db), &uris).await;
    let out = execute_compaction(&db.c, &p).await.unwrap();
    assert_eq!(out.removed_content.versions, 1);
    assert_same(&before, &read_fingerprint(&fresh_engine(&db), &uris).await);
    assert_passed(
        &verify(&db.store, &[VerifyCheck::Rebuild, VerifyCheck::Oracle])
            .await
            .unwrap(),
    );

    let head = db.head().await;
    let snap = DatabaseSnapshot::load(&db.store, &head).await.unwrap();
    let p = select_compaction_plan(&head, &snap, TimestampUs::now()).unwrap();
    assert!(
        matches!(
            p.reason,
            CompactionReason::PatchRatio | CompactionReason::TombstoneRatio
        ),
        "{p:?}"
    );
    execute_compaction(&db.c, &p).await.unwrap();
    assert_same(&before, &read_fingerprint(&fresh_engine(&db), &uris).await);

    for _ in 0..16 {
        let head = db.head().await;
        let snap = DatabaseSnapshot::load(&db.store, &head).await.unwrap();
        match select_compaction_plan(&head, &snap, TimestampUs::now()) {
            Some(p) if p.reason != CompactionReason::Fanout => {
                execute_compaction(&db.c, &p).await.unwrap();
            }
            _ => break,
        }
    }
    let mut settings = db.head().await.settings;
    settings.compaction.fanout = 2;
    db.c.commit_settings(settings).await.unwrap();
    let head = db.head().await;
    let snap = DatabaseSnapshot::load(&db.store, &head).await.unwrap();
    let p = select_compaction_plan(&head, &snap, TimestampUs::now()).unwrap();
    assert_eq!(p.reason, CompactionReason::Fanout, "{p:?}");
    assert_eq!(p.inputs.len(), 2);
    let in_level = head.segment(p.inputs[0]).unwrap().level;
    assert_eq!(p.output_level, in_level + 1);
    let out = execute_compaction(&db.c, &p).await.unwrap();
    let head = db.head().await;
    assert_eq!(
        head.segment(out.added.unwrap()).unwrap().level,
        in_level + 1
    );
    assert_same(&before, &read_fingerprint(&fresh_engine(&db), &uris).await);
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());

    let mut settings = head.settings.clone();
    settings.compaction.max_segment_passages = 1;
    db.c.commit_settings(settings).await.unwrap();
    let head = db.head().await;
    let snap = DatabaseSnapshot::load(&db.store, &head).await.unwrap();
    if let Some(p) = select_compaction_plan(&head, &snap, TimestampUs::now()) {
        if p.reason == CompactionReason::Fanout {
            let passages: u64 = p
                .inputs
                .iter()
                .map(|id| u64::from(head.segment(*id).unwrap().rows.passages))
                .sum();
            assert!(passages <= 1, "{p:?}");
        }
    }
    assert!(head.segments.iter().any(|s| s.rows.passages > 1));

    let ids: Vec<_> = head.segments.iter().map(|s| s.id).take(2).collect();
    let p = compact_segments(&head, &ids).unwrap();
    execute_compaction(&db.c, &p).await.unwrap();
    assert!(compact_segments(&head, &ids).is_ok());
    let stale = execute_compaction(&db.c, &p).await.unwrap_err();
    assert_eq!(stale.code(), normadb_types::ErrorCode::Conflict);
    assert_same(&before, &read_fingerprint(&fresh_engine(&db), &uris).await);
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn state_history_prunes_old_superseded_rows_only() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node("/s/1", "statute_section", json!({}))
            .vp("v", "/s/1", "Section one rule.", json!({}))
            .node("/s/2", "statute_section", json!({}))
            .vp("w", "/s/2", "Section two rule.", json!({}))
            .edge("e", "cites", "/s/1", "/s/2", json!({})))
        .await;
    let v = vid(&o, "v");
    let e = eid(&o, "e");
    let tiers = ["reviewed", "machine"];
    for t in tiers {
        db.ok(&B::new()
            .change("version", v.get(), json!({"tier": t}))
            .change("edge", e.get(), json!({"tier": t})))
            .await;
    }
    let out = execute_compaction(&db.c, &compact_all(&db.head().await).unwrap())
        .await
        .unwrap();
    assert_eq!(out.pruned_state_rows, 0);

    tokio::time::sleep(std::time::Duration::from_millis(1600)).await;
    for t in tiers {
        db.ok(&B::new().change("version", v.get(), json!({"tier": t})))
            .await;
    }
    let settings = DbSettings {
        state_history: StateHistoryPolicy::Seconds(1),
        ..db.head().await.settings
    };
    db.c.commit_settings(settings).await.unwrap();
    let uris = vec!["/s/1".to_owned(), "/s/2".to_owned()];
    let before = read_fingerprint(&fresh_engine(&db), &uris).await;
    let out = execute_compaction(&db.c, &compact_all(&db.head().await).unwrap())
        .await
        .unwrap();
    assert_eq!(out.pruned_state_rows, 3, "{out:?}");
    let snap = DatabaseSnapshot::load(&db.store, &db.head().await)
        .await
        .unwrap();
    let vs: Vec<_> = snap
        .version(v)
        .unwrap()
        .states
        .iter()
        .map(|s| s.row.tx)
        .collect();
    assert_eq!(vs.len(), 3, "{vs:?}");
    assert_eq!(vs[0], snap.version(v).unwrap().row().unwrap().created_tx);
    assert_eq!(snap.version_state(v).unwrap().tier, "machine");
    assert_eq!(snap.edge(e).unwrap().states.len(), 2);
    assert_eq!(snap.edge_state(e).unwrap().tier, "machine");
    assert_eq!(snap.version(vid(&o, "w")).unwrap().states.len(), 1);
    let ids: BTreeSet<_> = snap.versions().map(|(v, _)| v).collect();
    assert_eq!(ids.len(), 2);
    assert_same(&before, &read_fingerprint(&fresh_engine(&db), &uris).await);
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_logged_state_change_after_compaction_tombstones_only_the_segments_indexing_its_edge() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node("/s/0", "statute_section", json!({"issuer": "agency"}))
            .node("/s/1", "statute_section", json!({"issuer": "agency"}))
            .vp("a", "/s/0", "Rule zero on wages.", json!({}))
            .vp("b", "/s/1", "Rule one on hours.", json!({}))
            .edge("c", "cites", "/s/0", "/s/1", json!({})))
        .await;
    let e = eid(&o, "c").get();
    logged(&db, B::new().change("edge", e, json!({"tier": "reviewed"}))).await;
    let plan = compact_all(&db.head().await).unwrap();
    flush_log(&db).await;
    execute_compaction(&db.c, &plan).await.unwrap();
    let head = db.head().await;
    assert!(head.wal.is_empty());
    assert!(head.segments.len() >= 2, "{:?}", head.segments);
    logged(&db, B::new().change("edge", e, json!({"tier": "machine"}))).await;
    let r = fresh_engine(&db)
        .lookup(
            &reader(&[]),
            &serde_json::from_value(json!({"uris": ["/s/0"]})).unwrap(),
        )
        .await;
    assert!(r.is_ok(), "{r:?}");
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
}

fn section(i: usize) -> B {
    let uri = format!("/s/reg/{i}");
    B::new()
        .node(&uri, "statute_section", json!({"issuer": "agency"}))
        .vp(
            "v",
            &uri,
            &format!("Rule {i} on wages and hours."),
            json!({}),
        )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bulk_commit_landing_before_the_compaction_commit_keeps_its_lexical_totals() {
    let (db, paused) = pausing_db(LEGAL).await;
    db.ok(&section(0)).await;
    db.ok(&section(1)).await;
    let plan = compact_all(&db.head().await).unwrap();
    let (building, finish_build) = paused.hold_next("segments/");
    let race = async {
        building.await.unwrap();
        let (committing, land) = paused.hold_next("manifests/");
        let b = section(2);
        let bulk = async {
            tokio::join!(db.ok(&b), async {
                committing.await.unwrap();
                finish_build.send(()).unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                land.send(()).unwrap();
            })
        };
        bulk.await;
    };
    let (compacted, ()) = tokio::join!(execute_compaction(&db.c, &plan), race);
    compacted.unwrap();
    let head = db.head().await;
    assert_eq!(head.segments.len(), 2);
    let passages: u64 = head
        .segments
        .iter()
        .map(|s| u64::from(s.rows.passages))
        .sum();
    assert!(!head.lexical_stats.is_empty());
    for (field, stats) in &head.lexical_stats {
        assert_eq!(stats.docs, passages, "{field}: {:?}", head.lexical_stats);
    }
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_layout_change_during_a_compaction_build_refuses_its_output() {
    let (db, paused) = pausing_db(LEGAL).await;
    db.ok(&section(0)).await;
    db.ok(&section(1)).await;
    let plan = compact_all(&db.head().await).unwrap();
    let new_pack = DomainPack::parse(&LEGAL.replace("authority = 80", "authority = 85")).unwrap();
    assert!(matches!(
        classify_pack_change(&db.pack, &new_pack).unwrap(),
        PackChangeResult::Layout { .. }
    ));
    let (building, finish_build) = paused.hold_next("segments/");
    let change = async {
        building.await.unwrap();
        apply_pack_change(&db.c, &new_pack).await.unwrap();
        finish_build.send(()).unwrap();
    };
    let (compacted, ()) = tokio::join!(execute_compaction(&db.c, &plan), change);
    let e = compacted.unwrap_err();
    assert!(is_retryable_conflict(&e), "{e:?}");
    let head = db.head().await;
    assert_eq!(head.pack.sha256, new_pack.hash());
    assert_eq!(head.segments.len(), 2);
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());

    execute_compaction(&db.c, &plan).await.unwrap();
    assert_eq!(db.head().await.segments.len(), 1);
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
}

async fn logged(db: &Db, b: B) {
    db.c.commit_wal_batch(GroupOp::new(b.0, alice()))
        .await
        .unwrap();
}

async fn flush_log(db: &Db) {
    while let Some(plan) =
        select_wal_flush_plan(&db.head().await, WalFlushTrigger::Force, TimestampUs::now())
    {
        execute_wal_flush(&db.c, &plan).await.unwrap();
    }
}

/// `db` opened again by a new process: new caches, committer and engine.
async fn reopened(db: Db) -> Db {
    let store = Arc::new(DatabaseStore::new(db.store.client().clone()));
    Db {
        c: Committer::start(Arc::clone(&store), "writer-2")
            .await
            .unwrap(),
        engine: QueryEngine::new(Arc::clone(&store)).with_today(today()),
        store,
        pack: db.pack,
    }
}

/// The stored objects whose bytes hold `needle`.
async fn objects_holding(store: &DatabaseStore, needle: &str) -> Vec<String> {
    let mut out = Vec::new();
    for meta in store.client().list_prefix("").await.unwrap() {
        let bytes = store.client().get(&meta.path).await.unwrap();
        if bytes.windows(needle.len()).any(|w| w == needle.as_bytes()) {
            out.push(meta.path);
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_writes_during_a_compaction_build_neither_refuse_it_nor_get_lost() {
    let secret = "Ada Lovelace-Byron sealed wage rule.";
    let (db, paused) = pausing_db(LEGAL).await;
    let o = db
        .ok(&section(0)
            .node("/p/sealed", "statute_section", json!({}))
            .vp("sealed", "/p/sealed", secret, json!({}))
            .edge("cites", "cites", "/s/reg/0", "/p/sealed", json!({})))
        .await;
    db.ok(&section(1)).await;
    logged(&db, section(2)).await;
    let uris: Vec<String> = (0..5).map(|i| format!("/s/reg/{i}")).collect();
    let plan = compact_all(&db.head().await).unwrap();
    let (building, finish_build) = paused.hold_next("segments/");
    let writes = async {
        building.await.unwrap();
        logged(&db, section(3)).await;
        logged(
            &db,
            B::new()
                .change("version", vid(&o, "v").get(), json!({"tier": "reviewed"}))
                .change("edge", eid(&o, "cites").get(), json!({"tier": "reviewed"})),
        )
        .await;
        logged(
            &db,
            B::new()
                .vp(
                    "later",
                    "/s/reg/0",
                    "Rule 0 as amended.",
                    json!({"state": {"valid_from": "2010-01-01", "tier": "machine"}}),
                )
                .erase("version", vid(&o, "sealed").get(), false),
        )
        .await;
        let before = read_fingerprint(&fresh_engine(&db), &uris).await;
        finish_build.send(()).unwrap();
        before
    };
    let (compacted, before) = tokio::join!(execute_compaction(&db.c, &plan), writes);
    let out = compacted.unwrap();
    let head = db.head().await;
    assert_eq!(head.segments.len(), 1, "the two segments merged");
    assert_eq!(head.wal.len(), 4, "every logged write stays in the log");
    assert_same(&before, &read_fingerprint(&fresh_engine(&db), &uris).await);
    assert_same(&before, &read_fingerprint(&db.engine, &uris).await);
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());

    flush_log(&db).await;
    let db = reopened(db).await;
    assert_same(&before, &read_fingerprint(&db.engine, &uris).await);
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
    let snap = policy_snapshot(&db).await;
    assert_eq!(snap.version_state(vid(&o, "v")).unwrap().tier, "reviewed");
    assert_eq!(snap.edge_state(eid(&o, "cites")).unwrap().tier, "reviewed");

    let head = db.head().await;
    let next = select_compaction_plan(&head, &snap, TimestampUs::now()).unwrap();
    assert_eq!(next.reason, CompactionReason::Erasure);
    assert_eq!(
        next.inputs,
        [out.added.unwrap()],
        "the erased text entered it"
    );
    execute_compaction(&db.c, &next).await.unwrap();
    let head = db.head().await;
    let live: BTreeSet<String> = head
        .segments
        .iter()
        .flat_map(|s| s.files().map(|f| f.path))
        .collect();
    assert!(objects_holding(&db.store, secret)
        .await
        .iter()
        .all(|p| !live.contains(p)));
    assert_same(&before, &read_fingerprint(&db.engine, &uris).await);
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_immediate_erasure_during_a_compaction_build_leaves_no_byte_behind() {
    let secret = "Ada Lovelace-Byron sealed wage rule.";
    let (db, paused) = pausing_db(LEGAL).await;
    let o = db
        .ok(
            &B::new().node("/p/sealed", "statute_section", json!({})).vp(
                "sealed",
                "/p/sealed",
                secret,
                json!({}),
            ),
        )
        .await;
    db.ok(&section(1)).await;
    let plan = compact_all(&db.head().await).unwrap();
    let (building, finish_build) = paused.hold_next("segments/");
    let erase = async {
        building.await.unwrap();
        logged(
            &db,
            B::new().erase("version", vid(&o, "sealed").get(), true),
        )
        .await;
        let pipeline = async {
            run_erasure_pipeline(&db.c, true).await.unwrap();
            objects_holding(&db.store, secret).await
        };
        let finish = async {
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            finish_build.send(()).unwrap();
        };
        tokio::join!(pipeline, finish).0
    };
    let (_, left) = tokio::join!(execute_compaction(&db.c, &plan), erase);
    assert!(left.is_empty(), "still stored after the erasure: {left:?}");
    let left = objects_holding(&db.store, secret).await;
    assert!(left.is_empty(), "stored again after the erasure: {left:?}");
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
}

/// Runs `first`, and `second` while `first` is about to write its segment.
async fn during_build(
    paused: &PausingStore,
    first: impl Future<Output = ()>,
    second: impl Future<Output = ()>,
) {
    let (building, finish_build) = paused.hold_next("segments/");
    let second = async {
        building.await.unwrap();
        second.await;
        finish_build.send(()).unwrap();
    };
    tokio::join!(first, second);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_and_a_compaction_may_commit_during_each_others_build() {
    for flush_builds_first in [true, false] {
        let (db, paused) = pausing_db(LEGAL).await;
        let o = db.ok(&section(0)).await;
        db.ok(&section(1)).await;
        logged(
            &db,
            section(2)
                .edge("cites", "cites", "/s/reg/2", "/s/reg/0", json!({}))
                .change("version", vid(&o, "v").get(), json!({"tier": "reviewed"})),
        )
        .await;
        let uris: Vec<String> = (0..3).map(|i| format!("/s/reg/{i}")).collect();
        let before = read_fingerprint(&fresh_engine(&db), &uris).await;
        let plan = compact_all(&db.head().await).unwrap();
        let compact = async {
            execute_compaction(&db.c, &plan).await.unwrap();
        };
        if flush_builds_first {
            Box::pin(during_build(&paused, flush_log(&db), compact)).await;
        } else {
            Box::pin(during_build(&paused, compact, flush_log(&db))).await;
        }
        let head = db.head().await;
        assert!(head.wal.is_empty());
        assert_eq!(head.segments.len(), 2);
        assert_same(&before, &read_fingerprint(&fresh_engine(&db), &uris).await);
        assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
    }
}

const HOLDER: &str = "Zelda-Quinlan-Holdings";

fn held(uri: &str) -> B {
    B::new().node(uri, "statute_section", json!({"issuer": HOLDER}))
}

fn erase_attrs(node: NodeId) -> B {
    B::new().erase("node_attrs", u64::from(node.get()), false)
}

/// Commits `b` to the write-ahead log or as a segment.
async fn commit_to(db: &Db, log: bool, b: B) {
    if log {
        logged(db, b).await;
    } else {
        db.ok(&b).await;
    }
}

/// The files of the head's segments whose bytes hold `needle`.
async fn live_files_holding(db: &Db, needle: &str) -> Vec<String> {
    let head = db.head().await;
    let live: BTreeSet<String> = head
        .segments
        .iter()
        .flat_map(|s| s.files().map(|f| f.path))
        .collect();
    let mut held = objects_holding(&db.store, needle).await;
    held.retain(|p| live.contains(p));
    held
}

/// Runs the erasure plans of the background policy until it has none.
async fn settle_erasures(db: &Db) -> usize {
    for done in 0..12 {
        let head = db.head().await;
        let snap = policy_snapshot(db).await;
        match select_compaction_plan(&head, &snap, TimestampUs::now()) {
            Some(p) if p.reason == CompactionReason::Erasure => {
                execute_compaction(&db.c, &p).await.unwrap();
            }
            _ => return done,
        }
    }
    let head = db.head().await;
    let ranges: Vec<_> = head
        .segments
        .iter()
        .map(|s| (s.id, s.tx_min, s.tx_max))
        .collect();
    assert!(ranges.is_empty(), "the policy never settles: {ranges:?}");
    0
}

/// A database with a node, its version in a later commit, and the erasure
/// of the node's attributes. With `log_node` every commit is in the
/// write-ahead log, which takes each write that finds it in use.
async fn attributes_erased_apart_from_their_version(log_node: bool, log_erasure: bool) -> Db {
    let db = db(LEGAL).await;
    commit_to(&db, log_node, held("/s/held")).await;
    let node = db.c.snapshot().await.unwrap().resolve_uri("/s/held");
    db.ok(&B::new().vp("v", "/s/held", "Public rule on wages.", json!({})))
        .await;
    let holding = live_files_holding(&db, HOLDER).await;
    assert!(
        log_node || holding.iter().any(|p| p.contains("bitmaps")),
        "the version's segment indexes the attribute: {holding:?}"
    );
    commit_to(&db, log_erasure, erase_attrs(node.unwrap())).await;
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
    db
}

#[tokio::test(flavor = "multi_thread")]
async fn erased_node_attributes_leave_the_segments_of_the_nodes_versions() {
    for (log_node, log_erasure) in [(false, false), (false, true), (true, true)] {
        let db = attributes_erased_apart_from_their_version(log_node, log_erasure).await;
        run_erasure_pipeline(&db.c, true).await.unwrap();
        let left = objects_holding(&db.store, HOLDER).await;
        assert!(left.is_empty(), "{log_node} {log_erasure}: {left:?}");
        assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
        let again = run_erasure_pipeline(&db.c, true).await.unwrap();
        assert!(again.compactions.is_empty(), "{:?}", again.compactions);
        flush_log(&db).await;
        settle_erasures(&db).await;
        assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_policy_removes_erased_node_attributes_from_every_segment_and_settles() {
    for (log_node, log_erasure) in [(false, false), (false, true), (true, true)] {
        let db = attributes_erased_apart_from_their_version(log_node, log_erasure).await;
        flush_log(&db).await;
        assert!(settle_erasures(&db).await > 0);
        let left = live_files_holding(&db, HOLDER).await;
        assert!(left.is_empty(), "{log_node} {log_erasure}: {left:?}");
        assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
        let r = run_erasure_pipeline(&db.c, true).await.unwrap();
        assert!(r.compactions.is_empty(), "{:?}", r.compactions);
        let left = objects_holding(&db.store, HOLDER).await;
        assert!(left.is_empty(), "{log_node} {log_erasure}: {left:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn every_policy_rewrite_of_erased_node_attributes_keeps_sidecars_rebuildable() {
    let db = attributes_erased_apart_from_their_version(false, false).await;
    for _ in 0..12 {
        let head = db.head().await;
        let snap = policy_snapshot(&db).await;
        let Some(p) = select_compaction_plan(&head, &snap, TimestampUs::now()) else {
            break;
        };
        if p.reason != CompactionReason::Erasure {
            break;
        }
        execute_compaction(&db.c, &p).await.unwrap();
        assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
    }
    assert!(live_files_holding(&db, HOLDER).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_segment_holding_an_erasure_and_a_version_of_its_node_drops_the_attributes() {
    let db = db(LEGAL).await;
    let o = db.ok(&held("/s/held")).await;
    db.ok(&B::new().vp("v", "/s/held", "Public rule on wages.", json!({})))
        .await;
    db.ok(&erase_attrs(o.assigned.nodes["/s/held"])).await;
    db.c.commit_settings(db.head().await.settings)
        .await
        .unwrap();
    let head = db.head().await;
    let later: Vec<_> = head.segments.iter().skip(1).map(|s| s.id).collect();
    assert_eq!(later.len(), 2);
    let out = execute_compaction(&db.c, &compact_segments(&head, &later).unwrap())
        .await
        .unwrap();
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
    settle_erasures(&db).await;
    let left = live_files_holding(&db, HOLDER).await;
    assert!(left.is_empty(), "{:?} holds {left:?}", out.added);
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn background_gc_deletes_immediately_erased_node_attributes_without_waiting_for_grace() {
    let db = db(LEGAL).await;
    let o = db.ok(&held("/s/held")).await;
    db.ok(&B::new().vp("v", "/s/held", "Public rule on wages.", json!({})))
        .await;
    let node = u64::from(o.assigned.nodes["/s/held"].get());
    db.ok(&B::new().erase("node_attrs", node, true)).await;
    settle_erasures(&db).await;
    let stored = || async {
        let mut held = objects_holding(&db.store, HOLDER).await;
        held.retain(|p| p.starts_with("segments/"));
        held
    };
    assert!(!stored().await.is_empty());
    gc_run(&db.store).await.unwrap();
    let left = stored().await;
    assert!(left.is_empty(), "{left:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn segments_recording_each_others_erasures_settle() {
    let db = db(LEGAL).await;
    let m = db
        .ok(&held("/s/m").vp("v", "/s/m", "Public rule on wages.", json!({})))
        .await;
    let mut second = erase_attrs(m.assigned.nodes["/s/m"]);
    second.0.nodes = held("/s/n").0.nodes;
    let n = db.ok(&second).await;
    db.ok(&erase_attrs(n.assigned.nodes["/s/n"])).await;
    settle_erasures(&db).await;
    assert!(live_files_holding(&db, HOLDER).await.is_empty());
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_policy_finds_a_node_row_compacted_beside_a_bulk_erasure_with_an_older_id() {
    let (db, paused) = pausing_db(LEGAL).await;
    let o = db
        .ok(&held("/s/held").vp("v", "/s/held", "Public rule on wages.", json!({})))
        .await;
    let plan = compact_all(&db.head().await).unwrap();
    let erasure = erase_attrs(o.assigned.nodes["/s/held"]);
    let (staging, finish_staging) = paused.hold_next("segments/");
    let (landed, erasure_landed) = tokio::sync::oneshot::channel();
    let erase = async {
        let erased = db.ok(&erasure).await;
        landed.send(()).unwrap();
        erased
    };
    let compact = async {
        staging.await.unwrap();
        let (building, finish_build) = paused.hold_next("nodes.parquet");
        let release = async {
            building.await.unwrap();
            finish_staging.send(()).unwrap();
            erasure_landed.await.unwrap();
            finish_build.send(()).unwrap();
        };
        tokio::join!(execute_compaction(&db.c, &plan), release)
            .0
            .unwrap()
    };
    let (erased, compacted) = tokio::join!(erase, compact);
    assert!(compacted.base_tx < erased.tx && erased.tx < compacted.tx);
    let head = db.head().await;
    let record = head
        .segments
        .iter()
        .find(|s| s.tx_max == erased.tx)
        .unwrap();
    assert!(record.id < compacted.added.unwrap());
    assert!(!live_files_holding(&db, HOLDER).await.is_empty());
    settle_erasures(&db).await;
    let left = live_files_holding(&db, HOLDER).await;
    assert!(left.is_empty(), "{left:?}");
    assert_passed(&verify(&db.store, &VerifyCheck::ALL).await.unwrap());
}
