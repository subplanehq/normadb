//! Compaction: logical neutrality, policy, content removal and state
//! history pruning (spec 07 §2).

mod common;

use std::collections::BTreeSet;

use common::pausing::pausing_db;
use common::*;
use normadb_maint::{
    apply_pack_change, compact_all, compact_segments, execute_compaction, select_compaction_plan,
    verify, CompactionReason, VerifyCheck, VerifyReport,
};
use normadb_pack::{classify_pack_change, DomainPack, PackChangeResult};
use normadb_types::{DbSettings, StateHistoryPolicy, TargetType, TimestampUs, VersionId};
use normadb_write::build::DatabaseSnapshot;
use normadb_write::commit::is_retryable_conflict;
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
    use normadb_write::commit::GroupOp;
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
    let logged = |b: B| db.c.commit_wal_batch(GroupOp::new(b.0, alice()));
    logged(B::new().change("edge", e, json!({"tier": "reviewed"})))
        .await
        .unwrap();
    let plan = compact_all(&db.head().await).unwrap();
    execute_compaction(&db.c, &plan).await.unwrap();
    let head = db.head().await;
    assert!(head.wal.is_empty());
    assert!(head.segments.len() >= 2, "{:?}", head.segments);
    logged(B::new().change("edge", e, json!({"tier": "machine"})))
        .await
        .unwrap();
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
