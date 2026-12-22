//! Group commit through the write-ahead log: per-operation isolation,
//! crash points around the two round trips, idempotent replay with change
//! log recovery, writes during a flush, fencing and corrupt files.

#![expect(
    clippy::unwrap_used,
    reason = "test helpers must abort the test on a failed step"
)]

mod common;

use std::sync::Arc;

use bytes::Bytes;
use common::*;
use normadb_store::{layout, DatabaseStore, FileRef, Manifest};
use normadb_types::{CommitKind, ErrorCode, Identity, Lifecycle, SegmentId, TargetType, VersionId};
use normadb_write::build::segment::load_wal_data;
use normadb_write::build::{
    build_all_sidecars, load_segment_data, sort_segment_data, write_segment_to_store,
    DatabaseSnapshot, Layered, LoadScope, ReservationRequest, SegmentData, SidecarBuildContext,
    SnapshotView, SupersessionPolicy,
};
use normadb_write::commit::{
    derive_changes_from_wal, stored_wal_changes, Committer, GroupCommitter, GroupConfig, GroupOp,
    ReviewMode, GROUP_CONFLICT_RULE,
};
use serde_json::json;

fn section(n: usize) -> B {
    let uri = format!("/s/{n}");
    B::new().node(&uri, "section", json!({})).version(
        "v",
        &uri,
        &format!("Section {n}."),
        json!({}),
    )
}

fn bad_claim(n: usize) -> B {
    let uri = format!("/h/{n}");
    B::new().node(&uri, "holding", json!({})).version(
        "h",
        &uri,
        "A claim without evidence.",
        json!({}),
    )
}

fn op(b: &B) -> GroupOp {
    GroupOp::new(b.0.clone(), alice())
}

async fn assert_cache_matches_store(d: &Db) {
    let head = d.head().await;
    let loaded = d.loaded(&head).await;
    let cached = d.c.snapshot().await.unwrap();
    assert_eq!(cached.convert::<Layered>(), loaded, "tx {}", head.tx);
}

#[tokio::test]
async fn sixteen_operations_with_four_failures_commit_twelve_in_one_manifest() {
    let d = db(KT).await;
    let ops: Vec<GroupOp> = (0..16)
        .map(|i| {
            if i % 4 == 3 {
                op(&bad_claim(i))
            } else {
                op(&section(i))
            }
        })
        .collect();
    let before = d.head().await;
    let out = d.c.commit_wal_group(&ops).await;
    let head = d.head().await;
    assert_eq!(head.tx.get(), before.tx.get() + 1, "one commit");
    assert_eq!(head.wal.len(), 1);
    assert_eq!(head.batches.len(), 12);
    assert_eq!(head.kind, CommitKind::Ingest);
    let mut ok = 0;
    for (i, r) in out.iter().enumerate() {
        if i % 4 == 3 {
            let e = r.as_ref().unwrap_err();
            assert_eq!(e.code(), ErrorCode::InvariantViolation, "{e:?}");
        } else {
            let o = r.as_ref().unwrap();
            assert_eq!(o.tx, head.tx);
            assert_eq!(o.wal_id, Some(head.wal[0].id));
            assert!(!o.idempotent_replay);
            assert_eq!(o.assigned.versions.len(), 1);
            assert_eq!(o.state_hashes.len(), 1);
            assert_eq!(o.state_hashes[0].target_type, TargetType::Version);
            ok += 1;
        }
    }
    assert_eq!(ok, 12);
    assert_eq!(
        head.next.segment_id,
        head.wal[0].id.get() + 1,
        "IDs raised inline"
    );
    assert_cache_matches_store(&d).await;
    let replay = d.c.commit_wal_group(&ops[..1]).await;
    let r = replay[0].as_ref().unwrap();
    assert!(r.idempotent_replay);
    assert_eq!(r.tx, head.tx);
    assert_eq!(d.head().await.tx, head.tx, "no new commit");
}

#[tokio::test]
async fn operations_touching_the_same_key_conflict_retryably_within_a_group() {
    let d = db(KT).await;
    let a = section(1);
    let b = section(1);
    let out = d.c.commit_wal_group(&[op(&a), op(&b)]).await;
    assert!(out[0].is_ok());
    let e = out[1].as_ref().unwrap_err();
    assert_eq!(e.code(), ErrorCode::Conflict);
    assert!(e
        .details()
        .iter()
        .any(|x| x.rule.as_deref() == Some(GROUP_CONFLICT_RULE)));
    let dup = d.c.commit_wal_group(&[op(&a), op(&a)]).await;
    assert!(dup[0].as_ref().unwrap().idempotent_replay);
    assert!(dup[1].is_err());
}

#[tokio::test]
async fn preconditions_fail_with_their_rules() {
    let d = db(KT).await;
    let first = d.c.commit_wal_batch(op(&section(1))).await.unwrap();
    let vid = *first.assigned.versions.get("v").unwrap();
    let stale = op(&section(2)).with_expected_head_tx(normadb_types::Tx::MIN);
    assert_rule(
        d.c.commit_wal_batch(stale).await,
        ErrorCode::Conflict,
        "expected_head_tx",
    );
    let fresh = op(&section(3)).with_expected_head_tx(d.head().await.tx);
    d.c.commit_wal_batch(fresh).await.unwrap();
    let wrong = op(&B::new().change("version", vid.get(), json!({"lifecycle": "proposed"})))
        .with_expect_state_hash(
            TargetType::Version,
            vid.get(),
            normadb_types::Sha256::digest(b"x"),
        );
    assert_rule(
        d.c.commit_wal_batch(wrong).await,
        ErrorCode::Conflict,
        "expect_state_hash",
    );
    let right = op(&B::new().change("version", vid.get(), json!({"lifecycle": "proposed"})))
        .with_expect_state_hash(
            TargetType::Version,
            vid.get(),
            first.state_hashes[0].state_hash,
        );
    let o = d.c.commit_wal_batch(right).await.unwrap();
    assert_eq!(o.state_hashes.len(), 1);
    assert_ne!(
        o.state_hashes[0].state_hash,
        first.state_hashes[0].state_hash
    );
    assert_cache_matches_store(&d).await;
}

#[tokio::test]
async fn a_crash_between_the_round_trips_leaves_an_orphan_that_is_never_reused() {
    let d = db(KT).await;
    d.c.commit_wal_batch(op(&section(1))).await.unwrap();
    let head = d.head().await;
    let orphan = SegmentId::new(head.next.segment_id).unwrap();
    d.store
        .put_wal_file(
            &layout::wal_path(orphan),
            Bytes::from_static(b"left by a crash"),
        )
        .await
        .unwrap();
    drop(d.c);
    let c2 = Committer::start(Arc::clone(&d.store), "writer-2")
        .await
        .unwrap();
    let o = c2.commit_wal_batch(op(&section(2))).await.unwrap();
    let id = o.wal_id.unwrap();
    assert!(id > orphan, "the orphan key is skipped");
    let head = d.store.read_head(None).await.unwrap().0;
    assert!(head.wal.iter().all(|w| w.id != orphan));
    assert_eq!(head.wal.len(), 2);
    let policy = SupersessionPolicy::from_pack(&d.pack);
    let loaded = DatabaseSnapshot::load_with_policy(&d.store, &head, policy)
        .await
        .unwrap();
    assert_eq!(c2.snapshot().await.unwrap().convert::<Layered>(), loaded);
}

#[tokio::test]
async fn stored_change_rows_fail_when_change_log_and_wal_entry_are_both_missing() {
    let d = db(KT).await;
    let o = d.c.commit_wal_batch(op(&section(1))).await.unwrap();
    let head = d.head().await;
    let entry = head.wal.iter().find(|w| w.tx == o.tx).unwrap().clone();
    let snap = d.loaded(&head).await;
    let fresh = DatabaseStore::new(d.store.client().clone());
    d.store
        .client()
        .delete(&layout::change_path(o.tx))
        .await
        .unwrap();
    let rows = stored_wal_changes(&fresh, o.tx, &snap)
        .await
        .unwrap()
        .unwrap()
        .2;
    assert!(!rows.is_empty());
    d.store.client().delete(&entry.data.path).await.unwrap();
    let reopened = DatabaseStore::new(d.store.client().clone());
    let e = stored_wal_changes(&reopened, o.tx, &snap)
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
    assert!(e.message().contains("both missing"), "{e:?}");
}

#[tokio::test]
async fn a_crash_after_the_manifest_replays_and_recovers_the_change_log() {
    let d = db(KT).await;
    let b = section(1)
        .node("/s/2", "section", json!({}))
        .version("w", "/s/2", "Section two.", json!({}))
        .edge("e", "refines", "/s/1", "/s/2", json!({}));
    let nine = section(9);
    let first = d.c.commit_wal_batch(op(&nine)).await.unwrap();
    let o = d.c.commit_wal_batch(op(&b)).await.unwrap();
    let head = d.head().await;
    let entry = head.wal.iter().find(|w| w.tx == o.tx).unwrap().clone();
    let live = d.changes(o.tx).await;
    d.store
        .client()
        .delete(&layout::change_path(o.tx))
        .await
        .unwrap();
    assert!(!d.has_changes(o.tx).await);
    drop(d.c);
    let c2 = Committer::start(Arc::clone(&d.store), "writer-2")
        .await
        .unwrap();
    let r = c2.commit_wal_batch(op(&b)).await.unwrap();
    assert!(r.idempotent_replay);
    assert_eq!(r.tx, o.tx);
    assert_eq!(r.manifest_sha256, o.manifest_sha256);
    assert_eq!(r.assigned, o.assigned);
    assert_eq!(r.state_hashes, o.state_hashes);
    assert_eq!(r.wal_id, o.wal_id);
    let rows: Vec<normadb_canonical::ChangeRow> = {
        let bytes = d
            .store
            .client()
            .get(&layout::change_path(o.tx))
            .await
            .unwrap();
        let batches = normadb_canonical::ParquetFormat::new()
            .scan(&bytes, None, None)
            .unwrap();
        normadb_canonical::batches_to_rows(&batches).unwrap()
    };
    assert_eq!(rows, live, "recovered byte for byte");
    let data = load_wal_data(&d.store, &entry).await.unwrap();
    let snap = c2.snapshot().await.unwrap();
    assert_eq!(derive_changes_from_wal(&head, &data, &*snap), live);
    let again = c2.stage_build_and_commit(&b.0, &alice()).await.unwrap();
    assert_eq!(again.tx, o.tx);
    assert_eq!(again.assigned, o.assigned);
    let r1 = c2.commit_wal_batch(op(&nine)).await.unwrap();
    assert_eq!(r1.tx, first.tx);
}

async fn rollback_changes(through_log: bool) -> Vec<[String; 5]> {
    let d = db(KT).await;
    let commit = async |b: &B| {
        if through_log {
            d.c.commit_wal_batch(op(b)).await.unwrap().assigned
        } else {
            d.ok(b).await.assigned
        }
    };
    let v = commit(&section(1)).await.versions["v"].get();
    let undone = section(2)
        .edge("e", "refines", "/s/1", "/s/2", json!({}))
        .change("version", v, json!({"flags_set": ["disputed"]}));
    let id = undone.id();
    commit(&undone).await;
    assert_eq!(d.head().await.wal.is_empty(), !through_log);
    let r =
        d.c.commit_rollback(std::slice::from_ref(&id), false, "undo", &alice())
            .await
            .unwrap();
    assert_eq!(d.head().await.wal.is_empty(), !through_log);
    let batch = |b: &str| match b {
        b if b == id.as_str() => "undone",
        b if b == r.batch_id.as_str() => "rollback",
        _ => "neither",
    };
    d.changes(r.tx)
        .await
        .into_iter()
        .map(|c| {
            let batch = batch(&c.batch_id).to_owned();
            [c.op, c.entity, c.uri.unwrap_or_default(), batch, c.cause]
        })
        .collect()
}

#[tokio::test]
async fn a_rollback_over_logged_commits_records_the_changes_it_records_over_segments() {
    let rows = rollback_changes(true).await;
    let row = |op: &str, entity: &str, uri: &str, batch: &str| {
        [op, entity, uri, batch, "rollback"].map(str::to_owned)
    };
    assert_eq!(
        rows,
        [
            row("state", "version", "/s/1", "rollback"),
            row("withdraw", "version", "/s/2", "undone"),
            row("withdraw", "edge", "/s/1", "undone"),
            row("withdraw", "node", "/s/2", "undone"),
        ]
    );
    assert_eq!(rows, rollback_changes(false).await);
}

#[tokio::test]
async fn changes_of_an_entry_without_state_rows_name_its_batch() {
    let d = db(KT).await;
    let o = d.c.commit_wal_batch(op(&section(1))).await.unwrap();
    let v = o.assigned.versions["v"].get();
    let review = B::new().approve_id("version", v);
    let erase = B::new().erase("version", v, false);
    for (b, who, change) in [(review, bob(), "review"), (erase, alice(), "erase")] {
        let o =
            d.c.commit_wal_batch(GroupOp::new(b.0.clone(), who))
                .await
                .unwrap();
        let rows = d.changes(o.tx).await;
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(
            (&*rows[0].op, &*rows[0].batch_id),
            (change, b.id().as_str())
        );
        let snap = d.snap().await;
        let derived = stored_wal_changes(&d.store, o.tx, &snap)
            .await
            .unwrap()
            .unwrap()
            .2;
        assert_eq!(derived, rows, "the recovered log is the same");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_submissions_share_group_commits() {
    let d = db(KT).await;
    let c = Arc::new(d.c);
    let g = Arc::new(GroupCommitter::with_config(
        Arc::clone(&c),
        GroupConfig::default(),
        None,
    ));
    let mut tasks = Vec::new();
    for i in 0..16 {
        let g = Arc::clone(&g);
        tasks.push(tokio::spawn(async move {
            let b = if i % 4 == 3 { bad_claim(i) } else { section(i) };
            g.submit(op(&b)).await
        }));
    }
    let mut ok = 0;
    let mut failed = 0;
    for t in tasks {
        match t.await.unwrap() {
            Ok(_) => ok += 1,
            Err(e) => {
                assert_eq!(e.code(), ErrorCode::InvariantViolation, "{e:?}");
                failed += 1;
            }
        }
    }
    assert_eq!((ok, failed), (12, 4));
    let g = Arc::try_unwrap(g).unwrap();
    g.shutdown().await;
    let head = d.store.read_head(None).await.unwrap().0;
    assert!(head.wal.len() <= 12);
    assert!(head.batches.len() <= 12);
    let total: usize = {
        let mut n = 0;
        for t in 1..=head.tx.get() {
            let (m, _) = d
                .store
                .read_manifest_arc(normadb_types::Tx::new(t).unwrap())
                .await
                .unwrap();
            if !m.wal.iter().any(|w| w.tx == m.tx) {
                continue;
            }
            n += m.batches.len();
        }
        n
    };
    assert_eq!(total, 12);
    let policy = SupersessionPolicy::from_pack(&d.pack);
    let loaded = DatabaseSnapshot::load_with_policy(&d.store, &head, policy)
        .await
        .unwrap();
    assert_eq!(c.snapshot().await.unwrap().convert::<Layered>(), loaded);
}

async fn flush_prefix(c: &Committer, d_pack: &normadb_pack::DomainPack, k: usize) -> Manifest {
    let store = Arc::clone(c.store());
    let r = c
        .reserve_ids(ReservationRequest {
            segment_id: 1,
            ..ReservationRequest::default()
        })
        .await
        .unwrap();
    let id = SegmentId::new(r.segment_id.start).unwrap();
    let head = store.read_head(None).await.unwrap().0;
    let flushed = &head.wal[..k];
    let mut data = SegmentData::default();
    for w in flushed {
        let d = load_wal_data(&store, w).await.unwrap();
        data.nodes.extend(d.nodes);
        data.uri_aliases.extend(d.uri_aliases);
        data.node_state.extend(d.node_state);
        data.versions.extend(d.versions);
        data.text_blocks.extend(d.text_blocks);
        data.version_state.extend(d.version_state);
        data.passages.extend(d.passages);
        data.edges.extend(d.edges);
        data.edge_state.extend(d.edge_state);
        data.mentions.extend(d.mentions);
        data.mention_state.extend(d.mention_state);
        data.reviews.extend(d.reviews);
        data.acl_sets.extend(d.acl_sets);
        data.erasures.extend(d.erasures);
        data.withdrawals.extend(d.withdrawals);
    }
    let mut others = Vec::new();
    for s in &head.segments {
        others.push((
            s.id,
            load_segment_data(&store, s, LoadScope::Metadata)
                .await
                .unwrap(),
        ));
    }
    let base = flushed.last().unwrap().tx;
    let pre = DatabaseSnapshot::from_segments_with_policy(
        Some(base),
        others.iter().map(|(i, d)| (*i, d)),
        SupersessionPolicy::from_pack(d_pack),
    );
    let ctx = SidecarBuildContext::derive(&data, &pre).unwrap();
    sort_segment_data(&mut data, &ctx.valid_from_map()).unwrap();
    let sc = build_all_sidecars(&data, &ctx, d_pack, head.layout_epoch, id).unwrap();
    let entry = write_segment_to_store(
        &store,
        head.db_id,
        0,
        flushed.first().unwrap().tx,
        base,
        id,
        head.layout_epoch,
        &data,
        &sc,
        d_pack,
    )
    .await
    .unwrap();
    let ids: Vec<SegmentId> = flushed.iter().map(|w| w.id).collect();
    c.commit_wal_flush(
        base,
        &ids,
        entry,
        &normadb_write::commit::LexicalStatsDelta::default(),
        "test",
        |_| true,
    )
    .await
    .unwrap()
    .0
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_of_entries_a_concurrent_flush_took_is_a_conflict() {
    let d = db(KT).await;
    let c = Arc::new(d.c);
    for i in 0..3 {
        c.commit_wal_batch(op(&section(i))).await.unwrap();
    }
    let planned = d.store.read_head(None).await.unwrap().0;
    let stale: Vec<SegmentId> = planned.wal[..2].iter().map(|w| w.id).collect();
    let base = planned.wal[1].tx;
    flush_prefix(&c, &d.pack, 2).await;
    let head = d.store.read_head(None).await.unwrap().0;
    let added = head.segments.last().unwrap().clone();
    let err = c
        .commit_wal_flush(
            base,
            &stale,
            added,
            &normadb_write::commit::LexicalStatsDelta::default(),
            "test",
            |_| true,
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict, "{err}");
    assert_eq!(d.store.read_head(None).await.unwrap().0.tx, head.tx);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_during_a_flush_keep_their_entries() {
    let d = db(KT).await;
    let c = Arc::new(d.c);
    for i in 0..4 {
        c.commit_wal_batch(op(&section(i))).await.unwrap();
    }
    let writer = {
        let c = Arc::clone(&c);
        tokio::spawn(async move {
            let mut outs = Vec::new();
            for i in 10..16 {
                outs.push(c.commit_wal_batch(op(&section(i))).await);
            }
            outs
        })
    };
    let flushed = flush_prefix(&c, &d.pack, 3).await;
    assert_eq!(flushed.kind, CommitKind::Compaction);
    for r in writer.await.unwrap() {
        r.unwrap();
    }
    let head = d.store.read_head(None).await.unwrap().0;
    assert_eq!(
        head.wal.len(),
        1 + 6,
        "the unflushed entry and the concurrent ones stay"
    );
    let policy = SupersessionPolicy::from_pack(&d.pack);
    let loaded = DatabaseSnapshot::load_with_policy(&d.store, &head, policy)
        .await
        .unwrap();
    assert_eq!(c.snapshot().await.unwrap().convert::<Layered>(), loaded);
    let rev = op(&B::new().version(
        "w",
        "/s/1",
        "Section one, revised.",
        json!({"state": {"valid_from": "2010-01-01", "tier": "machine"}}),
    ));
    c.commit_wal_batch(rev).await.unwrap();
    let head = d.store.read_head(None).await.unwrap().0;
    let loaded =
        DatabaseSnapshot::load_with_policy(&d.store, &head, SupersessionPolicy::from_pack(&d.pack))
            .await
            .unwrap();
    assert_eq!(c.snapshot().await.unwrap().convert::<Layered>(), loaded);
}

#[tokio::test]
async fn a_newer_committer_fences_the_older_one() {
    let d = db(KT).await;
    d.c.commit_wal_batch(op(&section(1))).await.unwrap();
    let c2 = Committer::start(Arc::clone(&d.store), "writer-2")
        .await
        .unwrap();
    let e = d.c.commit_wal_batch(op(&section(2))).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::NotCommitter, "{e:?}");
    assert!(d.c.is_fenced());
    let o = c2.commit_wal_batch(op(&section(2))).await.unwrap();
    assert!(!o.idempotent_replay);
    let e = d.c.commit_wal_batch(op(&section(3))).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::NotCommitter);
    let head = d.store.read_head(None).await.unwrap().0;
    assert_eq!(head.writer.epoch, c2.epoch());
}

#[tokio::test]
async fn corrupt_wal_files_are_rejected() {
    let d = db(KT).await;
    d.c.commit_wal_batch(op(&section(1))).await.unwrap();
    let b = B::new()
        .node("/s/2", "section", json!({}))
        .version("v", "/s/2", "Section two.", json!({}))
        .version(
            "w",
            "/s/1",
            "Section one, revised.",
            json!({"state": {"valid_from": "2010-01-01", "tier": "machine"}}),
        );
    d.c.commit_wal_batch(op(&b)).await.unwrap();
    let head = d.head().await;
    let entry = head.wal.last().unwrap().clone();
    let patch = entry
        .delta_patch
        .clone()
        .expect("a superseded version needs a delta patch");
    d.store
        .client()
        .put_overwrite(&entry.data.path, Bytes::from_static(b"not parquet"))
        .await
        .unwrap();
    d.store.cache().clear_ring();
    let e = load_wal_data(&d.store, &entry).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");
    let e =
        DatabaseSnapshot::load_with_policy(&d.store, &head, SupersessionPolicy::from_pack(&d.pack))
            .await
            .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");
    d.store
        .client()
        .put_overwrite(&patch.path, Bytes::from_static(b"not a patch"))
        .await
        .unwrap();
    d.store.cache().clear_ring();
    let e = d
        .store
        .read_file(&FileRef::new(patch.path.clone(), patch.size, patch.sha256))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");
}

#[tokio::test]
async fn reviews_and_erasures_go_through_the_log_once_it_holds_entries() {
    let d = db(KT).await;
    let o = d.c.commit_wal_batch(op(&section(1))).await.unwrap();
    let vid = *o.assigned.versions.get("v").unwrap();
    let before = d.head().await.tx;
    d.reviews(
        &bob(),
        &[(TargetType::Version, vid.get(), "approve", None)],
        false,
    )
    .await
    .unwrap();
    let head = d.head().await;
    assert!(head.tx > before);
    assert_eq!(head.wal.last().unwrap().tx, head.tx, "a WAL commit");
    let e =
        d.c.commit_wal_batch(op(&B::new().erase("version", vid.get(), false)))
            .await
            .unwrap();
    let head = d.head().await;
    assert_eq!(head.kind, CommitKind::Erase);
    assert!(head.wal.iter().any(|w| w.tx == e.tx));
    assert_cache_matches_store(&d).await;
    let seg =
        d.c.stage_build_and_commit(&section(5).0, &alice())
            .await
            .unwrap();
    assert!(
        seg.segments.is_empty(),
        "staged writes follow the log while it holds entries"
    );
    assert_cache_matches_store(&d).await;
}

fn verified(from: &str, asserted: Option<&str>) -> serde_json::Value {
    let mut s = json!({"valid_from": from, "lifecycle": "verified", "tier": "machine"});
    if let Some(a) = asserted {
        s["asserted_at"] = json!(a);
    }
    json!({ "state": s })
}

fn rules_of(e: &normadb_types::NormaError) -> Vec<String> {
    e.details().iter().filter_map(|d| d.rule.clone()).collect()
}

#[tokio::test]
async fn sixteen_operations_with_four_failures_report_every_rule() {
    let d = db(KT).await;
    let base =
        d.c.commit_wal_batch(op(&B::new()
            .node("/k/dated", "section", json!({}))
            .version(
                "d",
                "/k/dated",
                "Dated.",
                verified("2000-01-01", Some("2000-01-01")),
            )
            .approve("version", "d")
            .node("/k/undated", "section", json!({}))
            .version("u", "/k/undated", "Undated.", verified("2000-01-01", None))
            .approve("version", "u")
            .node("/k/pre", "section", json!({}))
            .version("p", "/k/pre", "Preconditioned.", json!({}))))
            .await
            .unwrap();
    let dated = base.assigned.versions["d"].get();
    let pre = base.assigned.versions["p"].get();
    let stale_tx = op(&B::new().change_raw(json!({
        "target": {"type": "version", "id": pre},
        "set": {"lifecycle": "rejected"},
        "expect_tx": 1
    })));
    let stale_hash = op(&B::new().change("version", pre, json!({"lifecycle": "rejected"})))
        .with_expect_state_hash(
            TargetType::Version,
            pre,
            normadb_types::Sha256::digest(b"stale"),
        );
    let invariants = op(&B::new()
        .version(
            "n",
            "/k/undated",
            "Overlapping.",
            verified("2010-01-01", None),
        )
        .approve("version", "n")
        .change("version", dated, json!({"valid_to": "2010-01-01"})));
    let unreviewed = op(&B::new().node("/k/rule", "rule", json!({})).version(
        "r",
        "/k/rule",
        "Unreviewed.",
        verified("2000-01-01", None),
    ));
    let mut failing = vec![
        (stale_tx, ErrorCode::Conflict),
        (stale_hash, ErrorCode::Conflict),
        (invariants, ErrorCode::InvariantViolation),
        (unreviewed, ErrorCode::ReviewRequired),
    ]
    .into_iter();
    let mut expected = Vec::new();
    let ops: Vec<GroupOp> = (0..16)
        .map(|i| {
            if i % 4 == 3 {
                let (o, code) = failing.next().unwrap();
                expected.push(code);
                o
            } else {
                op(&section(i))
            }
        })
        .collect();
    let before = d.head().await;
    let out = d.c.commit_wal_group(&ops).await;
    let head = d.head().await;
    assert_eq!(head.tx.get(), before.tx.get() + 1, "one commit");
    assert_eq!(head.wal.len(), 2);
    assert_eq!(head.batches.len(), 12);
    let mut rules = std::collections::BTreeSet::new();
    let mut codes = Vec::new();
    for (i, r) in out.iter().enumerate() {
        if i % 4 == 3 {
            let e = r.as_ref().unwrap_err();
            codes.push(e.code());
            rules.extend(rules_of(e));
            assert!(!head.batches.contains(ops[i].batch_id()));
        } else {
            let o = r.as_ref().unwrap();
            assert_eq!(o.tx, head.tx);
            assert_eq!(o.wal_id, Some(head.wal[1].id));
            assert!(!o.idempotent_replay);
        }
    }
    assert_eq!(codes, expected);
    for rule in ["expect_tx", "expect_state_hash", "K9", "K13", "K7"] {
        assert!(
            rules.contains(rule),
            "no failure with rule {rule}: {rules:?}"
        );
    }
    assert_cache_matches_store(&d).await;
    let again = d.c.commit_wal_group(&ops).await;
    for (i, r) in again.iter().enumerate() {
        if i % 4 == 3 {
            assert_eq!(r.as_ref().unwrap_err().code(), expected[i / 4]);
        } else {
            assert!(r.as_ref().unwrap().idempotent_replay);
        }
    }
    assert_eq!(d.head().await.tx, head.tx, "nothing new commits");
}

fn review_op(who: Identity, v: u64, verdict: &str, mode: ReviewMode) -> GroupOp {
    let b = B::new().review(
        json!({"target": {"type": "version", "id": v}, "verdict": verdict,
                                   "tier": "reviewed"}),
    );
    GroupOp::new(b.0, who).with_reviews(mode)
}

#[tokio::test]
async fn reviews_of_one_group_count_each_other() {
    let d = db(KT).await;
    let o = d.c.commit_wal_batch(op(&section(1))).await.unwrap();
    let v = o.assigned.versions["v"].get();
    let ops = [bob(), carol()].map(|who| review_op(who, v, "approve", ReviewMode::Apply));
    let outs = d.c.commit_wal_group(&ops).await;
    let targets: Vec<_> = outs
        .into_iter()
        .map(|o| o.unwrap().reviews.unwrap().targets.remove(0))
        .collect();
    assert!(!targets[0].verified && targets[0].remaining_approvals == 1);
    assert!(targets[1].verified && targets[1].remaining_approvals == 0);
    let snap = d.c.snapshot().await.unwrap();
    let s = snap.version_state(VersionId::new(v).unwrap()).unwrap();
    assert_eq!(
        (s.lifecycle, s.tier.as_str()),
        (Lifecycle::Verified, "reviewed")
    );
    assert_eq!(d.head().await.summary.state_changes, 1);
}

#[tokio::test]
async fn a_review_waits_for_the_next_group_when_a_sibling_changes_its_target() {
    let d = db(KT).await;
    let o = d.c.commit_wal_batch(op(&section(1))).await.unwrap();
    let v = o.assigned.versions["v"].get();
    let patch = op(&B::new().change("version", v, json!({"valid_to": "2030-01-01"})));
    let reject = review_op(bob(), v, "reject", ReviewMode::Record);
    let mut outs = d.c.commit_wal_group(&[patch, reject.clone()]).await;
    let e = outs.pop().unwrap().unwrap_err();
    outs.pop().unwrap().unwrap();
    assert_eq!(
        e.details()[0].rule.as_deref(),
        Some(GROUP_CONFLICT_RULE),
        "{e:?}"
    );
    d.c.commit_wal_batch(reject).await.unwrap();
    let approve = review_op(carol(), v, "approve", ReviewMode::Record);
    let o = d.c.commit_wal_batch(approve).await.unwrap();
    assert!(
        o.reviews.unwrap().targets[0].blocked_by_reject,
        "the reject came after the state change"
    );
}
