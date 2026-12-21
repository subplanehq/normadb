//! Leases, pins, two-phase garbage collection and physical erasure
//! (spec 07 §3–§5).
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeSet;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use common::*;
use futures::stream::BoxStream;
use normadb_maint::{
    abort_stale_multipart_uploads, check_exact_replay, compact_all, compute_liveness, create_pin,
    delete_pin, execute_compaction, gc_plan, gc_sweep, get_pin, list_active_leases,
    list_active_pins, list_pins, remove_stale_staged_files, run_erasure_pipeline, verify,
    LeaseManager, VerifyCheck, STAGED_MIN_AGE_SECS,
};
use normadb_pack::DomainPack;
use normadb_store::{
    is_missing_object, layout, DatabaseStore, FileRef, Manifest, MultipartConfig,
    ObjectStoreClient, ReaderLease, SegmentEntry,
};
use normadb_types::{
    CommitKind, DbSettings, ErrorCode, StateHistoryPolicy, TargetType, TimestampUs, Tx,
};
use normadb_write::build::segment::{load_segment_data, LoadScope};
use normadb_write::commit::{create_database, Committer};
use object_store::memory::InMemory;
use object_store::multipart::{MultipartStore, PartId};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartId, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use parking_lot::Mutex;
use serde_json::json;

const SEC: i64 = 1_000_000;

fn at(base: TimestampUs, secs: i64) -> TimestampUs {
    TimestampUs(base.0 + secs * SEC)
}

/// A time at which every commit made so far is past retention.
fn past_retention(head: &Manifest) -> TimestampUs {
    at(
        TimestampUs::now(),
        i64::try_from(head.settings.retention_secs).unwrap() + 60,
    )
}

fn grace(head: &Manifest) -> i64 {
    i64::try_from(head.settings.grace_secs).unwrap()
}

async fn exists(db: &Db, path: &str) -> bool {
    match db.store.client().head(path).await {
        Ok(_) => true,
        Err(e) if is_missing_object(&e) => false,
        Err(e) => panic!("{e:?}"),
    }
}

fn files(segs: &[SegmentEntry]) -> BTreeSet<String> {
    segs.iter()
        .flat_map(|s| s.files().map(|f| f.path))
        .collect()
}

/// Three delta segments, then a full compaction: returns the commit before
/// the compaction and its (now obsolete) segment files.
async fn obsolete_commit(db: &Db) -> (Tx, BTreeSet<String>) {
    for i in 0..3 {
        let uri = format!("/s/{i}");
        db.ok(&B::new().node(&uri, "statute_section", json!({})).vp(
            &format!("v{i}"),
            &uri,
            &format!("Rule {i} on wages."),
            json!({}),
        ))
        .await;
    }
    let old = db.head().await;
    execute_compaction(&db.c, &compact_all(&old).unwrap())
        .await
        .unwrap();
    let head = db.head().await;
    let live = files(&head.segments);
    let obsolete: BTreeSet<String> = files(&old.segments).difference(&live).cloned().collect();
    assert!(!obsolete.is_empty());
    (old.tx, obsolete)
}

#[tokio::test(flavor = "multi_thread")]
async fn leases_track_queries_and_expire_by_store_time() {
    let db = db(LEGAL).await;
    let (old_tx, _) = obsolete_commit(&db).await;
    let head = db.head().await;
    let lm = LeaseManager::new(db.store.clone(), "q-7f3a", head.tx).unwrap();
    assert!(LeaseManager::new(db.store.clone(), "bad/id", head.tx).is_err());

    let g1 = lm.acquire_tx(head.tx).unwrap();
    assert_eq!(lm.tx_min(), head.tx);
    let store_t = lm.renew().await.unwrap();
    {
        let _g2 = lm.acquire_tx(head.tx).unwrap();
        let g_old = lm.acquire_tx(old_tx).unwrap();
        assert_eq!(g_old.tx(), old_tx);
        assert_eq!(lm.tx_min(), old_tx);
        lm.renew().await.unwrap();
        let stored = db.store.read_lease("q-7f3a").await.unwrap().unwrap();
        assert_eq!(stored.lease.tx_min, old_tx);
    }
    assert_eq!(lm.tx_min(), head.tx);
    drop(g1);
    assert!(lm.renewal_due_at(TimestampUs::now()), "tx_min moved");
    lm.renew().await.unwrap();
    assert_eq!(
        db.store
            .read_lease("q-7f3a")
            .await
            .unwrap()
            .unwrap()
            .lease
            .tx_min,
        head.tx
    );
    assert!(!lm.renewal_due_at(TimestampUs::now()));
    assert!(lm.renewal_due_at(at(TimestampUs::now(), 61)));

    let now = TimestampUs::now();
    assert!(lm.check_serving_at(old_tx, at(now, 200)).is_ok());
    let e = lm.check_serving_at(old_tx, at(now, 241)).unwrap_err();
    assert_eq!(e.code(), ErrorCode::Unavailable);
    assert!(lm.check_serving_at(head.tx, at(now, 10_000)).is_ok());

    let (active, expired) = list_active_leases(&db.store, store_t).await.unwrap();
    assert_eq!(active.len(), 1);
    assert!(expired.is_empty());
    let store_now = lm.store_now().await.unwrap();
    let (active, expired) = list_active_leases(&db.store, at(store_now, 301))
        .await
        .unwrap();
    assert!(active.is_empty());
    assert_eq!(expired, vec!["leases/q-7f3a.json".to_owned()]);

    db.store
        .write_lease(&ReaderLease {
            reader_id: "q-old".into(),
            tx_min: old_tx,
            written_at: TimestampUs::now(),
        })
        .await
        .unwrap();
    let mut settings = head.settings.clone();
    settings.retention_secs = 0;
    db.c.commit_settings(settings).await.unwrap();
    let store_now = lm.store_now().await.unwrap();
    let lv = compute_liveness(&db.store, at(store_now, 10))
        .await
        .unwrap();
    assert_eq!(lv.floor, Some(old_tx));
    let lv = compute_liveness(&db.store, at(store_now, 400))
        .await
        .unwrap();
    assert_eq!(lv.floor, lv.head_tx);
    assert!(lv.expired_leases.contains(&"leases/q-old.json".to_owned()));

    let far = at(store_now, 400);
    gc_plan(&db.store, far).await.unwrap();
    let r = gc_sweep(&db.store, far, true).await.unwrap();
    assert!(r.deleted.contains(&"leases/q-old.json".to_owned()));
    assert!(db.store.read_lease("q-old").await.unwrap().is_none());
    lm.release().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn pins_create_list_get_delete() {
    let db = db(LEGAL).await;
    let (old_tx, _) = obsolete_commit(&db).await;
    let p = create_pin(
        &db.store,
        "audit-2026-q4",
        old_tx,
        "alice@example.org",
        "audit",
        None,
    )
    .await
    .unwrap();
    assert_eq!(p.tx, old_tx);
    assert!(exists(&db, "pins/audit-2026-q4.json").await);
    let dup = create_pin(&db.store, "audit-2026-q4", old_tx, "bob", "again", None)
        .await
        .unwrap_err();
    assert_eq!(dup.code(), ErrorCode::Conflict);
    assert_eq!(get_pin(&db.store, "audit-2026-q4").await.unwrap(), p);
    let soon = at(TimestampUs::now(), 5);
    create_pin(&db.store, "short", old_tx, "alice", "scan", Some(soon))
        .await
        .unwrap();
    let past = create_pin(&db.store, "past", old_tx, "a", "b", Some(TimestampUs(1)))
        .await
        .unwrap_err();
    assert_eq!(past.code(), ErrorCode::InvalidRequest);
    assert_eq!(list_pins(&db.store).await.unwrap().len(), 2);
    let active = list_active_pins(&db.store, at(TimestampUs::now(), 10))
        .await
        .unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].pin_id, "audit-2026-q4");
    let future = create_pin(&db.store, "x", Tx::new(10_000).unwrap(), "a", "b", None)
        .await
        .unwrap_err();
    assert_eq!(future.code(), ErrorCode::ReplayUnavailable);

    delete_pin(&db.store, "audit-2026-q4").await.unwrap();
    assert_eq!(
        delete_pin(&db.store, "audit-2026-q4")
            .await
            .unwrap_err()
            .code(),
        ErrorCode::NotFound
    );
    assert_eq!(
        get_pin(&db.store, "audit-2026-q4")
            .await
            .unwrap_err()
            .code(),
        ErrorCode::NotFound
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn pins_keep_commits_and_unpinned_commits_are_collected_after_grace() {
    let db = db(LEGAL).await;
    let (old_tx, obsolete) = obsolete_commit(&db).await;
    let head = db.head().await;
    let live_now = files(&head.segments);
    create_pin(&db.store, "keep", old_tx, "alice", "audit", None)
        .await
        .unwrap();

    let far = past_retention(&head);
    let plan = gc_plan(&db.store, far).await.unwrap();
    assert!(plan.created);
    assert!(plan.plan.files.iter().all(|f| !obsolete.contains(f)));
    assert!(plan.plan.files.iter().all(|f| !live_now.contains(f)));
    let r = gc_sweep(&db.store, at(far, grace(&head)), false)
        .await
        .unwrap();
    assert_eq!(r.plans_completed, vec![head.tx]);
    for f in &obsolete {
        assert!(exists(&db, f).await, "{f} is pinned");
    }
    check_exact_replay(&db.store, old_tx).await.unwrap();
    let q: normadb_query::QueryRequest = serde_json::from_value(json!({
        "tx": old_tx.get(), "query": {"text": "wages"}, "lifecycle": any_life()
    }))
    .unwrap();
    let res = fresh_engine(&db).query(&reader(&[]), &q).await.unwrap();
    assert_eq!(res.pack.replay.level, normadb_query::ReplayLevel::Exact);
    assert_eq!(res.pack.items.len(), 3);

    delete_pin(&db.store, "keep").await.unwrap();
    db.c.commit_settings(head.settings.clone()).await.unwrap();
    let plan = gc_plan(&db.store, far).await.unwrap();
    for f in &obsolete {
        assert!(plan.plan.files.contains(f), "{f} should be planned");
    }
    let early = gc_sweep(&db.store, at(far, grace(&head) - 1), false)
        .await
        .unwrap();
    assert!(early.deleted.is_empty());
    assert!(early.pending > 0);
    assert!(exists(&db, obsolete.iter().next().unwrap()).await);
    let r = gc_sweep(&db.store, at(far, grace(&head)), false)
        .await
        .unwrap();
    for f in &obsolete {
        assert!(r.deleted.contains(f), "{f} should be deleted");
        assert!(!exists(&db, f).await);
    }
    for f in &live_now {
        assert!(exists(&db, f).await, "live file {f} must survive");
    }
    let e = check_exact_replay(&db.store, old_tx).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::ReplayUnavailable);
    assert_eq!(e.details()[0].rule.as_deref(), Some("retention"));
    let e = create_pin(&db.store, "late", old_tx, "a", "b", None)
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::ReplayUnavailable);
    for t in 1..=db.head().await.tx.get() {
        assert!(exists(&db, &layout::manifest_path(Tx::new(t).unwrap())).await);
    }
    assert!(exists(&db, &head.pack.path).await);
    assert!(
        verify(
            &db.store,
            &[VerifyCheck::Chain, VerifyCheck::Files, VerifyCheck::Rebuild]
        )
        .await
        .unwrap()
        .passed
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn sweep_rechecks_liveness_and_resumes_after_a_crash() {
    let db = db(LEGAL).await;
    let (old_tx, obsolete) = obsolete_commit(&db).await;
    let head = db.head().await;
    let far = past_retention(&head);

    let plan = gc_plan(&db.store, far).await.unwrap();
    for f in &obsolete {
        assert!(plan.plan.files.contains(f));
    }
    create_pin(&db.store, "late-audit", old_tx, "alice", "audit", None)
        .await
        .unwrap();
    let r = gc_sweep(&db.store, at(far, grace(&head)), false)
        .await
        .unwrap();
    for f in &obsolete {
        assert!(r.kept_live.contains(f), "{f} became live again");
        assert!(exists(&db, f).await);
    }
    assert_eq!(r.plans_completed, vec![head.tx]);
    assert!(db.store.list_gc_plans().await.unwrap().is_empty());

    delete_pin(&db.store, "late-audit").await.unwrap();
    db.c.commit_settings(head.settings.clone()).await.unwrap();
    let plan = gc_plan(&db.store, far).await.unwrap();
    let half: Vec<&String> = obsolete.iter().step_by(2).collect();
    for f in &half {
        db.store.client().delete(f).await.unwrap();
    }
    let r = gc_sweep(&db.store, at(far, grace(&head)), false)
        .await
        .unwrap();
    assert_eq!(r.already_missing, u64::try_from(half.len()).unwrap());
    for f in &obsolete {
        assert!(!exists(&db, f).await);
    }
    assert_eq!(r.plans_completed, vec![plan.plan.tx]);
    let again = gc_sweep(&db.store, at(far, grace(&head)), false)
        .await
        .unwrap();
    assert!(again.deleted.is_empty() && again.plans_completed.is_empty());
    let replan = gc_plan(&db.store, far).await.unwrap();
    assert!(replan.plan.files.iter().all(|f| !obsolete.contains(f)));
    let fresh = {
        db.c.commit_settings(head.settings.clone()).await.unwrap();
        gc_plan(&db.store, far).await.unwrap()
    };
    assert!(fresh.plan.files.iter().all(|f| !obsolete.contains(f)));
    gc_sweep(&db.store, far, true).await.unwrap();
    assert!(verify(&db.store, &VerifyCheck::ALL).await.unwrap().passed);
}

#[tokio::test(flavor = "multi_thread")]
async fn every_commit_naming_content_erased_by_a_batch_loses_exact_replay_to_erasure() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node("/s/1", "statute_section", json!({}))
            .vp("secret", "/s/1", "Confidential rule on wages.", json!({}))
            .node("/s/2", "statute_section", json!({}))
            .vp("keep", "/s/2", "Public rule on wages.", json!({})))
        .await;
    let before = db.head().await;
    let erasing = db
        .ok(&B::new()
            .node("/s/3", "statute_section", json!({}))
            .vp("later", "/s/3", "Another rule on wages.", json!({}))
            .erase("version", vid(&o, "secret").get(), false))
        .await;
    let erased = db.head().await;
    assert_eq!(erased.tx, erasing.tx);
    assert_ne!(erased.kind, CommitKind::Erase);
    let r = run_erasure_pipeline(&db.c, true).await.unwrap();
    assert_eq!(r.compactions.len(), 1);
    for t in [before.tx, erased.tx] {
        let e = check_exact_replay(&db.store, t).await.unwrap_err();
        assert_eq!(e.code(), ErrorCode::ReplayUnavailable, "commit {t}");
        assert_eq!(
            e.details()[0].rule.as_deref(),
            Some("erased"),
            "commit {t}: {e}"
        );
    }
    check_exact_replay(&db.store, db.head().await.tx)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_losing_only_state_rows_of_an_erased_item_reports_erased() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node("/s/1", "statute_section", json!({}))
            .vp("secret", "/s/1", "Confidential rule on wages.", json!({}))
            .node("/s/2", "statute_section", json!({}))
            .vp("keep", "/s/2", "Public rule on wages.", json!({})))
        .await;
    let secret = vid(&o, "secret");
    let created = db.head().await;
    db.ok(&B::new().correct(
        "version",
        secret.get(),
        json!({"valid_from": "2001-01-01"}),
        "Moved at the request of the author",
    ))
    .await;
    let corrected = db.head().await;
    let state_only: Vec<SegmentEntry> = corrected
        .segments
        .iter()
        .filter(|s| created.segment(s.id).is_none())
        .cloned()
        .collect();
    assert_eq!(state_only.len(), 1);
    assert!(state_only[0]
        .ids
        .version
        .is_none_or(|[a, b]| secret.get() < a || b < secret.get()));
    db.c.commit_erase(
        &[(TargetType::Version, secret.get())],
        "court order",
        false,
        &alice(),
    )
    .await
    .unwrap();

    let r = run_erasure_pipeline(&db.c, true).await.unwrap();
    assert_eq!(r.compactions.len(), 2);
    assert_eq!(r.compactions[1].removed, vec![state_only[0].id]);
    let between = r.compactions[0].tx;
    let m = db.store.read_manifest_arc(between).await.unwrap().0;
    assert!(m.segment(state_only[0].id).is_some());
    for f in files(&state_only) {
        assert!(!exists(&db, &f).await, "{f} still holds the erased note");
    }
    let e = check_exact_replay(&db.store, between).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::ReplayUnavailable);
    assert_eq!(e.details()[0].rule.as_deref(), Some("erased"), "{e}");
}

#[tokio::test(flavor = "multi_thread")]
async fn erasure_overrides_pins_and_retention() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node("/s/1", "statute_section", json!({}))
            .vp("secret", "/s/1", "Confidential rule on wages.", json!({}))
            .node("/s/2", "statute_section", json!({}))
            .vp("keep", "/s/2", "Public rule on wages.", json!({}))
            .node("/s/3", "statute_section", json!({}))
            .vp("later", "/s/3", "Another rule on wages.", json!({})))
        .await;
    let t = db.head().await;
    let held = files(&t.segments);
    create_pin(&db.store, "audit", t.tx, "alice", "evidence", None)
        .await
        .unwrap();
    db.c.commit_erase(
        &[(TargetType::Version, vid(&o, "secret").get())],
        "court order",
        false,
        &alice(),
    )
    .await
    .unwrap();

    let r = run_erasure_pipeline(&db.c, true).await.unwrap();
    assert_eq!(r.compactions.len(), 1);
    assert_eq!(r.compactions[0].removed_content.versions, 1);
    let sweep = r.sweep.unwrap();
    for f in &held {
        assert!(!exists(&db, f).await, "{f} still holds erased content");
        assert!(sweep.deleted.contains(f));
    }
    assert!(
        get_pin(&db.store, "audit").await.is_ok(),
        "the pin itself stays"
    );
    let head = db.head().await;
    for s in &head.segments {
        let d = load_segment_data(&db.store, s, LoadScope::All)
            .await
            .unwrap();
        assert!(d
            .text_blocks
            .iter()
            .all(|b| b.version_id != vid(&o, "secret") && !b.text.contains("Confidential")));
    }
    let e = check_exact_replay(&db.store, t.tx).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::ReplayUnavailable);
    assert_eq!(e.details()[0].rule.as_deref(), Some("erased"));
    let settings = DbSettings {
        state_history: StateHistoryPolicy::Seconds(0),
        ..head.settings.clone()
    };
    db.c.commit_settings(settings).await.unwrap();
    let q: normadb_query::QueryRequest = serde_json::from_value(json!({
        "tx": t.tx.get(), "query": {"text": "wages"}, "lifecycle": any_life()
    }))
    .unwrap();
    let e = fresh_engine(&db).query(&reader(&[]), &q).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::ReplayUnavailable, "{e:?}");
    let q: normadb_query::QueryRequest =
        serde_json::from_value(json!({"query": {"text": "wages"}, "lifecycle": any_life()}))
            .unwrap();
    let res = fresh_engine(&db).query(&reader(&[]), &q).await.unwrap();
    assert_eq!(res.pack.items.len(), 2);
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");

    let t2 = db.head().await;
    let held2 = files(&t2.segments);
    create_pin(&db.store, "audit-2", t2.tx, "alice", "evidence", None)
        .await
        .unwrap();
    db.c.commit_erase(
        &[(TargetType::Version, vid(&o, "later").get())],
        "court order",
        true,
        &alice(),
    )
    .await
    .unwrap();
    let r = run_erasure_pipeline(&db.c, false).await.unwrap();
    assert!(r.sweep.is_none());
    assert!(!r.plan.erasure_forced.is_empty());
    let rewritten: BTreeSet<_> = r
        .compactions
        .iter()
        .flat_map(|c| c.removed.clone())
        .collect();
    assert!(!rewritten.is_empty());
    let s = gc_sweep(&db.store, TimestampUs::now(), false)
        .await
        .unwrap();
    assert!(!s.deleted.is_empty());
    let head = db.head().await;
    for seg in &t2.segments {
        let gone = rewritten.contains(&seg.id);
        for f in seg.files().map(|f| f.path) {
            assert_eq!(exists(&db, &f).await, !gone, "{f}");
            if !gone {
                assert!(held2.contains(&f) && files(&head.segments).contains(&f));
            }
        }
    }
    assert!(verify(&db.store, &VerifyCheck::ALL).await.unwrap().passed);
}

#[derive(Debug, Default)]
struct StuckUploads {
    inner: Arc<InMemory>,
    stuck: AtomicBool,
    completed: AtomicU64,
    aborted: AtomicU64,
}

fn injected(operation: &str) -> object_store::Error {
    object_store::Error::Generic {
        store: "stuck",
        source: format!("injected {operation} failure").into(),
    }
}

#[async_trait]
impl MultipartStore for StuckUploads {
    async fn create_multipart(&self, path: &Path) -> object_store::Result<MultipartId> {
        self.inner.create_multipart(path).await
    }

    async fn put_part(
        &self,
        path: &Path,
        id: &MultipartId,
        part_idx: usize,
        data: PutPayload,
    ) -> object_store::Result<PartId> {
        self.inner.put_part(path, id, part_idx, data).await
    }

    async fn complete_multipart(
        &self,
        path: &Path,
        id: &MultipartId,
        parts: Vec<PartId>,
    ) -> object_store::Result<PutResult> {
        if self.stuck.load(Ordering::SeqCst) {
            return Err(injected("complete_multipart"));
        }
        let done = self.inner.complete_multipart(path, id, parts).await?;
        self.completed.fetch_add(1, Ordering::SeqCst);
        Ok(done)
    }

    async fn abort_multipart(&self, path: &Path, id: &MultipartId) -> object_store::Result<()> {
        if self.stuck.load(Ordering::SeqCst) {
            return Err(injected("abort_multipart"));
        }
        self.inner.abort_multipart(path, id).await?;
        self.aborted.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

fn plant_staged(root: &std::path::Path, key: &str, age_secs: u64) {
    let path = root.join(key);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let file = std::fs::File::create(&path).unwrap();
    std::io::Write::write_all(&mut &file, b"half a write").unwrap();
    let modified = file.metadata().unwrap().modified().unwrap() - Duration::from_secs(age_secs);
    file.set_modified(modified).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn sweep_removes_stale_staged_local_files_and_spares_young_ones() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(DatabaseStore::new(
        ObjectStoreClient::local_fs(dir.path()).unwrap(),
    ));
    let pack = DomainPack::parse(LEGAL).unwrap();
    let settings = DbSettings {
        grace_secs: 0,
        ..DbSettings::default()
    };
    create_database(&store, &pack, Some(settings), "creator")
        .await
        .unwrap();
    let before = store.client().list_prefix("").await.unwrap();
    let stale_segment = "segments/00000000000000f1/canonical/v.parquet#1";
    let stale_manifest = "manifests/00000000000000000002.json#3";
    let young = "segments/00000000000000f1/canonical/v.parquet#2";
    plant_staged(dir.path(), stale_segment, STAGED_MIN_AGE_SECS + 600);
    plant_staged(dir.path(), stale_manifest, STAGED_MIN_AGE_SECS + 60);
    plant_staged(dir.path(), young, STAGED_MIN_AGE_SECS - 600);
    plant_staged(
        dir.path(),
        "segments/00000000000000f1/not#staged",
        STAGED_MIN_AGE_SECS * 2,
    );

    let staged: Vec<String> = store
        .client()
        .list_staged()
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.path)
        .collect();
    assert_eq!(staged, vec![stale_manifest, stale_segment, young]);
    let listed: Vec<String> = store
        .client()
        .list_prefix("")
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.path)
        .filter(|p| p.contains('#'))
        .collect();
    assert_eq!(listed, vec!["segments/00000000000000f1/not#staged"]);
    assert!(store
        .client()
        .delete_staged("manifests/x.json")
        .await
        .is_err());

    let held = remove_stale_staged_files(&store, TimestampUs::now(), 2 * STAGED_MIN_AGE_SECS)
        .await
        .unwrap();
    assert!(held.removed.is_empty());
    assert_eq!(held.pending, 3);

    let swept = gc_sweep(&store, TimestampUs::now(), false).await.unwrap();
    assert_eq!(swept.removed_staged, vec![stale_manifest, stale_segment]);
    assert_eq!(swept.pending_staged, 1);
    assert!(!dir.path().join(stale_segment).exists());
    assert!(!dir.path().join(stale_manifest).exists());
    assert!(dir.path().join(young).exists());
    assert!(dir
        .path()
        .join("segments/00000000000000f1/not#staged")
        .exists());
    let after = store.client().list_prefix("").await.unwrap();
    assert_eq!(
        after
            .iter()
            .filter(|m| !m.path.contains('#') && !m.path.starts_with("leases/"))
            .count(),
        before.len()
    );

    let again = gc_sweep(&store, TimestampUs::now(), false).await.unwrap();
    assert!(again.removed_staged.is_empty());
    assert_eq!(again.pending_staged, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn sweep_aborts_stale_multipart_uploads_and_spares_young_ones() {
    let uploads = Arc::new(StuckUploads::default());
    let client = ObjectStoreClient::new_with_multipart(
        Arc::clone(&uploads.inner) as Arc<dyn ObjectStore>,
        Arc::clone(&uploads) as Arc<dyn MultipartStore>,
        Path::from("db"),
    )
    .with_multipart_config(
        MultipartConfig::default()
            .with_threshold(256)
            .with_part_size(1024),
    );
    let store = Arc::new(DatabaseStore::new(client));
    let pack = DomainPack::parse(LEGAL).unwrap();
    create_database(&store, &pack, None, "creator")
        .await
        .unwrap();
    let committer = Committer::start(Arc::clone(&store), "writer-1")
        .await
        .unwrap();
    let batch = B::new().node("/s/1", "statute_section", json!({})).vp(
        "v1",
        "/s/1",
        "Rule 1 on wages.",
        json!({}),
    );
    committer
        .stage_build_and_commit(&batch.0, &alice())
        .await
        .unwrap();
    let head = store.read_head(None).await.unwrap().0;
    let segment_files: Vec<FileRef> = head.segments.iter().flat_map(SegmentEntry::files).collect();
    assert!(segment_files.iter().any(|f| f.size > 256));
    for f in &segment_files {
        store.read_file(f).await.unwrap();
    }
    assert!(uploads.completed.load(Ordering::SeqCst) >= 1);
    assert!(store
        .client()
        .list_multipart_uploads()
        .await
        .unwrap()
        .is_empty());

    uploads.stuck.store(true, Ordering::SeqCst);
    let stale_path = "segments/00000000000000f1/canonical/stale.parquet";
    let young_path = "segments/00000000000000f1/canonical/young.parquet";
    let body = Bytes::from(vec![7u8; 600]);
    assert!(store
        .put_segment_file(stale_path, body.clone())
        .await
        .is_err());
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(store
        .put_segment_file(young_path, body.clone())
        .await
        .is_err());
    let journal = store.client().list_multipart_uploads().await.unwrap();
    assert_eq!(journal.len(), 2);
    let stale = journal
        .iter()
        .find(|u| u.record.path == stale_path)
        .unwrap()
        .clone();
    let young = journal
        .iter()
        .find(|u| u.record.path == young_path)
        .unwrap()
        .clone();
    assert!(young.last_modified.0 > stale.last_modified.0);

    let failing = abort_stale_multipart_uploads(&store, at(young.last_modified, 1), 0)
        .await
        .unwrap();
    assert!(failing.aborted.is_empty());
    assert_eq!((failing.pending, failing.failed), (0, 2));
    assert_eq!(
        store.client().list_multipart_uploads().await.unwrap().len(),
        2
    );

    uploads.stuck.store(false, Ordering::SeqCst);
    let g = grace(&head);
    let first = gc_sweep(&store, at(stale.last_modified, g), false)
        .await
        .unwrap();
    assert_eq!(first.aborted_uploads, vec![stale_path.to_owned()]);
    assert_eq!(first.pending_uploads, 1);
    assert!(first.deleted.is_empty());
    assert_eq!(
        store.client().list_multipart_uploads().await.unwrap(),
        vec![young.clone()]
    );
    assert_eq!(uploads.aborted.load(Ordering::SeqCst), 1);
    assert_eq!(store.client().get_opt(stale_path).await.unwrap(), None);

    let second = gc_sweep(&store, at(young.last_modified, g), false)
        .await
        .unwrap();
    assert_eq!(second.aborted_uploads, vec![young_path.to_owned()]);
    assert_eq!(second.pending_uploads, 0);
    assert!(store
        .client()
        .list_multipart_uploads()
        .await
        .unwrap()
        .is_empty());
    assert_eq!(uploads.aborted.load(Ordering::SeqCst), 2);
    for f in &segment_files {
        store.read_file(f).await.unwrap();
    }
}

#[derive(Debug)]
struct ManifestReads {
    inner: InMemory,
    gets: Mutex<Vec<Tx>>,
}

impl ManifestReads {
    fn new() -> Self {
        Self {
            inner: InMemory::new(),
            gets: Mutex::new(Vec::new()),
        }
    }

    fn take(&self) -> Vec<Tx> {
        std::mem::take(&mut *self.gets.lock())
    }
}

impl fmt::Display for ManifestReads {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ManifestReads({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for ManifestReads {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let manifest = location
            .as_ref()
            .strip_prefix("db/")
            .and_then(layout::parse_manifest_tx)
            .filter(|_| !options.head);
        if let Some(tx) = manifest {
            self.gets.lock().push(tx);
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

async fn counted_db() -> (Db, Arc<ManifestReads>) {
    let reads = Arc::new(ManifestReads::new());
    let client =
        ObjectStoreClient::new(Arc::clone(&reads) as Arc<dyn ObjectStore>, Path::from("db"));
    let store = Arc::new(DatabaseStore::new(client));
    let pack = DomainPack::parse(LEGAL).unwrap();
    let settings = DbSettings {
        retention_secs: 0,
        ..DbSettings::default()
    };
    create_database(&store, &pack, Some(settings), "creator")
        .await
        .unwrap();
    let c = Committer::start(Arc::clone(&store), "writer-1")
        .await
        .unwrap();
    let engine = normadb_query::QueryEngine::new(Arc::clone(&store)).with_today(today());
    (
        Db {
            store,
            c,
            pack,
            engine,
        },
        reads,
    )
}

fn cold(db: &Db) -> DatabaseStore {
    DatabaseStore::new(db.store.client().clone())
}

fn txs(range: std::ops::RangeInclusive<u64>, extra: Tx) -> BTreeSet<Tx> {
    range.map(tx).chain(std::iter::once(extra)).collect()
}

fn distinct(reads: &[Tx]) -> BTreeSet<Tx> {
    let set: BTreeSet<Tx> = reads.iter().copied().collect();
    assert_eq!(
        set.len(),
        reads.len(),
        "a manifest was read twice: {reads:?}"
    );
    set
}

async fn data_commit(db: &Db, i: usize) {
    let uri = format!("/s/{i}");
    db.ok(&B::new().node(&uri, "statute_section", json!({})).vp(
        &format!("v{i}"),
        &uri,
        &format!("Rule {i} on wages."),
        json!({}),
    ))
    .await;
}

async fn window_reads(history: u64) -> [usize; 5] {
    let (db, reads) = counted_db().await;
    data_commit(&db, 0).await;
    let pinned = db.head().await;
    data_commit(&db, 1).await;
    execute_compaction(&db.c, &compact_all(&db.head().await).unwrap())
        .await
        .unwrap();
    let compacted = db.head().await;
    for _ in compacted.tx.get()..history {
        db.c.commit_settings(compacted.settings.clone())
            .await
            .unwrap();
    }
    let head = db.head().await;
    assert_eq!(head.tx.get(), history);
    let pinned_files = files(&pinned.segments);
    assert!(pinned_files.is_disjoint(&files(&head.segments)));
    create_pin(&db.store, "audit", pinned.tx, "alice", "audit", None)
        .await
        .unwrap();

    let floor = tx(history - 4);
    let window_start = db.store.read_manifest_arc(floor).await.unwrap().0;
    let now = window_start.committed_at;
    reads.take();
    let lv = compute_liveness(&cold(&db), now).await.unwrap();
    let liveness = reads.take();
    assert_eq!(lv.floor, Some(floor));
    assert_eq!(lv.retained, txs(floor.get()..=history, pinned.tx));
    for f in &pinned_files {
        assert!(lv.is_live(f), "pinned {f} must stay live");
    }
    let probes: BTreeSet<Tx> = [0, 1, 3, 4, 5, 7]
        .into_iter()
        .map(|back| tx(history - back))
        .chain(std::iter::once(pinned.tx))
        .collect();
    assert_eq!(
        distinct(&liveness),
        probes,
        "the head, its predecessor, the floor search and the pin are read; \
         no drop commit lies in the window"
    );
    let r = gc_sweep(&cold(&db), now, false).await.unwrap();
    assert!(r.deleted.is_empty());
    let sweep = reads.take();
    assert_eq!(distinct(&sweep), distinct(&liveness));

    let leased = tx(history - 10);
    db.store
        .write_lease(&ReaderLease {
            reader_id: "q-window".into(),
            tx_min: leased,
            written_at: TimestampUs::now(),
        })
        .await
        .unwrap();
    let now = TimestampUs::now();
    reads.take();
    let lv = compute_liveness(&cold(&db), now).await.unwrap();
    let leased_liveness = reads.take();
    assert_eq!(lv.floor, Some(leased));
    assert_eq!(lv.retained, txs(leased.get()..=history, pinned.tx));
    assert_eq!(
        distinct(&leased_liveness),
        BTreeSet::from([leased, tx(history - 1), tx(history), pinned.tx]),
        "a lease below the retention floor reads its floor, the head and its \
         predecessor, not its range"
    );
    gc_sweep(&cold(&db), now, false).await.unwrap();
    let leased_sweep = reads.take();
    assert_eq!(distinct(&leased_sweep), distinct(&leased_liveness));
    db.store.delete_lease("q-window").await.unwrap();

    let now = TimestampUs::now();
    let plan = gc_plan(&db.store, now).await.unwrap();
    assert!(plan.plan.files.iter().all(|f| !pinned_files.contains(f)));
    reads.take();
    let r = gc_sweep(&cold(&db), at(now, grace(&head)), false)
        .await
        .unwrap();
    let pinned_reads = reads.take();
    assert_eq!(
        distinct(&pinned_reads),
        BTreeSet::from([pinned.tx, head.tx])
    );
    assert_eq!(r.plans_completed, vec![head.tx]);
    assert!(r.deleted.contains(&layout::view_path(tx(history - 1))));
    let head_files = files(&head.segments);
    for f in pinned_files.iter().chain(&head_files) {
        assert!(exists(&db, f).await, "{f} must survive");
    }
    assert!(exists(&db, &layout::view_path(pinned.tx)).await);
    check_exact_replay(&db.store, pinned.tx).await.unwrap();

    [
        liveness.len(),
        sweep.len(),
        leased_liveness.len(),
        leased_sweep.len(),
        pinned_reads.len(),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn gc_manifest_reads_follow_the_window_and_pins_not_the_log_length() {
    let short = Box::pin(window_reads(30)).await;
    let long = Box::pin(window_reads(150)).await;
    assert_eq!(short, [7, 7, 4, 4, 2]);
    assert_eq!(short, long);
}

#[tokio::test(flavor = "multi_thread")]
async fn immediate_erasure_reads_only_the_erase_commits_the_head_names() {
    let (db, reads) = counted_db().await;
    let o = db
        .ok(&B::new()
            .node("/s/1", "statute_section", json!({}))
            .vp("secret", "/s/1", "Confidential rule on wages.", json!({}))
            .node("/s/2", "statute_section", json!({}))
            .vp("keep", "/s/2", "Public rule on wages.", json!({})))
        .await;
    let pinned = db.head().await;
    let held = files(&pinned.segments);
    create_pin(&db.store, "evidence", pinned.tx, "alice", "evidence", None)
        .await
        .unwrap();
    for _ in 0..40 {
        db.c.commit_settings(pinned.settings.clone()).await.unwrap();
    }
    db.c.commit_erase(
        &[(TargetType::Version, vid(&o, "secret").get())],
        "court order",
        true,
        &alice(),
    )
    .await
    .unwrap();
    let erase_tx = db.head().await.tx;
    let r = run_erasure_pipeline(&db.c, false).await.unwrap();
    assert_eq!(r.compactions.len(), 1);
    assert!(r.sweep.is_none());
    let head = db.head().await;
    assert!(held.is_disjoint(&files(&head.segments)));
    for f in &held {
        assert!(exists(&db, f).await, "{f} waits for the sweep");
    }

    reads.take();
    let s = gc_sweep(&cold(&db), TimestampUs::now(), false)
        .await
        .unwrap();
    let read = reads.take();
    for f in &held {
        assert!(s.deleted.contains(f), "{f} holds erased content");
        assert!(!exists(&db, f).await);
    }
    assert_eq!(
        distinct(&read),
        BTreeSet::from([pinned.tx, erase_tx, head.tx])
    );
    assert!(get_pin(&db.store, "evidence").await.is_ok());
    let e = check_exact_replay(&db.store, pinned.tx).await.unwrap_err();
    assert_eq!(e.details()[0].rule.as_deref(), Some("erased"));
    assert!(verify(&db.store, &VerifyCheck::ALL).await.unwrap().passed);
}

#[tokio::test(flavor = "multi_thread")]
async fn sweep_keeps_planned_files_younger_than_grace_by_store_time() {
    let db = db(LEGAL).await;
    data_commit(&db, 0).await;
    let head = db.head().await;
    let g = grace(&head);
    let in_flight = "segments/00000000000000f1/canonical/in-flight.parquet";
    db.store
        .put_segment_file(in_flight, Bytes::from_static(b"in flight"))
        .await
        .unwrap();
    let written = db
        .store
        .client()
        .head(in_flight)
        .await
        .unwrap()
        .last_modified;

    let plan = gc_plan(&db.store, at(written, -2 * g)).await.unwrap();
    assert!(plan.plan.files.contains(&in_flight.to_owned()));
    let r = gc_sweep(&db.store, at(written, g - 1), false)
        .await
        .unwrap();
    assert_eq!(r.plans_completed, vec![head.tx]);
    assert!(!r.deleted.contains(&in_flight.to_owned()));
    assert!(r.pending >= 1);
    assert!(
        exists(&db, in_flight).await,
        "younger than grace by store time"
    );

    gc_plan(&db.store, written).await.unwrap();
    let r = gc_sweep(&db.store, at(written, g), false).await.unwrap();
    assert!(r.deleted.contains(&in_flight.to_owned()));
    assert!(!exists(&db, in_flight).await);

    db.c.commit_settings(DbSettings {
        grace_secs: 0,
        ..head.settings.clone()
    })
    .await
    .unwrap();
    let skewed = "segments/00000000000000f2/canonical/skewed.parquet";
    db.store
        .put_segment_file(skewed, Bytes::from_static(b"store clock ahead"))
        .await
        .unwrap();
    let written = db.store.client().head(skewed).await.unwrap().last_modified;
    let behind = at(written, -10);
    let plan = gc_plan(&db.store, behind).await.unwrap();
    assert!(plan.plan.files.contains(&skewed.to_owned()));
    let r = gc_sweep(&db.store, behind, false).await.unwrap();
    assert!(!r.deleted.contains(&skewed.to_owned()));
    assert!(
        exists(&db, skewed).await,
        "the caller's clock runs behind the store's"
    );

    gc_plan(&db.store, written).await.unwrap();
    let r = gc_sweep(&db.store, written, false).await.unwrap();
    assert!(r.deleted.contains(&skewed.to_owned()));
    assert!(!exists(&db, skewed).await);
}
