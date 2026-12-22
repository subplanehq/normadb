use normadb_pack::DomainPack;
use normadb_store::{DatabaseStore, ObjectStoreClient};
use normadb_types::{
    BatchId, CommitKind, DbSettings, Identity, Permission, Sha256, TargetType, VersionId,
    WalSettings,
};
use normadb_write::build::{
    BatchMetadata, DatabaseSnapshot, Layered, SnapshotView, StagedBatch, SupersessionPolicy,
};
use normadb_write::commit::{current_state_hash, GroupOp};
use serde_json::json;

use super::*;
use crate::auth::Verifier;
use crate::state::HeadState;

const KT: &str = include_str!("../../../normadb-write/tests/common/kt.pack.toml");

fn batch(n: usize) -> StagedBatch {
    let mut b = StagedBatch::new(BatchMetadata::new(BatchId::generate(), "test"));
    let uri = format!("/s/{n}");
    b.nodes.push(
        serde_json::from_value(json!({"uri": uri, "kind": "section", "scope": "x"})).unwrap(),
    );
    b.versions.push(
        serde_json::from_value(json!({
            "ref": "v", "node": uri, "variant": "en", "text": format!("Section {n}."),
            "source": {"uri": "https://example.org", "producer": "test"},
            "state": {"valid_from": "2000-01-01", "tier": "machine"}
        }))
        .unwrap(),
    );
    b
}

async fn small_wal_database(dirty: &Arc<DirtyQueue>) -> (DbHandle, Identity) {
    let store = Arc::new(DatabaseStore::new(
        ObjectStoreClient::in_memory("db").unwrap(),
    ));
    let pack = DomainPack::parse(KT).unwrap();
    let settings = DbSettings {
        wal: WalSettings {
            flush_max_entries: 2,
            hard_max_entries: 6,
            ..WalSettings::default()
        },
        ..DbSettings::default()
    };
    normadb_write::commit::create_database(&store, &pack, Some(settings), "creator")
        .await
        .unwrap();
    let who = Identity::new(
        "alice",
        "human",
        Vec::<String>::new(),
        ["db"],
        [Permission::Read, Permission::Write],
    )
    .unwrap();
    let db = DbHandle::new("db", None, store, "w").with_dirty_queue(Arc::clone(dirty));
    (db, who)
}

async fn flushed_and_queued(db: &DbHandle, dirty: &DirtyQueue) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let head = db.store.read_head(None).await.unwrap().0;
        if head.wal.is_empty() && dirty.contains("db") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{} entries unflushed, queued: {}",
            head.wal.len(),
            dirty.contains("db")
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wal_commit_past_the_soft_threshold_flushes_and_queues_the_database() {
    let dirty = Arc::new(DirtyQueue::new([MaintenanceTask::Gc]));
    let (db, who) = small_wal_database(&dirty).await;
    let c = db.committer().await.unwrap();
    for n in 1..=2 {
        c.commit_wal_batch(GroupOp::new(batch(n), who.clone()))
            .await
            .unwrap();
    }
    flushed_and_queued(&db, &dirty).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_last_flush_of_a_stopped_committer_queues_the_database() {
    let dirty = Arc::new(DirtyQueue::new([MaintenanceTask::Gc]));
    let (db, who) = small_wal_database(&dirty).await;
    let c = db.committer().await.unwrap();
    c.commit_wal_batch(GroupOp::new(batch(1), who))
        .await
        .unwrap();
    db.note_wal_written();
    drop(c);
    assert!(db.evict_committer());
    flushed_and_queued(&db, &dirty).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_log_below_every_flush_threshold_keeps_the_database_queued() {
    let dirty = Arc::new(DirtyQueue::new([MaintenanceTask::WalFlush]));
    let (db, who) = small_wal_database(&dirty).await;
    let c = db.committer().await.unwrap();
    c.commit_wal_batch(GroupOp::new(batch(1), who))
        .await
        .unwrap();
    assert_eq!(
        wal_flush_once(&db).await.unwrap(),
        MaintenanceOutcome::Skipped
    );
    assert!(dirty.contains("db"), "the entry has yet to reach its age");
}

#[tokio::test(flavor = "multi_thread")]
async fn writes_below_the_hard_limit_do_not_wait_for_the_background_flush() {
    let dirty = Arc::new(DirtyQueue::new([MaintenanceTask::Gc]));
    let (db, who) = small_wal_database(&dirty).await;
    let store = Arc::clone(&db.store);
    let group = db.group_committer().await.unwrap();
    let gate = group.committer().lock_flush().await;
    for n in 1..=4 {
        let op = GroupOp::new(batch(n), who.clone());
        let outcome = tokio::time::timeout(Duration::from_secs(2), group.submit(op))
            .await
            .expect("a write below the hard limit waited for a flush")
            .unwrap();
        assert!(outcome.wal_id.is_some());
    }
    let head = store.read_head(None).await.unwrap().0;
    assert_eq!(head.wal.len(), 4);
    drop(gate);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let head = store.read_head(None).await.unwrap().0;
        if head.wal.is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the soft threshold did not schedule a background flush"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    if let Ok(group) = Arc::try_unwrap(group) {
        group.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn compaction_plans_on_the_head_state_of_the_committer_or_the_engine() {
    let store = Arc::new(DatabaseStore::new(
        ObjectStoreClient::in_memory("db").unwrap(),
    ));
    let pack = DomainPack::parse(KT).unwrap();
    normadb_write::commit::create_database(&store, &pack, None, "creator")
        .await
        .unwrap();
    let db = DbHandle::new("db", None, Arc::clone(&store), "w");
    let policy = SupersessionPolicy::from_pack(&pack);

    assert!(db.running_committer().is_none());
    let (head, _) = db.head().await.unwrap();
    let state = db.head_state().await.unwrap();
    assert!(matches!(state, HeadState::Engine(_)));
    assert_eq!(state.tx(), Some(head.tx));
    assert!(db.running_committer().is_none(), "reads start no committer");

    let who = Identity::new(
        "alice",
        "human",
        Vec::<String>::new(),
        ["db"],
        [Permission::Read, Permission::Write],
    )
    .unwrap();
    let c = db.committer().await.unwrap();
    for n in 1..=3 {
        c.stage_build_and_commit(&batch(n), &who).await.unwrap();
    }
    c.commit_wal_batch(GroupOp::new(batch(4), who))
        .await
        .unwrap();
    let (head, _) = db.head().await.unwrap();
    let state = db.head_state().await.unwrap();
    assert!(matches!(state, HeadState::Committer(_)));
    assert_eq!(state.tx(), Some(head.tx));
    let loaded = DatabaseSnapshot::load_with_policy(&store, &head, policy)
        .await
        .unwrap();
    assert!(matches!(&state, HeadState::Committer(s) if s.convert::<Layered>() == loaded));
    drop(state);

    let outcome = compact_once(&db, Some(2)).await.unwrap();
    assert_eq!(outcome, MaintenanceOutcome::Ok);
    let (after, _) = db.head().await.unwrap();
    assert_eq!(after.kind, CommitKind::Compaction);
    assert!(after.segments.len() < head.segments.len());
    assert_eq!(
        after.wal, head.wal,
        "compaction leaves the log to the flush"
    );
    let state = db.head_state().await.unwrap();
    assert_eq!(state.tx(), Some(after.tx));
}

#[tokio::test(flavor = "multi_thread")]
async fn background_maintenance_rebuilds_stale_lexical_sidecars() {
    let store = Arc::new(DatabaseStore::new(
        ObjectStoreClient::in_memory("db").unwrap(),
    ));
    let pack = DomainPack::parse(KT).unwrap();
    normadb_write::commit::create_database(&store, &pack, None, "creator")
        .await
        .unwrap();
    let db = DbHandle::new("db", None, Arc::clone(&store), "w");
    let who = Identity::new(
        "alice",
        "human",
        Vec::<String>::new(),
        ["db"],
        [Permission::Read, Permission::Write],
    )
    .unwrap();
    let c = db.committer().await.unwrap();
    for n in 1..=2 {
        c.stage_build_and_commit(&batch(n), &who).await.unwrap();
    }
    let (old, _) = store.read_head(None).await.unwrap();
    let client = store.client().clone();
    let mut modified = (*old).clone();
    let mut changed = 0usize;
    for seg in &mut modified.segments {
        for f in &mut seg.index {
            if !f.name.starts_with("lexical.") {
                continue;
            }
            let mut bytes = client.get(&f.path).await.unwrap().to_vec();
            let header = normadb_sidecar::NrmxLayout::parse_header(&bytes).unwrap();
            assert_eq!(
                header.kind_version,
                normadb_sidecar::container::LEXICAL_KIND_VERSION
            );
            bytes[8..12].copy_from_slice(&1u32.to_le_bytes());
            f.sha256 = normadb_types::Sha256::digest(&bytes);
            client
                .put_overwrite(&f.path, bytes::Bytes::from(bytes))
                .await
                .unwrap();
            changed += 1;
        }
    }
    assert!(changed > 0);
    client
        .put_overwrite(
            &normadb_store::layout::manifest_path(old.tx),
            bytes::Bytes::from(modified.to_canonical_bytes().unwrap()),
        )
        .await
        .unwrap();
    drop(c);
    drop(db);
    let fresh = Arc::new(DatabaseStore::new(client));
    let handle = DbHandle::new("db", None, Arc::clone(&fresh), "w");
    assert_eq!(
        compact_once(&handle, None).await.unwrap(),
        MaintenanceOutcome::Ok
    );
    let (head, _) = fresh.read_head(None).await.unwrap();
    assert_eq!(head.kind, CommitKind::Compaction);
    assert_eq!(head.layout_epoch.get(), old.layout_epoch.get() + 1);
    assert_eq!(head.pack, old.pack);
    for seg in &head.segments {
        for f in &seg.index {
            assert!(f.path.contains("/index/e2/"), "{}", f.path);
            if f.name.starts_with("lexical.") {
                let bytes = fresh.client().get(&f.path).await.unwrap();
                let header = normadb_sidecar::NrmxLayout::parse_header(&bytes).unwrap();
                assert_eq!(
                    header.kind_version,
                    normadb_sidecar::container::LEXICAL_KIND_VERSION
                );
            }
        }
    }
    assert_eq!(
        compact_once(&handle, None).await.unwrap(),
        MaintenanceOutcome::Skipped
    );
    assert!(!handle.take_sidecar_check());
    handle.note_stale_sidecar();
    assert!(handle.take_sidecar_check());
}

fn version_state_hashes(snap: &dyn SnapshotView, ids: &[VersionId]) -> Vec<Option<Sha256>> {
    ids.iter()
        .map(|v| current_state_hash(snap, TargetType::Version, v.get()))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reader_advances_its_head_state_across_commits_with_the_same_state_hashes() {
    let store = Arc::new(DatabaseStore::new(
        ObjectStoreClient::in_memory("db").unwrap(),
    ));
    let pack = DomainPack::parse(KT).unwrap();
    normadb_write::commit::create_database(&store, &pack, None, "creator")
        .await
        .unwrap();
    let writer = DbHandle::new("db", None, Arc::clone(&store), "w");
    let reader = DbHandle::new("db", None, Arc::clone(&store), "r");
    let policy = SupersessionPolicy::from_pack(&pack);
    let who = Identity::new(
        "alice",
        "human",
        Vec::<String>::new(),
        ["db"],
        [Permission::Read, Permission::Write],
    )
    .unwrap();
    let c = writer.committer().await.unwrap();
    c.stage_build_and_commit(&batch(1), &who).await.unwrap();

    let HeadState::Engine(first) = reader.head_state().await.unwrap() else {
        panic!("a reader without a committer reads the engine's head state");
    };
    let ids: Vec<VersionId> = first.snapshot().versions().map(|(v, _)| v).collect();
    assert!(!ids.is_empty());
    let before = version_state_hashes(first.snapshot(), &ids);
    assert!(before.iter().all(Option::is_some));

    let mut prev = first;
    for step in 0..2 {
        if step == 0 {
            for n in 2..=3 {
                c.stage_build_and_commit(&batch(n), &who).await.unwrap();
            }
        } else {
            assert_eq!(
                compact_once(&writer, Some(2)).await.unwrap(),
                MaintenanceOutcome::Ok
            );
        }
        let (head, sha) = reader.head().await.unwrap();
        let advanced = prev
            .advanced(&store, &head, sha)
            .await
            .unwrap()
            .expect("the newer head is reached by advancing, without a load");
        let HeadState::Engine(base) = reader.head_state().await.unwrap() else {
            panic!("a reader without a committer reads the engine's head state");
        };
        assert_eq!(base.tx(), head.tx);
        assert!(!Arc::ptr_eq(&base, &prev));
        let loaded = DatabaseSnapshot::load_with_policy(&store, &head, policy.clone())
            .await
            .unwrap();
        assert!(base.snapshot().convert::<Layered>() == loaded);
        assert!(advanced.snapshot().convert::<Layered>() == loaded);
        assert_eq!(version_state_hashes(base.snapshot(), &ids), before);
        assert_eq!(version_state_hashes(&loaded, &ids), before);
        prev = base;
    }
    assert!(reader.running_committer().is_none());
}

fn warnings_at_start(roles: &[Role], maintenance: MaintenanceConfig) -> Vec<String> {
    let log = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(std::sync::Mutex::new(log.reopen().unwrap()))
        .finish();
    let config = ServerConfig {
        roles: roles.to_vec(),
        maintenance,
        ..ServerConfig::default()
    };
    let verifier = Verifier::from_config(&config.auth).unwrap();
    let state = Arc::new(AppState::new(config, verifier));
    let (_stop, stopped) = watch::channel(false);
    tracing::subscriber::with_default(subscriber, || drop(spawn(&state, &stopped)));
    std::fs::read_to_string(log.path())
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect()
}

#[tokio::test]
async fn a_committer_without_compaction_or_gc_warns_once_at_start() {
    let hour = Some(3600);
    let compact_only = MaintenanceConfig {
        compact_interval_secs: hour,
        ..MaintenanceConfig::default()
    };
    let both = MaintenanceConfig {
        gc_interval_secs: hour,
        ..compact_only.clone()
    };
    let none = warnings_at_start(&[Role::Committer], MaintenanceConfig::default());
    assert_eq!(none.len(), 1, "{none:?}");
    assert!(none[0].contains("compact_interval_secs") && none[0].contains("gc_interval_secs"));
    let no_gc = warnings_at_start(&[Role::Committer], compact_only);
    assert_eq!(no_gc.len(), 1, "{no_gc:?}");
    assert!(!no_gc[0].contains("compact_interval_secs") && no_gc[0].contains("gc_interval_secs"));
    let nothing: [String; 0] = [];
    assert_eq!(warnings_at_start(&[Role::Committer], both), nothing);
    assert_eq!(
        warnings_at_start(&[Role::Query], MaintenanceConfig::default()),
        nothing
    );
}
