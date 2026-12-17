use normadb_pack::DomainPack;
use normadb_store::{DatabaseStore, ObjectStoreClient};
use normadb_types::{BatchId, CommitKind, DbSettings, Identity, Permission, WalSettings};
use normadb_write::build::{
    BatchMetadata, DatabaseSnapshot, Layered, StagedBatch, SupersessionPolicy,
};
use normadb_write::commit::GroupOp;
use serde_json::json;

use super::*;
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

#[tokio::test(flavor = "multi_thread")]
async fn a_wal_commit_past_the_soft_threshold_flushes_without_an_explicit_call() {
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
        c.commit_wal_batch(GroupOp::new(batch(n), who.clone()))
            .await
            .unwrap();
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let head = store.read_head(None).await.unwrap().0;
        if head.wal.is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the soft threshold did not flush in the background"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn writes_below_the_hard_limit_do_not_wait_for_the_background_flush() {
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
    let db = DbHandle::new("db", None, Arc::clone(&store), "w");
    let who = Identity::new(
        "alice",
        "human",
        Vec::<String>::new(),
        ["db"],
        [Permission::Read, Permission::Write],
    )
    .unwrap();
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
    let mut modified = old.clone();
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
