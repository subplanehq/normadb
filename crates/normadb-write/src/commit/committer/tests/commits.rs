use std::sync::Arc;

use crate::build::{
    load_segment_data, load_version_texts, LoadScope, ReservationRequest, StagedBatch,
};
use bytes::Bytes;
use normadb_pack::DomainPack;
use normadb_store::{layout, DatabaseStore, LocalWriteProbe, LocalWriteStep, ObjectStoreClient};
use normadb_types::{BatchId, CommitKind, ErrorCode, Identity, Permission, Sha256, Tx, VersionId};

use crate::commit::committer::{
    check_pinned_head, BatchIndexCheckpoint, CommitOutcome, Committer, OutcomeCache, StageOptions,
    BATCH_INDEX_FORMAT, MAX_CACHED_OUTCOMES,
};

use super::{batch, growing_batch};

/// `o` as a replay of its batch answers it.
fn replayed(o: &CommitOutcome) -> CommitOutcome {
    CommitOutcome {
        idempotent_replay: true,
        ..o.clone()
    }
}

/// The texts of chosen versions read by point reads (`rows` sidecar and
/// a Parquet take) equal those of a whole-segment load.
async fn check_point_read_texts() {
    let store = Arc::new(DatabaseStore::new(
        ObjectStoreClient::in_memory("db").unwrap(),
    ));
    let pack = DomainPack::parse(include_str!("../../../../tests/common/kt.pack.toml")).unwrap();
    crate::commit::create_database(&store, &pack, None, "creator")
        .await
        .unwrap();
    let c = Committer::start(Arc::clone(&store), "w").await.unwrap();
    let who = Identity::new(
        "alice",
        "human",
        Vec::<String>::new(),
        ["db"],
        [Permission::Read, Permission::Write],
    )
    .unwrap();
    for n in 1..=4 {
        c.stage_build_and_commit(&growing_batch(n), &who)
            .await
            .unwrap();
    }
    let (head, _) = store.read_head(None).await.unwrap();
    let mut checked = 0;
    for s in &head.segments {
        let whole = load_segment_data(&store, s, LoadScope::All)
            .await
            .unwrap()
            .version_texts()
            .unwrap();
        let ids: Vec<VersionId> = whole.keys().copied().collect();
        let Some(&first) = ids.iter().min() else {
            continue;
        };
        let all = load_version_texts(&store, s, &ids).await.unwrap();
        assert_eq!(all, whole, "segment {}", s.id);
        let one = load_version_texts(&store, s, &[first, first])
            .await
            .unwrap();
        assert_eq!(one.len(), 1);
        assert_eq!(one.get(&first), whole.get(&first));
        assert!(load_version_texts(&store, s, &[]).await.unwrap().is_empty());
        checked += 1;
    }
    assert!(checked >= 4, "every ingest segment holds texts");
}

#[tokio::test]
async fn point_read_texts_equal_whole_segment_texts_on_a_current_thread_runtime() {
    check_point_read_texts().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn point_read_texts_equal_whole_segment_texts_on_a_multi_thread_runtime() {
    check_point_read_texts().await;
}

#[tokio::test]
async fn a_restarted_committer_reads_only_the_log_above_the_batch_index_checkpoint() {
    let store = Arc::new(DatabaseStore::new(
        ObjectStoreClient::in_memory("db").unwrap(),
    ));
    let pack = DomainPack::parse(include_str!("../../../../tests/common/kt.pack.toml")).unwrap();
    crate::commit::create_database(&store, &pack, None, "creator")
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
    let c = Committer::start(Arc::clone(&store), "w").await.unwrap();
    let batches: Vec<StagedBatch> = (1..=3).map(batch).collect();
    let mut outcomes = Vec::new();
    for b in &batches {
        outcomes.push(c.stage_build_and_commit(b, &who).await.unwrap());
    }
    {
        let head = store.read_head(None).await.unwrap().0;
        let mut st = c.lock().await;
        assert!(st.history.saved > 0, "the first catch-up is checkpointed");
        c.catch_up_batches(&mut st.history, head.tx).await.unwrap();
        c.save_batch_index(&mut st.history).await;
        assert_eq!(st.history.saved, head.tx.get());
        drop(st);
    }
    drop(c);

    let c2 = Committer::start(Arc::clone(&store), "w2").await.unwrap();
    let started = store.read_head(None).await.unwrap().0;
    for (b, o) in batches.iter().zip(&outcomes) {
        assert_eq!(
            c2.stage_build_and_commit(b, &who).await.unwrap(),
            replayed(o)
        );
    }
    assert_eq!(store.read_head(None).await.unwrap().0.tx, started.tx);
    assert_eq!(
        c2.lock().await.history.reads,
        1,
        "only the commit above the checkpoint is read"
    );
    drop(c2);
    let root = layout::batch_shard_path(layout::BATCH_SHARD_INDEX).unwrap();
    for b in &batches {
        let shard =
            layout::batch_shard_path(&layout::batch_shard(b.meta.batch_id.as_str())).unwrap();
        assert!(store.client().get_opt(&shard).await.unwrap().is_some());
    }
    assert!(store
        .client()
        .get_opt(layout::BATCH_INDEX)
        .await
        .unwrap()
        .is_none());

    store
        .client()
        .put_overwrite(&root, Bytes::from_static(b"{not json"))
        .await
        .unwrap();
    let c3 = Committer::start(Arc::clone(&store), "w3").await.unwrap();
    let head = store.read_head(None).await.unwrap().0;
    assert_eq!(
        c3.stage_build_and_commit(&batches[0], &who).await.unwrap(),
        replayed(&outcomes[0])
    );
    let st = c3.lock().await;
    assert_eq!(
        st.history.reads,
        head.tx.get(),
        "an unreadable checkpoint is ignored"
    );
    assert_eq!(st.history.saved, head.tx.get(), "and replaced");
    drop(st);
}

async fn checkpoint(store: &DatabaseStore, c: &Committer) {
    let head = store.read_head(None).await.unwrap().0;
    let mut st = c.lock().await;
    c.catch_up_batches(&mut st.history, head.tx).await.unwrap();
    c.save_batch_index(&mut st.history).await;
    let saved = st.history.saved;
    drop(st);
    assert_eq!(saved, head.tx.get());
}

#[derive(Debug, Default)]
struct StepLog(std::sync::Mutex<Vec<(&'static str, std::path::PathBuf)>>);

impl LocalWriteProbe for StepLog {
    fn observe(&self, step: &LocalWriteStep<'_>) {
        let entry = match *step {
            LocalWriteStep::Renamed { dest, .. } => ("renamed", dest.to_path_buf()),
            LocalWriteStep::FileSynced(f) => ("file_synced", f.to_path_buf()),
            LocalWriteStep::DirSynced(d) => ("dir_synced", d.to_path_buf()),
            _ => return,
        };
        self.0.lock().unwrap().push(entry);
    }
}

#[tokio::test]
async fn a_checkpoint_root_over_a_shard_reverted_by_power_loss_does_not_commit_a_batch_twice() {
    let dir = tempfile::tempdir().unwrap();
    let log = Arc::new(StepLog::default());
    let client = ObjectStoreClient::local_fs_with_probe(dir.path(), Arc::clone(&log) as _).unwrap();
    let store = Arc::new(DatabaseStore::new(client));
    let pack = DomainPack::parse(include_str!("../../../../tests/common/kt.pack.toml")).unwrap();
    crate::commit::create_database(&store, &pack, None, "creator")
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
    let named = |n: usize, id: &str| {
        let mut b = batch(n);
        b.meta.batch_id = BatchId::parse(id).unwrap();
        b
    };
    let (first, second) = (
        named(1, "01J00000000000000000000001"),
        named(2, "01J00000000000000000000002"),
    );
    let shard_key =
        layout::batch_shard_path(&layout::batch_shard("01J00000000000000000000001")).unwrap();
    assert_eq!(
        shard_key,
        layout::batch_shard_path(&layout::batch_shard("01J00000000000000000000002")).unwrap()
    );
    let shard_file = dir.path().canonicalize().unwrap().join(&shard_key);
    let root_file = dir
        .path()
        .canonicalize()
        .unwrap()
        .join(layout::batch_shard_path(layout::BATCH_SHARD_INDEX).unwrap());

    let c = Committer::start(Arc::clone(&store), "w").await.unwrap();
    c.stage_build_and_commit(&first, &who).await.unwrap();
    checkpoint(&store, &c).await;
    let before_loss = std::fs::read(&shard_file).unwrap();
    let o2 = c.stage_build_and_commit(&second, &who).await.unwrap();
    log.0.lock().unwrap().clear();
    checkpoint(&store, &c).await;
    drop(c);

    let steps = log.0.lock().unwrap().clone();
    let shard_renamed = steps
        .iter()
        .position(|(k, p)| *k == "renamed" && *p == shard_file)
        .unwrap();
    let root_renamed = steps
        .iter()
        .position(|(k, p)| *k == "renamed" && *p == root_file)
        .unwrap();
    assert!(shard_renamed < root_renamed);
    let shard_durable_before_root = steps[shard_renamed..root_renamed].iter().any(|(k, p)| {
        (*k == "file_synced" && *p == shard_file)
            || (*k == "dir_synced" && Some(p.as_path()) == shard_file.parent())
    });
    if !shard_durable_before_root {
        std::fs::write(&shard_file, &before_loss).unwrap();
    }

    let c2 = Committer::start(Arc::clone(&store), "w2").await.unwrap();
    let head = store.read_head(None).await.unwrap().0;
    assert_eq!(
        c2.stage_build_and_commit(&second, &who).await.unwrap(),
        replayed(&o2),
        "the retried batch is recognised"
    );
    assert_eq!(
        store.read_head(None).await.unwrap().0.tx,
        head.tx,
        "and not committed twice"
    );
}

#[tokio::test]
async fn a_legacy_batch_index_is_adopted_and_rewritten_as_shards() {
    let store = Arc::new(DatabaseStore::new(
        ObjectStoreClient::in_memory("db").unwrap(),
    ));
    let pack = DomainPack::parse(include_str!("../../../../tests/common/kt.pack.toml")).unwrap();
    crate::commit::create_database(&store, &pack, None, "creator")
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
    let c = Committer::start(Arc::clone(&store), "w").await.unwrap();
    let batches: Vec<StagedBatch> = (1..=3).map(batch).collect();
    let mut outcomes = Vec::new();
    for b in &batches {
        outcomes.push(c.stage_build_and_commit(b, &who).await.unwrap());
    }
    drop(c);
    let head = store.read_head(None).await.unwrap();
    let legacy = BatchIndexCheckpoint {
        format: BATCH_INDEX_FORMAT,
        scanned: head.0.tx.get(),
        sha256: head.1,
        batches: outcomes
            .iter()
            .map(|o| (o.batch_id.as_str().to_owned(), o.tx))
            .collect(),
    };
    store
        .client()
        .put_overwrite(
            layout::BATCH_INDEX,
            Bytes::from(serde_json::to_vec(&legacy).unwrap()),
        )
        .await
        .unwrap();
    store.delete_prefix_all(layout::BATCH_SHARDS).await.unwrap();

    let c2 = Committer::start(Arc::clone(&store), "w2").await.unwrap();
    for (b, o) in batches.iter().zip(&outcomes) {
        assert_eq!(
            c2.stage_build_and_commit(b, &who).await.unwrap(),
            replayed(o)
        );
    }
    let st = c2.lock().await;
    assert_eq!(
        st.history.reads, 1,
        "only the epoch commit above the legacy checkpoint is read"
    );
    assert_eq!(st.history.saved, head.0.tx.get() + 1);
    drop(st);
    let root = layout::batch_shard_path(layout::BATCH_SHARD_INDEX).unwrap();
    assert!(store.client().get_opt(&root).await.unwrap().is_some());
    drop(c2);

    let c3 = Committer::start(Arc::clone(&store), "w3").await.unwrap();
    for (b, o) in batches.iter().zip(&outcomes) {
        assert_eq!(
            c3.stage_build_and_commit(b, &who).await.unwrap(),
            replayed(o)
        );
    }
    assert_eq!(
        c3.lock().await.history.reads,
        1,
        "only the epoch commit above the shards is read"
    );
}

#[tokio::test]
async fn outcomes_are_bounded_and_older_ones_come_from_the_log() {
    let store = Arc::new(DatabaseStore::new(
        ObjectStoreClient::in_memory("db").unwrap(),
    ));
    let pack = DomainPack::parse(include_str!("../../../../tests/common/kt.pack.toml")).unwrap();
    crate::commit::create_database(&store, &pack, None, "creator")
        .await
        .unwrap();
    let c = Committer::start(Arc::clone(&store), "w").await.unwrap();
    let who = Identity::new(
        "alice",
        "human",
        Vec::<String>::new(),
        ["db"],
        [Permission::Read, Permission::Write],
    )
    .unwrap();
    let b = batch(1);
    let o = c.stage_build_and_commit(&b, &who).await.unwrap();

    let mut cache = OutcomeCache::default();
    for i in 0..MAX_CACHED_OUTCOMES + 10 {
        cache.insert(format!("b{i}"), o.clone(), None);
        if i + 1 == MAX_CACHED_OUTCOMES {
            assert_eq!(cache.get("b0"), Some((o.clone(), None)));
        }
    }
    assert_eq!(cache.entries.len(), MAX_CACHED_OUTCOMES);
    assert_eq!(cache.order.len(), MAX_CACHED_OUTCOMES);
    assert!(cache.get("b0").is_some(), "recently used");
    assert!(cache.get("b1").is_none(), "least recently used");
    assert!(cache.get("b10").is_none());
    assert!(cache.get("b11").is_some());
    cache.insert("b11".to_owned(), o.clone(), Some(Sha256::digest(b"d")));
    assert_eq!(
        cache.get("b11").and_then(|(_, d)| d),
        Some(Sha256::digest(b"d"))
    );
    assert_eq!(cache.entries.len(), MAX_CACHED_OUTCOMES);
    assert_eq!(cache.order.len(), MAX_CACHED_OUTCOMES);

    c.lock().await.outcomes = OutcomeCache::default();
    assert_eq!(c.outcome(&b.meta.batch_id).await, None);
    assert_eq!(
        c.stage_build_and_commit(&b, &who).await.unwrap(),
        replayed(&o)
    );
    assert_eq!(c.outcome(&b.meta.batch_id).await, Some(o));
}

#[test]
fn a_pin_holds_from_the_newest_data_commit_up_to_the_head() {
    let tx = |n| Tx::new(n).unwrap();
    assert!(check_pinned_head(tx(5), None, tx(5)).is_ok());
    assert!(check_pinned_head(tx(5), Some(tx(5)), tx(5)).is_ok());
    assert!(check_pinned_head(tx(5), Some(tx(5)), tx(3)).is_ok());
    assert!(check_pinned_head(tx(5), Some(tx(3)), tx(3)).is_ok());
    let moved = check_pinned_head(tx(5), Some(tx(2)), tx(3)).unwrap_err();
    assert_eq!(moved.code(), ErrorCode::Conflict);
    assert_eq!(moved.details()[0].rule.as_deref(), Some("expected_head_tx"));
    assert!(check_pinned_head(tx(5), Some(tx(4)), tx(5)).is_err());
    assert!(check_pinned_head(tx(5), Some(tx(6)), tx(3)).is_err());
}

#[tokio::test]
async fn a_pin_survives_data_neutral_commits_until_data_changes() {
    let tx = |n| Tx::new(n).unwrap();
    let store = Arc::new(DatabaseStore::new(
        ObjectStoreClient::in_memory("db").unwrap(),
    ));
    let pack = DomainPack::parse(include_str!("../../../../tests/common/kt.pack.toml")).unwrap();
    crate::commit::create_database(&store, &pack, None, "creator")
        .await
        .unwrap();
    let c = Committer::start(Arc::clone(&store), "w").await.unwrap();
    let who = Identity::new(
        "alice",
        "human",
        Vec::<String>::new(),
        ["db"],
        [Permission::Read, Permission::Write],
    )
    .unwrap();
    let pinned = |t: Tx| StageOptions::default().with_expected_head_tx(t);

    let (head, _) = store.read_head(None).await.unwrap();
    assert_eq!(head.kind, CommitKind::Epoch);
    assert_eq!(c.pin_floor(&head).await.unwrap(), tx(1));
    let first = c
        .stage_build_and_commit_with(&batch(1), &who, pinned(tx(1)))
        .await
        .unwrap();

    let many = ReservationRequest {
        version_id: 1_000_000,
        ..ReservationRequest::default()
    };
    c.reserve_ids(many).await.unwrap();
    let (head, _) = store.read_head(None).await.unwrap();
    assert_eq!(head.kind, CommitKind::Reserve);
    assert!(head.tx > first.tx);
    assert_eq!(c.pin_floor(&head).await.unwrap(), first.tx);
    let second = c
        .stage_build_and_commit_with(&batch(2), &who, pinned(first.tx))
        .await
        .unwrap();
    assert!(second.tx > head.tx);

    let moved = c
        .stage_build_and_commit_with(&batch(3), &who, pinned(first.tx))
        .await
        .unwrap_err();
    assert_eq!(moved.code(), ErrorCode::Conflict);
    assert_eq!(moved.details()[0].rule.as_deref(), Some("expected_head_tx"));
}
