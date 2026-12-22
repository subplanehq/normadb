use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;

use crate::build::{
    load_segment_data, load_version_texts, LoadScope, ReservationRequest, StagedBatch,
};
use bytes::Bytes;
use normadb_pack::DomainPack;
use normadb_store::{
    layout, DatabaseStore, LocalWriteProbe, LocalWriteStep, Manifest, ObjectStoreClient,
    SEGMENT_LIST_CHUNK,
};
use normadb_types::{BatchId, CommitKind, ErrorCode, Identity, Permission, Sha256, Tx, VersionId};

use crate::commit::committer::{
    check_pinned_head, BatchIndexCheckpoint, BatchShard, BatchShardIndex, CommitOutcome, Committer,
    OutcomeCache, StageOptions, BATCH_INDEX_FORMAT, MAX_CACHED_OUTCOMES,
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
    assert_eq!(sharded(&store).await.len(), batches.len());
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

struct History {
    store: Arc<DatabaseStore>,
    who: Identity,
    batches: Vec<StagedBatch>,
    outcomes: Vec<CommitOutcome>,
}

/// A database holding `n` committed batches and no committer.
async fn history(n: usize) -> History {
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
    let batches: Vec<StagedBatch> = (1..=n).map(batch).collect();
    let mut outcomes = Vec::with_capacity(n);
    for b in &batches {
        outcomes.push(c.stage_build_and_commit(b, &who).await.unwrap());
    }
    checkpoint(&store, &c).await;
    History {
        store,
        who,
        batches,
        outcomes,
    }
}

impl History {
    /// A committer on a store that caches nothing yet.
    async fn restart(&self) -> Committer {
        let store = Arc::new(DatabaseStore::new(self.store.client().clone()));
        Committer::start(store, "w2").await.unwrap()
    }

    /// Runs `during` while `manifests/<tx>.json` does not parse.
    async fn with_unreadable_manifest(&self, tx: Tx, during: impl Future<Output = ()>) {
        let path = layout::manifest_path(tx);
        let client = self.store.client();
        let bytes = client.get(&path).await.unwrap();
        client
            .put_overwrite(&path, Bytes::from_static(b"{"))
            .await
            .unwrap();
        during.await;
        client.put_overwrite(&path, bytes).await.unwrap();
    }

    async fn assert_replays(&self, c: &Committer, i: usize) {
        assert_eq!(
            c.stage_build_and_commit(&self.batches[i], &self.who)
                .await
                .unwrap(),
            replayed(&self.outcomes[i]),
            "batch {i} is not committed twice"
        );
    }
}

#[tokio::test]
async fn a_failed_manifest_read_never_drops_its_commit_from_the_batch_index() {
    let h = history(3).await;
    h.store
        .delete_prefix_all(layout::BATCH_SHARDS)
        .await
        .unwrap();
    let c = h.restart().await;
    h.with_unreadable_manifest(h.outcomes[0].tx, async {
        c.stage_build_and_commit(&h.batches[0], &h.who)
            .await
            .unwrap_err();
    })
    .await;
    h.assert_replays(&c, 0).await;
    checkpoint(&h.store, &c).await;
    drop(c);
    h.assert_replays(&h.restart().await, 0).await;
}

#[tokio::test]
async fn a_failed_checkpoint_load_is_tried_again_instead_of_scanning_the_log() {
    let h = history(1).await;
    let c = h.restart().await;
    for n in 2..=4 {
        c.stage_build_and_commit(&batch(n), &h.who).await.unwrap();
    }
    drop(c);
    let c = h.restart().await;
    let checkpointed = h.outcomes[0].tx;
    h.with_unreadable_manifest(checkpointed, async {
        c.stage_build_and_commit(&h.batches[0], &h.who)
            .await
            .unwrap_err();
    })
    .await;
    h.assert_replays(&c, 0).await;
    let head = h.store.read_head(None).await.unwrap().0;
    assert_eq!(
        c.lock().await.history.reads,
        head.tx.get() - checkpointed.get(),
        "only the commits above the checkpoint are read"
    );
}

#[tokio::test]
async fn the_batch_index_is_rebuilt_over_commits_whose_segment_lists_were_collected() {
    let h = history(SEGMENT_LIST_CHUNK).await;
    let c = h.restart().await;
    for b in [growing_batch(SEGMENT_LIST_CHUNK + 1), batch(0)] {
        c.stage_build_and_commit(&b, &h.who).await.unwrap();
    }
    drop(c);
    let client = h.store.client();
    let head = h.store.read_head(None).await.unwrap().0;
    let header = h.store.read_manifest_header(head.tx).await.unwrap().0;
    let kept: Vec<String> = header
        .segment_lists
        .iter()
        .map(|l| layout::list_path(&l.sha256))
        .collect();
    let lists = client.list_prefix(layout::LISTS).await.unwrap();
    assert!(
        lists.len() > kept.len(),
        "an older commit named other lists"
    );
    for l in lists.iter().filter(|l| !kept.contains(&l.path)) {
        client.delete(&l.path).await.unwrap();
    }
    h.store
        .delete_prefix_all(layout::BATCH_SHARDS)
        .await
        .unwrap();
    let c = h.restart().await;
    h.assert_replays(&c, 0).await;
}

/// Every batch in the shards under `_batches/`, with its commit.
async fn sharded(store: &DatabaseStore) -> BTreeMap<String, Tx> {
    let client = store.client();
    let root = layout::batch_shard_path(layout::BATCH_SHARD_INDEX).unwrap();
    let mut out = BTreeMap::new();
    for f in client.list_prefix(layout::BATCH_SHARDS).await.unwrap() {
        if f.path != root {
            let bytes = client.get(&f.path).await.unwrap();
            let shard: BatchShard = serde_json::from_slice(&bytes).unwrap();
            out.extend(shard.batches);
        }
    }
    out
}

#[tokio::test]
async fn a_checkpoint_writes_no_batch_below_the_window_of_the_last_one_again() {
    let h = history(3).await;
    let c = h.restart().await;
    let head = c.store().read_head(None).await.unwrap().0;
    let mut st = c.lock().await;
    c.catch_up_batches(&mut st.history, head.tx).await.unwrap();
    assert!(st.history.saved > 0, "the history is checkpointed");
    for (tx, window) in [
        (9_000, 0),
        (9_100, 8_192),
        (20_000, 8_192),
        (20_100, 16_384),
    ] {
        h.store
            .delete_prefix_all(layout::BATCH_SHARDS)
            .await
            .unwrap();
        let tx = Tx::new(tx).unwrap();
        let mut m = Manifest::clone(&head);
        m.tx = tx;
        m.kind = CommitKind::Ingest;
        m.batches = vec![BatchId::generate()];
        let prepared = h.store.prepare_manifest(m).unwrap();
        let path = layout::manifest_path(tx);
        let client = h.store.client();
        client
            .put_overwrite(&path, prepared.bytes().clone())
            .await
            .unwrap();
        c.catch_up_batches(&mut st.history, tx).await.unwrap();
        c.save_batch_index(&mut st.history).await;
        assert_eq!(st.history.saved, tx.get());
        let mut written = st.history.batches.clone();
        written.retain(|_, t| t.get() >= window);
        assert_eq!(sharded(&h.store).await, written, "at {tx}");
    }
    drop(st);
}

#[tokio::test]
async fn a_checkpoint_sharded_by_batch_id_is_adopted_and_rewritten() {
    let h = history(3).await;
    let client = h.store.client();
    let index = |shard: &str| layout::batch_shard_path(shard).unwrap();
    let (head, sha256) = h.store.read_head(None).await.unwrap();
    let batches: BTreeMap<String, Tx> = h
        .outcomes
        .iter()
        .map(|o| (o.batch_id.as_str().to_owned(), o.tx))
        .collect();
    h.store
        .delete_prefix_all(layout::BATCH_SHARDS)
        .await
        .unwrap();
    let shard = BatchShard {
        format: 3,
        shard: "01".to_owned(),
        batches: batches.clone(),
    };
    let bytes = Bytes::from(serde_json::to_vec(&shard).unwrap());
    let root = BatchShardIndex {
        format: 3,
        scanned: head.tx.get(),
        sha256,
        shards: BTreeMap::from([("01".to_owned(), Sha256::digest(&bytes))]),
    };
    client.put_overwrite(&index("01"), bytes).await.unwrap();
    client
        .put_overwrite(
            &index(layout::BATCH_SHARD_INDEX),
            Bytes::from(serde_json::to_vec(&root).unwrap()),
        )
        .await
        .unwrap();
    for _ in 0..2 {
        let c = h.restart().await;
        for i in 0..3 {
            h.assert_replays(&c, i).await;
        }
        let st = c.lock().await;
        assert!(
            st.history.reads <= 2,
            "only the epoch commits above the checkpoint are read"
        );
        assert!(st.history.saved > head.tx.get());
        drop(st);
        client.delete(&index("01")).await.unwrap();
        assert_eq!(sharded(&h.store).await, batches, "every batch is rewritten");
    }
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

/// Fails every sync under `changes/` once the manifest of a commit that
/// wrote its change log there is published.
#[derive(Debug, Default)]
struct FullDisk(std::sync::Mutex<(bool, bool)>);

impl LocalWriteProbe for FullDisk {
    fn observe(&self, step: &LocalWriteStep<'_>) {
        if let LocalWriteStep::Renamed { dest, .. } | LocalWriteStep::Linked { dest, .. } = step {
            let (logged, published) = &mut *self.0.lock().unwrap();
            let under = |dir: &str| dest.parent().is_some_and(|d| d.ends_with(dir));
            *logged |= under(layout::CHANGES);
            *published |= *logged && under(layout::MANIFESTS);
        }
    }

    fn before_sync(&self, path: &std::path::Path) -> std::io::Result<()> {
        if self.0.lock().unwrap().1 && path.iter().any(|c| c == layout::CHANGES) {
            return Err(std::io::Error::other("no space left on device"));
        }
        Ok(())
    }
}

#[tokio::test]
async fn a_durable_commit_is_never_answered_with_a_change_log_error() {
    let dir = tempfile::tempdir().unwrap();
    let disk = Arc::new(FullDisk::default());
    let client =
        ObjectStoreClient::local_fs_with_probe(dir.path(), Arc::clone(&disk) as _).unwrap();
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
    let c = Committer::start(Arc::clone(&store), "w").await.unwrap();
    let o = c.stage_build_and_commit(&batch(1), &who).await.unwrap();
    assert!(
        disk.0.lock().unwrap().1,
        "the disk was full after the commit"
    );
    assert_eq!(store.read_head(None).await.unwrap().0.tx, o.tx);
    let log = layout::change_path(o.tx);
    assert!(store.client().get_opt(&log).await.unwrap().is_some());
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
    let (first, second) = (batch(1), batch(2));
    let shard_key = layout::batch_shard_path(&format!("{:020}", 0)).unwrap();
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
