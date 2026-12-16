use std::sync::Arc;

use crate::build::{load_segment_data, load_version_texts, LoadScope, StagedBatch};
use bytes::Bytes;
use normadb_pack::DomainPack;
use normadb_store::{layout, DatabaseStore, ObjectStoreClient};
use normadb_types::{Identity, Permission, Sha256, VersionId};

use crate::commit::committer::{
    BatchIndexCheckpoint, Committer, OutcomeCache, BATCH_INDEX_FORMAT, MAX_CACHED_OUTCOMES,
};

use super::{batch, growing_batch};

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
        assert_eq!(&c2.stage_build_and_commit(b, &who).await.unwrap(), o);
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
        outcomes[0]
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
        assert_eq!(&c2.stage_build_and_commit(b, &who).await.unwrap(), o);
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
        assert_eq!(&c3.stage_build_and_commit(b, &who).await.unwrap(), o);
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
    assert_eq!(c.stage_build_and_commit(&b, &who).await.unwrap(), o);
    assert_eq!(c.outcome(&b.meta.batch_id).await, Some(o));
}
