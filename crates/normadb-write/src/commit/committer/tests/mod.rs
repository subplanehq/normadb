use std::sync::Arc;

use crate::build::{
    build_all_sidecars, load_segment_data, read_watermark, sort_segment_data,
    write_segment_to_store, BatchMetadata, CompactSnapshot, DatabaseSnapshot, Layered, LoadScope,
    ReservationRequest, SegmentData, SidecarBuildContext, SpillConfig, StagedBatch,
};
use normadb_pack::DomainPack;
use normadb_store::{layout, DatabaseStore, ObjectStoreClient, SegmentEntry};
use normadb_types::{BatchId, DbSettings, ErrorCode, Identity, Permission, SegmentId, Sha256};
use serde_json::json;

use crate::commit::attrs::{AttrIndex, AttrIndexSpec};
use crate::commit::context::{Adjacency, AdjacencySpec};
use crate::commit::{LexicalStatsDelta, OverlayBase};

use super::*;

mod commits;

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

/// `batch(n)` plus, from the second on, a later version of `/s/1` (the
/// same key) and a `refines` edge to it.
fn growing_batch(n: usize) -> StagedBatch {
    let mut b = batch(n);
    if n > 1 {
        b.versions.push(
            serde_json::from_value(json!({
                "ref": "w", "node": "/s/1", "variant": "en",
                "text": format!("Section 1, revision {n}."),
                "source": {"uri": "https://example.org", "producer": "test"},
                "state": {"valid_from": format!("{}-01-01", 2000 + n), "tier": "machine"}
            }))
            .unwrap(),
        );
        b.edges.push(
            serde_json::from_value(json!({
                "ref": "e", "kind": "refines", "src": format!("/s/{n}"), "dst": "/s/1",
                "source": {"uri": "https://example.org", "producer": "test"},
                "state": {"valid_from": "2000-01-01", "tier": "machine"}
            }))
            .unwrap(),
        );
    }
    b
}

/// The committer's cached head state equals a fresh load of the head,
/// with every batch delta folded and the adjacency kept incrementally.
async fn assert_cache_is_the_head(c: &Committer, pack: &DomainPack) {
    let (head, sha) = c.store.read_head(None).await.unwrap();
    let policy = crate::build::SupersessionPolicy::from_pack(pack);
    let loaded = DatabaseSnapshot::load_with_policy(&c.store, &head, policy)
        .await
        .unwrap();
    let st = c.lock().await;
    let cached = st.cached_snapshot.as_ref().unwrap();
    assert_eq!((cached.tx, cached.sha), (head.tx, sha));
    assert_eq!(cached.snap.convert::<Layered>(), loaded, "tx {}", head.tx);
    assert_eq!(cached.snap.delta_len(), 0, "folded");
    let adj = cached.adj.as_ref().expect("adjacency kept");
    assert_eq!(
        **adj,
        Adjacency::build(&loaded, AdjacencySpec::from_pack(pack)),
        "tx {}",
        head.tx
    );
    let attrs = cached.attrs.as_ref().expect("attribute index kept");
    assert_eq!(
        **attrs,
        AttrIndex::build(AttrIndexSpec::from_pack(pack), &loaded),
        "tx {}",
        head.tx
    );
    drop(st);
}

#[tokio::test]
async fn every_commit_folds_into_a_head_state_equal_to_a_fresh_load() {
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
    for n in 1..=8 {
        c.stage_build_and_commit(&growing_batch(n), &who)
            .await
            .unwrap();
        assert_cache_is_the_head(&c, &pack).await;
        if n == 4 {
            c.commit_settings(DbSettings::default()).await.unwrap();
            assert_cache_is_the_head(&c, &pack).await;
        }
    }
    let mut bad = StagedBatch::new(BatchMetadata::new(BatchId::generate(), "test"));
    bad.nodes.push(
        serde_json::from_value(json!({"uri": "/h/1", "kind": "holding", "scope": "x"})).unwrap(),
    );
    bad.versions.push(
        serde_json::from_value(json!({
            "ref": "h", "node": "/h/1", "variant": "en", "text": "A claim.",
            "source": {"uri": "https://example.org", "producer": "test"},
            "state": {"valid_from": "2000-01-01", "tier": "machine"}
        }))
        .unwrap(),
    );
    let e = c.stage_build_and_commit(&bad, &who).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvariantViolation, "{e:?}");
    assert_cache_is_the_head(&c, &pack).await;
    c.stage_build_and_commit(&growing_batch(9), &who)
        .await
        .unwrap();
    assert_cache_is_the_head(&c, &pack).await;
}

#[tokio::test]
async fn a_commit_never_copies_a_base_another_holder_shares() {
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
    c.stage_build_and_commit(&growing_batch(1), &who)
        .await
        .unwrap();
    let held = c.snapshot().await.unwrap();
    c.stage_build_and_commit(&growing_batch(2), &who)
        .await
        .unwrap();
    {
        let (head, _) = c.store.read_head(None).await.unwrap();
        let policy = crate::build::SupersessionPolicy::from_pack(&pack);
        let loaded = DatabaseSnapshot::load_with_policy(&c.store, &head, policy)
            .await
            .unwrap();
        let st = c.lock().await;
        let cached = st.cached_snapshot.as_ref().unwrap();
        assert_eq!(
            cached.snap.convert::<Layered>(),
            loaded,
            "same logical state"
        );
        assert!(cached.snap.delta_len() > 0, "shared bases were not copied");
        drop(st);
    }
    drop(held);
    c.stage_build_and_commit(&growing_batch(3), &who)
        .await
        .unwrap();
    assert_cache_is_the_head(&c, &pack).await;
}

#[tokio::test]
async fn a_stale_head_snapshot_is_advanced_incrementally() {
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
    let first = c.stage_build_and_commit(&batch(1), &who).await.unwrap();
    let stale = c.lock().await.cached_snapshot.clone().unwrap();
    assert_eq!(stale.tx, first.tx, "a commit installs its post-state");
    c.stage_build_and_commit(&batch(2), &who).await.unwrap();
    c.commit_settings(DbSettings::default()).await.unwrap();
    let last = c.stage_build_and_commit(&batch(3), &who).await.unwrap();

    c.lock().await.cached_snapshot = Some(stale.clone());
    let snap = c.snapshot().await.unwrap();
    let (head, sha) = store.read_head(None).await.unwrap();
    assert_eq!(head.tx, last.tx);
    let policy = crate::build::SupersessionPolicy::from_pack(&pack);
    let loaded = DatabaseSnapshot::load_with_policy(&store, &head, policy)
        .await
        .unwrap();
    assert_eq!(snap.supersession_policy(), loaded.supersession_policy());
    assert_eq!(snap.convert::<Layered>(), loaded);
    {
        let st = c.lock().await;
        let cached = st.cached_snapshot.as_ref().unwrap();
        assert_eq!((cached.tx, cached.sha), (head.tx, sha));
        assert!(cached.snap.delta_len() > 0, "advanced, not rebuilt");
        assert!(cached.attrs.is_none());
        drop(st);
    }

    c.lock().await.cached_snapshot = Some(CachedSnapshot {
        sha: Sha256::digest(b"another history"),
        ..stale
    });
    let snap = c.snapshot().await.unwrap();
    assert_eq!(snap.convert::<Layered>(), loaded);
    assert_eq!(snap.delta_len(), 0, "rebuilt");
}

#[tokio::test]
async fn a_restarted_committer_warm_loads_its_spilled_head_snapshot() {
    let dir = tempfile::tempdir().unwrap();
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
    let cfg = SpillConfig::new(dir.path(), 1);
    let c = Committer::start(Arc::clone(&store), "w")
        .await
        .unwrap()
        .with_spill(cfg.clone());
    for n in 1..=4 {
        c.stage_build_and_commit(&growing_batch(n), &who)
            .await
            .unwrap();
        assert_cache_is_the_head(&c, &pack).await;
    }
    {
        let st = c.lock().await;
        let cached = st.cached_snapshot.as_ref().unwrap();
        assert_eq!(cached.snap.resident_chunk_bytes(), 0, "every chunk spilled");
        let ids = cached.snap.spilled_chunk_ids();
        assert!(!ids.is_empty());
        assert_eq!(cached.snap.verify_spilled_chunks().unwrap(), ids.len());
        drop(st);
    }
    assert!(c.save_spill_watermark().await.unwrap());
    let saved = read_watermark(dir.path()).unwrap();
    drop(c);

    let c2 = Committer::start(Arc::clone(&store), "w2")
        .await
        .unwrap()
        .with_spill(cfg.clone());
    let snap = c2.snapshot().await.unwrap();
    let (head, _) = store.read_head(None).await.unwrap();
    assert_eq!(
        head.tx.get(),
        saved.tx.get() + 1,
        "only the epoch commit lies between"
    );
    let policy = crate::build::SupersessionPolicy::from_pack(&pack);
    let loaded = DatabaseSnapshot::load_with_policy(&store, &head, policy)
        .await
        .unwrap();
    assert_eq!(
        snap.convert::<Layered>(),
        loaded,
        "the warm head equals a cold load"
    );
    drop(snap);
    assert_eq!(c2.lock().await.spill.as_ref().unwrap().warm_loads, 1);
    for n in 5..=7 {
        c2.stage_build_and_commit(&growing_batch(n), &who)
            .await
            .unwrap();
        assert_cache_is_the_head(&c2, &pack).await;
    }
    drop(c2);

    let path = dir.path().join("watermark.nrsw");
    let mut bytes = std::fs::read(&path).unwrap();
    let mid = bytes.len() / 2;
    bytes[mid] ^= 1;
    std::fs::write(&path, &bytes).unwrap();
    let c3 = Committer::start(Arc::clone(&store), "w3")
        .await
        .unwrap()
        .with_spill(cfg);
    c3.stage_build_and_commit(&growing_batch(8), &who)
        .await
        .unwrap();
    assert_cache_is_the_head(&c3, &pack).await;
    assert_eq!(
        c3.lock().await.spill.as_ref().unwrap().warm_loads,
        0,
        "a damaged watermark falls back to a cold load"
    );
}

async fn merge_segments(
    c: &Committer,
    pack: &DomainPack,
    removed: &[SegmentEntry],
) -> SegmentEntry {
    let r = c
        .reserve_ids(ReservationRequest {
            node_id: 0,
            version_id: 0,
            edge_id: 0,
            mention_id: 0,
            review_id: 0,
            acl_set_id: 0,
            segment_id: 1,
        })
        .await
        .unwrap();
    let id = SegmentId::new(r.segment_id.start).unwrap();
    let head = c.store.read_head(None).await.unwrap().0;
    let mut merged = SegmentData::default();
    for s in removed {
        let d = load_segment_data(&c.store, s, LoadScope::All)
            .await
            .unwrap();
        merged.nodes.extend(d.nodes);
        merged.uri_aliases.extend(d.uri_aliases);
        merged.node_state.extend(d.node_state);
        merged.versions.extend(d.versions);
        merged.text_blocks.extend(d.text_blocks);
        merged.version_state.extend(d.version_state);
        merged.passages.extend(d.passages);
        for (k, v) in d.vectors {
            merged.vectors.entry(k).or_default().extend(v);
        }
        merged.edges.extend(d.edges);
        merged.edge_state.extend(d.edge_state);
        merged.mentions.extend(d.mentions);
        merged.mention_state.extend(d.mention_state);
        merged.reviews.extend(d.reviews);
        merged.acl_sets.extend(d.acl_sets);
        merged.erasures.extend(d.erasures);
        merged.withdrawals.extend(d.withdrawals);
    }
    let empty = DatabaseSnapshot::from_segments(None, std::iter::empty());
    let ctx = SidecarBuildContext::derive(&merged, &empty).unwrap();
    sort_segment_data(&mut merged, &ctx.valid_from_map()).unwrap();
    let sc = build_all_sidecars(&merged, &ctx, pack, head.layout_epoch, id).unwrap();
    let tx_min = removed.iter().map(|s| s.tx_min).min().unwrap();
    let tx_max = removed.iter().map(|s| s.tx_max).max().unwrap();
    write_segment_to_store(
        &c.store,
        head.db_id,
        1,
        tx_min,
        tx_max,
        id,
        head.layout_epoch,
        &merged,
        &sc,
        pack,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn a_compaction_remaps_the_head_state_without_reading_untouched_segments() {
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
    let mut outs = Vec::new();
    for n in 1..=4 {
        outs.push(
            c.stage_build_and_commit(&growing_batch(n), &who)
                .await
                .unwrap(),
        );
    }
    let head = store.read_head(None).await.unwrap().0;
    let removed: Vec<SegmentEntry> = outs[..2]
        .iter()
        .flat_map(|o| o.segments.iter())
        .map(|id| head.segment(*id).unwrap().clone())
        .collect();
    assert!(removed.len() >= 2, "a multi-segment compaction");
    let entry = merge_segments(&c, &pack, &removed).await;
    let ids: Vec<SegmentId> = removed.iter().map(|s| s.id).collect();
    let kept: Vec<SegmentId> = head
        .segments
        .iter()
        .map(|s| s.id)
        .filter(|id| !ids.contains(id))
        .collect();
    assert!(!kept.is_empty());
    let mut hidden = Vec::new();
    for id in &kept {
        for meta in store
            .client()
            .list_prefix(&layout::segment_dir(*id))
            .await
            .unwrap()
        {
            let bytes = store.client().get(&meta.path).await.unwrap();
            store.client().delete(&meta.path).await.unwrap();
            hidden.push((meta.path, bytes));
        }
    }
    assert!(!hidden.is_empty());
    store.cache().clear_ring();

    let (m, sha) = c
        .commit_compaction(head.tx, &ids, vec![entry], &LexicalStatsDelta::default())
        .await
        .unwrap();
    {
        let st = c.lock().await;
        let cached = st.cached_snapshot.as_ref().unwrap();
        assert_eq!((cached.tx, cached.sha), (m.tx, sha), "remapped in place");
        drop(st);
    }
    for (path, bytes) in hidden {
        store.client().put_overwrite(&path, bytes).await.unwrap();
    }
    assert_cache_is_the_head(&c, &pack).await;
    c.stage_build_and_commit(&growing_batch(5), &who)
        .await
        .unwrap();
    assert_cache_is_the_head(&c, &pack).await;

    let policy = crate::build::SupersessionPolicy::from_pack(&pack);
    let (pre, pre_sha) = store.read_manifest_arc(head.tx).await.unwrap();
    let stale = CompactSnapshot::load_with_policy(&store, &pre, policy.clone())
        .await
        .unwrap();
    c.lock().await.cached_snapshot = Some(CachedSnapshot {
        tx: pre.tx,
        sha: pre_sha,
        snap: Arc::new(stale),
        adj: None,
        attrs: None,
    });
    let snap = c.snapshot().await.unwrap();
    let (head, sha) = store.read_head(None).await.unwrap();
    let loaded = DatabaseSnapshot::load_with_policy(&store, &head, policy)
        .await
        .unwrap();
    assert_eq!(snap.convert::<Layered>(), loaded, "advanced across it");
    drop(snap);
    let st = c.lock().await;
    let cached = st.cached_snapshot.as_ref().unwrap();
    assert_eq!((cached.tx, cached.sha), (head.tx, sha));
    assert!(cached.snap.delta_len() > 0, "advanced, not rebuilt");
    drop(st);
}

/// `prev` advanced to the current head equals a fresh load of that head:
/// snapshot, adjacency and attribute index.
async fn advance_to_head(store: &DatabaseStore, prev: &OverlayBase) -> OverlayBase {
    let (head, sha) = store.read_head(None).await.unwrap();
    let advanced = prev
        .advanced(store, &head, sha)
        .await
        .unwrap()
        .expect("advanced, not loaded");
    let loaded = OverlayBase::load(store, &head, sha).await.unwrap();
    assert_eq!((advanced.tx(), advanced.manifest_sha256()), (head.tx, sha));
    assert_eq!(
        advanced.snapshot().convert::<Layered>(),
        loaded.snapshot().convert::<Layered>(),
        "tx {}",
        head.tx
    );
    assert_eq!(advanced.indexes(), loaded.indexes(), "tx {}", head.tx);
    advanced
}

#[tokio::test]
async fn an_overlay_base_advanced_across_commits_and_a_compaction_equals_a_load() {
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
    let mut outs = vec![c
        .stage_build_and_commit(&growing_batch(1), &who)
        .await
        .unwrap()];
    let (head, sha) = store.read_head(None).await.unwrap();
    let mut base = OverlayBase::load(&store, &head, sha).await.unwrap();
    assert!(base.advanced(&store, &head, sha).await.unwrap().is_none());
    for n in 2..=4 {
        outs.push(
            c.stage_build_and_commit(&growing_batch(n), &who)
                .await
                .unwrap(),
        );
        if n != 3 {
            base = advance_to_head(&store, &base).await;
        }
    }
    let head = store.read_head(None).await.unwrap().0;
    let removed: Vec<SegmentEntry> = outs[..2]
        .iter()
        .flat_map(|o| o.segments.iter())
        .map(|id| head.segment(*id).unwrap().clone())
        .collect();
    let entry = merge_segments(&c, &pack, &removed).await;
    let ids: Vec<SegmentId> = removed.iter().map(|s| s.id).collect();
    c.commit_compaction(head.tx, &ids, vec![entry], &LexicalStatsDelta::default())
        .await
        .unwrap();
    c.stage_build_and_commit(&growing_batch(5), &who)
        .await
        .unwrap();
    base = advance_to_head(&store, &base).await;
    c.commit_settings(DbSettings::default()).await.unwrap();
    advance_to_head(&store, &base).await;
}
