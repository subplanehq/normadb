//! Format 4 manifest roots over content-addressed segment lists: a commit
//! uploads only the lists it changes, reads verify and cache lists by hash,
//! and header reads need no list.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::sync::Arc;

use common::*;
use normadb_store::*;
use normadb_types::{ErrorCode, SegmentId, Sha256, Tx};

fn segment(id: u64) -> SegmentEntry {
    SegmentEntry {
        id: SegmentId::new(id).unwrap(),
        level: 0,
        tx_min: tx(1),
        tx_max: tx(1),
        rows: SegmentRowCounts::default(),
        ids: SegmentIdRanges::default(),
        zone: SegmentZoneMap::default(),
        canonical: vec![],
        index: vec![IndexFileRef {
            name: "rows".into(),
            path: format!("segments/{id:016x}/index/e1/rows.nrmx"),
            size: 1,
            sha256: Sha256::digest(b"r"),
        }],
        patch: None,
        digests: None,
    }
}

fn with_segments(n: u64, prev: Option<Sha256>, count: u64) -> Manifest {
    let mut m = manifest(n, prev);
    m.format = MANIFEST_FORMAT;
    m.prev_drop_tx = (n > 1).then(|| tx(1));
    m.next.segment_id = 10_000;
    m.segments = (1..=count).map(segment).collect();
    m
}

async fn list_keys(store: &DatabaseStore) -> Vec<String> {
    store
        .client()
        .list_prefix(layout::LISTS)
        .await
        .unwrap()
        .into_iter()
        .map(|o| o.path)
        .collect()
}

#[tokio::test]
async fn commits_write_changed_lists_and_reads_rebuild_the_manifest() {
    let chunk = SEGMENT_LIST_CHUNK as u64;
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let store = DatabaseStore::new(client.clone());
    let h1 = store
        .commit_manifest(&manifest(1, None))
        .await
        .unwrap()
        .unwrap();
    let mut m2 = with_segments(2, Some(h1), 3 * chunk + 5);
    m2.prev_drop_tx = Some(tx(1));
    let h2 = store.commit_manifest(&m2).await.unwrap().unwrap();
    assert_eq!(h2, m2.sha256().unwrap());
    assert_eq!(list_keys(&store).await.len(), 3);

    let mut m3 = with_segments(3, Some(h2), 3 * chunk + 9);
    m3.prev_drop_tx = Some(tx(1));
    let prepared = store.prepare_manifest(m3.clone()).unwrap();
    assert_eq!(
        prepared.new_lists().count(),
        0,
        "an append rewrites no list"
    );
    let h3 = store
        .commit_prepared_manifest(&prepared)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(h3, m3.sha256().unwrap());

    let mut m4 = m3.clone();
    m4.tx = tx(4);
    m4.prev_sha256 = Some(h3);
    m4.segments.remove(usize::try_from(chunk).unwrap() + 1);
    assert!(m4.drops_files_from(&m3));
    m4.prev_drop_tx = Some(tx(3));
    let prepared = store.prepare_manifest(m4.clone()).unwrap();
    assert_eq!(prepared.new_lists().count(), 2, "lists from the change on");
    let h4 = store
        .commit_prepared_manifest(&prepared)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(list_keys(&store).await.len(), 5);

    let manifests = Arc::new(ManifestCache::default());
    let cold = DatabaseStore::new(client.clone()).with_manifest_cache(Arc::clone(&manifests));
    let (read, sha, lists) = cold.read_manifest_with_lists(tx(4)).await.unwrap();
    assert_eq!((*read).clone(), m4);
    assert_eq!(sha, h4);
    assert_eq!(lists, prepared.lists());
    let hits = manifests.metrics().hits;
    let (read3, _) = cold.read_manifest_arc(tx(3)).await.unwrap();
    assert_eq!((*read3).clone(), m3);
    assert!(
        manifests.metrics().hits > hits,
        "the shared list came from the cache"
    );
    assert_eq!(
        cold.verify_chain(tx(1), tx(4)).await.unwrap().last(),
        Some(&(tx(4), h4))
    );
}

#[tokio::test]
async fn a_collected_list_leaves_the_header_readable() {
    let chunk = SEGMENT_LIST_CHUNK as u64;
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let store = DatabaseStore::new(client.clone());
    let h1 = store
        .commit_manifest(&manifest(1, None))
        .await
        .unwrap()
        .unwrap();
    let mut m2 = with_segments(2, Some(h1), chunk);
    m2.prev_drop_tx = Some(tx(1));
    let h2 = store.commit_manifest(&m2).await.unwrap().unwrap();
    for key in list_keys(&store).await {
        client.delete(&key).await.unwrap();
    }

    let cold = DatabaseStore::new(client);
    let (header, sha) = cold.read_manifest_header(tx(2)).await.unwrap();
    assert_eq!(sha, h2);
    assert_eq!(header.segment_lists.len(), 1);
    assert_eq!(header.committed_at, m2.committed_at);
    assert_eq!(
        cold.read_manifest_arc(tx(2)).await.unwrap_err().code(),
        ErrorCode::ReplayUnavailable
    );
    assert_eq!(
        cold.resolve_tx_at_timestamp(m2.committed_at).await.unwrap(),
        Some(Tx::new(2).unwrap())
    );
    cold.verify_chain(tx(1), tx(2)).await.unwrap();
}
