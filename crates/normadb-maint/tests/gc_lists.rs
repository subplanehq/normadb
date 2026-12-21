//! Garbage collection of format 4 segment lists: a list stays while a
//! retained or pinned manifest names it, and only an unreferenced list is
//! ever deleted.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::collections::BTreeMap;
use std::sync::Arc;

use normadb_maint::{compute_liveness, gc_plan, gc_sweep, verify, VerifyCheck};
use normadb_store::{
    layout, CommitPin, CommitSummary, DatabaseStore, IndexFileRef, Manifest, NextIds,
    ObjectStoreClient, PackRef, SegmentEntry, SegmentIdRanges, SegmentRowCounts, SegmentZoneMap,
    WriterInfo, MANIFEST_FORMAT, SEGMENT_LIST_CHUNK,
};
use normadb_types::{
    CommitKind, DbId, DbSettings, LayoutEpoch, SegmentId, Sha256, TimestampUs, Tx,
};

const T0: i64 = 1_765_500_000_000_000;
const DAY_US: i64 = 86_400_000_000;

fn tx(n: u64) -> Tx {
    Tx::new(n).unwrap()
}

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

fn manifest(n: u64, prev: Option<Sha256>, segments: Vec<SegmentEntry>) -> Manifest {
    let pack_sha = Sha256::digest(b"pack");
    Manifest {
        format: MANIFEST_FORMAT,
        db_id: DbId::parse("6f1c2d3e-4f50-4a6b-8c7d-9e0f1a2b3c4d").unwrap(),
        tx: tx(n),
        prev_sha256: prev,
        committed_at: TimestampUs(T0 + i64::try_from(n).unwrap() * 1_000_000),
        writer: WriterInfo {
            epoch: 1,
            id: "committer-test".into(),
        },
        kind: if n == 1 {
            CommitKind::Create
        } else {
            CommitKind::Ingest
        },
        batches: vec![],
        pack: PackRef {
            id: "legal".into(),
            version: "1.0.0".into(),
            sha256: pack_sha,
            path: format!("packs/{}.toml", pack_sha.to_hex()),
        },
        layout_epoch: LayoutEpoch::MIN,
        next: NextIds {
            segment_id: 10_000,
            ..NextIds::default()
        },
        settings: DbSettings::default(),
        lexical_stats: BTreeMap::new(),
        segments,
        wal: vec![],
        prev_drop_tx: None,
        summary: CommitSummary::default(),
    }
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
async fn gc_never_deletes_a_segment_list_a_retained_or_pinned_manifest_names() {
    let store = Arc::new(DatabaseStore::new(
        ObjectStoreClient::in_memory("db").unwrap(),
    ));
    let count = u64::try_from(SEGMENT_LIST_CHUNK).unwrap() + 1;
    let all: Vec<SegmentEntry> = (1..=count).map(segment).collect();
    let h1 = store
        .commit_manifest(&manifest(1, None, vec![]))
        .await
        .unwrap()
        .unwrap();
    let m2 = manifest(2, Some(h1), all.clone());
    let h2 = store.commit_manifest(&m2).await.unwrap().unwrap();
    let old_lists = list_keys(&store).await;
    assert_eq!(old_lists.len(), 1);

    let mut changed = all.clone();
    changed[3].zone.scopes = vec!["sa".into()];
    let m3 = manifest(3, Some(h2), changed.clone());
    assert!(m3.drops_files_from(&m2), "replacing a list is a drop");
    let h3 = store.commit_manifest(&m3).await.unwrap().unwrap();
    changed.push(segment(count + 1));
    let mut m4 = manifest(4, Some(h3), changed);
    m4.prev_drop_tx = Some(tx(3));
    store.commit_manifest(&m4).await.unwrap().unwrap();
    let head_lists: Vec<String> = list_keys(&store)
        .await
        .into_iter()
        .filter(|k| !old_lists.contains(k))
        .collect();
    assert_eq!(head_lists.len(), 1, "the head reuses the list of tx 3");

    let later = TimestampUs(T0 + 3_650 * DAY_US);
    let pin = CommitPin {
        pin_id: "keep-2".into(),
        tx: tx(2),
        created_by: "test".into(),
        reason: "audit".into(),
        created_at: TimestampUs(T0),
        expires_at: None,
    };
    store.create_pin(&pin).await.unwrap();
    let lv = compute_liveness(&store, later).await.unwrap();
    assert_eq!(lv.floor, Some(tx(4)), "only the head is retained");
    for key in old_lists.iter().chain(&head_lists) {
        assert!(lv.is_live(key), "{key} is named by the head or the pin");
    }
    store.delete_pin("keep-2").await.unwrap();

    let fresh = DatabaseStore::new(store.client().clone());
    let lv = compute_liveness(&fresh, later).await.unwrap();
    assert!(!lv.is_live(&old_lists[0]));
    assert!(lv.is_live(&head_lists[0]));
    let plan = gc_plan(&fresh, later).await.unwrap().plan;
    assert!(plan.files.contains(&old_lists[0]));
    assert!(!plan.files.contains(&head_lists[0]));
    gc_sweep(&fresh, TimestampUs(later.0 + 30 * DAY_US), true)
        .await
        .unwrap();
    assert_eq!(list_keys(&fresh).await, head_lists);

    let cold = Arc::new(DatabaseStore::new(store.client().clone()));
    let (head, _) = cold.read_manifest_arc(tx(4)).await.unwrap();
    assert_eq!(*head, m4);
    let report = verify(&cold, &[VerifyCheck::Chain]).await.unwrap();
    assert!(report.passed, "{report:#?}");
}
