//! The direct-canonical oracle reads a format-2 manifest whose live rows sit
//! partly in `wal[]` entries (spec 02 §5.18, spec 03 §2).

#![expect(
    clippy::unwrap_used,
    reason = "test harness code: a failed step must abort the test"
)]

use bytes::Bytes;
use normadb_canonical::encode_wal_parquet;
use normadb_conformance::golden::{build, GoldenKind};
use normadb_conformance::oracle::CanonicalOracle;
use normadb_store::{layout, CanonicalFileRef, Manifest, WalEntry, MANIFEST_FORMAT};
use normadb_types::Sha256;
use normadb_write::build::{load_segment_data, LoadScope};

async fn as_wal(db: &normadb_conformance::golden::GoldenDb) -> (Manifest, Manifest) {
    let (head, _) = db.store.read_head(None).await.unwrap();
    assert!(head.segments.len() >= 2);
    let mut wal_manifest = (*head).clone();
    wal_manifest.format = MANIFEST_FORMAT;
    let mut keep = wal_manifest.segments.len() - 1;
    while keep > 1 && wal_manifest.segments[keep - 1].tx_max <= wal_manifest.segments[keep].tx_max {
        keep -= 1;
    }
    let moved: Vec<_> = wal_manifest.segments.split_off(keep);
    for seg in moved {
        let data = load_segment_data(&db.store, &seg, LoadScope::All)
            .await
            .unwrap();
        let tables = data.to_wal_tables();
        let rows = u64::try_from(tables.row_count()).unwrap();
        let bytes = encode_wal_parquet(head.db_id, seg.id, seg.tx_max, &tables).unwrap();
        let path = layout::wal_path(seg.id);
        let size = u64::try_from(bytes.len()).unwrap();
        let sha256 = Sha256::digest(&bytes);
        db.store
            .put_wal_file(&path, Bytes::from(bytes))
            .await
            .unwrap();
        wal_manifest.wal.push(WalEntry {
            id: seg.id,
            tx: seg.tx_max,
            rows: seg.rows,
            ids: seg.ids,
            zone: seg.zone.clone(),
            data: CanonicalFileRef {
                table: "wal".to_owned(),
                format: "parquet".to_owned(),
                path,
                rows,
                size,
                sha256,
            },
            delta_patch: None,
        });
    }
    wal_manifest.validate_self().unwrap();
    ((*head).clone(), wal_manifest)
}

async fn same_rows(kind: GoldenKind) {
    let db = build(kind).await.unwrap();
    let (head, wal_manifest) = as_wal(&db).await;
    assert!(!wal_manifest.wal.is_empty());
    let from_segments = CanonicalOracle::load(&db.store, &head).await.unwrap();
    let from_wal = CanonicalOracle::load(&db.store, &wal_manifest)
        .await
        .unwrap();
    assert_eq!(from_segments.head_tx, from_wal.head_tx);
    assert_eq!(
        format!("{:?}", from_segments.segments),
        format!("{:?}", from_wal.segments)
    );
    assert_eq!(
        from_segments.node_ids().collect::<Vec<_>>(),
        from_wal.node_ids().collect::<Vec<_>>()
    );
    assert_eq!(
        from_segments.version_ids().collect::<Vec<_>>(),
        from_wal.version_ids().collect::<Vec<_>>()
    );
    assert_eq!(
        from_segments.edge_ids().collect::<Vec<_>>(),
        from_wal.edge_ids().collect::<Vec<_>>()
    );
    for v in from_segments.version_ids() {
        assert_eq!(from_segments.version(v), from_wal.version(v));
        assert_eq!(
            from_segments.version_segment(v),
            from_wal.version_segment(v)
        );
    }
    for n in from_segments.node_ids() {
        assert_eq!(from_segments.node(n), from_wal.node(n));
    }
    for e in from_segments.edge_ids() {
        assert_eq!(from_segments.edge(e), from_wal.edge(e));
    }
}

#[tokio::test]
async fn the_oracle_reads_wal_entries_like_the_segments_they_replace_legal() {
    Box::pin(same_rows(GoldenKind::Legal)).await;
}

#[tokio::test]
async fn the_oracle_reads_wal_entries_like_the_segments_they_replace_clinical() {
    Box::pin(same_rows(GoldenKind::Clinical)).await;
}
