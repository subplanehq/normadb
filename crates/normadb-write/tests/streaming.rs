//! Out-of-core segment builds: streamed sidecars are byte-identical to the
//! in-memory ones at any thread count, streamed canonical files are
//! deterministic and hold the same rows, and a streamed segment loads back
//! to the same logical rows as an in-memory one.

#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

#[path = "build_common/mod.rs"]
mod common;

use std::collections::BTreeMap;

use common::{batch1, create_db, db_id, epoch, legal_pack, reserve, tx, writer};
use normadb_canonical::{
    batches_to_rows, rows_to_batch, CanonicalFormat, CanonicalRow, FileWriteMeta, NodeRow,
    ParquetFormat, TableKind,
};
use normadb_sidecar::TempLocation;
use normadb_store::{Manifest, SegmentEntry};
use normadb_types::{SegmentId, Sha256};
use normadb_write::build::{
    build_all_sidecars_streamed, build_all_sidecars_with, load_segment_data, plan_batch,
    sort_segment_data, write_canonical_table_streamed, write_segment_to_store,
    write_segment_to_store_streamed, DatabaseSnapshot, LoadScope, PackAnalyzers, SegmentData,
    SidecarBuildContext, SidecarFile, StreamedSidecars, STREAM_BATCH_ROWS,
};

struct Planned {
    data: SegmentData,
    ctx: SidecarBuildContext,
    segment_id: SegmentId,
}

fn planned(m1: &Manifest) -> Planned {
    let pack = legal_pack();
    let snapshot = DatabaseSnapshot::empty(Some(tx(1)));
    let (res, _) = reserve(m1);
    let plan = plan_batch(&batch1(), &pack, &snapshot, tx(2), res, &writer()).unwrap();
    let mut data = plan.data;
    let ctx = SidecarBuildContext::derive(&data, &snapshot).unwrap();
    sort_segment_data(&mut data, &ctx.valid_from_map()).unwrap();
    Planned {
        data,
        ctx,
        segment_id: plan.segment_id,
    }
}

fn streamed_sidecars(p: &Planned, location: &TempLocation, threads: usize) -> StreamedSidecars {
    let pack = legal_pack();
    let analyzers = PackAnalyzers::compile(&pack).unwrap();
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .build()
        .unwrap();
    pool.install(|| {
        build_all_sidecars_streamed(
            &p.data,
            &p.ctx,
            &pack,
            &analyzers,
            epoch(),
            p.segment_id,
            location,
        )
    })
    .unwrap()
}

fn index_hashes(entry: &SegmentEntry) -> BTreeMap<String, Sha256> {
    entry
        .index
        .iter()
        .map(|f| (f.name.clone(), f.sha256))
        .collect()
}

fn write_rows<R: CanonicalRow>(
    rows: &[R],
    chunk: usize,
    location: &TempLocation,
) -> (u64, Sha256, Vec<R>) {
    let meta = FileWriteMeta::segment(R::table(), SegmentId::new(7).unwrap(), db_id());
    let format = ParquetFormat::new();
    let streamed = write_canonical_table_streamed(
        &format,
        &meta,
        R::schema(),
        rows.chunks(chunk)
            .map(|c| rows_to_batch(c).map_err(Into::into)),
        location,
    )
    .unwrap();
    assert_eq!(streamed.table, R::table());
    assert_eq!(streamed.rows, rows.len() as u64);
    let back = format.scan(streamed.file.file(), None, None).unwrap();
    (
        streamed.file.size(),
        streamed.file.sha256(),
        batches_to_rows::<R>(&back).unwrap(),
    )
}

#[tokio::test]
async fn streamed_sidecars_equal_in_memory_sidecars_at_any_thread_count() {
    let (_, m1) = create_db().await;
    let p = planned(&m1);
    let pack = legal_pack();
    let analyzers = PackAnalyzers::compile(&pack).unwrap();
    let memory =
        build_all_sidecars_with(&p.data, &p.ctx, &pack, &analyzers, epoch(), p.segment_id).unwrap();
    assert!(memory.files.contains_key("vector.default"));
    let dir = tempfile::tempdir().unwrap();
    let location = TempLocation::in_dir(dir.path());
    for threads in [1, 8] {
        let streamed = streamed_sidecars(&p, &location, threads);
        assert!(
            matches!(
                streamed.files.get("vector.default"),
                Some(SidecarFile::Streamed(_))
            ),
            "the vector sidecar is built out of core"
        );
        assert_eq!(streamed.hashes(), memory.hashes(), "threads {threads}");
        for (name, file) in &streamed.files {
            assert_eq!(file.size(), memory.files[name].len() as u64, "{name}");
        }
        assert_eq!(streamed.lexical_stats, memory.lexical_stats);
        assert_eq!(streamed.zone, memory.zone);
        assert_eq!(streamed.into_built().unwrap(), memory);
    }
}

#[tokio::test]
async fn streamed_canonical_files_are_deterministic_and_lossless() {
    let (_, m1) = create_db().await;
    let p = planned(&m1);
    let dir = tempfile::tempdir().unwrap();
    let location = TempLocation::in_dir(dir.path());
    assert!(!p.data.nodes.is_empty());
    assert!(!p.data.passages.is_empty());

    let (size, sha, back) = write_rows(&p.data.nodes, STREAM_BATCH_ROWS, &location);
    assert_eq!(back, p.data.nodes);
    let (size2, sha2, _) = write_rows(&p.data.nodes, STREAM_BATCH_ROWS, &location);
    assert_eq!((size, sha), (size2, sha2), "same rows, same bytes");

    let in_memory = ParquetFormat::new()
        .write_table(
            &FileWriteMeta::segment(TableKind::Nodes, SegmentId::new(7).unwrap(), db_id()),
            NodeRow::schema(),
            &[rows_to_batch(&p.data.nodes).unwrap()],
        )
        .unwrap();
    assert_eq!(
        Sha256::digest(&in_memory),
        sha,
        "below one batch the streamed file is the in-memory file"
    );

    for chunk in [1, 2, 3] {
        let (_, _, back) = write_rows(&p.data.passages, chunk, &location);
        assert_eq!(back, p.data.passages, "batches of {chunk}");
    }
}

#[tokio::test]
async fn streamed_segment_loads_back_like_an_in_memory_segment() {
    let (store_a, m1) = create_db().await;
    let (store_b, _) = create_db().await;
    let p = planned(&m1);
    let pack = legal_pack();
    let analyzers = PackAnalyzers::compile(&pack).unwrap();
    let memory =
        build_all_sidecars_with(&p.data, &p.ctx, &pack, &analyzers, epoch(), p.segment_id).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let location = TempLocation::in_dir(dir.path());

    let a = Box::pin(write_segment_to_store(
        &store_a,
        db_id(),
        0,
        tx(1),
        tx(2),
        p.segment_id,
        epoch(),
        &p.data,
        &memory,
        &pack,
    ))
    .await
    .unwrap();
    let write_streamed = |threads: usize| {
        Box::pin(write_segment_to_store_streamed(
            &store_b,
            db_id(),
            0,
            tx(1),
            tx(2),
            p.segment_id,
            epoch(),
            &p.data,
            streamed_sidecars(&p, &location, threads),
            &pack,
            &location,
        ))
    };
    let b = write_streamed(1).await.unwrap();
    assert_eq!(index_hashes(&b), memory.hashes());
    assert_eq!(index_hashes(&a), index_hashes(&b));
    assert_eq!(a.rows, b.rows);
    assert_eq!(a.ids, b.ids);
    assert_eq!(a.zone, b.zone);
    let tables = |e: &SegmentEntry| -> Vec<(String, u64)> {
        e.canonical
            .iter()
            .map(|c| (c.table.clone(), c.rows))
            .collect()
    };
    assert_eq!(tables(&a), tables(&b));

    let again = write_streamed(8).await.unwrap();
    assert_eq!(again, b, "a streamed rewrite is idempotent");

    let rows_a = load_segment_data(&store_a, &a, LoadScope::All)
        .await
        .unwrap();
    let rows_b = load_segment_data(&store_b, &b, LoadScope::All)
        .await
        .unwrap();
    assert_eq!(rows_a, rows_b, "same logical canonical rows");
}
