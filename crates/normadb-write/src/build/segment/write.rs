//! Asynchronous segment writes and sidecar rebuilds.

use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use bytes::Bytes;
use normadb_canonical::{
    rows_to_batch, vector_rows_to_batch, CanonicalRow, FileWriteMeta, ParquetFormat, TableKind,
    FORMAT_PARQUET,
};
use normadb_pack::DomainPack;
use normadb_sidecar::{StreamedFile, StreamedFileWriter, TempLocation};
use normadb_store::offload::{hash_in_place, in_place};
use normadb_store::{
    layout, CanonicalFileRef, DatabaseStore, FileDigests, FileRef, IndexFileRef, Manifest,
    SegmentEntry, SegmentIdRanges, SegmentRowCounts, SegmentZoneMap,
};
use normadb_types::{DbId, ErrorCode, LayoutEpoch, NormaError, Result, SegmentId, Tx};
use rayon::prelude::*;

use crate::build::concurrent::OrderedTasks;
use crate::build::snapshot::DatabaseSnapshot;

use super::{
    build_all_sidecars, load_segment_data, sort_segment_data, BuiltSidecars, LoadScope,
    SegmentData, SidecarBuildContext, SidecarFile, StreamedSidecars,
};

/// How many segment files are uploaded at once.
const WRITE_CONCURRENCY: usize = 8;

/// Converts a non-empty table to one record batch, in canonical order.
fn push_table<R: CanonicalRow>(out: &mut Vec<(TableKind, RecordBatch)>, rows: &[R]) -> Result<()> {
    if !rows.is_empty() {
        out.push((R::table(), rows_to_batch(rows)?));
    }
    Ok(())
}

/// A stored segment file: its path, reference and block digests.
type Stored = (String, FileRef, FileDigests);

/// Uploads one immutable segment file whose block digests are `digests`.
async fn upload(store: DatabaseStore, digests: FileDigests, bytes: Bytes) -> Result<Stored> {
    let file = store.put_segment_file(&digests.path, bytes).await?;
    Ok((digests.path.clone(), file, digests))
}

/// Writes the block digests sidecar of `entry` from the digests of its
/// stored files and returns the entry naming it.
async fn with_digests(
    store: &DatabaseStore,
    layout_epoch: LayoutEpoch,
    mut entry: SegmentEntry,
    digests: impl IntoIterator<Item = FileDigests>,
) -> Result<SegmentEntry> {
    let known = digests.into_iter().map(|d| (d.path.clone(), d)).collect();
    entry.digests = Some(
        store
            .write_segment_digests(&entry, layout_epoch, known)
            .await?,
    );
    Ok(entry)
}

fn u32_count(n: usize, what: &str) -> Result<u32> {
    u32::try_from(n).map_err(|_| NormaError::invalid_request(format!("{what} count exceeds u32")))
}

/// Encodes every non-empty canonical table of `data` as Parquet, in table
/// order, in parallel on the current rayon pool.
fn encode_tables(
    data: &SegmentData,
    pack: &DomainPack,
    segment_id: SegmentId,
    db_id: DbId,
) -> Result<Vec<(TableKind, u64, Bytes, FileDigests)>> {
    let mut tables_in_canonical_order: Vec<(TableKind, RecordBatch)> =
        Vec::with_capacity(16 + data.vectors.len());
    push_table(&mut tables_in_canonical_order, &data.nodes)?;
    push_table(&mut tables_in_canonical_order, &data.uri_aliases)?;
    push_table(&mut tables_in_canonical_order, &data.node_state)?;
    push_table(&mut tables_in_canonical_order, &data.versions)?;
    push_table(&mut tables_in_canonical_order, &data.text_blocks)?;
    push_table(&mut tables_in_canonical_order, &data.version_state)?;
    push_table(&mut tables_in_canonical_order, &data.passages)?;
    for (space, rows) in &data.vectors {
        if rows.is_empty() {
            continue;
        }
        let Some(def) = pack.vector_space_by_name(space) else {
            return Err(NormaError::invalid_request(format!(
                "vectors for undeclared space {space:?}"
            )));
        };
        let dim = usize::try_from(def.dim).unwrap_or(usize::MAX);
        let batch = vector_rows_to_batch(rows, dim)?;
        tables_in_canonical_order.push((TableKind::vectors(space.clone())?, batch));
    }
    push_table(&mut tables_in_canonical_order, &data.edges)?;
    push_table(&mut tables_in_canonical_order, &data.edge_state)?;
    push_table(&mut tables_in_canonical_order, &data.mentions)?;
    push_table(&mut tables_in_canonical_order, &data.mention_state)?;
    push_table(&mut tables_in_canonical_order, &data.reviews)?;
    push_table(&mut tables_in_canonical_order, &data.acl_sets)?;
    push_table(&mut tables_in_canonical_order, &data.erasures)?;
    push_table(&mut tables_in_canonical_order, &data.withdrawals)?;

    let format = ParquetFormat::new();
    tables_in_canonical_order
        .into_par_iter()
        .map(|(table, batch)| {
            let rows = u64::try_from(batch.num_rows()).unwrap_or(u64::MAX);
            let meta = FileWriteMeta::segment(table.clone(), segment_id, db_id);
            let bytes = format.write_table(&meta, batch.schema(), &[batch])?;
            let path = layout::canonical_path(segment_id, &table.name())?;
            let digests = FileDigests::of_bytes(path, &bytes);
            Ok((table, rows, bytes, digests))
        })
        .collect()
}

/// The bytes and block digests of every sidecar, in name order.
fn digest_sidecars(
    sidecars: &BuiltSidecars,
    segment_id: SegmentId,
    layout_epoch: LayoutEpoch,
) -> Result<Vec<(Bytes, FileDigests)>> {
    sidecars
        .files
        .par_iter()
        .map(|(name, bytes)| {
            let path = layout::index_path(segment_id, layout_epoch, name)?;
            let bytes = Bytes::copy_from_slice(bytes);
            let digests = FileDigests::of_bytes(path, &bytes);
            Ok((bytes, digests))
        })
        .collect()
}

/// Writes every non-empty canonical table of `data` as Parquet and every
/// sidecar of `sidecars` under `segments/<segment_id>/`, then the block
/// digests sidecar of them all, and returns the segment's manifest entry
/// (spec 02 §4.2, spec 03 §2).
///
/// Files are written with create-if-absent, or by multipart upload above the
/// store's multipart threshold (spec 02 §2.1); rewriting identical bytes is
/// idempotent. Lexical statistics are in `sidecars.lexical_stats`.
///
/// Parquet files are encoded in parallel on the current rayon pool and all
/// files are uploaded concurrently; every file's bytes, and the order of
/// the returned file references, are those of a sequential write.
///
/// # Errors
///
/// `invalid_request` if `data` has vectors of a space the pack does not
/// declare or a row count exceeds `u32`; any encoding or object-store
/// error, including a different object already stored at a path.
#[expect(
    clippy::too_many_arguments,
    reason = "public API mirrors the manifest entry's fields"
)]
pub async fn write_segment_to_store(
    store: &DatabaseStore,
    db_id: DbId,
    level: u32,
    tx_min: Tx,
    tx_max: Tx,
    segment_id: SegmentId,
    layout_epoch: LayoutEpoch,
    data: &SegmentData,
    sidecars: &BuiltSidecars,
    pack: &DomainPack,
) -> Result<SegmentEntry> {
    let (encoded_in_table_order, sidecar_digests) = in_place(|| {
        Ok::<_, NormaError>((
            encode_tables(data, pack, segment_id, db_id)?,
            digest_sidecars(sidecars, segment_id, layout_epoch)?,
        ))
    })?;

    let mut uploads = Vec::with_capacity(encoded_in_table_order.len() + sidecars.files.len());
    let mut canonical_meta = Vec::with_capacity(encoded_in_table_order.len());
    for (table, rows, bytes, digests) in encoded_in_table_order {
        canonical_meta.push((table.name().into_owned(), rows));
        uploads.push(upload(store.clone(), digests, bytes));
    }
    for (bytes, digests) in sidecar_digests {
        uploads.push(upload(store.clone(), digests, bytes));
    }
    let stored = OrderedTasks::new(uploads, WRITE_CONCURRENCY)
        .collect()
        .await?;
    let index_names: Vec<String> = sidecars.files.keys().cloned().collect();
    let (canonical, index, digests) = stored_refs(canonical_meta, index_names, stored);
    let head = SegmentHead {
        id: segment_id,
        level,
        tx_min,
        tx_max,
    };
    let entry = in_place(|| segment_entry(head, data, sidecars.zone.clone(), canonical, index))?;
    with_digests(store, layout_epoch, entry, digests).await
}

#[derive(Copy, Clone, Debug)]
struct SegmentHead {
    id: SegmentId,
    level: u32,
    tx_min: Tx,
    tx_max: Tx,
}

fn stored_refs(
    canonical_meta: Vec<(String, u64)>,
    index_names: Vec<String>,
    stored: Vec<Stored>,
) -> (Vec<CanonicalFileRef>, Vec<IndexFileRef>, Vec<FileDigests>) {
    let (stored, digests): (Vec<(String, FileRef)>, Vec<FileDigests>) = stored
        .into_iter()
        .map(|(path, file, d)| ((path, file), d))
        .unzip();
    let mut stored = stored.into_iter();
    let canonical: Vec<CanonicalFileRef> = canonical_meta
        .into_iter()
        .zip(stored.by_ref())
        .map(|((table, rows), (path, file))| CanonicalFileRef {
            table,
            format: FORMAT_PARQUET.to_owned(),
            path,
            rows,
            size: file.size,
            sha256: file.sha256,
        })
        .collect();
    let index: Vec<IndexFileRef> = index_names
        .into_iter()
        .zip(stored)
        .map(|(name, (path, file))| IndexFileRef {
            name,
            path,
            size: file.size,
            sha256: file.sha256,
        })
        .collect();
    (canonical, index, digests)
}

fn segment_entry(
    head: SegmentHead,
    data: &SegmentData,
    zone: SegmentZoneMap,
    canonical: Vec<CanonicalFileRef>,
    index: Vec<IndexFileRef>,
) -> Result<SegmentEntry> {
    let range32 = |it: &mut dyn Iterator<Item = u32>| {
        it.fold(None, |acc: Option<[u32; 2]>, x| {
            Some(acc.map_or([x, x], |[a, b]| [a.min(x), b.max(x)]))
        })
    };
    let range64 = |it: &mut dyn Iterator<Item = u64>| {
        it.fold(None, |acc: Option<[u64; 2]>, x| {
            Some(acc.map_or([x, x], |[a, b]| [a.min(x), b.max(x)]))
        })
    };
    Ok(SegmentEntry {
        id: head.id,
        level: head.level,
        tx_min: head.tx_min,
        tx_max: head.tx_max,
        rows: SegmentRowCounts {
            nodes: u32_count(data.nodes.len(), "node")?,
            versions: u32_count(data.versions.len(), "version")?,
            passages: u32_count(data.passages.len(), "passage")?,
            edges: u32_count(data.edges.len(), "edge")?,
        },
        ids: SegmentIdRanges {
            node: range32(&mut data.nodes.iter().map(|n| n.node_id.get())),
            version: range64(&mut data.versions.iter().map(|v| v.version_id.get())),
            edge: range64(&mut data.edges.iter().map(|e| e.edge_id.get())),
            added_vectors: data.added_vector_range(),
        },
        zone,
        canonical,
        index,
        patch: None,
        digests: None,
    })
}

/// Rows per record batch of a streamed canonical file. Fixed, so a streamed
/// file's bytes depend only on its rows.
pub const STREAM_BATCH_ROWS: usize = 8192;

/// One canonical table written to a temporary file.
#[derive(Debug)]
pub struct StreamedTable {
    /// The table.
    pub table: TableKind,
    /// Rows written.
    pub rows: u64,
    /// The file, with its size and SHA-256.
    pub file: StreamedFile,
}

/// Writes one canonical file to a temporary file under `location`, one
/// record batch at a time: `batches` is pulled lazily, so only one batch
/// (and the writer's open row group) is in memory at once. The file is
/// hashed with SHA-256 as it is written.
///
/// # Errors
///
/// The first error of `batches`, of [`ParquetFormat::writer`] or of the
/// table writer, and `unavailable` when the temporary file fails.
pub fn write_canonical_table_streamed<I>(
    format: &ParquetFormat,
    meta: &FileWriteMeta,
    schema: SchemaRef,
    batches: I,
    location: &TempLocation,
) -> Result<StreamedTable>
where
    I: IntoIterator<Item = Result<RecordBatch>>,
{
    let mut sink = StreamedFileWriter::create(location)?;
    let written = {
        let mut writer = format.writer(meta, schema, &mut sink)?;
        for batch in batches {
            writer.write(&batch?)?;
        }
        writer.finish()?
    };
    Ok(StreamedTable {
        table: meta.table.clone(),
        rows: written.rows,
        file: sink.finish()?,
    })
}

type TableJob<'a> = Box<dyn FnOnce() -> Result<StreamedTable> + Send + 'a>;

#[derive(Copy, Clone)]
struct StreamTarget<'a> {
    segment_id: SegmentId,
    db_id: DbId,
    location: &'a TempLocation,
}

fn push_streamed_table<'a, R: CanonicalRow + Sync>(
    jobs: &mut Vec<TableJob<'a>>,
    target: StreamTarget<'a>,
    rows: &'a [R],
) {
    if rows.is_empty() {
        return;
    }
    jobs.push(Box::new(move || {
        let meta = FileWriteMeta::segment(R::table(), target.segment_id, target.db_id);
        write_canonical_table_streamed(
            &ParquetFormat::new(),
            &meta,
            R::schema(),
            rows.chunks(STREAM_BATCH_ROWS)
                .map(|c| rows_to_batch(c).map_err(NormaError::from)),
            target.location,
        )
    }));
}

/// Writes every non-empty canonical table of `data` to temporary files, in
/// the table order of [`write_segment_to_store`], encoding tables in
/// parallel on the current rayon pool.
///
/// # Errors
///
/// `invalid_request` if `data` has vectors of a space the pack does not
/// declare; any encoding or temporary-file error.
pub fn write_canonical_tables_streamed(
    data: &SegmentData,
    pack: &DomainPack,
    segment_id: SegmentId,
    db_id: DbId,
    location: &TempLocation,
) -> Result<Vec<StreamedTable>> {
    let target = StreamTarget {
        segment_id,
        db_id,
        location,
    };
    let mut jobs: Vec<TableJob<'_>> = Vec::with_capacity(16 + data.vectors.len());
    push_streamed_table(&mut jobs, target, &data.nodes);
    push_streamed_table(&mut jobs, target, &data.uri_aliases);
    push_streamed_table(&mut jobs, target, &data.node_state);
    push_streamed_table(&mut jobs, target, &data.versions);
    push_streamed_table(&mut jobs, target, &data.text_blocks);
    push_streamed_table(&mut jobs, target, &data.version_state);
    push_streamed_table(&mut jobs, target, &data.passages);
    for (space, rows) in &data.vectors {
        if rows.is_empty() {
            continue;
        }
        let Some(def) = pack.vector_space_by_name(space) else {
            return Err(NormaError::invalid_request(format!(
                "vectors for undeclared space {space:?}"
            )));
        };
        let dim = usize::try_from(def.dim).unwrap_or(usize::MAX);
        let table = TableKind::vectors(space.clone())?;
        let schema = normadb_canonical::schema::vectors_schema(dim)?;
        let rows = rows.as_slice();
        jobs.push(Box::new(move || {
            let meta = FileWriteMeta::segment(table, target.segment_id, target.db_id);
            write_canonical_table_streamed(
                &ParquetFormat::new(),
                &meta,
                schema,
                rows.chunks(STREAM_BATCH_ROWS)
                    .map(move |c| vector_rows_to_batch(c, dim).map_err(NormaError::from)),
                target.location,
            )
        }));
    }
    push_streamed_table(&mut jobs, target, &data.edges);
    push_streamed_table(&mut jobs, target, &data.edge_state);
    push_streamed_table(&mut jobs, target, &data.mentions);
    push_streamed_table(&mut jobs, target, &data.mention_state);
    push_streamed_table(&mut jobs, target, &data.reviews);
    push_streamed_table(&mut jobs, target, &data.acl_sets);
    push_streamed_table(&mut jobs, target, &data.erasures);
    push_streamed_table(&mut jobs, target, &data.withdrawals);
    jobs.into_par_iter().map(|job| job()).collect()
}

async fn upload_file(store: DatabaseStore, path: String, file: SidecarFile) -> Result<Stored> {
    match file {
        SidecarFile::Memory(bytes) => {
            let bytes = Bytes::from(bytes);
            let digests = hash_in_place(&bytes, |b| FileDigests::of_bytes(path, b));
            upload(store, digests, bytes).await
        }
        SidecarFile::Streamed(f) => {
            let (file, size, sha256) = f.into_parts();
            let file = Arc::new(file);
            let digests = in_place(|| FileDigests::of_reader(path.clone(), file.as_ref()))?;
            let stored = store
                .put_segment_file_from_file(&path, file, size, sha256)
                .await?;
            Ok((path, stored, digests))
        }
    }
}

/// [`write_segment_to_store`] for out-of-core builds: canonical tables are
/// written one record batch at a time to temporary files under `location`
/// ([`write_canonical_tables_streamed`]), and every file held in a
/// temporary file (those tables and the streamed sidecars of `sidecars`)
/// is uploaded part by part from disk
/// ([`DatabaseStore::put_segment_file_from_file`]).
///
/// The sidecars are those of [`write_segment_to_store`]; a streamed
/// canonical file holds the same rows, encoded in batches of
/// [`STREAM_BATCH_ROWS`], so its bytes depend only on its rows.
///
/// # Errors
///
/// As [`write_segment_to_store`], and `unavailable` when a temporary file
/// fails.
#[expect(
    clippy::too_many_arguments,
    reason = "public API mirrors write_segment_to_store plus the temporary location"
)]
pub async fn write_segment_to_store_streamed(
    store: &DatabaseStore,
    db_id: DbId,
    level: u32,
    tx_min: Tx,
    tx_max: Tx,
    segment_id: SegmentId,
    layout_epoch: LayoutEpoch,
    data: &SegmentData,
    sidecars: StreamedSidecars,
    pack: &DomainPack,
    location: &TempLocation,
) -> Result<SegmentEntry> {
    let tables =
        in_place(|| write_canonical_tables_streamed(data, pack, segment_id, db_id, location))?;
    let StreamedSidecars {
        files,
        lexical_stats: _,
        zone,
    } = sidecars;
    let mut uploads = Vec::with_capacity(tables.len() + files.len());
    let mut canonical_meta = Vec::with_capacity(tables.len());
    for t in tables {
        let name = t.table.name().into_owned();
        let path = layout::canonical_path(segment_id, &name)?;
        canonical_meta.push((name, t.rows));
        uploads.push(upload_file(
            store.clone(),
            path,
            SidecarFile::Streamed(t.file),
        ));
    }
    let mut index_names = Vec::with_capacity(files.len());
    for (name, file) in files {
        let path = layout::index_path(segment_id, layout_epoch, &name)?;
        index_names.push(name);
        uploads.push(upload_file(store.clone(), path, file));
    }
    let stored = OrderedTasks::new(uploads, WRITE_CONCURRENCY)
        .collect()
        .await?;
    let (canonical, index, digests) = stored_refs(canonical_meta, index_names, stored);
    let head = SegmentHead {
        id: segment_id,
        level,
        tx_min,
        tx_max,
    };
    let entry = in_place(|| segment_entry(head, data, zone, canonical, index))?;
    with_digests(store, layout_epoch, entry, digests).await
}

/// Rebuilds every sidecar of a live segment from canonical files alone
/// (G-REBUILD).
///
/// The segment's rows are read from its canonical files; the build context
/// is derived from the other live segments of `manifest`, restricted to
/// rows with `tx` below the segment's `tx_max`. With `target_layout_epoch`
/// equal to the epoch the segment was built under, every sidecar equals the
/// original byte for byte.
///
/// # Errors
///
/// `not_found` if the segment is not live in `manifest`; any error of
/// [`load_segment_data`], [`SidecarBuildContext::derive`],
/// [`sort_segment_data`] or [`build_all_sidecars`].
pub async fn rebuild_segment_sidecars_from_canonical(
    store: &DatabaseStore,
    manifest: &Manifest,
    pack: &DomainPack,
    segment_id: SegmentId,
    target_layout_epoch: LayoutEpoch,
) -> Result<BuiltSidecars> {
    let entry = manifest.segment(segment_id).ok_or_else(|| {
        NormaError::new(
            ErrorCode::NotFound,
            format!("segment {segment_id} is not live at tx {}", manifest.tx),
        )
    })?;
    let mut data = load_segment_data(store, entry, LoadScope::All).await?;
    let others = DatabaseSnapshot::load_for_segment_without_shadows(store, manifest, entry).await?;
    in_place(move || {
        let ctx = SidecarBuildContext::derive(&data, &others)?;
        sort_segment_data(&mut data, &ctx.valid_from_map())?;
        build_all_sidecars(&data, &ctx, pack, target_layout_epoch, segment_id)
    })
}
