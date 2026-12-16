//! Asynchronous loading of canonical segment and WAL files.

use std::collections::{BTreeMap, BTreeSet};

use arrow::array::RecordBatch;
use normadb_canonical::{
    batch_to_vector_rows, batches_to_rows, reassemble_text, AclSetRow, CanonicalRow, EdgeRow,
    EdgeStateRow, ErasureRow, FormatRegistry, MentionRow, MentionStateRow, NodeRow, NodeStateRow,
    PassageRow, ReviewRow, TableKind, TextBlockRow, UriAliasRow, VersionRow, VersionStateRow,
    WithdrawalRow,
};
use normadb_sidecar::RowsSidecar;
use normadb_store::{CanonicalFileRef, DatabaseStore, FileRef, SegmentEntry, WalEntry};
use normadb_types::{Result, SegmentId, VersionId};

use crate::build::concurrent::OrderedTasks;

use super::data::corrupt;
use super::{LoadScope, SegmentData};

/// How many canonical files of one segment are read and decoded at once.
const READ_CONCURRENCY: usize = 8;

fn file_ref(f: &CanonicalFileRef) -> FileRef {
    FileRef::new(f.path.clone(), f.size, f.sha256)
}

/// Whether a table holds content (left out of [`LoadScope::Metadata`]).
const fn is_content_table(table: &TableKind) -> bool {
    matches!(
        table,
        TableKind::TextBlocks | TableKind::Passages | TableKind::Vectors(_)
    )
}

/// Reads the rows of a write-ahead log entry from `wal/<id>.parquet`,
/// verified against its manifest size and hash.
///
/// # Errors
///
/// `corrupt` if the file fails verification, declares another table or
/// does not decode as a WAL entry; any object-store error.
pub async fn load_wal_data(store: &DatabaseStore, entry: &WalEntry) -> Result<SegmentData> {
    if entry.data.table != TableKind::Wal.name() {
        return Err(corrupt(format!(
            "wal entry {} names a {} file",
            entry.id, entry.data.table
        )));
    }
    let file = file_ref(&entry.data);
    let bytes = store.read_file(&file).await?;
    let tables = tokio::task::spawn_blocking(move || normadb_canonical::decode_wal_parquet(bytes))
        .await
        .map_err(|e| corrupt(format!("decoding wal entry: {e}")))??;
    Ok(SegmentData::from_wal_tables(tables))
}

/// Reads the logical rows of a segment from its canonical files.
///
/// Files are fetched and decoded concurrently (at most
/// `READ_CONCURRENCY` at once) and folded in manifest order, so the rows
/// equal those of a sequential scan.
///
/// # Errors
///
/// `corrupt` if a file fails verification or lists a change-log table; any
/// object-store or decoding error.
pub async fn load_segment_data(
    store: &DatabaseStore,
    entry: &SegmentEntry,
    scope: LoadScope,
) -> Result<SegmentData> {
    let formats = FormatRegistry::default();
    let segment = entry.id;
    let mut reads = Vec::with_capacity(entry.canonical.len());
    for f in &entry.canonical {
        let parsed = TableKind::parse(&f.table);
        if scope == LoadScope::Metadata && parsed.as_ref().is_ok_and(is_content_table) {
            continue;
        }
        let store = store.clone();
        let file = file_ref(f);
        let format = formats.get(&f.format);
        reads.push(async move {
            let table = parsed?;
            if table == TableKind::Changes {
                return Err(corrupt(format!(
                    "segment {segment} lists a change-log file"
                )));
            }
            let bytes = store.read_file(&file).await?;
            let batches = format?.scan(&bytes, None, None)?;
            Ok((table, batches))
        });
    }
    let mut tasks = OrderedTasks::new(reads, READ_CONCURRENCY);
    let mut d = SegmentData::default();
    while let Some(read) = tasks.next().await {
        let (table, b) = read?;
        append_table(&mut d, table, &b, segment)?;
    }
    Ok(d)
}

/// The texts of `versions` held by segment `entry`, read with point reads:
/// the segment's `rows` sidecar locates each version's text blocks, and
/// only those `text_blocks` rows are decoded (Parquet page pruning). The
/// result equals [`SegmentData::version_texts`] over a full load of the
/// segment, restricted to `versions`; a version the segment does not hold
/// is left out. A segment without a `rows` sidecar is loaded whole.
///
/// # Errors
///
/// Object-store, verification and decoding errors, and `corrupt` when a
/// version's blocks do not reassemble.
pub async fn load_version_texts(
    store: &DatabaseStore,
    entry: &SegmentEntry,
    versions: &[VersionId],
) -> Result<BTreeMap<VersionId, String>> {
    let mut out = BTreeMap::new();
    if versions.is_empty() {
        return Ok(out);
    }
    let Some(rows_file) = entry.index.iter().find(|f| f.name == ROWS_SIDECAR) else {
        return load_version_texts_whole(store, entry, versions).await;
    };
    let rows_bytes = store
        .read_file(&FileRef::new(
            rows_file.path.clone(),
            rows_file.size,
            rows_file.sha256,
        ))
        .await?;
    let sidecar = RowsSidecar::open(rows_bytes)?;
    let wanted: BTreeSet<VersionId> = versions.iter().copied().collect();
    let mut ranges: Vec<(VersionId, std::ops::Range<u32>)> = Vec::with_capacity(wanted.len());
    for v in wanted {
        let Some(vord) = sidecar.find_version_ord(v) else {
            return load_version_texts_whole(store, entry, versions).await;
        };
        ranges.push((v, sidecar.block_range(vord)));
    }
    let positions: Vec<u64> = ranges
        .iter()
        .flat_map(|(_, r)| r.clone().map(u64::from))
        .collect();
    let mut blocks: BTreeMap<VersionId, Vec<TextBlockRow>> = BTreeMap::new();
    if !positions.is_empty() {
        let text_file = entry
            .canonical
            .iter()
            .find(|f| TableKind::parse(&f.table).is_ok_and(|t| t == TableKind::TextBlocks))
            .ok_or_else(|| {
                corrupt(format!(
                    "segment {} has text block ordinals but no text_blocks file",
                    entry.id
                ))
            })?;
        let rows: Vec<TextBlockRow> = take_canonical_rows(store, text_file, &positions).await?;
        if rows.len() != positions.len() {
            return Err(corrupt(format!(
                "segment {}: asked for {} text blocks, read {}",
                entry.id,
                positions.len(),
                rows.len()
            )));
        }
        for b in rows {
            blocks.entry(b.version_id).or_default().push(b);
        }
    }
    for (v, _) in ranges {
        let mut own = blocks.remove(&v).unwrap_or_default();
        own.sort_by_key(|b| b.block_no);
        out.insert(v, reassemble_text(&own)?);
    }
    Ok(out)
}

/// The `(version_id, seq)` keys of the rows of a `passages` or
/// `vectors.<space>` file whose `version_id` is in `versions`, read with
/// only those two columns and row groups pruned by the `version_id`
/// statistics.
///
/// # Errors
///
/// Object-store, verification and decoding errors, and `corrupt` when the
/// two leading columns are not `version_id: uint64` and `seq: uint32`.
pub async fn load_passage_keys(
    store: &DatabaseStore,
    file: &CanonicalFileRef,
    versions: &BTreeSet<VersionId>,
) -> Result<BTreeSet<(VersionId, u32)>> {
    let mut out = BTreeSet::new();
    let (Some(lo), Some(hi)) = (versions.first(), versions.last()) else {
        return Ok(out);
    };
    let format = FormatRegistry::default().get(&file.format)?;
    let predicate = normadb_canonical::ScanPredicate::new().range(
        "version_id",
        Some(lo.get()),
        Some(hi.get()),
    )?;
    let projection = [0usize, 1];
    let current_thread = tokio::runtime::Handle::try_current()
        .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::CurrentThread);
    let batches = if current_thread {
        let bytes = store.read_file(&file_ref(file)).await?;
        format.scan(&bytes, Some(&projection), Some(&predicate))?
    } else {
        let reader = store.reader(file_ref(file));
        format.scan(&reader, Some(&projection), Some(&predicate))?
    };
    for b in &batches {
        let (Some(vid), Some(seq)) = (
            b.column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>(),
            b.column(1)
                .as_any()
                .downcast_ref::<arrow::array::UInt32Array>(),
        ) else {
            return Err(corrupt(format!(
                "{}: version_id and seq are not the leading columns",
                file.path
            )));
        };
        for i in 0..b.num_rows() {
            let Some(v) = VersionId::new(vid.value(i)) else {
                return Err(corrupt(format!("{}: zero version_id", file.path)));
            };
            if versions.contains(&v) {
                out.insert((v, seq.value(i)));
            }
        }
    }
    Ok(out)
}

/// The name of the `rows` sidecar in a segment's index files.
const ROWS_SIDECAR: &str = "rows";

/// [`load_version_texts`] by loading the whole segment.
async fn load_version_texts_whole(
    store: &DatabaseStore,
    entry: &SegmentEntry,
    versions: &[VersionId],
) -> Result<BTreeMap<VersionId, String>> {
    let data = load_segment_data(store, entry, LoadScope::All).await?;
    let mut texts = data.version_texts()?;
    Ok(versions
        .iter()
        .filter_map(|v| texts.remove(v).map(|t| (*v, t)))
        .collect())
}

/// The rows at `positions` of one canonical file. Inside a current-thread
/// runtime, where blocking range reads would deadlock, the verified file is
/// read whole first and only the requested rows are decoded.
async fn take_canonical_rows<R: CanonicalRow>(
    store: &DatabaseStore,
    file: &CanonicalFileRef,
    positions: &[u64],
) -> Result<Vec<R>> {
    let format = FormatRegistry::default().get(&file.format)?;
    let current_thread = tokio::runtime::Handle::try_current()
        .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::CurrentThread);
    let batches = if current_thread {
        let bytes = store.read_file(&file_ref(file)).await?;
        format.take(&bytes, positions, None)?
    } else {
        let reader = store.reader(file_ref(file));
        format.take(&reader, positions, None)?
    };
    Ok(batches_to_rows(&batches)?)
}

/// Appends the rows of one decoded canonical file to `d`.
fn append_table(
    d: &mut SegmentData,
    table: TableKind,
    b: &[RecordBatch],
    segment: SegmentId,
) -> Result<()> {
    match table {
        TableKind::Nodes => d.nodes.extend(batches_to_rows::<NodeRow>(b)?),
        TableKind::UriAliases => d.uri_aliases.extend(batches_to_rows::<UriAliasRow>(b)?),
        TableKind::NodeState => d.node_state.extend(batches_to_rows::<NodeStateRow>(b)?),
        TableKind::Versions => d.versions.extend(batches_to_rows::<VersionRow>(b)?),
        TableKind::TextBlocks => d.text_blocks.extend(batches_to_rows::<TextBlockRow>(b)?),
        TableKind::VersionState => {
            d.version_state
                .extend(batches_to_rows::<VersionStateRow>(b)?);
        }
        TableKind::Passages => d.passages.extend(batches_to_rows::<PassageRow>(b)?),
        TableKind::Vectors(space) => {
            let rows = d.vectors.entry(space).or_default();
            for batch in b {
                rows.extend(batch_to_vector_rows(batch)?);
            }
        }
        TableKind::Edges => d.edges.extend(batches_to_rows::<EdgeRow>(b)?),
        TableKind::EdgeState => d.edge_state.extend(batches_to_rows::<EdgeStateRow>(b)?),
        TableKind::Mentions => d.mentions.extend(batches_to_rows::<MentionRow>(b)?),
        TableKind::MentionState => {
            d.mention_state
                .extend(batches_to_rows::<MentionStateRow>(b)?);
        }
        TableKind::Reviews => d.reviews.extend(batches_to_rows::<ReviewRow>(b)?),
        TableKind::AclSets => d.acl_sets.extend(batches_to_rows::<AclSetRow>(b)?),
        TableKind::Erasures => d.erasures.extend(batches_to_rows::<ErasureRow>(b)?),
        TableKind::Withdrawals => d.withdrawals.extend(batches_to_rows::<WithdrawalRow>(b)?),
        TableKind::Changes => {
            return Err(corrupt(format!(
                "segment {segment} lists a change-log file"
            )))
        }
        TableKind::Wal => return Err(corrupt(format!("segment {segment} lists a WAL file"))),
    }
    Ok(())
}
