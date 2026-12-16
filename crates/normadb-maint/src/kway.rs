use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BinaryHeap};
use std::sync::Arc;

use bytes::Bytes;
use normadb_canonical::{
    batch_to_vector_rows, batches_to_rows, AclSetRow, CanonicalFormat, CanonicalRow, EdgeRow,
    EdgeStateRow, ErasureRow, FormatRegistry, MentionRow, MentionStateRow, NodeRow, NodeStateRow,
    ParquetFileMetadata, ParquetFormat, ReviewRow, TableKind, UriAliasRow, VectorRow,
    VersionStateRow, WithdrawalRow, FORMAT_PARQUET,
};
use normadb_store::{CanonicalFileRef, DatabaseStore, FileRef, SegmentEntry};
use normadb_types::{NormaError, Result};
use normadb_write::build::segment::SegmentData;

use crate::fanout::{try_join_ordered, IO_CONCURRENCY};

enum FileLayout {
    Parquet(ParquetFileMetadata),
    Whole(Arc<dyn CanonicalFormat>),
}

struct TableFile {
    bytes: Bytes,
    layout: FileLayout,
}

impl TableFile {
    fn open(bytes: Bytes, format: &str, registry: &FormatRegistry) -> Result<Self> {
        let layout = if format == FORMAT_PARQUET {
            FileLayout::Parquet(ParquetFormat::load_metadata(&bytes)?)
        } else {
            FileLayout::Whole(registry.get(format)?)
        };
        Ok(Self { bytes, layout })
    }

    fn groups(&self) -> usize {
        match &self.layout {
            FileLayout::Parquet(md) => md.num_row_groups(),
            FileLayout::Whole(_) => 1,
        }
    }

    fn rows<R: CanonicalRow>(&self, group: usize) -> Result<Vec<R>> {
        let batches = match &self.layout {
            FileLayout::Parquet(md) => {
                ParquetFormat::new().scan_row_group(&self.bytes, md, group, None)?
            }
            FileLayout::Whole(format) => format.scan(&self.bytes, None, None)?,
        };
        Ok(batches_to_rows::<R>(&batches)?)
    }

    fn vectors(&self, group: usize) -> Result<Vec<VectorRow>> {
        let batches = match &self.layout {
            FileLayout::Parquet(md) => {
                ParquetFormat::new().scan_row_group(&self.bytes, md, group, None)?
            }
            FileLayout::Whole(format) => format.scan(&self.bytes, None, None)?,
        };
        let mut out = Vec::new();
        for b in &batches {
            out.extend(batch_to_vector_rows(b)?);
        }
        Ok(out)
    }
}

trait RowSource<R> {
    fn next_row(&mut self) -> Result<Option<R>>;
}

type Decode<R> = fn(&TableFile, usize) -> Result<Vec<R>>;

struct Cursor<R> {
    file: TableFile,
    decode: Decode<R>,
    next_group: usize,
    buffer: std::vec::IntoIter<R>,
}

impl<R> Cursor<R> {
    fn new(file: TableFile, decode: Decode<R>) -> Self {
        Self {
            file,
            decode,
            next_group: 0,
            buffer: Vec::new().into_iter(),
        }
    }
}

impl<R> RowSource<R> for Cursor<R> {
    fn next_row(&mut self) -> Result<Option<R>> {
        loop {
            if let Some(r) = self.buffer.next() {
                return Ok(Some(r));
            }
            if self.next_group >= self.file.groups() {
                return Ok(None);
            }
            let rows = (self.decode)(&self.file, self.next_group)?;
            self.next_group += 1;
            self.buffer = rows.into_iter();
        }
    }
}

struct Head<K, R> {
    key: K,
    input: usize,
    row: R,
}

impl<K: Ord, R> Ord for Head<K, R> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key
            .cmp(&other.key)
            .then_with(|| self.input.cmp(&other.input))
    }
}

impl<K: Ord, R> PartialOrd for Head<K, R> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<K: Ord, R> PartialEq for Head<K, R> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl<K: Ord, R> Eq for Head<K, R> {}

fn kway_merge<R, K, S>(mut sources: Vec<S>, key: impl Fn(&R) -> K, out: &mut Vec<R>) -> Result<()>
where
    K: Ord,
    S: RowSource<R>,
{
    let mut heap = BinaryHeap::with_capacity(sources.len());
    for (input, source) in sources.iter_mut().enumerate() {
        if let Some(row) = source.next_row()? {
            heap.push(Reverse(Head {
                key: key(&row),
                input,
                row,
            }));
        }
    }
    while let Some(Reverse(Head { input, row, .. })) = heap.pop() {
        out.push(row);
        let Some(source) = sources.get_mut(input) else {
            continue;
        };
        if let Some(next) = source.next_row()? {
            heap.push(Reverse(Head {
                key: key(&next),
                input,
                row: next,
            }));
        }
    }
    Ok(())
}

fn concat<R, S: RowSource<R>>(sources: Vec<S>, out: &mut Vec<R>) -> Result<()> {
    for mut source in sources {
        while let Some(row) = source.next_row()? {
            out.push(row);
        }
    }
    Ok(())
}

fn cursors<R: CanonicalRow>(files: Vec<TableFile>) -> Vec<Cursor<R>> {
    files
        .into_iter()
        .map(|f| Cursor::new(f, TableFile::rows::<R>))
        .collect()
}

fn merge_rows<R: CanonicalRow, K: Ord>(
    files: Vec<TableFile>,
    key: impl Fn(&R) -> K,
    out: &mut Vec<R>,
) -> Result<()> {
    kway_merge(cursors::<R>(files), key, out)
}

fn concat_rows<R: CanonicalRow>(files: Vec<TableFile>, out: &mut Vec<R>) -> Result<()> {
    concat(cursors::<R>(files), out)
}

fn concat_vectors(files: Vec<TableFile>, out: &mut Vec<VectorRow>) -> Result<()> {
    let sources: Vec<Cursor<VectorRow>> = files
        .into_iter()
        .map(|f| Cursor::new(f, TableFile::vectors))
        .collect();
    concat(sources, out)
}

#[cold]
#[inline(never)]
fn change_log_listed(segment: normadb_types::SegmentId) -> NormaError {
    NormaError::corrupt(format!("segment {segment} lists a change-log file"))
}

async fn open_files(
    store: &DatabaseStore,
    registry: &FormatRegistry,
    files: &[&CanonicalFileRef],
) -> Result<Vec<TableFile>> {
    let reads: Vec<_> = files
        .iter()
        .map(|f| async move {
            let file = FileRef::new(f.path.clone(), f.size, f.sha256);
            let bytes = store.read_file(&file).await?;
            TableFile::open(bytes, &f.format, registry)
        })
        .collect();
    try_join_ordered(reads, IO_CONCURRENCY).await
}

fn append_table(d: &mut SegmentData, table: TableKind, files: Vec<TableFile>) -> Result<()> {
    match table {
        TableKind::Nodes => merge_rows(files, |r: &NodeRow| r.node_id, &mut d.nodes),
        TableKind::UriAliases => {
            merge_rows(files, |r: &UriAliasRow| r.uri.clone(), &mut d.uri_aliases)
        }
        TableKind::NodeState => merge_rows(
            files,
            |r: &NodeStateRow| (r.node_id, r.tx),
            &mut d.node_state,
        ),
        TableKind::Versions => concat_rows(files, &mut d.versions),
        TableKind::TextBlocks => concat_rows(files, &mut d.text_blocks),
        TableKind::VersionState => merge_rows(
            files,
            |r: &VersionStateRow| (r.version_id, r.tx),
            &mut d.version_state,
        ),
        TableKind::Passages => concat_rows(files, &mut d.passages),
        TableKind::Vectors(space) => concat_vectors(files, d.vectors.entry(space).or_default()),
        TableKind::Edges => merge_rows(files, |r: &EdgeRow| r.edge_id, &mut d.edges),
        TableKind::EdgeState => merge_rows(
            files,
            |r: &EdgeStateRow| (r.edge_id, r.tx),
            &mut d.edge_state,
        ),
        TableKind::Mentions => merge_rows(files, |r: &MentionRow| r.mention_id, &mut d.mentions),
        TableKind::MentionState => merge_rows(
            files,
            |r: &MentionStateRow| (r.mention_id, r.tx),
            &mut d.mention_state,
        ),
        TableKind::Reviews => merge_rows(files, |r: &ReviewRow| r.review_id, &mut d.reviews),
        TableKind::AclSets => merge_rows(files, |r: &AclSetRow| r.acl_set_id, &mut d.acl_sets),
        TableKind::Erasures => merge_rows(
            files,
            |r: &ErasureRow| (r.target_type.clone(), r.target_id, r.tx),
            &mut d.erasures,
        ),
        TableKind::Withdrawals => merge_rows(
            files,
            |r: &WithdrawalRow| (r.batch_id.clone(), r.tx),
            &mut d.withdrawals,
        ),
        TableKind::Changes => Err(NormaError::corrupt(
            "compaction input lists a change-log file",
        )),
        TableKind::Wal => Err(NormaError::corrupt("compaction input lists a WAL file")),
    }
}

pub(crate) async fn load_inputs_streamed(
    store: &DatabaseStore,
    inputs: &[SegmentEntry],
) -> Result<SegmentData> {
    let mut by_table: BTreeMap<&str, Vec<&CanonicalFileRef>> = BTreeMap::new();
    for entry in inputs {
        for f in &entry.canonical {
            if TableKind::parse(&f.table)? == TableKind::Changes {
                return Err(change_log_listed(entry.id));
            }
            by_table.entry(f.table.as_str()).or_default().push(f);
        }
    }
    let registry = FormatRegistry::default();
    let mut d = SegmentData::default();
    for (name, files) in by_table {
        let table = TableKind::parse(name)?;
        let opened = open_files(store, &registry, &files).await?;
        append_table(&mut d, table, opened)?;
    }
    Ok(d)
}

#[cfg(test)]
mod tests {
    use normadb_canonical::{rows_to_batch, FileWriteMeta};
    use normadb_types::{DbId, SegmentId, Tx};

    use super::*;

    struct VecSource<R>(std::vec::IntoIter<R>);

    impl<R> RowSource<R> for VecSource<R> {
        fn next_row(&mut self) -> Result<Option<R>> {
            Ok(self.0.next())
        }
    }

    fn tx(n: u64) -> Tx {
        Tx::new(n).unwrap()
    }

    fn withdrawal(batch: &str, t: u64, tag: &str) -> WithdrawalRow {
        WithdrawalRow {
            batch_id: batch.to_owned(),
            tx: tx(t),
            principal: tag.to_owned(),
            reason: String::new(),
            purge: false,
        }
    }

    fn key(r: &WithdrawalRow) -> (String, Tx) {
        (r.batch_id.clone(), r.tx)
    }

    fn inputs() -> Vec<Vec<WithdrawalRow>> {
        let mut out = Vec::new();
        for i in 0..5u64 {
            let mut rows: Vec<WithdrawalRow> = (0..(7 * i + 3))
                .map(|j| {
                    withdrawal(
                        &format!("b{:02}", (j * (i + 2)) % 11),
                        (j % 4) + 1,
                        &format!("{i}.{j}"),
                    )
                })
                .collect();
            rows.sort_by_key(key);
            out.push(rows);
        }
        out.push(Vec::new());
        out
    }

    fn expected(inputs: &[Vec<WithdrawalRow>]) -> Vec<WithdrawalRow> {
        let mut all: Vec<WithdrawalRow> = inputs.iter().flatten().cloned().collect();
        all.sort_by_key(key);
        all
    }

    fn parquet_file(rows: &[WithdrawalRow], group_rows: usize) -> TableFile {
        let format = ParquetFormat::new()
            .with_max_row_group_rows(group_rows)
            .unwrap();
        let meta = FileWriteMeta::segment(
            TableKind::Withdrawals,
            SegmentId::new(1).unwrap(),
            DbId::parse("6f1c2d3e-4f50-4a6b-8c7d-9e0f1a2b3c4d").unwrap(),
        );
        let bytes = format
            .write_table(
                &meta,
                WithdrawalRow::schema(),
                &[rows_to_batch(rows).unwrap()],
            )
            .unwrap();
        TableFile::open(bytes, FORMAT_PARQUET, &FormatRegistry::default()).unwrap()
    }

    #[test]
    fn kway_merge_equals_concatenation_then_stable_sort() {
        let inputs = inputs();
        let sources: Vec<VecSource<WithdrawalRow>> = inputs
            .iter()
            .map(|v| VecSource(v.clone().into_iter()))
            .collect();
        let mut out = Vec::new();
        kway_merge(sources, key, &mut out).unwrap();
        assert_eq!(out, expected(&inputs));
    }

    #[test]
    fn kway_merge_reads_parquet_one_row_group_at_a_time() {
        let inputs = inputs();
        for group_rows in [1, 2, 5, 1024] {
            let files: Vec<TableFile> = inputs
                .iter()
                .filter(|v| !v.is_empty())
                .map(|v| parquet_file(v, group_rows))
                .collect();
            if group_rows == 1 {
                assert!(files.iter().any(|f| f.groups() > 1));
            }
            let mut out = Vec::new();
            merge_rows(files, key, &mut out).unwrap();
            assert_eq!(out, expected(&inputs), "row groups of {group_rows}");
        }
    }

    #[test]
    fn concatenation_keeps_manifest_order() {
        let inputs = inputs();
        let files: Vec<TableFile> = inputs
            .iter()
            .filter(|v| !v.is_empty())
            .map(|v| parquet_file(v, 2))
            .collect();
        let mut out: Vec<WithdrawalRow> = Vec::new();
        concat_rows(files, &mut out).unwrap();
        let all: Vec<WithdrawalRow> = inputs.iter().flatten().cloned().collect();
        assert_eq!(out, all);
    }
}
