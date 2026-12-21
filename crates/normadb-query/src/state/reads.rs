use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::array::UInt64Array;
use arrow::compute::take_record_batch;
use futures::{StreamExt, TryStreamExt};
use normadb_canonical::{
    batch_to_rows, batches_to_rows, extract_span_from_blocks, CanonicalRow, ErasureRow,
    FormatRegistry, NodeRow, ParquetFileMetadata, ParquetFormat, ReviewRow, ScanPredicate,
    TextBlockRow, UriAliasRow, FORMAT_PARQUET, MAX_TEXT_BLOCK_BYTES,
};
use normadb_pack::model::Direction;
use normadb_sidecar::FetchedRanges;
use normadb_store::{CachedByteRangeReader, DatabaseStore, FileRef};
use normadb_types::{EdgeOrd, NodeId, NormaError, Result, TargetType, VersionOrd};
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::OnceCell;

use super::commit::{LoadedCommit, NodeAliases, NodeAttrs};
use super::load::{
    memory_batch, scan_table, FetchLimit, EDGE_HEAD_CHUNK, SEGMENT_LOAD_CONCURRENCY,
};
use super::segment::{CachedNodeGroup, EdgeHead, LoadedSegment, NodeTable, StoredNodeTable};
use crate::util::off_worker;

#[cfg(test)]
use normadb_canonical::ByteRangeReader;

/// A span of a version's text to read: the version at `vord` in segment
/// `seg`, whose text is `text_len` bytes long, from `byte_start` for
/// `byte_len` bytes.
#[derive(Clone, Copy, Debug)]
pub struct SpanRead {
    /// The segment index.
    pub seg: usize,
    /// The version's ordinal in the segment.
    pub vord: VersionOrd,
    /// The length of the version's text.
    pub text_len: u32,
    /// The first byte of the span.
    pub byte_start: u32,
    /// The span's length in bytes.
    pub byte_len: u32,
}

/// A synchronous reader of a canonical file for the blocking pool. Inside a
/// current-thread runtime, which cannot block on a fetch, the whole file is
/// read first.
pub(super) async fn canonical_reader(
    store: &DatabaseStore,
    file: &FileRef,
) -> Result<CachedByteRangeReader> {
    let reader = store.reader(file.clone());
    if Handle::try_current().is_ok_and(|h| h.runtime_flavor() == RuntimeFlavor::CurrentThread) {
        return reader.prefetch().await;
    }
    Ok(reader)
}

/// The footer and page index of the file `reader` serves, parsed on the
/// blocking pool the first time `cell` is asked.
async fn load_footer(
    cell: &OnceCell<ParquetFileMetadata>,
    reader: &CachedByteRangeReader,
) -> Result<ParquetFileMetadata> {
    let metadata = cell
        .get_or_try_init(|| {
            let reader = reader.clone();
            off_worker("parquet footer read", move || {
                Ok(ParquetFormat::load_metadata(&reader)?)
            })
        })
        .await?;
    Ok(metadata.clone())
}

fn pick_nodes_from_group(
    group: &CachedNodeGroup,
    wanted: &BTreeSet<NodeId>,
    out: &mut BTreeMap<NodeId, NodeRow>,
) {
    if group.sorted {
        for &id in wanted {
            if out.contains_key(&id) {
                continue;
            }
            let pos = group.rows.partition_point(|r| r.node_id < id);
            if let Some(row) = group.rows.get(pos).filter(|r| r.node_id == id) {
                out.insert(id, row.clone());
            }
        }
    } else {
        for row in group.rows.iter() {
            if wanted.contains(&row.node_id) {
                out.entry(row.node_id).or_insert_with(|| row.clone());
            }
        }
    }
}

async fn read_node_rows_cached(
    format: &str,
    store: &DatabaseStore,
    file: &FileRef,
    table: &Arc<StoredNodeTable>,
    footer: &OnceCell<ParquetFileMetadata>,
    wanted: &BTreeSet<NodeId>,
) -> Result<BTreeMap<NodeId, NodeRow>> {
    let (Some(lo), Some(hi)) = (wanted.first(), wanted.last()) else {
        return Ok(BTreeMap::new());
    };
    let predicate = ScanPredicate::new().range("node_id", Some(lo.get()), Some(hi.get()))?;
    if format != FORMAT_PARQUET {
        let rows: Vec<NodeRow> = scan_rows_where(store, file, format, &predicate).await?;
        return Ok(pick_nodes(rows, wanted));
    }

    if let Some(metadata) = footer.get() {
        let groups = ParquetFormat::matching_row_groups(metadata, Some(&predicate))?;
        if groups.is_empty() {
            return Ok(BTreeMap::new());
        }
        let mut cached = Vec::with_capacity(groups.len());
        let mut all_hit = true;
        for &rg in &groups {
            if let Some(group) = table.get_group(rg) {
                cached.push(group);
            } else {
                all_hit = false;
                break;
            }
        }
        if all_hit {
            let mut out = BTreeMap::new();
            for group in &cached {
                pick_nodes_from_group(group, wanted, &mut out);
            }
            return Ok(out);
        }
    }

    let reader = canonical_reader(store, file).await?;
    let metadata = load_footer(footer, &reader).await?;
    let groups = ParquetFormat::matching_row_groups(&metadata, Some(&predicate))?;
    if groups.is_empty() {
        return Ok(BTreeMap::new());
    }
    let table = Arc::clone(table);
    let wanted = wanted.clone();
    off_worker("node row read", move || {
        let fmt = ParquetFormat::new();
        let mut out = BTreeMap::new();
        for rg in groups {
            let group = match table.get_group(rg) {
                Some(g) => g,
                None => {
                    let batches = fmt.scan_row_group(&reader, &metadata, rg, None)?;
                    let rows: Vec<NodeRow> = batches_to_rows(&batches)?;
                    table.insert_group(rg, rows)
                }
            };
            pick_nodes_from_group(&group, &wanted, &mut out);
        }
        Ok(out)
    })
    .await
}

#[cfg(test)]
pub(super) async fn read_node_rows(
    format: &str,
    reader: &dyn ByteRangeReader,
    footer: &OnceCell<ParquetFileMetadata>,
    wanted: &BTreeSet<NodeId>,
) -> Result<BTreeMap<NodeId, NodeRow>> {
    let (Some(lo), Some(hi)) = (wanted.first(), wanted.last()) else {
        return Ok(BTreeMap::new());
    };
    let predicate = ScanPredicate::new().range("node_id", Some(lo.get()), Some(hi.get()))?;
    let batches = if format == FORMAT_PARQUET {
        let metadata = footer
            .get_or_try_init(|| async { ParquetFormat::load_metadata(reader) })
            .await?;
        ParquetFormat::new().scan_with_metadata(reader, metadata, None, Some(&predicate))?
    } else {
        FormatRegistry::default()
            .get(format)?
            .scan(reader, None, Some(&predicate))?
    };
    Ok(pick_nodes(batches_to_rows(&batches)?, wanted))
}

pub(super) fn pick_nodes(
    rows: Vec<NodeRow>,
    wanted: &BTreeSet<NodeId>,
) -> BTreeMap<NodeId, NodeRow> {
    let mut out = BTreeMap::new();
    for r in rows {
        if wanted.contains(&r.node_id) {
            out.entry(r.node_id).or_insert(r);
        }
    }
    out
}

pub(super) fn memory_nodes(
    rows: &[NodeRow],
    wanted: &BTreeSet<NodeId>,
) -> BTreeMap<NodeId, NodeRow> {
    wanted
        .iter()
        .filter_map(|&id| {
            let p = rows.binary_search_by_key(&id, |r| r.node_id).ok()?;
            rows.get(p).map(|r| (id, r.clone()))
        })
        .collect()
}

fn push_review(
    r: &ReviewRow,
    target: TargetType,
    wanted: &BTreeSet<u64>,
    out: &mut BTreeMap<u64, Vec<ReviewRow>>,
) {
    if r.target_type == target.as_str() && wanted.contains(&r.target_id) {
        out.entry(r.target_id).or_default().push(r.clone());
    }
}

async fn scan_rows_where<R: CanonicalRow + Send + 'static>(
    store: &DatabaseStore,
    file: &FileRef,
    format: &str,
    predicate: &ScanPredicate,
) -> Result<Vec<R>> {
    let reader = canonical_reader(store, file).await?;
    let (format, predicate) = (format.to_owned(), predicate.clone());
    off_worker("canonical scan", move || {
        let batches =
            FormatRegistry::default()
                .get(&format)?
                .scan(&reader, None, Some(&predicate))?;
        Ok(batches_to_rows(&batches)?)
    })
    .await
}

impl LoadedCommit {
    /// The erased nodes of the commit (W9): `true` when the whole node is
    /// erased (its URI reads `urn:normadb:erased:<id>` and its aliases stop
    /// resolving), `false` when only its attributes are. Read once from the
    /// `erasures` rows of every segment.
    ///
    /// # Errors
    ///
    /// Fails when an `erasures` table cannot be read.
    pub async fn erased_nodes(&self) -> Result<&BTreeMap<NodeId, bool>> {
        let m = self
            .erased_nodes
            .get_or_try_init(|| async {
                let mut scans = Vec::with_capacity(self.segments.len());
                for s in &self.segments {
                    let store = &self.store;
                    scans.push(async move { scan_table::<ErasureRow>(store, s, "erasures").await });
                }
                let tables: Vec<Vec<ErasureRow>> = futures::stream::iter(scans)
                    .buffered(SEGMENT_LOAD_CONCURRENCY)
                    .try_collect()
                    .await?;
                let mut out: BTreeMap<NodeId, bool> = BTreeMap::new();
                for e in tables.into_iter().flatten() {
                    let whole = e.target_type == TargetType::Node.as_str();
                    if !whole && e.target_type != TargetType::NodeAttrs.as_str() {
                        continue;
                    }
                    if let Some(n) = u32::try_from(e.target_id).ok().and_then(NodeId::new) {
                        let slot = out.entry(n).or_insert(false);
                        *slot |= whole;
                    }
                }
                Ok::<_, NormaError>(Arc::new(out))
            })
            .await?;
        Ok(m)
    }

    /// The URI aliases of every node that is not erased as a whole (an
    /// erased node's aliases stop resolving), sorted. Read once from the
    /// `uri_aliases` rows of every segment.
    ///
    /// # Errors
    ///
    /// Fails when a `uri_aliases` or `erasures` table cannot be read.
    pub(crate) async fn node_aliases(&self) -> Result<&NodeAliases> {
        let m = self
            .node_aliases
            .get_or_try_init(|| async {
                let mut scans = Vec::with_capacity(self.segments.len());
                for s in &self.segments {
                    let store = &self.store;
                    scans.push(
                        async move { scan_table::<UriAliasRow>(store, s, "uri_aliases").await },
                    );
                }
                let tables: Vec<Vec<UriAliasRow>> = futures::stream::iter(scans)
                    .buffered(SEGMENT_LOAD_CONCURRENCY)
                    .try_collect()
                    .await?;
                let erased = self.erased_nodes().await?;
                let mut out = NodeAliases::new();
                for a in tables.into_iter().flatten() {
                    if erased.get(&a.node_id) != Some(&true) {
                        out.entry(a.node_id).or_default().push(a.uri);
                    }
                }
                for uris in out.values_mut() {
                    uris.sort_unstable();
                    uris.dedup();
                }
                Ok::<_, NormaError>(Arc::new(out))
            })
            .await?;
        Ok(m)
    }

    /// The reviews of the `wanted` items of `target` (versions or edges), by
    /// item ID, read only from the row groups whose `target_id` statistics
    /// may hold them.
    ///
    /// # Errors
    ///
    /// Fails when a `reviews` table cannot be read.
    pub(crate) async fn reviews(
        &self,
        target: TargetType,
        wanted: &BTreeSet<u64>,
    ) -> Result<BTreeMap<u64, Vec<ReviewRow>>> {
        let Some((&lo, &hi)) = wanted.first().zip(wanted.last()) else {
            return Ok(BTreeMap::new());
        };
        let predicate = ScanPredicate::new().range("target_id", Some(lo), Some(hi))?;
        let mut out: BTreeMap<u64, Vec<ReviewRow>> = BTreeMap::new();
        let mut reads = Vec::new();
        for s in &self.segments {
            if let Some(data) = &s.memory {
                for r in &data.reviews {
                    push_review(r, target, wanted, &mut out);
                }
                continue;
            }
            let Some((file, format)) = s.canonical_file("reviews") else {
                continue;
            };
            let store = &self.store;
            let predicate = predicate.clone();
            reads.push(async move {
                scan_rows_where::<ReviewRow>(store, &file, &format, &predicate).await
            });
        }
        let tables: Vec<Vec<ReviewRow>> = futures::stream::iter(reads)
            .buffered(SEGMENT_LOAD_CONCURRENCY)
            .try_collect()
            .await?;
        for r in tables.into_iter().flatten() {
            push_review(&r, target, wanted, &mut out);
        }
        for rows in out.values_mut() {
            rows.sort_by_key(|r| r.review_id);
        }
        Ok(out)
    }

    /// The attributes of `wanted` nodes, read in one batched node lookup per
    /// segment; empty when any node or node-attributes erasure covers it.
    ///
    /// # Errors
    ///
    /// Fails when a `nodes` or `erasures` table cannot be read.
    pub(crate) async fn node_attrs_batch(
        &self,
        wanted: &BTreeSet<NodeId>,
    ) -> Result<BTreeMap<NodeId, NodeAttrs>> {
        if wanted.is_empty() {
            return Ok(BTreeMap::new());
        }
        let mut out = BTreeMap::new();
        for (i, s) in self.segments.iter().enumerate() {
            let ids: Vec<NodeId> = wanted
                .iter()
                .copied()
                .filter(|n| !out.contains_key(n) && s.may_hold_node_row(*n))
                .collect();
            if ids.is_empty() {
                continue;
            }
            for (id, row) in self.read_nodes(i, &ids).await? {
                out.entry(id).or_insert(row.attrs);
            }
            if out.len() == wanted.len() {
                break;
            }
        }
        if !out.is_empty() {
            let erased = self.erased_nodes().await?;
            for (id, attrs) in &mut out {
                if erased.contains_key(id) {
                    attrs.clear();
                }
            }
        }
        Ok(out)
    }

    /// The edges `graph.out` indexes in each segment with the state they
    /// are indexed at, sorted by `edge_id`, tombstones included. Built on
    /// first use per segment from its `graph.out` entries and `eid` column,
    /// and kept with the segment.
    ///
    /// # Errors
    ///
    /// Fails when a sidecar cannot be read or holds an unknown `EdgeOrd`.
    pub(crate) async fn edge_heads(&self) -> Result<Vec<&[EdgeHead]>> {
        let mut loads = Vec::with_capacity(self.segments.len());
        for si in 0..self.segments.len() {
            loads.push(async move {
                let s = self.segment(si)?;
                let heads = s
                    .heavy
                    .edge_heads
                    .get_or_try_init(|| self.build_edge_heads(si))
                    .await?;
                Ok::<_, NormaError>(&**heads)
            });
        }
        futures::stream::iter(loads)
            .buffered(SEGMENT_LOAD_CONCURRENCY)
            .try_collect()
            .await
    }

    async fn build_edge_heads(&self, si: usize) -> Result<Box<[EdgeHead]>> {
        let g = self.graph(si, Direction::Out).await?;
        let s = self.segment(si)?;
        let limit = FetchLimit::default();
        let ords = (0..s.rows.edge_count())
            .filter_map(|o| u32::try_from(o).ok())
            .map(EdgeOrd::new);
        let pages = self
            .eid_pages(si, &s.rows.edge_id_pages(ords), &limit)
            .await?;
        let n = g.entry_count();
        let mut heads = Vec::with_capacity(n);
        let mut owners = g.node_slices().peekable();
        let mut start = 0;
        while start < n {
            let end = start.saturating_add(EDGE_HEAD_CHUNK).min(n);
            let fetched = match g.entries_fetch_range(start..end)? {
                None => FetchedRanges::new(),
                Some(r) => self.fetch_ranges(si, "graph.out", vec![r], &limit).await?,
            };
            for (pos, e) in (start..end).zip(g.entries(start..end, &fetched)?) {
                let id = s.rows.edge_id(e.edge_ord(), &pages)?.ok_or_else(|| {
                    NormaError::corrupt(format!("graph entry with unknown EdgeOrd {}", e.edge_ord))
                })?;
                while owners.next_if(|(_, r)| r.end <= pos).is_some() {}
                let owner = owners
                    .peek()
                    .filter(|(_, r)| r.contains(&pos))
                    .map(|&(node, _)| node)
                    .ok_or_else(|| {
                        NormaError::corrupt(format!("graph entry {pos} has no source node"))
                    })?;
                heads.push(EdgeHead::of_entry(id, &e, owner, Direction::Out));
            }
            start = end;
        }
        heads.sort_unstable_by_key(|h| h.id);
        Ok(heads.into_boxed_slice())
    }

    /// Reads the rows at `positions` of `table` in segment `seg`, in the
    /// order requested (duplicates allowed).
    ///
    /// A row of a stored table is served from the commit's [`RowCache`]
    /// when it holds it; the others are read with one `take` of only the
    /// pages that hold them and only the columns `R` decodes, through the
    /// footer parsed once per segment, and decoded on the blocking pool.
    ///
    /// [`RowCache`]: crate::state::RowCache
    ///
    /// # Errors
    ///
    /// `corrupt` when the segment has no such table or returns another
    /// number of rows; store and format errors otherwise.
    pub async fn take_rows<R: CanonicalRow + Send + Sync + 'static>(
        &self,
        seg: usize,
        table: &str,
        positions: &[u64],
    ) -> Result<Vec<Arc<R>>> {
        if positions.is_empty() {
            return Ok(Vec::new());
        }
        let segment = self.segment(seg)?;
        if let Some(data) = &segment.memory {
            let batch = memory_batch(data, table)?.ok_or_else(|| {
                NormaError::corrupt(format!("in-memory segment has no {table} rows"))
            })?;
            let n = batch.num_rows() as u64;
            if positions.iter().any(|&p| p >= n) {
                return Err(NormaError::corrupt(format!(
                    "{table}: row position past the {n} rows of an in-memory segment"
                )));
            }
            let idx = UInt64Array::from(positions.to_vec());
            let taken = take_record_batch(&batch, &idx)
                .map_err(|e| NormaError::corrupt(format!("{table}: {e}")))?;
            let rows: Vec<R> = batch_to_rows(&taken)?;
            return Ok(rows.into_iter().map(Arc::new).collect());
        }
        let (file, format) = segment.canonical_file(table).ok_or_else(|| {
            NormaError::corrupt(format!(
                "segment {} has no {table} file but rows were requested",
                segment.entry.id
            ))
        })?;
        if format != FORMAT_PARQUET {
            return Err(NormaError::corrupt(format!(
                "{table}: no point reads for canonical format {format:?}"
            )));
        }
        let cached = self.row_cache.get::<R>(file.sha256, positions);
        let mut missing: Vec<u64> = positions
            .iter()
            .zip(&cached)
            .filter(|(_, c)| c.is_none())
            .map(|(&p, _)| p)
            .collect();
        missing.sort_unstable();
        missing.dedup();
        let mut read: BTreeMap<u64, Arc<R>> = BTreeMap::new();
        if !missing.is_empty() {
            let rows = read_rows::<R>(&self.store, segment, table, &file, missing.clone()).await?;
            if rows.len() != missing.len() {
                return Err(NormaError::corrupt(format!(
                    "{table}: asked for {} rows, read {}",
                    missing.len(),
                    rows.len()
                )));
            }
            self.row_cache.insert(
                file.sha256,
                missing
                    .iter()
                    .zip(&rows)
                    .map(|(&p, (row, bytes))| (p, Arc::clone(row), *bytes)),
            );
            read = missing
                .into_iter()
                .zip(rows.into_iter().map(|(r, _)| r))
                .collect();
        }
        positions
            .iter()
            .zip(cached)
            .map(|(p, c)| {
                c.or_else(|| read.get(p).cloned())
                    .ok_or_else(|| NormaError::corrupt(format!("{table}: row {p} was not read")))
            })
            .collect()
    }

    /// The `nodes` rows of `ids` in segment `seg`, by node; duplicate IDs
    /// are read once and IDs the segment does not hold are absent.
    ///
    /// A stored table is never loaded whole: its footer is parsed once per
    /// segment, and each call reads through the verified cache only the row
    /// groups and pages whose `node_id` statistics may hold an ID between
    /// the least and the greatest of `ids`.
    ///
    /// # Errors
    ///
    /// Fails when `seg` is out of range or the `nodes` table cannot be
    /// read.
    pub async fn read_nodes(
        &self,
        seg: usize,
        ids: &[NodeId],
    ) -> Result<BTreeMap<NodeId, NodeRow>> {
        let segment = self.segment(seg)?;
        let wanted: BTreeSet<NodeId> = ids.iter().copied().collect();
        if wanted.is_empty() {
            return Ok(BTreeMap::new());
        }
        let table = match &segment.nodes {
            NodeTable::Memory(rows) => return Ok(memory_nodes(rows, &wanted)),
            NodeTable::Stored(table) => table,
        };
        let Some((file, format)) = segment.canonical_file("nodes") else {
            return Ok(BTreeMap::new());
        };
        let footer = segment.heavy.footer("nodes");
        read_node_rows_cached(&format, &self.store, &file, table, &footer, &wanted).await
    }

    /// The exact text `[byte_start, byte_start + byte_len)` of the version
    /// at `vord` in segment `seg`, whose text is `text_len` bytes long.
    ///
    /// # Errors
    ///
    /// As [`LoadedCommit::read_spans`].
    pub async fn read_span(
        &self,
        seg: usize,
        vord: VersionOrd,
        text_len: u32,
        byte_start: u32,
        byte_len: u32,
    ) -> Result<String> {
        let span = SpanRead {
            seg,
            vord,
            text_len,
            byte_start,
            byte_len,
        };
        self.read_spans(&[span])
            .await?
            .pop()
            .ok_or_else(|| NormaError::corrupt("span read returned no text"))
    }

    /// The exact texts of `spans`, in order, read with one `take` of text
    /// blocks per segment.
    ///
    /// Only the one or two text blocks that cover each span are read
    /// (spec 02 §8): blocks hold at most 65,536 bytes and every block but
    /// the last at least 65,533, so the covering blocks are found from the
    /// byte offsets alone.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a span outside its text; `corrupt` when a
    /// segment has no such version or blocks; store errors otherwise.
    pub async fn read_spans(&self, spans: &[SpanRead]) -> Result<Vec<String>> {
        let mut blocks: Vec<std::ops::Range<usize>> = Vec::with_capacity(spans.len());
        let mut by_seg: BTreeMap<usize, Vec<u64>> = BTreeMap::new();
        for span in spans {
            let positions = self.span_blocks(span)?;
            let list = by_seg.entry(span.seg).or_default();
            let start = list.len();
            list.extend(positions);
            blocks.push(start..list.len());
        }
        let reads = by_seg.into_iter().map(|(seg, positions)| async move {
            let rows: Vec<Arc<TextBlockRow>> =
                self.take_rows(seg, "text_blocks", &positions).await?;
            Ok::<_, NormaError>((seg, rows))
        });
        let rows: BTreeMap<usize, Vec<Arc<TextBlockRow>>> = futures::future::try_join_all(reads)
            .await?
            .into_iter()
            .collect();
        spans
            .iter()
            .zip(blocks)
            .map(|(span, range)| {
                let end = span.byte_start.saturating_add(span.byte_len);
                let covering: Vec<&TextBlockRow> = rows
                    .get(&span.seg)
                    .and_then(|r| r.get(range))
                    .unwrap_or_default()
                    .iter()
                    .map(|b| &**b)
                    .filter(|b| {
                        let b_end = u64::from(b.byte_offset) + b.text.len() as u64;
                        b_end > u64::from(span.byte_start)
                            && u64::from(b.byte_offset) < u64::from(end)
                    })
                    .collect();
                Ok(extract_span_from_blocks(
                    &covering,
                    span.byte_start,
                    span.byte_len,
                )?)
            })
            .collect()
    }

    /// The `text_blocks` positions covering `span`; none for an empty span.
    fn span_blocks(&self, span: &SpanRead) -> Result<Vec<u64>> {
        if span.byte_len == 0 {
            return Ok(Vec::new());
        }
        let end = span
            .byte_start
            .checked_add(span.byte_len)
            .filter(|&e| e <= span.text_len)
            .ok_or_else(|| NormaError::invalid_request("span lies outside the text"))?;
        let segment = self.segment(span.seg)?;
        let blocks = segment.rows.block_range(span.vord);
        let count = blocks.end.saturating_sub(blocks.start);
        if count == 0 {
            return Err(NormaError::corrupt("version has text but no blocks"));
        }
        let max = u32::try_from(MAX_TEXT_BLOCK_BYTES).unwrap_or(u32::MAX);
        let min = max.saturating_sub(3).max(1);
        let lo = (span.byte_start / max).min(count - 1);
        let hi = ((end - 1) / min).min(count - 1);
        Ok((lo..=hi).map(|i| u64::from(blocks.start + i)).collect())
    }

    /// The first bytes of a version's text, at most `max_bytes` and cut on a
    /// character boundary, and whether the text was cut.
    ///
    /// # Errors
    ///
    /// `corrupt` when the text blocks do not cover the requested prefix; a
    /// storage error when they cannot be read.
    pub async fn read_prefix(
        &self,
        seg: usize,
        vord: VersionOrd,
        text_len: u32,
        max_bytes: u32,
    ) -> Result<(String, bool)> {
        let want = max_bytes.min(text_len);
        if want == 0 {
            return Ok((String::new(), text_len > 0));
        }
        let segment = self.segment(seg)?;
        let blocks = segment.rows.block_range(vord);
        let count = blocks.end.saturating_sub(blocks.start);
        if count == 0 {
            return Err(NormaError::corrupt("version has text but no blocks"));
        }
        let max = u32::try_from(MAX_TEXT_BLOCK_BYTES).unwrap_or(u32::MAX);
        let min = max.saturating_sub(3).max(1);
        let hi = ((want - 1) / min).min(count - 1);
        let positions: Vec<u64> = (0..=hi).map(|i| u64::from(blocks.start + i)).collect();
        let rows: Vec<Arc<TextBlockRow>> = self.take_rows(seg, "text_blocks", &positions).await?;
        let want = want as usize;
        let mut out = String::with_capacity(want.saturating_add(4));
        for b in &rows {
            if out.len() >= want {
                break;
            }
            if b.byte_offset as usize != out.len() {
                return Err(NormaError::corrupt("text blocks are not contiguous"));
            }
            out.push_str(&b.text);
        }
        if out.len() < want {
            return Err(NormaError::corrupt("text blocks do not cover the text"));
        }
        crate::util::cut_to_char_boundary(&mut out, want);
        let truncated = out.len() < text_len as usize;
        Ok((out, truncated))
    }
}

/// Reads the rows at sorted, distinct `positions` of a stored Parquet
/// `table`, projected on the columns `R` decodes, each with an estimate of
/// its decoded bytes.
async fn read_rows<R: CanonicalRow + Send + Sync + 'static>(
    store: &DatabaseStore,
    segment: &LoadedSegment,
    table: &str,
    file: &FileRef,
    positions: Vec<u64>,
) -> Result<Vec<(Arc<R>, u64)>> {
    let reader = canonical_reader(store, file).await?;
    let metadata = load_footer(&segment.heavy.footer(table), &reader).await?;
    off_worker("canonical point read", move || {
        let schema = R::schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        let projection = metadata.columns(&names);
        let batches = ParquetFormat::new().take_with_metadata(
            &reader,
            &metadata,
            &positions,
            Some(&projection),
        )?;
        let mut out = Vec::with_capacity(positions.len());
        for batch in &batches {
            let rows: Vec<R> = batch_to_rows(batch)?;
            let shared = batch.get_array_memory_size() / rows.len().max(1);
            let bytes = (shared + std::mem::size_of::<R>()) as u64;
            out.extend(rows.into_iter().map(|r| (Arc::new(r), bytes)));
        }
        Ok(out)
    })
    .await
}
