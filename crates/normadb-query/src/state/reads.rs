use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::array::UInt64Array;
use arrow::compute::take_record_batch;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use normadb_canonical::{
    batch_to_rows, batches_to_rows, extract_span_from_blocks, ByteRangeReader, CanonicalRow,
    ErasureRow, FormatRegistry, NodeRow, ParquetFormat, ReviewRow, ScanPredicate, TextBlockRow,
    FORMAT_PARQUET, MAX_TEXT_BLOCK_BYTES,
};
use normadb_pack::model::Direction;
use normadb_sidecar::FetchedRanges;
use normadb_store::{DatabaseStore, FileRef};
use normadb_types::{EdgeOrd, NodeId, NormaError, Result, TargetType, VersionId, VersionOrd};
use tokio::runtime::{Handle, RuntimeFlavor};

use super::commit::{LoadedCommit, NodeAttrs};
use super::load::{
    memory_batch, scan_table, FetchLimit, EDGE_HEAD_CHUNK, SEGMENT_LOAD_CONCURRENCY,
};
use super::segment::{CachedNodeGroup, EdgeHead, NodeTable, StoredNodeTable};

#[cfg(test)]
use normadb_canonical::ParquetFileMetadata;
#[cfg(test)]
use tokio::sync::OnceCell;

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
    table: &StoredNodeTable,
    wanted: &BTreeSet<NodeId>,
) -> Result<BTreeMap<NodeId, NodeRow>> {
    let (Some(lo), Some(hi)) = (wanted.first(), wanted.last()) else {
        return Ok(BTreeMap::new());
    };
    let predicate = ScanPredicate::new().range("node_id", Some(lo.get()), Some(hi.get()))?;
    if format != FORMAT_PARQUET {
        let current_thread =
            Handle::try_current().is_ok_and(|h| h.runtime_flavor() == RuntimeFlavor::CurrentThread);
        let batches = if current_thread {
            let bytes: Bytes = store.read_file(file).await?;
            FormatRegistry::default()
                .get(format)?
                .scan(&bytes, None, Some(&predicate))?
        } else {
            let reader = store.reader(file.clone());
            FormatRegistry::default()
                .get(format)?
                .scan(&reader, None, Some(&predicate))?
        };
        return Ok(pick_nodes(batches_to_rows(&batches)?, wanted));
    }

    if let Some(metadata) = table.footer.get() {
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

    let current_thread =
        Handle::try_current().is_ok_and(|h| h.runtime_flavor() == RuntimeFlavor::CurrentThread);
    let bytes = if current_thread {
        Some(store.read_file(file).await?)
    } else {
        None
    };
    let store_reader = if current_thread {
        None
    } else {
        Some(store.reader(file.clone()))
    };
    let reader: &dyn ByteRangeReader = match (&bytes, &store_reader) {
        (Some(b), _) => b,
        (None, Some(r)) => r,
        (None, None) => return Err(NormaError::corrupt("missing node reader")),
    };
    let metadata = table
        .footer
        .get_or_try_init(|| async { ParquetFormat::load_metadata(reader) })
        .await?;
    let groups = ParquetFormat::matching_row_groups(metadata, Some(&predicate))?;
    if groups.is_empty() {
        return Ok(BTreeMap::new());
    }
    let fmt = ParquetFormat::new();
    let mut out = BTreeMap::new();
    for rg in groups {
        let group = match table.get_group(rg) {
            Some(g) => g,
            None => {
                let batches = fmt.scan_row_group(reader, metadata, rg, None)?;
                let rows: Vec<NodeRow> = batches_to_rows(&batches)?;
                table.insert_group(rg, rows)
            }
        };
        pick_nodes_from_group(&group, wanted, &mut out);
    }
    Ok(out)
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
    wanted: &BTreeSet<VersionId>,
    out: &mut BTreeMap<VersionId, Vec<ReviewRow>>,
) {
    if r.target_type != TargetType::Version.as_str() {
        return;
    }
    if let Some(v) = VersionId::new(r.target_id) {
        if wanted.contains(&v) {
            out.entry(v).or_default().push(r.clone());
        }
    }
}

async fn scan_rows_where<R: CanonicalRow>(
    store: &DatabaseStore,
    file: &FileRef,
    format: &str,
    predicate: &ScanPredicate,
) -> Result<Vec<R>> {
    let formats = FormatRegistry::default();
    let fmt = formats.get(format)?;
    let current_thread =
        Handle::try_current().is_ok_and(|h| h.runtime_flavor() == RuntimeFlavor::CurrentThread);
    let batches = if current_thread {
        let bytes: Bytes = store.read_file(file).await?;
        fmt.scan(&bytes, None, Some(predicate))?
    } else {
        let reader = store.reader(file.clone());
        fmt.scan(&reader, None, Some(predicate))?
    };
    Ok(batches_to_rows(&batches)?)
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

    /// The reviews of `wanted` versions, read only from the row groups whose
    /// `target_id` statistics may hold them.
    ///
    /// # Errors
    ///
    /// Fails when a `reviews` table cannot be read.
    pub(crate) async fn version_reviews(
        &self,
        wanted: &BTreeSet<VersionId>,
    ) -> Result<BTreeMap<VersionId, Vec<ReviewRow>>> {
        let Some((&lo, &hi)) = wanted.first().zip(wanted.last()) else {
            return Ok(BTreeMap::new());
        };
        let predicate = ScanPredicate::new().range("target_id", Some(lo.get()), Some(hi.get()))?;
        let mut out: BTreeMap<VersionId, Vec<ReviewRow>> = BTreeMap::new();
        let mut reads = Vec::new();
        for s in &self.segments {
            if let Some(data) = &s.memory {
                for r in &data.reviews {
                    push_review(r, wanted, &mut out);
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
            push_review(&r, wanted, &mut out);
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
    /// order requested, through the format's `take` (only the pages that
    /// hold them are read).
    ///
    /// # Errors
    ///
    /// `corrupt` when the segment has no such table or returns another
    /// number of rows; store and format errors otherwise.
    pub async fn take_rows<R: CanonicalRow>(
        &self,
        seg: usize,
        table: &str,
        positions: &[u64],
    ) -> Result<Vec<R>> {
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
            return Ok(batch_to_rows(&taken)?);
        }
        let (file, format) = segment.canonical_file(table).ok_or_else(|| {
            NormaError::corrupt(format!(
                "segment {} has no {table} file but rows were requested",
                segment.entry.id
            ))
        })?;
        let fmt = FormatRegistry::default().get(&format)?;
        let current_thread =
            Handle::try_current().is_ok_and(|h| h.runtime_flavor() == RuntimeFlavor::CurrentThread);
        let batches = if current_thread {
            let bytes: Bytes = self.store.read_file(&file).await?;
            fmt.take(&bytes, positions, None)?
        } else {
            let reader = self.store.reader(file);
            fmt.take(&reader, positions, None)?
        };
        let rows: Vec<R> = batches_to_rows(&batches)?;
        if rows.len() != positions.len() {
            return Err(NormaError::corrupt(format!(
                "{table}: asked for {} rows, read {}",
                positions.len(),
                rows.len()
            )));
        }
        Ok(rows)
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
        read_node_rows_cached(&format, &self.store, &file, table, &wanted).await
    }

    /// The exact text `[byte_start, byte_start + byte_len)` of the version
    /// at `vord` in segment `seg`, whose text is `text_len` bytes long.
    ///
    /// Only the one or two text blocks that cover the span are read
    /// (spec 02 §8): blocks hold at most 65,536 bytes and every block but
    /// the last at least 65,533, so the covering blocks are found from the
    /// byte offsets alone.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a span outside the text; `corrupt` when the
    /// segment has no such version or blocks; store errors otherwise.
    pub async fn read_span(
        &self,
        seg: usize,
        vord: VersionOrd,
        text_len: u32,
        byte_start: u32,
        byte_len: u32,
    ) -> Result<String> {
        if byte_len == 0 {
            return Ok(String::new());
        }
        let end = byte_start
            .checked_add(byte_len)
            .filter(|&e| e <= text_len)
            .ok_or_else(|| NormaError::invalid_request("span lies outside the text"))?;
        let segment = self.segment(seg)?;
        let blocks = segment.rows.block_range(vord);
        let count = blocks.end.saturating_sub(blocks.start);
        if count == 0 {
            return Err(NormaError::corrupt("version has text but no blocks"));
        }
        let max = u32::try_from(MAX_TEXT_BLOCK_BYTES).unwrap_or(u32::MAX);
        let min = max.saturating_sub(3).max(1);
        let lo = (byte_start / max).min(count - 1);
        let hi = ((end - 1) / min).min(count - 1);
        let positions: Vec<u64> = (lo..=hi).map(|i| u64::from(blocks.start + i)).collect();
        let rows: Vec<TextBlockRow> = self.take_rows(seg, "text_blocks", &positions).await?;
        let covering: Vec<TextBlockRow> = rows
            .into_iter()
            .filter(|b| {
                let b_end = u64::from(b.byte_offset) + b.text.len() as u64;
                b_end > u64::from(byte_start) && u64::from(b.byte_offset) < u64::from(end)
            })
            .collect();
        Ok(extract_span_from_blocks(&covering, byte_start, byte_len)?)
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
        let rows: Vec<TextBlockRow> = self.take_rows(seg, "text_blocks", &positions).await?;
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
