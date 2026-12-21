use std::ops::Range;
use std::sync::{Arc, OnceLock};

use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use normadb_canonical::{
    batch_to_rows, batches_to_rows, rows_to_batch, CanonicalRow, FormatRegistry,
};
use normadb_pack::DomainPack;
use normadb_sidecar::{
    coalesce_ranges, paged_sections, remote_sections, BitmapsSidecar, FetchedRanges, HintsSidecar,
    LazyRowsSidecar, LazyUriSidecar, NrmxLayout, NrmxSections, PatchSidecar, Search,
    TemporalSidecar,
};
use normadb_store::{
    DatabaseStore, FileKey, FileRef, IndexFileRef, SegmentEntry, SegmentIdRanges, SegmentRowCounts,
    BLOCK_SIZE,
};
use normadb_types::{ErrorCode, LayoutEpoch, NormaError, Result, SegmentId, Sha256, Tx};
use normadb_write::build::{BuiltSidecars, SegmentData};

use super::resolve::{EffectivePatch, StateBitmaps};
use super::segment::{HeavySidecars, LoadedSegment, NodeTable, StoredNodeTable};
use crate::util::off_worker;

/// Segments (or per-segment sidecar reads) adopted at once; bounds the
/// concurrent object-store requests of a many-segment manifest.
pub(super) const SEGMENT_LOAD_CONCURRENCY: usize = 16;

pub(super) const EDGE_HEAD_CHUNK: usize = 65_536;

/// Bytes read to parse a heavy sidecar's header and section table in one
/// request: the header plus a table of 16 sections (every kind has fewer).
const SIDECAR_PREFIX_READ: u64 = 64 + 16 * 32;

/// Ranges of one heavy sidecar closer than this are fetched as one.
const RANGE_COALESCE_GAP: u64 = 4096;

/// Range reads of one heavy sidecar issued at once (each still waits for
/// its query's [`FetchLimit`]).
const RANGE_FETCH_CONCURRENCY: usize = 16;

/// Object-store range reads one query may have in flight at once, across
/// every sidecar and segment it reads ([`FetchLimit`]).
pub const QUERY_RANGE_FETCH_CONCURRENCY: usize = 32;

/// One query's bound on its concurrent sidecar range reads
/// ([`LoadedCommit::fetch_ranges`](crate::state::LoadedCommit::fetch_ranges)):
/// however many sidecars and segments
/// the query fans out over, at most this many cache blocks are being read
/// at once. A read covering several blocks takes one permit per block (up
/// to the whole limit), as the cache may fetch each with its own request.
#[derive(Debug)]
pub struct FetchLimit {
    permits: tokio::sync::Semaphore,
    max: u32,
}

impl FetchLimit {
    /// At most `permits` (at least 1) block reads at once.
    #[must_use]
    pub fn new(permits: usize) -> Self {
        let max = u32::try_from(permits.clamp(1, tokio::sync::Semaphore::MAX_PERMITS))
            .unwrap_or(u32::MAX);
        Self {
            permits: tokio::sync::Semaphore::new(usize::try_from(max).unwrap_or(1)),
            max,
        }
    }

    /// Waits for the permits of a read of `range`.
    async fn acquire(&self, range: &Range<u64>) -> Result<tokio::sync::SemaphorePermit<'_>> {
        let blocks = if range.is_empty() {
            1
        } else {
            (range.end - 1) / BLOCK_SIZE - range.start / BLOCK_SIZE + 1
        };
        let n = u32::try_from(blocks).unwrap_or(u32::MAX).min(self.max);
        self.permits
            .acquire_many(n)
            .await
            .map_err(|_| NormaError::new(ErrorCode::Unavailable, "range-read limit closed"))
    }
}

impl Default for FetchLimit {
    /// [`QUERY_RANGE_FETCH_CONCURRENCY`] reads at once.
    fn default() -> Self {
        Self::new(QUERY_RANGE_FETCH_CONCURRENCY)
    }
}

pub(super) fn index_file<'a>(entry: &'a SegmentEntry, name: &str) -> Result<&'a IndexFileRef> {
    entry
        .index
        .iter()
        .find(|f| f.name == name)
        .ok_or_else(|| NormaError::corrupt(format!("segment {} has no {name} sidecar", entry.id)))
}

pub(super) fn file_ref(f: &IndexFileRef) -> FileRef {
    FileRef::new(f.path.clone(), f.size, f.sha256)
}

/// The rows of `table` of an in-memory segment as one record batch.
pub(super) fn memory_batch(data: &SegmentData, table: &str) -> Result<Option<RecordBatch>> {
    Ok(Some(match table {
        "nodes" => rows_to_batch(&data.nodes)?,
        "uri_aliases" => rows_to_batch(&data.uri_aliases)?,
        "node_state" => rows_to_batch(&data.node_state)?,
        "versions" => rows_to_batch(&data.versions)?,
        "text_blocks" => rows_to_batch(&data.text_blocks)?,
        "version_state" => rows_to_batch(&data.version_state)?,
        "passages" => rows_to_batch(&data.passages)?,
        "edges" => rows_to_batch(&data.edges)?,
        "edge_state" => rows_to_batch(&data.edge_state)?,
        "mentions" => rows_to_batch(&data.mentions)?,
        "mention_state" => rows_to_batch(&data.mention_state)?,
        "reviews" => rows_to_batch(&data.reviews)?,
        "acl_sets" => rows_to_batch(&data.acl_sets)?,
        "erasures" => rows_to_batch(&data.erasures)?,
        "withdrawals" => rows_to_batch(&data.withdrawals)?,
        _ => return Ok(None),
    }))
}

/// Every row of `table` of a segment (empty when the segment has none).
pub(super) async fn scan_table<R: CanonicalRow + Send + 'static>(
    store: &DatabaseStore,
    seg: &LoadedSegment,
    table: &str,
) -> Result<Vec<R>> {
    if let Some(data) = &seg.memory {
        return match memory_batch(data, table)? {
            Some(b) => Ok(batch_to_rows(&b)?),
            None => Ok(Vec::new()),
        };
    }
    let Some((file, format)) = seg.canonical_file(table) else {
        return Ok(Vec::new());
    };
    let bytes = store.read_file(&file).await?;
    off_worker("canonical table scan", move || {
        let fmt = FormatRegistry::default().get(&format)?;
        Ok(batches_to_rows(&fmt.scan(&bytes, None, None)?)?)
    })
    .await
}

/// Opens a heavy sidecar lazily: reads and parses its header and section
/// table, then reads every section but the large ones
/// ([`remote_sections`]), each checked against the file's SHA-256 through
/// the cache and against its table CRC32C, and copied out so it does not
/// keep a cache block alive.
///
/// A file of a segment with a block digests sidecar is read block by
/// block, each verified against its persisted digest. Without one (a
/// segment written before format 4), the first read of a file larger than
/// the cache's small-file limit streams it whole once to record its block
/// digests (spec 07 §6). That read is a filling one
/// ([`DatabaseStore::read_range_filling`]): when the file fits the cache's
/// fill budget, every verified block of the stream goes to the cache ring,
/// so the range reads that follow (one per stage-4 step of a graph
/// traversal, say) are ring hits instead of one object-store round trip
/// each. Over budget, only the blocks read stay in the ring. Either way the
/// reader holds only its resident sections.
///
/// With `page`, the sections a lazy reader pages or searches
/// ([`paged_sections`]) stay in the file too: none of their bytes is read
/// here, and each later read fetches only the blocks it touches
/// ([`LoadedCommit::search`](crate::state::LoadedCommit::search)), each
/// verified like every other range read. A segment without block digests
/// streams the file whole on its first range read, as above, so its paged
/// reads are served from the cache after that one read.
pub(super) async fn open_sections(
    store: &DatabaseStore,
    f: &FileRef,
    page: bool,
) -> Result<NrmxSections> {
    let read = |r: Range<u64>| store.read_range(f, r);
    let head = store
        .read_range_filling(f, 0..f.size.min(SIDECAR_PREFIX_READ))
        .await?;
    let header = NrmxLayout::parse_header(&head)?;
    if let Some(stale) = header.stale() {
        return Err(stale.error());
    }
    let need = u64::try_from(NrmxLayout::prefix_len(&header)).unwrap_or(u64::MAX);
    let prefix = if need <= u64::try_from(head.len()).unwrap_or(u64::MAX) {
        head
    } else if need <= f.size {
        read(0..need).await?
    } else {
        return Err(NormaError::corrupt(format!(
            "{}: file shorter than its section table",
            f.path
        )));
    };
    let layout = NrmxLayout::parse(&prefix)?;
    if layout.file_len() != f.size {
        return Err(NormaError::corrupt(format!(
            "{}: file is {} bytes; its layout requires {}",
            f.path,
            f.size,
            layout.file_len()
        )));
    }
    let remote = remote_sections(layout.header.kind);
    let paged = if page {
        paged_sections(layout.header.kind)
    } else {
        &[]
    };
    let mut reads = Vec::with_capacity(layout.sections.len());
    for e in layout
        .sections
        .iter()
        .filter(|e| !remote.contains(&e.name_str()) && !paged.contains(&e.name_str()))
    {
        let (name, range) = (e.name_str().to_owned(), e.range());
        let read = &read;
        reads.push(async move {
            let b = read(range).await?;
            Ok::<_, NormaError>((name, Bytes::copy_from_slice(&b)))
        });
    }
    let resident = futures::future::try_join_all(reads).await?;
    NrmxSections::new(layout, resident)
}

fn pages_light(store: &DatabaseStore, f: &FileRef) -> bool {
    f.size > store.cache().config().small_file_limit
}

async fn load_rows(
    store: &DatabaseStore,
    holder: Sha256,
    entry: &SegmentEntry,
) -> Result<LazyRowsSidecar> {
    let f = file_ref(index_file(entry, "rows")?);
    if !pages_light(store, &f) {
        let bytes = store
            .cache()
            .load_pinned(store.client(), holder, &f)
            .await?;
        return LazyRowsSidecar::open(bytes);
    }
    LazyRowsSidecar::from_sections(&open_sections(store, &f, true).await?)
}

async fn load_uri(
    store: &DatabaseStore,
    holder: Sha256,
    entry: &SegmentEntry,
) -> Result<LazyUriSidecar> {
    let f = file_ref(index_file(entry, "uri")?);
    if !pages_light(store, &f) {
        let bytes = store
            .cache()
            .load_pinned(store.client(), holder, &f)
            .await?;
        return LazyUriSidecar::open(bytes);
    }
    LazyUriSidecar::from_sections(&open_sections(store, &f, true).await?)
}

/// Reads verified, coalesced `ranges` of `f` (see
/// [`LoadedCommit::fetch_ranges`](crate::state::LoadedCommit::fetch_ranges)).
/// When the cache has no block digests for
/// the file yet, one range is read alone first, so concurrent cold reads do
/// not each stream the whole file.
pub(super) async fn fetch_ranges(
    store: &DatabaseStore,
    f: &FileRef,
    ranges: Vec<Range<u64>>,
    limit: &FetchLimit,
) -> Result<FetchedRanges> {
    let ranges = coalesce_ranges(ranges, RANGE_COALESCE_GAP);
    let mut rest = ranges.into_iter();
    let mut pieces = Vec::with_capacity(rest.len());
    if store.cache().block_digests(&FileKey::of(f)).is_none() {
        if let Some(r) = rest.next() {
            let _permit = limit.acquire(&r).await?;
            let b = store.read_range(f, r.clone()).await?;
            pieces.push((r, b));
        }
    }
    let mut reads = Vec::with_capacity(rest.len());
    for r in rest {
        reads.push(async move {
            let _permit = limit.acquire(&r).await?;
            let b = store.read_range(f, r.clone()).await?;
            Ok::<_, NormaError>((r, b))
        });
    }
    let read: Vec<(Range<u64>, Bytes)> = futures::stream::iter(reads)
        .buffer_unordered(RANGE_FETCH_CONCURRENCY)
        .try_collect()
        .await?;
    pieces.extend(read);
    FetchedRanges::from_pieces(pieces)
}

/// Runs a lazy read by key over `file` to completion (see
/// [`LoadedCommit::search`](crate::state::LoadedCommit::search)): `step`
/// reads from the ranges fetched so far and names the [`BLOCK_SIZE`]-aligned
/// ranges it needs next, read as [`fetch_ranges`] reads them. `file` is
/// needed only once a round asks for ranges.
pub(super) async fn search<T>(
    store: &DatabaseStore,
    file: std::result::Result<&FileRef, &NormaError>,
    limit: &FetchLimit,
    mut step: impl FnMut(&FetchedRanges, u64) -> Result<Search<T>>,
) -> Result<T> {
    let mut known = FetchedRanges::new();
    loop {
        let ranges = match step(&known, BLOCK_SIZE)? {
            Search::Done(t) => return Ok(t),
            Search::Fetch(ranges) => ranges,
        };
        let f = file.map_err(Clone::clone)?;
        let held = known.byte_len();
        known.merge(fetch_ranges(store, f, ranges, limit).await?)?;
        if known.byte_len() <= held {
            return Err(NormaError::corrupt(format!(
                "a search of {} asked again for ranges it holds",
                f.path
            )));
        }
    }
}

/// Pins a reused segment's light files and persisted block digests under
/// `holder` (re-reading any the cache has already dropped).
pub(super) async fn repin(
    store: &DatabaseStore,
    holder: Sha256,
    seg: &LoadedSegment,
) -> Result<()> {
    store.adopt_segment_digests(holder, &seg.entry).await?;
    for f in seg.light_files() {
        if !store.cache().pin_key(holder, &FileKey::of(&f)) {
            store
                .cache()
                .load_pinned(store.client(), holder, &f)
                .await?;
        }
    }
    Ok(())
}

async fn read_patch(
    store: &DatabaseStore,
    holder: Sha256,
    entry: &SegmentEntry,
) -> Result<EffectivePatch> {
    Ok(match &entry.patch {
        Some(p) => {
            let f = FileRef::new(p.path.clone(), p.size, p.sha256);
            let bytes = store
                .cache()
                .load_pinned(store.client(), holder, &f)
                .await?;
            EffectivePatch::from_sidecar(&PatchSidecar::open(bytes)?)
        }
        None => EffectivePatch::default(),
    })
}

/// A reused segment with a new state patch: same sidecars (light ones
/// pinned again under `holder`), new patch.
pub(super) async fn repatch_segment(
    store: &DatabaseStore,
    holder: Sha256,
    prior: &LoadedSegment,
    entry: &SegmentEntry,
) -> Result<LoadedSegment> {
    let mut seg = prior.clone();
    seg.entry = entry.clone();
    seg.patch = read_patch(store, holder, entry).await?;
    repin(store, holder, &seg).await?;
    Ok(seg)
}

pub(super) async fn load_segment(
    store: &DatabaseStore,
    pack: &DomainPack,
    holder: Sha256,
    layout_epoch: LayoutEpoch,
    entry: &SegmentEntry,
) -> Result<LoadedSegment> {
    let read = |name: &str| {
        let f = index_file(entry, name).map(file_ref);
        async move {
            let f = f?;
            store.cache().load_pinned(store.client(), holder, &f).await
        }
    };
    store.adopt_segment_digests(holder, entry).await?;
    let (rows, temporal, bitmaps, hints, uri, patch) = tokio::try_join!(
        load_rows(store, holder, entry),
        read("temporal"),
        read("bitmaps"),
        read("hints"),
        load_uri(store, holder, entry),
        read_patch(store, holder, entry),
    )?;
    let temporal = TemporalSidecar::open(temporal)?;
    let bitmaps = BitmapsSidecar::open(bitmaps)?;
    let hints = HintsSidecar::open(hints)?;
    let state_bitmaps = Arc::new(StateBitmaps::load(&bitmaps, pack)?);
    let mut seg = LoadedSegment {
        entry: entry.clone(),
        rows,
        temporal,
        bitmaps,
        hints,
        uri,
        patch,
        state_bitmaps,
        layout_epoch,
        heavy: Arc::new(HeavySidecars::for_pack(pack)),
        memory: None,
        acl_rows: Arc::new(Vec::new()),
        nodes: NodeTable::Stored(Arc::new(StoredNodeTable::default())),
        fully_shadowed: Arc::new(OnceLock::new()),
        wal_sha: None,
        layering: None,
    };
    seg.acl_rows = Arc::new(scan_table(store, &seg, "acl_sets").await?);
    Ok(seg)
}

/// The `[min, max]` of `it`, `None` when empty.
fn range<T: Ord + Copy>(it: impl Iterator<Item = T>) -> Option<[T; 2]> {
    it.fold(None, |acc: Option<[T; 2]>, x| {
        Some(acc.map_or([x, x], |[a, b]| [a.min(x), b.max(x)]))
    })
}

/// A segment built in memory (an overlay's rebuilt main or trigger
/// segment): every sidecar decoded from `sidecars`, rows served from
/// `data`. Nothing is read from or written to the store.
pub(crate) fn memory_segment(
    pack: &DomainPack,
    layout_epoch: LayoutEpoch,
    tx: Tx,
    id: SegmentId,
    data: SegmentData,
    sidecars: &BuiltSidecars,
) -> Result<LoadedSegment> {
    let get = |name: &str| -> Result<Bytes> {
        sidecars
            .files
            .get(name)
            .map(|b| Bytes::from(b.clone()))
            .ok_or_else(|| NormaError::corrupt(format!("in-memory segment has no {name}")))
    };
    let rows = LazyRowsSidecar::open(get("rows")?)?;
    let temporal = TemporalSidecar::open(get("temporal")?)?;
    let bitmaps = BitmapsSidecar::open(get("bitmaps")?)?;
    let hints = HintsSidecar::open(get("hints")?)?;
    let uri = LazyUriSidecar::open(get("uri")?)?;
    let heavy = HeavySidecars::from_files(pack, &sidecars.files)?;
    let state_bitmaps = Arc::new(StateBitmaps::load(&bitmaps, pack)?);
    let count = |n: usize, what: &str| {
        u32::try_from(n).map_err(|_| NormaError::corrupt(format!("too many {what} rows")))
    };
    let entry = SegmentEntry {
        id,
        level: 0,
        tx_min: tx,
        tx_max: tx,
        rows: SegmentRowCounts {
            nodes: count(data.nodes.len(), "node")?,
            versions: count(data.versions.len(), "version")?,
            passages: count(data.passages.len(), "passage")?,
            edges: count(data.edges.len(), "edge")?,
        },
        ids: SegmentIdRanges {
            node: range(data.nodes.iter().map(|n| n.node_id.get())),
            version: range(data.versions.iter().map(|v| v.version_id.get())),
            edge: range(data.edges.iter().map(|e| e.edge_id.get())),
            added_vectors: data.added_vector_range(),
        },
        zone: sidecars.zone.clone(),
        canonical: Vec::new(),
        index: Vec::new(),
        patch: None,
        digests: None,
    };
    let mut nodes = data.nodes.clone();
    nodes.sort_by_key(|r| r.node_id);
    Ok(LoadedSegment {
        entry,
        rows,
        temporal,
        bitmaps,
        hints,
        uri,
        patch: EffectivePatch::default(),
        state_bitmaps,
        layout_epoch,
        heavy: Arc::new(heavy),
        acl_rows: Arc::new(data.acl_sets.clone()),
        nodes: NodeTable::Memory(Arc::new(nodes)),
        memory: Some(Arc::new(data)),
        fully_shadowed: Arc::new(OnceLock::new()),
        wal_sha: None,
        layering: None,
    })
}
