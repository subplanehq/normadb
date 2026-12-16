//! A loaded commit: one adopted manifest with its sidecars, ACL sets and
//! redirect table, plus point reads of canonical rows and text
//! (spec 02 §8 "Point reads", spec 04 §3–§11).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use arrow::array::UInt64Array;
use arrow::compute::take_record_batch;
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use normadb_build::segment::load_wal_data;
use normadb_build::{BuiltSidecars, PackAnalyzers, SegmentData};
use normadb_canonical::{
    batch_to_rows, batches_to_rows, extract_span_from_blocks, rows_to_batch, AclSetRow,
    ByteRangeReader, CanonicalRow, EdgeRow, ErasureRow, FormatRegistry, MentionRow,
    MentionStateRow, NodeRow, ParquetFileMetadata, ParquetFormat, ScanPredicate, TextBlockRow,
    WithdrawalRow, FORMAT_PARQUET, MAX_TEXT_BLOCK_BYTES,
};
use normadb_commit::{
    build_wal_segment, wal_needed_edges, wal_needed_mentions, wal_needed_nodes, EvaluatedOverlay,
    WalBuildContext,
};
use normadb_pack::model::Direction;
use normadb_pack::DomainPack;
use normadb_sidecar::bitmaps::{key_acl, key_flag, key_lifecycle, key_tier};
use normadb_sidecar::{
    coalesce_ranges, paged_sections, remote_sections, BitmapsSidecar, DeltaPatchSidecar,
    FetchedRanges, GraphEntry, HintsSidecar, LazyGraphSidecar, LazyLexicalSidecar, LazyRowsSidecar,
    LazyUriSidecar, LazyVectorSidecar, NrmxLayout, NrmxSections, PagePlan, PageSet, PagedOpen,
    PatchOverride, PatchSidecar, TemporalSidecar, VersionStateOverride,
};
use normadb_store::{
    DatabaseStore, FileKey, FileRef, IndexFileRef, LexicalFieldStats, Manifest, SegmentEntry,
    SegmentIdRanges, SegmentRowCounts, Verification, WalEntry, BLOCK_SIZE,
};
use normadb_types::{
    AclSet, AclSetId, Assertion, BatchId, Day, DbSettings, EdgeId, EdgeOrd, ErrorCode, LayoutEpoch,
    Lifecycle, MentionId, NodeId, NormaError, Result, SegmentId, Sha256, TargetType, Tx, VersionId,
    VersionOrd,
};
use roaring::RoaringBitmap;
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::OnceCell;

use crate::acl::{vord_acl_table, AclIndex, SegmentAclLayout, VORD_ACL_TABLE_MIN_SETS};

/// The lifecycle, tier, flag and ACL bitmaps of one segment, decoded once.
#[derive(Clone, Debug, Default)]
pub struct StateBitmaps {
    /// `lifecycle/<state>` by lifecycle code.
    pub lifecycle: [RoaringBitmap; 4],
    /// `tier/<name>` with its rank, in pack order.
    pub tiers: Vec<(String, u8, RoaringBitmap)>,
    /// `flag/<name>` with its bit, for every flag the pack knows.
    pub flags: Vec<(u8, RoaringBitmap)>,
    /// `acl/<id>` for every ACL set present in the segment.
    pub acls: Vec<(u32, RoaringBitmap)>,
    /// `void`: the void versions (an immutable attribute).
    pub void: RoaringBitmap,
    pub(crate) acl_layout: OnceLock<Arc<SegmentAclLayout>>,
    pub(crate) vord_acl: OnceLock<Option<Arc<[u32]>>>,
}

impl StateBitmaps {
    fn load(bitmaps: &BitmapsSidecar, pack: &DomainPack) -> Result<Self> {
        let mut lifecycle: [RoaringBitmap; 4] = Default::default();
        for l in Lifecycle::ALL {
            let slot = lifecycle
                .get_mut(usize::from(l.as_u8()))
                .ok_or_else(|| NormaError::corrupt("lifecycle code out of range"))?;
            *slot = bitmaps.get_or_empty(&key_lifecycle(l))?;
        }
        let mut tiers = Vec::with_capacity(pack.definition().tier.len());
        for t in &pack.definition().tier {
            tiers.push((
                t.name.clone(),
                t.rank,
                bitmaps.get_or_empty(&key_tier(&t.name))?,
            ));
        }
        let mut flags = Vec::new();
        for bit in 0u8..32 {
            if let Some(name) = pack.flag_name_by_bit(bit) {
                flags.push((bit, bitmaps.get_or_empty(&key_flag(name))?));
            }
        }
        let mut acls = Vec::new();
        for id in bitmaps
            .keys()
            .filter_map(|k| k.strip_prefix("acl/"))
            .filter_map(|id| id.parse::<u32>().ok())
        {
            acls.push((id, bitmaps.get_or_empty(&key_acl(id))?));
        }
        Ok(Self {
            lifecycle,
            tiers,
            flags,
            acls,
            void: bitmaps.void_versions()?,
            acl_layout: OnceLock::new(),
            vord_acl: OnceLock::new(),
        })
    }

    /// The id of the first ACL bitmap (in [`StateBitmaps::acls`] order)
    /// holding version `vord`, or 0 when none does. Segments with many ACL
    /// sets answer from a per-version table built on first use.
    #[must_use]
    pub fn acl_of(&self, vord: u32) -> u32 {
        if self.acls.len() >= VORD_ACL_TABLE_MIN_SETS {
            let table = self.vord_acl.get_or_init(|| vord_acl_table(&self.acls));
            if let Some(t) = table {
                return usize::try_from(vord)
                    .ok()
                    .and_then(|v| t.get(v))
                    .copied()
                    .unwrap_or(0);
            }
        }
        self.acl_of_scan(vord)
    }

    fn acl_of_scan(&self, vord: u32) -> u32 {
        self.acls
            .iter()
            .find(|(_, bm)| bm.contains(vord))
            .map_or(0, |(id, _)| *id)
    }

    /// Restricts `cand` to the versions whose ACL set is in `satisfied`:
    /// `cand ∩ ⋃{acl/<id> | id ∈ satisfied}`.
    pub fn restrict_to_acl(&self, satisfied: &RoaringBitmap, cand: &mut RoaringBitmap) {
        self.acl_layout
            .get_or_init(|| Arc::new(SegmentAclLayout::new(&self.acls)))
            .restrict(&self.acls, satisfied, cand);
    }
}

/// The state patch of a segment as applied by readers: override records
/// (with each overridden version's full current shadow list) by
/// `VersionOrd`, and tombstoned `EdgeOrd`s (spec 04 §11).
#[derive(Clone, Debug, Default)]
pub struct EffectivePatch {
    /// The commit of the patch, if the segment has one.
    pub tx: Option<Tx>,
    /// Override records.
    pub overrides: BTreeMap<u32, PatchOverride>,
    /// The overridden `VersionOrd`s (`vord`).
    pub vords: RoaringBitmap,
    /// Tombstoned graph entries.
    pub tombstones: RoaringBitmap,
}

impl EffectivePatch {
    fn from_sidecar(p: &PatchSidecar) -> Self {
        Self {
            tx: Some(p.tx()),
            overrides: p.iter().map(|o| (o.ord.get(), o)).collect(),
            vords: p.vord_bitmap(),
            tombstones: p.tombstoned_edges().clone(),
        }
    }

    /// The overridden `VersionOrd`s.
    #[must_use]
    pub fn overridden(&self) -> RoaringBitmap {
        self.vords.clone()
    }

    /// The override of `vord`'s state, if any.
    #[must_use]
    pub fn state(&self, vord: u32) -> Option<&VersionStateOverride> {
        self.overrides.get(&vord).map(|o| &o.state)
    }

    /// Whether the segment has any patch content.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.overrides.is_empty() && self.tombstones.is_empty()
    }
}

/// The heavy sidecars of a segment, read and decoded on first use only, so
/// adoption and point reads never pay for vector, lexical or graph indexes
/// they do not touch. Shared by every wrapper of the segment (patched
/// overlay clones, later commits that reuse it).
///
/// A sidecar read from the store is held lazily: its header, section table
/// and small sections are resident, while its large section (vector
/// `codes`, graph `ents`, lexical `post`) stays in the file and is
/// range-read per query through the verified cache
/// ([`LoadedCommit::fetch_ranges`]). A segment built in memory holds every
/// section resident.
#[derive(Debug, Default)]
pub(crate) struct HeavySidecars {
    graph_out: OnceCell<LazyGraphSidecar>,
    graph_in: OnceCell<LazyGraphSidecar>,
    vectors: BTreeMap<String, OnceCell<LazyVectorSidecar>>,
    lexical: BTreeMap<String, OnceCell<LazyLexicalSidecar>>,
    edge_heads: OnceCell<Box<[EdgeHead]>>,
    mentions: OnceCell<SegmentMentions>,
}

impl HeavySidecars {
    fn for_pack(pack: &DomainPack) -> Self {
        Self {
            graph_out: OnceCell::new(),
            graph_in: OnceCell::new(),
            edge_heads: OnceCell::new(),
            mentions: OnceCell::new(),
            vectors: pack
                .definition()
                .vector_space
                .iter()
                .map(|s| (s.name.clone(), OnceCell::new()))
                .collect(),
            lexical: pack
                .definition()
                .lexical_field
                .iter()
                .map(|f| (f.name.clone(), OnceCell::new()))
                .collect(),
        }
    }

    /// Every heavy sidecar decoded from in-memory bytes (an overlay's
    /// segment built in memory).
    fn from_files(pack: &DomainPack, files: &BTreeMap<String, Vec<u8>>) -> Result<Self> {
        let get = |name: &str| -> Result<Bytes> {
            files
                .get(name)
                .map(|b| Bytes::from(b.clone()))
                .ok_or_else(|| NormaError::corrupt(format!("in-memory segment has no {name}")))
        };
        let heavy = Self::for_pack(pack);
        let _ = heavy
            .graph_out
            .set(LazyGraphSidecar::open(get("graph.out")?)?);
        let _ = heavy
            .graph_in
            .set(LazyGraphSidecar::open(get("graph.in")?)?);
        for (space, cell) in &heavy.vectors {
            let _ = cell.set(LazyVectorSidecar::open(get(&format!("vector.{space}"))?)?);
        }
        for (field, cell) in &heavy.lexical {
            let _ = cell.set(LazyLexicalSidecar::open(get(&format!("lexical.{field}"))?)?);
        }
        Ok(heavy)
    }

    fn loaded(&self) -> usize {
        usize::from(self.graph_out.initialized())
            + usize::from(self.graph_in.initialized())
            + self.vectors.values().filter(|c| c.initialized()).count()
            + self.lexical.values().filter(|c| c.initialized()).count()
    }

    /// The bytes the loaded heavy sidecars hold in memory.
    fn resident_bytes(&self) -> u64 {
        let graph = [&self.graph_out, &self.graph_in]
            .into_iter()
            .filter_map(OnceCell::get)
            .map(LazyGraphSidecar::resident_bytes);
        let vectors = self
            .vectors
            .values()
            .filter_map(OnceCell::get)
            .map(LazyVectorSidecar::resident_bytes);
        let lexical = self
            .lexical
            .values()
            .filter_map(OnceCell::get)
            .map(LazyLexicalSidecar::resident_bytes);
        let edges = self
            .edge_heads
            .get()
            .map_or(0, |h| (h.len() * std::mem::size_of::<EdgeHead>()) as u64);
        graph.chain(vectors).chain(lexical).sum::<u64>() + edges
    }
}

const NODE_ROW_GROUP_CACHE_CAP: usize = 4;

#[derive(Clone, Debug)]
struct CachedNodeGroup {
    sorted: bool,
    rows: Arc<Vec<NodeRow>>,
}

#[derive(Debug, Default)]
struct StoredNodeTable {
    footer: OnceCell<ParquetFileMetadata>,
    recent_groups: parking_lot::Mutex<VecDeque<(usize, CachedNodeGroup)>>,
}

impl StoredNodeTable {
    fn get_group(&self, rg: usize) -> Option<CachedNodeGroup> {
        let mut guard = self.recent_groups.lock();
        let pos = guard.iter().position(|(id, _)| *id == rg)?;
        let entry = guard.remove(pos)?;
        let out = entry.1.clone();
        guard.push_back(entry);
        drop(guard);
        Some(out)
    }

    fn insert_group(&self, rg: usize, rows: Vec<NodeRow>) -> CachedNodeGroup {
        let sorted = rows.windows(2).all(|w| w[0].node_id <= w[1].node_id);
        let group = CachedNodeGroup {
            sorted,
            rows: Arc::new(rows),
        };
        let mut guard = self.recent_groups.lock();
        if let Some(pos) = guard.iter().position(|(id, _)| *id == rg) {
            guard.remove(pos);
        } else if guard.len() >= NODE_ROW_GROUP_CACHE_CAP {
            guard.pop_front();
        }
        guard.push_back((rg, group.clone()));
        drop(guard);
        group
    }
}

#[derive(Clone, Debug)]
enum NodeTable {
    Memory(Arc<Vec<NodeRow>>),
    Stored(Arc<StoredNodeTable>),
}

/// One live segment with its decoded sidecars.
///
/// The light sidecars (`rows`, `temporal`, `bitmaps`, `hints`, `uri` and
/// the state patch) are read at adoption, pinned under the manifest. A
/// `rows` or `uri` file larger than the cache's small-file limit is not
/// pinned but paged: its per-edge sections (`eid`, `eck`) or its URI
/// strings (`ustr`) stay in the file behind a sparse fence index and are
/// range-read per lookup through the verified cache. The heavy ones
/// (`graph.out`, `graph.in`, `vector.*`, `lexical.*`) are read
/// on first use through [`LoadedCommit::graph`], [`LoadedCommit::vector`]
/// and [`LoadedCommit::lexical`].
#[derive(Clone, Debug)]
pub struct LoadedSegment {
    /// The manifest entry.
    pub entry: SegmentEntry,
    /// Rows sidecar (`eid` and `eck` paged when the file is large).
    pub rows: LazyRowsSidecar,
    /// Temporal sidecar.
    pub temporal: TemporalSidecar,
    /// Bitmaps sidecar.
    pub bitmaps: BitmapsSidecar,
    /// Hints sidecar.
    pub hints: HintsSidecar,
    /// URI sidecar (`ustr` paged when the file is large).
    pub uri: LazyUriSidecar,
    /// The live state patch.
    pub patch: EffectivePatch,
    /// Decoded state bitmaps.
    pub state_bitmaps: Arc<StateBitmaps>,
    /// The layout epoch the sidecars were read under.
    pub layout_epoch: LayoutEpoch,
    heavy: Arc<HeavySidecars>,
    /// The rows of a segment built in memory (an overlay's), which has no
    /// files in the store.
    memory: Option<Arc<SegmentData>>,
    /// The segment's `acl_sets` rows, decoded once.
    acl_rows: Arc<Vec<AclSetRow>>,
    nodes: NodeTable,
    fully_shadowed: Arc<OnceLock<RoaringBitmap>>,
    /// The hash of `wal/<id>.parquet` when the segment is a write-ahead
    /// log entry built in memory at adoption.
    wal_sha: Option<Sha256>,
    /// The segment before the delta patches of the write-ahead log were
    /// layered onto it, when they were.
    unlayered: Option<Arc<Self>>,
}

/// The key under which a loaded segment can be reused by a later commit:
/// segment ID, state patch hash (the data file hash of a write-ahead log
/// entry) and layout epoch.
pub type SegmentKey = (SegmentId, Option<Sha256>, LayoutEpoch);

impl LoadedSegment {
    /// The reuse key of this segment.
    pub fn key(&self) -> SegmentKey {
        (
            self.entry.id,
            self.entry.patch.as_ref().map(|p| p.sha256).or(self.wal_sha),
            self.layout_epoch,
        )
    }

    /// Whether the segment is a write-ahead log entry.
    #[must_use]
    pub fn is_wal(&self) -> bool {
        self.wal_sha.is_some()
    }

    /// Whether delta patches of the write-ahead log are layered onto the
    /// segment.
    #[must_use]
    pub fn is_layered(&self) -> bool {
        self.unlayered.is_some()
    }

    /// The versions shadowed on their whole valid interval at an unbounded
    /// cutoff (not fragmented, `eto = valid_from`), from the temporal
    /// sidecar, computed on first use.
    #[must_use]
    pub fn fully_shadowed(&self) -> &RoaringBitmap {
        self.fully_shadowed.get_or_init(|| {
            let frag = self.temporal.frag();
            let mut out = RoaringBitmap::new();
            let v = u32::try_from(self.temporal.version_count()).unwrap_or(u32::MAX);
            for ord in 0..v {
                if self.temporal.effective_to(ord) == self.temporal.valid_from(ord)
                    && frag.binary_search(&ord).is_err()
                {
                    out.insert(ord);
                }
            }
            out
        })
    }

    /// Whether the segment was built in memory (an overlay's).
    pub fn is_in_memory(&self) -> bool {
        self.memory.is_some()
    }

    /// The number of heavy sidecars decoded so far.
    pub fn heavy_sidecars_loaded(&self) -> usize {
        self.heavy.loaded()
    }

    /// The bytes the heavy sidecars decoded so far hold in memory: their
    /// resident sections (every section for a segment built in memory).
    /// The range-read sections live in the cache's ring, not here.
    #[must_use]
    pub fn heavy_resident_bytes(&self) -> u64 {
        self.heavy.resident_bytes()
    }

    /// A graph sidecar, if already loaded (see [`LoadedCommit::graph`]).
    pub fn graph_loaded(&self, dir: Direction) -> Option<&LazyGraphSidecar> {
        match dir {
            Direction::Out => self.heavy.graph_out.get(),
            Direction::In => self.heavy.graph_in.get(),
        }
    }

    /// A vector sidecar, if already loaded (see [`LoadedCommit::vector`]).
    pub fn vector_loaded(&self, space: &str) -> Option<&LazyVectorSidecar> {
        self.heavy.vectors.get(space).and_then(OnceCell::get)
    }

    /// A lexical sidecar, if already loaded (see [`LoadedCommit::lexical`]).
    pub fn lexical_loaded(&self, field: &str) -> Option<&LazyLexicalSidecar> {
        self.heavy.lexical.get(field).and_then(OnceCell::get)
    }

    /// Whether the pack declares the vector space (so the segment has a
    /// sidecar for it).
    #[inline]
    pub(crate) fn has_vector_space(&self, space: &str) -> bool {
        self.heavy.vectors.contains_key(space)
    }

    /// Whether the pack declares the lexical field.
    #[inline]
    pub(crate) fn heavy_has_lexical(&self, field: &str) -> bool {
        self.heavy.lexical.contains_key(field)
    }

    /// Whether the segment's manifest node-ID range may hold `node`.
    #[inline]
    pub fn may_hold_node_row(&self, node: NodeId) -> bool {
        self.entry
            .ids
            .node
            .is_some_and(|[a, b]| a <= node.get() && node.get() <= b)
    }

    /// Whether the segment's manifest edge-ID range may hold `edge`.
    #[inline]
    pub fn may_hold_edge_row(&self, edge: u64) -> bool {
        self.entry
            .ids
            .edge
            .is_some_and(|[a, b]| a <= edge && edge <= b)
    }

    /// Whether the segment's manifest version-ID range may hold `version`.
    #[inline]
    pub fn may_hold_version_row(&self, version: u64) -> bool {
        self.entry
            .ids
            .version
            .is_some_and(|[a, b]| a <= version && version <= b)
    }

    /// The canonical file of a table, if the segment has rows for it.
    pub fn canonical_file(&self, table: &str) -> Option<(FileRef, String)> {
        self.entry
            .canonical
            .iter()
            .find(|f| f.table == table)
            .map(|f| {
                (
                    FileRef::new(f.path.clone(), f.size, f.sha256),
                    f.format.clone(),
                )
            })
    }

    /// The bytes the paged light sidecars (`rows`, `uri`) hold in memory:
    /// their resident sections and page fences.
    #[must_use]
    pub fn paged_light_resident_bytes(&self) -> u64 {
        self.rows
            .resident_bytes()
            .saturating_add(self.uri.resident_bytes())
    }

    /// The light files pinned at adoption (a paged `rows` or `uri` is not).
    fn light_files(&self) -> Vec<FileRef> {
        let paged = |n: &str| match n {
            "rows" => self.rows.is_paged(),
            "uri" => self.uri.is_paged(),
            _ => false,
        };
        let mut out: Vec<FileRef> = LIGHT_SIDECARS
            .iter()
            .filter(|n| !paged(n))
            .filter_map(|n| index_file(&self.entry, n).ok().map(file_ref))
            .collect();
        if let Some(p) = &self.entry.patch {
            out.push(FileRef::new(p.path.clone(), p.size, p.sha256));
        }
        out
    }
}

/// Segments (or per-segment sidecar reads) adopted at once; bounds the
/// concurrent object-store requests of a many-segment manifest.
const SEGMENT_LOAD_CONCURRENCY: usize = 16;

const EDGE_HEAD_CHUNK: usize = 65_536;

/// The sidecars read and pinned at adoption.
const LIGHT_SIDECARS: [&str; 5] = ["rows", "temporal", "bitmaps", "hints", "uri"];

/// Bytes read to parse a heavy sidecar's header and section table in one
/// request: the header plus a table of 16 sections (every kind has fewer).
const SIDECAR_PREFIX_READ: u64 = 64 + 16 * 32;

const PAGED_OPEN_CHUNK: u64 = 8 * BLOCK_SIZE;

const PAGED_OPEN_CONCURRENCY: usize = 4;

/// Ranges of one heavy sidecar closer than this are fetched as one.
const RANGE_COALESCE_GAP: u64 = 4096;

/// Range reads of one heavy sidecar issued at once (each still waits for
/// its query's [`FetchLimit`]).
const RANGE_FETCH_CONCURRENCY: usize = 16;

/// Object-store range reads one query may have in flight at once, across
/// every sidecar and segment it reads ([`FetchLimit`]).
pub const QUERY_RANGE_FETCH_CONCURRENCY: usize = 32;

/// One query's bound on its concurrent sidecar range reads
/// ([`LoadedCommit::fetch_ranges`]): however many sidecars and segments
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

/// The state of a mention as indexed graph reads gate on it (spec 01 §9.1).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct MentionGate {
    /// The node the mention resolves to at the commit.
    pub node: Option<NodeId>,
    /// Its lifecycle at the commit.
    pub lifecycle: Lifecycle,
    /// Erased, or created by a withdrawn batch.
    pub gone: bool,
}

/// The mentions of a commit that graph edges point at: which edge targets
/// which mention, and each mention's state at the commit.
#[derive(Clone, Debug, Default)]
pub struct MentionIndex {
    edge_mention: HashMap<EdgeId, MentionId>,
    state: HashMap<MentionId, MentionGate>,
}

impl MentionIndex {
    /// The mention an edge targets, if any.
    #[must_use]
    #[inline]
    pub fn edge_mention(&self, edge: EdgeId) -> Option<MentionId> {
        self.edge_mention.get(&edge).copied()
    }

    /// A mention's state at the commit (`None`: no state row).
    #[must_use]
    #[inline]
    pub fn gate(&self, mention: MentionId) -> Option<MentionGate> {
        self.state.get(&mention).copied()
    }
}

/// An edge a segment's `graph.out` indexes, with the state it is indexed
/// at: what an edge scan filters on.
#[derive(Copy, Clone, Debug)]
pub(crate) struct EdgeHead {
    pub id: EdgeId,
    pub ord: u32,
    pub valid_from: Day,
    pub valid_to: Day,
    pub asserted_at: Assertion,
    pub end_asserted_at: Assertion,
    pub acl: u32,
    pub flags: u32,
    pub kind: u16,
    pub lifecycle: Lifecycle,
    pub tier: u8,
}

impl EdgeHead {
    fn of_entry(id: EdgeId, e: &GraphEntry) -> Self {
        Self {
            id,
            ord: e.edge_ord,
            valid_from: e.valid_from,
            valid_to: e.valid_to,
            asserted_at: e.asserted_at,
            end_asserted_at: e.end_asserted_at,
            acl: e.acl_set_id,
            flags: e.flags,
            kind: e.kind,
            lifecycle: e.lifecycle_state(),
            tier: e.tier,
        }
    }
}

/// The `mentions` rows of one segment, reduced to what a mention scan
/// filters on, with the segment's `mention_state`, `withdrawals` and
/// mention `erasures` rows.
#[derive(Debug, Default)]
pub(crate) struct SegmentMentions {
    content: Vec<MentionContent>,
    states: Vec<MentionStateHead>,
    batches: Vec<String>,
    withdrawn: Vec<String>,
    erased: Vec<MentionId>,
}

#[derive(Copy, Clone, Debug)]
struct MentionContent {
    id: MentionId,
    pos: u64,
    version: VersionId,
    kind: Option<u16>,
}

#[derive(Copy, Clone, Debug)]
struct MentionStateHead {
    id: MentionId,
    tx: Tx,
    node: Option<NodeId>,
    lifecycle: Lifecycle,
    confidence: u16,
    batch: usize,
}

/// A mention as a mention scan filters it: the version its span lies in,
/// the pack position of its `expected_kind`, and its state at the commit.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) struct MentionHead {
    pub id: MentionId,
    pub version: VersionId,
    pub kind: Option<u16>,
    pub node: Option<NodeId>,
    pub lifecycle: Lifecycle,
    pub confidence: u16,
}

/// A mention of a commit with the segment and row of its content.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) struct CatalogMention {
    pub head: MentionHead,
    pub seg: usize,
    pub pos: u64,
}

fn build_mention_catalog(tables: &[&SegmentMentions]) -> Box<[CatalogMention]> {
    let mut content: BTreeMap<MentionId, (usize, MentionContent)> = BTreeMap::new();
    let mut first: HashMap<MentionId, (Tx, usize, &str)> = HashMap::new();
    let mut latest: HashMap<MentionId, (Tx, usize, MentionStateHead)> = HashMap::new();
    let mut withdrawn: HashSet<&str> = HashSet::new();
    let mut erased: HashSet<MentionId> = HashSet::new();
    for (si, t) in tables.iter().enumerate() {
        for c in &t.content {
            content.entry(c.id).or_insert((si, *c));
        }
        for r in &t.states {
            let batch = t.batches.get(r.batch).map_or("", String::as_str);
            let f = first.entry(r.id).or_insert((r.tx, si, batch));
            if (r.tx, si) < (f.0, f.1) {
                *f = (r.tx, si, batch);
            }
            let l = latest.entry(r.id).or_insert((r.tx, si, *r));
            if (r.tx, si) >= (l.0, l.1) {
                *l = (r.tx, si, *r);
            }
        }
        withdrawn.extend(t.withdrawn.iter().map(String::as_str));
        erased.extend(t.erased.iter().copied());
    }
    content
        .into_iter()
        .filter_map(|(id, (seg, c))| {
            let &(_, _, st) = latest.get(&id)?;
            if erased.contains(&id) || first.get(&id).is_some_and(|f| withdrawn.contains(f.2)) {
                return None;
            }
            Some(CatalogMention {
                head: MentionHead {
                    id,
                    version: c.version,
                    kind: c.kind,
                    node: st.node,
                    lifecycle: st.lifecycle,
                    confidence: st.confidence,
                },
                seg,
                pos: c.pos,
            })
        })
        .collect()
}

/// The merged redirect table of a commit (spec 01 §9.2): every node's
/// final survivor and, per survivor, the nodes redirected to it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RedirectTable {
    survivor: BTreeMap<NodeId, NodeId>,
    redirected_from: BTreeMap<NodeId, Vec<NodeId>>,
}

impl RedirectTable {
    /// Builds the table from each node's current `redirect_to`. Chains
    /// resolve to the final node; a cycle (never admitted by the committer)
    /// stops at the first repeated node.
    #[must_use]
    pub fn from_targets(targets: &BTreeMap<NodeId, NodeId>) -> Self {
        let mut survivor = BTreeMap::new();
        let mut redirected_from: BTreeMap<NodeId, Vec<NodeId>> = BTreeMap::new();
        let mut seen = BTreeSet::new();
        for &start in targets.keys() {
            seen.clear();
            let mut cur = start;
            while seen.insert(cur) {
                match targets.get(&cur) {
                    Some(&next) => cur = next,
                    None => break,
                }
            }
            if cur != start {
                survivor.insert(start, cur);
                redirected_from.entry(cur).or_default().push(start);
            }
        }
        for v in redirected_from.values_mut() {
            v.sort_unstable();
        }
        Self {
            survivor,
            redirected_from,
        }
    }

    /// The final survivor of `node` (itself when not redirected).
    #[must_use]
    #[inline]
    pub fn resolve(&self, node: NodeId) -> NodeId {
        self.survivor.get(&node).copied().unwrap_or(node)
    }

    /// The nodes redirected (directly or through a chain) to `survivor`,
    /// sorted by ID.
    #[inline]
    pub fn redirected_from(&self, survivor: NodeId) -> &[NodeId] {
        self.redirected_from
            .get(&survivor)
            .map_or(&[][..], Vec::as_slice)
    }

    /// `survivor` and every node redirected to it.
    #[must_use]
    pub fn members(&self, survivor: NodeId) -> Vec<NodeId> {
        self.members_iter(survivor).collect()
    }

    /// [`RedirectTable::members`] without the allocation, for hot loops
    /// (`mem-reuse-collections`): `survivor`, then the redirected nodes in
    /// ID order.
    #[inline]
    pub(crate) fn members_iter(&self, survivor: NodeId) -> impl Iterator<Item = NodeId> + '_ {
        std::iter::once(survivor).chain(self.redirected_from(survivor).iter().copied())
    }

    /// Whether any redirect exists.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.survivor.is_empty()
    }
}

/// One adopted commit, ready to serve reads.
#[derive(Clone, Debug)]
pub struct LoadedCommit {
    /// The manifest.
    pub manifest: Arc<Manifest>,
    /// Its hash.
    pub manifest_sha256: Sha256,
    /// The pack in force.
    pub pack: Arc<DomainPack>,
    /// The pack's compiled analyzers.
    pub analyzers: Arc<PackAnalyzers>,
    /// Live segments, in manifest order.
    pub segments: Vec<Arc<LoadedSegment>>,
    /// Every ACL set.
    pub acl_sets: BTreeMap<AclSetId, AclSet>,
    acl_index: Arc<AclIndex>,
    /// The merged redirect table.
    pub redirects: Arc<RedirectTable>,
    /// Lexical statistics (the manifest's, plus an overlay's delta).
    pub lexical_stats: BTreeMap<String, LexicalFieldStats>,
    /// The overlay this commit view includes, if any.
    pub overlay: Option<BatchId>,
    /// The mention index, built on the first graph read.
    mentions: Arc<OnceCell<Option<Arc<MentionIndex>>>>,
    /// Every mention with its state, built on the first mention scan.
    mention_catalog: Arc<OnceCell<Box<[CatalogMention]>>>,
    /// Erased nodes (`true`: the whole node, `false`: its attributes),
    /// read from the `erasures` rows on first use.
    erased_nodes: Arc<OnceCell<Arc<BTreeMap<NodeId, bool>>>>,
    store: Arc<DatabaseStore>,
}

fn index_file<'a>(entry: &'a SegmentEntry, name: &str) -> Result<&'a IndexFileRef> {
    entry
        .index
        .iter()
        .find(|f| f.name == name)
        .ok_or_else(|| NormaError::corrupt(format!("segment {} has no {name} sidecar", entry.id)))
}

fn file_ref(f: &IndexFileRef) -> FileRef {
    FileRef::new(f.path.clone(), f.size, f.sha256)
}

/// The rows of `table` of an in-memory segment as one record batch.
fn memory_batch(data: &SegmentData, table: &str) -> Result<Option<RecordBatch>> {
    Ok(Some(match table {
        "nodes" => rows_to_batch(&data.nodes)?,
        "versions" => rows_to_batch(&data.versions)?,
        "text_blocks" => rows_to_batch(&data.text_blocks)?,
        "passages" => rows_to_batch(&data.passages)?,
        "edges" => rows_to_batch(&data.edges)?,
        "mentions" => rows_to_batch(&data.mentions)?,
        "mention_state" => rows_to_batch(&data.mention_state)?,
        "acl_sets" => rows_to_batch(&data.acl_sets)?,
        "erasures" => rows_to_batch(&data.erasures)?,
        "withdrawals" => rows_to_batch(&data.withdrawals)?,
        _ => return Ok(None),
    }))
}

/// Every row of `table` of a segment (empty when the segment has none).
async fn scan_table<R: CanonicalRow>(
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
    let fmt = FormatRegistry::default().get(&format)?;
    Ok(batches_to_rows(&fmt.scan(&bytes, None, None)?)?)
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
async fn read_node_rows(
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

fn pick_nodes(rows: Vec<NodeRow>, wanted: &BTreeSet<NodeId>) -> BTreeMap<NodeId, NodeRow> {
    let mut out = BTreeMap::new();
    for r in rows {
        if wanted.contains(&r.node_id) {
            out.entry(r.node_id).or_insert(r);
        }
    }
    out
}

fn memory_nodes(rows: &[NodeRow], wanted: &BTreeSet<NodeId>) -> BTreeMap<NodeId, NodeRow> {
    wanted
        .iter()
        .filter_map(|&id| {
            let p = rows.binary_search_by_key(&id, |r| r.node_id).ok()?;
            rows.get(p).map(|r| (id, r.clone()))
        })
        .collect()
}

/// The pack and analyzers of an earlier commit, reused when the pack hash
/// is unchanged.
pub type PriorPack = (Arc<DomainPack>, Arc<PackAnalyzers>);

impl LoadedCommit {
    /// Adopts `manifest`: reads the pack, verifies and pins the light
    /// sidecars of every live segment under the manifest's hash, decodes
    /// the ACL sets and merges the redirect table. Heavy sidecars are read
    /// on first use.
    ///
    /// # Errors
    ///
    /// Fails when the pack, a sidecar or a canonical table cannot be read,
    /// verified or decoded.
    pub async fn load(
        store: Arc<DatabaseStore>,
        manifest: Arc<Manifest>,
        manifest_sha256: Sha256,
    ) -> Result<Self> {
        Self::load_incremental(store, manifest, manifest_sha256, &HashMap::new(), None).await
    }

    /// Adopts `manifest`, reusing every segment of `prior_segments` whose
    /// `(id, patch hash, layout epoch)` is unchanged (its files are pinned
    /// again under the new manifest's hash, so releasing the old manifest
    /// never drops them), and `prior_pack` when the pack hash is unchanged.
    /// Only new or newly patched segments are read and decoded; a segment
    /// whose only change is its patch keeps its sidecars and reads the new
    /// patch alone.
    ///
    /// # Errors
    ///
    /// As [`LoadedCommit::load`].
    pub async fn load_incremental(
        store: Arc<DatabaseStore>,
        manifest: Arc<Manifest>,
        manifest_sha256: Sha256,
        prior_segments: &HashMap<SegmentKey, Arc<LoadedSegment>>,
        prior_pack: Option<PriorPack>,
    ) -> Result<Self> {
        let (pack, analyzers, pack_reused) = match prior_pack {
            Some((p, a)) if p.hash() == manifest.pack.sha256 => (p, a, true),
            _ => {
                let pack = Arc::new(store.read_pack(&manifest.pack).await?);
                let analyzers = Arc::new(PackAnalyzers::compile(&pack)?);
                (pack, analyzers, false)
            }
        };
        let epoch = manifest.layout_epoch;
        let mut loads = Vec::with_capacity(manifest.segments.len());
        for entry in &manifest.segments {
            let (store, pack) = (&store, &pack);
            loads.push(async move {
                let key = (entry.id, entry.patch.as_ref().map(|p| p.sha256), epoch);
                Ok::<_, NormaError>(match prior_segments.get(&key) {
                    Some(prior) if prior.entry == *entry && !prior.is_in_memory() => {
                        repin(store, manifest_sha256, prior).await?;
                        Arc::clone(prior)
                    }
                    _ => {
                        let same_files = prior_segments.values().find(|p| {
                            p.entry.id == entry.id
                                && p.layout_epoch == epoch
                                && !p.is_in_memory()
                                && p.entry.index == entry.index
                                && p.entry.canonical == entry.canonical
                        });
                        match same_files {
                            Some(prior) => Arc::new(
                                repatch_segment(store, manifest_sha256, prior, entry).await?,
                            ),
                            None => Arc::new(
                                load_segment(store, pack, manifest_sha256, epoch, entry).await?,
                            ),
                        }
                    }
                })
            });
        }
        let segments: Vec<Arc<LoadedSegment>> = futures::stream::iter(loads)
            .buffered(SEGMENT_LOAD_CONCURRENCY)
            .try_collect()
            .await?;
        let mut commit = Self {
            lexical_stats: manifest.lexical_stats.clone(),
            manifest,
            manifest_sha256,
            pack,
            analyzers,
            segments,
            acl_sets: BTreeMap::new(),
            acl_index: Arc::new(AclIndex::default()),
            redirects: Arc::new(RedirectTable::default()),
            overlay: None,
            mentions: Arc::new(OnceCell::new()),
            mention_catalog: Arc::new(OnceCell::new()),
            erased_nodes: Arc::new(OnceCell::new()),
            store,
        };
        let wal = commit.manifest.wal.clone();
        for w in &wal {
            let key = (w.id, Some(w.data.sha256), epoch);
            let seg = match prior_segments.get(&key) {
                Some(prior) if pack_reused && prior.is_wal() => Arc::clone(prior),
                _ => Arc::new(Box::pin(commit.adopt_wal(w)).await?),
            };
            let pos = commit.segments.partition_point(|s| s.entry.id < w.id);
            commit.segments.insert(pos, seg);
        }
        if !wal.is_empty() {
            Box::pin(commit.layer_wal_patches()).await?;
        }
        commit.acl_sets = commit.merge_acl_sets()?;
        commit.acl_index = Arc::new(AclIndex::new(&commit.acl_sets));
        commit.redirects = Arc::new(commit.merge_redirects());
        Ok(commit)
    }

    /// The store.
    #[must_use]
    pub fn store(&self) -> &Arc<DatabaseStore> {
        &self.store
    }

    /// The database settings of the manifest.
    #[must_use]
    pub fn settings(&self) -> &DbSettings {
        &self.manifest.settings
    }

    /// The pinned commit.
    #[must_use]
    pub fn tx(&self) -> Tx {
        self.manifest.tx
    }

    /// The label → ACL-set inverted index of [`LoadedCommit::acl_sets`].
    #[must_use]
    #[inline]
    pub fn acl_index(&self) -> &AclIndex {
        &self.acl_index
    }

    /// The reuse keys of the live segments built from store files.
    pub fn segment_map(&self) -> impl Iterator<Item = (SegmentKey, &Arc<LoadedSegment>)> + '_ {
        self.segments
            .iter()
            .filter(|s| !s.is_in_memory() || s.is_wal())
            .map(|s| (s.key(), s.unlayered.as_ref().unwrap_or(s)))
    }

    /// The live write-ahead log entries, as adopted.
    pub fn wal_segments(&self) -> impl Iterator<Item = &Arc<LoadedSegment>> + '_ {
        self.segments.iter().filter(|s| s.is_wal())
    }

    async fn wal_edge_row(&self, eid: EdgeId) -> Result<Option<EdgeRow>> {
        let limit = FetchLimit::default();
        for (i, s) in self.segments.iter().enumerate() {
            if !s.may_hold_edge_row(eid.get()) {
                continue;
            }
            let plan = s.rows.canonical_edge_pages([eid]);
            let pages = self.eck_pages(i, &plan, &limit).await?;
            if let Some(row) = s.rows.find_canonical_edge_row(eid, &pages)? {
                let rows: Vec<EdgeRow> = self.take_rows(i, "edges", &[u64::from(row)]).await?;
                return Ok(rows.into_iter().next());
            }
        }
        Ok(None)
    }

    async fn wal_node_rows(&self, ids: &BTreeSet<NodeId>) -> Result<BTreeMap<NodeId, NodeRow>> {
        let mut out = BTreeMap::new();
        for (i, s) in self.segments.iter().enumerate() {
            let Some([lo, hi]) = s.entry.ids.node else {
                continue;
            };
            let want: Vec<NodeId> = ids
                .iter()
                .copied()
                .filter(|n| !out.contains_key(n) && lo <= n.get() && n.get() <= hi)
                .collect();
            if want.is_empty() {
                continue;
            }
            for (k, v) in self.read_nodes(i, &want).await? {
                out.entry(k).or_insert(v);
            }
        }
        Ok(out)
    }

    async fn wal_mention_states(
        &self,
        ids: &BTreeSet<MentionId>,
        below: Tx,
    ) -> Result<BTreeMap<MentionId, MentionStateRow>> {
        let mut out: BTreeMap<MentionId, MentionStateRow> = BTreeMap::new();
        if ids.is_empty() {
            return Ok(out);
        }
        for s in &self.segments {
            for r in scan_table::<MentionStateRow>(&self.store, s, "mention_state").await? {
                if r.tx >= below || !ids.contains(&r.mention_id) {
                    continue;
                }
                match out.get(&r.mention_id) {
                    Some(cur) if cur.tx > r.tx => {}
                    _ => {
                        out.insert(r.mention_id, r);
                    }
                }
            }
        }
        Ok(out)
    }

    /// Builds the write-ahead log entry `w` in memory: its rows from
    /// `wal/<id>.parquet` (verified), its sidecars against the standalone
    /// context read from the segments already adopted.
    async fn adopt_wal(&self, w: &WalEntry) -> Result<LoadedSegment> {
        let data = load_wal_data(&self.store, w).await?;
        let mut ctx = WalBuildContext::default();
        for e in wal_needed_edges(&data) {
            if let Some(row) = self.wal_edge_row(e).await? {
                ctx.edges.insert(e, row);
            }
        }
        let mentions = wal_needed_mentions(&data, &ctx.edges);
        ctx.mention_states = self.wal_mention_states(&mentions, w.tx).await?;
        let nodes = wal_needed_nodes(&data, &ctx.edges, &ctx.mention_states);
        ctx.nodes = self.wal_node_rows(&nodes).await?;
        let pack = Arc::clone(&self.pack);
        let analyzers = Arc::clone(&self.analyzers);
        let epoch = self.manifest.layout_epoch;
        let id = w.id;
        let built = tokio::task::spawn_blocking(move || {
            build_wal_segment(&pack, &analyzers, epoch, id, data, &ctx)
        })
        .await
        .map_err(|e| {
            NormaError::new(
                ErrorCode::Unavailable,
                format!("the WAL build task failed: {e}"),
            )
        })??;
        if built.sidecars.zone != w.zone {
            tracing::warn!(wal = %w.id, "the zone map built for a WAL entry differs from its manifest entry");
        }
        let mut seg = memory_segment(&self.pack, epoch, w.tx, w.id, built.data, &built.sidecars)?;
        seg.entry.zone = w.zone.clone();
        seg.wal_sha = Some(w.data.sha256);
        Ok(seg)
    }

    /// Layers the delta patch of every write-ahead log entry, in log
    /// order, onto the segments it targets (spec 04 §12): a target that
    /// is no longer live is skipped, and so is a stored segment whose own
    /// cumulative patch is at or after the entry's commit.
    async fn layer_wal_patches(&mut self) -> Result<()> {
        let manifest = Arc::clone(&self.manifest);
        let limit = FetchLimit::default();
        for w in &manifest.wal {
            let Some(p) = &w.delta_patch else {
                continue;
            };
            let bytes = self
                .store
                .read_file(&FileRef::new(p.path.clone(), p.size, p.sha256))
                .await?;
            let parsed = DeltaPatchSidecar::parse(bytes, self.pack.hash())?;
            if parsed.tx() != w.tx || parsed.wal_id() != w.id {
                return Err(NormaError::corrupt(format!(
                    "the delta patch of WAL entry {} belongs to entry {} at tx {}",
                    w.id,
                    parsed.wal_id(),
                    parsed.tx()
                )));
            }
            for target in parsed.touched_segments() {
                let Ok(i) = self.segments.binary_search_by_key(&target, |s| s.entry.id) else {
                    continue;
                };
                let s = Arc::clone(&self.segments[i]);
                if !s.is_wal() && s.patch.tx.is_some_and(|t| t >= w.tx) {
                    continue;
                }
                let mut c = LoadedSegment::clone(&s);
                if c.unlayered.is_none() {
                    c.unlayered = Some(Arc::clone(&s));
                }
                for o in parsed.overrides_for_segment(target) {
                    let ord = c.rows.find_version_ord(o.version_id).ok_or_else(|| {
                        NormaError::corrupt(format!(
                            "delta patch of WAL entry {} names version {} absent from segment {target}",
                            w.id, o.version_id
                        ))
                    })?;
                    c.patch.vords.insert(ord.get());
                    c.patch.overrides.insert(
                        ord.get(),
                        PatchOverride {
                            ord,
                            state: o.state,
                            shadows: o.shadows.clone(),
                        },
                    );
                }
                let tombs = parsed.tombstones_for_segment(target);
                if !tombs.is_empty() {
                    let plan = c.rows.edge_ord_pages(tombs.iter().map(|t| t.edge_id));
                    let pages = self.eid_pages(i, &plan, &limit).await?;
                    for t in tombs {
                        let ord = c.rows.find_edge_ord(t.edge_id, &pages)?.ok_or_else(|| {
                            NormaError::corrupt(format!(
                                "delta patch of WAL entry {} names edge {} absent from segment {target}",
                                w.id, t.edge_id
                            ))
                        })?;
                        c.patch.tombstones.insert(ord.get());
                    }
                }
                self.segments[i] = Arc::new(c);
            }
        }
        Ok(())
    }

    pub(crate) fn merge_acl_sets(&self) -> Result<BTreeMap<AclSetId, AclSet>> {
        let mut out = BTreeMap::new();
        for seg in &self.segments {
            for r in seg.acl_rows.iter() {
                let set = AclSet::new(r.allow.clone(), r.deny.clone())?;
                out.insert(r.acl_set_id, set);
            }
        }
        Ok(out)
    }

    pub(crate) fn merge_redirects(&self) -> RedirectTable {
        let mut latest: BTreeMap<NodeId, (Tx, Option<NodeId>)> = BTreeMap::new();
        for seg in &self.segments {
            for r in seg.rows.redirects() {
                let slot = latest.entry(r.node_id).or_insert((r.tx, r.redirect_to));
                if r.tx >= slot.0 {
                    *slot = (r.tx, r.redirect_to);
                }
            }
        }
        let targets = latest
            .into_iter()
            .filter_map(|(n, (_, to))| to.map(|t| (n, t)))
            .collect();
        RedirectTable::from_targets(&targets)
    }

    async fn open_index(&self, seg: &LoadedSegment, name: &str) -> Result<NrmxSections> {
        let f = file_ref(index_file(&seg.entry, name)?);
        open_sections(&self.store, &f, false).await
    }

    /// The verified `eid` pages of segment `seg` that `plan` names.
    ///
    /// # Errors
    ///
    /// `corrupt` when a page cannot be read or fails verification, and
    /// store errors.
    pub async fn eid_pages(
        &self,
        seg: usize,
        plan: &PagePlan,
        limit: &FetchLimit,
    ) -> Result<PageSet> {
        let s = self.segment(seg)?;
        let ranges = s.rows.eid_fetch_ranges(plan)?;
        let fetched = self.fetch_ranges(seg, "rows", ranges, limit).await?;
        s.rows.load_eid_pages(plan, &fetched)
    }

    /// The verified `eck` pages of segment `seg` that `plan` names.
    ///
    /// # Errors
    ///
    /// `corrupt` when a page cannot be read or fails verification, and
    /// store errors.
    pub async fn eck_pages(
        &self,
        seg: usize,
        plan: &PagePlan,
        limit: &FetchLimit,
    ) -> Result<PageSet> {
        let s = self.segment(seg)?;
        let ranges = s.rows.eck_fetch_ranges(plan)?;
        let fetched = self.fetch_ranges(seg, "rows", ranges, limit).await?;
        s.rows.load_eck_pages(plan, &fetched)
    }

    /// The verified `ustr` pages of segment `seg` that `plan` names.
    ///
    /// # Errors
    ///
    /// `corrupt` when a page cannot be read or fails verification, and
    /// store errors.
    pub async fn uri_pages(
        &self,
        seg: usize,
        plan: &PagePlan,
        limit: &FetchLimit,
    ) -> Result<PageSet> {
        let s = self.segment(seg)?;
        let ranges = s.uri.fetch_ranges(plan)?;
        let fetched = self.fetch_ranges(seg, "uri", ranges, limit).await?;
        s.uri.load_pages(plan, &fetched)
    }

    /// The verified `dlen` pages of the lexical sidecar of `field` in
    /// segment `seg` that `plan` names (none when its `dlen` is resident).
    ///
    /// # Errors
    ///
    /// `corrupt` when the sidecar is not loaded or a page cannot be read or
    /// fails verification, and store errors.
    pub async fn dlen_pages(
        &self,
        seg: usize,
        field: &str,
        plan: &PagePlan,
        limit: &FetchLimit,
    ) -> Result<PageSet> {
        let lx = self
            .segment(seg)?
            .lexical_loaded(field)
            .ok_or_else(|| NormaError::corrupt("lexical sidecar not loaded"))?;
        let ranges = lx.dlen_fetch_ranges(plan)?;
        let fetched = self
            .fetch_ranges(seg, &format!("lexical.{field}"), ranges, limit)
            .await?;
        lx.load_dlen_pages(plan, &fetched)
    }

    /// Reads verified byte ranges of the heavy sidecar `name` (`graph.out`,
    /// `vector.<space>`, …) of segment `seg`, for a lazy reader: neighbouring
    /// ranges are coalesced, and every byte is checked against the file's
    /// SHA-256 through the cache ([`Verification::FullFile`]) before it is
    /// returned. No ranges, no read (always the case for a segment built in
    /// memory, whose sidecars are resident). Every read waits for its
    /// permits from `limit`, the calling query's bound on concurrent reads.
    ///
    /// # Errors
    ///
    /// `corrupt` when the segment has no such sidecar or the bytes fail
    /// verification, `invalid_request` for a range outside the file, and
    /// store errors.
    pub async fn fetch_ranges(
        &self,
        seg: usize,
        name: &str,
        ranges: Vec<Range<u64>>,
        limit: &FetchLimit,
    ) -> Result<FetchedRanges> {
        if ranges.is_empty() {
            return Ok(FetchedRanges::new());
        }
        let s = self.segment(seg)?;
        let f = file_ref(index_file(&s.entry, name)?);
        fetch_ranges(&self.store, &f, ranges, limit).await
    }

    /// A graph sidecar of segment `seg`, read and decoded on first use.
    ///
    /// Concurrent first uses share one read: later callers wait for the
    /// first (`OnceCell::get_or_try_init`) instead of each reading and
    /// decoding the sidecar. A failed read leaves the cell empty, so a later
    /// call retries.
    ///
    /// # Errors
    ///
    /// Fails when `seg` is out of range or the sidecar cannot be read or
    /// decoded.
    pub async fn graph(&self, seg: usize, dir: Direction) -> Result<&LazyGraphSidecar> {
        let s = self.segment(seg)?;
        let (cell, name) = match dir {
            Direction::Out => (&s.heavy.graph_out, "graph.out"),
            Direction::In => (&s.heavy.graph_in, "graph.in"),
        };
        cell.get_or_try_init(|| async {
            LazyGraphSidecar::from_sections(&self.open_index(s, name).await?)
        })
        .await
    }

    /// Loads the graph sidecars of every segment in direction `dir`,
    /// at most `SEGMENT_LOAD_CONCURRENCY` reads at a time.
    ///
    /// # Errors
    ///
    /// Fails when a sidecar cannot be read or decoded.
    pub async fn ensure_graph(&self, dir: Direction) -> Result<()> {
        let mut loads = Vec::with_capacity(self.segments.len());
        for i in 0..self.segments.len() {
            loads.push(async move { self.graph(i, dir).await.map(drop) });
        }
        futures::stream::iter(loads)
            .buffer_unordered(SEGMENT_LOAD_CONCURRENCY)
            .try_collect::<Vec<()>>()
            .await?;
        Ok(())
    }

    /// The vector sidecar of `space` in segment `seg`, read on first use;
    /// `None` when the pack has no such space.
    ///
    /// # Errors
    ///
    /// Fails when `seg` is out of range or the sidecar cannot be read or
    /// decoded.
    pub async fn vector(&self, seg: usize, space: &str) -> Result<Option<&LazyVectorSidecar>> {
        let s = self.segment(seg)?;
        let Some(cell) = s.heavy.vectors.get(space) else {
            return Ok(None);
        };
        cell.get_or_try_init(|| async {
            let name = format!("vector.{space}");
            LazyVectorSidecar::from_sections(&self.open_index(s, &name).await?)
        })
        .await
        .map(Some)
    }

    /// The lexical sidecar of `field` in segment `seg`, read on first use;
    /// `None` when the pack has no such field.
    ///
    /// # Errors
    ///
    /// Fails when `seg` is out of range or the sidecar cannot be read or
    /// decoded.
    pub async fn lexical(&self, seg: usize, field: &str) -> Result<Option<&LazyLexicalSidecar>> {
        let s = self.segment(seg)?;
        let Some(cell) = s.heavy.lexical.get(field) else {
            return Ok(None);
        };
        cell.get_or_try_init(|| async {
            let f = file_ref(index_file(&s.entry, &format!("lexical.{field}"))?);
            let page = f.size > self.store.cache().config().small_file_limit;
            let sections = open_sections(&self.store, &f, page).await?;
            open_paged(&self.store, &f, LazyLexicalSidecar::opener(&sections)?).await
        })
        .await
        .map(Some)
    }

    fn segment(&self, seg: usize) -> Result<&LoadedSegment> {
        self.segments
            .get(seg)
            .map(AsRef::as_ref)
            .ok_or_else(|| NormaError::corrupt("segment index out of range"))
    }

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

    /// The mention index (spec 01 §9.1), built on first use from the `ment`
    /// sections of `graph.out` and, only when some edge targets a mention,
    /// the `mention_state`, `withdrawals` and `erasures` rows. `None` when
    /// no live edge targets a mention.
    ///
    /// # Errors
    ///
    /// Fails when a `graph.out` sidecar or a mention table cannot be read
    /// or holds an invalid record.
    pub async fn mention_index(&self) -> Result<Option<&MentionIndex>> {
        let idx = self
            .mentions
            .get_or_try_init(|| self.build_mention_index())
            .await?;
        Ok(idx.as_deref())
    }

    /// The mention index, if already built.
    #[must_use]
    pub fn mention_index_cached(&self) -> Option<&MentionIndex> {
        self.mentions.get().and_then(|o| o.as_deref())
    }

    async fn build_mention_index(&self) -> Result<Option<Arc<MentionIndex>>> {
        self.ensure_graph(Direction::Out).await?;
        let limit = FetchLimit::default();
        let mut plans = Vec::with_capacity(self.segments.len());
        for s in &self.segments {
            let g = s
                .heavy
                .graph_out
                .get()
                .ok_or_else(|| NormaError::corrupt("graph.out not loaded"))?;
            let ords = g
                .mention_records()
                .chunks_exact(12)
                .filter_map(|rec| rec.last_chunk::<4>())
                .map(|o| EdgeOrd::new(u32::from_le_bytes(*o)))
                .filter(|_| s.rows.is_paged());
            plans.push(s.rows.edge_id_pages(ords));
        }
        let mut reads = Vec::with_capacity(plans.len());
        for (si, plan) in plans.iter().enumerate() {
            let limit = &limit;
            reads.push(async move { self.eid_pages(si, plan, limit).await });
        }
        let pages: Vec<PageSet> = futures::stream::iter(reads)
            .buffered(SEGMENT_LOAD_CONCURRENCY)
            .try_collect()
            .await?;
        let mut edge_mention = HashMap::new();
        for (s, pages) in self.segments.iter().zip(&pages) {
            let g = s
                .heavy
                .graph_out
                .get()
                .ok_or_else(|| NormaError::corrupt("graph.out not loaded"))?;
            for rec in g.mention_records().chunks_exact(12) {
                let (Some(&m), Some(&o)) = (rec.first_chunk::<8>(), rec.last_chunk::<4>()) else {
                    return Err(NormaError::corrupt("short ment record in graph.out"));
                };
                let mention = MentionId::new(u64::from_le_bytes(m))
                    .ok_or_else(|| NormaError::corrupt("mention 0 in graph.out"))?;
                let ord = EdgeOrd::new(u32::from_le_bytes(o));
                let eid = s.rows.edge_id(ord, pages)?.ok_or_else(|| {
                    NormaError::corrupt(format!("ment entry with unknown EdgeOrd {}", ord.get()))
                })?;
                edge_mention.insert(eid, mention);
            }
        }
        if edge_mention.is_empty() {
            return Ok(None);
        }
        let wanted: HashSet<MentionId> = edge_mention.values().copied().collect();
        let mut first: HashMap<MentionId, (Tx, usize, String)> = HashMap::new();
        let mut latest: HashMap<MentionId, (Tx, usize, MentionStateRow)> = HashMap::new();
        let mut withdrawn: HashSet<String> = HashSet::new();
        let mut erased: HashSet<u64> = HashSet::new();
        let mut scans = Vec::with_capacity(self.segments.len());
        for s in &self.segments {
            let store = &self.store;
            scans.push(async move {
                futures::future::try_join3(
                    scan_table::<MentionStateRow>(store, s, "mention_state"),
                    scan_table::<WithdrawalRow>(store, s, "withdrawals"),
                    scan_table::<ErasureRow>(store, s, "erasures"),
                )
                .await
            });
        }
        let tables: Vec<(Vec<MentionStateRow>, Vec<WithdrawalRow>, Vec<ErasureRow>)> =
            futures::stream::iter(scans)
                .buffered(SEGMENT_LOAD_CONCURRENCY)
                .try_collect()
                .await?;
        for (si, (rows, ws, es)) in tables.into_iter().enumerate() {
            for r in rows {
                if !wanted.contains(&r.mention_id) {
                    continue;
                }
                let f = first
                    .entry(r.mention_id)
                    .or_insert_with(|| (r.tx, si, r.batch_id.clone()));
                if (r.tx, si) < (f.0, f.1) {
                    *f = (r.tx, si, r.batch_id.clone());
                }
                match latest.get(&r.mention_id) {
                    Some(l) if (l.0, l.1) > (r.tx, si) => {}
                    _ => {
                        latest.insert(r.mention_id, (r.tx, si, r));
                    }
                }
            }
            withdrawn.extend(ws.into_iter().map(|w| w.batch_id));
            erased.extend(
                es.into_iter()
                    .filter(|e| e.target_type == "mention")
                    .map(|e| e.target_id),
            );
        }
        let state = latest
            .into_iter()
            .map(|(m, (_, _, row))| {
                let gone = erased.contains(&m.get())
                    || first.get(&m).is_some_and(|f| withdrawn.contains(&f.2));
                (
                    m,
                    MentionGate {
                        node: row.node_id,
                        lifecycle: row.lifecycle,
                        gone,
                    },
                )
            })
            .collect();
        Ok(Some(Arc::new(MentionIndex {
            edge_mention,
            state,
        })))
    }

    async fn segment_mentions<'a>(&self, seg: &'a LoadedSegment) -> Result<&'a SegmentMentions> {
        seg.heavy
            .mentions
            .get_or_try_init(|| async {
                let (content, states, ws, es) = futures::future::try_join4(
                    scan_table::<MentionRow>(&self.store, seg, "mentions"),
                    scan_table::<MentionStateRow>(&self.store, seg, "mention_state"),
                    scan_table::<WithdrawalRow>(&self.store, seg, "withdrawals"),
                    scan_table::<ErasureRow>(&self.store, seg, "erasures"),
                )
                .await?;
                let kind = |name: Option<&str>| {
                    name.and_then(|k| self.pack.node_kind_index(k))
                        .and_then(|i| u16::try_from(i).ok())
                };
                let mut batch_ids: BTreeMap<String, usize> = BTreeMap::new();
                let mut heads = Vec::with_capacity(states.len());
                for r in states {
                    let next = batch_ids.len();
                    heads.push(MentionStateHead {
                        id: r.mention_id,
                        tx: r.tx,
                        node: r.node_id,
                        lifecycle: r.lifecycle,
                        confidence: r.confidence,
                        batch: *batch_ids.entry(r.batch_id).or_insert(next),
                    });
                }
                let mut batches = vec![String::new(); batch_ids.len()];
                for (b, i) in batch_ids {
                    if let Some(slot) = batches.get_mut(i) {
                        *slot = b;
                    }
                }
                Ok::<_, NormaError>(SegmentMentions {
                    content: (0u64..)
                        .zip(content)
                        .map(|(pos, r)| MentionContent {
                            id: r.mention_id,
                            pos,
                            version: r.span.version_id,
                            kind: kind(r.expected_kind.as_deref()),
                        })
                        .collect(),
                    states: heads,
                    batches,
                    withdrawn: ws.into_iter().map(|w| w.batch_id).collect(),
                    erased: es
                        .into_iter()
                        .filter(|e| e.target_type == TargetType::Mention.as_str())
                        .filter_map(|e| MentionId::new(e.target_id))
                        .collect(),
                })
            })
            .await
    }

    /// Every mention of the commit with its state (spec 01 §9.1), sorted
    /// by ID, built on first use from the `mentions`, `mention_state`,
    /// `withdrawals` and `erasures` rows of every segment; each segment's
    /// rows are read once and kept, reduced, with the segment.
    pub(crate) async fn mention_catalog(&self) -> Result<&[CatalogMention]> {
        let c = self
            .mention_catalog
            .get_or_try_init(|| async {
                let mut reads = Vec::with_capacity(self.segments.len());
                for s in &self.segments {
                    reads.push(self.segment_mentions(s));
                }
                let tables: Vec<&SegmentMentions> = futures::stream::iter(reads)
                    .buffered(SEGMENT_LOAD_CONCURRENCY)
                    .try_collect()
                    .await?;
                Ok::<_, NormaError>(build_mention_catalog(&tables))
            })
            .await?;
        Ok(c)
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
        let mut start = 0;
        while start < n {
            let end = start.saturating_add(EDGE_HEAD_CHUNK).min(n);
            let fetched = match g.entries_fetch_range(start..end)? {
                None => FetchedRanges::new(),
                Some(r) => self.fetch_ranges(si, "graph.out", vec![r], &limit).await?,
            };
            for e in g.entries(start..end, &fetched)? {
                let id = s.rows.edge_id(e.edge_ord(), &pages)?.ok_or_else(|| {
                    NormaError::corrupt(format!("graph entry with unknown EdgeOrd {}", e.edge_ord))
                })?;
                heads.push(EdgeHead::of_entry(id, &e));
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

/// Opens a heavy sidecar lazily: reads and parses its header and section
/// table, then reads every section but the large ones
/// ([`remote_sections`]), each checked against the file's SHA-256 through
/// the cache and against its table CRC32C, and copied out so it does not
/// keep a cache block alive.
///
/// The first read of a file larger than the cache's small-file limit
/// streams it whole once to record its block digests (spec 07 §6). That
/// read is a filling one ([`DatabaseStore::read_range_filling`]): when the
/// file fits the cache's fill budget, every verified block of the stream
/// goes to the cache ring, so the range reads that follow (one per stage-4
/// step of a graph traversal, say) are ring hits instead of one
/// object-store round trip each. Over budget, only the blocks read stay in
/// the ring. Either way the reader holds only its resident sections.
///
/// With `page`, the sections a lazy reader pages ([`paged_sections`]) stay
/// in the file too, for [`open_paged`] to stream.
async fn open_sections(store: &DatabaseStore, f: &FileRef, page: bool) -> Result<NrmxSections> {
    let read = |r: Range<u64>| store.read_range(f, r, &Verification::FullFile);
    let head = store
        .read_range_filling(f, 0..f.size.min(SIDECAR_PREFIX_READ))
        .await?;
    let header = NrmxLayout::parse_header(&head)?;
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

async fn open_paged<O: PagedOpen>(
    store: &DatabaseStore,
    f: &FileRef,
    mut opener: O,
) -> Result<O::Reader> {
    let ranges = opener.stream_ranges(PAGED_OPEN_CHUNK);
    let mut reads = Vec::with_capacity(ranges.len());
    for r in ranges {
        reads.push(async move {
            let b = store
                .read_range(f, r.clone(), &Verification::FullFile)
                .await?;
            Ok::<_, NormaError>((r, b))
        });
    }
    let mut stream = futures::stream::iter(reads).buffered(PAGED_OPEN_CONCURRENCY);
    while let Some((r, b)) = stream.try_next().await? {
        opener.feed(r, &b)?;
    }
    opener.finish()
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
    let sections = open_sections(store, &f, true).await?;
    open_paged(store, &f, LazyRowsSidecar::opener(&sections)?).await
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
    let sections = open_sections(store, &f, true).await?;
    open_paged(store, &f, LazyUriSidecar::opener(&sections)?).await
}

/// Reads verified, coalesced `ranges` of `f` (see
/// [`LoadedCommit::fetch_ranges`]). When the cache has no block digests for
/// the file yet, one range is read alone first, so concurrent cold reads do
/// not each stream the whole file.
async fn fetch_ranges(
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
            let b = store
                .read_range(f, r.clone(), &Verification::FullFile)
                .await?;
            pieces.push((r, b));
        }
    }
    let mut reads = Vec::with_capacity(rest.len());
    for r in rest {
        reads.push(async move {
            let _permit = limit.acquire(&r).await?;
            let b = store
                .read_range(f, r.clone(), &Verification::FullFile)
                .await?;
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

/// Pins a reused segment's light files under `holder` (re-reading any the
/// cache has already dropped).
async fn repin(store: &DatabaseStore, holder: Sha256, seg: &LoadedSegment) -> Result<()> {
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
async fn repatch_segment(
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

async fn load_segment(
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
        unlayered: None,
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
        unlayered: None,
    })
}

impl LoadedCommit {
    /// The view of this commit with a built batch applied as an overlay
    /// (spec 03 §13), from its in-memory evaluation: older segments with
    /// the overlay's state patches (cloned wrappers; this commit is never
    /// changed), the batch's main segment (rebuilt in memory when mention
    /// re-indexing changed it, else read from the store) and the trigger
    /// segment built in memory, with the overlay's lexical statistics.
    pub(crate) async fn with_overlay(&self, ov: &EvaluatedOverlay, batch: BatchId) -> Result<Self> {
        let epoch = self.manifest.layout_epoch;
        let mut segments = Vec::with_capacity(self.segments.len() + 2);
        for s in &self.segments {
            let id = s.entry.id;
            if let Some(bytes) = ov.patches.get(&id) {
                let mut c = (**s).clone();
                c.patch =
                    EffectivePatch::from_sidecar(&PatchSidecar::open(Bytes::from(bytes.clone()))?);
                segments.push(Arc::new(c));
            } else if ov.cleared_patches.contains(&id) {
                let mut c = (**s).clone();
                c.patch = EffectivePatch::default();
                segments.push(Arc::new(c));
            } else {
                segments.push(Arc::clone(s));
            }
        }
        match &ov.rebuilt_main {
            Some((id, data, sc)) => segments.push(Arc::new(memory_segment(
                &self.pack,
                epoch,
                ov.tx,
                *id,
                data.clone(),
                sc,
            )?)),
            None => segments.push(Arc::new(
                load_segment(
                    &self.store,
                    &self.pack,
                    self.manifest_sha256,
                    epoch,
                    &ov.main_segment,
                )
                .await?,
            )),
        }
        if let Some((id, data, sc)) = &ov.trigger_segment_data {
            segments.push(Arc::new(memory_segment(
                &self.pack,
                epoch,
                ov.tx,
                *id,
                data.clone(),
                sc,
            )?));
        }
        let mut commit = Self {
            segments,
            lexical_stats: ov.lexical_stats.clone(),
            overlay: Some(batch),
            mentions: Arc::new(OnceCell::new()),
            mention_catalog: Arc::new(OnceCell::new()),
            erased_nodes: Arc::new(OnceCell::new()),
            ..self.clone()
        };
        commit.acl_sets = commit.merge_acl_sets()?;
        commit.acl_index = Arc::new(AclIndex::new(&commit.acl_sets));
        commit.redirects = Arc::new(commit.merge_redirects());
        Ok(commit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn n(x: u32) -> NodeId {
        NodeId::new(x).unwrap()
    }

    #[test]
    fn redirect_chains_resolve() {
        let t = BTreeMap::from([(n(1), n(2)), (n(2), n(3)), (n(5), n(3))]);
        let r = RedirectTable::from_targets(&t);
        assert_eq!(r.resolve(n(1)), n(3));
        assert_eq!(r.resolve(n(2)), n(3));
        assert_eq!(r.resolve(n(3)), n(3));
        assert_eq!(r.resolve(n(9)), n(9));
        assert_eq!(r.redirected_from(n(3)), &[n(1), n(2), n(5)]);
        assert_eq!(r.members(n(3)), vec![n(3), n(1), n(2), n(5)]);
        let c = RedirectTable::from_targets(&BTreeMap::from([(n(1), n(2)), (n(2), n(1))]));
        let _ = c.resolve(n(1));
    }

    fn node_rows(count: u32) -> Vec<NodeRow> {
        (1..=count)
            .map(|i| NodeRow {
                node_id: n(i * 3),
                uri: format!("norma://tn/law/{i}"),
                kind: "law".into(),
                scope: "tn".into(),
                attrs: BTreeMap::new(),
                created_tx: Tx::new(u64::from(i)).unwrap(),
            })
            .collect()
    }

    fn nodes_file(rows: &[NodeRow], rows_per_group: usize) -> Bytes {
        use normadb_canonical::{CanonicalFormat, FileWriteMeta, TableKind};
        let meta = FileWriteMeta::segment(
            TableKind::Nodes,
            SegmentId::new(1).unwrap(),
            normadb_types::DbId::parse("6f1c2d3e-4f50-4a6b-8c7d-9e0f1a2b3c4d").unwrap(),
        );
        ParquetFormat::new()
            .with_max_row_group_rows(rows_per_group)
            .unwrap()
            .write_table(&meta, NodeRow::schema(), &[rows_to_batch(rows).unwrap()])
            .unwrap()
    }

    fn full_scan(rows: &[NodeRow], ids: &[NodeId]) -> BTreeMap<NodeId, NodeRow> {
        rows.iter()
            .filter(|r| ids.contains(&r.node_id))
            .map(|r| (r.node_id, r.clone()))
            .collect()
    }

    fn id_cases() -> Vec<Vec<NodeId>> {
        vec![
            vec![n(1500)],
            vec![n(1501)],
            vec![n(3), n(3000)],
            vec![n(1200), n(1203), n(1200), n(1206)],
            vec![n(2997), n(9000)],
            vec![n(9000)],
            vec![n(1), n(2)],
            vec![],
        ]
    }

    #[tokio::test]
    async fn node_reads_prune_row_groups_and_match_a_full_scan() {
        use normadb_canonical::{CanonicalFormat, CountingReader};

        let rows = node_rows(1000);
        let file = nodes_file(&rows, 100);
        let file_len = u64::try_from(file.len()).unwrap();
        let reader = CountingReader::new(file);
        let footer = OnceCell::new();
        for ids in id_cases() {
            let wanted: BTreeSet<NodeId> = ids.iter().copied().collect();
            let got = read_node_rows(FORMAT_PARQUET, &reader, &footer, &wanted)
                .await
                .unwrap();
            assert_eq!(got, full_scan(&rows, &ids), "{ids:?}");
        }

        let metadata = footer.get().unwrap();
        assert_eq!(metadata.num_row_groups(), 10);
        let one = ScanPredicate::new().equals("node_id", 1500u32).unwrap();
        assert_eq!(
            ParquetFormat::matching_row_groups(metadata, Some(&one)).unwrap(),
            vec![4]
        );

        reader.reset();
        let got = read_node_rows(FORMAT_PARQUET, &reader, &footer, &BTreeSet::from([n(1500)]))
            .await
            .unwrap();
        assert_eq!(got.len(), 1);
        let pruned = reader.bytes_read();
        assert!(pruned > 0);
        assert!(
            pruned * 5 < file_len,
            "a point read took {pruned} of {file_len} bytes"
        );
        reader.reset();
        let all = ParquetFormat::new().scan(&reader, None, None).unwrap();
        assert_eq!(all.iter().map(RecordBatch::num_rows).sum::<usize>(), 1000);
        assert!(pruned < reader.bytes_read());

        reader.reset();
        let got = read_node_rows(FORMAT_PARQUET, &reader, &footer, &BTreeSet::from([n(1501)]))
            .await
            .unwrap();
        assert!(got.is_empty());
        assert_eq!(reader.reads(), 0, "a gap between row groups reads nothing");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn node_reads_through_the_verified_cache_match_a_full_scan() {
        use normadb_store::ObjectStoreClient;

        let rows = node_rows(1000);
        let file = nodes_file(&rows, 100);
        let store = DatabaseStore::new(ObjectStoreClient::in_memory("db").unwrap());
        let f = store
            .put_immutable("segments/0000000000000001/canonical/nodes.parquet", file)
            .await
            .unwrap();
        let reader = store.reader(f);
        let footer = OnceCell::new();
        for ids in id_cases() {
            let wanted: BTreeSet<NodeId> = ids.iter().copied().collect();
            let got = read_node_rows(FORMAT_PARQUET, &reader, &footer, &wanted)
                .await
                .unwrap();
            assert_eq!(got, full_scan(&rows, &ids), "{ids:?}");
        }
        assert!(footer.initialized());
    }

    #[test]
    fn in_memory_node_reads_match_a_full_scan() {
        let rows = node_rows(1000);
        for ids in id_cases() {
            let wanted: BTreeSet<NodeId> = ids.iter().copied().collect();
            assert_eq!(
                memory_nodes(&rows, &wanted),
                full_scan(&rows, &ids),
                "{ids:?}"
            );
        }
    }

    #[test]
    fn picked_nodes_keep_the_first_row_of_each_wanted_id() {
        let mut rows = node_rows(4);
        let mut dup = rows[1].clone();
        dup.uri = "norma://tn/law/dup".into();
        rows.insert(2, dup);
        let got = pick_nodes(rows.clone(), &BTreeSet::from([n(6), n(12), n(99)]));
        assert_eq!(got.len(), 2);
        assert_eq!(got[&n(6)], rows[1]);
        assert_eq!(got[&n(12)], rows[4]);
    }

    /// Nodes of the chain [`chain_graph`] builds; each continues to the next.
    const CHAIN: u32 = 8;

    const LEGAL_PACK_CITES_EDGE_KIND: u16 = 16;

    /// A `graph.out` of a chain `1 → 2 → … → CHAIN + 1` where every chain
    /// node also has `fan_out - 1` edges to nodes that lead nowhere, so the
    /// slices of successive nodes lie in successive cache blocks.
    fn chain_graph(fan_out: u32) -> Bytes {
        use normadb_sidecar::{
            build_graph_direction, ContainerParams, GraphDirection, GraphEdgeInput,
        };
        use normadb_types::{Assertion, Day, EdgeId, DAY_MAX};

        let pack = DomainPack::parse(include_str!("../../../packs/legal.pack.toml")).unwrap();
        let mut edges = Vec::new();
        for src in 1..=CHAIN {
            for j in 0..fan_out {
                let id = u64::from(src) * u64::from(fan_out) + u64::from(j);
                let dst = if j == 0 {
                    src + 1
                } else {
                    1_000_000 + u32::try_from(id).unwrap()
                };
                edges.push(GraphEdgeInput {
                    edge_id: EdgeId::new(id).unwrap(),
                    src: n(src),
                    dst: NodeId::new(dst),
                    mention_id: None,
                    valid_from: Day(100),
                    valid_to: DAY_MAX,
                    asserted_at: Assertion::known(Day(500)),
                    end_asserted_at: Assertion::UNKNOWN,
                    acl_set_id: 1,
                    flags: 0,
                    kind: LEGAL_PACK_CITES_EDGE_KIND,
                    severity: 0,
                    lifecycle: Lifecycle::Verified,
                    tier_rank: 0,
                    src_authority: 10,
                    dst_authority: 80,
                });
            }
        }
        let out = build_graph_direction(
            &pack,
            ContainerParams::default(),
            &edges,
            GraphDirection::Out,
        )
        .unwrap();
        Bytes::from(out)
    }

    /// Opens `f` lazily, as a cold query does, then walks the chain one
    /// stage-4-like step at a time: range-read the node's slice, decode it,
    /// follow the chain edge. Returns the nodes visited.
    async fn walk_chain(store: &DatabaseStore, f: &FileRef) -> Vec<u32> {
        let g = LazyGraphSidecar::from_sections(&open_sections(store, f, false).await.unwrap())
            .unwrap();
        let limit = FetchLimit::default();
        let mut node = n(1);
        let mut path = vec![node.get()];
        loop {
            let ranges = g.node_fetch_ranges(node, &[]).unwrap();
            if ranges.is_empty() {
                return path;
            }
            let fetched = fetch_ranges(store, f, ranges, &limit).await.unwrap();
            let next = g
                .node_entries(node, &[], &fetched)
                .unwrap()
                .iter()
                .find_map(|e| e.neighbour_id().filter(|m| m.get() == node.get() + 1));
            let Some(next) = next else {
                return path;
            };
            node = next;
            path.push(node.get());
        }
    }

    /// A cold traversal of a multi-block graph sidecar costs one
    /// object-store read, the open (which streams and verifies the file
    /// once and, within the cache's fill budget, keeps every block), however
    /// many steps follow. Over budget, the steps read their blocks one by
    /// one, with the same result.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cold_graph_closure_reads_the_store_once() {
        use normadb_store::{CacheConfig, ObjectStoreClient, TwoTierCache};

        let bytes = chain_graph(12_000);
        let blocks = (u64::try_from(bytes.len()).unwrap()).div_ceil(BLOCK_SIZE);
        assert!(blocks >= 4, "{blocks} blocks");
        let client = ObjectStoreClient::in_memory("db").unwrap();
        let path = "segments/0000000000000001/index/e1/graph.out.nrmx";
        assert!(client.put_if_absent(path, bytes.clone()).await.unwrap());
        let f = FileRef::of_bytes(path, &bytes);
        let want: Vec<u32> = (1..=CHAIN + 1).collect();
        let store_with = |ring_blocks: usize| {
            let cache = Arc::new(TwoTierCache::new(CacheConfig {
                ring_blocks,
                small_file_limit: 0,
                ring_dir: None,
            }));
            DatabaseStore::with_cache(client.clone(), cache)
        };

        let store = store_with(normadb_store::CacheConfig::default().ring_blocks);
        assert!(store.cache().fills_whole_file(f.size));
        assert_eq!(walk_chain(&store, &f).await, want);
        let m = store.cache().metrics();
        assert_eq!(m.misses, 1, "{CHAIN} steps after the open read nothing");
        assert_eq!(m.ring_blocks, blocks);

        let store = store_with(usize::try_from(blocks).unwrap() * 4 - 1);
        assert!(!store.cache().fills_whole_file(f.size));
        assert_eq!(walk_chain(&store, &f).await, want);
        assert!(store.cache().metrics().misses > 1);
    }
}
