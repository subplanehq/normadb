use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use normadb_canonical::{AclSetRow, NodeRow, ParquetFileMetadata};
use normadb_pack::model::Direction;
use normadb_pack::DomainPack;
use normadb_sidecar::{
    BitmapsSidecar, GraphEntry, HintsSidecar, LazyGraphSidecar, LazyLexicalSidecar,
    LazyRowsSidecar, LazyUriSidecar, LazyVectorSidecar, TemporalSidecar,
};
use normadb_store::{FileRef, SegmentEntry};
use normadb_types::{
    Assertion, Day, EdgeId, LayoutEpoch, Lifecycle, NodeId, NormaError, Result, SegmentId, Sha256,
};
use normadb_write::build::SegmentData;
use roaring::RoaringBitmap;
use tokio::sync::OnceCell;

use super::load::{file_ref, index_file};
use super::mentions::{MentionContents, MentionStates};
use super::resolve::{EffectivePatch, StateBitmaps};

/// The heavy sidecars of a segment, read and decoded on first use only, so
/// adoption and point reads never pay for vector, lexical or graph indexes
/// they do not touch. Shared by every wrapper of the segment (patched
/// overlay clones, later commits that reuse it).
///
/// A sidecar read from the store is held lazily: its header, section table
/// and small sections are resident, while its large section (vector
/// `codes`, graph `ents`, lexical `post`) stays in the file and is
/// range-read per query through the verified cache
/// ([`LoadedCommit::fetch_ranges`](crate::state::LoadedCommit::fetch_ranges)). A segment built in memory holds every
/// section resident.
#[derive(Debug, Default)]
pub(crate) struct HeavySidecars {
    pub(super) graph_out: OnceCell<LazyGraphSidecar>,
    pub(super) graph_in: OnceCell<LazyGraphSidecar>,
    pub(super) vectors: BTreeMap<String, OnceCell<LazyVectorSidecar>>,
    pub(super) lexical: BTreeMap<String, OnceCell<LazyLexicalSidecar>>,
    pub(super) edge_heads: OnceCell<Box<[EdgeHead]>>,
    pub(super) mentions: OnceCell<MentionContents>,
    pub(super) mention_states: OnceCell<MentionStates>,
    footers: parking_lot::Mutex<BTreeMap<String, Arc<OnceCell<ParquetFileMetadata>>>>,
}

impl HeavySidecars {
    pub(super) fn for_pack(pack: &DomainPack) -> Self {
        Self {
            graph_out: OnceCell::new(),
            graph_in: OnceCell::new(),
            edge_heads: OnceCell::new(),
            mentions: OnceCell::new(),
            mention_states: OnceCell::new(),
            footers: parking_lot::Mutex::default(),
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
    pub(super) fn from_files(pack: &DomainPack, files: &BTreeMap<String, Vec<u8>>) -> Result<Self> {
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

    /// The parsed footer and page index of the segment's canonical `table`,
    /// loaded on first use and then shared by every commit that keeps the
    /// segment: at most one per canonical table, freed with the segment.
    pub(super) fn footer(&self, table: &str) -> Arc<OnceCell<ParquetFileMetadata>> {
        let mut footers = self.footers.lock();
        if let Some(cell) = footers.get(table) {
            return Arc::clone(cell);
        }
        let cell = Arc::new(OnceCell::new());
        footers.insert(table.to_owned(), Arc::clone(&cell));
        drop(footers);
        cell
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
pub(super) struct CachedNodeGroup {
    pub(super) sorted: bool,
    pub(super) rows: Arc<Vec<NodeRow>>,
}

#[derive(Debug, Default)]
pub(super) struct StoredNodeTable {
    recent_groups: parking_lot::Mutex<VecDeque<(usize, CachedNodeGroup)>>,
}

impl StoredNodeTable {
    pub(super) fn get_group(&self, rg: usize) -> Option<CachedNodeGroup> {
        let mut guard = self.recent_groups.lock();
        let pos = guard.iter().position(|(id, _)| *id == rg)?;
        let entry = guard.remove(pos)?;
        let out = entry.1.clone();
        guard.push_back(entry);
        drop(guard);
        Some(out)
    }

    pub(super) fn insert_group(&self, rg: usize, rows: Vec<NodeRow>) -> CachedNodeGroup {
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
pub(super) enum NodeTable {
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
/// on first use through [`LoadedCommit::graph`](crate::state::LoadedCommit::graph),
/// [`LoadedCommit::vector`](crate::state::LoadedCommit::vector)
/// and [`LoadedCommit::lexical`](crate::state::LoadedCommit::lexical).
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
    pub(super) heavy: Arc<HeavySidecars>,
    /// The rows of a segment built in memory (an overlay's), which has no
    /// files in the store.
    pub(super) memory: Option<Arc<SegmentData>>,
    /// The segment's `acl_sets` rows, decoded once.
    pub(super) acl_rows: Arc<Vec<AclSetRow>>,
    pub(super) nodes: NodeTable,
    pub(super) fully_shadowed: Arc<OnceLock<RoaringBitmap>>,
    /// The hash of `wal/<id>.parquet` when the segment is a write-ahead
    /// log entry built in memory at adoption.
    pub(super) wal_sha: Option<Sha256>,
    /// The delta patches of the write-ahead log layered onto the segment,
    /// when they were.
    pub(super) layering: Option<Layering>,
}

/// The delta patches of the write-ahead log layered onto a segment: the
/// segment before them and their file hashes, in log order.
#[derive(Clone, Debug)]
pub(super) struct Layering {
    pub(super) base: Arc<LoadedSegment>,
    pub(super) patches: Vec<Sha256>,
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
        self.layering.is_some()
    }

    /// The segment's identity as far as eligibility under one read is
    /// concerned: its reuse key and the delta patches layered onto it, in
    /// log order (which change its effective patch but not its key).
    #[must_use]
    pub(crate) fn eligibility_identity(&self) -> (SegmentKey, Vec<Sha256>) {
        (
            self.key(),
            self.layering
                .as_ref()
                .map_or_else(Vec::new, |l| l.patches.clone()),
        )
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

    /// A graph sidecar, if already loaded
    /// (see [`LoadedCommit::graph`](crate::state::LoadedCommit::graph)).
    pub fn graph_loaded(&self, dir: Direction) -> Option<&LazyGraphSidecar> {
        match dir {
            Direction::Out => self.heavy.graph_out.get(),
            Direction::In => self.heavy.graph_in.get(),
        }
    }

    /// A vector sidecar, if already loaded
    /// (see [`LoadedCommit::vector`](crate::state::LoadedCommit::vector)).
    pub fn vector_loaded(&self, space: &str) -> Option<&LazyVectorSidecar> {
        self.heavy.vectors.get(space).and_then(OnceCell::get)
    }

    /// A lexical sidecar, if already loaded
    /// (see [`LoadedCommit::lexical`](crate::state::LoadedCommit::lexical)).
    pub fn lexical_loaded(&self, field: &str) -> Option<&LazyLexicalSidecar> {
        self.heavy.lexical.get(field).and_then(OnceCell::get)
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
    pub(super) fn light_files(&self) -> Vec<FileRef> {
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

/// The sidecars read and pinned at adoption.
const LIGHT_SIDECARS: [&str; 5] = ["rows", "temporal", "bitmaps", "hints", "uri"];

/// An edge a segment's `graph.out` indexes, with its endpoints and the
/// state it is indexed at: what an edge scan filters on.
#[derive(Copy, Clone, Debug)]
pub(crate) struct EdgeHead {
    pub id: EdgeId,
    pub ord: u32,
    pub src: Option<NodeId>,
    pub dst: Option<NodeId>,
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
    /// The head of entry `e` in the adjacency of `owner` along `dir`.
    pub(crate) fn of_entry(id: EdgeId, e: &GraphEntry, owner: NodeId, dir: Direction) -> Self {
        let (src, dst) = match dir {
            Direction::Out => (Some(owner), e.neighbour_id()),
            Direction::In => (e.neighbour_id(), Some(owner)),
        };
        Self {
            id,
            ord: e.edge_ord,
            src,
            dst,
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
