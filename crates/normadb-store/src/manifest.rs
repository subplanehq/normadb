//! The manifest (spec 03 §2) and its hash chain (spec 03 §1, §12).
//!
//! A manifest is stored as RFC 8785 canonical JSON; its hash is the SHA-256
//! of those bytes. Every field of the spec is represented verbatim, and the
//! struct serializes every field (including `null`s) so that the canonical
//! bytes are a pure function of the value.

use std::collections::BTreeMap;
use std::sync::Arc;

use normadb_types::{
    BatchId, CommitKind, Day, DbId, DbSettings, LayoutEpoch, NormaError, Result, SegmentId, Sha256,
    TimestampUs, Tx,
};
use serde::{Deserialize, Serialize};

pub mod prepared;
pub mod root;

use root::{ManifestHeader, ManifestRoot};

/// The manifest format of v0.1: no `wal` and no `prev_drop_tx`.
pub const MANIFEST_FORMAT_V1: u32 = 1;

/// The manifest format of system-of-record v2: adds `wal` and
/// `prev_drop_tx`.
pub const MANIFEST_FORMAT_V2: u32 = 2;

/// The manifest format of the format 2 fields over canonical files of
/// schema version 3 (`created_by` and vectors for passages of earlier
/// segments).
pub const MANIFEST_FORMAT_V3: u32 = 3;

/// The manifest format written by this version: the format 3 fields, a
/// block digests sidecar per segment, and a root over content-addressed
/// segment lists (see [`root`]).
pub const MANIFEST_FORMAT: u32 = 4;

/// Every manifest format a reader accepts, oldest first.
pub const ACCEPTED_MANIFEST_FORMATS: [u32; 4] = [
    MANIFEST_FORMAT_V1,
    MANIFEST_FORMAT_V2,
    MANIFEST_FORMAT_V3,
    MANIFEST_FORMAT,
];

/// The committer that wrote a manifest (spec 03 §12).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriterInfo {
    /// The committer epoch; never decreases along the chain.
    pub epoch: u64,
    /// A free-form committer identifier, for example `committer-eu-1`.
    pub id: String,
}

/// The Domain Pack in force for a commit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PackRef {
    /// The pack `id`.
    pub id: String,
    /// The pack `version`.
    pub version: String,
    /// The pack hash (spec 05 §1): SHA-256 of the canonical JSON of the
    /// parsed pack, not of the TOML bytes.
    pub sha256: Sha256,
    /// `packs/<pack_hash>.toml`.
    pub path: String,
}

/// ID high-water marks: every ID in the database is below its mark. Marks
/// never decrease.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NextIds {
    /// Next node ID.
    pub node_id: u32,
    /// Next version ID.
    pub version_id: u64,
    /// Next edge ID.
    pub edge_id: u64,
    /// Next mention ID.
    pub mention_id: u64,
    /// Next review ID.
    pub review_id: u64,
    /// Next ACL set ID.
    pub acl_set_id: u32,
    /// Next segment ID (raw number; segment keys use 16 hex digits).
    pub segment_id: u64,
}

impl Default for NextIds {
    /// The marks of an empty database: every ID starts at 1.
    fn default() -> Self {
        Self {
            node_id: 1,
            version_id: 1,
            edge_id: 1,
            mention_id: 1,
            review_id: 1,
            acl_set_id: 1,
            segment_id: 1,
        }
    }
}

impl NextIds {
    /// Names of the marks of `self` that are below those of `prev`.
    #[must_use]
    pub fn regressions(&self, prev: &Self) -> Vec<&'static str> {
        let checks = [
            ("node_id", u64::from(self.node_id) < u64::from(prev.node_id)),
            ("version_id", self.version_id < prev.version_id),
            ("edge_id", self.edge_id < prev.edge_id),
            ("mention_id", self.mention_id < prev.mention_id),
            ("review_id", self.review_id < prev.review_id),
            (
                "acl_set_id",
                u64::from(self.acl_set_id) < u64::from(prev.acl_set_id),
            ),
            ("segment_id", self.segment_id < prev.segment_id),
        ];
        checks
            .into_iter()
            .filter_map(|(n, bad)| bad.then_some(n))
            .collect()
    }
}

/// Lexical statistics of one field over live segments.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LexicalFieldStats {
    /// Passage count.
    pub docs: u64,
    /// Total token length.
    pub total_len: u64,
}

/// Row counts of a segment.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SegmentRowCounts {
    /// Rows in `nodes`.
    pub nodes: u32,
    /// Rows in `versions`.
    pub versions: u32,
    /// Rows in `passages`.
    pub passages: u32,
    /// Rows in `edges`.
    pub edges: u32,
}

/// Inclusive `[min, max]` of the node, version and edge IDs whose content a
/// segment holds; `null` when it holds none.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SegmentIdRanges {
    /// Node IDs.
    pub node: Option<[u32; 2]>,
    /// Version IDs.
    pub version: Option<[u64; 2]>,
    /// Edge IDs.
    pub edge: Option<[u64; 2]>,
    /// Version IDs of the vectors the segment holds for passages of earlier
    /// segments (format 3); omitted when it holds none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub added_vectors: Option<[u64; 2]>,
}

/// The zone map of a segment over its versions and edges.
///
/// Days are written as raw `int32` day numbers, as in the spec example
/// (`"min_valid_from": 7305, "max_valid_to": 2147483647,
/// "min_asserted_at": 7330`), so the sentinels `DAY_MIN` / `DAY_MAX` are
/// representable; `null` when the segment holds no versions (or, for
/// `min_asserted_at`, when no `asserted_at` is known).
///
/// No `max_asserted_at` is kept: an upper bound cannot prune a
/// `asserted_at <= A` test (spec 03 §2).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SegmentZoneMap {
    /// Smallest `valid_from`.
    #[serde(with = "day_number_opt")]
    pub min_valid_from: Option<Day>,
    /// Largest `valid_to`.
    #[serde(with = "day_number_opt")]
    pub max_valid_to: Option<Day>,
    /// Least known `asserted_at` over the segment's versions and edges;
    /// `null` when none is known.
    #[serde(with = "day_number_opt")]
    pub min_asserted_at: Option<Day>,
    /// `true` when any version or edge in the segment has an unknown
    /// `asserted_at`.
    pub has_undated: bool,
    /// Top-level scopes present, sorted.
    pub scopes: Vec<String>,
}

impl SegmentZoneMap {
    /// Whether the segment may hold rows visible under the assertion cutoff
    /// `cutoff` (spec 03 §2, *Assertion pruning*).
    ///
    /// `has_patch` is whether the segment's manifest entry carries a state
    /// patch. Returns `false` (the segment may be skipped) only when the
    /// cutoff is bounded at `A`, there is no patch, `has_undated` is false,
    /// and either `min_asserted_at` is `null` or `A < min_asserted_at`.
    /// An unbounded cutoff (`None`) never prunes.
    #[must_use]
    #[inline]
    pub const fn may_match_cutoff(&self, cutoff: Option<Day>, has_patch: bool) -> bool {
        let Some(a) = cutoff else {
            return true;
        };
        if has_patch || self.has_undated {
            return true;
        }
        match self.min_asserted_at {
            Some(min) => a.0 >= min.0,
            None => false,
        }
    }
}

/// A canonical file of a segment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CanonicalFileRef {
    /// Table name, for example `versions`.
    pub table: String,
    /// Canonical format name, `parquet` in v0.1.
    pub format: String,
    /// Root-relative key.
    pub path: String,
    /// Row count.
    pub rows: u64,
    /// Size in bytes.
    pub size: u64,
    /// SHA-256 of the file.
    pub sha256: Sha256,
}

/// A sidecar file of a segment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexFileRef {
    /// Sidecar name, for example `rows`.
    pub name: String,
    /// Root-relative key.
    pub path: String,
    /// Size in bytes.
    pub size: u64,
    /// SHA-256 of the file.
    pub sha256: Sha256,
}

/// The current state patch of a segment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PatchFileRef {
    /// The commit the patch is cumulative as of.
    pub tx: Tx,
    /// Root-relative key.
    pub path: String,
    /// Size in bytes.
    pub size: u64,
    /// SHA-256 of the file.
    pub sha256: Sha256,
}

/// One live segment (spec 02 §4.2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SegmentEntry {
    /// Segment ID.
    pub id: SegmentId,
    /// Compaction level; delta segments are level 0.
    pub level: u32,
    /// Smallest `tx` covered.
    pub tx_min: Tx,
    /// Largest `tx` covered.
    pub tx_max: Tx,
    /// Row counts.
    pub rows: SegmentRowCounts,
    /// ID ranges.
    pub ids: SegmentIdRanges,
    /// Zone map.
    pub zone: SegmentZoneMap,
    /// Canonical files.
    pub canonical: Vec<CanonicalFileRef>,
    /// Sidecar files.
    pub index: Vec<IndexFileRef>,
    /// Current state patch, or `null`.
    pub patch: Option<PatchFileRef>,
    /// The block digests sidecar ([`SegmentDigests`](crate::SegmentDigests))
    /// of the canonical and index files (format 4; omitted when the
    /// segment has none, as every segment written before format 4).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digests: Option<FileRef>,
}

/// One write-ahead log entry (spec 03 §2, format 2): a canonical
/// `wal/<id>.parquet` and an optional by-ID `wal/<id>.patch.nrmx`. WAL
/// entries share the segment ID space.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WalEntry {
    /// The entry ID, allocated from `next.segment_id`.
    pub id: SegmentId,
    /// The commit that wrote the entry.
    pub tx: Tx,
    /// Row counts.
    pub rows: SegmentRowCounts,
    /// ID ranges.
    pub ids: SegmentIdRanges,
    /// Zone map.
    pub zone: SegmentZoneMap,
    /// The canonical `wal` table file.
    pub data: CanonicalFileRef,
    /// The derived delta patch, or `null` when the entry changes no older
    /// item.
    pub delta_patch: Option<WalPatchRef>,
}

/// The delta patch of a WAL entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WalPatchRef {
    /// Root-relative key, `wal/<id>.patch.nrmx`.
    pub path: String,
    /// Size in bytes.
    pub size: u64,
    /// SHA-256 of the file.
    pub sha256: Sha256,
}

impl WalEntry {
    /// The entry's files: the data file and the delta patch, if any.
    pub fn files(&self) -> impl Iterator<Item = FileRef> + '_ {
        let data = FileRef::new(self.data.path.clone(), self.data.size, self.data.sha256);
        let patch = self
            .delta_patch
            .iter()
            .map(|p| FileRef::new(p.path.clone(), p.size, p.sha256));
        std::iter::once(data).chain(patch)
    }
}

/// A file named by a manifest, with its recorded size and hash.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileRef {
    /// Root-relative key.
    pub path: String,
    /// Size in bytes.
    pub size: u64,
    /// SHA-256 of the file.
    pub sha256: Sha256,
}

impl FileRef {
    /// A file reference.
    #[must_use]
    pub fn new(path: impl Into<String>, size: u64, sha256: Sha256) -> Self {
        Self {
            path: path.into(),
            size,
            sha256,
        }
    }

    /// The reference of `bytes` stored at `path`.
    #[must_use]
    pub fn of_bytes(path: impl Into<String>, bytes: &[u8]) -> Self {
        Self {
            path: path.into(),
            size: u64::try_from(bytes.len()).unwrap_or(u64::MAX),
            sha256: Sha256::digest(bytes),
        }
    }
}

impl SegmentEntry {
    /// Every file of the segment: canonical files, sidecars, the block
    /// digests sidecar and the patch.
    pub fn files(&self) -> impl Iterator<Item = FileRef> + '_ {
        let patch = self
            .patch
            .iter()
            .map(|p| FileRef::new(p.path.clone(), p.size, p.sha256));
        self.digested_files()
            .chain(self.digests.iter().cloned())
            .chain(patch)
    }

    /// The files the block digests sidecar covers: canonical files and
    /// sidecars, in manifest order.
    pub fn digested_files(&self) -> impl Iterator<Item = FileRef> + '_ {
        let canonical = self
            .canonical
            .iter()
            .map(|f| FileRef::new(f.path.clone(), f.size, f.sha256));
        let index = self
            .index
            .iter()
            .map(|f| FileRef::new(f.path.clone(), f.size, f.sha256));
        canonical.chain(index)
    }
}

/// Commit summary counters.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitSummary {
    /// Rows added per table.
    pub added: BTreeMap<String, u64>,
    /// State rows written.
    pub state_changes: u64,
    /// State rows produced by triggers.
    pub triggered: u64,
    /// Additional metadata (kind-specific); serialized inline.
    #[serde(flatten)]
    pub extra: BTreeMap<String, serde_json::Value>,
}

/// A manifest: the complete live state of the database at one commit
/// (spec 03 §2).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    /// Always [`MANIFEST_FORMAT`].
    pub format: u32,
    /// The database.
    pub db_id: DbId,
    /// The commit number; equals the number in the object key.
    pub tx: Tx,
    /// Hash of manifest `tx − 1`; `null` only when `tx = 1`.
    pub prev_sha256: Option<Sha256>,
    /// Commit time; not less than the predecessor's.
    pub committed_at: TimestampUs,
    /// The committer.
    pub writer: WriterInfo,
    /// The commit kind (spec 03 §8).
    pub kind: CommitKind,
    /// Batches committed.
    pub batches: Vec<BatchId>,
    /// The Domain Pack in force.
    pub pack: PackRef,
    /// Index layout epoch.
    pub layout_epoch: LayoutEpoch,
    /// ID high-water marks.
    pub next: NextIds,
    /// Database settings (spec 07 §1).
    pub settings: DbSettings,
    /// Lexical statistics per field.
    pub lexical_stats: BTreeMap<String, LexicalFieldStats>,
    /// Every live segment, ordered by `id`.
    pub segments: Vec<SegmentEntry>,
    /// Every live write-ahead log entry, ordered by `id` (format 2; omitted
    /// when empty).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub wal: Vec<WalEntry>,
    /// The greatest earlier commit that dropped a file its predecessor named
    /// (format 2; omitted when none). Garbage collection walks this chain
    /// instead of every manifest (spec 07 §4.1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_drop_tx: Option<Tx>,
    /// Summary counters.
    pub summary: CommitSummary,
}

impl Manifest {
    /// The canonical (RFC 8785) root bytes stored at `manifests/<tx>.json`
    /// (see [`root`]); the segment lists they name are encoded and hashed
    /// on the way.
    ///
    /// # Errors
    ///
    /// `invalid_request` when the manifest cannot be serialized canonically
    /// (see [`normadb_types::jcs::to_jcs_bytes`]).
    pub fn to_canonical_bytes(&self) -> Result<Vec<u8>> {
        Ok(root::encode(self, None)?.0)
    }

    /// Parses stored manifest bytes of a root that names no segment list;
    /// a root that does is read through
    /// [`DatabaseStore::read_manifest_arc`](crate::DatabaseStore::read_manifest_arc).
    ///
    /// # Errors
    ///
    /// `corrupt` when `bytes` do not parse as a manifest root or name a
    /// segment list.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let root = ManifestRoot::from_bytes(bytes)?;
        if !root.lists.is_empty() {
            return Err(NormaError::corrupt(format!(
                "manifest {} names {} segment lists",
                root.manifest.tx,
                root.lists.len()
            )));
        }
        Ok(root.manifest)
    }

    /// Every file named by this manifest: every segment file and every
    /// write-ahead log file.
    pub fn files(&self) -> impl Iterator<Item = FileRef> + '_ {
        self.segments
            .iter()
            .flat_map(SegmentEntry::files)
            .chain(self.wal.iter().flat_map(WalEntry::files))
    }

    /// Whether `self` no longer names a file that `prev` named: a
    /// compaction, a WAL flush, a layout change or a patch replacement.
    #[must_use]
    pub fn drops_files_from(&self, prev: &Self) -> bool {
        prepared::drops_files_from(self, prev)
    }

    /// The `prev_drop_tx` of the manifest that follows `prev`.
    ///
    /// `prev_dropped` is whether `prev` dropped a file its own predecessor
    /// named. A format 1 `prev` carries no drop history, so the successor
    /// records `prev.tx` itself, which sends garbage collection back to the
    /// step-by-step walk at that point.
    #[must_use]
    pub fn successor_prev_drop_tx(prev: &Self, prev_dropped: bool) -> Option<Tx> {
        successor_drop(prev.format, prev.tx, prev.prev_drop_tx, prev_dropped)
    }

    /// The write-ahead log entry with `id`, by binary search.
    #[must_use]
    pub fn wal_entry(&self, id: SegmentId) -> Option<&WalEntry> {
        self.wal
            .binary_search_by_key(&id, |w| w.id)
            .ok()
            .and_then(|i| self.wal.get(i))
    }

    /// The segment with `id`, by binary search.
    #[must_use]
    pub fn segment(&self, id: SegmentId) -> Option<&SegmentEntry> {
        self.segments
            .binary_search_by_key(&id, |s| s.id)
            .ok()
            .and_then(|i| self.segments.get(i))
    }

    /// Checks the rules of one manifest that need no predecessor:
    /// `format`, `prev_sha256` presence, segment order and uniqueness,
    /// segment IDs below `next.segment_id`, `tx_min <= tx_max <= tx`.
    ///
    /// # Errors
    ///
    /// `corrupt` describing the first rule the manifest breaks.
    pub fn validate_self(&self) -> Result<()> {
        let mut errs = Vec::new();
        if !ACCEPTED_MANIFEST_FORMATS.contains(&self.format) {
            errs.push(format!(
                "format is {}, expected one of {ACCEPTED_MANIFEST_FORMATS:?}",
                self.format
            ));
        }
        if self.format == MANIFEST_FORMAT_V1
            && (!self.wal.is_empty() || self.prev_drop_tx.is_some())
        {
            errs.push("format 1 carries no wal and no prev_drop_tx".to_owned());
        }
        if self.format <= MANIFEST_FORMAT_V3 && self.segments.iter().any(|s| s.digests.is_some()) {
            errs.push(format!(
                "format {} carries no block digests sidecar",
                self.format
            ));
        }
        if let Some(d) = self.prev_drop_tx {
            if d >= self.tx {
                errs.push(format!("prev_drop_tx {d} is not below tx {}", self.tx));
            }
        }
        for w in self.wal.windows(2) {
            if w[0].id >= w[1].id {
                errs.push(format!(
                    "wal not strictly ordered by id: {} then {}",
                    w[0].id, w[1].id
                ));
            }
            if w[0].tx > w[1].tx {
                errs.push(format!(
                    "wal entry {} (tx {}) follows tx {}",
                    w[1].id, w[1].tx, w[0].tx
                ));
            }
        }
        for w in &self.wal {
            if w.id.get() >= self.next.segment_id {
                errs.push(format!(
                    "wal entry {} is not below next.segment_id {}",
                    w.id, self.next.segment_id
                ));
            }
            if w.tx > self.tx {
                errs.push(format!(
                    "wal entry {} was written at tx {} after {}",
                    w.id, w.tx, self.tx
                ));
            }
            if self.segment(w.id).is_some() {
                errs.push(format!("wal entry {} reuses a segment id", w.id));
            }
        }
        match (self.tx == Tx::MIN, self.prev_sha256.is_some()) {
            (true, true) => errs.push("prev_sha256 must be null at tx 1".to_owned()),
            (false, false) => errs.push(format!("prev_sha256 is null at tx {}", self.tx)),
            _ => {}
        }
        for w in self.segments.windows(2) {
            if w[0].id >= w[1].id {
                errs.push(format!(
                    "segments not strictly ordered by id: {} then {}",
                    w[0].id, w[1].id
                ));
            }
        }
        for s in &self.segments {
            if s.id.get() >= self.next.segment_id {
                errs.push(format!(
                    "segment {} is not below next.segment_id {}",
                    s.id, self.next.segment_id
                ));
            }
            if s.tx_min > s.tx_max || s.tx_max > self.tx {
                errs.push(format!(
                    "segment {} covers tx {}..={} outside 1..={}",
                    s.id, s.tx_min, s.tx_max, self.tx
                ));
            }
        }
        if errs.is_empty() {
            Ok(())
        } else {
            Err(NormaError::corrupt(format!(
                "manifest {} is invalid: {}",
                self.tx,
                errs.join("; ")
            )))
        }
    }

    /// Checks that `self` is a valid successor of `prev`, whose hash is
    /// `prev_sha256` (spec 03 §2 field rules, §12 fencing):
    ///
    /// * both manifests are individually valid;
    /// * same `db_id`; `tx = prev.tx + 1`; `prev_sha256` matches;
    /// * `committed_at`, `writer.epoch`, `layout_epoch` and every `next` mark
    ///   do not decrease.
    ///
    /// A violation is `corrupt`: readers MUST refuse such a manifest.
    ///
    /// # Errors
    ///
    /// `corrupt` describing the first successor rule that is broken.
    pub fn validate_successor(&self, prev: &Self, prev_sha256: Sha256) -> Result<()> {
        self.validate_self()?;
        prev.validate_self()?;
        self.validate_link(prev, prev_sha256)
    }

    /// The successor rules of [`Manifest::validate_successor`] alone, for
    /// two manifests already individually valid (both read through
    /// [`DatabaseStore::read_manifest_arc`](crate::DatabaseStore::read_manifest_arc)
    /// or prepared by [`PreparedManifest::new`](crate::PreparedManifest::new)).
    pub(crate) fn validate_link(&self, prev: &Self, prev_sha256: Sha256) -> Result<()> {
        self.header(Arc::default())
            .validate_link(&prev.header(Arc::default()), prev_sha256)
    }
}

impl ManifestHeader {
    /// The `prev_drop_tx` of the manifest that follows this one (see
    /// [`Manifest::successor_prev_drop_tx`]).
    #[must_use]
    pub fn successor_prev_drop_tx(&self, dropped: bool) -> Option<Tx> {
        successor_drop(self.format, self.tx, self.prev_drop_tx, dropped)
    }

    /// The successor rules of [`Manifest::validate_successor`], which read
    /// only header fields.
    ///
    /// # Errors
    ///
    /// `corrupt` describing every successor rule that is broken.
    pub fn validate_link(&self, prev: &Self, prev_sha256: Sha256) -> Result<()> {
        let mut errs = Vec::new();
        if self.db_id != prev.db_id {
            errs.push(format!(
                "db_id {} differs from predecessor's {}",
                self.db_id, prev.db_id
            ));
        }
        if prev.tx.checked_next() != Some(self.tx) {
            errs.push(format!("tx {} does not follow {}", self.tx, prev.tx));
        }
        if self.prev_sha256 != Some(prev_sha256) {
            errs.push(format!(
                "prev_sha256 {} does not match the predecessor's hash {prev_sha256}",
                self.prev_sha256
                    .map_or_else(|| "null".to_owned(), |h| h.to_hex())
            ));
        }
        if self.committed_at < prev.committed_at {
            errs.push(format!(
                "committed_at {} is before the predecessor's {}",
                self.committed_at.0, prev.committed_at.0
            ));
        }
        if self.writer.epoch < prev.writer.epoch {
            errs.push(format!(
                "writer.epoch {} is below the predecessor's {} (fenced writer)",
                self.writer.epoch, prev.writer.epoch
            ));
        }
        if self.layout_epoch < prev.layout_epoch {
            errs.push(format!(
                "layout_epoch {} is below the predecessor's {}",
                self.layout_epoch, prev.layout_epoch
            ));
        }
        for mark in self.next.regressions(&prev.next) {
            errs.push(format!("next.{mark} decreased"));
        }
        if self.format < prev.format {
            errs.push(format!(
                "format {} cannot follow format {}",
                self.format, prev.format
            ));
        } else if self.format != MANIFEST_FORMAT_V1 {
            let allowed = if prev.format == MANIFEST_FORMAT_V1 {
                self.prev_drop_tx == Some(prev.tx)
            } else {
                self.prev_drop_tx == prev.prev_drop_tx || self.prev_drop_tx == Some(prev.tx)
            };
            if !allowed {
                errs.push(format!(
                    "prev_drop_tx {} is neither the predecessor's {} nor its tx {}",
                    opt_tx(self.prev_drop_tx),
                    opt_tx(prev.prev_drop_tx),
                    prev.tx
                ));
            }
        }
        if errs.is_empty() {
            Ok(())
        } else {
            Err(NormaError::corrupt(format!(
                "manifest {} is not a valid successor of {}: {}",
                self.tx,
                prev.tx,
                errs.join("; ")
            )))
        }
    }
}

fn successor_drop(format: u32, tx: Tx, prev_drop_tx: Option<Tx>, dropped: bool) -> Option<Tx> {
    if format == MANIFEST_FORMAT_V1 || dropped {
        Some(tx)
    } else {
        prev_drop_tx
    }
}

fn opt_tx(t: Option<Tx>) -> String {
    t.map_or_else(|| "null".to_owned(), |t| t.to_string())
}

/// Serde adapter: `Option<Day>` as a raw `int32` day number or `null`.
mod day_number_opt {
    use normadb_types::Day;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub(super) fn serialize<S: Serializer>(
        d: &Option<Day>,
        s: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        d.map(|d| d.0).serialize(s)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> std::result::Result<Option<Day>, D::Error> {
        Ok(Option::<i32>::deserialize(d)?.map(Day))
    }
}

#[cfg(test)]
pub(crate) mod tests;
