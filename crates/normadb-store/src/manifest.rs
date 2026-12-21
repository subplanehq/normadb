//! The manifest (spec 03 §2) and its hash chain (spec 03 §1, §12).
//!
//! A manifest is stored as RFC 8785 canonical JSON; its hash is the SHA-256
//! of those bytes. Every field of the spec is represented verbatim, and the
//! struct serializes every field (including `null`s) so that the canonical
//! bytes are a pure function of the value.

use std::collections::BTreeMap;

use normadb_types::{
    jcs, BatchId, CommitKind, Day, DbId, DbSettings, LayoutEpoch, NormaError, Result, SegmentId,
    Sha256, TimestampUs, Tx,
};
use serde::{Deserialize, Serialize};

pub mod prepared;

/// The manifest format of v0.1: no `wal` and no `prev_drop_tx`.
pub const MANIFEST_FORMAT_V1: u32 = 1;

/// The manifest format of system-of-record v2: adds `wal` and
/// `prev_drop_tx`.
pub const MANIFEST_FORMAT_V2: u32 = 2;

/// The manifest format written by this version: the format 2 fields over
/// canonical files of schema version 3 (`created_by` and vectors for
/// passages of earlier segments).
pub const MANIFEST_FORMAT: u32 = 3;

/// Every manifest format a reader accepts, oldest first.
pub const ACCEPTED_MANIFEST_FORMATS: [u32; 3] =
    [MANIFEST_FORMAT_V1, MANIFEST_FORMAT_V2, MANIFEST_FORMAT];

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
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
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
    /// Every file of the segment: canonical files, sidecars and the patch.
    pub fn files(&self) -> impl Iterator<Item = FileRef> + '_ {
        let canonical = self
            .canonical
            .iter()
            .map(|f| FileRef::new(f.path.clone(), f.size, f.sha256));
        let index = self
            .index
            .iter()
            .map(|f| FileRef::new(f.path.clone(), f.size, f.sha256));
        let patch = self
            .patch
            .iter()
            .map(|p| FileRef::new(p.path.clone(), p.size, p.sha256));
        canonical.chain(index).chain(patch)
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
    /// The canonical (RFC 8785) bytes stored at `manifests/<tx>.json`.
    ///
    /// # Errors
    ///
    /// `invalid_request` when the manifest cannot be serialized canonically
    /// (see [`jcs::to_jcs_bytes`]).
    pub fn to_canonical_bytes(&self) -> Result<Vec<u8>> {
        jcs::to_jcs_bytes(self)
    }

    /// Parses stored manifest bytes.
    ///
    /// # Errors
    ///
    /// `corrupt` when `bytes` do not parse as a manifest.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        serde_json::from_slice(bytes)
            .map_err(|e| NormaError::corrupt(format!("manifest does not parse: {e}")))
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
        if prev.format == MANIFEST_FORMAT_V1 || prev_dropped {
            Some(prev.tx)
        } else {
            prev.prev_drop_tx
        }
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
pub(crate) mod tests {
    use super::*;

    /// A minimal valid manifest for tests.
    pub(crate) fn sample(tx: u64, prev: Option<Sha256>) -> Manifest {
        let db_id = DbId::parse("6f1c2d3e-4f50-4a6b-8c7d-9e0f1a2b3c4d").unwrap();
        let pack_sha = Sha256::digest(b"pack");
        Manifest {
            format: MANIFEST_FORMAT,
            db_id,
            tx: Tx::new(tx).unwrap(),
            prev_sha256: prev,
            committed_at: TimestampUs(1_765_500_000_000_000 + i64::try_from(tx).unwrap()),
            writer: WriterInfo {
                epoch: 1,
                id: "committer-test".into(),
            },
            kind: if tx == 1 {
                CommitKind::Create
            } else {
                CommitKind::Ingest
            },
            batches: vec![],
            pack: PackRef {
                id: "legal".into(),
                version: "1.0.0".into(),
                sha256: pack_sha,
                path: format!("packs/{}.toml", pack_sha.to_hex()),
            },
            layout_epoch: LayoutEpoch::MIN,
            next: NextIds::default(),
            settings: DbSettings::default(),
            lexical_stats: BTreeMap::new(),
            segments: vec![],
            wal: vec![],
            prev_drop_tx: None,
            summary: CommitSummary::default(),
        }
    }

    #[test]
    fn spec_example_round_trips() {
        let h = |c: char| c.to_string().repeat(64);
        let text = format!(
            r#"{{
  "format": 1,
  "db_id": "6f1c2d3e-4f50-4a6b-8c7d-9e0f1a2b3c4d",
  "tx": 42,
  "prev_sha256": "{a}",
  "committed_at": 1765500000000000,
  "writer": {{"epoch": 3, "id": "committer-eu-1"}},
  "kind": "ingest",
  "batches": ["01JF0000000000000000000000"],
  "pack": {{"id": "legal", "version": "1.2.0", "sha256": "{c}",
           "path": "packs/{c}.toml"}},
  "layout_epoch": 2,
  "next": {{"node_id": 100001, "version_id": 250001, "edge_id": 900001,
           "mention_id": 40001, "review_id": 7001, "acl_set_id": 13,
           "segment_id": 162}},
  "settings": {{"retention_secs": 2592000, "grace_secs": 259200,
               "state_history": "forever", "hidden_context": "silent"}},
  "lexical_stats": {{"body": {{"docs": 1200000, "total_len": 96000000}}}},
  "segments": [
    {{
      "id": "00000000000000a1",
      "level": 0,
      "tx_min": 42, "tx_max": 42,
      "rows": {{"nodes": 120, "versions": 4000, "passages": 9000, "edges": 15000}},
      "ids": {{"node": [99881, 100000], "version": [246001, 250000],
              "edge": [885001, 900000]}},
      "zone": {{"min_valid_from": 7305, "max_valid_to": 2147483647,
               "min_asserted_at": 7330, "has_undated": false,
               "scopes": ["sa"]}},
      "canonical": [
        {{"table": "versions", "format": "parquet",
         "path": "segments/00000000000000a1/canonical/versions.parquet",
         "rows": 4000, "size": 181234, "sha256": "{d}"}}
      ],
      "index": [
        {{"name": "rows",
         "path": "segments/00000000000000a1/index/e2/rows.nrmx",
         "size": 40960, "sha256": "{e}"}}
      ],
      "patch": null
    }}
  ],
  "summary": {{"added": {{"versions": 4000, "edges": 15000}},
              "state_changes": 12, "triggered": 3}}
}}"#,
            a = h('a'),
            c = h('c'),
            d = h('d'),
            e = h('e'),
        );
        let m = Manifest::from_bytes(text.as_bytes()).unwrap();
        assert_eq!(m.tx.get(), 42);
        assert_eq!(m.writer.epoch, 3);
        assert_eq!(m.next.segment_id, 162);
        let seg = &m.segments[0];
        assert_eq!(seg.zone.min_valid_from, Some(Day(7305)));
        assert_eq!(seg.zone.max_valid_to, Some(normadb_types::DAY_MAX));
        assert_eq!(seg.zone.min_asserted_at, Some(Day(7330)));
        assert!(!seg.zone.has_undated);
        assert_eq!(seg.ids.node, Some([99881, 100000]));
        assert_eq!(m.files().count(), 2);
        m.validate_self().unwrap();
        let bytes = m.to_canonical_bytes().unwrap();
        let back = Manifest::from_bytes(&bytes).unwrap();
        assert_eq!(back, m);
        assert_eq!(back.to_canonical_bytes().unwrap(), bytes);
        let s = String::from_utf8(bytes).unwrap();
        assert!(s.starts_with(r#"{"batches":["01JF0000000000000000000000"],"committed_at":"#));
        assert!(s.contains(
            r#""zone":{"has_undated":false,"max_valid_to":2147483647,"min_asserted_at":7330,"min_valid_from":7305,"scopes":["sa"]}"#
        ));
        assert!(s.contains(r#""patch":null"#));
        assert!(m.segment(SegmentId::new(0xa1).unwrap()).is_some());
    }

    #[test]
    fn unknown_fields_are_rejected() {
        let mut v = serde_json::to_value(sample(1, None)).unwrap();
        v["surprise"] = serde_json::json!(1);
        let bytes = serde_json::to_vec(&v).unwrap();
        assert_eq!(
            Manifest::from_bytes(&bytes).unwrap_err().code(),
            normadb_types::ErrorCode::Corrupt
        );
    }

    #[test]
    fn successor_rules() {
        let m1 = sample(1, None);
        let h1 = m1.sha256().unwrap();
        let good = sample(2, Some(h1));
        good.validate_successor(&m1, h1).unwrap();

        let mut bad = good.clone();
        bad.prev_sha256 = Some(Sha256::digest(b"other"));
        assert!(bad.validate_successor(&m1, h1).is_err());

        let mut bad = good.clone();
        bad.committed_at = TimestampUs(0);
        assert!(bad.validate_successor(&m1, h1).is_err());

        let mut prev = m1.clone();
        prev.writer.epoch = 5;
        let hp = prev.sha256().unwrap();
        let mut bad = good.clone();
        bad.prev_sha256 = Some(hp);
        let err = bad.validate_successor(&prev, hp).unwrap_err();
        assert!(err.message().contains("writer.epoch"), "{err}");

        let mut bad = good.clone();
        bad.tx = Tx::new(3).unwrap();
        assert!(bad.validate_successor(&m1, h1).is_err());

        let mut prev = m1.clone();
        prev.next.edge_id = 10;
        let hp = prev.sha256().unwrap();
        let mut bad = good.clone();
        bad.prev_sha256 = Some(hp);
        let err = bad.validate_successor(&prev, hp).unwrap_err();
        assert!(err.message().contains("next.edge_id"), "{err}");

        let mut bad = good;
        bad.db_id = DbId::generate();
        assert!(bad.validate_successor(&m1, h1).is_err());

        let mut bad = sample(1, Some(h1));
        assert!(bad.validate_self().is_err());
        bad.prev_sha256 = None;
        bad.format = 4;
        assert!(bad.validate_self().is_err());
        bad.format = 0;
        assert!(bad.validate_self().is_err());
    }

    fn wal_entry(id: u64, tx: u64, patch: bool) -> WalEntry {
        let sid = SegmentId::new(id).unwrap();
        WalEntry {
            id: sid,
            tx: Tx::new(tx).unwrap(),
            rows: SegmentRowCounts {
                nodes: 1,
                versions: 2,
                passages: 4,
                edges: 3,
            },
            ids: SegmentIdRanges {
                node: Some([100_001, 100_001]),
                version: Some([250_001, 250_002]),
                edge: None,
                added_vectors: None,
            },
            zone: SegmentZoneMap::default(),
            data: CanonicalFileRef {
                table: "wal".into(),
                format: "parquet".into(),
                path: crate::layout::wal_path(sid),
                rows: 14,
                size: 4820,
                sha256: Sha256::digest(&id.to_be_bytes()),
            },
            delta_patch: patch.then(|| WalPatchRef {
                path: crate::layout::wal_patch_path(sid),
                size: 512,
                sha256: Sha256::digest(b"patch"),
            }),
        }
    }

    #[test]
    fn format_2_wal_and_prev_drop_tx() {
        let mut m = sample(43, Some(Sha256::digest(b"prev")));
        m.next.segment_id = 0xa4;
        m.wal = vec![wal_entry(0xa2, 42, false), wal_entry(0xa3, 43, true)];
        m.prev_drop_tx = Some(Tx::new(30).unwrap());
        m.validate_self().unwrap();
        let files: Vec<String> = m.files().map(|f| f.path).collect();
        assert_eq!(
            files,
            [
                "wal/00000000000000a2.parquet",
                "wal/00000000000000a3.parquet",
                "wal/00000000000000a3.patch.nrmx"
            ]
        );
        let bytes = m.to_canonical_bytes().unwrap();
        let text = std::str::from_utf8(&bytes).unwrap();
        assert!(text.contains(r#""format":3"#));
        assert!(text.contains(r#""prev_drop_tx":30"#));
        assert!(text.contains(r#""delta_patch":null"#));
        assert_eq!(Manifest::from_bytes(&bytes).unwrap(), m);
        assert!(m.wal_entry(SegmentId::new(0xa3).unwrap()).is_some());
        assert!(m.wal_entry(SegmentId::new(0xa1).unwrap()).is_none());

        let empty = sample(2, Some(Sha256::digest(b"p")));
        let text = String::from_utf8(empty.to_canonical_bytes().unwrap()).unwrap();
        assert!(!text.contains("\"wal\"") && !text.contains("prev_drop_tx"));

        let mut bad = m.clone();
        bad.wal.swap(0, 1);
        assert!(bad.validate_self().is_err());
        let mut bad = m.clone();
        bad.prev_drop_tx = Some(Tx::new(43).unwrap());
        assert!(bad.validate_self().is_err());
        let mut bad = m.clone();
        bad.next.segment_id = 0xa3;
        assert!(bad.validate_self().is_err());
        let mut bad = m.clone();
        bad.wal[1].tx = Tx::new(44).unwrap();
        assert!(bad.validate_self().is_err());
        let mut bad = m.clone();
        bad.wal[0].tx = Tx::new(43).unwrap();
        bad.wal[1].tx = Tx::new(42).unwrap();
        assert!(bad.validate_self().is_err());
        let mut bad = m.clone();
        bad.segments.push(SegmentEntry {
            id: SegmentId::new(0xa2).unwrap(),
            level: 0,
            tx_min: Tx::MIN,
            tx_max: Tx::MIN,
            rows: SegmentRowCounts::default(),
            ids: SegmentIdRanges::default(),
            zone: SegmentZoneMap::default(),
            canonical: vec![],
            index: vec![],
            patch: None,
        });
        let err = bad.validate_self().unwrap_err();
        assert!(err.message().contains("reuses a segment id"), "{err}");
        let mut bad = m;
        bad.format = MANIFEST_FORMAT_V1;
        assert!(bad.validate_self().is_err());
    }

    #[test]
    fn unknown_format_is_corrupt() {
        let mut v = serde_json::to_value(sample(1, None)).unwrap();
        v["format"] = serde_json::json!(4);
        let m = Manifest::from_bytes(&serde_json::to_vec(&v).unwrap()).unwrap();
        assert_eq!(
            m.validate_self().unwrap_err().code(),
            normadb_types::ErrorCode::Corrupt
        );
    }

    #[test]
    fn v1_manifests_still_read() {
        let mut v1 = sample(1, None);
        v1.format = MANIFEST_FORMAT_V1;
        let bytes = v1.to_canonical_bytes().unwrap();
        let back = Manifest::from_bytes(&bytes).unwrap();
        back.validate_self().unwrap();
        assert!(back.wal.is_empty() && back.prev_drop_tx.is_none());
        let h1 = back.sha256().unwrap();

        let mut v1b = sample(2, Some(h1));
        v1b.format = MANIFEST_FORMAT_V1;
        v1b.validate_successor(&back, h1).unwrap();

        let mut v2 = sample(2, Some(h1));
        assert!(v2.validate_successor(&back, h1).is_err());
        v2.prev_drop_tx = Manifest::successor_prev_drop_tx(&back, false);
        assert_eq!(v2.prev_drop_tx, Some(Tx::MIN));
        v2.validate_successor(&back, h1).unwrap();

        let h2 = v2.sha256().unwrap();
        let mut back_to_v1 = sample(3, Some(h2));
        back_to_v1.format = MANIFEST_FORMAT_V1;
        assert!(back_to_v1.validate_successor(&v2, h2).is_err());
    }

    #[test]
    fn format_3_follows_format_2_and_never_precedes_it() {
        let mut v2 = sample(1, None);
        v2.format = MANIFEST_FORMAT_V2;
        v2.validate_self().unwrap();
        let h2 = v2.sha256().unwrap();
        let mut v3 = sample(2, Some(h2));
        v3.prev_drop_tx = Manifest::successor_prev_drop_tx(&v2, false);
        assert_eq!(v3.format, 3);
        v3.validate_successor(&v2, h2).unwrap();

        let h3 = v3.sha256().unwrap();
        let mut back_to_v2 = sample(3, Some(h3));
        back_to_v2.format = MANIFEST_FORMAT_V2;
        back_to_v2.prev_drop_tx = v3.prev_drop_tx;
        let err = back_to_v2.validate_successor(&v3, h3).unwrap_err();
        assert!(
            err.message().contains("format 2 cannot follow format 3"),
            "{err}"
        );
    }

    #[test]
    fn prev_drop_tx_follows_drops() {
        let seg = |id: u64, patch: Option<u64>| SegmentEntry {
            id: SegmentId::new(id).unwrap(),
            level: 0,
            tx_min: Tx::MIN,
            tx_max: Tx::MIN,
            rows: SegmentRowCounts::default(),
            ids: SegmentIdRanges::default(),
            zone: SegmentZoneMap::default(),
            canonical: vec![],
            index: vec![IndexFileRef {
                name: "rows".into(),
                path: format!("segments/{id:016x}/index/e1/rows.nrmx"),
                size: 1,
                sha256: Sha256::digest(b"r"),
            }],
            patch: patch.map(|t| PatchFileRef {
                tx: Tx::new(t).unwrap(),
                path: format!("patches/{id:016x}/{t:020}.nrmx"),
                size: 1,
                sha256: Sha256::digest(b"p"),
            }),
        };
        let mut a = sample(5, Some(Sha256::digest(b"4")));
        a.next.segment_id = 10;
        a.segments = vec![seg(1, None)];
        a.prev_drop_tx = Some(Tx::new(3).unwrap());
        let ha = a.sha256().unwrap();

        let mut b = sample(6, Some(ha));
        b.next.segment_id = 10;
        b.segments = vec![seg(1, None), seg(2, None)];
        assert!(!b.drops_files_from(&a));
        b.prev_drop_tx = Manifest::successor_prev_drop_tx(&a, false);
        assert_eq!(b.prev_drop_tx, Some(Tx::new(3).unwrap()));
        b.validate_successor(&a, ha).unwrap();
        let hb = b.sha256().unwrap();

        let mut c = sample(7, Some(hb));
        c.next.segment_id = 10;
        c.segments = vec![seg(1, Some(7)), seg(2, None)];
        assert!(!c.drops_files_from(&b));
        c.prev_drop_tx = b.prev_drop_tx;
        let hc = c.sha256().unwrap();

        let mut d = sample(8, Some(hc));
        d.next.segment_id = 10;
        d.segments = vec![seg(1, Some(8)), seg(2, None)];
        assert!(d.drops_files_from(&c));
        d.prev_drop_tx = c.prev_drop_tx;
        let hd = d.sha256().unwrap();

        let mut e = sample(9, Some(hd));
        e.next.segment_id = 10;
        e.segments = d.segments.clone();
        e.prev_drop_tx = Manifest::successor_prev_drop_tx(&d, true);
        assert_eq!(e.prev_drop_tx, Some(Tx::new(8).unwrap()));
        e.validate_successor(&d, hd).unwrap();

        let mut bad = e;
        bad.prev_drop_tx = Some(Tx::new(2).unwrap());
        assert!(bad.validate_successor(&d, hd).is_err());
        bad.prev_drop_tx = None;
        assert!(bad.validate_successor(&d, hd).is_err());
    }

    #[test]
    fn segments_must_be_sorted() {
        let mut m = sample(1, None);
        m.next.segment_id = 10;
        let seg = |id: u64| SegmentEntry {
            id: SegmentId::new(id).unwrap(),
            level: 0,
            tx_min: Tx::MIN,
            tx_max: Tx::MIN,
            rows: SegmentRowCounts::default(),
            ids: SegmentIdRanges::default(),
            zone: SegmentZoneMap::default(),
            canonical: vec![],
            index: vec![],
            patch: None,
        };
        m.segments = vec![seg(1), seg(3)];
        m.validate_self().unwrap();
        m.segments = vec![seg(3), seg(1)];
        assert!(m.validate_self().is_err());
        m.segments = vec![seg(3), seg(3)];
        assert!(m.validate_self().is_err());
        m.segments = vec![seg(10)];
        assert!(m.validate_self().is_err());
    }

    fn zone(min_asserted_at: Option<Day>, has_undated: bool) -> SegmentZoneMap {
        SegmentZoneMap {
            min_valid_from: Some(Day(7305)),
            max_valid_to: Some(normadb_types::DAY_MAX),
            min_asserted_at,
            has_undated,
            scopes: vec!["sa".into()],
        }
    }

    #[test]
    fn zone_map_serializes_asserted_fields() {
        let z = zone(Some(Day(7330)), false);
        let bytes = jcs::to_jcs_bytes(&z).unwrap();
        assert_eq!(
            std::str::from_utf8(&bytes).unwrap(),
            r#"{"has_undated":false,"max_valid_to":2147483647,"min_asserted_at":7330,"min_valid_from":7305,"scopes":["sa"]}"#
        );
        let back: SegmentZoneMap = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(back, z);

        let z = zone(None, true);
        let bytes = jcs::to_jcs_bytes(&z).unwrap();
        assert_eq!(
            std::str::from_utf8(&bytes).unwrap(),
            r#"{"has_undated":true,"max_valid_to":2147483647,"min_asserted_at":null,"min_valid_from":7305,"scopes":["sa"]}"#
        );
        let back: SegmentZoneMap = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(back, z);

        for missing in ["min_asserted_at", "has_undated"] {
            let mut v = serde_json::to_value(zone(Some(Day(1)), false)).unwrap();
            v.as_object_mut().unwrap().remove(missing);
            assert!(
                serde_json::from_value::<SegmentZoneMap>(v).is_err(),
                "{missing} must be required"
            );
        }
        let mut v = serde_json::to_value(zone(None, false)).unwrap();
        v["max_asserted_at"] = serde_json::json!(9);
        assert!(serde_json::from_value::<SegmentZoneMap>(v).is_err());
    }

    #[test]
    fn manifest_hash_covers_asserted_fields() {
        let mut m = sample(1, None);
        m.next.segment_id = 2;
        m.segments.push(SegmentEntry {
            id: SegmentId::new(1).unwrap(),
            level: 0,
            tx_min: Tx::MIN,
            tx_max: Tx::MIN,
            rows: SegmentRowCounts::default(),
            ids: SegmentIdRanges::default(),
            zone: zone(Some(Day(7330)), false),
            canonical: vec![],
            index: vec![],
            patch: None,
        });
        m.validate_self().unwrap();
        let bytes = m.to_canonical_bytes().unwrap();
        let back = Manifest::from_bytes(&bytes).unwrap();
        assert_eq!(back, m);
        assert_eq!(back.to_canonical_bytes().unwrap(), bytes);
        let h = m.sha256().unwrap();

        let mut other = m.clone();
        other.segments[0].zone.has_undated = true;
        assert_ne!(other.sha256().unwrap(), h);
        let mut other = m.clone();
        other.segments[0].zone.min_asserted_at = None;
        assert_ne!(other.sha256().unwrap(), h);
    }

    #[test]
    fn cutoff_pruning_rules() {
        let a = Day(7330);
        for z in [
            zone(None, false),
            zone(Some(Day(9000)), false),
            zone(None, true),
        ] {
            assert!(z.may_match_cutoff(None, false));
            assert!(z.may_match_cutoff(None, true));
        }
        assert!(zone(None, false).may_match_cutoff(Some(a), true));
        assert!(zone(Some(Day(9000)), false).may_match_cutoff(Some(a), true));
        assert!(zone(None, true).may_match_cutoff(Some(a), false));
        assert!(zone(Some(Day(9000)), true).may_match_cutoff(Some(a), false));
        assert!(!zone(None, false).may_match_cutoff(Some(a), false));
        assert!(!zone(None, false).may_match_cutoff(Some(normadb_types::DAY_MAX), false));
        assert!(!zone(Some(Day(7331)), false).may_match_cutoff(Some(a), false));
        assert!(zone(Some(a), false).may_match_cutoff(Some(a), false));
        assert!(zone(Some(Day(7000)), false).may_match_cutoff(Some(a), false));
        assert!(!SegmentZoneMap::default().may_match_cutoff(Some(a), false));
    }
}
