//! Segment data, canonical row order and passage limits.

use std::collections::{BTreeMap, BTreeSet};

use normadb_canonical::{
    reassemble_text, AclSetRow, EdgeRow, EdgeStateRow, ErasureRow, MentionRow, MentionStateRow,
    NodeRow, NodeStateRow, PassageRow, ReviewRow, TextBlockRow, UriAliasRow, VectorRow, VersionRow,
    VersionStateRow, WalTables, WithdrawalRow,
};
use normadb_types::{Day, NodeId, NormaError, Result, VersionId};

/// The logical rows of one segment, one vector per canonical table.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SegmentData {
    /// `nodes`.
    pub nodes: Vec<NodeRow>,
    /// `uri_aliases`.
    pub uri_aliases: Vec<UriAliasRow>,
    /// `node_state`.
    pub node_state: Vec<NodeStateRow>,
    /// `versions`.
    pub versions: Vec<VersionRow>,
    /// `text_blocks`.
    pub text_blocks: Vec<TextBlockRow>,
    /// `version_state`.
    pub version_state: Vec<VersionStateRow>,
    /// `passages`.
    pub passages: Vec<PassageRow>,
    /// `vectors.<space>`, by space name.
    pub vectors: BTreeMap<String, Vec<VectorRow>>,
    /// `edges`.
    pub edges: Vec<EdgeRow>,
    /// `edge_state`.
    pub edge_state: Vec<EdgeStateRow>,
    /// `mentions`.
    pub mentions: Vec<MentionRow>,
    /// `mention_state`.
    pub mention_state: Vec<MentionStateRow>,
    /// `reviews`.
    pub reviews: Vec<ReviewRow>,
    /// `acl_sets`.
    pub acl_sets: Vec<AclSetRow>,
    /// `erasures`.
    pub erasures: Vec<ErasureRow>,
    /// `withdrawals`.
    pub withdrawals: Vec<WithdrawalRow>,
}

impl SegmentData {
    /// The rows as the tables of a write-ahead log entry.
    #[must_use]
    pub fn to_wal_tables(&self) -> WalTables {
        self.clone().into_wal_tables()
    }

    /// The rows as the tables of a write-ahead log entry, moved.
    #[must_use]
    pub fn into_wal_tables(self) -> WalTables {
        WalTables {
            nodes: self.nodes,
            uri_aliases: self.uri_aliases,
            node_state: self.node_state,
            versions: self.versions,
            text_blocks: self.text_blocks,
            version_state: self.version_state,
            passages: self.passages,
            vectors: self.vectors,
            edges: self.edges,
            edge_state: self.edge_state,
            mentions: self.mentions,
            mention_state: self.mention_state,
            reviews: self.reviews,
            acl_sets: self.acl_sets,
            erasures: self.erasures,
            withdrawals: self.withdrawals,
        }
    }

    /// The rows of a decoded write-ahead log entry.
    #[must_use]
    pub fn from_wal_tables(t: WalTables) -> Self {
        Self {
            nodes: t.nodes,
            uri_aliases: t.uri_aliases,
            node_state: t.node_state,
            versions: t.versions,
            text_blocks: t.text_blocks,
            version_state: t.version_state,
            passages: t.passages,
            vectors: t.vectors,
            edges: t.edges,
            edge_state: t.edge_state,
            mentions: t.mentions,
            mention_state: t.mention_state,
            reviews: t.reviews,
            acl_sets: t.acl_sets,
            erasures: t.erasures,
            withdrawals: t.withdrawals,
        }
    }

    /// Whether the segment has no rows at all.
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
            && self.uri_aliases.is_empty()
            && self.node_state.is_empty()
            && self.versions.is_empty()
            && self.text_blocks.is_empty()
            && self.version_state.is_empty()
            && self.passages.is_empty()
            && self.vectors.values().all(Vec::is_empty)
            && self.edges.is_empty()
            && self.edge_state.is_empty()
            && self.mentions.is_empty()
            && self.mention_state.is_empty()
            && self.reviews.is_empty()
            && self.acl_sets.is_empty()
            && self.erasures.is_empty()
            && self.withdrawals.is_empty()
    }

    /// The version IDs of the segment's vector rows for passages of
    /// earlier segments: every vector row whose version the segment does
    /// not hold (format 3).
    #[must_use]
    pub fn added_vector_versions(&self) -> BTreeSet<VersionId> {
        let own = self.own_version_ids();
        self.vectors
            .values()
            .flatten()
            .map(|r| r.version_id)
            .filter(|v| !own.contains(v))
            .collect()
    }

    /// The inclusive range of [`Self::added_vector_versions`], as recorded
    /// in the manifest's `ids.added_vectors`.
    #[must_use]
    pub fn added_vector_range(&self) -> Option<[u64; 2]> {
        let added = self.added_vector_versions();
        Some([added.first()?.get(), added.last()?.get()])
    }

    /// The version IDs whose content the segment holds.
    #[must_use]
    pub fn own_version_ids(&self) -> BTreeSet<VersionId> {
        self.versions.iter().map(|v| v.version_id).collect()
    }

    /// The text of every version of the segment, reassembled from its
    /// blocks. Versions without blocks have empty text.
    ///
    /// # Errors
    ///
    /// `corrupt` if the blocks of a version do not reassemble (a gap, a
    /// duplicate block or invalid UTF-8).
    pub fn version_texts(&self) -> Result<BTreeMap<VersionId, String>> {
        let mut out = BTreeMap::new();
        match contiguous_block_runs(&self.text_blocks) {
            Some(runs) => {
                for v in &self.versions {
                    let text = match runs.get(&v.version_id) {
                        Some(blocks) => reassemble_text(blocks)?,
                        None => String::new(),
                    };
                    out.insert(v.version_id, text);
                }
            }
            None => {
                let mut by_version: BTreeMap<VersionId, Vec<TextBlockRow>> = BTreeMap::new();
                for b in &self.text_blocks {
                    by_version.entry(b.version_id).or_default().push(b.clone());
                }
                for v in &self.versions {
                    let text = match by_version.get_mut(&v.version_id) {
                        Some(blocks) => {
                            blocks.sort_by_key(|b| b.block_no);
                            reassemble_text(blocks)?
                        }
                        None => String::new(),
                    };
                    out.insert(v.version_id, text);
                }
            }
        }
        Ok(out)
    }
}

/// The blocks of each version as one sub-slice, when every version's blocks
/// are adjacent and ascending by `block_no` (what `sort_segment_data`
/// produces); `None` otherwise. Lets [`SegmentData::version_texts`]
/// reassemble without cloning any block.
fn contiguous_block_runs(blocks: &[TextBlockRow]) -> Option<BTreeMap<VersionId, &[TextBlockRow]>> {
    let mut runs: BTreeMap<VersionId, &[TextBlockRow]> = BTreeMap::new();
    let mut rest = blocks;
    while let Some(first) = rest.first() {
        let len = rest
            .iter()
            .position(|b| b.version_id != first.version_id)
            .unwrap_or(rest.len());
        let (run, tail) = rest.split_at(len);
        if !run
            .windows(2)
            .all(|w| matches!(w, [a, b] if a.block_no < b.block_no))
            || runs.insert(first.version_id, run).is_some()
        {
            return None;
        }
        rest = tail;
    }
    Some(runs)
}

pub(super) fn corrupt(msg: impl Into<String>) -> NormaError {
    NormaError::corrupt(msg.into())
}

/// Sorts every table into the row order of spec 02 §4.1.
///
/// `version_valid_from` gives the `valid_from` of every version of the
/// segment at build time (see
/// [`SidecarBuildContext::valid_from_map`](crate::build::segment::SidecarBuildContext::valid_from_map)).
/// Tables the spec leaves unordered use a total order on their key:
/// `uri_aliases` by URI, `erasures` by `(target_type, target_id, tx)`,
/// `withdrawals` by `(batch_id, tx)`.
///
/// # Errors
///
/// `corrupt` if a version has no entry in `version_valid_from`, two
/// versions share a `version_id`, two passages or two vectors of one space
/// share `(version_id, seq)`, or a text block or passage names a version
/// the segment does not hold. Vectors of versions the segment does not hold
/// (passages of earlier segments, format 3) follow the others, by
/// `(version_id, seq)`.
pub fn sort_segment_data(
    data: &mut SegmentData,
    version_valid_from: &BTreeMap<VersionId, Day>,
) -> Result<()> {
    let mut keyed: Vec<(Day, NodeId, VersionId, VersionRow)> =
        Vec::with_capacity(data.versions.len());
    for v in data.versions.drain(..) {
        let vf = *version_valid_from.get(&v.version_id).ok_or_else(|| {
            corrupt(format!(
                "no build-time valid_from for version {}",
                v.version_id
            ))
        })?;
        keyed.push((vf, v.node_id, v.version_id, v));
    }
    keyed.sort_by_key(|a| (a.0, a.1, a.2));
    if keyed.windows(2).any(|w| matches!(w, [a, b] if a.2 == b.2)) {
        return Err(corrupt("duplicate version_id in segment"));
    }
    data.versions = keyed.into_iter().map(|k| k.3).collect();
    let ord: BTreeMap<VersionId, u32> = data
        .versions
        .iter()
        .zip(0u32..)
        .map(|(v, i)| (v.version_id, i))
        .collect();
    let vord = |vid: VersionId, what: &str| -> Result<u32> {
        ord.get(&vid).copied().ok_or_else(|| {
            corrupt(format!(
                "{what} row of version {vid}, which the segment does not hold"
            ))
        })
    };

    let mut blocks = Vec::with_capacity(data.text_blocks.len());
    for b in data.text_blocks.drain(..) {
        blocks.push(((vord(b.version_id, "text_blocks")?, b.block_no), b));
    }
    blocks.sort_by_key(|x| x.0);
    data.text_blocks = blocks.into_iter().map(|x| x.1).collect();

    let mut passages = Vec::with_capacity(data.passages.len());
    for p in data.passages.drain(..) {
        passages.push(((vord(p.version_id, "passages")?, p.seq), p));
    }
    passages.sort_by_key(|x| x.0);
    if passages
        .windows(2)
        .any(|w| matches!(w, [a, b] if a.0 == b.0))
    {
        return Err(corrupt("duplicate (version_id, seq) passage"));
    }
    data.passages = passages.into_iter().map(|x| x.1).collect();

    for (space, rows) in &mut data.vectors {
        let mut keyed = Vec::with_capacity(rows.len());
        for r in rows.drain(..) {
            let key = match ord.get(&r.version_id) {
                Some(o) => (false, u64::from(*o), r.seq),
                None => (true, r.version_id.get(), r.seq),
            };
            keyed.push((key, r));
        }
        keyed.sort_by_key(|x| x.0);
        if keyed.windows(2).any(|w| matches!(w, [a, b] if a.0 == b.0)) {
            return Err(corrupt(format!(
                "vectors.{space}: two vectors for one passage"
            )));
        }
        *rows = keyed.into_iter().map(|x| x.1).collect();
    }
    data.vectors.retain(|_, rows| !rows.is_empty());

    data.nodes.sort_by_key(|n| n.node_id);
    data.uri_aliases.sort_by(|a, b| a.uri.cmp(&b.uri));
    data.node_state.sort_by_key(|s| (s.node_id, s.tx));
    data.version_state.sort_by_key(|s| (s.version_id, s.tx));
    data.edges.sort_by_key(|e| e.edge_id);
    data.edge_state.sort_by_key(|s| (s.edge_id, s.tx));
    data.mentions.sort_by_key(|m| m.mention_id);
    data.mention_state.sort_by_key(|s| (s.mention_id, s.tx));
    data.reviews.sort_by_key(|r| r.review_id);
    data.acl_sets.sort_by_key(|a| a.acl_set_id);
    data.erasures.sort_by(|a, b| {
        (&a.target_type, a.target_id, a.tx).cmp(&(&b.target_type, b.target_id, b.tx))
    });
    data.withdrawals
        .sort_by(|a, b| (&a.batch_id, a.tx).cmp(&(&b.batch_id, b.tx)));
    Ok(())
}

/// Which tables [`load_segment_data`](crate::build::segment::load_segment_data) reads.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum LoadScope {
    /// Every table.
    All,
    /// Every table except `text_blocks`, `passages` and `vectors.*` (what a
    /// [`DatabaseSnapshot`](crate::build::snapshot::DatabaseSnapshot) needs).
    Metadata,
}

/// The most passages one built or merged segment may hold until streaming
/// builds land: a build and a compaction merge hold the whole segment in
/// memory.
pub const DEFAULT_MAX_SEGMENT_PASSAGES: u64 = 4_000_000;

/// Checks that a segment of `passages` passages stays within `max`.
///
/// # Errors
///
/// `invalid_request` when `passages` exceeds `max`.
pub fn check_segment_passages(passages: usize, max: u64) -> Result<()> {
    let n = u64::try_from(passages).unwrap_or(u64::MAX);
    if n > max {
        return Err(NormaError::invalid_request(format!(
            "a segment of {n} passages exceeds the cap of {max} passages per segment; \
             split the batch"
        )));
    }
    Ok(())
}
