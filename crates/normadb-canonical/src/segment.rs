//! [`SegmentData`]: the logical rows of one segment.

use std::collections::{BTreeMap, BTreeSet};

use normadb_types::VersionId;

use crate::error::Result;
use crate::rows::{
    AclSetRow, EdgeRow, EdgeStateRow, ErasureRow, MentionRow, MentionStateRow, NodeRow,
    NodeStateRow, PassageRow, ReviewRow, TextBlockRow, UriAliasRow, VectorRow, VersionRow,
    VersionStateRow, WithdrawalRow,
};
use crate::text_blocks::reassemble_text;

/// Appends `rows` to `table`, without copying a row when `table` is empty.
fn extend<R>(table: &mut Vec<R>, rows: Vec<R>) {
    if table.is_empty() {
        *table = rows;
    } else {
        table.extend(rows);
    }
}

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
    /// The total number of rows, vectors included.
    #[must_use]
    pub fn row_count(&self) -> usize {
        self.nodes.len()
            + self.uri_aliases.len()
            + self.node_state.len()
            + self.versions.len()
            + self.text_blocks.len()
            + self.version_state.len()
            + self.passages.len()
            + self.vectors.values().map(Vec::len).sum::<usize>()
            + self.edges.len()
            + self.edge_state.len()
            + self.mentions.len()
            + self.mention_state.len()
            + self.reviews.len()
            + self.acl_sets.len()
            + self.erasures.len()
            + self.withdrawals.len()
    }

    /// Whether the segment has no rows at all.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.row_count() == 0
    }

    /// Appends the rows of `other`, table by table.
    pub fn append(&mut self, other: Self) {
        extend(&mut self.nodes, other.nodes);
        extend(&mut self.uri_aliases, other.uri_aliases);
        extend(&mut self.node_state, other.node_state);
        extend(&mut self.versions, other.versions);
        extend(&mut self.text_blocks, other.text_blocks);
        extend(&mut self.version_state, other.version_state);
        extend(&mut self.passages, other.passages);
        for (space, rows) in other.vectors {
            extend(self.vectors.entry(space).or_default(), rows);
        }
        extend(&mut self.edges, other.edges);
        extend(&mut self.edge_state, other.edge_state);
        extend(&mut self.mentions, other.mentions);
        extend(&mut self.mention_state, other.mention_state);
        extend(&mut self.reviews, other.reviews);
        extend(&mut self.acl_sets, other.acl_sets);
        extend(&mut self.erasures, other.erasures);
        extend(&mut self.withdrawals, other.withdrawals);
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
