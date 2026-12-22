//! Canonical row order and passage limits.

use std::collections::BTreeMap;

use normadb_canonical::{SegmentData, VersionRow};
use normadb_types::{Day, NodeId, NormaError, Result, VersionId};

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
