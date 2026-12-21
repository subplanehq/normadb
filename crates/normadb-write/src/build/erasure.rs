//! The closure of an erasure request (spec 01 §11, W9).
//!
//! Erasing a node erases every version of it, every edge incident to it
//! and every mention resolved to it or found in one of its versions; the
//! node's URIs and attributes are rewritten by compaction. Erasing a
//! node's attributes touches nothing else.

use std::collections::BTreeSet;

use normadb_canonical::{EdgeRow, MentionRow, ReviewRow, VersionRow};
use normadb_store::{is_missing_object, DatabaseStore, Manifest, NextIds};
use normadb_types::{ErrorCode, NodeId, Result, Sha256, Source, TargetType, Tx};

use crate::build::view::SnapshotView;

/// The `source.uri` an erased row keeps (W9).
pub const ERASED_SOURCE_URI: &str = "urn:normadb:erased";

/// Whether a source carries nothing an erasure must remove.
#[inline]
#[must_use]
pub fn source_is_blank(s: &Source) -> bool {
    s.uri == ERASED_SOURCE_URI && s.locator.is_none() && s.sha256.is_none()
}

/// Blanks the URI, locator and digest of an erased row's source (W9).
pub fn blank_source(s: &mut Source) {
    ERASED_SOURCE_URI.clone_into(&mut s.uri);
    s.locator = None;
    s.sha256 = None;
}

/// Whether a review of an erased item carries nothing an erasure must
/// remove.
#[inline]
#[must_use]
pub fn review_is_blank(r: &ReviewRow) -> bool {
    r.principal.is_empty() && r.note.is_none()
}

/// Blanks the principal and note of a review of an erased item (W9); its
/// class, verdict and tier remain, so review rules still evaluate.
pub fn blank_review(r: &mut ReviewRow) {
    r.principal.clear();
    r.note = None;
}

/// Blanks what removing a version's content removes from its row: title,
/// text, attributes and evidence (spec 01 §11, spec 03 §10). The row stays
/// self-consistent: `text_len = 0` with the digest of the empty text.
pub fn blank_version(v: &mut VersionRow) {
    v.title = None;
    v.text_len = 0;
    v.text_sha256 = Sha256::digest(b"");
    v.attrs.clear();
    v.evidence.clear();
}

/// Blanks what removing an edge's content removes from its row: its
/// attributes and spans (spec 01 §11).
pub fn blank_edge(e: &mut EdgeRow) {
    e.evidence = None;
    e.target_span = None;
    e.attrs.clear();
}

/// Blanks what removing a mention's content removes from its row: its
/// surface text and expected kind.
pub fn blank_mention(m: &mut MentionRow) {
    m.surface.clear();
    m.expected_kind = None;
}

/// One removal of content: an erased item, or a batch withdrawn with
/// `purge = true`, with the commit that removed it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Removed<'a> {
    /// An erasure of `(target type, id)`.
    Item(TargetType, u64, Tx),
    /// A purge of the batch.
    Batch(&'a str, Tx),
}

/// The first ID not yet allocated for items of type `t` by the commit
/// whose next IDs are `next`.
#[inline]
fn next_id(next: &NextIds, t: TargetType) -> u64 {
    match t {
        TargetType::Node | TargetType::NodeAttrs => u64::from(next.node_id),
        TargetType::Version => next.version_id,
        TargetType::Edge => next.edge_id,
        TargetType::Mention => next.mention_id,
    }
}

/// Whether a removal committed after commit `at` reaches content `at`
/// holds: an erasure of an item `at` had allocated, or a purge of a batch
/// committed at or before `at`. Such a commit can no longer be replayed
/// exactly (spec 07 §5, D28): its files still hold content that logical
/// erasure hides from the removal's commit on. A purged batch's commit is
/// found among the manifests after `at`; a manifest that is gone counts as
/// reaching `at`.
///
/// # Errors
///
/// Any store error but a missing manifest.
pub async fn removal_reaches<'a>(
    store: &DatabaseStore,
    at: &Manifest,
    removed: impl IntoIterator<Item = Removed<'a>>,
) -> Result<bool> {
    let mut purged: BTreeSet<&str> = BTreeSet::new();
    let mut until = at.tx;
    for r in removed {
        match r {
            Removed::Item(t, id, tx) if tx > at.tx && id < next_id(&at.next, t) => return Ok(true),
            Removed::Batch(b, tx) if tx > at.tx => {
                purged.insert(b);
                until = until.max(tx);
            }
            Removed::Item(..) | Removed::Batch(..) => {}
        }
    }
    let mut t = at.tx.checked_next();
    while let Some(cur) = t.filter(|&c| c < until && !purged.is_empty()) {
        let m = match store.read_manifest_arc(cur).await {
            Ok((m, _)) => m,
            Err(e) if is_missing_object(&e) || e.code() == ErrorCode::ReplayUnavailable => {
                return Ok(true)
            }
            Err(e) => return Err(e),
        };
        for b in &m.batches {
            purged.remove(b.as_str());
        }
        t = cur.checked_next();
    }
    Ok(!purged.is_empty())
}

/// The node a `node` or `node_attrs` erasure target names.
#[must_use]
pub fn erasure_node(id: u64) -> Option<NodeId> {
    u32::try_from(id).ok().and_then(NodeId::new)
}

/// The items an erasure of `targets` also erases, beyond `targets`
/// themselves and items already erased: for each `node` target, its
/// versions, its incident edges (by source, destination node or the node a
/// destination mention resolves to) and the mentions resolved to it or
/// lying in one of its versions. With `version_mentions`, the mentions in
/// a directly targeted version are added too.
#[must_use]
pub fn erasure_closure(
    snap: &dyn SnapshotView,
    targets: &BTreeSet<(TargetType, u64)>,
    version_mentions: bool,
) -> BTreeSet<(TargetType, u64)> {
    let mut out: BTreeSet<(TargetType, u64)> = BTreeSet::new();
    let mut nodes: BTreeSet<NodeId> = BTreeSet::new();
    let mut versions: BTreeSet<u64> = BTreeSet::new();
    for &(t, id) in targets {
        match t {
            TargetType::Node => {
                let Some(n) = erasure_node(id) else {
                    continue;
                };
                nodes.insert(n);
                for v in snap.versions_of_node(n) {
                    out.insert((TargetType::Version, v.get()));
                    versions.insert(v.get());
                }
            }
            TargetType::Version if version_mentions => {
                versions.insert(id);
            }
            TargetType::Version
            | TargetType::Edge
            | TargetType::Mention
            | TargetType::NodeAttrs => {}
        }
    }
    if !nodes.is_empty() {
        for (id, e) in snap.edges() {
            let Some(row) = e.row() else {
                continue;
            };
            let dst = row
                .dst_node
                .or_else(|| row.dst_mention.and_then(|m| snap.mention_target(m)));
            if nodes.contains(&row.src_node) || dst.is_some_and(|d| nodes.contains(&d)) {
                out.insert((TargetType::Edge, id.get()));
            }
        }
    }
    if !nodes.is_empty() || !versions.is_empty() {
        for (id, m) in snap.mentions() {
            let in_version = m
                .row()
                .is_some_and(|r| versions.contains(&r.span.version_id.get()));
            let resolved = m
                .state()
                .and_then(|s| s.node_id)
                .is_some_and(|n| nodes.contains(&n));
            if in_version || resolved {
                out.insert((TargetType::Mention, id.get()));
            }
        }
    }
    out.retain(|&(t, id)| {
        !targets.contains(&(t, id)) && snap.exists(t, id) && !snap.is_erased(t, id)
    });
    out
}
