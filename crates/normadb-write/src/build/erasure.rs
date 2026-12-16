//! The closure of an erasure request (spec 01 §11, W9).
//!
//! Erasing a node erases every version of it, every edge incident to it
//! and every mention resolved to it or found in one of its versions; the
//! node's URIs and attributes are rewritten by compaction. Erasing a
//! node's attributes touches nothing else.

use std::collections::BTreeSet;

use normadb_canonical::ReviewRow;
use normadb_types::{NodeId, Source, TargetType};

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
