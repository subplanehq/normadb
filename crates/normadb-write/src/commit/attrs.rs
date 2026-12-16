//! Attribute indexes for the batch checks of facets (K8) and `unique_attr`
//! (spec 05 §6).
//!
//! [`AttrIndex`] counts the holders of every value of each facet key of the
//! pack, and lists the owners of every value of each `unique_attr` key, over
//! one head state. Like [`Adjacency`](crate::commit::context::Adjacency) its maps
//! are [`LayeredMap`]s: the index of a batch's post-state is the head's
//! index cloned (shallow) and [advanced](AttrIndex::advanced) by the batch
//! in O(batch), and it always equals [`AttrIndex::build`] over the
//! post-state. A commit's facet and uniqueness checks then cost O(batch).

use std::collections::BTreeSet;

use crate::build::{LayeredMap, SegmentData, SnapshotView};
use normadb_canonical::{NodeRow, VersionRow};
use normadb_pack::model::{FacetTarget, InvariantDef};
use normadb_pack::DomainPack;
use normadb_types::{NodeId, VersionId};

static NO_OWNERS: BTreeSet<NodeId> = BTreeSet::new();

/// The attribute keys an [`AttrIndex`] covers.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct AttrIndexSpec {
    node_facets: BTreeSet<String>,
    version_facets: BTreeSet<String>,
    unique: BTreeSet<(String, String)>,
}

impl AttrIndexSpec {
    /// The facet keys and `unique_attr` `(node_kind, key)` pairs of `pack`.
    pub(crate) fn from_pack(pack: &DomainPack) -> Self {
        let mut spec = Self::default();
        for f in &pack.definition().facet {
            let keys = match f.on {
                FacetTarget::Node => &mut spec.node_facets,
                FacetTarget::Version => &mut spec.version_facets,
            };
            keys.insert(f.key.clone());
        }
        for inv in &pack.definition().invariant {
            if let InvariantDef::UniqueAttr { node_kind, key, .. } = inv {
                spec.unique.insert((node_kind.clone(), key.clone()));
            }
        }
        spec
    }

    fn covers_nodes(&self) -> bool {
        !self.node_facets.is_empty() || !self.unique.is_empty()
    }

    fn covers_versions(&self) -> bool {
        !self.version_facets.is_empty()
    }

    fn covers_facet(&self, on: FacetTarget, key: &str) -> bool {
        match on {
            FacetTarget::Node => self.node_facets.contains(key),
            FacetTarget::Version => self.version_facets.contains(key),
        }
    }
}

/// Facet value counts and unique-value owners over one head state.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct AttrIndex {
    spec: AttrIndexSpec,
    values: LayeredMap<(FacetTarget, String, String), u64>,
    distinct: LayeredMap<(FacetTarget, String), usize>,
    unique: LayeredMap<(String, String, String), BTreeSet<NodeId>>,
}

impl AttrIndex {
    /// Indexes every node and version row of `snap` (O(database)).
    pub(crate) fn build(spec: AttrIndexSpec, snap: &dyn SnapshotView) -> Self {
        let mut idx = Self {
            spec,
            ..Self::default()
        };
        if idx.spec.covers_nodes() {
            for n in snap.nodes() {
                idx.node_row(&n.row, true);
            }
        }
        if idx.spec.covers_versions() {
            for (_, e) in snap.versions() {
                if let Some(r) = e.row() {
                    idx.version_row(r, true);
                }
            }
        }
        idx
    }

    /// The keys the index covers.
    pub(crate) fn spec(&self) -> &AttrIndexSpec {
        &self.spec
    }

    /// The index of `post`, where `self` is the index of `pre` and `post`
    /// is `pre` with `segments` applied. Costs O(node and version rows of
    /// `segments`); equals [`AttrIndex::build`]`(post)`.
    pub(crate) fn advanced(
        &self,
        pre: &dyn SnapshotView,
        post: &dyn SnapshotView,
        segments: &[&SegmentData],
    ) -> Self {
        let mut a = self.clone();
        a.apply(pre, post, segments);
        a
    }

    /// [`advanced`](Self::advanced) in place.
    pub(crate) fn apply(
        &mut self,
        pre: &dyn SnapshotView,
        post: &dyn SnapshotView,
        segments: &[&SegmentData],
    ) {
        if self.spec.covers_nodes() {
            let nodes: BTreeSet<NodeId> = segments
                .iter()
                .flat_map(|d| d.nodes.iter().map(|n| n.node_id))
                .collect();
            for id in nodes {
                if let Some(n) = pre.node(id) {
                    self.node_row(&n.row, false);
                }
                if let Some(n) = post.node(id) {
                    self.node_row(&n.row, true);
                }
            }
        }
        if self.spec.covers_versions() {
            let versions: BTreeSet<VersionId> = segments
                .iter()
                .flat_map(|d| d.versions.iter().map(|v| v.version_id))
                .collect();
            for id in versions {
                if let Some(r) = pre.version_content(id) {
                    self.version_row(&r, false);
                }
                if let Some(r) = post.version_content(id) {
                    self.version_row(&r, true);
                }
            }
        }
    }

    /// [`LayeredMap::fold_if_unshared`] on every map.
    pub(crate) fn fold_if_unshared(&mut self, cap: usize) {
        self.values.fold_if_unshared(cap);
        self.distinct.fold_if_unshared(cap);
        self.unique.fold_if_unshared(cap);
    }

    /// Merges every delta into its base.
    #[cfg(test)]
    pub(crate) fn fold(&mut self) {
        self.values.fold();
        self.distinct.fold();
        self.unique.fold();
    }

    /// The number of distinct values of facet key `key` on `on` rows;
    /// `None` when the index does not cover the key.
    pub(crate) fn facet_distinct(&self, on: FacetTarget, key: &str) -> Option<usize> {
        self.spec.covers_facet(on, key).then(|| {
            self.distinct
                .get(&(on, key.to_owned()))
                .copied()
                .unwrap_or(0)
        })
    }

    /// The nodes of `node_kind` whose attribute `key` is `value`, ascending;
    /// `None` when the index does not cover `(node_kind, key)`.
    pub(crate) fn unique_owners(
        &self,
        node_kind: &str,
        key: &str,
        value: &str,
    ) -> Option<&BTreeSet<NodeId>> {
        if !self
            .spec
            .unique
            .contains(&(node_kind.to_owned(), key.to_owned()))
        {
            return None;
        }
        let k = (node_kind.to_owned(), key.to_owned(), value.to_owned());
        Some(self.unique.get(&k).unwrap_or(&NO_OWNERS))
    }

    /// Adds (`add`) or removes the contributions of one node row.
    fn node_row(&mut self, row: &NodeRow, add: bool) {
        let Self {
            spec,
            values,
            distinct,
            unique,
        } = self;
        for key in &spec.node_facets {
            if let Some(v) = row.attrs.get(key) {
                count_value(values, distinct, FacetTarget::Node, key, v, add);
            }
        }
        for (kind, key) in spec.unique.iter().filter(|(kind, _)| *kind == row.kind) {
            let Some(v) = row.attrs.get(key) else {
                continue;
            };
            let k = (kind.clone(), key.clone(), v.clone());
            if add {
                unique.get_or_default(k).insert(row.node_id);
                continue;
            }
            let emptied = match unique.get_mut(&k) {
                Some(owners) => {
                    owners.remove(&row.node_id);
                    owners.is_empty()
                }
                None => false,
            };
            if emptied {
                unique.remove(&k);
            }
        }
    }

    /// Adds (`add`) or removes the contributions of one version row.
    fn version_row(&mut self, row: &VersionRow, add: bool) {
        let Self {
            spec,
            values,
            distinct,
            ..
        } = self;
        for key in &spec.version_facets {
            if let Some(v) = row.attrs.get(key) {
                count_value(values, distinct, FacetTarget::Version, key, v, add);
            }
        }
    }
}

/// Counts one holder of `value` for facet key `key` in or out, keeping the
/// distinct count of the key in step.
fn count_value(
    values: &mut LayeredMap<(FacetTarget, String, String), u64>,
    distinct: &mut LayeredMap<(FacetTarget, String), usize>,
    on: FacetTarget,
    key: &str,
    value: &str,
    add: bool,
) {
    let k = (on, key.to_owned(), value.to_owned());
    if add {
        let n = values.get_or_default(k);
        *n = n.saturating_add(1);
        if *n == 1 {
            let d = distinct.get_or_default((on, key.to_owned()));
            *d = d.saturating_add(1);
        }
        return;
    }
    let gone = match values.get_mut(&k) {
        Some(n) => {
            *n = n.saturating_sub(1);
            *n == 0
        }
        None => false,
    };
    if !gone {
        return;
    }
    values.remove(&k);
    let dk = (on, key.to_owned());
    let emptied = match distinct.get_mut(&dk) {
        Some(d) => {
            *d = d.saturating_sub(1);
            *d == 0
        }
        None => false,
    };
    if emptied {
        distinct.remove(&dk);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use crate::build::{DatabaseSnapshot, SegmentData, SnapshotView};
    use normadb_canonical::{NodeRow, VersionRow};
    use normadb_pack::model::FacetTarget;
    use normadb_types::{NodeId, SegmentId, Sha256, Source, Tx, VersionId};
    use proptest::prelude::*;

    use super::{AttrIndex, AttrIndexSpec};

    const KINDS: [&str; 2] = ["statute", "case"];
    const SCOPES: [&str; 2] = ["us", "uk"];
    const VALUES: [&str; 3] = ["a", "b", "c"];

    fn spec() -> AttrIndexSpec {
        AttrIndexSpec {
            node_facets: BTreeSet::from(["j".to_owned()]),
            version_facets: BTreeSet::from(["f".to_owned()]),
            unique: BTreeSet::from([
                ("statute".to_owned(), "cite".to_owned()),
                ("case".to_owned(), "cite".to_owned()),
            ]),
        }
    }

    fn tx(n: u64) -> Tx {
        Tx::new(n).unwrap()
    }

    fn attrs(pairs: &[(&str, Option<usize>)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .filter_map(|(k, v)| v.map(|i| ((*k).to_owned(), VALUES[i % VALUES.len()].to_owned())))
            .collect()
    }

    fn node(
        id: u32,
        kind: usize,
        scope: usize,
        j: Option<usize>,
        cite: Option<usize>,
        t: u64,
    ) -> NodeRow {
        NodeRow {
            node_id: NodeId::new(id).unwrap(),
            uri: format!("/n/{id}"),
            kind: KINDS[kind % KINDS.len()].into(),
            scope: SCOPES[scope % SCOPES.len()].into(),
            attrs: attrs(&[("j", j), ("cite", cite)]),
            created_tx: tx(t),
        }
    }

    fn version(id: u64, node: u32, f: Option<usize>, t: u64) -> VersionRow {
        VersionRow {
            version_id: VersionId::new(id).unwrap(),
            node_id: NodeId::new(node).unwrap(),
            variant: "en".into(),
            title: None,
            text_len: 0,
            text_sha256: Sha256::digest(b""),
            attrs: attrs(&[("f", f)]),
            evidence: Vec::new(),
            void: false,
            source: Source {
                uri: "s".into(),
                locator: None,
                retrieved_at: None,
                sha256: None,
                producer: "p".into(),
                producer_version: None,
            },
            created_tx: tx(t),
            created_by: None,
        }
    }

    /// The facet count of `key` by a scan of every row (the reference).
    fn scanned_distinct(snap: &DatabaseSnapshot, on: FacetTarget, key: &str) -> usize {
        let vals: BTreeSet<String> = match on {
            FacetTarget::Node => SnapshotView::nodes(snap)
                .filter_map(|n| n.row.attrs.get(key).cloned())
                .collect(),
            FacetTarget::Version => SnapshotView::versions(snap)
                .filter_map(|(_, e)| e.row().and_then(|r| r.attrs.get(key)).cloned())
                .collect(),
        };
        vals.len()
    }

    /// The owners of `(kind, cite = value)` by a scan of every node.
    fn scanned_owners(snap: &DatabaseSnapshot, kind: &str, value: &str) -> BTreeSet<NodeId> {
        SnapshotView::nodes(snap)
            .filter(|n| {
                n.row.kind == kind && n.row.attrs.get("cite").map(String::as_str) == Some(value)
            })
            .map(|n| n.row.node_id)
            .collect()
    }

    fn check_against_scans(idx: &AttrIndex, snap: &DatabaseSnapshot) {
        for (on, key) in [(FacetTarget::Node, "j"), (FacetTarget::Version, "f")] {
            let scanned = scanned_distinct(snap, on, key);
            assert_eq!(idx.facet_distinct(on, key), Some(scanned));
        }
        assert_eq!(idx.facet_distinct(FacetTarget::Node, "other"), None);
        for kind in KINDS {
            for value in VALUES {
                let owners = idx.unique_owners(kind, "cite", value).cloned();
                assert_eq!(
                    owners,
                    Some(scanned_owners(snap, kind, value)),
                    "{kind} {value}"
                );
            }
        }
        assert!(idx.unique_owners("statute", "j", "a").is_none());
    }

    type NodeOp = (u32, usize, usize, Option<usize>, Option<usize>);
    type VersionOp = (u64, u32, Option<usize>);

    /// Applies each commit's node and version rows (re-writing rows of
    /// earlier commits as often as adding new ones) and checks the
    /// incremental index against a full build and against scans of every
    /// row, and that the base's index is left as it was.
    fn check(commits: &[(Vec<NodeOp>, Vec<VersionOp>)]) {
        let mut pre = DatabaseSnapshot::empty(Some(tx(1)));
        let mut idx = AttrIndex::build(spec(), &pre);
        for (k, (nodes, versions)) in commits.iter().enumerate() {
            let t = u64::try_from(k).unwrap() + 2;
            let d = SegmentData {
                nodes: nodes
                    .iter()
                    .map(|&(id, kind, scope, j, cite)| node(id, kind, scope, j, cite, t))
                    .collect(),
                versions: versions
                    .iter()
                    .map(|&(id, n, f)| version(id, n, f, t))
                    .collect(),
                ..SegmentData::default()
            };
            let mut post = pre.clone();
            post.advance_as_of(tx(t)).unwrap();
            post.apply_segment_data(SegmentId::new(t).unwrap(), &d);
            let mut next = idx.advanced(&pre, &post, &[&d]);
            assert_eq!(next, AttrIndex::build(spec(), &post), "commit {k}");
            assert_eq!(idx, AttrIndex::build(spec(), &pre), "the base is unchanged");
            check_against_scans(&next, &post);
            drop((pre, idx));
            post.fold();
            next.fold();
            assert_eq!(next, AttrIndex::build(spec(), &post));
            pre = post;
            idx = next;
        }
    }

    #[test]
    fn rewritten_rows_move_their_values() {
        check(&[
            (
                vec![(1, 0, 0, Some(0), Some(0)), (2, 0, 1, Some(1), Some(0))],
                vec![(10, 1, Some(0)), (11, 2, Some(1))],
            ),
            (
                vec![(1, 1, 0, Some(2), Some(0)), (3, 0, 0, None, Some(1))],
                vec![(10, 1, Some(2)), (12, 3, None)],
            ),
            (
                vec![(2, 0, 1, None, None), (1, 0, 0, Some(2), Some(1))],
                vec![(11, 2, None), (13, 1, Some(2))],
            ),
        ]);
    }

    fn op_strategy() -> impl Strategy<Value = Vec<(Vec<NodeOp>, Vec<VersionOp>)>> {
        let slot = || proptest::option::of(0usize..3);
        let node_op = (1u32..6, 0usize..2, 0usize..2, slot(), slot());
        let version_op = (1u64..8, 1u32..6, slot());
        proptest::collection::vec(
            (
                proptest::collection::vec(node_op, 0..4),
                proptest::collection::vec(version_op, 0..4),
            ),
            1..10,
        )
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        #[test]
        fn incremental_attr_index_equals_a_full_build_and_full_scans(commits in op_strategy()) {
            check(&commits);
        }
    }
}
