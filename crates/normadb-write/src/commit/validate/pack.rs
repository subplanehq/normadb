//! Pack invariants (spec 05 §6): `acyclic`, `authority_order`,
//! `cardinality`, `edge_valid_within`, `required_edge`, `required_attr` and
//! `unique_attr`.
//!
//! The item-level rules are free functions over a [`SnapshotView`] and
//! its [`Adjacency`], shared by the batch driver ([`Validator`], below) and
//! the database driver (`super::database`).

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use crate::build::SnapshotView;
use normadb_canonical::EdgeRow;
use normadb_pack::model::{CardinalityScope, Direction, Endpoint, InvariantDef, UniqueScope};
use normadb_pack::DomainPack;
use normadb_types::{Day, EdgeId, ErrorDetail, Lifecycle, NodeClass, NodeId, VersionId};

use super::{day, dir_name, max_overlap, push, tgt, tgt_node, Validator};
use crate::commit::context::{
    edge_dst, edge_open, edge_verified, effective_unbounded, node_class, node_kind,
    version_verified, version_void, Adjacency,
};

/// Edge kinds with `acyclic = true` not already covered by an `acyclic`
/// invariant; each behaves like `acyclic` with the default depth 16.
pub(super) fn implicit_acyclic_kinds(pack: &DomainPack) -> Vec<String> {
    let declared: BTreeSet<String> = pack
        .definition()
        .invariant
        .iter()
        .filter_map(|inv| match inv {
            InvariantDef::Acyclic { edge_kinds, .. } => Some(edge_kinds.clone()),
            _ => None,
        })
        .flatten()
        .collect();
    pack.definition()
        .edge_kind
        .iter()
        .filter(|k| k.acyclic && !declared.contains(&k.name))
        .map(|k| k.name.clone())
        .collect()
}

/// The default depth of an implicit `acyclic` rule.
pub(super) const IMPLICIT_ACYCLIC_DEPTH: u32 = 16;

/// `acyclic`: whether edge `eid` (`u -> v`) closes a cycle of at most
/// `max_depth + 1` open edges of `kinds`, i.e. whether a path `v ->* u` of
/// at most `max_depth` other open edges exists.
pub(super) fn closes_cycle(
    snap: &dyn SnapshotView,
    adj: &Adjacency,
    kinds: &BTreeSet<String>,
    max_depth: u32,
    eid: EdgeId,
    u: NodeId,
    v: NodeId,
) -> bool {
    let mut found = u == v;
    let mut frontier = vec![v];
    let mut seen = BTreeSet::from([v]);
    let mut depth = 0;
    while !found && !frontier.is_empty() && depth < max_depth {
        depth += 1;
        let mut next = Vec::new();
        for n in frontier {
            for &e in adj.out(n).iter() {
                if e == eid || !edge_open(snap, e) {
                    continue;
                }
                let Some(row) = snap.edge_content(e) else {
                    continue;
                };
                if !kinds.contains(&row.kind) {
                    continue;
                }
                let Some(d) = edge_dst(snap, &row) else {
                    continue;
                };
                if d == u {
                    found = true;
                }
                if seen.insert(d) {
                    next.push(d);
                }
            }
        }
        frontier = next;
    }
    found
}

/// The open edge of `kinds` an `acyclic` rule checks for `eid`, as
/// `(src, resolved dst)`.
pub(super) fn acyclic_candidate(
    snap: &dyn SnapshotView,
    kinds: &BTreeSet<String>,
    eid: EdgeId,
) -> Option<(NodeId, NodeId)> {
    if !edge_open(snap, eid) {
        return None;
    }
    let e = snap.edge_content(eid)?;
    if !kinds.contains(&e.kind) {
        return None;
    }
    Some((e.src_node, edge_dst(snap, &e)?))
}

pub(super) fn cycle_error(
    errors: &mut Vec<ErrorDetail>,
    rule: &str,
    eid: EdgeId,
    u: NodeId,
    v: NodeId,
    max_depth: u32,
    kinds: &BTreeSet<String>,
) {
    push(
        errors,
        rule,
        tgt("edge", eid.get()),
        format!(
            "edge {eid} from node {u} to node {v} closes a cycle of at most {} edges over {kinds:?}",
            max_depth + 1
        ),
    );
}

/// `authority_order`: checks an edge of the invariant's kind.
pub(super) fn check_authority(
    pack: &DomainPack,
    snap: &dyn SnapshotView,
    errors: &mut Vec<ErrorDetail>,
    rule: &str,
    relation: normadb_pack::model::AuthorityRelation,
    id: EdgeId,
    e: &EdgeRow,
) {
    let auth = |n: NodeId| {
        node_kind(snap, n).and_then(|k| pack.node_kind_by_name(&k).map(|k| k.authority))
    };
    let (Some(a), Some(b)) = (auth(e.src_node), edge_dst(snap, e).and_then(auth)) else {
        return;
    };
    if !relation.holds(a, b) {
        push(
            errors,
            rule,
            tgt("edge", id.get()),
            format!(
                "{} edge {id}: source authority {a} and target authority {b} violate {relation:?}",
                e.kind
            ),
        );
    }
}

/// Verified edges of `kind` at `n` in `direction`.
pub(super) fn verified_of_kind<'a>(
    snap: &'a dyn SnapshotView,
    adj: &'a Adjacency,
    n: NodeId,
    direction: Direction,
    kind: &'a str,
) -> impl Iterator<Item = EdgeId> + 'a {
    adj.at(n, direction)
        .into_owned()
        .into_iter()
        .filter(move |e| {
            edge_verified(snap, *e) && snap.edge_content(*e).is_some_and(|r| r.kind == kind)
        })
}

/// `cardinality`: checks the verified edges of `kind` at anchor node `n`.
#[expect(
    clippy::too_many_arguments,
    reason = "a flat rule helper; the arguments are the rule's inputs"
)]
pub(super) fn check_cardinality(
    snap: &dyn SnapshotView,
    adj: &Adjacency,
    errors: &mut Vec<ErrorDetail>,
    rule: &str,
    n: NodeId,
    edge_kind: &str,
    direction: Direction,
    max: u32,
    scope: CardinalityScope,
) {
    let edges: Vec<(Day, Day)> = verified_of_kind(snap, adj, n, direction, edge_kind)
        .filter_map(|e| snap.edge_state(e).map(|s| (s.valid_from, s.valid_to)))
        .collect();
    let count = match scope {
        CardinalityScope::Ever => edges.len(),
        CardinalityScope::AnyDay => max_overlap(&edges),
    };
    if count > usize::try_from(max).unwrap_or(usize::MAX) {
        push(
            errors,
            rule,
            tgt_node(n),
            format!(
                "node {n} would have {count} verified {edge_kind} edge(s) {} ({scope:?}); the maximum is {max}",
                dir_name(direction)
            ),
        );
    }
}

/// The hull `[min, max)` of the days on which a verified (neither erased
/// nor withdrawn), non-void version of node `n` is effective at unbounded
/// cutoff (spec 05 §6). `None` when there is no such day.
fn effective_hull(pack: &DomainPack, snap: &dyn SnapshotView, n: NodeId) -> Option<(Day, Day)> {
    snap.versions_of_node(n)
        .filter(|v| version_verified(snap, *v) && !version_void(snap, *v))
        .flat_map(|v| effective_unbounded(pack, snap, v))
        .fold(None, |acc: Option<(Day, Day)>, (a, b)| {
            Some(acc.map_or((a, b), |(x, y)| (x.min(a), y.max(b))))
        })
}

/// `edge_valid_within`: checks one verified edge of the invariant's kind.
pub(super) fn check_edge_valid_within(
    pack: &DomainPack,
    snap: &dyn SnapshotView,
    errors: &mut Vec<ErrorDetail>,
    rule: &str,
    endpoint: Endpoint,
    id: EdgeId,
    e: &EdgeRow,
) {
    let Some(s) = snap.edge_state(id) else {
        return;
    };
    let (vf, vt) = (s.valid_from, s.valid_to);
    let mut ends = Vec::new();
    if matches!(endpoint, Endpoint::Src | Endpoint::Both) {
        ends.push(("source", Some(e.src_node)));
    }
    if matches!(endpoint, Endpoint::Dst | Endpoint::Both) {
        ends.push(("target", edge_dst(snap, e)));
    }
    for (which, n) in ends {
        let Some(n) = n else { continue };
        let span = effective_hull(pack, snap, n);
        let ok = match span {
            Some((lo, hi)) => vf >= lo && vt <= hi,
            None => matches!(
                node_class(pack, snap, n),
                Some(NodeClass::Entity | NodeClass::Container)
            ),
        };
        if !ok {
            let span_s = span.map_or_else(
                || "no effective verified versions".to_owned(),
                |(a, b)| format!("[{}, {})", day(a), day(b)),
            );
            push(
                errors,
                rule,
                tgt("edge", id.get()),
                format!(
                    "{} edge {id} valid [{}, {}) is not within the days on which the {which} node {n} has an effective verified version ({span_s})",
                    e.kind,
                    day(vf),
                    day(vt)
                ),
            );
        }
    }
}

/// `required_edge`: checks a verified version `v` of node `n`.
#[expect(
    clippy::too_many_arguments,
    reason = "a flat rule helper; the arguments are the rule's inputs"
)]
pub(super) fn check_required_edge(
    snap: &dyn SnapshotView,
    adj: &Adjacency,
    errors: &mut Vec<ErrorDetail>,
    rule: &str,
    v: VersionId,
    n: NodeId,
    node_kind: &str,
    edge_kind: &str,
    direction: Direction,
    min: u32,
) {
    let count = verified_of_kind(snap, adj, n, direction, edge_kind).count();
    if count < usize::try_from(min).unwrap_or(usize::MAX) {
        push(
            errors,
            rule,
            tgt("version", v.get()),
            format!(
                "a {node_kind} version may become verified only with at least {min} verified {edge_kind} edge(s) {}; node {n} has {count}",
                dir_name(direction)
            ),
        );
    }
}

fn present(m: &BTreeMap<String, String>, k: &str) -> bool {
    m.get(k).is_some_and(|v| !v.is_empty())
}

/// `required_attr` (`node_kind`): checks a version of a node of that kind;
/// a key may be on the version or on its node.
pub(super) fn check_required_version_attrs(
    errors: &mut Vec<ErrorDetail>,
    rule: &str,
    keys: &[String],
    node_kind: &str,
    v: VersionId,
    version_attrs: &BTreeMap<String, String>,
    node_attrs: &BTreeMap<String, String>,
) {
    let missing: Vec<&String> = keys
        .iter()
        .filter(|k| !present(version_attrs, k) && !present(node_attrs, k))
        .collect();
    if !missing.is_empty() {
        push(
            errors,
            rule,
            tgt("version", v.get()),
            format!("{node_kind} requires non-empty attribute(s) {missing:?}"),
        );
    }
}

/// `required_attr` (`edge_kind`): checks an edge of that kind.
pub(super) fn check_required_edge_attrs(
    errors: &mut Vec<ErrorDetail>,
    rule: &str,
    keys: &[String],
    e: &EdgeRow,
) {
    let missing: Vec<&String> = keys.iter().filter(|k| !present(&e.attrs, k)).collect();
    if !missing.is_empty() {
        push(
            errors,
            rule,
            tgt("edge", e.edge_id.get()),
            format!("{} requires non-empty attribute(s) {missing:?}", e.kind),
        );
    }
}

/// `unique_attr`: the nodes of `node_kind` holding each `(scope, value)` of
/// `key` (scope `""` for database-wide uniqueness).
pub(super) fn unique_owners(
    snap: &dyn SnapshotView,
    node_kind: &str,
    key: &str,
    within: UniqueScope,
) -> BTreeMap<(String, String), Vec<NodeId>> {
    let mut owners: BTreeMap<(String, String), Vec<NodeId>> = BTreeMap::new();
    for n in snap.nodes() {
        if n.row.kind != node_kind {
            continue;
        }
        if let Some(val) = n.row.attrs.get(key) {
            let scope = match within {
                UniqueScope::Scope => n.row.scope.as_str(),
                UniqueScope::Database => "",
            };
            owners
                .entry((scope.to_owned(), val.clone()))
                .or_default()
                .push(n.row.node_id);
        }
    }
    owners
}

impl Validator<'_> {
    fn edges_of_kind<'b>(
        &'b self,
        set: &'b BTreeSet<EdgeId>,
        kind: &'b str,
    ) -> impl Iterator<Item = (EdgeId, Cow<'b, EdgeRow>)> + 'b {
        set.iter().filter_map(move |id| {
            self.i
                .post
                .edge_content(*id)
                .filter(|r| r.kind == kind)
                .map(|r| (*id, r))
        })
    }

    /// `acyclic` over the commit's changed edges.
    fn acyclic(&mut self, kinds: &BTreeSet<String>, max_depth: u32, rule: &str) {
        let i = self.i;
        let changed: Vec<(EdgeId, NodeId, NodeId)> = self
            .changed_edges
            .iter()
            .filter_map(|id| acyclic_candidate(i.post, kinds, *id).map(|(u, v)| (*id, u, v)))
            .collect();
        for (eid, u, v) in changed {
            if closes_cycle(i.post, i.adj, kinds, max_depth, eid, u, v) {
                cycle_error(&mut self.errors, rule, eid, u, v, max_depth, kinds);
            }
        }
    }

    pub(super) fn pack_invariants(&mut self) {
        let i = self.i;
        let pack = i.pack;
        let post = i.post;
        let mut retargeted = BTreeSet::new();
        for m in &self.changed_mentions {
            retargeted.extend(i.adj.by_mention(*m).iter().copied());
        }
        let new_or_retargeted: BTreeSet<EdgeId> =
            self.new_edges.union(&retargeted).copied().collect();

        for k in implicit_acyclic_kinds(pack) {
            self.acyclic(&BTreeSet::from([k]), IMPLICIT_ACYCLIC_DEPTH, "acyclic");
        }

        let mut version_nodes: BTreeSet<NodeId> = BTreeSet::new();
        for v in self.new_versions.iter().chain(self.changed_versions.iter()) {
            if let Some(r) = post.version_content(*v) {
                version_nodes.insert(r.node_id);
            }
        }

        for inv in &pack.definition().invariant {
            let rule = inv.type_name();
            match inv {
                InvariantDef::Acyclic {
                    edge_kinds,
                    max_depth,
                } => {
                    let kinds: BTreeSet<String> = edge_kinds.iter().cloned().collect();
                    self.acyclic(&kinds, *max_depth, rule);
                }
                InvariantDef::AuthorityOrder {
                    edge_kind,
                    relation,
                } => {
                    let mut errors = Vec::new();
                    for (id, e) in self.edges_of_kind(&new_or_retargeted, edge_kind) {
                        check_authority(pack, post, &mut errors, rule, *relation, id, &e);
                    }
                    self.errors.extend(errors);
                }
                InvariantDef::Cardinality {
                    edge_kind,
                    direction,
                    max,
                    scope,
                } => {
                    let mut nodes = BTreeSet::new();
                    for (_, e) in self.edges_of_kind(&self.changed_edges, edge_kind) {
                        let anchor = match direction {
                            Direction::Out => Some(e.src_node),
                            Direction::In => edge_dst(post, &e),
                        };
                        nodes.extend(anchor);
                    }
                    for n in nodes {
                        check_cardinality(
                            post,
                            i.adj,
                            &mut self.errors,
                            rule,
                            n,
                            edge_kind,
                            *direction,
                            *max,
                            *scope,
                        );
                    }
                }
                InvariantDef::EdgeValidWithin {
                    edge_kind,
                    endpoint,
                } => {
                    let mut check: BTreeSet<EdgeId> = self
                        .changed_edges
                        .iter()
                        .copied()
                        .filter(|e| edge_verified(post, *e))
                        .collect();
                    for n in &version_nodes {
                        for e in i.adj.out(*n).iter().chain(i.adj.inn(*n).iter()) {
                            if edge_verified(post, *e) {
                                check.insert(*e);
                            }
                        }
                    }
                    let mut errors = Vec::new();
                    for (id, e) in self.edges_of_kind(&check, edge_kind) {
                        check_edge_valid_within(pack, post, &mut errors, rule, *endpoint, id, &e);
                    }
                    self.errors.extend(errors);
                }
                InvariantDef::RequiredEdge {
                    node_kind: nk,
                    edge_kind,
                    direction,
                    min,
                } => {
                    let becoming: Vec<(VersionId, NodeId)> = self
                        .changed_versions
                        .iter()
                        .filter(|v| {
                            post.version_state(**v)
                                .is_some_and(|s| s.lifecycle == Lifecycle::Verified)
                        })
                        .filter(|v| {
                            i.pre
                                .version_state(**v)
                                .is_none_or(|s| s.lifecycle != Lifecycle::Verified)
                        })
                        .filter_map(|v| post.version_content(*v).map(|r| (*v, r.node_id)))
                        .filter(|(_, n)| node_kind(post, *n).as_deref() == Some(nk.as_str()))
                        .collect();
                    for (v, n) in becoming {
                        check_required_edge(
                            post,
                            i.adj,
                            &mut self.errors,
                            rule,
                            v,
                            n,
                            nk,
                            edge_kind,
                            *direction,
                            *min,
                        );
                    }
                }
                InvariantDef::RequiredAttr {
                    node_kind: nk,
                    edge_kind,
                    keys,
                } => {
                    if let Some(nk) = nk {
                        for v in &i.data.versions {
                            let Some(node) = post.node(v.node_id) else {
                                continue;
                            };
                            if node.row.kind != *nk {
                                continue;
                            }
                            check_required_version_attrs(
                                &mut self.errors,
                                rule,
                                keys,
                                nk,
                                v.version_id,
                                &v.attrs,
                                &node.row.attrs,
                            );
                        }
                    }
                    if let Some(ek) = edge_kind {
                        for e in i.data.edges.iter().filter(|e| e.kind == *ek) {
                            check_required_edge_attrs(&mut self.errors, rule, keys, e);
                        }
                    }
                }
                InvariantDef::UniqueAttr {
                    node_kind: nk,
                    key,
                    within,
                } => {
                    if !i
                        .data
                        .nodes
                        .iter()
                        .any(|n| n.kind == *nk && n.attrs.contains_key(key))
                    {
                        continue;
                    }
                    let scanned = i
                        .attrs
                        .unique_owners(nk, key, "")
                        .is_none()
                        .then(|| unique_owners(post, nk, key, *within));
                    for n in &i.data.nodes {
                        if n.kind != *nk {
                            continue;
                        }
                        let Some(val) = n.attrs.get(key) else {
                            continue;
                        };
                        let scope = match within {
                            UniqueScope::Scope => n.scope.as_str(),
                            UniqueScope::Database => "",
                        };
                        let others: Vec<NodeId> = match &scanned {
                            Some(owners) => owners
                                .get(&(scope.to_owned(), val.clone()))
                                .map(|v| v.iter().copied().filter(|o| *o != n.node_id).collect())
                                .unwrap_or_default(),
                            None => i
                                .attrs
                                .unique_owners(nk, key, val)
                                .into_iter()
                                .flatten()
                                .copied()
                                .filter(|o| *o != n.node_id)
                                .filter(|o| match within {
                                    UniqueScope::Scope => {
                                        post.node(*o).is_some_and(|x| x.row.scope == scope)
                                    }
                                    UniqueScope::Database => true,
                                })
                                .collect(),
                        };
                        if !others.is_empty() {
                            self.err(
                                rule,
                                tgt_node(n.node_id),
                                format!("{nk} attribute {key}={val:?} is already used by node(s) {others:?}"),
                            );
                        }
                    }
                }
            }
        }
    }
}
