use std::collections::BTreeSet;

use normadb_canonical::{EdgeRow, NodeRow, ReviewRow, VersionRow};
use normadb_pack::model::{EvidenceRequirement, FacetDef, FacetTarget, TextRequirement};
use normadb_pack::DomainPack;
use normadb_types::ErrorDetail;
use serde_json::{json, Value};

use crate::build::SnapshotView;
use crate::commit::context::{edge_dst, node_kind};
use crate::commit::validate::{push, tgt, tgt_node, ValidationMode, Validator};

/// K8: a state row's tier and flags are declared by the pack. `t` is only
/// built for a violation.
pub(crate) fn check_state_vocab(
    pack: &DomainPack,
    errors: &mut Vec<ErrorDetail>,
    t: impl Fn() -> Value,
    tier: &str,
    flags: u32,
) {
    if pack.tier_by_name(tier).is_none() {
        push(
            errors,
            "K8",
            t(),
            format!("tier {tier:?} is not declared by the pack"),
        );
    }
    let unknown = flags & !pack.known_flags_mask();
    if unknown != 0 {
        push(
            errors,
            "K8",
            t(),
            format!("flags {unknown:#010x} are reserved or not declared by the pack"),
        );
    }
}

/// K8: a node's kind is declared.
pub(crate) fn check_node_kind(pack: &DomainPack, errors: &mut Vec<ErrorDetail>, n: &NodeRow) {
    if pack.node_kind_by_name(&n.kind).is_none() {
        push(
            errors,
            "K8",
            tgt_node(n.node_id),
            format!("node kind {:?} is not declared by the pack", n.kind),
        );
    }
}

/// K8: a version's node kind is declared and allows (or requires) text.
pub(crate) fn check_version_kind(
    pack: &DomainPack,
    snap: &dyn SnapshotView,
    errors: &mut Vec<ErrorDetail>,
    v: &VersionRow,
) {
    let t = || tgt("version", v.version_id.get());
    let Some(k) = node_kind(snap, v.node_id) else {
        return;
    };
    let Some(kind) = pack.node_kind_by_name(&k) else {
        push(
            errors,
            "K8",
            t(),
            format!("node kind {k:?} is not declared by the pack"),
        );
        return;
    };
    match kind.text {
        TextRequirement::Required if v.text_len == 0 && !v.void => {
            push(
                errors,
                "K8",
                t(),
                format!("node kind {:?} requires text", kind.name),
            );
        }
        TextRequirement::None if v.text_len > 0 => {
            push(
                errors,
                "K8",
                t(),
                format!("node kind {:?} has no text", kind.name),
            );
        }
        _ => {}
    }
}

/// K8: an edge's endpoints have kinds its edge kind allows.
pub(crate) fn check_edge_endpoints(
    pack: &DomainPack,
    snap: &dyn SnapshotView,
    errors: &mut Vec<ErrorDetail>,
    e: &EdgeRow,
) {
    let t = || tgt("edge", e.edge_id.get());
    if let Some(k) = node_kind(snap, e.src_node) {
        if !pack.edge_allows_src(&e.kind, &k) {
            push(
                errors,
                "K8",
                t(),
                format!("edge kind {:?} may not leave a {k:?} node", e.kind),
            );
        }
    }
    if let Some(k) = edge_dst(snap, e).and_then(|d| node_kind(snap, d)) {
        if !pack.edge_allows_dst(&e.kind, &k) {
            push(
                errors,
                "K8",
                t(),
                format!("edge kind {:?} may not point at a {k:?} node", e.kind),
            );
        }
    }
}

/// K8: an edge's kind is declared, it carries the evidence its kind
/// requires and its endpoints are allowed.
pub(crate) fn check_edge_kind(
    pack: &DomainPack,
    snap: &dyn SnapshotView,
    errors: &mut Vec<ErrorDetail>,
    e: &EdgeRow,
) {
    let t = || tgt("edge", e.edge_id.get());
    let Some(kind) = pack.edge_kind_by_name(&e.kind) else {
        push(
            errors,
            "K8",
            t(),
            format!("edge kind {:?} is not declared by the pack", e.kind),
        );
        return;
    };
    if kind.evidence == EvidenceRequirement::Required && e.evidence.is_none() {
        push(
            errors,
            "K8",
            t(),
            format!("edge kind {:?} requires evidence", e.kind),
        );
    }
    check_edge_endpoints(pack, snap, errors, e);
}

/// K8: a review's principal class, tier and verdict are declared.
pub(crate) fn check_review_vocab(pack: &DomainPack, errors: &mut Vec<ErrorDetail>, r: &ReviewRow) {
    let t = || tgt(&r.target_type, r.target_id);
    if !pack.has_principal_class(&r.principal_class) {
        push(
            errors,
            "K8",
            t(),
            format!(
                "principal class {:?} is not declared by the pack",
                r.principal_class
            ),
        );
    }
    if let Some(tier) = &r.tier {
        if pack.tier_by_name(tier).is_none() {
            push(
                errors,
                "K8",
                t(),
                format!("tier {tier:?} is not declared by the pack"),
            );
        }
    }
    if r.verdict != "approve" && r.verdict != "reject" {
        push(
            errors,
            "K8",
            t(),
            format!("verdict {:?} is not approve or reject", r.verdict),
        );
    }
}

/// K8: a vector space is declared.
pub(crate) fn check_vector_space(pack: &DomainPack, errors: &mut Vec<ErrorDetail>, space: &str) {
    if pack.vector_space_by_name(space).is_none() {
        push(
            errors,
            "K8",
            json!({"type": "vector_space", "id": space}),
            format!("vector space {space:?} is not declared by the pack"),
        );
    }
}

/// K8: the number of distinct values of a facet.
pub(crate) fn facet_distinct(snap: &dyn SnapshotView, f: &FacetDef) -> usize {
    let mut vals: BTreeSet<String> = BTreeSet::new();
    let mut add = |v: Option<&String>| {
        if let Some(v) = v {
            if !vals.contains(v) {
                vals.insert(v.clone());
            }
        }
    };
    match f.on {
        FacetTarget::Node => {
            for n in snap.nodes() {
                add(n.row.attrs.get(&f.key));
            }
        }
        FacetTarget::Version => {
            for (_, e) in snap.versions() {
                add(e.row().and_then(|r| r.attrs.get(&f.key)));
            }
        }
    }
    vals.len()
}

/// K8: a facet with too many distinct values.
pub(crate) fn facet_error(errors: &mut Vec<ErrorDetail>, f: &FacetDef, count: usize) {
    push(
        errors,
        "K8",
        json!({"type": "facet", "id": f.name}),
        format!(
            "facet {:?} would have {count} distinct values; max_values is {}",
            f.name, f.max_values
        ),
    );
}

impl Validator<'_> {
    pub(crate) fn k8(&mut self) {
        let i = self.i;
        let pack = i.pack;
        let d = i.data;
        for n in &d.nodes {
            check_node_kind(pack, &mut self.errors, n);
        }
        for v in &d.versions {
            check_version_kind(pack, i.post, &mut self.errors, v);
        }
        for e in &d.edges {
            check_edge_kind(pack, i.post, &mut self.errors, e);
        }
        let mut seen = BTreeSet::new();
        for &m in &self.changed_mentions {
            for &eid in i.adj.by_mention(m).iter() {
                if self.new_edges.contains(&eid) || !seen.insert(eid) {
                    continue;
                }
                if let Some(e) = i.post.edge_content(eid) {
                    if pack.edge_kind_by_name(&e.kind).is_some() {
                        check_edge_endpoints(pack, i.post, &mut self.errors, &e);
                    }
                }
            }
        }
        for s in &d.version_state {
            let t = || tgt("version", s.version_id.get());
            check_state_vocab(pack, &mut self.errors, t, &s.tier, s.flags.bits());
        }
        for s in &d.edge_state {
            let t = || tgt("edge", s.edge_id.get());
            check_state_vocab(pack, &mut self.errors, t, &s.tier, s.flags.bits());
        }
        for r in &d.reviews {
            check_review_vocab(pack, &mut self.errors, r);
        }
        for space in d.vectors.keys() {
            check_vector_space(pack, &mut self.errors, space);
        }
        self.facets();
        if i.mode != ValidationMode::Rollback {
            self.required_assertions();
        }
    }

    /// K8 for `assertion = "required"` kinds: new versions and edges, and
    /// state changes that modify `asserted_at`, carry a known day. Unrelated
    /// changes of legacy undated items are not checked (spec 05 §3).
    fn required_assertions(&mut self) {
        let i = self.i;
        let (pack, d) = (i.pack, i.data);
        for s in &d.version_state {
            if s.asserted_at.is_known() {
                continue;
            }
            let new = self.new_versions.contains(&s.version_id);
            let modified = i
                .pre
                .version_state(s.version_id)
                .is_some_and(|p| p.asserted_at != s.asserted_at);
            if !(new || modified) {
                continue;
            }
            let Some(kind) = i
                .post
                .version_content(s.version_id)
                .and_then(|r| node_kind(i.post, r.node_id))
            else {
                continue;
            };
            if pack.is_node_assertion_required(&kind) {
                self.err(
                    "K8",
                    tgt("version", s.version_id.get()),
                    format!("node kind {kind:?} requires a known asserted_at"),
                );
            }
        }
        for s in &d.edge_state {
            if s.asserted_at.is_known() {
                continue;
            }
            let new = self.new_edges.contains(&s.edge_id);
            let modified = i
                .pre
                .edge_state(s.edge_id)
                .is_some_and(|p| p.asserted_at != s.asserted_at);
            if !(new || modified) {
                continue;
            }
            let Some(row) = i.post.edge_content(s.edge_id) else {
                continue;
            };
            if pack.is_edge_assertion_required(&row.kind) {
                self.err(
                    "K8",
                    tgt("edge", s.edge_id.get()),
                    format!("edge kind {:?} requires a known asserted_at", row.kind),
                );
            }
        }
    }

    fn facets(&mut self) {
        let i = self.i;
        for f in &i.pack.definition().facet {
            let touched = match f.on {
                FacetTarget::Node => i.data.nodes.iter().any(|n| n.attrs.contains_key(&f.key)),
                FacetTarget::Version => {
                    i.data.versions.iter().any(|v| v.attrs.contains_key(&f.key))
                }
            };
            if !touched {
                continue;
            }
            let after = i
                .attrs
                .facet_distinct(f.on, &f.key)
                .unwrap_or_else(|| facet_distinct(i.post, f));
            let before = || {
                i.pre_attrs
                    .facet_distinct(f.on, &f.key)
                    .unwrap_or_else(|| facet_distinct(i.pre, f))
            };
            if after > usize::try_from(f.max_values).unwrap_or(usize::MAX) && after > before() {
                facet_error(&mut self.errors, f, after);
            }
        }
    }
}
