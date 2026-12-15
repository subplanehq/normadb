//! Kernel invariants K1–K15 (spec 01 §12).
//!
//! The item-level rules are free functions over a [`SnapshotView`],
//! shared by the batch driver ([`Validator`], below) and the database driver
//! (`super::database`). K1–K3, K6 and K7 compare a commit with the head and
//! exist only in batch form.

use std::collections::{BTreeMap, BTreeSet};

use normadb_build::{IdRange, SegmentData, SnapshotView};
use normadb_canonical::{
    EdgeRow, EdgeStateRow, NodeRow, ReviewRow, VectorRow, VersionRow, VersionStateRow,
};
use normadb_pack::model::{
    EvidenceRequirement, FacetDef, FacetTarget, TextRequirement, VectorMetric,
};
use normadb_pack::DomainPack;
use normadb_types::{
    validate_uri, Day, ErrorDetail, Lifecycle, NodeClass, NodeId, ResolutionMember, Span,
    TargetType, Tx, VersionId, VersionKey, DAY_MAX, MAX_RESOLUTION_SET_SIZE,
};
use serde_json::{json, Value};

use super::{day, parse_tt, push, tgt, tgt_node, ValidationMode, Validator};
use crate::context::{
    edge_dst, has_correction, kind_supersedes, node_class, node_kind, resolution_members,
};
use crate::reviews::{evaluate, ReviewSubject};

/// K4: a version's `text_len` and `text_sha256` match its text.
pub(super) fn check_text(errors: &mut Vec<ErrorDetail>, v: &VersionRow, text: &str) {
    let t = || tgt("version", v.version_id.get());
    let len = text.len();
    if u64::try_from(len).ok() != Some(u64::from(v.text_len)) {
        push(
            errors,
            "K4",
            t(),
            format!(
                "text_len {} does not match the text's {len} bytes",
                v.text_len
            ),
        );
    }
    if normadb_types::Sha256::digest(text.as_bytes()) != v.text_sha256 {
        push(errors, "K4", t(), "text_sha256 does not match the text");
    }
}

/// K4: a span lies within `text` on UTF-8 boundaries. `owner` and `what`
/// are only evaluated when the span is invalid, so a valid span allocates
/// nothing.
pub(super) fn check_span(
    errors: &mut Vec<ErrorDetail>,
    owner: impl Fn() -> Value,
    what: impl std::fmt::Display,
    s: &Span,
    text: &str,
) {
    if let Err(e) = s.validate_against_text(text) {
        push(
            errors,
            "K4",
            owner(),
            format!("{what} over version {}: {}", s.version_id, e.message()),
        );
    }
}

/// K5: `valid_from < valid_to`. `target` is only built for a violation.
pub(super) fn check_interval(
    errors: &mut Vec<ErrorDetail>,
    target: impl Fn() -> Value,
    vf: Day,
    vt: Day,
) {
    if vf >= vt {
        push(
            errors,
            "K5",
            target(),
            format!("valid_from {} is not before valid_to {}", day(vf), day(vt)),
        );
    }
}

/// K8: a state row's tier and flags are declared by the pack. `t` is only
/// built for a violation.
pub(super) fn check_state_vocab(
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
pub(super) fn check_node_kind(pack: &DomainPack, errors: &mut Vec<ErrorDetail>, n: &NodeRow) {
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
pub(super) fn check_version_kind(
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
pub(super) fn check_edge_endpoints(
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
pub(super) fn check_edge_kind(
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
pub(super) fn check_review_vocab(pack: &DomainPack, errors: &mut Vec<ErrorDetail>, r: &ReviewRow) {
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
pub(super) fn check_vector_space(pack: &DomainPack, errors: &mut Vec<ErrorDetail>, space: &str) {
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
pub(super) fn facet_distinct(snap: &dyn SnapshotView, f: &FacetDef) -> usize {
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
pub(super) fn facet_error(errors: &mut Vec<ErrorDetail>, f: &FacetDef, count: usize) {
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

/// K9: the resolution set of `key` (verified, not withdrawn, erased
/// included; kinds with `supersession = true`) holds at most
/// [`MAX_RESOLUTION_SET_SIZE`] members, and any two members whose valid
/// intervals overlap both have a known `asserted_at`, on different days.
pub(super) fn check_version_key(
    pack: &DomainPack,
    snap: &dyn SnapshotView,
    errors: &mut Vec<ErrorDetail>,
    key: &VersionKey,
) {
    let mut members = resolution_members(pack, snap, key);
    if members.len() > MAX_RESOLUTION_SET_SIZE {
        push(
            errors,
            "K9",
            tgt_node(key.node_id),
            format!(
                "the resolution set of node {} variant {:?} would hold {} versions; the limit is {MAX_RESOLUTION_SET_SIZE}",
                key.node_id,
                key.variant,
                members.len()
            ),
        );
        return;
    }
    members.sort_by_key(|m| (m.valid_from, m.valid_to, m.version_id));
    let mut active: BTreeSet<(Day, VersionId)> = BTreeSet::new();
    let mut by_id: BTreeMap<VersionId, ResolutionMember> = BTreeMap::new();
    let mut undated: BTreeSet<VersionId> = BTreeSet::new();
    let mut days: BTreeMap<Day, BTreeSet<VersionId>> = BTreeMap::new();
    for cur in members {
        while let Some(&(to, id)) = active.first() {
            if to > cur.valid_from {
                break;
            }
            active.pop_first();
            if let Some(m) = by_id.remove(&id) {
                match m.asserted_at.as_day() {
                    None => {
                        undated.remove(&id);
                    }
                    Some(d) => {
                        if let Some(set) = days.get_mut(&d) {
                            set.remove(&id);
                            if set.is_empty() {
                                days.remove(&d);
                            }
                        }
                    }
                }
            }
        }
        let other = match cur.asserted_at.as_day() {
            None => active
                .first()
                .map(|&(_, id)| (id, "an undated version overlaps another member")),
            Some(d) => undated
                .first()
                .map(|&id| (id, "it overlaps an undated member"))
                .or_else(|| {
                    days.get(&d)
                        .and_then(|s| s.first())
                        .map(|&id| (id, "two overlapping members are asserted on the same day"))
                }),
        };
        if let Some((o, why)) = other.and_then(|(id, why)| by_id.get(&id).map(|&o| (o, why))) {
            push(
                errors,
                "K9",
                tgt("version", cur.version_id.get()),
                format!(
                    "version {} [{}, {}) asserted {} overlaps version {} [{}, {}) asserted {} of node {} variant {:?}: {why}",
                    cur.version_id,
                    day(cur.valid_from),
                    day(cur.valid_to),
                    cur.asserted_at,
                    o.version_id,
                    day(o.valid_from),
                    day(o.valid_to),
                    o.asserted_at,
                    key.node_id,
                    key.variant
                ),
            );
        }
        active.insert((cur.valid_to, cur.version_id));
        by_id.insert(cur.version_id, cur);
        match cur.asserted_at.as_day() {
            None => {
                undated.insert(cur.version_id);
            }
            Some(d) => {
                days.entry(d).or_default().insert(cur.version_id);
            }
        }
    }
}

/// K14 on one edge state row: assertion days are valid, `end_asserted_at`
/// is unknown while the edge is open, and not before `asserted_at`.
pub(super) fn check_edge_assertion(errors: &mut Vec<ErrorDetail>, s: &EdgeStateRow) {
    let t = || tgt("edge", s.edge_id.get());
    if !s.asserted_at.is_valid() {
        push(errors, "K14", t(), "asserted_at is not a valid day");
    }
    if !s.end_asserted_at.is_valid() {
        push(errors, "K14", t(), "end_asserted_at is not a valid day");
    }
    if s.valid_to == DAY_MAX && s.end_asserted_at.is_known() {
        push(
            errors,
            "K14",
            t(),
            format!(
                "an open edge (valid_to = ∞) cannot have end_asserted_at {}",
                s.end_asserted_at
            ),
        );
    }
    if let (Some(a), Some(e)) = (s.asserted_at.as_day(), s.end_asserted_at.as_day()) {
        if e < a {
            push(
                errors,
                "K14",
                t(),
                format!(
                    "end_asserted_at {} is before asserted_at {}",
                    day(e),
                    day(a)
                ),
            );
        }
    }
}

/// A version state row's `asserted_at` is a valid day (reported under K5,
/// with the other time coordinates).
pub(super) fn check_version_assertion(errors: &mut Vec<ErrorDetail>, s: &VersionStateRow) {
    if !s.asserted_at.is_valid() {
        push(
            errors,
            "K5",
            tgt("version", s.version_id.get()),
            "asserted_at is not a valid day",
        );
    }
}

/// The versions of one segment that own text blocks, passages or vectors,
/// indexed once so that K15 checks each void version in O(log n) instead
/// of scanning every content row of the segment per void version.
pub(super) struct ContentIndex {
    text_blocks: BTreeSet<VersionId>,
    passages: BTreeSet<VersionId>,
    vectors: BTreeSet<VersionId>,
}

impl ContentIndex {
    /// Indexes the content rows of `d`.
    pub(super) fn new(d: &SegmentData) -> Self {
        Self {
            text_blocks: d.text_blocks.iter().map(|b| b.version_id).collect(),
            passages: d.passages.iter().map(|p| p.version_id).collect(),
            vectors: d
                .vectors
                .values()
                .flat_map(|rows| rows.iter().map(|r| r.version_id))
                .collect(),
        }
    }
}

/// K15: a void version has the void shape (empty text, empty-text hash, no
/// evidence), no text blocks, passages or vectors in `content` (the index
/// of the rows of its segment), and a kind with `supersession = true`.
pub(super) fn check_void_version(
    pack: &DomainPack,
    snap: &dyn SnapshotView,
    errors: &mut Vec<ErrorDetail>,
    v: &VersionRow,
    content: &ContentIndex,
) {
    if !v.void {
        return;
    }
    let t = || tgt("version", v.version_id.get());
    if let Err(m) = v.check_void_shape() {
        push(errors, "K15", t(), m);
    }
    let id = v.version_id;
    if content.text_blocks.contains(&id) {
        push(errors, "K15", t(), "a void version has no text blocks");
    }
    if content.passages.contains(&id) {
        push(errors, "K15", t(), "a void version has no passages");
    }
    if content.vectors.contains(&id) {
        push(errors, "K15", t(), "a void version has no vectors");
    }
    if let Some(k) = node_kind(snap, v.node_id) {
        if !kind_supersedes(pack, &k) {
            push(
                errors,
                "K15",
                t(),
                format!("node kind {k:?} has supersession = false and allows no void versions"),
            );
        }
    }
}

/// K13 for a version: with a known previous `asserted_at`, changing
/// `valid_from`, `valid_to` or `asserted_at` needs a non-empty `correction`
/// on the new row. Uses only the previous and new canonical rows.
pub(super) fn check_version_correction(
    errors: &mut Vec<ErrorDetail>,
    prev: &VersionStateRow,
    new: &VersionStateRow,
) {
    if prev.asserted_at.is_unknown() {
        return;
    }
    let moved = (prev.valid_from, prev.valid_to, prev.asserted_at)
        != (new.valid_from, new.valid_to, new.asserted_at);
    if moved && !has_correction(new.correction.as_deref()) {
        push(
            errors,
            "K13",
            tgt("version", new.version_id.get()),
            format!(
                "changing the time coordinates of a version asserted {} ([{}, {}) asserted {} to [{}, {}) asserted {}) is a correction and needs a correction note",
                prev.asserted_at,
                day(prev.valid_from),
                day(prev.valid_to),
                prev.asserted_at,
                day(new.valid_from),
                day(new.valid_to),
                new.asserted_at
            ),
        );
    }
}

/// K13 for an edge: as for versions, with `end_asserted_at` too, except
/// that an open end may be closed once without a note when
/// `end_asserted_at` is supplied in the same change and `valid_from` and
/// `asserted_at` are unchanged (spec 01 §5.9).
pub(super) fn check_edge_correction(
    errors: &mut Vec<ErrorDetail>,
    prev: &EdgeStateRow,
    new: &EdgeStateRow,
) {
    if prev.asserted_at.is_unknown() {
        return;
    }
    let moved = (
        prev.valid_from,
        prev.valid_to,
        prev.asserted_at,
        prev.end_asserted_at,
    ) != (
        new.valid_from,
        new.valid_to,
        new.asserted_at,
        new.end_asserted_at,
    );
    if !moved || has_correction(new.correction.as_deref()) {
        return;
    }
    let closes_open_end = prev.valid_to == DAY_MAX
        && prev.end_asserted_at.is_unknown()
        && new.valid_to != DAY_MAX
        && new.end_asserted_at.is_known()
        && new.valid_from == prev.valid_from
        && new.asserted_at == prev.asserted_at;
    if closes_open_end {
        return;
    }
    push(
        errors,
        "K13",
        tgt("edge", new.edge_id.get()),
        format!(
            "changing the time coordinates of an edge asserted {} ([{}, {}) ended {} to [{}, {}) asserted {} ended {}) is a correction and needs a correction note",
            prev.asserted_at,
            day(prev.valid_from),
            day(prev.valid_to),
            prev.end_asserted_at,
            day(new.valid_from),
            day(new.valid_to),
            new.asserted_at,
            new.end_asserted_at
        ),
    );
}

/// K10: vectors of a space have its dimension, are finite and (for cosine
/// spaces) unit length.
pub(super) fn check_vectors(
    pack: &DomainPack,
    errors: &mut Vec<ErrorDetail>,
    space: &str,
    rows: &[VectorRow],
) -> u64 {
    let Some(def) = pack.vector_space_by_name(space) else {
        return 0;
    };
    let dim = usize::try_from(def.dim).unwrap_or(usize::MAX);
    let cosine = def.metric == VectorMetric::Cosine;
    for r in rows {
        if let Err(e) = normadb_arith::vector::validate_vector(&r.vector, dim, cosine) {
            push(
                errors,
                "K10",
                tgt("version", r.version_id.get()),
                format!("passage {} in space {space:?}: {}", r.seq, e.message()),
            );
        }
    }
    u64::try_from(rows.len()).unwrap_or(u64::MAX)
}

/// K11: the redirect path from `start`, if it runs into a cycle.
pub(super) fn redirect_cycle(snap: &dyn SnapshotView, start: NodeId) -> Option<Vec<NodeId>> {
    let mut seen = BTreeSet::from([start]);
    let mut path = vec![start];
    let mut cur = start;
    while let Some(next) = snap.redirect_target(cur) {
        path.push(next);
        if !seen.insert(next) {
            return Some(path);
        }
        cur = next;
    }
    None
}

/// K11: a redirect cycle reached from `start`.
pub(super) fn redirect_cycle_error(errors: &mut Vec<ErrorDetail>, start: NodeId, path: &[NodeId]) {
    let p: Vec<String> = path.iter().map(ToString::to_string).collect();
    push(
        errors,
        "K11",
        tgt_node(start),
        format!("redirects form a cycle: {}", p.join(" -> ")),
    );
}

/// K12: a claim version carries at least one evidence span, unless it is
/// void.
pub(super) fn check_claim_evidence(
    pack: &DomainPack,
    snap: &dyn SnapshotView,
    errors: &mut Vec<ErrorDetail>,
    v: &VersionRow,
) {
    if !v.void
        && node_class(pack, snap, v.node_id) == Some(NodeClass::Claim)
        && v.evidence.is_empty()
    {
        push(
            errors,
            "K12",
            tgt("version", v.version_id.get()),
            "a claim version must carry at least one evidence span",
        );
    }
}

impl Validator<'_> {
    pub(super) fn k1(&mut self) {
        let d = self.i.data;
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        for n in &d.nodes {
            let t = || tgt("node", u64::from(n.node_id.get()));
            if let Err(e) = validate_uri(&n.uri) {
                self.err("K1", t(), e.message().to_owned());
            }
            if let Some(other) = self.i.pre.resolve_uri(&n.uri) {
                self.err(
                    "K1",
                    t(),
                    format!("URI {:?} already names node {other}", n.uri),
                );
            }
            if !seen.insert(&n.uri) {
                self.err(
                    "K1",
                    t(),
                    format!("URI {:?} is created twice in the commit", n.uri),
                );
            }
        }
        for a in &d.uri_aliases {
            let t = || tgt("node", u64::from(a.node_id.get()));
            if let Err(e) = validate_uri(&a.uri) {
                self.err("K1", t(), e.message().to_owned());
            }
            if let Some(other) = self.i.pre.resolve_uri(&a.uri) {
                self.err(
                    "K1",
                    t(),
                    format!("alias {:?} already names node {other}", a.uri),
                );
            }
            if !seen.insert(&a.uri) {
                self.err(
                    "K1",
                    t(),
                    format!("URI {:?} is created twice in the commit", a.uri),
                );
            }
            if self.i.post.node(a.node_id).is_none() {
                self.err(
                    "K2",
                    t(),
                    format!("alias {:?} names unknown node {}", a.uri, a.node_id),
                );
            }
        }
    }

    fn new_id(
        &mut self,
        what: &str,
        id: u64,
        exists: bool,
        mark: u64,
        range: Option<IdRange>,
        seen: &mut BTreeSet<u64>,
    ) {
        let t = || tgt(what, id);
        if exists {
            self.err(
                "K3",
                t(),
                format!("{what} {id} is already committed and cannot be rewritten"),
            );
        }
        if !seen.insert(id) {
            self.err(
                "K2",
                t(),
                format!("{what} {id} appears twice in the commit"),
            );
        }
        if let Some(r) = range {
            if id >= mark {
                self.err(
                    "K2",
                    t(),
                    format!("{what} {id} is not below the durable mark {mark}"),
                );
            }
            if !r.contains(id) {
                self.err(
                    "K2",
                    t(),
                    format!(
                        "{what} {id} is outside the reservation [{}, {})",
                        r.start, r.end
                    ),
                );
            }
        }
    }

    pub(super) fn k2_k3(&mut self) {
        let i = self.i;
        let d = i.data;
        let res = i.reservation;
        let next = i.head_next;
        if let Some(r) = res {
            if !r.segment_id.contains(i.segment_id.get()) || i.segment_id.get() >= next.segment_id {
                self.err(
                    "K2",
                    json!({"type": "segment", "id": i.segment_id.to_hex()}),
                    "segment ID is outside the reservation or not below next.segment_id",
                );
            }
        }
        let mut seen = BTreeSet::new();
        for n in &d.nodes {
            let id = u64::from(n.node_id.get());
            let exists = i.pre.node(n.node_id).is_some();
            self.new_id(
                "node",
                id,
                exists,
                u64::from(next.node_id),
                res.map(|r| r.node_id),
                &mut seen,
            );
        }
        let mut seen = BTreeSet::new();
        for v in &d.versions {
            let exists = i.pre.version_content(v.version_id).is_some();
            self.new_id(
                "version",
                v.version_id.get(),
                exists,
                next.version_id,
                res.map(|r| r.version_id),
                &mut seen,
            );
        }
        let mut seen = BTreeSet::new();
        for e in &d.edges {
            let exists = i.pre.edge_content(e.edge_id).is_some();
            self.new_id(
                "edge",
                e.edge_id.get(),
                exists,
                next.edge_id,
                res.map(|r| r.edge_id),
                &mut seen,
            );
        }
        let mut seen = BTreeSet::new();
        for m in &d.mentions {
            let exists = i.pre.mention_content(m.mention_id).is_some();
            self.new_id(
                "mention",
                m.mention_id.get(),
                exists,
                next.mention_id,
                res.map(|r| r.mention_id),
                &mut seen,
            );
        }
        let mut seen = BTreeSet::new();
        for a in &d.acl_sets {
            let exists = i.pre.acl_set(a.acl_set_id).is_some();
            self.new_id(
                "acl_set",
                u64::from(a.acl_set_id.get()),
                exists,
                u64::from(next.acl_set_id),
                res.map(|r| r.acl_set_id),
                &mut seen,
            );
        }
        let mut seen = BTreeSet::new();
        for r in &d.reviews {
            let exists = parse_tt(&r.target_type).is_some_and(|t| {
                i.pre
                    .reviews(t, r.target_id)
                    .iter()
                    .any(|x| x.review_id == r.review_id)
            });
            self.new_id(
                "review",
                r.review_id.get(),
                exists,
                next.review_id,
                res.map(|x| x.review_id),
                &mut seen,
            );
        }

        let post = i.post;
        let node_ok = |n: NodeId| post.node(n).is_some();
        let version_ok = |v: VersionId| post.version_content(v).is_some();
        for v in &d.versions {
            if !node_ok(v.node_id) {
                self.err(
                    "K2",
                    tgt("version", v.version_id.get()),
                    format!("version names unknown node {}", v.node_id),
                );
            }
            for s in &v.evidence {
                if !version_ok(s.version_id) {
                    self.err(
                        "K2",
                        tgt("version", v.version_id.get()),
                        format!("evidence names unknown version {}", s.version_id),
                    );
                }
            }
        }
        for s in &d.version_state {
            if !version_ok(s.version_id) {
                self.err(
                    "K2",
                    tgt("version", s.version_id.get()),
                    "state row of an unknown version",
                );
            }
            if post.acl_set(s.acl_set_id).is_none() {
                self.err(
                    "K2",
                    tgt("version", s.version_id.get()),
                    format!("unknown ACL set {}", s.acl_set_id),
                );
            }
        }
        for p in &d.passages {
            if !self.new_versions.contains(&p.version_id) {
                self.err(
                    "K2",
                    tgt("version", p.version_id.get()),
                    "a passage must belong to a version of the same segment",
                );
            }
        }
        for b in &d.text_blocks {
            if !self.new_versions.contains(&b.version_id) {
                self.err(
                    "K2",
                    tgt("version", b.version_id.get()),
                    "a text block must belong to a version of the same segment",
                );
            }
        }
        let passages: BTreeSet<(VersionId, u32)> =
            d.passages.iter().map(|p| (p.version_id, p.seq)).collect();
        for (space, rows) in &d.vectors {
            for r in rows {
                if passages.contains(&(r.version_id, r.seq)) {
                    continue;
                }
                if self.new_versions.contains(&r.version_id) {
                    self.err(
                        "K2",
                        tgt("version", r.version_id.get()),
                        format!("vector of passage {} has no passage row", r.seq),
                    );
                    continue;
                }
                self.added_vector(space, r);
            }
        }
        for e in &d.edges {
            let t = || tgt("edge", e.edge_id.get());
            if !node_ok(e.src_node) {
                self.err(
                    "K2",
                    t(),
                    format!("edge names unknown source node {}", e.src_node),
                );
            }
            match (e.dst_node, e.dst_mention) {
                (Some(n), None) => {
                    if !node_ok(n) {
                        self.err("K2", t(), format!("edge names unknown target node {n}"));
                    }
                }
                (None, Some(m)) => {
                    if post.mention_content(m).is_none() {
                        self.err("K2", t(), format!("edge names unknown mention {m}"));
                    }
                }
                _ => self.err(
                    "K2",
                    t(),
                    "exactly one of dst_node and dst_mention must be set",
                ),
            }
            for s in e.evidence.iter().chain(e.target_span.iter()) {
                if !version_ok(s.version_id) {
                    self.err(
                        "K2",
                        t(),
                        format!("span names unknown version {}", s.version_id),
                    );
                }
            }
        }
        for s in &d.edge_state {
            let t = || tgt("edge", s.edge_id.get());
            if post.edge_content(s.edge_id).is_none() {
                self.err("K2", t(), "state row of an unknown edge");
            }
            if post.acl_set(s.acl_set_id).is_none() {
                self.err("K2", t(), format!("unknown ACL set {}", s.acl_set_id));
            }
        }
        for m in &d.mentions {
            if !version_ok(m.span.version_id) {
                self.err(
                    "K2",
                    tgt("mention", m.mention_id.get()),
                    format!("mention span names unknown version {}", m.span.version_id),
                );
            }
        }
        for s in &d.mention_state {
            let t = || tgt("mention", s.mention_id.get());
            if post.mention_content(s.mention_id).is_none() {
                self.err("K2", t(), "state row of an unknown mention");
            }
            if let Some(n) = s.node_id {
                if !node_ok(n) {
                    self.err("K2", t(), format!("mention resolves to unknown node {n}"));
                }
            }
        }
        for s in &d.node_state {
            let t = || tgt("node", u64::from(s.node_id.get()));
            if !node_ok(s.node_id) {
                self.err("K2", t(), "redirect of an unknown node");
            }
            if let Some(n) = s.redirect_to {
                if !node_ok(n) {
                    self.err("K2", t(), format!("redirect to unknown node {n}"));
                }
            }
        }
        for r in &d.reviews {
            match parse_tt(&r.target_type) {
                Some(tt) if tt.is_item() && post.exists(tt, r.target_id) => {}
                _ => self.err(
                    "K2",
                    tgt(&r.target_type, r.target_id),
                    format!("review {} names an unknown target", r.review_id),
                ),
            }
        }
        for e in &d.erasures {
            match parse_tt(&e.target_type) {
                Some(tt) if post.exists(tt, e.target_id) => {}
                _ => self.err(
                    "K2",
                    tgt(&e.target_type, e.target_id),
                    "erasure of an unknown item",
                ),
            }
        }
    }

    fn span(&mut self, owner: impl Fn() -> Value, what: impl std::fmt::Display, s: &Span) {
        let text = self
            .texts
            .get(&s.version_id)
            .or_else(|| self.i.older_texts.get(&s.version_id));
        if let Some(text) = text {
            check_span(&mut self.errors, owner, what, s, text);
        }
    }

    pub(super) fn k4(&mut self) {
        let d = self.i.data;
        for v in &d.versions {
            let t = || tgt("version", v.version_id.get());
            let Some(text) = self.texts.get(&v.version_id) else {
                continue;
            };
            check_text(&mut self.errors, v, text);
            for s in &v.evidence {
                self.span(t, "evidence span", s);
            }
        }
        for p in &d.passages {
            let s = Span::new(p.version_id, p.byte_start, p.byte_len);
            self.span(
                || tgt("version", p.version_id.get()),
                format_args!("passage {}", p.seq),
                &s,
            );
        }
        for e in &d.edges {
            let t = || tgt("edge", e.edge_id.get());
            if let Some(s) = &e.evidence {
                self.span(t, "evidence span", s);
            }
            if let Some(s) = &e.target_span {
                self.span(t, "target span", s);
            }
        }
        for m in &d.mentions {
            self.span(
                || tgt("mention", m.mention_id.get()),
                "mention span",
                &m.span,
            );
        }
    }

    pub(super) fn k5_k6(&mut self) {
        let d = self.i.data;
        let tx = self.i.tx;
        for s in &d.version_state {
            let t = || tgt("version", s.version_id.get());
            check_interval(&mut self.errors, t, s.valid_from, s.valid_to);
            check_version_assertion(&mut self.errors, s);
            if s.tx != tx {
                self.err(
                    "K6",
                    t(),
                    format!("state row tx {} is not the committing tx {tx}", s.tx),
                );
            }
        }
        for s in &d.edge_state {
            let t = || tgt("edge", s.edge_id.get());
            check_interval(&mut self.errors, t, s.valid_from, s.valid_to);
            if s.tx != tx {
                self.err(
                    "K6",
                    t(),
                    format!("state row tx {} is not the committing tx {tx}", s.tx),
                );
            }
        }
        let mut bad: Vec<(&str, u64, Tx)> = Vec::new();
        bad.extend(
            d.mention_state
                .iter()
                .filter(|s| s.tx != tx)
                .map(|s| ("mention", s.mention_id.get(), s.tx)),
        );
        bad.extend(
            d.node_state
                .iter()
                .filter(|s| s.tx != tx)
                .map(|s| ("node", u64::from(s.node_id.get()), s.tx)),
        );
        bad.extend(
            d.nodes
                .iter()
                .filter(|s| s.created_tx != tx)
                .map(|s| ("node", u64::from(s.node_id.get()), s.created_tx)),
        );
        bad.extend(
            d.versions
                .iter()
                .filter(|s| s.created_tx != tx)
                .map(|s| ("version", s.version_id.get(), s.created_tx)),
        );
        bad.extend(
            d.edges
                .iter()
                .filter(|s| s.created_tx != tx)
                .map(|s| ("edge", s.edge_id.get(), s.created_tx)),
        );
        bad.extend(
            d.mentions
                .iter()
                .filter(|s| s.created_tx != tx)
                .map(|s| ("mention", s.mention_id.get(), s.created_tx)),
        );
        bad.extend(
            d.reviews
                .iter()
                .filter(|s| s.tx != tx)
                .map(|s| ("review", s.review_id.get(), s.tx)),
        );
        bad.extend(
            d.acl_sets
                .iter()
                .filter(|s| s.created_tx != tx)
                .map(|s| ("acl_set", u64::from(s.acl_set_id.get()), s.created_tx)),
        );
        bad.extend(
            d.erasures
                .iter()
                .filter(|s| s.tx != tx)
                .map(|s| (s.target_type.as_str(), s.target_id, s.tx)),
        );
        for (what, id, t) in bad {
            self.err(
                "K6",
                tgt(what, id),
                format!("row tx {t} is not the committing tx {tx}"),
            );
        }
        for w in &d.withdrawals {
            if w.tx != tx {
                self.err(
                    "K6",
                    json!({"type": "batch", "id": w.batch_id}),
                    format!("withdrawal tx {} is not the committing tx {tx}", w.tx),
                );
            }
        }
    }

    /// K2 and K15 for a vector of a passage of an earlier segment: the
    /// version is live and not void, the passage exists, and it has no
    /// vector in `space` yet (spec 01: at most one vector per space; a
    /// vector is never replaced).
    fn added_vector(&mut self, space: &str, r: &VectorRow) {
        let i = self.i;
        let vid = r.version_id;
        let t = || tgt("version", vid.get());
        let Some(row) = i.post.version_content(vid) else {
            self.err(
                "K2",
                t(),
                format!("vector of passage {} names unknown version {vid}", r.seq),
            );
            return;
        };
        if row.void {
            self.err("K15", t(), "a void version has no vectors");
            return;
        }
        if i.pre.is_erased(TargetType::Version, vid.get()) {
            self.err(
                "K2",
                t(),
                format!("version {vid} is erased and has no passages"),
            );
            return;
        }
        if !i.existing.passages.contains(&(vid, r.seq)) {
            self.err(
                "K2",
                t(),
                format!("vector of passage {} has no passage row", r.seq),
            );
            return;
        }
        if i.existing.vectors.contains(&(space.to_owned(), vid, r.seq)) {
            self.err(
                "K2",
                t(),
                format!(
                    "passage {} of version {vid} already has a vector in space {space:?}; \
                     a vector is never replaced",
                    r.seq
                ),
            );
        }
    }

    fn transition(
        &mut self,
        tt: TargetType,
        id: u64,
        old: Option<(Lifecycle, &str, Tx)>,
        new: (Lifecycle, &str),
        kind: Option<&str>,
        author: &str,
    ) {
        let name = crate::target_type_name(tt);
        let t = || tgt(name, id);
        match old {
            None => {
                if !matches!(new.0, Lifecycle::Proposed | Lifecycle::Verified) {
                    self.err("K7", t(), format!("a new {name} cannot start {}", new.0));
                    return;
                }
            }
            Some((lc, _, _)) => {
                if lc != new.0 && !lc.can_transition_to(new.0) {
                    self.err(
                        "K7",
                        t(),
                        format!("lifecycle {lc} cannot change to {}", new.0),
                    );
                    return;
                }
            }
        }
        let needs_review = new.0 == Lifecycle::Verified
            && old.is_none_or(|(lc, tier, _)| lc != Lifecycle::Verified || tier != new.1);
        if !needs_review {
            return;
        }
        let all = self.i.post.reviews(tt, id);
        let reviews: Vec<&ReviewRow> = all.iter().collect();
        let subject = ReviewSubject {
            target_type: tt,
            kind,
            author,
            tier: new.1,
            last_state_tx: old.map(|o| o.2),
        };
        let eval = evaluate(self.i.pack, &subject, &reviews);
        if !eval.satisfied {
            for f in eval.failures {
                self.review_errors.push(
                    ErrorDetail::rule(
                        "K7",
                        format!(
                            "{name} {id} cannot become verified at tier {:?}: {f}",
                            new.1
                        ),
                    )
                    .with_target(t()),
                );
            }
        }
    }

    pub(super) fn k7(&mut self) {
        let i = self.i;
        let changed_versions = std::mem::take(&mut self.changed_versions);
        let changed_edges = std::mem::take(&mut self.changed_edges);
        let changed_mentions = std::mem::take(&mut self.changed_mentions);
        for &v in &changed_versions {
            let (Some(new), Some(entry)) = (i.post.version_state(v), i.post.version(v)) else {
                continue;
            };
            let Some(row) = entry.row() else { continue };
            let pre = i.pre.version_state(v);
            let old = pre.as_deref().map(|s| (s.lifecycle, s.tier.as_str(), s.tx));
            let kind = node_kind(i.post, row.node_id);
            self.transition(
                TargetType::Version,
                v.get(),
                old,
                (new.lifecycle, &new.tier),
                kind.as_deref(),
                row.author(),
            );
        }
        for &e in &changed_edges {
            let (Some(new), Some(row)) = (i.post.edge_state(e), i.post.edge_content(e)) else {
                continue;
            };
            let pre = i.pre.edge_state(e);
            let old = pre.as_deref().map(|s| (s.lifecycle, s.tier.as_str(), s.tx));
            self.transition(
                TargetType::Edge,
                e.get(),
                old,
                (new.lifecycle, &new.tier),
                Some(&row.kind),
                row.author(),
            );
        }
        for &m in &changed_mentions {
            let (Some(new), Some(row)) = (i.post.mention_state(m), i.post.mention_content(m))
            else {
                continue;
            };
            let old = i.pre.mention_state(m).map(|s| (s.lifecycle, "", s.tx));
            self.transition(
                TargetType::Mention,
                m.get(),
                old,
                (new.lifecycle, ""),
                row.expected_kind.as_deref(),
                row.author(),
            );
        }
        self.changed_versions = changed_versions;
        self.changed_edges = changed_edges;
        self.changed_mentions = changed_mentions;
    }

    pub(super) fn k8(&mut self) {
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

    /// K9 over the post-commit resolution set of every version key the
    /// commit touches (a version added or given a state row).
    pub(super) fn k9(&mut self) {
        let i = self.i;
        let mut keys: BTreeSet<VersionKey> = BTreeSet::new();
        for v in self.new_versions.iter().chain(self.changed_versions.iter()) {
            if let Some(k) = i.post.version_key(*v) {
                keys.insert(k.into_owned());
            }
        }
        for key in keys {
            check_version_key(i.pack, i.post, &mut self.errors, &key);
        }
    }

    pub(super) fn k10(&mut self) {
        let i = self.i;
        for (space, rows) in &i.data.vectors {
            check_vectors(i.pack, &mut self.errors, space, rows);
        }
    }

    pub(super) fn k11(&mut self) {
        let i = self.i;
        let mut reported = BTreeSet::new();
        for s in &i.data.node_state {
            if let Some(path) = redirect_cycle(i.post, s.node_id) {
                if reported.insert(s.node_id) {
                    redirect_cycle_error(&mut self.errors, s.node_id, &path);
                }
            }
        }
    }

    pub(super) fn k12(&mut self) {
        let i = self.i;
        for v in &i.data.versions {
            check_claim_evidence(i.pack, i.post, &mut self.errors, v);
        }
    }

    /// K13 from the canonical rows alone: each state row of a pre-existing
    /// version or edge against its state at the head.
    pub(super) fn k13(&mut self) {
        let i = self.i;
        for s in &i.data.version_state {
            if let Some(prev) = i.pre.version_state(s.version_id) {
                check_version_correction(&mut self.errors, &prev, s);
            }
        }
        for s in &i.data.edge_state {
            if let Some(prev) = i.pre.edge_state(s.edge_id) {
                check_edge_correction(&mut self.errors, &prev, s);
            }
        }
    }

    pub(super) fn k14(&mut self) {
        for s in &self.i.data.edge_state {
            check_edge_assertion(&mut self.errors, s);
        }
    }

    pub(super) fn k15(&mut self) {
        let i = self.i;
        let mut content: Option<ContentIndex> = None;
        for v in i.data.versions.iter().filter(|v| v.void) {
            let content = content.get_or_insert_with(|| ContentIndex::new(i.data));
            check_void_version(i.pack, i.post, &mut self.errors, v, content);
        }
    }
}
