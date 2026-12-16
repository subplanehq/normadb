//! Validation of the whole live state of a database: K1, K2, K4, K5,
//! K8–K12, K14, K15 and every pack invariant, over every item rather than
//! the items of one commit.
//!
//! This is what `normad verify` (check `invariants`) and `normad check`
//! report, for example after activating a stricter pack online (spec 05 §6:
//! activation does not revalidate existing data). K3, K6 and K7 are
//! properties of commits and are only enforced by the committer, as are
//! K13 (a property of a state change) and the `assertion = "required"`
//! part of K8 (checked only on new items and changed assertion days).
//!
//! Interpretation, beyond the batch rules:
//!
//! * K1 and K2 also look at raw rows across segments: a URI naming two
//!   nodes, or an ID used twice, is a violation even though the snapshot
//!   keeps only one of them.
//! * Items that are erased or withdrawn no longer carry text, so K4 span
//!   checks into them and K12 on them are skipped, and `required_attr`
//!   checks only live items. A mention may be referenced after its erasure.
//! * K9 checks every resolution set: verified, not withdrawn, erased
//!   included, of kinds with `supersession = true`, against the 4,096
//!   member cap and the overlap rule. K12 and `text = "required"` exempt
//!   void versions; K15 checks every void version against the rows of its
//!   own segment.
//! * K14 checks every edge state row (history included); K5 also checks
//!   that every version state row's `asserted_at` is a valid day.
//! * `acyclic` and `authority_order` check every open (`proposed` or
//!   `verified`) edge; `cardinality` every node; `edge_valid_within` every
//!   verified edge; `required_edge` every verified version; `unique_attr`
//!   every pair of nodes sharing a value.

use std::collections::{BTreeMap, BTreeSet};

use crate::build::{load_segment_data, LoadScope, SegmentData, SnapshotView};
use normadb_canonical::{reassemble_text, TextBlockRow};
use normadb_pack::model::InvariantDef;
use normadb_pack::DomainPack;
use normadb_store::{DatabaseStore, Manifest, NextIds};
use normadb_types::{
    EdgeId, ErrorDetail, MentionId, NodeId, NormaError, Result, Span, TargetType, VersionId,
};
use serde_json::{json, Value};

use super::kernel::{
    check_claim_evidence, check_edge_assertion, check_edge_kind, check_interval, check_node_kind,
    check_review_vocab, check_span, check_state_vocab, check_text, check_vector_space,
    check_vectors, check_version_assertion, check_version_key, check_version_kind,
    check_void_version, facet_distinct, facet_error, redirect_cycle, redirect_cycle_error,
    ContentIndex,
};
use super::pack::{
    acyclic_candidate, check_authority, check_cardinality, check_edge_valid_within,
    check_required_edge, check_required_edge_attrs, check_required_version_attrs, closes_cycle,
    cycle_error, implicit_acyclic_kinds, unique_owners, IMPLICIT_ACYCLIC_DEPTH,
};
use super::{parse_tt, push, tgt, tgt_node};
use crate::commit::context::{
    edge_alive, edge_open, edge_verified, node_kind, version_alive, version_verified, Adjacency,
    AdjacencySpec,
};

/// The outcome of [`validate_snapshot_invariants`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct StateValidation {
    /// How many item-level checks ran.
    pub checked: u64,
    /// Every violation, one detail each, with its `rule` (`K1`…`K15` or the
    /// pack invariant's type name) and target.
    pub errors: Vec<ErrorDetail>,
}

impl StateValidation {
    /// Whether every invariant holds.
    #[must_use]
    pub fn is_ok(&self) -> bool {
        self.errors.is_empty()
    }
}

/// Validates the live state of `manifest` against `pack`: K1, K2, K4, K5,
/// K8–K12, K14, K15 and every pack invariant. `snap` must be the state at
/// `manifest.tx` ([`crate::build::DatabaseSnapshot::load`] or the committer's cached
/// snapshot). The live segments are read in full (texts and vectors are
/// needed for K4 and K10); nothing is written.
///
/// Returns every violation found; an empty list means the state is valid.
/// I/O failures and a snapshot of another commit are errors.
///
/// # Errors
///
/// `invalid_request` when `snap` is not the state at `manifest.tx`, and
/// store errors reading a live segment.
pub async fn validate_database_state(
    store: &DatabaseStore,
    manifest: &Manifest,
    pack: &DomainPack,
    snap: &dyn SnapshotView,
) -> Result<Vec<ErrorDetail>> {
    if snap.as_of() != Some(manifest.tx) {
        return Err(NormaError::invalid_request(format!(
            "the snapshot reflects tx {:?}, not the manifest's tx {}",
            snap.as_of().map(normadb_types::Tx::get),
            manifest.tx
        )));
    }
    let mut segments = Vec::with_capacity(manifest.segments.len());
    for s in &manifest.segments {
        segments.push(load_segment_data(store, s, LoadScope::All).await?);
    }
    let rows: Vec<&SegmentData> = segments.iter().collect();
    Ok(validate_snapshot_invariants(pack, &manifest.next, snap, &rows).errors)
}

/// The synchronous core of [`validate_database_state`]: `segments` are every
/// live segment's rows in full ([`LoadScope::All`]), `snap` the state they
/// form and `next` the manifest's ID marks.
#[must_use]
pub fn validate_snapshot_invariants(
    pack: &DomainPack,
    next: &NextIds,
    snap: &dyn SnapshotView,
    segments: &[&SegmentData],
) -> StateValidation {
    validate_snapshot_invariants_with(pack, next, snap, segments, AdjacencySpec::from_pack(pack))
}

/// [`validate_snapshot_invariants`] over an adjacency indexing the pairs of
/// `spec`, which must cover those of the pack.
pub(crate) fn validate_snapshot_invariants_with(
    pack: &DomainPack,
    next: &NextIds,
    snap: &dyn SnapshotView,
    segments: &[&SegmentData],
    spec: AdjacencySpec,
) -> StateValidation {
    let adj = Adjacency::build(snap, spec);
    let mut st = Db {
        pack,
        snap,
        adj: &adj,
        segments,
        errors: Vec::new(),
        checked: 0,
        texts: BTreeMap::new(),
    };
    st.texts();
    st.k1();
    st.k2(next);
    st.k4();
    st.k5();
    st.k8();
    st.k9();
    st.k10();
    st.k11();
    st.k12();
    st.k14();
    st.k15();
    st.pack_invariants();
    StateValidation {
        checked: st.checked,
        errors: st.errors,
    }
}

struct Db<'a> {
    pack: &'a DomainPack,
    snap: &'a dyn SnapshotView,
    adj: &'a Adjacency,
    segments: &'a [&'a SegmentData],
    errors: Vec<ErrorDetail>,
    checked: u64,
    texts: BTreeMap<VersionId, String>,
}

impl Db<'_> {
    fn err(&mut self, rule: &str, target: Value, msg: impl Into<String>) {
        push(&mut self.errors, rule, target, msg);
    }

    fn rows(&self) -> impl Iterator<Item = &SegmentData> + '_ {
        self.segments.iter().copied()
    }

    /// Reassembles every version's text from its blocks (a version without
    /// blocks has the empty text).
    fn texts(&mut self) {
        let mut blocks: BTreeMap<VersionId, Vec<TextBlockRow>> = BTreeMap::new();
        for d in self.segments {
            for b in &d.text_blocks {
                blocks.entry(b.version_id).or_default().push(b.clone());
            }
        }
        for d in self.segments {
            for v in &d.versions {
                let text = match blocks.get_mut(&v.version_id) {
                    Some(b) => {
                        b.sort_by_key(|x| x.block_no);
                        match reassemble_text(b) {
                            Ok(t) => t,
                            Err(e) => {
                                push(
                                    &mut self.errors,
                                    "K4",
                                    tgt("version", v.version_id.get()),
                                    e.to_string(),
                                );
                                continue;
                            }
                        }
                    }
                    None => String::new(),
                };
                self.texts.insert(v.version_id, text);
            }
        }
    }

    fn k1(&mut self) {
        let mut uris: BTreeMap<&str, BTreeSet<NodeId>> = BTreeMap::new();
        for d in self.segments {
            for n in &d.nodes {
                uris.entry(n.uri.as_str()).or_default().insert(n.node_id);
            }
            for a in &d.uri_aliases {
                uris.entry(a.uri.as_str()).or_default().insert(a.node_id);
            }
        }
        for (uri, nodes) in uris {
            self.checked += 1;
            if nodes.len() > 1 {
                push(
                    &mut self.errors,
                    "K1",
                    json!({"type": "uri", "id": uri}),
                    format!("URI {uri:?} resolves to {} nodes: {nodes:?}", nodes.len()),
                );
            }
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one linear pass over every rule; splitting it would scatter the rule order"
    )]
    fn k2(&mut self, next: &NextIds) {
        let mut ids: BTreeMap<&str, BTreeSet<u64>> = BTreeMap::new();
        let mut id_errors = Vec::new();
        let mut id = |what: &'static str, id: u64, mark: u64| {
            if !ids.entry(what).or_default().insert(id) {
                push(
                    &mut id_errors,
                    "K2",
                    tgt(what, id),
                    format!("{what} ID {id} is used twice"),
                );
            }
            if id >= mark {
                push(
                    &mut id_errors,
                    "K2",
                    tgt(what, id),
                    format!("{what} ID {id} is not below the mark {mark}"),
                );
            }
        };
        for d in self.segments {
            for n in &d.nodes {
                id("node", u64::from(n.node_id.get()), u64::from(next.node_id));
            }
            for v in &d.versions {
                id("version", v.version_id.get(), next.version_id);
            }
            for e in &d.edges {
                id("edge", e.edge_id.get(), next.edge_id);
            }
            for m in &d.mentions {
                id("mention", m.mention_id.get(), next.mention_id);
            }
            for r in &d.reviews {
                id("review", r.review_id.get(), next.review_id);
            }
            for a in &d.acl_sets {
                id(
                    "acl_set",
                    u64::from(a.acl_set_id.get()),
                    u64::from(next.acl_set_id),
                );
            }
        }
        self.errors.extend(id_errors);

        let snap = self.snap;
        let node_ok = |n: NodeId| snap.node(n).is_some();
        let mention_ok = |m: MentionId| {
            snap.mention(m).is_some() || snap.is_erased(TargetType::Mention, m.get())
        };
        let version_ok = |v: VersionId| {
            snap.version_content(v).is_some() || snap.is_erased(TargetType::Version, v.get())
        };
        let mut errors = Vec::new();
        let mut checked = 0u64;
        let mut foreign: BTreeSet<(VersionId, u32)> = BTreeSet::new();
        for d in self.rows() {
            let own = d.own_version_ids();
            foreign.extend(
                d.vectors
                    .values()
                    .flatten()
                    .filter(|r| !own.contains(&r.version_id))
                    .map(|r| (r.version_id, r.seq)),
            );
        }
        let foreign_passages: BTreeSet<(VersionId, u32)> = if foreign.is_empty() {
            BTreeSet::new()
        } else {
            self.rows()
                .flat_map(|d| d.passages.iter().map(|p| (p.version_id, p.seq)))
                .filter(|k| foreign.contains(k))
                .collect()
        };
        let mut vector_keys: BTreeSet<(&str, VersionId, u32)> = BTreeSet::new();
        for d in self.rows() {
            for a in &d.uri_aliases {
                if !node_ok(a.node_id) {
                    push(
                        &mut errors,
                        "K2",
                        tgt_node(a.node_id),
                        format!("alias {:?} names unknown node {}", a.uri, a.node_id),
                    );
                }
            }
            for v in &d.versions {
                checked += 1;
                let t = || tgt("version", v.version_id.get());
                if !node_ok(v.node_id) {
                    push(
                        &mut errors,
                        "K2",
                        t(),
                        format!("version names unknown node {}", v.node_id),
                    );
                }
                for s in &v.evidence {
                    if !version_ok(s.version_id) {
                        push(
                            &mut errors,
                            "K2",
                            t(),
                            format!("evidence names unknown version {}", s.version_id),
                        );
                    }
                }
            }
            let own: BTreeSet<VersionId> = d.versions.iter().map(|v| v.version_id).collect();
            for p in &d.passages {
                if !own.contains(&p.version_id) {
                    push(
                        &mut errors,
                        "K2",
                        tgt("version", p.version_id.get()),
                        "a passage must belong to a version of the same segment",
                    );
                }
            }
            let passages: BTreeSet<(VersionId, u32)> =
                d.passages.iter().map(|p| (p.version_id, p.seq)).collect();
            for (space, rows) in &d.vectors {
                for r in rows {
                    let key = (r.version_id, r.seq);
                    let t = || tgt("version", r.version_id.get());
                    let passage = if own.contains(&r.version_id) {
                        passages.contains(&key)
                    } else {
                        foreign_passages.contains(&key)
                    };
                    if !passage {
                        push(
                            &mut errors,
                            "K2",
                            t(),
                            format!("vector of passage {} has no passage row", r.seq),
                        );
                    }
                    if !vector_keys.insert((space.as_str(), r.version_id, r.seq)) {
                        push(
                            &mut errors,
                            "K2",
                            t(),
                            format!(
                                "passage {} has more than one vector in space {space:?}",
                                r.seq
                            ),
                        );
                    }
                }
            }
            for e in &d.edges {
                checked += 1;
                let t = || tgt("edge", e.edge_id.get());
                if !node_ok(e.src_node) {
                    push(
                        &mut errors,
                        "K2",
                        t(),
                        format!("edge names unknown source node {}", e.src_node),
                    );
                }
                if let Some(n) = e.dst_node {
                    if !node_ok(n) {
                        push(
                            &mut errors,
                            "K2",
                            t(),
                            format!("edge names unknown target node {n}"),
                        );
                    }
                }
                if let Some(m) = e.dst_mention {
                    if !mention_ok(m) {
                        push(
                            &mut errors,
                            "K2",
                            t(),
                            format!("edge names unknown mention {m}"),
                        );
                    }
                }
                if e.dst_node.is_some() == e.dst_mention.is_some() {
                    push(
                        &mut errors,
                        "K2",
                        t(),
                        "exactly one of dst_node and dst_mention must be set",
                    );
                }
            }
            for s in &d.version_state {
                let t = || tgt("version", s.version_id.get());
                if snap.version_content(s.version_id).is_none() {
                    push(&mut errors, "K2", t(), "state row of an unknown version");
                }
                if snap.acl_set(s.acl_set_id).is_none() {
                    push(
                        &mut errors,
                        "K2",
                        t(),
                        format!("unknown ACL set {}", s.acl_set_id),
                    );
                }
            }
            for s in &d.edge_state {
                let t = || tgt("edge", s.edge_id.get());
                if snap.edge_content(s.edge_id).is_none() {
                    push(&mut errors, "K2", t(), "state row of an unknown edge");
                }
                if snap.acl_set(s.acl_set_id).is_none() {
                    push(
                        &mut errors,
                        "K2",
                        t(),
                        format!("unknown ACL set {}", s.acl_set_id),
                    );
                }
            }
            for s in &d.mention_state {
                let t = || tgt("mention", s.mention_id.get());
                if !mention_ok(s.mention_id) {
                    push(&mut errors, "K2", t(), "state row of an unknown mention");
                }
                if let Some(n) = s.node_id {
                    if !node_ok(n) {
                        push(
                            &mut errors,
                            "K2",
                            t(),
                            format!("mention resolves to unknown node {n}"),
                        );
                    }
                }
            }
            for s in &d.node_state {
                let t = || tgt_node(s.node_id);
                if !node_ok(s.node_id) {
                    push(&mut errors, "K2", t(), "redirect of an unknown node");
                }
                if let Some(n) = s.redirect_to {
                    if !node_ok(n) {
                        push(
                            &mut errors,
                            "K2",
                            t(),
                            format!("redirect to unknown node {n}"),
                        );
                    }
                }
            }
            for r in &d.reviews {
                let exists = match parse_tt(&r.target_type) {
                    Some(TargetType::Version) => {
                        VersionId::new(r.target_id).is_some_and(|v| snap.version(v).is_some())
                    }
                    Some(TargetType::Edge) => {
                        EdgeId::new(r.target_id).is_some_and(|e| snap.edge(e).is_some())
                    }
                    Some(TargetType::Mention) => {
                        MentionId::new(r.target_id).is_some_and(mention_ok)
                    }
                    Some(TargetType::Node | TargetType::NodeAttrs) | None => false,
                };
                if !exists {
                    push(
                        &mut errors,
                        "K2",
                        tgt(&r.target_type, r.target_id),
                        format!("review {} names an unknown target", r.review_id),
                    );
                }
            }
        }
        self.checked += checked;
        self.errors.extend(errors);
    }

    fn k4(&mut self) {
        let snap = self.snap;
        let mut errors = Vec::new();
        let mut checked = 0u64;
        let span = |errors: &mut Vec<ErrorDetail>,
                    owner: &dyn Fn() -> Value,
                    what: &dyn std::fmt::Display,
                    s: &Span| {
            if !version_alive(snap, s.version_id) {
                return;
            }
            if let Some(text) = self.texts.get(&s.version_id) {
                check_span(errors, owner, what, s, text);
            }
        };
        for d in self.rows() {
            for v in &d.versions {
                checked += 1;
                let t = || tgt("version", v.version_id.get());
                if let Some(text) = self.texts.get(&v.version_id) {
                    check_text(&mut errors, v, text);
                }
                for s in &v.evidence {
                    span(&mut errors, &t, &"evidence span", s);
                }
            }
            for p in &d.passages {
                let s = Span::new(p.version_id, p.byte_start, p.byte_len);
                let owner = || tgt("version", p.version_id.get());
                span(&mut errors, &owner, &format_args!("passage {}", p.seq), &s);
            }
            for e in &d.edges {
                let t = || tgt("edge", e.edge_id.get());
                if let Some(s) = &e.evidence {
                    span(&mut errors, &t, &"evidence span", s);
                }
                if let Some(s) = &e.target_span {
                    span(&mut errors, &t, &"target span", s);
                }
            }
            for m in &d.mentions {
                let owner = || tgt("mention", m.mention_id.get());
                span(&mut errors, &owner, &"mention span", &m.span);
            }
        }
        self.checked += checked;
        self.errors.extend(errors);
    }

    fn k5(&mut self) {
        let mut errors = Vec::new();
        let mut checked = 0u64;
        for d in self.rows() {
            for s in &d.version_state {
                checked += 1;
                let t = || tgt("version", s.version_id.get());
                check_interval(&mut errors, t, s.valid_from, s.valid_to);
                check_version_assertion(&mut errors, s);
            }
            for s in &d.edge_state {
                checked += 1;
                let t = || tgt("edge", s.edge_id.get());
                check_interval(&mut errors, t, s.valid_from, s.valid_to);
            }
        }
        self.checked += checked;
        self.errors.extend(errors);
    }

    fn k8(&mut self) {
        let (pack, snap) = (self.pack, self.snap);
        let mut errors = Vec::new();
        for d in self.rows() {
            for n in &d.nodes {
                check_node_kind(pack, &mut errors, n);
            }
            for v in &d.versions {
                if version_alive(snap, v.version_id) {
                    check_version_kind(pack, snap, &mut errors, v);
                }
            }
            for e in &d.edges {
                if edge_alive(snap, e.edge_id) {
                    check_edge_kind(pack, snap, &mut errors, e);
                }
            }
            for s in &d.version_state {
                let t = || tgt("version", s.version_id.get());
                check_state_vocab(pack, &mut errors, t, &s.tier, s.flags.bits());
            }
            for s in &d.edge_state {
                let t = || tgt("edge", s.edge_id.get());
                check_state_vocab(pack, &mut errors, t, &s.tier, s.flags.bits());
            }
            for r in &d.reviews {
                check_review_vocab(pack, &mut errors, r);
            }
            for space in d.vectors.keys() {
                check_vector_space(pack, &mut errors, space);
            }
        }
        for f in &pack.definition().facet {
            self.checked += 1;
            let n = facet_distinct(snap, f);
            if n > usize::try_from(f.max_values).unwrap_or(usize::MAX) {
                facet_error(&mut errors, f, n);
            }
        }
        self.errors.extend(errors);
    }

    fn k9(&mut self) {
        let snap = self.snap;
        for key in snap.version_keys() {
            self.checked += 1;
            check_version_key(self.pack, snap, &mut self.errors, &key);
        }
    }

    fn k10(&mut self) {
        let mut errors = Vec::new();
        let mut checked = 0u64;
        for d in self.rows() {
            for (space, rows) in &d.vectors {
                checked += check_vectors(self.pack, &mut errors, space, rows);
            }
        }
        self.checked += checked;
        self.errors.extend(errors);
    }

    fn k11(&mut self) {
        let snap = self.snap;
        for n in snap.nodes() {
            self.checked += 1;
            let start = n.row.node_id;
            if let Some(path) = redirect_cycle(snap, start) {
                redirect_cycle_error(&mut self.errors, start, &path);
            }
        }
    }

    fn k12(&mut self) {
        let snap = self.snap;
        for (v, e) in snap.versions() {
            let Some(r) = e.row() else { continue };
            if !version_alive(snap, v) {
                continue;
            }
            self.checked += 1;
            check_claim_evidence(self.pack, snap, &mut self.errors, r);
        }
    }

    fn k14(&mut self) {
        let mut errors = Vec::new();
        let mut checked = 0u64;
        for d in self.rows() {
            for s in &d.edge_state {
                checked += 1;
                check_edge_assertion(&mut errors, s);
            }
        }
        self.checked += checked;
        self.errors.extend(errors);
    }

    fn k15(&mut self) {
        let (pack, snap) = (self.pack, self.snap);
        let mut errors = Vec::new();
        let mut checked = 0u64;
        for d in self.rows() {
            let mut content: Option<ContentIndex> = None;
            for v in d.versions.iter().filter(|v| v.void) {
                checked += 1;
                let content = content.get_or_insert_with(|| ContentIndex::new(d));
                check_void_version(pack, snap, &mut errors, v, content);
            }
        }
        self.checked += checked;
        self.errors.extend(errors);
    }

    fn acyclic(&mut self, kinds: &BTreeSet<String>, max_depth: u32, rule: &str) {
        let (snap, adj) = (self.snap, self.adj);
        for (eid, _) in snap.edges() {
            let Some((u, v)) = acyclic_candidate(snap, kinds, eid) else {
                continue;
            };
            self.checked += 1;
            if closes_cycle(snap, adj, kinds, max_depth, eid, u, v) {
                cycle_error(&mut self.errors, rule, eid, u, v, max_depth, kinds);
            }
        }
    }

    fn pack_invariants(&mut self) {
        let (pack, snap, adj) = (self.pack, self.snap, self.adj);
        for k in implicit_acyclic_kinds(pack) {
            self.acyclic(&BTreeSet::from([k]), IMPLICIT_ACYCLIC_DEPTH, "acyclic");
        }
        let nodes: Vec<NodeId> = snap.nodes().map(|n| n.row.node_id).collect();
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
                    for (id, e) in snap.edges() {
                        let Some(r) = e.row() else { continue };
                        if r.kind != *edge_kind || !edge_open(snap, id) {
                            continue;
                        }
                        self.checked += 1;
                        check_authority(pack, snap, &mut self.errors, rule, *relation, id, r);
                    }
                }
                InvariantDef::Cardinality {
                    edge_kind,
                    direction,
                    max,
                    scope,
                } => {
                    for n in &nodes {
                        self.checked += 1;
                        check_cardinality(
                            snap,
                            adj,
                            &mut self.errors,
                            rule,
                            *n,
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
                    for (id, e) in snap.edges() {
                        let Some(r) = e.row() else { continue };
                        if r.kind != *edge_kind || !edge_verified(snap, id) {
                            continue;
                        }
                        self.checked += 1;
                        check_edge_valid_within(
                            pack,
                            snap,
                            &mut self.errors,
                            rule,
                            *endpoint,
                            id,
                            r,
                        );
                    }
                }
                InvariantDef::RequiredEdge {
                    node_kind: nk,
                    edge_kind,
                    direction,
                    min,
                } => {
                    for (v, e) in snap.versions() {
                        let Some(r) = e.row() else { continue };
                        if node_kind(snap, r.node_id).as_deref() != Some(nk.as_str())
                            || !version_verified(snap, v)
                        {
                            continue;
                        }
                        self.checked += 1;
                        check_required_edge(
                            snap,
                            adj,
                            &mut self.errors,
                            rule,
                            v,
                            r.node_id,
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
                        for (v, e) in snap.versions() {
                            let Some(r) = e.row() else { continue };
                            let Some(node) = snap.node(r.node_id) else {
                                continue;
                            };
                            if node.row.kind != *nk || !version_alive(snap, v) {
                                continue;
                            }
                            self.checked += 1;
                            check_required_version_attrs(
                                &mut self.errors,
                                rule,
                                keys,
                                nk,
                                v,
                                &r.attrs,
                                &node.row.attrs,
                            );
                        }
                    }
                    if let Some(ek) = edge_kind {
                        for (id, e) in snap.edges() {
                            let Some(r) = e.row() else { continue };
                            if r.kind != *ek || !edge_alive(snap, id) {
                                continue;
                            }
                            self.checked += 1;
                            check_required_edge_attrs(&mut self.errors, rule, keys, r);
                        }
                    }
                }
                InvariantDef::UniqueAttr {
                    node_kind: nk,
                    key,
                    within,
                } => {
                    let owners = unique_owners(snap, nk, key, *within);
                    self.checked += u64::try_from(owners.len()).unwrap_or(u64::MAX);
                    for ((_, val), ns) in owners {
                        if ns.len() > 1 {
                            self.err(
                                rule,
                                tgt_node(ns[0]),
                                format!("{nk} attribute {key}={val:?} is shared by nodes {ns:?}"),
                            );
                        }
                    }
                }
            }
        }
    }
}
