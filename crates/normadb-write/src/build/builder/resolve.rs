//! Steps 2–4 of spec 03 §6: resolve URIs, batch-local references and
//! existing IDs, assign IDs from the reservation and complete state rows
//! from the state at `base_tx`.

use std::collections::{BTreeMap, BTreeSet};

use normadb_canonical::{
    try_chunk_text, AclSetRow, EdgeRow, EdgeStateRow, ErasureRow, MentionRow, MentionStateRow,
    NodeRow, NodeStateRow, PassageRow, ReviewRow, UriAliasRow, VectorRow, VersionRow,
    VersionStateRow,
};
use normadb_pack::model::InvariantDef;
use normadb_pack::DomainPack;
use normadb_types::{
    validate_scope, validate_uri, AclSet, AclSetId, Assertion, CommitKind, Day, EdgeId, ErrorCode,
    ErrorDetail, Flags, Identity, Lifecycle, LocalSpan, MentionId, NodeId, NormaError, Permission,
    Result, SegmentId, Sha256, Span, TargetType, Tx, ValidInterval, VersionId, VersionKey, DAY_MAX,
    DAY_MIN,
};
use serde_json::json;

use super::TouchSet;
use crate::build::erasure::{erasure_closure, erasure_node};
use crate::build::ids::{AssignedIds, IdAllocator, IdReservation};
use crate::build::segment::SegmentData;
use crate::build::snapshot::target_type_name;
use crate::build::staging::{
    InputAcl, InputEdgeState, InputSpan, InputState, InputStatePatchSet, ItemRef, StagedBatch,
    TargetId,
};
use crate::build::view::SnapshotView;

/// The completed fields of a state row (version or edge). Versions ignore
/// `end_asserted_at`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct StateFields {
    valid_from: Day,
    valid_to: Day,
    asserted_at: Assertion,
    end_asserted_at: Assertion,
    lifecycle: Lifecycle,
    tier: String,
    flags: Flags,
    acl_set_id: AclSetId,
}

impl StateFields {
    fn of_version(s: &VersionStateRow) -> Self {
        Self {
            valid_from: s.valid_from,
            valid_to: s.valid_to,
            asserted_at: s.asserted_at,
            end_asserted_at: Assertion::UNKNOWN,
            lifecycle: s.lifecycle,
            tier: s.tier.clone(),
            flags: s.flags,
            acl_set_id: s.acl_set_id,
        }
    }

    fn of_edge(s: &EdgeStateRow) -> Self {
        Self {
            valid_from: s.valid_from,
            valid_to: s.valid_to,
            asserted_at: s.asserted_at,
            end_asserted_at: s.end_asserted_at,
            lifecycle: s.lifecycle,
            tier: s.tier.clone(),
            flags: s.flags,
            acl_set_id: s.acl_set_id,
        }
    }
}

/// The raw input fields of a new state, shared by versions and edges.
#[derive(Copy, Clone)]
struct NewStateInput<'s> {
    valid_from: Option<&'s str>,
    valid_to: Option<&'s str>,
    asserted_at: Assertion,
    end_asserted_at: Assertion,
    lifecycle: Lifecycle,
    tier: &'s str,
    flags: &'s [String],
    acl: &'s InputAcl,
}

impl<'s> From<&'s InputState> for NewStateInput<'s> {
    fn from(st: &'s InputState) -> Self {
        NewStateInput {
            valid_from: st.valid_from.as_deref(),
            valid_to: st.valid_to.as_deref(),
            asserted_at: st.asserted_at,
            end_asserted_at: Assertion::UNKNOWN,
            lifecycle: st.lifecycle,
            tier: &st.tier,
            flags: &st.flags,
            acl: &st.acl,
        }
    }
}

impl<'s> From<&'s InputEdgeState> for NewStateInput<'s> {
    fn from(st: &'s InputEdgeState) -> Self {
        NewStateInput {
            valid_from: st.valid_from.as_deref(),
            valid_to: st.valid_to.as_deref(),
            asserted_at: st.asserted_at,
            end_asserted_at: st.end_asserted_at,
            lifecycle: st.lifecycle,
            tier: &st.tier,
            flags: &st.flags,
            acl: &st.acl,
        }
    }
}

/// The resolved, ID-assigned content of a batch, before sorting and
/// sidecars.
#[derive(Clone, Debug, PartialEq)]
pub struct BatchPlan {
    /// The segment ID drawn from the reservation.
    pub segment_id: SegmentId,
    /// Every canonical row of the delta segment, in batch order.
    pub data: SegmentData,
    /// The touch set.
    pub touch_set: TouchSet,
    /// Assigned IDs.
    pub assigned: AssignedIds,
    /// Implied commit kind.
    pub kind: CommitKind,
    /// State rows written for state changes, resolutions and redirects.
    pub state_change_count: u64,
    /// Immediate erasures.
    pub immediate_erasures: Vec<(TargetType, u64)>,
    /// `expect_tx` preconditions.
    pub expect_txs: Vec<(TargetType, u64, Tx)>,
}

/// Edge kinds named by any pack invariant, or declared acyclic.
#[must_use]
pub fn invariant_edge_kinds(pack: &DomainPack) -> BTreeSet<String> {
    let def = pack.definition();
    let mut out: BTreeSet<String> = def
        .edge_kind
        .iter()
        .filter(|k| k.acyclic)
        .map(|k| k.name.clone())
        .collect();
    for inv in &def.invariant {
        match inv {
            InvariantDef::Acyclic { edge_kinds, .. } => out.extend(edge_kinds.iter().cloned()),
            InvariantDef::AuthorityOrder { edge_kind, .. }
            | InvariantDef::Cardinality { edge_kind, .. }
            | InvariantDef::EdgeValidWithin { edge_kind, .. }
            | InvariantDef::RequiredEdge { edge_kind, .. } => {
                out.insert(edge_kind.clone());
            }
            InvariantDef::RequiredAttr { edge_kind, .. } => out.extend(edge_kind.iter().cloned()),
            InvariantDef::UniqueAttr { .. } => {}
        }
    }
    out
}

struct Planner<'a> {
    pack: &'a DomainPack,
    snap: &'a dyn SnapshotView,
    batch: &'a StagedBatch,
    principal: &'a Identity,
    tx: Tx,
    batch_id: String,
    ids: IdAllocator,
    errors: Vec<ErrorDetail>,
    data: SegmentData,
    touch: TouchSet,
    assigned: AssignedIds,
    invariant_kinds: BTreeSet<String>,
    /// URIs created by the batch (canonical and alias).
    new_uris: BTreeMap<String, NodeId>,
    new_acls: BTreeMap<AclSet, AclSetId>,
    version_refs: BTreeMap<String, VersionId>,
    version_ids: Vec<Option<VersionId>>,
    version_texts: BTreeMap<VersionId, &'a str>,
    edge_refs: BTreeMap<String, EdgeId>,
    edge_ids: Vec<Option<EdgeId>>,
    mention_refs: BTreeMap<String, MentionId>,
    mention_ids: Vec<Option<MentionId>>,
    batch_mentions: BTreeSet<MentionId>,
}

fn err_at(table: &str, row: usize, msg: impl Into<String>) -> ErrorDetail {
    ErrorDetail::new(msg).with_target(json!({"table": table, "row": row}))
}

impl<'a> Planner<'a> {
    fn fail(&mut self, table: &str, row: usize, msg: impl Into<String>) {
        self.errors.push(err_at(table, row, msg));
    }

    /// Records an error result and returns its value.
    fn check<T>(&mut self, table: &str, row: usize, r: Result<T>) -> Option<T> {
        match r {
            Ok(v) => Some(v),
            Err(e) => {
                self.fail(table, row, e.message().to_owned());
                None
            }
        }
    }

    fn resolve_uri(&self, uri: &str) -> Option<NodeId> {
        self.new_uris
            .get(uri)
            .copied()
            .or_else(|| self.snap.resolve_uri(uri))
    }

    fn acl(&mut self, acl: &InputAcl) -> Result<AclSetId> {
        let set = AclSet::new(acl.allow.clone(), acl.deny.clone())?;
        if let Some(id) = self
            .snap
            .acl_set_id(&set)
            .or_else(|| self.new_acls.get(&set).copied())
        {
            return Ok(id);
        }
        let id = self.ids.acl_set()?;
        self.data.acl_sets.push(AclSetRow {
            acl_set_id: id,
            allow: set.allow().to_vec(),
            deny: set.deny().to_vec(),
            created_tx: self.tx,
        });
        self.new_acls.insert(set, id);
        Ok(id)
    }

    fn tier(&self, tier: &str) -> Result<()> {
        if self.pack.tier_by_name(tier).is_some() {
            Ok(())
        } else {
            Err(NormaError::invalid_request(format!(
                "tier {tier:?} is not declared by the pack"
            )))
        }
    }

    fn flag_mask(&self, names: &[String]) -> Result<u32> {
        let mut mask = 0u32;
        for n in names {
            mask |= self.pack.flag_mask(n).ok_or_else(|| {
                NormaError::invalid_request(format!("flag {n:?} is not declared by the pack"))
            })?;
        }
        Ok(mask)
    }

    fn day(s: Option<&str>, sentinel: Day) -> Result<Day> {
        s.map_or(Ok(sentinel), Day::parse_iso)
    }

    /// The fields of a new state row. Assertion days are taken as given
    /// (unknown by default); K8 and K14 are the committer's.
    fn new_state(&mut self, st: NewStateInput<'_>) -> Result<StateFields> {
        let vf = Self::day(st.valid_from, DAY_MIN)?;
        let vt = Self::day(st.valid_to, DAY_MAX)?;
        ValidInterval::new(vf, vt)?;
        self.tier(st.tier)?;
        let flags = Flags(self.flag_mask(st.flags)?);
        let acl = self.acl(st.acl)?;
        Ok(StateFields {
            valid_from: vf,
            valid_to: vt,
            asserted_at: st.asserted_at,
            end_asserted_at: st.end_asserted_at,
            lifecycle: st.lifecycle,
            tier: st.tier.to_owned(),
            flags,
            acl_set_id: acl,
        })
    }

    /// Applies a state change to the fields of a state row. Absent fields
    /// keep their value; `asserted_at: null` clears to unknown.
    fn apply_set(&mut self, set: &InputStatePatchSet, cur: StateFields) -> Result<StateFields> {
        let mut f = cur;
        if let Some(v) = &set.valid_from {
            f.valid_from = Self::day(v.as_deref(), DAY_MIN)?;
        }
        if let Some(v) = &set.valid_to {
            f.valid_to = Self::day(v.as_deref(), DAY_MAX)?;
        }
        ValidInterval::new(f.valid_from, f.valid_to)?;
        if let Some(a) = set.asserted_at {
            f.asserted_at = a;
        }
        if let Some(a) = set.end_asserted_at {
            f.end_asserted_at = a;
        }
        if let Some(l) = set.lifecycle {
            f.lifecycle = l;
        }
        if let Some(t) = &set.tier {
            self.tier(t)?;
            f.tier.clone_from(t);
        }
        if let Some(a) = &set.acl {
            f.acl_set_id = self.acl(a)?;
        }
        let on = self.flag_mask(&set.flags_set)?;
        let off = self.flag_mask(&set.flags_clear)?;
        if on & off != 0 {
            return Err(NormaError::invalid_request(
                "a flag is both set and cleared in one state change",
            ));
        }
        f.flags = f.flags.with(on).without(off);
        Ok(f)
    }

    fn version_ref(&self, r: &ItemRef) -> Result<VersionId> {
        match r {
            ItemRef::Ref(name) => self.version_refs.get(name).copied().ok_or_else(|| {
                NormaError::invalid_request(format!("unknown version ref {name:?}"))
            }),
            ItemRef::Id(id) => {
                let vid =
                    VersionId::new(*id).filter(|v| self.snap.exists(TargetType::Version, v.get()));
                vid.ok_or_else(|| NormaError::invalid_request(format!("unknown version id {id}")))
            }
        }
    }

    fn mention_ref(&self, r: &ItemRef) -> Result<MentionId> {
        match r {
            ItemRef::Ref(name) => self.mention_refs.get(name).copied().ok_or_else(|| {
                NormaError::invalid_request(format!("unknown mention ref {name:?}"))
            }),
            ItemRef::Id(id) => MentionId::new(*id)
                .filter(|m| self.snap.exists(TargetType::Mention, m.get()))
                .ok_or_else(|| NormaError::invalid_request(format!("unknown mention id {id}"))),
        }
    }

    fn span(&self, s: &InputSpan) -> Result<Span> {
        self.span_of(&s.version, s.byte_start, s.byte_len)
    }

    /// A span of `version`, checked against its text when the version is
    /// in the batch.
    fn span_of(&self, version: &ItemRef, byte_start: u32, byte_len: u32) -> Result<Span> {
        let vid = self.version_ref(version)?;
        if let Some(text) = self.version_texts.get(&vid) {
            LocalSpan::new(byte_start, byte_len).validate_against_text(text)?;
        }
        Ok(Span::new(vid, byte_start, byte_len))
    }

    fn require_node(&self, uri: &str) -> Result<NodeId> {
        self.resolve_uri(uri)
            .ok_or_else(|| NormaError::invalid_request(format!("unknown node URI {uri:?}")))
    }

    fn nodes(&mut self) {
        let batch = self.batch;
        for (i, n) in batch.nodes.iter().enumerate() {
            let t = "nodes";
            if self.check(t, i, validate_uri(&n.uri)).is_none()
                || self.check(t, i, validate_scope(&n.scope)).is_none()
            {
                continue;
            }
            if self.pack.node_kind_by_name(&n.kind).is_none() {
                self.fail(
                    t,
                    i,
                    format!("node kind {:?} is not declared by the pack", n.kind),
                );
                continue;
            }
            let node_id = match self.resolve_uri(&n.uri) {
                Some(existing) => {
                    let row = match self.snap.node_content(existing) {
                        Some(e) => Some(e),
                        None => self
                            .data
                            .nodes
                            .iter()
                            .find(|r| r.node_id == existing)
                            .map(std::borrow::Cow::Borrowed),
                    };
                    let Some(row) = row else {
                        continue;
                    };
                    if row.kind != n.kind || row.scope != n.scope {
                        let msg = format!(
                            "node {:?} exists with kind {:?} and scope {:?}",
                            n.uri, row.kind, row.scope
                        );
                        self.fail(t, i, msg);
                        continue;
                    }
                    existing
                }
                None => {
                    let r = self.ids.node();
                    let Some(id) = self.check(t, i, r) else {
                        continue;
                    };
                    self.data.nodes.push(NodeRow {
                        node_id: id,
                        uri: n.uri.clone(),
                        kind: n.kind.clone(),
                        scope: n.scope.clone(),
                        attrs: n.attrs.clone(),
                        created_tx: self.tx,
                    });
                    self.new_uris.insert(n.uri.clone(), id);
                    self.touch.created_uris.insert(n.uri.clone());
                    self.assigned.nodes.insert(n.uri.clone(), id);
                    id
                }
            };
            for a in &n.aliases {
                if self.check(t, i, validate_uri(a)).is_none() {
                    continue;
                }
                match self.resolve_uri(a) {
                    Some(other) if other == node_id => {}
                    Some(other) => {
                        self.fail(t, i, format!("alias {a:?} already names node {other}"));
                    }
                    None => {
                        self.data.uri_aliases.push(UriAliasRow {
                            uri: a.clone(),
                            node_id,
                            created_tx: self.tx,
                        });
                        self.new_uris.insert(a.clone(), node_id);
                        self.touch.created_uris.insert(a.clone());
                    }
                }
            }
        }
    }

    /// Assigns version, edge and mention IDs in row order, so references
    /// may point forward within the batch.
    fn preassign(&mut self) {
        let batch = self.batch;
        for (i, v) in batch.versions.iter().enumerate() {
            let r = self.ids.version();
            let id = self.check("versions", i, r);
            if let (Some(id), Some(r)) = (id, &v.ref_) {
                if self.version_refs.insert(r.clone(), id).is_some() {
                    self.fail("versions", i, format!("duplicate version ref {r:?}"));
                }
                self.assigned.versions.insert(r.clone(), id);
            }
            if let Some(id) = id {
                self.version_texts.insert(id, v.text.as_str());
            }
            self.version_ids.push(id);
        }
        for (i, e) in batch.edges.iter().enumerate() {
            let r = self.ids.edge();
            let id = self.check("edges", i, r);
            if let (Some(id), Some(r)) = (id, &e.ref_) {
                if self.edge_refs.insert(r.clone(), id).is_some() {
                    self.fail("edges", i, format!("duplicate edge ref {r:?}"));
                }
                self.assigned.edges.insert(r.clone(), id);
            }
            self.edge_ids.push(id);
        }
        for (i, m) in batch.mentions.iter().enumerate() {
            let r = self.ids.mention();
            let id = self.check("mentions", i, r);
            if let (Some(id), Some(r)) = (id, &m.ref_) {
                if self.mention_refs.insert(r.clone(), id).is_some() {
                    self.fail("mentions", i, format!("duplicate mention ref {r:?}"));
                }
                self.assigned.mentions.insert(r.clone(), id);
            }
            if let Some(id) = id {
                self.batch_mentions.insert(id);
            }
            self.mention_ids.push(id);
        }
    }

    fn versions(&mut self) {
        let batch = self.batch;
        for (i, v) in batch.versions.iter().enumerate() {
            let t = "versions";
            let Some(version_id) = self.version_ids.get(i).copied().flatten() else {
                continue;
            };
            let Some(node_id) = self.check(t, i, self.require_node(&v.node)) else {
                continue;
            };
            let r = self.new_state((&v.state).into());
            let Some(state) = self.check(t, i, r) else {
                continue;
            };
            let evidence: Option<Vec<Span>> = v
                .evidence
                .iter()
                .map(|s| self.span(s))
                .collect::<Result<Vec<_>>>()
                .map_err(|e| self.fail(t, i, e.message().to_owned()))
                .ok();
            let Some(evidence) = evidence else { continue };
            let blocks = try_chunk_text(version_id, &v.text).map_err(NormaError::from);
            let Some(blocks) = self.check(t, i, blocks) else {
                continue;
            };
            let text_len = u32::try_from(v.text.len()).unwrap_or(u32::MAX);
            self.data.versions.push(VersionRow {
                version_id,
                node_id,
                variant: v.variant.clone(),
                title: v.title.clone(),
                text_len,
                text_sha256: Sha256::digest(v.text.as_bytes()),
                attrs: v.attrs.clone(),
                evidence,
                source: v.source.clone(),
                void: v.void,
                created_tx: self.tx,
                created_by: Some(self.principal.principal.clone()),
            });
            self.data.text_blocks.extend(blocks);
            self.data.version_state.push(VersionStateRow {
                version_id,
                tx: self.tx,
                valid_from: state.valid_from,
                valid_to: state.valid_to,
                asserted_at: state.asserted_at,
                lifecycle: state.lifecycle,
                tier: state.tier,
                flags: state.flags,
                acl_set_id: state.acl_set_id,
                correction: None,
                batch_id: self.batch_id.clone(),
                state_note: None,
            });
            self.touch
                .version_keys
                .insert(VersionKey::new(node_id, v.variant.clone()));
        }
    }

    fn passages(&mut self) {
        let batch = self.batch;
        let mut seen = BTreeSet::new();
        for (i, p) in batch.passages.iter().enumerate() {
            let t = "passages";
            let Some(vid) = self.check(t, i, self.version_ref(&p.version)) else {
                continue;
            };
            let Some(text) = self.version_texts.get(&vid).copied() else {
                self.fail(t, i, "a passage must belong to a version of the same batch");
                continue;
            };
            let span = LocalSpan::new(p.byte_start, p.byte_len).validate_against_text(text);
            if self.check(t, i, span).is_none() {
                continue;
            }
            if !seen.insert((vid, p.seq)) {
                self.fail(
                    t,
                    i,
                    format!("duplicate passage seq {} of version {vid}", p.seq),
                );
                continue;
            }
            let mut ok = true;
            for (space, vector) in &p.vectors {
                let Some(def) = self.pack.vector_space_by_name(space) else {
                    self.fail(
                        t,
                        i,
                        format!("vector space {space:?} is not declared by the pack"),
                    );
                    ok = false;
                    continue;
                };
                let dim = usize::try_from(def.dim).unwrap_or(usize::MAX);
                let cosine = def.metric == normadb_pack::model::VectorMetric::Cosine;
                let valid = normadb_arith::vector::validate_vector(vector, dim, cosine);
                if self.check(t, i, valid).is_none() {
                    ok = false;
                }
            }
            if !ok {
                continue;
            }
            self.data.passages.push(PassageRow {
                version_id: vid,
                seq: p.seq,
                byte_start: p.byte_start,
                byte_len: p.byte_len,
            });
            for (space, vector) in &p.vectors {
                self.data
                    .vectors
                    .entry(space.clone())
                    .or_default()
                    .push(VectorRow {
                        version_id: vid,
                        seq: p.seq,
                        vector: vector.clone(),
                    });
            }
        }
    }

    fn vectors(&mut self) {
        let batch = self.batch;
        let mut seen = BTreeSet::new();
        for (i, v) in batch.vectors.iter().enumerate() {
            let t = "vectors";
            let Some(vid) = VersionId::new(v.version) else {
                self.fail(t, i, "version ID 0 does not exist");
                continue;
            };
            if self.version_texts.contains_key(&vid) {
                self.fail(
                    t,
                    i,
                    format!(
                        "version {vid} is created by this batch; give its vectors with its passages"
                    ),
                );
                continue;
            }
            let Some(row) = self.snap.version_content(vid) else {
                self.fail(t, i, format!("version {vid} does not exist"));
                continue;
            };
            if row.void {
                self.fail(t, i, format!("version {vid} is void and has no passages"));
                continue;
            }
            if self.snap.is_erased(TargetType::Version, vid.get())
                || self.snap.version_withdrawn(vid)
            {
                self.fail(t, i, format!("version {vid} is erased or withdrawn"));
                continue;
            }
            let Some(def) = self.pack.vector_space_by_name(&v.space) else {
                self.fail(
                    t,
                    i,
                    format!("vector space {:?} is not declared by the pack", v.space),
                );
                continue;
            };
            let dim = usize::try_from(def.dim).unwrap_or(usize::MAX);
            let cosine = def.metric == normadb_pack::model::VectorMetric::Cosine;
            let valid = normadb_arith::vector::validate_vector(&v.vector, dim, cosine);
            if self.check(t, i, valid).is_none() {
                continue;
            }
            if !seen.insert((v.space.as_str(), vid, v.seq)) {
                self.fail(
                    t,
                    i,
                    format!(
                        "duplicate vector in space {:?} for passage {} of version {vid}",
                        v.space, v.seq
                    ),
                );
                continue;
            }
            self.data
                .vectors
                .entry(v.space.clone())
                .or_default()
                .push(VectorRow {
                    version_id: vid,
                    seq: v.seq,
                    vector: v.vector.clone(),
                });
        }
    }

    fn edges(&mut self) {
        let batch = self.batch;
        for (i, e) in batch.edges.iter().enumerate() {
            let t = "edges";
            let Some(edge_id) = self.edge_ids.get(i).copied().flatten() else {
                continue;
            };
            if self.pack.edge_kind_by_name(&e.kind).is_none() {
                self.fail(
                    t,
                    i,
                    format!("edge kind {:?} is not declared by the pack", e.kind),
                );
                continue;
            }
            let Some(src) = self.check(t, i, self.require_node(&e.src)) else {
                continue;
            };
            let (dst_node, dst_mention) = match (&e.dst, &e.dst_mention) {
                (Some(uri), None) => match self.check(t, i, self.require_node(uri)) {
                    Some(n) => (Some(n), None),
                    None => continue,
                },
                (None, Some(r)) => match self.check(t, i, self.mention_ref(r)) {
                    Some(m) => (None, Some(m)),
                    None => continue,
                },
                _ => {
                    self.fail(t, i, "exactly one of dst and dst_mention must be given");
                    continue;
                }
            };
            let evidence = match &e.evidence {
                Some(s) => match self.check(t, i, self.span(s)) {
                    Some(sp) => Some(sp),
                    None => continue,
                },
                None => None,
            };
            let target_span = match &e.target_span {
                Some(s) => match self.check(t, i, self.span(s)) {
                    Some(sp) => Some(sp),
                    None => continue,
                },
                None => None,
            };
            let r = self.new_state((&e.state).into());
            let Some(state) = self.check(t, i, r) else {
                continue;
            };
            self.data.edges.push(EdgeRow {
                edge_id,
                kind: e.kind.clone(),
                src_node: src,
                dst_node,
                dst_mention,
                severity: e.severity,
                evidence,
                target_span,
                attrs: e.attrs.clone(),
                source: e.source.clone(),
                created_tx: self.tx,
                created_by: Some(self.principal.principal.clone()),
            });
            self.data.edge_state.push(EdgeStateRow {
                edge_id,
                tx: self.tx,
                valid_from: state.valid_from,
                valid_to: state.valid_to,
                asserted_at: state.asserted_at,
                end_asserted_at: state.end_asserted_at,
                lifecycle: state.lifecycle,
                tier: state.tier,
                flags: state.flags,
                acl_set_id: state.acl_set_id,
                correction: None,
                batch_id: self.batch_id.clone(),
                state_note: None,
            });
            if let Some(m) = dst_mention {
                if !self.batch_mentions.contains(&m) {
                    self.touch.referenced_mentions.insert(m);
                }
            }
            if self.invariant_kinds.contains(&e.kind) {
                self.touch.edge_endpoints.insert(src);
                let far =
                    dst_node.or_else(|| dst_mention.and_then(|m| self.snap.mention_target(m)));
                self.touch.edge_endpoints.extend(far);
            }
        }
    }

    fn mentions(&mut self) {
        let batch = self.batch;
        for (i, m) in batch.mentions.iter().enumerate() {
            let t = "mentions";
            let Some(mention_id) = self.mention_ids.get(i).copied().flatten() else {
                continue;
            };
            let span = self.span_of(&m.version, m.byte_start, m.byte_len);
            let Some(span) = self.check(t, i, span) else {
                continue;
            };
            let (node_id, confidence, lifecycle) = match &m.resolution {
                None => (None, 0, Lifecycle::Proposed),
                Some(r) => {
                    let node = match &r.node {
                        Some(uri) => match self.check(t, i, self.require_node(uri)) {
                            Some(n) => Some(n),
                            None => continue,
                        },
                        None => None,
                    };
                    if r.confidence > 10_000 {
                        self.fail(t, i, "confidence exceeds 10,000 basis points");
                        continue;
                    }
                    (node, r.confidence, r.lifecycle)
                }
            };
            self.data.mentions.push(MentionRow {
                mention_id,
                span,
                surface: m.surface.clone(),
                expected_kind: m.expected_kind.clone(),
                source: m.source.clone(),
                created_tx: self.tx,
                created_by: Some(self.principal.principal.clone()),
            });
            self.data.mention_state.push(MentionStateRow {
                mention_id,
                tx: self.tx,
                node_id,
                lifecycle,
                confidence,
                batch_id: self.batch_id.clone(),
            });
        }
    }

    fn check_expect(&self, target: TargetId, expect: Option<u64>) -> Result<Option<Tx>> {
        let Some(e) = expect else { return Ok(None) };
        let expect_tx = Tx::try_new(e)?;
        let current = self.snap.state_tx(target.target_type, target.id);
        if current != Some(expect_tx) {
            let name = target_type_name(target.target_type);
            let msg = format!(
                "{name} {} has state tx {}, expected {expect_tx}",
                target.id,
                current.map_or_else(|| "none".to_owned(), |t| t.to_string())
            );
            let detail = ErrorDetail::rule("expect_tx", msg.clone())
                .with_target(json!({"type": name, "id": target.id}));
            return Err(NormaError::with_details(
                ErrorCode::Conflict,
                msg,
                vec![detail],
            ));
        }
        Ok(Some(expect_tx))
    }

    fn state_changes(&mut self, expect_txs: &mut Vec<(TargetType, u64, Tx)>) -> Result<u64> {
        let batch = self.batch;
        let mut versions: BTreeMap<VersionId, VersionStateRow> = BTreeMap::new();
        let mut edges: BTreeMap<EdgeId, EdgeStateRow> = BTreeMap::new();
        for (i, sc) in batch.state_changes.iter().enumerate() {
            let t = "state_changes";
            if let Some(e) = self.check_expect(sc.target, sc.expect_tx)? {
                expect_txs.push((sc.target.target_type, sc.target.id, e));
            }
            match sc.target.target_type {
                TargetType::Version => {
                    let Some(id) = VersionId::new(sc.target.id) else {
                        self.fail(t, i, "version id 0");
                        continue;
                    };
                    let (cur, prev_note, prev_state_note) = match versions.get(&id) {
                        Some(s) => (
                            StateFields::of_version(s),
                            s.correction.clone(),
                            s.state_note.clone(),
                        ),
                        None => match self.snap.version_state(id) {
                            Some(s) => (StateFields::of_version(&s), None, None),
                            None => {
                                self.fail(t, i, format!("unknown version {id}"));
                                continue;
                            }
                        },
                    };
                    if sc.set.end_asserted_at.is_some() {
                        self.fail(t, i, "end_asserted_at applies to edges only");
                        continue;
                    }
                    let applied = self.apply_set(&sc.set, cur);
                    let Some(f) = self.check(t, i, applied) else {
                        continue;
                    };
                    versions.insert(
                        id,
                        VersionStateRow {
                            version_id: id,
                            tx: self.tx,
                            valid_from: f.valid_from,
                            valid_to: f.valid_to,
                            asserted_at: f.asserted_at,
                            lifecycle: f.lifecycle,
                            tier: f.tier,
                            flags: f.flags,
                            acl_set_id: f.acl_set_id,
                            correction: sc.correction.clone().or(prev_note),
                            batch_id: self.batch_id.clone(),
                            state_note: sc.state_note.clone().or(prev_state_note),
                        },
                    );
                    self.touch.changed_versions.insert(id);
                    if let Some(row) = self.snap.version_content(id) {
                        self.touch
                            .version_keys
                            .insert(VersionKey::new(row.node_id, row.variant.clone()));
                    }
                }
                TargetType::Edge => {
                    let Some(id) = EdgeId::new(sc.target.id) else {
                        self.fail(t, i, "edge id 0");
                        continue;
                    };
                    let (cur, prev_note, prev_state_note) = match edges.get(&id) {
                        Some(s) => (
                            StateFields::of_edge(s),
                            s.correction.clone(),
                            s.state_note.clone(),
                        ),
                        None => match self.snap.edge_state(id) {
                            Some(s) => (StateFields::of_edge(&s), None, None),
                            None => {
                                self.fail(t, i, format!("unknown edge {id}"));
                                continue;
                            }
                        },
                    };
                    let applied = self.apply_set(&sc.set, cur);
                    let Some(f) = self.check(t, i, applied) else {
                        continue;
                    };
                    edges.insert(
                        id,
                        EdgeStateRow {
                            edge_id: id,
                            tx: self.tx,
                            valid_from: f.valid_from,
                            valid_to: f.valid_to,
                            asserted_at: f.asserted_at,
                            end_asserted_at: f.end_asserted_at,
                            lifecycle: f.lifecycle,
                            tier: f.tier,
                            flags: f.flags,
                            acl_set_id: f.acl_set_id,
                            correction: sc.correction.clone().or(prev_note),
                            batch_id: self.batch_id.clone(),
                            state_note: sc.state_note.clone().or(prev_state_note),
                        },
                    );
                    self.touch.changed_edges.insert(id);
                    if let Some(row) = self.snap.edge_content(id) {
                        if self.invariant_kinds.contains(&row.kind) {
                            self.touch.edge_endpoints.insert(row.src_node);
                            let far = row.dst_node.or_else(|| {
                                row.dst_mention.and_then(|m| self.snap.mention_target(m))
                            });
                            self.touch.edge_endpoints.extend(far);
                        }
                    }
                }
                TargetType::Mention => {
                    self.fail(t, i, "mention state changes are written as resolutions");
                }
                TargetType::Node | TargetType::NodeAttrs => {
                    self.fail(
                        t,
                        i,
                        format!("{} targets carry no state", sc.target.target_type),
                    );
                }
            }
        }
        let n = versions.len() + edges.len();
        self.data.version_state.extend(versions.into_values());
        self.data.edge_state.extend(edges.into_values());
        Ok(u64::try_from(n).unwrap_or(u64::MAX))
    }

    fn resolutions(&mut self) -> u64 {
        let batch = self.batch;
        let mut rows: BTreeMap<MentionId, MentionStateRow> = BTreeMap::new();
        for (i, r) in batch.resolutions.iter().enumerate() {
            let t = "resolutions";
            let Some(id) = MentionId::new(r.mention)
                .filter(|m| self.snap.exists(TargetType::Mention, m.get()))
            else {
                self.fail(t, i, format!("unknown mention {}", r.mention));
                continue;
            };
            let node = match &r.node {
                Some(uri) => match self.check(t, i, self.require_node(uri)) {
                    Some(n) => Some(n),
                    None => continue,
                },
                None => None,
            };
            let (cur_conf, cur_lc) = match rows.get(&id) {
                Some(c) => (c.confidence, c.lifecycle),
                None => self
                    .snap
                    .mention_state(id)
                    .map_or((0, Lifecycle::Proposed), |c| (c.confidence, c.lifecycle)),
            };
            let confidence = r.confidence.unwrap_or(cur_conf);
            if confidence > 10_000 {
                self.fail(t, i, "confidence exceeds 10,000 basis points");
                continue;
            }
            rows.insert(
                id,
                MentionStateRow {
                    mention_id: id,
                    tx: self.tx,
                    node_id: node,
                    lifecycle: r.lifecycle.unwrap_or(cur_lc),
                    confidence,
                    batch_id: self.batch_id.clone(),
                },
            );
            self.touch.changed_mentions.insert(id);
        }
        let n = rows.len();
        self.data.mention_state.extend(rows.into_values());
        u64::try_from(n).unwrap_or(u64::MAX)
    }

    fn redirects(&mut self) -> u64 {
        let batch = self.batch;
        let mut rows: BTreeMap<NodeId, NodeStateRow> = BTreeMap::new();
        for (i, r) in batch.redirects.iter().enumerate() {
            let t = "redirects";
            let Some(node) = self.check(t, i, self.require_node(&r.node)) else {
                continue;
            };
            let to = match &r.to {
                Some(uri) => match self.check(t, i, self.require_node(uri)) {
                    Some(n) => Some(n),
                    None => continue,
                },
                None => None,
            };
            if to == Some(node) {
                self.fail(t, i, "a node cannot redirect to itself");
                continue;
            }
            rows.insert(
                node,
                NodeStateRow {
                    node_id: node,
                    tx: self.tx,
                    redirect_to: to,
                    batch_id: self.batch_id.clone(),
                },
            );
            self.touch.changed_nodes.insert(node);
        }
        let n = rows.len();
        self.data.node_state.extend(rows.into_values());
        u64::try_from(n).unwrap_or(u64::MAX)
    }
    fn target_id(&self, t: TargetType, item: &ItemRef) -> Result<u64> {
        match item {
            ItemRef::Ref(name) => {
                let id = match t {
                    TargetType::Version => self.version_refs.get(name).map(|v| v.get()),
                    TargetType::Edge => self.edge_refs.get(name).map(|v| v.get()),
                    TargetType::Mention => self.mention_refs.get(name).map(|v| v.get()),
                    TargetType::Node | TargetType::NodeAttrs => None,
                };
                id.ok_or_else(|| {
                    NormaError::invalid_request(format!(
                        "unknown {} ref {name:?}",
                        target_type_name(t)
                    ))
                })
            }
            ItemRef::Id(id) => {
                if self.snap.exists(t, *id) {
                    Ok(*id)
                } else {
                    Err(NormaError::invalid_request(format!(
                        "unknown {} id {id}",
                        target_type_name(t)
                    )))
                }
            }
        }
    }
    fn reviews(&mut self) {
        let batch = self.batch;
        for (i, r) in batch.reviews.iter().enumerate() {
            let t = "reviews";
            let tt = r.target.target_type;
            if !tt.is_item() {
                self.fail(t, i, format!("{tt} targets cannot be reviewed"));
                continue;
            }
            let Some(target_id) = self.check(t, i, self.target_id(tt, &r.target.item)) else {
                continue;
            };
            if let Some(tier) = &r.tier {
                if self.check(t, i, self.tier(tier)).is_none() {
                    continue;
                }
            }
            let next = self.ids.review();
            let Some(review_id) = self.check(t, i, next) else {
                continue;
            };
            self.data.reviews.push(ReviewRow {
                review_id,
                target_type: target_type_name(tt).to_owned(),
                target_id,
                principal: self.principal.principal.clone(),
                principal_class: self.principal.principal_class.clone(),
                verdict: match r.verdict {
                    normadb_types::Verdict::Approve => "approve",
                    normadb_types::Verdict::Reject => "reject",
                }
                .to_owned(),
                tier: r.tier.clone(),
                note: r.note.clone(),
                tx: self.tx,
            });
        }
    }
    fn erasures(&mut self, immediate: &mut Vec<(TargetType, u64)>) {
        let batch = self.batch;
        let mut seen = BTreeSet::new();
        let mut cascades: Vec<(u64, usize)> = Vec::new();
        for (i, e) in batch.erasures.iter().enumerate() {
            let t = "erasures";
            let tt = e.target.target_type;
            if !self.snap.exists(tt, e.target.id) {
                self.fail(
                    t,
                    i,
                    format!("unknown {} {}", target_type_name(tt), e.target.id),
                );
                continue;
            }
            if !seen.insert((tt, e.target.id)) || self.snap.is_erased(tt, e.target.id) {
                continue;
            }
            self.push_erasure(tt, e.target.id, &e.reason, e.immediate, immediate);
            if tt == TargetType::Node {
                cascades.push((e.target.id, i));
            }
        }
        for (node, i) in cascades {
            let Some(e) = batch.erasures.get(i) else {
                continue;
            };
            let one = BTreeSet::from([(TargetType::Node, node)]);
            for (tt, id) in erasure_closure(self.snap, &one, false) {
                if seen.insert((tt, id)) {
                    self.push_erasure(tt, id, &e.reason, e.immediate, immediate);
                }
            }
        }
    }
    fn push_erasure(
        &mut self,
        tt: TargetType,
        id: u64,
        reason: &str,
        is_immediate: bool,
        immediate: &mut Vec<(TargetType, u64)>,
    ) {
        self.data.erasures.push(ErasureRow {
            target_type: target_type_name(tt).to_owned(),
            target_id: id,
            tx: self.tx,
            reason: reason.to_owned(),
            principal: self.principal.principal.clone(),
        });
        if is_immediate {
            immediate.push((tt, id));
        }
        match tt {
            TargetType::Version => {
                self.touch.changed_versions.extend(VersionId::new(id));
            }
            TargetType::Edge => {
                self.touch.changed_edges.extend(EdgeId::new(id));
            }
            TargetType::Mention => {
                self.touch.changed_mentions.extend(MentionId::new(id));
            }
            TargetType::Node | TargetType::NodeAttrs => {
                self.touch.changed_nodes.extend(erasure_node(id));
            }
        }
    }
}
fn check_permissions(batch: &StagedBatch, principal: &Identity) -> Result<()> {
    if !batch.erasures.is_empty() && !principal.has_permission(Permission::Erase) {
        return Err(NormaError::new(
            ErrorCode::Forbidden,
            "erasure requests require the erase permission",
        ));
    }
    if batch.meta.import && !principal.has_permission(Permission::Admin) {
        return Err(NormaError::new(
            ErrorCode::Forbidden,
            "import batches require the admin permission",
        ));
    }
    if !principal.has_permission(Permission::Review) {
        let non_proposed = batch
            .versions
            .iter()
            .map(|v| v.state.lifecycle)
            .chain(batch.edges.iter().map(|e| e.state.lifecycle))
            .any(|l| l != Lifecycle::Proposed && !(batch.meta.import && l == Lifecycle::Rejected));
        if non_proposed {
            return Err(NormaError::new(
                ErrorCode::Forbidden,
                "a writer without the review permission may only create proposed items",
            ));
        }
    }
    Ok(())
}
/// Steps 2–4 of spec 03 §6: resolves, assigns IDs and completes state rows.
///
/// The result is a pure function of the arguments. Every input error found
/// is reported at once as `invalid_request` with one detail per row;
/// permission failures are `forbidden` and `expect_tx` mismatches
/// `conflict`.
///
/// # Errors
///
/// `invalid_request` with one detail per invalid row; `forbidden` for a
/// missing erase or review permission; `conflict` for an `expect_tx`
/// mismatch or an exhausted reservation.
pub fn plan_batch(
    batch: &StagedBatch,
    pack: &DomainPack,
    snapshot: &dyn SnapshotView,
    target_tx: Tx,
    reservation: IdReservation,
    principal: &Identity,
) -> Result<BatchPlan> {
    check_permissions(batch, principal)?;
    let mut ids = IdAllocator::new(reservation);
    let segment_id = ids.segment()?;
    let mut p = Planner {
        pack,
        snap: snapshot,
        batch,
        principal,
        tx: target_tx,
        batch_id: batch.meta.batch_id.as_str().to_owned(),
        ids,
        errors: Vec::new(),
        data: SegmentData {
            nodes: Vec::with_capacity(batch.nodes.len()),
            versions: Vec::with_capacity(batch.versions.len()),
            version_state: Vec::with_capacity(batch.versions.len()),
            passages: Vec::with_capacity(batch.passages.len()),
            edges: Vec::with_capacity(batch.edges.len()),
            edge_state: Vec::with_capacity(batch.edges.len()),
            mentions: Vec::with_capacity(batch.mentions.len()),
            mention_state: Vec::with_capacity(batch.mentions.len()),
            reviews: Vec::with_capacity(batch.reviews.len()),
            ..SegmentData::default()
        },
        touch: TouchSet::default(),
        assigned: AssignedIds::default(),
        invariant_kinds: invariant_edge_kinds(pack),
        new_uris: BTreeMap::new(),
        new_acls: BTreeMap::new(),
        version_refs: BTreeMap::new(),
        version_ids: Vec::with_capacity(batch.versions.len()),
        version_texts: BTreeMap::new(),
        edge_refs: BTreeMap::new(),
        edge_ids: Vec::with_capacity(batch.edges.len()),
        mention_refs: BTreeMap::new(),
        mention_ids: Vec::with_capacity(batch.mentions.len()),
        batch_mentions: BTreeSet::new(),
    };
    let mut expect_txs = Vec::new();
    let mut immediate = Vec::new();
    p.nodes();
    p.preassign();
    p.versions();
    p.passages();
    p.vectors();
    p.edges();
    p.mentions();
    let state_change_count = p
        .state_changes(&mut expect_txs)?
        .saturating_add(p.resolutions())
        .saturating_add(p.redirects());
    p.reviews();
    p.erasures(&mut immediate);
    if !p.errors.is_empty() {
        let n = p.errors.len();
        return Err(NormaError::with_details(
            ErrorCode::InvalidRequest,
            format!("batch {} has {n} invalid row(s)", batch.meta.batch_id),
            p.errors,
        ));
    }
    let d = &p.data;
    let adds_content = !(d.nodes.is_empty()
        && d.versions.is_empty()
        && d.vectors.is_empty()
        && d.edges.is_empty()
        && d.mentions.is_empty()
        && d.uri_aliases.is_empty());
    let kind = if adds_content {
        CommitKind::Ingest
    } else if !d.erasures.is_empty()
        && d.version_state.is_empty()
        && d.edge_state.is_empty()
        && d.mention_state.is_empty()
        && d.node_state.is_empty()
        && d.reviews.is_empty()
    {
        CommitKind::Erase
    } else {
        CommitKind::State
    };
    Ok(BatchPlan {
        segment_id,
        data: p.data,
        touch_set: p.touch,
        assigned: p.assigned,
        kind,
        state_change_count,
        immediate_erasures: immediate,
        expect_txs,
    })
}
