use std::collections::{BTreeMap, BTreeSet};

use normadb_canonical::{VectorRow, VersionRow};
use normadb_pack::model::VectorMetric;
use normadb_pack::DomainPack;
use normadb_types::{
    Day, EdgeId, ErrorDetail, Lifecycle, MentionId, NodeClass, NodeId, ResolutionMember,
    TargetType, Tx, VersionId, VersionKey, MAX_RESOLUTION_SET_SIZE,
};

use crate::build::{SegmentData, SnapshotView};
use crate::commit::context::{kind_supersedes, node_class, node_kind, resolution_members};
use crate::commit::reviews::{evaluate, ReviewSubject, Vote};
use crate::commit::validate::{day, push, tgt, tgt_node, Validator, DUPLICATE_REVIEW_RULE};

/// K9: the resolution set of `key` (verified, not withdrawn, erased
/// included; kinds with `supersession = true`) holds at most
/// [`MAX_RESOLUTION_SET_SIZE`] members, and any two members whose valid
/// intervals overlap both have a known `asserted_at`, on different days.
pub(crate) fn check_version_key(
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

/// The versions of one segment that own text blocks, passages or vectors,
/// indexed once so that K15 checks each void version in O(log n) instead
/// of scanning every content row of the segment per void version.
pub(crate) struct ContentIndex {
    text_blocks: BTreeSet<VersionId>,
    passages: BTreeSet<VersionId>,
    vectors: BTreeSet<VersionId>,
}

impl ContentIndex {
    /// Indexes the content rows of `d`.
    pub(crate) fn new(d: &SegmentData) -> Self {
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
pub(crate) fn check_void_version(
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

/// K10: vectors of a space have its dimension, are finite and (for cosine
/// spaces) unit length.
pub(crate) fn check_vectors(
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
pub(crate) fn redirect_cycle(snap: &dyn SnapshotView, start: NodeId) -> Option<Vec<NodeId>> {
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
pub(crate) fn redirect_cycle_error(errors: &mut Vec<ErrorDetail>, start: NodeId, path: &[NodeId]) {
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
pub(crate) fn check_claim_evidence(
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
    #[expect(
        clippy::too_many_arguments,
        reason = "a flat lifecycle check; the arguments are the transition's inputs"
    )]
    fn transition(
        &mut self,
        tt: TargetType,
        id: u64,
        old: Option<(Lifecycle, &str, Tx)>,
        new: (Lifecycle, &str),
        kind: Option<&str>,
        variant: Option<&str>,
        author: &str,
    ) {
        let name = crate::commit::target_type_name(tt);
        let t = || tgt(name, id);
        match old {
            None => {
                let allowed = matches!(new.0, Lifecycle::Proposed | Lifecycle::Verified)
                    || (new.0 == Lifecycle::Rejected && self.i.mode.allows_initial_rejected());
                if !allowed {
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
        let reviews: Vec<Vote<'_>> = all.iter().map(Vote::from).collect();
        let subject = ReviewSubject {
            target_type: tt,
            kind,
            variant,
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

    pub(crate) fn k7(&mut self) {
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
                Some(&row.variant),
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
                None,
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
                None,
                row.author(),
            );
        }
        self.changed_versions = changed_versions;
        self.changed_edges = changed_edges;
        self.changed_mentions = changed_mentions;
    }

    /// Refuses a review that repeats one its principal already recorded on
    /// the same target with the same verdict and tier, since the target's
    /// last state change or earlier in this commit, when this commit changes
    /// nothing about the target: the review rules would not count it, so
    /// accepting it would answer success for a review that does nothing.
    pub(crate) fn duplicate_reviews(&mut self) {
        let i = self.i;
        let mut made: BTreeSet<(&str, u64, &str, &str, Option<&str>)> = BTreeSet::new();
        for (row, r) in i.data.reviews.iter().enumerate() {
            let Ok(t) = r.target_type.parse::<TargetType>() else {
                continue;
            };
            if self.changes_state_of(t, r.target_id) {
                continue;
            }
            let fresh = made.insert((
                r.target_type.as_str(),
                r.target_id,
                r.principal.as_str(),
                r.verdict.as_str(),
                r.tier.as_deref(),
            ));
            let since = last_state_tx(i.pre, t, r.target_id);
            let recorded = i.pre.reviews(t, r.target_id).iter().any(|p| {
                p.principal == r.principal
                    && p.verdict == r.verdict
                    && p.tier == r.tier
                    && since.is_none_or(|s| p.tx > s)
            });
            if fresh && !recorded {
                continue;
            }
            self.duplicates.push(
                ErrorDetail::rule(
                    DUPLICATE_REVIEW_RULE,
                    format!(
                        "{} already gave {} {} {:?}{} since its last state change",
                        r.principal,
                        r.target_type,
                        r.target_id,
                        r.verdict,
                        r.tier
                            .as_deref()
                            .map_or_else(String::new, |t| format!(" at tier {t:?}")),
                    ),
                )
                .with_target(serde_json::json!({
                    "table": "reviews", "row": row, "type": t, "id": r.target_id,
                })),
            );
        }
    }

    fn changes_state_of(&self, t: TargetType, id: u64) -> bool {
        match t {
            TargetType::Version => {
                VersionId::new(id).is_some_and(|v| self.changed_versions.contains(&v))
            }
            TargetType::Edge => EdgeId::new(id).is_some_and(|e| self.changed_edges.contains(&e)),
            TargetType::Mention => {
                MentionId::new(id).is_some_and(|m| self.changed_mentions.contains(&m))
            }
            TargetType::Node | TargetType::NodeAttrs => false,
        }
    }

    /// K9 over the post-commit resolution set of every version key the
    /// commit touches (a version added or given a state row).
    pub(crate) fn k9(&mut self) {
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

    pub(crate) fn k10(&mut self) {
        let i = self.i;
        for (space, rows) in &i.data.vectors {
            check_vectors(i.pack, &mut self.errors, space, rows);
        }
    }

    pub(crate) fn k11(&mut self) {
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

    pub(crate) fn k12(&mut self) {
        let i = self.i;
        for v in &i.data.versions {
            check_claim_evidence(i.pack, i.post, &mut self.errors, v);
        }
    }

    pub(crate) fn k15(&mut self) {
        let i = self.i;
        let mut content: Option<ContentIndex> = None;
        for v in i.data.versions.iter().filter(|v| v.void) {
            let content = content.get_or_insert_with(|| ContentIndex::new(i.data));
            check_void_version(i.pack, i.post, &mut self.errors, v, content);
        }
    }
}

/// The `tx` of the latest state row of a reviewable target in `snap`.
fn last_state_tx(snap: &dyn SnapshotView, t: TargetType, id: u64) -> Option<Tx> {
    match t {
        TargetType::Version => snap.version_state(VersionId::new(id)?).map(|s| s.tx),
        TargetType::Edge => snap.edge_state(EdgeId::new(id)?).map(|s| s.tx),
        TargetType::Mention => snap.mention_state(MentionId::new(id)?).map(|s| s.tx),
        TargetType::Node | TargetType::NodeAttrs => None,
    }
}
