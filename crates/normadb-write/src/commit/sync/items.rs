use std::borrow::Cow;

use crate::build::{
    InputNode, InputPassage, InputSpan, InputState, InputStatePatchSet, InputVersion, ItemRef,
    SnapshotView, SupersessionPolicy,
};
use normadb_canonical::{NodeRow, VersionRow, VersionStateRow};
use normadb_types::{
    compute_member_shadows, Day, Lifecycle, NodeId, NormaError, ResolutionMember, Result, Sha256,
    Source, TargetType, VersionId, VersionKey,
};

use crate::commit::context::version_alive;

use super::diff::{span_matches, Cur, SpanCmp, VersionRes, Wanted};
use super::plan::Planner;
use super::types::{MatchBy, NodeAttrsMismatch, SyncItem, UpdateStrategy};

pub(super) fn active_version_state(
    snap: &dyn SnapshotView,
    id: VersionId,
) -> Option<Cow<'_, VersionStateRow>> {
    if !version_alive(snap, id) {
        return None;
    }
    let s = snap.version_state(id)?;
    if matches!(s.lifecycle, Lifecycle::Retracted | Lifecycle::Rejected) {
        return None;
    }
    Some(s)
}

/// The active version of `key` ranked highest by `(asserted_at,
/// valid_from, id)`, among those ranked at most `at_most` when given.
fn current_version(
    snap: &dyn SnapshotView,
    key: &VersionKey,
    at_most: Option<(i32, Day)>,
) -> Option<(VersionId, VersionStateRow)> {
    let mut best: Option<((i32, Day, VersionId), VersionStateRow)> = None;
    for id in snap.versions_of_key(key) {
        let Some(s) = active_version_state(snap, id) else {
            continue;
        };
        let rank = (s.asserted_at.raw(), s.valid_from, id);
        if at_most.is_some_and(|bound| (rank.0, rank.1) > bound) {
            continue;
        }
        if best.as_ref().is_none_or(|(r, _)| rank > *r) {
            best = Some((rank, s.into_owned()));
        }
    }
    best.map(|((_, _, id), s)| (id, s))
}

pub(super) fn version_ref(uri: &str, variant: &str) -> String {
    format!("{uri}#{variant}")
}

impl<'a> Planner<'a> {
    fn node(&mut self, item: &'a SyncItem) -> Result<Option<NodeId>> {
        let (kind, scope) = *self
            .kinds
            .entry(item.uri.as_str())
            .or_insert((item.kind.as_str(), item.scope.as_str()));
        if kind != item.kind || scope != item.scope {
            return Err(NormaError::invalid_request(format!(
                "items for {:?} disagree on kind or scope",
                item.uri
            )));
        }
        let snap = self.snap;
        let Some(id) = snap.resolve_uri(&item.uri) else {
            self.new_node(item)?;
            return Ok(None);
        };
        if let Some(row) = snap.node_content(id) {
            if row.kind != item.kind || row.scope != item.scope {
                return Err(NormaError::invariant(
                    "K1",
                    format!(
                        "node {:?} exists with kind {:?} and scope {:?}; a URI never changes its node",
                        item.uri, row.kind, row.scope
                    ),
                ));
            }
            if row.attrs != item.node_attrs
                && self.req.node_attrs_mismatch == NodeAttrsMismatch::Error
            {
                return Err(NormaError::invariant(
                    "K3",
                    format!(
                        "node {:?} exists with other attributes, which are immutable",
                        item.uri
                    ),
                ));
            }
            let fresh: Vec<String> = item
                .aliases
                .iter()
                .filter(|a| snap.resolve_uri(a) != Some(id))
                .cloned()
                .collect();
            if !fresh.is_empty() {
                self.add_aliases(&row, fresh);
            }
        }
        Ok(Some(id))
    }

    fn add_aliases(&mut self, row: &NodeRow, fresh: Vec<String>) {
        match self.node_rows.get(row.uri.as_str()) {
            Some(&i) => {
                if let Some(n) = self.batch.nodes.get_mut(i) {
                    for a in fresh {
                        if !n.aliases.contains(&a) {
                            n.aliases.push(a);
                        }
                    }
                }
            }
            None => {
                self.node_rows
                    .insert(row.uri.clone(), self.batch.nodes.len());
                self.batch.nodes.push(InputNode {
                    uri: row.uri.clone(),
                    kind: row.kind.clone(),
                    scope: row.scope.clone(),
                    attrs: row.attrs.clone(),
                    aliases: fresh,
                });
            }
        }
    }

    fn new_node(&mut self, item: &SyncItem) -> Result<()> {
        match self.node_rows.get(item.uri.as_str()) {
            Some(&i) => {
                if let Some(n) = self.batch.nodes.get_mut(i) {
                    if n.attrs != item.node_attrs {
                        return Err(NormaError::invalid_request(format!(
                            "items for {:?} disagree on node_attrs",
                            item.uri
                        )));
                    }
                    for a in &item.aliases {
                        if !n.aliases.contains(a) {
                            n.aliases.push(a.clone());
                        }
                    }
                }
            }
            None => {
                self.node_rows
                    .insert(item.uri.clone(), self.batch.nodes.len());
                self.batch.nodes.push(InputNode {
                    uri: item.uri.clone(),
                    kind: item.kind.clone(),
                    scope: item.scope.clone(),
                    attrs: item.node_attrs.clone(),
                    aliases: item.aliases.clone(),
                });
                self.counts.nodes_added += 1;
            }
        }
        Ok(())
    }

    fn fingerprint(
        &self,
        row: &VersionRow,
        item: &SyncItem,
        text_sha: Sha256,
        source: &Source,
        evidence: &[SpanCmp],
    ) -> bool {
        if row.void != item.void {
            return false;
        }
        match self.req.match_by {
            MatchBy::TextSha256 => row.text_sha256 == text_sha,
            MatchBy::TextAndAttrs => {
                row.text_sha256 == text_sha
                    && row.title == item.title
                    && row.attrs == item.attrs
                    && row.evidence.len() == evidence.len()
                    && row
                        .evidence
                        .iter()
                        .zip(evidence)
                        .all(|(h, w)| span_matches(Some(h), Some(w)))
            }
            MatchBy::SourceSha256 => source.sha256.is_some() && row.source.sha256 == source.sha256,
        }
    }

    pub(super) fn item(&mut self, item: &'a SyncItem) -> Result<()> {
        let node_id = self.node(item)?;
        let Some(state) = &item.state else {
            return Ok(());
        };
        let Some(source) = &item.source else {
            return Err(NormaError::invalid_request(format!(
                "item {:?} syncs a version without a source",
                item.uri
            )));
        };
        let name = version_ref(&item.uri, &item.variant);
        let text = item.text.as_deref().unwrap_or("");
        let text_sha = Sha256::digest(text.as_bytes());
        let want = self.wanted_version(state)?;
        let mut evidence = Vec::with_capacity(item.evidence.len());
        let mut evidence_cmp = Vec::with_capacity(item.evidence.len());
        for s in &item.evidence {
            let (out, cmp) = self.resolve_span(s)?;
            evidence.push(out);
            evidence_cmp.push(cmp);
        }
        let snap = self.snap;
        let key = node_id.map(|n| {
            self.present
                .entry(n)
                .or_default()
                .insert(item.variant.clone());
            VersionKey::new(n, item.variant.as_str())
        });
        if let Some(key) = key {
            let same = |vid: VersionId| {
                snap.version_content(vid).is_some_and(|row| {
                    self.fingerprint(&row, item, text_sha, source, &evidence_cmp)
                })
            };
            let winner = current_version(snap, &key, None);
            let slot = current_version(snap, &key, Some((want.asserted_at.raw(), want.valid_from)));
            let matched = match (winner, slot) {
                (Some(w), _) if same(w.0) => Ok(w),
                (w, Some(s)) if w.as_ref().is_none_or(|w| w.0 != s.0) && same(s.0) => Ok(s),
                (w, _) => Err(w),
            };
            if let Ok((vid, cs)) = matched {
                let d = self.diff(&Cur::version(&cs), &want, false);
                if d.changed {
                    let correction = if d.moved && cs.asserted_at.is_known() {
                        self.correction(item.correction.as_deref())
                    } else {
                        None
                    };
                    let note = self.note(item.state_note.as_deref());
                    self.push_change(TargetType::Version, vid.get(), d.set, correction, note);
                    if d.approve {
                        self.approve(TargetType::Version, ItemRef::Id(vid.get()));
                    }
                    self.counts.versions_state_updated += 1;
                } else {
                    self.counts.versions_unchanged += 1;
                }
                self.refs.insert(name, VersionRes::Existing(vid));
                return Ok(());
            }
            if let Err(Some((vid, cs))) = matched {
                self.replace(vid, &cs, &want, item);
            }
        }
        self.push_version(item, state, source, name, evidence);
        Ok(())
    }

    fn replace(
        &mut self,
        vid: VersionId,
        cs: &VersionStateRow,
        want: &Wanted<'_>,
        item: &SyncItem,
    ) {
        let note = self.note(item.state_note.as_deref());
        match self.req.update_strategy {
            UpdateStrategy::Supersede => {
                if self.shadows(vid, cs, want, &item.kind) {
                    self.counts.versions_superseded += 1;
                }
            }
            UpdateStrategy::CloseAndReplace if cs.valid_from < want.valid_from => {
                if cs.valid_to > want.valid_from {
                    let set = InputStatePatchSet {
                        valid_to: Some(want.valid_from.to_iso_string()),
                        ..InputStatePatchSet::default()
                    };
                    let correction = if cs.asserted_at.is_known() {
                        self.correction(item.correction.as_deref())
                    } else {
                        None
                    };
                    self.push_change(TargetType::Version, vid.get(), set, correction, note);
                }
                self.counts.versions_superseded += 1;
            }
            UpdateStrategy::CloseAndReplace | UpdateStrategy::RetractAndReplace => {
                self.retract(TargetType::Version, vid.get(), cs.lifecycle, note);
                self.counts.versions_retracted += 1;
            }
        }
    }

    fn shadows(&self, vid: VersionId, cs: &VersionStateRow, want: &Wanted<'_>, kind: &str) -> bool {
        let member = |valid_from, valid_to, asserted_at| ResolutionMember {
            version_id: vid,
            valid_from,
            valid_to,
            asserted_at,
            void: false,
        };
        cs.lifecycle == Lifecycle::Verified
            && want.lifecycle == Lifecycle::Verified
            && SupersessionPolicy::from_pack(self.pack).applies(kind)
            && !compute_member_shadows(
                &member(cs.valid_from, cs.valid_to, cs.asserted_at),
                &[member(want.valid_from, want.valid_to, want.asserted_at)],
            )
            .is_empty()
    }

    fn push_version(
        &mut self,
        item: &SyncItem,
        state: &InputState,
        source: &Source,
        name: String,
        evidence: Vec<InputSpan>,
    ) {
        let version = ItemRef::Ref(name.clone());
        for p in &item.passages {
            self.batch.passages.push(InputPassage {
                version: version.clone(),
                seq: p.seq,
                byte_start: p.byte_start,
                byte_len: p.byte_len,
                vectors: p.vectors.clone(),
            });
        }
        self.batch.versions.push(InputVersion {
            ref_: Some(name.clone()),
            node: item.uri.clone(),
            variant: item.variant.clone(),
            title: item.title.clone(),
            text: item.text.clone().unwrap_or_default(),
            void: item.void,
            attrs: item.attrs.clone(),
            evidence,
            source: source.clone(),
            state: state.clone(),
        });
        if state.lifecycle == Lifecycle::Verified {
            self.approve(TargetType::Version, version);
        }
        if item.void {
            self.counts.versions_voided += 1;
        } else {
            self.counts.versions_added += 1;
        }
        self.refs.insert(name, VersionRes::New);
    }
}
