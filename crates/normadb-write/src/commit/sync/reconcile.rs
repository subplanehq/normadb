use std::collections::{BTreeMap, BTreeSet};

use crate::build::{InputAcl, InputState, InputStatePatchSet, InputVersion, ItemRef};
use normadb_canonical::VersionStateRow;
use normadb_types::{Assertion, Day, EdgeId, Lifecycle, NodeId, Source, TargetType, VersionId};

use super::diff::Cur;
use super::edges::{active_edge_state, edge_needs_correction};
use super::items::{active_version_state, version_ref};
use super::plan::{Planner, ScopeNode};
use super::types::MissingPolicy;

struct Missing {
    id: VersionId,
    state: VersionStateRow,
    void: bool,
    source_uri: String,
}

impl<'a> Planner<'a> {
    pub(super) fn reconcile_versions(&mut self, scope: &[ScopeNode]) {
        let req = self.req;
        let snap = self.snap;
        let Some(filter) = &req.scope_filter else {
            return;
        };
        if req.missing_policy == MissingPolicy::Ignore {
            return;
        }
        for node in scope {
            let mut keys: BTreeMap<String, Vec<Missing>> = BTreeMap::new();
            for vid in snap.versions_of_node(node.id) {
                let Some(key) = snap.version_key(vid) else {
                    continue;
                };
                if filter.variant.as_ref().is_some_and(|v| *v != key.variant)
                    || self
                        .present
                        .get(&node.id)
                        .is_some_and(|s| s.contains(&key.variant))
                {
                    continue;
                }
                let Some(state) = active_version_state(snap, vid) else {
                    continue;
                };
                let Some(row) = snap.version_content(vid) else {
                    continue;
                };
                if filter
                    .source_producer
                    .as_ref()
                    .is_some_and(|p| *p != row.source.producer)
                {
                    continue;
                }
                keys.entry(key.variant.clone()).or_default().push(Missing {
                    id: vid,
                    state: state.into_owned(),
                    void: row.void,
                    source_uri: row.source.uri.clone(),
                });
            }
            for (variant, versions) in &keys {
                self.missing_versions(node, variant, versions);
            }
        }
    }

    fn missing_versions(&mut self, node: &ScopeNode, variant: &str, versions: &[Missing]) {
        let req = self.req;
        let note = req.state_note.clone();
        match &req.missing_policy {
            MissingPolicy::Ignore => {}
            MissingPolicy::Retract => {
                for m in versions.iter().filter(|m| !m.void) {
                    self.retract(
                        TargetType::Version,
                        m.id.get(),
                        m.state.lifecycle,
                        note.clone(),
                    );
                    self.counts.versions_retracted += 1;
                }
            }
            MissingPolicy::Void {
                valid_from,
                asserted_at,
            } => self.void_key(node, variant, versions, *valid_from, *asserted_at),
            MissingPolicy::CloseValidTo {
                valid_to,
                correction: policy_correction,
                ..
            } => {
                for m in versions
                    .iter()
                    .filter(|m| !m.void && m.state.valid_to > *valid_to)
                {
                    if m.state.valid_from >= *valid_to {
                        self.retract(
                            TargetType::Version,
                            m.id.get(),
                            m.state.lifecycle,
                            note.clone(),
                        );
                        self.counts.versions_retracted += 1;
                        continue;
                    }
                    let set = InputStatePatchSet {
                        valid_to: Some(valid_to.to_iso_string()),
                        ..InputStatePatchSet::default()
                    };
                    let correction = if m.state.asserted_at.is_known() {
                        self.correction(policy_correction.as_deref())
                    } else {
                        None
                    };
                    self.push_change(
                        TargetType::Version,
                        m.id.get(),
                        set,
                        correction,
                        note.clone(),
                    );
                    self.counts.versions_state_updated += 1;
                }
            }
        }
    }

    fn void_key(
        &mut self,
        node: &ScopeNode,
        variant: &str,
        versions: &[Missing],
        valid_from: Day,
        asserted_at: Option<Day>,
    ) {
        let Some(cur) = versions
            .iter()
            .max_by_key(|m| (m.state.asserted_at.raw(), m.state.valid_from, m.id))
        else {
            return;
        };
        if cur.void
            || !versions
                .iter()
                .any(|m| !m.void && m.state.valid_to > valid_from)
        {
            return;
        }
        let acl = self
            .snap
            .acl_set(cur.state.acl_set_id)
            .map_or_else(InputAcl::default, |a| InputAcl {
                allow: a.allow().to_vec(),
                deny: a.deny().to_vec(),
            });
        let verified = cur.state.lifecycle == Lifecycle::Verified;
        let name = version_ref(&node.uri, variant);
        let state = InputState {
            valid_from: valid_from.to_iso_string(),
            valid_to: None,
            asserted_at: Assertion::from_option(asserted_at),
            lifecycle: if verified {
                Lifecycle::Verified
            } else {
                Lifecycle::Proposed
            },
            tier: cur.state.tier.clone(),
            flags: Vec::new(),
            acl,
        };
        if verified {
            self.approve(TargetType::Version, ItemRef::Ref(name.clone()));
        }
        self.batch.versions.push(InputVersion {
            ref_: Some(name),
            node: node.uri.clone(),
            variant: variant.to_owned(),
            title: None,
            text: String::new(),
            void: true,
            attrs: BTreeMap::new(),
            evidence: Vec::new(),
            source: Source {
                uri: cur.source_uri.clone(),
                locator: None,
                retrieved_at: None,
                sha256: None,
                producer: self.producer.clone(),
                producer_version: self.req.producer_version.clone(),
            },
            state,
        });
        self.counts.versions_voided += 1;
    }

    pub(super) fn reconcile_edges(
        &mut self,
        scope: &[ScopeNode],
        index: &BTreeMap<NodeId, Vec<EdgeId>>,
    ) {
        let req = self.req;
        let snap = self.snap;
        if req.missing_policy == MissingPolicy::Ignore || req.edges.is_empty() {
            return;
        }
        let kinds: BTreeSet<&str> = req.edges.iter().map(|e| e.kind.as_str()).collect();
        let producer = req
            .scope_filter
            .as_ref()
            .and_then(|f| f.source_producer.as_deref());
        for node in scope {
            let Some(ids) = index.get(&node.id) else {
                continue;
            };
            for &id in ids {
                if self.matched.contains(&id) {
                    continue;
                }
                let Some(cs) = active_edge_state(snap, id) else {
                    continue;
                };
                let Some(row) = snap.edge_content(id) else {
                    continue;
                };
                if !kinds.contains(row.kind.as_str())
                    || producer.is_some_and(|p| p != row.source.producer)
                {
                    continue;
                }
                let cur = Cur::edge(&cs);
                match &req.missing_policy {
                    MissingPolicy::Ignore => {}
                    MissingPolicy::Retract => {
                        self.retract(
                            TargetType::Edge,
                            id.get(),
                            cur.lifecycle,
                            req.state_note.clone(),
                        );
                        self.counts.edges_retracted += 1;
                    }
                    MissingPolicy::Void {
                        valid_from,
                        asserted_at,
                    } => self.close_edge(id, &cur, *valid_from, *asserted_at, None),
                    MissingPolicy::CloseValidTo {
                        valid_to,
                        end_asserted_at,
                        correction,
                    } => self.close_edge(
                        id,
                        &cur,
                        *valid_to,
                        *end_asserted_at,
                        correction.as_deref(),
                    ),
                }
            }
        }
    }

    fn close_edge(
        &mut self,
        id: EdgeId,
        cur: &Cur<'_>,
        valid_to: Day,
        end: Option<Day>,
        correction: Option<&str>,
    ) {
        if cur.valid_to <= valid_to {
            return;
        }
        let note = self.req.state_note.clone();
        if cur.valid_from >= valid_to {
            self.retract(TargetType::Edge, id.get(), cur.lifecycle, note);
            self.counts.edges_retracted += 1;
            return;
        }
        let end = end
            .and_then(Assertion::try_known)
            .unwrap_or(cur.end_asserted_at);
        let set = InputStatePatchSet {
            valid_to: Some(valid_to.to_iso_string()),
            end_asserted_at: (end != cur.end_asserted_at).then_some(end),
            ..InputStatePatchSet::default()
        };
        let k13 = if edge_needs_correction(cur, cur.valid_from, valid_to, cur.asserted_at, end) {
            self.correction(correction)
        } else {
            None
        };
        self.push_change(TargetType::Edge, id.get(), set, k13, note);
        self.counts.edges_closed += 1;
    }
}
