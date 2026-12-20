use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use crate::build::{row_of, InputEdge, ItemRef, SnapshotView};
use normadb_canonical::{EdgeRow, EdgeStateRow};
use normadb_types::{
    Assertion, Day, EdgeId, Lifecycle, NodeId, NormaError, Result, TargetType, DAY_MAX,
};

use crate::commit::context::edge_alive;

use super::diff::{span_matches, Cur, SpanCmp};
use super::origins::Origin;
use super::plan::Planner;
use super::types::{SyncEdge, SYNC_KEY_ATTR};

pub(super) fn edge_index(
    snap: &dyn SnapshotView,
    srcs: &BTreeSet<NodeId>,
) -> BTreeMap<NodeId, Vec<EdgeId>> {
    let mut out: BTreeMap<NodeId, Vec<EdgeId>> = BTreeMap::new();
    if srcs.is_empty() {
        return out;
    }
    for (id, entry) in snap.edges() {
        let Some(row) = row_of(entry) else {
            continue;
        };
        if srcs.contains(&row.src_node) {
            out.entry(row.src_node).or_default().push(id);
        }
    }
    out
}

pub(super) fn active_edge_state(
    snap: &dyn SnapshotView,
    id: EdgeId,
) -> Option<Cow<'_, EdgeStateRow>> {
    if !edge_alive(snap, id) {
        return None;
    }
    let s = snap.edge_state(id)?;
    if matches!(s.lifecycle, Lifecycle::Retracted | Lifecycle::Rejected) {
        return None;
    }
    Some(s)
}

fn edge_ref(e: &SyncEdge) -> String {
    let key = e.sync_key.as_deref().unwrap_or("");
    let mut s =
        String::with_capacity(e.kind.len() + e.src_uri.len() + e.dst_uri.len() + key.len() + 3);
    s.push_str(&e.kind);
    s.push('|');
    s.push_str(&e.src_uri);
    s.push('|');
    s.push_str(&e.dst_uri);
    if e.sync_key.is_some() {
        s.push('|');
        s.push_str(key);
    }
    s
}

pub(super) fn edge_needs_correction(
    cur: &Cur<'_>,
    vf: Day,
    vt: Day,
    at: Assertion,
    end: Assertion,
) -> bool {
    if cur.asserted_at.is_unknown() {
        return false;
    }
    let moved = (
        cur.valid_from,
        cur.valid_to,
        cur.asserted_at,
        cur.end_asserted_at,
    ) != (vf, vt, at, end);
    let closes_open_end = cur.valid_to == DAY_MAX
        && cur.end_asserted_at.is_unknown()
        && vt != DAY_MAX
        && end.is_known()
        && vf == cur.valid_from
        && at == cur.asserted_at;
    moved && !closes_open_end
}

fn edge_content_matches(
    row: &EdgeRow,
    severity: u8,
    attrs: &BTreeMap<String, String>,
    evidence: Option<&SpanCmp>,
    target_span: Option<&SpanCmp>,
) -> bool {
    row.severity == severity
        && span_matches(row.evidence.as_ref(), evidence)
        && span_matches(row.target_span.as_ref(), target_span)
        && row.attrs == *attrs
}

impl<'a> Planner<'a> {
    pub(super) fn edges(&mut self, index: &BTreeMap<NodeId, Vec<EdgeId>>) -> Result<()> {
        let req = self.req;
        let mut keys: BTreeSet<(&str, &str, &str, Option<&str>)> = BTreeSet::new();
        for (i, e) in req.edges.iter().enumerate() {
            let key = (
                e.kind.as_str(),
                e.src_uri.as_str(),
                e.dst_uri.as_str(),
                e.sync_key.as_deref(),
            );
            if !keys.insert(key) {
                return Err(Origin::Edge(i).name(NormaError::invalid_request(format!(
                    "edge {:?} from {:?} to {:?} with sync_key {:?} appears twice",
                    e.kind, e.src_uri, e.dst_uri, e.sync_key
                ))));
            }
            self.edge(e, index).map_err(|e| Origin::Edge(i).name(e))?;
            self.origins.close(Origin::Edge(i), &self.batch);
        }
        Ok(())
    }

    fn find_edge(
        &self,
        e: &SyncEdge,
        attrs: &BTreeMap<String, String>,
        evidence: Option<&SpanCmp>,
        target_span: Option<&SpanCmp>,
        index: &BTreeMap<NodeId, Vec<EdgeId>>,
    ) -> Option<(EdgeId, bool)> {
        let snap = self.snap;
        let src = snap.resolve_uri(&e.src_uri)?;
        let dst = snap.resolve_uri(&e.dst_uri)?;
        let mut fallback = None;
        for &id in index.get(&src)? {
            if self.matched.contains(&id) || active_edge_state(snap, id).is_none() {
                continue;
            }
            let Some(row) = snap.edge_content(id) else {
                continue;
            };
            if row.kind != e.kind
                || row.dst_node != Some(dst)
                || row.attrs.get(SYNC_KEY_ATTR).map(String::as_str) != e.sync_key.as_deref()
            {
                continue;
            }
            if edge_content_matches(&row, e.severity, attrs, evidence, target_span) {
                return Some((id, true));
            }
            fallback = Some(id);
        }
        fallback.map(|id| (id, false))
    }

    fn edge(&mut self, e: &SyncEdge, index: &BTreeMap<NodeId, Vec<EdgeId>>) -> Result<()> {
        if e.attrs.contains_key(SYNC_KEY_ATTR) {
            return Err(NormaError::invalid_request(format!(
                "edge {:?} from {:?} sets the {SYNC_KEY_ATTR:?} attribute; use sync_key",
                e.kind, e.src_uri
            )));
        }
        let mut attrs = e.attrs.clone();
        if let Some(k) = &e.sync_key {
            attrs.insert(SYNC_KEY_ATTR.to_owned(), k.clone());
        }
        let want = self.wanted_edge(&e.state)?;
        let evidence = e
            .evidence
            .as_ref()
            .map(|s| self.resolve_span(s))
            .transpose()?;
        let target_span = e
            .target_span
            .as_ref()
            .map(|s| self.resolve_span(s))
            .transpose()?;
        let found = self.find_edge(
            e,
            &attrs,
            evidence.as_ref().map(|x| &x.1),
            target_span.as_ref().map(|x| &x.1),
            index,
        );
        let note = self.note(e.state_note.as_deref());
        let snap = self.snap;
        match found {
            Some((id, true)) => {
                self.matched.insert(id);
                let Some(cs) = snap.edge_state(id) else {
                    return Ok(());
                };
                let cur = Cur::edge(&cs);
                let d = self.diff(&cur, &want, true);
                if d.changed {
                    let correction = if edge_needs_correction(
                        &cur,
                        want.valid_from,
                        want.valid_to,
                        want.asserted_at,
                        want.end_asserted_at,
                    ) {
                        self.correction(e.correction.as_deref())
                    } else {
                        None
                    };
                    self.push_change(TargetType::Edge, id.get(), d.set, correction, note);
                    if d.approve {
                        self.approve(TargetType::Edge, ItemRef::Id(id.get()));
                    }
                    self.counts.edges_state_updated += 1;
                } else {
                    self.counts.edges_unchanged += 1;
                }
                return Ok(());
            }
            Some((id, false)) => {
                self.matched.insert(id);
                if let Some(cs) = snap.edge_state(id) {
                    self.retract(TargetType::Edge, id.get(), cs.lifecycle, note);
                }
                self.counts.edges_retracted += 1;
            }
            None => {}
        }
        let name = edge_ref(e);
        if e.state.lifecycle == Lifecycle::Verified {
            self.approve(TargetType::Edge, ItemRef::Ref(name.clone()));
        }
        self.batch.edges.push(InputEdge {
            ref_: Some(name),
            kind: e.kind.clone(),
            src: e.src_uri.clone(),
            dst: Some(e.dst_uri.clone()),
            dst_mention: None,
            severity: e.severity,
            evidence: evidence.map(|x| x.0),
            target_span: target_span.map(|x| x.0),
            attrs,
            source: e.source.clone(),
            state: e.state.clone(),
        });
        self.counts.edges_added += 1;
        Ok(())
    }
}
