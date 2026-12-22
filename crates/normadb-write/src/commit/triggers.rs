//! One-hop commit triggers (spec 05 §7) and mention re-indexing (spec 04
//! §6).
//!
//! Triggers run inside the commit that causes them. Each firing selects the
//! one-hop edges of its anchor, resolves its targets (the edges, or the
//! in-force versions of their far endpoints) and sets a flag on them with
//! a new state row. Trigger rows never change lifecycle, validity or ACL,
//! and never fire other triggers. A firing with more than `max_targets`
//! targets rejects the commit with `trigger_too_large`.
//!
//! When a mention's resolution (`node_id` or `lifecycle`) changes, every
//! edge pointing at it gets a new state row (its current state, re-stamped)
//! so the edge is re-indexed in the commit's segment and tombstoned where it
//! was indexed before.
//!
//! Interpretation choices:
//!
//! * Items whose state the request itself writes are not given a second
//!   state row in the same commit (two rows with one `tx` would be
//!   ambiguous); they still count toward `max_targets`. The request's state
//!   is the newest knowledge about them.
//! * Selected edges are those that are `proposed` or `verified` and neither
//!   erased nor withdrawn; the triggering edge itself is never selected.
//! * `far_versions` are the verified, live, non-void versions of the far
//!   endpoint effective at unbounded cutoff (current state and shadow
//!   records) on the event date, or, with `when = "always"`, those whose
//!   last effective interval ends at `DAY_MAX`.
//! * Trigger and re-index rows copy the current state without its
//!   `correction` note: they change no time coordinate.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use crate::build::{SegmentData, SnapshotView};
use normadb_canonical::{EdgeStateRow, VersionStateRow};
use normadb_pack::model::{
    Anchor, Direction, TriggerDef, TriggerEvent, TriggerTarget, TriggerWhen,
};
use normadb_pack::DomainPack;
use normadb_types::{
    Day, EdgeId, ErrorCode, ErrorDetail, Flags, Lifecycle, MentionId, NodeId, NormaError, Result,
    Tx, VersionId, VersionKey, DAY_MAX,
};
use serde_json::json;

use crate::commit::context::{
    edge_alive, edge_dst, edge_open, effective_unbounded, node_kind, version_alive,
    version_verified, version_void, Adjacency,
};

/// What triggers and mention re-indexing add to a commit.
#[derive(Clone, Debug, Default)]
pub(crate) struct TriggerOutput {
    /// Flag rows for versions, with the trigger that set them.
    pub(crate) version_states: Vec<(VersionStateRow, String)>,
    /// Flag rows for edges that only triggers touch, with the trigger name.
    pub(crate) edge_states: Vec<(EdgeStateRow, String)>,
    /// Re-index rows for edges whose mention resolution changed (with any
    /// trigger flag merged in). They must be written to the segment that
    /// holds the new mention state, so their graph entries see it.
    pub(crate) reindexed: Vec<(EdgeStateRow, String)>,
    /// Firings, as `(trigger name, target count)`.
    pub(crate) fired: Vec<(String, u64)>,
}

impl TriggerOutput {
    /// The flag rows alone, without the re-index rows.
    pub(crate) fn flag_rows(&self) -> SegmentData {
        SegmentData {
            version_state: self.version_states.iter().map(|(r, _)| r.clone()).collect(),
            edge_state: self.edge_states.iter().map(|(r, _)| r.clone()).collect(),
            ..SegmentData::default()
        }
    }

    /// The re-index rows alone.
    pub(crate) fn reindex_rows(&self) -> impl Iterator<Item = EdgeStateRow> + '_ {
        self.reindexed.iter().map(|(r, _)| r.clone())
    }

    /// State rows produced by triggers (not re-indexing alone).
    pub(crate) fn triggered_count(&self) -> u64 {
        let n = self.version_states.len()
            + self.edge_states.len()
            + self
                .reindexed
                .iter()
                .filter(|(_, c)| c.starts_with("trigger:"))
                .count();
        u64::try_from(n).unwrap_or(u64::MAX)
    }
}

struct Event {
    date: Day,
    anchor: NodeId,
    exclude: Option<EdgeId>,
}

fn detect(
    t: &TriggerDef,
    pack: &DomainPack,
    pre: &dyn SnapshotView,
    post: &dyn SnapshotView,
    data: &SegmentData,
) -> Vec<Event> {
    let mut out = Vec::new();
    if t.event.is_edge_event() {
        let want = match t.event {
            TriggerEvent::EdgeVerified => Lifecycle::Verified,
            _ => Lifecycle::Retracted,
        };
        let changed: BTreeSet<EdgeId> = data.edge_state.iter().map(|s| s.edge_id).collect();
        for id in changed {
            let (Some(row), Some(new)) = (post.edge_content(id), post.edge_state(id)) else {
                continue;
            };
            if Some(row.kind.as_str()) != t.edge_kind.as_deref() || new.lifecycle != want {
                continue;
            }
            if pre.edge_state(id).is_some_and(|s| s.lifecycle == want) {
                continue;
            }
            let anchor = match t.anchor.unwrap_or(Anchor::Dst) {
                Anchor::Src => Some(row.src_node),
                Anchor::Dst => edge_dst(post, &row),
            };
            if let Some(anchor) = anchor {
                out.push(Event {
                    date: new.valid_from,
                    anchor,
                    exclude: Some(id),
                });
            }
        }
    } else if t.event == TriggerEvent::VersionEnded {
        version_ended(t, pack, pre, post, data, &mut out);
    } else {
        let changed: BTreeSet<VersionId> =
            data.version_state.iter().map(|s| s.version_id).collect();
        for id in changed {
            let (Some(row), Some(new)) = (post.version_content(id), post.version_state(id)) else {
                continue;
            };
            if node_kind(post, row.node_id).as_deref() != t.node_kind.as_deref() {
                continue;
            }
            let old = pre.version_state(id);
            if new.lifecycle != Lifecycle::Retracted
                || old.is_some_and(|o| o.lifecycle == Lifecycle::Retracted)
            {
                continue;
            }
            out.push(Event {
                date: new.valid_from,
                anchor: row.node_id,
                exclude: None,
            });
        }
    }
    out
}

/// The first day of `a` not covered by `b` (both sorted, disjoint
/// half-open interval lists), if any.
pub(crate) fn first_removed(a: &[(Day, Day)], b: &[(Day, Day)]) -> Option<Day> {
    for &(f, t) in a {
        let mut cur = f;
        for &(bf, bt) in b {
            if bt <= cur {
                continue;
            }
            if bf > cur {
                break;
            }
            cur = bt;
            if cur >= t {
                break;
            }
        }
        if cur < t {
            return Some(cur);
        }
    }
    None
}

/// `version_ended` (spec 05 §7): for every version key the commit touches
/// (a version added or given a state row), every version that was verified
/// and non-void before the commit and whose set of effective days at
/// unbounded cutoff shrinks. The event date is the first day removed.
///
/// A version that is no longer verified after the commit (retracted or
/// rejected) is reported by `version_retracted`, not here: outside its
/// resolution set it is effective wherever it covers, so its effective days
/// as a verified version are not compared.
fn version_ended(
    t: &TriggerDef,
    pack: &DomainPack,
    pre: &dyn SnapshotView,
    post: &dyn SnapshotView,
    data: &SegmentData,
    out: &mut Vec<Event>,
) {
    let mut keys: BTreeSet<VersionKey> = BTreeSet::new();
    for v in &data.versions {
        keys.insert(VersionKey::new(v.node_id, v.variant.clone()));
    }
    for s in &data.version_state {
        keys.extend(post.version_key(s.version_id).map(Cow::into_owned));
    }
    for key in keys {
        if node_kind(post, key.node_id).as_deref() != t.node_kind.as_deref() {
            continue;
        }
        for v in pre.versions_of_key(&key) {
            if !version_verified(pre, v) || version_void(pre, v) || !version_verified(post, v) {
                continue;
            }
            let before = effective_unbounded(pack, pre, v);
            let after = effective_unbounded(pack, post, v);
            if let Some(date) = first_removed(&before, &after) {
                out.push(Event {
                    date,
                    anchor: key.node_id,
                    exclude: None,
                });
            }
        }
    }
}

/// Runs every trigger of `pack` over the commit's rows `data` and computes
/// mention re-index rows. `pre`/`post` are the states at `H` and `H + 1`.
pub(crate) fn run_triggers(
    pack: &DomainPack,
    pre: &dyn SnapshotView,
    post: &dyn SnapshotView,
    adj: &Adjacency,
    data: &SegmentData,
    tx: Tx,
    batch_id: &str,
) -> Result<TriggerOutput> {
    let written_versions: BTreeSet<VersionId> =
        data.version_state.iter().map(|s| s.version_id).collect();
    let written_edges: BTreeSet<EdgeId> = data.edge_state.iter().map(|s| s.edge_id).collect();
    let mut out = TriggerOutput::default();
    let mut errors = Vec::new();
    let mut vflags: BTreeMap<VersionId, (u32, String)> = BTreeMap::new();
    let mut eflags: BTreeMap<EdgeId, (u32, String)> = BTreeMap::new();

    for t in &pack.definition().trigger {
        let Some(mask) = pack.flag_mask(&t.set_flag) else {
            continue;
        };
        let cause = format!("trigger:{}", t.name);
        for ev in detect(t, pack, pre, post, data) {
            let selected: Vec<EdgeId> = adj
                .at(ev.anchor, t.select.direction)
                .iter()
                .copied()
                .filter(|e| Some(*e) != ev.exclude)
                .filter(|e| edge_open(post, *e))
                .filter(|e| {
                    let Some(row) = post.edge_content(*e) else {
                        return false;
                    };
                    let Some(s) = post.edge_state(*e) else {
                        return false;
                    };
                    row.kind == t.select.edge_kind
                        && match t.select.when {
                            TriggerWhen::Always => true,
                            TriggerWhen::StartedBeforeEvent => s.valid_from < ev.date,
                            TriggerWhen::ValidAtEvent => {
                                s.valid_from <= ev.date && ev.date < s.valid_to
                            }
                        }
                })
                .collect();
            let count;
            match t.target {
                TriggerTarget::Edges => {
                    count = selected.len();
                    for e in &selected {
                        eflags.entry(*e).or_insert_with(|| (0, cause.clone())).0 |= mask;
                    }
                }
                TriggerTarget::FarVersions => {
                    let mut targets: BTreeSet<VersionId> = BTreeSet::new();
                    for e in &selected {
                        let Some(row) = post.edge_content(*e) else {
                            continue;
                        };
                        let far = match t.select.direction {
                            Direction::In => Some(row.src_node),
                            Direction::Out => edge_dst(post, &row),
                        };
                        let Some(far) = far else { continue };
                        for v in post.versions_of_node(far) {
                            if !version_verified(post, v) || version_void(post, v) {
                                continue;
                            }
                            let eff = effective_unbounded(pack, post, v);
                            let in_force = match t.select.when {
                                TriggerWhen::Always => eff.last().is_some_and(|i| i.1 == DAY_MAX),
                                _ => eff.iter().any(|&(f, to)| f <= ev.date && ev.date < to),
                            };
                            if in_force {
                                targets.insert(v);
                            }
                        }
                    }
                    count = targets.len();
                    for v in targets {
                        vflags.entry(v).or_insert_with(|| (0, cause.clone())).0 |= mask;
                    }
                }
            }
            let count = u64::try_from(count).unwrap_or(u64::MAX);
            if count > t.max_targets {
                errors.push(
                    ErrorDetail::rule(
                        "trigger",
                        format!(
                            "trigger {:?} would flag {count} targets; max_targets is {}",
                            t.name, t.max_targets
                        ),
                    )
                    .with_target(json!({"type": "node", "id": ev.anchor.get()})),
                );
            }
            out.fired.push((t.name.clone(), count));
        }
    }
    if !errors.is_empty() {
        return Err(NormaError::with_details(
            ErrorCode::TriggerTooLarge,
            "a commit trigger would exceed max_targets",
            errors,
        ));
    }

    let mut reindex: BTreeSet<EdgeId> = BTreeSet::new();
    let changed_mentions: BTreeSet<MentionId> =
        data.mention_state.iter().map(|s| s.mention_id).collect();
    for m in changed_mentions {
        let (Some(old), Some(new)) = (pre.mention_state(m), post.mention_state(m)) else {
            continue;
        };
        if old.node_id == new.node_id && old.lifecycle == new.lifecycle {
            continue;
        }
        for e in adj.by_mention(m).iter() {
            if !written_edges.contains(e) && edge_alive(post, *e) {
                reindex.insert(*e);
            }
        }
    }

    for (v, (mask, cause)) in vflags {
        if written_versions.contains(&v) || !version_alive(post, v) {
            continue;
        }
        let Some(cur) = post.version_state(v) else {
            continue;
        };
        if cur.flags.contains(mask) {
            continue;
        }
        let mut row = cur.into_owned();
        row.tx = tx;
        row.flags = Flags(row.flags.bits() | mask);
        row.correction = None;
        row.batch_id = batch_id.to_owned();
        out.version_states.push((row, cause));
    }
    for (e, (mask, cause)) in eflags {
        if written_edges.contains(&e) || !edge_alive(post, e) {
            continue;
        }
        let Some(cur) = post.edge_state(e) else {
            continue;
        };
        if cur.flags.contains(mask) && !reindex.contains(&e) {
            continue;
        }
        let mut row = cur.into_owned();
        row.tx = tx;
        row.flags = Flags(row.flags.bits() | mask);
        row.correction = None;
        row.batch_id = batch_id.to_owned();
        if reindex.remove(&e) {
            out.reindexed.push((row, cause));
        } else {
            out.edge_states.push((row, cause));
        }
    }
    for e in reindex {
        let Some(cur) = post.edge_state(e) else {
            continue;
        };
        let mut row = cur.into_owned();
        row.tx = tx;
        row.correction = None;
        row.batch_id = batch_id.to_owned();
        out.reindexed.push((row, "request".to_owned()));
    }
    out.reindexed.sort_by_key(|(r, _)| r.edge_id);
    Ok(out)
}
