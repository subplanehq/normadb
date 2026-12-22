//! Conflict detection (spec 03 §7 step 2).
//!
//! A request built on `base_tx` is checked against every commit in
//! `(base_tx, H]`:
//!
//! 1. a pack change in the range is a conflict;
//! 2. the touch set of each intervening fact commit (derived from the rows
//!    of the segments it added) must not intersect the request's;
//! 3. every `expect_tx` precondition must still hold at `H`;
//! 4. **stale stamping**: the builder stamps every row with
//!    `tx = created_tx = base_tx + 1`, and K6 requires a state row's `tx` to
//!    be the committing `Tx`. A request whose base is not the head can
//!    therefore never be committed as-is, even when nothing intersects
//!    (an intervening `reserve`, `epoch` or disjoint `ingest`). It is
//!    rejected with `conflict` so the builder rebuilds on the new head; the
//!    rebuild is cheap and keeps G-REBUILD exact, because the rebuilt
//!    segment's sidecars are computed against the state the commit is
//!    actually applied to.
//!
//! Every rejection carries a detail whose `rule` says which check failed
//! (`pack_changed`, `touch_set`, `expect_tx`, `stale_base`), so a caller
//! can tell retryable conflicts (all but `expect_tx`) from permanent ones.

use std::borrow::Cow;
use std::collections::BTreeSet;

use crate::build::{
    erasure_node, invariant_edge_kinds, load_segment_data, CommitRequest, LoadScope, SegmentData,
    SnapshotView, TouchSet,
};
use normadb_pack::DomainPack;
use normadb_store::{DatabaseStore, Manifest};
use normadb_types::{
    CommitKind, EdgeId, ErrorCode, ErrorDetail, MentionId, NormaError, Result, TargetType, Tx,
    VersionId, VersionKey,
};
use serde_json::json;

use crate::commit::context::{edge_created_batch, edge_dst};
use crate::commit::group::StateHash;
use crate::commit::wal_commit::current_state_hash;

/// Rules whose conflicts are cured by rebuilding on the new head.
pub const RETRYABLE_CONFLICT_RULES: [&str; 3] = ["pack_changed", "touch_set", "stale_base"];

/// Whether `e` is a conflict that a rebuild on the new head may cure.
#[must_use]
pub fn is_retryable_conflict(e: &NormaError) -> bool {
    e.code() == ErrorCode::Conflict
        && e.details().iter().any(|d| {
            d.rule
                .as_deref()
                .is_some_and(|r| RETRYABLE_CONFLICT_RULES.contains(&r))
        })
}

fn conflict(rule: &str, msg: String) -> NormaError {
    NormaError::with_details(
        ErrorCode::Conflict,
        msg.clone(),
        vec![ErrorDetail::rule(rule, msg)],
    )
}

/// The conflict of a commit that lost its race for the head to other
/// writers. Nothing was written and nothing is wrong with the request, so
/// it is retryable ([`is_retryable_conflict`]).
#[cold]
#[inline(never)]
pub(crate) fn stale_base(msg: impl Into<String>) -> NormaError {
    NormaError::with_details(
        ErrorCode::Conflict,
        msg,
        vec![ErrorDetail::rule(
            "stale_base",
            "the head moved during the commit",
        )],
    )
}

/// The touch set of the rows `d` of one committed segment, with `snap` (the
/// state as of that commit) resolving version keys and edge endpoints
/// (spec 03 §7 step 2): created URIs; the version keys of versions added,
/// given a state row or withdrawn (the keys whose resolution sets may
/// change); the IDs of items whose state changes; and the endpoints of new
/// or changed edges of kinds with pack invariants.
#[must_use]
pub fn touch_set_of(d: &SegmentData, snap: &dyn SnapshotView, pack: &DomainPack) -> TouchSet {
    let inv = invariant_edge_kinds(pack);
    let mut t = TouchSet::default();
    t.created_uris.extend(d.nodes.iter().map(|n| n.uri.clone()));
    t.created_uris
        .extend(d.uri_aliases.iter().map(|a| a.uri.clone()));
    for v in &d.versions {
        t.version_keys
            .insert(VersionKey::new(v.node_id, v.variant.clone()));
    }
    let new_edges: BTreeSet<EdgeId> = d.edges.iter().map(|e| e.edge_id).collect();
    let new_mentions: BTreeSet<MentionId> = d.mentions.iter().map(|m| m.mention_id).collect();
    for e in &d.edges {
        if inv.contains(&e.kind) {
            t.edge_endpoints.insert(e.src_node);
            t.edge_endpoints.extend(edge_dst(snap, e));
        }
        if let Some(m) = e.dst_mention {
            if !new_mentions.contains(&m) {
                t.referenced_mentions.insert(m);
            }
        }
    }
    let new_versions: BTreeSet<VersionId> = d.versions.iter().map(|v| v.version_id).collect();
    for s in &d.version_state {
        if new_versions.contains(&s.version_id) {
            continue;
        }
        t.changed_versions.insert(s.version_id);
        if let Some(r) = snap.version_content(s.version_id) {
            t.version_keys
                .insert(VersionKey::new(r.node_id, r.variant.clone()));
        }
    }
    for s in &d.edge_state {
        if new_edges.contains(&s.edge_id) {
            continue;
        }
        t.changed_edges.insert(s.edge_id);
        if let Some(r) = snap.edge_content(s.edge_id) {
            if inv.contains(&r.kind) {
                t.edge_endpoints.insert(r.src_node);
                t.edge_endpoints.extend(edge_dst(snap, &r));
            }
        }
    }
    for s in &d.mention_state {
        if !new_mentions.contains(&s.mention_id) {
            t.changed_mentions.insert(s.mention_id);
        }
    }
    t.changed_nodes
        .extend(d.node_state.iter().map(|s| s.node_id));
    for e in &d.erasures {
        match e.target_type.parse::<TargetType>() {
            Ok(TargetType::Version) => t.changed_versions.extend(VersionId::new(e.target_id)),
            Ok(TargetType::Edge) => t.changed_edges.extend(EdgeId::new(e.target_id)),
            Ok(TargetType::Mention) => t.changed_mentions.extend(MentionId::new(e.target_id)),
            Ok(TargetType::Node | TargetType::NodeAttrs) => {
                t.changed_nodes.extend(erasure_node(e.target_id));
            }
            Err(_) => {
                t.changed_nodes.extend(erasure_node(e.target_id));
                t.changed_versions.extend(VersionId::new(e.target_id));
                t.changed_edges.extend(EdgeId::new(e.target_id));
                t.changed_mentions.extend(MentionId::new(e.target_id));
            }
        }
    }
    if !d.withdrawals.is_empty() {
        let withdrawn: BTreeSet<&str> = d.withdrawals.iter().map(|w| w.batch_id.as_str()).collect();
        for b in &withdrawn {
            for v in SnapshotView::versions_created_by(snap, b) {
                t.changed_versions.insert(v);
                t.version_keys
                    .extend(snap.version_key(v).map(Cow::into_owned));
            }
        }
        for (e, _) in snap.edges() {
            if edge_created_batch(snap, e).is_some_and(|b| withdrawn.contains(b.as_str())) {
                t.changed_edges.insert(e);
            }
        }
    }
    t
}

/// Checks that every item of `txs` and `hashes` still has the state its
/// caller read: `conflict` with a detail (rule `expect_tx` or
/// `expect_state_hash`) for each one that does not.
pub(crate) fn check_preconditions(
    snap: &dyn SnapshotView,
    txs: impl IntoIterator<Item = (TargetType, u64, u64)>,
    hashes: &[StateHash],
) -> Result<()> {
    let mut details = Vec::new();
    let mut stale = |rule: &str, what: &str, t: TargetType, id: u64, cur: Option<String>, want| {
        let cur = cur.as_deref().unwrap_or("none");
        let msg = format!("{what} is {cur}, expected {want}");
        let target = json!({"type": crate::commit::target_type_name(t), "id": id});
        details.push(ErrorDetail::rule(rule, msg).with_target(target));
    };
    for (t, id, want) in txs {
        let cur = snap.state_tx(t, id).map(Tx::get);
        if cur != Some(want) {
            let cur = cur.map(|c| c.to_string());
            stale("expect_tx", "state tx", t, id, cur, want.to_string());
        }
    }
    for h in hashes {
        let cur = current_state_hash(snap, h.target_type, h.target_id);
        if cur != Some(h.state_hash) {
            let (cur, want) = (cur.map(|c| c.to_string()), h.state_hash.to_string());
            let rule = "expect_state_hash";
            stale(rule, "state hash", h.target_type, h.target_id, cur, want);
        }
    }
    if details.is_empty() {
        return Ok(());
    }
    Err(NormaError::with_details(
        ErrorCode::Conflict,
        "a precondition no longer holds",
        details,
    ))
}

/// Checks `req` against the head `head` (spec 03 §7 step 2). `head_snap`
/// is the state at `head`.
pub(crate) async fn check_conflicts(
    store: &DatabaseStore,
    req: &CommitRequest,
    head: &Manifest,
    head_snap: &dyn SnapshotView,
    pack: &DomainPack,
) -> Result<()> {
    if req.base_tx > head.tx {
        return Err(NormaError::invalid_request(format!(
            "request base_tx {} is beyond the head {}",
            req.base_tx, head.tx
        )));
    }
    if req.pack_sha256 != head.pack.sha256 {
        return Err(conflict(
            "pack_changed",
            format!(
                "the request was built with pack {} but the head runs pack {}",
                req.pack_sha256, head.pack.sha256
            ),
        ));
    }
    if req.layout_epoch != head.layout_epoch {
        return Err(conflict(
            "pack_changed",
            format!(
                "the request was built under layout epoch {} but the head is at {}",
                req.layout_epoch, head.layout_epoch
            ),
        ));
    }
    let mut t = req.base_tx.get() + 1;
    while t <= head.tx.get() {
        let tx = Tx::try_new(t)?;
        let (m, _) = store.read_manifest_arc(tx).await?;
        t += 1;
        if m.kind == CommitKind::Pack {
            return Err(conflict(
                "pack_changed",
                format!(
                    "the pack changed at tx {tx}, after the request's base {}",
                    req.base_tx
                ),
            ));
        }
        if !matches!(
            m.kind,
            CommitKind::Ingest | CommitKind::State | CommitKind::Erase | CommitKind::Rollback
        ) {
            continue;
        }
        let added: Vec<_> = m
            .segments
            .iter()
            .filter(|s| s.tx_max == tx && s.tx_min == tx)
            .cloned()
            .collect();
        for s in &added {
            let d = load_segment_data(store, s, LoadScope::Metadata).await?;
            let theirs = touch_set_of(&d, head_snap, pack);
            if theirs.intersects(&req.touch_set) {
                return Err(conflict(
                    "touch_set",
                    format!(
                        "commit {tx} (batch {:?}) touched keys this request touches; rebuild on the head",
                        m.batches.iter().map(ToString::to_string).collect::<Vec<_>>()
                    ),
                ));
            }
        }
    }
    let expect_txs = req.expect_txs.iter().map(|(t, id, tx)| (*t, *id, tx.get()));
    check_preconditions(head_snap, expect_txs, &[])?;
    if req.base_tx != head.tx {
        return Err(conflict(
            "stale_base",
            format!(
                "the request is stamped for tx {} but the head is {}; rebuild on the head",
                req.target_tx, head.tx
            ),
        ));
    }
    Ok(())
}
