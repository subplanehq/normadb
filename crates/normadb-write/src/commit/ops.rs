//! Committer operations beyond plain ingest: reviews, rollback, erasure,
//! pack changes, settings and compaction (spec 03 §8–§11, spec 08 §6).

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use crate::build::snapshot::MentionEntry;
use crate::build::{AssignedIds, CompactSnapshot, SegmentData, SnapshotView};
use normadb_canonical::{
    EdgeStateRow, ErasureRow, MentionStateRow, NodeStateRow, ReviewRow, VersionStateRow,
    WithdrawalRow,
};
use normadb_pack::{classify_pack_change, DomainPack, PackChangeResult};
use normadb_store::{LexicalFieldStats, Manifest, PackRef, SegmentEntry};
use normadb_types::{
    BatchId, CommitKind, DbSettings, ErrorCode, ErrorDetail, Identity, Lifecycle, NormaError,
    Permission, Result, ReviewId, SegmentId, Sha256, TargetType, Tx,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::commit::changelog::ChangeEntry;
use crate::commit::committer::{CommitOutcome, Committer, FactCommit, MainSegment};
use crate::commit::context::{edge_alive, node_kind, policy_of, version_alive};
use crate::commit::patches::materialize_patches;
use crate::commit::reviews::{evaluate, ReviewSubject};
use crate::commit::validate::ValidationMode;

/// One review in a `POST /reviews` request (spec 08 §6.4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewSubmission {
    /// What is reviewed.
    pub target_type: TargetType,
    /// The reviewed item.
    pub target_id: u64,
    /// `approve` or `reject`.
    pub verdict: String,
    /// Tier granted on approval (`None`: the item's current tier).
    #[serde(default)]
    pub tier: Option<String>,
    /// Free-form note.
    #[serde(default)]
    pub note: Option<String>,
}

/// A `POST /reviews` request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewsRequest {
    /// The reviews, recorded in this order.
    pub reviews: Vec<ReviewSubmission>,
    /// When true, every target whose review rules are now satisfied is
    /// moved to `verified` in the same commit.
    #[serde(default)]
    pub apply: bool,
}

/// What happened to one reviewed target.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewTargetOutcome {
    /// The target type.
    pub target_type: TargetType,
    /// The target.
    pub target_id: u64,
    /// Whether the target is verified (at the requested tier) after the
    /// commit.
    pub verified: bool,
    /// Further approvals the review rules need (0 when satisfied).
    pub remaining_approvals: u32,
    /// Whether a reject after the last state change blocks verification.
    pub blocked_by_reject: bool,
}

/// The result of `POST /reviews`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewsOutcome {
    /// The commit.
    pub tx: Tx,
    /// Its manifest hash.
    pub manifest_sha256: Sha256,
    /// The batch the commit recorded.
    pub batch_id: BatchId,
    /// IDs of the recorded reviews, in request order.
    pub review_ids: Vec<ReviewId>,
    /// One entry per distinct target, in first-mention order.
    pub targets: Vec<ReviewTargetOutcome>,
    /// State rows produced by triggers.
    pub triggered: u64,
}

fn require(identity: &Identity, p: Permission) -> Result<()> {
    if identity.permissions.contains(&p) || identity.permissions.contains(&Permission::Admin) {
        Ok(())
    } else {
        Err(NormaError::new(
            ErrorCode::Forbidden,
            format!("{} lacks the {p:?} permission", identity.principal),
        ))
    }
}

fn tt_name(t: TargetType) -> &'static str {
    crate::commit::target_type_name(t)
}

fn conflict(rule: &str, msg: impl Into<String>, target: serde_json::Value) -> NormaError {
    let msg = msg.into();
    NormaError::with_details(
        ErrorCode::Conflict,
        msg.clone(),
        vec![ErrorDetail::rule(rule, msg).with_target(target)],
    )
}

/// Current lifecycle, tier, author, kind and last state tx of an item.
struct ItemInfo {
    lifecycle: Lifecycle,
    tier: String,
    author: String,
    kind: Option<String>,
    state_tx: Option<Tx>,
}

fn item_info(snap: &dyn SnapshotView, t: TargetType, id: u64) -> Option<ItemInfo> {
    match t {
        TargetType::Version => {
            let vid = normadb_types::VersionId::new(id)?;
            let e = snap.version(vid)?;
            let row = e.row()?;
            let s = e.state()?;
            if !version_alive(snap, vid) {
                return None;
            }
            Some(ItemInfo {
                lifecycle: s.lifecycle,
                tier: s.tier.clone(),
                author: row.author().to_owned(),
                kind: node_kind(snap, row.node_id).map(Cow::into_owned),
                state_tx: Some(s.tx),
            })
        }
        TargetType::Edge => {
            let eid = normadb_types::EdgeId::new(id)?;
            let e = snap.edge(eid)?;
            let row = e.row()?;
            let s = e.state()?;
            if !edge_alive(snap, eid) {
                return None;
            }
            Some(ItemInfo {
                lifecycle: s.lifecycle,
                tier: s.tier.clone(),
                author: row.author().to_owned(),
                kind: Some(row.kind.clone()),
                state_tx: Some(s.tx),
            })
        }
        TargetType::Mention => {
            let mid = normadb_types::MentionId::new(id)?;
            let e = snap.mention(mid)?;
            let row = e.row()?;
            let s = e.state()?;
            if snap.is_erased(TargetType::Mention, id)
                || crate::commit::context::mention_created_batch(snap, mid)
                    .is_some_and(|b| snap.is_withdrawn(&b))
            {
                return None;
            }
            Some(ItemInfo {
                lifecycle: s.lifecycle,
                tier: String::new(),
                author: row.author().to_owned(),
                kind: row.expected_kind.clone(),
                state_tx: Some(s.tx),
            })
        }
        TargetType::Node | TargetType::NodeAttrs => None,
    }
}

/// Whether a tier of rank `have` satisfies a requested tier.
fn tier_ok(pack: &DomainPack, have: &str, want: &str) -> bool {
    match (pack.tier_by_name(have), pack.tier_by_name(want)) {
        (Some(h), Some(w)) => h >= w,
        _ => have == want,
    }
}

impl Committer {
    /// Records reviews (spec 08 §6.4) and, with `apply`, verifies every
    /// target whose review rules they satisfy. Requires the `review`
    /// permission. The commit is a `state` commit and runs triggers.
    ///
    /// # Errors
    ///
    /// `forbidden` without the `review` permission, `invalid_request` for
    /// an empty request or an unknown verdict, `not_found` for a missing
    /// target, `not_committer` when fenced out, and the errors of the
    /// commit.
    pub async fn submit_reviews(
        &self,
        request: ReviewsRequest,
        identity: &Identity,
    ) -> Result<ReviewsOutcome> {
        Box::pin(self.reviews_commit(request, identity, false)).await
    }

    /// [`submit_reviews`](Self::submit_reviews) committed through the
    /// write-ahead log (spec 03 §7.3): the commit adds a WAL entry instead
    /// of a segment.
    ///
    /// # Errors
    ///
    /// The errors of [`submit_reviews`](Self::submit_reviews), and
    /// `unavailable` (rule `wal_backpressure`) when the log is full.
    pub async fn submit_reviews_wal(
        &self,
        request: ReviewsRequest,
        identity: &Identity,
    ) -> Result<ReviewsOutcome> {
        Box::pin(self.reviews_commit(request, identity, true)).await
    }

    async fn reviews_commit(
        &self,
        request: ReviewsRequest,
        identity: &Identity,
        force_wal: bool,
    ) -> Result<ReviewsOutcome> {
        require(identity, Permission::Review)?;
        if request.reviews.is_empty() {
            return Err(NormaError::invalid_request("no reviews"));
        }
        let mut st = self.lock().await;
        let (head, sha) = self.load_head(&mut st).await?;
        let store = &**self.store();
        let pack = store.read_pack(&head.pack).await?;
        let pre = self.head_snapshot(&mut st, &head, sha).await?;
        let tx = head
            .tx
            .checked_next()
            .ok_or_else(|| NormaError::invalid_request("tx overflow"))?;
        let batch_id = BatchId::generate();
        let mut data = SegmentData::default();
        let mut review_ids = Vec::with_capacity(request.reviews.len());
        data.reviews.reserve(request.reviews.len());
        let mut order: Vec<(TargetType, u64)> = Vec::new();
        let mut seen: BTreeSet<(TargetType, u64)> = BTreeSet::new();
        for (next_review, r) in (head.next.review_id..).zip(&request.reviews) {
            if r.verdict != "approve" && r.verdict != "reject" {
                return Err(NormaError::invalid_request(format!(
                    "verdict {:?} is neither approve nor reject",
                    r.verdict
                )));
            }
            if item_info(&*pre, r.target_type, r.target_id).is_none() {
                return Err(NormaError::new(
                    ErrorCode::NotFound,
                    format!("{} {} does not exist", tt_name(r.target_type), r.target_id),
                ));
            }
            let id = ReviewId::new(next_review)
                .ok_or_else(|| NormaError::invalid_request("review ID overflow"))?;
            review_ids.push(id);
            data.reviews.push(ReviewRow {
                review_id: id,
                target_type: tt_name(r.target_type).to_owned(),
                target_id: r.target_id,
                principal: identity.principal.clone(),
                principal_class: identity.principal_class.clone(),
                verdict: r.verdict.clone(),
                tier: r.tier.clone(),
                note: r.note.clone(),
                tx,
            });
            if seen.insert((r.target_type, r.target_id)) {
                order.push((r.target_type, r.target_id));
            }
        }

        let mut targets = Vec::with_capacity(order.len());
        let mut state_changes = 0u64;
        for &(t, id) in &order {
            let info =
                item_info(&*pre, t, id).ok_or_else(|| NormaError::corrupt("target vanished"))?;
            let requested = request
                .reviews
                .iter()
                .filter(|r| r.target_type == t && r.target_id == id && r.verdict == "approve")
                .find_map(|r| r.tier.clone());
            let want = requested.unwrap_or_else(|| info.tier.clone());
            let already = info.lifecycle == Lifecycle::Verified
                && (t == TargetType::Mention || tier_ok(&pack, &info.tier, &want));
            if already {
                targets.push(ReviewTargetOutcome {
                    target_type: t,
                    target_id: id,
                    verified: true,
                    remaining_approvals: 0,
                    blocked_by_reject: false,
                });
                continue;
            }
            let existing = pre.reviews(t, id);
            let mut all: Vec<&ReviewRow> = existing.iter().collect();
            all.extend(
                data.reviews
                    .iter()
                    .filter(|r| r.target_type == tt_name(t) && r.target_id == id),
            );
            let subject = ReviewSubject {
                target_type: t,
                kind: info.kind.as_deref(),
                author: &info.author,
                tier: if t == TargetType::Mention { "" } else { &want },
                last_state_tx: info.state_tx,
            };
            let eval = evaluate(&pack, &subject, &all);
            let can = info.lifecycle == Lifecycle::Verified
                || info.lifecycle.can_transition_to(Lifecycle::Verified);
            let verify = request.apply && eval.satisfied && can;
            if verify {
                state_changes += 1;
                let bid = batch_id.as_str().to_owned();
                match t {
                    TargetType::Version => {
                        let vid = normadb_types::VersionId::new(id)
                            .ok_or_else(|| NormaError::corrupt("id"))?;
                        let s = pre
                            .version_state(vid)
                            .ok_or_else(|| NormaError::corrupt("state"))?;
                        data.version_state.push(VersionStateRow {
                            tx,
                            lifecycle: Lifecycle::Verified,
                            tier: want.clone(),
                            correction: None,
                            batch_id: bid,
                            state_note: None,
                            ..s.into_owned()
                        });
                    }
                    TargetType::Edge => {
                        let eid = normadb_types::EdgeId::new(id)
                            .ok_or_else(|| NormaError::corrupt("id"))?;
                        let s = pre
                            .edge_state(eid)
                            .ok_or_else(|| NormaError::corrupt("state"))?;
                        data.edge_state.push(EdgeStateRow {
                            tx,
                            lifecycle: Lifecycle::Verified,
                            tier: want.clone(),
                            correction: None,
                            batch_id: bid,
                            state_note: None,
                            ..s.into_owned()
                        });
                    }
                    TargetType::Mention => {
                        let mid = normadb_types::MentionId::new(id)
                            .ok_or_else(|| NormaError::corrupt("id"))?;
                        let s = pre
                            .mention_state(mid)
                            .ok_or_else(|| NormaError::corrupt("state"))?;
                        data.mention_state.push(MentionStateRow {
                            tx,
                            lifecycle: Lifecycle::Verified,
                            batch_id: bid,
                            ..s.into_owned()
                        });
                    }
                    TargetType::Node | TargetType::NodeAttrs => {
                        return Err(NormaError::invalid_request(format!(
                            "{t} targets are not reviewable"
                        )));
                    }
                }
            }
            targets.push(ReviewTargetOutcome {
                target_type: t,
                target_id: id,
                verified: verify,
                remaining_approvals: if eval.satisfied {
                    0
                } else {
                    eval.remaining.max(1)
                },
                blocked_by_reject: eval.blocked_by_reject,
            });
        }
        drop(pre);
        let n_reviews = u64::try_from(data.reviews.len()).unwrap_or(u64::MAX);
        let fc = FactCommit {
            kind: CommitKind::State,
            batch_id: batch_id.as_str().to_owned(),
            batches: vec![batch_id.clone()],
            main: MainSegment::Fresh { data },
            mode: ValidationMode::Full,
            reservation: None,
            added_counts: BTreeMap::from([("reviews".to_owned(), n_reviews)]),
            state_change_count: state_changes,
            extra_summary: BTreeMap::new(),
            cause: "request",
            extra_changes: Vec::new(),
            run_triggers: true,
            wal: force_wal,
        };
        let r = Box::pin(self.commit_facts(&mut st, &head, sha, fc)).await?;
        drop(st);
        Ok(ReviewsOutcome {
            tx: r.manifest.tx,
            manifest_sha256: r.sha,
            batch_id,
            review_ids,
            targets,
            triggered: r.triggered,
        })
    }

    /// Withdraws committed batches (spec 03 §10). Items a listed batch
    /// created become invisible (withdrawn); state changes a listed batch
    /// made to older items are undone by restoring, at the new commit, the
    /// state row that preceded the batch's first change. A later change by a
    /// batch that is not listed makes the rollback a `conflict` (rule
    /// `rollback_conflict`): roll back the later batch too, or not at all.
    ///
    /// K7, pack invariants and triggers are not applied: a rollback returns
    /// items to states that were already accepted.
    ///
    /// # Errors
    ///
    /// `forbidden` without the `write` permission, `invalid_request` for no
    /// batches or an already withdrawn batch, `not_found` for a batch that
    /// was never committed, `conflict` (rule `rollback_conflict`) when a
    /// later batch changed restored items, `not_committer` when fenced out,
    /// and the errors of the commit.
    pub async fn commit_rollback(
        &self,
        batch_ids: &[BatchId],
        purge: bool,
        reason: &str,
        identity: &Identity,
    ) -> Result<CommitOutcome> {
        let force_wal = false;
        require(identity, Permission::Write)?;
        if batch_ids.is_empty() {
            return Err(NormaError::invalid_request("no batches to roll back"));
        }
        let mut st = self.lock().await;
        let (head, sha) = self.load_head(&mut st).await?;
        let store = &**self.store();
        let listed: BTreeSet<String> = batch_ids.iter().map(|b| b.as_str().to_owned()).collect();

        let mut batch_tx: BTreeMap<String, Tx> = BTreeMap::new();
        let mut t = Some(head.tx);
        while let Some(cur) = t {
            if batch_tx.len() == listed.len() {
                break;
            }
            let (m, _) = store.read_manifest_arc(cur).await?;
            for b in &m.batches {
                if listed.contains(b.as_str()) {
                    batch_tx.entry(b.as_str().to_owned()).or_insert(m.tx);
                }
            }
            t = Tx::new(cur.get() - 1);
        }
        for b in &listed {
            if !batch_tx.contains_key(b) {
                return Err(NormaError::new(
                    ErrorCode::NotFound,
                    format!("batch {b} was never committed"),
                ));
            }
        }
        let pre = self.head_snapshot(&mut st, &head, sha).await?;
        for b in &listed {
            if pre.is_withdrawn(b) {
                return Err(NormaError::invalid_request(format!(
                    "batch {b} is already withdrawn"
                )));
            }
        }
        let tx = head
            .tx
            .checked_next()
            .ok_or_else(|| NormaError::invalid_request("tx overflow"))?;
        let rb = BatchId::generate();
        let rbs = rb.as_str().to_owned();
        let mut data = SegmentData::default();
        let mut extra = Vec::new();
        let mut errors = Vec::new();

        let scope = Scope {
            listed,
            withdrawn: pre.withdrawals().map(|w| w.batch_id.clone()).collect(),
            rollback_txs: pre.withdrawals().map(|w| w.tx).collect(),
        };
        let mut state_changes = 0u64;
        for (id, e) in pre.versions() {
            let ctx = e.row().map(|r| r.created_tx);
            match plan(
                &e.states,
                ctx,
                |s: &VersionStateRow| &s.batch_id,
                |s| s.tx,
                &scope,
            ) {
                Ok(Plan::Restore(i)) => {
                    state_changes += 1;
                    data.version_state.push(VersionStateRow {
                        tx,
                        correction: None,
                        batch_id: rbs.clone(),
                        state_note: None,
                        ..e.states[i].row.clone()
                    });
                }
                Ok(Plan::Created) => {
                    let b = e.states[0].row.batch_id.clone();
                    let uri = e
                        .row()
                        .and_then(|v| pre.node(v.node_id))
                        .map(|n| n.row.uri.clone());
                    extra.push(withdraw_entry("version", id.get(), uri, &b));
                }
                Ok(Plan::Untouched | Plan::FirstListed) => {}
                Err(m) => errors.push(
                    ErrorDetail::rule("rollback_conflict", m)
                        .with_target(json!({"type": "version", "id": id.get()})),
                ),
            }
        }
        for (id, e) in pre.edges() {
            let ctx = e.row().map(|r| r.created_tx);
            match plan(
                &e.states,
                ctx,
                |s: &EdgeStateRow| &s.batch_id,
                |s| s.tx,
                &scope,
            ) {
                Ok(Plan::Restore(i)) => {
                    state_changes += 1;
                    data.edge_state.push(EdgeStateRow {
                        tx,
                        correction: None,
                        batch_id: rbs.clone(),
                        state_note: None,
                        ..e.states[i].row.clone()
                    });
                }
                Ok(Plan::Created) => {
                    let b = e.states[0].row.batch_id.clone();
                    let uri = e
                        .row()
                        .and_then(|x| pre.node(x.src_node))
                        .map(|n| n.row.uri.clone());
                    extra.push(withdraw_entry("edge", id.get(), uri, &b));
                }
                Ok(Plan::Untouched | Plan::FirstListed) => {}
                Err(m) => errors.push(
                    ErrorDetail::rule("rollback_conflict", m)
                        .with_target(json!({"type": "edge", "id": id.get()})),
                ),
            }
        }
        for (m, e) in live_mentions(&*pre) {
            let ctx = e.row().map(|r| r.created_tx);
            match plan(
                &e.states,
                ctx,
                |s: &MentionStateRow| &s.batch_id,
                |s| s.tx,
                &scope,
            ) {
                Ok(Plan::Restore(i)) => {
                    state_changes += 1;
                    data.mention_state.push(MentionStateRow {
                        tx,
                        batch_id: rbs.clone(),
                        ..e.states[i].row.clone()
                    });
                }
                Ok(Plan::Created) => {
                    let b = e.states[0].row.batch_id.clone();
                    extra.push(withdraw_entry("mention", m.get(), None, &b));
                }
                Ok(Plan::Untouched | Plan::FirstListed) => {}
                Err(msg) => errors.push(
                    ErrorDetail::rule("rollback_conflict", msg)
                        .with_target(json!({"type": "mention", "id": m.get()})),
                ),
            }
        }
        let txs: BTreeMap<Tx, &str> = batch_tx.iter().map(|(b, t)| (*t, b.as_str())).collect();
        for n in pre.nodes() {
            let created_by = txs.get(&n.row.created_tx);
            match plan(
                &n.states,
                None,
                |s: &NodeStateRow| &s.batch_id,
                |s| s.tx,
                &scope,
            ) {
                Ok(Plan::Restore(i)) => {
                    data.node_state.push(NodeStateRow {
                        tx,
                        batch_id: rbs.clone(),
                        ..n.states[i].row.clone()
                    });
                }
                Ok(Plan::FirstListed) if created_by.is_none() => {
                    data.node_state.push(NodeStateRow {
                        node_id: n.row.node_id,
                        tx,
                        redirect_to: None,
                        batch_id: rbs.clone(),
                    });
                }
                Ok(_) => {}
                Err(m) => errors.push(
                    ErrorDetail::rule("rollback_conflict", m)
                        .with_target(json!({"type": "node", "id": n.row.node_id.get()})),
                ),
            }
            if let Some(b) = created_by {
                extra.push(withdraw_entry(
                    "node",
                    u64::from(n.row.node_id.get()),
                    Some(n.row.uri.clone()),
                    b,
                ));
            }
        }
        if !errors.is_empty() {
            return Err(NormaError::with_details(
                ErrorCode::Conflict,
                "a later batch changed items the rollback would restore",
                errors,
            ));
        }
        let listed = scope.listed;
        data.withdrawals.reserve(listed.len());
        for b in &listed {
            data.withdrawals.push(WithdrawalRow {
                batch_id: b.clone(),
                tx,
                principal: identity.principal.clone(),
                reason: reason.to_owned(),
                purge,
            });
        }
        drop(pre);
        let fc = FactCommit {
            kind: CommitKind::Rollback,
            batch_id: rbs,
            batches: vec![rb.clone()],
            main: MainSegment::Fresh { data },
            mode: ValidationMode::Rollback,
            reservation: None,
            added_counts: BTreeMap::new(),
            state_change_count: state_changes,
            extra_summary: BTreeMap::from([
                (
                    "withdrawn".to_owned(),
                    json!(listed.iter().collect::<Vec<_>>()),
                ),
                ("purge".to_owned(), json!(purge)),
            ]),
            cause: "rollback",
            extra_changes: extra,
            run_triggers: false,
            wal: force_wal,
        };
        let r = Box::pin(self.commit_facts(&mut st, &head, sha, fc)).await?;
        drop(st);
        Ok(CommitOutcome {
            batch_id: rb,
            tx: r.manifest.tx,
            manifest_sha256: r.sha,
            kind: r.manifest.kind,
            assigned: AssignedIds::default(),
            triggered: r.triggered,
            segments: r.segments,
        })
    }

    /// Erases items (spec 03 §11, W9): records an erasure row per target,
    /// plus every mention anchored in an erased version and, for a `node`
    /// target, its versions, incident edges and resolved mentions. Erased items become
    /// invisible at the commit (`gone = 1` in the state patches of their
    /// segments). With `immediate`, the summary asks garbage collection to
    /// remove the bytes without waiting for retention. Requires the `erase`
    /// permission.
    ///
    /// # Errors
    ///
    /// `forbidden` without the `erase` permission, `invalid_request` for no
    /// targets or an already erased target, `not_found` for a missing
    /// target, `not_committer` when fenced out, and the errors of the
    /// commit.
    pub async fn commit_erase(
        &self,
        targets: &[(TargetType, u64)],
        reason: &str,
        immediate: bool,
        identity: &Identity,
    ) -> Result<CommitOutcome> {
        Box::pin(self.erase_commit(targets, reason, immediate, identity, false)).await
    }

    /// [`commit_erase`](Self::commit_erase) committed through the
    /// write-ahead log (spec 03 §7.3, §11): the erasure rows become a WAL
    /// entry, and maintenance flushes every entry holding an erased item
    /// first (decision D28).
    ///
    /// # Errors
    ///
    /// The errors of [`commit_erase`](Self::commit_erase), and
    /// `unavailable` (rule `wal_backpressure`) when the log is full.
    pub async fn commit_erase_wal(
        &self,
        targets: &[(TargetType, u64)],
        reason: &str,
        immediate: bool,
        identity: &Identity,
    ) -> Result<CommitOutcome> {
        Box::pin(self.erase_commit(targets, reason, immediate, identity, true)).await
    }

    async fn erase_commit(
        &self,
        targets: &[(TargetType, u64)],
        reason: &str,
        immediate: bool,
        identity: &Identity,
        force_wal: bool,
    ) -> Result<CommitOutcome> {
        require(identity, Permission::Erase)?;
        if targets.is_empty() {
            return Err(NormaError::invalid_request("nothing to erase"));
        }
        let mut st = self.lock().await;
        let (head, sha) = self.load_head(&mut st).await?;
        let pre = self.head_snapshot(&mut st, &head, sha).await?;
        let tx = head
            .tx
            .checked_next()
            .ok_or_else(|| NormaError::invalid_request("tx overflow"))?;
        let mut all: BTreeSet<(TargetType, u64)> = BTreeSet::new();
        for &(t, id) in targets {
            if !pre.exists(t, id) {
                return Err(NormaError::new(
                    ErrorCode::NotFound,
                    format!("{} {id} does not exist", tt_name(t)),
                ));
            }
            if pre.is_erased(t, id) {
                return Err(NormaError::invalid_request(format!(
                    "{} {id} is already erased",
                    tt_name(t)
                )));
            }
            all.insert((t, id));
        }
        let closure = crate::build::erasure_closure(&*pre, &all, true);
        all.extend(closure);
        let batch = BatchId::generate();
        let mut data = SegmentData::default();
        data.erasures.reserve(all.len());
        for &(t, id) in &all {
            data.erasures.push(ErasureRow {
                target_type: tt_name(t).to_owned(),
                target_id: id,
                tx,
                reason: reason.to_owned(),
                principal: identity.principal.clone(),
            });
        }
        drop(pre);
        let mut extra = BTreeMap::new();
        if immediate {
            extra.insert(
                "immediate_erasures".to_owned(),
                json!(all
                    .iter()
                    .map(|(t, id)| json!({"type": tt_name(*t), "id": id}))
                    .collect::<Vec<_>>()),
            );
        }
        let n = u64::try_from(all.len()).unwrap_or(u64::MAX);
        let fc = FactCommit {
            kind: CommitKind::Erase,
            batch_id: batch.as_str().to_owned(),
            batches: vec![batch.clone()],
            main: MainSegment::Fresh { data },
            mode: ValidationMode::Erase,
            reservation: None,
            added_counts: BTreeMap::from([("erasures".to_owned(), n)]),
            state_change_count: 0,
            extra_summary: extra,
            cause: "request",
            extra_changes: Vec::new(),
            run_triggers: false,
            wal: force_wal,
        };
        let r = Box::pin(self.commit_facts(&mut st, &head, sha, fc)).await?;
        drop(st);
        Ok(CommitOutcome {
            batch_id: batch,
            tx: r.manifest.tx,
            manifest_sha256: r.sha,
            kind: r.manifest.kind,
            assigned: AssignedIds::default(),
            triggered: 0,
            segments: r.segments,
        })
    }

    /// Changes the Domain Pack (spec 05 §11). A forbidden change is
    /// `pack_change_forbidden`. An online change commits the new pack
    /// reference. A layout change needs `rebuilt_segments`, one entry per
    /// live segment with its index sidecars rebuilt for the new pack at
    /// `layout_epoch + 1`; the commit swaps them in, replaces the lexical
    /// statistics (if given) and rewrites every state patch for the new
    /// layout epoch.
    ///
    /// # Errors
    ///
    /// `pack_change_forbidden` for a forbidden change, `invalid_request`
    /// when the rebuilt segments are missing, superfluous or do not cover
    /// exactly the live segments, `not_committer` when fenced out, and store
    /// errors.
    pub async fn commit_pack_change(
        &self,
        new_pack: &DomainPack,
        rebuilt_segments: Option<Vec<SegmentEntry>>,
        new_lexical_stats: Option<BTreeMap<String, LexicalFieldStats>>,
    ) -> Result<(Manifest, Sha256)> {
        let mut st = self.lock().await;
        let (head, sha) = self.load_head(&mut st).await?;
        if !head.wal.is_empty() {
            return Err(crate::commit::wal_commit::wal_flush_required(format!(
                "the write-ahead log holds {} entries; flush it before changing the pack",
                head.wal.len()
            )));
        }
        let store = &**self.store();
        let old = store.read_pack(&head.pack).await?;
        let class = classify_pack_change(&old, new_pack)?;
        let path = store.write_pack_if_absent(new_pack).await?;
        let mut m = self.successor(&head, sha, CommitKind::Pack)?;
        m.pack = PackRef {
            id: new_pack.id().to_owned(),
            version: new_pack.version().to_owned(),
            sha256: new_pack.hash(),
            path,
        };
        if let PackChangeResult::Layout { .. } = class {
            let rebuilt = rebuilt_segments.ok_or_else(|| {
                NormaError::invalid_request("a layout pack change needs rebuilt segments")
            })?;
            let mut by_id: BTreeMap<SegmentId, SegmentEntry> =
                rebuilt.into_iter().map(|e| (e.id, e)).collect();
            let live: BTreeSet<SegmentId> = head.segments.iter().map(|s| s.id).collect();
            if by_id.len() != live.len() || !live.iter().all(|id| by_id.contains_key(id)) {
                return Err(NormaError::invalid_request(
                    "rebuilt segments must cover exactly the live segments",
                ));
            }
            m.layout_epoch = head
                .layout_epoch
                .checked_next()
                .ok_or_else(|| NormaError::invalid_request("layout epoch overflow"))?;
            let mut segments = Vec::with_capacity(head.segments.len());
            for s in &head.segments {
                let rebuilt = by_id.remove(&s.id).ok_or_else(|| {
                    NormaError::invalid_request(
                        "rebuilt segments must cover exactly the live segments",
                    )
                })?;
                let mut e = s.clone();
                e.index = rebuilt.index;
                e.zone = rebuilt.zone;
                segments.push(e);
            }
            let affected: BTreeSet<SegmentId> = head
                .segments
                .iter()
                .filter(|s| s.patch.is_some())
                .map(|s| s.id)
                .collect();
            if !affected.is_empty() {
                let head_snap = self.head_snapshot(&mut st, &head, sha).await?;
                let mut post = CompactSnapshot::clone(&head_snap);
                drop(head_snap);
                post.set_supersession_policy(policy_of(new_pack));
                post.advance_as_of(m.tx)?;
                materialize_patches(
                    store,
                    new_pack,
                    m.layout_epoch,
                    &post,
                    &mut segments,
                    &affected,
                    m.tx,
                )
                .await?;
            }
            m.segments = segments;
            if let Some(stats) = new_lexical_stats {
                m.lexical_stats = stats;
            }
            m.summary
                .extra
                .insert("layout_change".to_owned(), json!(true));
        } else if rebuilt_segments.is_some() {
            return Err(NormaError::invalid_request(
                "an online pack change takes no rebuilt segments",
            ));
        }
        let sha = self.finish_commit(&mut st, &mut m, None).await?;
        drop(st);
        Ok((m, sha))
    }

    /// Replaces the database settings (spec 07 §1).
    ///
    /// # Errors
    ///
    /// `not_committer` when fenced out, and the errors of the commit.
    pub async fn commit_settings(&self, settings: DbSettings) -> Result<(Manifest, Sha256)> {
        let mut st = self.lock().await;
        let (head, sha) = self.load_head(&mut st).await?;
        let mut m = self.successor(&head, sha, CommitKind::Settings)?;
        m.settings = settings;
        let sha = self.finish_commit(&mut st, &mut m, None).await?;
        drop(st);
        Ok((m, sha))
    }

    /// Swaps compacted segments in (spec 03 §8, spec 07 §3). The removed
    /// segments must be live with `tx_max <= base_tx`; the added segments
    /// must be new, with IDs below `next.segment_id` (reserved earlier).
    /// State patches are computed for the added segments; there is no
    /// change log because no fact changes.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a `base_tx` beyond the head, no removed
    /// segment or an added segment that is live or unreserved, `conflict`
    /// (rules `compaction_base`, `compaction_removed`) for removed segments
    /// that are too new or not live, `not_committer` when fenced out, and
    /// store errors.
    pub async fn commit_compaction(
        &self,
        base_tx: Tx,
        removed_segment_ids: &[SegmentId],
        added_segments: Vec<SegmentEntry>,
        new_lexical_stats: Option<BTreeMap<String, LexicalFieldStats>>,
    ) -> Result<(Manifest, Sha256)> {
        let mut st = self.lock().await;
        let (head, sha) = self.load_head(&mut st).await?;
        if !head.wal.is_empty() {
            return Err(crate::commit::wal_commit::wal_flush_required(format!(
                "the write-ahead log holds {} entries; flush it before compacting segments",
                head.wal.len()
            )));
        }
        let store = &**self.store();
        if base_tx > head.tx {
            return Err(NormaError::invalid_request("base_tx is beyond the head"));
        }
        let removed: BTreeSet<SegmentId> = removed_segment_ids.iter().copied().collect();
        if removed.is_empty() {
            return Err(NormaError::invalid_request("compaction removes no segment"));
        }
        for id in &removed {
            match head.segment(*id) {
                Some(s) if s.tx_max <= base_tx => {}
                Some(_) => {
                    return Err(conflict(
                        "compaction_base",
                        format!("segment {id} is newer than base_tx {base_tx}"),
                        json!({"segment": id.to_string()}),
                    ))
                }
                None => {
                    return Err(conflict(
                        "compaction_removed",
                        format!("segment {id} is not live"),
                        json!({"segment": id.to_string()}),
                    ))
                }
            }
        }
        for s in &added_segments {
            if head.segment(s.id).is_some() || s.id.get() >= head.next.segment_id {
                return Err(NormaError::invalid_request(format!(
                    "added segment {} is live or was never reserved",
                    s.id
                )));
            }
        }
        let mut m = self.successor(&head, sha, CommitKind::Compaction)?;
        let mut segments: Vec<SegmentEntry> = head
            .segments
            .iter()
            .filter(|s| !removed.contains(&s.id))
            .cloned()
            .collect();
        let added_ids: BTreeSet<SegmentId> = added_segments.iter().map(|s| s.id).collect();
        let post =
            Box::pin(self.compacted_head(&mut st, &head, sha, m.tx, &removed, &added_segments))
                .await?;
        segments.extend(added_segments);
        segments.sort_by_key(|s| s.id);
        let pack = store.read_pack(&head.pack).await?;
        materialize_patches(
            store,
            &pack,
            head.layout_epoch,
            post.snapshot(),
            &mut segments,
            &added_ids,
            m.tx,
        )
        .await?;
        m.segments = segments;
        if let Some(stats) = new_lexical_stats {
            m.lexical_stats = stats;
        }
        m.summary.extra.insert(
            "compaction".to_owned(),
            json!({
                "base_tx": base_tx,
                "removed": removed.iter().map(ToString::to_string).collect::<Vec<_>>(),
                "added": added_ids.iter().map(ToString::to_string).collect::<Vec<_>>(),
            }),
        );
        let sha = self.finish_commit(&mut st, &mut m, None).await?;
        self.install_compacted(&mut st, m.tx, sha, post).await;
        drop(st);
        Ok((m, sha))
    }
}

struct Scope {
    listed: BTreeSet<String>,
    withdrawn: BTreeSet<String>,
    rollback_txs: BTreeSet<Tx>,
}

enum Plan {
    Untouched,
    FirstListed,
    Created,
    Restore(usize),
}

/// Every mention with a content row in a live segment, ascending by ID.
fn live_mentions(
    snap: &dyn SnapshotView,
) -> impl Iterator<Item = (normadb_types::MentionId, Cow<'_, MentionEntry>)> + '_ {
    snap.mentions().filter(|(_, e)| e.content.is_some())
}

/// One generic rollback pass over the states of an item: where a listed
/// batch first changed it, or an error naming a later unlisted change.
fn plan<S>(
    states: &[crate::build::snapshot::Located<S>],
    created_tx: Option<Tx>,
    batch: impl Fn(&S) -> &str,
    tx_of: impl Fn(&S) -> Tx,
    sc: &Scope,
) -> std::result::Result<Plan, String> {
    let Some(first) = states
        .iter()
        .position(|s| sc.listed.contains(batch(&s.row)))
    else {
        return Ok(Plan::Untouched);
    };
    if let Some(later) = states[first..].iter().find(|s| {
        let b = batch(&s.row);
        !sc.listed.contains(b)
            && !sc.withdrawn.contains(b)
            && !sc.rollback_txs.contains(&tx_of(&s.row))
    }) {
        return Err(format!(
            "batch {} changed it later (tx {})",
            batch(&later.row),
            tx_of(&later.row)
        ));
    }
    if first == 0 && created_tx.is_some_and(|c| tx_of(&states[0].row) == c) {
        Ok(Plan::Created)
    } else if first == 0 {
        Ok(Plan::FirstListed)
    } else {
        Ok(Plan::Restore(first - 1))
    }
}

fn withdraw_entry(
    entity: &'static str,
    id: u64,
    uri: Option<String>,
    batch_id: &str,
) -> ChangeEntry {
    ChangeEntry {
        op: "withdraw",
        entity,
        id,
        uri,
        batch_id: batch_id.to_owned(),
        cause: "rollback".to_owned(),
    }
}
