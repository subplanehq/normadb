//! Committer operations beyond plain ingest: rollback, pack changes,
//! settings and compaction (spec 03 §8–§10, spec 08 §6).

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use crate::build::snapshot::MentionEntry;
use crate::build::{AssignedIds, SegmentData, SnapshotView};
use normadb_canonical::{
    EdgeStateRow, MentionStateRow, NodeStateRow, VersionStateRow, WithdrawalRow,
};
use normadb_store::{Manifest, SegmentEntry};
use normadb_types::{
    BatchId, CommitKind, DbSettings, ErrorCode, ErrorDetail, Identity, NormaError, Permission,
    Result, SegmentId, Sha256, Tx,
};
use serde_json::json;

use crate::commit::changelog::ChangeEntry;
use crate::commit::committer::{CommitOutcome, Committer, FactCommit, MainSegment};
use crate::commit::patches::materialize_patches;
use crate::commit::validate::ValidationMode;
use crate::commit::wal_commit::LexicalStatsDelta;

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

fn conflict(rule: &str, msg: impl Into<String>, target: serde_json::Value) -> NormaError {
    let msg = msg.into();
    NormaError::with_details(
        ErrorCode::Conflict,
        msg.clone(),
        vec![ErrorDetail::rule(rule, msg).with_target(target)],
    )
}

impl Committer {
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
            extra_changes: extra,
            run_triggers: false,
        };
        let r = Box::pin(self.commit_facts(&mut st, &head, sha, fc)).await?;
        drop(st);
        Ok(CommitOutcome {
            batch_id: rb,
            tx: r.tx,
            manifest_sha256: r.sha,
            kind: r.kind,
            idempotent_replay: false,
            assigned: AssignedIds::default(),
            triggered: r.triggered,
            segments: r.segments,
        })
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

    /// Swaps compacted segments in (spec 03 §8, spec 07 §3), built from the
    /// state of the commit `base`. The removed segments must be live with
    /// `tx_max <= base.tx`; the added segments must be new, with IDs below
    /// `next.segment_id` (reserved earlier), and the head must still have
    /// the pack and layout epoch their sidecars were built under.
    /// State patches are computed for the added segments; there is no
    /// change log because no fact changes. `stats` is applied to the
    /// `lexical_stats` of the head the commit lands on, so the totals of a
    /// commit made during the build are kept. The write-ahead log stays as
    /// it is: the patches of the added segments hold every change its
    /// entries make to their rows, and a delta patch naming a removed
    /// segment no longer applies.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a `base` beyond the head, no removed segment
    /// or an added segment that is live or unreserved, `conflict` (rules
    /// `compaction_base`, `compaction_removed`) for removed segments that
    /// are too new or not live, `conflict` (rule `pack_changed`, cured by a
    /// new build) when the pack or layout epoch changed after `base`,
    /// `not_committer` when fenced out, and store errors.
    pub async fn commit_compaction(
        &self,
        base: &Manifest,
        removed_segment_ids: &[SegmentId],
        added_segments: Vec<SegmentEntry>,
        stats: &LexicalStatsDelta,
    ) -> Result<(Manifest, Sha256)> {
        let mut st = self.lock().await;
        let (head, sha) = self.load_head(&mut st).await?;
        let store = &**self.store();
        let base_tx = base.tx;
        if base_tx > head.tx {
            return Err(NormaError::invalid_request("base_tx is beyond the head"));
        }
        if (head.pack.sha256, head.layout_epoch) != (base.pack.sha256, base.layout_epoch) {
            return Err(conflict(
                "pack_changed",
                format!("the pack or layout epoch changed after base_tx {base_tx}"),
                json!({"pack": head.pack.sha256, "layout_epoch": head.layout_epoch}),
            ));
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
        stats.apply(&mut m.lexical_stats);
        m.summary.extra.insert(
            "compaction".to_owned(),
            json!({
                "base_tx": base_tx,
                "removed": removed.iter().map(ToString::to_string).collect::<Vec<_>>(),
                "added": added_ids.iter().map(ToString::to_string).collect::<Vec<_>>(),
            }),
        );
        let sha = self.finish_commit(&mut st, &mut m, None).await?;
        post.install(&mut st, m.tx, sha);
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
