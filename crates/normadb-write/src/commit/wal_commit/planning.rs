use std::collections::{BTreeMap, BTreeSet};

use crate::build::{
    plan_batch, AssignedIds, CompactSnapshot, IdRange, IdReservation, ItemRef, SegmentData,
    SnapshotView, TouchSet,
};
use normadb_pack::DomainPack;
use normadb_store::{
    CanonicalFileRef, Manifest, NextIds, SegmentIdRanges, SegmentRowCounts, WalEntry, WalPatchRef,
};
use normadb_types::{
    BatchId, CommitKind, ErrorCode, ErrorDetail, NormaError, Result, SegmentId, Sha256, TargetType,
    Tx, VersionId,
};
use serde_json::{json, Value};

use crate::commit::attrs::AttrIndex;
use crate::commit::changelog::ChangeEntry;
use crate::commit::committer::{check_pinned_head, estimate_ids};
use crate::commit::conflict::touch_set_of;
use crate::commit::context::{load_older_texts, marks_above, max_next, Adjacency};
use crate::commit::group::{GroupCommitOutcome, GroupOp};
use crate::commit::locate::name_new_targets;
use crate::commit::reviews::{decide, ReviewsOutcome};
use crate::commit::triggers::run_triggers;
use crate::commit::validate::{validate, ValidationInput, ValidationMode};

use super::state::{added_counts, append_rows, current_state_hash};

/// Rule of the retryable conflict between two operations of one group.
pub const GROUP_CONFLICT_RULE: &str = "group_conflict";
/// Rule of the back-pressure refusal (`unavailable`).
pub const BACKPRESSURE_RULE: &str = "wal_backpressure";
/// Rule of the refusal of a segment-path commit that would patch a WAL
/// entry (`unavailable`): the write goes through the write-ahead log.
pub const WAL_FLUSH_REQUIRED_RULE: &str = "wal_flush_required";
/// Rule of the retryable refusal (`conflict`) of a WAL flush whose output
/// still holds content that an erasure or purge committed after its build
/// made removable.
pub const FLUSH_REMOVAL_RULE: &str = "flush_removal";
/// How many times a group is re-planned after a lost manifest create or a
/// WAL key collision.
pub const MAX_WAL_ATTEMPTS: usize = 8;

/// Whether `e` is the `unavailable` refusal of a segment-path commit that
/// must go through the write-ahead log instead.
#[must_use]
pub fn is_wal_flush_required(e: &NormaError) -> bool {
    e.code() == ErrorCode::Unavailable
        && e.details()
            .iter()
            .any(|d| d.rule.as_deref() == Some(WAL_FLUSH_REQUIRED_RULE))
}

#[cold]
#[inline(never)]
pub(super) fn rule_error(code: ErrorCode, rule: &str, msg: String) -> NormaError {
    NormaError::with_details(code, msg.clone(), vec![ErrorDetail::rule(rule, msg)])
}

/// Whether `e` is the refusal of a WAL flush with rule
/// [`FLUSH_REMOVAL_RULE`], which a fresh build of the flush resolves.
#[must_use]
pub fn is_flush_removal_conflict(e: &NormaError) -> bool {
    e.code() == ErrorCode::Conflict
        && e.details()
            .iter()
            .any(|d| d.rule.as_deref() == Some(FLUSH_REMOVAL_RULE))
}

#[cold]
#[inline(never)]
pub(super) fn group_conflict(msg: String) -> NormaError {
    rule_error(ErrorCode::Conflict, GROUP_CONFLICT_RULE, msg)
}

/// The `unavailable` error with rule [`WAL_FLUSH_REQUIRED_RULE`]: the
/// write-ahead log must be flushed before the operation.
#[cold]
#[inline(never)]
#[must_use]
pub fn wal_flush_required(msg: String) -> NormaError {
    rule_error(ErrorCode::Unavailable, WAL_FLUSH_REQUIRED_RULE, msg)
}

fn reservation_from(
    cursor: &NextIds,
    est: &crate::build::ReservationRequest,
    wal_id: SegmentId,
) -> Result<IdReservation> {
    let range = |start: u64, n: u64| -> Result<IdRange> {
        let end = start
            .checked_add(n)
            .ok_or_else(|| NormaError::invalid_request("ID mark overflow"))?;
        Ok(IdRange { start, end })
    };
    Ok(IdReservation {
        node_id: range(u64::from(cursor.node_id), est.node_id)?,
        version_id: range(cursor.version_id, est.version_id)?,
        edge_id: range(cursor.edge_id, est.edge_id)?,
        mention_id: range(cursor.mention_id, est.mention_id)?,
        review_id: range(cursor.review_id, est.review_id)?,
        acl_set_id: range(u64::from(cursor.acl_set_id), est.acl_set_id)?,
        segment_id: range(wal_id.get(), 1)?,
    })
}

/// A commit the committer produced itself, sent through the write-ahead
/// log.
pub(crate) struct FreshOp {
    pub(crate) kind: CommitKind,
    pub(crate) batch_id: String,
    pub(crate) batches: Vec<BatchId>,
    pub(crate) data: SegmentData,
    pub(crate) mode: ValidationMode,
    pub(crate) added_counts: BTreeMap<String, u64>,
    pub(crate) state_change_count: u64,
    pub(crate) extra_summary: BTreeMap<String, Value>,
    pub(crate) extra_changes: Vec<ChangeEntry>,
    pub(crate) run_triggers: bool,
}

pub(crate) enum WalInput<'a> {
    Staged(&'a GroupOp),
    Fresh(Box<FreshOp>),
}

pub(super) struct Admitted {
    pub(super) index: usize,
    pub(super) batch_id: String,
    pub(super) batches: Vec<BatchId>,
    pub(super) kind: CommitKind,
    pub(super) assigned: AssignedIds,
    pub(super) triggered: u64,
    pub(super) fired: Vec<(String, u64)>,
    pub(super) added: BTreeMap<String, u64>,
    pub(super) state_changes: u64,
    pub(super) immediate: Vec<(TargetType, u64)>,
    pub(super) extra: BTreeMap<String, Value>,
    pub(super) digest: Option<Sha256>,
    pub(super) reviews: Option<ReviewsOutcome>,
}

pub(super) enum AttemptEnd {
    Done {
        outs: Vec<(usize, Result<GroupCommitOutcome>)>,
        published: Option<super::commit::Published>,
    },
    Retry {
        stale: bool,
    },
}

pub(super) struct Group<'a> {
    pub(super) store: &'a normadb_store::DatabaseStore,
    pub(super) pack: &'a DomainPack,
    pub(super) head: &'a Manifest,
    pub(super) pin_floor: Tx,
    pub(super) tx: Tx,
    pub(super) wal_id: SegmentId,
    pub(super) tent: CompactSnapshot,
    pub(super) adj: Adjacency,
    pub(super) attrs: AttrIndex,
    pub(super) cursor: NextIds,
    pub(super) touches: Vec<TouchSet>,
    pub(super) texts: BTreeMap<VersionId, String>,
    pub(super) rows: SegmentData,
}

impl Group<'_> {
    fn with_rows(&self, data: &SegmentData) -> CompactSnapshot {
        let mut s = self.tent.clone();
        s.apply_segment_data(self.wal_id, data);
        s
    }

    async fn older_texts(
        &self,
        versions: &BTreeSet<VersionId>,
    ) -> Result<BTreeMap<VersionId, String>> {
        let mut out = BTreeMap::new();
        let mut rest = BTreeSet::new();
        for v in versions {
            match self.texts.get(v) {
                Some(t) => {
                    out.insert(*v, t.clone());
                }
                None => {
                    rest.insert(*v);
                }
            }
        }
        if !rest.is_empty() {
            out.extend(
                load_older_texts(
                    self.store,
                    &self.tent,
                    &self.head.segments,
                    &self.head.wal,
                    &rest,
                )
                .await?,
            );
        }
        Ok(out)
    }

    pub(super) async fn admit(&mut self, index: usize, input: &WalInput<'_>) -> Result<Admitted> {
        let pack = self.pack;
        let (mut data, touch, mut a, mode, triggers) = match input {
            WalInput::Staged(op) => {
                check_pinned_head(self.head.tx, op.expected_head_tx, self.pin_floor)?;
                let changed_by_sibling = op.batch.reviews.iter().any(|r| {
                    matches!(r.target.item, ItemRef::Id(id)
                        if self.tent.state_tx(r.target.target_type, id) == Some(self.tx))
                });
                if changed_by_sibling {
                    return Err(group_conflict(format!(
                        "batch {} reviews what an earlier operation of its group changes",
                        op.batch_id()
                    )));
                }
                let decision = op
                    .reviews
                    .map(|mode| decide(pack, &self.tent, op, self.tx, mode))
                    .transpose()?;
                let batch = decision.as_ref().map_or(&op.batch, |d| &d.batch);
                let est = estimate_ids(batch);
                let reservation = reservation_from(&self.cursor, &est, self.wal_id)?;
                let plan = plan_batch(batch, pack, &self.tent, self.tx, reservation, &op.identity)?;
                if self.touches.iter().any(|t| t.intersects(&plan.touch_set)) {
                    return Err(group_conflict(format!(
                        "batch {} touches what an earlier operation of its group touches",
                        op.batch_id()
                    )));
                }
                let mut details = Vec::new();
                for (tt, id, expect) in &op.expect_txs {
                    let cur = self.tent.state_tx(*tt, *id);
                    if cur.map(Tx::get) != Some(*expect) {
                        details.push(
                            ErrorDetail::rule(
                                "expect_tx",
                                format!(
                                    "state tx is {}, expected {expect}",
                                    cur.map_or_else(|| "none".to_owned(), |c| c.to_string())
                                ),
                            )
                            .with_target(
                                json!({"type": crate::commit::target_type_name(*tt), "id": id}),
                            ),
                        );
                    }
                }
                for h in &op.expect_state_hashes {
                    let cur = current_state_hash(&self.tent, h.target_type, h.target_id);
                    if cur != Some(h.state_hash) {
                        details.push(
                            ErrorDetail::rule(
                                "expect_state_hash",
                                format!(
                                    "state hash is {}, expected {}",
                                    cur.map_or_else(|| "none".to_owned(), |c| c.to_string()),
                                    h.state_hash
                                ),
                            )
                            .with_target(json!({
                                "type": crate::commit::target_type_name(h.target_type),
                                "id": h.target_id
                            })),
                        );
                    }
                }
                if !details.is_empty() {
                    return Err(NormaError::with_details(
                        ErrorCode::Conflict,
                        "a precondition no longer holds",
                        details,
                    ));
                }
                let reviews = decision.map(|d| ReviewsOutcome {
                    review_ids: plan.data.reviews.iter().map(|r| r.review_id).collect(),
                    targets: d.targets,
                    rejected: d.rejected,
                });
                let a = Admitted {
                    index,
                    batch_id: op.batch_id().as_str().to_owned(),
                    batches: vec![op.batch_id().clone()],
                    kind: plan.kind,
                    assigned: plan.assigned,
                    triggered: 0,
                    fired: Vec::new(),
                    added: added_counts(&plan.data),
                    state_changes: plan.state_change_count,
                    immediate: plan.immediate_erasures,
                    extra: BTreeMap::new(),
                    digest: op.request_digest,
                    reviews,
                };
                let mode = if op.batch.meta.import {
                    ValidationMode::Import
                } else {
                    ValidationMode::Full
                };
                (plan.data, plan.touch_set, a, mode, true)
            }
            WalInput::Fresh(f) => {
                let touch = touch_set_of(&f.data, &self.tent, pack);
                if self.touches.iter().any(|t| t.intersects(&touch)) {
                    return Err(group_conflict(format!(
                        "batch {} touches what an earlier operation of its group touches",
                        f.batch_id
                    )));
                }
                let a = Admitted {
                    index,
                    batch_id: f.batch_id.clone(),
                    batches: f.batches.clone(),
                    kind: f.kind,
                    assigned: AssignedIds::default(),
                    triggered: 0,
                    fired: Vec::new(),
                    added: f.added_counts.clone(),
                    state_changes: f.state_change_count,
                    immediate: Vec::new(),
                    extra: f.extra_summary.clone(),
                    digest: None,
                    reviews: None,
                };
                (f.data.clone(), touch, a, f.mode, f.run_triggers)
            }
        };
        let own: BTreeSet<VersionId> = data.versions.iter().map(|v| v.version_id).collect();
        let mut spans: BTreeSet<VersionId> = BTreeSet::new();
        for v in &data.versions {
            spans.extend(v.evidence.iter().map(|s| s.version_id));
        }
        for e in &data.edges {
            spans.extend(
                e.evidence
                    .iter()
                    .chain(e.target_span.iter())
                    .map(|s| s.version_id),
            );
        }
        spans.extend(data.mentions.iter().map(|m| m.span.version_id));
        spans.retain(|v| !own.contains(v));
        let older = self.older_texts(&spans).await?;
        let existing = crate::commit::context::load_existing_passages(
            self.store,
            &self.head.segments,
            &self.head.wal,
            Some(&self.rows),
            &data,
        )
        .await?;
        let post0 = self.with_rows(&data);
        let adj0 = self.adj.advanced(&self.tent, &post0, &[&data]);
        let attrs0 = self.attrs.advanced(&self.tent, &post0, &[&data]);
        validate(&ValidationInput {
            pack,
            pre: &self.tent,
            post: &post0,
            adj: &adj0,
            pre_attrs: &self.attrs,
            attrs: &attrs0,
            data: &data,
            tx: self.tx,
            head_next: &self.head.next,
            reservation: None,
            segment_id: self.wal_id,
            older_texts: &older,
            existing: &existing,
            mode,
        })
        .map_err(|e| name_new_targets(e, &a.assigned))?;
        let trig = if triggers {
            run_triggers(pack, &self.tent, &post0, &adj0, &data, self.tx, &a.batch_id)?
        } else {
            crate::commit::triggers::TriggerOutput::default()
        };
        a.triggered = trig.triggered_count();
        a.fired.clone_from(&trig.fired);
        let extra_rows = !trig.version_states.is_empty()
            || !trig.edge_states.is_empty()
            || !trig.reindexed.is_empty();
        let (post, adj, attrs) = if extra_rows {
            drop((post0, adj0, attrs0));
            data.edge_state
                .extend(trig.reindexed.into_iter().map(|(row, _)| row));
            data.version_state
                .extend(trig.version_states.into_iter().map(|(row, _)| row));
            data.edge_state
                .extend(trig.edge_states.into_iter().map(|(row, _)| row));
            let post = self.with_rows(&data);
            let adj = self.adj.advanced(&self.tent, &post, &[&data]);
            let attrs = self.attrs.advanced(&self.tent, &post, &[&data]);
            (post, adj, attrs)
        } else {
            (post0, adj0, attrs0)
        };
        self.tent = post;
        self.tent.seal_delta();
        self.adj = adj;
        self.adj.seal_delta();
        self.attrs = attrs;
        self.cursor = max_next(&self.cursor, &marks_above(&data, self.wal_id));
        self.touches.push(touch);
        self.texts.extend(data.version_texts()?);
        append_rows(&mut self.rows, data);
        Ok(a)
    }
}

pub(super) fn group_kind(admitted: &[Admitted]) -> CommitKind {
    let first = admitted.first().map_or(CommitKind::Ingest, |a| a.kind);
    if admitted.iter().all(|a| a.kind == first) {
        first
    } else {
        CommitKind::Ingest
    }
}

pub(super) fn wal_bytes(head: &Manifest) -> u64 {
    head.wal
        .iter()
        .map(|w| {
            w.data
                .size
                .saturating_add(w.delta_patch.as_ref().map_or(0, |p| p.size))
        })
        .fold(0u64, u64::saturating_add)
}

pub(super) fn entry_of(
    wal_id: SegmentId,
    tx: Tx,
    data: &SegmentData,
    zone: normadb_store::SegmentZoneMap,
    file: normadb_store::FileRef,
    patch: Option<normadb_store::FileRef>,
) -> Result<WalEntry> {
    let count = |n: usize, what: &str| {
        u32::try_from(n).map_err(|_| NormaError::invalid_request(format!("too many {what} rows")))
    };
    let range32 = |it: &mut dyn Iterator<Item = u32>| {
        it.fold(None, |acc: Option<[u32; 2]>, x| {
            Some(acc.map_or([x, x], |[a, b]| [a.min(x), b.max(x)]))
        })
    };
    let range64 = |it: &mut dyn Iterator<Item = u64>| {
        it.fold(None, |acc: Option<[u64; 2]>, x| {
            Some(acc.map_or([x, x], |[a, b]| [a.min(x), b.max(x)]))
        })
    };
    Ok(WalEntry {
        id: wal_id,
        tx,
        rows: SegmentRowCounts {
            nodes: count(data.nodes.len(), "node")?,
            versions: count(data.versions.len(), "version")?,
            passages: count(data.passages.len(), "passage")?,
            edges: count(data.edges.len(), "edge")?,
        },
        ids: SegmentIdRanges {
            node: range32(&mut data.nodes.iter().map(|n| n.node_id.get())),
            version: range64(&mut data.versions.iter().map(|v| v.version_id.get())),
            edge: range64(&mut data.edges.iter().map(|e| e.edge_id.get())),
            added_vectors: data.added_vector_range(),
        },
        zone,
        data: CanonicalFileRef {
            table: "wal".to_owned(),
            format: "parquet".to_owned(),
            path: file.path,
            rows: u64::try_from(data.row_count()).unwrap_or(u64::MAX),
            size: file.size,
            sha256: file.sha256,
        },
        delta_patch: patch.map(|p| WalPatchRef {
            path: p.path,
            size: p.size,
            sha256: p.sha256,
        }),
    })
}
