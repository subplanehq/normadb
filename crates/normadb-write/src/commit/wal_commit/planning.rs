use std::collections::BTreeMap;
use std::sync::Arc;

use crate::build::{
    plan_batch, AssignedIds, CompactSnapshot, IdRange, IdReservation, ItemRef, ReservationRequest,
    SegmentData, SnapshotView, TouchSet,
};
use normadb_pack::DomainPack;
use normadb_store::{
    CanonicalFileRef, DatabaseStore, Manifest, NextIds, SegmentIdRanges, SegmentRowCounts,
    WalEntry, WalPatchRef,
};
use normadb_types::{
    BatchId, CommitKind, ErrorCode, ErrorDetail, NormaError, Result, SegmentId, Sha256, TargetType,
    Tx,
};
use serde_json::Value;

use crate::commit::attrs::{AttrIndex, AttrIndexSpec};
use crate::commit::changelog::ChangeEntry;
use crate::commit::check::RowCheck;
use crate::commit::committer::{
    check_pinned_head, estimate_ids, head_adjacency, head_attrs, Committer, State,
};
use crate::commit::conflict::{check_preconditions, touch_set_of};
use crate::commit::context::{marks_above, max_next, Adjacency, AdjacencySpec};
use crate::commit::group::{GroupCommitOutcome, GroupOp};
use crate::commit::locate::name_new_targets;
use crate::commit::reviews::{decide, ReviewsOutcome};
use crate::commit::validate::ValidationMode;

use super::state::{added_counts, append_rows};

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
    est: &ReservationRequest,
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
}

pub(crate) enum WalInput<'a> {
    Staged(&'a GroupOp),
    Fresh(Box<FreshOp>),
}

pub(crate) struct Admitted {
    pub(super) index: usize,
    pub(super) batch_id: String,
    pub(super) batches: Vec<BatchId>,
    pub(super) kind: CommitKind,
    pub(crate) assigned: AssignedIds,
    pub(crate) triggered: u64,
    pub(super) fired: Vec<(String, u64)>,
    pub(super) added: BTreeMap<String, u64>,
    pub(super) state_changes: u64,
    pub(super) immediate: Vec<(TargetType, u64)>,
    pub(super) extra: BTreeMap<String, Value>,
    pub(super) digest: Option<Sha256>,
    pub(super) reviews: Option<ReviewsOutcome>,
}

/// An operation planned on the state of its group, before its rows are
/// checked.
pub(crate) struct Planned {
    data: SegmentData,
    touch: TouchSet,
    mode: ValidationMode,
    pub(crate) admitted: Admitted,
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

/// The operations of one commit on `head`, accepted one after the other,
/// and the state they leave. Nothing of it is visible outside, so a group
/// that is dropped never happened.
pub(crate) struct Group<'a> {
    pub(super) store: &'a DatabaseStore,
    pub(super) pack: &'a DomainPack,
    pub(super) head: &'a Manifest,
    /// The state at `head`.
    pub(crate) pre: Arc<CompactSnapshot>,
    pub(super) pin_floor: Tx,
    pub(super) tx: Tx,
    pub(super) wal_id: SegmentId,
    pub(super) tent: CompactSnapshot,
    pub(super) adj: Adjacency,
    pub(super) attrs: AttrIndex,
    pub(super) cursor: NextIds,
    pub(super) touches: Vec<TouchSet>,
    pub(super) rows: SegmentData,
}

impl Committer {
    /// An empty group on `head` (manifest hash `sha`, pack `pack`).
    pub(crate) async fn open_group<'a>(
        &'a self,
        st: &mut State,
        head: &'a Manifest,
        sha: Sha256,
        pack: &'a DomainPack,
    ) -> Result<Group<'a>> {
        let tx = head
            .tx
            .checked_next()
            .ok_or_else(|| NormaError::invalid_request("tx overflow"))?;
        let pre = self.head_snapshot(st, head, sha).await?;
        let adj = head_adjacency(st, &pre, &AdjacencySpec::from_pack(pack));
        let attrs = head_attrs(st, &pre, &AttrIndexSpec::from_pack(pack));
        let wal_id = SegmentId::try_new(head.next.segment_id.max(st.wal_floor))?;
        let mut tent = CompactSnapshot::clone(&pre);
        tent.advance_as_of(tx)?;
        let mut cursor = head.next;
        cursor.segment_id = wal_id
            .get()
            .checked_add(1)
            .ok_or_else(|| NormaError::invalid_request("segment ID overflow"))?;
        Ok(Group {
            store: self.store(),
            pack,
            head,
            pre,
            pin_floor: self.pin_floor(head).await?,
            tx,
            wal_id,
            tent,
            adj: Adjacency::clone(&adj),
            attrs: AttrIndex::clone(&attrs),
            cursor,
            touches: Vec::new(),
            rows: SegmentData::default(),
        })
    }
}

impl Group<'_> {
    fn check_untouched(&self, touch: &TouchSet, batch_id: &str) -> Result<()> {
        if self.touches.iter().any(|t| t.intersects(touch)) {
            return Err(group_conflict(format!(
                "batch {batch_id} touches what an earlier operation of its group touches"
            )));
        }
        Ok(())
    }

    /// Plans the rows of operation `index` on the state the operations
    /// accepted so far leave, and checks its conflicts and preconditions.
    pub(crate) fn plan(&self, index: usize, input: &WalInput<'_>) -> Result<Planned> {
        let pack = self.pack;
        let op = match input {
            WalInput::Staged(op) => op,
            WalInput::Fresh(f) => {
                let touch = touch_set_of(&f.data, &self.tent, pack);
                self.check_untouched(&touch, &f.batch_id)?;
                return Ok(Planned {
                    data: f.data.clone(),
                    touch,
                    mode: f.mode,
                    admitted: Admitted {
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
                    },
                });
            }
        };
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
        let reservation = reservation_from(&self.cursor, &estimate_ids(batch), self.wal_id)?;
        let plan = plan_batch(batch, pack, &self.tent, self.tx, reservation, &op.identity)?;
        self.check_untouched(&plan.touch_set, op.batch_id().as_str())?;
        let expect_txs = op.expect_txs.iter().copied();
        check_preconditions(&self.tent, expect_txs, &op.expect_state_hashes)?;
        let reviews = decision.map(|d| ReviewsOutcome {
            review_ids: plan.data.reviews.iter().map(|r| r.review_id).collect(),
            targets: d.targets,
            rejected: d.rejected,
        });
        Ok(Planned {
            touch: plan.touch_set,
            mode: ValidationMode::of_batch(op.batch.meta.import),
            admitted: Admitted {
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
            },
            data: plan.data,
        })
    }

    /// Checks the rows of a planned operation and adds them, with those of
    /// its triggers, to the group.
    pub(crate) async fn accept(&mut self, planned: Planned) -> Result<Admitted> {
        let Planned {
            mut data,
            touch,
            mode,
            mut admitted,
        } = planned;
        let check = RowCheck {
            pack: self.pack,
            head: self.head,
            pre: &self.tent,
            pre_adj: &self.adj,
            pre_attrs: &self.attrs,
            pending: Some(&self.rows),
            mode,
            reservation: None,
            batch_id: &admitted.batch_id,
        };
        let checked = check
            .run(self.store, self.wal_id, &data)
            .await
            .map_err(|e| name_new_targets(e, &admitted.assigned))?;
        let trig = checked.trig;
        let mut fired_rows = trig.flag_rows();
        fired_rows.edge_state.extend(trig.reindex_rows());
        admitted.triggered = trig.triggered_count();
        admitted.fired = trig.fired;
        self.tent = checked.post;
        self.tent.apply_segment_data(self.wal_id, &fired_rows);
        self.tent.seal_delta();
        self.adj = checked.adj;
        self.adj.seal_delta();
        self.attrs = checked.attrs;
        append_rows(&mut data, fired_rows);
        self.cursor = max_next(&self.cursor, &marks_above(&data, self.wal_id));
        self.touches.push(touch);
        append_rows(&mut self.rows, data);
        Ok(admitted)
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
