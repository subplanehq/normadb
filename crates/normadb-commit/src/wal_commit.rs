//! The write-ahead log commit path (spec 03 §7.3, decision D44).
//!
//! A group of operations becomes one commit that adds one WAL entry:
//! every operation is planned, checked and validated on the state left by
//! the operations accepted before it, so a failing operation is dropped
//! alone. The accepted rows are sorted into one entry, encoded as
//! `wal/<id>.parquet`, and uploaded with the entry's delta patch in one
//! round trip; the manifest create is the second. IDs the group draws are
//! made durable by that manifest's `next` marks, without a `reserve`
//! commit. A WAL ID left behind by a lost round trip is never reused: the
//! committer raises its floor past it and retries.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::Ordering;
use std::sync::Arc;

use bytes::Bytes;
use normadb_build::segment::load_wal_data;
use normadb_build::{
    load_segment_data, plan_batch, AssignedIds, CompactSnapshot, IdRange, IdReservation, LoadScope,
    PackAnalyzers, SegmentData, SnapshotView, StagedBatch, TouchSet,
};
use normadb_canonical::{EdgeStateRow, VersionStateRow};
use normadb_pack::DomainPack;
use normadb_store::{
    layout, CanonicalFileRef, CommitSummary, LexicalFieldStats, Manifest, NextIds, SegmentEntry,
    SegmentIdRanges, SegmentRowCounts, WalEntry, WalPatchRef,
};
use normadb_types::{
    edge_state_hash, version_state_hash, BatchId, CommitKind, EdgeId, ErrorCode, ErrorDetail,
    NormaError, Result, SegmentId, Sha256, StateHashInput, TargetType, Tx, VersionId,
};
use serde_json::{json, Value};

use crate::attrs::{AttrIndex, AttrIndexSpec};
use crate::changelog::{
    derive_changes_from_wal, encode_change_log, encode_change_rows, put_change_log, write_view,
    ChangeLog,
};
use crate::committer::{
    add_stats, check_pinned_head, estimate_ids, head_adjacency, head_attrs, not_committer,
    take_spill_fault, CachedSnapshot, CommitOutcome, Committer, FactCommit, FactResult,
    MainSegment, PriorCommit, State, FOLD_DELTA_CAP,
};
use crate::conflict::touch_set_of;
use crate::context::{
    load_older_texts, marks_above, max_next, policy_of, Adjacency, AdjacencySpec,
};
use crate::group::{GroupCommitOutcome, GroupOp, StateHash};
use crate::idempotency::{check_replay, record_digests};
use crate::patches::compute_wal_delta_patch;
use crate::triggers::run_triggers;
use crate::validate::{validate, ValidationInput, ValidationMode};
use crate::wal::{build_wal_segment, WalBuildContext};

/// Rule of the retryable conflict between two operations of one group.
pub const GROUP_CONFLICT_RULE: &str = "group_conflict";
/// Rule of the back-pressure refusal (`unavailable`).
pub const BACKPRESSURE_RULE: &str = "wal_backpressure";
/// Rule of the refusal of a segment-path commit that would patch a WAL
/// entry (`unavailable`): the write goes through the write-ahead log.
pub const WAL_FLUSH_REQUIRED_RULE: &str = "wal_flush_required";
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
fn rule_error(code: ErrorCode, rule: &str, msg: String) -> NormaError {
    NormaError::with_details(code, msg.clone(), vec![ErrorDetail::rule(rule, msg)])
}

#[cold]
#[inline(never)]
fn group_conflict(msg: String) -> NormaError {
    rule_error(ErrorCode::Conflict, GROUP_CONFLICT_RULE, msg)
}

#[cold]
#[inline(never)]
pub(crate) fn wal_flush_required(msg: String) -> NormaError {
    rule_error(ErrorCode::Unavailable, WAL_FLUSH_REQUIRED_RULE, msg)
}

fn state_input(s: &VersionStateRow) -> StateHashInput<'_> {
    StateHashInput {
        tx: s.tx,
        valid_from: s.valid_from,
        valid_to: s.valid_to,
        asserted_at: s.asserted_at,
        lifecycle: s.lifecycle,
        tier: &s.tier,
        flags: s.flags,
        acl_set_id: s.acl_set_id,
    }
}

fn edge_input(s: &EdgeStateRow) -> StateHashInput<'_> {
    StateHashInput {
        tx: s.tx,
        valid_from: s.valid_from,
        valid_to: s.valid_to,
        asserted_at: s.asserted_at,
        lifecycle: s.lifecycle,
        tier: &s.tier,
        flags: s.flags,
        acl_set_id: s.acl_set_id,
    }
}

/// The state hash of a version state row.
#[must_use]
pub fn version_row_hash(s: &VersionStateRow) -> Sha256 {
    version_state_hash(&state_input(s))
}

/// The state hash of an edge state row.
#[must_use]
pub fn edge_row_hash(s: &EdgeStateRow) -> Sha256 {
    edge_state_hash(&edge_input(s), s.end_asserted_at)
}

/// The current state hash of an item of `snap`, if it has a state.
#[must_use]
pub fn current_state_hash(snap: &dyn SnapshotView, t: TargetType, id: u64) -> Option<Sha256> {
    match t {
        TargetType::Version => {
            let v = VersionId::new(id)?;
            snap.version_state(v).map(|s| version_row_hash(&s))
        }
        TargetType::Edge => {
            let e = EdgeId::new(id)?;
            snap.edge_state(e).map(|s| edge_row_hash(&s))
        }
        _ => None,
    }
}

/// The state hash of every version and edge whose last state row in
/// `data` (sorted rows) carries `batch_id`, ascending by type and ID.
#[must_use]
pub fn batch_state_hashes(data: &SegmentData, batch_id: &str) -> Vec<StateHash> {
    let mut versions: BTreeMap<u64, &VersionStateRow> = BTreeMap::new();
    for s in &data.version_state {
        versions.insert(s.version_id.get(), s);
    }
    let mut edges: BTreeMap<u64, &EdgeStateRow> = BTreeMap::new();
    for s in &data.edge_state {
        edges.insert(s.edge_id.get(), s);
    }
    let mut out = Vec::new();
    for (id, s) in versions {
        if s.batch_id == batch_id {
            out.push(StateHash {
                target_type: TargetType::Version,
                target_id: id,
                state_hash: version_row_hash(s),
            });
        }
    }
    for (id, s) in edges {
        if s.batch_id == batch_id {
            out.push(StateHash {
                target_type: TargetType::Edge,
                target_id: id,
                state_hash: edge_row_hash(s),
            });
        }
    }
    out
}

/// The IDs a batch committed through the write-ahead log was assigned,
/// recovered from the entry's rows: the creator of an item is the batch of
/// its first state row in the entry, IDs are drawn in batch row order, and
/// new nodes are named by their URIs.
#[must_use]
pub fn recover_assigned_wal(batch: &StagedBatch, data: &SegmentData) -> AssignedIds {
    let bid = batch.meta.batch_id.as_str();
    let mut vcreator: BTreeMap<VersionId, &str> = BTreeMap::new();
    for s in &data.version_state {
        vcreator.entry(s.version_id).or_insert(&s.batch_id);
    }
    let mut ecreator: BTreeMap<EdgeId, &str> = BTreeMap::new();
    for s in &data.edge_state {
        ecreator.entry(s.edge_id).or_insert(&s.batch_id);
    }
    let mut mcreator: BTreeMap<normadb_types::MentionId, &str> = BTreeMap::new();
    for s in &data.mention_state {
        mcreator.entry(s.mention_id).or_insert(&s.batch_id);
    }
    let uris: BTreeSet<&str> = batch.nodes.iter().map(|n| n.uri.as_str()).collect();
    let mut a = AssignedIds::default();
    for n in &data.nodes {
        if uris.contains(n.uri.as_str()) {
            a.nodes.insert(n.uri.clone(), n.node_id);
        }
    }
    let mut versions: Vec<VersionId> = data
        .versions
        .iter()
        .map(|v| v.version_id)
        .filter(|v| vcreator.get(v) == Some(&bid))
        .collect();
    let mut edges: Vec<EdgeId> = data
        .edges
        .iter()
        .map(|e| e.edge_id)
        .filter(|e| ecreator.get(e) == Some(&bid))
        .collect();
    let mut mentions: Vec<normadb_types::MentionId> = data
        .mentions
        .iter()
        .map(|m| m.mention_id)
        .filter(|m| mcreator.get(m) == Some(&bid))
        .collect();
    versions.sort_unstable();
    edges.sort_unstable();
    mentions.sort_unstable();
    if versions.len() != batch.versions.len()
        || edges.len() != batch.edges.len()
        || mentions.len() != batch.mentions.len()
    {
        tracing::warn!(batch = %bid, "the WAL entry does not match the batch");
        return a;
    }
    for (row, id) in batch.versions.iter().zip(versions) {
        if let Some(r) = &row.ref_ {
            a.versions.insert(r.clone(), id);
        }
    }
    for (row, id) in batch.edges.iter().zip(edges) {
        if let Some(r) = &row.ref_ {
            a.edges.insert(r.clone(), id);
        }
    }
    for (row, id) in batch.mentions.iter().zip(mentions) {
        if let Some(r) = &row.ref_ {
            a.mentions.insert(r.clone(), id);
        }
    }
    a
}

fn added_counts(d: &SegmentData) -> BTreeMap<String, u64> {
    let mut m = BTreeMap::new();
    for (name, n) in [
        ("nodes", d.nodes.len()),
        ("versions", d.versions.len()),
        ("passages", d.passages.len()),
        ("edges", d.edges.len()),
        ("mentions", d.mentions.len()),
        ("reviews", d.reviews.len()),
    ] {
        if n > 0 {
            m.insert(name.to_owned(), u64::try_from(n).unwrap_or(u64::MAX));
        }
    }
    m
}

/// Appends every row of `src` to `dst`.
pub(crate) fn append_rows(dst: &mut SegmentData, src: SegmentData) {
    dst.nodes.extend(src.nodes);
    dst.uri_aliases.extend(src.uri_aliases);
    dst.node_state.extend(src.node_state);
    dst.versions.extend(src.versions);
    dst.text_blocks.extend(src.text_blocks);
    dst.version_state.extend(src.version_state);
    dst.passages.extend(src.passages);
    for (k, v) in src.vectors {
        dst.vectors.entry(k).or_default().extend(v);
    }
    dst.edges.extend(src.edges);
    dst.edge_state.extend(src.edge_state);
    dst.mentions.extend(src.mentions);
    dst.mention_state.extend(src.mention_state);
    dst.reviews.extend(src.reviews);
    dst.acl_sets.extend(src.acl_sets);
    dst.erasures.extend(src.erasures);
    dst.withdrawals.extend(src.withdrawals);
}

fn reservation_from(
    cursor: &NextIds,
    est: &normadb_build::ReservationRequest,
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
    pub(crate) run_triggers: bool,
}

pub(crate) enum WalInput<'a> {
    Staged(&'a GroupOp),
    Fresh(Box<FreshOp>),
}

struct Admitted {
    index: usize,
    batch_id: String,
    batches: Vec<BatchId>,
    kind: CommitKind,
    assigned: AssignedIds,
    triggered: u64,
    fired: Vec<(String, u64)>,
    added: BTreeMap<String, u64>,
    state_changes: u64,
    immediate: Vec<(TargetType, u64)>,
    extra: BTreeMap<String, Value>,
    digest: Option<Sha256>,
}

enum AttemptEnd {
    Done(Vec<(usize, Result<GroupCommitOutcome>)>),
    Retry { stale: bool },
}

struct Group<'a> {
    store: &'a normadb_store::DatabaseStore,
    pack: &'a DomainPack,
    head: &'a Manifest,
    tx: Tx,
    wal_id: SegmentId,
    tent: CompactSnapshot,
    adj: Adjacency,
    attrs: AttrIndex,
    cursor: NextIds,
    touches: Vec<TouchSet>,
    texts: HashMap<VersionId, String>,
    rows: SegmentData,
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
    ) -> Result<HashMap<VersionId, String>> {
        let mut out = HashMap::with_capacity(versions.len());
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

    async fn admit(&mut self, index: usize, input: &WalInput<'_>) -> Result<Admitted> {
        let pack = self.pack;
        let (mut data, touch, mut a, mode, triggers) = match input {
            WalInput::Staged(op) => {
                check_pinned_head(self.head.tx, op.expected_head_tx)?;
                let est = estimate_ids(&op.batch);
                let reservation = reservation_from(&self.cursor, &est, self.wal_id)?;
                let plan = plan_batch(
                    &op.batch,
                    pack,
                    &self.tent,
                    self.tx,
                    reservation,
                    &op.identity,
                )?;
                if self.touches.iter().any(|t| t.intersects(&plan.touch_set)) {
                    return Err(group_conflict(format!(
                        "batch {} touches what an earlier operation of its group touches",
                        op.batch_id()
                    )));
                }
                let mut details = Vec::new();
                for (tt, id, expect) in &plan.expect_txs {
                    let cur = self.tent.state_tx(*tt, *id);
                    if cur != Some(*expect) {
                        details.push(
                            ErrorDetail::rule(
                                "expect_tx",
                                format!(
                                    "state tx is {}, expected {expect}",
                                    cur.map_or_else(|| "none".to_owned(), |c| c.to_string())
                                ),
                            )
                            .with_target(json!({"type": crate::target_type_name(*tt), "id": id})),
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
                                "type": crate::target_type_name(h.target_type),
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
                };
                (plan.data, plan.touch_set, a, ValidationMode::Full, true)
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
        let existing = crate::context::load_existing_passages(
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
        })?;
        let trig = if triggers {
            run_triggers(pack, &self.tent, &post0, &adj0, &data, self.tx, &a.batch_id)?
        } else {
            crate::triggers::TriggerOutput::default()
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
        self.adj = adj;
        self.attrs = attrs;
        self.cursor = max_next(&self.cursor, &marks_above(&data, self.wal_id));
        self.touches.push(touch);
        self.texts.extend(data.version_texts()?);
        append_rows(&mut self.rows, data);
        Ok(a)
    }
}

fn group_kind(admitted: &[Admitted]) -> CommitKind {
    let first = admitted.first().map_or(CommitKind::Ingest, |a| a.kind);
    if admitted.iter().all(|a| a.kind == first) {
        first
    } else {
        CommitKind::Ingest
    }
}

fn wal_bytes(head: &Manifest) -> u64 {
    head.wal
        .iter()
        .map(|w| {
            w.data
                .size
                .saturating_add(w.delta_patch.as_ref().map_or(0, |p| p.size))
        })
        .fold(0u64, u64::saturating_add)
}

fn entry_of(
    wal_id: SegmentId,
    tx: Tx,
    data: &SegmentData,
    zone: normadb_store::SegmentZoneMap,
    file: normadb_store::FileRef,
    rows: u64,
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
            rows,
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

impl Committer {
    /// The coalescing wait of the head the committer last committed on
    /// (`wal.group_coalesce_ms`).
    #[must_use]
    pub fn group_coalesce_ms(&self) -> u32 {
        self.coalesce_ms.load(Ordering::Relaxed)
    }

    /// Commits a group of operations as one write-ahead log commit (spec 03
    /// §7.3). Each operation gets its own result, in order: an operation
    /// that is already committed returns its original outcome with
    /// `idempotent_replay`; one that fails (a violation, a precondition, a
    /// conflict with an earlier operation of the group) fails alone, and
    /// the others still commit together.
    ///
    /// The fast path assumes the head is the commit this committer last
    /// made and creates `tx + 1` directly; a lost create re-plans the group
    /// on the new head.
    ///
    /// # Errors
    ///
    /// Per operation: its validation or precondition errors, `conflict`
    /// with rule [`GROUP_CONFLICT_RULE`] when it touches what an earlier
    /// operation of the group touches (retry it), `unavailable` with rule
    /// [`BACKPRESSURE_RULE`] when the write-ahead log is full,
    /// `not_committer` when fenced out, and store errors.
    pub async fn commit_wal_group(&self, ops: &[GroupOp]) -> Vec<Result<GroupCommitOutcome>> {
        let mut st = self.lock().await;
        let inputs: Vec<WalInput<'_>> = ops.iter().map(WalInput::Staged).collect();
        let mut results: Vec<Option<Result<GroupCommitOutcome>>> =
            (0..ops.len()).map(|_| None).collect();
        let mut pending = Vec::with_capacity(ops.len());
        let mut seen = BTreeSet::new();
        for (i, op) in ops.iter().enumerate() {
            if !seen.insert(op.batch_id().as_str()) {
                results[i] = Some(Err(group_conflict(format!(
                    "batch {} appears twice in its group",
                    op.batch_id()
                ))));
                continue;
            }
            match Box::pin(self.wal_replay(&mut st, op)).await {
                Ok(Some(o)) => results[i] = Some(Ok(o)),
                Ok(None) => pending.push(i),
                Err(e) => results[i] = Some(Err(e)),
            }
        }
        if !pending.is_empty() {
            let mut fast = true;
            let mut done = false;
            for _ in 0..MAX_WAL_ATTEMPTS {
                let head = match self.wal_head(&mut st, fast).await {
                    Ok(h) => h,
                    Err(e) => {
                        for &i in &pending {
                            results[i] = Some(Err(e.clone()));
                        }
                        done = true;
                        break;
                    }
                };
                fast = false;
                match Box::pin(self.wal_attempt(&mut st, &head.0, head.1, &inputs, &pending)).await
                {
                    Ok(AttemptEnd::Done(outs)) => {
                        for (i, r) in outs {
                            results[i] = Some(r);
                        }
                        done = true;
                        break;
                    }
                    Ok(AttemptEnd::Retry { stale: false }) => {}
                    Ok(AttemptEnd::Retry { stale: true }) => {
                        st.last_head = None;
                        let mut unresolved = Vec::with_capacity(pending.len());
                        for &i in &pending {
                            match Box::pin(self.wal_replay(&mut st, &ops[i])).await {
                                Ok(Some(o)) => results[i] = Some(Ok(o)),
                                Ok(None) => unresolved.push(i),
                                Err(e) => results[i] = Some(Err(e)),
                            }
                        }
                        pending = unresolved;
                        if pending.is_empty() {
                            done = true;
                            break;
                        }
                    }
                    Err(e) => {
                        for &i in &pending {
                            results[i] = Some(Err(e.clone()));
                        }
                        done = true;
                        break;
                    }
                }
            }
            if !done {
                for &i in &pending {
                    results[i] = Some(Err(NormaError::new(
                        ErrorCode::Conflict,
                        "write-ahead log commit attempts exhausted",
                    )));
                }
            }
        }
        drop(st);
        results
            .into_iter()
            .map(|r| {
                r.unwrap_or_else(|| {
                    Err(NormaError::new(
                        ErrorCode::Unavailable,
                        "the operation was not processed",
                    ))
                })
            })
            .collect()
    }

    /// Commits a staged batch through the write-ahead log alone.
    ///
    /// # Errors
    ///
    /// The errors of [`commit_wal_group`](Self::commit_wal_group).
    pub async fn commit_wal_batch(&self, op: GroupOp) -> Result<GroupCommitOutcome> {
        let mut out = Box::pin(self.commit_wal_group(std::slice::from_ref(&op))).await;
        out.pop()
            .unwrap_or_else(|| Err(NormaError::new(ErrorCode::Unavailable, "no outcome")))
    }

    async fn wal_head(&self, st: &mut State, fast: bool) -> Result<(Manifest, Sha256)> {
        if fast && !self.is_fenced() {
            if let (Some((tx, sha)), Some(c)) = (st.last_head, st.cached_snapshot.as_ref()) {
                if c.tx == tx && c.sha == sha {
                    let (m, h) = self.store().read_manifest_arc(tx).await?;
                    if h == sha {
                        return Ok(((*m).clone(), sha));
                    }
                }
            }
        }
        self.load_head(st).await
    }

    fn analyzers_for(st: &mut State, pack: &DomainPack) -> Result<Arc<PackAnalyzers>> {
        let hash = pack.hash();
        if let Some((h, a)) = &st.analyzers {
            if *h == hash {
                return Ok(Arc::clone(a));
            }
        }
        let a = Arc::new(PackAnalyzers::compile(pack)?);
        st.analyzers = Some((hash, Arc::clone(&a)));
        Ok(a)
    }

    /// The original outcome of an already committed batch, if it is.
    async fn wal_replay(&self, st: &mut State, op: &GroupOp) -> Result<Option<GroupCommitOutcome>> {
        let bid = op.batch_id();
        let given = op.request_digest.as_ref();
        if let Some((mut o, recorded)) = st.wal_outcomes.get(bid.as_str()) {
            check_replay(bid.as_str(), recorded.as_ref(), given)?;
            o.idempotent_replay = true;
            return Ok(Some(o));
        }
        if st.last_head.is_none() {
            self.load_head(st).await?;
        }
        let Some(p) = self.prior_commit(st, bid.as_str()).await? else {
            return Ok(None);
        };
        let recorded = p.request_digest;
        check_replay(bid.as_str(), recorded.as_ref(), given)?;
        let store = &**self.store();
        let (assigned, state_hashes, wal_id) = match &p.wal {
            Some(w) => {
                let data = load_wal_data(store, w).await?;
                self.recover_change_log(st, p.tx, &data).await;
                (
                    recover_assigned_wal(&op.batch, &data),
                    batch_state_hashes(&data, bid.as_str()),
                    Some(w.id),
                )
            }
            None => {
                let mut hashes = Vec::new();
                let mut assigned = AssignedIds::default();
                if let Some(main) = p.segments.first() {
                    assigned = crate::committer::recover_assigned(store, &op.batch, main).await;
                    let mut all = SegmentData::default();
                    for s in &p.segments {
                        append_rows(
                            &mut all,
                            load_segment_data(store, s, LoadScope::Metadata).await?,
                        );
                    }
                    all.version_state.sort_by_key(|s| (s.version_id, s.tx));
                    all.edge_state.sort_by_key(|s| (s.edge_id, s.tx));
                    hashes = batch_state_hashes(&all, bid.as_str());
                }
                (assigned, hashes, None)
            }
        };
        let triggered = match &p.wal {
            Some(_) => p.triggered_by_batch.get(bid.as_str()).copied().unwrap_or(0),
            None => p.triggered,
        };
        let o = GroupCommitOutcome {
            batch_id: bid.clone(),
            tx: p.tx,
            manifest_sha256: p.sha,
            kind: p.kind,
            idempotent_replay: true,
            assigned,
            state_hashes,
            triggered,
            wal_id,
        };
        st.wal_outcomes
            .insert(bid.as_str().to_owned(), o.clone(), recorded);
        Ok(Some(o))
    }

    /// Writes the change log of the WAL commit `tx` when it is missing
    /// (lost between the manifest create and the change-log write),
    /// derived from the entry's rows. Best effort.
    async fn recover_change_log(&self, st: &mut State, tx: Tx, data: &SegmentData) {
        let store = &**self.store();
        let path = layout::change_path(tx);
        match store.client().get_opt(&path).await {
            Ok(Some(_)) => return,
            Ok(None) => {}
            Err(e) => {
                tracing::warn!(tx = %tx, error = %e, "change log not checked");
                return;
            }
        }
        let recovered: Result<()> = async {
            let (m, _) = store.read_manifest_arc(tx).await?;
            let (head, sha) = self.load_head(st).await?;
            let snap = self.head_snapshot(st, &head, sha).await?;
            let rows = derive_changes_from_wal(tx, data, &*snap, m.settings.changelog_uris);
            let bytes = encode_change_rows(m.db_id, &rows)?;
            put_change_log(store, tx, bytes).await
        }
        .await;
        match recovered {
            Ok(()) => tracing::info!(tx = %tx, "change log recovered from the write-ahead log"),
            Err(e) => tracing::warn!(tx = %tx, error = %e, "change log not recovered"),
        }
    }

    async fn wal_attempt(
        &self,
        st: &mut State,
        head: &Manifest,
        sha: Sha256,
        inputs: &[WalInput<'_>],
        pending: &[usize],
    ) -> Result<AttemptEnd> {
        let store = &**self.store();
        self.coalesce_ms
            .store(head.settings.wal.group_coalesce_ms, Ordering::Relaxed);
        let tx = head
            .tx
            .checked_next()
            .ok_or_else(|| NormaError::invalid_request("tx overflow"))?;
        let ws = &head.settings.wal;
        let entries = u64::try_from(head.wal.len()).unwrap_or(u64::MAX);
        if entries >= u64::from(ws.hard_max_entries) || wal_bytes(head) >= ws.hard_max_bytes {
            let msg = format!(
                "the write-ahead log holds {entries} entries ({} bytes); flush it first",
                wal_bytes(head)
            );
            return Ok(AttemptEnd::Done(
                pending
                    .iter()
                    .map(|&i| {
                        (
                            i,
                            Err(rule_error(
                                ErrorCode::Unavailable,
                                BACKPRESSURE_RULE,
                                msg.clone(),
                            )),
                        )
                    })
                    .collect(),
            ));
        }
        let pack = store.read_pack(&head.pack).await?;
        let pre = self.head_snapshot(st, head, sha).await?;
        let pre_adj = head_adjacency(st, &pre, &AdjacencySpec::from_pack(&pack));
        let pre_attrs = head_attrs(st, &pre, &AttrIndexSpec::from_pack(&pack));
        let wal_id = SegmentId::try_new(head.next.segment_id.max(st.wal_floor))?;
        let mut tent = CompactSnapshot::clone(&pre);
        tent.set_supersession_policy(policy_of(&pack));
        tent.advance_as_of(tx)?;
        let mut cursor = head.next;
        cursor.segment_id = wal_id
            .get()
            .checked_add(1)
            .ok_or_else(|| NormaError::invalid_request("segment ID overflow"))?;
        let mut g = Group {
            store,
            pack: &pack,
            head,
            tx,
            wal_id,
            tent,
            adj: Adjacency::clone(&pre_adj),
            attrs: AttrIndex::clone(&pre_attrs),
            cursor,
            touches: Vec::new(),
            texts: HashMap::new(),
            rows: SegmentData::default(),
        };
        drop((pre_adj, pre_attrs));
        let mut outs: Vec<(usize, Result<GroupCommitOutcome>)> = Vec::new();
        let mut admitted: Vec<Admitted> = Vec::new();
        for &i in pending {
            match Box::pin(g.admit(i, &inputs[i])).await {
                Ok(a) => admitted.push(a),
                Err(e) => outs.push((i, Err(e))),
            }
        }
        if admitted.is_empty() {
            return Ok(AttemptEnd::Done(outs));
        }
        let Group {
            tent,
            adj,
            attrs,
            cursor,
            rows,
            ..
        } = g;
        let ctx = WalBuildContext::from_source(&rows, &*pre);
        let analyzers = Self::analyzers_for(st, &pack)?;
        let blocking_pack = pack.clone();
        let epoch = head.layout_epoch;
        let db_id = head.db_id;
        let built = tokio::task::spawn_blocking(move || {
            let built = build_wal_segment(&blocking_pack, &analyzers, epoch, wal_id, rows, &ctx)?;
            let tables = built.data.to_wal_tables();
            let n = u64::try_from(tables.row_count()).unwrap_or(u64::MAX);
            let bytes = normadb_canonical::encode_wal_parquet(db_id, wal_id, tx, &tables)?;
            Ok::<_, NormaError>((built, bytes, n))
        })
        .await
        .map_err(|e| {
            NormaError::new(
                ErrorCode::Unavailable,
                format!("the WAL build task failed: {e}"),
            )
        })?;
        let (built, parquet, row_count) = built?;
        let patch = compute_wal_delta_patch(&pack, &tent, &built.data, wal_id, tx, epoch)?;

        let data_path = layout::wal_path(wal_id);
        let patch_path = layout::wal_patch_path(wal_id);
        let uploaded = futures::future::try_join(
            store.put_wal_file(&data_path, Bytes::from(parquet)),
            async {
                match patch {
                    Some(p) => store
                        .put_wal_file(&patch_path, Bytes::from(p))
                        .await
                        .map(Some),
                    None => Ok(None),
                }
            },
        )
        .await;
        let floor = wal_id.get().saturating_add(1);
        let (file, patch_file) = match uploaded {
            Ok(f) => f,
            Err(e) if e.code() == ErrorCode::Conflict => {
                st.wal_floor = st.wal_floor.max(floor);
                tracing::debug!(wal = %wal_id, "WAL key taken by an orphan; retrying above it");
                return Ok(AttemptEnd::Retry { stale: false });
            }
            Err(e) => {
                st.wal_floor = st.wal_floor.max(floor);
                return Err(e);
            }
        };
        let entry = entry_of(
            wal_id,
            tx,
            &built.data,
            built.sidecars.zone.clone(),
            file,
            row_count,
            patch_file,
        )?;

        let mut m = self.successor(head, sha, group_kind(&admitted))?;
        m.batches = admitted
            .iter()
            .flat_map(|a| a.batches.iter().cloned())
            .collect();
        m.wal.push(entry);
        m.next = max_next(&head.next, &cursor);
        add_stats(&mut m.lexical_stats, &built.sidecars.lexical_stats);
        let mut added: BTreeMap<String, u64> = BTreeMap::new();
        let mut fired: BTreeMap<String, u64> = BTreeMap::new();
        let mut by_batch: BTreeMap<String, u64> = BTreeMap::new();
        let mut immediate = Vec::new();
        let mut extra: BTreeMap<String, Value> = BTreeMap::new();
        let mut state_changes = 0u64;
        let mut triggered = 0u64;
        for a in &admitted {
            for (k, v) in &a.added {
                let e = added.entry(k.clone()).or_insert(0);
                *e = e.saturating_add(*v);
            }
            for (n, c) in &a.fired {
                let e = fired.entry(n.clone()).or_insert(0);
                *e = e.saturating_add(*c);
            }
            if a.triggered > 0 {
                by_batch.insert(a.batch_id.clone(), a.triggered);
            }
            state_changes = state_changes.saturating_add(a.state_changes);
            triggered = triggered.saturating_add(a.triggered);
            immediate.extend(
                a.immediate
                    .iter()
                    .map(|(t, id)| json!({"type": crate::target_type_name(*t), "id": id})),
            );
            for (k, v) in &a.extra {
                if let (Some(Value::Array(have)), Value::Array(more)) = (extra.get_mut(k), v) {
                    have.extend(more.iter().cloned());
                } else {
                    extra.insert(k.clone(), v.clone());
                }
            }
        }
        if !immediate.is_empty() {
            match extra.get_mut("immediate_erasures") {
                Some(Value::Array(have)) => have.extend(immediate),
                _ => {
                    extra.insert("immediate_erasures".to_owned(), Value::Array(immediate));
                }
            }
        }
        if !fired.is_empty() {
            extra.insert(
                "triggers".to_owned(),
                json!(fired
                    .iter()
                    .map(|(n, c)| json!({"name": n, "targets": c}))
                    .collect::<Vec<_>>()),
            );
        }
        if !by_batch.is_empty() {
            extra.insert("triggered_by_batch".to_owned(), json!(by_batch));
        }
        record_digests(
            &mut extra,
            admitted
                .iter()
                .filter_map(|a| a.digest.as_ref().map(|d| (a.batch_id.as_str(), d))),
        );
        m.summary = CommitSummary {
            added,
            state_changes,
            triggered,
            extra,
        };
        if let Some(fault) = take_spill_fault(st) {
            st.cached_snapshot = None;
            st.wal_floor = st.wal_floor.max(floor);
            return Err(fault);
        }
        let (prev_drop_tx, next_drop_tx) = self.drop_history_of(st, &m).await?;
        m.prev_drop_tx = prev_drop_tx;
        let new_sha = match store.commit_manifest(&m).await {
            Ok(Some(h)) => h,
            Ok(None) => {
                st.wal_floor = st.wal_floor.max(floor);
                let (h, _) = store.read_head(None).await?;
                if h.writer.epoch > self.epoch() {
                    self.fence();
                    return Err(not_committer(self.epoch()));
                }
                tracing::debug!(tx = %m.tx, "the head moved; re-planning the group");
                return Ok(AttemptEnd::Retry { stale: true });
            }
            Err(e) => {
                st.wal_floor = st.wal_floor.max(floor);
                st.last_head = None;
                if e.code() == ErrorCode::NotCommitter {
                    self.fence();
                }
                return Err(e);
            }
        };
        st.last_head = Some((m.tx, new_sha));
        st.drop_chain = Some((m.tx, next_drop_tx));
        st.wal_floor = st.wal_floor.max(floor);
        if let Some(rt) = st.spill.as_mut() {
            rt.since_watermark = rt.since_watermark.saturating_add(1);
        }
        st.cached_snapshot = None;
        drop(pre);
        let mut log = ChangeLog::default();
        log.record_wal(&built.data, &tent);
        let mut post = tent;
        post.fold_if_unshared(FOLD_DELTA_CAP);
        let post = Box::pin(self.settle_snapshot(st, m.tx, new_sha, Arc::new(post))).await;
        let mut adj = adj;
        adj.fold();
        let mut attrs = attrs;
        attrs.fold_if_unshared(FOLD_DELTA_CAP);
        st.cached_snapshot = Some(CachedSnapshot::new(
            m.tx,
            new_sha,
            post,
            Some(Arc::new(adj)),
            Some(Arc::new(attrs)),
        ));
        for a in admitted {
            let o = GroupCommitOutcome {
                batch_id: BatchId::parse(&a.batch_id)?,
                tx: m.tx,
                manifest_sha256: new_sha,
                kind: m.kind,
                idempotent_replay: false,
                state_hashes: batch_state_hashes(&built.data, &a.batch_id),
                assigned: a.assigned,
                triggered: a.triggered,
                wal_id: Some(wal_id),
            };
            st.wal_outcomes
                .insert(a.batch_id.clone(), o.clone(), a.digest);
            st.outcomes.insert(
                a.batch_id,
                CommitOutcome {
                    batch_id: o.batch_id.clone(),
                    tx: o.tx,
                    manifest_sha256: o.manifest_sha256,
                    kind: o.kind,
                    assigned: o.assigned.clone(),
                    triggered: o.triggered,
                    segments: Vec::new(),
                },
                a.digest,
            );
            outs.push((a.index, Ok(o)));
        }
        match encode_change_log(m.db_id, m.tx, &log, m.settings.changelog_uris) {
            Ok(bytes) => {
                if let Err(e) = put_change_log(store, m.tx, bytes).await {
                    tracing::warn!(tx = %m.tx, error = %e, "change log write failed (recoverable from the WAL)");
                }
            }
            Err(e) => tracing::warn!(tx = %m.tx, error = %e, "change log not encoded"),
        }
        if let Err(e) = write_view(store, &m, new_sha).await {
            tracing::warn!(tx = %m.tx, error = %e, "view write failed (commit is durable)");
        }
        tracing::info!(tx = %m.tx, wal = %wal_id, ops = outs.len(), "committed to the write-ahead log");
        Ok(AttemptEnd::Done(outs))
    }

    /// Commits a fact commit the committer produced itself through the
    /// write-ahead log, on `head` (its rows carry `head.tx + 1`). A lost
    /// manifest create is `conflict` (`stale_base`), as on the segment
    /// path.
    pub(crate) async fn commit_fresh_wal(
        &self,
        st: &mut State,
        head: &Manifest,
        sha: Sha256,
        fc: FactCommit,
    ) -> Result<FactResult> {
        let MainSegment::Fresh { data } = fc.main else {
            return Err(NormaError::invalid_request(
                "only rows the committer produced go through the write-ahead log here",
            ));
        };
        let inputs = [WalInput::Fresh(Box::new(FreshOp {
            kind: fc.kind,
            batch_id: fc.batch_id,
            batches: fc.batches,
            data,
            mode: fc.mode,
            added_counts: fc.added_counts,
            state_change_count: fc.state_change_count,
            extra_summary: fc.extra_summary,
            run_triggers: fc.run_triggers,
        }))];
        for _ in 0..MAX_WAL_ATTEMPTS {
            match Box::pin(self.wal_attempt(st, head, sha, &inputs, &[0])).await? {
                AttemptEnd::Done(mut outs) => {
                    let (_, r) = outs
                        .pop()
                        .ok_or_else(|| NormaError::new(ErrorCode::Unavailable, "no outcome"))?;
                    let o = r?;
                    let (m, _) = self.store().read_manifest_arc(o.tx).await?;
                    return Ok(FactResult {
                        manifest: (*m).clone(),
                        sha: o.manifest_sha256,
                        triggered: o.triggered,
                        segments: Vec::new(),
                    });
                }
                AttemptEnd::Retry { stale: false } => {}
                AttemptEnd::Retry { stale: true } => return Err(stale_base(head.tx)),
            }
        }
        Err(stale_base(head.tx))
    }

    /// Replaces the oldest write-ahead log entries `flushed` (a prefix of
    /// the head's `wal`, every one at or below `base_tx`) with the level-0
    /// segment `added`, built from their rows and written by maintenance
    /// (spec 07 §3.2). `stats` is applied to the head's `lexical_stats`
    /// (it differs from zero only when the flush removed erased content). The later entries stay; the state patches of the new
    /// segment and of every segment a flushed delta patch targets are
    /// materialized at the commit, so the flushed deltas are folded in.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `flushed` is empty or not a prefix of the
    /// head's write-ahead log, or `added` is live or unreserved; `conflict`
    /// (rule `compaction_base`) when a flushed entry is newer than
    /// `base_tx`; `not_committer` when fenced out; and store errors.
    pub async fn commit_wal_flush(
        &self,
        base_tx: Tx,
        flushed: &[SegmentId],
        added: SegmentEntry,
        stats: &LexicalStatsDelta,
        reason: &str,
    ) -> Result<(Manifest, Sha256)> {
        let mut st = self.lock().await;
        let (head, sha) = self.load_head(&mut st).await?;
        let store = &**self.store();
        if flushed.is_empty() {
            return Err(NormaError::invalid_request("a WAL flush flushes no entry"));
        }
        if flushed.len() > head.wal.len() || head.wal.iter().zip(flushed).any(|(w, id)| w.id != *id)
        {
            return Err(NormaError::invalid_request(
                "flushed entries must be the oldest entries of the write-ahead log",
            ));
        }
        if let Some(w) = head.wal[..flushed.len()].iter().find(|w| w.tx > base_tx) {
            return Err(rule_error(
                ErrorCode::Conflict,
                "compaction_base",
                format!("WAL entry {} is newer than base_tx {base_tx}", w.id),
            ));
        }
        if head.segment(added.id).is_some()
            || head.wal_entry(added.id).is_some()
            || added.id.get() >= head.next.segment_id
        {
            return Err(NormaError::invalid_request(format!(
                "added segment {} is live or was never reserved",
                added.id
            )));
        }
        let pack = store.read_pack(&head.pack).await?;
        let removed: BTreeSet<SegmentId> = flushed.iter().copied().collect();
        let live: BTreeSet<SegmentId> = head.segments.iter().map(|s| s.id).collect();
        let mut affected: BTreeSet<SegmentId> = BTreeSet::from([added.id]);
        for w in &head.wal[..flushed.len()] {
            let Some(p) = &w.delta_patch else { continue };
            let bytes = store
                .read_file(&normadb_store::FileRef::new(
                    p.path.clone(),
                    p.size,
                    p.sha256,
                ))
                .await?;
            let parsed = normadb_sidecar::DeltaPatchSidecar::parse(bytes, pack.hash())?;
            affected.extend(
                parsed
                    .touched_segments()
                    .into_iter()
                    .filter(|s| live.contains(s)),
            );
        }
        let mut m = self.successor(&head, sha, CommitKind::Compaction)?;
        let post = Box::pin(self.compacted_head(
            &mut st,
            &head,
            sha,
            m.tx,
            &removed,
            std::slice::from_ref(&added),
        ))
        .await?;
        let mut segments = head.segments.clone();
        let added_id = added.id;
        segments.push(added);
        segments.sort_by_key(|s| s.id);
        crate::patches::materialize_patches(
            store,
            &pack,
            head.layout_epoch,
            post.snapshot(),
            &mut segments,
            &affected,
            m.tx,
        )
        .await?;
        m.segments = segments;
        m.wal = head.wal[flushed.len()..].to_vec();
        sub_stats(&mut m.lexical_stats, &stats.removed);
        add_stats(&mut m.lexical_stats, &stats.added);
        m.summary.extra.insert(
            "wal_flush".to_owned(),
            json!({
                "base_tx": base_tx,
                "flushed": flushed.iter().map(ToString::to_string).collect::<Vec<_>>(),
                "added": added_id.to_string(),
                "reason": reason,
            }),
        );
        let sha = self.finish_commit(&mut st, &mut m, None).await?;
        self.install_compacted(&mut st, m.tx, sha, post).await;
        drop(st);
        tracing::info!(tx = %m.tx, flushed = flushed.len(), segment = %added_id, "write-ahead log flushed");
        Ok((m, sha))
    }
}

/// What a write-ahead log flush removes from and adds to the head's
/// `lexical_stats`: the flushed entries' contribution and the new
/// segment's.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LexicalStatsDelta {
    /// Statistics the flushed entries contributed.
    pub removed: BTreeMap<String, LexicalFieldStats>,
    /// Statistics of the new segment.
    pub added: BTreeMap<String, LexicalFieldStats>,
}

fn sub_stats(
    into: &mut BTreeMap<String, LexicalFieldStats>,
    delta: &BTreeMap<String, LexicalFieldStats>,
) {
    for (k, v) in delta {
        if let Some(e) = into.get_mut(k) {
            e.docs = e.docs.saturating_sub(v.docs);
            e.total_len = e.total_len.saturating_sub(v.total_len);
        }
    }
}

#[cold]
#[inline(never)]
fn stale_base(tx: Tx) -> NormaError {
    NormaError::with_details(
        ErrorCode::Conflict,
        format!("another writer committed above tx {tx} first"),
        vec![ErrorDetail::rule(
            "stale_base",
            "the head moved during the commit",
        )],
    )
}

pub(crate) fn prior_from_manifest(m: &Manifest, sha: Sha256, batch_id: &str) -> PriorCommit {
    let tx = m.tx;
    let triggered_by_batch = m
        .summary
        .extra
        .get("triggered_by_batch")
        .and_then(Value::as_object)
        .map(|o| {
            o.iter()
                .filter_map(|(k, v)| v.as_u64().map(|n| (k.clone(), n)))
                .collect()
        })
        .unwrap_or_default();
    PriorCommit {
        tx,
        sha,
        kind: m.kind,
        segments: m
            .segments
            .iter()
            .filter(|s| s.tx_min == tx && s.tx_max == tx)
            .cloned()
            .collect(),
        triggered: m.summary.triggered,
        wal: m.wal.iter().find(|w| w.tx == tx).cloned(),
        triggered_by_batch,
        request_digest: crate::idempotency::recorded_digest(&m.summary.extra, batch_id),
    }
}
