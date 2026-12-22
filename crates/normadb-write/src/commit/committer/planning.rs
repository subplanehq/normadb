use std::collections::BTreeMap;
use std::sync::Arc;

use crate::build::{AssignedIds, CompactSnapshot, ReservationRequest, StagedBatch};
use normadb_store::offload::in_place;
use normadb_store::{LexicalFieldStats, Manifest, NextIds};
use normadb_types::{
    BatchId, CommitKind, ErrorCode, Lifecycle, NormaError, Result, SegmentId, Sha256, Tx,
};
use serde::{Deserialize, Serialize};

use crate::commit::attrs::{AttrIndex, AttrIndexSpec};
use crate::commit::context::{Adjacency, AdjacencySpec};

use super::State;

/// How many IDs of each space a caller asks for (spec 03 §6.1).
pub type IdCountRequest = ReservationRequest;

/// Smallest block reserved per space when the pool runs low.
pub const RESERVE_BLOCK: ReservationRequest = ReservationRequest {
    node_id: 4096,
    version_id: 16_384,
    edge_id: 65_536,
    mention_id: 16_384,
    review_id: 4096,
    acl_set_id: 256,
    segment_id: 64,
};

/// How often [`Committer::stage_build_and_commit`](crate::commit::Committer::stage_build_and_commit) rebuilds after a
/// retryable conflict before giving up.
pub const MAX_BUILD_ATTEMPTS: usize = 8;

/// The result of a committed batch (spec 08 §6.1 batch status).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitOutcome {
    /// The batch.
    pub batch_id: BatchId,
    /// The commit that made it visible.
    pub tx: Tx,
    /// Hash of that manifest.
    pub manifest_sha256: Sha256,
    /// The commit kind.
    pub kind: CommitKind,
    /// Whether the batch was already committed and this is its original
    /// outcome.
    #[serde(default)]
    pub idempotent_replay: bool,
    /// IDs assigned to the batch's local names.
    pub assigned: AssignedIds,
    /// State rows produced by triggers.
    pub triggered: u64,
    /// Segments the commit added.
    pub segments: Vec<SegmentId>,
}

/// Preconditions and idempotency data of
/// [`Committer::stage_build_and_commit_with`](crate::commit::Committer::stage_build_and_commit_with).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StageOptions {
    /// Commit only while no commit after this one changed data
    /// (`expected_head_tx`).
    pub expected_head_tx: Option<Tx>,
    /// The request digest recorded with the batch and compared when the
    /// batch is replayed.
    pub request_digest: Option<Sha256>,
}

impl StageOptions {
    /// Adds an `expected_head_tx` precondition.
    #[must_use]
    pub fn with_expected_head_tx(mut self, tx: Tx) -> Self {
        self.expected_head_tx = Some(tx);
        self
    }
}

#[cold]
#[inline(never)]
fn head_moved(head: Tx, expected: Tx) -> NormaError {
    let msg = format!("the head is tx {head}, expected {expected}");
    NormaError::with_details(
        ErrorCode::Conflict,
        msg.clone(),
        vec![normadb_types::ErrorDetail::rule("expected_head_tx", msg)],
    )
    .with_param("expected_head_tx")
}

/// Checks an `expected_head_tx` pin against the head. A pin on tx `t`
/// holds while every commit after `t` is data-neutral
/// ([`CommitKind::is_data_neutral`]): `floor` is the newest commit at or
/// below `head` that is not ([`Committer::pin_floor`](super::Committer::pin_floor)),
/// so the pin holds for any `t` from `floor` up to `head`. A client that
/// read the head before a committer's epoch commit, an ID reservation or
/// a WAL flush does not see a moved head.
pub(crate) fn check_pinned_head(head: Tx, expected: Option<Tx>, floor: Tx) -> Result<()> {
    match expected {
        Some(t) if !pin_holds(head, t, floor) => Err(head_moved(head, t)),
        _ => Ok(()),
    }
}

/// Whether an `expected_head_tx` pin on `pin` holds at `head`, whose
/// newest data-changing commit at or below it is `floor`
/// ([`Committer::pin_floor`](super::Committer::pin_floor)).
#[must_use]
#[inline]
pub const fn pin_holds(head: Tx, pin: Tx, floor: Tx) -> bool {
    floor.get() <= pin.get() && pin.get() <= head.get()
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Pool {
    pub(super) cursor: [u64; 7],
    pub(super) limit: [u64; 7],
}

pub(super) fn arr(n: &NextIds) -> [u64; 7] {
    [
        u64::from(n.node_id),
        n.version_id,
        n.edge_id,
        n.mention_id,
        n.review_id,
        u64::from(n.acl_set_id),
        n.segment_id,
    ]
}

pub(super) fn req_arr(r: &ReservationRequest) -> [u64; 7] {
    [
        r.node_id,
        r.version_id,
        r.edge_id,
        r.mention_id,
        r.review_id,
        r.acl_set_id,
        r.segment_id,
    ]
}

pub(super) fn from_arr(a: [u64; 7]) -> Result<NextIds> {
    let u32_of = |v: u64, what: &str| {
        u32::try_from(v)
            .map_err(|_| NormaError::invalid_request(format!("{what} mark exceeds u32")))
    };
    Ok(NextIds {
        node_id: u32_of(a[0], "node_id")?,
        version_id: a[1],
        edge_id: a[2],
        mention_id: a[3],
        review_id: a[4],
        acl_set_id: u32_of(a[5], "acl_set_id")?,
        segment_id: a[6],
    })
}

/// How many commits the head snapshot is advanced across before it is
/// loaded from the store instead.
pub const MAX_SNAPSHOT_CATCH_UP: u64 = 64;

/// How many batch outcomes a committer keeps in memory. An older batch is
/// still answered, from the manifest log through the batch index.
pub const MAX_CACHED_OUTCOMES: usize = 4_096;

#[derive(Debug)]
pub(crate) struct OutcomeCache<T = CommitOutcome> {
    pub(super) entries: BTreeMap<String, CachedOutcome<T>>,
    pub(super) order: BTreeMap<u64, String>,
    clock: u64,
}

#[derive(Debug)]
pub(super) struct CachedOutcome<T> {
    outcome: T,
    digest: Option<Sha256>,
    used: u64,
}

impl<T> Default for OutcomeCache<T> {
    fn default() -> Self {
        Self {
            entries: BTreeMap::new(),
            order: BTreeMap::new(),
            clock: 0,
        }
    }
}

impl<T: Clone> OutcomeCache<T> {
    pub(crate) fn get(&mut self, batch_id: &str) -> Option<(T, Option<Sha256>)> {
        let e = self.entries.get_mut(batch_id)?;
        self.clock += 1;
        if let Some(key) = self.order.remove(&e.used) {
            self.order.insert(self.clock, key);
        }
        e.used = self.clock;
        Some((e.outcome.clone(), e.digest))
    }

    pub(crate) fn insert(&mut self, batch_id: String, outcome: T, digest: Option<Sha256>) {
        self.clock += 1;
        let entry = CachedOutcome {
            outcome,
            digest,
            used: self.clock,
        };
        if let Some(old) = self.entries.insert(batch_id.clone(), entry) {
            self.order.remove(&old.used);
        }
        self.order.insert(self.clock, batch_id);
        while self.entries.len() > MAX_CACHED_OUTCOMES {
            let Some((_, oldest)) = self.order.pop_first() else {
                break;
            };
            self.entries.remove(&oldest);
        }
    }
}

pub(crate) fn not_committer(epoch: u64) -> NormaError {
    NormaError::new(
        ErrorCode::NotCommitter,
        format!("this committer (epoch {epoch}) is fenced out by newer epoch"),
    )
}

pub(crate) fn add_stats(
    into: &mut BTreeMap<String, LexicalFieldStats>,
    delta: &BTreeMap<String, LexicalFieldStats>,
) {
    for (k, v) in delta {
        let e = into.entry(k.clone()).or_default();
        e.docs = e.docs.saturating_add(v.docs);
        e.total_len = e.total_len.saturating_add(v.total_len);
    }
}

/// An upper bound of the IDs a batch can consume: a state change or
/// resolution that sets `rejected` or `retracted` may add a `reject`
/// review.
#[must_use]
pub fn estimate_ids(batch: &StagedBatch) -> IdCountRequest {
    let n = |x: usize| u64::try_from(x).unwrap_or(u64::MAX);
    let ends = |l: Option<Lifecycle>| l.is_some_and(Lifecycle::is_terminal);
    let refusals = batch
        .state_changes
        .iter()
        .filter(|c| ends(c.set.lifecycle))
        .count()
        + batch
            .resolutions
            .iter()
            .filter(|r| ends(r.lifecycle))
            .count();
    ReservationRequest {
        node_id: n(batch.nodes.len()),
        version_id: n(batch.versions.len()),
        edge_id: n(batch.edges.len()),
        mention_id: n(batch.mentions.len()),
        review_id: n(batch.reviews.len() + refusals),
        acl_set_id: n(batch.versions.len() + batch.edges.len() + batch.state_changes.len()),
        segment_id: 1,
    }
}

/// The adjacency of `snap` for the pairs of `spec`, the snapshot
/// [`Committer::head_snapshot`](crate::commit::Committer::head_snapshot) just returned: cached with it, and built
/// (O(database)) only when missing or built for other pairs.
pub(crate) fn head_adjacency(
    st: &mut State,
    snap: &Arc<CompactSnapshot>,
    spec: &AdjacencySpec,
) -> Arc<Adjacency> {
    match &mut st.cached_snapshot {
        Some(c) if Arc::ptr_eq(&c.snap, snap) => {
            if let Some(a) = c.adj.as_ref().filter(|a| a.spec() == spec) {
                return Arc::clone(a);
            }
            let a = Arc::new(in_place(|| Adjacency::build(&**snap, spec.clone())));
            c.adj = Some(Arc::clone(&a));
            a
        }
        _ => Arc::new(in_place(|| Adjacency::build(&**snap, spec.clone()))),
    }
}

/// The attribute index of `snap` for the keys of `spec`, the snapshot
/// [`Committer::head_snapshot`](crate::commit::Committer::head_snapshot) just returned: cached with it, and built
/// (O(database)) only when missing or built for other keys.
pub(crate) fn head_attrs(
    st: &mut State,
    snap: &Arc<CompactSnapshot>,
    spec: &AttrIndexSpec,
) -> Arc<AttrIndex> {
    match &mut st.cached_snapshot {
        Some(c) if Arc::ptr_eq(&c.snap, snap) => {
            if let Some(a) = c.attrs.as_ref().filter(|a| a.spec() == spec) {
                return Arc::clone(a);
            }
            let a = Arc::new(in_place(|| AttrIndex::build(spec.clone(), &**snap)));
            c.attrs = Some(Arc::clone(&a));
            a
        }
        _ => Arc::new(in_place(|| AttrIndex::build(spec.clone(), &**snap))),
    }
}

/// Keeps the cached snapshot in step with a commit `m` (hash `sha`) that
/// adds no facts (`reserve`, `settings`, `pack`, `epoch`): only `as_of`
/// moves. Any other commit takes it out: a fact commit installs its own
/// post-state afterwards, and a compaction the remapped one
/// ([`CompactedHead::install`](super::CompactedHead::install)), so neither reloads the database.
pub(super) fn roll_snapshot(st: &mut State, m: &Manifest, sha: Sha256) {
    let Some(mut c) = st.cached_snapshot.take() else {
        return;
    };
    let follows = c.tx.checked_next() == Some(m.tx) && m.prev_sha256 == Some(c.sha);
    let rows_unchanged = matches!(
        m.kind,
        CommitKind::Reserve | CommitKind::Settings | CommitKind::Pack | CommitKind::Epoch
    );
    if follows && rows_unchanged && Arc::make_mut(&mut c.snap).advance_as_of(m.tx).is_ok() {
        c.tx = m.tx;
        c.sha = sha;
        st.cached_snapshot = Some(c);
    }
}
