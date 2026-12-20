//! The builder pipeline (spec 03 §6): a staged batch in, a delta segment and
//! a commit request out.
//!
//! [`SegmentBuilder::build_batch`] runs the seven steps of spec 03 §6:
//!
//! 1. load the manifest at `base_tx`, its pack and a [`DatabaseSnapshot`];
//! 2. resolve URIs, batch-local references and existing IDs, deduplicating
//!    ACL sets against the stored ones;
//! 3. assign IDs from the reservation in batch row order;
//! 4. complete state rows for state changes, resolutions and redirects from
//!    the state at `base_tx`;
//! 5. chunk texts into blocks, attach passages and vectors, and sort every
//!    table (spec 02 §4.1);
//! 6. build every sidecar and write canonical and sidecar files under
//!    `segments/<segment_id>/`;
//! 7. return a [`CommitRequest`] with the touch set and assigned IDs.
//!
//! Steps 2–4 are a pure function ([`plan_batch`], in `resolve`) of the batch,
//! the pack, the snapshot, the transaction numbers, the reservation and the
//! principal; steps 5–7 (`assemble`) sort, build sidecars, write the files
//! and assemble the request.
//!
//! The segment's rows carry `created_tx = tx = target_tx`, so a request can
//! only be committed as commit `target_tx`; if the head has moved, the
//! committer rejects it and the batch is rebuilt on the new head.
//!
//! The builder checks what it needs to build: references, spans over texts
//! of the batch, pack vocabulary (kinds, tiers, flags, vector spaces) and
//! the permissions the batch needs (`authority`): review decisions,
//! including rejecting an item another principal created, erasures and
//! imports. Kernel and pack
//! invariants over the database as a whole are the committer's
//! (spec 03 §7 step 3).

mod assemble;
mod authority;
mod resolve;

use std::collections::{BTreeMap, BTreeSet};

use normadb_pack::DomainPack;
use normadb_store::{DatabaseStore, LexicalFieldStats, Manifest, SegmentEntry};
use normadb_types::{
    CommitKind, EdgeId, Identity, LayoutEpoch, MentionId, NodeId, NormaError, Result, Sha256,
    TargetType, Tx, VersionId, VersionKey,
};
use serde::{Deserialize, Serialize};

pub use authority::REJECT_NEEDS_REVIEW_RULE;
pub use resolve::{invariant_edge_kinds, plan_batch, BatchPlan};

use crate::build::family::MapFamily;
use crate::build::ids::{AssignedIds, IdReservation};
use crate::build::is_false;
use crate::build::segment::{BuiltSidecars, DEFAULT_MAX_SEGMENT_PASSAGES};
use crate::build::snapshot::{DatabaseSnapshot, Snapshot};
use crate::build::staging::StagedBatch;

/// The keys a commit touches, for conflict detection (spec 03 §7 step 2).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TouchSet {
    /// URIs (canonical and alias) the commit creates.
    pub created_uris: BTreeSet<String>,
    /// Version keys the commit adds versions to or changes.
    pub version_keys: BTreeSet<VersionKey>,
    /// Versions whose state the commit changes (including erasures).
    pub changed_versions: BTreeSet<VersionId>,
    /// Edges whose state the commit changes (including erasures).
    pub changed_edges: BTreeSet<EdgeId>,
    /// Mentions whose state the commit changes (resolutions, erasures).
    pub changed_mentions: BTreeSet<MentionId>,
    /// Nodes whose redirect the commit changes.
    pub changed_nodes: BTreeSet<NodeId>,
    /// Endpoints of edges the commit adds or changes, for edge kinds with
    /// pack invariants.
    pub edge_endpoints: BTreeSet<NodeId>,
    /// Existing mentions that added edges point to. Their resolution is
    /// baked into the graph sidecars, so a concurrent resolution conflicts.
    pub referenced_mentions: BTreeSet<MentionId>,
}

fn meets<T: Ord>(a: &BTreeSet<T>, b: &BTreeSet<T>) -> bool {
    let (small, large) = if a.len() <= b.len() { (a, b) } else { (b, a) };
    small.iter().any(|x| large.contains(x))
}

impl TouchSet {
    /// Whether two touch sets conflict: they share a created URI, a version
    /// key, a changed item, an invariant-bearing endpoint, or one changes a
    /// mention the other's edges point to.
    #[must_use]
    pub fn intersects(&self, other: &Self) -> bool {
        meets(&self.created_uris, &other.created_uris)
            || meets(&self.version_keys, &other.version_keys)
            || meets(&self.changed_versions, &other.changed_versions)
            || meets(&self.changed_edges, &other.changed_edges)
            || meets(&self.changed_mentions, &other.changed_mentions)
            || meets(&self.changed_nodes, &other.changed_nodes)
            || meets(&self.edge_endpoints, &other.edge_endpoints)
            || meets(&self.referenced_mentions, &other.changed_mentions)
            || meets(&self.changed_mentions, &other.referenced_mentions)
    }

    /// Whether the touch set is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.created_uris.is_empty()
            && self.version_keys.is_empty()
            && self.changed_versions.is_empty()
            && self.changed_edges.is_empty()
            && self.changed_mentions.is_empty()
            && self.changed_nodes.is_empty()
            && self.edge_endpoints.is_empty()
            && self.referenced_mentions.is_empty()
    }
}

/// What a builder submits to the committer (spec 03 §6 step 7). It is also
/// stored as `staging/<batch_id>/built.json` so a query node can serve the
/// batch as an overlay (spec 03 §13).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitRequest {
    /// The batch.
    pub batch_id: normadb_types::BatchId,
    /// The commit the build is based on.
    pub base_tx: Tx,
    /// The commit the request must become (`base_tx + 1`).
    pub target_tx: Tx,
    /// The commit kind the request implies.
    pub kind: CommitKind,
    /// The pack the segment was built with.
    pub pack_sha256: Sha256,
    /// The layout epoch of its sidecars.
    pub layout_epoch: LayoutEpoch,
    /// The writing principal.
    pub principal: String,
    /// Its principal class.
    pub principal_class: String,
    /// The reservation the IDs were drawn from.
    pub reservation: IdReservation,
    /// The delta segment, with every file's size and hash.
    pub segment: SegmentEntry,
    /// Per lexical field: what the segment adds to `lexical_stats`.
    pub lexical_stats_delta: BTreeMap<String, LexicalFieldStats>,
    /// The keys the request touches.
    pub touch_set: TouchSet,
    /// IDs assigned to batch-local names.
    pub assigned: AssignedIds,
    /// Rows added per table, for the manifest summary.
    pub added_counts: BTreeMap<String, u64>,
    /// State rows written for state changes, resolutions and redirects.
    pub state_change_count: u64,
    /// Erasures to be made physical without waiting for compaction.
    pub immediate_erasures: Vec<(TargetType, u64)>,
    /// `expect_tx` preconditions to re-check against the head.
    pub expect_txs: Vec<(TargetType, u64, Tx)>,
    /// Whether the batch is an explicit import (K7 allows new items to
    /// start `rejected`; the builder requires `admin`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub import: bool,
}

/// Builds delta segments from staged batches.
#[derive(Clone, Debug)]
pub struct SegmentBuilder {
    /// The level recorded for delta segments (0).
    pub level: u32,
    /// The most passages one delta segment may hold; a larger batch is
    /// refused. Defaults to [`DEFAULT_MAX_SEGMENT_PASSAGES`].
    pub max_segment_passages: u64,
}

impl Default for SegmentBuilder {
    fn default() -> Self {
        Self {
            level: 0,
            max_segment_passages: DEFAULT_MAX_SEGMENT_PASSAGES,
        }
    }
}

impl SegmentBuilder {
    /// A builder for level-0 delta segments.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The same builder with another passage cap.
    #[must_use]
    pub fn with_max_segment_passages(mut self, max: u64) -> Self {
        self.max_segment_passages = max;
        self
    }

    /// Builds `batch` on commit `base_tx` (spec 03 §6) and writes the
    /// segment's files. Nothing is committed.
    ///
    /// Loads the head state at `base_tx` from the canonical tables; a
    /// caller that already holds it (the committer's cached snapshot) uses
    /// [`build_batch_with_snapshot`](Self::build_batch_with_snapshot).
    ///
    /// Sidecars are built on the current rayon pool; their bytes do not
    /// depend on its size.
    ///
    /// # Errors
    ///
    /// `invalid_request` if `target_tx` is not `base_tx + 1`, the batch
    /// has invalid rows (one detail per row) or its segment would hold more
    /// than `max_segment_passages` passages; `forbidden` for a missing
    /// permission; `conflict` for an `expect_tx` mismatch or an exhausted
    /// reservation; any object-store, decoding or encoding error.
    pub async fn build_batch(
        &self,
        store: &DatabaseStore,
        batch: &StagedBatch,
        base_tx: Tx,
        target_tx: Tx,
        reservation: IdReservation,
        principal: &Identity,
    ) -> Result<CommitRequest> {
        Ok(self
            .build_batch_with_sidecars(store, batch, base_tx, target_tx, reservation, principal)
            .await?
            .0)
    }

    /// [`build_batch`](Self::build_batch), also returning the sidecars.
    ///
    /// # Errors
    ///
    /// As [`build_batch`](Self::build_batch).
    pub async fn build_batch_with_sidecars(
        &self,
        store: &DatabaseStore,
        batch: &StagedBatch,
        base_tx: Tx,
        target_tx: Tx,
        reservation: IdReservation,
        principal: &Identity,
    ) -> Result<(CommitRequest, BuiltSidecars)> {
        check_tx_pair(base_tx, target_tx)?;
        let (manifest, _) = store.read_manifest_arc(base_tx).await?;
        let (snapshot, pack) = tokio::try_join!(
            DatabaseSnapshot::load_without_shadows(store, &manifest),
            store.read_pack(&manifest.pack),
        )?;
        check_snapshot_at(&snapshot, base_tx)?;
        let job = BuildJob {
            store,
            manifest: &manifest,
            pack: &pack,
            batch,
            base_tx,
            target_tx,
            reservation,
            principal,
            level: self.level,
            max_segment_passages: self.max_segment_passages,
        };
        job.run(&snapshot).await
    }

    /// [`build_batch`](Self::build_batch) over a snapshot the caller already
    /// holds. `snapshot` must be the head state at `base_tx`
    /// (`snapshot.as_of() == Some(base_tx)`), as [`DatabaseSnapshot::load`]
    /// returns it; no canonical table is scanned.
    ///
    /// # Errors
    ///
    /// As [`build_batch`](Self::build_batch), and `invalid_request` if the
    /// snapshot is not at `base_tx`.
    #[expect(
        clippy::too_many_arguments,
        reason = "public API: the build inputs are independent values"
    )]
    pub async fn build_batch_with_snapshot<M: MapFamily>(
        &self,
        store: &DatabaseStore,
        batch: &StagedBatch,
        base_tx: Tx,
        target_tx: Tx,
        reservation: IdReservation,
        principal: &Identity,
        snapshot: &Snapshot<M>,
    ) -> Result<CommitRequest> {
        Ok(self
            .build_batch_with_snapshot_and_sidecars(
                store,
                batch,
                base_tx,
                target_tx,
                reservation,
                principal,
                snapshot,
            )
            .await?
            .0)
    }

    /// [`build_batch_with_snapshot`](Self::build_batch_with_snapshot), also
    /// returning the sidecars.
    ///
    /// # Errors
    ///
    /// As [`build_batch_with_snapshot`](Self::build_batch_with_snapshot).
    #[expect(
        clippy::too_many_arguments,
        reason = "public API: the build inputs are independent values"
    )]
    pub async fn build_batch_with_snapshot_and_sidecars<M: MapFamily>(
        &self,
        store: &DatabaseStore,
        batch: &StagedBatch,
        base_tx: Tx,
        target_tx: Tx,
        reservation: IdReservation,
        principal: &Identity,
        snapshot: &Snapshot<M>,
    ) -> Result<(CommitRequest, BuiltSidecars)> {
        check_tx_pair(base_tx, target_tx)?;
        check_snapshot_at(snapshot, base_tx)?;
        let (manifest, _) = store.read_manifest_arc(base_tx).await?;
        let pack = store.read_pack(&manifest.pack).await?;
        let job = BuildJob {
            store,
            manifest: &manifest,
            pack: &pack,
            batch,
            base_tx,
            target_tx,
            reservation,
            principal,
            level: self.level,
            max_segment_passages: self.max_segment_passages,
        };
        job.run(snapshot).await
    }
}

/// The inputs of one build once the manifest and pack are known.
#[derive(Clone, Copy)]
struct BuildJob<'a> {
    store: &'a DatabaseStore,
    manifest: &'a Manifest,
    pack: &'a DomainPack,
    batch: &'a StagedBatch,
    base_tx: Tx,
    target_tx: Tx,
    reservation: IdReservation,
    principal: &'a Identity,
    level: u32,
    max_segment_passages: u64,
}

impl BuildJob<'_> {
    /// Steps 2–7 over `snapshot`, the state at `base_tx`.
    async fn run<M: MapFamily>(
        self,
        snapshot: &Snapshot<M>,
    ) -> Result<(CommitRequest, BuiltSidecars)> {
        let plan = plan_batch(
            self.batch,
            self.pack,
            snapshot,
            self.target_tx,
            self.reservation,
            self.principal,
        )?;
        assemble::assemble(self, snapshot, plan).await
    }
}

fn check_snapshot_at<M: MapFamily>(snapshot: &Snapshot<M>, base_tx: Tx) -> Result<()> {
    if snapshot.as_of() != Some(base_tx) {
        return Err(NormaError::invalid_request(format!(
            "the snapshot reflects tx {:?}, not the base tx {base_tx}",
            snapshot.as_of().map(Tx::get)
        )));
    }
    Ok(())
}

fn check_tx_pair(base_tx: Tx, target_tx: Tx) -> Result<()> {
    if base_tx.checked_next() != Some(target_tx) {
        return Err(NormaError::invalid_request(format!(
            "target_tx {target_tx} must be base_tx + 1 (base_tx {base_tx})"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn n(i: u32) -> NodeId {
        NodeId::new(i).unwrap()
    }

    #[test]
    fn touch_set_intersection() {
        let mut a = TouchSet::default();
        let mut b = TouchSet::default();
        assert!(!a.intersects(&b));
        a.created_uris.insert("/x".into());
        b.created_uris.insert("/y".into());
        assert!(!a.intersects(&b));
        b.created_uris.insert("/x".into());
        assert!(a.intersects(&b) && b.intersects(&a));

        let mut c = TouchSet::default();
        c.version_keys.insert(VersionKey::new(n(1), "en"));
        let mut d = TouchSet::default();
        d.version_keys.insert(VersionKey::new(n(1), "ar"));
        assert!(!c.intersects(&d));
        d.version_keys.insert(VersionKey::new(n(1), "en"));
        assert!(c.intersects(&d));

        let mut e = TouchSet::default();
        e.edge_endpoints.insert(n(5));
        let mut f = TouchSet::default();
        f.changed_nodes.insert(n(5));
        assert!(!e.intersects(&f), "different key kinds never meet");
        f.edge_endpoints.insert(n(5));
        assert!(e.intersects(&f));

        let m = MentionId::new(9).unwrap();
        let mut g = TouchSet::default();
        g.referenced_mentions.insert(m);
        let mut h = TouchSet::default();
        h.referenced_mentions.insert(m);
        assert!(!g.intersects(&h));
        h.changed_mentions.insert(m);
        assert!(g.intersects(&h) && h.intersects(&g));

        let mut v1 = TouchSet::default();
        v1.changed_versions.insert(VersionId::new(3).unwrap());
        let mut v2 = TouchSet::default();
        v2.changed_edges.insert(EdgeId::new(3).unwrap());
        assert!(!v1.intersects(&v2));
        assert!(TouchSet::default().is_empty() && !v1.is_empty());
    }

    #[test]
    fn invariant_kinds_of_the_legal_pack() {
        let pack = DomainPack::parse(include_str!("../../../../../packs/legal.pack.toml")).unwrap();
        let k = invariant_edge_kinds(&pack);
        for name in ["part_of", "implements", "decided_in"] {
            assert!(k.contains(name), "{name}");
        }
        assert!(!k.contains("cites"));
    }
}
