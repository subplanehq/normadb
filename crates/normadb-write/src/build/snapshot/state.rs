//! Snapshot state construction, indexing and derived indices.

use std::borrow::Cow;
use std::collections::BTreeSet;

use normadb_types::{
    compute_shadows, NodeId, NormaError, ResolutionMember, Result, SegmentId, Tx, VersionId,
    VersionKey,
};

use crate::build::compact::Probe;
use crate::build::family::{MapFamily, MapStore, Stored, StoredKey};
use crate::build::resolution::{is_resolution_member, resolution_member, SupersessionPolicy};
use crate::build::segment::SegmentData;
use crate::build::view::SnapshotView;

use super::{ItemEntry, Snapshot, VersionEntry};

/// Keeps the row with the smallest `tx` under `key` (the effective erasure
/// or withdrawal); a tie keeps the row already there.
pub(super) fn keep_earliest<K: Probe + Clone, V: Clone, S: MapStore<K, V>>(
    map: &mut S,
    key: K,
    row: V,
    tx: impl Fn(&V) -> Tx,
) {
    if map.get(&key).is_none_or(|old| tx(&row) < tx(&old)) {
        map.insert(key, row);
    }
}

/// Clones the metadata rows of `d` that are visible at `as_of`; content
/// tables are left empty.
pub(super) fn visible_metadata(d: &SegmentData, as_of: Option<Tx>) -> SegmentData {
    fn keep<T: Clone>(rows: &[T], visible: impl Fn(&T) -> bool) -> Vec<T> {
        rows.iter().filter(|r| visible(r)).cloned().collect()
    }
    let vis = |tx: Tx| as_of.is_none_or(|a| tx <= a);
    SegmentData {
        nodes: keep(&d.nodes, |r| vis(r.created_tx)),
        uri_aliases: keep(&d.uri_aliases, |r| vis(r.created_tx)),
        node_state: keep(&d.node_state, |r| vis(r.tx)),
        versions: keep(&d.versions, |r| vis(r.created_tx)),
        version_state: keep(&d.version_state, |r| vis(r.tx)),
        edges: keep(&d.edges, |r| vis(r.created_tx)),
        edge_state: keep(&d.edge_state, |r| vis(r.tx)),
        mentions: keep(&d.mentions, |r| vis(r.created_tx)),
        mention_state: keep(&d.mention_state, |r| vis(r.tx)),
        reviews: keep(&d.reviews, |r| vis(r.tx)),
        acl_sets: keep(&d.acl_sets, |r| vis(r.created_tx)),
        erasures: keep(&d.erasures, |r| vis(r.tx)),
        withdrawals: keep(&d.withdrawals, |r| vis(r.tx)),
        ..SegmentData::default()
    }
}

/// The batch that created a version: the `batch_id` of its state row at
/// `created_tx`.
fn created_batch_of(e: &VersionEntry) -> Option<&str> {
    let ctx = e.row()?.created_tx;
    e.states
        .iter()
        .find(|s| s.row.tx == ctx)
        .map(|s| s.row.batch_id.as_str())
}

/// Removes `id` from the set under `key`, dropping an emptied set.
pub(super) fn unlink_id<K: Clone, T: Ord + Clone, S: MapStore<K, BTreeSet<T>>>(
    map: &mut S,
    key: &K,
    id: &T,
) {
    let emptied = match map.get_mut(key) {
        Some(set) => {
            set.remove(id);
            set.is_empty()
        }
        None => false,
    };
    if emptied {
        map.remove(key);
    }
}

impl<M: MapFamily> Snapshot<M> {
    /// An empty snapshot (a database with no segments), under the default
    /// [`SupersessionPolicy`] (every kind uses supersession).
    #[must_use]
    pub fn empty(as_of: Option<Tx>) -> Self {
        Self {
            as_of,
            ..Default::default()
        }
    }

    /// An empty snapshot under `policy`.
    #[must_use]
    pub fn empty_with_policy(as_of: Option<Tx>, policy: SupersessionPolicy) -> Self {
        Self {
            as_of,
            policy,
            ..Default::default()
        }
    }

    /// The same snapshot under `policy` (resolution sets and shadows are
    /// recomputed when it differs).
    #[must_use]
    pub fn with_supersession_policy(mut self, policy: SupersessionPolicy) -> Self {
        self.set_supersession_policy(policy);
        self
    }

    /// Replaces the supersession policy, recomputing resolution sets and
    /// shadow records when it differs.
    pub fn set_supersession_policy(&mut self, policy: SupersessionPolicy) {
        if self.policy != policy {
            self.policy = policy;
            self.recompute_derived();
        }
    }

    /// The supersession policy.
    #[must_use]
    pub fn supersession_policy(&self) -> &SupersessionPolicy {
        &self.policy
    }

    /// Whether the snapshot maintains resolution sets and shadow records
    /// (false only for one loaded with
    /// [`load_without_shadows`](Self::load_without_shadows)).
    #[must_use]
    pub fn derives_resolution(&self) -> bool {
        !self.skip_resolution
    }

    /// The commit the snapshot reflects (`None` for an unbounded snapshot).
    #[must_use]
    pub fn as_of(&self) -> Option<Tx> {
        self.as_of
    }

    /// Merges the private delta of every map into its shared storage. A
    /// snapshot advanced from a shared one by
    /// [`apply_segment_data`](Self::apply_segment_data) keeps its changes in
    /// deltas over the shared maps; folding never changes what the snapshot
    /// reads.
    pub fn fold(&mut self) {
        self.uris.fold();
        self.uris_by_node.fold();
        self.nodes.fold();
        self.orphan_node_states.fold();
        self.versions.fold();
        self.versions_by_node.fold();
        self.edges.fold();
        self.mentions.fold();
        self.acl_sets.fold();
        self.acl_ids.fold();
        self.erasures.fold();
        self.withdrawals.fold();
        self.reviews.fold();
        self.segment_versions.fold();
        self.segment_edges.fold();
        self.created_batches.fold();
        self.versions_by_batch.fold();
        self.version_keys.fold();
        self.key_versions.fold();
        self.resolution_sets.fold();
        self.shadows.fold();
    }

    pub(crate) fn seal_delta(&mut self) {
        self.uris.seal_delta();
        self.uris_by_node.seal_delta();
        self.nodes.seal_delta();
        self.orphan_node_states.seal_delta();
        self.versions.seal_delta();
        self.versions_by_node.seal_delta();
        self.edges.seal_delta();
        self.mentions.seal_delta();
        self.acl_sets.seal_delta();
        self.acl_ids.seal_delta();
        self.erasures.seal_delta();
        self.withdrawals.seal_delta();
        self.reviews.seal_delta();
        self.segment_versions.seal_delta();
        self.segment_edges.seal_delta();
        self.created_batches.seal_delta();
        self.versions_by_batch.seal_delta();
        self.version_keys.seal_delta();
        self.key_versions.seal_delta();
        self.resolution_sets.seal_delta();
        self.shadows.seal_delta();
    }

    /// [`fold`](Self::fold) for the maps where it is cheap or due: those
    /// whose shared parts no other holder shares, or whose delta has
    /// reached `cap` entries.
    pub fn fold_if_unshared(&mut self, cap: usize) {
        self.uris.fold_if_unshared(cap);
        self.uris_by_node.fold_if_unshared(cap);
        self.nodes.fold_if_unshared(cap);
        self.orphan_node_states.fold_if_unshared(cap);
        self.versions.fold_if_unshared(cap);
        self.versions_by_node.fold_if_unshared(cap);
        self.edges.fold_if_unshared(cap);
        self.mentions.fold_if_unshared(cap);
        self.acl_sets.fold_if_unshared(cap);
        self.acl_ids.fold_if_unshared(cap);
        self.erasures.fold_if_unshared(cap);
        self.withdrawals.fold_if_unshared(cap);
        self.reviews.fold_if_unshared(cap);
        self.segment_versions.fold_if_unshared(cap);
        self.segment_edges.fold_if_unshared(cap);
        self.created_batches.fold_if_unshared(cap);
        self.versions_by_batch.fold_if_unshared(cap);
        self.version_keys.fold_if_unshared(cap);
        self.key_versions.fold_if_unshared(cap);
        self.resolution_sets.fold_if_unshared(cap);
        self.shadows.fold_if_unshared(cap);
    }

    /// How many map entries the snapshot holds in private deltas (0 once
    /// [folded](Self::fold)).
    #[must_use]
    pub fn delta_len(&self) -> usize {
        self.uris.delta_len()
            + self.uris_by_node.delta_len()
            + self.nodes.delta_len()
            + self.orphan_node_states.delta_len()
            + self.versions.delta_len()
            + self.versions_by_node.delta_len()
            + self.edges.delta_len()
            + self.mentions.delta_len()
            + self.acl_sets.delta_len()
            + self.acl_ids.delta_len()
            + self.erasures.delta_len()
            + self.withdrawals.delta_len()
            + self.reviews.delta_len()
            + self.segment_versions.delta_len()
            + self.segment_edges.delta_len()
            + self.created_batches.delta_len()
            + self.versions_by_batch.delta_len()
            + self.version_keys.delta_len()
            + self.key_versions.delta_len()
            + self.resolution_sets.delta_len()
            + self.shadows.delta_len()
    }

    /// Estimated heap bytes of every map (see [`crate::build::compact::heap`]).
    #[must_use]
    pub fn heap_bytes(&self) -> usize {
        self.uris.heap_bytes()
            + self.uris_by_node.heap_bytes()
            + self.nodes.heap_bytes()
            + self.orphan_node_states.heap_bytes()
            + self.versions.heap_bytes()
            + self.versions_by_node.heap_bytes()
            + self.edges.heap_bytes()
            + self.mentions.heap_bytes()
            + self.acl_sets.heap_bytes()
            + self.acl_ids.heap_bytes()
            + self.erasures.heap_bytes()
            + self.withdrawals.heap_bytes()
            + self.reviews.heap_bytes()
            + self.segment_versions.heap_bytes()
            + self.segment_edges.heap_bytes()
            + self.created_batches.heap_bytes()
            + self.versions_by_batch.heap_bytes()
            + self.version_keys.heap_bytes()
            + self.key_versions.heap_bytes()
            + self.resolution_sets.heap_bytes()
            + self.shadows.heap_bytes()
    }

    /// The same content in the storage `N`, map by map.
    #[must_use]
    pub fn convert<N: MapFamily>(&self) -> Snapshot<N> {
        fn copy<K: StoredKey, V: Stored, A: MapStore<K, V>, B: MapStore<K, V>>(a: &A) -> B {
            let mut b = B::default();
            for (k, v) in a.entries() {
                b.insert(k.into_owned(), v.into_owned());
            }
            b.fold();
            b
        }
        Snapshot {
            as_of: self.as_of,
            uris: copy(&self.uris),
            uris_by_node: copy(&self.uris_by_node),
            nodes: copy(&self.nodes),
            orphan_node_states: copy(&self.orphan_node_states),
            versions: copy(&self.versions),
            versions_by_node: copy(&self.versions_by_node),
            edges: copy(&self.edges),
            mentions: copy(&self.mentions),
            acl_sets: copy(&self.acl_sets),
            acl_ids: copy(&self.acl_ids),
            erasures: copy(&self.erasures),
            withdrawals: copy(&self.withdrawals),
            reviews: copy(&self.reviews),
            segment_versions: copy(&self.segment_versions),
            segment_edges: copy(&self.segment_edges),
            policy: self.policy.clone(),
            skip_resolution: self.skip_resolution,
            created_batches: copy(&self.created_batches),
            versions_by_batch: copy(&self.versions_by_batch),
            version_keys: copy(&self.version_keys),
            key_versions: copy(&self.key_versions),
            resolution_sets: copy(&self.resolution_sets),
            shadows: copy(&self.shadows),
        }
    }

    /// Recomputes every derived index (keys, creating batches, resolution
    /// sets, shadow records) from the primary rows. Incremental maintenance
    /// by [`apply_segment_data`](Self::apply_segment_data) always yields the
    /// same result; this is its reference.
    pub fn recompute_derived(&mut self) {
        self.created_batches.clear();
        self.versions_by_batch.clear();
        self.version_keys.clear();
        self.key_versions.clear();
        self.resolution_sets.clear();
        self.shadows.clear();
        let ids: Vec<VersionId> = self.versions.key_iter().map(Cow::into_owned).collect();
        let mut keys = BTreeSet::new();
        for id in ids {
            self.reindex_version(id, &mut keys);
        }
        for k in &keys {
            self.recompute_key(k);
        }
    }

    /// Refreshes the key and creating batch of one version; adds its old and
    /// new keys to `keys`.
    pub(super) fn reindex_version(&mut self, id: VersionId, keys: &mut BTreeSet<VersionKey>) {
        let (new_key, new_batch) = {
            let entry = self.versions.get(&id);
            let e = entry.as_deref();
            (
                e.and_then(ItemEntry::row)
                    .map(|r| VersionKey::new(r.node_id, r.variant.clone())),
                e.and_then(created_batch_of).map(str::to_owned),
            )
        };

        let old_key = match &new_key {
            Some(k) => self.version_keys.insert(id, k.clone()),
            None => self.version_keys.remove(&id),
        };
        if old_key != new_key {
            if let Some(o) = &old_key {
                unlink_id(&mut self.key_versions, o, &id);
            }
            if let Some(n) = &new_key {
                self.key_versions.get_or_default(n.clone()).insert(id);
            }
        }
        keys.extend(old_key);
        keys.extend(new_key);

        let old_batch = match &new_batch {
            Some(b) => self.created_batches.insert(id, b.clone()),
            None => self.created_batches.remove(&id),
        };
        if old_batch != new_batch {
            if let Some(o) = &old_batch {
                unlink_id(&mut self.versions_by_batch, o, &id);
            }
            if let Some(n) = new_batch {
                self.versions_by_batch.get_or_default(n).insert(id);
            }
        }
    }

    /// Recomputes the resolution set and shadow records of one key.
    pub(super) fn recompute_key(&mut self, key: &VersionKey) {
        if let Some(old) = self.resolution_sets.remove(key) {
            for id in &old {
                self.shadows.remove(id);
            }
        }
        let ids: Vec<VersionId> = self
            .key_versions
            .get(key)
            .map(|s| s.iter().copied().collect())
            .unwrap_or_default();
        for id in &ids {
            self.shadows.remove(id);
        }
        if self.skip_resolution {
            return;
        }
        let applies = self
            .nodes
            .get(&key.node_id)
            .is_none_or(|n| self.policy.applies(&n.row.kind));
        if !applies {
            return;
        }
        let members: Vec<ResolutionMember> =
            ids.iter().filter_map(|id| self.member_of(*id)).collect();
        if members.is_empty() {
            return;
        }
        self.resolution_sets
            .insert(key.clone(), members.iter().map(|m| m.version_id).collect());
        for (id, sh) in compute_shadows(&members) {
            if !sh.is_empty() {
                self.shadows.insert(id, sh);
            }
        }
    }

    /// Whether the batch that created a version is withdrawn.
    pub(super) fn created_withdrawn(&self, id: VersionId) -> bool {
        self.created_batches
            .get(&id)
            .is_some_and(|b| self.withdrawals.contains_key(b.as_str()))
    }

    /// The resolution member of a version if it is `verified` and not
    /// withdrawn (ignoring the kind's policy).
    pub(super) fn member_of(&self, id: VersionId) -> Option<ResolutionMember> {
        let e = self.versions.get(&id)?;
        let row = e.row()?;
        let st = e.state()?;
        is_resolution_member(st, self.created_withdrawn(id)).then(|| resolution_member(row, st))
    }

    /// Builds a snapshot from in-memory segments (in manifest order).
    pub fn from_segments<'a>(
        as_of: Option<Tx>,
        segments: impl IntoIterator<Item = (SegmentId, &'a SegmentData)>,
    ) -> Self {
        Self::from_segments_with_policy(as_of, segments, SupersessionPolicy::all())
    }

    /// [`from_segments`](Self::from_segments) under `policy`, deriving
    /// resolution sets and shadow records once.
    pub fn from_segments_with_policy<'a>(
        as_of: Option<Tx>,
        segments: impl IntoIterator<Item = (SegmentId, &'a SegmentData)>,
        policy: SupersessionPolicy,
    ) -> Self {
        let mut snap = Self::empty_with_policy(as_of, policy);
        for (id, data) in segments {
            snap.apply_segment_data(id, data);
            snap.fold_if_unshared(usize::MAX);
        }
        snap
    }

    /// Raises `as_of` to `tx`, so rows of later segments up to `tx` become
    /// visible. Rows already applied are kept: advancing is only valid
    /// because every row of the segments applied so far has a `tx` at or
    /// below the old `as_of`. Lowering `as_of`, or bounding an unbounded
    /// snapshot, is an error.
    ///
    /// # Errors
    ///
    /// `invalid_request` if `tx` is below `as_of` or the snapshot is
    /// unbounded.
    pub fn advance_as_of(&mut self, tx: Tx) -> Result<()> {
        match self.as_of {
            Some(cur) if cur <= tx => {
                self.as_of = Some(tx);
                Ok(())
            }
            Some(cur) => Err(NormaError::invalid_request(format!(
                "cannot move a snapshot back from tx {cur} to tx {tx}"
            ))),
            None => Err(NormaError::invalid_request(
                "an unbounded snapshot has no as_of to advance",
            )),
        }
    }

    /// Follows redirects to the final node. A cycle (which the committer
    /// never admits) stops at the first repeated node.
    #[must_use]
    pub fn final_node(&self, id: NodeId) -> NodeId {
        let mut seen = BTreeSet::new();
        let mut cur = id;
        while seen.insert(cur) {
            match SnapshotView::redirect_target(self, cur) {
                Some(next) => cur = next,
                None => break,
            }
        }
        cur
    }
}
