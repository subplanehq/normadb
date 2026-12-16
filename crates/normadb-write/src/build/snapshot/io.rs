//! Asynchronous loading and persistence hooks for snapshots.

use normadb_store::{DatabaseStore, Manifest, SegmentEntry, WalEntry};
use normadb_types::{Result, SegmentId, Tx};

use crate::build::compact::spill::{MapVisitor, MapVisitorMut};
use crate::build::concurrent::OrderedTasks;
use crate::build::family::{Compact, MapFamily};
use crate::build::resolution::SupersessionPolicy;
use crate::build::segment::{load_segment_data, load_wal_data, LoadScope};

use super::Snapshot;

/// How many segments a load fetches and decodes ahead of the one being
/// applied.
const SEGMENT_PREFETCH: usize = 4;

/// A live entry of a manifest: a segment or a write-ahead log entry. Both
/// share the segment ID space and are applied in ascending ID order.
#[derive(Copy, Clone)]
enum LiveEntry<'a> {
    Segment(&'a SegmentEntry),
    Wal(&'a WalEntry),
}

impl LiveEntry<'_> {
    fn id(&self) -> SegmentId {
        match self {
            Self::Segment(e) => e.id,
            Self::Wal(e) => e.id,
        }
    }

    fn owned(self) -> OwnedLiveEntry {
        match self {
            Self::Segment(e) => OwnedLiveEntry::Segment(e.clone()),
            Self::Wal(e) => OwnedLiveEntry::Wal(e.clone()),
        }
    }
}

enum OwnedLiveEntry {
    Segment(SegmentEntry),
    Wal(WalEntry),
}

impl OwnedLiveEntry {
    fn id(&self) -> SegmentId {
        match self {
            Self::Segment(e) => e.id,
            Self::Wal(e) => e.id,
        }
    }
}

impl<M: MapFamily> Snapshot<M> {
    /// The head state at `manifest.tx`: every live segment, under the
    /// default [`SupersessionPolicy`] (every kind uses supersession).
    ///
    /// # Errors
    ///
    /// Any error of [`load_segment_data`] for a live segment (object store,
    /// verification, decoding).
    pub async fn load(store: &DatabaseStore, manifest: &Manifest) -> Result<Self> {
        Self::load_with_policy(store, manifest, SupersessionPolicy::all()).await
    }

    /// [`load`](Self::load) under `policy`. Equal to
    /// `load(..).with_supersession_policy(policy)`, but resolution sets and
    /// shadow records are derived once, under `policy`.
    ///
    /// # Errors
    ///
    /// Any error of [`load_segment_data`] for a live segment (object store,
    /// verification, decoding).
    pub async fn load_with_policy(
        store: &DatabaseStore,
        manifest: &Manifest,
        policy: SupersessionPolicy,
    ) -> Result<Self> {
        Self::load_filtered(store, manifest, Some(manifest.tx), None, policy, true).await
    }

    /// The head state at `manifest.tx` without resolution sets or shadow
    /// records: every other index (versions by key, creating batches, …)
    /// is maintained. For callers that only read rows, such as the
    /// builder's [`ContextSource`](crate::build::segment::ContextSource);
    /// resolution sets and shadow records are empty on it.
    ///
    /// # Errors
    ///
    /// Any error of [`load_segment_data`] for a live segment (object store,
    /// verification, decoding).
    pub async fn load_without_shadows(store: &DatabaseStore, manifest: &Manifest) -> Result<Self> {
        Self::load_filtered(
            store,
            manifest,
            Some(manifest.tx),
            None,
            SupersessionPolicy::all(),
            false,
        )
        .await
    }

    /// The state as of `as_of` (rows with a larger `tx` or `created_tx`
    /// are ignored) over the live segments of `manifest`.
    ///
    /// # Errors
    ///
    /// Any error of [`load_segment_data`] for a live segment (object store,
    /// verification, decoding).
    pub async fn load_as_of(store: &DatabaseStore, manifest: &Manifest, as_of: Tx) -> Result<Self> {
        Self::load_as_of_with_policy(store, manifest, as_of, SupersessionPolicy::all()).await
    }

    /// [`load_as_of`](Self::load_as_of) under `policy`, deriving resolution
    /// sets and shadow records once.
    ///
    /// # Errors
    ///
    /// Any error of [`load_segment_data`] for a live segment (object store,
    /// verification, decoding).
    pub async fn load_as_of_with_policy(
        store: &DatabaseStore,
        manifest: &Manifest,
        as_of: Tx,
        policy: SupersessionPolicy,
    ) -> Result<Self> {
        Self::load_filtered(store, manifest, Some(as_of), None, policy, true).await
    }

    /// The context of a segment's build commit: the other live segments of
    /// `manifest`, restricted to rows with `tx` strictly below the
    /// segment's `tx_max` (see [`crate::build::segment`]).
    ///
    /// # Errors
    ///
    /// Any error of [`load_segment_data`] for a live segment (object store,
    /// verification, decoding).
    pub async fn load_for_segment(
        store: &DatabaseStore,
        manifest: &Manifest,
        segment: &SegmentEntry,
    ) -> Result<Self> {
        Self::load_for_segment_inner(store, manifest, segment, true).await
    }

    /// [`load_for_segment`](Self::load_for_segment) without resolution sets
    /// or shadow records, for use as a [`ContextSource`](crate::build::segment::ContextSource) only.
    pub(crate) async fn load_for_segment_without_shadows(
        store: &DatabaseStore,
        manifest: &Manifest,
        segment: &SegmentEntry,
    ) -> Result<Self> {
        Self::load_for_segment_inner(store, manifest, segment, false).await
    }

    async fn load_for_segment_inner(
        store: &DatabaseStore,
        manifest: &Manifest,
        segment: &SegmentEntry,
        derive_resolution: bool,
    ) -> Result<Self> {
        match segment.tx_max.get().checked_sub(1).and_then(Tx::new) {
            Some(as_of) => {
                Self::load_filtered(
                    store,
                    manifest,
                    Some(as_of),
                    Some(segment.id),
                    SupersessionPolicy::all(),
                    derive_resolution,
                )
                .await
            }
            None => {
                let mut snap = Self::empty(None);
                snap.skip_resolution = !derive_resolution;
                Ok(snap)
            }
        }
    }

    async fn load_filtered(
        store: &DatabaseStore,
        manifest: &Manifest,
        as_of: Option<Tx>,
        exclude: Option<SegmentId>,
        policy: SupersessionPolicy,
        derive_resolution: bool,
    ) -> Result<Self> {
        let mut snap = Self::empty_with_policy(as_of, policy);
        snap.skip_resolution = !derive_resolution;
        let mut order: Vec<LiveEntry<'_>> = manifest
            .segments
            .iter()
            .map(LiveEntry::Segment)
            .chain(manifest.wal.iter().map(LiveEntry::Wal))
            .filter(|e| Some(e.id()) != exclude)
            .collect();
        order.sort_by_key(LiveEntry::id);
        let loads: Vec<_> = order
            .into_iter()
            .map(|entry| {
                let store = store.clone();
                let entry = entry.owned();
                async move {
                    let data = match &entry {
                        OwnedLiveEntry::Segment(e) => {
                            load_segment_data(&store, e, LoadScope::Metadata).await?
                        }
                        OwnedLiveEntry::Wal(e) => load_wal_data(&store, e).await?,
                    };
                    Ok((entry.id(), data))
                }
            })
            .collect();
        let mut segments = OrderedTasks::new(loads, SEGMENT_PREFETCH);
        while let Some(loaded) = segments.next().await {
            let (id, data) = loaded?;
            snap.apply_owned_segment(id, data);
            snap.fold_if_unshared(usize::MAX);
        }
        Ok(snap)
    }

    /// Loads the metadata rows of `entry` and applies them
    /// ([`apply_segment_data`](Self::apply_segment_data)).
    ///
    /// # Errors
    ///
    /// Any error of [`load_segment_data`] for a live segment (object store,
    /// verification, decoding).
    pub async fn apply_segment_from_store(
        &mut self,
        store: &DatabaseStore,
        entry: &SegmentEntry,
    ) -> Result<()> {
        let data = load_segment_data(store, entry, LoadScope::Metadata).await?;
        self.apply_owned_segment(entry.id, data);
        Ok(())
    }

    /// Loads the rows of the write-ahead log entry `entry`
    /// (`wal/<id>.parquet`, decoded with
    /// [`decode_wal_parquet`](normadb_canonical::decode_wal_parquet)) and
    /// applies them like a segment with the entry's ID
    /// ([`apply_segment_data`](Self::apply_segment_data)).
    ///
    /// # Errors
    ///
    /// Any error of [`load_wal_data`] (object store, verification,
    /// decoding).
    pub async fn apply_wal_entry(&mut self, store: &DatabaseStore, entry: &WalEntry) -> Result<()> {
        let data = load_wal_data(store, entry).await?;
        self.apply_owned_segment(entry.id, data);
        Ok(())
    }
}

impl Snapshot<Compact> {
    pub(crate) fn restored(
        as_of: Option<Tx>,
        policy: SupersessionPolicy,
        derives_resolution: bool,
    ) -> Self {
        let mut snap = Self::empty_with_policy(as_of, policy);
        snap.skip_resolution = !derives_resolution;
        snap
    }

    pub(crate) fn visit_maps(&self, v: &mut impl MapVisitor) {
        v.visit(&self.uris);
        v.visit(&self.uris_by_node);
        v.visit(&self.nodes);
        v.visit(&self.orphan_node_states);
        v.visit(&self.versions);
        v.visit(&self.versions_by_node);
        v.visit(&self.edges);
        v.visit(&self.mentions);
        v.visit(&self.acl_sets);
        v.visit(&self.acl_ids);
        v.visit(&self.erasures);
        v.visit(&self.withdrawals);
        v.visit(&self.reviews);
        v.visit(&self.segment_versions);
        v.visit(&self.segment_edges);
        v.visit(&self.created_batches);
        v.visit(&self.versions_by_batch);
        v.visit(&self.version_keys);
        v.visit(&self.key_versions);
        v.visit(&self.resolution_sets);
        v.visit(&self.shadows);
    }

    pub(crate) fn visit_maps_mut(&mut self, v: &mut impl MapVisitorMut) -> Result<()> {
        v.visit(&mut self.uris)?;
        v.visit(&mut self.uris_by_node)?;
        v.visit(&mut self.nodes)?;
        v.visit(&mut self.orphan_node_states)?;
        v.visit(&mut self.versions)?;
        v.visit(&mut self.versions_by_node)?;
        v.visit(&mut self.edges)?;
        v.visit(&mut self.mentions)?;
        v.visit(&mut self.acl_sets)?;
        v.visit(&mut self.acl_ids)?;
        v.visit(&mut self.erasures)?;
        v.visit(&mut self.withdrawals)?;
        v.visit(&mut self.reviews)?;
        v.visit(&mut self.segment_versions)?;
        v.visit(&mut self.segment_edges)?;
        v.visit(&mut self.created_batches)?;
        v.visit(&mut self.versions_by_batch)?;
        v.visit(&mut self.version_keys)?;
        v.visit(&mut self.key_versions)?;
        v.visit(&mut self.resolution_sets)?;
        v.visit(&mut self.shadows)?;
        Ok(())
    }
}
