//! Cumulative state patches (spec 03 §7 step 5, spec 04 §11).
//!
//! For every older live segment that holds an item whose state changed, or
//! a version whose key's resolution set may have changed, the committer
//! writes `patches/<segment_id>/<tx>.nrmx` holding **every** override for
//! that segment as of `tx`, derived from the canonical state rows alone (so
//! a patch is always rebuildable, also after `state_history` pruning):
//!
//! * `vord`/`vstate`/`soff`/`srec`: each version whose content the segment
//!   holds and that (a) has a state row with `tx` above the segment's
//!   `tx_max`, (b) is erased or withdrawn (`gone = 1`), or (c) belongs to a
//!   version key of a kind with `supersession = true` of which some version
//!   was created, got a state row or was withdrawn after `tx_max`. Each
//!   override carries its latest state and its complete current shadow
//!   list: the canonical records of spec 04 §4.1 when it is a member of its
//!   resolution set and not gone, otherwise none;
//! * `etomb`: each edge the segment indexes that has a later state row
//!   elsewhere, or is erased or withdrawn.
//!
//! Ordinals are taken from the segment's own `rows` sidecar.
//! [`rebuild_segment_patch`] is the deterministic single-segment form,
//! shared with `verify`.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use crate::build::{ContextSource, SegmentData, SidecarBuildContext, SnapshotView};
use bytes::Bytes;
use futures::future::try_join_all;
use normadb_canonical::VersionStateRow;
use normadb_pack::DomainPack;
use normadb_sidecar::{
    build_delta_patch, build_patch, ContainerParams, DeltaEdgeTombstone, DeltaPatchInput,
    DeltaVersionOverride, FetchedRanges, PatchOverride, RowsSidecar, VersionStateOverride,
};
use normadb_store::offload::in_place;
use normadb_store::{layout, DatabaseStore, FileRef, PatchFileRef, SegmentEntry};
use normadb_types::{
    compute_shadows, EdgeId, EdgeOrd, LayoutEpoch, NormaError, Result, SegmentId, ShadowRecord,
    TargetType, Tx, VersionId, VersionKey,
};
use rayon::iter::{IntoParallelIterator, ParallelIterator};
use roaring::RoaringBitmap;

use crate::commit::context::{
    edge_alive, edge_created_batch, key_supersedes, resolution_members, snapshot_shadows_apply,
    version_alive,
};
use crate::commit::validate::parse_tt;
use crate::commit::wal::WalBuildContext;

/// The older segments whose patch must be rewritten because of the rows in
/// `new_data` (state rows, new versions, erasures and withdrawals),
/// excluding the commit's own segments `new_ids`: the segments of every
/// version with a new state row, erased or withdrawn, of every edge with a
/// new state row, erased or withdrawn, and of every version of each version
/// key (of a kind with `supersession = true`) that gained a version, a
/// state row or a withdrawal.
#[must_use]
pub fn affected_segments(
    pack: &DomainPack,
    post: &dyn SnapshotView,
    new_data: &[&SegmentData],
    new_ids: &BTreeSet<SegmentId>,
) -> BTreeSet<SegmentId> {
    let mut out = BTreeSet::new();
    let mut keys: BTreeSet<VersionKey> = BTreeSet::new();
    let version_seg = |out: &mut BTreeSet<SegmentId>, v: VersionId| {
        out.extend(post.version(v).and_then(|e| e.segment()));
    };
    let edge_segs = |out: &mut BTreeSet<SegmentId>, e: EdgeId| {
        if let Some(entry) = post.edge(e) {
            out.extend(entry.states.iter().map(|s| s.segment));
        }
    };
    let mut withdrawn: BTreeSet<&str> = BTreeSet::new();
    for d in new_data {
        for v in &d.versions {
            keys.insert(VersionKey::new(v.node_id, v.variant.clone()));
        }
        for s in &d.version_state {
            version_seg(&mut out, s.version_id);
            keys.extend(post.version_key(s.version_id).map(Cow::into_owned));
        }
        for s in &d.edge_state {
            edge_segs(&mut out, s.edge_id);
        }
        for e in &d.erasures {
            match parse_tt(&e.target_type) {
                Some(TargetType::Version) => {
                    if let Some(v) = VersionId::new(e.target_id) {
                        version_seg(&mut out, v);
                    }
                }
                Some(TargetType::Edge) => {
                    if let Some(x) = EdgeId::new(e.target_id) {
                        edge_segs(&mut out, x);
                    }
                }
                Some(TargetType::Mention | TargetType::Node | TargetType::NodeAttrs) => {}
                None => {
                    for (v, _) in post.versions() {
                        version_seg(&mut out, v);
                    }
                }
            }
        }
        withdrawn.extend(d.withdrawals.iter().map(|w| w.batch_id.as_str()));
    }
    if !withdrawn.is_empty() {
        for (v, _) in post.versions() {
            if post
                .version_created_batch(v)
                .is_some_and(|b| withdrawn.contains(&*b))
            {
                version_seg(&mut out, v);
                keys.extend(post.version_key(v).map(Cow::into_owned));
            }
        }
        for (e, _) in post.edges() {
            if edge_created_batch(post, e).is_some_and(|b| withdrawn.contains(b.as_str())) {
                edge_segs(&mut out, e);
            }
        }
    }
    for key in keys.iter().filter(|k| key_supersedes(pack, post, k)) {
        for v in post.versions_of_key(key) {
            version_seg(&mut out, v);
        }
    }
    out.retain(|s| !new_ids.contains(s));
    out
}

/// Per-key facts shared by the overrides of one or more segments, computed
/// up front so the per-segment work only reads them (and may run in
/// parallel).
struct KeyFacts {
    /// The last `tx` at which a version of the key was created, got a
    /// state row or was withdrawn (supersession kinds only).
    activity: BTreeMap<VersionKey, Option<Tx>>,
    /// The current shadow records of each resolution-set member, when
    /// `post` does not maintain them under the pack's policy; `None` reads
    /// them from [`SnapshotView::shadows_for`].
    shadows: Option<BTreeMap<VersionKey, BTreeMap<VersionId, Vec<ShadowRecord>>>>,
}

impl KeyFacts {
    /// The facts of every key with a version among `versions`.
    fn new(
        pack: &DomainPack,
        post: &dyn SnapshotView,
        versions: impl IntoIterator<Item = VersionId>,
    ) -> Self {
        let mut activity = BTreeMap::new();
        for v in versions {
            if let Some(key) = post.version_key(v) {
                if !activity.contains_key(&*key) {
                    let a = key_activity(pack, post, &key);
                    activity.insert(key.into_owned(), a);
                }
            }
        }
        let shadows = (!snapshot_shadows_apply(pack, post)).then(|| {
            activity
                .keys()
                .map(|k| {
                    let sh = compute_shadows(&resolution_members(pack, post, k))
                        .into_iter()
                        .collect();
                    (k.clone(), sh)
                })
                .collect()
        });
        Self { activity, shadows }
    }

    fn activity(&self, key: &VersionKey) -> Option<Tx> {
        self.activity.get(key).copied().flatten()
    }

    fn shadows(
        &self,
        post: &dyn SnapshotView,
        key: &VersionKey,
        v: VersionId,
    ) -> Vec<ShadowRecord> {
        match &self.shadows {
            None => post.shadows_for(v).to_vec(),
            Some(map) => map
                .get(key)
                .and_then(|m| m.get(&v))
                .cloned()
                .unwrap_or_default(),
        }
    }
}

/// The last `tx` at which a version of `key` was created, got a state row
/// or was withdrawn; `None` for a kind without supersession.
fn key_activity(pack: &DomainPack, post: &dyn SnapshotView, key: &VersionKey) -> Option<Tx> {
    if !key_supersedes(pack, post, key) {
        return None;
    }
    post.versions_of_key(key)
        .filter_map(|v| {
            let e = post.version(v)?;
            let created = e.row().map(|r| r.created_tx);
            let changed = e.states.iter().map(|s| s.row.tx).max();
            let withdrawn = post
                .version_created_batch(v)
                .and_then(|b| post.withdrawal(&b))
                .map(|w| w.tx);
            created.into_iter().chain(changed).chain(withdrawn).max()
        })
        .max()
}

/// The overrides and edge tombstones of segment `seg` at the state `post`,
/// given the versions whose content it holds and the edges with a state
/// row in it.
fn overrides_for(
    pack: &DomainPack,
    post: &dyn SnapshotView,
    seg: &SegmentEntry,
    rows: &RowsSidecar,
    versions: impl IntoIterator<Item = VersionId>,
    edges: impl IntoIterator<Item = EdgeId>,
    facts: &KeyFacts,
) -> Result<(Vec<PatchOverride>, RoaringBitmap)> {
    let mut overrides: Vec<PatchOverride> = Vec::new();
    for v in versions {
        let Some(entry) = post.version(v) else {
            continue;
        };
        let Some(latest) = entry.state() else {
            continue;
        };
        let gone = !version_alive(post, v);
        let changed = entry.states.iter().any(|s| s.row.tx > seg.tx_max);
        let key = post.version_key(v);
        let key_active = key
            .as_deref()
            .and_then(|k| facts.activity(k))
            .is_some_and(|a| a > seg.tx_max);
        if !(changed || gone || key_active) {
            continue;
        }
        let Some(vord) = rows.find_version_ord(v) else {
            continue;
        };
        let shadows = match (key.as_deref(), gone) {
            (Some(k), false) => facts.shadows(post, k, v),
            _ => Vec::new(),
        };
        overrides.push(PatchOverride {
            ord: vord,
            state: VersionStateOverride {
                valid_from: latest.valid_from,
                valid_to: latest.valid_to,
                asserted_at: latest.asserted_at,
                acl_set_id: latest.acl_set_id.get(),
                flags: latest.flags.bits(),
                lifecycle: latest.lifecycle,
                tier: pack.tier_by_name(&latest.tier).unwrap_or(0),
                gone,
            },
            shadows,
        });
    }
    overrides.sort_by_key(|o| o.ord);
    let replaced: Vec<EdgeId> = edges
        .into_iter()
        .filter(|&e| {
            post.edge(e).is_some_and(|entry| {
                entry.states.iter().any(|s| s.row.tx > seg.tx_max) || !edge_alive(post, e)
            })
        })
        .collect();
    let tomb = rows
        .find_edge_ords(&replaced, &FetchedRanges::new(), 1)?
        .done()?
        .into_iter()
        .flatten()
        .map(EdgeOrd::get)
        .collect();
    Ok((overrides, tomb))
}

/// Encodes overrides as a patch, `None` when there are none.
fn encode(
    pack: &DomainPack,
    layout_epoch: LayoutEpoch,
    seg: &SegmentEntry,
    tx: Tx,
    overrides: &[PatchOverride],
    tomb: &RoaringBitmap,
) -> Result<Option<Vec<u8>>> {
    if overrides.is_empty() && tomb.is_empty() {
        return Ok(None);
    }
    let params = ContainerParams::new(layout_epoch, seg.id, pack.hash());
    build_patch(params, tx, overrides, tomb).map(Some)
}

/// The overrides (sorted by ordinal) and edge tombstones that the
/// cumulative patch of segment `seg` holds at the state `post` (spec 04
/// §11). `rows` is the segment's own `rows` sidecar. A pure function of
/// canonical state: `post` should carry every live segment's rows up to the
/// patch's commit.
///
/// # Errors
///
/// `corrupt` when `rows` does not hold its edge IDs in memory.
pub fn segment_patch_overrides(
    pack: &DomainPack,
    post: &dyn SnapshotView,
    seg: &SegmentEntry,
    rows: &RowsSidecar,
) -> Result<(Vec<PatchOverride>, RoaringBitmap)> {
    let facts = KeyFacts::new(pack, post, post.segment_versions(seg.id));
    overrides_for(
        pack,
        post,
        seg,
        rows,
        post.segment_versions(seg.id),
        post.segment_edges(seg.id),
        &facts,
    )
}

/// The bytes of the cumulative patch of segment `seg` as of commit `tx`
/// (`None` when no override or tombstone is left), exactly as the committer
/// writes it. Deterministic: `verify` rebuilds patches byte for byte with
/// it.
///
/// # Errors
///
/// As [`segment_patch_overrides`], and when the patch container cannot be
/// encoded.
pub fn rebuild_segment_patch(
    pack: &DomainPack,
    layout_epoch: LayoutEpoch,
    post: &dyn SnapshotView,
    seg: &SegmentEntry,
    rows: &RowsSidecar,
    tx: Tx,
) -> Result<Option<Vec<u8>>> {
    let (overrides, tomb) = segment_patch_overrides(pack, post, seg, rows)?;
    encode(pack, layout_epoch, seg, tx, &overrides, &tomb)
}

/// Reads the `rows` sidecar of a segment.
///
/// # Errors
///
/// `corrupt` when the segment lists no `rows` sidecar or the file does not
/// parse, and store errors reading it.
pub async fn rows_sidecar(store: &DatabaseStore, seg: &SegmentEntry) -> Result<RowsSidecar> {
    let f =
        seg.index.iter().find(|f| f.name == "rows").ok_or_else(|| {
            NormaError::corrupt(format!("segment {} has no rows sidecar", seg.id))
        })?;
    let bytes = store
        .read_file(&FileRef::new(f.path.clone(), f.size, f.sha256))
        .await?;
    RowsSidecar::open(bytes)
}

/// Rewrites the cumulative patch of every segment of `segments` listed in
/// `affected`, as of commit `tx`. A segment left with no override gets
/// `patch = null`.
pub(crate) async fn materialize_patches(
    store: &DatabaseStore,
    pack: &DomainPack,
    layout_epoch: LayoutEpoch,
    post: &dyn SnapshotView,
    segments: &mut [SegmentEntry],
    affected: &BTreeSet<SegmentId>,
    tx: Tx,
) -> Result<()> {
    let patches = compute_patches(store, pack, layout_epoch, post, segments, affected, tx).await?;
    write_patches(store, segments, patches, tx).await
}

/// The cumulative patch bytes of every segment of `segments` listed in
/// `affected`, as of commit `tx` (`None`: no override is left, so the
/// segment's patch becomes `null`). Only the segments' `rows` sidecars are
/// read; nothing is written.
pub(crate) async fn compute_patches(
    store: &DatabaseStore,
    pack: &DomainPack,
    layout_epoch: LayoutEpoch,
    post: &dyn SnapshotView,
    segments: &[SegmentEntry],
    affected: &BTreeSet<SegmentId>,
    tx: Tx,
) -> Result<BTreeMap<SegmentId, Option<Vec<u8>>>> {
    if affected.is_empty() {
        return Ok(BTreeMap::new());
    }
    let segs: Vec<&SegmentEntry> = segments
        .iter()
        .filter(|s| affected.contains(&s.id))
        .collect();
    let rows = try_join_all(segs.iter().map(|seg| rows_sidecar(store, seg))).await?;
    in_place(|| {
        let facts = KeyFacts::new(
            pack,
            post,
            segs.iter().flat_map(|seg| post.segment_versions(seg.id)),
        );
        let one = |(seg, rows): (&SegmentEntry, &RowsSidecar)| {
            let (overrides, tomb) = overrides_for(
                pack,
                post,
                seg,
                rows,
                post.segment_versions(seg.id),
                post.segment_edges(seg.id),
                &facts,
            )?;
            encode(pack, layout_epoch, seg, tx, &overrides, &tomb).map(|b| (seg.id, b))
        };
        let work: Vec<(&SegmentEntry, &RowsSidecar)> = segs.iter().copied().zip(&rows).collect();
        if work.len() > 1 {
            work.into_par_iter().map(one).collect()
        } else {
            work.into_iter().map(one).collect()
        }
    })
}

/// Writes `patches` (from [`compute_patches`]) as
/// `patches/<segment_id>/<tx>.nrmx` and points each segment of `segments`
/// at its new patch (or `null`).
pub(crate) async fn write_patches(
    store: &DatabaseStore,
    segments: &mut [SegmentEntry],
    patches: BTreeMap<SegmentId, Option<Vec<u8>>>,
    tx: Tx,
) -> Result<()> {
    let patches: BTreeMap<SegmentId, Option<Bytes>> = patches
        .into_iter()
        .map(|(id, b)| (id, b.map(Bytes::from)))
        .collect();
    let uploads = patches.iter().filter_map(|(id, bytes)| {
        let bytes = bytes.clone()?;
        let path = layout::patch_path(*id, tx);
        Some(async move { store.client().put_overwrite(&path, bytes).await })
    });
    try_join_all(uploads).await?;
    for seg in segments.iter_mut() {
        let Some(bytes) = patches.get(&seg.id) else {
            continue;
        };
        let Some(bytes) = bytes else {
            seg.patch = None;
            continue;
        };
        let path = layout::patch_path(seg.id, tx);
        let file = FileRef::of_bytes(path.clone(), bytes);
        seg.patch = Some(PatchFileRef {
            tx,
            path,
            size: file.size,
            sha256: file.sha256,
        });
    }
    Ok(())
}

fn state_override(pack: &DomainPack, s: &VersionStateRow, gone: bool) -> VersionStateOverride {
    VersionStateOverride {
        valid_from: s.valid_from,
        valid_to: s.valid_to,
        asserted_at: s.asserted_at,
        acl_set_id: s.acl_set_id.get(),
        flags: s.flags.bits(),
        lifecycle: s.lifecycle,
        tier: pack.tier_by_name(&s.tier).unwrap_or(0),
        gone,
    }
}

/// The versions and edges whose current state, shadows or visibility the
/// rows `new_data` of commit `tx` can change, at the state `post`.
fn wal_candidates(
    pack: &DomainPack,
    post: &dyn SnapshotView,
    new_data: &SegmentData,
) -> (BTreeSet<VersionId>, BTreeSet<EdgeId>) {
    let mut versions: BTreeSet<VersionId> = BTreeSet::new();
    let mut edges: BTreeSet<EdgeId> = BTreeSet::new();
    let mut keys: BTreeSet<VersionKey> = BTreeSet::new();
    for v in &new_data.versions {
        keys.insert(VersionKey::new(v.node_id, v.variant.clone()));
        versions.insert(v.version_id);
    }
    for s in &new_data.version_state {
        versions.insert(s.version_id);
        keys.extend(post.version_key(s.version_id).map(Cow::into_owned));
    }
    edges.extend(new_data.edges.iter().map(|e| e.edge_id));
    edges.extend(new_data.edge_state.iter().map(|s| s.edge_id));
    for e in &new_data.erasures {
        match parse_tt(&e.target_type) {
            Some(TargetType::Version) => {
                if let Some(v) = VersionId::new(e.target_id) {
                    versions.insert(v);
                    keys.extend(post.version_key(v).map(Cow::into_owned));
                }
            }
            Some(TargetType::Edge) => {
                edges.extend(EdgeId::new(e.target_id));
            }
            Some(TargetType::Mention | TargetType::Node | TargetType::NodeAttrs) => {}
            None => {
                for (v, _) in post.versions() {
                    versions.insert(v);
                }
            }
        }
    }
    let withdrawn: BTreeSet<&str> = new_data
        .withdrawals
        .iter()
        .map(|w| w.batch_id.as_str())
        .collect();
    if !withdrawn.is_empty() {
        for (v, _) in post.versions() {
            if post
                .version_created_batch(v)
                .is_some_and(|b| withdrawn.contains(&*b))
            {
                versions.insert(v);
                keys.extend(post.version_key(v).map(Cow::into_owned));
            }
        }
        for (e, _) in post.edges() {
            if edge_created_batch(post, e).is_some_and(|b| withdrawn.contains(b.as_str())) {
                edges.insert(e);
            }
        }
    }
    for key in keys.iter().filter(|k| key_supersedes(pack, post, k)) {
        versions.extend(post.versions_of_key(key));
    }
    (versions, edges)
}

/// The by-ID delta patch of WAL entry `wal_id`, whose rows `new_data` commit
/// `tx` adds, at the state `post` (spec 04 §12): `None` when the entry
/// changes no item of an older segment or WAL entry and needs no
/// self-override.
///
/// * Every version of an older segment or WAL entry whose state, shadows or
///   visibility the rows can change (a new state row, an erasure, a
///   withdrawal, or any change of the resolution set of its key) gets an
///   override with its current state and complete current shadow list.
/// * Every own version whose current shadows or visibility differ from the
///   standalone build of the entry ([`WalBuildContext`]) gets a
///   self-override keyed by `wal_id`.
/// * Every edge with a state row in an older segment or WAL entry at a
///   state the rows supersede, and every erased or withdrawn edge, is
///   tombstoned in each segment holding a state row of it; a segment that
///   holds one but does not index the edge ignores the tombstone.
///
/// No `rows` sidecar is read: overrides are keyed by permanent IDs.
///
/// # Errors
///
/// `corrupt` when the standalone context cannot be derived; encoding errors
/// of the container.
pub fn compute_wal_delta_patch<S>(
    pack: &DomainPack,
    post: &S,
    new_data: &SegmentData,
    wal_id: SegmentId,
    tx: Tx,
    layout_epoch: LayoutEpoch,
) -> Result<Option<Vec<u8>>>
where
    S: SnapshotView + ContextSource,
{
    let standalone =
        SidecarBuildContext::derive(new_data, &WalBuildContext::from_source(new_data, post))?;
    let alone_shadows = standalone.shadows(post.supersession_policy())?;
    let (versions, edges) = wal_candidates(pack, post, new_data);
    let facts = KeyFacts::new(pack, post, versions.iter().copied());
    let own_versions: BTreeSet<VersionId> =
        new_data.versions.iter().map(|v| v.version_id).collect();
    let mut overrides = Vec::new();
    for v in versions {
        let Some(entry) = post.version(v) else {
            continue;
        };
        let Some(seg) = entry.segment() else { continue };
        let Some(latest) = entry.state() else {
            continue;
        };
        let gone = !version_alive(post, v);
        let key = post.version_key(v);
        let shadows = match (key.as_deref(), gone) {
            (Some(k), false) => facts.shadows(post, k, v),
            _ => Vec::new(),
        };
        if seg == wal_id {
            if !own_versions.contains(&v) {
                continue;
            }
            let alone_state = standalone.version_states.get(&v);
            let alone = alone_shadows.get(&v).map_or(&[][..], Vec::as_slice);
            let same_state = alone_state.is_some_and(|a| {
                state_override(pack, a, false) == state_override(pack, latest, false)
            });
            if !gone && same_state && alone == shadows.as_slice() {
                continue;
            }
        }
        overrides.push(DeltaVersionOverride {
            segment_id: seg,
            version_id: v,
            state: state_override(pack, latest, gone),
            shadows,
        });
    }
    let new_states: BTreeSet<EdgeId> = new_data.edge_state.iter().map(|s| s.edge_id).collect();
    let mut tombstones = Vec::new();
    for e in edges {
        let Some(entry) = post.edge(e) else { continue };
        let alive = edge_alive(post, e);
        let segs: BTreeSet<SegmentId> = entry.states.iter().map(|s| s.segment).collect();
        for seg in segs {
            let superseded = seg != wal_id && new_states.contains(&e);
            if superseded || !alive {
                tombstones.push(DeltaEdgeTombstone {
                    segment_id: seg,
                    edge_id: e,
                });
            }
        }
    }
    if overrides.is_empty() && tombstones.is_empty() {
        return Ok(None);
    }
    let params = ContainerParams::new(layout_epoch, wal_id, pack.hash());
    build_delta_patch(
        params,
        &DeltaPatchInput {
            tx,
            wal_id,
            version_overrides: overrides,
            edge_tombstones: tombstones,
        },
    )
    .map(Some)
}

/// The delta patch of WAL entry `wal_id` rebuilt from canonical rows, byte
/// for byte as the committer wrote it (G-REBUILD): `post` is the state at
/// the entry's commit `tx` (every live segment and WAL entry of manifest
/// `tx`) and `wal_data` the rows of `wal/<wal_id>.parquet`.
///
/// # Errors
///
/// As [`compute_wal_delta_patch`].
pub fn rebuild_wal_delta_patch<S>(
    pack: &DomainPack,
    layout_epoch: LayoutEpoch,
    post: &S,
    wal_id: SegmentId,
    wal_data: &SegmentData,
    tx: Tx,
) -> Result<Option<Vec<u8>>>
where
    S: SnapshotView + ContextSource,
{
    compute_wal_delta_patch(pack, post, wal_data, wal_id, tx, layout_epoch)
}
