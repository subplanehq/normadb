//! Operator repair of state patches: the action that fixes what the
//! `rebuild` check of `verify` reports about a segment's state patch.
//!
//! A segment needs repair when its stored patch is unreadable or does not
//! hash to the manifest's record, when its patch rebuilt from canonical rows
//! at the head does not have the recorded hash (wrong or stale), or when it
//! has no patch but the head state needs one. Every such segment's patch is
//! rebuilt from canonical rows (G-REBUILD) and published by one fenced commit
//! that names the new patch's hash at a new path (G-DRIFT); no file is ever
//! overwritten. The write-ahead log must be empty: a flush folds every entry,
//! and with it every delta patch, into a segment built from canonical rows.
//! `verify` stays read-only.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use normadb_pack::DomainPack;
use normadb_sidecar::container::NrmxLayout;
use normadb_sidecar::RowsSidecar;
use normadb_store::offload::in_place;
use normadb_store::{Manifest, PatchFileRef, SegmentEntry};
use normadb_types::{LayoutEpoch, Result, SegmentId, Sha256, Tx};
use normadb_write::build::segment::LoadScope;
use normadb_write::build::DatabaseSnapshot;
use normadb_write::commit::{
    rebuild_segment_patch, segment_patch_overrides, wal_flush_required, Committer,
};
use serde::Serialize;

use crate::content::{load_segments_ordered, pack_for, rows_of, snapshot_of};
use crate::fanout::{join_ordered, IO_CONCURRENCY};

/// The outcome of [`repair_patches`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct PatchRepair {
    /// The segments whose patch was rewritten, in manifest order; empty
    /// when every patch already held.
    pub repaired: Vec<SegmentId>,
    /// The head after the repair: the repair commit, or the head it found.
    pub tx: Tx,
    /// The hash of the repair commit's manifest; `None` when nothing was
    /// committed.
    pub manifest_sha256: Option<Sha256>,
}

/// Finds every live segment whose state patch does not hold at the head
/// (see the module documentation) and rewrites those patches in one fenced
/// commit through `committer`. Commits nothing when every patch holds.
///
/// # Errors
///
/// `wal_flush_required` when the write-ahead log is not empty, `corrupt`
/// when a segment's `rows` sidecar or a pack is unreadable (the patch cannot
/// be rebuilt without them), and store or commit errors.
pub async fn repair_patches(committer: &Committer) -> Result<PatchRepair> {
    let store = committer.store();
    let (head, _) = store.read_head(None).await?;
    if !head.wal.is_empty() {
        return Err(wal_flush_required(format!(
            "the write-ahead log holds {} entries; flush it before repairing patches",
            head.wal.len()
        )));
    }
    let repaired = broken_patches(committer, &head).await?;
    if repaired.is_empty() {
        return Ok(PatchRepair {
            repaired,
            tx: head.tx,
            manifest_sha256: None,
        });
    }
    let segments: BTreeSet<SegmentId> = repaired.iter().copied().collect();
    let (m, sha) = committer.commit_patch_repair(&segments).await?;
    tracing::info!(segments = repaired.len(), tx = %m.tx, "state patches repaired");
    Ok(PatchRepair {
        repaired: m
            .segments
            .iter()
            .map(|s| s.id)
            .filter(|id| segments.contains(id))
            .collect(),
        tx: m.tx,
        manifest_sha256: Some(sha),
    })
}

/// The live segments of `head` (in manifest order) whose patch does not
/// hold at `head`.
async fn broken_patches(committer: &Committer, head: &Manifest) -> Result<Vec<SegmentId>> {
    let store = committer.store();
    let mut packs: BTreeMap<Sha256, Arc<DomainPack>> = BTreeMap::new();
    let head_pack = Arc::clone(pack_for(store, &mut packs, head.pack.sha256).await?);
    let meta = load_segments_ordered(store, &head.segments, LoadScope::Metadata)
        .await
        .map_err(|(_, e)| e)?;
    let snap = snapshot_of(
        &head_pack,
        Some(head.tx),
        meta.iter().map(|(id, d)| (*id, d)),
    );
    let mut broken = Vec::new();
    for window in head.segments.chunks(IO_CONCURRENCY) {
        let reads: Vec<_> = window
            .iter()
            .map(|seg| async move {
                let rows = rows_of(store, seg).await;
                let stored = match &seg.patch {
                    Some(p) => store.client().get(&p.path).await.ok(),
                    None => None,
                };
                (rows, stored)
            })
            .collect();
        for (seg, (rows, stored)) in window.iter().zip(join_ordered(reads, IO_CONCURRENCY).await) {
            let rows = rows?;
            let holds = match &seg.patch {
                None => {
                    let (overrides, tomb) =
                        in_place(|| segment_patch_overrides(&head_pack, &snap, seg, &rows))?;
                    overrides.is_empty() && tomb.is_empty()
                }
                Some(p) => match stored.filter(|b| Sha256::digest(b) == p.sha256) {
                    None => false,
                    Some(bytes) => {
                        let (pack_sha, epoch) = written_under(&bytes, head);
                        let pack = pack_for(store, &mut packs, pack_sha).await?;
                        rebuilds_to(pack, epoch, &snap, seg, &rows, p)
                    }
                },
            };
            if !holds {
                broken.push(seg.id);
            }
        }
    }
    Ok(broken)
}

/// The pack and layout epoch an intact patch was written under, from its
/// header: an online pack change keeps patches written under the earlier
/// pack.
fn written_under(bytes: &[u8], head: &Manifest) -> (Sha256, LayoutEpoch) {
    match NrmxLayout::parse_header(bytes) {
        Ok(h) => (
            Sha256(h.params.pack_sha256),
            LayoutEpoch::new(h.params.layout_epoch).unwrap_or(head.layout_epoch),
        ),
        Err(_) => (head.pack.sha256, head.layout_epoch),
    }
}

/// Whether the patch `p` of `seg`, rebuilt from the head state `snap`, has
/// the hash the manifest records.
fn rebuilds_to(
    pack: &DomainPack,
    epoch: LayoutEpoch,
    snap: &DatabaseSnapshot,
    seg: &SegmentEntry,
    rows: &RowsSidecar,
    p: &PatchFileRef,
) -> bool {
    in_place(|| {
        matches!(
            rebuild_segment_patch(pack, epoch, snap, seg, rows, p.tx),
            Ok(Some(bytes)) if Sha256::digest(&bytes) == p.sha256
        )
    })
}
