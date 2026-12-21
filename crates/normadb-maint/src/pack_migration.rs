//! Atomic layout-epoch rebuilds of every live segment's sidecars: pack
//! layout changes (spec 05 §11) and stale derived sidecars.
//!
//! A rebuild is prepared entirely off to the side: every sidecar of every
//! live segment is rebuilt from canonical data under the next layout epoch,
//! at new paths (`segments/<id>/index/e<epoch + 1>/…`). Files of the
//! current epoch are never touched; they stay readable by every commit
//! that names them and become garbage only when no retained commit does. A
//! single commit then switches the epoch, every sidecar reference, the
//! lexical statistics and, for a pack change, the pack, so readers never
//! see sidecars of mixed epochs.
//!
//! Every sidecar is rebuilt, not only the affected ones: a sidecar's
//! container header carries the layout epoch, so an unaffected sidecar
//! under the new epoch is a new file anyway, and rebuilding all of them
//! keeps G-REBUILD exact for the new manifest.
//!
//! Rebuilt sidecars carry the tritemporal sections derived anew under the
//! pack's supersession policy (temporal `vast`, `eto`, `frag`, shadow
//! directory and `meta`; the `void` and `assertion/unknown` bitmaps; the
//! 40-byte graph entries; hints `hast`), and each segment's zone map
//! (`min_asserted_at`, `has_undated`) is taken from the rebuild. Changing
//! `supersession` is a forbidden pack change, so shadow records never change
//! here. The committer rewrites every live state patch under the new epoch
//! in the same commit (`normadb_write::commit::patches`), so patches stay
//! rebuildable too.
//!
//! Stale sidecar detection reads only the header of each sidecar whose kind
//! has known older kind versions, so a maintenance tick never scans
//! canonical tables.

use std::collections::BTreeMap;

use bytes::Bytes;
use normadb_pack::{classify_pack_change, DomainPack, PackChangeResult};
use normadb_sidecar::container::SidecarKind;
use normadb_store::{
    layout, DatabaseStore, FileDigests, IndexFileRef, LexicalFieldStats, Manifest, SegmentEntry,
};
use normadb_types::{ErrorCode, LayoutEpoch, NormaError, Result, SegmentId, Sha256};
use normadb_write::build::segment::{rebuild_segment_sidecars_from_canonical, BuiltSidecars};
use normadb_write::commit::Committer;

use crate::fanout::{try_join_ordered, IO_CONCURRENCY};

/// How many times a layout rebuild is prepared again when the head moved
/// (a segment was added or removed) between preparation and commit.
const MAX_ATTEMPTS: usize = 4;

/// The most sidecar bytes a stale check reads: one header.
const HEADER_LEN_U64: u64 = 64;

async fn rebuild_all_segments(
    store: &DatabaseStore,
    head: &Manifest,
    pack: &DomainPack,
    target: LayoutEpoch,
) -> Result<(Vec<SegmentEntry>, BTreeMap<String, LexicalFieldStats>)> {
    let mut rebuilt: Vec<SegmentEntry> = Vec::with_capacity(head.segments.len());
    let mut stats: BTreeMap<String, LexicalFieldStats> = BTreeMap::new();
    for seg in &head.segments {
        let BuiltSidecars {
            files,
            lexical_stats,
            zone,
        } = rebuild_segment_sidecars_from_canonical(store, head, pack, seg.id, target).await?;
        let uploads = files
            .into_iter()
            .map(|(name, bytes)| async move {
                let path = layout::index_path(seg.id, target, &name)?;
                let digests = FileDigests::of_bytes(path.clone(), &bytes);
                let file = store.put_immutable(&path, Bytes::from(bytes)).await?;
                Ok::<_, NormaError>((
                    IndexFileRef {
                        name,
                        path,
                        size: file.size,
                        sha256: file.sha256,
                    },
                    digests,
                ))
            })
            .collect();
        let (index, new_digests): (Vec<IndexFileRef>, Vec<FileDigests>) =
            try_join_ordered(uploads, IO_CONCURRENCY)
                .await?
                .into_iter()
                .unzip();
        for (field, s) in lexical_stats {
            let e = stats.entry(field).or_default();
            e.docs = e.docs.saturating_add(s.docs);
            e.total_len = e.total_len.saturating_add(s.total_len);
        }
        let mut entry = SegmentEntry {
            index,
            zone,
            digests: None,
            ..seg.clone()
        };
        let known = store
            .read_segment_digests(seg)
            .await?
            .into_iter()
            .chain(new_digests)
            .map(|d| (d.path.clone(), d))
            .collect();
        entry.digests = Some(store.write_segment_digests(&entry, target, known).await?);
        rebuilt.push(entry);
    }
    Ok((rebuilt, stats))
}

fn coverage_mismatch(e: &NormaError) -> bool {
    e.code() == ErrorCode::InvalidRequest && e.message().contains("cover exactly the live segments")
}

/// Activates `new_pack` (spec 05 §11).
///
/// * A forbidden change is `pack_change_forbidden`.
/// * An online change is committed directly.
/// * A layout change rebuilds every live segment's sidecars at
///   `layout_epoch + 1` from canonical data, recomputes `lexical_stats` as
///   the sum over the rebuilt segments, and commits pack, epoch, sidecar
///   references and statistics atomically.
///
/// Sidecar uploads of one segment run concurrently (bounded); the index
/// keeps the rebuild's sidecar order, so the committed manifest is the same
/// as with sequential uploads. Uploaded files are invisible until the `pack`
/// commit names them; after a failure they are orphans GC reclaims.
///
/// # Errors
///
/// `pack_change_forbidden` for a forbidden change, `invalid_request` on a
/// layout-epoch overflow, `conflict` when the live segments keep changing
/// across every attempt, or any store, rebuild or commit error.
pub async fn apply_pack_change(
    committer: &Committer,
    new_pack: &DomainPack,
) -> Result<(Manifest, Sha256)> {
    let store = committer.store();
    let mut last_err = None;
    for _ in 0..MAX_ATTEMPTS {
        let (head, _) = store.read_head(None).await?;
        let old_pack = store.read_pack(&head.pack).await?;
        let class = classify_pack_change(&old_pack, new_pack)?;
        let affected = match class {
            PackChangeResult::Online => {
                return committer.commit_pack_change(new_pack, None, None).await;
            }
            PackChangeResult::Layout { affected_sidecars } => affected_sidecars,
        };
        let target = head
            .layout_epoch
            .checked_next()
            .ok_or_else(|| NormaError::invalid_request("layout epoch overflow"))?;
        let (rebuilt, stats) = rebuild_all_segments(store, &head, new_pack, target).await?;
        tracing::info!(
            segments = rebuilt.len(),
            epoch = %target,
            graph = affected.graph,
            lexical = affected.lexical_fields.len(),
            vectors = affected.vector_spaces.len(),
            "layout sidecars rebuilt; committing the pack change"
        );
        match committer
            .commit_pack_change(new_pack, Some(rebuilt), Some(stats))
            .await
        {
            Ok(r) => return Ok(r),
            Err(e) if coverage_mismatch(&e) => last_err = Some(e),
            Err(e) => return Err(e),
        }
    }
    Err(last_err
        .unwrap_or_else(|| NormaError::new(ErrorCode::Conflict, "the live segments keep changing")))
}

/// The live segments whose index references a sidecar at a known stale
/// kind version. Reads one small header range per sidecar kind that can be
/// stale (the lexical sidecars today), never canonical tables.
///
/// # Errors
///
/// Store errors reading headers and `corrupt` when a header does not parse.
pub async fn stale_sidecar_segments(
    store: &DatabaseStore,
    head: &Manifest,
) -> Result<Vec<SegmentId>> {
    let checks = head
        .segments
        .iter()
        .map(|seg| async move {
            for f in &seg.index {
                let Some(kind) = SidecarKind::from_sidecar_name(&f.name) else {
                    continue;
                };
                if kind.stale_kind_versions().is_empty() {
                    continue;
                }
                let bytes: Bytes = store.client().get_range(&f.path, 0..HEADER_LEN_U64).await?;
                let header = normadb_sidecar::NrmxLayout::parse_header(&bytes)?;
                if header.stale().is_some() {
                    return Ok(Some(seg.id));
                }
            }
            Ok::<_, NormaError>(None)
        })
        .collect();
    let stale: Vec<Option<SegmentId>> = try_join_ordered(checks, IO_CONCURRENCY).await?;
    Ok(stale.into_iter().flatten().collect())
}

/// Rebuilds all live segments' sidecars at `layout_epoch + 1` when any
/// sidecar is stale, commits the new manifest through `committer`, and
/// returns it. `Ok(None)` when every sidecar is current.
///
/// # Errors
///
/// `invalid_request` on layout-epoch overflow, `conflict` when the live
/// segments keep changing across every attempt, or any store, rebuild or
/// commit error.
pub async fn rebuild_stale_sidecars(committer: &Committer) -> Result<Option<(Manifest, Sha256)>> {
    let store = committer.store();
    let mut last_err = None;
    for _ in 0..MAX_ATTEMPTS {
        let (head, _) = store.read_head(None).await?;
        if stale_sidecar_segments(store, &head).await?.is_empty() {
            return Ok(None);
        }
        let pack = store.read_pack(&head.pack).await?;
        let target = head
            .layout_epoch
            .checked_next()
            .ok_or_else(|| NormaError::invalid_request("layout epoch overflow"))?;
        let (rebuilt, stats) = rebuild_all_segments(store, &head, &pack, target).await?;
        tracing::info!(
            segments = rebuilt.len(),
            epoch = %target,
            "stale sidecars rebuilt; committing the new layout epoch"
        );
        match committer.commit_sidecar_rebuild(rebuilt, Some(stats)).await {
            Ok((m, sha)) => return Ok(Some((m, sha))),
            Err(e) if e.code() == ErrorCode::Conflict || coverage_mismatch(&e) => {
                last_err = Some(e);
            }
            Err(e) => return Err(e),
        }
    }
    Err(last_err
        .unwrap_or_else(|| NormaError::new(ErrorCode::Conflict, "the live segments keep changing")))
}
