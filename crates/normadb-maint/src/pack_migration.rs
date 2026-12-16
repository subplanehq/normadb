//! Atomic layout-epoch pack changes (spec 05 §11).
//!
//! A layout change is prepared entirely off to the side: every sidecar of
//! every live segment is rebuilt from canonical data for the new pack under
//! the next layout epoch, at new paths
//! (`segments/<id>/index/e<epoch + 1>/…`). Files of the current epoch are
//! never touched; they stay readable by every commit that names them and
//! become garbage only when no retained commit does. A single `pack` commit
//! then switches the pack, the epoch, every sidecar reference and the
//! lexical statistics in one manifest, so readers never see sidecars of
//! mixed epochs.
//!
//! Every sidecar is rebuilt, not only the affected ones: a sidecar's
//! container header carries the layout epoch, so an unaffected sidecar
//! under the new epoch is a new file anyway, and rebuilding all of them
//! keeps G-REBUILD exact for the new manifest.
//!
//! Rebuilt sidecars carry the tritemporal sections derived anew under the
//! new pack's supersession policy (temporal `vast`, `eto`, `frag`, shadow
//! directory and `meta`; the `void` and `assertion/unknown` bitmaps; the
//! 40-byte graph entries; hints `hast`), and each segment's zone map
//! (`min_asserted_at`, `has_undated`) is taken from the rebuild. Changing
//! `supersession` is a forbidden pack change, so shadow records never change
//! here. The committer rewrites every live state patch under the new pack
//! and epoch in the same `pack` commit (`normadb_write::commit::patches`), so
//! patches stay rebuildable too.

use std::collections::BTreeMap;

use normadb_pack::{classify_pack_change, DomainPack, PackChangeResult};
use normadb_store::{layout, IndexFileRef, LexicalFieldStats, Manifest, SegmentEntry};
use normadb_types::{ErrorCode, NormaError, Result, Sha256};
use normadb_write::build::segment::{rebuild_segment_sidecars_from_canonical, BuiltSidecars};
use normadb_write::commit::Committer;

use crate::fanout::{try_join_ordered, IO_CONCURRENCY};

/// How many times a layout change is prepared again when the head moved
/// (a segment was added or removed) between preparation and commit.
const MAX_ATTEMPTS: usize = 4;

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
        let mut rebuilt: Vec<SegmentEntry> = Vec::with_capacity(head.segments.len());
        let mut stats: BTreeMap<String, LexicalFieldStats> = BTreeMap::new();
        for seg in &head.segments {
            let BuiltSidecars {
                files,
                lexical_stats,
                zone,
            } = rebuild_segment_sidecars_from_canonical(store, &head, new_pack, seg.id, target)
                .await?;
            let uploads = files
                .into_iter()
                .map(|(name, bytes)| async move {
                    let path = layout::index_path(seg.id, target, &name)?;
                    let file = store
                        .put_immutable(&path, bytes::Bytes::from(bytes))
                        .await?;
                    Ok::<_, NormaError>(IndexFileRef {
                        name,
                        path,
                        size: file.size,
                        sha256: file.sha256,
                    })
                })
                .collect();
            let index = try_join_ordered(uploads, IO_CONCURRENCY).await?;
            for (f, s) in lexical_stats {
                let e = stats.entry(f).or_default();
                e.docs = e.docs.saturating_add(s.docs);
                e.total_len = e.total_len.saturating_add(s.total_len);
            }
            rebuilt.push(SegmentEntry {
                index,
                zone,
                ..seg.clone()
            });
        }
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
            Err(e)
                if e.code() == ErrorCode::InvalidRequest
                    && e.message().contains("cover exactly the live segments") =>
            {
                last_err = Some(e);
            }
            Err(e) => return Err(e),
        }
    }
    Err(last_err
        .unwrap_or_else(|| NormaError::new(ErrorCode::Conflict, "the live segments keep changing")))
}
