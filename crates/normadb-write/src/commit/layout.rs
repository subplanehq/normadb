//! Layout-epoch rebuilds of every live segment's sidecars (layout changes
//! from a Domain Pack update and stale derived sidecars rebuilt under the
//! current pack, spec 05 §11) and operator repairs of state patches.

use std::collections::{BTreeMap, BTreeSet};

use normadb_pack::{classify_pack_change, DomainPack, PackChangeResult};
use normadb_store::{LexicalFieldStats, Manifest, PackRef, SegmentEntry};
use normadb_types::{CommitKind, NormaError, Result, SegmentId, Sha256};
use serde_json::json;

use crate::build::CompactSnapshot;
use crate::commit::committer::{Committer, State};
use crate::commit::context::policy_of;
use crate::commit::patches::materialize_patches;

struct LayoutRebuild<'a> {
    head: &'a Manifest,
    head_sha: Sha256,
    pack: &'a DomainPack,
    m: &'a mut Manifest,
}

impl Committer {
    async fn apply_layout_rebuild(
        &self,
        st: &mut State,
        target: LayoutRebuild<'_>,
        rebuilt_segments: Vec<SegmentEntry>,
        new_lexical_stats: Option<BTreeMap<String, LexicalFieldStats>>,
    ) -> Result<()> {
        let LayoutRebuild {
            head,
            head_sha,
            pack,
            m,
        } = target;
        let mut by_id: BTreeMap<SegmentId, SegmentEntry> =
            rebuilt_segments.into_iter().map(|e| (e.id, e)).collect();
        let live: BTreeSet<SegmentId> = head.segments.iter().map(|s| s.id).collect();
        if by_id.len() != live.len() || !live.iter().all(|id| by_id.contains_key(id)) {
            return Err(NormaError::invalid_request(
                "rebuilt segments must cover exactly the live segments",
            ));
        }
        m.layout_epoch = head
            .layout_epoch
            .checked_next()
            .ok_or_else(|| NormaError::invalid_request("layout epoch overflow"))?;
        let mut segments = Vec::with_capacity(head.segments.len());
        for s in &head.segments {
            let rebuilt = by_id.remove(&s.id).ok_or_else(|| {
                NormaError::invalid_request("rebuilt segments must cover exactly the live segments")
            })?;
            let mut e = s.clone();
            e.index = rebuilt.index;
            e.zone = rebuilt.zone;
            e.digests = rebuilt.digests;
            segments.push(e);
        }
        let affected: BTreeSet<SegmentId> = head
            .segments
            .iter()
            .filter(|s| s.patch.is_some())
            .map(|s| s.id)
            .collect();
        m.segments = segments;
        self.rewrite_patches(
            st,
            LayoutRebuild {
                head,
                head_sha,
                pack,
                m: &mut *m,
            },
            &affected,
        )
        .await?;
        if let Some(stats) = new_lexical_stats {
            m.lexical_stats = stats;
        }
        Ok(())
    }

    /// Rewrites the cumulative state patch of every segment of `target.m`
    /// listed in `affected` from canonical rows, as of the new commit
    /// `target.m.tx`, at the new path `patches/<segment_id>/<tx>.nrmx`.
    async fn rewrite_patches(
        &self,
        st: &mut State,
        target: LayoutRebuild<'_>,
        affected: &BTreeSet<SegmentId>,
    ) -> Result<()> {
        let LayoutRebuild {
            head,
            head_sha,
            pack,
            m,
        } = target;
        if affected.is_empty() {
            return Ok(());
        }
        let store = &**self.store();
        let head_snap = self.head_snapshot(st, head, head_sha).await?;
        let mut post = CompactSnapshot::clone(&head_snap);
        drop(head_snap);
        post.set_supersession_policy(policy_of(pack));
        post.advance_as_of(m.tx)?;
        materialize_patches(
            store,
            pack,
            m.layout_epoch,
            &post,
            &mut m.segments,
            affected,
            m.tx,
        )
        .await
    }

    /// Changes the Domain Pack (spec 05 §11). A forbidden change is
    /// `pack_change_forbidden`. An online change commits the new pack
    /// reference. A layout change needs `rebuilt_segments`, one entry per
    /// live segment with its index sidecars rebuilt for the new pack at
    /// `layout_epoch + 1`; the commit swaps them in, replaces the lexical
    /// statistics (if given) and rewrites every state patch for the new
    /// layout epoch.
    ///
    /// # Errors
    ///
    /// `pack_change_forbidden` for a forbidden change, `invalid_request`
    /// when the rebuilt segments are missing, superfluous or do not cover
    /// exactly the live segments, `not_committer` when fenced out, and store
    /// errors.
    pub async fn commit_pack_change(
        &self,
        new_pack: &DomainPack,
        rebuilt_segments: Option<Vec<SegmentEntry>>,
        new_lexical_stats: Option<BTreeMap<String, LexicalFieldStats>>,
    ) -> Result<(Manifest, Sha256)> {
        let mut st = self.lock().await;
        let (head, sha) = self.load_head(&mut st).await?;
        if !head.wal.is_empty() {
            return Err(crate::commit::wal_commit::wal_flush_required(format!(
                "the write-ahead log holds {} entries; flush it before changing the pack",
                head.wal.len()
            )));
        }
        let store = &**self.store();
        let old = store.read_pack(&head.pack).await?;
        let class = classify_pack_change(&old, new_pack)?;
        let path = store.write_pack_if_absent(new_pack).await?;
        let mut m = self.successor(&head, sha, CommitKind::Pack)?;
        m.pack = PackRef {
            id: new_pack.id().to_owned(),
            version: new_pack.version().to_owned(),
            sha256: new_pack.hash(),
            path,
        };
        if let PackChangeResult::Layout { .. } = class {
            let rebuilt = rebuilt_segments.ok_or_else(|| {
                NormaError::invalid_request("a layout pack change needs rebuilt segments")
            })?;
            self.apply_layout_rebuild(
                &mut st,
                LayoutRebuild {
                    head: &head,
                    head_sha: sha,
                    pack: new_pack,
                    m: &mut m,
                },
                rebuilt,
                new_lexical_stats,
            )
            .await?;
            m.summary
                .extra
                .insert("layout_change".to_owned(), json!(true));
        } else if rebuilt_segments.is_some() {
            return Err(NormaError::invalid_request(
                "an online pack change takes no rebuilt segments",
            ));
        }
        let sha = self.finish_commit(&mut st, &mut m, None).await?;
        drop(st);
        Ok((m, sha))
    }

    /// Rebuilds every live segment's sidecars at `layout_epoch + 1` from
    /// canonical data without changing the pack: the commit swaps in the
    /// rebuilt index references, replaces the lexical statistics, and
    /// rewrites every state patch for the new layout epoch.
    ///
    /// # Errors
    ///
    /// `wal_flush_required` when the write-ahead log is not empty,
    /// `invalid_request` when the rebuilt segments are missing, superfluous
    /// or do not cover exactly the live segments, `not_committer` when
    /// fenced out, and store errors.
    pub async fn commit_sidecar_rebuild(
        &self,
        rebuilt_segments: Vec<SegmentEntry>,
        new_lexical_stats: Option<BTreeMap<String, LexicalFieldStats>>,
    ) -> Result<(Manifest, Sha256)> {
        let mut st = self.lock().await;
        let (head, sha) = self.load_head(&mut st).await?;
        if !head.wal.is_empty() {
            return Err(crate::commit::wal_commit::wal_flush_required(format!(
                "the write-ahead log holds {} entries; flush it before rebuilding sidecars",
                head.wal.len()
            )));
        }
        let store = &**self.store();
        let pack = store.read_pack(&head.pack).await?;
        let mut m = self.successor(&head, sha, CommitKind::Compaction)?;
        self.apply_layout_rebuild(
            &mut st,
            LayoutRebuild {
                head: &head,
                head_sha: sha,
                pack: &pack,
                m: &mut m,
            },
            rebuilt_segments,
            new_lexical_stats,
        )
        .await?;
        m.summary
            .extra
            .insert("layout_change".to_owned(), json!(true));
        m.summary
            .extra
            .insert("sidecar_rebuild".to_owned(), json!(true));
        let sha = self.finish_commit(&mut st, &mut m, None).await?;
        drop(st);
        Ok((m, sha))
    }

    /// Rewrites the state patches of the live segments listed in
    /// `segments` from canonical rows in one fenced commit, without
    /// changing any row, sidecar or the layout epoch: each patch is
    /// rebuilt as of the new commit at a new path and the manifest names
    /// its hash; the old patch file is never written. Segments that are no
    /// longer live are skipped. A segment whose state needs no override
    /// gets `patch = null`.
    ///
    /// # Errors
    ///
    /// `wal_flush_required` when the write-ahead log is not empty,
    /// `not_committer` when fenced out, and store errors.
    pub async fn commit_patch_repair(
        &self,
        segments: &BTreeSet<SegmentId>,
    ) -> Result<(Manifest, Sha256)> {
        let mut st = self.lock().await;
        let (head, sha) = self.load_head(&mut st).await?;
        if !head.wal.is_empty() {
            return Err(crate::commit::wal_commit::wal_flush_required(format!(
                "the write-ahead log holds {} entries; flush it before repairing patches",
                head.wal.len()
            )));
        }
        let store = &**self.store();
        let pack = store.read_pack(&head.pack).await?;
        let mut m = self.successor(&head, sha, CommitKind::Compaction)?;
        let affected: BTreeSet<SegmentId> = head
            .segments
            .iter()
            .map(|s| s.id)
            .filter(|id| segments.contains(id))
            .collect();
        self.rewrite_patches(
            &mut st,
            LayoutRebuild {
                head: &head,
                head_sha: sha,
                pack: &pack,
                m: &mut m,
            },
            &affected,
        )
        .await?;
        m.summary.extra.insert(
            "patch_repair".to_owned(),
            json!(affected.iter().map(ToString::to_string).collect::<Vec<_>>()),
        );
        let sha = self.finish_commit(&mut st, &mut m, None).await?;
        drop(st);
        Ok((m, sha))
    }
}
