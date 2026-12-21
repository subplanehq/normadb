use std::sync::Arc;
use std::time::Instant;

use normadb_types::{CommitKind, ErrorCode, NormaError, Result, Sha256, Tx};
use tracing::warn;

use crate::is_missing_object;
use crate::layout;
use crate::manifest::Manifest;
use crate::{PreparedManifest, StagedObject};

use super::{conflict, DatabaseStore};

impl DatabaseStore {
    /// Commits `manifest`: writes the segment lists its root names, then
    /// create-if-absent of `manifests/<tx>.json` with its canonical root
    /// bytes (spec 03 §7 step 7).
    ///
    /// Before writing, the manifest is checked against its predecessor; a
    /// writer epoch below the predecessor's is `not_committer` (spec 03 §12:
    /// the committer MUST stop), any other mismatch is `invalid_request`, and
    /// a missing predecessor is `conflict`.
    ///
    /// Returns `Some(hash)` when this call committed, also when the create
    /// finds these exact bytes already stored (a retried create whose first
    /// response was lost), and `None` when another writer already holds the
    /// number (reload and retry). An epoch manifest is the exception: two
    /// committer starts sharing a writer ID can build identical bytes, so
    /// it counts only when this call created it, and a lost response
    /// restarts at the next epoch. On success `_head.json` is updated
    /// best-effort.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an invalid manifest or successor, `not_committer`
    /// when fenced by a later writer epoch, `conflict` when the predecessor is
    /// not committed, and store errors.
    pub async fn commit_manifest(&self, manifest: &Manifest) -> Result<Option<Sha256>> {
        self.commit_prepared_manifest(&self.prepare_manifest(manifest.clone())?)
            .await
    }

    /// Commits an already validated and encoded manifest (see
    /// [`PreparedManifest`]): [`DatabaseStore::stage_manifest`],
    /// [`DatabaseStore::publish_manifest`], then
    /// [`DatabaseStore::sync_published`].
    ///
    /// # Errors
    ///
    /// As [`DatabaseStore::commit_manifest`].
    pub async fn commit_prepared_manifest(
        &self,
        prepared: &PreparedManifest,
    ) -> Result<Option<Sha256>> {
        let staged = self.stage_manifest(prepared).await?;
        let Some(sha) = self.publish_manifest(prepared, staged).await? else {
            return Ok(None);
        };
        self.sync_published(prepared.manifest().tx).await?;
        Ok(Some(sha))
    }

    /// Stages an already validated and encoded manifest for
    /// [`DatabaseStore::publish_manifest`]: checks its predecessor and
    /// fencing, writes the segment lists its root names, and stages
    /// `manifests/<tx>.json` (on a local directory its bytes are written
    /// and synced under a hidden name). Nothing is visible yet, so the
    /// files the manifest names may still be in flight.
    ///
    /// # Errors
    ///
    /// As [`DatabaseStore::commit_manifest`].
    pub async fn stage_manifest(&self, prepared: &PreparedManifest) -> Result<StagedObject> {
        self.validate_manifest_predecessor(prepared.manifest())
            .await?;
        futures::future::try_join_all(prepared.new_lists().map(|(list, b)| async move {
            self.client()
                .put_overwrite(&layout::list_path(&list.sha256), b.clone())
                .await
        }))
        .await?;
        self.client()
            .stage_if_absent(
                &layout::manifest_path(prepared.manifest().tx),
                prepared.bytes().clone(),
            )
            .await
    }

    /// Publishes a manifest staged by [`DatabaseStore::stage_manifest`],
    /// once every file it names is written: creates `manifests/<tx>.json`
    /// with create-if-absent and records it as this store's known head,
    /// without waiting for a local directory to sync its new entry. The
    /// commit is visible from here on but must not be acknowledged before
    /// [`DatabaseStore::sync_published`] returns. Every pending directory,
    /// the predecessor's entry included, is synced before the create, so a
    /// manifest is never published before its predecessor is durable.
    ///
    /// Returns as [`DatabaseStore::commit_manifest`] does.
    ///
    /// # Errors
    ///
    /// Store errors.
    pub async fn publish_manifest(
        &self,
        prepared: &PreparedManifest,
        staged: StagedObject,
    ) -> Result<Option<Sha256>> {
        let manifest = prepared.manifest();
        let (bytes, sha) = (prepared.bytes(), prepared.sha256());
        let path = layout::manifest_path(manifest.tx);
        let issued_at = Instant::now();
        if !self.client().publish_staged(staged).await?
            && (manifest.kind == CommitKind::Epoch
                || self.client().get_opt(&path).await?.as_ref() != Some(bytes))
        {
            return Ok(None);
        }
        let lists = prepared.lists();
        let list_len = lists
            .iter()
            .map(|l| usize::try_from(l.size).unwrap_or(usize::MAX))
            .fold(bytes.len(), usize::saturating_add);
        self.cache_manifest(Arc::clone(manifest), sha, lists, list_len);
        self.advance_head((Arc::clone(manifest), sha), issued_at);
        Ok(Some(sha))
    }

    /// Makes every manifest this store published durable, then points
    /// `_head.json` at `tx` best-effort.
    ///
    /// # Errors
    ///
    /// `unavailable` when a local directory cannot be synced.
    pub async fn sync_published(&self, tx: Tx) -> Result<()> {
        self.client().sync_published().await?;
        if let Err(e) = self.write_head_hint(tx).await {
            warn!(tx = %tx, error = %e, "head hint update failed (commit is durable)");
        }
        Ok(())
    }

    async fn validate_manifest_predecessor(&self, manifest: &Manifest) -> Result<()> {
        if let Some(prev_tx) = manifest.tx.get().checked_sub(1).and_then(Tx::new) {
            let (prev, ph) = match self.read_manifest_arc(prev_tx).await {
                Err(e) if is_missing_object(&e) => {
                    return Err(conflict(format!(
                        "cannot commit {}: predecessor {prev_tx} is not committed",
                        manifest.tx
                    )))
                }
                r => r?,
            };
            if manifest.writer.epoch < prev.writer.epoch {
                return Err(NormaError::new(
                    ErrorCode::NotCommitter,
                    format!(
                        "writer epoch {} is fenced by epoch {} at tx {prev_tx}",
                        manifest.writer.epoch, prev.writer.epoch
                    ),
                ));
            }
            manifest
                .validate_link(&prev, ph)
                .map_err(|e| NormaError::invalid_request(e.message().to_owned()))?;
        }
        Ok(())
    }
}
