use std::sync::Arc;

use bytes::Bytes;
use normadb_types::{CommitKind, ErrorCode, NormaError, Result, Sha256, Tx};
use tracing::warn;

use crate::is_missing_object;
use crate::layout;
use crate::manifest::Manifest;
use crate::PreparedManifest;

use super::{conflict, DatabaseStore};

impl DatabaseStore {
    /// Commits `manifest`: create-if-absent of `manifests/<tx>.json` with its
    /// canonical bytes (spec 03 §7 step 7).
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
        manifest
            .validate_self()
            .map_err(|e| NormaError::invalid_request(e.message().to_owned()))?;
        self.validate_manifest_predecessor(manifest).await?;
        let bytes = Bytes::from(manifest.to_canonical_bytes()?);
        let sha = Sha256::digest(&bytes);
        self.write_manifest(manifest, bytes, sha).await
    }

    /// Commits a already validated and encoded manifest (see
    /// [`PreparedManifest`]): checks its
    /// predecessor and fencing, creates `manifests/<tx>.json` with
    /// create-if-absent, and updates `_head.json` best-effort.
    ///
    /// # Errors
    ///
    /// As [`DatabaseStore::commit_manifest`].
    pub async fn commit_prepared_manifest(
        &self,
        prepared: &PreparedManifest,
    ) -> Result<Option<Sha256>> {
        let manifest = prepared.manifest();
        self.validate_manifest_predecessor(manifest).await?;
        self.write_manifest(manifest, prepared.bytes().clone(), prepared.sha256())
            .await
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
                .validate_successor(&prev, ph)
                .map_err(|e| NormaError::invalid_request(e.message().to_owned()))?;
        }
        Ok(())
    }

    async fn write_manifest(
        &self,
        manifest: &Manifest,
        bytes: Bytes,
        sha: Sha256,
    ) -> Result<Option<Sha256>> {
        let json_len = bytes.len();
        let path = layout::manifest_path(manifest.tx);
        if !self.client().put_if_absent(&path, bytes.clone()).await?
            && (manifest.kind == CommitKind::Epoch
                || self.client().get_opt(&path).await?.as_ref() != Some(&bytes))
        {
            return Ok(None);
        }
        self.cache_manifest(Arc::new(manifest.clone()), sha, json_len);
        self.publish_head(manifest.tx);
        if let Err(e) = self.write_head_hint(manifest.tx).await {
            warn!(tx = %manifest.tx, error = %e, "head hint update failed (commit is durable)");
        }
        Ok(Some(sha))
    }
}
