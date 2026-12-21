//! Create-if-absent writes split into staging and publishing, so the bytes
//! of an object can be written and synced while the objects it names are
//! still being written.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use normadb_types::{NormaError, Result};

use crate::local::{LocalDurable, Source};

use super::client::ObjectStoreClient;
use super::verify::task_err;

/// A create-if-absent write that is staged but not yet published (see
/// [`ObjectStoreClient::stage_if_absent`]).
pub struct StagedObject {
    rel_path: String,
    bytes: Bytes,
    local: Option<(PathBuf, Option<Instant>)>,
}

impl std::fmt::Debug for StagedObject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StagedObject")
            .field("rel_path", &self.rel_path)
            .field("len", &self.bytes.len())
            .field("local", &self.local)
            .finish()
    }
}

impl ObjectStoreClient {
    /// Stages a create-if-absent write of `bytes` at `rel_path` for
    /// [`ObjectStoreClient::publish_staged`]. On a local directory the
    /// bytes are written to a hidden staged name and synced; elsewhere
    /// nothing is written yet.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a bad key, and `unavailable` for local
    /// directory failures or a failed blocking task. On a fenced client,
    /// also the permit's refusal.
    pub async fn stage_if_absent(&self, rel_path: &str, bytes: Bytes) -> Result<StagedObject> {
        let full = self.full_path(rel_path)?;
        let local = match &self.local {
            None => None,
            Some(local) => {
                let dest = local.file_of(&full)?;
                let deadline = self.issue().await?;
                let local = Arc::clone(local);
                let source = Source::Bytes(bytes.clone());
                let staged = tokio::task::spawn_blocking(move || {
                    local.stage_synced(&dest, &source, deadline)
                })
                .await
                .map_err(|e| task_err("local staging task failed", &e))??;
                Some((staged, deadline))
            }
        };
        Ok(StagedObject {
            rel_path: rel_path.to_owned(),
            bytes,
            local,
        })
    }

    /// Publishes a staged write with create-if-absent. Returns `false` when
    /// an object already has its key (it is left untouched).
    ///
    /// On a local directory every pending directory is synced first, and
    /// the new entry is visible but not yet durable when this returns:
    /// [`ObjectStoreClient::sync_published`] makes it durable. Nothing is
    /// published once the staged write's deadline has passed. Elsewhere this
    /// is [`ObjectStoreClient::put_if_absent`], durable on return.
    ///
    /// # Errors
    ///
    /// As [`ObjectStoreClient::put_if_absent`].
    pub async fn publish_staged(&self, object: StagedObject) -> Result<bool> {
        let Some((staged, deadline)) = object.local else {
            return self.put_if_absent(&object.rel_path, object.bytes).await;
        };
        let dest = self
            .local
            .as_ref()
            .ok_or_else(|| NormaError::invalid_request("a staged local write on another store"))
            .and_then(|local| {
                Ok((
                    Arc::clone(local),
                    local.file_of(&self.full_path(&object.rel_path)?)?,
                ))
            });
        let (local, dest) = match dest {
            Ok(d) => d,
            Err(e) => {
                discard(staged).await;
                return Err(e);
            }
        };
        tokio::task::spawn_blocking(move || local.publish_staged(&staged, &dest, deadline))
            .await
            .map_err(|e| task_err("local publish task failed", &e))?
    }

    /// Drops a staged write that will not be published, removing its staged
    /// file. Best effort: garbage collection removes what is left.
    pub async fn discard_staged(&self, object: StagedObject) {
        if let Some((staged, _)) = object.local {
            discard(staged).await;
        }
    }
}

async fn discard(staged: PathBuf) {
    if let Err(e) = tokio::task::spawn_blocking(move || LocalDurable::discard_staged(&staged)).await
    {
        tracing::warn!(error = %e, "staged file removal task failed");
    }
}
