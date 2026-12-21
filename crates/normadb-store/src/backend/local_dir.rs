//! Operations that exist only for a local directory store: making
//! published files durable, removing empty directories, and listing or
//! deleting the staged files a crash leaves behind. Each is a no-op, or
//! empty, on other backends.

use std::sync::Arc;

use normadb_types::{NormaError, Result, TimestampUs};

use crate::local::{split_staged, LocalDurable};

use super::client::{ObjectMeta, ObjectStoreClient};
use super::verify::task_err;

impl ObjectStoreClient {
    /// Makes every object this process published on a local directory
    /// durable (see [`ObjectStoreClient::put_if_absent_published`]), sharing
    /// the directory syncs with concurrent callers. A no-op elsewhere.
    ///
    /// # Errors
    ///
    /// `unavailable` for a failed sync or blocking task.
    pub async fn sync_published(&self) -> Result<()> {
        let Some(local) = &self.local else {
            return Ok(());
        };
        let local = Arc::clone(local);
        tokio::task::spawn_blocking(move || local.flush())
            .await
            .map_err(|e| task_err("local directory sync task failed", &e))?
    }

    /// Makes already-published local objects durable: syncs each file's
    /// contents, then each distinct parent directory once. A no-op on
    /// backends other than a local directory.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a bad key, `unavailable` for local directory
    /// failures or a failed blocking task.
    /// On a fenced client, also `not_found` (rule `write_permit`) once the
    /// permit is revoked, and `unavailable` when it cannot be renewed or the
    /// call outlives its write bound.
    pub async fn make_durable(&self, rel_paths: &[String]) -> Result<()> {
        let Some(local) = &self.local else {
            return Ok(());
        };
        if rel_paths.is_empty() {
            return Ok(());
        }
        let mut files = Vec::with_capacity(rel_paths.len());
        for rel_path in rel_paths {
            files.push(local.file_of(&self.full_path(rel_path)?)?);
        }
        self.issue().await?;
        let local = Arc::clone(local);
        tokio::task::spawn_blocking(move || local.make_durable(&files))
            .await
            .map_err(|e| task_err("local make-durable task failed", &e))?
    }

    /// Removes empty local directories under the database root, including the
    /// root itself, and forgets the cached durability of those directories.
    /// A no-op on backends other than a local directory.
    ///
    /// # Errors
    ///
    /// `unavailable` for local directory failures or a failed blocking task.
    /// On a fenced client, also `not_found` (rule `write_permit`) once the
    /// permit is revoked, and `unavailable` when it cannot be renewed or the
    /// call outlives its write bound.
    pub async fn remove_empty_dirs(&self) -> Result<()> {
        let Some(local) = &self.local else {
            return Ok(());
        };
        self.issue().await?;
        let local = Arc::clone(local);
        tokio::task::spawn_blocking(move || local.remove_empty_dirs())
            .await
            .map_err(|e| task_err("local remove-empty-dirs task failed", &e))?
    }

    /// The staged files of a local directory, sorted by key: `<key>#<n>`
    /// files that a write cut short by a crash left behind. Listings never
    /// show them. Empty on backends other than a local directory.
    ///
    /// # Errors
    ///
    /// `unavailable` when the directory cannot be read or the blocking task
    /// fails.
    pub async fn list_staged(&self) -> Result<Vec<ObjectMeta>> {
        let Some(local) = &self.local else {
            return Ok(Vec::new());
        };
        let local = Arc::clone(local);
        let staged = tokio::task::spawn_blocking(move || local.staged_files())
            .await
            .map_err(|e| task_err("local staged listing task failed", &e))??;
        Ok(staged
            .into_iter()
            .map(|f| ObjectMeta {
                path: f.key,
                size: f.size,
                last_modified: system_time_us(f.modified),
                e_tag: None,
                version: None,
            })
            .collect())
    }

    /// Deletes a staged file of a local directory, named by its key as
    /// [`ObjectStoreClient::list_staged`] reports it. A missing file counts
    /// as deleted.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `rel_path` is not a staged key or the client
    /// is not a local directory, and `unavailable` for local failures.
    /// On a fenced client, also `not_found` (rule `write_permit`) once the
    /// permit is revoked, and `unavailable` when it cannot be renewed or the
    /// call outlives its write bound.
    pub async fn delete_staged(&self, rel_path: &str) -> Result<()> {
        let not_staged =
            || NormaError::invalid_request(format!("{rel_path:?} is not a staged file"));
        let local = self.local.as_ref().ok_or_else(not_staged)?;
        let (key, n) = split_staged(rel_path).ok_or_else(not_staged)?;
        let mut file = local.file_of(&self.full_path(key)?)?.into_os_string();
        file.push("#");
        file.push(n);
        let file = std::path::PathBuf::from(file);
        let deadline = self.issue().await?;
        tokio::task::spawn_blocking(move || LocalDurable::delete(&file, deadline))
            .await
            .map_err(|e| task_err("local delete task failed", &e))?
    }
}

fn system_time_us(t: std::time::SystemTime) -> TimestampUs {
    let us = match t.duration_since(std::time::UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_micros()).unwrap_or(i64::MAX),
        Err(e) => i64::try_from(e.duration().as_micros()).map_or(i64::MIN, |us| -us),
    };
    TimestampUs(us)
}
