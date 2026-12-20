use std::sync::atomic::Ordering;

use normadb_types::{ErrorCode, NormaError, Result, Tx};
use tracing::warn;

use crate::is_missing_object;
use crate::layout;

use super::DatabaseStore;

impl DatabaseStore {
    /// Finds the latest committed `tx` (spec 03 §3): start from the greater
    /// of `_head.json` and `last_known`, list manifest keys after it, take
    /// the greatest, and never return less than a commit this store
    /// published. `None` when the log is empty. A commit this store
    /// published is trusted only while its manifest exists: an empty
    /// listing is checked with one `HEAD` of it.
    ///
    /// # Errors
    ///
    /// `not_found` when the manifest of a commit this store published is
    /// gone (the database was deleted); store errors from listing or
    /// probing the manifest log.
    pub async fn find_head_tx(&self, last_known: Option<Tx>) -> Result<Option<Tx>> {
        let found = self.find_stored_head_tx(last_known).await?;
        let published = Tx::new(self.inner.published_head.load(Ordering::SeqCst));
        match (found, published) {
            (Some(head), Some(published)) => Ok(Some(head.max(published))),
            (None, Some(published)) => self.confirm_published(published).await.map(Some),
            (found, None) => Ok(found),
        }
    }

    async fn confirm_published(&self, tx: Tx) -> Result<Tx> {
        match self.client().head(&layout::manifest_path(tx)).await {
            Ok(_) => Ok(tx),
            Err(e) if is_missing_object(&e) => Err(log_deleted(tx)),
            Err(e) => Err(e),
        }
    }

    async fn find_stored_head_tx(&self, last_known: Option<Tx>) -> Result<Option<Tx>> {
        let hint = self.read_head_hint().await?;
        let start = hint.max(last_known);
        if let Some(s) = start {
            let after = self
                .client()
                .list_prefix_after(layout::MANIFESTS, &layout::manifest_path(s))
                .await?;
            if let Some(max) = after
                .iter()
                .filter_map(|m| layout::parse_manifest_tx(&m.path))
                .max()
            {
                return Ok(Some(max));
            }
            match self.client().head(&layout::manifest_path(s)).await {
                Ok(_) => return Ok(Some(s)),
                Err(e) if is_missing_object(&e) => {
                    warn!(tx = %s, "head hint names a missing manifest; listing the whole log");
                }
                Err(e) => return Err(e),
            }
        }
        let all = self.client().list_prefix(layout::MANIFESTS).await?;
        Ok(all
            .iter()
            .filter_map(|m| layout::parse_manifest_tx(&m.path))
            .max())
    }

    pub(super) fn publish_head(&self, tx: Tx) {
        self.inner
            .published_head
            .fetch_max(tx.get(), Ordering::SeqCst);
    }
}

#[cold]
#[inline(never)]
fn log_deleted(tx: Tx) -> NormaError {
    NormaError::new(
        ErrorCode::NotFound,
        format!("the manifest log is gone: commit {tx}, published here, no longer exists"),
    )
}
