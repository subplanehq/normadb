use std::sync::Arc;
use std::time::Instant;

use normadb_types::{ErrorCode, NormaError, Result, Sha256, Tx};
use tokio::sync::watch;
use tracing::warn;

use crate::is_missing_object;
use crate::layout;
use crate::manifest::Manifest;

use super::DatabaseStore;

/// A head manifest with its stored hash.
pub type Head = (Arc<Manifest>, Sha256);

/// The newest head a store verified or committed, shared by its clones and
/// published to every [`HeadWatch`] when it advances, and the lock that
/// lets concurrent reads share one refresh.
pub(super) struct HeadState {
    known: watch::Sender<Option<Known>>,
    refresh: tokio::sync::Mutex<()>,
}

impl Default for HeadState {
    fn default() -> Self {
        Self {
            known: watch::Sender::new(None),
            refresh: tokio::sync::Mutex::new(()),
        }
    }
}

/// Follows the newest head a store knows: woken each time it advances to a
/// newer commit, whether this process committed it or a listing found it.
pub struct HeadWatch(watch::Receiver<Option<Known>>);

impl HeadWatch {
    /// Waits until the head advanced past the one last returned by
    /// [`HeadWatch::newest`]; false once the store is gone.
    pub async fn changed(&mut self) -> bool {
        self.0.changed().await.is_ok()
    }

    /// The newest known head, marking it seen: advances that happened
    /// before this call wake [`HeadWatch::changed`] no more.
    pub fn newest(&mut self) -> Option<Head> {
        self.0.borrow_and_update().as_ref().map(Known::head)
    }
}

impl std::fmt::Debug for HeadWatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeadWatch").finish_non_exhaustive()
    }
}

struct Known {
    manifest: Arc<Manifest>,
    sha: Sha256,
    seen_at: Instant,
}

impl Known {
    fn head(&self) -> Head {
        (Arc::clone(&self.manifest), self.sha)
    }
}

/// What shows that a known head with no listed successor still exists.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Probe {
    /// A listing that names it, or one `HEAD` when the listing does not.
    Listing,
    /// One `HEAD`, whatever the listing names (the committer's deletion
    /// check: fence decisions never depend on listings).
    Head,
}

impl DatabaseStore {
    /// The newest head this store verified or committed, without I/O.
    #[must_use]
    pub fn known_head(&self) -> Option<Head> {
        self.inner.head.known.borrow().as_ref().map(Known::head)
    }

    /// A watch woken whenever the known head advances to a newer commit,
    /// starting from the head known now.
    #[must_use]
    pub fn watch_head(&self) -> HeadWatch {
        HeadWatch(self.inner.head.known.subscribe())
    }

    /// The head for a read: at least as new as every commit that completed
    /// before `fresh_since`. A known head already confirmed since then is
    /// returned without I/O. Otherwise one refresh, shared by every caller
    /// waiting meanwhile, lists the manifest log from the known head
    /// (spec 03 §3) and reads only manifests it has not seen; a known head
    /// the listing does not name is checked with one `HEAD`, so a stale or
    /// empty listing never loses it. `None` when the log is empty.
    ///
    /// # Errors
    ///
    /// `not_found` when the manifest of the known head is gone (the
    /// database was deleted), `corrupt` when a new head is not a valid
    /// successor of its retained predecessor, and store errors.
    pub async fn latest_head(&self, fresh_since: Instant) -> Result<Option<Head>> {
        if let Some(h) = self.known_since(fresh_since) {
            return Ok(Some(h));
        }
        let refresh = self.inner.head.refresh.lock().await;
        if let Some(h) = self.known_since(fresh_since) {
            return Ok(Some(h));
        }
        let head = self.refresh_head(Probe::Listing, None).await;
        drop(refresh);
        head
    }

    /// Finds the latest committed `tx` (spec 03 §3): list the manifest log
    /// from the head this store knows, or, without one, from the greater
    /// of `_head.json` and `last_known`, and take the greatest. A known
    /// head is trusted only while its manifest exists: when nothing newer
    /// is listed it is checked with one `HEAD`. `None` when the log is
    /// empty.
    ///
    /// # Errors
    ///
    /// `not_found` when the manifest of the known head is gone (the
    /// database was deleted); store errors from listing or probing the
    /// manifest log.
    pub async fn find_head_tx(&self, last_known: Option<Tx>) -> Result<Option<Tx>> {
        let known = self.known_head();
        let found = self
            .discover_head_tx(Probe::Head, known.as_ref(), last_known)
            .await?;
        Ok(found.max(self.known_head().map(|(m, _)| m.tx)))
    }

    /// Reads the head manifest, verified, for a committer: discovered as
    /// [`DatabaseStore::find_head_tx`] does and read only when it is not
    /// the known head, so an unchanged head costs one listing and one
    /// `HEAD`, and never a manifest read.
    ///
    /// * With `last_known = (tx, sha)`: the head must not be behind `tx`;
    ///   if it is `tx`, its hash must be `sha`; otherwise the chain from `tx`
    ///   to the head is verified link by link, starting from `sha`.
    /// * Any new head is checked against its retained predecessor (hash
    ///   link, monotonic time, fencing).
    ///
    /// An empty log is `not_found`. Any violation is `corrupt`.
    ///
    /// # Errors
    ///
    /// `not_found` for an empty log or a deleted one, `corrupt` for any
    /// chain or hash violation, and store errors.
    pub async fn read_head(&self, last_known: Option<(Tx, Sha256)>) -> Result<Head> {
        let head = self
            .refresh_head(Probe::Head, last_known.map(|(t, _)| t))
            .await?
            .ok_or_else(empty_log)?;
        let Some((lt, lsha)) = last_known else {
            return Ok(head);
        };
        let tx = head.0.tx;
        if tx < lt {
            return Err(NormaError::corrupt(format!(
                "head {tx} is behind the last known commit {lt}"
            )));
        }
        if tx == lt {
            if head.1 != lsha {
                return Err(NormaError::corrupt(format!(
                    "manifest {lt} changed: hash {}, previously {lsha}",
                    head.1
                )));
            }
            return Ok(head);
        }
        let chain = self.verify_chain(lt, tx).await?;
        if chain.first().map(|(_, h)| *h) != Some(lsha) {
            return Err(NormaError::corrupt(format!(
                "manifest {lt} changed since it was last verified"
            )));
        }
        Ok(head)
    }

    fn known_since(&self, fresh_since: Instant) -> Option<Head> {
        self.inner
            .head
            .known
            .borrow()
            .as_ref()
            .filter(|k| k.seen_at >= fresh_since)
            .map(Known::head)
    }

    async fn refresh_head(&self, probe: Probe, last_known: Option<Tx>) -> Result<Option<Head>> {
        let listed_at = Instant::now();
        let known = self.known_head();
        let Some(tx) = self
            .discover_head_tx(probe, known.as_ref(), last_known)
            .await?
        else {
            return Ok(self.known_head());
        };
        let head = match known {
            Some(k) if k.0.tx == tx => k,
            _ => self.checked_head(tx).await?,
        };
        Ok(Some(self.advance_head(head, listed_at)))
    }

    async fn checked_head(&self, tx: Tx) -> Result<Head> {
        let (m, sha) = self.read_manifest_arc(tx).await?;
        if let Some(prev_tx) = tx.get().checked_sub(1).and_then(Tx::new) {
            match self.read_manifest_arc(prev_tx).await {
                Ok((p, ph)) => m.validate_link(&p, ph)?,
                Err(e) if is_missing_object(&e) => {}
                Err(e) => return Err(e),
            }
        }
        Ok((m, sha))
    }

    async fn discover_head_tx(
        &self,
        probe: Probe,
        known: Option<&Head>,
        last_known: Option<Tx>,
    ) -> Result<Option<Tx>> {
        if let Some((m, _)) = known {
            let k = m.tx;
            return match self.newest_listed_from(k).await? {
                Some(n) if n > k || probe == Probe::Listing => Ok(Some(n)),
                _ if self.manifest_exists(k).await? => Ok(Some(k)),
                _ => Err(log_deleted(k)),
            };
        }
        let hint = self.read_head_hint().await?;
        if let Some(s) = hint.max(last_known) {
            if let Some(n) = self.newest_listed_from(s).await? {
                return Ok(Some(n));
            }
            if self.manifest_exists(s).await? {
                return Ok(Some(s));
            }
            warn!(tx = %s, "head hint names a missing manifest; listing the whole log");
        }
        self.newest_listed_from(Tx::MIN).await
    }

    async fn newest_listed_from(&self, tx: Tx) -> Result<Option<Tx>> {
        let listed = self
            .client()
            .list_prefix_after(layout::MANIFESTS, &layout::manifest_key_before(tx))
            .await?;
        Ok(listed
            .iter()
            .filter_map(|m| layout::parse_manifest_tx(&m.path))
            .max())
    }

    async fn manifest_exists(&self, tx: Tx) -> Result<bool> {
        match self.client().head(&layout::manifest_path(tx)).await {
            Ok(_) => Ok(true),
            Err(e) if is_missing_object(&e) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Records `head`, seen to be the newest commit at `seen_at`, unless a
    /// newer head is known; returns the newest known head.
    pub(super) fn advance_head(&self, head: Head, seen_at: Instant) -> Head {
        let mut newest = None;
        self.inner.head.known.send_if_modified(|known| match known {
            Some(k) if k.manifest.tx >= head.0.tx => {
                k.seen_at = k.seen_at.max(seen_at);
                newest = Some(k.head());
                false
            }
            _ => {
                *known = Some(Known {
                    manifest: Arc::clone(&head.0),
                    sha: head.1,
                    seen_at,
                });
                true
            }
        });
        newest.unwrap_or(head)
    }
}

#[cold]
#[inline(never)]
fn empty_log() -> NormaError {
    NormaError::new(ErrorCode::NotFound, "the manifest log is empty")
}

#[cold]
#[inline(never)]
fn log_deleted(tx: Tx) -> NormaError {
    NormaError::new(
        ErrorCode::NotFound,
        format!("the manifest log is gone: commit {tx}, known here, no longer exists"),
    )
}
