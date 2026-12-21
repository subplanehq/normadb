use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use normadb_types::{ErrorCode, NormaError, Result, Sha256, TimestampUs, Tx};

use crate::is_missing_object;
use crate::layout;
use crate::manifest::root::{decode_list, ManifestHeader, ManifestRoot, SegmentListRef};
use crate::manifest::{Manifest, SegmentEntry, ACCEPTED_MANIFEST_FORMATS};
use crate::manifest_cache::estimate_manifest_bytes;
use crate::PreparedManifest;

use super::DatabaseStore;

const CHAIN_CAPACITY_HINT: usize = 4096;
const CHAIN_READ_CONCURRENCY: usize = 16;
const LIST_READ_CONCURRENCY: usize = 16;

type ManifestWithLists = (Arc<Manifest>, Sha256, Arc<[SegmentListRef]>);

/// A manifest read for verification by
/// [`DatabaseStore::read_manifest_uncached`]: the header of its root, its
/// hash, and the whole manifest or why its segment lists could not be read.
pub type UncachedManifest = (ManifestHeader, Sha256, Result<Manifest>);

impl DatabaseStore {
    /// Reads manifest `tx` and its hash, shared: its root and every
    /// segment list the root names (each verified against its hash and
    /// served from the manifest cache by hash when held). Checks that `tx`
    /// matches the key and that the manifest is individually valid.
    ///
    /// # Errors
    ///
    /// `not_found` when manifest `tx` is missing, `replay_unavailable`
    /// when a segment list it names was collected, `corrupt` when it is
    /// invalid or names another `tx`, and store errors.
    pub async fn read_manifest_arc(&self, tx: Tx) -> Result<(Arc<Manifest>, Sha256)> {
        self.read_manifest_with_lists(tx)
            .await
            .map(|(m, sha, _)| (m, sha))
    }

    /// As [`DatabaseStore::read_manifest_arc`], with the segment lists the
    /// manifest's root names.
    ///
    /// # Errors
    ///
    /// As [`DatabaseStore::read_manifest_arc`].
    pub async fn read_manifest_with_lists(&self, tx: Tx) -> Result<ManifestWithLists> {
        if let Some(hit) = self.cached_manifest_with_lists(tx) {
            return Ok(hit);
        }
        let (root, sha, root_len) = self.read_manifest_root(tx).await?;
        let entries = self.read_segment_lists(tx, &root.lists).await?;
        let lists = Arc::clone(&root.lists);
        let m = root.assemble(&entries);
        m.validate_self()?;
        let m = Arc::new(m);
        let list_len = lists
            .iter()
            .map(|l| usize::try_from(l.size).unwrap_or(usize::MAX))
            .fold(root_len, usize::saturating_add);
        self.cache_manifest(Arc::clone(&m), sha, Arc::clone(&lists), list_len);
        Ok((m, sha, lists))
    }

    /// Reads manifest `tx` and its hash (see
    /// [`DatabaseStore::read_manifest_arc`]).
    ///
    /// # Errors
    ///
    /// As [`DatabaseStore::read_manifest_arc`].
    pub async fn read_manifest(&self, tx: Tx) -> Result<(Manifest, Sha256)> {
        let (m, h) = self.read_manifest_arc(tx).await?;
        Ok(((*m).clone(), h))
    }

    /// The header of manifest `tx` and its hash, from its root alone: no
    /// segment list is read, so it serves commits below the retention
    /// floor whose lists may already be collected.
    ///
    /// # Errors
    ///
    /// `not_found` when manifest `tx` is missing, `corrupt` when its root
    /// is invalid or names another `tx`, and store errors.
    pub async fn read_manifest_header(&self, tx: Tx) -> Result<(ManifestHeader, Sha256)> {
        if let Some((m, sha, lists)) = self.cached_manifest_with_lists(tx) {
            return Ok((m.header(lists), sha));
        }
        let (root, sha, _) = self.read_manifest_root(tx).await?;
        Ok((root.header(), sha))
    }

    /// Manifest `tx` and its hash when the shared manifest cache holds
    /// it, without reading the object store.
    #[must_use]
    pub fn cached_manifest(&self, tx: Tx) -> Option<(Arc<Manifest>, Sha256)> {
        self.cached_manifest_with_lists(tx)
            .map(|(m, sha, _)| (m, sha))
    }

    fn cached_manifest_with_lists(&self, tx: Tx) -> Option<ManifestWithLists> {
        let db = self.inner.db_id.get()?;
        self.inner.manifests.get_with_lists(*db, tx)
    }

    /// Validates and encodes `manifest` for commit (see
    /// [`PreparedManifest`]), reusing every segment list of its cached
    /// predecessor whose entries are unchanged. CPU-bound: call it off
    /// the async runtime.
    ///
    /// # Errors
    ///
    /// As [`PreparedManifest::new`].
    pub fn prepare_manifest(&self, manifest: Manifest) -> Result<PreparedManifest> {
        let prev = manifest
            .tx
            .get()
            .checked_sub(1)
            .and_then(Tx::new)
            .and_then(|p| self.cached_manifest_with_lists(p));
        match prev {
            Some((pm, _, lists)) => PreparedManifest::after(manifest, &pm, &lists),
            None => PreparedManifest::new(manifest),
        }
    }

    pub(super) fn cache_manifest(
        &self,
        m: Arc<Manifest>,
        sha: Sha256,
        lists: Arc<[SegmentListRef]>,
        json_len: usize,
    ) {
        self.inner.client.bind_database(m.db_id);
        let db_id = *self.inner.db_id.get_or_init(|| m.db_id);
        if db_id == m.db_id {
            let tx = m.tx;
            self.inner.manifests.insert(
                db_id,
                tx,
                m,
                sha,
                lists,
                estimate_manifest_bytes(json_len),
            );
        }
    }

    async fn read_manifest_root(&self, tx: Tx) -> Result<(ManifestRoot, Sha256, usize)> {
        let (root, sha, len) = self.fetch_manifest_root(tx).await?;
        let path = layout::manifest_path(tx);
        if root.manifest.tx != tx {
            return Err(NormaError::corrupt(format!(
                "{path} holds manifest for tx {}",
                root.manifest.tx
            )));
        }
        if !ACCEPTED_MANIFEST_FORMATS.contains(&root.manifest.format) {
            return Err(NormaError::corrupt(format!(
                "{path}: unsupported format {}",
                root.manifest.format
            )));
        }
        Ok((root, sha, len))
    }

    async fn fetch_manifest_root(&self, tx: Tx) -> Result<(ManifestRoot, Sha256, usize)> {
        let path = layout::manifest_path(tx);
        let bytes = self.client().get(&path).await?;
        let sha = Sha256::digest(&bytes);
        let root = ManifestRoot::from_bytes(&bytes)
            .map_err(|e| NormaError::corrupt(format!("{path}: {}", e.message())))?;
        Ok((root, sha, bytes.len()))
    }

    /// Reads manifest `tx` straight from the object store for
    /// verification, bypassing the manifest cache and checking neither its
    /// key nor its own rules: the header of its root, its hash, and the
    /// whole manifest, or why its segment lists could not be read (each is
    /// checked against its size and hash; `replay_unavailable` when one was
    /// collected).
    ///
    /// # Errors
    ///
    /// `not_found` when manifest `tx` is missing, `corrupt` when its root
    /// does not parse, and store errors.
    pub async fn read_manifest_uncached(&self, tx: Tx) -> Result<UncachedManifest> {
        let (root, sha, _) = self.fetch_manifest_root(tx).await?;
        let header = root.header();
        let lists: Result<Vec<Arc<[SegmentEntry]>>> =
            futures::stream::iter(root.lists.iter().copied())
                .map(move |l| async move { self.fetch_segment_list(tx, &l).await })
                .buffered(LIST_READ_CONCURRENCY)
                .try_collect()
                .await;
        Ok((header, sha, lists.map(|l| root.assemble(&l))))
    }

    async fn read_segment_lists(
        &self,
        tx: Tx,
        lists: &[SegmentListRef],
    ) -> Result<Vec<Arc<[SegmentEntry]>>> {
        futures::stream::iter(lists.iter().copied())
            .map(move |l| async move { self.read_segment_list(tx, &l).await })
            .buffered(LIST_READ_CONCURRENCY)
            .try_collect()
            .await
    }

    async fn read_segment_list(
        &self,
        tx: Tx,
        list: &SegmentListRef,
    ) -> Result<Arc<[SegmentEntry]>> {
        if let Some(hit) = self.inner.manifests.list(&list.sha256) {
            return Ok(hit);
        }
        let (entries, len) = self.fetch_segment_list_bytes(tx, list).await?;
        self.inner.manifests.insert_list(
            list.sha256,
            Arc::clone(&entries),
            estimate_manifest_bytes(len),
        );
        Ok(entries)
    }

    async fn fetch_segment_list(
        &self,
        tx: Tx,
        list: &SegmentListRef,
    ) -> Result<Arc<[SegmentEntry]>> {
        Ok(self.fetch_segment_list_bytes(tx, list).await?.0)
    }

    async fn fetch_segment_list_bytes(
        &self,
        tx: Tx,
        list: &SegmentListRef,
    ) -> Result<(Arc<[SegmentEntry]>, usize)> {
        let path = layout::list_path(&list.sha256);
        let bytes = match self.client().get(&path).await {
            Err(e) if is_missing_object(&e) => {
                return Err(NormaError::new(
                    ErrorCode::ReplayUnavailable,
                    format!("{path}, a segment list of manifest {tx}, was collected"),
                ))
            }
            r => r?,
        };
        Ok((decode_list(list, &bytes)?, bytes.len()))
    }

    /// Verifies the chain `from_tx..=to_tx` from manifest roots alone:
    /// every manifest exists (no gaps) and each is a valid successor of
    /// the one before (hash link, `committed_at`, `writer.epoch`, ID
    /// marks). Returns `(tx, hash)` for each.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `from_tx > to_tx`, `corrupt` for a gap or a
    /// broken link, and store errors.
    pub async fn verify_chain(&self, from_tx: Tx, to_tx: Tx) -> Result<Vec<(Tx, Sha256)>> {
        if from_tx > to_tx {
            return Err(NormaError::invalid_request(format!(
                "empty chain range {from_tx}..={to_tx}"
            )));
        }
        let span = to_tx.get().saturating_sub(from_tx.get()).saturating_add(1);
        let mut out = Vec::with_capacity(
            usize::try_from(span).map_or(CHAIN_CAPACITY_HINT, |n| n.min(CHAIN_CAPACITY_HINT)),
        );
        let mut prev: Option<(ManifestHeader, Sha256)> = None;
        let mut stream = futures::stream::iter(from_tx.get()..=to_tx.get())
            .map(|t| async move {
                let tx = Tx::try_new(t)?;
                match self.read_manifest_header(tx).await {
                    Err(e) if is_missing_object(&e) => Err(NormaError::corrupt(format!(
                        "manifest {tx} is missing: the log has a gap"
                    ))),
                    r => r,
                }
            })
            .buffered(CHAIN_READ_CONCURRENCY);
        while let Some(r) = stream.next().await {
            let (m, h) = r?;
            if let Some((p, ph)) = &prev {
                m.validate_link(p, *ph)?;
            }
            out.push((m.tx, h));
            prev = Some((m, h));
        }
        Ok(out)
    }

    /// The greatest `tx` with `committed_at <= ts` (spec 01 §5.3), by binary
    /// search over `1..=head` on manifest roots; `None` if every commit is
    /// later than `ts` or the log is empty.
    ///
    /// # Errors
    ///
    /// The errors of [`DatabaseStore::read_manifest_header`] for the probed
    /// manifests, and store errors.
    pub async fn resolve_tx_at_timestamp(&self, ts: TimestampUs) -> Result<Option<Tx>> {
        let Some(head) = self.find_head_tx(None).await? else {
            return Ok(None);
        };
        let at = |t: u64| async move {
            let (m, _) = self.read_manifest_header(Tx::try_new(t)?).await?;
            Ok::<_, NormaError>(m.committed_at)
        };
        if at(1).await? > ts {
            return Ok(None);
        }
        let (mut lo, mut hi) = (1u64, head.get());
        while lo < hi {
            let mid = lo + (hi - lo).div_ceil(2);
            if at(mid).await? <= ts {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        Ok(Tx::new(lo))
    }
}
