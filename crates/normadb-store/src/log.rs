//! [`DatabaseStore`]: the manifest log and every other layout object of one
//! database, over an [`ObjectStoreClient`] and a [`TwoTierCache`].
//!
//! * Commit = create-if-absent of `manifests/<tx>.json` (spec 03 §1).
//! * Head discovery = `_head.json` (or a known `tx`) then a listing of keys
//!   after it (spec 03 §3).
//! * Every manifest read is checked against its key and, when the
//!   predecessor is known, against the hash chain and the fencing rule
//!   (spec 03 §12): a manifest whose `writer.epoch` is below its
//!   predecessor's is refused.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use normadb_pack::DomainPack;
use normadb_types::{BatchId, DbId, ErrorCode, NormaError, Result, Sha256, TimestampUs, Tx};
use parking_lot::RwLock;
use tracing::warn;

use crate::backend::{read_local_file, verify_bytes, ObjectMeta, ObjectStoreClient};
use crate::cache::{warm_pinned, TwoTierCache, Verification};
use crate::layout;
use crate::manifest::{FileRef, Manifest, PackRef, ACCEPTED_MANIFEST_FORMATS};
use crate::manifest_cache::{estimate_manifest_bytes, ManifestCache};
use crate::reader::CachedByteRangeReader;
use crate::records::{
    from_record_bytes, to_record_bytes, CommitPin, DbMarker, DeletingMarker, DraftRecord, GcPlan,
    HeadHint, ReaderLease, StoredLease, ViewDocument, MARKER_FORMAT,
};

const CHAIN_CAPACITY_HINT: usize = 4096;
/// Concurrent manifest reads during chain verification.
const CHAIN_READ_CONCURRENCY: usize = 16;
/// Concurrent small-record reads (leases, pins) and staging deletes.
const RECORD_IO_CONCURRENCY: usize = 16;
/// Concurrent pinned-tier loads when warming a manifest's files.
const PIN_WARM_CONCURRENCY: usize = 16;

struct Inner {
    client: ObjectStoreClient,
    cache: Arc<TwoTierCache>,
    manifests: Arc<ManifestCache>,
    db_id: OnceLock<DbId>,
    packs: RwLock<BTreeMap<Sha256, Arc<DomainPack>>>,
}

/// One database in an object store. Cheap to clone.
#[derive(Clone)]
pub struct DatabaseStore {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for DatabaseStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatabaseStore")
            .field("client", &self.inner.client)
            .field("cache", &self.inner.cache)
            .field("manifests", &self.inner.manifests)
            .finish()
    }
}

fn conflict(msg: impl Into<String>) -> NormaError {
    NormaError::new(ErrorCode::Conflict, msg)
}

impl DatabaseStore {
    /// A store with a default-sized cache.
    pub fn new(client: ObjectStoreClient) -> Self {
        Self::with_cache(client, Arc::new(TwoTierCache::default()))
    }

    /// A store sharing `cache` (which may serve several databases: entries
    /// are keyed by content), with a manifest cache of its own
    /// ([`DEFAULT_LOCAL_MANIFEST_CACHE_BYTES`](crate::DEFAULT_LOCAL_MANIFEST_CACHE_BYTES)).
    pub fn with_cache(client: ObjectStoreClient, cache: Arc<TwoTierCache>) -> Self {
        Self {
            inner: Arc::new(Inner {
                client,
                cache,
                manifests: Arc::new(ManifestCache::default()),
                db_id: OnceLock::new(),
                packs: RwLock::new(BTreeMap::new()),
            }),
        }
    }

    /// This store with `manifests` as its manifest cache, which may serve
    /// several databases within one byte budget (entries are keyed by
    /// database and commit). Manifests cached so far are dropped.
    #[must_use]
    pub fn with_manifest_cache(self, manifests: Arc<ManifestCache>) -> Self {
        let inner = match Arc::try_unwrap(self.inner) {
            Ok(inner) => Inner { manifests, ..inner },
            Err(shared) => Inner {
                client: shared.client.clone(),
                cache: Arc::clone(&shared.cache),
                manifests,
                db_id: shared.db_id.clone(),
                packs: RwLock::new(shared.packs.read().clone()),
            },
        };
        Self {
            inner: Arc::new(inner),
        }
    }

    /// The manifest cache.
    #[must_use]
    pub fn manifest_cache(&self) -> &Arc<ManifestCache> {
        &self.inner.manifests
    }

    /// The object-store client.
    #[must_use]
    pub fn client(&self) -> &ObjectStoreClient {
        &self.inner.client
    }

    /// The cache.
    #[must_use]
    pub fn cache(&self) -> &Arc<TwoTierCache> {
        &self.inner.cache
    }

    /// Creates `_normadb.json` with create-if-absent.
    ///
    /// Retrying with the same `db_id` is idempotent and returns the stored
    /// marker; a marker for another database is `conflict`.
    ///
    /// # Errors
    ///
    /// `conflict` when a marker for another database exists, `corrupt` for an
    /// unreadable marker, and store errors.
    pub async fn init_marker(&self, db_id: DbId, created_at: TimestampUs) -> Result<DbMarker> {
        let marker = DbMarker {
            format: MARKER_FORMAT,
            db_id,
            created_at,
        };
        let bytes = Bytes::from(to_record_bytes(&marker)?);
        if self.client().put_if_absent(layout::MARKER, bytes).await? {
            return Ok(marker);
        }
        let existing = self.read_marker().await?;
        if existing.db_id == db_id {
            Ok(existing)
        } else {
            Err(conflict(format!(
                "a database {} already exists at {}",
                existing.db_id,
                self.client()
            )))
        }
    }

    /// Reads `_normadb.json`; `not_found` when there is no database here.
    ///
    /// # Errors
    ///
    /// `not_found` when there is no marker, `corrupt` when it is unreadable or
    /// has an unsupported format, and store errors.
    pub async fn read_marker(&self) -> Result<DbMarker> {
        let bytes = self.client().get(layout::MARKER).await?;
        let marker: DbMarker = from_record_bytes(layout::MARKER, &bytes)?;
        if marker.format != MARKER_FORMAT {
            return Err(NormaError::corrupt(format!(
                "{}: unsupported format {}",
                layout::MARKER,
                marker.format
            )));
        }
        Ok(marker)
    }

    /// Reads `_head.json`. A missing or unreadable hint is `None`: the hint is
    /// never authoritative.
    ///
    /// # Errors
    ///
    /// Store errors only; an unreadable hint is `Ok(None)`.
    pub async fn read_head_hint(&self) -> Result<Option<Tx>> {
        match self.client().get_opt(layout::HEAD).await? {
            None => Ok(None),
            Some(b) => match from_record_bytes::<HeadHint>(layout::HEAD, &b) {
                Ok(h) => Ok(Some(h.tx)),
                Err(e) => {
                    warn!(error = %e, "ignoring unreadable head hint");
                    Ok(None)
                }
            },
        }
    }

    /// Rewrites `_head.json` to `tx` unless it already names a later commit.
    /// Best-effort by design: the hint may lag or briefly regress under
    /// races, and readers never trust it beyond a listing.
    ///
    /// # Errors
    ///
    /// Store errors from reading or writing the hint.
    pub async fn write_head_hint(&self, tx: Tx) -> Result<()> {
        if self.read_head_hint().await?.is_some_and(|h| h >= tx) {
            return Ok(());
        }
        let bytes = Bytes::from(to_record_bytes(&HeadHint { tx })?);
        self.client().put_overwrite(layout::HEAD, bytes).await
    }

    /// Finds the latest committed `tx` (spec 03 §3): start from the greater
    /// of `_head.json` and `last_known`, list manifest keys after it, take
    /// the greatest. `None` when the log is empty.
    ///
    /// # Errors
    ///
    /// Store errors from listing or probing the manifest log.
    pub async fn find_head_tx(&self, last_known: Option<Tx>) -> Result<Option<Tx>> {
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
                Err(e) if e.code() == ErrorCode::NotFound => {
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

    /// Reads manifest `tx` and its hash, shared. Checks that `tx` matches
    /// the key and that the manifest is individually valid (`format = 1`,
    /// segment order, ...). Missing is `not_found`; invalid is `corrupt`.
    ///
    /// # Errors
    ///
    /// `not_found` when manifest `tx` is missing, `corrupt` when it is invalid
    /// or names another `tx`, and store errors.
    pub async fn read_manifest_arc(&self, tx: Tx) -> Result<(Arc<Manifest>, Sha256)> {
        if let Some(hit) = self.cached_manifest(tx) {
            return Ok(hit);
        }
        let path = layout::manifest_path(tx);
        let bytes = self.client().get(&path).await?;
        let sha = Sha256::digest(&bytes);
        let m = Manifest::from_bytes(&bytes)
            .map_err(|e| NormaError::corrupt(format!("{path}: {}", e.message())))?;
        if m.tx != tx {
            return Err(NormaError::corrupt(format!(
                "{path} holds manifest for tx {}",
                m.tx
            )));
        }
        if !ACCEPTED_MANIFEST_FORMATS.contains(&m.format) {
            return Err(NormaError::corrupt(format!(
                "{path}: unsupported format {}",
                m.format
            )));
        }
        m.validate_self()?;
        let m = Arc::new(m);
        self.cache_manifest(Arc::clone(&m), sha, bytes.len());
        Ok((m, sha))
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

    /// Manifest `tx` and its hash when the shared manifest cache holds
    /// it, without reading the object store.
    #[must_use]
    pub fn cached_manifest(&self, tx: Tx) -> Option<(Arc<Manifest>, Sha256)> {
        let db = self.inner.db_id.get()?;
        self.inner.manifests.get(*db, tx)
    }

    fn cache_manifest(&self, m: Arc<Manifest>, sha: Sha256, json_len: usize) {
        let db_id = *self.inner.db_id.get_or_init(|| m.db_id);
        if db_id == m.db_id {
            let tx = m.tx;
            self.inner
                .manifests
                .insert(db_id, tx, m, sha, estimate_manifest_bytes(json_len));
        }
    }

    /// Reads the head manifest, verified.
    ///
    /// * With `last_known = (tx, sha)`: the head must not be behind `tx`;
    ///   if it is `tx`, its hash must be `sha`; otherwise the chain from `tx`
    ///   to the head is verified link by link, starting from `sha`.
    /// * Without: the head is checked against its predecessor (hash link,
    ///   monotonic time, fencing).
    ///
    /// An empty log is `not_found`. Any violation is `corrupt`.
    ///
    /// # Errors
    ///
    /// `not_found` for an empty log, `corrupt` for any chain or hash violation,
    /// and store errors.
    pub async fn read_head(&self, last_known: Option<(Tx, Sha256)>) -> Result<(Manifest, Sha256)> {
        let head = self
            .find_head_tx(last_known.map(|(t, _)| t))
            .await?
            .ok_or_else(|| NormaError::new(ErrorCode::NotFound, "the manifest log is empty"))?;
        match last_known {
            Some((lt, lsha)) => {
                if head < lt {
                    return Err(NormaError::corrupt(format!(
                        "head {head} is behind the last known commit {lt}"
                    )));
                }
                if head == lt {
                    let (m, h) = self.read_manifest(lt).await?;
                    if h != lsha {
                        return Err(NormaError::corrupt(format!(
                            "manifest {lt} changed: hash {h}, previously {lsha}"
                        )));
                    }
                    return Ok((m, h));
                }
                let chain = self.verify_chain(lt, head).await?;
                if chain.first().map(|(_, h)| *h) != Some(lsha) {
                    return Err(NormaError::corrupt(format!(
                        "manifest {lt} changed since it was last verified"
                    )));
                }
                self.read_manifest(head).await
            }
            None => {
                let (m, h) = self.read_manifest_arc(head).await?;
                if let Some(prev_tx) = head.get().checked_sub(1).and_then(Tx::new) {
                    let (p, ph) = self.read_manifest_arc(prev_tx).await?;
                    m.validate_successor(&p, ph)?;
                }
                Ok(((*m).clone(), h))
            }
        }
    }

    /// Verifies the chain `from_tx..=to_tx`: every manifest exists (no gaps)
    /// and each is a valid successor of the one before (hash link,
    /// `committed_at`, `writer.epoch`, ID marks). Returns `(tx, hash)` for
    /// each.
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
        let mut prev: Option<(Arc<Manifest>, Sha256)> = None;
        let mut stream = futures::stream::iter(from_tx.get()..=to_tx.get())
            .map(|t| async move {
                let tx = Tx::try_new(t)?;
                match self.read_manifest_arc(tx).await {
                    Err(e) if e.code() == ErrorCode::NotFound => Err(NormaError::corrupt(format!(
                        "manifest {tx} is missing: the log has a gap"
                    ))),
                    r => r,
                }
            })
            .buffered(CHAIN_READ_CONCURRENCY);
        while let Some(r) = stream.next().await {
            let (m, h) = r?;
            if let Some((p, ph)) = &prev {
                m.validate_successor(p, *ph)?;
            }
            out.push((m.tx, h));
            prev = Some((m, h));
        }
        Ok(out)
    }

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
    /// number (reload and retry). On success `_head.json` is updated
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
        if let Some(prev_tx) = manifest.tx.get().checked_sub(1).and_then(Tx::new) {
            let (prev, ph) = match self.read_manifest_arc(prev_tx).await {
                Err(e) if e.code() == ErrorCode::NotFound => {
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
        let bytes = manifest.to_canonical_bytes()?;
        let sha = Sha256::digest(&bytes);
        let json_len = bytes.len();
        let path = layout::manifest_path(manifest.tx);
        let bytes = Bytes::from(bytes);
        if !self.client().put_if_absent(&path, bytes.clone()).await?
            && self.client().get_opt(&path).await?.as_ref() != Some(&bytes)
        {
            return Ok(None);
        }
        self.cache_manifest(Arc::new(manifest.clone()), sha, json_len);
        if let Err(e) = self.write_head_hint(manifest.tx).await {
            warn!(tx = %manifest.tx, error = %e, "head hint update failed (commit is durable)");
        }
        Ok(Some(sha))
    }

    /// The greatest `tx` with `committed_at <= ts` (spec 01 §5.3), by binary
    /// search over `1..=head`; `None` if every commit is later than `ts` or
    /// the log is empty.
    ///
    /// # Errors
    ///
    /// The errors of [`DatabaseStore::read_manifest_arc`] for the probed
    /// manifests, and store errors.
    pub async fn resolve_tx_at_timestamp(&self, ts: TimestampUs) -> Result<Option<Tx>> {
        let Some(head) = self.find_head_tx(None).await? else {
            return Ok(None);
        };
        let at = |t: u64| async move {
            let (m, _) = self.read_manifest_arc(Tx::try_new(t)?).await?;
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

    /// Writes `packs/<pack_hash>.toml` (the pack's TOML text) if absent and
    /// returns its key. An existing file must hold the same pack.
    ///
    /// # Errors
    ///
    /// `corrupt` when the existing file holds a different or unreadable pack,
    /// and store errors.
    pub async fn write_pack_if_absent(&self, pack: &DomainPack) -> Result<String> {
        let path = layout::pack_path(&pack.hash());
        let bytes = Bytes::from(pack.toml().as_bytes().to_vec());
        if !self.client().put_if_absent(&path, bytes).await? {
            let existing = self.client().get(&path).await?;
            let text = std::str::from_utf8(&existing)
                .map_err(|e| NormaError::corrupt(format!("{path} is not UTF-8: {e}")))?;
            let h = normadb_pack::hash::pack_hash(text)
                .map_err(|e| NormaError::corrupt(format!("{path}: {}", e.message())))?;
            if h != pack.hash() {
                return Err(NormaError::corrupt(format!(
                    "{path} holds a pack with hash {h}"
                )));
            }
        }
        self.inner
            .packs
            .write()
            .insert(pack.hash(), Arc::new(pack.clone()));
        Ok(path)
    }

    /// Reads the pack a manifest names and verifies that its pack hash,
    /// `id`, `version` and key match `pack_ref`. A mismatch is `corrupt`.
    ///
    /// # Errors
    ///
    /// `corrupt` when the pack's path, hash, `id` or `version` do not match
    /// `pack_ref` or it does not parse, `not_found` when it is missing, and
    /// store errors.
    pub async fn read_pack(&self, pack_ref: &PackRef) -> Result<DomainPack> {
        let expected_path = layout::pack_path(&pack_ref.sha256);
        if pack_ref.path != expected_path {
            return Err(NormaError::corrupt(format!(
                "pack path {:?} does not match its hash (expected {expected_path:?})",
                pack_ref.path
            )));
        }
        let cached = self.inner.packs.read().get(&pack_ref.sha256).cloned();
        let pack = match cached {
            Some(p) => p,
            None => {
                let bytes = self.client().get(&pack_ref.path).await?;
                let text = std::str::from_utf8(&bytes).map_err(|e| {
                    NormaError::corrupt(format!("{} is not UTF-8: {e}", pack_ref.path))
                })?;
                let pack = DomainPack::parse(text).map_err(|e| {
                    NormaError::corrupt(format!("{}: {}", pack_ref.path, e.message()))
                })?;
                if pack.hash() != pack_ref.sha256 {
                    return Err(NormaError::corrupt(format!(
                        "{}: pack hash {} does not match the recorded {}",
                        pack_ref.path,
                        pack.hash(),
                        pack_ref.sha256
                    )));
                }
                let pack = Arc::new(pack);
                self.inner
                    .packs
                    .write()
                    .insert(pack_ref.sha256, Arc::clone(&pack));
                pack
            }
        };
        if pack.id() != pack_ref.id || pack.version() != pack_ref.version {
            return Err(NormaError::corrupt(format!(
                "{}: pack is {} {}, manifest names {} {}",
                pack_ref.path,
                pack.id(),
                pack.version(),
                pack_ref.id,
                pack_ref.version
            )));
        }
        Ok((*pack).clone())
    }

    /// Writes an immutable file with create-if-absent and returns its
    /// reference. Rewriting identical bytes is idempotent; different bytes
    /// under an existing key are `conflict`.
    ///
    /// # Errors
    ///
    /// `conflict` when the key already holds different bytes, and store errors.
    pub async fn put_immutable(&self, rel_path: &str, bytes: Bytes) -> Result<FileRef> {
        let file = FileRef::of_bytes(rel_path, &bytes);
        if !self.client().put_if_absent(rel_path, bytes).await? {
            let existing = self.client().get(rel_path).await?;
            if Sha256::digest(&existing) != file.sha256 {
                return Err(conflict(format!(
                    "{rel_path} already exists with different content"
                )));
            }
        }
        Ok(file)
    }

    /// Writes a large immutable segment file by multipart upload
    /// (spec 02 §2.1) and returns its reference. An existing object under
    /// the key is left untouched: identical bytes are idempotent, different
    /// bytes are `conflict`.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `rel_path` is not a segment file, `conflict`
    /// when the key already holds different bytes, and the errors of
    /// [`ObjectStoreClient::put_immutable_large`].
    pub async fn put_immutable_large(&self, rel_path: &str, bytes: Bytes) -> Result<FileRef> {
        let file = FileRef::of_bytes(rel_path, &bytes);
        if !self
            .client()
            .put_immutable_large(rel_path, bytes, file.size, file.sha256)
            .await?
        {
            let existing = self.client().get(rel_path).await?;
            if Sha256::digest(&existing) != file.sha256 {
                return Err(conflict(format!(
                    "{rel_path} already exists with different content"
                )));
            }
        }
        Ok(file)
    }

    /// Writes one immutable segment file: by multipart upload when it is
    /// larger than the client's
    /// [`MultipartConfig::threshold`](crate::MultipartConfig::threshold)
    /// ([`DatabaseStore::put_immutable_large`]), else with create-if-absent
    /// ([`DatabaseStore::put_immutable`]).
    ///
    /// # Errors
    ///
    /// The errors of the chosen write.
    pub async fn put_segment_file(&self, rel_path: &str, bytes: Bytes) -> Result<FileRef> {
        let size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        if self.client().multipart_config().uses_multipart(size) {
            self.put_immutable_large(rel_path, bytes).await
        } else {
            self.put_immutable(rel_path, bytes).await
        }
    }

    /// Writes one immutable segment file from a local file whose size and
    /// SHA-256 are `size` and `sha256`: above the client's
    /// [`MultipartConfig::threshold`](crate::MultipartConfig::threshold) by
    /// multipart upload with each part read from `file` when it is sent
    /// ([`ObjectStoreClient::put_immutable_large_file`]), so the file is
    /// never held in memory; else read whole and written with
    /// create-if-absent ([`DatabaseStore::put_immutable`]). An existing
    /// object under the key is left untouched: identical bytes are
    /// idempotent, different bytes are `conflict`.
    ///
    /// # Errors
    ///
    /// `corrupt` when `file` does not have `size` bytes and SHA-256
    /// `sha256`, `conflict` when the key already holds different bytes,
    /// `unavailable` when `file` cannot be read, and the errors of the
    /// chosen write.
    pub async fn put_segment_file_from_file(
        &self,
        rel_path: &str,
        file: Arc<std::fs::File>,
        size: u64,
        sha256: Sha256,
    ) -> Result<FileRef> {
        if !self.client().multipart_config().uses_multipart(size) {
            let bytes = read_local_file(file).await?;
            verify_bytes(rel_path, &bytes, size, sha256)?;
            return self.put_immutable(rel_path, bytes).await;
        }
        if !self
            .client()
            .put_immutable_large_file(rel_path, file, size, sha256)
            .await?
        {
            let (existing_size, existing_sha) = self.client().digest_object(rel_path).await?;
            if existing_size != size || existing_sha != sha256 {
                return Err(conflict(format!(
                    "{rel_path} already exists with different content"
                )));
            }
        }
        Ok(FileRef::new(rel_path, size, sha256))
    }

    /// Reads a whole manifest-named file, verified and cached.
    ///
    /// # Errors
    ///
    /// `corrupt` when the bytes fail verification against `file`, and store
    /// errors.
    pub async fn read_file(&self, file: &FileRef) -> Result<Bytes> {
        self.cache().read_file(self.client(), file).await
    }

    /// Reads `range` of a manifest-named file, verified and cached.
    ///
    /// # Errors
    ///
    /// `corrupt` when the bytes fail `verification`, `invalid_request` for a
    /// range outside the file, and store errors.
    pub async fn read_range(
        &self,
        file: &FileRef,
        range: Range<u64>,
        verification: &Verification,
    ) -> Result<Bytes> {
        self.cache()
            .read_range(self.client(), file, range, verification)
            .await
    }

    /// Reads `range` of a manifest-named file, verified against its
    /// SHA-256; on the first touch of a large file within the fill budget,
    /// every verified block is admitted to the ring
    /// ([`TwoTierCache::read_range_filling`]).
    ///
    /// # Errors
    ///
    /// `corrupt` when the bytes fail verification, `invalid_request` for a
    /// range outside the file, and store errors.
    pub async fn read_range_filling(&self, file: &FileRef, range: Range<u64>) -> Result<Bytes> {
        self.cache()
            .read_range_filling(self.client(), file, range)
            .await
    }

    /// A synchronous verified reader for `normadb-canonical`.
    pub fn reader(&self, file: FileRef) -> CachedByteRangeReader {
        CachedByteRangeReader::new(Arc::clone(self.cache()), self.client().clone(), file)
    }

    /// Loads `files` into the pinned tier on behalf of the manifest with
    /// hash `holder` (spec 07 §6.3: warm, then switch).
    ///
    /// # Errors
    ///
    /// The first read or verification error among `files`.
    pub async fn pin_files(
        &self,
        holder: Sha256,
        files: impl IntoIterator<Item = FileRef>,
    ) -> Result<usize> {
        warm_pinned(
            self.cache(),
            self.client(),
            holder,
            files,
            PIN_WARM_CONCURRENCY,
        )
        .await
    }

    /// Releases the pinned entries held for the manifest `holder`.
    pub fn release_manifest(&self, holder: Sha256) -> usize {
        self.cache().unpin_manifest_set(holder)
    }

    /// Writes `views/<tx>.json` (canonical JSON) with create-if-absent.
    ///
    /// Identical content already present is accepted. Different content is
    /// `conflict`: views are immutable, so a committer should write the view
    /// only for the number it is about to commit, and a view left behind by
    /// a writer that lost the race is detected by [`DatabaseStore::read_view_verified`].
    ///
    /// # Errors
    ///
    /// `conflict` when a different view is already stored for that `tx`, and
    /// store errors.
    pub async fn write_view(&self, view: &ViewDocument) -> Result<()> {
        let bytes = Bytes::from(to_record_bytes(view)?);
        self.put_immutable(&layout::view_path(view.tx), bytes)
            .await
            .map(|_| ())
    }

    /// Reads `views/<tx>.json`.
    ///
    /// # Errors
    ///
    /// `not_found` when the view is missing, `corrupt` when it is unreadable or
    /// names another `tx`, and store errors.
    pub async fn read_view(&self, tx: Tx) -> Result<ViewDocument> {
        let path = layout::view_path(tx);
        let bytes = self.client().get(&path).await?;
        let v: ViewDocument = from_record_bytes(&path, &bytes)?;
        if v.tx != tx {
            return Err(NormaError::corrupt(format!(
                "{path} holds the view of tx {}",
                v.tx
            )));
        }
        Ok(v)
    }

    /// Reads `views/<tx>.json` and checks it against committed manifest `tx`.
    ///
    /// # Errors
    ///
    /// The errors of [`DatabaseStore::read_view`] and
    /// [`DatabaseStore::read_manifest_arc`]; `corrupt` when the view does not
    /// match the manifest.
    pub async fn read_view_verified(&self, tx: Tx) -> Result<ViewDocument> {
        let v = self.read_view(tx).await?;
        let (m, h) = self.read_manifest_arc(tx).await?;
        if v != ViewDocument::from_manifest(&m, h) {
            return Err(NormaError::corrupt(format!(
                "view {tx} does not match manifest {tx}"
            )));
        }
        Ok(v)
    }

    /// Writes (overwrites) `leases/<reader_id>.json` and returns the stored
    /// object's metadata; its `last_modified` is the store's clock, usable as
    /// "now" when judging other leases (spec 07 §3.1).
    ///
    /// # Errors
    ///
    /// `invalid_request` for an invalid reader ID, and store errors.
    pub async fn write_lease(&self, lease: &ReaderLease) -> Result<ObjectMeta> {
        let path = layout::lease_path(&lease.reader_id)?;
        self.client()
            .put_overwrite(&path, Bytes::from(to_record_bytes(lease)?))
            .await?;
        self.client().head(&path).await
    }

    /// Reads one lease, or `None`.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an invalid reader ID, `corrupt` for an unreadable
    /// lease, and store errors.
    pub async fn read_lease(&self, reader_id: &str) -> Result<Option<StoredLease>> {
        let path = layout::lease_path(reader_id)?;
        let meta = match self.client().head(&path).await {
            Ok(m) => m,
            Err(e) if e.code() == ErrorCode::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        let Some(bytes) = self.client().get_opt(&path).await? else {
            return Ok(None);
        };
        let lease: ReaderLease = from_record_bytes(&path, &bytes)?;
        Ok(Some(StoredLease {
            lease,
            last_modified: meta.last_modified,
        }))
    }

    /// Every lease, with its store last-modified time, sorted by key. An
    /// unreadable lease is `corrupt` (GC must not guess a floor).
    ///
    /// # Errors
    ///
    /// `corrupt` when any lease is unreadable, and store errors.
    pub async fn list_leases(&self) -> Result<Vec<StoredLease>> {
        let metas = self.client().list_prefix(layout::LEASES).await?;
        let leases: Vec<Option<StoredLease>> = futures::stream::iter(
            metas
                .into_iter()
                .filter(|m| layout::json_stem(layout::LEASES, &m.path).is_some()),
        )
        .map(|m| async move {
            let Some(bytes) = self.client().get_opt(&m.path).await? else {
                return Ok(None);
            };
            Ok::<_, NormaError>(Some(StoredLease {
                lease: from_record_bytes(&m.path, &bytes)?,
                last_modified: m.last_modified,
            }))
        })
        .buffered(RECORD_IO_CONCURRENCY)
        .try_collect()
        .await?;
        Ok(leases.into_iter().flatten().collect())
    }

    /// Deletes a lease.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an invalid reader ID, and store errors.
    pub async fn delete_lease(&self, reader_id: &str) -> Result<()> {
        self.client().delete(&layout::lease_path(reader_id)?).await
    }

    /// Creates `pins/<pin_id>.json` with create-if-absent. Returns `false`
    /// when a pin with that ID already exists. The pinned commit must exist.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an invalid pin ID or an uncommitted `tx`, and
    /// store errors.
    pub async fn create_pin(&self, pin: &CommitPin) -> Result<bool> {
        let path = layout::pin_path(&pin.pin_id)?;
        let head = self.find_head_tx(None).await?;
        if head.is_none_or(|h| pin.tx > h) {
            return Err(NormaError::invalid_request(format!(
                "cannot pin tx {}: not committed",
                pin.tx
            )));
        }
        self.client()
            .put_if_absent(&path, Bytes::from(to_record_bytes(pin)?))
            .await
    }

    /// Reads one pin, or `None`.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an invalid pin ID, `corrupt` for an unreadable
    /// pin, and store errors.
    pub async fn read_pin(&self, pin_id: &str) -> Result<Option<CommitPin>> {
        let path = layout::pin_path(pin_id)?;
        match self.client().get_opt(&path).await? {
            None => Ok(None),
            Some(b) => from_record_bytes(&path, &b).map(Some),
        }
    }

    /// Every pin, sorted by ID.
    ///
    /// # Errors
    ///
    /// `corrupt` when any pin is unreadable, and store errors.
    pub async fn list_pins(&self) -> Result<Vec<CommitPin>> {
        let metas = self.client().list_prefix(layout::PINS).await?;
        let pins: Vec<Option<CommitPin>> = futures::stream::iter(
            metas
                .into_iter()
                .filter(|m| layout::json_stem(layout::PINS, &m.path).is_some()),
        )
        .map(|m| async move {
            match self.client().get_opt(&m.path).await? {
                Some(b) => from_record_bytes(&m.path, &b).map(Some),
                None => Ok(None),
            }
        })
        .buffered(RECORD_IO_CONCURRENCY)
        .try_collect()
        .await?;
        Ok(pins.into_iter().flatten().collect())
    }

    /// Deletes a pin.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an invalid pin ID, and store errors.
    pub async fn delete_pin(&self, pin_id: &str) -> Result<()> {
        self.client().delete(&layout::pin_path(pin_id)?).await
    }

    /// Writes `gc/<tx>.json` with create-if-absent; `false` if a plan for
    /// that head already exists (collection is idempotent).
    ///
    /// # Errors
    ///
    /// Serialization and store errors.
    pub async fn write_gc_plan(&self, plan: &GcPlan) -> Result<bool> {
        self.client()
            .put_if_absent(
                &layout::gc_plan_path(plan.tx),
                Bytes::from(to_record_bytes(plan)?),
            )
            .await
    }

    /// Reads a GC plan, or `None`.
    ///
    /// # Errors
    ///
    /// `corrupt` for an unreadable plan, and store errors.
    pub async fn read_gc_plan(&self, tx: Tx) -> Result<Option<GcPlan>> {
        let path = layout::gc_plan_path(tx);
        match self.client().get_opt(&path).await? {
            None => Ok(None),
            Some(b) => from_record_bytes(&path, &b).map(Some),
        }
    }

    /// The heads of every GC plan, with each plan object's metadata, sorted.
    ///
    /// # Errors
    ///
    /// Store errors from the listing.
    pub async fn list_gc_plans(&self) -> Result<Vec<(Tx, ObjectMeta)>> {
        let metas = self.client().list_prefix(layout::GC).await?;
        Ok(metas
            .into_iter()
            .filter_map(|m| layout::parse_gc_plan_tx(&m.path).map(|t| (t, m)))
            .collect())
    }

    /// Deletes a GC plan.
    ///
    /// # Errors
    ///
    /// Store errors.
    pub async fn delete_gc_plan(&self, tx: Tx) -> Result<()> {
        self.client().delete(&layout::gc_plan_path(tx)).await
    }

    /// Writes `staging/<batch_id>/<rel>` with create-if-absent; `false` if
    /// it already exists.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an invalid relative path, and store errors.
    pub async fn put_staging_file(&self, batch: &BatchId, rel: &str, bytes: Bytes) -> Result<bool> {
        self.client()
            .put_if_absent(&layout::staging_path(batch, rel)?, bytes)
            .await
    }

    /// Reads `staging/<batch_id>/<rel>`.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an invalid relative path, `not_found` when the
    /// file is missing, and store errors.
    pub async fn get_staging_file(&self, batch: &BatchId, rel: &str) -> Result<Bytes> {
        self.client().get(&layout::staging_path(batch, rel)?).await
    }

    /// Every object of a staged batch, sorted.
    ///
    /// # Errors
    ///
    /// Store errors from the listing.
    pub async fn list_staging(&self, batch: &BatchId) -> Result<Vec<ObjectMeta>> {
        self.client().list_prefix(&layout::staging_dir(batch)).await
    }

    /// Every staged batch ID, sorted.
    ///
    /// # Errors
    ///
    /// Store errors from the listing.
    pub async fn list_staging_batches(&self) -> Result<Vec<BatchId>> {
        let metas = self.client().list_prefix(layout::STAGING).await?;
        let mut ids: Vec<BatchId> = metas
            .iter()
            .filter_map(|m| m.path.split('/').nth(1))
            .filter_map(|s| BatchId::parse(s).ok())
            .collect();
        ids.dedup();
        Ok(ids)
    }

    /// Deletes every object of a staged batch; returns how many.
    ///
    /// # Errors
    ///
    /// Store errors from listing or deleting the batch's objects.
    pub async fn delete_staging(&self, batch: &BatchId) -> Result<usize> {
        let metas = self.list_staging(batch).await?;
        let n = metas.len();
        futures::stream::iter(metas)
            .map(|m| async move { self.client().delete(&m.path).await })
            .buffer_unordered(RECORD_IO_CONCURRENCY)
            .try_collect::<Vec<()>>()
            .await?;
        Ok(n)
    }
    /// Writes a write-ahead log file (`wal/<id>.parquet` or
    /// `wal/<id>.patch.nrmx`) with a single create-if-absent PUT, never by
    /// multipart upload. Rewriting identical bytes is idempotent.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `rel_path` is not a `wal/` key, `conflict`
    /// when the key already holds different bytes, and store errors.
    pub async fn put_wal_file(&self, rel_path: &str, bytes: Bytes) -> Result<FileRef> {
        if layout::parse_wal_path(rel_path).is_none() {
            return Err(NormaError::invalid_request(format!(
                "{rel_path} is not a write-ahead log key"
            )));
        }
        self.put_immutable(rel_path, bytes).await
    }

    /// Reads `drafts/<draft_id>.json`; `None` when absent.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an invalid draft ID, `corrupt` for an
    /// unreadable record, and store errors.
    pub async fn read_draft(&self, draft_id: &str) -> Result<Option<DraftRecord>> {
        let path = layout::draft_path(draft_id)?;
        match self.client().get_opt(&path).await? {
            None => Ok(None),
            Some(b) => {
                let d: DraftRecord = from_record_bytes(&path, &b)?;
                d.check(draft_id)?;
                Ok(Some(d))
            }
        }
    }

    /// Writes `drafts/<draft_id>.json` unconditionally. Drafts are the only
    /// mutable content of the layout and never enter a manifest.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an invalid record, and store errors.
    pub async fn put_draft(&self, draft: &DraftRecord) -> Result<()> {
        draft.check(&draft.draft_id)?;
        let path = layout::draft_path(&draft.draft_id)?;
        self.client()
            .put_overwrite(&path, Bytes::from(to_record_bytes(draft)?))
            .await
    }

    /// Writes `draft` only when the stored draft's revision is
    /// `expect_rev` (`None`: only when no draft exists yet). The check
    /// reads the stored record first; a racing writer that slips between
    /// the read and the write is caught by the next revision check.
    ///
    /// # Errors
    ///
    /// `conflict` when the stored revision differs, and the errors of
    /// [`DatabaseStore::put_draft`].
    pub async fn put_draft_if_rev(
        &self,
        draft: &DraftRecord,
        expect_rev: Option<u64>,
    ) -> Result<()> {
        let current = self.read_draft(&draft.draft_id).await?.map(|d| d.draft_rev);
        if current != expect_rev {
            return Err(conflict(format!(
                "draft {} is at revision {}, expected {}",
                draft.draft_id,
                current.map_or_else(|| "none".to_owned(), |r| r.to_string()),
                expect_rev.map_or_else(|| "none".to_owned(), |r| r.to_string())
            )));
        }
        if expect_rev.is_none() {
            let path = layout::draft_path(&draft.draft_id)?;
            draft.check(&draft.draft_id)?;
            if !self
                .client()
                .put_if_absent(&path, Bytes::from(to_record_bytes(draft)?))
                .await?
            {
                return Err(conflict(format!("draft {} already exists", draft.draft_id)));
            }
            return Ok(());
        }
        self.put_draft(draft).await
    }

    /// Deletes a draft. Deleting a missing draft succeeds.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an invalid draft ID, and store errors.
    pub async fn delete_draft(&self, draft_id: &str) -> Result<()> {
        self.client().delete(&layout::draft_path(draft_id)?).await
    }

    /// Every draft key with its listing metadata, sorted by draft ID.
    ///
    /// # Errors
    ///
    /// Store errors from the listing.
    pub async fn list_drafts(&self) -> Result<Vec<(String, ObjectMeta)>> {
        let metas = self.client().list_prefix(layout::DRAFTS).await?;
        Ok(metas
            .into_iter()
            .filter_map(|m| layout::parse_draft_path(&m.path).map(|id| (id.to_owned(), m.clone())))
            .collect())
    }

    /// Reads the deletion tombstone `_deleting.json`; `None` when absent.
    ///
    /// # Errors
    ///
    /// `corrupt` for an unreadable record, and store errors.
    pub async fn read_deleting_marker(&self) -> Result<Option<DeletingMarker>> {
        match self.client().get_opt(layout::DELETING).await? {
            None => Ok(None),
            Some(b) => from_record_bytes(layout::DELETING, &b).map(Some),
        }
    }

    /// Writes the deletion tombstone `_deleting.json`; returns `false` when
    /// one already exists (the deletion is resumed, not restarted).
    ///
    /// # Errors
    ///
    /// Store errors.
    pub async fn write_deleting_marker(&self, marker: &DeletingMarker) -> Result<bool> {
        self.client()
            .put_if_absent(layout::DELETING, Bytes::from(to_record_bytes(marker)?))
            .await
    }

    /// Deletes every object under `rel_prefix` (empty: the whole database)
    /// and returns how many. Idempotent: a missing object is not an error.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a bad prefix, and store errors.
    pub async fn delete_prefix_all(&self, rel_prefix: &str) -> Result<usize> {
        let metas = self.client().list_prefix(rel_prefix).await?;
        let n = metas.len();
        futures::stream::iter(metas)
            .map(|m| async move { self.client().delete(&m.path).await })
            .buffer_unordered(RECORD_IO_CONCURRENCY)
            .try_collect::<Vec<()>>()
            .await?;
        Ok(n)
    }
}
