//! The object-store client: constructors, key normalization, and direct
//! object operations.

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use normadb_types::{DbId, ErrorCode, NormaError, Result, Sha256, TimestampUs};
use object_store::memory::InMemory;
use object_store::multipart::MultipartStore;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};
use sha2::Digest as _;

use crate::is_missing_object;
use crate::layout;
use crate::local::{split_staged, Durability, LocalDurable, LocalWriteProbe, Publish, Source};
use crate::multipart::MultipartConfig;

use super::config::parse_prefix;
use super::permit::{bounded, WritePermit};
use super::retry::map_err;
use super::verify::{task_err, verify_bytes};

/// Metadata of one stored object, with its key relative to the database root.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectMeta {
    /// Key relative to the database root, for example
    /// `manifests/00000000000000000001.json`.
    pub path: String,
    /// Size in bytes.
    pub size: u64,
    /// The store's last-modified time. Lease expiry is judged against this,
    /// never against a local clock (spec 07 §3.1).
    pub last_modified: TimestampUs,
    /// The store's entity tag, when it reports one.
    pub e_tag: Option<String>,
    /// The object version the store reports, when it keeps versions (S3
    /// with bucket versioning answers `x-amz-version-id`). Listings never
    /// carry it; `head` does.
    pub version: Option<String>,
}

/// An object-store backend rooted at one database prefix.
///
/// Cheap to clone: the backend is shared behind an `Arc`.
#[derive(Clone)]
pub struct ObjectStoreClient {
    pub(super) store: Arc<dyn ObjectStore>,
    pub(super) multipart: Option<Arc<dyn MultipartStore>>,
    pub(super) multipart_config: MultipartConfig,
    pub(super) prefix: Path,
    pub(super) description: String,
    pub(super) local: Option<Arc<LocalDurable>>,
    pub(super) permit: Option<Arc<WritePermit>>,
    pub(super) database: Arc<OnceLock<DbId>>,
}

impl std::fmt::Debug for ObjectStoreClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectStoreClient")
            .field("store", &self.store)
            .field("tracked_multipart", &self.multipart.is_some())
            .field("multipart_config", &self.multipart_config)
            .field("prefix", &self.prefix)
            .field("description", &self.description)
            .field("local", &self.local)
            .field("fenced", &self.permit.is_some())
            .finish()
    }
}

impl ObjectStoreClient {
    /// Wraps an existing backend with a root prefix (may be empty).
    ///
    /// Large segment files are uploaded through the backend's
    /// [`ObjectStore::put_multipart_opts`] without a journal; use
    /// [`ObjectStoreClient::new_with_multipart`] for a backend whose orphaned
    /// uploads garbage collection must be able to abort.
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, prefix: Path) -> Self {
        let description = format!("{store}/{prefix}");
        Self {
            store,
            multipart: None,
            multipart_config: MultipartConfig::default(),
            prefix,
            description,
            local: None,
            permit: None,
            database: Arc::new(OnceLock::new()),
        }
    }

    /// Wraps a backend together with its low-level multipart API (the same
    /// store, seen as a [`MultipartStore`]). Large segment-file uploads are
    /// then journaled under `multipart/` and can be listed and aborted.
    #[must_use]
    pub fn new_with_multipart(
        store: Arc<dyn ObjectStore>,
        multipart: Arc<dyn MultipartStore>,
        prefix: Path,
    ) -> Self {
        Self {
            multipart: Some(multipart),
            ..Self::new(store, prefix)
        }
    }

    /// The same client with another multipart configuration.
    #[must_use]
    pub fn with_multipart_config(mut self, config: MultipartConfig) -> Self {
        self.multipart_config = config;
        self
    }

    /// The multipart configuration.
    #[must_use]
    pub fn multipart_config(&self) -> MultipartConfig {
        self.multipart_config
    }

    /// Whether large segment-file uploads are journaled and abortable.
    #[must_use]
    pub fn tracks_multipart_uploads(&self) -> bool {
        self.multipart.is_some()
    }

    /// A fresh in-memory store under `prefix`. For tests and ephemeral use.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `prefix` is not a valid object-store path.
    pub fn in_memory(prefix: &str) -> Result<Self> {
        let memory = Arc::new(InMemory::new());
        let store: Arc<dyn ObjectStore> = Arc::clone(&memory) as Arc<dyn ObjectStore>;
        let multipart: Arc<dyn MultipartStore> = memory;
        Ok(Self::new_with_multipart(
            store,
            multipart,
            parse_prefix(prefix)?,
        ))
    }

    /// A local directory, created if absent. Every durable write is durable
    /// before it returns: a full write to a temporary name, `fsync`, then
    /// `link()` for create-if-absent or `rename()` for an overwrite, and an
    /// `fsync` of the parent directory (spec 02 §2). Segment, patch and WAL
    /// files defer their directory sync to the next manifest or other write;
    /// hints and derived records use the best-effort methods and are not
    /// fsynced.
    ///
    /// # Errors
    ///
    /// `unavailable` when the directory cannot be created, synced or opened.
    pub fn local_fs(root_dir: impl AsRef<std::path::Path>) -> Result<Self> {
        Self::open_local(root_dir.as_ref(), None)
    }

    #[doc(hidden)]
    pub fn local_fs_with_probe(
        root_dir: impl AsRef<std::path::Path>,
        probe: Arc<dyn LocalWriteProbe>,
    ) -> Result<Self> {
        Self::open_local(root_dir.as_ref(), Some(probe))
    }

    fn open_local(
        root_dir: &std::path::Path,
        probe: Option<Arc<dyn LocalWriteProbe>>,
    ) -> Result<Self> {
        let local = LocalDurable::open(root_dir, probe)?;
        let fs = local.file_system();
        Ok(Self {
            local: Some(Arc::new(local)),
            ..Self::new(fs, Path::default())
        })
    }

    /// This client without its write permit. Only a deletion's own writes
    /// use it: they must land while every permit is refused.
    #[must_use]
    pub fn unfenced(&self) -> Self {
        Self {
            permit: None,
            ..self.clone()
        }
    }

    pub(super) fn with_permit(self, permit: Arc<WritePermit>) -> Self {
        Self {
            permit: Some(permit),
            database: Arc::new(OnceLock::new()),
            ..self
        }
    }

    /// Binds this client's writes to database `db_id` unless they are
    /// bound already: a fenced client then writes only while its permit is
    /// proven for that database, so a store opened on one database never
    /// writes into another created later at the same location.
    pub(crate) fn bind_database(&self, db_id: DbId) {
        self.database.get_or_init(|| db_id);
    }

    /// The write permit fencing this client's writes, when it is fenced.
    #[must_use]
    pub fn write_permit(&self) -> Option<&Arc<WritePermit>> {
        self.permit.as_ref()
    }

    /// The deadline of a write issued now: `None` when the client is not
    /// fenced.
    ///
    /// # Errors
    ///
    /// The permit's refusal when it is revoked or cannot be renewed.
    pub(super) async fn issue(&self) -> Result<Option<std::time::Instant>> {
        match &self.permit {
            None => Ok(None),
            Some(permit) => {
                let (deadline, proven) = permit.issue().await?;
                if *self.database.get_or_init(|| proven) != proven {
                    return Err(permit.refused_for_another_database());
                }
                Ok(Some(deadline))
            }
        }
    }

    /// Runs `op`, a mutating store call not yet polled, once it may be
    /// issued, and abandons it at its deadline.
    ///
    /// # Errors
    ///
    /// The permit's refusal, or `unavailable` for an abandoned call.
    pub(super) async fn fenced<T>(
        &self,
        what: &str,
        op: impl std::future::Future<Output = T>,
    ) -> Result<T> {
        let deadline = self.issue().await?;
        bounded(deadline, what, op).await
    }

    pub(super) async fn write_local(
        &self,
        local: &Arc<LocalDurable>,
        rel_path: &str,
        source: Source,
        publish: Publish,
        durability: Durability,
    ) -> Result<bool> {
        let dest = local.file_of(&self.full_path(rel_path)?)?;
        let durability = match durability {
            Durability::Now if defers_dir_sync(rel_path) => Durability::Deferred,
            other => other,
        };
        let deadline = self.issue().await?;
        let local = Arc::clone(local);
        tokio::task::spawn_blocking(move || {
            local.write(&dest, &source, publish, durability, deadline)
        })
        .await
        .map_err(|e| task_err("local durable write task failed", &e))?
    }

    /// The underlying backend. Writes made directly through it bypass the
    /// durable local write path of [`ObjectStoreClient::local_fs`].
    #[must_use]
    pub fn inner(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    /// The database root prefix inside the backend.
    #[must_use]
    pub fn prefix(&self) -> &Path {
        &self.prefix
    }

    /// The full backend key of a root-relative key.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an empty, absolute or trailing-slash key, or one
    /// with `.`, `..` or empty segments.
    pub fn full_path(&self, rel_path: &str) -> Result<Path> {
        if rel_path.is_empty() || rel_path.starts_with('/') || rel_path.ends_with('/') {
            return Err(NormaError::invalid_request(format!(
                "bad object key {rel_path:?}"
            )));
        }
        let full = if self.prefix.as_ref().is_empty() {
            rel_path.to_owned()
        } else {
            format!("{}/{rel_path}", self.prefix)
        };
        let path = Path::parse(&full).map_err(|e| {
            NormaError::invalid_request(format!("bad object key {rel_path:?}: {e}"))
        })?;
        let could_escape_db_root = rel_path
            .split('/')
            .any(|p| p.is_empty() || p == "." || p == "..");
        if could_escape_db_root {
            return Err(NormaError::invalid_request(format!(
                "bad object key {rel_path:?}"
            )));
        }
        Ok(path)
    }

    fn rel_of(&self, location: &Path) -> String {
        let full = location.as_ref();
        let prefix = self.prefix.as_ref();
        if prefix.is_empty() {
            return full.to_owned();
        }
        full.strip_prefix(prefix)
            .map(|s| s.trim_start_matches('/'))
            .unwrap_or(full)
            .to_owned()
    }

    fn meta_of(&self, m: object_store::ObjectMeta) -> ObjectMeta {
        ObjectMeta {
            path: self.rel_of(&m.location),
            size: m.size,
            last_modified: TimestampUs(m.last_modified.timestamp_micros()),
            e_tag: m.e_tag,
            version: m.version,
        }
    }

    /// Reads a whole object. A missing object is `not_found`.
    ///
    /// # Errors
    ///
    /// `not_found` when the object is missing, `invalid_request` for a bad key,
    /// and `unavailable` for backend failures.
    pub async fn get(&self, rel_path: &str) -> Result<Bytes> {
        let path = self.full_path(rel_path)?;
        let r = self
            .store
            .get(&path)
            .await
            .map_err(|e| map_err(e, rel_path))?;
        r.bytes().await.map_err(|e| map_err(e, rel_path))
    }

    /// Reads a whole object, or `None` when it does not exist.
    ///
    /// # Errors
    ///
    /// As [`ObjectStoreClient::get`], except that a missing object is
    /// `Ok(None)`.
    pub async fn get_opt(&self, rel_path: &str) -> Result<Option<Bytes>> {
        match self.get(rel_path).await {
            Ok(b) => Ok(Some(b)),
            Err(e) if is_missing_object(&e) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Streams a whole object chunk by chunk.
    ///
    /// # Errors
    ///
    /// As [`ObjectStoreClient::get`]; the stream yields the same errors per
    /// chunk.
    pub async fn get_stream(
        &self,
        rel_path: &str,
    ) -> Result<futures::stream::BoxStream<'static, Result<Bytes>>> {
        let path = self.full_path(rel_path)?;
        let r = self
            .store
            .get(&path)
            .await
            .map_err(|e| map_err(e, rel_path))?;
        let rel = rel_path.to_owned();
        Ok(Box::pin(r.into_stream().map_err(move |e| map_err(e, &rel))))
    }

    /// Reads the bytes in `range` of an object.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a reversed range or a bad key, `corrupt` when the
    /// backend returns the wrong number of bytes, and the errors of
    /// [`ObjectStoreClient::get`].
    pub async fn get_range(&self, rel_path: &str, range: Range<u64>) -> Result<Bytes> {
        if range.start > range.end {
            return Err(NormaError::invalid_request(format!(
                "bad byte range {range:?} for {rel_path}"
            )));
        }
        if range.start == range.end {
            return Ok(Bytes::new());
        }
        let path = self.full_path(rel_path)?;
        let want = range.end - range.start;
        let b = self
            .store
            .get_range(&path, range.clone())
            .await
            .map_err(|e| map_err(e, rel_path))?;
        if u64::try_from(b.len()).ok() != Some(want) {
            return Err(NormaError::corrupt(format!(
                "{rel_path}: range {range:?} returned {} bytes",
                b.len()
            )));
        }
        Ok(b)
    }

    /// The size and last-modified time of an object.
    ///
    /// # Errors
    ///
    /// `not_found` when the object is missing, `invalid_request` for a bad key,
    /// and `unavailable` for backend failures.
    pub async fn head(&self, rel_path: &str) -> Result<ObjectMeta> {
        let path = self.full_path(rel_path)?;
        let m = self
            .store
            .head(&path)
            .await
            .map_err(|e| map_err(e, rel_path))?;
        Ok(self.meta_of(m))
    }

    /// Atomically creates an object if no object has this key.
    ///
    /// Returns `Ok(true)` when this call created it and `Ok(false)` when an
    /// object already existed (it is left untouched).
    ///
    /// # Errors
    ///
    /// `unavailable` when the backend lacks create-if-absent or fails, and
    /// `invalid_request` for a bad key.
    /// On a fenced client, also `not_found` (rule `write_permit`) once the
    /// permit is revoked, and `unavailable` when it cannot be renewed or the
    /// call outlives its write bound.
    pub async fn put_if_absent(&self, rel_path: &str, bytes: Bytes) -> Result<bool> {
        self.put_if_absent_with(rel_path, bytes, Durability::Now)
            .await
    }

    /// Like [`ObjectStoreClient::put_if_absent`] for a hint or derived
    /// object whose absence or damage on a local filesystem is tolerated by
    /// its readers. A local write skips file and directory fsyncs.
    ///
    /// # Errors
    ///
    /// As [`ObjectStoreClient::put_if_absent`].
    pub async fn put_if_absent_best_effort(&self, rel_path: &str, bytes: Bytes) -> Result<bool> {
        self.put_if_absent_with(rel_path, bytes, Durability::BestEffort)
            .await
    }

    async fn put_if_absent_with(
        &self,
        rel_path: &str,
        bytes: Bytes,
        durability: Durability,
    ) -> Result<bool> {
        if let Some(local) = &self.local {
            return self
                .write_local(
                    local,
                    rel_path,
                    Source::Bytes(bytes),
                    Publish::CreateIfAbsent,
                    durability,
                )
                .await;
        }
        let path = self.full_path(rel_path)?;
        let opts = PutOptions {
            mode: PutMode::Create,
            ..PutOptions::default()
        };
        let put = self
            .store
            .put_opts(&path, PutPayload::from_bytes(bytes), opts);
        match self.fenced(rel_path, put).await? {
            Ok(_) => Ok(true),
            Err(object_store::Error::AlreadyExists { .. })
            | Err(object_store::Error::Precondition { .. }) => Ok(false),
            Err(e @ object_store::Error::NotImplemented { .. })
            | Err(e @ object_store::Error::NotSupported { .. }) => Err(NormaError::new(
                ErrorCode::Unavailable,
                format!(
                    "{}: object store does not support create-if-absent, which NormaDB \
                     requires (spec 02 §2): {e}",
                    self.description
                ),
            )),
            Err(e) => Err(map_err(e, rel_path)),
        }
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

    /// Unconditionally writes an object.
    ///
    /// Only for the mutable keys of the layout: `_head.json` and
    /// `leases/<reader_id>.json`. Every other file is immutable and is
    /// written with [`ObjectStoreClient::put_if_absent`].
    ///
    /// # Errors
    ///
    /// `invalid_request` for a bad key, and `unavailable` for backend failures.
    /// On a fenced client, also `not_found` (rule `write_permit`) once the
    /// permit is revoked, and `unavailable` when it cannot be renewed or the
    /// call outlives its write bound.
    pub async fn put_overwrite(&self, rel_path: &str, bytes: Bytes) -> Result<()> {
        self.put_overwrite_with(rel_path, bytes, Durability::Now)
            .await
    }

    /// Like [`ObjectStoreClient::put_overwrite`] for a hint or derived
    /// object whose absence or damage on a local filesystem is tolerated by
    /// its readers. A local write skips file and directory fsyncs.
    ///
    /// # Errors
    ///
    /// As [`ObjectStoreClient::put_overwrite`].
    pub async fn put_overwrite_best_effort(&self, rel_path: &str, bytes: Bytes) -> Result<()> {
        self.put_overwrite_with(rel_path, bytes, Durability::BestEffort)
            .await
    }

    async fn put_overwrite_with(
        &self,
        rel_path: &str,
        bytes: Bytes,
        durability: Durability,
    ) -> Result<()> {
        if let Some(local) = &self.local {
            self.write_local(
                local,
                rel_path,
                Source::Bytes(bytes),
                Publish::Overwrite,
                durability,
            )
            .await?;
            return Ok(());
        }
        let path = self.full_path(rel_path)?;
        let put = self.store.put(&path, PutPayload::from_bytes(bytes));
        self.fenced(rel_path, put)
            .await?
            .map_err(|e| map_err(e, rel_path))?;
        Ok(())
    }

    /// Deletes an object. Deleting a missing object succeeds.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a bad key, and `unavailable` for backend failures.
    /// On a fenced client, also `not_found` (rule `write_permit`) once the
    /// permit is revoked, and `unavailable` when it cannot be renewed or the
    /// call outlives its write bound.
    pub async fn delete(&self, rel_path: &str) -> Result<()> {
        let path = self.full_path(rel_path)?;
        if let Some(local) = &self.local {
            let file = local.file_of(&path)?;
            let deadline = self.issue().await?;
            return tokio::task::spawn_blocking(move || LocalDurable::delete(&file, deadline))
                .await
                .map_err(|e| task_err("local delete task failed", &e))?;
        }
        match self.fenced(rel_path, self.store.delete(&path)).await? {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(map_err(e, rel_path)),
        }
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

    /// Lists every object under `rel_prefix` (a whole-component prefix such
    /// as `manifests` or `segments/00000000000000a1`; empty for the whole
    /// database), sorted by key.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a bad prefix, and `unavailable` for backend
    /// failures.
    pub async fn list_prefix(&self, rel_prefix: &str) -> Result<Vec<ObjectMeta>> {
        let prefix = self.list_root(rel_prefix)?;
        let mut out: Vec<ObjectMeta> = self
            .store
            .list(Some(&prefix))
            .map_ok(|m| self.meta_of(m))
            .try_collect()
            .await
            .map_err(|e| map_err(e, rel_prefix))?;
        out.sort_unstable_by(|a, b| a.path.cmp(&b.path));
        Ok(out)
    }

    /// Lists the objects under `rel_prefix` whose key sorts strictly after
    /// `rel_offset`, sorted by key.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a bad prefix or offset, and `unavailable` for
    /// backend failures.
    pub async fn list_prefix_after(
        &self,
        rel_prefix: &str,
        rel_offset: &str,
    ) -> Result<Vec<ObjectMeta>> {
        let prefix = self.list_root(rel_prefix)?;
        let offset_hint_not_honoured_by_every_backend = self.full_path(rel_offset)?;
        let mut out: Vec<ObjectMeta> = self
            .store
            .list_with_offset(Some(&prefix), &offset_hint_not_honoured_by_every_backend)
            .map_ok(|m| self.meta_of(m))
            .try_collect()
            .await
            .map_err(|e| map_err(e, rel_prefix))?;
        out.retain(|m| m.path.as_str() > rel_offset);
        out.sort_unstable_by(|a, b| a.path.cmp(&b.path));
        Ok(out)
    }

    fn list_root(&self, rel_prefix: &str) -> Result<Path> {
        let rel_prefix = rel_prefix.trim_end_matches('/');
        if rel_prefix.is_empty() {
            Ok(self.prefix.clone())
        } else {
            self.full_path(rel_prefix)
        }
    }

    /// The size and SHA-256 of a stored object, streamed without holding it
    /// in memory.
    ///
    /// # Errors
    ///
    /// The errors of [`ObjectStoreClient::get_stream`].
    pub async fn digest_object(&self, rel_path: &str) -> Result<(u64, Sha256)> {
        let mut stream = self.get_stream(rel_path).await?;
        let mut hasher = sha2::Sha256::new();
        let mut size = 0u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            size = size.saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
            hasher.update(&chunk);
        }
        Ok((size, Sha256(hasher.finalize().into())))
    }

    /// Reads a whole object and verifies its size and SHA-256 (spec 02 §1).
    /// A mismatch is `corrupt`.
    ///
    /// # Errors
    ///
    /// The errors of [`ObjectStoreClient::get`], and `corrupt` when the size or
    /// SHA-256 does not match.
    pub async fn get_verified(
        &self,
        rel_path: &str,
        expected_size: u64,
        expected_sha256: Sha256,
    ) -> Result<Bytes> {
        let bytes = self.get(rel_path).await?;
        verify_bytes(rel_path, &bytes, expected_size, expected_sha256)?;
        Ok(bytes)
    }
}

fn system_time_us(t: std::time::SystemTime) -> TimestampUs {
    let us = match t.duration_since(std::time::UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_micros()).unwrap_or(i64::MAX),
        Err(e) => i64::try_from(e.duration().as_micros()).map_or(i64::MIN, |us| -us),
    };
    TimestampUs(us)
}

fn defers_dir_sync(rel_path: &str) -> bool {
    layout::is_segment_file(rel_path)
        || layout::parse_wal_path(rel_path).is_some()
        || layout::is_patch_file(rel_path)
}

impl std::fmt::Display for ObjectStoreClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.description)
    }
}
