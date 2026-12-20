//! Multipart upload of immutable segment files: journaled and untracked
//! uploads, local-file part reading, and orphan listing or abort.

use std::fs::File;
use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt;
use normadb_canonical::ByteRangeReader;
use normadb_types::{ErrorCode, NormaError, Result, Sha256};
use object_store::multipart::{MultipartStore, PartId};
use object_store::path::Path;
use object_store::{MultipartUpload, PutMultipartOptions, PutPayload, UploadPart};
use tracing::warn;

use crate::is_missing_object;
use crate::layout;
use crate::local::{Durability, Publish, Source};
use crate::multipart;
use crate::records::{
    from_record_bytes, to_record_bytes, MultipartUploadRecord, PendingMultipartUpload,
};

use super::client::ObjectStoreClient;
use super::retry::map_err;
use super::verify::{task_err, verify_bytes, verify_file};

impl ObjectStoreClient {
    /// Uploads a large immutable segment file in parts (spec 02 §2.1).
    ///
    /// `bytes` must have exactly `expected_size` bytes and SHA-256
    /// `expected_sha256` before anything is written. The key is checked with
    /// a `HEAD` first: an existing object is left untouched and the call
    /// returns `Ok(false)`. Otherwise the parts are uploaded and the upload
    /// completed (unconditionally, which is why only freshly reserved
    /// segment files may use it), the stored size is checked, and the call
    /// returns `Ok(true)`. Any failure aborts the upload before the error is
    /// returned.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `rel_path` is not a segment file
    /// (`segments/<segment_id>/...`) or is a bad key; `corrupt` when `bytes`
    /// do not match the expected size or SHA-256, or the stored object has
    /// the wrong size; `unavailable` for backend failures, including a
    /// backend without multipart upload.
    /// On a fenced client, also the permit's refusal, as for
    /// [`ObjectStoreClient::put_if_absent`].
    pub async fn put_immutable_large(
        &self,
        rel_path: &str,
        bytes: Bytes,
        expected_size: u64,
        expected_sha256: Sha256,
    ) -> Result<bool> {
        if !layout::is_segment_file(rel_path) {
            return Err(NormaError::invalid_request(format!(
                "{rel_path}: only segment files may be uploaded in parts (spec 02 §2.1)"
            )));
        }
        verify_bytes(rel_path, &bytes, expected_size, expected_sha256)?;
        let location = self.full_path(rel_path)?;
        match self.head(rel_path).await {
            Ok(_) => return Ok(false),
            Err(e) if is_missing_object(&e) => {}
            Err(e) => return Err(e),
        }
        if let Some(local) = &self.local {
            return self
                .write_local(
                    local,
                    rel_path,
                    Source::Bytes(bytes),
                    Publish::CreateIfAbsent,
                    Durability::Now,
                )
                .await;
        }
        let parts =
            multipart::split_parts(&bytes, self.multipart_config.part_size_for(bytes.len()));
        match &self.multipart {
            Some(mp) => {
                self.upload_tracked(mp.as_ref(), rel_path, &location, parts)
                    .await?;
            }
            None => self.upload_untracked(rel_path, &location, parts).await?,
        }
        self.check_stored_size(rel_path, expected_size).await
    }

    async fn check_stored_size(&self, rel_path: &str, expected_size: u64) -> Result<bool> {
        let stored = self.head(rel_path).await?;
        if stored.size != expected_size {
            if let Err(e) = self.delete(rel_path).await {
                warn!(path = rel_path, error = %e, "cannot delete a mis-sized multipart upload");
            }
            return Err(NormaError::corrupt(format!(
                "{rel_path}: multipart upload stored {} bytes, expected {expected_size}",
                stored.size
            )));
        }
        Ok(true)
    }

    async fn upload_tracked(
        &self,
        mp: &dyn MultipartStore,
        rel_path: &str,
        location: &Path,
        parts: Vec<Bytes>,
    ) -> Result<()> {
        let (upload_id, record_key) = self.start_tracked(mp, rel_path, location).await?;
        let window = self.multipart_config.window();
        let result = async {
            let mut in_flight = futures::stream::FuturesOrdered::new();
            let mut ids: Vec<PartId> = Vec::with_capacity(parts.len());
            for (idx, part) in parts.into_iter().enumerate() {
                let put = mp.put_part(location, &upload_id, idx, PutPayload::from_bytes(part));
                in_flight.push_back(self.fenced_step(rel_path, put));
                if in_flight.len() >= window {
                    if let Some(id) = in_flight.next().await {
                        ids.push(id?);
                    }
                }
            }
            while let Some(id) = in_flight.next().await {
                ids.push(id?);
            }
            self.fenced_step(rel_path, mp.complete_multipart(location, &upload_id, ids))
                .await?;
            Ok(())
        }
        .await;
        self.finish_tracked(mp, rel_path, location, &upload_id, &record_key, result)
            .await
    }

    /// One mutating step of a multipart upload, fenced like every write.
    async fn fenced_step<T>(
        &self,
        rel_path: &str,
        step: impl std::future::Future<Output = object_store::Result<T>>,
    ) -> Result<T> {
        self.fenced(rel_path, step)
            .await?
            .map_err(|e| map_err(e, rel_path))
    }

    async fn start_tracked(
        &self,
        mp: &dyn MultipartStore,
        rel_path: &str,
        location: &Path,
    ) -> Result<(object_store::MultipartId, String)> {
        let upload_id = self
            .fenced_step(rel_path, mp.create_multipart(location))
            .await?;
        let record_key = layout::multipart_record_path(rel_path, &upload_id);
        let journaled = match to_record_bytes(&MultipartUploadRecord::new(rel_path, &upload_id)) {
            Ok(b) => self.put_if_absent(&record_key, Bytes::from(b)).await,
            Err(e) => Err(e),
        };
        if let Err(e) = journaled {
            let abort = self.fenced_step(rel_path, mp.abort_multipart(location, &upload_id));
            if let Err(abort) = abort.await {
                warn!(path = rel_path, error = %abort, "cannot abort an unjournaled multipart upload");
            }
            return Err(e);
        }
        Ok((upload_id, record_key))
    }

    async fn finish_tracked(
        &self,
        mp: &dyn MultipartStore,
        rel_path: &str,
        location: &Path,
        upload_id: &object_store::MultipartId,
        record_key: &str,
        result: Result<()>,
    ) -> Result<()> {
        match result {
            Ok(()) => {
                self.forget_multipart_record(record_key).await;
                Ok(())
            }
            Err(err) => {
                let abort = self.fenced_step(rel_path, mp.abort_multipart(location, upload_id));
                match abort.await {
                    Ok(()) => self.forget_multipart_record(record_key).await,
                    Err(abort) => warn!(
                        path = rel_path,
                        error = %abort,
                        "cannot abort a failed multipart upload; garbage collection will retry"
                    ),
                }
                Err(err)
            }
        }
    }

    async fn upload_untracked(
        &self,
        rel_path: &str,
        location: &Path,
        parts: Vec<Bytes>,
    ) -> Result<()> {
        let mut upload = self.start_untracked(rel_path, location).await?;
        let window = self.multipart_config.window();
        let result = async {
            let mut in_flight = futures::stream::FuturesOrdered::new();
            for part in parts {
                let put: UploadPart = upload.put_part(PutPayload::from_bytes(part));
                in_flight.push_back(self.fenced_step(rel_path, put));
                if in_flight.len() >= window {
                    if let Some(done) = in_flight.next().await {
                        done?;
                    }
                }
            }
            while let Some(done) = in_flight.next().await {
                done?;
            }
            self.fenced_step(rel_path, upload.complete()).await?;
            Ok(())
        }
        .await;
        self.finish_untracked(rel_path, upload.as_mut(), result)
            .await
    }

    async fn start_untracked(
        &self,
        rel_path: &str,
        location: &Path,
    ) -> Result<Box<dyn MultipartUpload>> {
        let start = self
            .store
            .put_multipart_opts(location, PutMultipartOptions::default());
        self.fenced_step(rel_path, start).await
    }

    async fn finish_untracked(
        &self,
        rel_path: &str,
        upload: &mut dyn MultipartUpload,
        result: Result<()>,
    ) -> Result<()> {
        if result.is_err() {
            if let Err(abort) = self.fenced_step(rel_path, upload.abort()).await {
                warn!(path = rel_path, error = %abort, "cannot abort a failed multipart upload");
            }
        }
        result
    }

    /// Uploads a large immutable segment file in parts read directly from
    /// `file` (spec 02 §2.1), so at most the configured window of parts is
    /// in memory at once. `file` is hashed first and must have exactly
    /// `expected_size` bytes and SHA-256 `expected_sha256` before anything
    /// is written; the rest is as [`ObjectStoreClient::put_immutable_large`].
    ///
    /// # Errors
    ///
    /// As [`ObjectStoreClient::put_immutable_large`], and `unavailable` when
    /// `file` cannot be read.
    pub async fn put_immutable_large_file(
        &self,
        rel_path: &str,
        file: Arc<File>,
        expected_size: u64,
        expected_sha256: Sha256,
    ) -> Result<bool> {
        if !layout::is_segment_file(rel_path) {
            return Err(NormaError::invalid_request(format!(
                "{rel_path}: only segment files may be uploaded in parts (spec 02 §2.1)"
            )));
        }
        verify_file(rel_path, Arc::clone(&file), expected_size, expected_sha256).await?;
        let location = self.full_path(rel_path)?;
        match self.head(rel_path).await {
            Ok(_) => return Ok(false),
            Err(e) if is_missing_object(&e) => {}
            Err(e) => return Err(e),
        }
        if let Some(local) = &self.local {
            let source = Source::File {
                file,
                len: expected_size,
            };
            return self
                .write_local(
                    local,
                    rel_path,
                    source,
                    Publish::CreateIfAbsent,
                    Durability::Now,
                )
                .await;
        }
        let len = usize::try_from(expected_size).map_err(|_| {
            NormaError::invalid_request(format!("{rel_path}: file exceeds the address space"))
        })?;
        let part_size = u64::try_from(self.multipart_config.part_size_for(len)).unwrap_or(u64::MAX);
        let parts = FileParts {
            file,
            len: expected_size,
            part_size,
        };
        match &self.multipart {
            Some(mp) => {
                let mp = mp.as_ref();
                let (upload_id, record_key) = self.start_tracked(mp, rel_path, &location).await?;
                let result = self
                    .put_tracked_file_parts(mp, &location, &upload_id, &parts, rel_path)
                    .await;
                self.finish_tracked(mp, rel_path, &location, &upload_id, &record_key, result)
                    .await?;
            }
            None => {
                self.upload_untracked_file(rel_path, &location, &parts)
                    .await?;
            }
        }
        self.check_stored_size(rel_path, expected_size).await
    }

    async fn upload_untracked_file(
        &self,
        rel_path: &str,
        location: &Path,
        parts: &FileParts,
    ) -> Result<()> {
        let mut upload = self.start_untracked(rel_path, location).await?;
        let result = self
            .put_untracked_file_parts(upload.as_mut(), parts, rel_path)
            .await;
        self.finish_untracked(rel_path, upload.as_mut(), result)
            .await
    }

    async fn forget_multipart_record(&self, record_key: &str) {
        if let Err(e) = self.delete(record_key).await {
            warn!(record = record_key, error = %e, "cannot delete a multipart journal record");
        }
    }

    /// Every journaled multipart upload that has not completed or been
    /// aborted, sorted by record key.
    ///
    /// # Errors
    ///
    /// `corrupt` for an unreadable record, and store errors.
    pub async fn list_multipart_uploads(&self) -> Result<Vec<PendingMultipartUpload>> {
        let metas = self.list_prefix(layout::MULTIPART).await?;
        let mut out = Vec::with_capacity(metas.len());
        for meta in metas {
            if layout::json_stem(layout::MULTIPART, &meta.path).is_none() {
                continue;
            }
            let Some(bytes) = self.get_opt(&meta.path).await? else {
                continue;
            };
            let record: MultipartUploadRecord = from_record_bytes(&meta.path, &bytes)?;
            out.push(PendingMultipartUpload {
                record_key: meta.path,
                record,
                last_modified: meta.last_modified,
            });
        }
        Ok(out)
    }

    /// Aborts a journaled multipart upload and deletes its record. An upload
    /// the store no longer knows counts as aborted.
    ///
    /// # Errors
    ///
    /// `unavailable` when this client has no low-level multipart API or the
    /// backend fails, `invalid_request` for a bad key in the record.
    /// On a fenced client, also the permit's refusal, as for
    /// [`ObjectStoreClient::put_if_absent`].
    pub async fn abort_multipart_upload(&self, upload: &PendingMultipartUpload) -> Result<()> {
        let Some(mp) = &self.multipart else {
            return Err(NormaError::new(
                ErrorCode::Unavailable,
                format!(
                    "{}: cannot abort multipart upload of {} without the store's multipart API",
                    self.description, upload.record.path
                ),
            ));
        };
        let location = self.full_path(&upload.record.path)?;
        let abort = mp.abort_multipart(&location, &upload.record.upload_id);
        match self.fenced(&upload.record.path, abort).await? {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(map_err(e, &upload.record.path)),
        }
        self.delete(&upload.record_key).await
    }
}

#[derive(Clone, Debug)]
struct FileParts {
    file: Arc<File>,
    len: u64,
    part_size: u64,
}

impl FileParts {
    fn count(&self) -> usize {
        usize::try_from(self.len.div_ceil(self.part_size.max(1))).unwrap_or(usize::MAX)
    }

    async fn read(&self, idx: usize) -> Result<Bytes> {
        let step = self.part_size.max(1);
        let start = u64::try_from(idx)
            .unwrap_or(u64::MAX)
            .saturating_mul(step)
            .min(self.len);
        let end = start.saturating_add(step).min(self.len);
        let file = Arc::clone(&self.file);
        tokio::task::spawn_blocking(move || -> Result<Bytes> { Ok(file.read_range(start..end)?) })
            .await
            .map_err(|e| task_err("local file part read task failed", &e))?
    }
}

impl ObjectStoreClient {
    async fn put_tracked_file_parts(
        &self,
        mp: &dyn MultipartStore,
        location: &Path,
        upload_id: &object_store::MultipartId,
        parts: &FileParts,
        rel_path: &str,
    ) -> Result<()> {
        let window = self.multipart_config.window();
        let mut read_stream = futures::stream::iter(0..parts.count())
            .map(|idx| {
                let parts = parts.clone();
                async move { Ok::<_, NormaError>((idx, parts.read(idx).await?)) }
            })
            .buffered(window);
        let mut in_flight = futures::stream::FuturesOrdered::new();
        let mut ids = Vec::with_capacity(parts.count());
        while let Some(item) = read_stream.next().await {
            let (idx, bytes) = item?;
            let put = mp.put_part(location, upload_id, idx, PutPayload::from_bytes(bytes));
            in_flight.push_back(self.fenced_step(rel_path, put));
            if in_flight.len() >= window {
                if let Some(res) = in_flight.next().await {
                    ids.push(res?);
                }
            }
        }
        while let Some(res) = in_flight.next().await {
            ids.push(res?);
        }
        self.fenced_step(rel_path, mp.complete_multipart(location, upload_id, ids))
            .await?;
        Ok(())
    }

    async fn put_untracked_file_parts(
        &self,
        upload: &mut dyn MultipartUpload,
        parts: &FileParts,
        rel_path: &str,
    ) -> Result<()> {
        let window = self.multipart_config.window();
        let mut in_flight = futures::stream::FuturesOrdered::new();
        for idx in 0..parts.count() {
            let bytes = parts.read(idx).await?;
            let put = upload.put_part(PutPayload::from_bytes(bytes));
            in_flight.push_back(self.fenced_step(rel_path, put));
            while in_flight.len() >= window {
                if let Some(done) = in_flight.next().await {
                    done?;
                }
            }
        }
        while let Some(done) = in_flight.next().await {
            done?;
        }
        self.fenced_step(rel_path, upload.complete()).await?;
        Ok(())
    }
}
