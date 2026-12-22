//! Multipart upload of immutable segment files, journaled so that orphans
//! can be listed and aborted.

use std::sync::Arc;

use bytes::Bytes;
use futures::stream::FuturesOrdered;
use futures::TryStreamExt;
use normadb_canonical::ByteRangeReader;
use normadb_types::{NormaError, Result, Sha256};
use object_store::multipart::{MultipartStore, PartId};
use object_store::{MultipartId, PutPayload};
use tracing::warn;

use crate::is_missing_object;
use crate::layout;
use crate::local::{Durability, Publish};
use crate::multipart::part_ranges;
use crate::records::{
    from_record_bytes, to_record_bytes, MultipartUploadRecord, PendingMultipartUpload,
};

use super::client::ObjectStoreClient;
use super::retry::{map_err, unsupported};
use super::verify::{read_source, verify_source};

impl ObjectStoreClient {
    /// Uploads a large immutable segment file in parts (spec 02 §2.1), each
    /// read from `source` (a local file, or bytes in memory) when it is
    /// sent, so at most [`MultipartConfig::concurrency`] parts are held at
    /// once.
    ///
    /// `source` is hashed first and must have exactly `expected_size` bytes
    /// and SHA-256 `expected_sha256` before anything is written. The key is
    /// checked with a `HEAD` next: an existing object is left untouched and
    /// the call returns `Ok(false)`. Otherwise the parts are uploaded and
    /// the upload completed (unconditionally, which is why only freshly
    /// reserved segment files may use it), the stored size is checked, and
    /// the call returns `Ok(true)`. Any failure aborts the upload before the
    /// error is returned. A local directory gets one durable
    /// create-if-absent write instead.
    ///
    /// [`MultipartConfig::concurrency`]: crate::MultipartConfig::concurrency
    ///
    /// # Errors
    ///
    /// `invalid_request` when `rel_path` is not a segment file
    /// (`segments/<segment_id>/...`) or is a bad key; `corrupt` when
    /// `source` does not match the expected size or SHA-256, or the stored
    /// object has the wrong size; `unavailable` when `source` cannot be
    /// read, for backend failures, and (rule
    /// [`UNSUPPORTED_STORE_RULE`](crate::UNSUPPORTED_STORE_RULE)) when this
    /// client has no multipart API.
    /// On a fenced client, also the permit's refusal, as for
    /// [`ObjectStoreClient::put_if_absent`].
    pub async fn put_immutable_large(
        &self,
        rel_path: &str,
        source: impl ByteRangeReader + 'static,
        expected_size: u64,
        expected_sha256: Sha256,
    ) -> Result<bool> {
        if !layout::is_segment_file(rel_path) {
            return Err(NormaError::invalid_request(format!(
                "{rel_path}: only segment files may be uploaded in parts (spec 02 §2.1)"
            )));
        }
        let source: Arc<dyn ByteRangeReader> = Arc::new(source);
        verify_source(rel_path, &source, expected_size, expected_sha256).await?;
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
                    source,
                    Publish::CreateIfAbsent,
                    Durability::Now,
                )
                .await;
        }
        let mp = self.multipart_api(rel_path)?;
        self.upload(mp, rel_path, &source, expected_size).await?;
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

    fn multipart_api(&self, rel_path: &str) -> Result<&dyn MultipartStore> {
        self.multipart.as_deref().ok_or_else(|| {
            unsupported(format!(
                "{}: cannot run a multipart upload of {rel_path} without the store's multipart API",
                self.description
            ))
        })
    }

    /// Creates a multipart upload, journals it, and completes it with every
    /// part of `source`; any failure aborts it. The journal record outlives
    /// only an upload whose abort failed or whose caller went away.
    async fn upload(
        &self,
        mp: &dyn MultipartStore,
        rel_path: &str,
        source: &Arc<dyn ByteRangeReader>,
        size: u64,
    ) -> Result<()> {
        let location = self.full_path(rel_path)?;
        let upload_id = self
            .fenced_step(rel_path, mp.create_multipart(&location))
            .await?;
        let record_key = layout::multipart_record_path(rel_path, &upload_id);
        let uploaded = async {
            let record = to_record_bytes(&MultipartUploadRecord::new(rel_path, &upload_id))?;
            self.put_if_absent(&record_key, Bytes::from(record)).await?;
            let ids = self
                .put_parts(mp, rel_path, &upload_id, source, size)
                .await?;
            self.fenced_step(rel_path, mp.complete_multipart(&location, &upload_id, ids))
                .await
        }
        .await;
        if uploaded.is_err() {
            let abort = self.fenced_step(rel_path, mp.abort_multipart(&location, &upload_id));
            if let Err(e) = abort.await {
                warn!(path = rel_path, error = %e,
                    "cannot abort a failed multipart upload; garbage collection will retry");
                return uploaded.map(drop);
            }
        }
        if let Err(e) = self.delete(&record_key).await {
            warn!(record = record_key, error = %e, "cannot delete a multipart journal record");
        }
        uploaded.map(drop)
    }

    /// Uploads every part of `source`, reading each only when a slot of the
    /// window is free for it. Parts are sent in order, which the in-memory
    /// store requires.
    async fn put_parts(
        &self,
        mp: &dyn MultipartStore,
        rel_path: &str,
        upload_id: &MultipartId,
        source: &Arc<dyn ByteRangeReader>,
        size: u64,
    ) -> Result<Vec<PartId>> {
        let location = self.full_path(rel_path)?;
        let window = self.multipart_config.window();
        let mut in_flight = FuturesOrdered::new();
        let mut ids = Vec::new();
        let parts = part_ranges(size, self.multipart_config.part_size_for(size));
        for (idx, range) in parts.enumerate() {
            if in_flight.len() == window {
                ids.extend(in_flight.try_next().await?);
            }
            let part = PutPayload::from_bytes(read_source(source, range).await?);
            let put = mp.put_part(&location, upload_id, idx, part);
            in_flight.push_back(self.fenced_step(rel_path, put));
        }
        ids.extend(in_flight.try_collect::<Vec<_>>().await?);
        Ok(ids)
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
    /// `unavailable` when the backend fails or this client has no low-level
    /// multipart API (rule
    /// [`UNSUPPORTED_STORE_RULE`](crate::UNSUPPORTED_STORE_RULE)), `invalid_request` for a bad key in the record.
    /// On a fenced client, also the permit's refusal, as for
    /// [`ObjectStoreClient::put_if_absent`].
    pub async fn abort_multipart_upload(&self, upload: &PendingMultipartUpload) -> Result<()> {
        let mp = self.multipart_api(&upload.record.path)?;
        let location = self.full_path(&upload.record.path)?;
        let abort = mp.abort_multipart(&location, &upload.record.upload_id);
        match self.fenced(&upload.record.path, abort).await? {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(map_err(e, &upload.record.path)),
        }
        self.delete(&upload.record_key).await
    }
}
