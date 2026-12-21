use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use normadb_types::{LayoutEpoch, NormaError, Result, Sha256};

use crate::cache::{FileKey, BLOCK_SIZE};
use crate::layout;
use crate::manifest::{FileRef, SegmentEntry};
use crate::segment_digests::{FileDigests, SegmentDigests};

use super::{DatabaseStore, RECORD_IO_CONCURRENCY};

impl DatabaseStore {
    /// Writes the block digests sidecar of `entry` at `layout_epoch`
    /// (`segments/<id>/digests/e<epoch>.bin`) and returns its reference.
    ///
    /// It covers every canonical file and sidecar of `entry`, never the
    /// patch. Digests the writer already holds come from `known` (keyed by
    /// path, used only when they describe the file named by `entry`); any
    /// other file is read back, verified, and digested.
    ///
    /// # Errors
    ///
    /// `corrupt` when a file read back fails verification, `conflict` when
    /// a different sidecar is already stored at the path, and store errors.
    pub async fn write_segment_digests(
        &self,
        entry: &SegmentEntry,
        layout_epoch: LayoutEpoch,
        mut known: BTreeMap<String, FileDigests>,
    ) -> Result<FileRef> {
        let reads = entry.digested_files().map(|f| {
            let held = known.remove(&f.path).filter(|d| d.describes(&f));
            async move {
                match held {
                    Some(d) => Ok(d),
                    None => {
                        let bytes = self.read_file(&f).await?;
                        Ok::<_, NormaError>(digest_off_worker(f.path, bytes).await?)
                    }
                }
            }
        });
        let files: Vec<FileDigests> = futures::stream::iter(reads)
            .buffered(RECORD_IO_CONCURRENCY)
            .try_collect()
            .await?;
        let bytes = Bytes::from(SegmentDigests::new(files)?.to_bytes()?);
        self.put_segment_file(&layout::digests_path(entry.id, layout_epoch), bytes)
            .await
    }

    /// The files the block digests sidecar of `entry` lists, verified;
    /// empty for a segment without one.
    ///
    /// # Errors
    ///
    /// `corrupt` when the sidecar fails verification or does not parse,
    /// and store errors.
    pub async fn read_segment_digests(&self, entry: &SegmentEntry) -> Result<Vec<FileDigests>> {
        let Some(file) = &entry.digests else {
            return Ok(Vec::new());
        };
        let bytes = self.read_file(file).await?;
        let sidecar = SegmentDigests::from_bytes(&bytes)
            .map_err(|e| NormaError::corrupt(format!("{}: {}", file.path, e.message())))?;
        Ok(sidecar.files().to_vec())
    }

    /// Loads the block digests sidecar of `entry` into the pinned tier for
    /// `holder` and pins, for `holder`, the block digests of every file it
    /// lists that `entry` names with the same size and SHA-256, so cold
    /// range reads of those files fetch only the blocks they need. A
    /// segment without the sidecar (written before format 4) pins nothing
    /// and keeps the whole-file verification path.
    ///
    /// # Errors
    ///
    /// `corrupt` when the sidecar fails verification or does not parse,
    /// and store errors.
    pub async fn adopt_segment_digests(&self, holder: Sha256, entry: &SegmentEntry) -> Result<()> {
        let Some(file) = &entry.digests else {
            return Ok(());
        };
        let bytes = self
            .cache()
            .load_pinned(self.client(), holder, file)
            .await?;
        let sidecar = SegmentDigests::from_bytes(&bytes)
            .map_err(|e| NormaError::corrupt(format!("{}: {}", file.path, e.message())))?;
        for f in entry.digested_files() {
            if let Some(d) = sidecar
                .get(&f)
                .filter(|d| u64::from(d.block_size) == BLOCK_SIZE)
            {
                self.cache().pin_block_digests(
                    holder,
                    FileKey::of(&f),
                    Arc::from(d.blocks.as_slice()),
                );
            }
        }
        Ok(())
    }
}

/// Digests `bytes` on the blocking pool, off the async workers.
async fn digest_off_worker(path: String, bytes: Bytes) -> Result<FileDigests> {
    tokio::task::spawn_blocking(move || FileDigests::of_bytes(path, &bytes))
        .await
        .map_err(|e| {
            NormaError::new(
                normadb_types::ErrorCode::Unavailable,
                format!("block digest task failed: {e}"),
            )
        })
}
