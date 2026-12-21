//! Prepared canonical manifests and manifest file-set comparison.

use std::sync::Arc;

use bytes::Bytes;

use normadb_types::{NormaError, Result, Sha256};

use super::root::{self, list_count, EncodedList, SegmentListRef, SEGMENT_LIST_CHUNK};
use super::{Manifest, SegmentEntry, WalEntry};

/// A manifest with its canonical root bytes, hash and segment lists,
/// ready to commit.
#[derive(Clone, Debug)]
pub struct PreparedManifest {
    manifest: Arc<Manifest>,
    bytes: Bytes,
    sha256: Sha256,
    lists: Vec<EncodedList>,
}

impl PreparedManifest {
    /// Validates `manifest` and encodes its root, its segment lists and
    /// its hash.
    ///
    /// # Errors
    ///
    /// `invalid_request` when the manifest is invalid or cannot be encoded.
    pub fn new(manifest: Manifest) -> Result<Self> {
        Self::encode(manifest, None)
    }

    /// As [`PreparedManifest::new`], reusing every segment list of `prev`
    /// (a manifest and the lists its root names) whose entries are
    /// unchanged instead of encoding and hashing it again: a commit pays
    /// for the lists it changes and the root.
    ///
    /// # Errors
    ///
    /// As [`PreparedManifest::new`].
    pub fn after(
        manifest: Manifest,
        prev: &Manifest,
        prev_lists: &[SegmentListRef],
    ) -> Result<Self> {
        Self::encode(manifest, Some((prev, prev_lists)))
    }

    fn encode(manifest: Manifest, prev: Option<(&Manifest, &[SegmentListRef])>) -> Result<Self> {
        manifest
            .validate_self()
            .map_err(|e| NormaError::invalid_request(e.message().to_owned()))?;
        let (bytes, lists) = root::encode(&manifest, prev)?;
        let bytes = Bytes::from(bytes);
        let sha256 = Sha256::digest(&bytes);
        Ok(Self {
            manifest: Arc::new(manifest),
            bytes,
            sha256,
            lists,
        })
    }

    /// The segment lists the root names, in order.
    #[must_use]
    pub fn lists(&self) -> Arc<[SegmentListRef]> {
        self.lists.iter().map(|l| l.list).collect()
    }

    /// The segment lists encoded by this preparation rather than reused
    /// from the predecessor, with their bytes: the objects a commit
    /// uploads before its root.
    pub fn new_lists(&self) -> impl Iterator<Item = (&SegmentListRef, &Bytes)> + '_ {
        self.lists
            .iter()
            .filter_map(|l| l.bytes.as_ref().map(|b| (&l.list, b)))
    }

    /// The manifest, shared.
    #[must_use]
    pub fn manifest(&self) -> &Arc<Manifest> {
        &self.manifest
    }

    /// The canonical bytes of the manifest.
    #[must_use]
    pub fn bytes(&self) -> &Bytes {
        &self.bytes
    }

    /// The hash of the canonical bytes.
    #[must_use]
    pub fn sha256(&self) -> Sha256 {
        self.sha256
    }
}

fn wal_file_paths(entry: &WalEntry) -> impl Iterator<Item = &str> + '_ {
    std::iter::once(entry.data.path.as_str())
        .chain(entry.delta_patch.iter().map(|p| p.path.as_str()))
}

fn segment_file_paths(segment: &SegmentEntry) -> impl Iterator<Item = &str> + '_ {
    segment
        .canonical
        .iter()
        .map(|f| f.path.as_str())
        .chain(segment.index.iter().map(|f| f.path.as_str()))
        .chain(segment.digests.iter().map(|d| d.path.as_str()))
        .chain(segment.patch.iter().map(|p| p.path.as_str()))
}

fn manifest_file_paths(manifest: &Manifest) -> impl Iterator<Item = &str> + '_ {
    manifest
        .segments
        .iter()
        .flat_map(segment_file_paths)
        .chain(manifest.wal.iter().flat_map(wal_file_paths))
}

pub(super) fn drops_files_from(manifest: &Manifest, prev: &Manifest) -> bool {
    let mut mine: Vec<&str> = manifest_file_paths(manifest).collect();
    mine.sort_unstable();
    drops_lists_from(manifest, prev)
        || manifest_file_paths(prev).any(|path| mine.binary_search(&path).is_err())
}

fn drops_lists_from(manifest: &Manifest, prev: &Manifest) -> bool {
    let kept = list_count(manifest);
    (0..list_count(prev)).any(|i| {
        let span = i * SEGMENT_LIST_CHUNK..(i + 1) * SEGMENT_LIST_CHUNK;
        i >= kept || manifest.segments.get(span.clone()) != prev.segments.get(span)
    })
}

impl Manifest {
    /// The manifest hash: SHA-256 of its canonical bytes.
    ///
    /// # Errors
    ///
    /// As [`Manifest::to_canonical_bytes`].
    pub fn sha256(&self) -> Result<Sha256> {
        Ok(Sha256::digest(&self.to_canonical_bytes()?))
    }
}
