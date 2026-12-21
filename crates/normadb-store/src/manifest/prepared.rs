//! Prepared canonical manifests and manifest file-set comparison.

use std::sync::Arc;

use bytes::Bytes;

use normadb_types::{NormaError, Result, Sha256};

use super::{Manifest, SegmentEntry, WalEntry};

/// A manifest with its canonical bytes and hash, ready to commit.
#[derive(Clone, Debug)]
pub struct PreparedManifest {
    manifest: Arc<Manifest>,
    bytes: Bytes,
    sha256: Sha256,
}

impl PreparedManifest {
    /// Validates `manifest` and encodes its canonical bytes and hash.
    ///
    /// # Errors
    ///
    /// `invalid_request` when the manifest is invalid or cannot be encoded.
    pub fn new(manifest: Manifest) -> Result<Self> {
        manifest
            .validate_self()
            .map_err(|e| NormaError::invalid_request(e.message().to_owned()))?;
        let bytes = Bytes::from(manifest.to_canonical_bytes()?);
        let sha256 = Sha256::digest(&bytes);
        Ok(Self {
            manifest: Arc::new(manifest),
            bytes,
            sha256,
        })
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
    prev_file_paths(prev).any(|path| mine.binary_search(&path).is_err())
}

fn prev_file_paths(manifest: &Manifest) -> impl Iterator<Item = &str> + '_ {
    manifest_file_paths(manifest)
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
