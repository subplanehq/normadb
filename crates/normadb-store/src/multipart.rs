//! Multipart upload of large immutable segment files (spec 02 §2.1).
//!
//! [`MultipartConfig`] decides when a segment file is large enough to be
//! uploaded in parts and how it is split. The upload itself is driven by
//! [`ObjectStoreClient::put_immutable_large`](crate::ObjectStoreClient::put_immutable_large).

use bytes::Bytes;

/// Segment files strictly larger than this many bytes are uploaded in parts
/// by default (64 MiB).
pub const DEFAULT_MULTIPART_THRESHOLD: u64 = 64 * 1024 * 1024;
/// The default size of every part but the last (8 MiB). S3 requires at
/// least 5 MiB.
pub const DEFAULT_MULTIPART_PART_SIZE: usize = 8 * 1024 * 1024;
/// The default number of parts uploaded at once.
pub const DEFAULT_MULTIPART_CONCURRENCY: usize = 4;
/// The most parts one upload may have (the S3 limit); larger files get
/// larger parts.
pub const MAX_MULTIPART_PARTS: usize = 10_000;

/// When and how segment files are uploaded in parts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MultipartConfig {
    /// Files strictly larger than this many bytes use multipart upload.
    pub threshold: u64,
    /// Size of every part but the last.
    pub part_size: usize,
    /// Parts uploaded at once.
    pub concurrency: usize,
}

impl Default for MultipartConfig {
    fn default() -> Self {
        Self {
            threshold: DEFAULT_MULTIPART_THRESHOLD,
            part_size: DEFAULT_MULTIPART_PART_SIZE,
            concurrency: DEFAULT_MULTIPART_CONCURRENCY,
        }
    }
}

impl MultipartConfig {
    /// Sets the size above which files use multipart upload.
    #[must_use]
    pub fn with_threshold(mut self, threshold: u64) -> Self {
        self.threshold = threshold;
        self
    }

    /// Sets the part size.
    #[must_use]
    pub fn with_part_size(mut self, part_size: usize) -> Self {
        self.part_size = part_size;
        self
    }

    /// Sets the number of parts uploaded at once.
    #[must_use]
    pub fn with_concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency;
        self
    }

    /// Whether a file of `size` bytes is uploaded in parts.
    #[must_use]
    #[inline]
    pub fn uses_multipart(&self, size: u64) -> bool {
        size > self.threshold
    }

    /// The part size for a file of `len` bytes: the configured size, raised
    /// so the file fits in [`MAX_MULTIPART_PARTS`] parts.
    #[must_use]
    pub fn part_size_for(&self, len: usize) -> usize {
        self.part_size.max(1).max(len.div_ceil(MAX_MULTIPART_PARTS))
    }

    pub(crate) fn window(&self) -> usize {
        self.concurrency.max(1)
    }
}

/// Splits `bytes` into consecutive parts of `part_size` bytes (the last may
/// be shorter) without copying.
pub(crate) fn split_parts(bytes: &Bytes, part_size: usize) -> Vec<Bytes> {
    let step = part_size.max(1);
    let mut parts = Vec::with_capacity(bytes.len().div_ceil(step));
    let mut start = 0;
    while start < bytes.len() {
        let end = start.saturating_add(step).min(bytes.len());
        parts.push(bytes.slice(start..end));
        start = end;
    }
    parts
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parts_cover_the_file_exactly() {
        let bytes = Bytes::from((0..=255u8).cycle().take(1000).collect::<Vec<u8>>());
        let parts = split_parts(&bytes, 300);
        assert_eq!(
            parts.iter().map(Bytes::len).collect::<Vec<_>>(),
            [300, 300, 300, 100]
        );
        assert_eq!(parts.concat(), bytes.to_vec());
        assert!(split_parts(&Bytes::new(), 300).is_empty());
        assert_eq!(split_parts(&bytes, 0).len(), 1000);
    }

    #[test]
    fn defaults_and_part_sizing() {
        let c = MultipartConfig::default();
        assert_eq!(c.threshold, 64 * 1024 * 1024);
        assert!(!c.uses_multipart(c.threshold));
        assert!(c.uses_multipart(c.threshold + 1));
        assert_eq!(c.part_size_for(1), DEFAULT_MULTIPART_PART_SIZE);
        let huge = DEFAULT_MULTIPART_PART_SIZE * MAX_MULTIPART_PARTS + 1;
        assert!(c.part_size_for(huge) > DEFAULT_MULTIPART_PART_SIZE);
        assert!(huge.div_ceil(c.part_size_for(huge)) <= MAX_MULTIPART_PARTS);
        let small = c.with_threshold(10).with_part_size(4).with_concurrency(0);
        assert!(small.uses_multipart(11));
        assert_eq!(small.window(), 1);
    }
}
