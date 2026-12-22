//! Multipart upload of large immutable segment files (spec 02 §2.1).
//!
//! [`MultipartConfig`] decides when a segment file is large enough to be
//! uploaded in parts and how it is split. The upload itself is driven by
//! [`ObjectStoreClient::put_immutable_large`](crate::ObjectStoreClient::put_immutable_large).

use std::ops::Range;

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
pub const MAX_MULTIPART_PARTS: u64 = 10_000;

/// When and how segment files are uploaded in parts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MultipartConfig {
    /// Files strictly larger than this many bytes use multipart upload.
    pub threshold: u64,
    /// Size of every part but the last.
    pub part_size: usize,
    /// Parts read and uploaded at once: an upload holds at most
    /// `concurrency` parts in memory (32 MiB by default).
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
    pub fn part_size_for(&self, len: u64) -> u64 {
        u64::try_from(self.part_size)
            .unwrap_or(u64::MAX)
            .max(1)
            .max(len.div_ceil(MAX_MULTIPART_PARTS))
    }

    pub(crate) fn window(&self) -> usize {
        self.concurrency.max(1)
    }
}

/// The consecutive ranges of `part_size` bytes covering a file of `len`
/// bytes (the last may be shorter).
pub(crate) fn part_ranges(len: u64, part_size: u64) -> impl Iterator<Item = Range<u64>> {
    (0..len.div_ceil(part_size)).map(move |i| {
        let start = i * part_size;
        start..start.saturating_add(part_size).min(len)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parts_cover_the_file_exactly() {
        let parts: Vec<_> = part_ranges(1000, 300).collect();
        assert_eq!(parts, [0..300, 300..600, 600..900, 900..1000]);
        assert_eq!(part_ranges(600, 300).count(), 2);
        assert_eq!(part_ranges(0, 300).count(), 0);
    }

    #[test]
    fn defaults_and_part_sizing() {
        let c = MultipartConfig::default();
        assert_eq!(c.threshold, 64 * 1024 * 1024);
        assert!(!c.uses_multipart(c.threshold));
        assert!(c.uses_multipart(c.threshold + 1));
        let part_size = u64::try_from(DEFAULT_MULTIPART_PART_SIZE).unwrap();
        assert_eq!(c.part_size_for(1), part_size);
        let huge = part_size * MAX_MULTIPART_PARTS + 1;
        assert!(c.part_size_for(huge) > part_size);
        assert!(huge.div_ceil(c.part_size_for(huge)) <= MAX_MULTIPART_PARTS);
        let small = c.with_threshold(10).with_part_size(4).with_concurrency(0);
        assert!(small.uses_multipart(11));
        assert_eq!(small.window(), 1);
    }
}
