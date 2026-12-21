//! Request accounting for tests and benchmarks (feature `request-counts`):
//! an `object_store` layer that counts every backend request by kind and
//! the bytes downloaded, under the real cache and read path.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta as StoreMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    RenameOptions,
};

use super::ObjectStoreClient;

/// Backend requests and downloaded bytes counted since the last
/// [`RequestCounts::take`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RequestTally {
    /// Whole-object `GET`s.
    pub get: u64,
    /// Ranged `GET`s.
    pub ranged_get: u64,
    /// `LIST` calls (one per listing, however many pages it spans).
    pub list: u64,
    /// `HEAD`s.
    pub head: u64,
    /// `PUT`s, multipart upload starts and server-side copies.
    pub put: u64,
    /// Deleted objects.
    pub delete: u64,
    /// Body bytes the reader consumed from `GET` responses.
    pub downloaded_bytes: u64,
}

impl RequestTally {
    /// Every request of every kind.
    #[must_use]
    pub const fn requests(&self) -> u64 {
        self.get + self.ranged_get + self.list + self.head + self.put + self.delete
    }
}

/// Live counters shared by a counted client and its observer.
#[derive(Debug, Default)]
pub struct RequestCounts {
    get: AtomicU64,
    ranged_get: AtomicU64,
    list: AtomicU64,
    head: AtomicU64,
    put: AtomicU64,
    delete: AtomicU64,
    downloaded_bytes: AtomicU64,
}

impl RequestCounts {
    /// The tally since the previous call, resetting every counter to zero.
    pub fn take(&self) -> RequestTally {
        let take = |c: &AtomicU64| c.swap(0, Ordering::Relaxed);
        RequestTally {
            get: take(&self.get),
            ranged_get: take(&self.ranged_get),
            list: take(&self.list),
            head: take(&self.head),
            put: take(&self.put),
            delete: take(&self.delete),
            downloaded_bytes: take(&self.downloaded_bytes),
        }
    }

    #[inline]
    fn bump(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

impl ObjectStoreClient {
    /// This client with every backend request counted: reads, listings
    /// and probes go through a counting layer over the same backend.
    /// Writes a local directory makes durably bypass the backend and are
    /// not counted.
    #[must_use]
    pub fn counted(&self) -> (Self, Arc<RequestCounts>) {
        let counts = Arc::new(RequestCounts::default());
        let store: Arc<dyn ObjectStore> = Arc::new(Counting {
            inner: Arc::clone(&self.store),
            counts: Arc::clone(&counts),
        });
        (
            Self {
                store,
                ..self.clone()
            },
            counts,
        )
    }
}

#[derive(Debug)]
struct Counting {
    inner: Arc<dyn ObjectStore>,
    counts: Arc<RequestCounts>,
}

impl fmt::Display for Counting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "counted({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for Counting {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        RequestCounts::bump(&self.counts.put);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        RequestCounts::bump(&self.counts.put);
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let kind = if options.head {
            &self.counts.head
        } else if options.range.is_some() {
            &self.counts.ranged_get
        } else {
            &self.counts.get
        };
        RequestCounts::bump(kind);
        let head = options.head;
        let r = self.inner.get_opts(location, options).await?;
        if head {
            return Ok(r);
        }
        let GetResult {
            meta,
            range,
            attributes,
            ..
        } = &r;
        let (meta, range, attributes) = (meta.clone(), range.clone(), attributes.clone());
        let counts = Arc::clone(&self.counts);
        let stream = r
            .into_stream()
            .inspect_ok(move |b| {
                counts.downloaded_bytes.fetch_add(
                    u64::try_from(b.len()).unwrap_or(u64::MAX),
                    Ordering::Relaxed,
                );
            })
            .boxed();
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream),
            meta,
            range,
            attributes,
        })
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let counts = Arc::clone(&self.counts);
        self.inner.delete_stream(
            locations
                .inspect_ok(move |_| RequestCounts::bump(&counts.delete))
                .boxed(),
        )
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<StoreMeta>> {
        RequestCounts::bump(&self.counts.list);
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<StoreMeta>> {
        RequestCounts::bump(&self.counts.list);
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        RequestCounts::bump(&self.counts.list);
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        RequestCounts::bump(&self.counts.put);
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        RequestCounts::bump(&self.counts.put);
        RequestCounts::bump(&self.counts.delete);
        self.inner.rename_opts(from, to, options).await
    }
}
