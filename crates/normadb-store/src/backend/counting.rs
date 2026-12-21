//! Request accounting for tests and benchmarks (feature `request-counts`):
//! an `object_store` layer that counts every backend request by kind and
//! the bytes downloaded, under the real cache and read path, and can
//! inject faults into those requests ([`RequestCounts::set_faults`]).

use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use futures::channel::oneshot;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta as StoreMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    RenameOptions,
};
use parking_lot::Mutex;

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

/// The kind of one backend request, as a [`FaultHook`] sees it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RequestKind {
    /// A whole-object `GET`.
    Get,
    /// A ranged `GET`.
    RangedGet,
    /// A `HEAD`.
    Head,
    /// A listing.
    List,
    /// A `PUT`, a multipart upload start or a server-side copy.
    Put,
    /// The deletion of one object.
    Delete,
}

/// What an injected fault does to one request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// The request fails without reaching the backend.
    Fail,
    /// The request reaches the backend, then its response is lost: the
    /// caller gets an error although a write took effect.
    LoseResponse,
    /// The request waits this many scheduler yields, then runs.
    Delay(u32),
}

/// Decides the fault, if any, of a request of a kind on a path.
pub type FaultHook = dyn Fn(RequestKind, &str) -> Option<Fault> + Send + Sync;

/// Live counters shared by a counted client and its observer, the hold on
/// the next `LIST`, when one is set, and the fault hook, when one is set.
#[derive(Default)]
pub struct RequestCounts {
    held_list: Mutex<Option<oneshot::Receiver<()>>>,
    faults: Mutex<Option<Arc<FaultHook>>>,
    get: AtomicU64,
    ranged_get: AtomicU64,
    list: AtomicU64,
    head: AtomicU64,
    put: AtomicU64,
    delete: AtomicU64,
    downloaded_bytes: AtomicU64,
}

impl fmt::Debug for RequestCounts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RequestCounts")
            .field("faults", &self.faults.lock().is_some())
            .finish_non_exhaustive()
    }
}

impl RequestCounts {
    /// Sets the hook that decides the fault of every later request, or
    /// clears it with `None`.
    pub fn set_faults(&self, hook: Option<Arc<FaultHook>>) {
        *self.faults.lock() = hook;
    }

    fn hook(&self) -> Option<Arc<FaultHook>> {
        self.faults.lock().clone()
    }

    fn fault(&self, kind: RequestKind, path: &Path) -> Option<Fault> {
        self.hook().and_then(|h| h(kind, path.as_ref()))
    }

    async fn faulted<T>(
        &self,
        kind: RequestKind,
        path: &Path,
        request: impl Future<Output = object_store::Result<T>>,
    ) -> object_store::Result<T> {
        match self.fault(kind, path) {
            None => request.await,
            Some(Fault::Delay(n)) => {
                yields(n).await;
                request.await
            }
            Some(Fault::Fail) => Err(injected(kind, path)),
            Some(Fault::LoseResponse) => {
                request.await?;
                Err(injected(kind, path))
            }
        }
    }

    fn faulted_listing<T: Send + 'static>(
        &self,
        prefix: Option<&Path>,
        listing: BoxStream<'static, object_store::Result<T>>,
    ) -> BoxStream<'static, object_store::Result<T>> {
        let path = prefix.cloned().unwrap_or_default();
        let fault = self.fault(RequestKind::List, &path);
        let failure = move || futures::future::ready(Err(injected(RequestKind::List, &path)));
        match fault {
            None => listing,
            Some(Fault::Delay(n)) => futures::stream::once(async move {
                yields(n).await;
                listing
            })
            .flatten()
            .boxed(),
            Some(Fault::Fail) => futures::stream::once(failure()).boxed(),
            Some(Fault::LoseResponse) => listing
                .take(1)
                .chain(futures::stream::once(failure()))
                .boxed(),
        }
    }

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

    /// Holds the next `LIST` (counted when it is sent) without results
    /// until the returned hold is released, so a test can line up other
    /// requests behind a listing in flight.
    #[must_use]
    pub fn hold_next_list(self: &Arc<Self>) -> ListHold {
        let (release, held) = oneshot::channel();
        *self.held_list.lock() = Some(held);
        ListHold {
            counts: Arc::clone(self),
            release,
        }
    }

    #[inline]
    fn bump(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }

    fn held<T: Send + 'static>(&self, listing: BoxStream<'static, T>) -> BoxStream<'static, T> {
        match self.held_list.lock().take() {
            Some(held) => futures::stream::once(async move {
                let _ = held.await;
                listing
            })
            .flatten()
            .boxed(),
            None => listing,
        }
    }
}

async fn yields(n: u32) {
    for _ in 0..n {
        tokio::task::yield_now().await;
    }
}

#[cold]
#[inline(never)]
fn injected(kind: RequestKind, path: &Path) -> object_store::Error {
    object_store::Error::Generic {
        store: "faults",
        source: format!("injected fault on {kind:?} {path}").into(),
    }
}

/// A `LIST` held by [`RequestCounts::hold_next_list`].
#[derive(Debug)]
pub struct ListHold {
    counts: Arc<RequestCounts>,
    release: oneshot::Sender<()>,
}

impl ListHold {
    /// Lets the held `LIST` return; false when no `LIST` was sent since
    /// the hold was set (the hold is then dropped).
    pub fn release(self) -> bool {
        let reached = self.counts.held_list.lock().take().is_none();
        let _ = self.release.send(());
        reached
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
        let request = self.inner.put_opts(location, payload, opts);
        self.counts
            .faulted(RequestKind::Put, location, request)
            .await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        RequestCounts::bump(&self.counts.put);
        let request = self.inner.put_multipart_opts(location, opts);
        self.counts
            .faulted(RequestKind::Put, location, request)
            .await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let (counter, kind) = if options.head {
            (&self.counts.head, RequestKind::Head)
        } else if options.range.is_some() {
            (&self.counts.ranged_get, RequestKind::RangedGet)
        } else {
            (&self.counts.get, RequestKind::Get)
        };
        RequestCounts::bump(counter);
        let head = options.head;
        let request = self.inner.get_opts(location, options);
        let r = self.counts.faulted(kind, location, request).await?;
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
        if counts.hook().is_none() {
            return self.inner.delete_stream(
                locations
                    .inspect_ok(move |_| RequestCounts::bump(&counts.delete))
                    .boxed(),
            );
        }
        let inner = Arc::clone(&self.inner);
        locations
            .then(move |location| {
                let counts = Arc::clone(&counts);
                let inner = Arc::clone(&inner);
                async move {
                    let location = location?;
                    RequestCounts::bump(&counts.delete);
                    let one = futures::stream::once(futures::future::ready(Ok(location.clone())));
                    let request = async {
                        inner
                            .delete_stream(one.boxed())
                            .next()
                            .await
                            .unwrap_or_else(|| Ok(location.clone()))
                    };
                    counts
                        .faulted(RequestKind::Delete, &location, request)
                        .await
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<StoreMeta>> {
        RequestCounts::bump(&self.counts.list);
        let listing = self.counts.held(self.inner.list(prefix));
        self.counts.faulted_listing(prefix, listing)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<StoreMeta>> {
        RequestCounts::bump(&self.counts.list);
        let listing = self
            .counts
            .held(self.inner.list_with_offset(prefix, offset));
        self.counts.faulted_listing(prefix, listing)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        RequestCounts::bump(&self.counts.list);
        let held = self.counts.held_list.lock().take();
        if let Some(held) = held {
            let _ = held.await;
        }
        let path = prefix.cloned().unwrap_or_default();
        let request = self.inner.list_with_delimiter(prefix);
        self.counts.faulted(RequestKind::List, &path, request).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        RequestCounts::bump(&self.counts.put);
        let request = self.inner.copy_opts(from, to, options);
        self.counts.faulted(RequestKind::Put, to, request).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        RequestCounts::bump(&self.counts.put);
        RequestCounts::bump(&self.counts.delete);
        let request = self.inner.rename_opts(from, to, options);
        self.counts.faulted(RequestKind::Put, to, request).await
    }
}
