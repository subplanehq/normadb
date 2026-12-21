//! A store that holds chosen writes, to commit during a maintenance build.

use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use normadb_store::{DatabaseStore, ObjectStoreClient};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use parking_lot::Mutex;
use tokio::sync::oneshot;

use super::{db_on, Db};

/// A write to hold: the text its path contains, whom to tell that it was
/// reached, and what releases it.
type Hold = (&'static str, oneshot::Sender<()>, oneshot::Receiver<()>);

/// An in-memory store that holds chosen writes until released.
#[derive(Clone, Debug, Default)]
pub struct PausingStore {
    pub inner: Arc<InMemory>,
    holds: Arc<Mutex<Vec<Hold>>>,
}

impl std::fmt::Display for PausingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PausingStore({})", self.inner)
    }
}

impl PausingStore {
    /// Holds the next write whose path contains `part`. The receiver tells
    /// that the write was reached; the sender lets it through.
    pub fn hold_next(&self, part: &'static str) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (reached, wait) = oneshot::channel();
        let (release, held) = oneshot::channel();
        self.holds.lock().push((part, reached, held));
        (wait, release)
    }

    async fn hold(&self, location: &Path) {
        let hold = {
            let mut holds = self.holds.lock();
            holds
                .iter()
                .position(|(part, _, _)| location.as_ref().contains(part))
                .map(|i| holds.remove(i))
        };
        if let Some((_, reached, release)) = hold {
            reached.send(()).unwrap();
            release.await.unwrap();
        }
    }
}

#[async_trait]
impl ObjectStore for PausingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.hold(location).await;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.hold(location).await;
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

/// A test database whose store can hold writes.
pub async fn pausing_db(pack_toml: &str) -> (Db, PausingStore) {
    let paused = PausingStore::default();
    let store = Arc::new(DatabaseStore::new(ObjectStoreClient::new(
        Arc::new(paused.clone()),
        Path::from("db"),
    )));
    (db_on(store, pack_toml).await, paused)
}
