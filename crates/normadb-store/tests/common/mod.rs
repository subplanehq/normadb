//! Shared fixtures for the integration tests.
#![allow(
    dead_code,
    unreachable_pub,
    missing_docs,
    reason = "shared by several test binaries; each uses a different subset, so `expect` would be unfulfilled in some"
)]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use normadb_store::*;
use normadb_types::{CommitKind, DbId, DbSettings, LayoutEpoch, Sha256, TimestampUs, Tx};
use object_store::memory::InMemory;
use object_store::multipart::{MultipartStore, PartId};
use object_store::path::Path;
use object_store::{MultipartId, ObjectStore, PutPayload, PutResult};

pub const T0: i64 = 1_765_500_000_000_000;

pub fn db_id() -> DbId {
    DbId::parse("6f1c2d3e-4f50-4a6b-8c7d-9e0f1a2b3c4d").unwrap()
}

pub fn tx(n: u64) -> Tx {
    Tx::new(n).unwrap()
}

/// A valid manifest `n` chained to `prev`, committed at `T0 + n` seconds.
pub fn manifest(n: u64, prev: Option<Sha256>) -> Manifest {
    let pack_sha = Sha256::digest(b"pack");
    Manifest {
        format: 1,
        db_id: db_id(),
        tx: tx(n),
        prev_sha256: prev,
        committed_at: TimestampUs(T0 + i64::try_from(n).unwrap() * 1_000_000),
        writer: WriterInfo {
            epoch: 1,
            id: "committer-test".into(),
        },
        kind: if n == 1 {
            CommitKind::Create
        } else {
            CommitKind::Ingest
        },
        batches: vec![],
        pack: PackRef {
            id: "legal".into(),
            version: "1.0.0".into(),
            sha256: pack_sha,
            path: format!("packs/{}.toml", pack_sha.to_hex()),
        },
        layout_epoch: LayoutEpoch::MIN,
        next: NextIds::default(),
        settings: DbSettings::default(),
        lexical_stats: BTreeMap::new(),
        segments: vec![],
        summary: CommitSummary::default(),
        wal: Vec::new(),
        prev_drop_tx: None,
    }
}

/// Commits manifests `1..=n` and returns their hashes (index 0 = tx 1).
pub async fn commit_chain(store: &DatabaseStore, n: u64) -> Vec<Sha256> {
    let mut hashes = Vec::new();
    for t in 1..=n {
        let m = manifest(t, hashes.last().copied());
        let h = store.commit_manifest(&m).await.unwrap().expect("committed");
        assert_eq!(h, m.sha256().unwrap());
        hashes.push(h);
    }
    hashes
}

pub fn mem_store() -> DatabaseStore {
    DatabaseStore::new(ObjectStoreClient::in_memory("db").unwrap())
}

pub const SEGMENT_FILE: &str = "segments/00000000000000a1/canonical/versions.parquet";

pub fn pattern(len: usize, seed: u8) -> Bytes {
    Bytes::from(
        (0..=255u8)
            .cycle()
            .take(len)
            .map(|b| b.wrapping_mul(31).wrapping_add(seed))
            .collect::<Vec<u8>>(),
    )
}

pub fn small_parts(threshold: u64, part_size: usize) -> MultipartConfig {
    MultipartConfig::default()
        .with_threshold(threshold)
        .with_part_size(part_size)
        .with_concurrency(3)
}

#[derive(Debug, Default)]
pub struct FlakyMultipart {
    pub inner: Arc<InMemory>,
    pub fail_parts: AtomicBool,
    pub fail_complete: AtomicBool,
    pub fail_abort: AtomicBool,
    pub created: AtomicU64,
    pub completed: AtomicU64,
    pub aborted: AtomicU64,
}

fn injected(operation: &str) -> object_store::Error {
    object_store::Error::Generic {
        store: "flaky",
        source: format!("injected {operation} failure").into(),
    }
}

impl FlakyMultipart {
    pub fn client(self: &Arc<Self>, prefix: &str) -> ObjectStoreClient {
        let store: Arc<dyn ObjectStore> = Arc::clone(&self.inner) as Arc<dyn ObjectStore>;
        let multipart: Arc<dyn MultipartStore> = Arc::clone(self) as Arc<dyn MultipartStore>;
        ObjectStoreClient::new_with_multipart(store, multipart, Path::from(prefix))
    }
}

pub fn flip(flag: &AtomicBool, on: bool) {
    flag.store(on, Ordering::SeqCst);
}

pub fn count(counter: &AtomicU64) -> u64 {
    counter.load(Ordering::SeqCst)
}

#[async_trait]
impl MultipartStore for FlakyMultipart {
    async fn create_multipart(&self, path: &Path) -> object_store::Result<MultipartId> {
        let id = self.inner.create_multipart(path).await?;
        self.created.fetch_add(1, Ordering::SeqCst);
        Ok(id)
    }

    async fn put_part(
        &self,
        path: &Path,
        id: &MultipartId,
        part_idx: usize,
        data: PutPayload,
    ) -> object_store::Result<PartId> {
        if self.fail_parts.load(Ordering::SeqCst) {
            return Err(injected("put_part"));
        }
        let sending = Bytes::from(data);
        let stored = PutPayload::from(sending.to_vec());
        let part = self.inner.put_part(path, id, part_idx, stored).await;
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        drop(sending);
        part
    }

    async fn complete_multipart(
        &self,
        path: &Path,
        id: &MultipartId,
        parts: Vec<PartId>,
    ) -> object_store::Result<PutResult> {
        if self.fail_complete.load(Ordering::SeqCst) {
            return Err(injected("complete_multipart"));
        }
        let done = self.inner.complete_multipart(path, id, parts).await?;
        self.completed.fetch_add(1, Ordering::SeqCst);
        Ok(done)
    }

    async fn abort_multipart(&self, path: &Path, id: &MultipartId) -> object_store::Result<()> {
        if self.fail_abort.load(Ordering::SeqCst) {
            return Err(injected("abort_multipart"));
        }
        self.inner.abort_multipart(path, id).await?;
        self.aborted.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}
