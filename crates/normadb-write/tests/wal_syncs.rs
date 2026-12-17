//! A group commit pays its syncs once per group, not once per operation.

mod common;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use common::*;
use normadb_pack::DomainPack;
use normadb_store::{DatabaseStore, LocalWriteProbe, LocalWriteStep, ObjectStoreClient};
use normadb_write::commit::{create_database, Committer, GroupOp};
use serde_json::json;

#[derive(Debug, Default)]
struct SyncCounts {
    files: AtomicU64,
    dirs: AtomicU64,
}

impl SyncCounts {
    fn reset(&self) {
        self.files.store(0, Ordering::SeqCst);
        self.dirs.store(0, Ordering::SeqCst);
    }

    fn counts(&self) -> (u64, u64) {
        (
            self.files.load(Ordering::SeqCst),
            self.dirs.load(Ordering::SeqCst),
        )
    }
}

impl LocalWriteProbe for SyncCounts {
    fn observe(&self, step: &LocalWriteStep<'_>) {
        match step {
            LocalWriteStep::FileSynced(_) => {
                self.files.fetch_add(1, Ordering::SeqCst);
            }
            LocalWriteStep::DirSynced(_) => {
                self.dirs.fetch_add(1, Ordering::SeqCst);
            }
            LocalWriteStep::DirCreated(_)
            | LocalWriteStep::FileWritten(_)
            | LocalWriteStep::Linked { .. }
            | LocalWriteStep::Renamed { .. } => {}
        }
    }
}

fn section(n: usize) -> B {
    let uri = format!("/group-sync/{n}");
    B::new().node(&uri, "section", json!({})).version(
        "v",
        &uri,
        &format!("Section {n}."),
        json!({}),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sixteen_operation_group_commit_syncs_once_per_group() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(SyncCounts::default());
    let trait_probe: Arc<dyn LocalWriteProbe> = probe.clone();
    let client = ObjectStoreClient::local_fs_with_probe(dir.path(), trait_probe).unwrap();
    let store = Arc::new(DatabaseStore::new(client));
    let pack = DomainPack::parse(KT).unwrap();
    create_database(&store, &pack, None, "creator")
        .await
        .unwrap();
    let committer = Committer::start(Arc::clone(&store), "writer-1")
        .await
        .unwrap();
    probe.reset();
    let ops: Vec<GroupOp> = (0..16)
        .map(|i| GroupOp::new(section(i).0, alice()))
        .collect();
    let results = committer.commit_wal_group(&ops).await;
    assert_eq!(results.len(), 16);
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    let head = store.read_head(None).await.unwrap().0;
    assert_eq!(head.wal.len(), 1);
    assert_eq!(head.batches.len(), 16);
    let (files, dirs) = probe.counts();
    assert!(files <= 3, "{files} file syncs for one group");
    assert!(dirs <= 3, "{dirs} directory syncs for one group");
}
