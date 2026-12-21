//! Sync coalescing and best-effort derived writes on a local store.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use common::*;
use normadb_store::*;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Observed {
    FileSynced(PathBuf),
    DirSynced(PathBuf),
    Published(PathBuf),
}

#[derive(Debug, Default)]
struct Recorder {
    steps: Mutex<Vec<Observed>>,
}

impl Recorder {
    fn clear(&self) {
        self.steps.lock().unwrap().clear();
    }

    fn snapshot(&self) -> Vec<Observed> {
        self.steps.lock().unwrap().clone()
    }
}

impl LocalWriteProbe for Recorder {
    fn observe(&self, step: &LocalWriteStep<'_>) {
        let observed = match *step {
            LocalWriteStep::FileSynced(path) => Observed::FileSynced(path.to_path_buf()),
            LocalWriteStep::DirSynced(path) => Observed::DirSynced(path.to_path_buf()),
            LocalWriteStep::Linked { dest, .. } | LocalWriteStep::Renamed { dest, .. } => {
                Observed::Published(dest.to_path_buf())
            }
            LocalWriteStep::DirCreated(_) | LocalWriteStep::FileWritten(_) => return,
        };
        self.steps.lock().unwrap().push(observed);
    }
}

fn ends_with(path: &Path, suffix: &str) -> bool {
    let text = path.to_string_lossy();
    text.ends_with(suffix)
}

#[tokio::test]
async fn a_wal_commit_syncs_file_contents_and_each_parent_dir_once() {
    let dir = tempfile::tempdir().unwrap();
    let recorder = Arc::new(Recorder::default());
    let probe: Arc<dyn LocalWriteProbe> = recorder.clone();
    let store =
        DatabaseStore::new(ObjectStoreClient::local_fs_with_probe(dir.path(), probe).unwrap());
    let h1 = store
        .commit_manifest(&manifest(1, None))
        .await
        .unwrap()
        .unwrap();
    store
        .put_wal_file("wal/00000000000000a1.parquet", pattern(200, 1))
        .await
        .unwrap();
    let h2 = store
        .commit_manifest(&manifest(2, Some(h1)))
        .await
        .unwrap()
        .unwrap();

    recorder.clear();
    store
        .put_wal_file("wal/00000000000000a2.parquet", pattern(300, 2))
        .await
        .unwrap();
    store
        .put_wal_file("wal/00000000000000a2.patch.nrmx", pattern(150, 3))
        .await
        .unwrap();
    let m3 = manifest(3, Some(h2));
    let h3 = store.commit_manifest(&m3).await.unwrap().unwrap();
    assert_eq!(h3, m3.sha256().unwrap());

    let steps = recorder.snapshot();
    let file_syncs: Vec<PathBuf> = steps
        .iter()
        .filter_map(|s| match s {
            Observed::FileSynced(p) => Some(p.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(file_syncs.len(), 3, "{steps:?}");
    assert!(file_syncs
        .iter()
        .any(|p| ends_with(p, "wal/00000000000000a2.parquet#1")));
    assert!(file_syncs
        .iter()
        .any(|p| ends_with(p, "wal/00000000000000a2.patch.nrmx#1")));
    assert!(file_syncs
        .iter()
        .any(|p| ends_with(p, "manifests/00000000000000000003.json#1")));
    assert!(!file_syncs.iter().any(|p| ends_with(p, "_head.json#1")));

    let dir_syncs: Vec<PathBuf> = steps
        .iter()
        .filter_map(|s| match s {
            Observed::DirSynced(p) => Some(p.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(dir_syncs.len(), 2, "{steps:?}");
    assert!(ends_with(&dir_syncs[0], "/wal"));
    assert!(ends_with(&dir_syncs[1], "/manifests"));

    assert!(steps
        .iter()
        .any(|s| matches!(s, Observed::Published(p) if ends_with(p, "_head.json"))));
}

#[tokio::test]
async fn a_manifest_staged_before_its_wal_file_links_after_the_wal_directory_sync() {
    let dir = tempfile::tempdir().unwrap();
    let recorder = Arc::new(Recorder::default());
    let probe: Arc<dyn LocalWriteProbe> = recorder.clone();
    let store =
        DatabaseStore::new(ObjectStoreClient::local_fs_with_probe(dir.path(), probe).unwrap());
    let h1 = store
        .commit_manifest(&manifest(1, None))
        .await
        .unwrap()
        .unwrap();
    let m2 = manifest(2, Some(h1));
    let prepared = store.prepare_manifest(m2.clone()).unwrap();

    recorder.clear();
    let staged = store.stage_manifest(&prepared).await.unwrap();
    assert!(store
        .client()
        .get_opt(&layout::manifest_path(tx(2)))
        .await
        .unwrap()
        .is_none());
    store
        .put_wal_file("wal/00000000000000a1.parquet", pattern(200, 1))
        .await
        .unwrap();
    let h2 = store.publish_manifest(&prepared, staged).await.unwrap();
    assert_eq!(h2, Some(m2.sha256().unwrap()));
    store.sync_published(tx(2)).await.unwrap();

    let steps = recorder.snapshot();
    let at = |want: &dyn Fn(&Observed) -> bool| steps.iter().position(want).unwrap();
    let manifest_synced = at(
        &|s| matches!(s, Observed::FileSynced(p) if ends_with(p, "manifests/00000000000000000002.json#1")),
    );
    let wal_linked = at(
        &|s| matches!(s, Observed::Published(p) if ends_with(p, "wal/00000000000000a1.parquet")),
    );
    let wal_dir_synced = at(&|s| matches!(s, Observed::DirSynced(p) if ends_with(p, "/wal")));
    let manifest_linked = at(
        &|s| matches!(s, Observed::Published(p) if ends_with(p, "manifests/00000000000000000002.json")),
    );
    let manifests_dir_synced =
        at(&|s| matches!(s, Observed::DirSynced(p) if ends_with(p, "/manifests")));
    assert!(manifest_synced < wal_linked, "{steps:?}");
    assert!(wal_linked < wal_dir_synced, "{steps:?}");
    assert!(wal_dir_synced < manifest_linked, "{steps:?}");
    assert!(manifest_linked < manifests_dir_synced, "{steps:?}");
    assert_eq!(
        store.read_manifest(tx(2)).await.unwrap().1,
        m2.sha256().unwrap()
    );
}

#[tokio::test]
async fn a_discarded_staged_manifest_leaves_no_file() {
    let dir = tempfile::tempdir().unwrap();
    let store = DatabaseStore::new(ObjectStoreClient::local_fs(dir.path()).unwrap());
    let h1 = store
        .commit_manifest(&manifest(1, None))
        .await
        .unwrap()
        .unwrap();
    let prepared = store.prepare_manifest(manifest(2, Some(h1))).unwrap();
    let staged = store.stage_manifest(&prepared).await.unwrap();
    assert_eq!(store.client().list_staged().await.unwrap().len(), 1);
    store.client().discard_staged(staged).await;
    assert!(store.client().list_staged().await.unwrap().is_empty());
    assert!(store
        .client()
        .get_opt(&layout::manifest_path(tx(2)))
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn best_effort_writes_never_sync_files_or_directories() {
    let dir = tempfile::tempdir().unwrap();
    let recorder = Arc::new(Recorder::default());
    let probe: Arc<dyn LocalWriteProbe> = recorder.clone();
    let client = ObjectStoreClient::local_fs_with_probe(dir.path(), probe).unwrap();
    recorder.clear();
    client
        .put_overwrite_best_effort("_head.json", Bytes::from_static(b"{\"tx\":4}"))
        .await
        .unwrap();
    client
        .put_if_absent_best_effort("views/00000000000000000004.json", Bytes::from_static(b"{}"))
        .await
        .unwrap();
    let steps = recorder.snapshot();
    assert!(
        steps.iter().all(|s| matches!(s, Observed::Published(_))),
        "{steps:?}"
    );
    assert_eq!(
        client.get("_head.json").await.unwrap(),
        Bytes::from_static(b"{\"tx\":4}")
    );
    assert_eq!(
        client.get("views/00000000000000000004.json").await.unwrap(),
        Bytes::from_static(b"{}")
    );
}

#[tokio::test]
async fn make_durable_syncs_each_file_and_coalesces_the_parent_directory() {
    let dir = tempfile::tempdir().unwrap();
    let recorder = Arc::new(Recorder::default());
    let probe: Arc<dyn LocalWriteProbe> = recorder.clone();
    let client = ObjectStoreClient::local_fs_with_probe(dir.path(), probe).unwrap();
    client
        .put_if_absent("changes/seed.parquet", Bytes::from_static(b"seed"))
        .await
        .unwrap();
    client
        .put_overwrite_best_effort("changes/1.parquet", Bytes::from_static(b"one"))
        .await
        .unwrap();
    client
        .put_overwrite_best_effort("changes/2.parquet", Bytes::from_static(b"two"))
        .await
        .unwrap();
    recorder.clear();
    let paths = vec![
        "changes/1.parquet".to_owned(),
        "changes/2.parquet".to_owned(),
    ];
    client.make_durable(&paths).await.unwrap();
    let steps = recorder.snapshot();
    let files: Vec<PathBuf> = steps
        .iter()
        .filter_map(|s| match s {
            Observed::FileSynced(p) => Some(p.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(files.len(), 2, "{steps:?}");
    assert!(files.iter().any(|p| ends_with(p, "changes/1.parquet")));
    assert!(files.iter().any(|p| ends_with(p, "changes/2.parquet")));
    let dirs: Vec<PathBuf> = steps
        .iter()
        .filter_map(|s| match s {
            Observed::DirSynced(p) => Some(p.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(dirs.len(), 1, "{steps:?}");
    assert!(ends_with(&dirs[0], "/changes"));
    ObjectStoreClient::in_memory("db")
        .unwrap()
        .make_durable(&paths)
        .await
        .unwrap();
}

#[tokio::test]
async fn read_view_rebuilds_from_manifest_when_the_stored_view_is_missing_or_damaged() {
    let store = mem_store();
    let hashes = commit_chain(&store, 1).await;
    let mut m = manifest(2, Some(hashes[0]));
    m.next.segment_id = 2;
    let h2 = m.sha256().unwrap();
    let expected = ViewDocument::from_manifest(&m, h2);
    assert_eq!(store.commit_manifest(&m).await.unwrap(), Some(h2));
    store
        .client()
        .put_overwrite(&layout::view_path(tx(2)), Bytes::from_static(b"{damaged"))
        .await
        .unwrap();
    assert_eq!(store.read_view(tx(2)).await.unwrap(), expected);
    store
        .client()
        .delete(&layout::view_path(tx(2)))
        .await
        .unwrap();
    assert_eq!(store.read_view(tx(2)).await.unwrap(), expected);
    assert_eq!(store.read_view_verified(tx(2)).await.unwrap(), expected);
    assert!(is_missing_object(
        &store.read_view(tx(9)).await.unwrap_err()
    ));
}
