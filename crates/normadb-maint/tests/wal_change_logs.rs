//! Change logs stay recoverable when garbage collection removes their WAL
//! entry: the GC pass makes existing change logs durable and regenerates
//! missing or damaged ones before deleting the WAL files.
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use common::*;
use normadb_canonical::{batches_to_rows, CanonicalFormat, ParquetFormat};
use normadb_maint::{execute_wal_flush, gc_plan, gc_sweep, select_wal_flush_plan, WalFlushTrigger};
use normadb_pack::DomainPack;
use normadb_store::{
    is_missing_object, layout, DatabaseStore, LocalWriteProbe, LocalWriteStep, ObjectStoreClient,
};
use normadb_types::{DbSettings, TimestampUs};
use normadb_write::commit::{create_database, Committer, GroupOp};
use serde_json::json;

#[derive(Debug, Default)]
struct SyncTrace {
    files: Mutex<Vec<PathBuf>>,
    dirs: Mutex<Vec<PathBuf>>,
}

impl SyncTrace {
    fn reset(&self) {
        self.files.lock().unwrap().clear();
        self.dirs.lock().unwrap().clear();
    }

    fn snapshot(&self) -> (Vec<PathBuf>, Vec<PathBuf>) {
        (
            self.files.lock().unwrap().clone(),
            self.dirs.lock().unwrap().clone(),
        )
    }
}

impl LocalWriteProbe for SyncTrace {
    fn observe(&self, step: &LocalWriteStep<'_>) {
        match step {
            LocalWriteStep::FileSynced(path) => {
                self.files.lock().unwrap().push(path.to_path_buf());
            }
            LocalWriteStep::DirSynced(path) => {
                self.dirs.lock().unwrap().push(path.to_path_buf());
            }
            LocalWriteStep::DirCreated(_)
            | LocalWriteStep::FileWritten(_)
            | LocalWriteStep::Linked { .. }
            | LocalWriteStep::Renamed { .. } => {}
        }
    }
}

fn batch(n: usize) -> B {
    let uri = format!("/gc-wal/{n}");
    B::new().node(&uri, "statute_section", json!({})).vp(
        &format!("v{n}"),
        &uri,
        &format!("Rule {n} on wages."),
        json!({}),
    )
}

fn wal_op(b: &B) -> GroupOp {
    GroupOp::new(b.0.clone(), alice())
}

async fn exists(store: &DatabaseStore, path: &str) -> bool {
    match store.client().head(path).await {
        Ok(_) => true,
        Err(e) if is_missing_object(&e) => false,
        Err(e) => panic!("{e:?}"),
    }
}

fn rows_of(bytes: &bytes::Bytes) -> Vec<normadb_canonical::ChangeRow> {
    let batches = ParquetFormat::new().scan(bytes, None, None).unwrap();
    batches_to_rows(&batches).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn gc_makes_change_logs_durable_before_collecting_wal_entries() {
    let dir = tempfile::tempdir().unwrap();
    let trace = Arc::new(SyncTrace::default());
    let probe: Arc<dyn LocalWriteProbe> = trace.clone();
    let client = ObjectStoreClient::local_fs_with_probe(dir.path(), probe).unwrap();
    let store = Arc::new(DatabaseStore::new(client));
    let pack = DomainPack::parse(LEGAL).unwrap();
    let settings = DbSettings {
        retention_secs: 0,
        grace_secs: 0,
        ..DbSettings::default()
    };
    create_database(&store, &pack, Some(settings), "creator")
        .await
        .unwrap();
    let committer = Committer::start(Arc::clone(&store), "writer-1")
        .await
        .unwrap();
    let first = committer.commit_wal_batch(wal_op(&batch(0))).await.unwrap();
    let second = committer.commit_wal_batch(wal_op(&batch(1))).await.unwrap();
    let third = committer.commit_wal_batch(wal_op(&batch(2))).await.unwrap();
    let first_path = layout::change_path(first.tx);
    let second_path = layout::change_path(second.tx);
    let third_path = layout::change_path(third.tx);
    let first_original = store.client().get(&first_path).await.unwrap();
    let second_original = store.client().get(&second_path).await.unwrap();
    let third_original = store.client().get(&third_path).await.unwrap();
    let first_rows = rows_of(&first_original);
    assert!(!first_rows.is_empty());
    assert!(first_rows.iter().all(|r| r.tx == first.tx));

    store.client().delete(&first_path).await.unwrap();
    store
        .client()
        .put_overwrite(&second_path, bytes::Bytes::from_static(b"not parquet"))
        .await
        .unwrap();
    let before_flush = store.read_head(None).await.unwrap().0;
    let wal_files: BTreeSet<String> = before_flush
        .wal
        .iter()
        .flat_map(|w| w.files().map(|f| f.path))
        .collect();
    assert!(!wal_files.is_empty());
    let flush =
        select_wal_flush_plan(&before_flush, WalFlushTrigger::Force, TimestampUs::now()).unwrap();
    execute_wal_flush(&committer, &flush).await.unwrap();
    assert!(store.read_head(None).await.unwrap().0.wal.is_empty());

    let now = TimestampUs::now();
    let plan = gc_plan(&store, now).await.unwrap();
    for f in &wal_files {
        assert!(plan.plan.files.contains(f), "{f} not planned");
    }
    trace.reset();
    let sweep = gc_sweep(&store, now, false).await.unwrap();
    for f in &wal_files {
        assert!(sweep.deleted.contains(f), "{f} not deleted");
        assert!(!exists(&store, f).await, "{f} still exists");
    }

    let first_after = store.client().get(&first_path).await.unwrap();
    let second_after = store.client().get(&second_path).await.unwrap();
    let third_after = store.client().get(&third_path).await.unwrap();
    assert_eq!(first_after, first_original, "regenerated bytes differ");
    assert_eq!(second_after, second_original, "repaired bytes differ");
    assert_eq!(third_after, third_original);
    assert_eq!(rows_of(&first_after), first_rows);

    let (files, dirs) = trace.snapshot();
    let synced: BTreeSet<PathBuf> = files.into_iter().collect();
    for path in [&first_path, &second_path, &third_path] {
        assert!(synced.iter().any(|p| p.ends_with(path)), "{synced:?}");
    }
    let changes_dir = dir.path().join("changes");
    assert_eq!(dirs.len(), 1, "{dirs:?}");
    assert_eq!(dirs[0], changes_dir);
}
