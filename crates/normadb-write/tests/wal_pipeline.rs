//! Pipelined group commit on a `file://` store: with a full group queued,
//! the next group is planned and written while the previous group's last
//! directory sync runs, yet an operation is answered only once its commit
//! is durable, commits land in submission order, and a failed sync in a
//! later group never costs an acknowledged commit. Groups of
//! [`SMALL_GROUP`] operations keep the queue full so the pipeline runs.
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use common::*;
use normadb_pack::DomainPack;
use normadb_store::{
    layout, verify_bytes, DatabaseStore, LocalWriteProbe, LocalWriteStep, ObjectStoreClient,
};
use normadb_types::{BatchId, ErrorCode, Tx};
use normadb_write::commit::{create_database, Committer, GroupCommitter, GroupConfig, GroupOp};
use serde_json::json;

const CLIENTS: usize = 12;
const OPS_PER_CLIENT: usize = 6;
const SMALL_GROUP: usize = 4;

#[derive(Debug, Default)]
struct Unsynced {
    entries: BTreeSet<PathBuf>,
    contents: BTreeSet<PathBuf>,
    published_early: Vec<(Tx, PathBuf)>,
}

fn manifest_tx(path: &Path) -> Option<Tx> {
    let name = path.file_name()?.to_str()?;
    let dir = path.parent()?.file_name()?.to_str()?;
    layout::parse_manifest_tx(&format!("{dir}/{name}"))
}

impl Unsynced {
    fn apply(&mut self, step: &LocalWriteStep<'_>) {
        match *step {
            LocalWriteStep::DirCreated(dir) => {
                self.entries.insert(dir.to_path_buf());
            }
            LocalWriteStep::FileWritten(file) => {
                self.entries.insert(file.to_path_buf());
                self.contents.insert(file.to_path_buf());
            }
            LocalWriteStep::FileSynced(file) => {
                self.contents.remove(file);
            }
            LocalWriteStep::Linked { staged, dest } => {
                if let Some(tx) = manifest_tx(dest) {
                    if let Some(named) = self.unsynced_before_publishing(tx) {
                        self.published_early.push((tx, named));
                    }
                }
                self.entries.insert(dest.to_path_buf());
                if self.contents.contains(staged) {
                    self.contents.insert(dest.to_path_buf());
                }
            }
            LocalWriteStep::Renamed { staged, dest } => {
                self.entries.insert(dest.to_path_buf());
                if self.contents.remove(staged) {
                    self.contents.insert(dest.to_path_buf());
                }
            }
            LocalWriteStep::DirSynced(dir) => {
                self.entries.retain(|e| e.parent() != Some(dir));
            }
        }
    }

    fn unsynced_before_publishing(&self, tx: Tx) -> Option<PathBuf> {
        self.entries
            .iter()
            .find(|p| {
                manifest_tx(p).is_some_and(|t| t < tx)
                    || (p.parent().and_then(Path::file_name) == Some(layout::WAL.as_ref())
                        && !p.to_string_lossy().contains('#'))
            })
            .cloned()
    }

    fn unsynced_manifest_at_or_below(&self, tx: Tx) -> Option<Tx> {
        self.entries
            .iter()
            .chain(&self.contents)
            .filter_map(|p| manifest_tx(p))
            .filter(|t| *t <= tx)
            .min()
    }

    fn lose(&self) {
        for file in &self.contents {
            if let Ok(f) = std::fs::OpenOptions::new().write(true).open(file) {
                let len = f.metadata().map(|m| m.len()).unwrap_or(0);
                f.set_len(len / 2).unwrap();
            }
        }
        for entry in self.entries.iter().rev() {
            if entry.is_dir() {
                std::fs::remove_dir_all(entry).unwrap();
            } else if entry.exists() {
                std::fs::remove_file(entry).unwrap();
            }
        }
    }
}

#[derive(Debug, Default)]
struct Disk {
    state: Mutex<Unsynced>,
    syncs: AtomicU64,
    dies_at_sync: AtomicU64,
    slow_manifest_dir: AtomicBool,
}

impl Disk {
    fn arm(&self, dies_at_sync: Option<u64>) {
        self.syncs.store(0, Ordering::SeqCst);
        self.dies_at_sync
            .store(dies_at_sync.unwrap_or(0), Ordering::SeqCst);
    }

    fn unsynced_manifest_at_or_below(&self, tx: Tx) -> Option<Tx> {
        self.state.lock().unwrap().unsynced_manifest_at_or_below(tx)
    }
}

impl LocalWriteProbe for Disk {
    fn observe(&self, step: &LocalWriteStep<'_>) {
        self.state.lock().unwrap().apply(step);
    }

    fn before_sync(&self, path: &Path) -> std::io::Result<()> {
        if self.slow_manifest_dir.load(Ordering::SeqCst)
            && path.file_name() == Some(layout::MANIFESTS.as_ref())
        {
            std::thread::sleep(std::time::Duration::from_millis(15));
        }
        let n = self.syncs.fetch_add(1, Ordering::SeqCst) + 1;
        let dies_at = self.dies_at_sync.load(Ordering::SeqCst);
        if dies_at != 0 && n >= dies_at {
            return Err(std::io::Error::other("injected sync failure"));
        }
        Ok(())
    }
}

fn section(client: usize, n: usize) -> B {
    let uri = format!("/pipeline/{client}/{n}");
    B::new().node(&uri, "section", json!({})).version(
        "v",
        &uri,
        &format!("Section {client}.{n}."),
        json!({}),
    )
}

#[derive(Clone, Debug)]
struct Acked {
    client: usize,
    batch: BatchId,
    tx: Tx,
    submitted_at: u64,
    acked_at: u64,
}

struct Run {
    acked: Vec<Acked>,
    failed: Vec<ErrorCode>,
    syncs: u64,
}

async fn open(dir: &Path, disk: &Arc<Disk>, max_ops: usize) -> Arc<GroupCommitter> {
    let probe: Arc<dyn LocalWriteProbe> = disk.clone();
    let client = ObjectStoreClient::local_fs_with_probe(dir, probe).unwrap();
    let store = Arc::new(DatabaseStore::new(client));
    let pack = DomainPack::parse(KT).unwrap();
    create_database(&store, &pack, None, "creator")
        .await
        .unwrap();
    let committer = Committer::start(Arc::clone(&store), "writer-1")
        .await
        .unwrap();
    let config = GroupConfig {
        max_ops,
        ..GroupConfig::default()
    };
    Arc::new(GroupCommitter::with_config(
        Arc::new(committer),
        config,
        None,
    ))
}

async fn run_clients(group: &Arc<GroupCommitter>, disk: &Arc<Disk>, check_acks: bool) -> Run {
    let clock = Arc::new(AtomicU64::new(0));
    let mut tasks = Vec::with_capacity(CLIENTS);
    for client in 0..CLIENTS {
        let group = Arc::clone(group);
        let disk = Arc::clone(disk);
        let clock = Arc::clone(&clock);
        tasks.push(tokio::spawn(async move {
            let mut acked = Vec::new();
            let mut failed = Vec::new();
            for n in 0..OPS_PER_CLIENT {
                let b = section(client, n);
                let submitted_at = clock.fetch_add(1, Ordering::SeqCst);
                match group.submit(GroupOp::new(b.0.clone(), alice())).await {
                    Ok(o) => {
                        let acked_at = clock.fetch_add(1, Ordering::SeqCst);
                        if check_acks {
                            assert_eq!(
                                disk.unsynced_manifest_at_or_below(o.tx),
                                None,
                                "batch {} answered at tx {} before the manifests up to it were durable",
                                o.batch_id,
                                o.tx
                            );
                        }
                        assert!(!o.idempotent_replay);
                        acked.push(Acked {
                            client,
                            batch: b.id(),
                            tx: o.tx,
                            submitted_at,
                            acked_at,
                        });
                    }
                    Err(e) => failed.push(e.code()),
                }
            }
            (acked, failed)
        }));
    }
    let mut run = Run {
        acked: Vec::new(),
        failed: Vec::new(),
        syncs: 0,
    };
    for t in tasks {
        let (acked, failed) = t.await.unwrap();
        run.acked.extend(acked);
        run.failed.extend(failed);
    }
    run.syncs = disk.syncs.load(Ordering::SeqCst);
    run
}

async fn committed_batches(dir: &Path) -> BTreeMap<BatchId, Tx> {
    let store = DatabaseStore::new(ObjectStoreClient::local_fs(dir).unwrap());
    let head = store
        .find_head_tx(None)
        .await
        .unwrap()
        .expect("the setup commits a manifest");
    store.verify_chain(Tx::MIN, head).await.unwrap();
    let mut out = BTreeMap::new();
    for t in 1..=head.get() {
        let tx = Tx::new(t).unwrap();
        let (m, _) = store.read_manifest(tx).await.unwrap();
        for file in m.files() {
            let stored = store
                .client()
                .get(&file.path)
                .await
                .and_then(|b| verify_bytes(&file.path, &b, file.size, file.sha256));
            assert!(stored.is_ok(), "tx {tx} names {}: {stored:?}", file.path);
        }
        for b in m.batches {
            assert!(out.insert(b.clone(), tx).is_none(), "batch {b} twice");
        }
    }
    out
}

async fn run_once(
    max_ops: usize,
    dies_at_sync: Option<u64>,
    check_acks: bool,
) -> (Run, BTreeMap<BatchId, Tx>) {
    let dir = tempfile::tempdir().unwrap();
    let disk = Arc::new(Disk::default());
    let group = open(dir.path(), &disk, max_ops).await;
    disk.arm(dies_at_sync);
    let run = run_clients(&group, &disk, check_acks).await;
    Arc::try_unwrap(group)
        .expect("every client finished")
        .shutdown()
        .await;
    disk.state.lock().unwrap().lose();
    let committed = committed_batches(dir.path()).await;
    (run, committed)
}

fn assert_acked_survive(run: &Run, committed: &BTreeMap<BatchId, Tx>, label: &str) {
    for a in &run.acked {
        assert_eq!(
            committed.get(&a.batch),
            Some(&a.tx),
            "{label}: acknowledged batch {} of client {} at tx {} lost to power loss",
            a.batch,
            a.client,
            a.tx
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipelined_groups_answer_only_durable_commits_in_submission_order() {
    for max_ops in [SMALL_GROUP, GroupConfig::default().max_ops] {
        assert_ordered_and_durable(max_ops).await;
    }
}

async fn assert_ordered_and_durable(max_ops: usize) {
    let (run, committed) = run_once(max_ops, None, true).await;
    assert!(run.failed.is_empty(), "{:?}", run.failed);
    assert_eq!(run.acked.len(), CLIENTS * OPS_PER_CLIENT);
    assert_acked_survive(&run, &committed, &format!("groups of {max_ops}"));
    for x in &run.acked {
        for y in &run.acked {
            if x.acked_at < y.submitted_at {
                assert!(
                    x.tx < y.tx,
                    "batch {} answered at tx {} before batch {} was submitted, which committed at tx {}",
                    x.batch,
                    x.tx,
                    y.batch,
                    y.tx
                );
            }
        }
    }
    let groups: BTreeSet<Tx> = run.acked.iter().map(|a| a.tx).collect();
    assert!(
        groups.len() < run.acked.len(),
        "operations never shared a group commit"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_sync_in_a_later_group_never_loses_an_acknowledged_commit() {
    let (reference, _) = run_once(SMALL_GROUP, None, false).await;
    let total = reference.syncs;
    assert!(total > 8, "only {total} syncs");
    let stride = usize::try_from(total / 12).unwrap().max(1);
    let mut faults_seen = 0;
    for dies_at in (1..=total).step_by(stride) {
        let (run, committed) = run_once(SMALL_GROUP, Some(dies_at), false).await;
        assert_acked_survive(&run, &committed, &format!("disk died at sync {dies_at}"));
        for code in &run.failed {
            assert_eq!(*code, ErrorCode::Unavailable, "disk died at sync {dies_at}");
        }
        if !run.failed.is_empty() {
            faults_seen += 1;
        }
    }
    assert!(faults_seen > 0, "no injected fault reached a client");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_manifest_is_published_before_its_predecessor_is_durable() {
    let dir = tempfile::tempdir().unwrap();
    let disk = Arc::new(Disk::default());
    let group = open(dir.path(), &disk, SMALL_GROUP).await;
    disk.arm(None);
    disk.slow_manifest_dir.store(true, Ordering::SeqCst);
    let run = run_clients(&group, &disk, false).await;
    assert!(run.failed.is_empty(), "{:?}", run.failed);
    let early = disk.state.lock().unwrap().published_early.clone();
    assert!(
        early.is_empty(),
        "manifests published before a predecessor or a WAL file they name was durable: {early:?}"
    );
}
