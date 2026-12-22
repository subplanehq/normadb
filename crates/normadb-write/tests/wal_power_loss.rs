//! Power loss during a write-ahead log commit on a `file://` store: a child
//! commits through the WAL and a probe stops it after every durable and
//! best-effort write step. Once it is gone, every effect it had not synced
//! is dropped. The reopened store must expose either the last acknowledged commit or that
//! commit plus the single in-flight one, with every file the manifest names
//! durable and every view and change log readable. A rollback syncs its
//! change log beside its WAL files, so how many steps a run takes varies by
//! the directory syncs they share.
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeSet;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

use common::*;
use normadb_pack::DomainPack;
use normadb_store::{
    verify_bytes, DatabaseStore, LocalWriteProbe, LocalWriteStep, ObjectStoreClient, ViewDocument,
};
use normadb_types::{CommitKind, NormaError, Tx};
use normadb_write::build::segment::load_wal_data;
use normadb_write::build::DatabaseSnapshot;
use normadb_write::commit::{create_database, read_change_rows, Committer, GroupOp};
use serde_json::json;

const CHILD_DIR_ENV: &str = "NORMADB_WAL_POWER_LOSS_DIR";
const CHILD_CUT_ENV: &str = "NORMADB_WAL_POWER_LOSS_CUT";
const CHILD_TEST: &str = "wal_power_loss_child";
const CUT_EXIT_CODE: i32 = 86;
const ACK_MARKER: &str = "wal-power-loss-ack=";
const BASELINE_MARKER: &str = "wal-power-loss-baseline=";
const STEPS_MARKER: &str = "wal-power-loss-steps=";
const LOST_CONTENT_MARKER: &str = "wal-power-loss-content=";
const LOST_ENTRY_MARKER: &str = "wal-power-loss-entry=";
const COMMITS: u64 = 4;

#[derive(Debug, Default)]
struct Unsynced {
    armed: bool,
    steps: u64,
    cut_after: Option<u64>,
    entries: BTreeSet<PathBuf>,
    contents: BTreeSet<PathBuf>,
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

    fn report(&self) {
        for file in &self.contents {
            report(&format!("{LOST_CONTENT_MARKER}{}", file.display()));
        }
        for entry in &self.entries {
            report(&format!("{LOST_ENTRY_MARKER}{}", entry.display()));
        }
    }
}

#[derive(Debug)]
struct PowerCut {
    state: Mutex<Unsynced>,
}

impl PowerCut {
    fn arm(&self, cut_after: Option<u64>) {
        let mut state = self.state.lock().unwrap();
        state.armed = true;
        state.cut_after = cut_after;
    }

    fn steps(&self) -> u64 {
        self.state.lock().unwrap().steps
    }
}

impl LocalWriteProbe for PowerCut {
    fn observe(&self, step: &LocalWriteStep<'_>) {
        let mut state = self.state.lock().unwrap();
        if !state.armed {
            return;
        }
        state.apply(step);
        state.steps += 1;
        if Some(state.steps) == state.cut_after {
            state.report();
            std::process::exit(CUT_EXIT_CODE);
        }
        drop(state);
    }
}

fn section(n: usize) -> B {
    let uri = format!("/wal-power/{n}");
    B::new().node(&uri, "section", json!({})).version(
        "v",
        &uri,
        &format!("Section {n}."),
        json!({}),
    )
}

fn op(b: &B) -> GroupOp {
    GroupOp::new(b.0.clone(), alice())
}

fn report(line: &str) {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{line}").unwrap();
    out.flush().unwrap();
}

async fn run_workload(dir: &Path, cut_after: Option<u64>) {
    let probe = Arc::new(PowerCut {
        state: Mutex::new(Unsynced::default()),
    });
    let probe_trait: Arc<dyn LocalWriteProbe> = probe.clone();
    let client = ObjectStoreClient::local_fs_with_probe(dir, probe_trait).unwrap();
    let store = Arc::new(DatabaseStore::new(client));
    let pack = DomainPack::parse(KT).unwrap();
    create_database(&store, &pack, None, "creator")
        .await
        .unwrap();
    let committer = Arc::new(
        Committer::start(Arc::clone(&store), "writer-1")
            .await
            .unwrap(),
    );
    let baseline = store
        .find_head_tx(None)
        .await
        .unwrap()
        .expect("the setup commits a manifest")
        .get();
    report(&format!("{BASELINE_MARKER}{baseline}"));
    probe.arm(cut_after);

    let first = committer.commit_wal_batch(op(&section(1))).await.unwrap();
    report(&format!("{ACK_MARKER}1"));
    let vid = first.assigned.versions["v"].get();
    committer
        .commit_wal_batch(op(&B::new().change(
            "version",
            vid,
            json!({"flags_set": ["disputed"]}),
        )))
        .await
        .unwrap();
    report(&format!("{ACK_MARKER}2"));
    let undone = section(2);
    committer.commit_wal_batch(op(&undone)).await.unwrap();
    report(&format!("{ACK_MARKER}3"));
    committer
        .commit_rollback(&[undone.id()], false, "undo", &alice())
        .await
        .unwrap();
    report(&format!("{ACK_MARKER}4"));
    report(&format!("{STEPS_MARKER}{}", probe.steps()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wal_power_loss_child() {
    let Some(dir) = std::env::var_os(CHILD_DIR_ENV) else {
        return;
    };
    let cut_after = std::env::var(CHILD_CUT_ENV)
        .ok()
        .map(|v| v.parse::<u64>().unwrap());
    run_workload(Path::new(&dir), cut_after).await;
}

struct ChildRun {
    code: Option<i32>,
    acked: Vec<u64>,
    baseline: u64,
    steps: Option<u64>,
    lost_contents: Vec<PathBuf>,
    lost_entries: Vec<PathBuf>,
    stderr: String,
}

impl ChildRun {
    fn lose_unsynced(&self) {
        for file in &self.lost_contents {
            if let Ok(f) = std::fs::OpenOptions::new().write(true).open(file) {
                let len = f.metadata().unwrap().len();
                f.set_len(len / 2).unwrap();
            }
        }
        for entry in self.lost_entries.iter().rev() {
            if entry.is_dir() {
                std::fs::remove_dir_all(entry).unwrap();
            } else if entry.exists() {
                std::fs::remove_file(entry).unwrap();
            }
        }
    }
}

fn run_child(dir: &Path, cut_after: Option<u64>) -> ChildRun {
    let mut cmd = Command::new(std::env::current_exe().unwrap());
    cmd.args([CHILD_TEST, "--exact", "--nocapture", "--test-threads=1"])
        .env(CHILD_DIR_ENV, dir)
        .env_remove(CHILD_CUT_ENV);
    if let Some(k) = cut_after {
        cmd.env(CHILD_CUT_ENV, k.to_string());
    }
    let out = cmd.output().unwrap();
    let stdout = String::from_utf8(out.stdout).unwrap();
    let mut acked = Vec::new();
    let mut baseline = None;
    let mut steps = None;
    let mut lost_contents = Vec::new();
    let mut lost_entries = Vec::new();
    for line in stdout.lines() {
        if let Some((_, n)) = line.split_once(ACK_MARKER) {
            acked.push(n.trim().parse().unwrap());
        } else if let Some((_, n)) = line.split_once(BASELINE_MARKER) {
            baseline = Some(n.trim().parse().unwrap());
        } else if let Some((_, n)) = line.split_once(STEPS_MARKER) {
            steps = Some(n.trim().parse().unwrap());
        } else if let Some((_, file)) = line.split_once(LOST_CONTENT_MARKER) {
            lost_contents.push(PathBuf::from(file));
        } else if let Some((_, entry)) = line.split_once(LOST_ENTRY_MARKER) {
            lost_entries.push(PathBuf::from(entry));
        }
    }
    ChildRun {
        code: out.status.code(),
        acked,
        baseline: baseline.expect("the child reports its setup head"),
        steps,
        lost_contents,
        lost_entries,
        stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
    }
}

async fn verify_visible_log(dir: &Path, cut: u64, baseline: u64, acked: &[u64]) {
    let store = DatabaseStore::new(ObjectStoreClient::local_fs(dir).unwrap());
    let head = store
        .find_head_tx(None)
        .await
        .unwrap()
        .expect("the setup commits a manifest");
    let committed = baseline + acked.len() as u64;
    assert!(
        head.get() == committed || head.get() == committed + 1,
        "cut {cut}: head {head}, acknowledged through {committed}"
    );
    store.verify_chain(Tx::MIN, head).await.unwrap();
    for t in 1..=head.get() {
        let tx = Tx::new(t).unwrap();
        let (m, sha) = store.read_manifest(tx).await.unwrap();
        for file in m.files() {
            let stored = store
                .client()
                .get(&file.path)
                .await
                .and_then(|b| verify_bytes(&file.path, &b, file.size, file.sha256));
            assert!(
                stored.is_ok(),
                "cut {cut}: tx {tx} names {}: {stored:?}",
                file.path
            );
        }
        for entry in &m.wal {
            load_wal_data(&store, entry).await.unwrap();
        }
        let view = ViewDocument::from_manifest(&m, sha);
        assert_eq!(store.read_view(tx).await.unwrap(), view, "cut {cut}");
        assert_changes(&store, tx, cut).await;
    }
    if let Some(last) = acked.last() {
        assert!(
            head.get() >= baseline + last,
            "cut {cut}: acknowledged commit {last} missing from head {head}"
        );
    }
    if cut == 0 {
        assert_eq!(acked.len() as u64, COMMITS);
    } else {
        assert!(acked.len() as u64 <= COMMITS);
    }
    let committer = Committer::start(Arc::new(store), "writer-2").await.unwrap();
    let epoch = committer.store().find_head_tx(None).await.unwrap().unwrap();
    assert_changes(committer.store(), epoch, cut).await;
}

async fn assert_changes(store: &DatabaseStore, tx: Tx, cut: u64) {
    let (m, _) = store.read_manifest(tx).await.unwrap();
    let rows = read_change_rows(store, tx, &DatabaseSnapshot::empty(None))
        .await
        .unwrap();
    let rows = rows.unwrap_or_default();
    assert_eq!(
        rows.is_empty(),
        m.batches.is_empty(),
        "cut {cut}: {:?} commit {tx} has changes {rows:?}",
        m.kind
    );
    if m.kind == CommitKind::Rollback {
        assert!(rows.iter().all(|r| r.cause == "rollback"), "cut {cut}");
        assert!(rows.iter().any(|r| r.op == "withdraw"), "cut {cut}");
    }
}

#[test]
fn acknowledged_wal_commits_survive_power_loss_after_every_write_step() {
    if std::env::var_os(CHILD_DIR_ENV).is_some() {
        return;
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let full = tempfile::tempdir().unwrap();
    let run = run_child(full.path(), None);
    assert_eq!(run.code, Some(0), "uninterrupted child failed");
    assert_eq!(run.acked, (1..=COMMITS).collect::<Vec<_>>());
    let steps = run.steps.expect("the child reports its step count");
    assert!(steps > COMMITS * 8, "only {steps} durable write steps");
    runtime.block_on(verify_visible_log(full.path(), 0, run.baseline, &run.acked));

    for cut in 1..=steps {
        let dir = tempfile::tempdir().unwrap();
        let run = run_child(dir.path(), Some(cut));
        assert!(
            run.code == Some(CUT_EXIT_CODE) || run.steps.is_some_and(|s| s < cut),
            "cut {cut}: the child exited with {:?} after {:?} steps: {}",
            run.code,
            run.steps,
            run.stderr
        );
        run.lose_unsynced();
        runtime.block_on(verify_visible_log(
            dir.path(),
            cut,
            run.baseline,
            &run.acked,
        ));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn wal_commits_reopen_without_local_repair() {
    let dir = tempfile::tempdir().unwrap();
    let run = run_child(dir.path(), None);
    assert_eq!(run.code, Some(0));
    let store = DatabaseStore::new(ObjectStoreClient::local_fs(dir.path()).unwrap());
    let head = store.find_head_tx(None).await.unwrap().unwrap();
    assert_eq!(head.get(), run.baseline + COMMITS);
    let result: Result<(), NormaError> = async {
        let committer = Committer::start(Arc::new(store), "writer-2").await?;
        committer.commit_wal_batch(op(&section(9))).await?;
        Ok(())
    }
    .await;
    result.unwrap();
}
