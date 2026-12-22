//! Power loss on a `file://` store: a child process commits, and a probe
//! stops it after every step of every durable write, first dropping each
//! effect that was not yet synced (directory entries whose directory was
//! not synced since, file contents that were not synced). The reopened
//! store must hold every acknowledged commit, every manifest's files, and
//! still admit exactly one writer per `tx`.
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
use std::sync::Arc;

use bytes::Bytes;
use common::*;
use normadb_store::*;
use normadb_types::{Sha256, Tx};
use parking_lot::Mutex;

const CHILD_DIR_ENV: &str = "NORMADB_POWER_LOSS_DIR";
const CHILD_CUT_ENV: &str = "NORMADB_POWER_LOSS_CUT";
const CHILD_TEST: &str = "power_loss_child";
const CUT_EXIT_CODE: i32 = 86;
const ACK_MARKER: &str = "power-loss-ack=";
const STEPS_MARKER: &str = "power-loss-steps=";
const COMMITS: u64 = 2;
const RACERS: usize = 6;

#[derive(Debug, Default)]
struct Unsynced {
    steps: u64,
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

#[derive(Debug)]
struct PowerCut {
    cut_after: Option<u64>,
    state: Mutex<Unsynced>,
}

impl LocalWriteProbe for PowerCut {
    fn observe(&self, step: &LocalWriteStep<'_>) {
        let mut state = self.state.lock();
        state.apply(step);
        state.steps += 1;
        if Some(state.steps) == self.cut_after {
            state.lose();
            drop(state);
            std::process::exit(CUT_EXIT_CODE);
        }
        drop(state);
    }
}

fn segment_id(n: u64) -> String {
    format!("{n:016x}")
}

fn files_of(n: u64) -> Vec<(String, Bytes)> {
    let seed = u8::try_from(n).unwrap();
    vec![
        (
            format!("segments/{}/canonical/versions.parquet", segment_id(n)),
            pattern(3_000, seed),
        ),
        (
            format!("segments/{}/canonical/edges.parquet", segment_id(n)),
            pattern(2_500, seed.wrapping_add(7)),
        ),
        (
            format!("wal/{}.parquet", segment_id(n)),
            pattern(700, seed.wrapping_add(13)),
        ),
        (
            format!("patches/{}/{:020}.nrmx", segment_id(n), n),
            pattern(500, seed.wrapping_add(17)),
        ),
    ]
}

fn report(line: &str) {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{line}").unwrap();
    out.flush().unwrap();
}

async fn run_workload(dir: &Path, cut_after: Option<u64>) {
    let probe = Arc::new(PowerCut {
        cut_after,
        state: Mutex::new(Unsynced::default()),
    });
    let client = ObjectStoreClient::local_fs_with_probe(dir, Arc::clone(&probe) as _)
        .unwrap()
        .with_multipart_config(small_parts(1_024, 512));
    let store = DatabaseStore::new(client);
    let mut prev: Option<Sha256> = None;
    for n in 1..=COMMITS {
        let mut files = files_of(n).into_iter();
        let (versions, bytes) = files.next().unwrap();
        store.put_segment_file(&versions, bytes).await.unwrap();
        let (edges, bytes) = files.next().unwrap();
        let local = tempfile::tempfile().unwrap();
        (&local).write_all(&bytes).unwrap();
        store
            .put_segment_file_from_file(
                &edges,
                Arc::new(local),
                u64::try_from(bytes.len()).unwrap(),
                Sha256::digest(&bytes),
            )
            .await
            .unwrap();
        let (wal, bytes) = files.next().unwrap();
        store.put_wal_file(&wal, bytes).await.unwrap();
        let (patch, bytes) = files.next().unwrap();
        store.client().put_overwrite(&patch, bytes).await.unwrap();
        let sha = store
            .commit_manifest(&manifest(n, prev))
            .await
            .unwrap()
            .expect("the only writer commits");
        report(&format!("{ACK_MARKER}{n}"));
        prev = Some(sha);
    }
    let steps = probe.state.lock().steps;
    report(&format!("{STEPS_MARKER}{steps}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn power_loss_child() {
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
    steps: Option<u64>,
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
    let mut steps = None;
    for line in stdout.lines() {
        if let Some((_, n)) = line.split_once(ACK_MARKER) {
            acked.push(n.trim().parse().unwrap());
        } else if let Some((_, n)) = line.split_once(STEPS_MARKER) {
            steps = Some(n.trim().parse().unwrap());
        }
    }
    ChildRun {
        code: out.status.code(),
        acked,
        steps,
    }
}

async fn check_after_power_loss(dir: &Path, cut: u64, acked: &[u64]) {
    let store = DatabaseStore::new(ObjectStoreClient::local_fs(dir).unwrap());
    let head = store.find_head_tx(None).await.unwrap().map_or(0, Tx::get);
    let last_acked = acked.last().copied().unwrap_or(0);
    assert!(
        head == last_acked || head == last_acked + 1,
        "cut {cut}: head {head}, last acknowledged {last_acked}"
    );
    let mut prev = None;
    if head > 0 {
        store.verify_chain(tx(1), tx(head)).await.unwrap();
        prev = Some(store.read_manifest(tx(head)).await.unwrap().1);
    }
    for n in 1..=head {
        for (path, bytes) in files_of(n) {
            let size = u64::try_from(bytes.len()).unwrap();
            let stored = store
                .client()
                .get(&path)
                .await
                .and_then(|stored| verify_bytes(&path, &stored, size, Sha256::digest(&bytes)));
            assert!(stored.is_ok(), "cut {cut}: tx {n} names {path}: {stored:?}");
        }
    }
    if head > 0 {
        let prev_of_head = match head {
            1 => None,
            h => Some(store.read_manifest(tx(h - 1)).await.unwrap().1),
        };
        let mut again = manifest(head, prev_of_head);
        again.writer.id = "after-power-loss".into();
        assert_eq!(store.commit_manifest(&again).await.unwrap(), None);
    }
    let mut racers = Vec::with_capacity(RACERS);
    for i in 0..RACERS {
        let racer = DatabaseStore::new(ObjectStoreClient::local_fs(dir).unwrap());
        let mut m = manifest(head + 1, prev);
        m.writer.id = format!("racer-{i}");
        racers.push(tokio::spawn(async move {
            racer.commit_manifest(&m).await.unwrap()
        }));
    }
    let mut winners = 0;
    for r in racers {
        if r.await.unwrap().is_some() {
            winners += 1;
        }
    }
    assert_eq!(
        winners, 1,
        "cut {cut}: create-if-absent admitted {winners} writers"
    );
}

#[test]
fn acknowledged_commits_survive_power_loss_after_every_write_step() {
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
    runtime.block_on(check_after_power_loss(full.path(), 0, &run.acked));

    for cut in 1..=steps {
        let dir = tempfile::tempdir().unwrap();
        let run = run_child(dir.path(), Some(cut));
        assert_eq!(
            run.code,
            Some(CUT_EXIT_CODE),
            "cut {cut}: the child did not stop at the cut"
        );
        runtime.block_on(check_after_power_loss(dir.path(), cut, &run.acked));
    }
}
