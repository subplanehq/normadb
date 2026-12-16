//! Live crash-recovery test (Law 8): acknowledged mutations survive a
//! forced `normad` termination (`SIGKILL` on Unix), the explicit local cache
//! directory is deleted, and a fresh process replays the pre-crash
//! `EvidencePack` byte-for-byte from `file://` storage.
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use common::*;
use serde_json::json;
use tokio::net::TcpStream;

const MUTATIONS: [(&str, &str, &str); 3] = [
    (TS1, "v1", T_ORIG),
    (TS2, "v2", T_OVERTIME),
    (
        TS3,
        "v3",
        "Rest breaks of thirty minutes are due after six hours.",
    ),
];

struct Server {
    child: Option<Child>,
    addr: SocketAddr,
}

impl Server {
    fn kill_now(mut self) -> ExitStatus {
        let mut child = self.child.take().expect("running server child");
        child.kill().expect("SIGKILL normad");
        child.wait().expect("wait for normad")
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn normad_bin() -> PathBuf {
    std::env::var_os("NORMAD_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_normad")))
}

fn free_listen_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind an ephemeral port")
        .local_addr()
        .expect("ephemeral address")
}

fn init_database(bin: &Path, dir: &Path, storage_url: &str) {
    let pack = dir.join("legal.pack.toml");
    std::fs::write(&pack, LEGAL).unwrap();
    let out = Command::new(bin)
        .arg("init")
        .arg("--storage")
        .arg(storage_url)
        .arg("--pack")
        .arg(&pack)
        .env("NORMAD_LOG", "warn")
        .output()
        .expect("run normad init");
    assert!(
        out.status.success(),
        "normad init failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn write_auth_file(dir: &Path) -> PathBuf {
    let auth = dir.join("tokens.toml");
    std::fs::write(
        &auth,
        concat!(
            "[[tokens]]\n",
            "token = \"alice-token\"\n",
            "principal = \"alice\"\n",
            "principal_class = \"human\"\n",
            "databases = [\"*\"]\n",
            "permissions = [\"read\", \"write\", \"review\", \"admin\", \"erase\", \"audit\"]\n",
        ),
    )
    .unwrap();
    auth
}

fn spawn_server(
    bin: &Path,
    storage_url: &str,
    auth_file: &Path,
    cache_dir: &Path,
    config_path: &Path,
) -> Server {
    let cache_path = cache_dir.to_str().expect("cache directory path is UTF-8");
    let quoted = serde_json::to_string(cache_path).expect("encode cache directory path");
    std::fs::write(config_path, format!("ring_dir = {quoted}\n")).unwrap();
    let addr = free_listen_addr();
    let child = Command::new(bin)
        .arg("serve")
        .arg("--config")
        .arg(config_path)
        .arg("--listen")
        .arg(addr.to_string())
        .arg("--auth-file")
        .arg(auth_file)
        .arg("--db")
        .arg(format!("law={storage_url}"))
        .env("NORMAD_LOG", "warn")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn normad serve");
    Server {
        child: Some(child),
        addr,
    }
}

async fn wait_healthy(server: &mut Server) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let child = server.child.as_mut().expect("running server child");
        let exited = child.try_wait().expect("poll normad");
        assert!(exited.is_none(), "normad exited early: {exited:?}");
        if TcpStream::connect(server.addr).await.is_ok() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "normad did not listen on {}",
            server.addr
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let health = Client::new(server.addr, None).get("/v1/healthz").await;
    assert_eq!(
        health.status,
        200,
        "{}",
        String::from_utf8_lossy(&health.body)
    );
}

async fn perform_mutations(alice: &Client) -> (Vec<u64>, Vec<u64>) {
    let mut txs = Vec::with_capacity(MUTATIONS.len());
    let mut version_ids = Vec::with_capacity(MUTATIONS.len());
    for (uri, version_ref, text) in MUTATIONS {
        let body = json!({
            "nodes": [tnode(uri)],
            "versions": [tversion(
                version_ref,
                uri,
                text,
                "2020-01-01",
                Some("2019-12-01"),
            )],
            "passages": [tpassage(version_ref, text)],
        });
        let resp = alice.post("/v1/db/law/mutate", &body).await;
        let out = resp.ok(200);
        let tx = out["tx"].as_u64().unwrap();
        assert_eq!(resp.tx(), tx, "mutate response tx differs: {out}");
        assert_eq!(out["idempotent_replay"], false, "{out}");
        txs.push(tx);
        version_ids.push(out["assigned"]["versions"][version_ref].as_u64().unwrap());
    }
    for pair in txs.windows(2) {
        assert!(
            pair[1] > pair[0],
            "acknowledged tx order is not increasing: {txs:?}"
        );
    }
    (txs, version_ids)
}

async fn assert_mutations_visible(alice: &Client, txs: &[u64], version_ids: &[u64]) {
    let head = alice.get("/v1/db/law/head").await.ok(200);
    let head_tx = head["tx"].as_u64().unwrap();
    for tx in txs {
        assert!(
            head_tx >= *tx,
            "acknowledged tx {tx} is missing from the restarted head {head_tx}"
        );
    }
    let uris: Vec<&str> = MUTATIONS.into_iter().map(|(uri, _, _)| uri).collect();
    let lookup = alice
        .post(
            "/v1/db/law/lookup",
            &json!({
                "as_of": "2024-03-01",
                "assertion_cutoff": null,
                "lifecycle": ["proposed", "verified"],
                "include_text": true,
                "uris": uris,
            }),
        )
        .await
        .ok(200);
    let results = lookup["results"].as_array().unwrap();
    assert_eq!(results.len(), MUTATIONS.len(), "{lookup}");
    for (i, &(uri, _, text)) in MUTATIONS.iter().enumerate() {
        let result = &lookup["results"][i];
        assert_eq!(result["node"]["uri"], uri, "{lookup}");
        let versions = result["versions"].as_array().unwrap();
        assert_eq!(versions.len(), 1, "{lookup}");
        assert_eq!(
            versions[0]["version_id"].as_u64(),
            Some(version_ids[i]),
            "{lookup}"
        );
        assert_eq!(versions[0]["text"], text, "{lookup}");
        assert_eq!(versions[0]["lifecycle"], "proposed", "{lookup}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn acknowledged_mutations_and_replay_survive_sigkill_without_local_cache() {
    let dir = tempfile::tempdir().unwrap();
    let bin = normad_bin();
    let storage_url = format!("file://{}", dir.path().join("db").display());
    init_database(&bin, dir.path(), &storage_url);
    let auth = write_auth_file(dir.path());

    let cache1 = dir.path().join("cache-1");
    let config1 = dir.path().join("serve-1.toml");
    let mut server = spawn_server(&bin, &storage_url, &auth, &cache1, &config1);
    wait_healthy(&mut server).await;
    assert!(
        cache1.is_dir(),
        "the explicit local cache directory was not created"
    );
    let alice = Client::new(server.addr, Some("alice-token"));

    let (acked_txs, version_ids) = perform_mutations(&alice).await;
    let query_body = json!({
        "query": {"text": "wages employers"},
        "as_of": "2024-03-01",
        "lifecycle": ["proposed", "verified"],
        "retrieval": {"collapse_variants": false},
    });
    let query_resp = alice.post("/v1/db/law/query", &query_body).await;
    let pack = query_resp.ok(200);
    let pack_bytes = query_resp.body;
    assert!(
        !pack["items"].as_array().unwrap().is_empty(),
        "the pre-crash query returned no items: {pack}"
    );
    let query_tx = pack["context"]["tx"].as_u64().unwrap();
    assert!(
        query_tx >= *acked_txs.last().unwrap(),
        "the query does not include every acknowledged mutation: {pack}"
    );
    let audit_record = json!({
        "request": query_body,
        "token": pack["replay"]["token"].clone(),
        "expect_result_sha256": pack["result_sha256"].clone(),
    });

    let status = server.kill_now();
    assert!(
        !status.success(),
        "a forced kill must not exit successfully: {status}"
    );
    std::fs::remove_dir_all(&cache1).unwrap();
    assert!(!cache1.exists(), "the local cache directory still exists");

    let cache2 = dir.path().join("cache-2");
    std::fs::create_dir(&cache2).unwrap();
    assert!(
        std::fs::read_dir(&cache2).unwrap().next().is_none(),
        "the fresh cache directory must be empty"
    );
    let config2 = dir.path().join("serve-2.toml");
    let mut server = spawn_server(&bin, &storage_url, &auth, &cache2, &config2);
    wait_healthy(&mut server).await;
    let alice = Client::new(server.addr, Some("alice-token"));

    assert_mutations_visible(&alice, &acked_txs, &version_ids).await;
    let replay_resp = alice.post("/v1/db/law/replay", &audit_record).await;
    let replay = replay_resp.ok(200);
    assert_eq!(replay["match"], true, "{replay}");
    assert_eq!(
        replay["result_sha256"].as_str(),
        pack["result_sha256"].as_str(),
        "the replay result hash differs: {replay}"
    );
    let mut replay_pack = replay;
    let removed_match = replay_pack
        .as_object_mut()
        .expect("the replay response is a JSON object")
        .remove("match");
    assert_eq!(removed_match, Some(json!(true)));
    let replay_bytes = normadb_types::jcs::to_jcs_bytes(&replay_pack).unwrap();
    assert_eq!(
        replay_bytes, pack_bytes,
        "the replayed EvidencePack is not byte-identical to the pre-crash pack"
    );
}
