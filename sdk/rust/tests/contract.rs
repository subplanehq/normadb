//! Live cross-SDK HTTP contract runner over `conformance/http-contract/fixtures.json`.

#![expect(
    clippy::print_stderr,
    reason = "live contract test reports when normad is missing"
)]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test harness: a failed contract step must abort the test"
)]

use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use normadb_client::{
    byte_len, CompactRequest, CreateDatabaseRequest, DatabaseClient, InlinePassage, InputNode,
    InputState, InputVersion, Lifecycle, LookupRequest, MutateRequest, MutateVersion, NormaClient,
    NormaClientError, QueryRequest, Source, Span, TextRequest, VersionId,
};
use serde::Deserialize;

fn repo() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn normad_bin() -> Option<PathBuf> {
    if let Some(p) = std::env::var_os("NORMAD_BIN") {
        let p = PathBuf::from(p);
        return p.exists().then_some(p);
    }
    let target = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| repo().join("target"));
    let p = target.join("debug").join("normad");
    p.exists().then_some(p)
}

struct Normad {
    child: Child,
    url: String,
    _dir: tempfile::TempDir,
}

impl Drop for Normad {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Normad {
    async fn start() -> Option<Self> {
        let Some(bin) = normad_bin() else {
            eprintln!(
                "skipping http contract: normad not built (cargo build -p normad or set NORMAD_BIN)"
            );
            return None;
        };
        let dir = tempfile::tempdir().unwrap();
        let tokens = r#"[[tokens]]
token = "admin-token"
principal = "alice"
principal_class = "human"
databases = ["*"]
permissions = ["read", "write", "review", "admin", "erase", "audit"]
"#;
        let auth = dir.path().join("tokens.toml");
        std::fs::write(&auth, tokens).unwrap();
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let child = Command::new(&bin)
            .arg("serve")
            .arg("--listen")
            .arg(format!("127.0.0.1:{port}"))
            .arg("--auth-file")
            .arg(&auth)
            .arg("--data-dir")
            .arg(dir.path().join("data"))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap_or_else(|e| panic!("cannot spawn {}: {e}", bin.display()));
        let mut s = Self {
            child,
            url: format!("http://127.0.0.1:{port}"),
            _dir: dir,
        };
        let probe = NormaClient::builder(&s.url)
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(status) = s.child.try_wait().unwrap() {
                panic!("normad exited early: {status}");
            }
            if probe.healthz().await.is_ok_and(|h| h.ok) {
                return Some(s);
            }
            assert!(Instant::now() < deadline, "normad did not become healthy");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn admin(&self) -> NormaClient {
        NormaClient::builder(&self.url)
            .token("admin-token")
            .timeout(Duration::from_secs(60))
            .build()
            .unwrap()
    }
}

#[derive(Deserialize)]
struct Fixture {
    database: String,
    pack_path: String,
    pack_id: String,
    producer: String,
    api_version: String,
    lifecycle: Vec<Lifecycle>,
    as_of: String,
    assertion_cutoff: String,
    seed: Seed,
    query: QueryCase,
    errors: Vec<ErrorCase>,
}

#[derive(Deserialize)]
struct Seed {
    idempotency_key: String,
    node: SeedNode,
    version: SeedVersion,
    passage: SeedPassage,
}

#[derive(Deserialize)]
struct SeedNode {
    uri: String,
    kind: String,
    scope: String,
}

#[derive(Deserialize)]
struct SeedSource {
    uri: String,
    producer: String,
}

#[derive(Deserialize)]
struct SeedVersion {
    #[serde(rename = "ref")]
    reference: String,
    variant: String,
    title: String,
    text: String,
    byte_len: u32,
    valid_from: String,
    asserted_at: String,
    tier: String,
    source: SeedSource,
}

#[derive(Deserialize)]
struct SeedPassage {
    seq: u32,
    byte_start: u32,
    byte_len: u32,
}

#[derive(Deserialize)]
struct QueryCase {
    text: String,
    top_k: u32,
}

#[derive(Deserialize)]
struct ErrorCase {
    operation: String,
    database: String,
    status: u16,
    code: String,
    #[serde(default)]
    segment_ids: Vec<String>,
}

struct SeedOutcome {
    db: DatabaseClient,
    version_id: VersionId,
    state_hash: String,
}

fn expect_api<T: std::fmt::Debug>(result: Result<T, NormaClientError>, status: u16, code: &str) {
    match result {
        Err(e @ NormaClientError::Api { .. }) => {
            assert_eq!(e.status(), Some(status), "{e}");
            assert_eq!(e.code(), code, "{e}");
        }
        other => panic!("expected HTTP {status} {code}, got {other:?}"),
    }
}

async fn create_and_mutate(s: &Normad, fx: &Fixture) -> SeedOutcome {
    let pack_toml = std::fs::read_to_string(repo().join(fx.pack_path.as_str())).expect("pack file");
    let admin = s.admin();
    let created = admin
        .create_database_with(
            &CreateDatabaseRequest::new(fx.database.clone(), pack_toml).start_committer(true),
        )
        .await
        .unwrap();
    assert_eq!(created.name, fx.database);
    assert_eq!(created.pack.id, fx.pack_id);
    let db = admin.database(fx.database.as_str());
    let head_before = db.head().await.unwrap();
    assert!(head_before.tx >= 1);
    assert_eq!(
        head_before.pack.as_ref().map(|p| p.id.as_str()),
        Some(fx.pack_id.as_str())
    );

    let node = &fx.seed.node;
    let version = &fx.seed.version;
    let passage = &fx.seed.passage;
    let state = InputState::tier(version.tier.clone())
        .valid_from(version.valid_from.clone())
        .asserted_at(version.asserted_at.clone());
    let source = Source::new(version.source.uri.clone(), version.source.producer.clone());
    let input = InputVersion::new(node.uri.clone(), version.text.clone(), source, state)
        .with_ref(version.reference.clone())
        .variant(version.variant.clone())
        .title(version.title.clone());
    let inline = InlinePassage {
        seq: Some(passage.seq),
        byte_start: Some(passage.byte_start),
        byte_len: Some(passage.byte_len),
        ..InlinePassage::default()
    };
    let mutation = MutateRequest::new()
        .idempotency_key(fx.seed.idempotency_key.clone())
        .producer(fx.producer.clone())
        .node(InputNode::new(
            node.uri.clone(),
            node.kind.clone(),
            node.scope.clone(),
        ))
        .version(MutateVersion::from(input).passage(inline));
    let first = db.mutate(&mutation).await.unwrap();
    assert!(!first.idempotent_replay);
    assert!(first.tx > head_before.tx);
    let version_id = first.version(&version.reference).unwrap();
    let state_hash = first.state_hashes.version(version_id).unwrap().to_owned();
    let head_after = db.head().await.unwrap();
    assert!(head_after.tx >= first.tx);
    assert!(head_after.tx > head_before.tx);
    let again = db.mutate(&mutation).await.unwrap();
    assert!(again.idempotent_replay);
    assert_eq!(again.tx, first.tx);
    assert_eq!(again.version(&version.reference), Some(version_id));
    assert_eq!(db.head().await.unwrap().tx, head_after.tx);
    SeedOutcome {
        db,
        version_id,
        state_hash,
    }
}

async fn check_reads(fx: &Fixture, seed: &SeedOutcome) {
    let db = &seed.db;
    let node = &fx.seed.node;
    let version = &fx.seed.version;
    let passage = &fx.seed.passage;
    let source = &version.source;
    let looked = db
        .lookup_current(
            &LookupRequest::uris([node.uri.as_str()])
                .as_of(fx.as_of.clone())
                .assertion_cutoff(Some(fx.assertion_cutoff.clone()))
                .lifecycle(fx.lifecycle.clone())
                .include_text(true),
        )
        .await
        .unwrap();
    assert_eq!(looked.context.as_of, fx.as_of);
    assert_eq!(
        looked.context.assertion_cutoff.as_deref(),
        Some(fx.assertion_cutoff.as_str())
    );
    assert_eq!(looked.results.len(), 1);
    let entry = looked.results[0].as_ref().unwrap();
    assert_eq!(entry.node.uri.as_str(), node.uri.as_str());
    assert_eq!(entry.versions.len(), 1);
    let found = &entry.versions[0];
    assert_eq!(found.version.version_id, seed.version_id);
    assert_eq!(found.version.variant.as_str(), version.variant.as_str());
    assert_eq!(found.version.title.as_deref(), Some(version.title.as_str()));
    assert_eq!(
        found.version.valid_from.as_deref(),
        Some(version.valid_from.as_str())
    );
    assert_eq!(
        found.version.asserted_at.as_deref(),
        Some(version.asserted_at.as_str())
    );
    assert_eq!(found.version.lifecycle, Lifecycle::Proposed);
    assert_eq!(found.version.tier.as_deref(), Some(version.tier.as_str()));
    assert_eq!(found.version.source.uri.as_str(), source.uri.as_str());
    assert_eq!(
        found.version.source.producer.as_str(),
        source.producer.as_str()
    );
    assert_eq!(found.state_hash.as_deref(), Some(seed.state_hash.as_str()));
    assert_eq!(found.text.as_deref(), Some(version.text.as_str()));

    let fetched = db
        .text(
            &TextRequest::spans([Span::new(
                seed.version_id,
                passage.byte_start,
                passage.byte_len,
            )])
            .as_of(fx.as_of.clone())
            .assertion_cutoff(Some(fx.assertion_cutoff.clone()))
            .lifecycle(fx.lifecycle.clone()),
        )
        .await
        .unwrap();
    assert_eq!(fetched.context.as_of, fx.as_of);
    assert_eq!(fetched.spans.len(), 1);
    let span = fetched.spans[0].as_ref().unwrap();
    assert_eq!(span.span.version_id, seed.version_id);
    assert_eq!(span.span.byte_start, passage.byte_start);
    assert_eq!(span.span.byte_len, passage.byte_len);
    assert_eq!(span.text.as_str(), version.text.as_str());
    assert_eq!(byte_len(&span.text), version.byte_len);

    let query = QueryRequest::text(fx.query.text.clone())
        .as_of(fx.as_of.clone())
        .assertion_cutoff(Some(fx.assertion_cutoff.clone()))
        .lifecycle(fx.lifecycle.clone())
        .nodes([node.uri.as_str()])
        .top_k(fx.query.top_k);
    let pack = db.query(&query).await.unwrap();
    assert_eq!(pack.normadb, fx.api_version);
    assert_eq!(pack.context.as_of, fx.as_of);
    assert_eq!(
        pack.context.assertion_cutoff.as_deref(),
        Some(fx.assertion_cutoff.as_str())
    );
    assert_eq!(pack.items.len(), 1);
    assert_eq!(pack.items[0].node.uri.as_str(), node.uri.as_str());
    assert_eq!(pack.items[0].version.version_id, seed.version_id);
    assert_eq!(pack.items[0].version.lifecycle, Lifecycle::Proposed);
    let record = db.audit_record(&pack, &query);
    let replay = db.replay_audit(&record).await.unwrap();
    assert_eq!(replay.matches, Some(true));
    assert_eq!(replay.pack.result_sha256, pack.result_sha256);
}

async fn check_errors(s: &Normad, fx: &Fixture) {
    let admin = s.admin();
    for case in &fx.errors {
        let db = admin.database(case.database.as_str());
        match case.operation.as_str() {
            "query" => {
                let query = QueryRequest::text(fx.query.text.clone())
                    .as_of(fx.as_of.clone())
                    .lifecycle(fx.lifecycle.clone());
                expect_api(db.query(&query).await, case.status, case.code.as_str());
            }
            "lookup" => {
                let lookup = LookupRequest::uris([fx.seed.node.uri.as_str()])
                    .as_of(fx.as_of.clone())
                    .lifecycle(fx.lifecycle.clone());
                expect_api(db.lookup(&lookup).await, case.status, case.code.as_str());
            }
            "compact" => {
                let compact = CompactRequest {
                    all: false,
                    segment_ids: case.segment_ids.clone(),
                };
                expect_api(db.compact(&compact).await, case.status, case.code.as_str());
            }
            other => panic!("unknown error operation {other}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn http_contract_fixture() {
    let Some(s) = Normad::start().await else {
        return;
    };
    let raw = std::fs::read_to_string(
        repo()
            .join("conformance")
            .join("http-contract")
            .join("fixtures.json"),
    )
    .expect("contract fixture");
    let fixture: Fixture = serde_json::from_str(&raw).expect("parse contract fixture");
    let seed = create_and_mutate(&s, &fixture).await;
    check_reads(&fixture, &seed).await;
    check_errors(&s, &fixture).await;
}
