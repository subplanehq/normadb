//! Shared fixtures for the HTTP tests: a minimal HTTP/1.1 client over a
//! real TCP socket, token setups and server start-up helpers.
#![allow(
    dead_code,
    unreachable_pub,
    missing_docs,
    reason = "shared by several test binaries; each uses a different subset, so `expect` would be unfulfilled in some"
)]
#![allow(
    clippy::missing_panics_doc,
    clippy::must_use_candidate,
    reason = "shared test fixtures, not a public API; not every binary trips each lint"
)]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

pub mod schema;

use std::future::Future;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use normad::{AuthConfig, NormadApp, RunningServer, ServerConfig, StaticTokenEntry};
use normadb_types::Permission;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub const LEGAL: &str = include_str!("../../../../packs/legal.pack.toml");

/// A response.
#[derive(Debug)]
pub struct Resp {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Resp {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    pub fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|e| {
            panic!(
                "body is not JSON ({e}): {:?}",
                String::from_utf8_lossy(&self.body)
            )
        })
    }

    pub fn tx(&self) -> u64 {
        self.header("x-normadb-tx")
            .expect("x-normadb-tx header")
            .parse()
            .expect("numeric x-normadb-tx")
    }

    /// The error code of an error envelope.
    pub fn code(&self) -> String {
        let v = self.json();
        v["error"]["code"]
            .as_str()
            .unwrap_or_else(|| panic!("not an error envelope: {v}"))
            .to_owned()
    }

    /// Asserts the status and returns the JSON body.
    #[track_caller]
    pub fn ok(&self, status: u16) -> Value {
        assert_eq!(
            self.status,
            status,
            "unexpected status; body: {}",
            String::from_utf8_lossy(&self.body)
        );
        if self.body.is_empty() {
            Value::Null
        } else {
            self.json()
        }
    }
}

fn decode_chunked(mut b: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let Some(pos) = b.windows(2).position(|w| w == b"\r\n") else {
            return out;
        };
        let size_line = std::str::from_utf8(&b[..pos]).unwrap_or("0");
        let size =
            usize::from_str_radix(size_line.split(';').next().unwrap_or("0").trim(), 16).unwrap();
        b = &b[pos + 2..];
        if size == 0 {
            return out;
        }
        out.extend_from_slice(&b[..size]);
        b = &b[size + 2..];
    }
}

/// Sends one request on a fresh connection.
pub async fn request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    content_type: Option<&str>,
    body: &[u8],
) -> Resp {
    request_with(addr, method, path, token, content_type, &[], body).await
}

/// [`request`] with extra request headers.
pub async fn request_with(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    content_type: Option<&str>,
    extra: &[(&str, &str)],
    body: &[u8],
) -> Resp {
    let mut s = TcpStream::connect(addr).await.expect("connect");
    let mut head = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    if let Some(t) = token {
        head.push_str(&format!("Authorization: Bearer {t}\r\n"));
    }
    if let Some(ct) = content_type {
        head.push_str(&format!("Content-Type: {ct}\r\n"));
    }
    for (k, v) in extra {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str("\r\n");
    s.write_all(head.as_bytes()).await.unwrap();
    s.write_all(body).await.unwrap();
    let mut raw = Vec::new();
    s.read_to_end(&mut raw).await.unwrap();
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("response head");
    let head = String::from_utf8_lossy(&raw[..split]).to_string();
    let mut lines = head.split("\r\n");
    let status: u16 = lines
        .next()
        .unwrap()
        .split(' ')
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let headers: Vec<(String, String)> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_owned()))
        .collect();
    let mut body = raw[split + 4..].to_vec();
    if headers
        .iter()
        .any(|(k, v)| k == "transfer-encoding" && v.contains("chunked"))
    {
        body = decode_chunked(&body);
    }
    Resp {
        status,
        headers,
        body,
    }
}

/// A client bound to a server and a token.
#[derive(Clone, Debug)]
pub struct Client {
    pub addr: SocketAddr,
    pub token: Option<String>,
}

impl Client {
    pub fn new(addr: SocketAddr, token: Option<&str>) -> Self {
        Self {
            addr,
            token: token.map(str::to_owned),
        }
    }

    pub fn as_(&self, token: &str) -> Self {
        Self::new(self.addr, Some(token))
    }

    pub async fn get(&self, path: &str) -> Resp {
        request(self.addr, "GET", path, self.token.as_deref(), None, b"").await
    }

    pub async fn delete(&self, path: &str) -> Resp {
        request(self.addr, "DELETE", path, self.token.as_deref(), None, b"").await
    }

    pub async fn send_json(&self, method: &str, path: &str, body: &Value) -> Resp {
        let b = serde_json::to_vec(body).unwrap();
        request(
            self.addr,
            method,
            path,
            self.token.as_deref(),
            Some("application/json"),
            &b,
        )
        .await
    }

    /// Sends `body` as JSON with extra request headers.
    pub async fn send_with(
        &self,
        method: &str,
        path: &str,
        body: &Value,
        extra: &[(&str, &str)],
    ) -> Resp {
        let b = serde_json::to_vec(body).unwrap();
        request_with(
            self.addr,
            method,
            path,
            self.token.as_deref(),
            Some("application/json"),
            extra,
            &b,
        )
        .await
    }

    pub async fn post(&self, path: &str, body: &Value) -> Resp {
        self.send_json("POST", path, body).await
    }

    /// Posts a write under `key`, [`resent`] while the server refuses it
    /// with a 503 carrying `Retry-After`.
    pub async fn post_keyed(&self, path: &str, body: &Value, key: &str) -> Resp {
        let header = [("Idempotency-Key", key)];
        resent(|| self.send_with("POST", path, body, &header)).await
    }

    pub async fn patch(&self, path: &str, body: &Value) -> Resp {
        self.send_json("PATCH", path, body).await
    }

    pub async fn put_raw(&self, path: &str, content_type: &str, body: &[u8]) -> Resp {
        request(
            self.addr,
            "PUT",
            path,
            self.token.as_deref(),
            Some(content_type),
            body,
        )
        .await
    }

    /// Polls a batch until it is committed or rejected.
    pub async fn wait_batch(&self, db: &str, id: &str) -> Value {
        for _ in 0..1200 {
            let s = self.get(&format!("/v1/db/{db}/batches/{id}")).await.ok(200);
            match s["state"].as_str() {
                Some("committed" | "rejected") => return s,
                _ => tokio::time::sleep(Duration::from_millis(25)).await,
            }
        }
        panic!("batch {id} did not finish");
    }
}

/// How long [`resent`] keeps resending a refused request.
const RESEND_DEADLINE: Duration = Duration::from_secs(60);

/// Sends a request again after the advertised wait while the server
/// refuses it with a 503 carrying `Retry-After`, as a client of the
/// protocol does, until [`RESEND_DEADLINE`]. A server under the tests'
/// short fence timing bounds each fenced write far below a loaded disk's
/// fsync latency, so any write it fences may be refused that way; only a
/// request whose repeat is harmless (keyed, or idempotent) is resent.
pub async fn resent<F, Fut>(send: F) -> Resp
where
    F: Fn() -> Fut,
    Fut: Future<Output = Resp>,
{
    let deadline = Instant::now() + RESEND_DEADLINE;
    loop {
        let resp = send().await;
        let wait = resp
            .header("retry-after")
            .filter(|_| resp.status == 503)
            .and_then(|s| s.parse().ok());
        match wait {
            Some(secs) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_secs(secs)).await;
            }
            _ => return resp,
        }
    }
}

/// [`committed`] on a server under the tests' short fence timing: each
/// step is [`resent`], and a batch whose commit is rejected `unavailable`
/// (a fenced write outlived its bound; nothing of it is committed) runs
/// again from a new batch, until [`RESEND_DEADLINE`].
pub async fn committed_resent(c: &Client, db: &str, tables: &[(&str, Vec<Value>)]) -> Value {
    let deadline = Instant::now() + RESEND_DEADLINE;
    loop {
        let producer = serde_json::json!({"producer": "http-test"});
        let batches = format!("/v1/db/{db}/batches");
        let id = resent(|| c.post(&batches, &producer)).await.ok(201)["batch_id"]
            .as_str()
            .unwrap()
            .to_owned();
        for (t, rows) in tables {
            let path = format!("/v1/db/{db}/batches/{id}/records/{t}");
            let body = ndjson(rows);
            resent(|| c.put_raw(&path, "application/x-ndjson", &body))
                .await
                .ok(200);
        }
        let commit = format!("/v1/db/{db}/batches/{id}/commit");
        let empty = serde_json::json!({});
        resent(|| c.post(&commit, &empty)).await.ok(202);
        let st = c.wait_batch(db, &id).await;
        let transient = st["state"] == "rejected" && st["error"]["code"] == "unavailable";
        if !(transient && Instant::now() < deadline) {
            assert_eq!(st["state"], "committed", "{st}");
            return st;
        }
    }
}

pub fn token(
    token: &str,
    principal: &str,
    labels: &[&str],
    dbs: &[&str],
    perms: &[Permission],
) -> StaticTokenEntry {
    StaticTokenEntry {
        token: token.to_owned(),
        principal: principal.to_owned(),
        principal_class: "human".to_owned(),
        labels: labels.iter().map(|s| (*s).to_owned()).collect(),
        databases: dbs.iter().map(|s| (*s).to_owned()).collect(),
        permissions: perms.to_vec(),
        grants: Vec::new(),
    }
}

pub const ALL_PERMS: [Permission; 6] = [
    Permission::Read,
    Permission::Write,
    Permission::Review,
    Permission::Admin,
    Permission::Erase,
    Permission::Audit,
];

/// The standard token set: `alice` (everything), `bob` and `carol`
/// (read + review), `reader` (read), `writer` (read + write), `outsider`
/// (everything on another database).
pub fn standard_tokens() -> Vec<StaticTokenEntry> {
    vec![
        token("alice-token", "alice", &[], &["*"], &ALL_PERMS),
        token(
            "bob-token",
            "bob",
            &[],
            &["law"],
            &[Permission::Read, Permission::Review],
        ),
        token(
            "carol-token",
            "carol",
            &[],
            &["law"],
            &[Permission::Read, Permission::Review],
        ),
        token("reader-token", "reader", &[], &["law"], &[Permission::Read]),
        token(
            "writer-token",
            "writer",
            &[],
            &["law"],
            &[Permission::Read, Permission::Write],
        ),
        token("outsider-token", "outsider", &[], &["other"], &ALL_PERMS),
    ]
}

pub fn static_config(tokens: Vec<StaticTokenEntry>) -> ServerConfig {
    ServerConfig {
        auth: AuthConfig::Static {
            tokens,
            tokens_file: None,
        },
        ..ServerConfig::default()
    }
}

/// A delete fence in milliseconds, for tests that delete databases: a
/// `DELETE` with `delete_data` waits its horizon of 800 ms.
pub fn quick_fence() -> normadb_store::FenceTiming {
    normadb_store::FenceTiming {
        permit: Duration::from_millis(150),
        write_bound: Duration::from_millis(600),
        slack: Duration::from_millis(50),
    }
}

/// Starts a server on an ephemeral port.
pub async fn start(config: ServerConfig) -> RunningServer {
    let app = NormadApp::new(config).await.expect("app");
    app.serve("127.0.0.1:0".parse().unwrap())
        .await
        .expect("serve")
}

/// Creates database `name` with the legal pack as alice.
pub async fn create_legal(c: &Client, name: &str, storage_url: Option<&str>) -> Value {
    let mut body = serde_json::json!({"name": name, "pack_toml": LEGAL});
    if let Some(u) = storage_url {
        body["storage_url"] = Value::String(u.to_owned());
    }
    c.as_("alice-token")
        .post("/v1/databases", &body)
        .await
        .ok(201)
}

/// Rows as NDJSON.
pub fn ndjson(rows: &[Value]) -> Vec<u8> {
    let mut out = Vec::new();
    for r in rows {
        out.extend(serde_json::to_vec(r).unwrap());
        out.push(b'\n');
    }
    out
}

/// `nodes` rows as a Parquet file (uri, kind, scope).
pub fn nodes_parquet(rows: &[(&str, &str, &str)]) -> Vec<u8> {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, StringArray};
    use arrow::record_batch::RecordBatch;

    let col = |i: usize| -> ArrayRef {
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| match i {
                    0 => r.0,
                    1 => r.1,
                    _ => r.2,
                })
                .collect::<Vec<_>>(),
        ))
    };
    let batch =
        RecordBatch::try_from_iter([("uri", col(0)), ("kind", col(1)), ("scope", col(2))]).unwrap();
    let mut buf = Vec::new();
    {
        let mut w = parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
    }
    buf
}

pub fn source(uri: &str) -> Value {
    serde_json::json!({"uri": uri, "producer": "http-test", "producer_version": "1.0"})
}

/// Writes `value` to `$NORMAD_DUMP_DIR/<name>.json` when the variable is set
/// (used to check responses against the published JSON Schemas).
pub fn dump(name: &str, value: &Value) {
    if let Some(dir) = std::env::var_os("NORMAD_DUMP_DIR") {
        let path = std::path::Path::new(&dir).join(format!("{name}.json"));
        std::fs::write(path, serde_json::to_vec_pretty(value).unwrap()).unwrap();
    }
}

/// Opens a batch on `db`, uploads `tables` as NDJSON, commits it and waits
/// for the final status (committed or rejected).
pub async fn run_batch(c: &Client, db: &str, tables: &[(&str, Vec<Value>)]) -> Value {
    let id = c
        .post(
            &format!("/v1/db/{db}/batches"),
            &serde_json::json!({"producer": "http-test"}),
        )
        .await
        .ok(201)["batch_id"]
        .as_str()
        .unwrap()
        .to_owned();
    for (t, rows) in tables {
        c.put_raw(
            &format!("/v1/db/{db}/batches/{id}/records/{t}"),
            "application/x-ndjson",
            &ndjson(rows),
        )
        .await
        .ok(200);
    }
    let r = c
        .post(
            &format!("/v1/db/{db}/batches/{id}/commit"),
            &serde_json::json!({}),
        )
        .await;
    assert_eq!(r.status, 202, "{}", String::from_utf8_lossy(&r.body));
    c.wait_batch(db, &id).await
}

/// `run_batch` that must commit.
pub async fn committed(c: &Client, db: &str, tables: &[(&str, Vec<Value>)]) -> Value {
    let st = run_batch(c, db, tables).await;
    assert_eq!(st["state"], "committed", "{st}");
    st
}

/// A `/reviews` body approving every `(type, id)` target and applying the
/// resulting lifecycle changes.
pub fn approvals(targets: &[(&str, u64)]) -> Value {
    let reviews: Vec<Value> = targets
        .iter()
        .map(|(t, id)| {
            serde_json::json!({"target": {"type": t, "id": id}, "verdict": "approve",
                               "note": "checked against the gazette"})
        })
        .collect();
    serde_json::json!({"reviews": reviews, "apply": true})
}

/// Two distinct humans (`bob`, `carol`) approve every `(type, id)` target,
/// which verifies statute versions and negative edges under the legal pack.
pub async fn approve_all(anon: &Client, db: &str, targets: &[(&str, u64)]) -> Value {
    let body = approvals(targets);
    anon.as_("bob-token")
        .post(&format!("/v1/db/{db}/reviews"), &body)
        .await
        .ok(200);
    let out = anon
        .as_("carol-token")
        .post(&format!("/v1/db/{db}/reviews"), &body)
        .await
        .ok(200);
    for t in out["targets"].as_array().unwrap() {
        assert_eq!(t["verified"], true, "{out}");
    }
    out
}

pub const TS1: &str = "/us/ny/lab/s201";
pub const TS2: &str = "/us/ny/lab/s202";
pub const TS3: &str = "/us/ny/lab/s203";
pub const TS4: &str = "/us/ny/lab/s204";
pub const T_ORIG: &str = "Employers shall pay wages monthly to every employee.";
pub const T_AMEND: &str = "Employers shall pay wages weekly to every employee.";
pub const T_OVERTIME: &str = "Overtime wages are paid at time and a half.";
pub const T_REPEAL: &str = "Section 202 is repealed.";
pub const T_BREAKS: &str = "Rest breaks of thirty minutes are due after six hours.";

/// A statute version row `[from, to)` asserted on `asserted` (`None`:
/// unknown), proposed at tier `machine`.
pub fn tversion(r: &str, node: &str, text: &str, from: &str, asserted: Option<&str>) -> Value {
    let mut state = serde_json::json!({"valid_from": from, "tier": "machine"});
    if let Some(a) = asserted {
        state["asserted_at"] = Value::String(a.to_owned());
    }
    serde_json::json!({"ref": r, "node": node, "variant": "en", "text": text,
                       "source": source(&format!("https://example.org{node}")),
                       "state": state})
}

/// A void version row: no text, no passages.
pub fn tvoid(r: &str, node: &str, from: &str, asserted: &str) -> Value {
    serde_json::json!({"ref": r, "node": node, "variant": "en", "void": true,
                       "source": source(&format!("https://example.org{node}/repeal")),
                       "state": {"valid_from": from, "asserted_at": asserted, "tier": "machine"}})
}

/// The one passage of a version row.
pub fn tpassage(r: &str, text: &str) -> Value {
    serde_json::json!({"version": {"ref": r}, "seq": 0, "byte_start": 0, "byte_len": text.len()})
}

pub fn tnode(uri: &str) -> Value {
    serde_json::json!({"uri": uri, "kind": "statute_section", "scope": "us/ny"})
}

/// The motivating amendment, loaded over HTTP into database `law`.
#[derive(Debug, Default)]
pub struct Amendment {
    /// `/s201` as enacted: `[2020-01-01, ∞)`, published 2019-12-01.
    pub v1: u64,
    /// `/s201` as amended: `[2024-01-01, ∞)`, published 2024-12-01.
    pub v2: u64,
    /// `/s202`: `[2000-01-01, ∞)`, published 1999-12-01.
    pub vs2: u64,
    /// `/s203`, the repealing section.
    pub vs3: u64,
    /// `special_rule_of` `/s202 → /s201`, `[2000-01-01, 2024-01-01)`,
    /// asserted 1999-12-01, end asserted 2024-12-01.
    pub e1: u64,
    /// `repeals` `/s203 → /s202`, from 2024-02-01, asserted 2024-01-15.
    pub e2: u64,
    /// Every uploaded `(table, rows)` and the final batch statuses, for
    /// schema checks.
    pub uploads: Vec<(String, Vec<Value>)>,
    pub statuses: Vec<Value>,
}

/// Loads the motivating amendment as four batches plus reviews.
pub async fn seed_amendment(anon: &Client) -> Amendment {
    let alice = anon.as_("alice-token");
    let mut out = Amendment::default();
    let b1: Vec<(&str, Vec<Value>)> = vec![
        ("nodes", vec![tnode(TS1), tnode(TS2), tnode(TS3)]),
        (
            "versions",
            vec![
                tversion("v1", TS1, T_ORIG, "2020-01-01", Some("2019-12-01")),
                tversion("vs2", TS2, T_OVERTIME, "2000-01-01", Some("1999-12-01")),
                tversion("vs3", TS3, T_REPEAL, "2024-02-01", Some("2024-01-15")),
            ],
        ),
        (
            "passages",
            vec![
                tpassage("v1", T_ORIG),
                tpassage("vs2", T_OVERTIME),
                tpassage("vs3", T_REPEAL),
            ],
        ),
        (
            "edges",
            vec![
                serde_json::json!({"ref": "e1", "kind": "special_rule_of", "src": TS2, "dst": TS1,
                    "source": source("https://example.org/edges"),
                    "state": {"valid_from": "2000-01-01", "asserted_at": "1999-12-01",
                              "tier": "machine"}}),
                serde_json::json!({"ref": "e2", "kind": "repeals", "src": TS3, "dst": TS2,
                    "severity": 255,
                    "evidence": {"version": {"ref": "vs3"}, "byte_start": 0,
                                 "byte_len": T_REPEAL.len()},
                    "source": source("https://example.org/edges/repeal"),
                    "state": {"valid_from": "2024-02-01", "asserted_at": "2024-01-15",
                              "tier": "machine"}}),
            ],
        ),
    ];
    let st = committed(&alice, "law", &b1).await;
    let id = |kind: &str, r: &str| st["assigned"][kind][r].as_u64().unwrap();
    out.v1 = id("versions", "v1");
    out.vs2 = id("versions", "vs2");
    out.vs3 = id("versions", "vs3");
    out.e1 = id("edges", "e1");
    out.e2 = id("edges", "e2");
    out.statuses.push(st);
    approve_all(
        anon,
        "law",
        &[
            ("version", out.v1),
            ("version", out.vs2),
            ("version", out.vs3),
            ("edge", out.e1),
            ("edge", out.e2),
        ],
    )
    .await;

    let b2: Vec<(&str, Vec<Value>)> = vec![
        (
            "versions",
            vec![tversion(
                "v2",
                TS1,
                T_AMEND,
                "2024-01-01",
                Some("2024-12-01"),
            )],
        ),
        ("passages", vec![tpassage("v2", T_AMEND)]),
    ];
    let st = committed(&alice, "law", &b2).await;
    out.v2 = st["assigned"]["versions"]["v2"].as_u64().unwrap();
    out.statuses.push(st);
    approve_all(anon, "law", &[("version", out.v2)]).await;

    let b3: Vec<(&str, Vec<Value>)> = vec![(
        "state_changes",
        vec![serde_json::json!({"target": {"type": "edge", "id": out.e1},
            "set": {"valid_to": "2024-01-01", "end_asserted_at": "2024-12-01"}})],
    )];
    let st = committed(&alice, "law", &b3).await;
    out.statuses.push(st);

    for batch in [b1, b2, b3] {
        for (t, rows) in batch {
            out.uploads.push((t.to_owned(), rows));
        }
    }
    out
}

/// A query for `text` on some nodes, optionally with a cutoff (`Some(None)`
/// sends an explicit `null`).
pub fn tquery(text: &str, as_of: &str, cutoff: Option<Option<&str>>, nodes: &[&str]) -> Value {
    let mut q = serde_json::json!({"query": {"text": text}, "as_of": as_of,
                                   "retrieval": {"collapse_variants": false}});
    if !nodes.is_empty() {
        q["filter"] = serde_json::json!({ "nodes": nodes });
    }
    if let Some(c) = cutoff {
        q["assertion_cutoff"] = c.map_or(Value::Null, |d| Value::String(d.to_owned()));
    }
    q
}

/// The version IDs of an `EvidencePack`'s items, in rank order.
pub fn item_ids(pack: &Value) -> Vec<u64> {
    pack["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["version"]["version_id"].as_u64().unwrap())
        .collect()
}
