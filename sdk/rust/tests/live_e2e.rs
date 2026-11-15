//! Live end-to-end tests against the real `normad` binary.
//!
//! Each test spawns `normad serve` on a free localhost port with a static
//! token file in a temporary directory, then drives the Legal and Clinical
//! reference packs through `NormaClient`. The binary is `$NORMAD_BIN` or
//! `<target>/debug/normad` (built by `cargo build -p normad`, and by
//! `cargo test --workspace`); the tests are skipped when it does not exist.

#![expect(
    clippy::print_stderr,
    reason = "live end-to-end runs report progress on stderr"
)]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use normadb_client::*;
use serde_json::json;

const AS_OF: &str = "2024-03-01";
const ALL_PERMS: &str = r#"["read", "write", "review", "admin", "erase", "audit"]"#;

fn repo() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn normad_bin() -> Option<PathBuf> {
    if let Some(p) = std::env::var_os("NORMAD_BIN") {
        return Some(PathBuf::from(p));
    }
    let target = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| repo().join("target"));
    let p = target.join("debug").join("normad");
    p.exists().then_some(p)
}

fn pack(name: &str) -> String {
    std::fs::read_to_string(repo().join("packs").join(name)).expect("pack file")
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
    /// Starts `normad`, or `None` (skip) when the binary is missing.
    async fn start() -> Option<Self> {
        let Some(bin) = normad_bin() else {
            eprintln!(
                "skipping live e2e: normad not built (cargo build -p normad or set NORMAD_BIN)"
            );
            return None;
        };
        let dir = tempfile::tempdir().unwrap();
        let tokens = [
            ("admin-token", "alice", ALL_PERMS),
            ("bob-token", "bob", r#"["read", "review"]"#),
            ("carol-token", "carol", r#"["read", "review"]"#),
            ("reader-token", "reader", r#"["read"]"#),
        ]
        .iter()
        .map(|(t, p, perms)| {
            format!(
                "[[tokens]]\ntoken = \"{t}\"\nprincipal = \"{p}\"\nprincipal_class = \"human\"\n\
                 databases = [\"*\"]\npermissions = {perms}\n"
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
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

    fn client(&self, token: &str) -> NormaClient {
        NormaClient::builder(&self.url)
            .token(token)
            .timeout(Duration::from_secs(60))
            .build()
            .unwrap()
    }

    fn admin(&self) -> NormaClient {
        self.client("admin-token")
    }

    fn db(&self, token: &str, name: &str) -> DatabaseClient {
        self.client(token)
            .database(name)
            .with_batch_options(BatchOptions {
                poll_interval: Duration::from_millis(20),
                wait_timeout: Duration::from_secs(60),
                ..Default::default()
            })
    }
}

/// A deterministic L2-normalised vector (xorshift + Box-Muller).
fn unit_vector(seed: u32, dim: usize) -> Vec<f32> {
    let mut s = seed.wrapping_mul(2_654_435_761);
    if s == 0 {
        s = 1;
    }
    let mut rnd = || {
        s ^= s << 13;
        s ^= s >> 17;
        s ^= s << 5;
        (f64::from(s) + 1.0) / 4_294_967_297.0
    };
    let v: Vec<f64> = (0..dim)
        .map(|_| (-2.0 * rnd().ln()).sqrt() * (2.0 * std::f64::consts::PI * rnd()).cos())
        .collect();
    let n = v.iter().map(|x| x * x).sum::<f64>().sqrt();
    #[expect(
        clippy::cast_possible_truncation,
        reason = "test values are small and known to fit"
    )]
    v.iter().map(|x| (x / n) as f32).collect()
}

fn blend(a: &[f32], b: &[f32], w: f32) -> Vec<f32> {
    let v: Vec<f32> = a.iter().zip(b).map(|(x, y)| x + w * y).collect();
    let n = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    v.iter().map(|x| x / n).collect()
}

fn span(r: &str, start: u32, len: u32) -> InputSpan {
    InputSpan::new(ItemRef::local(r), start, len)
}

fn any_life<T>(req: T) -> T
where
    T: AnyLife,
{
    req.any_life()
}

/// `lifecycle: [proposed, verified]` on any read request.
trait AnyLife {
    fn any_life(self) -> Self;
}
macro_rules! any_life {
    ($($t:ty),*) => {$(
        impl AnyLife for $t {
            fn any_life(self) -> Self {
                self.lifecycle([Lifecycle::Proposed, Lifecycle::Verified])
            }
        }
    )*};
}
any_life!(QueryRequest, LookupRequest, TextRequest, TraverseRequest);

fn d(s: &str) -> Option<String> {
    Some(s.to_owned())
}

async fn expect_api<T: std::fmt::Debug>(r: Result<T>, status: u16, code: &str) {
    match r {
        Err(e @ NormaClientError::Api { .. }) => {
            assert_eq!(e.status(), Some(status), "{e}");
            assert_eq!(e.code(), code, "{e}");
        }
        other => panic!("expected HTTP {status} {code}, got {other:?}"),
    }
}

/// Approves versions as bob, then carol, until every one is verified (the
/// producer, alice, cannot approve her own).
async fn approve_all(s: &Normad, db: &str, ids: &[u64]) {
    let mut todo: Vec<u64> = ids.to_vec();
    for who in ["bob-token", "carol-token"] {
        if todo.is_empty() {
            return;
        }
        let out = s
            .db(who, db)
            .submit_reviews(&ReviewsRequest {
                reviews: todo
                    .iter()
                    .map(|&id| InputReview::approve(TargetId::version(id)))
                    .collect(),
                apply: true,
            })
            .await
            .unwrap();
        todo = out
            .targets
            .iter()
            .filter(|t| !t.verified)
            .map(|t| t.target_id)
            .collect();
    }
    assert!(todo.is_empty(), "every version verified: {todo:?}");
}

struct TriConfig {
    db: &'static str,
    pack: String,
    dim: usize,
    scope: &'static str,
    /// A node kind with `supersession = true`.
    kind: &'static str,
    neg_uri: &'static str,
    neg_kind: &'static str,
    neg_attrs: &'static [(&'static str, &'static str)],
    neg_edge: &'static str,
    neg_category: u8,
}

#[expect(
    clippy::too_many_lines,
    reason = "end-to-end scenario reads best as one linear script"
)]
async fn tritemporal(s: &Normad, cfg: TriConfig) {
    let created = s
        .admin()
        .create_database(cfg.db, &cfg.pack, None)
        .await
        .unwrap();
    assert_eq!(created.name, cfg.db);
    let db = s.db("admin-token", cfg.db);
    let reader = s.db("reader-token", cfg.db);
    let sec = format!("/tri/{}/amended", cfg.db);
    let rep = format!("/tri/{}/repealed", cfg.db);
    let und = format!("/tri/{}/undated", cfg.db);
    let t_orig = "Original wording: notice of termination shall be given thirty days in advance.";
    let t_amend = "Amended wording: notice of termination shall be given sixty days in advance.";
    let t_rep = "Repealed wording: termination notice may be given orally to the worker.";
    let t_und = "Undated wording: termination notice obligations for seasonal workers.";
    let t_neg = "The authority holds the notice of termination provision unenforceable.";
    let vec = unit_vector(4242, cfg.dim);
    let source = Source::new(format!("https://example.org/{}", cfg.db), "alice");
    let ver = |b: &mut BatchClient,
               r: &str,
               node: &str,
               text: &str,
               st: InputState,
               seed: u32|
     -> Result<()> {
        let v = b.add_version(
            InputVersion::new(node, text, source.clone(), st)
                .with_ref(r)
                .variant("en"),
        )?;
        b.add_passage(
            InputPassage::new(v, 0, 0, byte_len(text))
                .vector("default", blend(&vec, &unit_vector(seed, cfg.dim), 0.3)),
        )
    };
    let m = || InputState::tier("machine");

    let b1 = db
        .with_batch(
            OpenBatchRequest::new("alice").note("original"),
            async |b: &mut BatchClient| {
                b.add_node(InputNode::new(&sec, cfg.kind, cfg.scope))?;
                b.add_node(InputNode::new(&rep, cfg.kind, cfg.scope))?;
                b.add_node(InputNode::new(&und, cfg.kind, cfg.scope))?;
                let mut neg = InputNode::new(cfg.neg_uri, cfg.neg_kind, cfg.scope);
                for (k, v) in cfg.neg_attrs {
                    neg = neg.attr(*k, *v);
                }
                b.add_node(neg)?;
                ver(
                    b,
                    "orig",
                    &sec,
                    t_orig,
                    m().valid_from("2020-01-01").asserted_at("2019-12-01"),
                    1,
                )?;
                ver(
                    b,
                    "rep",
                    &rep,
                    t_rep,
                    m().valid_from("2018-01-01").asserted_at("2017-12-01"),
                    2,
                )?;
                ver(b, "und", &und, t_und, m().valid_from("2018-01-01"), 3)?;
                ver(
                    b,
                    "neg",
                    cfg.neg_uri,
                    t_neg,
                    m().valid_from("2010-01-01").asserted_at("2010-01-01"),
                    4,
                )?;
                b.add_edge(
                    InputEdge::new(
                        cfg.neg_edge,
                        cfg.neg_uri,
                        &sec,
                        source.clone(),
                        m().valid_from("2024-03-01").asserted_at("2024-09-01"),
                    )
                    .with_ref("neg_e")
                    .severity(200)
                    .evidence(span("neg", 0, 20)),
                )?;
                Ok::<_, NormaClientError>(())
            },
        )
        .await
        .unwrap();

    let mut void_ref = String::new();
    let b2 = db
        .with_batch(
            OpenBatchRequest::new("alice").note("amendment"),
            async |b: &mut BatchClient| {
                ver(
                    b,
                    "amend",
                    &sec,
                    t_amend,
                    m().valid_from("2024-01-01").asserted_at("2024-12-01"),
                    5,
                )?;
                let v = b.add_void_version(
                    InputVersion::void(
                        &rep,
                        source.clone(),
                        m().valid_from("2023-01-01").asserted_at("2022-11-15"),
                    )
                    .variant("en"),
                )?;
                let e = b
                    .add_passage(InputPassage::new(v.clone(), 0, 0, 0))
                    .unwrap_err();
                assert!(e.to_string().contains("void version"), "{e}");
                void_ref = v.as_ref_str().unwrap().to_owned();
                Ok::<_, NormaClientError>(())
            },
        )
        .await
        .unwrap();
    let vid = |r: &str| b1.version(r).or_else(|| b2.version(r)).unwrap();
    let (v_orig, v_amend, v_rep, v_void) = (vid("orig"), vid("amend"), vid("rep"), vid(&void_ref));
    let e_neg = b1.edge("neg_e").unwrap();
    approve_all(
        s,
        cfg.db,
        &[v_orig, v_amend, v_rep, v_void, vid("und"), vid("neg")],
    )
    .await;

    let a = "2024-05-01";
    let q = any_life(QueryRequest::text("notice of termination").vector("default", vec.clone()))
        .as_of("2024-05-01")
        .nodes([sec.as_str()]);

    let unb = reader.query(&q).await.unwrap();
    assert_eq!(unb.context.assertion_cutoff, None);
    assert_eq!(unb.omitted.undated_versions, 0);
    assert_eq!(
        unb.items
            .iter()
            .map(|i| i.version.version_id)
            .collect::<Vec<_>>(),
        vec![v_amend]
    );
    let amend = &unb.items[0].version;
    assert_eq!(
        (
            &amend.valid_from,
            &amend.valid_to,
            &amend.asserted_at,
            &amend.effective_from,
            &amend.effective_to
        ),
        (
            &d("2024-01-01"),
            &None,
            &d("2024-12-01"),
            &d("2024-01-01"),
            &None
        )
    );
    let tr0 = &unb.items[0].treatment;
    assert_eq!(tr0.len(), 1);
    assert_eq!(tr0[0].edge_id, e_neg);
    assert_eq!(
        (
            tr0[0].kind.as_str(),
            tr0[0].category,
            &tr0[0].valid_to,
            &tr0[0].asserted_at,
            &tr0[0].end_asserted_at
        ),
        (
            cfg.neg_edge,
            cfg.neg_category,
            &None,
            &d("2024-09-01"),
            &None
        )
    );

    let qb = q.clone().assertion_cutoff(Some(a));
    let bnd = reader.query(&qb).await.unwrap();
    assert_eq!(bnd.context.assertion_cutoff.as_deref(), Some(a));
    assert_eq!(
        bnd.items
            .iter()
            .map(|i| i.version.version_id)
            .collect::<Vec<_>>(),
        vec![v_orig]
    );
    let orig = &bnd.items[0].version;
    assert_eq!(
        (&orig.asserted_at, &orig.effective_from, &orig.effective_to),
        (&d("2019-12-01"), &d("2020-01-01"), &None)
    );
    assert!(bnd.items[0].treatment.is_empty());
    assert_ne!(bnd.request_sha256, unb.request_sha256);

    let early = reader.query(&q.clone().as_of("2023-06-01")).await.unwrap();
    assert_eq!(early.items[0].version.version_id, v_orig);
    assert_eq!(
        (
            &early.items[0].version.effective_from,
            &early.items[0].version.effective_to
        ),
        (&d("2020-01-01"), &d("2024-01-01"))
    );
    assert_eq!(
        early.items[0].version.valid_to, None,
        "valid_to stays as asserted"
    );

    let mut qnull_json = serde_json::to_value(&q).unwrap();
    qnull_json["assertion_cutoff"] = serde_json::Value::Null;
    let qnull: QueryRequest = serde_json::from_value(qnull_json).unwrap();
    let nul = reader.query(&qnull).await.unwrap();
    assert_eq!(nul.request_sha256, unb.request_sha256);
    assert_eq!(nul.result_sha256, unb.result_sha256);

    let uq = q.clone().nodes([sec.as_str(), und.as_str()]);
    let u_unb = reader.query(&uq).await.unwrap();
    assert_eq!(u_unb.omitted.undated_versions, 0);
    assert!(u_unb.items.iter().any(|i| i.node.uri == und));
    let u_bnd = reader
        .query(&uq.clone().assertion_cutoff(Some(a)))
        .await
        .unwrap();
    assert_eq!(u_bnd.omitted.undated_versions, 1);
    assert_eq!(
        u_bnd
            .items
            .iter()
            .map(|i| i.node.uri.as_str())
            .collect::<Vec<_>>(),
        vec![sec.as_str()]
    );
    let u_far = reader
        .query(&uq.clone().assertion_cutoff(Some("2010-01-01")))
        .await
        .unwrap();
    assert_eq!(
        u_far.omitted.undated_versions, 1,
        "counted even when every dated row is after the cutoff"
    );
    assert!(u_far.items.is_empty());

    let rec = db.audit_record(&bnd, &qb);
    assert_eq!(rec.request.read.assertion_cutoff.as_deref(), Some(a));
    let rt: AuditRecord = serde_json::from_str(&serde_json::to_string(&rec).unwrap()).unwrap();
    let rp = reader.replay_audit(&rt).await.unwrap();
    assert_eq!(rp.matches, Some(true));
    assert_eq!(rp.pack.context.assertion_cutoff.as_deref(), Some(a));
    assert_eq!(rp.pack.items[0].version.version_id, v_orig);
    let rp_null = reader
        .replay_audit(&db.audit_record(&nul, &qnull))
        .await
        .unwrap();
    assert_eq!(rp_null.matches, Some(true));
    assert_eq!(rp_null.pack.request_sha256, unb.request_sha256);

    let lk = any_life(
        LookupRequest::uris([sec.as_str()])
            .as_of("2024-05-01")
            .include_text(true),
    );
    let lu = reader.lookup_current(&lk).await.unwrap();
    assert_eq!(lu.context.assertion_cutoff, None);
    let lv = &lu.results[0].as_ref().unwrap().versions;
    assert_eq!(lv.len(), 1);
    assert_eq!(lv[0].version.version_id, v_amend);
    assert_eq!(
        (
            &lv[0].version.asserted_at,
            &lv[0].version.effective_from,
            &lv[0].version.effective_to
        ),
        (&d("2024-12-01"), &d("2024-01-01"), &None)
    );
    assert_eq!(lv[0].text.as_deref(), Some(t_amend));
    let untyped = reader.lookup(&lk).await.unwrap();
    assert!(!untyped.results[0].as_ref().unwrap().versions[0].is_history());
    let lb = reader
        .lookup_current(&lk.clone().assertion_cutoff(Some(a)))
        .await
        .unwrap();
    assert_eq!(lb.context.assertion_cutoff.as_deref(), Some(a));
    let lbv = &lb.results[0].as_ref().unwrap().versions;
    assert_eq!(
        lbv.iter()
            .map(|v| (
                v.version.version_id,
                v.version.effective_from.clone(),
                v.version.effective_to.clone()
            ))
            .collect::<Vec<_>>(),
        vec![(v_orig, d("2020-01-01"), None)]
    );
    let le = reader
        .lookup_current(&lk.clone().as_of("2023-06-01"))
        .await
        .unwrap();
    let lev = &le.results[0].as_ref().unwrap().versions;
    assert_eq!(
        (
            lev[0].version.version_id,
            lev[0].version.effective_to.clone()
        ),
        (v_orig, d("2024-01-01"))
    );

    let hreq = any_life(LookupRequest::uris([sec.as_str(), rep.as_str()]).as_of("2024-05-01"));
    let hu = reader.lookup_history(&hreq).await.unwrap();
    let hu_s = &hu.results[0].as_ref().unwrap().versions;
    assert_eq!(
        hu_s.iter()
            .map(|v| (
                v.version_id,
                v.void,
                v.asserted_at.clone(),
                v.effective.clone()
            ))
            .collect::<Vec<_>>(),
        vec![
            (
                v_orig,
                false,
                d("2019-12-01"),
                vec![EffectiveInterval::new(
                    Some("2020-01-01"),
                    Some("2024-01-01")
                )]
            ),
            (
                v_amend,
                false,
                d("2024-12-01"),
                vec![EffectiveInterval::new(Some("2024-01-01"), None)]
            ),
        ]
    );
    let hu_r = &hu.results[1].as_ref().unwrap().versions;
    assert_eq!(
        hu_r.iter()
            .map(|v| (
                v.version_id,
                v.void,
                v.valid_from.clone(),
                v.effective.clone()
            ))
            .collect::<Vec<_>>(),
        vec![
            (
                v_rep,
                false,
                d("2018-01-01"),
                vec![EffectiveInterval::new(
                    Some("2018-01-01"),
                    Some("2023-01-01")
                )]
            ),
            (
                v_void,
                true,
                d("2023-01-01"),
                vec![EffectiveInterval::new(Some("2023-01-01"), None)]
            ),
        ]
    );
    let untyped = reader.lookup(&hreq.clone().history(true)).await.unwrap();
    assert!(untyped.results[0]
        .as_ref()
        .unwrap()
        .versions
        .iter()
        .all(LookupVersion::is_history));
    let hb = reader
        .lookup_history(&hreq.clone().assertion_cutoff(Some(a)))
        .await
        .unwrap();
    assert_eq!(hb.context.assertion_cutoff.as_deref(), Some(a));
    let hbv = &hb.results[0].as_ref().unwrap().versions;
    assert_eq!(
        hbv.iter()
            .map(|v| (v.version_id, v.effective.clone()))
            .collect::<Vec<_>>(),
        vec![(
            v_orig,
            vec![EffectiveInterval::new(Some("2020-01-01"), None)]
        )]
    );
    let hb_r = reader
        .lookup_history(
            &any_life(LookupRequest::uris([rep.as_str()])).assertion_cutoff(Some("2022-01-01")),
        )
        .await
        .unwrap();
    let hb_rv = &hb_r.results[0].as_ref().unwrap().versions;
    assert_eq!(
        hb_rv
            .iter()
            .map(|v| (v.version_id, v.void, v.effective.clone()))
            .collect::<Vec<_>>(),
        vec![(
            v_rep,
            false,
            vec![EffectiveInterval::new(Some("2018-01-01"), None)]
        )]
    );

    let rq = q.clone().nodes([rep.as_str()]);
    assert!(reader.query(&rq).await.unwrap().items.is_empty());
    let rq_old = reader
        .query(&rq.clone().assertion_cutoff(Some("2022-01-01")))
        .await
        .unwrap();
    assert_eq!(
        rq_old
            .items
            .iter()
            .map(|i| i.version.version_id)
            .collect::<Vec<_>>(),
        vec![v_rep]
    );
    let lr = reader
        .lookup_current(&any_life(
            LookupRequest::uris([rep.as_str()]).as_of("2024-05-01"),
        ))
        .await
        .unwrap();
    assert!(lr.results[0].as_ref().is_none_or(|r| r.versions.is_empty()));

    let sp = Span::new(v_amend, 0, 15);
    let tx_u = reader
        .text(&any_life(TextRequest::spans([sp]).as_of("2024-05-01")))
        .await
        .unwrap();
    assert_eq!(tx_u.context.assertion_cutoff, None);
    assert_eq!(tx_u.spans[0].as_ref().unwrap().text, &t_amend[..15]);
    let tx_b = reader
        .text(
            &any_life(TextRequest::spans([sp, Span::new(v_orig, 0, 15)]).as_of("2024-05-01"))
                .assertion_cutoff(Some(a)),
        )
        .await
        .unwrap();
    assert_eq!(tx_b.context.assertion_cutoff.as_deref(), Some(a));
    assert!(
        tx_b.spans[0].is_none(),
        "the amendment is not asserted by the cutoff"
    );
    assert_eq!(tx_b.spans[1].as_ref().unwrap().text, &t_orig[..15]);

    let trq = any_life(
        TraverseRequest::new(&sec, Direction::In)
            .edge_kinds([cfg.neg_edge])
            .as_of("2024-05-01"),
    );
    let tr_u = reader.traverse(&trq).await.unwrap();
    assert_eq!(tr_u.context.assertion_cutoff, None);
    assert_eq!(
        tr_u.entries.iter().map(|e| e.edge_id).collect::<Vec<_>>(),
        vec![e_neg]
    );
    let st0 = &tr_u.entries[0].state;
    assert_eq!(
        (
            &st0.valid_from,
            &st0.valid_to,
            &st0.asserted_at,
            &st0.end_asserted_at
        ),
        (&d("2024-03-01"), &None, &d("2024-09-01"), &None)
    );
    let tr_b = reader
        .traverse(&trq.clone().assertion_cutoff(Some(a)))
        .await
        .unwrap();
    assert_eq!(tr_b.context.assertion_cutoff.as_deref(), Some(a));
    assert!(tr_b.entries.is_empty());

    db.with_batch(
        OpenBatchRequest::new("alice"),
        async |b: &mut BatchClient| {
            b.add_state_change(InputStateChange::new(
                TargetId::edge(e_neg),
                StatePatchSet {
                    valid_to: "2024-10-01".into(),
                    end_asserted_at: "2025-02-01".into(),
                    ..Default::default()
                },
            ))
        },
    )
    .await
    .unwrap();
    let trq2 = trq.clone().as_of("2024-12-01");
    assert!(reader.traverse(&trq2).await.unwrap().entries.is_empty());
    let tr_end = reader
        .traverse_all(&trq2.clone().assertion_cutoff(Some("2025-01-15")))
        .await
        .unwrap();
    assert_eq!(
        tr_end
            .iter()
            .map(|e| (
                e.edge_id,
                e.state.valid_to.clone(),
                e.state.end_asserted_at.clone()
            ))
            .collect::<Vec<_>>(),
        vec![(e_neg, d("2024-10-01"), d("2025-02-01"))]
    );

    let mut no_note = db
        .open_batch(&OpenBatchRequest::new("alice"))
        .await
        .unwrap();
    no_note
        .add_state_change(InputStateChange::new(
            TargetId::version(v_rep),
            StatePatchSet {
                valid_to: "2023-01-01".into(),
                ..Default::default()
            },
        ))
        .unwrap();
    let rj = no_note.commit_status().await.unwrap();
    assert_eq!(rj.state, BatchState::Rejected);
    let err = rj.error.as_ref().unwrap();
    assert_eq!(err.code, "invariant_violation");
    assert!(
        err.details.iter().any(|d| d.rule.as_deref() == Some("K13")),
        "{err:?}"
    );
    let e = no_note.commit().await.unwrap_err();
    assert!(
        matches!(e, NormaClientError::BatchRejected { .. }) && e.has_rule("K13"),
        "{e}"
    );
    let corr = db
        .with_batch(
            OpenBatchRequest::new("alice"),
            async |b: &mut BatchClient| {
                b.add_correction(
                    TargetId::version(v_rep),
                    StatePatchSet {
                        valid_to: "2023-01-01".into(),
                        ..Default::default()
                    },
                    "valid_to entered open by the extractor",
                    None,
                )
            },
        )
        .await
        .unwrap();
    assert!(corr.tx > b2.tx);
    let rows = db.changes_all(Some(b2.tx)).await.unwrap();
    assert!(
        rows.iter()
            .any(|c| c.op == "correct" && c.entity == "version" && c.id == v_rep),
        "logged as correct"
    );
    let hr = reader
        .lookup_history(&any_life(LookupRequest::uris([rep.as_str()])))
        .await
        .unwrap();
    assert_eq!(
        hr.results[0]
            .as_ref()
            .unwrap()
            .versions
            .iter()
            .map(|v| (v.version_id, v.valid_to.clone()))
            .collect::<Vec<_>>(),
        vec![(v_rep, d("2023-01-01")), (v_void, None)]
    );

    let ended = db
        .with_batch(
            OpenBatchRequest::new("alice"),
            async |b: &mut BatchClient| {
                b.add_edge(
                    InputEdge::new(
                        cfg.neg_edge,
                        cfg.neg_uri,
                        &rep,
                        source.clone(),
                        m().valid_from("2019-01-01")
                            .valid_to("2020-01-01")
                            .asserted_at("2019-01-01")
                            .end_asserted_at("2019-12-15"),
                    )
                    .with_ref("old")
                    .severity(100)
                    .evidence(InputSpan::new(ItemRef::id(vid("neg")), 0, 20)),
                )?;
                Ok::<_, NormaClientError>(())
            },
        )
        .await
        .unwrap();
    let e_old = ended.edge("old").unwrap();
    let tr_old_q = any_life(TraverseRequest::new(&rep, Direction::In).edge_kinds([cfg.neg_edge]));
    let tr_old = reader
        .traverse(&tr_old_q.clone().as_of("2019-06-01"))
        .await
        .unwrap();
    assert_eq!(
        tr_old
            .entries
            .iter()
            .map(|e| (
                e.edge_id,
                e.state.valid_to.clone(),
                e.state.asserted_at.clone(),
                e.state.end_asserted_at.clone()
            ))
            .collect::<Vec<_>>(),
        vec![(e_old, d("2020-01-01"), d("2019-01-01"), d("2019-12-15"))]
    );
    assert!(reader
        .traverse(&tr_old_q.clone().as_of("2020-06-01"))
        .await
        .unwrap()
        .entries
        .is_empty());
    let tr_old_b = reader
        .traverse(
            &tr_old_q
                .clone()
                .as_of("2020-06-01")
                .assertion_cutoff(Some("2019-06-01")),
        )
        .await
        .unwrap();
    assert_eq!(
        tr_old_b
            .entries
            .iter()
            .map(|e| e.edge_id)
            .collect::<Vec<_>>(),
        vec![e_old],
        "an end asserted after the cutoff is ignored"
    );

    let comp = db.compact(&CompactRequest::all()).await.unwrap();
    assert!(comp.compacted);
    assert!(comp.removed_segments.len() >= 2);
    let rep_v = db.verify(None).await.unwrap();
    assert!(rep_v.passed, "{rep_v:?}");
    assert_eq!(
        reader.replay_audit(&rec).await.unwrap().matches,
        Some(true),
        "replay exact after compaction"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn legal_tritemporal() {
    let Some(s) = Normad::start().await else {
        return;
    };
    Box::pin(tritemporal(
        &s,
        TriConfig {
            db: "tri-law",
            pack: pack("legal.pack.toml"),
            dim: 1024,
            scope: "us/ny",
            kind: "statute_section",
            neg_uri: "/tri/j/2024-9",
            neg_kind: "judgment",
            neg_attrs: &[("decision_date", "2024-09-01")],
            neg_edge: "invalidates",
            neg_category: 3,
        },
    ))
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn clinical_tritemporal() {
    let Some(s) = Normad::start().await else {
        return;
    };
    Box::pin(tritemporal(
        &s,
        TriConfig {
            db: "tri-clinic",
            pack: pack("clinical.pack.toml"),
            dim: 768,
            scope: "us",
            kind: "label_section",
            neg_uri: "/tri/comm/2024-9",
            neg_kind: "safety_communication",
            neg_attrs: &[],
            neg_edge: "withdraws",
            neg_category: 1,
        },
    ))
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end scenario reads best as one linear script"
)]
async fn legal_admin_and_errors() {
    let Some(s) = Normad::start().await else {
        return;
    };
    let admin = s.admin();
    assert!(admin.healthz().await.unwrap().ok);
    let ready = admin.readyz().await.unwrap();
    assert!(ready.ok);
    assert_eq!(ready.body["status"], "ready");

    let legal = pack("legal.pack.toml");
    let created = admin
        .create_database("law", &legal, Some(json!({"hidden_context": "flag"})))
        .await
        .unwrap();
    assert_eq!(created.pack.id, "legal");
    let db = s.db("admin-token", "law");
    let reader = s.db("reader-token", "law");
    let head = db.head().await.unwrap();
    assert!(head.tx >= 1);
    assert_eq!(head.pack.as_ref().unwrap().id, "legal");
    assert_eq!(
        db.settings().await.unwrap().settings["hidden_context"],
        "flag"
    );
    assert_eq!(db.pack().await.unwrap().pack.id, "legal");

    let (s1, s2, term) = ("/us/ny/lab/s201", "/us/ny/lab/s202", "/terms/employee");
    let t_main = "An employee shall receive a written wage statement with every payment of wages.";
    let t_def = "In this chapter, \"employee\" means any individual employed by an employer.";
    let at = u32::try_from(t_def.find("\"employee\"").unwrap()).unwrap();
    let dim = 1024;
    let vec_main = unit_vector(201, dim);
    let m = || InputState::tier("machine").valid_from("2000-01-01");
    let src = |u: &str| Source::new(format!("https://example.org{u}"), "alice");
    let seed = db
        .with_batch(
            OpenBatchRequest::new("alice")
                .producer_version("3.1")
                .note("seed"),
            async |b: &mut BatchClient| {
                b.add_node(
                    InputNode::new(s1, "statute_section", "us/ny").attr("instrument", "lab"),
                )?;
                b.add_alias(s1, "/us/ny/labor/201")?;
                b.add_node(InputNode::new(s2, "statute_section", "us/ny"))?;
                b.add_node(InputNode::new(term, "defined_term", "us/ny"))?;
                for (r, node, text, seedv) in [("main", s1, t_main, 0u32), ("def", s2, t_def, 1)] {
                    let v = b.add_version(
                        InputVersion::new(node, text, src(node), m())
                            .with_ref(r)
                            .variant("en"),
                    )?;
                    b.add_passage(InputPassage::new(v.clone(), 0, 0, byte_len(text)))?;
                    let vv = if seedv == 0 {
                        vec_main.clone()
                    } else {
                        unit_vector(1000 + seedv, dim)
                    };
                    b.add_vector(&v, 0, "default", vv)?;
                }
                b.add_edge(
                    InputEdge::new("uses_term", s1, term, src("/edges"), m()).with_ref("uses"),
                )?;
                b.add_edge(
                    InputEdge::new("defined_by", term, s2, src("/edges"), m())
                        .with_ref("defby")
                        .evidence(span("def", at, 10))
                        .target_span(span("def", at, 40)),
                )?;
                Ok::<_, NormaClientError>(())
            },
        )
        .await
        .unwrap();
    let vid_main = seed.version("main").unwrap();
    approve_all(&s, "law", &[vid_main]).await;
    expect_api(
        reader
            .submit_reviews(&ReviewsRequest {
                reviews: vec![InputReview::approve(TargetId::version(vid_main))],
                apply: true,
            })
            .await,
        403,
        "forbidden",
    )
    .await;

    let q = any_life(
        QueryRequest::text("written wage statement")
            .vector("default", blend(&vec_main, &unit_vector(7, dim), 0.2)),
    )
    .as_of(AS_OF)
    .nodes([s1]);
    let ex = reader
        .query_with_explain(&q.clone().explain(true))
        .await
        .unwrap();
    assert!(ex.explain.is_some());
    let pack = reader.query(&q).await.unwrap();
    assert_eq!(
        pack.result_sha256, ex.pack.result_sha256,
        "explain is outside result_sha256"
    );
    assert_eq!(pack.items[0].version.version_id, vid_main);
    assert_eq!(pack.items[0].version.lifecycle, Lifecycle::Verified);
    let defs = pack.items[0]
        .closure
        .iter()
        .find(|c| c.rule == "definitions")
        .expect("definitions closure");
    assert_eq!(
        defs.via,
        vec![seed.edge("uses").unwrap(), seed.edge("defby").unwrap()]
    );
    let attached = pack
        .attached
        .iter()
        .find(|a| Some(&a.reference) == defs.reference.as_ref())
        .unwrap();
    assert_eq!(attached.excerpt.text, &t_def[at as usize..at as usize + 40]);
    let lk = reader
        .lookup_history(
            &any_life(LookupRequest::uris(["/us/ny/labor/201", "/none"])).include_text(true),
        )
        .await
        .unwrap();
    assert_eq!(
        lk.results[0].as_ref().unwrap().node.uri,
        s1,
        "alias resolves"
    );
    assert!(lk.results[1].is_none());
    let rec = db.audit_record(&pack, &q);
    assert_eq!(reader.replay_audit(&rec).await.unwrap().matches, Some(true));
    let mut bad = rec.clone();
    bad.expect_result_sha256 = "00".repeat(32);
    assert_eq!(
        reader.replay_audit(&bad).await.unwrap().matches,
        Some(false)
    );
    let mut labelled = rec.clone();
    labelled.labels = Some(vec!["group:secret".into()]);
    expect_api(reader.replay_audit(&labelled).await, 403, "forbidden").await;
    let tx = reader
        .text(&any_life(TextRequest::spans([Span::new(vid_main, 3, 8)])).as_of(AS_OF))
        .await
        .unwrap();
    assert_eq!(tx.spans[0].as_ref().unwrap().text, "employee");
    let out = reader
        .traverse_all(
            &any_life(TraverseRequest::new(s1, Direction::Out))
                .as_of(AS_OF)
                .limit(1),
        )
        .await
        .unwrap();
    assert_eq!(
        out.iter().map(|e| e.kind.as_str()).collect::<Vec<_>>(),
        vec!["uses_term"]
    );

    let ch = reader.changes(Some(0), Some(1000)).await.unwrap();
    assert!(ch
        .changes
        .iter()
        .any(|c| c.op == "add" && c.entity == "version" && c.id == vid_main));
    assert_eq!(ch.next_from_tx, ch.head_tx);
    assert!(db.changes_all(None).await.unwrap().len() >= ch.changes.len());
    let pin = db
        .create_pin(&CreatePinRequest {
            pin_id: "audit-2026-q4".into(),
            tx: seed.tx,
            reason: "regulatory audit".into(),
            expires_at: None,
        })
        .await
        .unwrap();
    assert_eq!((pin.pin_id.as_str(), pin.tx), ("audit-2026-q4", seed.tx));
    assert!(db
        .list_pins()
        .await
        .unwrap()
        .iter()
        .any(|p| p.pin_id == "audit-2026-q4"));
    let view = db.view(seed.tx).await.unwrap();
    assert!(!view["tables"]["versions"].as_array().unwrap().is_empty());
    assert_eq!(db.manifest(seed.tx).await.unwrap()["tx"], json!(seed.tx));
    db.delete_pin("audit-2026-q4").await.unwrap();
    assert!(db.list_pins().await.unwrap().is_empty());
    expect_api(reader.view(seed.tx).await, 403, "forbidden").await;
    expect_api(reader.list_pins().await, 403, "forbidden").await;

    let s4 = "/us/ny/lab/s204";
    let t4 = "Holiday pay accrues monthly for seasonal workers.";
    let mut ob = db
        .open_batch(&OpenBatchRequest::new("overlay-test"))
        .await
        .unwrap();
    ob.add_node(InputNode::new(s4, "statute_section", "us/ny"))
        .unwrap();
    let v4 = ob
        .add_version(InputVersion::new(s4, t4, src(s4), m()))
        .unwrap();
    ob.add_passage(
        InputPassage::new(v4, 0, 0, byte_len(t4)).vector("default", unit_vector(204, dim)),
    )
    .unwrap();
    let built = ob.build().await.unwrap();
    assert!(built.overlay_ready);
    let op = reader
        .query(
            &any_life(QueryRequest::text("holiday seasonal"))
                .as_of(AS_OF)
                .overlay(ob.batch_id()),
        )
        .await
        .unwrap();
    assert_eq!(op.replay.level, "overlay");
    assert_eq!(op.context.overlay.as_deref(), Some(ob.batch_id()));
    assert_eq!(op.items[0].node.uri, s4);
    ob.discard().await.unwrap();

    let st = db
        .update_settings(&json!({"compaction": {"fanout": 4}}))
        .await
        .unwrap();
    assert_eq!(st.settings["compaction"]["fanout"], 4);
    let up = db
        .update_pack(&legal.replace("version = \"1.0.0\"", "version = \"1.0.1\""))
        .await
        .unwrap();
    assert_eq!(up.pack.version, "1.0.1");
    let b2 = db
        .with_batch(
            OpenBatchRequest::new("statute-extractor"),
            async |b: &mut BatchClient| {
                b.add_node(InputNode::new(s4, "statute_section", "us/ny"))?;
                let v = b.add_version(InputVersion::new(s4, t4, src(s4), m()).with_ref("v4"))?;
                b.add_passage(
                    InputPassage::new(v, 0, 0, byte_len(t4))
                        .vector("default", unit_vector(204, dim)),
                )
            },
        )
        .await
        .unwrap();
    let comp = db.compact(&CompactRequest::all()).await.unwrap();
    assert!(comp.compacted);
    let report = db.verify(None).await.unwrap();
    assert!(report.passed, "{report:?}");
    assert_eq!(report.checks.len(), 5);
    let rb = db
        .rollback(&RollbackRequest {
            batch_ids: vec![b2.batch_id.clone()],
            purge: false,
            reason: "bad extraction".into(),
        })
        .await
        .unwrap();
    let er = db
        .erase(&EraseRequest {
            targets: vec![TargetId::version(b2.version("v4").unwrap())],
            reason: "gdpr request".into(),
            immediate: false,
        })
        .await
        .unwrap();
    assert!(er.tx > rb.tx);
    assert!(
        db.verify(Some(&[VerifyCheck::Chain, VerifyCheck::Files]))
            .await
            .unwrap()
            .passed
    );

    let metrics = admin.metrics().await.unwrap();
    assert!(metrics.contains("# TYPE"), "Prometheus exposition");
    assert!(metrics.contains("normad"), "{metrics}");

    expect_api(admin.database("missing-db").head().await, 404, "not_found").await;
    expect_api(
        s.client("reader-token")
            .create_database("nope", &legal, None)
            .await,
        403,
        "forbidden",
    )
    .await;
    expect_api(
        s.client("bad").database("law").head().await,
        401,
        "unauthenticated",
    )
    .await;
    expect_api(
        db.compact(&CompactRequest {
            all: false,
            segment_ids: vec!["zz".into()],
        })
        .await,
        400,
        "invalid_request",
    )
    .await;
    let e = db
        .query(&QueryRequest::text("x").assertion_cutoff(Some("2024-13-01")))
        .await
        .unwrap_err();
    assert!(
        matches!(e, NormaClientError::Validation(_)),
        "rejected locally: {e}"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end scenario reads best as one linear script"
)]
async fn system_of_record_apis() {
    let Some(s) = Normad::start().await else {
        return;
    };
    let admin = s.admin();
    let created = admin
        .create_database_with(
            &CreateDatabaseRequest::new("sor", pack("legal.pack.toml")).start_committer(true),
        )
        .await
        .unwrap();
    assert_eq!(created.name, "sor");
    let page = admin
        .list_databases(&ListDatabasesOptions::default().prefix("so"))
        .await
        .unwrap();
    assert!(page.databases.iter().any(|d| d.name == "sor"), "{page:?}");
    let info = admin.get_database("sor").await.unwrap();
    assert_eq!(info.pack.id, "legal");
    assert!(info.tx >= 1);

    let db = s.db("admin-token", "sor");
    let bob = s.db("bob-token", "sor");
    let carol = s.db("carol-token", "sor");
    let (s1, s2, s3, instr) = (
        "/us/ny/lab/s301",
        "/us/ny/lab/s302",
        "/us/ny/lab/s303",
        "/us/ny/lab",
    );
    let src = |u: &str| Source::new(format!("https://example.org{u}"), "extractor");
    let m = || InputState::tier("machine").valid_from("2020-01-01");
    let t1 = "Employers shall pay wages at least monthly.";
    let mutation = MutateRequest::new()
        .idempotency_key("sor-seed")
        .node(InputNode::new(s1, "statute_section", "us/ny"))
        .node(InputNode::new(instr, "instrument", "us/ny"))
        .version(
            MutateVersion::from(InputVersion::new(s1, t1, src(s1), m()).with_ref("v1"))
                .passage(InlinePassage::whole()),
        )
        .edge(InputEdge::new("part_of", s1, instr, src(s1), m()).with_ref("e1"));
    let out = db.mutate(&mutation).await.unwrap();
    assert!(!out.idempotent_replay);
    let v1 = out.version("v1").unwrap();
    let e1 = out.edge("e1").unwrap();
    let h1 = out.state_hashes.version(v1).unwrap().to_owned();
    let replay = db.mutate(&mutation).await.unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.tx, out.tx);

    let looked = db
        .lookup_current(&any_life(LookupRequest::uris([s1]).as_of("2024-06-01")))
        .await
        .unwrap();
    let lv = &looked.results[0].as_ref().unwrap().versions[0];
    assert_eq!(lv.version.version_id, v1);
    assert_eq!(lv.state_hash.as_deref(), Some(h1.as_str()));

    let cv = db
        .create_version(
            &CreateVersionRequest::for_node(
                InputNode::new(s2, "statute_section", "us/ny"),
                "Overtime is paid at time and a half.",
                src(s2),
                m(),
            )
            .variant("en")
            .idempotency_key("sor-cv"),
        )
        .await
        .unwrap();
    let v2 = cv.version_id.unwrap();
    assert!(cv.tx > out.tx);

    let patch = StatePatchRequest::new(StatePatchSet {
        valid_to: PatchField::Set("2030-01-01".to_owned()),
        ..Default::default()
    })
    .expect_state_hash(h1.clone());
    let patched = db.update_version_state(v1, &patch).await.unwrap();
    let h2 = patched.state_hashes.version(v1).unwrap().to_owned();
    assert_ne!(h1, h2);
    expect_api(db.update_version_state(v1, &patch).await, 409, "conflict").await;

    let review = InteractiveReviewsRequest::new(vec![
        ReviewItem::approve(TargetId::version(v1)).expect_state_hash(h2)
    ])
    .apply(true)
    .idempotency_key("sor-review-bob");
    let first = bob.reviews(&review).await.unwrap();
    assert!(!first.idempotent_replay);
    assert!(!first.targets[0].verified);
    let again = bob.reviews(&review).await.unwrap();
    assert!(again.idempotent_replay);
    assert_eq!(again.tx, first.tx);
    let done = carol
        .reviews(
            &InteractiveReviewsRequest::new(vec![ReviewItem::approve(TargetId::version(v1))])
                .apply(true),
        )
        .await
        .unwrap();
    assert!(done.targets[0].verified, "{done:?}");
    let edge_ok = bob
        .reviews(
            &InteractiveReviewsRequest::new(vec![ReviewItem::approve(TargetId::edge(e1))])
                .apply(true)
                .idempotency_key("sor-edge-bob"),
        )
        .await
        .unwrap();
    assert!(edge_ok.targets[0].verified, "{edge_ok:?}");

    let retracted = db
        .retract_version(v1, &RetractRequest::default().note("withdrawn"))
        .await
        .unwrap();
    assert!(retracted.tx > done.tx);
    db.retract_edge(e1, &RetractRequest::default().idempotency_key("sor-re"))
        .await
        .unwrap();
    let gone = db
        .lookup_current(
            &LookupRequest::uris([s1])
                .as_of("2024-06-01")
                .lifecycle([Lifecycle::Retracted]),
        )
        .await
        .unwrap();
    assert_eq!(
        gone.results[0].as_ref().unwrap().versions[0]
            .version
            .lifecycle,
        Lifecycle::Retracted
    );

    let erase = EraseRequest {
        targets: vec![TargetId::version(v2)],
        reason: "duplicate".into(),
        immediate: false,
    };
    let e_first = db.erase_with_key(&erase, Some("sor-erase")).await.unwrap();
    assert_eq!(e_first.extra["idempotent_replay"], json!(false));
    let e_again = db.erase_with_key(&erase, Some("sor-erase")).await.unwrap();
    assert_eq!(e_again.extra["idempotent_replay"], json!(true));
    assert_eq!(e_again.tx, e_first.tx);

    let payload = |text: &str| {
        MutateRequest::new()
            .node(InputNode::new(s3, "statute_section", "us/ny"))
            .version(
                MutateVersion::from(
                    InputVersion::new(s3, text, src(s3), m())
                        .with_ref("d1")
                        .variant("en"),
                )
                .passage(InlinePassage::whole()),
            )
    };
    let draft = db
        .create_draft(&CreateDraftRequest::new(payload("Rest breaks (draft)")))
        .await
        .unwrap();
    assert_eq!(draft.draft_rev, 1);
    assert!(db
        .list_drafts()
        .await
        .unwrap()
        .iter()
        .any(|d| d.draft_id == draft.draft_id));
    let saved = db
        .save_draft(
            &draft.draft_id,
            &SaveDraftRequest::new(1, payload("Rest breaks of thirty minutes.")),
        )
        .await
        .unwrap();
    assert_eq!(saved.draft_rev, 2);
    expect_api(
        db.save_draft(&draft.draft_id, &SaveDraftRequest::new(1, payload("stale")))
            .await,
        409,
        "conflict",
    )
    .await;
    let got = db.get_draft(&draft.draft_id).await.unwrap();
    assert_eq!(got.mutation().unwrap().nodes[0].uri, s3);
    let preview = db.preview_draft(&draft.draft_id).await.unwrap();
    assert!(preview.valid, "{preview:?}");
    let submitted = db.submit_draft(&draft.draft_id, None).await.unwrap();
    assert_eq!(submitted.draft_deleted, Some(true));
    assert!(submitted.version("d1").is_some());
    expect_api(db.get_draft(&draft.draft_id).await, 404, "not_found").await;

    let item = |text: &str| {
        SyncItem::node("/us/ny/lab/s310", "statute_section", "us/ny")
            .variant("en")
            .version(text, src("/s310"), m())
    };
    let synced = db
        .sync(&SyncRequest::upsert(vec![item("Synced text.")]).idempotency_key("sor-sync"))
        .await
        .unwrap();
    assert_eq!(synced.counts.versions_added, 1, "{synced:?}");
    assert!(synced.tx.is_some());
    assert!(synced.version("/us/ny/lab/s310", "en").is_some());
    let unchanged = db
        .sync(&SyncRequest::upsert(vec![item("Synced text.")]))
        .await
        .unwrap();
    assert_eq!(unchanged.counts.versions_unchanged, 1, "{unchanged:?}");
    let dry = db
        .sync(&SyncRequest::upsert(vec![item("Changed text.")]).dry_run(true))
        .await
        .unwrap();
    assert!(dry.dry_run);
    assert_eq!(dry.tx, None);
    let bulk = db
        .sync_bulk(&SyncRequest::upsert(vec![SyncItem::node(
            "/us/ny/lab/s311",
            "statute_section",
            "us/ny",
        )
        .variant("en")
        .version("Bulk synced.", src("/s311"), m())]))
        .await
        .unwrap();
    assert_eq!(bulk.counts.versions_added, 1, "{bulk:?}");

    let storage = format!(
        "file://{}",
        s._dir.path().join("data").join("sor").display()
    );
    let unmounted = admin.unmount_database("sor").await.unwrap();
    assert!(unmounted.unmounted);
    let mounted = admin
        .mount_database("sor", &MountDatabaseRequest::new(storage.clone()))
        .await
        .unwrap();
    assert!(mounted.mounted && !mounted.already_mounted);
    assert!(mounted.tx >= bulk.tx.unwrap_or(0));
    let again = admin
        .mount_database("sor", &MountDatabaseRequest::new(storage))
        .await
        .unwrap();
    assert!(again.already_mounted);
    let deleted = admin.delete_database("sor", false).await.unwrap();
    assert!(deleted.deleted && !deleted.data_deleted);
    expect_api(admin.unmount_database("sor").await, 404, "not_found").await;
}
