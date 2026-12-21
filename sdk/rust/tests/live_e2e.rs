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
            ("wanda-token", "wanda", r#"["read", "write"]"#),
            ("walt-token", "walt", r#"["read", "write"]"#),
            ("rex-token", "rex", r#"["read", "write", "review"]"#),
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
            if probe.health().await.is_ok_and(|h| h.ok) {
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

    fn db(&self, token: &str, name: &str) -> Database {
        self.client(token).database(name)
    }
}

fn opts() -> BatchOptions {
    BatchOptions {
        poll_interval: Duration::from_millis(20),
        wait_timeout: Duration::from_secs(60),
        ..Default::default()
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

/// `lifecycle: [proposed, verified]`.
fn any_life(db: &Database) -> ReadView {
    db.at()
        .lifecycle([Lifecycle::Proposed, Lifecycle::Verified])
}

fn d(s: &str) -> Option<String> {
    Some(s.to_owned())
}

async fn expect_api<T: std::fmt::Debug>(r: Result<T>, status: u16, code: &str) {
    match r {
        Err(e) if e.kind() == ErrorKind::Api => {
            assert_eq!(e.status(), Some(status), "{e}");
            assert_eq!(e.code(), code, "{e}");
        }
        other => panic!("expected HTTP {status} {code}, got {other:?}"),
    }
}

/// The effective versions of result `i` of a current-state lookup.
fn current(r: &LookupResponse, i: usize) -> Vec<&LookupCurrentVersion> {
    r.results[i]
        .as_ref()
        .unwrap()
        .versions
        .iter()
        .map(|v| v.as_current().unwrap())
        .collect()
}

/// The versions of result `i` of a history lookup.
fn history(r: &LookupResponse, i: usize) -> Vec<&LookupHistoryVersion> {
    r.results[i]
        .as_ref()
        .unwrap()
        .versions
        .iter()
        .map(|v| v.as_history().unwrap())
        .collect()
}

/// Every adjacency entry of `uri`, following `next_cursor`.
async fn traverse_all(
    view: &ReadView,
    uri: &str,
    direction: Direction,
    kinds: &[&str],
    limit: u32,
) -> Vec<TraverseEntry> {
    let mut out = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let mut call = view
            .traverse(uri, direction)
            .kinds(kinds.iter().copied())
            .limit(limit);
        if let Some(c) = cursor.take() {
            call = call.cursor(c);
        }
        let page = call.await.unwrap();
        out.extend(page.entries);
        match page.next_cursor {
            Some(c) => cursor = Some(c),
            None => return out,
        }
    }
}

/// Approves versions as bob, then carol, until every one is verified (the
/// producer, alice, cannot approve her own).
async fn approve_all(s: &Normad, db: &str, ids: &[u64]) {
    let mut todo: Vec<u64> = ids.to_vec();
    for who in ["bob-token", "carol-token"] {
        let Some((&first, rest)) = todo.split_first() else {
            return;
        };
        let reviewer = s.db(who, db);
        let mut call = reviewer.review(ReviewItem::approve(TargetId::version(first)));
        for &id in rest {
            call = call.and(ReviewItem::approve(TargetId::version(id)));
        }
        let out = call.apply(true).await.unwrap();
        todo = out
            .targets
            .iter()
            .filter(|t| !t.verified)
            .map(|t| t.target_id)
            .collect();
    }
    assert!(todo.is_empty(), "every version verified: {todo:?}");
}

fn tri_query<'a>(view: &'a ReadView, vec: &[f32], nodes: &[&str]) -> Query<'a> {
    view.query("notice of termination")
        .vector(vec.to_vec())
        .nodes(nodes.iter().copied())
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
        .create_database(&CreateDatabaseRequest::new(cfg.db, cfg.pack.clone()))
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
    let ver = |cs: &mut ChangeSet,
               r: &str,
               node: &str,
               text: &str,
               st: InputState,
               seed: u32|
     -> Result<VersionRef> {
        let p = InlinePassage::span(0, byte_len(text))
            .vector("default", blend(&vec, &unit_vector(seed, cfg.dim), 0.3));
        cs.version(node, text, source.clone(), st)?
            .with_ref(r)?
            .variant("en")
            .passages([p])
    };
    let m = || InputState::tier("machine");

    let b1 = db
        .batch("alice")
        .note("original")
        .options(opts())
        .run(async |b: &mut BatchSession| {
            let mut cs = ChangeSet::new("alice");
            cs.node(&sec, cfg.kind, cfg.scope)?;
            cs.node(&rep, cfg.kind, cfg.scope)?;
            cs.node(&und, cfg.kind, cfg.scope)?;
            let neg = cs.node(cfg.neg_uri, cfg.neg_kind, cfg.scope)?;
            let _neg = cfg.neg_attrs.iter().fold(neg, |n, (k, v)| n.attr(*k, *v));
            ver(
                &mut cs,
                "orig",
                &sec,
                t_orig,
                m().valid_from("2020-01-01").asserted_at("2019-12-01"),
                1,
            )?;
            ver(
                &mut cs,
                "rep",
                &rep,
                t_rep,
                m().valid_from("2018-01-01").asserted_at("2017-12-01"),
                2,
            )?;
            ver(&mut cs, "und", &und, t_und, m().valid_from("2018-01-01"), 3)?;
            ver(
                &mut cs,
                "neg",
                cfg.neg_uri,
                t_neg,
                m().valid_from("2010-01-01").asserted_at("2010-01-01"),
                4,
            )?;
            cs.edge(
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
            b.add_changeset(&cs)
        })
        .await
        .unwrap();

    let mut void_ref = String::new();
    let b2 = db
        .batch("alice")
        .note("amendment")
        .options(opts())
        .run(async |b: &mut BatchSession| {
            let mut cs = ChangeSet::new("alice");
            ver(
                &mut cs,
                "amend",
                &sec,
                t_amend,
                m().valid_from("2024-01-01").asserted_at("2024-12-01"),
                5,
            )?;
            let v = cs
                .void_version(
                    &rep,
                    source.clone(),
                    m().valid_from("2023-01-01").asserted_at("2022-11-15"),
                )?
                .variant("en")
                .reference();
            let e = cs
                .passage(InputPassage::new(v.item(), 0, 0, 0))
                .unwrap_err();
            assert!(e.to_string().contains("void version"), "{e}");
            void_ref = v.as_str().to_owned();
            b.add_changeset(&cs)
        })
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
    let base = any_life(&reader);
    let v = base.at().as_of("2024-05-01");
    let vb = v.at().assertion_cutoff(a);

    let unb = tri_query(&v, &vec, &[&sec]).await.unwrap();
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
    assert!(unb.has_warnings());
    assert!(unb.format_context().contains("WARNING: "));

    let bnd = tri_query(&vb, &vec, &[&sec]).await.unwrap();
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

    let early = tri_query(&v.at().as_of("2023-06-01"), &vec, &[&sec])
        .await
        .unwrap();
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

    let widened = vb.at().clear_assertion_cutoff();
    let nul = tri_query(&widened, &vec, &[&sec]).await.unwrap();
    assert_eq!(nul.request_sha256, unb.request_sha256, "clear_* widens");
    assert_eq!(nul.result_sha256, unb.result_sha256);

    let both = [sec.as_str(), und.as_str()];
    let u_unb = tri_query(&v, &vec, &both).await.unwrap();
    assert_eq!(u_unb.omitted.undated_versions, 0);
    assert!(u_unb.items.iter().any(|i| i.node.uri == und));
    let u_bnd = tri_query(&vb, &vec, &both).await.unwrap();
    assert_eq!(u_bnd.omitted.undated_versions, 1);
    assert!(u_bnd.has_omissions());
    assert_eq!(
        u_bnd
            .items
            .iter()
            .map(|i| i.node.uri.as_str())
            .collect::<Vec<_>>(),
        vec![sec.as_str()]
    );
    let u_far = tri_query(&v.at().assertion_cutoff("2010-01-01"), &vec, &both)
        .await
        .unwrap();
    assert_eq!(
        u_far.omitted.undated_versions, 1,
        "counted even when every dated row is after the cutoff"
    );
    assert!(u_far.items.is_empty());

    let rec = bnd.audit_record();
    assert_eq!(rec.request.read.assertion_cutoff.as_deref(), Some(a));
    let rt: AuditRecord = serde_json::from_str(&serde_json::to_string(&rec).unwrap()).unwrap();
    let rp = reader.replay(&rt).await.unwrap();
    assert_eq!(rp.matches, Some(true));
    assert_eq!(rp.pack.context.assertion_cutoff.as_deref(), Some(a));
    assert_eq!(rp.pack.items[0].version.version_id, v_orig);
    let rp_null = reader.replay(&nul.audit_record()).await.unwrap();
    assert_eq!(rp_null.matches, Some(true));
    assert_eq!(rp_null.pack.request_sha256, unb.request_sha256);

    let lu = v.lookup([sec.as_str()]).include_text(true).await.unwrap();
    assert_eq!(lu.context.assertion_cutoff, None);
    let lv = current(&lu, 0);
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
    let one = v.get(sec.as_str()).await.unwrap().unwrap();
    assert!(!one.versions[0].is_history());
    let lb = vb.lookup([sec.as_str()]).include_text(true).await.unwrap();
    assert_eq!(lb.context.assertion_cutoff.as_deref(), Some(a));
    assert_eq!(
        current(&lb, 0)
            .iter()
            .map(|v| (
                v.version.version_id,
                v.version.effective_from.clone(),
                v.version.effective_to.clone()
            ))
            .collect::<Vec<_>>(),
        vec![(v_orig, d("2020-01-01"), None)]
    );
    let le = v
        .at()
        .as_of("2023-06-01")
        .lookup([sec.as_str()])
        .await
        .unwrap();
    let lev = current(&le, 0);
    assert_eq!(
        (
            lev[0].version.version_id,
            lev[0].version.effective_to.clone()
        ),
        (v_orig, d("2024-01-01"))
    );

    let hu = v
        .lookup([sec.as_str(), rep.as_str()])
        .history(true)
        .await
        .unwrap();
    assert_eq!(
        history(&hu, 0)
            .iter()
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
    assert_eq!(
        history(&hu, 1)
            .iter()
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
    let hb = vb
        .lookup([sec.as_str(), rep.as_str()])
        .history(true)
        .await
        .unwrap();
    assert_eq!(hb.context.assertion_cutoff.as_deref(), Some(a));
    assert_eq!(
        history(&hb, 0)
            .iter()
            .map(|v| (v.version_id, v.effective.clone()))
            .collect::<Vec<_>>(),
        vec![(
            v_orig,
            vec![EffectiveInterval::new(Some("2020-01-01"), None)]
        )]
    );
    let hb_r = base
        .at()
        .assertion_cutoff("2022-01-01")
        .lookup([rep.as_str()])
        .history(true)
        .await
        .unwrap();
    assert_eq!(
        history(&hb_r, 0)
            .iter()
            .map(|v| (v.version_id, v.void, v.effective.clone()))
            .collect::<Vec<_>>(),
        vec![(
            v_rep,
            false,
            vec![EffectiveInterval::new(Some("2018-01-01"), None)]
        )]
    );

    assert!(tri_query(&v, &vec, &[&rep]).await.unwrap().items.is_empty());
    let rq_old = tri_query(&v.at().assertion_cutoff("2022-01-01"), &vec, &[&rep])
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
    let lr = v.get(rep.as_str()).await.unwrap();
    assert!(lr.is_none_or(|r| r.versions.is_empty()));

    let sp = Span::new(v_amend, 0, 15);
    let tx_u = v.text([sp]).await.unwrap();
    assert_eq!(tx_u.context.assertion_cutoff, None);
    assert_eq!(tx_u.spans[0].as_ref().unwrap().text, &t_amend[..15]);
    let tx_b = vb.text([sp, Span::new(v_orig, 0, 15)]).await.unwrap();
    assert_eq!(tx_b.context.assertion_cutoff.as_deref(), Some(a));
    assert!(
        tx_b.spans[0].is_none(),
        "the amendment is not asserted by the cutoff"
    );
    assert_eq!(tx_b.spans[1].as_ref().unwrap().text, &t_orig[..15]);

    let tr_u = v
        .traverse(&sec, Direction::In)
        .kinds([cfg.neg_edge])
        .await
        .unwrap();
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
    let tr_b = vb
        .traverse(&sec, Direction::In)
        .kinds([cfg.neg_edge])
        .await
        .unwrap();
    assert_eq!(tr_b.context.assertion_cutoff.as_deref(), Some(a));
    assert!(tr_b.entries.is_empty());

    db.batch("alice")
        .options(opts())
        .run(async |b: &mut BatchSession| {
            let mut cs = ChangeSet::new("alice");
            cs.state_change(InputStateChange::new(
                TargetId::edge(e_neg),
                StatePatchSet {
                    valid_to: "2024-10-01".into(),
                    end_asserted_at: "2025-02-01".into(),
                    ..Default::default()
                },
            ))?;
            b.add_changeset(&cs)
        })
        .await
        .unwrap();
    let v2 = base.at().as_of("2024-12-01");
    assert!(v2
        .traverse(&sec, Direction::In)
        .kinds([cfg.neg_edge])
        .await
        .unwrap()
        .entries
        .is_empty());
    let tr_end = traverse_all(
        &v2.at().assertion_cutoff("2025-01-15"),
        &sec,
        Direction::In,
        &[cfg.neg_edge],
        10,
    )
    .await;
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

    let mut no_note = db.batch("alice").options(opts()).await.unwrap();
    let mut cs = ChangeSet::new("alice");
    cs.state_change(InputStateChange::new(
        TargetId::version(v_rep),
        StatePatchSet {
            valid_to: "2023-01-01".into(),
            ..Default::default()
        },
    ))
    .unwrap();
    no_note.add_changeset(&cs).unwrap();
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
        e.kind() == ErrorKind::BatchRejected && e.has_rule("K13"),
        "{e}"
    );
    let corr = db
        .batch("alice")
        .options(opts())
        .run(async |b: &mut BatchSession| {
            let mut cs = ChangeSet::new("alice");
            cs.correction(
                TargetId::version(v_rep),
                StatePatchSet {
                    valid_to: "2023-01-01".into(),
                    ..Default::default()
                },
                "valid_to entered open by the extractor",
            )?;
            b.add_changeset(&cs)
        })
        .await
        .unwrap();
    assert!(corr.tx > b2.tx);
    let rows = db.changes(b2.tx, None).collect_all().await.unwrap();
    assert!(
        rows.iter()
            .any(|c| c.op == "correct" && c.entity == "version" && c.id == v_rep),
        "logged as correct"
    );
    let hr = base.lookup([rep.as_str()]).history(true).await.unwrap();
    assert_eq!(
        history(&hr, 0)
            .iter()
            .map(|v| (v.version_id, v.valid_to.clone()))
            .collect::<Vec<_>>(),
        vec![(v_rep, d("2023-01-01")), (v_void, None)]
    );

    let ended = db
        .batch("alice")
        .options(opts())
        .run(async |b: &mut BatchSession| {
            let mut cs = ChangeSet::new("alice");
            cs.edge(
                InputEdge::new(
                    cfg.neg_edge,
                    cfg.neg_uri,
                    &rep,
                    source.clone(),
                    InputEdgeState::tier("machine")
                        .valid_from("2019-01-01")
                        .valid_to("2020-01-01")
                        .asserted_at("2019-01-01")
                        .end_asserted_at("2019-12-15"),
                )
                .with_ref("old")
                .severity(100)
                .evidence(InputSpan::new(ItemRef::id(vid("neg")), 0, 20)),
            )?;
            b.add_changeset(&cs)
        })
        .await
        .unwrap();
    let e_old = ended.edge("old").unwrap();
    let tr_old = base
        .at()
        .as_of("2019-06-01")
        .traverse(&rep, Direction::In)
        .kinds([cfg.neg_edge])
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
    let later = base.at().as_of("2020-06-01");
    assert!(later
        .traverse(&rep, Direction::In)
        .kinds([cfg.neg_edge])
        .await
        .unwrap()
        .entries
        .is_empty());
    let tr_old_b = later
        .at()
        .assertion_cutoff("2019-06-01")
        .traverse(&rep, Direction::In)
        .kinds([cfg.neg_edge])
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

    let comp = db.admin().compact(&CompactRequest::all()).await.unwrap();
    assert!(comp.compacted);
    assert!(comp.removed_segments.len() >= 2);
    let rep_v = db.admin().verify(&[]).await.unwrap();
    assert!(rep_v.passed, "{rep_v:?}");
    assert_eq!(
        reader.replay(&rec).await.unwrap().matches,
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
    assert!(admin.health().await.unwrap().ok);
    let ready = admin.ready().await.unwrap();
    assert!(ready.ok);
    assert_eq!(ready.body["status"], "ready");

    let legal = pack("legal.pack.toml");
    let created = admin
        .create_database(
            &CreateDatabaseRequest::new("law", legal.clone())
                .settings(json!({"hidden_context": "flag"})),
        )
        .await
        .unwrap();
    assert_eq!(created.pack.id, "legal");
    let db = s.db("admin-token", "law");
    let reader = s.db("reader-token", "law");
    let head = db.admin().info().await.unwrap();
    assert!(head.tx >= 1);
    assert_eq!(head.pack.as_ref().unwrap().id, "legal");
    assert_eq!(
        db.admin().settings().await.unwrap().settings["hidden_context"],
        "flag"
    );

    let (s1, s2, term) = ("/us/ny/lab/s201", "/us/ny/lab/s202", "/terms/employee");
    let t_main = "An employee shall receive a written wage statement with every payment of wages.";
    let t_def = "In this chapter, \"employee\" means any individual employed by an employer.";
    let at = u32::try_from(t_def.find("\"employee\"").unwrap()).unwrap();
    let dim = 1024;
    let vec_main = unit_vector(201, dim);
    let m = || InputState::tier("machine").valid_from("2000-01-01");
    let src = |u: &str| Source::new(format!("https://example.org{u}"), "alice");
    let seed = db
        .batch("alice")
        .producer_version("3.1")
        .note("seed")
        .options(opts())
        .run(async |b: &mut BatchSession| {
            let mut cs = ChangeSet::new("alice");
            let _s1 = cs
                .node(s1, "statute_section", "us/ny")?
                .attr("instrument", "lab")
                .alias("/us/ny/labor/201");
            cs.node(s2, "statute_section", "us/ny")?;
            cs.node(term, "defined_term", "us/ny")?;
            for (r, node, text, seedv) in [("main", s1, t_main, 0u32), ("def", s2, t_def, 1)] {
                let vv = if seedv == 0 {
                    vec_main.clone()
                } else {
                    unit_vector(1000 + seedv, dim)
                };
                cs.version(node, text, src(node), m())?
                    .with_ref(r)?
                    .variant("en")
                    .passages([InlinePassage::span(0, byte_len(text)).vector("default", vv)])?;
            }
            cs.edge(InputEdge::new("uses_term", s1, term, src("/edges"), m()).with_ref("uses"))?;
            cs.edge(
                InputEdge::new("defined_by", term, s2, src("/edges"), m())
                    .with_ref("defby")
                    .evidence(span("def", at, 10))
                    .target_span(span("def", at, 40)),
            )?;
            b.add_changeset(&cs)
        })
        .await
        .unwrap();
    let vid_main = seed.version("main").unwrap();
    approve_all(&s, "law", &[vid_main]).await;
    expect_api(
        reader
            .review(ReviewItem::approve(TargetId::version(vid_main)))
            .apply(true)
            .await,
        403,
        "forbidden",
    )
    .await;

    let view = any_life(&reader).as_of(AS_OF);
    let q_vec = blend(&vec_main, &unit_vector(7, dim), 0.2);
    let q = || {
        view.query("written wage statement")
            .vector(q_vec.clone())
            .nodes([s1])
    };
    let ex = q().explain(true).await.unwrap();
    assert!(ex.explain().is_some());
    let pack = q().await.unwrap();
    assert!(pack.explain().is_none());
    assert_eq!(
        pack.result_sha256, ex.result_sha256,
        "explain is outside result_sha256"
    );
    assert_eq!(pack.items[0].version.version_id, vid_main);
    assert_eq!(pack.items[0].version.lifecycle, Lifecycle::Verified);
    assert!(pack.contains(s1, Some(vid_main)));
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
    assert!(pack.format_context().contains("[A1] "));
    let lk = view
        .lookup(["/us/ny/labor/201", "/none"])
        .history(true)
        .include_text(true)
        .await
        .unwrap();
    assert_eq!(
        lk.results[0].as_ref().unwrap().node.uri,
        s1,
        "alias resolves"
    );
    assert!(lk.results[1].is_none());
    let rec = pack.audit_record();
    assert_eq!(reader.replay(&rec).await.unwrap().matches, Some(true));
    let mut bad = rec.clone();
    bad.expect_result_sha256 = "00".repeat(32);
    assert_eq!(reader.replay(&bad).await.unwrap().matches, Some(false));
    let mut labelled = rec.clone();
    labelled.labels = Some(vec!["group:secret".into()]);
    expect_api(reader.replay(&labelled).await, 403, "forbidden").await;
    let tx = view.text([Span::new(vid_main, 3, 8)]).await.unwrap();
    assert_eq!(tx.spans[0].as_ref().unwrap().text, "employee");
    let out = traverse_all(&view, s1, Direction::Out, &[], 1).await;
    assert_eq!(
        out.iter().map(|e| e.kind.as_str()).collect::<Vec<_>>(),
        vec!["uses_term"]
    );

    let ch = reader.changes(0, Some(1000)).collect_all().await.unwrap();
    assert!(ch
        .iter()
        .any(|c| c.op == "add" && c.entity == "version" && c.id == vid_main));
    assert_eq!(
        db.changes(0, None).collect_all().await.unwrap().len(),
        ch.len()
    );
    let pinned = db
        .pin()
        .tx(seed.tx)
        .reason("regulatory audit")
        .await
        .unwrap();
    assert_eq!(pinned.tx(), seed.tx);
    let pin_id = pinned.pin().pin_id.clone();
    assert!(db
        .admin()
        .pins()
        .await
        .unwrap()
        .iter()
        .any(|p| p.pin_id == pin_id));
    assert!(!pinned.parquet_files("versions").is_empty());
    assert_eq!(
        db.admin().view(seed.tx).await.unwrap().tables,
        pinned.view().tables
    );
    assert_eq!(
        db.admin().manifest(seed.tx).await.unwrap()["tx"],
        json!(seed.tx)
    );
    pinned.release().await.unwrap();
    assert!(db.admin().pins().await.unwrap().is_empty());
    expect_api(reader.admin().view(seed.tx).await, 403, "forbidden").await;
    expect_api(reader.admin().pins().await, 403, "forbidden").await;

    let s4 = "/us/ny/lab/s204";
    let t4 = "Holiday pay accrues monthly for seasonal workers.";
    let v4_passage =
        || InlinePassage::span(0, byte_len(t4)).vector("default", unit_vector(204, dim));
    let mut ob = db.batch("overlay-test").options(opts()).await.unwrap();
    let mut cs = ChangeSet::new("overlay-test");
    cs.node(s4, "statute_section", "us/ny").unwrap();
    cs.version(s4, t4, src(s4), m())
        .unwrap()
        .passages([v4_passage()])
        .unwrap();
    ob.add_changeset(&cs).unwrap();
    let built = ob.build().await.unwrap();
    assert!(built.overlay_ready);
    let op = reader
        .with_overlay(ob.batch_id())
        .lifecycle([Lifecycle::Proposed, Lifecycle::Verified])
        .as_of(AS_OF)
        .query("holiday seasonal")
        .await
        .unwrap();
    assert_eq!(op.replay.level, "overlay");
    assert_eq!(op.context.overlay.as_deref(), Some(ob.batch_id()));
    assert_eq!(op.items[0].node.uri, s4);
    ob.discard().await.unwrap();

    let st = db
        .admin()
        .update_settings(&json!({"compaction": {"fanout": 4}}))
        .await
        .unwrap();
    assert_eq!(st.settings["compaction"]["fanout"], 4);
    let up = db
        .admin()
        .update_pack(&legal.replace("version = \"1.0.0\"", "version = \"1.0.1\""))
        .await
        .unwrap();
    assert_eq!(up.pack.version, "1.0.1");
    let b2 = db
        .batch("statute-extractor")
        .options(opts())
        .run(async |b: &mut BatchSession| {
            let mut cs = ChangeSet::new("statute-extractor");
            cs.node(s4, "statute_section", "us/ny")?;
            cs.version(s4, t4, src(s4), m())?
                .with_ref("v4")?
                .passages([v4_passage()])?;
            b.add_changeset(&cs)
        })
        .await
        .unwrap();
    let comp = db.admin().compact(&CompactRequest::all()).await.unwrap();
    assert!(comp.compacted);
    let report = db.admin().verify(&[]).await.unwrap();
    assert!(report.passed, "{report:?}");
    assert_eq!(report.checks.len(), 5);
    let rb = db
        .admin()
        .rollback(&RollbackRequest {
            batch_ids: vec![b2.batch_id.clone()],
            purge: false,
            reason: "bad extraction".into(),
        })
        .await
        .unwrap();
    let er = db
        .erase(
            [TargetId::version(b2.version("v4").unwrap())],
            "gdpr request",
        )
        .await
        .unwrap();
    assert!(er.tx > rb.tx);
    assert!(
        db.admin()
            .verify(&[VerifyCheck::Chain, VerifyCheck::Files])
            .await
            .unwrap()
            .passed
    );

    let metrics = admin.metrics().await.unwrap();
    assert!(metrics.contains("# TYPE"), "Prometheus exposition");
    assert!(metrics.contains("normad"), "{metrics}");

    expect_api(
        admin.database("missing-db").admin().info().await,
        404,
        "not_found",
    )
    .await;
    expect_api(
        s.client("reader-token")
            .create_database(&CreateDatabaseRequest::new("nope", legal.clone()))
            .await,
        403,
        "forbidden",
    )
    .await;
    expect_api(
        s.client("bad").database("law").admin().info().await,
        401,
        "unauthenticated",
    )
    .await;
    expect_api(
        db.admin()
            .compact(&CompactRequest {
                all: false,
                segment_ids: vec!["zz".into()],
            })
            .await,
        400,
        "invalid_request",
    )
    .await;
    let e = db
        .at()
        .assertion_cutoff("2024-13-01")
        .query("x")
        .await
        .unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Validation, "rejected locally: {e}");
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
        .create_database(
            &CreateDatabaseRequest::new("sor", pack("legal.pack.toml")).start_committer(true),
        )
        .await
        .unwrap();
    assert_eq!(created.name, "sor");
    let listed = admin
        .list_databases(&ListDatabasesOptions::default().prefix("so"))
        .await
        .unwrap();
    assert!(listed.iter().any(|d| d.name == "sor"), "{listed:?}");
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
    let mut seed = ChangeSet::new("extractor");
    seed.node(s1, "statute_section", "us/ny").unwrap();
    seed.node(instr, "instrument", "us/ny").unwrap();
    let v1_ref = seed
        .version(s1, t1, src(s1), m())
        .unwrap()
        .passages(chunk_paragraphs(t1))
        .unwrap();
    let e1_ref = seed
        .edge(InputEdge::new("part_of", s1, instr, src(s1), m()))
        .unwrap();
    let out = db.mutate(&seed).idempotency_key("sor-seed").await.unwrap();
    assert!(!out.idempotent_replay);
    let v1h = out.version(&v1_ref).unwrap();
    let (v1, h1) = (v1h.id, v1h.state_hash);
    let e1 = out.edge(&e1_ref).unwrap().id;
    let replay = db.mutate(&seed).idempotency_key("sor-seed").await.unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.tx, out.tx);

    let view = any_life(&db).as_of("2024-06-01");
    let looked = view.get(s1).await.unwrap().unwrap();
    let lv = looked.versions[0].as_current().unwrap();
    assert_eq!(lv.version.version_id, v1);
    assert_eq!(lv.state_hash.as_deref(), Some(h1.as_str()));

    let mut second = ChangeSet::new("extractor");
    second.node(s2, "statute_section", "us/ny").unwrap();
    let v2_ref = second
        .version(s2, "Overtime is paid at time and a half.", src(s2), m())
        .unwrap()
        .variant("en")
        .reference();
    let cv = db.mutate(&second).await.unwrap();
    let v2 = cv.version(&v2_ref).unwrap().id;
    assert!(cv.tx > out.tx);

    let patch = || {
        db.update_version_state(v1)
            .valid_to("2030-01-01")
            .expect_state_hash(h1.clone())
    };
    let patched = patch().await.unwrap();
    let h2 = patched.version_state_hash(v1).unwrap();
    assert_ne!(h1, h2);
    expect_api(patch().await, 409, "conflict").await;

    let review = || {
        bob.review(ReviewItem::approve(TargetId::version(v1)).expect_state_hash(h2.clone()))
            .apply(true)
            .idempotency_key("sor-review-bob")
    };
    let first = review().await.unwrap();
    assert!(!first.idempotent_replay);
    assert!(!first.targets[0].verified);
    let again = review().await.unwrap();
    assert!(again.idempotent_replay);
    assert_eq!(again.tx, first.tx);
    let done = carol
        .review(ReviewItem::approve(TargetId::version(v1)))
        .apply(true)
        .await
        .unwrap();
    assert!(done.targets[0].verified, "{done:?}");
    let edge_ok = bob
        .review(ReviewItem::approve(TargetId::edge(e1)))
        .apply(true)
        .idempotency_key("sor-edge-bob")
        .await
        .unwrap();
    assert!(edge_ok.targets[0].verified, "{edge_ok:?}");

    let retracted = db.retract_version(v1).note("withdrawn").await.unwrap();
    assert!(retracted.tx > done.tx);
    db.retract_edge(e1).idempotency_key("sor-re").await.unwrap();
    let gone = db
        .at()
        .as_of("2024-06-01")
        .lifecycle([Lifecycle::Retracted])
        .get(s1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        gone.versions[0].as_current().unwrap().version.lifecycle,
        Lifecycle::Retracted
    );

    let erase = || {
        db.erase([TargetId::version(v2)], "duplicate")
            .idempotency_key("sor-erase")
    };
    let e_first = erase().await.unwrap();
    assert_eq!(e_first.extra["idempotent_replay"], json!(false));
    let e_again = erase().await.unwrap();
    assert_eq!(e_again.extra["idempotent_replay"], json!(true));
    assert_eq!(e_again.tx, e_first.tx);

    let payload = |text: &str| {
        let mut cs = ChangeSet::new("extractor");
        cs.node(s3, "statute_section", "us/ny").unwrap();
        let r = cs
            .version(s3, text, src(s3), m())
            .unwrap()
            .with_ref("d1")
            .unwrap()
            .variant("en")
            .passages(chunk_paragraphs(text))
            .unwrap();
        (cs, r)
    };
    let drafts = db.drafts();
    let (first_draft, _) = payload("Rest breaks (draft)");
    let draft = drafts.create(&first_draft).await.unwrap();
    assert_eq!(draft.draft_rev, 1);
    assert!(drafts
        .list()
        .await
        .unwrap()
        .iter()
        .any(|d| d.draft_id == draft.draft_id));
    let (saved_cs, d1) = payload("Rest breaks of thirty minutes.");
    let saved = drafts.update(&draft.draft_id, 1, &saved_cs).await.unwrap();
    assert_eq!(saved.draft_rev, 2);
    let (stale, _) = payload("stale");
    expect_api(
        drafts.update(&draft.draft_id, 1, &stale).await,
        409,
        "conflict",
    )
    .await;
    let got = drafts.get(&draft.draft_id).await.unwrap();
    let restored = ChangeSet::try_from(got.mutation().unwrap()).unwrap();
    assert_eq!(restored.request().nodes[0].uri, s3);
    let preview = drafts.preview(&draft.draft_id).await.unwrap();
    assert!(preview.valid, "{preview:?}");
    let submitted = drafts.submit(draft.draft_id.clone()).await.unwrap();
    assert_eq!(submitted.draft_deleted, Some(true));
    assert!(submitted.version(&d1).is_ok());
    expect_api(drafts.get(&draft.draft_id).await, 404, "not_found").await;

    let item = |text: &str| {
        SyncItem::node("/us/ny/lab/s310", "statute_section", "us/ny")
            .variant("en")
            .version(text, src("/s310"), m())
    };
    let synced = db
        .sync(SyncRequest::upsert(vec![item("Synced text.")]).idempotency_key("sor-sync"))
        .await
        .unwrap();
    assert_eq!(synced.counts.versions_added, 1, "{synced:?}");
    assert!(synced.tx.is_some());
    assert!(synced.version("/us/ny/lab/s310", "en").is_some());
    let unchanged = db
        .sync(SyncRequest::upsert(vec![item("Synced text.")]))
        .await
        .unwrap();
    assert_eq!(unchanged.counts.versions_unchanged, 1, "{unchanged:?}");
    let dry = db
        .sync(SyncRequest::upsert(vec![item("Changed text.")]).dry_run(true))
        .await
        .unwrap();
    assert!(dry.dry_run);
    assert_eq!(dry.tx, None);
    let bulk = db
        .sync(SyncRequest::upsert(vec![SyncItem::node(
            "/us/ny/lab/s311",
            "statute_section",
            "us/ny",
        )
        .variant("en")
        .version("Bulk synced.", src("/s311"), m())]))
        .bulk()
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

#[tokio::test(flavor = "multi_thread")]
async fn only_the_creator_withdraws_and_reviewers_reject() {
    let Some(s) = Normad::start().await else {
        return;
    };
    s.admin()
        .create_database(&CreateDatabaseRequest::new(
            "withdrawals",
            pack("legal.pack.toml"),
        ))
        .await
        .unwrap();
    let (wanda, walt, rex) = (
        s.db("wanda-token", "withdrawals"),
        s.db("walt-token", "withdrawals"),
        s.db("rex-token", "withdrawals"),
    );
    let propose = async |uri: &str| {
        let mut cs = ChangeSet::new("drafting-desk");
        cs.node(uri, "guidance", "us/ny").unwrap();
        let v = cs
            .version(
                uri,
                "Employers shall post the notice.",
                Source::new(format!("https://example.org{uri}"), "drafting-desk"),
                InputState::tier("machine").valid_from("2020-01-01"),
            )
            .unwrap()
            .reference();
        wanda.mutate(&cs).await.unwrap().version(&v).unwrap().id
    };
    let reviews_of = async |uri: &str| {
        let got = rex
            .at()
            .as_of("2024-06-01")
            .lifecycle([Lifecycle::Rejected])
            .get(uri)
            .include_reviews(true)
            .await
            .unwrap()
            .unwrap();
        let v = got.versions[0].as_current().unwrap();
        v.version
            .details
            .reviews
            .clone()
            .unwrap()
            .into_iter()
            .map(|r| (r.principal, r.verdict, r.tx))
            .collect::<Vec<_>>()
    };
    let a = propose("/g/a").await;
    let e = walt
        .withdraw_version(a)
        .state_note("not mine")
        .await
        .unwrap_err();
    assert_eq!(
        (e.status(), e.rule(), e.param()),
        (
            Some(403),
            Some("reject_needs_review"),
            Some("set.lifecycle")
        )
    );
    wanda
        .withdraw_version(a)
        .state_note("superseded draft")
        .await
        .unwrap();
    assert!(reviews_of("/g/a").await.is_empty());
    let b = propose("/g/b").await;
    let out = rex.withdraw_version(b).await.unwrap();
    assert_eq!(
        reviews_of("/g/b").await,
        vec![("rex".to_owned(), Verdict::Reject, out.tx)]
    );
}
