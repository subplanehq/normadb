//! Independent direct-canonical oracle (G-TIME, G-ACL; spec 09 §9 part 6).
//!
//! Seeded random multi-segment **tritemporal** databases — several valid
//! intervals per node, superseding amendments asserted in and out of
//! order, void versions, undated rows, backfilled and corrected assertion
//! days (K13 notes), edges with asserted and late-asserted ends, lifecycle
//! transitions, retractions, tier and ACL patches (allow and deny),
//! redirects, negative and positive edges, erasures and rollback
//! withdrawals — are read under random read contexts
//! `(T, D, A, labels, L, min_tier)`. The [`CanonicalOracle`] reads only the
//! canonical Parquet tables and computes supersession by brute force over
//! each resolution set (no sidecar, patch, shadow record or engine code).
//!
//! The four oracle properties of spec 09 §9 and plan §6 are checked:
//!
//! 1. **Uniqueness**: at most one eligible verified version per
//!    supersession key at any `(T, D, A)`.
//! 2. **Cutoff equals truncation**: eligibility and traversability at a
//!    bounded cutoff equal those at unbounded cutoff on the truncated
//!    database (undated items, items asserted after `A` removed, edge ends
//!    asserted after `A` reopened).
//! 3. **Path agreement**: indexed reads (fast, before-the-segment and
//!    straddling in-force paths, with patch overrides), overlay reads and
//!    reconstructed reads return the oracle's lookups, traversals,
//!    negative treatment and `omitted.undated_versions`.
//! 4. **Rebuild**: every sidecar and state patch rebuilt from canonical
//!    rows is byte-identical to the recorded one, before and after
//!    compaction, including after `state_history` pruning.

#![expect(
    clippy::print_stderr,
    reason = "skipped random batches are reported on stderr"
)]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use normadb_conformance::golden::{
    empty_db_with_pack, golden_today, reader, writer, GoldenBatch, GoldenDb, GoldenKind,
};
use normadb_conformance::oracle::{
    CanonicalOracle, OracleContext, OracleEdge, OracleScan, OracleScanRow, PUBLIC,
};
use normadb_conformance::sidecars::{
    manifest_sidecar_hashes, rebuilt_sidecar_hashes, stored_sidecar_hashes,
};
use normadb_maint::{compact_all, execute_compaction};
use normadb_pack::model::Direction;
use normadb_query::{
    AttrSelection, EdgeDetails, LookupRequest, QueryEngine, QueryFilter, QueryRequest, ReplayLevel,
    ScanBudget, ScanEdgeRow, ScanMode, ScanOrder, ScanPage, ScanRequest, ScanResponse, ScanTarget,
    ScanTextOptions, ScanWindow, TraverseRequest, ValidFromRange, VersionProjection,
};
use normadb_sidecar::{CutoffPath, TemporalSidecar};
use normadb_store::{layout, DatabaseStore, FileRef, Manifest};
use normadb_types::{
    BatchId, Day, DbSettings, EdgeId, Identity, Lifecycle, MentionId, NodeId, StateHistoryPolicy,
    TimestampUs, Tx, VersionId, ERASED_URI_PREFIX,
};
use normadb_write::build::staging::{save_built, InputResolution};
use normadb_write::build::SegmentBuilder;
use normadb_write::commit::estimate_ids;
use proptest::prelude::*;
use serde_json::{json, Value};

#[path = "oracle/simulation.rs"]
mod simulation;

const PACK: &str = include_str!("../vectors/oracle.pack.toml");
const DAYS: [&str; 8] = [
    "1990-01-01",
    "1995-06-01",
    "2000-01-01",
    "2003-03-03",
    "2008-01-01",
    "2012-06-30",
    "2018-01-01",
    "2024-01-01",
];
/// Assertion days are drawn without replacement from
/// `ASSERT_BASE + k × ASSERT_STEP` for `k < ASSERT_SLOTS` (1988–2021), so
/// overlapping members of a resolution set never share a day (K9) while
/// amendments are still asserted in and out of ingestion order.
const ASSERT_BASE: &str = "1988-01-01";
const ASSERT_SLOTS: usize = 420;
const ASSERT_STEP: i32 = 29;
const TIERS: [&str; 3] = ["machine", "reviewed", "expert"];
const HELD: [&str; 3] = ["team:a", "team:b", "wall:x"];

fn day(s: &str) -> Day {
    Day::parse_iso(s).unwrap()
}

fn iso(d: Day) -> String {
    d.to_iso_string().unwrap()
}

/// `SplitMix64`: the seeded generator of the random databases.
struct Mix(u64);

impl Mix {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        usize::try_from(self.next() % n as u64).unwrap()
    }
    fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }
    fn pick<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
        &xs[self.below(xs.len())]
    }
    fn days(&mut self, max: usize) -> i32 {
        i32::try_from(self.below(max)).unwrap()
    }
}

/// What the generator knows about an item it created, to pick changes the
/// kernel accepts (K9, K13, K14).
#[derive(Clone)]
struct Item {
    lifecycle: Lifecycle,
    from: usize,
    dead: bool,
    /// The current `asserted_at`.
    asserted: Option<Day>,
    /// Edges: `valid_to = DAY_MAX`.
    open: bool,
    /// Edges: the current `end_asserted_at`.
    end: Option<Day>,
}

#[derive(Clone, Default)]
struct Model {
    docs: Vec<String>,
    memos: Vec<String>,
    others: Vec<(String, &'static str)>,
    versions: BTreeMap<String, Item>,
    edges: BTreeMap<String, Item>,
    /// The version holding each mention.
    mentions: BTreeMap<String, String>,
    redirected: BTreeSet<String>,
    targets: BTreeSet<String>,
    used_days: BTreeSet<usize>,
    n: usize,
}

impl Model {
    /// A fresh assertion day, never handed out before in this database.
    fn fresh_day(&mut self, r: &mut Mix) -> Day {
        loop {
            let slot = r.below(ASSERT_SLOTS);
            if self.used_days.insert(slot) {
                let k = i32::try_from(slot).unwrap() * ASSERT_STEP;
                return day(ASSERT_BASE).checked_add_days(k).unwrap();
            }
        }
    }
}

fn random_acl(r: &mut Mix) -> Value {
    let mut allow = vec![];
    let mut deny = vec![];
    match r.below(4) {
        0 => allow.push("team:a"),
        1 => allow.push("team:b"),
        2 => {
            allow.push("team:a");
            allow.push("team:b");
        }
        _ => allow.push(PUBLIC),
    }
    if r.chance(20) {
        deny.push("wall:x");
    }
    json!({"allow": allow, "deny": deny})
}

/// A random state object: interval, assertion, lifecycle, tier and
/// sometimes an ACL. Returns the state, the start index, whether the
/// interval is open, and the end assertion day (edges only).
fn random_state(
    r: &mut Mix,
    verified: bool,
    asserted: Option<Day>,
    edge: bool,
) -> (Value, usize, bool, Option<Day>) {
    let from = r.below(DAYS.len() - 2);
    let mut s = json!({"valid_from": DAYS[from], "tier": *r.pick(&TIERS[..2])});
    let mut open = true;
    let mut end = None;
    if r.chance(35) {
        let to = from + 1 + r.below(DAYS.len() - from - 1);
        s["valid_to"] = json!(DAYS[to]);
        open = false;
        if let (true, Some(a)) = (edge, asserted) {
            if r.chance(50) {
                let e = a.checked_add_days(r.days(4_000)).unwrap();
                s["end_asserted_at"] = json!(iso(e));
                end = Some(e);
            }
        }
    }
    if let Some(a) = asserted {
        s["asserted_at"] = json!(iso(a));
    }
    if verified {
        s["lifecycle"] = json!("verified");
    }
    if r.chance(40) {
        s["acl"] = random_acl(r);
    }
    (s, from, open, end)
}

/// Adds a random version of `node` to `b`.
///
/// `doc` versions (supersession) are dated with a fresh day, except for
/// undated ones, which get a variant of their own so that they overlap no
/// other member of their key (K9); about one in ten is a void version.
/// `memo` versions (no supersession) are freely dated or undated.
fn add_version(r: &mut Mix, m: &mut Model, b: GoldenBatch, node: &str) -> GoldenBatch {
    m.n += 1;
    let name = format!("v{}", m.n);
    let doc = !m.memos.iter().any(|x| x == node);
    let void = doc && r.chance(10);
    let verified = void || r.chance(55);
    let dated = void || r.chance(80);
    let asserted = if dated { Some(m.fresh_day(r)) } else { None };
    let (state, from, _, _) = random_state(r, verified, asserted, false);
    let variant = if doc && !dated {
        format!("u{}", m.n)
    } else if r.chance(20) {
        "fr".to_owned()
    } else {
        "en".to_owned()
    };
    let mut b = if void {
        b.version(
            &name,
            node,
            "",
            json!({"state": state, "variant": variant, "void": true}),
        )
    } else {
        let text = format!("Text {} of {node} about topic {}.", m.n, r.below(5));
        let len = text.len();
        b.version(
            &name,
            node,
            &text,
            json!({"state": state, "variant": variant}),
        )
        .passage_at(&name, 0, 0, len, None)
    };
    if !void && m.n.is_multiple_of(2) {
        let mention = format!("m{}", m.n);
        b = b.mention(&mention, &name, "topic", &m.docs[m.n * 7 % m.docs.len()]);
        m.mentions.insert(mention, name.clone());
    }
    if verified {
        b = b.approve_local("version", &name);
    }
    m.versions.insert(
        name,
        Item {
            lifecycle: if verified {
                Lifecycle::Verified
            } else {
                Lifecycle::Proposed
            },
            from,
            dead: false,
            asserted,
            open: true,
            end: None,
        },
    );
    b
}

/// Adds a random edge between known nodes to `b`.
fn add_edge(r: &mut Mix, m: &mut Model, b: GoldenBatch) -> GoldenBatch {
    m.n += 1;
    let name = format!("e{}", m.n);
    let mut sources = m.docs.clone();
    sources.extend(m.memos.iter().cloned());
    let src = r.pick(&sources).clone();
    let memo_src = m.memos.contains(&src);
    let (kind, dst) = match r.below(5) {
        _ if memo_src => ("refs", r.pick(&m.docs).clone()),
        0 | 1 => ("refs", r.pick(&m.docs).clone()),
        2 => ("attacks", r.pick(&m.docs).clone()),
        _ => {
            let (u, k) = r.pick(&m.others).clone();
            (if k == "box" { "within" } else { "about" }, u)
        }
    };
    let verified = r.chance(55);
    let asserted = if r.chance(75) {
        Some(m.fresh_day(r))
    } else {
        None
    };
    let (state, from, open, end) = random_state(r, verified, asserted, true);
    let mut extra = json!({"state": state});
    match m.n % 3 {
        0 => {}
        1 => extra["attrs"] = json!({"w": m.n.to_string()}),
        _ => extra["attrs"] = json!({"w": m.n.to_string(), "k": kind}),
    }
    if kind == "attacks" {
        extra["severity"] = json!(*r.pick(&[60u8, 120, 180, 255]));
    }
    let mut b = b.edge(&name, kind, &src, &dst, extra);
    if verified {
        b = b.approve_local("edge", &name);
    }
    m.edges.insert(
        name,
        Item {
            lifecycle: if verified {
                Lifecycle::Verified
            } else {
                Lifecycle::Proposed
            },
            from,
            dead: false,
            asserted,
            open,
            end,
        },
    );
    b
}

/// A random legal state change of a live item. Time coordinates of a dated
/// item change only with a `correction` note (K13), except the one-time
/// close of an open edge with its `end_asserted_at`.
fn change(
    r: &mut Mix,
    m: &mut Model,
    ty: &str,
    name: &str,
    item: &mut Item,
    b: GoldenBatch,
) -> GoldenBatch {
    let edge = ty == "edge";
    let mut set = serde_json::Map::new();
    let mut approve = false;
    let mut note: Option<&str> = None;
    match r.below(8) {
        0 => match item.lifecycle {
            Lifecycle::Proposed => {
                set.insert("lifecycle".into(), json!("verified"));
                approve = true;
                item.lifecycle = Lifecycle::Verified;
            }
            Lifecycle::Verified => {
                set.insert("lifecycle".into(), json!("retracted"));
                item.lifecycle = Lifecycle::Retracted;
            }
            _ => {}
        },
        1 if item.lifecycle == Lifecycle::Proposed => {
            set.insert("lifecycle".into(), json!("rejected"));
            item.lifecycle = Lifecycle::Rejected;
        }
        2 => {
            let to = item.from + 1 + r.below(DAYS.len() - item.from - 1);
            set.insert("valid_to".into(), json!(DAYS[to]));
            match item.asserted {
                Some(a) if edge && item.open && item.end.is_none() && r.chance(60) => {
                    let e = a.checked_add_days(r.days(4_000)).unwrap();
                    set.insert("end_asserted_at".into(), json!(iso(e)));
                    item.end = Some(e);
                }
                Some(_) => note = Some("consolidation error in valid_to"),
                None => {}
            }
            item.open = false;
        }
        3 => {
            set.insert("tier".into(), json!(*r.pick(&TIERS)));
        }
        4 => {
            set.insert("acl".into(), random_acl(r));
        }
        5 => {
            set.insert("flags_set".into(), json!(["disputed"]));
        }
        6 => {
            set.insert("valid_to".into(), Value::Null);
            if edge {
                set.insert("end_asserted_at".into(), Value::Null);
                item.end = None;
            }
            if item.asserted.is_some() {
                note = Some("the end was recorded in error");
            }
            item.open = true;
        }
        _ => {
            if !(edge && item.end.is_some()) {
                let d = m.fresh_day(r);
                set.insert("asserted_at".into(), json!(iso(d)));
                if item.asserted.is_some() {
                    note = Some("wrong publication date");
                }
                item.asserted = Some(d);
            }
        }
    }
    if set.is_empty() {
        set.insert("tier".into(), json!("machine"));
    }
    let mut b = match note {
        Some(n) => b.change_noted(ty, name, Value::Object(set), n),
        None => b.change(ty, name, Value::Object(set)),
    };
    if approve {
        b = b.approve(ty, name, None);
    }
    b
}

/// A random batch of history on top of `m` (new versions and edges, state
/// changes, redirects and erasures). Returns the batch and the model it
/// leads to.
fn random_batch(r: &mut Mix, m: &Model, db: &mut GoldenDb) -> (GoldenBatch, Model, BatchId) {
    let mut next = m.clone();
    let mut b = db.batch().scope("o");
    let id = b.staged.meta.batch_id.clone();
    let before: BTreeSet<String> = next
        .versions
        .keys()
        .chain(next.edges.keys())
        .cloned()
        .collect();
    let mut touched = BTreeSet::new();
    let live = |items: &BTreeMap<String, Item>, touched: &BTreeSet<String>| -> Vec<String> {
        items
            .iter()
            .filter(|(n, i)| !i.dead && !touched.contains(*n) && before.contains(*n))
            .map(|(n, _)| n.clone())
            .collect()
    };
    for _ in 0..(2 + r.below(6)) {
        match r.below(10) {
            0 | 1 => {
                let mut nodes = next.docs.clone();
                nodes.extend(next.memos.iter().cloned());
                let node = r.pick(&nodes).clone();
                b = add_version(r, &mut next, b, &node);
            }
            2 => b = add_edge(r, &mut next, b),
            3..=5 => {
                let names = live(&next.versions, &touched);
                if let Some(n) = names.get(r.below(names.len().max(1))) {
                    touched.insert(n.clone());
                    let mut item = next.versions[n].clone();
                    b = change(r, &mut next, "version", n, &mut item, b);
                    next.versions.insert(n.clone(), item);
                }
            }
            6 | 7 => {
                let names = live(&next.edges, &touched);
                if let Some(n) = names.get(r.below(names.len().max(1))) {
                    touched.insert(n.clone());
                    let mut item = next.edges[n].clone();
                    b = change(r, &mut next, "edge", n, &mut item, b);
                    next.edges.insert(n.clone(), item);
                }
            }
            8 => {
                let from: Vec<String> = next
                    .docs
                    .iter()
                    .filter(|d| !next.redirected.contains(*d) && !next.targets.contains(*d))
                    .cloned()
                    .collect();
                if from.len() >= 2 {
                    let a = r.pick(&from).clone();
                    let to: Vec<&String> = next
                        .docs
                        .iter()
                        .filter(|d| **d != a && !next.redirected.contains(*d))
                        .collect();
                    let t = (*r.pick(&to)).clone();
                    b = b.redirect(&a, &t);
                    next.redirected.insert(a);
                    next.targets.insert(t);
                }
            }
            _ => {
                let names = live(&next.versions, &touched);
                if let Some(n) = names.get(r.below(names.len().max(1))) {
                    touched.insert(n.clone());
                    b = b.erase("version", n, "oracle erasure");
                    next.versions.get_mut(n).unwrap().dead = true;
                }
            }
        }
    }
    if next.n.is_multiple_of(2) {
        let doc = next.docs[next.n % next.docs.len()].clone();
        b = b.aliases(&doc, "doc", &[&format!("/alias/late/{}", next.n)]);
    }
    let settled: Vec<&String> = next
        .mentions
        .iter()
        .filter(|(_, v)| before.contains(*v) && !next.versions[*v].dead)
        .map(|(mention, _)| mention)
        .collect();
    if let Some(mention) = settled.get(next.n % settled.len().max(1)) {
        b.staged.resolutions.push(InputResolution {
            mention: db.refs[*mention].0,
            node: Some(next.docs[next.n * 5 % next.docs.len()].clone()),
            confidence: None,
            lifecycle: None,
        });
    }
    (b, next, id)
}

struct Built {
    db: GoldenDb,
    model: Model,
    rng: Mix,
    attempted: usize,
    committed: usize,
}

/// The first batch of a random database: its nodes, their first
/// versions and edges between them.
fn base_batch(r: &mut Mix, m: &mut Model, db: &mut GoldenDb) -> GoldenBatch {
    let mut b = db.batch().scope("o");
    for i in 0..(10 + r.below(5)) {
        let uri = format!("/doc/{i}");
        b = b.node(&uri, "doc", json!({}));
        if i % 4 == 0 {
            b = b.aliases(&uri, "doc", &[&format!("/alias/doc/{i}")]);
        }
        m.docs.push(uri.clone());
        for _ in 0..(1 + r.below(3)) {
            b = add_version(r, m, b, &uri);
        }
    }
    for i in 0..3 {
        let uri = format!("/memo/{i}");
        b = b.node(&uri, "memo", json!({}));
        m.memos.push(uri.clone());
        for _ in 0..(1 + r.below(3)) {
            b = add_version(r, m, b, &uri);
        }
    }
    for i in 0..3 {
        let uri = format!("/ent/{i}");
        b = b.node(&uri, "ent", json!({}));
        m.others.push((uri, "ent"));
    }
    for i in 0..2 {
        let uri = format!("/box/{i}");
        b = b.node(&uri, "box", json!({}));
        m.others.push((uri, "box"));
    }
    for _ in 0..(12 + r.below(10)) {
        b = add_edge(r, m, b);
    }
    b
}

/// Builds the random database of `seed`.
async fn random_db(seed: u64) -> Built {
    let mut r = Mix(seed);
    let mut db = empty_db_with_pack(GoldenKind::Legal, PACK, false)
        .await
        .unwrap();
    let mut m = Model::default();
    let (mut attempted, mut committed) = (0, 0);
    let b = base_batch(&mut r, &mut m, &mut db);
    db.commit(b).await.expect("base batch");

    let mut last: Option<(BatchId, Vec<String>)> = None;
    for _ in 0..(5 + r.below(5)) {
        attempted += 1;
        if r.chance(12) {
            if let Some((id, created)) = last.take() {
                let res = db
                    .committer
                    .commit_rollback(&[id], true, "oracle withdraw", &writer())
                    .await;
                if res.is_ok() {
                    committed += 1;
                    for c in created {
                        if let Some(x) = m.versions.get_mut(&c) {
                            x.dead = true;
                        }
                        if let Some(x) = m.edges.get_mut(&c) {
                            x.dead = true;
                        }
                    }
                }
                continue;
            }
        }
        let before: BTreeSet<String> = m.versions.keys().chain(m.edges.keys()).cloned().collect();
        let (b, next, id) = random_batch(&mut r, &m, &mut db);
        let created: Vec<String> = next
            .versions
            .keys()
            .chain(next.edges.keys())
            .filter(|n| !before.contains(*n))
            .cloned()
            .collect();
        match db.commit(b).await {
            Ok(_) => {
                committed += 1;
                m = next;
                last = Some((id, created));
            }
            Err(e) => eprintln!("seed {seed}: random batch rejected: {e:?}"),
        }
    }
    Built {
        db,
        model: m,
        rng: r,
        attempted,
        committed,
    }
}

/// A random read context at `tx`.
fn random_context(r: &mut Mix, tx: Tx) -> (OracleContext, Vec<String>, Option<&'static str>) {
    let as_of = if r.chance(15) {
        golden_today()
    } else {
        day(DAYS[r.below(DAYS.len())])
            .checked_add_days(r.days(400))
            .unwrap()
    };
    let cutoff = match r.below(10) {
        0..=2 => None,
        3 => Some(day("1980-01-01")),
        4 => Some(day("2040-01-01")),
        _ => Some(
            day(ASSERT_BASE)
                .checked_add_days(r.days(ASSERT_SLOTS * 29))
                .unwrap(),
        ),
    };
    let labels: Vec<String> = HELD
        .iter()
        .filter(|_| r.chance(55))
        .map(|s| (*s).to_owned())
        .collect();
    let lifecycle: Vec<Lifecycle> = match r.below(5) {
        0 | 1 => vec![Lifecycle::Verified],
        2 => vec![Lifecycle::Proposed, Lifecycle::Verified],
        3 => Lifecycle::ALL.to_vec(),
        _ => vec![
            Lifecycle::Retracted,
            Lifecycle::Rejected,
            Lifecycle::Proposed,
        ],
    };
    let min_tier = match r.below(4) {
        0 => Some("reviewed"),
        1 => Some("expert"),
        _ => None,
    };
    let mut held: BTreeSet<String> = labels.iter().cloned().collect();
    held.insert(PUBLIC.to_owned());
    let ctx = OracleContext {
        tx,
        as_of,
        cutoff,
        labels: held,
        lifecycle,
        min_tier_rank: min_tier.map_or(0, |t| match t {
            "reviewed" => 20,
            _ => 30,
        }),
    };
    (ctx, labels, min_tier)
}

#[derive(Clone)]
struct Ctx {
    o: OracleContext,
    labels: Vec<String>,
    min_tier: Option<&'static str>,
}

impl Ctx {
    fn at(&self, tx: Tx) -> Self {
        let mut c = self.clone();
        c.o.tx = tx;
        c
    }
}

fn random_ctx(r: &mut Mix, head: Tx, pin_head: bool) -> Ctx {
    let tx = if pin_head {
        head
    } else {
        Tx::new(1 + r.next() % head.get()).unwrap()
    };
    let (o, labels, min_tier) = random_context(r, tx);
    Ctx {
        o,
        labels,
        min_tier,
    }
}

type Edges = BTreeSet<(u64, String, u32)>;

fn oracle_edges(set: &BTreeSet<OracleEdge>) -> Edges {
    set.iter()
        .map(|e| (e.edge_id.get(), e.kind.clone(), e.far.get()))
        .collect()
}

/// Everything compared for one read context: per node URI the lookup, the
/// outgoing and incoming traversals and the negative treatment, and the
/// undated count of an unfiltered query.
#[derive(Debug, PartialEq, Eq, Default)]
struct Answers {
    lookups: BTreeMap<String, Option<(NodeId, BTreeSet<VersionId>)>>,
    traversals: BTreeMap<(String, &'static str), Edges>,
    undated: u64,
    scans: BTreeMap<&'static str, (Vec<ScanRowKey>, u64)>,
    edge_scan: (Vec<u64>, u64),
    mention_scan: (Vec<(MentionId, Option<NodeId>)>, u64),
    endpoint_scan: (Vec<u64>, u64),
    prefix_scans: Vec<(Vec<u64>, u64)>,
    projected: BTreeMap<String, Vec<Projected>>,
}

/// One edge as a projected read returns it: ID, attributes, author, commit
/// time of its creation and creating batch.
type Projected = (
    u64,
    Option<BTreeMap<String, String>>,
    Option<String>,
    Option<TimestampUs>,
    Option<String>,
);

/// The commit time of every commit, read from the manifests.
type Stamps = BTreeMap<Tx, TimestampUs>;

/// The compared edge projections: every attribute and every metadata
/// field, and an attribute key list (one key never set) with the author.
fn projections() -> [(&'static str, VersionProjection); 2] {
    [
        (
            "all",
            VersionProjection {
                include_attrs: AttrSelection::All,
                include_created_by: true,
                include_committed_at: true,
                include_batch_id: true,
                ..VersionProjection::default()
            },
        ),
        (
            "keys",
            VersionProjection {
                include_attrs: AttrSelection::Keys(BTreeSet::from([
                    "w".to_owned(),
                    "absent".to_owned(),
                ])),
                include_created_by: true,
                ..VersionProjection::default()
            },
        ),
    ]
}

/// Edge `e` as a read with projection `p` must return it: an edge scan
/// row (`scan_row`) always carries `attrs`, every attribute unless a key
/// list narrows them.
fn oracle_projected(
    o: &CanonicalOracle,
    e: EdgeId,
    p: &VersionProjection,
    stamps: &Stamps,
    scan_row: bool,
) -> Projected {
    let row = o.edge(e).unwrap();
    let attrs = match &p.include_attrs {
        AttrSelection::None if !scan_row => None,
        AttrSelection::None | AttrSelection::All => Some(row.attrs.clone()),
        AttrSelection::Keys(keys) => Some(
            row.attrs
                .iter()
                .filter(|(k, _)| keys.contains(*k))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        ),
    };
    (
        e.get(),
        attrs,
        p.include_created_by.then(|| row.author().to_owned()),
        p.include_committed_at
            .then(|| stamps.get(&row.created_tx).copied())
            .flatten(),
        p.include_batch_id
            .then(|| o.edge_created_batch(e).map(str::to_owned))
            .flatten(),
    )
}

/// The projected fields of an engine response entry.
fn engine_projected(
    edge_id: EdgeId,
    attrs: Option<BTreeMap<String, String>>,
    d: &EdgeDetails,
) -> Projected {
    (
        edge_id.get(),
        attrs,
        d.created_by.clone(),
        d.committed_at,
        d.batch_id.as_ref().map(|b| b.as_str().to_owned()),
    )
}

/// The `(source, destination)` URI prefixes of the compared prefix edge
/// scans: a prefix of some document URIs to any node with a slash URI
/// (never an erased node's tombstone), any node to an erased node, and
/// prefixes only URI aliases (some created after their node) match.
const PREFIX_SCANS: [(Option<&str>, Option<&str>); 4] = [
    (Some("/doc/1"), Some("/")),
    (None, Some(ERASED_URI_PREFIX)),
    (Some("/alias/"), None),
    (None, Some("/alias/late/")),
];

/// The endpoint lists of the compared endpoint edge scan: the URIs at even
/// positions as sources, at odd positions as destinations.
fn endpoint_lists(uris: &[String]) -> (Vec<String>, Vec<String>) {
    let pick = |parity: usize| {
        uris.iter()
            .enumerate()
            .filter(|(i, _)| i % 2 == parity)
            .map(|(_, u)| u.clone())
            .take(normadb_query::types::MAX_SCAN_ENDPOINT_URIS)
            .collect()
    };
    (pick(0), pick(1))
}

type ScanRowKey = (i32, u32, u64, bool);

fn scan_row_key(r: &OracleScanRow) -> ScanRowKey {
    (r.valid_from.0, r.node.get(), r.version.get(), r.superseded)
}

struct ScanCase {
    name: &'static str,
    spec: OracleScan,
    limit: u32,
    max_bytes: Option<u32>,
    text: Option<u32>,
    strict_bounds: bool,
}

fn scan_cases(c: &OracleContext, uris: &[String]) -> Vec<ScanCase> {
    let shift = |n: i32| c.as_of.checked_add_days(n).unwrap();
    vec![
        ScanCase {
            name: "in_force",
            spec: OracleScan::default(),
            limit: 1_000,
            max_bytes: None,
            text: None,
            strict_bounds: false,
        },
        ScanCase {
            name: "timeline_desc",
            spec: OracleScan {
                timeline: true,
                desc: true,
                ..OracleScan::default()
            },
            limit: 5,
            max_bytes: None,
            text: None,
            strict_bounds: false,
        },
        ScanCase {
            name: "timeline_window_superseded",
            spec: OracleScan {
                timeline: true,
                window_from: Some(shift(-3_000)),
                window_to: Some(shift(2_000)),
                include_superseded: true,
                ..OracleScan::default()
            },
            limit: 1_000,
            max_bytes: None,
            text: Some(7),
            strict_bounds: false,
        },
        ScanCase {
            name: "in_force_valid_from_desc",
            spec: OracleScan {
                valid_from_min: Some(day(DAYS[3])),
                desc: true,
                ..OracleScan::default()
            },
            limit: 4,
            max_bytes: None,
            text: None,
            strict_bounds: false,
        },
        ScanCase {
            name: "timeline_filtered_budget",
            spec: OracleScan {
                timeline: true,
                window_from: Some(c.as_of),
                valid_from_min: Some(day(DAYS[1])),
                valid_from_end: Some(shift(1)),
                kinds: vec!["doc".to_owned()],
                ..OracleScan::default()
            },
            limit: 1_000,
            max_bytes: Some(1_500),
            text: None,
            strict_bounds: true,
        },
        ScanCase {
            name: "timeline_nodes",
            spec: OracleScan {
                timeline: true,
                window_to: Some(c.as_of),
                include_superseded: true,
                nodes: uris.iter().take(4).cloned().collect(),
                exclude_flags: vec!["disputed".to_owned()],
                scopes: vec!["o".to_owned()],
                ..OracleScan::default()
            },
            limit: 3,
            max_bytes: Some(1),
            text: None,
            strict_bounds: false,
        },
    ]
}

fn scan_request(
    ctx: &Ctx,
    overlay: Option<&BatchId>,
    case: &ScanCase,
    cursor: Option<String>,
) -> ScanRequest {
    let c = &ctx.o;
    let s = &case.spec;
    let windowed = s.window_from.is_some() || s.window_to.is_some();
    let bounded = s.valid_from_min.is_some() || s.valid_from_end.is_some();
    let valid_from = if case.strict_bounds {
        ValidFromRange {
            gt: s.valid_from_min.map(|d| d.checked_add_days(-1).unwrap()),
            lte: s.valid_from_end.map(|d| d.checked_add_days(-1).unwrap()),
            ..ValidFromRange::default()
        }
    } else {
        ValidFromRange {
            gte: s.valid_from_min,
            lt: s.valid_from_end,
            ..ValidFromRange::default()
        }
    };
    ScanRequest {
        tx: Some(c.tx),
        as_of: Some(iso(c.as_of)),
        assertion_cutoff: c.cutoff,
        lifecycle: Some(c.lifecycle.clone()),
        min_tier: ctx.min_tier.map(str::to_owned),
        labels: Some(ctx.labels.clone()),
        overlay: overlay.cloned(),
        mode: if s.timeline {
            ScanMode::Timeline
        } else {
            ScanMode::InForce
        },
        window: windowed.then_some(ScanWindow {
            from: s.window_from,
            to: s.window_to,
        }),
        valid_from: bounded.then_some(valid_from),
        include_superseded: s.include_superseded,
        order: if s.desc {
            ScanOrder::ValidFromDesc
        } else {
            ScanOrder::ValidFromAsc
        },
        filter: QueryFilter {
            scope: s.scopes.clone(),
            kinds: s.kinds.clone(),
            variants: s.variants.clone(),
            nodes: s.nodes.clone(),
            exclude_flags: s.exclude_flags.clone(),
            ..QueryFilter::default()
        },
        page: ScanPage {
            limit: Some(case.limit),
            cursor,
        },
        count: true,
        text: case.text.map(|m| ScanTextOptions {
            max_bytes_per_row: m.into(),
        }),
        budget: ScanBudget {
            max_bytes: case.max_bytes,
        },
        ..ScanRequest::default()
    }
}

async fn engine_scan(
    engine: &QueryEngine,
    who: &Identity,
    ctx: &Ctx,
    overlay: Option<&BatchId>,
    case: &ScanCase,
) -> Result<(Vec<ScanRowKey>, u64), String> {
    let mut rows = Vec::new();
    let mut total: Option<u64> = None;
    let mut cursor = None;
    for _ in 0..5_000 {
        let req = scan_request(ctx, overlay, case, cursor.take());
        let resp = engine
            .scan(who, &req)
            .await
            .map_err(|e| format!("scan {} failed: {e:?}", case.name))?;
        let n = resp.rows.len();
        if n > usize::try_from(case.limit).unwrap() || (n == 0 && resp.next_cursor.is_some()) {
            return Err(format!("scan {}: a page of {n} rows", case.name));
        }
        if case.max_bytes == Some(1) && n > 1 {
            return Err(format!("scan {}: {n} rows over a 1-byte budget", case.name));
        }
        match (total, resp.total_count) {
            (_, None) => return Err(format!("scan {}: no total_count", case.name)),
            (None, t) => total = t,
            (Some(a), Some(b)) if a != b => {
                return Err(format!("scan {}: total_count {a} then {b}", case.name));
            }
            _ => {}
        }
        for r in &resp.rows {
            if let Some(m) = case.text {
                let max = usize::try_from(m).unwrap();
                let ok = r.text.as_ref().is_some_and(|t| t.text.len() <= max);
                if !ok {
                    return Err(format!("scan {}: bad text {:?}", case.name, r.text));
                }
            } else if r.text.is_some() {
                return Err(format!("scan {}: unrequested text", case.name));
            }
            if !case.spec.include_superseded && r.version.superseded {
                return Err(format!("scan {}: superseded row", case.name));
            }
            rows.push((
                r.version.valid_from.0,
                r.version.node_id.get(),
                r.version.version_id.get(),
                r.version.superseded,
            ));
        }
        match resp.next_cursor {
            None => return Ok((rows, total.unwrap_or(0))),
            Some(next) => cursor = Some(next),
        }
    }
    Err(format!("scan {}: too many pages", case.name))
}

async fn engine_edge_scan(
    engine: &QueryEngine,
    who: &Identity,
    ctx: &Ctx,
    overlay: Option<&BatchId>,
    filter: QueryFilter,
) -> Result<(Vec<u64>, u64), String> {
    let (rows, total) = engine_edge_rows(
        engine,
        who,
        ctx,
        overlay,
        filter,
        &VersionProjection::default(),
    )
    .await?;
    if let Some(r) = rows
        .iter()
        .find(|r| r.edge.details != EdgeDetails::default())
    {
        return Err(format!(
            "edge scan: unrequested details {:?}",
            r.edge.details
        ));
    }
    Ok((rows.iter().map(|r| r.edge.edge_id.get()).collect(), total))
}

async fn engine_edge_rows(
    engine: &QueryEngine,
    who: &Identity,
    ctx: &Ctx,
    overlay: Option<&BatchId>,
    filter: QueryFilter,
    projection: &VersionProjection,
) -> Result<(Vec<ScanEdgeRow>, u64), String> {
    let (pages, total) = engine_item_pages(
        engine,
        who,
        ctx,
        overlay,
        ScanTarget::Edges,
        filter,
        projection,
    )
    .await?;
    let edges = pages.into_iter().filter_map(|p| p.edges).flatten();
    Ok((edges.collect(), total))
}

/// Every page of an edge or mention scan, and its total count.
async fn engine_item_pages(
    engine: &QueryEngine,
    who: &Identity,
    ctx: &Ctx,
    overlay: Option<&BatchId>,
    target: ScanTarget,
    filter: QueryFilter,
    projection: &VersionProjection,
) -> Result<(Vec<ScanResponse>, u64), String> {
    let c = &ctx.o;
    let mut pages = Vec::new();
    let mut total = None;
    let mut cursor = None;
    for _ in 0..5_000 {
        let req = ScanRequest {
            target,
            tx: Some(c.tx),
            as_of: Some(iso(c.as_of)),
            assertion_cutoff: c.cutoff,
            lifecycle: Some(c.lifecycle.clone()),
            min_tier: ctx.min_tier.map(str::to_owned),
            labels: Some(ctx.labels.clone()),
            overlay: overlay.cloned(),
            page: ScanPage {
                limit: Some(7),
                cursor: cursor.take(),
            },
            count: true,
            filter: filter.clone(),
            projection: projection.clone(),
            ..ScanRequest::default()
        };
        let mut resp = engine
            .scan(who, &req)
            .await
            .map_err(|e| format!("{target:?} scan failed: {e:?}"))?;
        let rows =
            resp.edges.as_ref().map_or(0, Vec::len) + resp.mentions.as_ref().map_or(0, Vec::len);
        if !resp.rows.is_empty() || rows > 7 {
            return Err(format!("{target:?} scan: a page of {rows} rows"));
        }
        if total.is_some() && total != resp.total_count {
            return Err(format!(
                "{target:?} scan: total_count {total:?} then {:?}",
                resp.total_count
            ));
        }
        total = resp.total_count;
        cursor = resp.next_cursor.take();
        pages.push(resp);
        if cursor.is_none() {
            return Ok((pages, total.unwrap_or(u64::MAX)));
        }
    }
    Err(format!("{target:?} scan: too many pages"))
}

impl Answers {
    /// Human-readable differences between `self` (named `a`) and `other`
    /// (named `b`).
    fn diff_named(&self, other: &Self, a: &str, b: &str) -> Vec<String> {
        let mut out = Vec::new();
        for (k, v) in &self.lookups {
            if other.lookups.get(k) != Some(v) {
                out.push(format!(
                    "lookup {k}: {a} {v:?}, {b} {:?}",
                    other.lookups.get(k)
                ));
            }
        }
        for (k, v) in &self.traversals {
            if other.traversals.get(k) != Some(v) {
                out.push(format!(
                    "traverse {k:?}: {a} {v:?}, {b} {:?}",
                    other.traversals.get(k)
                ));
            }
        }
        if self.undated != other.undated {
            out.push(format!(
                "omitted.undated_versions: {a} {}, {b} {}",
                self.undated, other.undated
            ));
        }
        for (k, v) in &self.scans {
            if other.scans.get(k) != Some(v) {
                out.push(format!("scan {k}: {a} {v:?}, {b} {:?}", other.scans.get(k)));
            }
        }
        if self.edge_scan != other.edge_scan {
            out.push(format!(
                "edge scan: {a} {:?}, {b} {:?}",
                self.edge_scan, other.edge_scan
            ));
        }
        if self.mention_scan != other.mention_scan {
            out.push(format!(
                "mention scan: {a} {:?}, {b} {:?}",
                self.mention_scan, other.mention_scan
            ));
        }
        if self.endpoint_scan != other.endpoint_scan {
            out.push(format!(
                "endpoint edge scan: {a} {:?}, {b} {:?}",
                self.endpoint_scan, other.endpoint_scan
            ));
        }
        if self.prefix_scans != other.prefix_scans {
            out.push(format!(
                "prefix edge scans {PREFIX_SCANS:?}: {a} {:?}, {b} {:?}",
                self.prefix_scans, other.prefix_scans
            ));
        }
        for k in self.projected.keys().chain(other.projected.keys()) {
            if self.projected.get(k) != other.projected.get(k) {
                out.push(format!(
                    "projected {k}: {a} {:?}, {b} {:?}",
                    self.projected.get(k),
                    other.projected.get(k)
                ));
            }
        }
        out
    }

    /// Differences between the engine (`self`) and the oracle.
    fn diff(&self, oracle: &Self) -> Vec<String> {
        self.diff_named(oracle, "engine", "oracle")
    }
}

const NEGATIVE: &str = "attacks";

/// The URIs of every node created at or before `tx`, then every URI alias
/// created at or before `tx`.
fn uris_at(o: &CanonicalOracle, tx: Tx) -> Vec<String> {
    o.node_ids()
        .filter_map(|n| o.node(n))
        .filter(|r| r.created_tx <= tx)
        .map(|r| r.uri.clone())
        .chain(
            o.aliases()
                .filter(|a| a.created_tx <= tx)
                .map(|a| a.uri.clone()),
        )
        .collect()
}

fn oracle_answers(
    db: &GoldenDb,
    o: &CanonicalOracle,
    ctx: &OracleContext,
    uris: &[String],
    stamps: Option<&Stamps>,
) -> Answers {
    let pack = &db.pack;
    let mut a = Answers {
        undated: o.undated_versions(pack, ctx),
        ..Answers::default()
    };
    for case in scan_cases(ctx, uris) {
        let rows: Vec<ScanRowKey> = o
            .scan(pack, ctx, &case.spec)
            .iter()
            .map(scan_row_key)
            .collect();
        let n = rows.len() as u64;
        a.scans.insert(case.name, (rows, n));
    }
    let edges: Vec<u64> = o
        .edge_ids()
        .filter(|e| o.edge_eligible(pack, ctx, *e) && o.edge_ends_readable(ctx, *e))
        .map(EdgeId::get)
        .collect();
    let n = edges.len() as u64;
    let (srcs, dsts) = endpoint_lists(uris);
    let survivors = |list: &[String]| -> BTreeSet<NodeId> {
        list.iter()
            .filter_map(|u| o.node_by_uri_at(u, ctx.tx))
            .map(|n| o.resolve(n, ctx.tx))
            .collect()
    };
    let (srcs, dsts) = (survivors(&srcs), survivors(&dsts));
    let ends: Vec<u64> = edges
        .iter()
        .copied()
        .filter(|&e| {
            o.edge(EdgeId::new(e).unwrap()).is_some_and(|r| {
                srcs.contains(&o.resolve(r.src_node, ctx.tx))
                    && r.dst_node
                        .is_some_and(|d| dsts.contains(&o.resolve(d, ctx.tx)))
            })
        })
        .collect();
    a.endpoint_scan = (ends.clone(), ends.len() as u64);
    let under = |prefix: Option<&str>| -> Option<BTreeSet<NodeId>> {
        prefix.map(|p| {
            o.node_ids()
                .filter(|&n| o.uris_at(n, ctx.tx).any(|u| u.starts_with(p)))
                .map(|n| o.resolve(n, ctx.tx))
                .collect()
        })
    };
    for (src, dst) in PREFIX_SCANS {
        let (src, dst) = (under(src), under(dst));
        let hits: Vec<u64> = edges
            .iter()
            .copied()
            .filter(|&e| {
                o.edge(EdgeId::new(e).unwrap()).is_some_and(|r| {
                    src.as_ref()
                        .is_none_or(|s| s.contains(&o.resolve(r.src_node, ctx.tx)))
                        && dst.as_ref().is_none_or(|d| {
                            r.dst_node
                                .is_some_and(|x| d.contains(&o.resolve(x, ctx.tx)))
                        })
                })
            })
            .collect();
        let n = hits.len() as u64;
        a.prefix_scans.push((hits, n));
    }
    if let Some(stamps) = stamps {
        for (name, p) in projections() {
            a.projected.insert(
                format!("edge scan {name}"),
                edges
                    .iter()
                    .map(|&e| oracle_projected(o, EdgeId::new(e).unwrap(), &p, stamps, true))
                    .collect(),
            );
        }
    }
    a.edge_scan = (edges, n);
    let mentions = o.mention_scan(ctx);
    let n = mentions.len() as u64;
    a.mention_scan = (mentions, n);
    let all = BTreeSet::new();
    for uri in uris {
        let n = o.node_by_uri_at(uri, ctx.tx).unwrap();
        if let Some(stamps) = stamps {
            let out = o.traversable(pack, ctx, n, true, &all);
            for (name, p) in projections() {
                a.projected.insert(
                    format!("traverse out {uri} {name}"),
                    out.iter()
                        .map(|e| oracle_projected(o, e.edge_id, &p, stamps, false))
                        .collect(),
                );
            }
        }
        a.lookups.insert(uri.clone(), o.lookup(pack, ctx, n));
        a.traversals.insert(
            (uri.clone(), "out"),
            oracle_edges(&o.traversable(pack, ctx, n, true, &all)),
        );
        a.traversals.insert(
            (uri.clone(), "in"),
            oracle_edges(&o.traversable(pack, ctx, n, false, &all)),
        );
        a.traversals.insert(
            (uri.clone(), "negative"),
            oracle_edges(&o.negative_treatment(pack, ctx, n)),
        );
    }
    a
}

/// The traverse page size, small so that every traversal with more than
/// two entries is compared to the oracle across pages.
const TRAVERSE_PAGE: u32 = 2;

/// The engine's answers for `ctx` (at commit `tx`, optionally over an
/// overlay batch), and the replay level of the query.
async fn engine_answers(
    engine: &QueryEngine,
    who: &Identity,
    ctx: &Ctx,
    overlay: Option<&BatchId>,
    uris: &[String],
    project: bool,
) -> Result<(Answers, ReplayLevel), String> {
    let c = &ctx.o;
    let as_of = iso(c.as_of);
    let mut a = Answers::default();
    let req = LookupRequest {
        tx: Some(c.tx),
        as_of: Some(as_of.clone()),
        assertion_cutoff: c.cutoff,
        lifecycle: Some(c.lifecycle.clone()),
        min_tier: ctx.min_tier.map(str::to_owned),
        labels: Some(ctx.labels.clone()),
        overlay: overlay.cloned(),
        uris: uris.to_vec(),
        ..LookupRequest::default()
    };
    let resp = engine
        .lookup(who, &req)
        .await
        .map_err(|e| format!("lookup failed: {e:?}"))?;
    for (uri, got) in uris.iter().zip(&resp.results) {
        let got = got.as_ref().map(|g| {
            (
                g.node.node_id,
                g.versions
                    .iter()
                    .map(normadb_query::LookupVersion::version_id)
                    .collect::<BTreeSet<VersionId>>(),
            )
        });
        a.lookups.insert(uri.clone(), got);
    }
    for uri in uris {
        for (dir, kinds, key) in [
            (Direction::Out, vec![], "out"),
            (Direction::In, vec![], "in"),
            (Direction::In, vec![NEGATIVE.to_owned()], "negative"),
        ] {
            let mut req = TraverseRequest {
                tx: Some(c.tx),
                as_of: Some(as_of.clone()),
                assertion_cutoff: c.cutoff,
                as_of_tx_time: None,
                lifecycle: Some(c.lifecycle.clone()),
                min_tier: ctx.min_tier.map(str::to_owned),
                labels: Some(ctx.labels.clone()),
                overlay: overlay.cloned(),
                node: uri.clone(),
                direction: dir,
                edge_kinds: kinds,
                limit: Some(TRAVERSE_PAGE),
                cursor: None,
                projection: normadb_query::VersionProjection::default(),
                include_source: false,
                budget: normadb_query::ScanBudget::default(),
            };
            let mut entries = Vec::new();
            loop {
                let resp = engine
                    .traverse(who, &req)
                    .await
                    .map_err(|e| format!("traverse {uri} {key} failed: {e:?}"))?;
                let n = resp.entries.len();
                if n > TRAVERSE_PAGE as usize || (n == 0 && resp.next_cursor.is_some()) {
                    return Err(format!("traverse {uri} {key}: a page of {n} entries"));
                }
                if let Some(e) = resp
                    .entries
                    .iter()
                    .find(|e| e.attrs.is_some() || e.details != EdgeDetails::default())
                {
                    return Err(format!("traverse {uri} {key}: unrequested metadata {e:?}"));
                }
                entries.extend(
                    resp.entries
                        .iter()
                        .map(|e| (e.edge_id.get(), e.kind.clone(), e.far.node_id.get())),
                );
                match resp.next_cursor {
                    None => break,
                    Some(next) => req.cursor = Some(next),
                }
            }
            let set: Edges = entries.iter().cloned().collect();
            if set.len() != entries.len() {
                return Err(format!("traverse {uri} {key}: an entry on two pages"));
            }
            a.traversals.insert((uri.clone(), key), set);
        }
        if project {
            for (name, p) in projections() {
                let got = Box::pin(engine_traverse_projected(
                    engine, who, ctx, overlay, uri, &p,
                ))
                .await?;
                a.projected
                    .insert(format!("traverse out {uri} {name}"), got);
            }
        }
    }
    let q: QueryRequest = serde_json::from_value(json!({
        "tx": c.tx,
        "as_of": as_of,
        "assertion_cutoff": c.cutoff.map(iso),
        "lifecycle": c.lifecycle,
        "min_tier": ctx.min_tier,
        "labels": ctx.labels,
        "overlay": overlay,
        "query": {"text": "topic"},
        "closure": null,
        "retrieval": {"top_k": 3},
    }))
    .unwrap();
    let resp = engine
        .query(who, &q)
        .await
        .map_err(|e| format!("query failed: {e:?}"))?;
    a.undated = resp.pack.omitted.undated_versions;
    for case in scan_cases(c, uris) {
        let got = Box::pin(engine_scan(engine, who, ctx, overlay, &case)).await?;
        a.scans.insert(case.name, got);
    }
    a.edge_scan = Box::pin(engine_edge_scan(
        engine,
        who,
        ctx,
        overlay,
        QueryFilter::default(),
    ))
    .await?;
    let none = VersionProjection::default();
    let (pages, total) = Box::pin(engine_item_pages(
        engine,
        who,
        ctx,
        overlay,
        ScanTarget::Mentions,
        QueryFilter::default(),
        &none,
    ))
    .await?;
    let mentions = pages.into_iter().filter_map(|p| p.mentions).flatten();
    a.mention_scan = (
        mentions
            .map(|r| (r.mention.mention_id, r.node.map(|n| n.node_id)))
            .collect(),
        total,
    );
    if project {
        for (name, p) in projections() {
            let (rows, _) = Box::pin(engine_edge_rows(
                engine,
                who,
                ctx,
                overlay,
                QueryFilter::default(),
                &p,
            ))
            .await?;
            let mut got: Vec<Projected> = rows
                .into_iter()
                .map(|r| engine_projected(r.edge.edge_id, Some(r.edge.attrs), &r.edge.details))
                .collect();
            got.sort();
            a.projected.insert(format!("edge scan {name}"), got);
        }
    }
    let (src_uris, dst_uris) = endpoint_lists(uris);
    let ends = QueryFilter {
        src_uris,
        dst_uris,
        ..QueryFilter::default()
    };
    a.endpoint_scan = Box::pin(engine_edge_scan(engine, who, ctx, overlay, ends)).await?;
    for (src, dst) in PREFIX_SCANS {
        let filter = QueryFilter {
            src_uri_prefix: src.map(str::to_owned),
            dst_uri_prefix: dst.map(str::to_owned),
            ..QueryFilter::default()
        };
        a.prefix_scans
            .push(Box::pin(engine_edge_scan(engine, who, ctx, overlay, filter)).await?);
    }
    Ok((a, resp.pack.replay.level))
}

/// The outgoing traversal of `uri` with projection `p`, every page, sorted
/// by edge ID.
async fn engine_traverse_projected(
    engine: &QueryEngine,
    who: &Identity,
    ctx: &Ctx,
    overlay: Option<&BatchId>,
    uri: &str,
    p: &VersionProjection,
) -> Result<Vec<Projected>, String> {
    let c = &ctx.o;
    let mut req = TraverseRequest {
        tx: Some(c.tx),
        as_of: Some(iso(c.as_of)),
        assertion_cutoff: c.cutoff,
        as_of_tx_time: None,
        lifecycle: Some(c.lifecycle.clone()),
        min_tier: ctx.min_tier.map(str::to_owned),
        labels: Some(ctx.labels.clone()),
        overlay: overlay.cloned(),
        node: uri.to_owned(),
        direction: Direction::Out,
        edge_kinds: vec![],
        limit: Some(TRAVERSE_PAGE),
        cursor: None,
        projection: p.clone(),
        include_source: false,
        budget: ScanBudget::default(),
    };
    let mut out = Vec::new();
    for _ in 0..5_000 {
        let resp = engine
            .traverse(who, &req)
            .await
            .map_err(|e| format!("projected traverse {uri} failed: {e:?}"))?;
        out.extend(
            resp.entries
                .into_iter()
                .map(|e| engine_projected(e.edge_id, e.attrs, &e.details)),
        );
        match resp.next_cursor {
            None => {
                out.sort();
                return Ok(out);
            }
            Some(next) => req.cursor = Some(next),
        }
    }
    Err(format!("projected traverse {uri}: too many pages"))
}

/// Uniqueness: at most one eligible verified version per version key of a
/// superseding kind, under an all-seeing context at `(T, D, A)`.
fn check_uniqueness(db: &GoldenDb, o: &CanonicalOracle, ctx: &OracleContext) -> Vec<String> {
    let god = OracleContext {
        labels: HELD
            .iter()
            .map(|s| (*s).to_owned())
            .chain([PUBLIC.to_owned()])
            .collect(),
        lifecycle: vec![Lifecycle::Verified],
        min_tier_rank: 0,
        ..ctx.clone()
    };
    let mut god = god;
    god.labels.remove("wall:x");
    let mut per_key: BTreeMap<(NodeId, String), Vec<VersionId>> = BTreeMap::new();
    for v in o.eligible_versions(&db.pack, &god) {
        let row = o.version(v).unwrap();
        if o.kind_supersedes(&db.pack, row.node_id) {
            per_key
                .entry((row.node_id, row.variant.clone()))
                .or_default()
                .push(v);
        }
    }
    per_key
        .into_iter()
        .filter(|(_, vs)| vs.len() > 1)
        .map(|(k, vs)| format!("uniqueness: key {k:?} has eligible verified versions {vs:?}"))
        .collect()
}

/// Cutoff equals truncation: at a bounded cutoff the oracle's eligible
/// versions and traversable edges equal those at unbounded cutoff on the
/// truncated database. Mention scans are left out: a mention has no
/// assertion day of its own.
fn check_truncation(
    db: &GoldenDb,
    o: &CanonicalOracle,
    ctx: &OracleContext,
    uris: &[String],
) -> Vec<String> {
    let Some(a) = ctx.cutoff else {
        return Vec::new();
    };
    let t = o.truncated(ctx.tx, a);
    let unbounded = OracleContext {
        cutoff: None,
        ..ctx.clone()
    };
    let mut bad = Vec::new();
    let want = o.eligible_versions(&db.pack, ctx);
    let got = t.eligible_versions(&db.pack, &unbounded);
    if want != got {
        bad.push(format!(
            "truncation: eligible at cutoff {want:?} != truncated {got:?}"
        ));
    }
    let mut x = oracle_answers(db, o, ctx, uris, None);
    let mut y = oracle_answers(db, &t, &unbounded, uris, None);
    for side in [&mut x, &mut y] {
        side.undated = 0;
        side.mention_scan = Default::default();
    }
    bad.extend(
        x.diff_named(&y, "at cutoff", "truncated")
            .into_iter()
            .map(|d| format!("truncation: {d}")),
    );
    bad
}

/// The in-force path each segment of `m` takes under `cutoff`.
async fn paths(store: &DatabaseStore, m: &Manifest, cutoff: Option<Day>) -> Vec<CutoffPath> {
    let mut out = Vec::new();
    for s in &m.segments {
        let Some(f) = s.index.iter().find(|f| f.name == "temporal") else {
            continue;
        };
        let bytes = store
            .read_file(&FileRef::new(f.path.clone(), f.size, f.sha256))
            .await
            .unwrap();
        out.push(TemporalSidecar::open(bytes).unwrap().cutoff_path(cutoff));
    }
    out
}

/// Rebuild: every sidecar and patch of `m` rebuilt from canonical rows
/// (patches by the independent oracle) equals the recorded and the stored
/// bytes.
async fn check_rebuild(db: &GoldenDb, m: &Manifest, when: &str) -> Vec<String> {
    let recorded = manifest_sidecar_hashes(m);
    let stored = stored_sidecar_hashes(&db.store, m).await.unwrap();
    let rebuilt = rebuilt_sidecar_hashes(&db.store, m, &db.pack)
        .await
        .unwrap();
    let mut bad = Vec::new();
    for (k, h) in &recorded {
        if stored.get(k) != Some(h) {
            bad.push(format!(
                "rebuild {when}: stored {k} differs from the manifest"
            ));
        }
        if rebuilt.get(k) != Some(h) {
            bad.push(format!(
                "rebuild {when}: {k} recorded {h}, rebuilt {:?}",
                rebuilt.get(k)
            ));
        }
    }
    for k in rebuilt.keys() {
        if !recorded.contains_key(k) {
            bad.push(format!("rebuild {when}: rebuilt {k} is not recorded"));
        }
    }
    bad
}

#[derive(Default, Debug)]
struct Tally {
    seeds: usize,
    batches_attempted: usize,
    batches_committed: usize,
    segments_before: usize,
    patched_segments: usize,
    contexts: usize,
    bounded_contexts: usize,
    nonempty_lookups: usize,
    mentions_listed: usize,
    undated_nonzero: usize,
    superseded_seen: usize,
    void_versions: usize,
    paths: BTreeMap<String, usize>,
    overlay_contexts: usize,
    reconstructed_contexts: usize,
    sidecars_rebuilt: usize,
    pruned_state_rows: u64,
}

/// Compares the engine with the oracle under `ctx`, and checks the
/// oracle-only properties.
#[expect(
    clippy::too_many_arguments,
    reason = "a test helper mirroring the full read context"
)]
async fn compare(
    engine: &QueryEngine,
    who: &Identity,
    db: &GoldenDb,
    o: &CanonicalOracle,
    ctx: &Ctx,
    want_level: Option<ReplayLevel>,
    tally: &mut Tally,
    bad: &mut Vec<String>,
) {
    let uris = uris_at(o, ctx.o.tx);
    let tag = |what: &str| {
        format!(
            "tx={} as_of={} cutoff={:?} labels={:?} L={:?} min_tier={:?}: {what}",
            ctx.o.tx.get(),
            iso(ctx.o.as_of),
            ctx.o.cutoff.map(iso),
            ctx.labels,
            ctx.o.lifecycle,
            ctx.min_tier
        )
    };
    tally.contexts += 1;
    tally.bounded_contexts += usize::from(ctx.o.cutoff.is_some());
    let eligible = o.eligible_versions(&db.pack, &ctx.o);
    tally.nonempty_lookups += eligible.len();
    tally.mentions_listed += o.mention_scan(&ctx.o).len();
    tally.superseded_seen += o
        .version_ids()
        .filter(|v| {
            o.superseded(&db.pack, *v, ctx.o.tx, ctx.o.as_of, ctx.o.cutoff)
                && !o.version(*v).is_some_and(|r| r.void)
        })
        .count();
    let stamps = if want_level == Some(ReplayLevel::Reconstructed) {
        None
    } else {
        Some(commit_stamps(db, ctx.o.tx).await)
    };
    let want = oracle_answers(db, o, &ctx.o, &uris, stamps.as_ref());
    tally.undated_nonzero += usize::from(want.undated > 0);
    bad.extend(check_uniqueness(db, o, &ctx.o).iter().map(|b| tag(b)));
    bad.extend(
        check_truncation(db, o, &ctx.o, &uris)
            .iter()
            .map(|b| tag(b)),
    );
    match engine_answers(engine, who, ctx, None, &uris, stamps.is_some()).await {
        Err(e) => bad.push(tag(&e)),
        Ok((got, level)) => {
            bad.extend(got.diff(&want).iter().map(|d| tag(d)));
            if let Some(l) = want_level {
                if level != l {
                    bad.push(tag(&format!("replay level {level:?}, want {l:?}")));
                }
            }
        }
    }
}

/// The commit time of every commit up to `tx`, from the manifests.
async fn commit_stamps(db: &GoldenDb, tx: Tx) -> Stamps {
    let mut out = Stamps::new();
    for t in 1..=tx.get() {
        let t = Tx::new(t).unwrap();
        let (m, _) = db.store.read_manifest(t).await.unwrap();
        out.insert(t, m.committed_at);
    }
    out
}

/// Builds `b` on the head without committing it (an overlay batch).
async fn build_overlay(
    db: &GoldenDb,
    b: &GoldenBatch,
) -> Result<normadb_write::build::CommitRequest, String> {
    b.check().map_err(|e| format!("{e:?}"))?;
    let reservation = db
        .committer
        .reserve_ids(estimate_ids(&b.staged))
        .await
        .map_err(|e| format!("{e:?}"))?;
    let (head, _) = db.head().await.map_err(|e| format!("{e:?}"))?;
    let target = head.tx.checked_next().unwrap();
    let req = SegmentBuilder::new()
        .build_batch(
            &db.store,
            &b.staged,
            head.tx,
            target,
            reservation,
            &writer(),
        )
        .await
        .map_err(|e| format!("{e:?}"))?;
    save_built(&db.store, &req)
        .await
        .map_err(|e| format!("{e:?}"))?;
    Ok(req)
}

/// The overlay phase: a random batch is built on the head; overlay reads
/// at the head, served from the index (`Mode::Index`) and from a full
/// post-batch snapshot (`Mode::Reconstructed`), must both equal the oracle
/// on the database after committing exactly that build.
async fn overlay_phase(
    built: &mut Built,
    who: &Identity,
    contexts: usize,
    tally: &mut Tally,
    bad: &mut Vec<String>,
) {
    let (b, next, id) = random_batch(&mut built.rng, &built.model, &mut built.db);
    let db = &mut built.db;
    let req = match build_overlay(db, &b).await {
        Ok(r) => r,
        Err(e) => {
            eprintln!("overlay batch not built: {e}");
            return;
        }
    };
    let (base, _) = db.head().await.unwrap();
    let engines = [
        (
            "index",
            QueryEngine::new(Arc::clone(&db.store)).with_today(golden_today()),
        ),
        (
            "reconstructed",
            QueryEngine::new(Arc::clone(&db.store))
                .with_today(golden_today())
                .with_reconstructed_overlays(),
        ),
    ];
    let pre = CanonicalOracle::load(&db.store, &base).await.unwrap();
    let uris = uris_at(&pre, base.tx);
    let mut seen = Vec::new();
    for _ in 0..contexts {
        let ctx = random_ctx(&mut built.rng, base.tx, true);
        for (mode, engine) in &engines {
            match engine_answers(engine, who, &ctx, Some(&id), &uris, false).await {
                Ok((a, level)) => {
                    if level != ReplayLevel::Overlay {
                        bad.push(format!("overlay read at replay level {level:?}"));
                    }
                    seen.push((*mode, ctx.clone(), a));
                }
                Err(e) if e.contains("InvariantViolation") => return,
                Err(e) => {
                    bad.push(format!("overlay ({mode}): {e}"));
                    return;
                }
            }
        }
    }
    drop(engines);
    let outcome = match db.committer.commit_request(req).await {
        Ok(o) => o,
        Err(e) => {
            bad.push(format!("overlay batch read but not committed: {e:?}"));
            return;
        }
    };
    for (r, id) in &outcome.assigned.versions {
        db.refs.insert(r.clone(), (id.get(), String::new()));
    }
    for (r, id) in &outcome.assigned.edges {
        db.refs.insert(r.clone(), (id.get(), String::new()));
    }
    for (r, id) in &outcome.assigned.mentions {
        db.refs.insert(r.clone(), (id.get(), String::new()));
    }
    built.model = next;
    let (post, _) = db.head().await.unwrap();
    let o = CanonicalOracle::load(&db.store, &post).await.unwrap();
    for (mode, ctx, got) in seen {
        let want = oracle_answers(db, &o, &ctx.at(post.tx).o, &uris, None);
        if mode == "index" {
            tally.overlay_contexts += 1;
        }
        bad.extend(
            got.diff(&want)
                .into_iter()
                .map(|d| format!("overlay ({mode}) cutoff={:?}: {d}", ctx.o.cutoff.map(iso))),
        );
    }
}

/// Deletes every manifest but the head's, so that reads of earlier commits
/// are reconstructed from state history.
async fn drop_old_manifests(db: &GoldenDb, head: Tx) {
    for t in 1..head.get() {
        let _ = db
            .store
            .client()
            .delete(&layout::manifest_path(Tx::new(t).unwrap()))
            .await;
    }
}

async fn run_seed(seed: u64, contexts: usize, prune: bool, tally: &mut Tally) -> Vec<String> {
    let mut built = Box::pin(random_db(seed)).await;
    tally.seeds += 1;
    tally.batches_attempted += built.attempted;
    tally.batches_committed += built.committed;
    let who = reader(&HELD).unwrap();
    let mut bad = Vec::new();
    let mut r = Mix(seed ^ 0xC0FF_EE00);

    let (head, _) = built.db.head().await.unwrap();
    tally.segments_before += head.segments.len();
    tally.patched_segments += head.segments.iter().filter(|s| s.patch.is_some()).count();
    tally.sidecars_rebuilt += manifest_sidecar_hashes(&head).len();
    bad.extend(check_rebuild(&built.db, &head, "before compaction").await);
    let before = CanonicalOracle::load(&built.db.store, &head).await.unwrap();
    tally.void_versions += before
        .version_ids()
        .filter(|v| before.version(*v).is_some_and(|r| r.void))
        .count();
    let engine = QueryEngine::new(Arc::clone(&built.db.store)).with_today(golden_today());
    let mut kept = Vec::new();
    for i in 0..contexts {
        let ctx = random_ctx(&mut r, head.tx, i % 4 == 0);
        if ctx.o.tx == head.tx {
            for p in paths(&built.db.store, &head, ctx.o.cutoff).await {
                *tally.paths.entry(format!("{p:?}")).or_default() += 1;
            }
        }
        Box::pin(compare(
            &engine, &who, &built.db, &before, &ctx, None, tally, &mut bad,
        ))
        .await;
        kept.push(ctx);
    }

    Box::pin(overlay_phase(
        &mut built,
        &who,
        contexts / 4 + 1,
        tally,
        &mut bad,
    ))
    .await;
    let (head, _) = built.db.head().await.unwrap();
    let before = CanonicalOracle::load(&built.db.store, &head).await.unwrap();

    if prune {
        tokio::time::sleep(std::time::Duration::from_millis(1_600)).await;
        for _ in 0..3 {
            let (b, next, _) = random_batch(&mut built.rng, &built.model, &mut built.db);
            if built.db.commit(b).await.is_ok() {
                built.model = next;
            }
        }
        let (h, _) = built.db.head().await.unwrap();
        let settings = DbSettings {
            state_history: StateHistoryPolicy::Seconds(1),
            ..h.settings.clone()
        };
        built.db.committer.commit_settings(settings).await.unwrap();
    }
    let (head, _) = built.db.head().await.unwrap();
    let before_head = CanonicalOracle::load(&built.db.store, &head).await.unwrap();
    if prune {
        bad.extend(check_rebuild(&built.db, &head, "before pruning").await);
    }

    let plan = compact_all(&head).unwrap();
    let out = execute_compaction(&built.db.committer, &plan)
        .await
        .unwrap();
    tally.pruned_state_rows += out.pruned_state_rows;
    let (after_head, _) = built.db.head().await.unwrap();
    assert_eq!(
        after_head.segments.len(),
        1,
        "seed {seed}: compaction output"
    );
    bad.extend(check_rebuild(&built.db, &after_head, "after compaction").await);
    let after = CanonicalOracle::load(&built.db.store, &after_head)
        .await
        .unwrap();
    let engine = QueryEngine::new(Arc::clone(&built.db.store)).with_today(golden_today());
    for ctx in &kept {
        let at_head = ctx.at(head.tx);
        if before_head.eligible_versions(&built.db.pack, &at_head.o)
            != after.eligible_versions(&built.db.pack, &at_head.o)
        {
            bad.push(format!(
                "compaction changed eligibility at the head, cutoff {:?}",
                ctx.o.cutoff.map(iso)
            ));
        }
        if !prune
            && before.eligible_versions(&built.db.pack, &ctx.o)
                != after.eligible_versions(&built.db.pack, &ctx.o)
        {
            bad.push(format!(
                "compaction changed eligibility at tx {}",
                ctx.o.tx.get()
            ));
        }
        if !prune {
            Box::pin(compare(
                &engine, &who, &built.db, &before, ctx, None, tally, &mut bad,
            ))
            .await;
        }
        Box::pin(compare(
            &engine,
            &who,
            &built.db,
            &after,
            &ctx.at(after_head.tx),
            Some(ReplayLevel::Exact),
            tally,
            &mut bad,
        ))
        .await;
    }

    if !prune {
        drop_old_manifests(&built.db, after_head.tx).await;
        let store = Arc::new(DatabaseStore::new(built.db.store.client().clone()));
        let engine = QueryEngine::new(store).with_today(golden_today());
        for ctx in kept.iter().filter(|c| c.o.tx < after_head.tx) {
            tally.reconstructed_contexts += 1;
            Box::pin(compare(
                &engine,
                &who,
                &built.db,
                &after,
                ctx,
                Some(ReplayLevel::Reconstructed),
                tally,
                &mut bad,
            ))
            .await;
        }
    }
    bad.into_iter()
        .map(|b| format!("seed {seed}: {b}"))
        .collect()
}

fn report(bad: &[String], n: usize) -> String {
    format!(
        "{} disagreements, first {n}:\n{}",
        bad.len(),
        bad.iter().take(n).cloned().collect::<Vec<_>>().join("\n")
    )
}

const SEEDS: [u64; 7] = [
    1,
    7,
    42,
    1_234,
    99_991,
    0xDEAD_BEEF,
    8_997_900_993_879_701_606,
];

#[tokio::test(flavor = "multi_thread")]
async fn engine_agrees_with_the_canonical_oracle_on_seeded_random_databases() {
    let mut tally = Tally::default();
    let mut bad = Vec::new();
    for seed in SEEDS {
        bad.extend(Box::pin(run_seed(seed, 24, false, &mut tally)).await);
    }
    println!("oracle tally: {tally:?}");
    assert!(bad.is_empty(), "{}", report(&bad, 20));
    assert!(
        tally.batches_committed * 4 >= tally.batches_attempted * 3,
        "{tally:?}"
    );
    assert!(tally.segments_before >= SEEDS.len() * 4, "{tally:?}");
    assert!(
        tally.patched_segments > 0,
        "patch overrides exercised: {tally:?}"
    );
    assert!(tally.nonempty_lookups > 0, "{tally:?}");
    assert!(tally.mentions_listed > 0, "{tally:?}");
    assert!(tally.bounded_contexts > 0, "{tally:?}");
    assert!(
        tally.undated_nonzero > 0,
        "undated counts exercised: {tally:?}"
    );
    assert!(
        tally.superseded_seen > 0,
        "supersession exercised: {tally:?}"
    );
    assert!(
        tally.void_versions > 0,
        "void versions exercised: {tally:?}"
    );
    for p in ["Unbounded", "Fast", "Before", "Straddling"] {
        assert!(
            tally.paths.get(p).copied().unwrap_or(0) > 0,
            "in-force path {p} exercised: {tally:?}"
        );
    }
    assert!(tally.overlay_contexts > 0, "{tally:?}");
    assert!(tally.reconstructed_contexts > 0, "{tally:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn rebuild_and_eligibility_survive_state_history_pruning() {
    let mut tally = Tally::default();
    let mut bad = Vec::new();
    for seed in [3, 2_024] {
        bad.extend(Box::pin(run_seed(seed, 8, true, &mut tally)).await);
    }
    println!("pruning tally: {tally:?}");
    assert!(bad.is_empty(), "{}", report(&bad, 20));
    assert!(tally.pruned_state_rows > 0, "pruning exercised: {tally:?}");
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 4, failure_persistence: None, ..ProptestConfig::default() })]

    #[test]
    fn engine_agrees_with_the_canonical_oracle_property(seed in any::<u64>()) {
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        let mut tally = Tally::default();
        let bad = rt.block_on(run_seed(seed, 10, false, &mut tally));
        prop_assert!(bad.is_empty(), "{}", report(&bad, 10));
    }
}
