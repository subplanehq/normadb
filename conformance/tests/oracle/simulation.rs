//! Seeded deterministic simulation of one random database.
//!
//! One `SplitMix64` stream per seed drives every step: bulk batches
//! through segments, interactive mutations through the write-ahead log,
//! state patches, retractions, erasures, withdrawals, compactions, WAL
//! flushes, garbage collection and reads, each under a fault plan drawn
//! from the same stream. Faults go through the store's counting layer
//! (`RequestCounts::set_faults`): a GET, ranged GET, HEAD, LIST, PUT
//! or DELETE fails before it reaches the store, loses its response after
//! the store acted on it (a torn write: the object lands, the caller sees
//! an error; a torn listing ends with an error after its first entry), or
//! is delayed by scheduler yields. Whether a request is faulted depends
//! only on the seed, the step, the request kind and path and how many
//! times the step sent that request, never on timing.
//!
//! A write that fails under faults must leave the head untouched or have
//! committed exactly once; it is then retried without faults, and the
//! retry of a committed batch must replay its first outcome. A read under
//! faults must fail or agree with the oracle. After every step, with
//! faults off:
//!
//! 1. the engine, its caches warmed under faults, agrees with the
//!    `CanonicalOracle` under a random read context at a random commit;
//! 2. every recorded query replays at its commit to the same canonical
//!    bytes, at replay level `exact`;
//! 3. `verify` passes on a store with cold caches (the [`CHEAP_CHECKS`]
//!    after every step, every check after the last one), and no batch is
//!    in two commits;
//! 4. every commit still names only files that exist, unless erasure
//!    forced their collection (D28): the segment or log entry that lost a
//!    file has rows of an item erased or withdrawn at the head, as read
//!    when the entry first appeared. A query recorded at such a commit is
//!    no longer replayed, and reads at it may be reconstructed.
//!
//! A failure prints the seed and the step log; reproduce it with
//! `NORMADB_SIM_SEED=<seed> cargo test -p normadb-conformance --test oracle
//! simulation -- --nocapture`, which runs that seed alone and prints its
//! log. `just check` runs [`SEEDS`] seeds of [`STEPS`] steps and replays
//! the first seed to check that its log is deterministic;
//! `.github/workflows/nightly.yml` runs the [`NIGHTLY_SEEDS`] variant
//! with the other `nightly:` ignored tests.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use normadb_conformance::golden::{
    empty_db_on, golden_today, writer, GoldenBatch, GoldenDb, GoldenKind,
};
use normadb_conformance::oracle::{load_segment, load_wal, CanonicalOracle, SegmentTables};
use normadb_maint::{
    compact_all, execute_compaction, execute_wal_flush, gc_plan, gc_sweep, select_wal_flush_plan,
    verify, VerifyCheck, WalFlushTrigger,
};
use normadb_query::{QueryEngine, QueryRequest, ReplayLevel, ReplayRequest};
use normadb_store::{
    is_missing_object, DatabaseStore, Fault, FaultHook, Manifest, ObjectStoreClient, RequestCounts,
    RequestKind,
};
use normadb_types::jcs::CanonicalObject;
use normadb_types::{
    BatchId, CommitKind, EdgeId, ErrorCode, Identity, Lifecycle, NormaError, SegmentId, Sha256,
    TargetType, TimestampUs, Tx, VersionId,
};
use normadb_write::build::snapshot::parse_target_type;
use normadb_write::build::{removal_reaches, Removed};
use serde_json::json;

use super::{
    add_edge, add_version, base_batch, change, compare, engine_answers, iso, oracle_answers,
    random_batch, random_ctx, reader, uris_at, Ctx, Mix, Model, Tally, HELD, PACK,
};

/// Seeds of the default run.
const SEEDS: u64 = 10;
/// Seeds of the nightly run.
const NIGHTLY_SEEDS: u64 = 500;
/// Steps of every seed.
const STEPS: usize = 10;
/// Recorded queries replayed after every step.
const REPLAYS: usize = 2;
/// Selects one seed instead of the default range.
const SEED_ENV: &str = "NORMADB_SIM_SEED";
/// The checks of `verify` after every step but the last. The `oracle`
/// check costs a fixed few hundred lookups however small the database, so
/// it runs after the last step only, while the simulation's own oracle
/// comparison runs after every step.
const CHEAP_CHECKS: [VerifyCheck; 4] = [
    VerifyCheck::Chain,
    VerifyCheck::Files,
    VerifyCheck::Rebuild,
    VerifyCheck::Invariants,
];

const KINDS: [RequestKind; 6] = [
    RequestKind::Get,
    RequestKind::RangedGet,
    RequestKind::Head,
    RequestKind::List,
    RequestKind::Put,
    RequestKind::Delete,
];

#[derive(Clone, Copy, Debug)]
enum Op {
    Batch,
    Mutation,
    StatePatch,
    Retraction,
    Erasure,
    Withdrawal,
    Compaction,
    WalFlush,
    Gc,
    Read,
}

impl Op {
    fn pick(r: &mut Mix) -> Self {
        const WEIGHTED: [(Op, usize); 10] = [
            (Op::Batch, 14),
            (Op::Mutation, 14),
            (Op::StatePatch, 14),
            (Op::Retraction, 8),
            (Op::Erasure, 7),
            (Op::Withdrawal, 4),
            (Op::Compaction, 9),
            (Op::WalFlush, 10),
            (Op::Gc, 10),
            (Op::Read, 10),
        ];
        let total: usize = WEIGHTED.iter().map(|w| w.1).sum();
        let mut roll = r.below(total);
        for (op, w) in WEIGHTED {
            if roll < w {
                return op;
            }
            roll -= w;
        }
        Self::Read
    }
}

/// The faults of one step: the share of requests of `kinds` faulted, per
/// mille, and whether a fault may lose a response.
#[derive(Clone, Debug)]
struct Plan {
    per_mille: u64,
    kinds: Vec<RequestKind>,
    lose: bool,
}

fn draw_plan(r: &mut Mix) -> Option<Plan> {
    if r.chance(40) {
        return None;
    }
    let per_mille = *r.pick(&[20, 100, 250, 500]);
    let mut kinds: Vec<RequestKind> = KINDS.iter().copied().filter(|_| r.chance(50)).collect();
    if kinds.is_empty() {
        kinds.push(*r.pick(&KINDS));
    }
    Some(Plan {
        per_mille,
        kinds,
        lose: r.chance(70),
    })
}

fn fnv(s: &str) -> u64 {
    s.bytes().fold(0xCBF2_9CE4_8422_2325, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01B3)
    })
}

/// The fault hook of `plan` at `step`; every fault it injects is pushed to
/// `fired`.
fn hook(seed: u64, step: usize, plan: Plan, fired: Arc<Mutex<Vec<String>>>) -> Arc<FaultHook> {
    let seen: Mutex<BTreeMap<(RequestKind, String), u64>> = Mutex::default();
    let step = u64::try_from(step).unwrap();
    Arc::new(move |kind, path| {
        let k = u64::try_from(KINDS.iter().position(|x| *x == kind)?).unwrap();
        if !plan.kinds.contains(&kind) {
            return None;
        }
        let nth = *seen
            .lock()
            .unwrap()
            .entry((kind, path.to_owned()))
            .and_modify(|n| *n += 1)
            .or_insert(1);
        let mut m = Mix(seed
            ^ fnv(path)
            ^ step.wrapping_mul(0x9E37_79B9_7F4A_7C15)
            ^ (k << 56)
            ^ nth.rotate_left(32));
        if m.next() % 1_000 >= plan.per_mille {
            return None;
        }
        let fault = match m.next() % 3 {
            0 => Fault::Fail,
            1 if plan.lose => Fault::LoseResponse,
            _ => Fault::Delay(1 + u32::try_from(m.next() % 32).unwrap()),
        };
        fired
            .lock()
            .unwrap()
            .push(format!("{fault:?} {kind:?} {path}"));
        Some(fault)
    })
}

/// One write under test, with the model it leads to once committed.
enum Write {
    Batch {
        b: Box<GoldenBatch>,
        wal: bool,
        next: Model,
        created: Vec<String>,
    },
    Erase {
        target: (TargetType, u64),
        wal: bool,
        next: Model,
    },
    Withdraw {
        id: BatchId,
        next: Model,
    },
    Compact,
    Flush,
    Gc,
}

impl Write {
    fn name(&self) -> String {
        match self {
            Self::Batch { b, wal, .. } => format!(
                "batch {} through the {}",
                b.staged.meta.batch_id,
                if *wal { "log" } else { "segments" }
            ),
            Self::Erase { target, wal, .. } => format!(
                "erase {:?} {} through the {}",
                target.0,
                target.1,
                if *wal { "log" } else { "segments" }
            ),
            Self::Withdraw { id, .. } => format!("withdraw batch {id}"),
            Self::Compact => "compact every segment".to_owned(),
            Self::Flush => "flush the write-ahead log".to_owned(),
            Self::Gc => "collect garbage".to_owned(),
        }
    }

    const fn batch_id(&self) -> Option<&BatchId> {
        match self {
            Self::Batch { b, .. } => Some(&b.staged.meta.batch_id),
            _ => None,
        }
    }
}

/// What a write did: the commit it made, if any, and whether it replayed
/// an earlier commit of the same batch.
struct Done {
    tx: Option<Tx>,
    replayed: bool,
}

/// A query answered at a commit, kept to be replayed later.
struct Record {
    request: QueryRequest,
    token: String,
    sha: Sha256,
    canonical: CanonicalObject,
}

struct Sim {
    seed: u64,
    r: Mix,
    db: GoldenDb,
    model: Model,
    counts: Arc<RequestCounts>,
    who: Identity,
    last: Option<(BatchId, Vec<String>)>,
    committed: BTreeMap<BatchId, Tx>,
    named: BTreeMap<Tx, Vec<String>>,
    owner: BTreeMap<String, SegmentId>,
    refs: BTreeMap<SegmentId, Refs>,
    node_erasures: bool,
    checked: Tx,
    records: Vec<Record>,
    tally: Tally,
    log: Vec<String>,
    faults: Vec<Vec<String>>,
    bad: Vec<String>,
}

fn transient(e: &NormaError) -> bool {
    matches!(
        e.code(),
        ErrorCode::Unavailable
            | ErrorCode::Corrupt
            | ErrorCode::NotCommitter
            | ErrorCode::ReplayUnavailable
    )
}

impl Sim {
    async fn new(seed: u64) -> Self {
        let (client, counts) = ObjectStoreClient::in_memory("sim").unwrap().counted();
        let mut db = empty_db_on(client, GoldenKind::Legal, PACK, false)
            .await
            .unwrap();
        let mut r = Mix(seed);
        let mut model = Model::default();
        let b = base_batch(&mut r, &mut model, &mut db);
        db.commit(b).await.expect("base batch");
        Self {
            seed,
            r,
            db,
            model,
            counts,
            who: reader(&HELD).unwrap(),
            last: None,
            committed: BTreeMap::new(),
            named: BTreeMap::new(),
            owner: BTreeMap::new(),
            refs: BTreeMap::new(),
            node_erasures: false,
            checked: Tx::MIN,
            records: Vec::new(),
            tally: Tally::default(),
            log: Vec::new(),
            faults: Vec::new(),
            bad: Vec::new(),
        }
    }

    /// A store over the same objects with cold caches.
    fn cold(&self) -> Arc<DatabaseStore> {
        Arc::new(DatabaseStore::new(self.db.store.client().clone()))
    }

    async fn head(&self) -> Arc<Manifest> {
        self.cold().read_head(None).await.unwrap().0
    }

    /// Whether a commit after `before` up to `after` changed content: an
    /// ID reservation alone changes none.
    async fn content_commits(&self, before: Tx, after: Tx) -> bool {
        let store = self.cold();
        for t in (before.get() + 1)..=after.get() {
            let (m, _) = store.read_manifest(Tx::new(t).unwrap()).await.unwrap();
            if m.kind != CommitKind::Reserve {
                return true;
            }
        }
        false
    }

    fn arm(&self, step: usize, plan: Option<&Plan>) -> Arc<Mutex<Vec<String>>> {
        let fired = Arc::new(Mutex::new(Vec::new()));
        let hook = plan.map(|p| hook(self.seed, step, p.clone(), Arc::clone(&fired)));
        self.counts.set_faults(hook);
        fired
    }

    /// Clears the fault hook and returns the faults that fired, which
    /// also go to the step's fault log.
    fn disarm(&mut self, fired: &Mutex<Vec<String>>) -> Vec<String> {
        self.counts.set_faults(None);
        let mut out = std::mem::take(&mut *fired.lock().unwrap());
        out.sort();
        if let Some(log) = self.faults.last_mut() {
            log.extend(out.iter().cloned());
        }
        out
    }

    fn live(&self, verified_only: bool) -> Vec<(&'static str, String)> {
        let pick = |ty: &'static str, items: &BTreeMap<String, super::Item>| {
            items
                .iter()
                .filter(|(_, i)| !i.dead && (!verified_only || i.lifecycle == Lifecycle::Verified))
                .map(|(n, _)| (ty, n.clone()))
                .collect::<Vec<_>>()
        };
        let mut out = pick("version", &self.model.versions);
        out.extend(pick("edge", &self.model.edges));
        out
    }

    fn created(&self, next: &Model) -> Vec<String> {
        next.versions
            .keys()
            .chain(next.edges.keys())
            .filter(|n| !self.model.versions.contains_key(*n) && !self.model.edges.contains_key(*n))
            .cloned()
            .collect()
    }

    /// The write of `op`, or why there is none.
    fn plan_write(&mut self, op: Op) -> Result<Write, &'static str> {
        let wal = self.r.chance(75);
        match op {
            Op::Batch => {
                let (b, next, _) = random_batch(&mut self.r, &self.model, &mut self.db);
                let created = self.created(&next);
                Ok(Write::Batch {
                    b: Box::new(b),
                    wal: false,
                    next,
                    created,
                })
            }
            Op::Mutation => {
                let mut next = self.model.clone();
                let mut b = self.db.batch().scope("o");
                for _ in 0..(1 + self.r.below(3)) {
                    if self.r.chance(60) {
                        let mut nodes = next.docs.clone();
                        nodes.extend(next.memos.iter().cloned());
                        let node = self.r.pick(&nodes).clone();
                        b = add_version(&mut self.r, &mut next, b, &node);
                    } else {
                        b = add_edge(&mut self.r, &mut next, b);
                    }
                }
                let created = self.created(&next);
                Ok(Write::Batch {
                    b: Box::new(b),
                    wal: true,
                    next,
                    created,
                })
            }
            Op::StatePatch | Op::Retraction => {
                let live = self.live(matches!(op, Op::Retraction));
                if live.is_empty() {
                    return Err("no item to change");
                }
                let (ty, name) = self.r.pick(&live).clone();
                let mut next = self.model.clone();
                let b = self.db.batch().scope("o");
                let edge = ty == "edge";
                let mut item = if edge {
                    next.edges[&name].clone()
                } else {
                    next.versions[&name].clone()
                };
                let b = if matches!(op, Op::Retraction) {
                    item.lifecycle = Lifecycle::Retracted;
                    b.change(ty, &name, json!({"lifecycle": "retracted"}))
                } else {
                    change(&mut self.r, &mut next, ty, &name, &mut item, b)
                };
                if edge {
                    next.edges.insert(name, item);
                } else {
                    next.versions.insert(name, item);
                }
                Ok(Write::Batch {
                    b: Box::new(b),
                    wal,
                    next,
                    created: Vec::new(),
                })
            }
            Op::Erasure => {
                let live = self.live(false);
                if live.is_empty() {
                    return Err("no item to erase");
                }
                let (ty, name) = self.r.pick(&live).clone();
                let id = self.db.id(&name).map_err(|_| "an item without an ID")?;
                let mut next = self.model.clone();
                let (target, items) = if ty == "edge" {
                    (TargetType::Edge, &mut next.edges)
                } else {
                    (TargetType::Version, &mut next.versions)
                };
                if let Some(i) = items.get_mut(&name) {
                    i.dead = true;
                }
                Ok(Write::Erase {
                    target: (target, id),
                    wal,
                    next,
                })
            }
            Op::Withdrawal => {
                let (id, created) = self.last.clone().ok_or("no batch to withdraw")?;
                let mut next = self.model.clone();
                for c in created {
                    for items in [&mut next.versions, &mut next.edges] {
                        if let Some(i) = items.get_mut(&c) {
                            i.dead = true;
                        }
                    }
                }
                Ok(Write::Withdraw { id, next })
            }
            Op::Compaction => Ok(Write::Compact),
            Op::WalFlush => Ok(Write::Flush),
            Op::Gc => Ok(Write::Gc),
            Op::Read => Err("a read"),
        }
    }

    async fn attempt(&mut self, w: &Write) -> Result<Done, NormaError> {
        let me = writer();
        let committed = |tx: Tx| Done {
            tx: Some(tx),
            replayed: false,
        };
        match w {
            Write::Batch { b, wal, .. } => {
                let before = self.db.wal;
                self.db.wal = *wal;
                let out = Box::pin(self.db.commit((**b).clone())).await;
                self.db.wal = before;
                out.map(|o| Done {
                    tx: Some(o.tx),
                    replayed: o.idempotent_replay,
                })
            }
            Write::Erase { target, wal, .. } => {
                let c = &self.db.committer;
                let reason = "simulated erasure";
                let out = if *wal {
                    Box::pin(c.commit_erase_wal(&[*target], reason, false, &me)).await
                } else {
                    Box::pin(c.commit_erase(&[*target], reason, false, &me)).await
                };
                out.map(|o| committed(o.tx))
            }
            Write::Withdraw { id, .. } => {
                let reason = "simulated withdrawal";
                Box::pin(self.db.committer.commit_rollback(
                    std::slice::from_ref(id),
                    true,
                    reason,
                    &me,
                ))
                .await
                .map(|o| committed(o.tx))
            }
            Write::Compact => {
                let head = self.db.store.read_head(None).await?.0;
                match compact_all(&head) {
                    Some(plan) => Box::pin(execute_compaction(&self.db.committer, &plan))
                        .await
                        .map(|o| committed(o.tx)),
                    None => Ok(Done {
                        tx: None,
                        replayed: false,
                    }),
                }
            }
            Write::Flush => {
                let head = self.db.store.read_head(None).await?.0;
                match select_wal_flush_plan(&head, WalFlushTrigger::Force, head.committed_at) {
                    Some(plan) => Box::pin(execute_wal_flush(&self.db.committer, &plan))
                        .await
                        .map(|o| committed(o.tx)),
                    None => Ok(Done {
                        tx: None,
                        replayed: false,
                    }),
                }
            }
            Write::Gc => {
                let now = TimestampUs::now();
                gc_plan(&self.db.store, now).await?;
                gc_sweep(&self.db.store, now, true).await?;
                Ok(Done {
                    tx: None,
                    replayed: false,
                })
            }
        }
    }

    fn accept(&mut self, w: Write) {
        match w {
            Write::Batch {
                b, next, created, ..
            } => {
                self.model = next;
                self.last = Some((b.staged.meta.batch_id, created));
            }
            Write::Erase { next, .. } => self.model = next,
            Write::Withdraw { next, .. } => {
                self.model = next;
                self.last = None;
            }
            Write::Compact | Write::Flush | Write::Gc => {}
        }
    }

    async fn write(&mut self, step: usize, w: Write, plan: Option<&Plan>) -> String {
        let name = w.name();
        let before = self.head().await.tx;
        let fired = self.arm(step, plan);
        let first = self.attempt(&w).await;
        let fired = self.disarm(&fired);
        let after = self.head().await.tx;
        let landed = self.content_commits(before, after).await;
        let e = match first {
            Ok(d) => {
                if d.tx.is_some_and(|t| t != after) || (d.tx.is_none() && landed) {
                    self.bad.push(format!(
                        "step {step}: {name} reported {:?} with the head at {after}",
                        d.tx
                    ));
                }
                self.accept(w);
                return format!("{name}: ok at {after}");
            }
            Err(e) => e,
        };
        if fired.is_empty() {
            if landed {
                self.bad.push(format!(
                    "step {step}: {name} failed without faults but committed {after}: {e}"
                ));
            }
            if transient(&e) {
                self.bad
                    .push(format!("step {step}: {name} failed without faults: {e}"));
            }
            return format!("{name}: rejected ({:?}) {}", e.code(), e.message());
        }
        if landed && w.batch_id().is_none() {
            self.accept(w);
            return format!("{name}: failed but committed {after} ({:?})", e.code());
        }
        let again = self.attempt(&w).await;
        let settled = self.head().await.tx;
        match again {
            Ok(d) => {
                if landed != d.replayed {
                    self.bad.push(format!(
                        "step {step}: {name} committed={landed} under faults, but its retry \
                         replayed={} (heads {before} -> {after} -> {settled})",
                        d.replayed
                    ));
                }
                self.accept(w);
                format!(
                    "{name}: failed ({:?}), retried ok at {settled} replayed={}",
                    e.code(),
                    d.replayed
                )
            }
            Err(e2) => {
                if transient(&e2) {
                    self.bad.push(format!(
                        "step {step}: {name} retry without faults failed: {e2} (first: {e})"
                    ));
                }
                if landed {
                    self.bad.push(format!(
                        "step {step}: {name} committed {after} under faults, but its retry \
                         failed: {e2}"
                    ));
                }
                format!(
                    "{name}: failed ({:?}), retry rejected ({:?}) {}",
                    e.code(),
                    e2.code(),
                    e2.message()
                )
            }
        }
    }

    async fn read(&mut self, step: usize, plan: Option<&Plan>) -> String {
        let head = self.head().await;
        let pin = self.r.chance(50);
        let ctx = random_ctx(&mut self.r, head.tx, pin);
        let o = CanonicalOracle::load(&self.cold(), &head).await.unwrap();
        let uris = uris_at(&o, ctx.o.tx);
        let fired = self.arm(step, plan);
        let cold = QueryEngine::new(self.cold()).with_today(golden_today());
        let engine = if self.r.chance(50) {
            &cold
        } else {
            &self.db.engine
        };
        let got = engine_answers(engine, &self.who, &ctx, None, &uris, false).await;
        let fired = self.disarm(&fired);
        let tag = format!("read at {} as of {}", ctx.o.tx, iso(ctx.o.as_of));
        match got {
            Ok((a, _)) => {
                let want = oracle_answers(&self.db, &o, &ctx.o, &uris, None);
                for d in a.diff(&want) {
                    self.bad
                        .push(format!("step {step}: {tag} under faults: {d}"));
                }
                format!("{tag}: ok")
            }
            Err(e) => {
                if fired.is_empty() {
                    self.bad
                        .push(format!("step {step}: {tag} failed without faults: {e}"));
                }
                format!("{tag}: failed")
            }
        }
    }

    async fn step(&mut self, step: usize) {
        self.faults.push(Vec::new());
        let op = Op::pick(&mut self.r);
        let plan = draw_plan(&mut self.r);
        let what = match self.plan_write(op) {
            Ok(w) => Box::pin(self.write(step, w, plan.as_ref())).await,
            Err("a read") => Box::pin(self.read(step, plan.as_ref())).await,
            Err(why) => format!("{op:?} skipped: {why}"),
        };
        let plan = plan.map_or_else(|| "no faults".to_owned(), |p| format!("{p:?}"));
        self.log
            .push(format!("step {step}: {op:?} [{plan}] {what}"));
    }

    async fn record_query(&mut self, ctx: &Ctx) {
        let c = &ctx.o;
        let request: QueryRequest = serde_json::from_value(json!({
            "tx": c.tx,
            "as_of": iso(c.as_of),
            "assertion_cutoff": c.cutoff.map(iso),
            "lifecycle": c.lifecycle,
            "min_tier": ctx.min_tier,
            "labels": ctx.labels,
            "query": {"text": "topic"},
            "retrieval": {"top_k": 3},
        }))
        .unwrap();
        match self.db.engine.query(&self.who, &request).await {
            Ok(resp) => self.records.push(Record {
                request,
                token: resp.pack.replay.token,
                sha: resp.pack.result_sha256,
                canonical: resp.canonical,
            }),
            Err(e) => self
                .bad
                .push(format!("query at {} failed without faults: {e}", c.tx)),
        }
    }

    async fn replay(&mut self, step: usize) {
        for _ in 0..REPLAYS.min(self.records.len()) {
            let rec = &self.records[self.r.below(self.records.len())];
            let req = ReplayRequest {
                request: rec.request.clone(),
                token: rec.token.clone(),
                labels: None,
                expect_result_sha256: Some(rec.sha),
            };
            let tx = rec.request.tx;
            match self.db.engine.replay(&self.who, &req).await {
                Ok(r) => {
                    if r.matches != Some(true)
                        || r.canonical != rec.canonical
                        || r.pack.replay.level != ReplayLevel::Exact
                    {
                        self.bad.push(format!(
                            "step {step}: the query at {tx:?} replays at level {:?}, match \
                             {:?}, same bytes {}",
                            r.pack.replay.level,
                            r.matches,
                            r.canonical == rec.canonical
                        ));
                    }
                }
                Err(e) => self.bad.push(format!(
                    "step {step}: the query at {tx:?} does not replay: {e}"
                )),
            }
        }
    }

    /// Records the items held by every segment and log entry of `m` not
    /// seen before, while their files still exist.
    async fn note_entries(&mut self, store: &DatabaseStore, m: &Manifest) {
        for s in &m.segments {
            for f in s.files() {
                self.owner.insert(f.path, s.id);
            }
            if !self.refs.contains_key(&s.id) {
                let t = load_segment(store, s).await.expect("a new segment loads");
                self.note(s.id, &t);
            }
        }
        for w in &m.wal {
            for f in w.files() {
                self.owner.insert(f.path, w.id);
            }
            if !self.refs.contains_key(&w.id) {
                let t = load_wal(store, w).await.expect("a new log entry loads");
                self.note(w.id, &t);
            }
        }
    }

    fn note(&mut self, id: SegmentId, t: &SegmentTables) {
        self.node_erasures |= t.erasures.iter().any(|e| e.target_type.starts_with("node"));
        self.refs.insert(id, Refs::of(t));
    }

    /// Why the files of commit `t` that are `missing` were not
    /// erasure-forced (D28): `None` when every segment or log entry of `t`
    /// that lost a file holds an item erased or withdrawn at `head`.
    fn unforced_loss(
        &self,
        o: &CanonicalOracle,
        head: Tx,
        t: Tx,
        missing: &BTreeSet<String>,
    ) -> Option<String> {
        let files = self.named.get(&t)?;
        for path in files.iter().filter(|f| missing.contains(*f)) {
            let refs = self.owner.get(path).and_then(|id| self.refs.get(id))?;
            let forced = refs.versions.iter().any(|v| o.version_gone(*v, head))
                || refs.edges.iter().any(|e| o.edge_gone(*e, head))
                || (refs.nodes && self.node_erasures);
            if !forced {
                return Some(format!("{path} is gone but its entry holds no erased item"));
            }
        }
        None
    }

    async fn check(&mut self, step: usize, checks: &[VerifyCheck]) {
        let store = self.cold();
        let head = store.read_head(None).await.unwrap().0;
        for t in (self.checked.get() + 1)..=head.tx.get() {
            let (m, _) = store.read_manifest(Tx::new(t).unwrap()).await.unwrap();
            for b in &m.batches {
                if let Some(first) = self.committed.insert(b.clone(), m.tx) {
                    self.bad.push(format!(
                        "step {step}: batch {b} committed at {first} and again at {}",
                        m.tx
                    ));
                }
            }
            self.note_entries(&store, &m).await;
            self.named.insert(m.tx, m.files().map(|f| f.path).collect());
        }
        self.checked = head.tx;
        let o = CanonicalOracle::load(&store, &head).await.unwrap();
        let named: BTreeSet<String> = self.named.values().flatten().cloned().collect();
        let mut missing = BTreeSet::new();
        for path in named {
            match store.client().head(&path).await {
                Ok(_) => {}
                Err(e) if is_missing_object(&e) => {
                    missing.insert(path);
                }
                Err(e) => self
                    .bad
                    .push(format!("step {step}: {path} cannot be probed: {e}")),
            }
        }
        let mut lost: BTreeSet<Tx> = self
            .named
            .iter()
            .filter(|(_, files)| files.iter().any(|f| missing.contains(f)))
            .map(|(t, _)| *t)
            .collect();
        for &t in &lost {
            if let Some(why) = self.unforced_loss(&o, head.tx, t, &missing) {
                self.bad.push(format!(
                    "step {step}: commit {t} can no longer be replayed exactly: {why}"
                ));
            }
        }
        let erasures: Vec<_> = o.segments.iter().flat_map(|t| &t.erasures).collect();
        let purges: Vec<_> = o
            .segments
            .iter()
            .flat_map(|t| &t.withdrawals)
            .filter(|w| w.purge)
            .collect();
        let removed = || {
            erasures
                .iter()
                .filter_map(|e| {
                    parse_target_type(&e.target_type).map(|t| Removed::Item(t, e.target_id, e.tx))
                })
                .chain(purges.iter().map(|w| Removed::Batch(&w.batch_id, w.tx)))
        };
        let kept: Vec<Tx> = self
            .named
            .keys()
            .copied()
            .filter(|t| !lost.contains(t))
            .collect();
        for t in kept {
            let (m, _) = store.read_manifest(t).await.unwrap();
            if removal_reaches(&store, &m, removed()).await.unwrap() {
                lost.insert(t);
            }
        }
        self.records
            .retain(|r| r.request.tx.is_some_and(|t| !lost.contains(&t)));
        let pin = self.r.chance(40);
        let ctx = random_ctx(&mut self.r, head.tx, pin);
        let level = (!lost.contains(&ctx.o.tx)).then_some(ReplayLevel::Exact);
        let mut bad = Vec::new();
        Box::pin(compare(
            &self.db.engine,
            &self.who,
            &self.db,
            &o,
            &ctx,
            level,
            &mut self.tally,
            &mut bad,
        ))
        .await;
        self.bad
            .extend(bad.into_iter().map(|b| format!("step {step}: {b}")));
        let at_head = ctx.at(head.tx);
        self.record_query(&at_head).await;
        self.replay(step).await;
        match verify(&store, checks).await {
            Ok(report) => {
                for c in report.checks.iter().filter(|c| !c.passed) {
                    self.bad.push(format!(
                        "step {step}: verify {:?} failed: {:?}",
                        c.check, c.issues
                    ));
                }
            }
            Err(e) => self
                .bad
                .push(format!("step {step}: verify failed to run: {e}")),
        }
    }
}

/// The items whose rows a segment or log entry holds, for judging
/// whether erasure forced the collection of its files (D28).
#[derive(Default)]
struct Refs {
    versions: BTreeSet<VersionId>,
    edges: BTreeSet<EdgeId>,
    nodes: bool,
}

impl Refs {
    fn of(t: &SegmentTables) -> Self {
        Self {
            versions: t
                .versions
                .iter()
                .map(|v| v.version_id)
                .chain(t.version_state.iter().map(|s| s.version_id))
                .collect(),
            edges: t
                .edges
                .iter()
                .map(|e| e.edge_id)
                .chain(t.edge_state.iter().map(|s| s.edge_id))
                .collect(),
            nodes: !(t.nodes.is_empty() && t.uri_aliases.is_empty() && t.node_state.is_empty()),
        }
    }
}

/// One simulated seed: its step log (deterministic), the same log with
/// the faults each step fired, and its failures.
struct Run {
    log: Vec<String>,
    detail: String,
    bad: Vec<String>,
}

/// Runs `seed` for `steps` steps.
async fn run_seed(seed: u64, steps: usize) -> Run {
    let mut sim = Box::pin(Sim::new(seed)).await;
    for step in 0..steps {
        Box::pin(sim.step(step)).await;
        let checks = if step + 1 == steps {
            &VerifyCheck::ALL[..]
        } else {
            &CHEAP_CHECKS[..]
        };
        Box::pin(sim.check(step, checks)).await;
    }
    let detail = sim
        .log
        .iter()
        .zip(&sim.faults)
        .map(|(l, f)| format!("  {l}\n    faults fired: {f:?}"))
        .collect::<Vec<_>>()
        .join("\n");
    Run {
        log: sim.log,
        detail,
        bad: sim.bad,
    }
}

fn report(seed: u64, run: &Run) -> String {
    format!(
        "seed {seed}: {} failures\nreproduce: {SEED_ENV}={seed} cargo test -p normadb-conformance \
         --test oracle simulation -- --nocapture\nstep log:\n{}\nfailures:\n  {}",
        run.bad.len(),
        run.detail,
        run.bad.join("\n  ")
    )
}

fn seeds(n: u64) -> Vec<u64> {
    match std::env::var(SEED_ENV) {
        Ok(s) => vec![s.trim().parse().expect("NORMADB_SIM_SEED is a u64")],
        Err(_) => (0..n).collect(),
    }
}

/// Runs every seed of `seeds`, as many at once as the machine has cores,
/// keyed by seed.
async fn run_all(seeds: &[u64]) -> BTreeMap<u64, Run> {
    let width = std::thread::available_parallelism().map_or(1, std::num::NonZero::get);
    let mut pending = seeds.iter().copied();
    let mut running = tokio::task::JoinSet::new();
    let mut done = BTreeMap::new();
    loop {
        while running.len() < width {
            let Some(seed) = pending.next() else { break };
            running.spawn(async move { (seed, run_seed(seed, STEPS).await) });
        }
        let Some(joined) = running.join_next().await else {
            return done;
        };
        let (seed, run) = joined.expect("a simulated seed panicked");
        done.insert(seed, run);
    }
}

async fn run(n: u64) {
    let seeds = seeds(n);
    let runs = Box::pin(run_all(&seeds)).await;
    if std::env::var_os(SEED_ENV).is_some() {
        for (seed, run) in &runs {
            eprintln!("seed {seed}:\n{}", run.detail);
        }
    }
    let failures: Vec<String> = runs
        .iter()
        .filter(|(_, run)| !run.bad.is_empty())
        .map(|(seed, run)| report(*seed, run))
        .collect();
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
    let first = seeds[0];
    let again = Box::pin(run_seed(first, STEPS)).await;
    assert_eq!(
        runs.get(&first).map(|r| &r.log),
        Some(&again.log),
        "seed {first} is not deterministic"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn simulation_of_seeded_faulty_histories_agrees_with_the_oracle() {
    Box::pin(run(SEEDS)).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "nightly: 500 seeds of the fault-injecting simulation"]
async fn simulation_of_seeded_faulty_histories_agrees_with_the_oracle_nightly() {
    Box::pin(run(NIGHTLY_SEEDS)).await;
}
