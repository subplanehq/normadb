use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::Request;
use axum::Router;
use base64::Engine as _;
use normad::maintenance::WalFlusher;
use normad::{
    AuthConfig, DatabaseConfig, DbRootConfig, MetricsDbLabelMode, NormadApp, ServerConfig,
    StaticTokenEntry,
};
use normadb_build::StagedBatch;
use normadb_commit::{
    create_database, execute_sync_bulk, execute_sync_wal, Committer, GroupCommitOutcome,
    GroupCommitter, GroupConfig, GroupOp, SyncCounts, SyncOutcome, SyncRequest, WalFlushHook,
    BACKPRESSURE_RULE,
};
use normadb_maint::{execute_wal_flush, select_wal_flush_plan, WalFlushTrigger};
use normadb_pack::DomainPack;
use normadb_query::{LookupRequest, QueryEngine, QueryRequest};
use normadb_store::{DatabaseStore, LocalWriteProbe, LocalWriteStep, ObjectStoreClient};
use normadb_types::{
    BatchId, Day, DbSettings, ErrorCode, Identity, Lifecycle, NormaError, Permission, TimestampUs,
    WalSettings,
};
use serde::Serialize;
use serde_json::{json, Value};
use tower::ServiceExt;

use crate::gates::{peak_rss_kib, scheme_of, Latency};
use crate::generator::{seeded_unit_vector, DIM, VECTOR_SPACE};
use crate::{sentence, text_with_parts, usize_u64, Batch, BenchResult, Mix, LEGAL_PACK};

const WRITER_ID: &str = "bench-sor-writer";
const TODAY: &str = "2024-06-01";
const VALID_FROM: &str = "2000-01-01";
const ASSERTED_AT: &str = "1999-12-01";
const NODE_KIND: &str = "guidance";
const TIER_MACHINE: &str = "machine";
const TIER_REVIEWED: &str = "reviewed";
const G10_PREFIX: &str = "01JE";
const G11_PREFIX: &str = "01JF";
const TEXT_WORDS: usize = 12;
const FLUSH_POLL: Duration = Duration::from_millis(5);
const STALE_RULE: &str = "stale_base";
const BENCH_TOKEN: &str = "bench-density-token";
const TENANT_PREFIX: &str = "tenant-";
const SHARED_DB: &str = "shared";
const MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;
const FIRST_TENANT_SHARE: usize = 8;
const DB_LABEL_BOUND: usize = 2;
const QUICK_WAL_FLUSH_ENTRIES: u32 = 8;
const QUICK_WAL_HARD_ENTRIES: u32 = 24;
const MARKER_LETTERS: &[u8; 20] = b"bcdfghjkmnpqrstvwxyz";
const G12_QUICK_DOCS: usize = 200;
const G12_FULL_DOCS: usize = 10_000;
const G12_SEED_CHUNK: usize = 1_000;
const G12_PERCENT: u64 = 100;
const G12_UNCHANGED_PERCENT: u64 = 95;
const G12_AMENDED_PERCENT: u64 = 4;
const G12_AMENDED_FROM: &str = "2024-01-01";
const G12_REPEAL_FROM: &str = "2024-06-01";
const G12_AMENDMENT: &str = "As amended.";
const G12_NOOP_REPEATS: usize = 3;
const MAX_INTERACTIVE_SYNC_ROWS: usize = 1_000;
const G12_DOC_QUICK_PASSAGES: usize = 64;
const G12_DOC_FULL_PASSAGES: usize = 1_000;
const G12_DOC_RUNS: usize = 3;
const G12_DOC_WORDS: usize = 24;
const G12_DOC_VARIANT: &str = "en";
const G12_DOC_TENANT: &str = "g12-doc-";
const G12_DOC_LIMIT: Duration = Duration::from_secs(10);

fn bench_identity(name: &str, perms: &[Permission]) -> BenchResult<Identity> {
    Ok(Identity::new(
        name,
        "human",
        std::iter::empty::<String>(),
        ["db"],
        perms.iter().copied(),
    )?)
}

fn writer_identity() -> BenchResult<Identity> {
    bench_identity(
        "sor-writer",
        &[
            Permission::Read,
            Permission::Write,
            Permission::Review,
            Permission::Admin,
        ],
    )
}

#[must_use]
pub(crate) fn quick_wal_settings() -> WalSettings {
    WalSettings {
        flush_max_entries: QUICK_WAL_FLUSH_ENTRIES,
        hard_max_entries: QUICK_WAL_HARD_ENTRIES,
        ..WalSettings::default()
    }
}

#[derive(Debug, Clone)]
pub(crate) struct WalRig {
    store: Arc<DatabaseStore>,
    committer: Arc<Committer>,
    group: Arc<GroupCommitter>,
    engine: Arc<QueryEngine>,
    writer: Identity,
    reader: Identity,
}

impl WalRig {
    pub(crate) fn attach(
        committer: Arc<Committer>,
        engine: Arc<QueryEngine>,
        writer: Identity,
        reader: Identity,
    ) -> Self {
        let hook: Arc<dyn WalFlushHook> = Arc::new(WalFlusher::new(&committer, None, "bench"));
        let group = Arc::new(GroupCommitter::with_config(
            Arc::clone(&committer),
            GroupConfig::default(),
            Some(hook),
        ));
        Self {
            store: Arc::clone(committer.store()),
            committer,
            group,
            engine,
            writer,
            reader,
        }
    }

    pub(crate) async fn fresh(client: ObjectStoreClient, wal: WalSettings) -> BenchResult<Self> {
        let store = Arc::new(DatabaseStore::new(client));
        let pack = DomainPack::parse(LEGAL_PACK)?;
        let settings = DbSettings {
            wal,
            ..DbSettings::default()
        };
        create_database(&store, &pack, Some(settings), WRITER_ID).await?;
        let committer = Arc::new(Committer::start(Arc::clone(&store), WRITER_ID).await?);
        let engine = Arc::new(QueryEngine::new(store).with_today(Day::parse_iso(TODAY)?));
        Ok(Self::attach(
            committer,
            engine,
            writer_identity()?,
            bench_identity("sor-reader", &[Permission::Read])?,
        ))
    }

    async fn submit(&self, staged: StagedBatch) -> Result<GroupCommitOutcome, NormaError> {
        self.group
            .submit(GroupOp::new(staged, self.writer.clone()))
            .await
    }

    async fn wal_entries(&self) -> BenchResult<(usize, u32)> {
        let (head, _) = self.store.read_head(None).await?;
        Ok((head.wal.len(), head.settings.wal.hard_max_entries))
    }

    async fn lookup(&self, uri: &str) -> BenchResult<Option<(u64, Lifecycle, Option<String>)>> {
        let req: LookupRequest = serde_json::from_value(json!({
            "uris": [uri],
            "assertion_cutoff": null,
            "lifecycle": Lifecycle::ALL,
        }))?;
        let r = Box::pin(self.engine.lookup(&self.reader, &req)).await?;
        let found = r
            .results
            .into_iter()
            .flatten()
            .flat_map(|res| res.versions)
            .find_map(|v| {
                v.as_current().map(|c| {
                    (
                        c.version.version_id.get(),
                        c.version.lifecycle,
                        c.version.tier.clone(),
                    )
                })
            });
        Ok(found)
    }

    async fn query_finds(&self, uri: &str, text: &str, vid: u64) -> BenchResult<bool> {
        let req: QueryRequest = serde_json::from_value(json!({
            "query": {"text": text},
            "assertion_cutoff": null,
            "lifecycle": Lifecycle::ALL,
            "filter": {"nodes": [uri]},
            "closure": null,
        }))?;
        let r = Box::pin(self.engine.query(&self.reader, &req)).await?;
        Ok(r.pack
            .items
            .iter()
            .any(|i| i.version.version_id.get() == vid))
    }

    pub(crate) async fn shutdown(self) {
        if let Ok(group) = Arc::try_unwrap(self.group) {
            group.shutdown().await;
        }
    }
}

fn batch_id(prefix: &str, n: u64) -> BenchResult<BatchId> {
    Ok(BatchId::parse(&format!("{prefix}{n:022}"))?)
}

fn marker(mut n: u64) -> String {
    let base = usize_u64(MARKER_LETTERS.len());
    let mut s = String::with_capacity(16);
    s.push_str("edmark");
    loop {
        let i = usize::try_from(n % base).unwrap_or(0);
        s.push(char::from(MARKER_LETTERS.get(i).copied().unwrap_or(b'z')));
        n /= base;
        if n == 0 {
            break;
        }
    }
    s
}

fn create_batch(uri: &str, text: &str) -> Batch {
    let mut b = Batch::default();
    b.node(uri, NODE_KIND, "us", json!({"issuer": "agency"}));
    let st = json!({"valid_from": VALID_FROM, "asserted_at": ASSERTED_AT, "tier": TIER_MACHINE});
    b.version_state("v", uri, text, None, st);
    b.passage("v", 0, (0, text.len()), None);
    b
}

fn change(vid: u64, set: Value, expect_tx: Option<u64>) -> Value {
    let mut v = json!({"target": {"type": "version", "id": vid}});
    v["set"] = set;
    if let Some(tx) = expect_tx {
        v["expect_tx"] = json!(tx);
    }
    v
}

fn tier_batch(vid: u64, tier: &str) -> Batch {
    let mut b = Batch::default();
    b.state_changes
        .push(change(vid, json!({"tier": tier}), None));
    b
}

fn verify_batch(vid: u64, tier: &str) -> Batch {
    let mut b = Batch::default();
    b.reviews.push(json!({
        "target": {"type": "version", "id": vid},
        "verdict": "approve",
        "tier": tier,
    }));
    b.state_changes
        .push(change(vid, json!({"lifecycle": "verified"}), None));
    b
}

fn retract_batch(vid: u64) -> Batch {
    let mut b = Batch::default();
    b.state_changes
        .push(change(vid, json!({"lifecycle": "retracted"}), None));
    b
}

fn assigned(o: &GroupCommitOutcome, r: &str) -> BenchResult<u64> {
    o.assigned
        .versions
        .get(r)
        .map(|id| id.get())
        .ok_or_else(|| format!("no version id assigned to {r:?}").into())
}

#[derive(Debug, Serialize)]
pub(crate) struct G10Report {
    pub(crate) criterion: &'static str,
    pub(crate) cycles: usize,
    pub(crate) mutate: Latency,
    pub(crate) state_update: Latency,
    pub(crate) review: Latency,
    pub(crate) retract: Latency,
    pub(crate) all: Latency,
    pub(crate) visibility_checks: usize,
    pub(crate) visible: usize,
    pub(crate) max_wal_entries: usize,
    pub(crate) hard_max_entries: u32,
    pub(crate) syncs: Option<SyncTally>,
    pub(crate) pass: bool,
}

async fn timed_submit(
    rig: &WalRig,
    b: Batch,
    id: &BatchId,
    into: &mut Vec<Duration>,
) -> BenchResult<GroupCommitOutcome> {
    let staged = b.stage(id)?;
    let t = Instant::now();
    let o = rig.submit(staged).await?;
    into.push(t.elapsed());
    Ok(o)
}

#[derive(Debug, Default)]
struct Visibility {
    checks: usize,
    visible: usize,
}

impl Visibility {
    fn check(&mut self, ok: bool) {
        self.checks += 1;
        if ok {
            self.visible += 1;
        }
    }
}

#[derive(Debug, Default)]
struct G10Samples {
    mutate: Vec<Duration>,
    state_update: Vec<Duration>,
    review: Vec<Duration>,
    retract: Vec<Duration>,
}

async fn g10_cycle(
    rig: &WalRig,
    r: &mut Mix,
    seed: u64,
    i: u64,
    samples: &mut G10Samples,
    seen: &mut Visibility,
) -> BenchResult<()> {
    let base = i.saturating_mul(4);
    let uri = format!("/sor/g10/{seed:x}/{i}");
    let mark = marker(i);
    let text = format!("{} {mark}.", sentence(r, TEXT_WORDS));
    let o = timed_submit(
        rig,
        create_batch(&uri, &text),
        &batch_id(G10_PREFIX, base)?,
        &mut samples.mutate,
    )
    .await?;
    let vid = assigned(&o, "v")?;
    let found = rig.lookup(&uri).await?;
    seen.check(found.as_ref().is_some_and(|f| f.0 == vid));
    seen.check(rig.query_finds(&uri, &mark, vid).await?);
    timed_submit(
        rig,
        tier_batch(vid, TIER_REVIEWED),
        &batch_id(G10_PREFIX, base + 1)?,
        &mut samples.state_update,
    )
    .await?;
    let found = rig.lookup(&uri).await?;
    seen.check(found.is_some_and(|f| f.2.as_deref() == Some(TIER_REVIEWED)));
    timed_submit(
        rig,
        verify_batch(vid, TIER_REVIEWED),
        &batch_id(G10_PREFIX, base + 2)?,
        &mut samples.review,
    )
    .await?;
    let found = rig.lookup(&uri).await?;
    seen.check(found.is_some_and(|f| f.1 == Lifecycle::Verified));
    timed_submit(
        rig,
        retract_batch(vid),
        &batch_id(G10_PREFIX, base + 3)?,
        &mut samples.retract,
    )
    .await?;
    let found = rig.lookup(&uri).await?;
    seen.check(found.is_some_and(|f| f.1 == Lifecycle::Retracted));
    Ok(())
}

pub(crate) async fn g10(
    rig: &WalRig,
    cycles: usize,
    seed: u64,
) -> BenchResult<(G10Report, Vec<Duration>)> {
    let mut r = Mix(seed ^ 0x5010_0000_0000_0010);
    let mut samples = G10Samples::default();
    let mut seen = Visibility::default();
    let mut max_wal = 0usize;
    let mut hard = 0u32;
    for i in 0..cycles {
        Box::pin(g10_cycle(
            rig,
            &mut r,
            seed,
            usize_u64(i),
            &mut samples,
            &mut seen,
        ))
        .await?;
        let (len, h) = rig.wal_entries().await?;
        max_wal = max_wal.max(len);
        hard = h;
    }
    let mut all = Vec::with_capacity(cycles.saturating_mul(4));
    for s in [
        &samples.mutate,
        &samples.state_update,
        &samples.review,
        &samples.retract,
    ] {
        all.extend_from_slice(s);
    }
    let report = G10Report {
        criterion: "file:// p50 <= 10 ms, p95 <= 30 ms; s3:// p50 <= 150 ms, p95 <= 250 ms; post-write query/lookup observe the write",
        cycles,
        mutate: Latency::of(&samples.mutate),
        state_update: Latency::of(&samples.state_update),
        review: Latency::of(&samples.review),
        retract: Latency::of(&samples.retract),
        all: Latency::of(&all),
        visibility_checks: seen.checks,
        visible: seen.visible,
        max_wal_entries: max_wal,
        hard_max_entries: hard,
        syncs: None,
        pass: seen.checks > 0 && seen.visible == seen.checks && within(max_wal, hard),
    };
    Ok((report, all))
}

#[derive(Debug, Serialize)]
pub(crate) struct G11Report {
    pub(crate) criterion: &'static str,
    pub(crate) clients: usize,
    pub(crate) ops: usize,
    pub(crate) valid_ops: usize,
    pub(crate) valid_errors: usize,
    pub(crate) stale_base_errors: usize,
    pub(crate) backpressure_errors: usize,
    pub(crate) intentional_errors: usize,
    pub(crate) intentional_errors_refused: usize,
    pub(crate) first_unexpected_error: Option<String>,
    pub(crate) wall_seconds: f64,
    pub(crate) ops_per_sec: f64,
    pub(crate) latency: Latency,
    pub(crate) before_first_flush: Latency,
    pub(crate) after_first_flush: Latency,
    pub(crate) p95_flat_ratio: f64,
    pub(crate) groups: usize,
    pub(crate) flushes: u64,
    pub(crate) flush_conflicts: u64,
    pub(crate) max_wal_entries: usize,
    pub(crate) hard_max_entries: u32,
    pub(crate) syncs: Option<SyncTally>,
    pub(crate) pass: bool,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Editorial {
    Create,
    Flip,
    Verify,
    Retract,
    StaleExpectTx,
    BackdateWithoutCorrection,
}

impl Editorial {
    fn intentional(self) -> bool {
        matches!(self, Self::StaleExpectTx | Self::BackdateWithoutCorrection)
    }
}

#[derive(Debug, Default)]
struct ClientTally {
    samples: Vec<(Duration, u64)>,
    valid: usize,
    valid_errors: usize,
    stale_base: usize,
    backpressure: usize,
    intentional: usize,
    intentional_refused: usize,
    first_error: Option<String>,
    txs: Vec<u64>,
}

#[derive(Debug)]
struct Draft {
    id: u64,
    tier: &'static str,
}

fn has_rule(e: &NormaError, rule: &str) -> bool {
    e.details().iter().any(|d| d.rule.as_deref() == Some(rule))
}

fn pick(r: &mut Mix, k: usize, drafts: &[Draft], verified: &[u64]) -> Editorial {
    if k == 0 {
        return Editorial::Create;
    }
    let roll = r.below(20);
    let has_draft = !drafts.is_empty();
    match roll {
        0 | 1 if has_draft => {
            if k % 2 == 0 {
                Editorial::StaleExpectTx
            } else {
                Editorial::BackdateWithoutCorrection
            }
        }
        10..=14 if has_draft => Editorial::Flip,
        15..=17 if has_draft => Editorial::Verify,
        18 | 19 if !verified.is_empty() => Editorial::Retract,
        18 | 19 if has_draft => Editorial::Flip,
        _ => Editorial::Create,
    }
}

#[derive(Debug)]
struct Client {
    rig: WalRig,
    index: usize,
    ops: usize,
    seed: u64,
    flushes: Arc<AtomicU64>,
}

impl Client {
    fn batch(
        &self,
        op: Editorial,
        k: usize,
        r: &mut Mix,
        drafts: &[Draft],
        verified: &[u64],
        target: usize,
    ) -> Batch {
        let draft = drafts.get(target % drafts.len().max(1));
        let did = draft.map_or(0, |d| d.id);
        match op {
            Editorial::Create => {
                let uri = format!("/sor/g11/{:x}/{}/{k}", self.seed, self.index);
                let text = format!("{}.", sentence(r, TEXT_WORDS));
                create_batch(&uri, &text)
            }
            Editorial::Flip => {
                let next = if draft.is_some_and(|d| d.tier == TIER_MACHINE) {
                    TIER_REVIEWED
                } else {
                    TIER_MACHINE
                };
                tier_batch(did, next)
            }
            Editorial::Verify => verify_batch(did, draft.map_or(TIER_MACHINE, |d| d.tier)),
            Editorial::Retract => retract_batch(
                verified
                    .get(target % verified.len().max(1))
                    .copied()
                    .unwrap_or(0),
            ),
            Editorial::StaleExpectTx => {
                let mut b = Batch::default();
                b.state_changes
                    .push(change(did, json!({"tier": TIER_REVIEWED}), Some(1)));
                b
            }
            Editorial::BackdateWithoutCorrection => {
                let mut b = Batch::default();
                b.state_changes
                    .push(change(did, json!({"valid_from": "1999-01-01"}), None));
                b
            }
        }
    }

    async fn run(self) -> BenchResult<ClientTally> {
        let mut r = Mix(self.seed ^ usize_u64(self.index).wrapping_add(1).wrapping_mul(0x9E37));
        let mut drafts: Vec<Draft> = Vec::new();
        let mut verified: Vec<u64> = Vec::new();
        let mut t = ClientTally {
            samples: Vec::with_capacity(self.ops),
            ..ClientTally::default()
        };
        let base = usize_u64(self.index).saturating_mul(1_000_000_000);
        for k in 0..self.ops {
            let op = pick(&mut r, k, &drafts, &verified);
            let target = r.below(1 << 16);
            let b = self.batch(op, k, &mut r, &drafts, &verified, target);
            let staged = b.stage(&batch_id(G11_PREFIX, base + usize_u64(k))?)?;
            let epoch = self.flushes.load(Ordering::Acquire);
            let started = Instant::now();
            let res = self.rig.submit(staged).await;
            t.samples.push((started.elapsed(), epoch));
            if op.intentional() {
                t.intentional += 1;
                if res.as_ref().err().is_some_and(|e| {
                    matches!(
                        e.code(),
                        ErrorCode::Conflict | ErrorCode::InvariantViolation
                    )
                }) {
                    t.intentional_refused += 1;
                }
                continue;
            }
            t.valid += 1;
            match res {
                Ok(o) => {
                    t.txs.push(o.tx.get());
                    let di = target % drafts.len().max(1);
                    match op {
                        Editorial::Create => drafts.push(Draft {
                            id: assigned(&o, "v")?,
                            tier: TIER_MACHINE,
                        }),
                        Editorial::Flip => {
                            if let Some(d) = drafts.get_mut(di) {
                                d.tier = if d.tier == TIER_MACHINE {
                                    TIER_REVIEWED
                                } else {
                                    TIER_MACHINE
                                };
                            }
                        }
                        Editorial::Verify => {
                            if di < drafts.len() {
                                verified.push(drafts.swap_remove(di).id);
                            }
                        }
                        Editorial::Retract => {
                            let vi = target % verified.len().max(1);
                            if vi < verified.len() {
                                verified.swap_remove(vi);
                            }
                        }
                        Editorial::StaleExpectTx | Editorial::BackdateWithoutCorrection => {}
                    }
                }
                Err(e) => {
                    t.valid_errors += 1;
                    if has_rule(&e, STALE_RULE) {
                        t.stale_base += 1;
                    }
                    if has_rule(&e, BACKPRESSURE_RULE) {
                        t.backpressure += 1;
                    }
                    if t.first_error.is_none() {
                        t.first_error = Some(format!("{op:?}: {e}"));
                    }
                }
            }
        }
        Ok(t)
    }
}

#[derive(Debug, Default)]
struct FlushTally {
    flushes: u64,
    conflicts: u64,
    max_wal: usize,
    hard_max: u32,
}

async fn flush_loop(
    committer: Arc<Committer>,
    stop: Arc<AtomicBool>,
    flushes: Arc<AtomicU64>,
) -> BenchResult<FlushTally> {
    let mut t = FlushTally::default();
    loop {
        let (head, _) = committer.store().read_head(None).await?;
        t.max_wal = t.max_wal.max(head.wal.len());
        t.hard_max = head.settings.wal.hard_max_entries;
        let plan = select_wal_flush_plan(
            &head,
            WalFlushTrigger::Thresholds {
                oldest_committed_at: None,
            },
            TimestampUs::now(),
        );
        drop(head);
        if let Some(plan) = plan {
            match Box::pin(execute_wal_flush(&committer, &plan)).await {
                Ok(_) => {
                    t.flushes += 1;
                    flushes.fetch_add(1, Ordering::AcqRel);
                }
                Err(e) if e.code() == ErrorCode::Conflict => {
                    t.conflicts += 1;
                    tokio::time::sleep(FLUSH_POLL).await;
                }
                Err(e) => return Err(e.into()),
            }
        } else if stop.load(Ordering::Acquire) {
            break;
        } else {
            tokio::time::sleep(FLUSH_POLL).await;
        }
    }
    Ok(t)
}

fn within(len: usize, hard: u32) -> bool {
    usize_u64(len) <= u64::from(hard)
}

fn ratio(a: f64, b: f64) -> f64 {
    if b > 0.0 {
        a / b
    } else {
        0.0
    }
}

pub(crate) async fn g11(
    rig: &WalRig,
    clients: usize,
    ops: usize,
    seed: u64,
) -> BenchResult<(G11Report, Vec<Duration>)> {
    let clients = clients.max(1);
    let stop = Arc::new(AtomicBool::new(false));
    let flushes = Arc::new(AtomicU64::new(0));
    let flusher = tokio::spawn(flush_loop(
        Arc::clone(&rig.committer),
        Arc::clone(&stop),
        Arc::clone(&flushes),
    ));
    let started = Instant::now();
    let mut tasks = Vec::with_capacity(clients);
    for index in 0..clients {
        let client = Client {
            rig: rig.clone(),
            index,
            ops,
            seed,
            flushes: Arc::clone(&flushes),
        };
        tasks.push(tokio::spawn(client.run()));
    }
    let mut tallies = Vec::with_capacity(clients);
    for task in tasks {
        tallies.push(task.await??);
    }
    let wall = started.elapsed().as_secs_f64();
    stop.store(true, Ordering::Release);
    let flush = flusher.await??;
    let (len, hard) = rig.wal_entries().await?;
    let mut all = Vec::new();
    let mut before = Vec::new();
    let mut after = Vec::new();
    let mut sum = ClientTally::default();
    let mut txs = BTreeSet::new();
    for t in tallies {
        txs.extend(t.txs.iter().copied());
        for &(d, epoch) in &t.samples {
            all.push(d);
            if epoch == 0 {
                before.push(d);
            } else {
                after.push(d);
            }
        }
        sum.valid += t.valid;
        sum.valid_errors += t.valid_errors;
        sum.stale_base += t.stale_base;
        sum.backpressure += t.backpressure;
        sum.intentional += t.intentional;
        sum.intentional_refused += t.intentional_refused;
        if sum.first_error.is_none() {
            sum.first_error = t.first_error;
        }
    }
    let before = Latency::of(&before);
    let after = Latency::of(&after);
    let max_wal = flush.max_wal.max(len);
    let hard = hard.max(flush.hard_max);
    let report = G11Report {
        criterion: "zero stale_base on non-conflicting ops; >= 300 ops/s on S3, >= 2,000 ops/s on NVMe; wal.len() <= hard_max_entries throughout; p95 flat across flushes",
        clients,
        ops: all.len(),
        valid_ops: sum.valid,
        valid_errors: sum.valid_errors,
        stale_base_errors: sum.stale_base,
        backpressure_errors: sum.backpressure,
        intentional_errors: sum.intentional,
        intentional_errors_refused: sum.intentional_refused,
        first_unexpected_error: sum.first_error,
        wall_seconds: wall,
        ops_per_sec: ratio(all.len() as f64, wall),
        latency: Latency::of(&all),
        p95_flat_ratio: ratio(after.p95_ms, before.p95_ms),
        before_first_flush: before,
        after_first_flush: after,
        groups: txs.len(),
        flushes: flush.flushes,
        flush_conflicts: flush.conflicts,
        max_wal_entries: max_wal,
        hard_max_entries: hard,
        syncs: None,
        pass: sum.stale_base == 0
            && sum.valid_errors == 0
            && sum.intentional_refused == sum.intentional
            && within(max_wal, hard),
    };
    Ok((report, all))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct SyncConfig {
    pub(crate) docs: usize,
    pub(crate) seed: u64,
}

impl SyncConfig {
    pub(crate) fn quick(seed: u64) -> Self {
        Self {
            docs: G12_QUICK_DOCS,
            seed,
        }
    }

    pub(crate) fn full(seed: u64) -> Self {
        Self {
            docs: G12_FULL_DOCS,
            seed,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    Unchanged,
    Amended,
    Repealed,
}

fn fate(i: usize, seed: u64) -> Fate {
    let slot = (usize_u64(i).wrapping_add(seed)) % G12_PERCENT;
    if slot < G12_UNCHANGED_PERCENT {
        Fate::Unchanged
    } else if slot < G12_UNCHANGED_PERCENT + G12_AMENDED_PERCENT {
        Fate::Amended
    } else {
        Fate::Repealed
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct SyncMix {
    pub(crate) unchanged: u64,
    pub(crate) amended: u64,
    pub(crate) repealed: u64,
}

#[derive(Debug, Serialize)]
pub(crate) struct G12Report {
    pub(crate) criterion: &'static str,
    pub(crate) docs: usize,
    pub(crate) path: &'static str,
    pub(crate) expected: SyncMix,
    pub(crate) seed_chunks: Latency,
    pub(crate) seed_seconds: f64,
    pub(crate) reconcile_ms: f64,
    pub(crate) items_per_sec: f64,
    pub(crate) counts: SyncCounts,
    pub(crate) reconcile_committed: bool,
    pub(crate) noop: Latency,
    pub(crate) noop_counts: SyncCounts,
    pub(crate) noop_commits: usize,
    pub(crate) pass: bool,
}

fn g12_item(prefix: &str, i: usize, text: &str, amended: bool) -> Value {
    let uri = format!("{prefix}{i:06}");
    let (from, asserted) = if amended {
        (G12_AMENDED_FROM, G12_AMENDED_FROM)
    } else {
        (VALID_FROM, ASSERTED_AT)
    };
    json!({
        "uri": uri,
        "kind": NODE_KIND,
        "scope": "us",
        "node_attrs": {"issuer": "agency"},
        "text": text,
        "source": crate::source(&uri),
        "state": {"valid_from": from, "asserted_at": asserted, "tier": TIER_MACHINE},
    })
}

fn sync_request(v: Value) -> BenchResult<SyncRequest> {
    Ok(serde_json::from_value(v)?)
}

impl WalRig {
    async fn sync(&self, req: &SyncRequest, bulk: bool) -> BenchResult<SyncOutcome> {
        let out = if bulk {
            Box::pin(execute_sync_bulk(&self.committer, req, &self.writer)).await?
        } else {
            Box::pin(execute_sync_wal(
                &self.group,
                &self.committer,
                req,
                &self.writer,
            ))
            .await?
        };
        Ok(out)
    }
}

fn reconcile_ok(c: &SyncCounts, want: SyncMix) -> bool {
    c.versions_unchanged == want.unchanged
        && c.versions_added == want.amended
        && c.versions_superseded == want.amended
        && c.versions_voided == want.repealed
        && c.versions_retracted == 0
        && c.versions_state_updated == 0
        && c.nodes_added == 0
}

fn noop_ok(c: &SyncCounts, want: SyncMix) -> bool {
    c.versions_unchanged == want.unchanged + want.amended
        && *c
            == SyncCounts {
                versions_unchanged: c.versions_unchanged,
                ..SyncCounts::default()
            }
}

pub(crate) async fn g12(rig: &WalRig, cfg: SyncConfig) -> BenchResult<(G12Report, Vec<Duration>)> {
    let mut r = Mix(cfg.seed ^ 0x5012_0000_0000_0012);
    let prefix = format!("/sor/g12/{:x}/", cfg.seed);
    let texts: Vec<String> = (0..cfg.docs)
        .map(|i| format!("{} {}.", sentence(&mut r, TEXT_WORDS), marker(usize_u64(i))))
        .collect();
    let mut seed_samples = Vec::new();
    for (c, chunk) in texts.chunks(G12_SEED_CHUNK).enumerate() {
        let first = c.saturating_mul(G12_SEED_CHUNK);
        let items: Vec<Value> = chunk
            .iter()
            .enumerate()
            .map(|(j, t)| g12_item(&prefix, first + j, t, false))
            .collect();
        let req = sync_request(json!({"items": items}))?;
        let t = Instant::now();
        rig.sync(&req, true).await?;
        seed_samples.push(t.elapsed());
    }
    let mut want = SyncMix::default();
    let mut items = Vec::with_capacity(cfg.docs);
    for (i, text) in texts.iter().enumerate() {
        match fate(i, cfg.seed) {
            Fate::Unchanged => {
                want.unchanged += 1;
                items.push(g12_item(&prefix, i, text, false));
            }
            Fate::Amended => {
                want.amended += 1;
                let amended = format!("{text} {G12_AMENDMENT}");
                items.push(g12_item(&prefix, i, &amended, true));
            }
            Fate::Repealed => want.repealed += 1,
        }
    }
    let bulk = items.len() > MAX_INTERACTIVE_SYNC_ROWS;
    let req = sync_request(json!({
        "mode": "scoped_reconcile",
        "scope_filter": {"uri_prefix": prefix},
        "missing_policy": {"action": "void", "valid_from": G12_REPEAL_FROM, "asserted_at": G12_REPEAL_FROM},
        "items": items,
    }))?;
    let t = Instant::now();
    let out = rig.sync(&req, bulk).await?;
    let reconcile = t.elapsed();
    let reconcile_committed = out.batch_id.is_some() && out.tx.is_some();
    let mut noop_samples = Vec::with_capacity(G12_NOOP_REPEATS);
    let mut noop_counts = SyncCounts::default();
    let mut noop_commits = 0usize;
    let mut noop_pass = true;
    for _ in 0..G12_NOOP_REPEATS {
        let before = rig.store.read_head(None).await?.0.tx;
        let t = Instant::now();
        let again = rig.sync(&req, bulk).await?;
        noop_samples.push(t.elapsed());
        let after = rig.store.read_head(None).await?.0.tx;
        if again.batch_id.is_some() || after != before {
            noop_commits += 1;
        }
        noop_pass &= noop_ok(&again.counts, want);
        noop_counts = again.counts;
    }
    let secs = reconcile.as_secs_f64();
    let items_per_sec = if secs > 0.0 {
        f64::from(u32::try_from(cfg.docs).unwrap_or(u32::MAX)) / secs
    } else {
        0.0
    };
    let pass =
        reconcile_committed && reconcile_ok(&out.counts, want) && noop_pass && noop_commits == 0;
    let mut samples = Vec::with_capacity(1 + noop_samples.len());
    samples.push(reconcile);
    samples.extend_from_slice(&noop_samples);
    let report = G12Report {
        criterion: "scoped_reconcile of 95% unchanged / 4% amended / 1% repealed: unchanged items emit 0 rows, counts match the mix exactly, an identical repeat commits nothing; O(batch + |scope|) runtime",
        docs: cfg.docs,
        path: if bulk { "bulk" } else { "wal" },
        expected: want,
        seed_chunks: Latency::of(&seed_samples),
        seed_seconds: seed_samples.iter().map(Duration::as_secs_f64).sum(),
        reconcile_ms: secs * 1_000.0,
        items_per_sec,
        counts: out.counts,
        reconcile_committed,
        noop: Latency::of(&noop_samples),
        noop_counts,
        noop_commits,
        pass,
    };
    Ok((report, samples))
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct DensityConfig {
    pub(crate) tenants: usize,
    pub(crate) requests: usize,
    pub(crate) shared_versions: usize,
    pub(crate) seed: u64,
}

impl DensityConfig {
    #[must_use]
    pub(crate) fn quick(seed: u64) -> Self {
        Self {
            tenants: 64,
            requests: 256,
            shared_versions: 64,
            seed,
        }
    }

    #[must_use]
    pub(crate) fn full(seed: u64) -> Self {
        Self {
            tenants: 1_000,
            requests: 5_000,
            shared_versions: 1_000,
            seed,
        }
    }

    fn max_open(self) -> usize {
        (self.tenants / 4).clamp(2, 256)
    }

    fn max_committers(self) -> usize {
        (self.max_open() / 8).clamp(2, 32)
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct G13Report {
    pub(crate) criterion: &'static str,
    pub(crate) tenants: usize,
    pub(crate) shared_versions: usize,
    pub(crate) max_open_databases: usize,
    pub(crate) max_active_committers: usize,
    pub(crate) requests: usize,
    pub(crate) errors: usize,
    pub(crate) first_error: Option<String>,
    pub(crate) seed_seconds: f64,
    pub(crate) cold_open: Latency,
    pub(crate) warm_read: Latency,
    pub(crate) write: Latency,
    pub(crate) shared_read: Latency,
    pub(crate) handles_evicted: u64,
    pub(crate) committers_evicted: u64,
    pub(crate) max_open_observed: usize,
    pub(crate) max_committers_observed: u64,
    pub(crate) metric_series_after_first_tenants: usize,
    pub(crate) metric_series_final: usize,
    pub(crate) tenant_labelled_series: usize,
    pub(crate) db_label_values: Vec<String>,
    pub(crate) peak_rss_kib: Option<u64>,
    pub(crate) pass: bool,
}

fn file_url(dir: &Path) -> String {
    format!("file://{}", dir.display())
}

fn tenant(i: usize) -> String {
    format!("{TENANT_PREFIX}{i:05}")
}

fn root_config(db_root: String) -> ServerConfig {
    let token = StaticTokenEntry {
        token: BENCH_TOKEN.to_owned(),
        principal: "bench".to_owned(),
        principal_class: "human".to_owned(),
        labels: Vec::new(),
        databases: vec!["*".to_owned()],
        permissions: vec![
            Permission::Read,
            Permission::Write,
            Permission::Review,
            Permission::Admin,
        ],
        grants: Vec::new(),
    };
    let mut config = ServerConfig {
        auth: AuthConfig::Static {
            tokens: vec![token],
            tokens_file: None,
        },
        ..ServerConfig::default()
    };
    config.reader_id = Some("bench".to_owned());
    config.db_root = Some(DbRootConfig::new(db_root));
    config
}

fn density_config(root: &Path, shared: &Path, cfg: DensityConfig) -> ServerConfig {
    let mut config = root_config(file_url(root));
    config
        .databases
        .insert(SHARED_DB.to_owned(), DatabaseConfig::new(file_url(shared)));
    config.max_open_databases = Some(cfg.max_open());
    config.max_active_committers = Some(cfg.max_committers());
    config.metrics_db_label_mode = Some(MetricsDbLabelMode::ConfiguredOnly);
    config
}

async fn seed_density(root: &Path, shared: &Path, cfg: DensityConfig) -> BenchResult<()> {
    let pack = DomainPack::parse(LEGAL_PACK)?;
    for i in 0..cfg.tenants {
        let store = DatabaseStore::new(ObjectStoreClient::local_fs(root.join(tenant(i)))?);
        create_database(&store, &pack, None, WRITER_ID).await?;
    }
    let store = Arc::new(DatabaseStore::new(ObjectStoreClient::local_fs(shared)?));
    create_database(&store, &pack, None, WRITER_ID).await?;
    let committer = Committer::start(Arc::clone(&store), WRITER_ID).await?;
    let writer = writer_identity()?;
    let mut r = Mix(cfg.seed ^ 0x5013_0000_0000_0013);
    let mut b = Batch::default();
    for n in 0..cfg.shared_versions {
        let uri = format!("/shared/{n}");
        let text = format!("{}.", sentence(&mut r, TEXT_WORDS));
        b.node(&uri, NODE_KIND, "us", json!({"issuer": "agency"}));
        let vref = format!("s{n}");
        b.version(&vref, &uri, &text, None, VALID_FROM);
        b.passage(&vref, 0, (0, text.len()), None);
    }
    let staged = b.stage(&batch_id("01JG", 1)?)?;
    Box::pin(committer.stage_build_and_commit(&staged, &writer)).await?;
    Ok(())
}

async fn call(
    router: &Router,
    method: &str,
    path: &str,
    body: Option<&Value>,
) -> BenchResult<(u16, Vec<u8>)> {
    let bytes = body.map(serde_json::to_vec).transpose()?;
    call_raw(router, method, path, bytes).await
}

async fn call_raw(
    router: &Router,
    method: &str,
    path: &str,
    body: Option<Vec<u8>>,
) -> BenchResult<(u16, Vec<u8>)> {
    let mut req = Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {BENCH_TOKEN}"));
    let body = match body {
        Some(bytes) => {
            req = req.header("content-type", "application/json");
            Body::from(bytes)
        }
        None => Body::empty(),
    };
    let resp = router.clone().oneshot(req.body(body)?).await?;
    let status = resp.status().as_u16();
    let bytes = axum::body::to_bytes(resp.into_body(), MAX_RESPONSE_BYTES).await?;
    Ok((status, bytes.to_vec()))
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Series {
    total: usize,
    tenant_labelled: usize,
    db_labels: BTreeSet<String>,
}

fn series(text: &str) -> Series {
    let mut s = Series::default();
    for l in text
        .lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
    {
        s.total += 1;
        if let Some((_, rest)) = l.split_once("db=\"") {
            let label = rest.split('"').next().unwrap_or_default();
            if label.starts_with(TENANT_PREFIX) {
                s.tenant_labelled += 1;
            }
            if !s.db_labels.contains(label) {
                s.db_labels.insert(label.to_owned());
            }
        }
    }
    s
}

async fn metric_series(router: &Router) -> BenchResult<Series> {
    let (status, body) = call(router, "GET", "/metrics", None).await?;
    if status != 200 {
        return Err(format!("/metrics answered {status}").into());
    }
    Ok(series(&String::from_utf8_lossy(&body)))
}

struct Zipf {
    cdf: Vec<f64>,
}

impl std::fmt::Debug for Zipf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Zipf").field("n", &self.cdf.len()).finish()
    }
}

impl Zipf {
    fn new(n: usize) -> Self {
        let mut acc = 0.0;
        let cdf = (0..n.max(1))
            .map(|k| {
                acc += 1.0 / (k as f64 + 1.0);
                acc
            })
            .collect();
        Self { cdf }
    }

    fn sample(&self, r: &mut Mix) -> usize {
        let total = self.cdf.last().copied().unwrap_or(1.0);
        let u = (r.next() >> 11) as f64 / (1u64 << 53) as f64 * total;
        self.cdf
            .partition_point(|c| *c < u)
            .min(self.cdf.len().saturating_sub(1))
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Traffic {
    TenantRead,
    TenantWrite,
    SharedQuery,
    SharedLookup,
}

#[derive(Debug, Default)]
struct DensityTally {
    cold: Vec<Duration>,
    warm: Vec<Duration>,
    write: Vec<Duration>,
    shared: Vec<Duration>,
    errors: usize,
    first_error: Option<String>,
    max_open: usize,
    max_committers: u64,
    writes: u64,
}

fn mutate_body(uri: &str, text: &str) -> Value {
    json!({
        "nodes": [{"uri": uri, "kind": NODE_KIND, "scope": "us", "attrs": {"issuer": "agency"}}],
        "versions": [{
            "ref": "v", "node": uri, "variant": "en", "text": text,
            "source": crate::source(uri),
            "state": {"valid_from": VALID_FROM, "tier": TIER_MACHINE}
        }],
        "passages": [{"version": {"ref": "v"}, "seq": 0, "byte_start": 0, "byte_len": text.len()}]
    })
}

async fn drive(
    app: &NormadApp,
    router: &Router,
    r: &mut Mix,
    traffic: Traffic,
    db_index: usize,
    t: &mut DensityTally,
) -> BenchResult<()> {
    let st = app.state();
    let (db, method, path, body) = match traffic {
        Traffic::TenantRead => {
            let db = tenant(db_index);
            let body = json!({"as_of": TODAY, "uris": [format!("/t/{db_index}/0")]});
            let path = format!("/v1/db/{db}/lookup");
            (db, "POST", path, Some(body))
        }
        Traffic::TenantWrite => {
            let db = tenant(db_index);
            t.writes += 1;
            let uri = format!("/t/{db_index}/{}", t.writes);
            let text = format!("{}.", sentence(r, TEXT_WORDS));
            let path = format!("/v1/db/{db}/mutate");
            (db, "POST", path, Some(mutate_body(&uri, &text)))
        }
        Traffic::SharedQuery => {
            let body = json!({"query": {"text": sentence(r, 3)}, "as_of": TODAY,
                              "lifecycle": Lifecycle::ALL, "closure": null});
            let path = format!("/v1/db/{SHARED_DB}/query");
            (SHARED_DB.to_owned(), "POST", path, Some(body))
        }
        Traffic::SharedLookup => {
            let body = json!({"as_of": TODAY, "lifecycle": Lifecycle::ALL,
                              "uris": [format!("/shared/{db_index}")]});
            let path = format!("/v1/db/{SHARED_DB}/lookup");
            (SHARED_DB.to_owned(), "POST", path, Some(body))
        }
    };
    let was_open = st.is_open(&db);
    let started = Instant::now();
    let (status, resp) = call(router, method, &path, body.as_ref()).await?;
    let took = started.elapsed();
    if !(200..300).contains(&status) {
        t.errors += 1;
        if t.first_error.is_none() {
            t.first_error = Some(format!(
                "{method} {path}: {status} {}",
                String::from_utf8_lossy(&resp)
            ));
        }
    }
    match traffic {
        Traffic::SharedQuery | Traffic::SharedLookup => t.shared.push(took),
        Traffic::TenantWrite if was_open => t.write.push(took),
        Traffic::TenantRead if was_open => t.warm.push(took),
        Traffic::TenantRead | Traffic::TenantWrite => t.cold.push(took),
    }
    t.max_open = t.max_open.max(st.open_database_count());
    t.max_committers = t.max_committers.max(st.metrics.committers_active());
    Ok(())
}

fn traffic_of(roll: usize) -> Traffic {
    match roll {
        0..=11 => Traffic::TenantRead,
        12..=15 => Traffic::TenantWrite,
        16..=18 => Traffic::SharedQuery,
        _ => Traffic::SharedLookup,
    }
}

pub(crate) async fn g13(cfg: DensityConfig) -> BenchResult<(G13Report, Vec<Duration>)> {
    let dir = tempfile::Builder::new()
        .prefix("normadb-bench-g13-")
        .tempdir()?;
    let root = dir.path().join("root");
    let shared = dir.path().join(SHARED_DB);
    let seeded = Instant::now();
    Box::pin(seed_density(&root, &shared, cfg)).await?;
    let seed_seconds = seeded.elapsed().as_secs_f64();
    let app = NormadApp::new(density_config(&root, &shared, cfg))
        .await
        .map_err(|e| format!("normad: {e:#}"))?;
    let router = app.router();
    let mut r = Mix(cfg.seed ^ 0x5013_0000_0000_0031);
    let mut t = DensityTally::default();
    let first = (cfg.tenants / FIRST_TENANT_SHARE).max(1);
    for i in 0..first {
        for traffic in [
            Traffic::TenantRead,
            Traffic::TenantWrite,
            Traffic::TenantRead,
        ] {
            Box::pin(drive(&app, &router, &mut r, traffic, i, &mut t)).await?;
        }
        Box::pin(drive(
            &app,
            &router,
            &mut r,
            Traffic::SharedQuery,
            i,
            &mut t,
        ))
        .await?;
        Box::pin(drive(
            &app,
            &router,
            &mut r,
            Traffic::SharedLookup,
            i,
            &mut t,
        ))
        .await?;
    }
    let first_series = metric_series(&router).await?;
    let zipf = Zipf::new(cfg.tenants);
    for i in first..cfg.tenants {
        Box::pin(drive(&app, &router, &mut r, Traffic::TenantRead, i, &mut t)).await?;
    }
    for _ in 0..cfg.requests {
        let traffic = traffic_of(r.below(20));
        let db_index = match traffic {
            Traffic::SharedLookup => r.below(cfg.shared_versions.max(1)),
            Traffic::TenantRead | Traffic::TenantWrite | Traffic::SharedQuery => {
                zipf.sample(&mut r)
            }
        };
        Box::pin(drive(&app, &router, &mut r, traffic, db_index, &mut t)).await?;
    }
    let last = metric_series(&router).await?;
    let bounded_labels = last.db_labels.len() <= DB_LABEL_BOUND;
    let st = app.state();
    let mut all = Vec::with_capacity(t.cold.len() + t.warm.len() + t.write.len() + t.shared.len());
    for s in [&t.cold, &t.warm, &t.write, &t.shared] {
        all.extend_from_slice(s);
    }
    let max_open = cfg.max_open();
    let max_committers = cfg.max_committers();
    let report = G13Report {
        criterion: "RSS <= 2 GiB excluding the shared corpus cache; idle vaults make 0 S3 calls/min; cold lazy-open p95 <= 150 ms; /metrics series O(1) in the tenant count",
        tenants: cfg.tenants,
        shared_versions: cfg.shared_versions,
        max_open_databases: max_open,
        max_active_committers: max_committers,
        requests: all.len(),
        errors: t.errors,
        first_error: t.first_error,
        seed_seconds,
        cold_open: Latency::of(&t.cold),
        warm_read: Latency::of(&t.warm),
        write: Latency::of(&t.write),
        shared_read: Latency::of(&t.shared),
        handles_evicted: st.metrics.handles_evicted(),
        committers_evicted: st.metrics.committers_evicted(),
        max_open_observed: t.max_open,
        max_committers_observed: t.max_committers,
        metric_series_after_first_tenants: first_series.total,
        metric_series_final: last.total,
        tenant_labelled_series: last.tenant_labelled,
        db_label_values: last.db_labels.iter().cloned().collect(),
        peak_rss_kib: peak_rss_kib(),
        pass: t.errors == 0
            && t.max_open <= max_open
            && t.max_committers <= usize_u64(max_committers)
            && bounded_labels
            && last.tenant_labelled == 0,
    };
    drop(router);
    drop(app);
    dir.close()?;
    Ok((report, all))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct DocSyncConfig {
    pub(crate) passages: usize,
    pub(crate) runs: usize,
    #[serde(skip)]
    pub(crate) root: Option<String>,
    pub(crate) seed: u64,
}

impl DocSyncConfig {
    #[must_use]
    pub(crate) fn quick(seed: u64) -> Self {
        Self {
            passages: G12_DOC_QUICK_PASSAGES,
            runs: G12_DOC_RUNS,
            root: None,
            seed,
        }
    }

    #[must_use]
    pub(crate) fn full(seed: u64) -> Self {
        Self {
            passages: G12_DOC_FULL_PASSAGES,
            ..Self::quick(seed)
        }
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct G12DocReport {
    pub(crate) criterion: &'static str,
    pub(crate) root_scheme: String,
    pub(crate) root_is_temp_dir: bool,
    pub(crate) passages: usize,
    pub(crate) dim: usize,
    pub(crate) vector_encoding: &'static str,
    pub(crate) text_bytes: usize,
    pub(crate) body_bytes: usize,
    pub(crate) create_ms: f64,
    pub(crate) sync: Latency,
    pub(crate) runs_ms: Vec<f64>,
    pub(crate) max_wall_seconds: f64,
    pub(crate) within_limit: bool,
    pub(crate) counts_ok: bool,
    pub(crate) noop_ms: f64,
    pub(crate) noop_committed: bool,
    pub(crate) vector_query_hit: bool,
    pub(crate) first_error: Option<String>,
    pub(crate) pass: bool,
}

fn encode_vector(v: &[f32]) -> String {
    let mut bytes = Vec::with_capacity(v.len().saturating_mul(4));
    for x in v {
        bytes.extend_from_slice(&x.to_le_bytes());
    }
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn doc_vector(seed: u64, k: usize) -> Vec<f32> {
    let k = usize_u64(k);
    seeded_unit_vector(seed.wrapping_add(k), k, DIM)
}

#[derive(Debug)]
struct DocBody {
    uri: String,
    bytes: Vec<u8>,
    text_bytes: usize,
}

fn doc_body(cfg: &DocSyncConfig, run: usize) -> BenchResult<DocBody> {
    let mut r = Mix(cfg.seed ^ 0x5012_D0C0_0000_0000 ^ usize_u64(run));
    let uri = format!("/sor/g12doc/{:x}/{run}", cfg.seed);
    let (text, ranges) = text_with_parts(&mut r, cfg.passages, G12_DOC_WORDS);
    let passages: Vec<Value> = ranges
        .iter()
        .enumerate()
        .map(|(seq, &(start, len))| {
            json!({
                "seq": seq,
                "byte_start": start,
                "byte_len": len,
                "vectors": {(VECTOR_SPACE): encode_vector(&doc_vector(cfg.seed, seq))},
            })
        })
        .collect();
    let body = json!({
        "mode": "upsert",
        "items": [{
            "uri": uri,
            "kind": NODE_KIND,
            "scope": "us",
            "variant": G12_DOC_VARIANT,
            "node_attrs": {"issuer": "agency"},
            "text": text,
            "source": crate::source(&uri),
            "state": {"valid_from": VALID_FROM, "asserted_at": ASSERTED_AT, "tier": TIER_MACHINE},
            "passages": passages,
        }],
    });
    Ok(DocBody {
        uri,
        bytes: serde_json::to_vec(&body)?,
        text_bytes: text.len(),
    })
}

fn parse_json(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap_or(Value::Null)
}

fn doc_added(out: &Value) -> bool {
    let c = &out["counts"];
    out["tx"].is_u64()
        && out["batch_id"].is_string()
        && c["nodes_added"] == json!(1)
        && c["versions_added"] == json!(1)
        && c["versions_unchanged"] == json!(0)
}

fn doc_unchanged(out: &Value) -> bool {
    out["batch_id"].is_null() && out["counts"]["versions_unchanged"] == json!(1)
}

#[derive(Debug, Default)]
struct DocTally {
    samples: Vec<Duration>,
    counts_ok: bool,
    first_error: Option<String>,
}

impl DocTally {
    fn fail(&mut self, what: String) {
        self.counts_ok = false;
        self.note(what);
    }

    fn note(&mut self, what: String) {
        if self.first_error.is_none() {
            self.first_error = Some(what);
        }
    }
}

async fn doc_vector_hit(
    router: &Router,
    db: &str,
    uri: &str,
    seed: u64,
    version: Option<u64>,
) -> BenchResult<Result<(), String>> {
    let body = json!({
        "query": {"vectors": {(VECTOR_SPACE): doc_vector(seed, 0)}},
        "assertion_cutoff": null,
        "lifecycle": Lifecycle::ALL,
        "filter": {"nodes": [uri]},
        "closure": null,
    });
    let (status, resp) = call(router, "POST", &format!("/v1/db/{db}/query"), Some(&body)).await?;
    let first = parse_json(&resp)["items"][0]["version"]["version_id"].as_u64();
    if status == 200 && version.is_some() && first == version {
        return Ok(Ok(()));
    }
    let shown: String = String::from_utf8_lossy(&resp).chars().take(600).collect();
    Ok(Err(format!(
        "vector query: {status}, version {version:?}, first item {first:?}: {shown}"
    )))
}

pub(crate) async fn g12_doc(cfg: &DocSyncConfig) -> BenchResult<(G12DocReport, Vec<Duration>)> {
    let temp = match cfg.root {
        Some(_) => None,
        None => Some(
            tempfile::Builder::new()
                .prefix("normadb-bench-g12doc-")
                .tempdir()?,
        ),
    };
    let root = match (&cfg.root, &temp) {
        (Some(url), _) => url.clone(),
        (None, Some(dir)) => file_url(dir.path()),
        (None, None) => return Err("no G12 document root".into()),
    };
    let app = NormadApp::new(root_config(root.clone()))
        .await
        .map_err(|e| format!("normad: {e:#}"))?;
    let router = app.router();
    let db = format!("{G12_DOC_TENANT}{:x}", cfg.seed);
    let created = Instant::now();
    let (status, resp) = call(
        &router,
        "POST",
        "/v1/databases",
        Some(&json!({"name": db, "pack_toml": LEGAL_PACK})),
    )
    .await?;
    let create_ms = created.elapsed().as_secs_f64() * 1_000.0;
    if !(200..300).contains(&status) {
        return Err(format!(
            "POST /v1/databases {db}: {status} {} (the G12 document root must not hold it yet)",
            String::from_utf8_lossy(&resp)
        )
        .into());
    }
    let path = format!("/v1/db/{db}/sync/bulk");
    let mut t = DocTally {
        counts_ok: true,
        ..DocTally::default()
    };
    let mut version = None;
    let mut text_bytes = 0;
    let mut body_bytes = 0;
    for run in 0..cfg.runs.max(1) {
        let body = doc_body(cfg, run)?;
        text_bytes = body.text_bytes;
        body_bytes = body.bytes.len();
        let started = Instant::now();
        let (status, resp) = Box::pin(call_raw(&router, "POST", &path, Some(body.bytes))).await?;
        t.samples.push(started.elapsed());
        let out = parse_json(&resp);
        if status != 200 || !doc_added(&out) {
            t.fail(format!(
                "run {run}: {status} {}",
                String::from_utf8_lossy(&resp)
            ));
        }
        if run == 0 {
            let key = format!("{}#{G12_DOC_VARIANT}", body.uri);
            version = out["assigned"]["versions"][key.as_str()].as_u64();
        }
    }
    let first = doc_body(cfg, 0)?;
    let started = Instant::now();
    let (status, resp) = Box::pin(call_raw(&router, "POST", &path, Some(first.bytes))).await?;
    let noop = started.elapsed();
    let noop_out = parse_json(&resp);
    let noop_committed = status != 200 || !doc_unchanged(&noop_out);
    if noop_committed {
        t.fail(format!(
            "identical repeat: {status} {}",
            String::from_utf8_lossy(&resp)
        ));
    }
    let hit = match Box::pin(doc_vector_hit(&router, &db, &first.uri, cfg.seed, version)).await? {
        Ok(()) => true,
        Err(e) => {
            t.note(e);
            false
        }
    };
    drop(router);
    drop(app);
    if let Some(dir) = temp {
        dir.close()?;
    }
    let max_wall = t.samples.iter().max().copied().unwrap_or_default();
    let within_limit = max_wall < G12_DOC_LIMIT;
    let pass = t.counts_ok && !noop_committed && hit && within_limit;
    let report = G12DocReport {
        criterion: "one item of ~1,000 passages with 1,024-dim base64 vectors through POST /sync/bulk on a db_root tenant: wall time < 10 s on file:// (recorded on s3://)",
        root_scheme: scheme_of(&root),
        root_is_temp_dir: cfg.root.is_none(),
        passages: cfg.passages,
        dim: DIM,
        vector_encoding: "base64",
        text_bytes,
        body_bytes,
        create_ms,
        sync: Latency::of(&t.samples),
        runs_ms: t.samples.iter().map(|d| d.as_secs_f64() * 1_000.0).collect(),
        max_wall_seconds: max_wall.as_secs_f64(),
        within_limit,
        counts_ok: t.counts_ok,
        noop_ms: noop.as_secs_f64() * 1_000.0,
        noop_committed,
        vector_query_hit: hit,
        first_error: t.first_error,
        pass,
    };
    let mut all = t.samples;
    all.push(noop);
    Ok((report, all))
}

#[derive(Debug, Default)]
pub(crate) struct SyncCounter {
    files: AtomicU64,
    dirs: AtomicU64,
}

impl LocalWriteProbe for SyncCounter {
    fn observe(&self, step: &LocalWriteStep<'_>) {
        match step {
            LocalWriteStep::FileSynced(_) => {
                self.files.fetch_add(1, Ordering::Relaxed);
            }
            LocalWriteStep::DirSynced(_) => {
                self.dirs.fetch_add(1, Ordering::Relaxed);
            }
            LocalWriteStep::DirCreated(_)
            | LocalWriteStep::FileWritten(_)
            | LocalWriteStep::Linked { .. }
            | LocalWriteStep::Renamed { .. } => {}
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct SyncMark {
    files: u64,
    dirs: u64,
}

impl SyncCounter {
    #[must_use]
    pub(crate) fn mark(&self) -> SyncMark {
        SyncMark {
            files: self.files.load(Ordering::Relaxed),
            dirs: self.dirs.load(Ordering::Relaxed),
        }
    }

    #[must_use]
    pub(crate) fn since(&self, start: SyncMark, groups: usize, writes: usize) -> SyncTally {
        let now = self.mark();
        let file_syncs = now.files.saturating_sub(start.files);
        let dir_syncs = now.dirs.saturating_sub(start.dirs);
        let per = |n: u64| ratio(n as f64, groups as f64);
        SyncTally {
            writes,
            groups,
            file_syncs,
            dir_syncs,
            file_syncs_per_group: per(file_syncs),
            dir_syncs_per_group: per(dir_syncs),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
pub(crate) struct SyncTally {
    pub(crate) writes: usize,
    pub(crate) groups: usize,
    pub(crate) file_syncs: u64,
    pub(crate) dir_syncs: u64,
    pub(crate) file_syncs_per_group: f64,
    pub(crate) dir_syncs_per_group: f64,
}

#[cfg(test)]
mod tests {
    use normadb_store::ObjectStoreClient;

    use std::sync::Arc;

    use normadb_store::LocalWriteProbe;

    use super::{
        g10, g11, g12, g12_doc, g13, marker, quick_wal_settings, series, BenchResult,
        DensityConfig, DocSyncConfig, SyncConfig, SyncCounter, WalRig, Zipf,
    };
    use crate::Mix;

    #[test]
    fn markers_zipf_and_series_counting() {
        assert_ne!(marker(0), marker(1));
        assert!(marker(12_345).chars().all(|c| c.is_ascii_lowercase()));
        let z = Zipf::new(10);
        let mut r = Mix(3);
        let mut hits = [0usize; 10];
        for _ in 0..2_000 {
            hits[z.sample(&mut r)] += 1;
        }
        assert!(hits[0] > hits[9] * 3, "{hits:?}");
        let text =
            "# HELP x\nx_total{db=\"__dynamic__\",e=\"q\"} 2\ny{db=\"tenant-00001\"} 1\nz 3\n\n";
        let s = series(text);
        assert_eq!((s.total, s.tenant_labelled), (3, 1));
        assert_eq!(s.db_labels.len(), 2);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn g10_interactive_writes_are_visible_at_once() -> BenchResult<()> {
        let rig = WalRig::fresh(ObjectStoreClient::in_memory("g10")?, quick_wal_settings()).await?;
        let (report, samples) = Box::pin(g10(&rig, 3, 7)).await?;
        assert_eq!(samples.len(), 12);
        assert_eq!(report.mutate.samples, 3);
        assert_eq!(report.visible, report.visibility_checks);
        assert!(report.pass, "{report:?}");
        rig.shutdown().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn sync_counter_sees_every_durable_wal_write() -> BenchResult<()> {
        let dir = tempfile::tempdir()?;
        let counter = Arc::new(SyncCounter::default());
        let probe: Arc<dyn LocalWriteProbe> = counter.clone();
        let client = ObjectStoreClient::local_fs_with_probe(dir.path(), probe)?;
        let rig = WalRig::fresh(client, quick_wal_settings()).await?;
        let mark = counter.mark();
        let (report, samples) = Box::pin(g10(&rig, 2, 7)).await?;
        assert!(report.pass, "{report:?}");
        let tally = counter.since(mark, samples.len(), samples.len());
        assert_eq!(tally.groups, 8);
        assert!(tally.file_syncs >= 8, "{tally:?}");
        assert!(tally.dir_syncs >= 8, "{tally:?}");
        rig.shutdown().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn g12_doc_bulk_syncs_one_document_with_base64_vectors() -> BenchResult<()> {
        let dir = tempfile::tempdir()?;
        let cfg = DocSyncConfig {
            passages: 8,
            runs: 2,
            root: Some(format!("file://{}", dir.path().display())),
            ..DocSyncConfig::quick(7)
        };
        let (report, samples) = Box::pin(g12_doc(&cfg)).await?;
        assert_eq!(samples.len(), 3);
        assert_eq!((report.passages, report.dim), (8, 1024));
        assert!(report.body_bytes > 8 * 1024 * 4, "{report:?}");
        assert!(report.counts_ok, "{report:?}");
        assert!(!report.noop_committed, "{report:?}");
        assert!(report.vector_query_hit, "{report:?}");
        assert!(report.pass, "{report:?}");
        assert!(!report.root_is_temp_dir);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn g11_concurrent_group_commit_flushes_without_stale_base() -> BenchResult<()> {
        let rig = WalRig::fresh(ObjectStoreClient::in_memory("g11")?, quick_wal_settings()).await?;
        let (report, samples) = Box::pin(g11(&rig, 8, 12, 7)).await?;
        assert_eq!(samples.len(), 96);
        assert_eq!(report.stale_base_errors, 0, "{report:?}");
        assert_eq!(report.valid_errors, 0, "{report:?}");
        assert!(report.intentional_errors > 0, "{report:?}");
        assert!(report.flushes > 0, "{report:?}");
        assert!(report.pass, "{report:?}");
        rig.shutdown().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn g12_scoped_reconcile_emits_rows_only_for_changes() -> BenchResult<()> {
        let rig = WalRig::fresh(ObjectStoreClient::in_memory("g12")?, quick_wal_settings()).await?;
        let cfg = SyncConfig { docs: 200, seed: 7 };
        let (report, samples) = Box::pin(g12(&rig, cfg)).await?;
        assert_eq!(samples.len(), 4);
        assert_eq!(report.path, "wal");
        assert_eq!(
            (
                report.expected.unchanged,
                report.expected.amended,
                report.expected.repealed
            ),
            (190, 8, 2)
        );
        assert_eq!(report.counts.versions_unchanged, 190, "{report:?}");
        assert_eq!(report.counts.versions_added, 8, "{report:?}");
        assert_eq!(report.counts.versions_superseded, 8, "{report:?}");
        assert_eq!(report.counts.versions_voided, 2, "{report:?}");
        assert_eq!(report.noop_commits, 0, "{report:?}");
        assert_eq!(report.noop_counts.versions_unchanged, 198, "{report:?}");
        assert!(report.pass, "{report:?}");
        rig.shutdown().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn g13_density_bounds_handles_committers_and_metric_series() -> BenchResult<()> {
        let cfg = DensityConfig {
            tenants: 24,
            requests: 72,
            shared_versions: 16,
            seed: 7,
        };
        let (report, samples) = Box::pin(g13(cfg)).await?;
        assert!(!samples.is_empty());
        assert_eq!(report.errors, 0, "{report:?}");
        assert!(report.handles_evicted > 0, "{report:?}");
        assert!(report.cold_open.samples >= cfg.tenants, "{report:?}");
        assert_eq!(report.tenant_labelled_series, 0, "{report:?}");
        assert!(report.db_label_values.len() <= 2, "{report:?}");
        assert!(report.pass, "{report:?}");
        Ok(())
    }
}
