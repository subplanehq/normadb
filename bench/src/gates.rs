use std::collections::{BTreeMap, BTreeSet};
use std::hint::black_box;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use normadb_pack::DomainPack;
use normadb_query::{LookupRequest, QueryEngine, QueryRequest, TextRequest};
use normadb_store::{
    CommitSummary, DatabaseStore, LocalWriteProbe, Manifest, NextIds, ObjectStoreClient, PackRef,
    RequestCounts, RequestTally, ViewDocument, WriterInfo, MANIFEST_FORMAT,
};
use normadb_types::{
    BatchId, CommitKind, Day, DbId, DbSettings, Identity, LayoutEpoch, Lifecycle, Permission,
    Sha256, Span, TargetType, TimestampUs, Tx,
};
use normadb_write::build::{
    BatchMetadata, InputStateChange, InputStatePatchSet, StagedBatch, TargetId,
};
use normadb_write::commit::{CommitOutcome, Committer};
use serde::Serialize;
use serde_json::{json, Value};

use crate::generator::{
    GenStats, GeneratedBatch, Generator, GeneratorConfig, Plan, Profile, DEFAULT_BATCH_VERSIONS,
    DIM,
};
use crate::recall::{self, RecallReport};
use crate::sor::{
    self, DensityConfig, DocSyncConfig, G10Report, G11Report, G12DocReport, G12Report, G13Report,
    SyncConfig, SyncCounter, SyncTally, WalRig,
};
use crate::{iso, iso_opt, ms, percentile, sentence, usize_u64, BenchResult, Mix, LEGAL_PACK};

const WRITER_ID: &str = "bench-scale-writer";
const BENCH_DB_ID: &str = "4b3e2d1c-0f9e-4d8c-8b7a-6e5d4c3b2a19";
const FIXED_COMMITTED_AT: TimestampUs = TimestampUs(4_102_444_800_000_000);
const TODAY: &str = "2024-06-01";
const STATE_PREFIX: &str = "01JD";
const STATE_PRODUCER: &str = "normadb-bench-state";
const TIER_MACHINE: &str = "machine";
const TIER_REVIEWED: &str = "reviewed";
const MAX_PROBES: usize = 256;
const MAX_POOL: usize = 50_000;
const STATE_ROWS: usize = 1_000;
const STATE_REPEATS: usize = 5;
const CURVE_REPEATS: usize = 3;
const MAX_COLD: usize = 10;
const HYBRID_QUERIES: usize = 16;
const LEXICAL_QUERIES: usize = 8;
const CHAIN_QUERIES: usize = 12;
const LOOKUPS: u64 = 16;
const G3_BATCHES: u64 = 2;
const G3_QUERIES: usize = 6;
const QUERY_WORDS: usize = 3;
const MANIFEST_LIMIT: usize = 4 * 1024 * 1024;
const DEFAULT_SAMPLES: usize = 20;
const DEFAULT_CURVE_POINTS: u64 = 10;
const DEFAULT_G2_QUERIES: usize = 100;
const TINY_G2_VECTORS: usize = 2_000;
const SCALE_G2_VECTORS: usize = 20_000;
const G2_EXACT_TARGET: f64 = 0.98;
const G2_IVF_TARGET: f64 = 0.95;
const PATCH_SHARE_DIVISOR: u64 = 100;
const LEXICAL_SALT: u64 = 0x1E81_CA15_0000_0004;
const HYBRID_SALT: u64 = 0x4B1D_0000_0000_0008;
const CHAIN_SALT: u64 = 0xC4A1_0000_0000_0009;
const CHAIN_KIND: &str = "guidance";
const TINY_G11_CLIENTS: usize = 8;
const G11_CLIENTS: usize = 32;
const TINY_G11_OPS: usize = 16;
const G11_OPS: usize = 250;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Gate {
    #[value(name = "g1")]
    G1,
    #[value(name = "g2")]
    G2,
    #[value(name = "g3")]
    G3,
    #[value(name = "g4")]
    G4,
    #[value(name = "g5")]
    G5,
    #[value(name = "g6")]
    G6,
    #[value(name = "g7")]
    G7,
    #[value(name = "g8")]
    G8,
    #[value(name = "g9")]
    G9,
    #[value(name = "g10")]
    G10,
    #[value(name = "g11")]
    G11,
    #[value(name = "g12")]
    G12,
    #[value(name = "g12-doc")]
    G12Doc,
    #[value(name = "g13")]
    G13,
    #[value(name = "all")]
    All,
}

impl Gate {
    const ALL: [Self; 9] = [
        Self::G1,
        Self::G2,
        Self::G3,
        Self::G4,
        Self::G5,
        Self::G6,
        Self::G7,
        Self::G8,
        Self::G9,
    ];
    const SYSTEM_OF_RECORD: [Self; 5] = [Self::G10, Self::G11, Self::G12, Self::G12Doc, Self::G13];
}

#[derive(clap::Args, Debug, Clone)]
pub(crate) struct GatesArgs {
    #[arg(
        long,
        default_value = "memory:///normadb-bench",
        help = "Object store URL of an empty database location (memory://, file://, s3://)"
    )]
    store_url: String,
    #[arg(long, value_enum, default_value_t = Profile::Tiny, help = "Scale profile")]
    profile: Profile,
    #[arg(long, default_value_t = 42, help = "Seed of every generated input")]
    seed: u64,
    #[arg(long, help = "Generate passages without vectors (envelope runs)")]
    metadata_only: bool,
    #[arg(long, default_value_t = 1, help = "Divide every profile count by this")]
    scale_divisor: u64,
    #[arg(long, default_value_t = DEFAULT_BATCH_VERSIONS, help = "Target versions per batch")]
    batch_versions: u64,
    #[arg(long, help = "Commit at most this many batches")]
    max_batches: Option<u64>,
    #[arg(
        long,
        value_enum,
        value_delimiter = ',',
        ignore_case = true,
        help = "Gates to run (comma-separated; default g1..g9, `all` adds g10 to g13 and g12-doc)"
    )]
    gates: Vec<Gate>,
    #[arg(
        long,
        value_name = "PATH",
        help = "Write the JSON gate report to this path"
    )]
    json_out: Option<PathBuf>,
    #[arg(long, help = "Measure 1,000-row state commits as the database grows")]
    commit_curve: bool,
    #[arg(long, default_value_t = DEFAULT_CURVE_POINTS, help = "Commit-curve checkpoints")]
    curve_points: u64,
    #[arg(long, default_value_t = DEFAULT_SAMPLES, help = "Timed samples per measurement")]
    samples: usize,
    #[arg(long, help = "G2 corpus size (default by profile)")]
    g2_vectors: Option<usize>,
    #[arg(long, default_value_t = DEFAULT_G2_QUERIES, help = "G2 queries")]
    g2_queries: usize,
    #[arg(
        long,
        value_name = "PATH",
        help = "G2 real embeddings: little-endian f32 rows, queries first"
    )]
    g2_embeddings: Option<PathBuf>,
    #[arg(long, default_value_t = DIM, help = "Dimension of the G2 vectors")]
    g2_dim: usize,
    #[arg(long, help = "G11 concurrent editorial clients (default by profile)")]
    g11_clients: Option<usize>,
    #[arg(long, help = "G11 operations per client (default by profile)")]
    g11_ops: Option<usize>,
    #[arg(
        long,
        help = "G12 documents of the scoped_reconcile corpus (default by profile)"
    )]
    g12_docs: Option<usize>,
    #[arg(
        long,
        help = "G12-doc passages of the one synced document (default by profile)"
    )]
    g12_doc_passages: Option<usize>,
    #[arg(
        long,
        value_name = "URL",
        help = "G12-doc db_root (file:// or s3://; default a temporary directory)"
    )]
    g12_doc_root: Option<String>,
    #[arg(long, help = "G13 tenant vaults under db_root (default by profile)")]
    g13_tenants: Option<usize>,
    #[arg(long, help = "G13 Zipfian requests (default by profile)")]
    g13_requests: Option<usize>,
}

#[derive(Clone, Debug)]
pub(crate) struct GateConfig {
    pub(crate) store_url: String,
    pub(crate) generator: GeneratorConfig,
    pub(crate) gates: BTreeSet<Gate>,
    pub(crate) commit_curve: bool,
    pub(crate) curve_points: u64,
    pub(crate) samples: usize,
    pub(crate) g2_vectors: Option<usize>,
    pub(crate) g2_queries: usize,
    pub(crate) g2_embeddings: Option<PathBuf>,
    pub(crate) g2_dim: usize,
    pub(crate) g11_clients: usize,
    pub(crate) g11_ops: usize,
    pub(crate) g12: SyncConfig,
    pub(crate) g12_doc: DocSyncConfig,
    pub(crate) g13: DensityConfig,
}

impl GatesArgs {
    fn into_config(self) -> (GateConfig, Option<PathBuf>) {
        let gates: BTreeSet<Gate> = if self.gates.is_empty() {
            Gate::ALL.into_iter().collect()
        } else if self.gates.contains(&Gate::All) {
            Gate::ALL
                .into_iter()
                .chain(Gate::SYSTEM_OF_RECORD)
                .collect()
        } else {
            self.gates.into_iter().collect()
        };
        let tiny = self.profile == Profile::Tiny;
        let base = if tiny {
            DensityConfig::quick(self.seed)
        } else {
            DensityConfig::full(self.seed)
        };
        let g12_base = if tiny {
            SyncConfig::quick(self.seed)
        } else {
            SyncConfig::full(self.seed)
        };
        let g12 = SyncConfig {
            docs: self.g12_docs.unwrap_or(g12_base.docs).max(1),
            ..g12_base
        };
        let doc_base = if tiny {
            DocSyncConfig::quick(self.seed)
        } else {
            DocSyncConfig::full(self.seed)
        };
        let g12_doc = DocSyncConfig {
            passages: self.g12_doc_passages.unwrap_or(doc_base.passages).max(1),
            root: self.g12_doc_root,
            ..doc_base
        };
        let g13 = DensityConfig {
            tenants: self.g13_tenants.unwrap_or(base.tenants).max(1),
            requests: self.g13_requests.unwrap_or(base.requests),
            ..base
        };
        let cfg = GateConfig {
            store_url: self.store_url,
            generator: GeneratorConfig {
                metadata_only: self.metadata_only,
                scale_divisor: self.scale_divisor,
                batch_versions: self.batch_versions,
                max_batches: self.max_batches,
                ..GeneratorConfig::new(self.profile, self.seed)
            },
            gates,
            commit_curve: self.commit_curve,
            curve_points: self.curve_points,
            samples: self.samples.max(1),
            g2_vectors: self.g2_vectors,
            g2_queries: self.g2_queries,
            g2_embeddings: self.g2_embeddings,
            g2_dim: self.g2_dim,
            g11_clients: self
                .g11_clients
                .unwrap_or(if tiny { TINY_G11_CLIENTS } else { G11_CLIENTS })
                .max(1),
            g11_ops: self
                .g11_ops
                .unwrap_or(if tiny { TINY_G11_OPS } else { G11_OPS }),
            g12,
            g12_doc,
            g13,
        };
        (cfg, self.json_out)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
pub(crate) struct Latency {
    pub(crate) samples: usize,
    pub(crate) p50_ms: f64,
    pub(crate) p95_ms: f64,
    pub(crate) p99_ms: f64,
    pub(crate) mean_ms: f64,
    pub(crate) max_ms: f64,
}

impl Latency {
    pub(crate) fn of(samples: &[Duration]) -> Self {
        let mut v: Vec<f64> = samples.iter().copied().map(ms).collect();
        v.sort_by(f64::total_cmp);
        Self {
            samples: v.len(),
            p50_ms: percentile(&v, 50.0),
            p95_ms: percentile(&v, 95.0),
            p99_ms: percentile(&v, 99.0),
            mean_ms: mean(&v),
            max_ms: v.last().copied().unwrap_or(0.0),
        }
    }
}

fn mean(v: &[f64]) -> f64 {
    if v.is_empty() {
        0.0
    } else {
        v.iter().sum::<f64>() / v.len() as f64
    }
}

fn ratio(a: f64, b: f64) -> f64 {
    if b > 0.0 {
        a / b
    } else {
        0.0
    }
}

fn rise_pct(before: f64, after: f64) -> f64 {
    (ratio(after, before) - 1.0) * 100.0
}

#[derive(Debug, Serialize)]
pub(crate) struct CurvePoint {
    pub(crate) batch: u64,
    pub(crate) versions: u64,
    pub(crate) passages: u64,
    pub(crate) segments: usize,
    pub(crate) batch_commit_ms: f64,
    pub(crate) state_commit_1000: Latency,
}

#[derive(Debug, Serialize)]
pub(crate) struct LoadReport {
    pub(crate) batches: u64,
    pub(crate) commit_seconds: f64,
    pub(crate) wall_seconds: f64,
    pub(crate) passages_per_min: f64,
    pub(crate) versions_per_s: f64,
    pub(crate) batch_commit: Latency,
    pub(crate) curve: Vec<CurvePoint>,
}

#[derive(Debug, Serialize)]
pub(crate) struct G1Report {
    pub(crate) criterion: &'static str,
    pub(crate) probes: usize,
    pub(crate) unreadable_spans: usize,
    pub(crate) warm: Latency,
    pub(crate) cold: Latency,
    pub(crate) excerpt_bytes_mean: f64,
    pub(crate) cold_requests_mean: f64,
    pub(crate) cold_downloaded_bytes_mean: f64,
    pub(crate) cold_downloaded_bytes_max: u64,
}

#[derive(Debug, Serialize)]
pub(crate) struct G2Report {
    pub(crate) criterion: &'static str,
    pub(crate) recall: RecallReport,
    pub(crate) pass: bool,
}

#[derive(Debug, Serialize)]
pub(crate) struct G3Report {
    pub(crate) criterion: &'static str,
    pub(crate) threads: [usize; 2],
    pub(crate) batches: u64,
    pub(crate) head_manifest_sha256: [String; 2],
    pub(crate) sidecars: usize,
    pub(crate) sidecars_identical: bool,
    pub(crate) results: usize,
    pub(crate) results_identical: bool,
    pub(crate) pass: bool,
}

#[derive(Debug, Serialize)]
pub(crate) struct G4Report {
    pub(crate) criterion: &'static str,
    pub(crate) rows_changed: usize,
    pub(crate) patch_commit_ms: f64,
    pub(crate) segments_with_patch: usize,
    pub(crate) before: Latency,
    pub(crate) after: Latency,
    pub(crate) p50_rise_pct: f64,
    pub(crate) p95_rise_pct: f64,
}

#[derive(Debug, Serialize)]
pub(crate) struct G5Report {
    pub(crate) criterion: &'static str,
    pub(crate) state_rows: usize,
    pub(crate) state_commit: Latency,
    pub(crate) load_passages_per_min: f64,
    pub(crate) load_batch_commit: Latency,
    pub(crate) curve_points: usize,
}

#[derive(Debug, Serialize)]
pub(crate) struct G6Report {
    pub(crate) criterion: &'static str,
    pub(crate) supernode_uri: String,
    pub(crate) incoming_edges: u64,
    pub(crate) negative_edges: u64,
    pub(crate) warm: Latency,
    pub(crate) cold: Latency,
    pub(crate) graph_entries_read: u64,
    pub(crate) treatment_severities: Vec<u8>,
    pub(crate) highest_first: bool,
}

#[derive(Debug, Serialize)]
pub(crate) struct G7Report {
    pub(crate) criterion: &'static str,
    pub(crate) manifest_bytes: usize,
    pub(crate) segments: usize,
    pub(crate) head_discovery: Latency,
    pub(crate) pass: bool,
}

#[derive(Debug, Serialize)]
pub(crate) struct G8Report {
    pub(crate) criterion: &'static str,
    pub(crate) queries: usize,
    pub(crate) vectors: bool,
    pub(crate) warm: Latency,
    pub(crate) cold: Latency,
    pub(crate) mean_items: f64,
    pub(crate) mean_attached: f64,
    pub(crate) uri_lookup: Latency,
}

#[derive(Debug, Serialize)]
pub(crate) struct G9Report {
    pub(crate) criterion: &'static str,
    pub(crate) baseline: &'static str,
    pub(crate) unbounded: Latency,
    pub(crate) bounded_fast_path: Latency,
    pub(crate) bounded_straddling: Latency,
    pub(crate) fast_cutoff: String,
    pub(crate) straddle_cutoff: String,
    pub(crate) fast_over_unbounded_p50: f64,
    pub(crate) straddle_over_unbounded_p50: f64,
    pub(crate) mean_items_unbounded: f64,
    pub(crate) mean_undated_omitted_straddling: f64,
}

#[derive(Debug, Default, Serialize)]
pub(crate) struct GateResults {
    pub(crate) g1: Option<G1Report>,
    pub(crate) g2: Option<G2Report>,
    pub(crate) g3: Option<G3Report>,
    pub(crate) g4: Option<G4Report>,
    pub(crate) g5: Option<G5Report>,
    pub(crate) g6: Option<G6Report>,
    pub(crate) g7: Option<G7Report>,
    pub(crate) g8: Option<G8Report>,
    pub(crate) g9: Option<G9Report>,
    pub(crate) g10: Option<G10Report>,
    pub(crate) g11: Option<G11Report>,
    pub(crate) g12: Option<G12Report>,
    pub(crate) g12_doc: Option<G12DocReport>,
    pub(crate) g13: Option<G13Report>,
}

#[derive(Debug, Serialize)]
pub(crate) struct Environment {
    pub(crate) profile: Profile,
    pub(crate) seed: u64,
    pub(crate) metadata_only: bool,
    pub(crate) scale_divisor: u64,
    pub(crate) batch_versions: u64,
    pub(crate) max_batches: Option<u64>,
    pub(crate) store_scheme: String,
    pub(crate) segments: usize,
    pub(crate) tx: Tx,
    pub(crate) head_manifest_sha256: String,
    pub(crate) build: &'static str,
    pub(crate) os: &'static str,
    pub(crate) arch: &'static str,
    pub(crate) logical_cpus: usize,
}

#[derive(Debug, Serialize)]
pub(crate) struct GateReport {
    pub(crate) suite: &'static str,
    pub(crate) version: &'static str,
    pub(crate) environment: Environment,
    pub(crate) plan: Plan,
    pub(crate) dataset: GenStats,
    pub(crate) load: LoadReport,
    pub(crate) peak_rss_kib: Option<u64>,
    pub(crate) gates: GateResults,
}

#[must_use]
pub(crate) fn peak_rss_kib() -> Option<u64> {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .as_deref()
        .and_then(parse_vm_hwm)
}

fn parse_vm_hwm(status: &str) -> Option<u64> {
    status
        .lines()
        .find_map(|l| l.strip_prefix("VmHWM:"))
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|n| n.parse().ok())
}

pub(crate) fn scheme_of(url: &str) -> String {
    url.split_once("://")
        .map_or("unknown", |(scheme, _)| scheme)
        .to_owned()
}

fn logical_cpus() -> usize {
    std::thread::available_parallelism().map_or(1, std::num::NonZero::get)
}

#[derive(Debug)]
pub(crate) struct Database {
    store: Arc<DatabaseStore>,
    committer: Arc<Committer>,
    engine: Arc<QueryEngine>,
    writer: Identity,
    reader: Identity,
    today: Day,
    next_state_batch: u64,
}

async fn create_fixed(store: &DatabaseStore, pack: &DomainPack) -> BenchResult<()> {
    let db_id = DbId::parse(BENCH_DB_ID)?;
    store.init_marker(db_id, FIXED_COMMITTED_AT).await?;
    let path = store.write_pack_if_absent(pack).await?;
    let m = Manifest {
        format: MANIFEST_FORMAT,
        db_id,
        tx: Tx::MIN,
        prev_sha256: None,
        committed_at: FIXED_COMMITTED_AT,
        writer: WriterInfo {
            epoch: 1,
            id: WRITER_ID.to_owned(),
        },
        kind: CommitKind::Create,
        batches: Vec::new(),
        pack: PackRef {
            id: pack.id().to_owned(),
            version: pack.version().to_owned(),
            sha256: pack.hash(),
            path,
        },
        layout_epoch: LayoutEpoch::MIN,
        next: NextIds::default(),
        settings: DbSettings::default(),
        lexical_stats: BTreeMap::new(),
        wal: Vec::new(),
        prev_drop_tx: None,
        segments: Vec::new(),
        summary: CommitSummary::default(),
    };
    let sha = store
        .commit_manifest(&m)
        .await?
        .ok_or("a database already exists at this store location")?;
    store
        .write_view(&ViewDocument::from_manifest(&m, sha))
        .await?;
    Ok(())
}

impl Database {
    pub(crate) async fn open(client: ObjectStoreClient, labels: &[String]) -> BenchResult<Self> {
        let store = Arc::new(DatabaseStore::new(client));
        let pack = DomainPack::parse(LEGAL_PACK)?;
        create_fixed(&store, &pack).await?;
        let committer = Arc::new(Committer::start(Arc::clone(&store), WRITER_ID).await?);
        let today = Day::parse_iso(TODAY)?;
        let engine = Arc::new(QueryEngine::new(Arc::clone(&store)).with_today(today));
        let writer = Identity::new(
            "scale-writer",
            "human",
            std::iter::empty::<String>(),
            ["db"],
            [
                Permission::Read,
                Permission::Write,
                Permission::Review,
                Permission::Admin,
            ],
        )?;
        let reader = Identity::new(
            "scale-reader",
            "human",
            labels.iter().map(String::as_str),
            ["db"],
            [Permission::Read],
        )?;
        Ok(Self {
            store,
            committer,
            engine,
            writer,
            reader,
            today,
            next_state_batch: 1,
        })
    }

    async fn commit(&self, staged: &StagedBatch) -> BenchResult<CommitOutcome> {
        Ok(Box::pin(self.committer.stage_build_and_commit(staged, &self.writer)).await?)
    }

    async fn head(&self) -> BenchResult<(std::sync::Arc<Manifest>, Sha256)> {
        Ok(self.store.read_head(None).await?)
    }

    async fn segments(&self) -> BenchResult<usize> {
        Ok(self.head().await?.0.segments.len())
    }

    fn cold_engine(&self) -> (QueryEngine, Arc<RequestCounts>) {
        let (client, counts) = self.store.client().counted();
        let store = Arc::new(DatabaseStore::new(client));
        (QueryEngine::new(store).with_today(self.today), counts)
    }

    fn state_batch_id(&mut self) -> BenchResult<BatchId> {
        let id = BatchId::parse(&format!("{STATE_PREFIX}{:022}", self.next_state_batch))?;
        self.next_state_batch += 1;
        Ok(id)
    }
}

#[derive(Debug, Default)]
struct StatePool {
    ids: Vec<u64>,
    reviewed: BTreeSet<u64>,
}

impl StatePool {
    fn changes(&mut self, start: usize, count: usize) -> Vec<InputStateChange> {
        let end = start.saturating_add(count).min(self.ids.len());
        let mut out = Vec::with_capacity(end.saturating_sub(start));
        for &id in self.ids.get(start..end).unwrap_or_default() {
            let reviewed = self.reviewed.insert(id);
            if !reviewed {
                self.reviewed.remove(&id);
            }
            let tier = if reviewed {
                TIER_REVIEWED
            } else {
                TIER_MACHINE
            };
            out.push(InputStateChange {
                target: TargetId {
                    target_type: TargetType::Version,
                    id,
                },
                set: InputStatePatchSet {
                    tier: Some(tier.to_owned()),
                    ..InputStatePatchSet::default()
                },
                correction: None,
                state_note: None,
                expect_tx: None,
            });
        }
        out
    }
}

async fn state_commit(
    db: &mut Database,
    pool: &mut StatePool,
    start: usize,
    count: usize,
) -> BenchResult<Option<Duration>> {
    let changes = pool.changes(start, count);
    if changes.is_empty() {
        return Ok(None);
    }
    let mut staged = StagedBatch::new(BatchMetadata::new(db.state_batch_id()?, STATE_PRODUCER));
    staged.state_changes = changes;
    let t = Instant::now();
    black_box(db.commit(&staged).await?);
    Ok(Some(t.elapsed()))
}

async fn state_commits(
    db: &mut Database,
    pool: &mut StatePool,
    repeats: usize,
) -> BenchResult<Latency> {
    let mut times = Vec::with_capacity(repeats);
    for _ in 0..repeats {
        if let Some(d) = state_commit(db, pool, 0, STATE_ROWS).await? {
            times.push(d);
        }
    }
    Ok(Latency::of(&times))
}

#[derive(Debug)]
enum ReadOp {
    Query(Box<QueryRequest>),
    Text(Box<TextRequest>),
    Lookup(Box<LookupRequest>),
}

#[derive(Debug, Default)]
struct ReadOutcome {
    items: usize,
    attached: usize,
    graph_entries: u64,
    severities: Vec<u8>,
    text_bytes: usize,
    unreadable: usize,
    undated_omitted: u64,
}

async fn read_once(engine: &QueryEngine, who: &Identity, op: &ReadOp) -> BenchResult<ReadOutcome> {
    match op {
        ReadOp::Query(q) => {
            let r = Box::pin(engine.query(who, q)).await?;
            Ok(ReadOutcome {
                items: r.pack.items.len(),
                attached: r.pack.attached.len(),
                graph_entries: r.explain.as_ref().map_or(0, |e| e.graph_entries_read),
                severities: r
                    .pack
                    .items
                    .first()
                    .map(|i| i.treatment.iter().map(|t| t.severity).collect())
                    .unwrap_or_default(),
                text_bytes: 0,
                unreadable: 0,
                undated_omitted: r.pack.omitted.undated_versions,
            })
        }
        ReadOp::Text(t) => {
            let r = Box::pin(engine.text(who, t)).await?;
            let text_bytes = r.spans.iter().flatten().map(|s| s.text.len()).sum();
            let unreadable = r.spans.iter().filter(|s| s.is_none()).count();
            Ok(ReadOutcome {
                text_bytes,
                unreadable,
                ..ReadOutcome::default()
            })
        }
        ReadOp::Lookup(l) => {
            let r = Box::pin(engine.lookup(who, l)).await?;
            Ok(ReadOutcome {
                items: r.results.iter().flatten().count(),
                ..ReadOutcome::default()
            })
        }
    }
}

async fn warm(
    engine: &QueryEngine,
    who: &Identity,
    ops: &[ReadOp],
    samples: usize,
) -> BenchResult<(Latency, Vec<ReadOutcome>)> {
    let mut outcomes = Vec::with_capacity(ops.len());
    for op in ops {
        outcomes.push(read_once(engine, who, op).await?);
    }
    let mut times = Vec::with_capacity(samples);
    for op in ops.iter().cycle().take(samples) {
        let t = Instant::now();
        black_box(read_once(engine, who, black_box(op)).await?);
        times.push(t.elapsed());
    }
    Ok((Latency::of(&times), outcomes))
}

async fn cold(
    db: &Database,
    ops: &[ReadOp],
    samples: usize,
) -> BenchResult<(Latency, Vec<RequestTally>)> {
    let mut times = Vec::with_capacity(samples);
    let mut tallies = Vec::with_capacity(samples);
    for op in ops.iter().cycle().take(samples) {
        let (engine, counts) = db.cold_engine();
        let t = Instant::now();
        black_box(read_once(&engine, &db.reader, op).await?);
        times.push(t.elapsed());
        tallies.push(counts.take());
    }
    Ok((Latency::of(&times), tallies))
}

fn lifecycles() -> Value {
    json!(Lifecycle::ALL)
}

fn query(text: &str, extra: Value) -> BenchResult<ReadOp> {
    let mut v = json!({
        "query": {"text": text},
        "assertion_cutoff": null,
        "lifecycle": lifecycles(),
    });
    if let (Value::Object(base), Value::Object(more)) = (&mut v, extra) {
        base.extend(more);
    }
    Ok(ReadOp::Query(Box::new(serde_json::from_value(v)?)))
}

fn lexical_queries(seed: u64, n: usize) -> BenchResult<Vec<ReadOp>> {
    let mut r = Mix(seed ^ LEXICAL_SALT);
    (0..n)
        .map(|_| {
            query(
                &sentence(&mut r, QUERY_WORDS),
                json!({"closure": null, "retrieval": {"top_k": 10}}),
            )
        })
        .collect()
}

fn text_op(span: Span) -> ReadOp {
    ReadOp::Text(Box::new(TextRequest {
        assertion_cutoff: None,
        lifecycle: Some(Lifecycle::ALL.to_vec()),
        spans: vec![span],
        ..TextRequest::default()
    }))
}

fn lookup_op(uri: &str) -> BenchResult<ReadOp> {
    let req: LookupRequest = serde_json::from_value(json!({
        "uris": [uri],
        "assertion_cutoff": null,
        "lifecycle": lifecycles(),
    }))?;
    Ok(ReadOp::Lookup(Box::new(req)))
}

fn spread(probes: &[Span], n: usize) -> Vec<Span> {
    let step = (probes.len() / n.max(1)).max(1);
    probes.iter().step_by(step).take(n).copied().collect()
}

#[derive(Debug)]
struct Loaded {
    db: Database,
    datagen: Generator,
    probes: Vec<Span>,
    pool: StatePool,
    load: LoadReport,
    syncs: Option<Arc<SyncCounter>>,
}

fn open_client(url: &str) -> BenchResult<(ObjectStoreClient, Option<Arc<SyncCounter>>)> {
    match url
        .strip_prefix("file://")
        .filter(|p| p.starts_with('/') && !p.contains(['%', '?', '#']))
    {
        Some(dir) => {
            let counter = Arc::new(SyncCounter::default());
            let probe: Arc<dyn LocalWriteProbe> = counter.clone();
            let client = ObjectStoreClient::local_fs_with_probe(dir, probe)?;
            Ok((client, Some(counter)))
        }
        None => Ok((ObjectStoreClient::from_url(url)?, None)),
    }
}

fn harvest(
    outcome: &CommitOutcome,
    batch: &GeneratedBatch,
    probes: &mut Vec<Span>,
    pool: &mut StatePool,
) {
    for p in &batch.probes {
        if probes.len() >= MAX_PROBES {
            break;
        }
        if let Some(&id) = outcome.assigned.versions.get(&p.version_ref) {
            probes.push(Span::new(id, p.byte_start, p.byte_len));
        }
    }
    for r in &batch.draft_refs {
        if pool.ids.len() >= MAX_POOL {
            break;
        }
        if let Some(id) = outcome.assigned.versions.get(r) {
            pool.ids.push(id.get());
        }
    }
}

async fn load(cfg: &GateConfig) -> BenchResult<Loaded> {
    let (client, syncs) = open_client(&cfg.store_url)?;
    let mut datagen = Generator::new(cfg.generator)?;
    let mut db = Database::open(client, &datagen.reader_labels()).await?;
    let total = datagen.plan().batches;
    let every = (total / cfg.curve_points.max(1)).max(1);
    let mut probes = Vec::new();
    let mut pool = StatePool::default();
    let mut commits = Vec::with_capacity(usize::try_from(total).unwrap_or(0));
    let mut curve = Vec::new();
    let wall = Instant::now();
    while let Some(batch) = datagen.next_batch()? {
        let t = Instant::now();
        let outcome = db.commit(&batch.staged).await?;
        let took = t.elapsed();
        commits.push(took);
        harvest(&outcome, &batch, &mut probes, &mut pool);
        let done = datagen.stats().batches;
        if cfg.commit_curve && (done % every == 0 || done == total) {
            let state_commit_1000 = state_commits(&mut db, &mut pool, CURVE_REPEATS).await?;
            curve.push(CurvePoint {
                batch: done,
                versions: datagen.stats().versions,
                passages: datagen.stats().passages,
                segments: db.segments().await?,
                batch_commit_ms: ms(took),
                state_commit_1000,
            });
        }
    }
    let seconds = commits.iter().sum::<Duration>().as_secs_f64();
    let stats = datagen.stats();
    let load = LoadReport {
        batches: stats.batches,
        commit_seconds: seconds,
        wall_seconds: wall.elapsed().as_secs_f64(),
        passages_per_min: ratio(stats.passages as f64 * 60.0, seconds),
        versions_per_s: ratio(stats.versions as f64, seconds),
        batch_commit: Latency::of(&commits),
        curve,
    };
    Ok(Loaded {
        db,
        datagen,
        probes,
        pool,
        load,
        syncs,
    })
}

async fn g1(l: &Loaded, samples: usize) -> BenchResult<G1Report> {
    let ops: Vec<ReadOp> = spread(&l.probes, samples)
        .into_iter()
        .map(text_op)
        .collect();
    let (warm_latency, outcomes) = warm(&l.db.engine, &l.db.reader, &ops, samples).await?;
    let (cold_latency, tallies) = cold(&l.db, &ops, samples.min(MAX_COLD)).await?;
    let excerpts: Vec<f64> = outcomes.iter().map(|o| o.text_bytes as f64).collect();
    let requests: Vec<f64> = tallies.iter().map(|t| t.requests() as f64).collect();
    let downloaded: Vec<f64> = tallies.iter().map(|t| t.downloaded_bytes as f64).collect();
    Ok(G1Report {
        criterion: "one span: p95 <= 40 ms cold, <= 2 ms warm on L100",
        probes: ops.len(),
        unreadable_spans: outcomes.iter().map(|o| o.unreadable).sum(),
        warm: warm_latency,
        cold: cold_latency,
        excerpt_bytes_mean: mean(&excerpts),
        cold_requests_mean: mean(&requests),
        cold_downloaded_bytes_mean: mean(&downloaded),
        cold_downloaded_bytes_max: tallies
            .iter()
            .map(|t| t.downloaded_bytes)
            .max()
            .unwrap_or(0),
    })
}

async fn g2(cfg: &GateConfig) -> BenchResult<G2Report> {
    let n = cfg
        .g2_vectors
        .unwrap_or(match cfg.generator.profile {
            Profile::Tiny => TINY_G2_VECTORS,
            Profile::L1 | Profile::L10 | Profile::L100 | Profile::Matter20 => SCALE_G2_VECTORS,
        })
        .max(1);
    let queries = cfg.g2_queries.max(1);
    let path = cfg.g2_embeddings.clone();
    let dim = cfg.g2_dim;
    let seed = cfg.generator.seed;
    let recall = tokio::task::spawn_blocking(move || -> BenchResult<RecallReport> {
        let input = match &path {
            Some(p) => recall::from_file(p, dim, n, queries)?,
            None => recall::clustered(n, queries, dim, seed),
        };
        recall::measure(&input)
    })
    .await??;
    Ok(G2Report {
        criterion: "Recall@10 >= 0.95 at default nprobe, >= 0.98 exact, against float32 (real embeddings, 1M passages)",
        pass: recall.exact_recall_at_10 >= G2_EXACT_TARGET && recall.ivf_recall_at_10 >= G2_IVF_TARGET,
        recall,
    })
}

#[derive(Debug, PartialEq, Eq)]
struct Fingerprint {
    head: String,
    sidecars: BTreeMap<String, String>,
    results: BTreeMap<String, String>,
}

fn sidecar_hashes(m: &Manifest) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for s in &m.segments {
        let hex = s.id.to_hex();
        for f in &s.index {
            out.insert(format!("segment/{hex}/{}", f.name), f.sha256.to_hex());
        }
        if let Some(p) = &s.patch {
            out.insert(format!("segment/{hex}/patch"), p.sha256.to_hex());
        }
    }
    out
}

async fn fingerprint(generator: GeneratorConfig) -> BenchResult<Fingerprint> {
    let mut datagen = Generator::new(generator)?;
    let db = Database::open(
        ObjectStoreClient::in_memory("g3")?,
        &datagen.reader_labels(),
    )
    .await?;
    while let Some(batch) = datagen.next_batch()? {
        db.commit(&batch.staged).await?;
    }
    let (head, sha) = db.head().await?;
    let mut results = BTreeMap::new();
    for (i, op) in lexical_queries(generator.seed, G3_QUERIES)?
        .iter()
        .enumerate()
    {
        if let ReadOp::Query(q) = op {
            let r = Box::pin(db.engine.query(&db.reader, q)).await?;
            results.insert(format!("q{i:02}"), r.pack.result_sha256.to_hex());
        }
    }
    Ok(Fingerprint {
        head: sha.to_hex(),
        sidecars: sidecar_hashes(&head),
        results,
    })
}

async fn fingerprint_in_pool(
    generator: GeneratorConfig,
    threads: usize,
) -> BenchResult<Fingerprint> {
    let joined = tokio::task::spawn_blocking(move || {
        std::thread::spawn(move || -> BenchResult<Fingerprint> {
            let pool = rayon::ThreadPoolBuilder::new()
                .num_threads(threads)
                .build()?;
            pool.install(|| -> BenchResult<Fingerprint> {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                rt.block_on(Box::pin(fingerprint(generator)))
            })
        })
        .join()
    })
    .await?;
    joined.map_err(|_| "a G3 worker thread panicked")?
}

async fn g3(cfg: &GateConfig) -> BenchResult<G3Report> {
    let batches = cfg
        .generator
        .max_batches
        .map_or(G3_BATCHES, |m| m.min(G3_BATCHES));
    let generator = GeneratorConfig {
        max_batches: Some(batches),
        ..cfg.generator
    };
    let many = logical_cpus().max(2);
    let one = fingerprint_in_pool(generator, 1).await?;
    let other = fingerprint_in_pool(generator, many).await?;
    let sidecars_identical = one.sidecars == other.sidecars;
    let results_identical = one.results == other.results;
    Ok(G3Report {
        criterion: "identical sidecar and result hashes across thread counts",
        threads: [1, many],
        batches,
        pass: sidecars_identical && results_identical && one.head == other.head,
        sidecars: one.sidecars.len(),
        results: one.results.len(),
        sidecars_identical,
        results_identical,
        head_manifest_sha256: [one.head, other.head],
    })
}

async fn g4(l: &mut Loaded, samples: usize) -> BenchResult<G4Report> {
    let ops = lexical_queries(l.datagen.config().seed, LEXICAL_QUERIES)?;
    let (before, _) = warm(&l.db.engine, &l.db.reader, &ops, samples).await?;
    let target = usize::try_from(l.datagen.stats().versions / PATCH_SHARE_DIVISOR)?.max(1);
    let len = l.pool.ids.len();
    let skip = STATE_ROWS.min(len);
    let (start, rows) = if len > skip {
        (skip, target.min(len - skip))
    } else {
        (0, target.min(len))
    };
    let mut patch = Duration::ZERO;
    let mut changed = 0usize;
    while changed < rows {
        let chunk = STATE_ROWS.min(rows - changed);
        if let Some(d) = state_commit(&mut l.db, &mut l.pool, start + changed, chunk).await? {
            patch += d;
        }
        changed += chunk;
    }
    let (after, _) = warm(&l.db.engine, &l.db.reader, &ops, samples).await?;
    let segments_with_patch =
        l.db.head()
            .await?
            .0
            .segments
            .iter()
            .filter(|s| s.patch.is_some())
            .count();
    Ok(G4Report {
        criterion:
            "1% of versions changing state: Stage 1 rises <= 10% (whole lexical query as proxy)",
        rows_changed: changed,
        patch_commit_ms: ms(patch),
        segments_with_patch,
        p50_rise_pct: rise_pct(before.p50_ms, after.p50_ms),
        p95_rise_pct: rise_pct(before.p95_ms, after.p95_ms),
        before,
        after,
    })
}

async fn g5(l: &mut Loaded) -> BenchResult<G5Report> {
    let state_rows = STATE_ROWS.min(l.pool.ids.len());
    let state_commit = state_commits(&mut l.db, &mut l.pool, STATE_REPEATS).await?;
    Ok(G5Report {
        criterion: "1,000-row state commit <= 2 s; 1M passages built per minute",
        state_rows,
        state_commit,
        load_passages_per_min: l.load.passages_per_min,
        load_batch_commit: l.load.batch_commit,
        curve_points: l.load.curve.len(),
    })
}

async fn g6(l: &Loaded, samples: usize) -> BenchResult<G6Report> {
    let supernode_uri = l.datagen.supernode_uri();
    let ops = vec![query(
        &l.datagen.supernode_query(),
        json!({"filter": {"nodes": [&supernode_uri]}, "closure": null, "explain": true}),
    )?];
    let (warm_latency, outcomes) = warm(&l.db.engine, &l.db.reader, &ops, samples).await?;
    let (cold_latency, _) = cold(&l.db, &ops, samples.min(MAX_COLD)).await?;
    let first = outcomes.into_iter().next().unwrap_or_default();
    let highest = first.severities.iter().copied().max();
    Ok(G6Report {
        criterion: "negative treatment of the 1M-edge node: p95 <= 5 ms warm, <= 150 ms cold",
        supernode_uri,
        incoming_edges: l.datagen.stats().supernode_edges,
        negative_edges: l.datagen.stats().negative_edges,
        warm: warm_latency,
        cold: cold_latency,
        graph_entries_read: first.graph_entries,
        highest_first: first.severities.first().copied() == highest,
        treatment_severities: first.severities,
    })
}

async fn g7(db: &Database, samples: usize) -> BenchResult<G7Report> {
    let (m, _) = db.head().await?;
    let manifest_bytes = m.to_canonical_bytes()?.len();
    let mut times = Vec::with_capacity(samples);
    for _ in 0..samples {
        let store = DatabaseStore::new(db.store.client().clone());
        let t = Instant::now();
        black_box(store.read_head(None).await?);
        times.push(t.elapsed());
    }
    Ok(G7Report {
        criterion: "manifest <= 4 MiB, head discovery <= 50 ms at 256 segments",
        manifest_bytes,
        segments: m.segments.len(),
        head_discovery: Latency::of(&times),
        pass: manifest_bytes <= MANIFEST_LIMIT,
    })
}

async fn g8(l: &Loaded, samples: usize) -> BenchResult<G8Report> {
    let mut r = Mix(l.datagen.config().seed ^ HYBRID_SALT);
    let mut ops = Vec::with_capacity(HYBRID_QUERIES);
    let mut vectors = false;
    for i in 0..HYBRID_QUERIES {
        let text = sentence(&mut r, QUERY_WORDS);
        let extra = match l.datagen.query_vector(usize_u64(i)) {
            Some(v) => {
                vectors = true;
                json!({"query": {"text": &text, "vectors": {"default": v}}})
            }
            None => json!({}),
        };
        ops.push(query(&text, extra)?);
    }
    let (warm_latency, outcomes) = warm(&l.db.engine, &l.db.reader, &ops, samples).await?;
    let (cold_latency, _) = cold(&l.db, &ops, samples.min(MAX_COLD)).await?;
    let nodes = l.datagen.stats().nodes.max(1);
    let stride = (nodes / LOOKUPS).max(1);
    let lookups = (0..LOOKUPS)
        .map(|i| lookup_op(&l.datagen.node_uri((i * stride) % nodes)))
        .collect::<BenchResult<Vec<_>>>()?;
    let (uri_lookup, _) = warm(&l.db.engine, &l.db.reader, &lookups, samples).await?;
    let items: Vec<f64> = outcomes.iter().map(|o| o.items as f64).collect();
    let attached: Vec<f64> = outcomes.iter().map(|o| o.attached as f64).collect();
    Ok(G8Report {
        criterion: "spec 00 §7 hybrid-with-closure and lookup targets on L100",
        queries: ops.len(),
        vectors,
        warm: warm_latency,
        cold: cold_latency,
        mean_items: mean(&items),
        mean_attached: mean(&attached),
        uri_lookup,
    })
}

fn chain_ops(texts: &[(String, i32)], cutoff: Option<i32>) -> BenchResult<Vec<ReadOp>> {
    texts
        .iter()
        .map(|(text, as_of)| {
            query(
                text,
                json!({
                    "as_of": iso(*as_of)?,
                    "assertion_cutoff": iso_opt(cutoff)?,
                    "filter": {"kinds": [CHAIN_KIND]},
                    "closure": null,
                    "retrieval": {"top_k": 10},
                    "explain": true
                }),
            )
        })
        .collect()
}

async fn g9(l: &Loaded, samples: usize) -> BenchResult<G9Report> {
    let mut r = Mix(l.datagen.config().seed ^ CHAIN_SALT);
    let d2000 = Day::from_ymd(2000, 1, 1)?.0;
    let years = usize::try_from(Day::from_ymd(2020, 1, 1)?.0 - d2000)?;
    let mut texts = Vec::with_capacity(CHAIN_QUERIES);
    for _ in 0..CHAIN_QUERIES {
        let text = sentence(&mut r, QUERY_WORDS);
        let as_of = d2000 + i32::try_from(r.below(years))?;
        texts.push((text, as_of));
    }
    let fast = l.datagen.last_assertion_day();
    let straddle = l.datagen.straddle_day();
    let (unbounded, open) = warm(
        &l.db.engine,
        &l.db.reader,
        &chain_ops(&texts, None)?,
        samples,
    )
    .await?;
    let (bounded_fast_path, _) = warm(
        &l.db.engine,
        &l.db.reader,
        &chain_ops(&texts, Some(fast))?,
        samples,
    )
    .await?;
    let (bounded_straddling, straddled) = warm(
        &l.db.engine,
        &l.db.reader,
        &chain_ops(&texts, Some(straddle))?,
        samples,
    )
    .await?;
    let items: Vec<f64> = open.iter().map(|o| o.items as f64).collect();
    let undated: Vec<f64> = straddled.iter().map(|o| o.undated_omitted as f64).collect();
    Ok(G9Report {
        criterion:
            "Stage 1 within 5% of the bitemporal baseline at p50/p95; bounded latency per path",
        baseline: "unbounded assertion_cutoff (the bitemporal-equivalent read)",
        fast_over_unbounded_p50: ratio(bounded_fast_path.p50_ms, unbounded.p50_ms),
        straddle_over_unbounded_p50: ratio(bounded_straddling.p50_ms, unbounded.p50_ms),
        unbounded,
        bounded_fast_path,
        bounded_straddling,
        fast_cutoff: iso(fast)?,
        straddle_cutoff: iso(straddle)?,
        mean_items_unbounded: mean(&items),
        mean_undated_omitted_straddling: mean(&undated),
    })
}

pub(crate) async fn run_gates(cfg: &GateConfig) -> BenchResult<GateReport> {
    let mut l = Box::pin(load(cfg)).await?;
    let want = |g: Gate| cfg.gates.contains(&g);
    let samples = cfg.samples.max(1);
    let mut gates = GateResults::default();
    if want(Gate::G7) {
        gates.g7 = Some(Box::pin(g7(&l.db, samples)).await?);
    }
    if want(Gate::G1) {
        gates.g1 = Some(Box::pin(g1(&l, samples)).await?);
    }
    if want(Gate::G6) {
        gates.g6 = Some(Box::pin(g6(&l, samples)).await?);
    }
    if want(Gate::G8) {
        gates.g8 = Some(Box::pin(g8(&l, samples)).await?);
    }
    if want(Gate::G9) {
        gates.g9 = Some(Box::pin(g9(&l, samples)).await?);
    }
    if want(Gate::G4) {
        gates.g4 = Some(Box::pin(g4(&mut l, samples)).await?);
    }
    if want(Gate::G5) {
        gates.g5 = Some(Box::pin(g5(&mut l)).await?);
    }
    if want(Gate::G2) {
        gates.g2 = Some(Box::pin(g2(cfg)).await?);
    }
    if want(Gate::G3) {
        gates.g3 = Some(Box::pin(g3(cfg)).await?);
    }
    if want(Gate::G10) || want(Gate::G11) || want(Gate::G12) {
        let rig = WalRig::attach(
            Arc::clone(&l.db.committer),
            Arc::clone(&l.db.engine),
            l.db.writer.clone(),
            l.db.reader.clone(),
        );
        if want(Gate::G10) {
            let seed = cfg.generator.seed;
            let mark = l.syncs.as_ref().map(|c| c.mark());
            let mut report = Box::pin(sor::g10(&rig, samples, seed)).await?.0;
            let writes = report.all.samples;
            report.syncs = l
                .syncs
                .as_ref()
                .zip(mark)
                .map(|(c, m)| c.since(m, writes, writes));
            gates.g10 = Some(report);
        }
        if want(Gate::G11) {
            let seed = cfg.generator.seed;
            let mark = l.syncs.as_ref().map(|c| c.mark());
            let run = sor::g11(&rig, cfg.g11_clients, cfg.g11_ops, seed);
            let mut report = Box::pin(run).await?.0;
            let (groups, writes) = (
                report.groups,
                report.valid_ops.saturating_sub(report.valid_errors),
            );
            report.syncs = l
                .syncs
                .as_ref()
                .zip(mark)
                .map(|(c, m)| c.since(m, groups, writes));
            gates.g11 = Some(report);
        }
        if want(Gate::G12) {
            gates.g12 = Some(Box::pin(sor::g12(&rig, cfg.g12)).await?.0);
        }
        rig.shutdown().await;
    }
    if want(Gate::G12Doc) {
        gates.g12_doc = Some(Box::pin(sor::g12_doc(&cfg.g12_doc)).await?.0);
    }
    if want(Gate::G13) {
        gates.g13 = Some(Box::pin(sor::g13(cfg.g13)).await?.0);
    }
    let (head, sha) = l.db.head().await?;
    let g = cfg.generator;
    Ok(GateReport {
        suite: "normadb-bench gates",
        version: env!("CARGO_PKG_VERSION"),
        environment: Environment {
            profile: g.profile,
            seed: g.seed,
            metadata_only: g.metadata_only,
            scale_divisor: g.scale_divisor,
            batch_versions: g.batch_versions,
            max_batches: g.max_batches,
            store_scheme: scheme_of(&cfg.store_url),
            segments: head.segments.len(),
            tx: head.tx,
            head_manifest_sha256: sha.to_hex(),
            build: if cfg!(debug_assertions) {
                "debug"
            } else {
                "release"
            },
            os: std::env::consts::OS,
            arch: std::env::consts::ARCH,
            logical_cpus: logical_cpus(),
        },
        plan: *l.datagen.plan(),
        dataset: l.datagen.stats().clone(),
        load: l.load,
        peak_rss_kib: peak_rss_kib(),
        gates,
    })
}

fn print_report(r: &GateReport) {
    let d = &r.dataset;
    println!(
        "dataset: {} batches, {} nodes, {} versions ({} amendments), {} passages, {} vectors, {} edges, {} segments",
        d.batches, d.nodes, d.versions, d.amendments, d.passages, d.vectors, d.edges, r.environment.segments
    );
    println!(
        "load: {:.0} passages/min, batch commit p50 {:.1} ms, p95 {:.1} ms",
        r.load.passages_per_min, r.load.batch_commit.p50_ms, r.load.batch_commit.p95_ms
    );
    let g = &r.gates;
    if let Some(x) = &g.g1 {
        println!(
            "G1 excerpt: warm p95 {:.3} ms, cold p95 {:.3} ms, cold {:.1} store requests downloading {:.0} bytes",
            x.warm.p95_ms, x.cold.p95_ms, x.cold_requests_mean, x.cold_downloaded_bytes_mean
        );
    }
    if let Some(x) = &g.g2 {
        println!(
            "G2 recall@10: exact {:.4}, IVF {:.4} (nprobe {}, {} lists, {:?}), pass {}",
            x.recall.exact_recall_at_10,
            x.recall.ivf_recall_at_10,
            x.recall.nprobe,
            x.recall.ivf_lists,
            x.recall.source,
            x.pass
        );
    }
    if let Some(x) = &g.g3 {
        println!(
            "G3 determinism: {} sidecars, {} results, threads {:?}, pass {}",
            x.sidecars, x.results, x.threads, x.pass
        );
    }
    if let Some(x) = &g.g4 {
        println!(
            "G4 state patches: {} rows, p50 rise {:.1}%, p95 rise {:.1}%",
            x.rows_changed, x.p50_rise_pct, x.p95_rise_pct
        );
    }
    if let Some(x) = &g.g5 {
        println!(
            "G5 committer: {}-row state commit p50 {:.1} ms, p95 {:.1} ms, {} curve points",
            x.state_rows, x.state_commit.p50_ms, x.state_commit.p95_ms, x.curve_points
        );
    }
    if let Some(x) = &g.g6 {
        println!(
            "G6 supernode: {} incoming edges, warm p95 {:.3} ms, cold p95 {:.3} ms, severities {:?}",
            x.incoming_edges, x.warm.p95_ms, x.cold.p95_ms, x.treatment_severities
        );
    }
    if let Some(x) = &g.g7 {
        println!(
            "G7 manifest: {} bytes, {} segments, head discovery p95 {:.3} ms",
            x.manifest_bytes, x.segments, x.head_discovery.p95_ms
        );
    }
    if let Some(x) = &g.g8 {
        println!(
            "G8 hybrid: warm p95 {:.3} ms, cold p95 {:.3} ms, lookup p95 {:.3} ms",
            x.warm.p95_ms, x.cold.p95_ms, x.uri_lookup.p95_ms
        );
    }
    if let Some(x) = &g.g9 {
        println!(
            "G9 supersession: unbounded p50 {:.3} ms, fast {:.3} ms, straddling {:.3} ms",
            x.unbounded.p50_ms, x.bounded_fast_path.p50_ms, x.bounded_straddling.p50_ms
        );
    }
    if let Some(x) = &g.g10 {
        println!(
            "G10 interactive WAL: p50 {:.3} ms, p95 {:.3} ms, {}/{} visible, max WAL {} entries, pass {}",
            x.all.p50_ms, x.all.p95_ms, x.visible, x.visibility_checks, x.max_wal_entries, x.pass
        );
    }
    if let Some(s) = g.g10.as_ref().and_then(|x| x.syncs) {
        print_syncs("G10", &s);
    }
    if let Some(x) = &g.g11 {
        println!(
            "G11 group commit: {} clients, {:.0} ops/s, p95 {:.3} ms, {} flushes, {} stale_base, max WAL {}/{}, pass {}",
            x.clients,
            x.ops_per_sec,
            x.latency.p95_ms,
            x.flushes,
            x.stale_base_errors,
            x.max_wal_entries,
            x.hard_max_entries,
            x.pass
        );
    }
    if let Some(x) = &g.g12 {
        println!(
            "G12 scoped sync: {} docs via {}, reconcile {:.3} ms ({:.0} items/s), {} unchanged, {} amended, {} voided, {} no-op commits, pass {}",
            x.docs,
            x.path,
            x.reconcile_ms,
            x.items_per_sec,
            x.counts.versions_unchanged,
            x.counts.versions_added,
            x.counts.versions_voided,
            x.noop_commits,
            x.pass
        );
    }
    if let Some(s) = g.g11.as_ref().and_then(|x| x.syncs) {
        print_syncs("G11", &s);
    }
    if let Some(x) = &g.g12_doc {
        println!(
            "G12-doc bulk sync: {} passages x {} dims ({} body bytes, {}), p50 {:.1} ms, max {:.3} s, no-op {:.1} ms, vector hit {}, pass {}",
            x.passages,
            x.dim,
            x.body_bytes,
            x.root_scheme,
            x.sync.p50_ms,
            x.max_wall_seconds,
            x.noop_ms,
            x.vector_query_hit,
            x.pass
        );
    }
    if let Some(x) = &g.g13 {
        println!(
            "G13 density: {} tenants, cold open p95 {:.3} ms, {} handles evicted, {} metric series, pass {}",
            x.tenants, x.cold_open.p95_ms, x.handles_evicted, x.metric_series_final, x.pass
        );
    }
    if let Some(kib) = r.peak_rss_kib {
        println!("peak RSS {kib} KiB");
    }
}

fn print_syncs(gate: &str, s: &SyncTally) {
    println!(
        "{gate} syncs: {} writes in {} groups, {} file syncs ({:.2}/group), {} directory syncs ({:.2}/group)",
        s.writes,
        s.groups,
        s.file_syncs,
        s.file_syncs_per_group,
        s.dir_syncs,
        s.dir_syncs_per_group
    );
}

fn write_json(path: &Path, report: &GateReport) -> BenchResult<()> {
    if let Some(dir) = path.parent() {
        if !dir.as_os_str().is_empty() {
            std::fs::create_dir_all(dir)?;
        }
    }
    std::fs::write(path, serde_json::to_vec_pretty(report)?)?;
    Ok(())
}

pub(crate) async fn run_cli(args: GatesArgs) -> BenchResult<()> {
    let (cfg, json_out) = args.into_config();
    println!(
        "normadb-bench gates {} (profile {:?}, seed {}, scale divisor {}, store {}{})",
        env!("CARGO_PKG_VERSION"),
        cfg.generator.profile,
        cfg.generator.seed,
        cfg.generator.scale_divisor,
        scheme_of(&cfg.store_url),
        if cfg.generator.metadata_only {
            ", metadata only"
        } else {
            ""
        }
    );
    let report = Box::pin(run_gates(&cfg)).await?;
    print_report(&report);
    if let Some(path) = json_out {
        write_json(&path, &report)?;
        println!("wrote {}", path.display());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::{
        fingerprint, parse_vm_hwm, peak_rss_kib, run_gates, scheme_of, BenchResult, Gate,
        GateConfig, GateReport,
    };
    use crate::generator::{GeneratorConfig, Profile};
    use crate::sor::{DensityConfig, DocSyncConfig, SyncConfig};

    const OVERRULE_SEVERITY: u8 = 255;

    fn config(generator: GeneratorConfig) -> GateConfig {
        GateConfig {
            store_url: "memory:///gate-test".to_owned(),
            generator,
            gates: Gate::ALL.into_iter().collect::<BTreeSet<_>>(),
            commit_curve: true,
            curve_points: 2,
            samples: 3,
            g2_vectors: Some(600),
            g2_queries: 10,
            g2_embeddings: None,
            g2_dim: 64,
            g11_clients: 4,
            g11_ops: 8,
            g12: SyncConfig { docs: 200, seed: 7 },
            g12_doc: DocSyncConfig {
                passages: 16,
                runs: 2,
                ..DocSyncConfig::quick(7)
            },
            g13: DensityConfig {
                tenants: 16,
                requests: 32,
                shared_versions: 8,
                seed: 7,
            },
        }
    }

    fn assert_every_gate(report: &GateReport) -> BenchResult<()> {
        let v = serde_json::to_value(report)?;
        for g in ["g1", "g2", "g3", "g4", "g5", "g6", "g7", "g8", "g9"] {
            assert!(v["gates"][g].is_object(), "gate {g} missing: {v}");
        }
        assert_eq!(v["environment"]["store_scheme"], "memory");
        assert!(v["peak_rss_kib"].is_u64() || v["peak_rss_kib"].is_null());
        assert!(v["dataset"]["versions"].as_u64().unwrap_or(0) > 0);
        let g = &report.gates;
        let g1 = g.g1.as_ref().ok_or("g1")?;
        assert!(g1.probes > 0 && g1.excerpt_bytes_mean > 0.0);
        assert_eq!(g1.unreadable_spans, 0);
        assert!(g.g3.as_ref().ok_or("g3")?.pass, "G3 determinism");
        assert!(g.g7.as_ref().ok_or("g7")?.pass);
        let g6 = g.g6.as_ref().ok_or("g6")?;
        assert!(g6.highest_first);
        assert_eq!(
            g6.treatment_severities.first().copied(),
            Some(OVERRULE_SEVERITY)
        );
        assert!(g.g5.as_ref().ok_or("g5")?.state_rows > 0);
        assert!(!report.load.curve.is_empty());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn tiny_legal_gate_smoke() -> BenchResult<()> {
        let report = Box::pin(run_gates(&config(GeneratorConfig::new(Profile::Tiny, 7)))).await?;
        assert_every_gate(&report)?;
        let g8 = report.gates.g8.as_ref().ok_or("g8")?;
        assert!(g8.vectors);
        assert!(report.dataset.vectors > 0);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn tiny_matter20_metadata_only_gate_smoke() -> BenchResult<()> {
        let generator = GeneratorConfig {
            metadata_only: true,
            scale_divisor: 10_000,
            ..GeneratorConfig::new(Profile::Matter20, 7)
        };
        let report = Box::pin(run_gates(&config(generator))).await?;
        assert_every_gate(&report)?;
        assert_eq!(report.dataset.vectors, 0);
        assert!(report.dataset.acl_sets > 2);
        assert!(!report.gates.g8.as_ref().ok_or("g8")?.vectors);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn same_seed_gives_same_manifest() -> BenchResult<()> {
        for generator in [
            GeneratorConfig {
                scale_divisor: 2,
                ..GeneratorConfig::new(Profile::Tiny, 11)
            },
            GeneratorConfig {
                metadata_only: true,
                ..GeneratorConfig::new(Profile::Tiny, 11)
            },
            GeneratorConfig {
                metadata_only: true,
                scale_divisor: 10_000,
                ..GeneratorConfig::new(Profile::Matter20, 11)
            },
        ] {
            let a = Box::pin(fingerprint(generator)).await?;
            let b = Box::pin(fingerprint(generator)).await?;
            assert!(!a.sidecars.is_empty());
            assert_eq!(a, b, "{generator:?}");
        }
        let other = Box::pin(fingerprint(GeneratorConfig {
            scale_divisor: 2,
            ..GeneratorConfig::new(Profile::Tiny, 12)
        }))
        .await?;
        let base = Box::pin(fingerprint(GeneratorConfig {
            scale_divisor: 2,
            ..GeneratorConfig::new(Profile::Tiny, 11)
        }))
        .await?;
        assert_ne!(other.head, base.head);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn tiny_system_of_record_gate_smoke() -> BenchResult<()> {
        let generator = GeneratorConfig {
            max_batches: Some(1),
            ..GeneratorConfig::new(Profile::Tiny, 7)
        };
        let cfg = GateConfig {
            gates: Gate::SYSTEM_OF_RECORD.into_iter().collect(),
            ..config(generator)
        };
        let report = Box::pin(run_gates(&cfg)).await?;
        let v = serde_json::to_value(&report)?;
        for g in ["g1", "g2", "g3", "g4", "g5", "g6", "g7", "g8", "g9"] {
            assert!(v["gates"][g].is_null(), "gate {g} ran: {v}");
        }
        let g10 = report.gates.g10.as_ref().ok_or("g10")?;
        assert!(g10.pass, "{g10:?}");
        assert_eq!(g10.cycles, cfg.samples);
        let g11 = report.gates.g11.as_ref().ok_or("g11")?;
        assert!(g11.pass, "{g11:?}");
        assert_eq!(g11.ops, cfg.g11_clients * cfg.g11_ops);
        let g12 = report.gates.g12.as_ref().ok_or("g12")?;
        assert!(g12.pass, "{g12:?}");
        assert_eq!(g12.docs, cfg.g12.docs);
        let doc = report.gates.g12_doc.as_ref().ok_or("g12_doc")?;
        assert!(doc.pass, "{doc:?}");
        assert_eq!((doc.passages, doc.sync.samples), (16, 2));
        assert!(doc.counts_ok && doc.vector_query_hit && !doc.noop_committed);
        let g13 = report.gates.g13.as_ref().ok_or("g13")?;
        assert!(g13.pass, "{g13:?}");
        assert_eq!(g13.tenants, cfg.g13.tenants);
        Ok(())
    }

    fn parse(extra: &[&str]) -> BenchResult<GateConfig> {
        let mut argv = vec!["normadb-bench", "gates"];
        argv.extend_from_slice(extra);
        match <crate::Cli as clap::Parser>::try_parse_from(argv)?.command {
            Some(crate::Command::Gates(args)) => Ok(args.into_config().0),
            None => Err("no gates subcommand".into()),
        }
    }

    #[test]
    fn all_adds_the_system_of_record_gates_sized_by_profile() -> BenchResult<()> {
        let default = parse(&[])?;
        assert_eq!(default.gates, Gate::ALL.into_iter().collect());
        let all = parse(&["--gates", "all"])?;
        assert_eq!(all.gates.len(), 14);
        assert!(!all.gates.contains(&Gate::All));
        assert!(Gate::SYSTEM_OF_RECORD.iter().all(|g| all.gates.contains(g)));
        assert_eq!((all.g13.tenants, all.g11_clients), (64, 8));
        assert_eq!(all.g12.docs, 200);
        assert_eq!((all.g12_doc.passages, all.g12_doc.root), (64, None));
        let full = parse(&[
            "--profile",
            "l1",
            "--gates",
            "g10,G11,g12,g12-doc,g13",
            "--g13-tenants",
            "500",
            "--g11-ops",
            "5",
            "--g12-doc-root",
            "s3://bucket/prefix",
        ])?;
        assert_eq!(full.gates, Gate::SYSTEM_OF_RECORD.into_iter().collect());
        assert_eq!(full.g13.tenants, 500);
        assert_eq!(full.g13.requests, 5_000);
        assert_eq!((full.g11_clients, full.g11_ops), (32, 5));
        assert_eq!(full.g12.docs, 10_000);
        assert_eq!(full.g12_doc.passages, 1_000);
        assert_eq!(full.g12_doc.root.as_deref(), Some("s3://bucket/prefix"));
        Ok(())
    }

    #[test]
    fn vm_hwm_parses_and_schemes_redact_credentials() {
        let status = "Name:\tnormadb\nVmPeak:\t  2048 kB\nVmHWM:\t  1234 kB\n";
        assert_eq!(parse_vm_hwm(status), Some(1234));
        assert_eq!(parse_vm_hwm("Name: x\n"), None);
        if cfg!(target_os = "linux") {
            assert!(peak_rss_kib().is_some());
        }
        assert_eq!(scheme_of("s3://key:secret@bucket/prefix"), "s3");
        assert_eq!(scheme_of("not a url"), "unknown");
    }
}
