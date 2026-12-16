use std::collections::{BTreeMap, BTreeSet};

use normadb_types::{Assertion, BatchId, Day, Lifecycle, Source, TargetType, Verdict};
use normadb_write::build::{
    BatchMetadata, InputAcl, InputEdge, InputEdgeState, InputNode, InputPassage, InputReview,
    InputSpan, InputState, InputVersion, ItemRef, StagedBatch, TargetRef,
};
use serde::Serialize;

use crate::{iso, text_with_parts, usize_u64, BenchResult, Mix};

pub(crate) const BLOCK: u64 = 10;
pub(crate) const DIM: usize = 1024;
pub(crate) const DEFAULT_BATCH_VERSIONS: u64 = 10_000;
pub(crate) const VECTOR_SPACE: &str = "default";
const BLOCK_SLOTS: usize = 10;
const MIN_BATCHES: u64 = 4;
const WORDS_PER_PASSAGE: usize = 24;
const UNDATED_EVERY: u64 = 7;
const UNDATED_PHASE: u64 = 3;
const NEGATIVE_EVERY: u64 = 10;
const AMEND_ATTEMPTS: usize = 8;
const PROBES_PER_BATCH: usize = 4;
const DRAFTS_PER_BATCH: usize = 2_000;
const TOPICS: u64 = 64;
const VECTOR_NOISE: f64 = 0.04;
const MAX_RETRO_DAYS: usize = 400;
const BASE_ASSERT_SPAN: u64 = 365;
const BASE_VALID_SPAN: u64 = 3_650;
const STRADDLE_OFFSET: i32 = 182;
const EXTRA_ACL_EVERY: u64 = 4;
const PER_MILLE: usize = 1_000;
const PRODUCER: &str = "normadb-bench-scale";
const PRODUCER_VERSION: &str = "1.0.0";
const SOURCE_HOST: &str = "https://bench.normadb.example";
const TIER: &str = "machine";
const VARIANT: &str = "en";
const LEGAL_SCOPES: [&str; 5] = ["us", "us/ny", "ca", "fr", "eu"];
const QUESTION_SEVERITIES: [u8; 3] = [120, 150, 180];
const DEFAULT_QUESTION_SEVERITY: u8 = 150;
const OVERRULE_SEVERITY: u8 = 255;
const BATCH_PREFIX: &str = "01JC";
const QUERY_TERMS: usize = 3;
const FALLBACK_SUPERNODE_QUERY: &str = "employer liable negligence";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Profile {
    #[value(name = "tiny")]
    Tiny,
    #[value(name = "l1")]
    L1,
    #[value(name = "l10")]
    L10,
    #[value(name = "l100")]
    L100,
    #[value(name = "matter20")]
    Matter20,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Shape {
    Legal,
    Matter,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct ProfileSpec {
    pub(crate) shape: Shape,
    pub(crate) nodes: u64,
    pub(crate) versions: u64,
    pub(crate) passages: u64,
    pub(crate) edges: u64,
    pub(crate) supernode_in_degree: u64,
    pub(crate) matter_scopes: u64,
    pub(crate) extra_acl_sets: u64,
    pub(crate) chain_per_mille: u64,
}

impl Profile {
    #[must_use]
    pub(crate) const fn spec(self) -> ProfileSpec {
        match self {
            Self::Tiny => ProfileSpec::legal(500, 1_500, 3_000, 5_000, 250),
            Self::L1 => ProfileSpec::legal(300_000, 1_000_000, 3_000_000, 10_000_000, 10_000),
            Self::L10 => {
                ProfileSpec::legal(3_000_000, 10_000_000, 30_000_000, 100_000_000, 100_000)
            }
            Self::L100 => ProfileSpec::legal(
                30_000_000,
                100_000_000,
                300_000_000,
                1_000_000_000,
                1_000_000,
            ),
            Self::Matter20 => ProfileSpec {
                shape: Shape::Matter,
                nodes: 5_000_000,
                versions: 20_000_000,
                passages: 20_000_000,
                edges: 50_000_000,
                supernode_in_degree: 100_000,
                matter_scopes: 200,
                extra_acl_sets: 10_000,
                chain_per_mille: 40,
            },
        }
    }
}

impl ProfileSpec {
    const fn legal(nodes: u64, versions: u64, passages: u64, edges: u64, supernode: u64) -> Self {
        Self {
            shape: Shape::Legal,
            nodes,
            versions,
            passages,
            edges,
            supernode_in_degree: supernode,
            matter_scopes: 0,
            extra_acl_sets: 0,
            chain_per_mille: 300,
        }
    }

    #[must_use]
    pub(crate) fn scaled(self, divisor: u64) -> Self {
        let d = divisor.max(1);
        let nodes = (self.nodes / d).max(BLOCK);
        let versions = (self.versions / d).max(nodes);
        Self {
            nodes,
            versions,
            passages: (self.passages / d).max(versions),
            edges: (self.edges / d).max(1),
            supernode_in_degree: (self.supernode_in_degree / d).max(1),
            ..self
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct GeneratorConfig {
    pub(crate) profile: Profile,
    pub(crate) seed: u64,
    pub(crate) metadata_only: bool,
    pub(crate) scale_divisor: u64,
    pub(crate) batch_versions: u64,
    pub(crate) max_batches: Option<u64>,
}

impl GeneratorConfig {
    #[must_use]
    pub(crate) const fn new(profile: Profile, seed: u64) -> Self {
        Self {
            profile,
            seed,
            metadata_only: false,
            scale_divisor: 1,
            batch_versions: DEFAULT_BATCH_VERSIONS,
            max_batches: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Plan {
    pub(crate) spec: ProfileSpec,
    pub(crate) batch_nodes: u64,
    pub(crate) full_batches: u64,
    pub(crate) batches: u64,
    pub(crate) passages_per_version: u64,
}

impl Plan {
    #[must_use]
    pub(crate) fn new(cfg: &GeneratorConfig) -> Self {
        let spec = cfg.profile.spec().scaled(cfg.scale_divisor);
        let by_versions =
            cfg.batch_versions.max(1).saturating_mul(spec.nodes) / spec.versions.max(1);
        let by_count = spec.nodes / MIN_BATCHES;
        let batch_nodes = round_block(by_versions.min(by_count));
        let full_batches = (spec.nodes / batch_nodes).max(1);
        let batches = cfg
            .max_batches
            .map_or(full_batches, |m| m.max(1).min(full_batches));
        Self {
            spec,
            batch_nodes,
            full_batches,
            batches,
            passages_per_version: (spec.passages / spec.versions.max(1)).max(1),
        }
    }

    fn extra_versions(&self) -> u64 {
        self.spec
            .versions
            .saturating_sub(self.batch_nodes.saturating_mul(self.full_batches))
    }

    fn amendments_in(&self, b: u64) -> u64 {
        match b.checked_sub(1) {
            Some(i) => share(
                self.extra_versions(),
                self.full_batches.saturating_sub(1),
                i,
            ),
            None => 0,
        }
    }

    fn edges_in(&self, b: u64) -> u64 {
        share(self.spec.edges, self.full_batches, b)
    }

    fn supernode_in(&self, b: u64) -> u64 {
        share(self.spec.supernode_in_degree, self.full_batches, b)
    }
}

fn round_block(n: u64) -> u64 {
    (n / BLOCK * BLOCK).max(BLOCK)
}

fn share(total: u64, parts: u64, i: u64) -> u64 {
    if parts == 0 {
        return 0;
    }
    total / parts + u64::from(i < total % parts)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Statute,
    Regulation,
    Guidance,
    Judgment,
    Holding,
    Term,
}

impl Kind {
    const fn name(self) -> &'static str {
        match self {
            Self::Statute => "statute_section",
            Self::Regulation => "regulation_section",
            Self::Guidance => "guidance",
            Self::Judgment => "judgment",
            Self::Holding => "holding",
            Self::Term => "defined_term",
        }
    }

    const fn verified(self) -> bool {
        matches!(self, Self::Guidance | Self::Judgment | Self::Holding)
    }

    const fn chain(self) -> bool {
        matches!(self, Self::Guidance | Self::Holding)
    }

    const fn draft(self) -> bool {
        matches!(self, Self::Statute | Self::Regulation)
    }

    const fn holding(self) -> bool {
        matches!(self, Self::Holding)
    }
}

const LEGAL_CYCLE: [Kind; BLOCK_SLOTS] = [
    Kind::Statute,
    Kind::Statute,
    Kind::Regulation,
    Kind::Guidance,
    Kind::Guidance,
    Kind::Guidance,
    Kind::Judgment,
    Kind::Judgment,
    Kind::Holding,
    Kind::Term,
];

const MATTER_CYCLE: [Kind; BLOCK_SLOTS] = [
    Kind::Judgment,
    Kind::Holding,
    Kind::Holding,
    Kind::Holding,
    Kind::Holding,
    Kind::Guidance,
    Kind::Guidance,
    Kind::Statute,
    Kind::Regulation,
    Kind::Term,
];

impl Shape {
    const fn cycle(self) -> [Kind; BLOCK_SLOTS] {
        match self {
            Self::Legal => LEGAL_CYCLE,
            Self::Matter => MATTER_CYCLE,
        }
    }

    const fn prefix(self) -> &'static str {
        match self {
            Self::Legal => "legal",
            Self::Matter => "matter",
        }
    }

    fn slots(self, keep: fn(Kind) -> bool) -> Vec<u64> {
        self.cycle()
            .iter()
            .enumerate()
            .filter(|(_, k)| keep(**k))
            .map(|(i, _)| usize_u64(i))
            .collect()
    }

    fn first_slot(self, kind: Kind) -> BenchResult<u64> {
        self.cycle()
            .iter()
            .position(|&k| k == kind)
            .map(usize_u64)
            .ok_or_else(|| format!("shape {self:?} has no {} slot", kind.name()).into())
    }
}

#[derive(Clone, Copy, Debug)]
struct Slots {
    statute: u64,
    regulation: u64,
    judgment: u64,
    term: u64,
}

#[derive(Clone, Copy, Debug)]
struct Days {
    d1990: i32,
    d1999: i32,
    d2000: i32,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct GenStats {
    pub(crate) batches: u64,
    pub(crate) nodes: u64,
    pub(crate) versions: u64,
    pub(crate) amendments: u64,
    pub(crate) chain_amendments: u64,
    pub(crate) verified_versions: u64,
    pub(crate) undated_versions: u64,
    pub(crate) evidence_versions: u64,
    pub(crate) passages: u64,
    pub(crate) vectors: u64,
    pub(crate) edges: u64,
    pub(crate) supernode_edges: u64,
    pub(crate) negative_edges: u64,
    pub(crate) acl_sets: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Probe {
    pub(crate) version_ref: String,
    pub(crate) byte_start: u32,
    pub(crate) byte_len: u32,
}

#[derive(Debug)]
pub(crate) struct GeneratedBatch {
    pub(crate) staged: StagedBatch,
    pub(crate) probes: Vec<Probe>,
    pub(crate) draft_refs: Vec<String>,
}

#[derive(Debug)]
struct Assembly {
    staged: StagedBatch,
    first: u64,
    ranges: Vec<(u32, u32)>,
    probes: Vec<Probe>,
    draft_refs: Vec<String>,
}

impl Assembly {
    fn span(&self, n: u64) -> BenchResult<InputSpan> {
        let idx = usize::try_from(n.checked_sub(self.first).ok_or("span before batch")?)?;
        let (byte_start, byte_len) = self
            .ranges
            .get(idx)
            .copied()
            .ok_or_else(|| format!("node {n} has no version in this batch"))?;
        Ok(InputSpan {
            version: ItemRef::Ref(original_ref(n)),
            byte_start,
            byte_len,
        })
    }
}

#[derive(Debug)]
struct NewVersion {
    r: String,
    uri: String,
    kind: Kind,
    node: u64,
    from: i32,
    asserted: Option<i32>,
    evidence: Vec<InputSpan>,
    title: Option<String>,
}

#[derive(Debug)]
struct NewEdge {
    kind: &'static str,
    src: u64,
    dst: u64,
    severity: u8,
    evidence: Option<InputSpan>,
    target_span: Option<InputSpan>,
    asserted: Option<i32>,
}

#[derive(Debug)]
pub(crate) struct Generator {
    cfg: GeneratorConfig,
    plan: Plan,
    rng: Mix,
    next: u64,
    passage_counter: u64,
    version_counter: u64,
    days: Days,
    slots: Slots,
    holding_slots: Vec<u64>,
    chain_slots: Vec<u64>,
    draft_slots: Vec<u64>,
    edge_from: String,
    edge_source: Source,
    stats: GenStats,
    matters_used: BTreeSet<u64>,
    extra_sets_used: BTreeSet<u64>,
    supernode_terms: Option<String>,
}

fn original_ref(n: u64) -> String {
    format!("o{n}")
}

fn amendment_ref(n: u64) -> String {
    format!("a{n}")
}

const fn is_undated(n: u64) -> bool {
    n % UNDATED_EVERY == UNDATED_PHASE
}

fn day_offset(x: u64) -> BenchResult<i32> {
    Ok(i32::try_from(x)?)
}

fn assertion(day: Option<i32>) -> Assertion {
    day.map_or(Assertion::UNKNOWN, |d| Assertion::known(Day(d)))
}

#[must_use]
pub(crate) fn matter_label(m: u64) -> String {
    format!("matter:m{m:04}")
}

#[must_use]
pub(crate) fn signed_unit(r: &mut Mix) -> f64 {
    let x = (r.next() >> 11) as f64 / (1u64 << 53) as f64;
    2.0 * x - 1.0
}

#[must_use]
pub(crate) fn normal(r: &mut Mix) -> f64 {
    (0..12).map(|_| (signed_unit(r) + 1.0) / 2.0).sum::<f64>() - 6.0
}

#[must_use]
pub(crate) fn normalize(v: &[f64]) -> Vec<f32> {
    let n = v.iter().map(|c| c * c).sum::<f64>().sqrt();
    if n <= f64::MIN_POSITIVE {
        return vec![0.0; v.len()];
    }
    v.iter()
        .map(|c| {
            #[expect(
                clippy::cast_possible_truncation,
                reason = "a unit-vector component is in [-1, 1]; f64 -> f32 rounding is intended"
            )]
            let f = (c / n) as f32;
            f
        })
        .collect()
}

#[must_use]
pub(crate) fn seeded_unit_vector(seed: u64, topic: u64, dim: usize) -> Vec<f32> {
    let mut r = Mix(seed);
    let mut v: Vec<f64> = (0..dim)
        .map(|_| signed_unit(&mut r) * VECTOR_NOISE)
        .collect();
    let d = usize_u64(dim).max(1);
    let axes = [
        (topic % d, 1.0),
        (topic.wrapping_mul(7).wrapping_add(3) % d, 0.5),
    ];
    for (axis, weight) in axes {
        if let Some(c) = usize::try_from(axis).ok().and_then(|i| v.get_mut(i)) {
            *c += weight;
        }
    }
    normalize(&v)
}

fn batch_id(b: u64) -> BenchResult<BatchId> {
    Ok(BatchId::parse(&format!("{BATCH_PREFIX}{b:022}"))?)
}

impl Generator {
    pub(crate) fn new(cfg: GeneratorConfig) -> BenchResult<Self> {
        let plan = Plan::new(&cfg);
        let shape = plan.spec.shape;
        let days = Days {
            d1990: Day::from_ymd(1990, 1, 1)?.0,
            d1999: Day::from_ymd(1999, 1, 1)?.0,
            d2000: Day::from_ymd(2000, 1, 1)?.0,
        };
        let slots = Slots {
            statute: shape.first_slot(Kind::Statute)?,
            regulation: shape.first_slot(Kind::Regulation)?,
            judgment: shape.first_slot(Kind::Judgment)?,
            term: shape.first_slot(Kind::Term)?,
        };
        Ok(Self {
            cfg,
            plan,
            rng: Mix(cfg.seed ^ 0x5CA1_E000_D47A_5E70),
            next: 0,
            passage_counter: 0,
            version_counter: 0,
            days,
            slots,
            holding_slots: shape.slots(Kind::holding),
            chain_slots: shape.slots(Kind::chain),
            draft_slots: shape.slots(Kind::draft),
            edge_from: iso(days.d1990)?,
            edge_source: Source {
                uri: format!("{SOURCE_HOST}/edges"),
                locator: None,
                retrieved_at: None,
                sha256: None,
                producer: PRODUCER.to_owned(),
                producer_version: Some(PRODUCER_VERSION.to_owned()),
            },
            stats: GenStats::default(),
            matters_used: BTreeSet::new(),
            extra_sets_used: BTreeSet::new(),
            supernode_terms: None,
        })
    }

    #[must_use]
    pub(crate) const fn plan(&self) -> &Plan {
        &self.plan
    }

    #[must_use]
    pub(crate) const fn stats(&self) -> &GenStats {
        &self.stats
    }

    #[must_use]
    pub(crate) const fn config(&self) -> &GeneratorConfig {
        &self.cfg
    }

    #[must_use]
    pub(crate) fn node_uri(&self, n: u64) -> String {
        format!(
            "/{}/{}/{n}",
            self.plan.spec.shape.prefix(),
            self.kind_of(n).name()
        )
    }

    #[must_use]
    pub(crate) fn supernode_uri(&self) -> String {
        self.node_uri(self.slots.judgment)
    }

    #[must_use]
    pub(crate) fn supernode_query(&self) -> String {
        self.supernode_terms
            .clone()
            .unwrap_or_else(|| FALLBACK_SUPERNODE_QUERY.to_owned())
    }

    #[must_use]
    pub(crate) fn reader_labels(&self) -> Vec<String> {
        match self.plan.spec.shape {
            Shape::Legal => Vec::new(),
            Shape::Matter => (0..self.plan.spec.matter_scopes)
                .map(matter_label)
                .collect(),
        }
    }

    #[must_use]
    pub(crate) fn last_assertion_day(&self) -> i32 {
        let base_hi = self.days.d1999 + day_offset(BASE_ASSERT_SPAN - 1).unwrap_or(0);
        let amend_hi =
            self.days.d2000 + i32::try_from(self.plan.batches.saturating_sub(1)).unwrap_or(0);
        base_hi.max(amend_hi)
    }

    #[must_use]
    pub(crate) const fn straddle_day(&self) -> i32 {
        self.days.d1999 + STRADDLE_OFFSET
    }

    #[must_use]
    pub(crate) fn query_vector(&self, i: u64) -> Option<Vec<f32>> {
        if self.cfg.metadata_only {
            return None;
        }
        let seed = Mix(self.cfg.seed ^ 0x0E4B_ED00_0000_0001 ^ i).next();
        Some(seeded_unit_vector(seed, i % TOPICS, DIM))
    }

    fn kind_of(&self, n: u64) -> Kind {
        let cycle = self.plan.spec.shape.cycle();
        usize::try_from(n % BLOCK)
            .ok()
            .and_then(|i| cycle.get(i).copied())
            .unwrap_or(Kind::Statute)
    }

    fn scope_of(&mut self, block: u64) -> String {
        match self.plan.spec.shape {
            Shape::Legal => {
                let i = usize::try_from(block % usize_u64(LEGAL_SCOPES.len())).unwrap_or(0);
                LEGAL_SCOPES.get(i).copied().unwrap_or("us").to_owned()
            }
            Shape::Matter => {
                let m = block % self.plan.spec.matter_scopes.max(1);
                self.matters_used.insert(m);
                format!("firm/m{m:04}")
            }
        }
    }

    fn acl_for(&mut self, node: u64) -> InputAcl {
        let spec = self.plan.spec;
        if spec.shape == Shape::Legal {
            return InputAcl::default();
        }
        let matters = spec.matter_scopes.max(1);
        let primary = (node / BLOCK) % matters;
        self.version_counter += 1;
        if spec.extra_acl_sets > 0 && self.version_counter.is_multiple_of(EXTRA_ACL_EVERY) {
            let j = (self.version_counter / EXTRA_ACL_EVERY) % spec.extra_acl_sets;
            self.extra_sets_used.insert(j);
            InputAcl {
                allow: vec![matter_label(j % matters), format!("group:g{j:05}")],
                deny: Vec::new(),
            }
        } else {
            self.matters_used.insert(primary);
            InputAcl {
                allow: vec![matter_label(primary)],
                deny: Vec::new(),
            }
        }
    }

    fn node_attrs(kind: Kind, n: u64, from: i32) -> BenchResult<BTreeMap<String, String>> {
        let mut attrs = BTreeMap::new();
        match kind {
            Kind::Statute => {
                attrs.insert("issuer".to_owned(), "congress".to_owned());
                attrs.insert("instrument".to_owned(), format!("code-{}", n % 997));
            }
            Kind::Regulation => {
                attrs.insert("issuer".to_owned(), "agency".to_owned());
                attrs.insert("instrument".to_owned(), format!("cfr-{}", n % 997));
            }
            Kind::Guidance => {
                attrs.insert("issuer".to_owned(), "agency".to_owned());
            }
            Kind::Judgment => {
                attrs.insert("decision_date".to_owned(), iso(from)?);
                attrs.insert("court".to_owned(), format!("court-{}", n % 101));
            }
            Kind::Holding | Kind::Term => {}
        }
        Ok(attrs)
    }

    fn title_of(kind: Kind, n: u64) -> Option<String> {
        match kind {
            Kind::Statute => Some(format!("Section {n}")),
            Kind::Regulation => Some(format!("Regulation {n}")),
            Kind::Guidance | Kind::Judgment | Kind::Holding | Kind::Term => None,
        }
    }

    fn source_for(n: u64) -> Source {
        Source {
            uri: format!("{SOURCE_HOST}/doc/{n}"),
            locator: None,
            retrieved_at: None,
            sha256: None,
            producer: PRODUCER.to_owned(),
            producer_version: Some(PRODUCER_VERSION.to_owned()),
        }
    }

    fn passage_vectors(&mut self, node: u64) -> BTreeMap<String, Vec<f32>> {
        let mut vectors = BTreeMap::new();
        if self.cfg.metadata_only {
            return vectors;
        }
        self.passage_counter += 1;
        let seed =
            Mix(self.cfg.seed ^ self.passage_counter.wrapping_mul(0x9E37_79B9_7F4A_7C15)).next();
        vectors.insert(
            VECTOR_SPACE.to_owned(),
            seeded_unit_vector(seed, node % TOPICS, DIM),
        );
        self.stats.vectors += 1;
        vectors
    }

    fn push_version(&mut self, a: &mut Assembly, v: NewVersion) -> BenchResult<Vec<(u32, u32)>> {
        let parts = usize::try_from(self.plan.passages_per_version)?;
        let (text, ranges) = text_with_parts(&mut self.rng, parts, WORDS_PER_PASSAGE);
        let mut out = Vec::with_capacity(ranges.len());
        for (seq, &(start, len)) in ranges.iter().enumerate() {
            let byte_start = u32::try_from(start)?;
            let byte_len = u32::try_from(len)?;
            let vectors = self.passage_vectors(v.node);
            a.staged.passages.push(InputPassage {
                version: ItemRef::Ref(v.r.clone()),
                seq: u32::try_from(seq)?,
                byte_start,
                byte_len,
                vectors,
            });
            out.push((byte_start, byte_len));
        }
        let lifecycle = if v.kind.verified() {
            a.staged.reviews.push(InputReview {
                target: TargetRef {
                    target_type: TargetType::Version,
                    item: ItemRef::Ref(v.r.clone()),
                },
                verdict: Verdict::Approve,
                tier: Some(TIER.to_owned()),
                note: None,
            });
            self.stats.verified_versions += 1;
            Lifecycle::Verified
        } else {
            Lifecycle::Proposed
        };
        if v.asserted.is_none() {
            self.stats.undated_versions += 1;
        }
        if !v.evidence.is_empty() {
            self.stats.evidence_versions += 1;
        }
        let acl = self.acl_for(v.node);
        a.staged.versions.push(InputVersion {
            ref_: Some(v.r),
            node: v.uri,
            variant: VARIANT.to_owned(),
            title: v.title,
            text,
            void: false,
            attrs: BTreeMap::new(),
            evidence: v.evidence,
            source: Self::source_for(v.node),
            state: InputState {
                valid_from: Some(iso(v.from)?),
                valid_to: None,
                asserted_at: assertion(v.asserted),
                lifecycle,
                tier: TIER.to_owned(),
                flags: Vec::new(),
                acl,
            },
        });
        self.stats.versions += 1;
        self.stats.passages += usize_u64(out.len());
        Ok(out)
    }

    fn push_edge(&mut self, a: &mut Assembly, e: NewEdge) {
        if e.asserted.is_some() {
            self.stats.negative_edges += 1;
        }
        let (ref_, lifecycle) = if e.kind == "decided_in" {
            let edge_ref = format!("e{}", self.stats.edges);
            a.staged.reviews.push(InputReview {
                target: TargetRef {
                    target_type: TargetType::Edge,
                    item: ItemRef::Ref(edge_ref.clone()),
                },
                verdict: Verdict::Approve,
                tier: Some(TIER.to_owned()),
                note: None,
            });
            (Some(edge_ref), Lifecycle::Verified)
        } else {
            (None, Lifecycle::Proposed)
        };
        a.staged.edges.push(InputEdge {
            ref_,
            kind: e.kind.to_owned(),
            src: self.node_uri(e.src),
            dst: Some(self.node_uri(e.dst)),
            dst_mention: None,
            severity: e.severity,
            evidence: e.evidence,
            target_span: e.target_span,
            attrs: BTreeMap::new(),
            source: self.edge_source.clone(),
            state: InputEdgeState {
                valid_from: Some(self.edge_from.clone()),
                valid_to: None,
                asserted_at: assertion(e.asserted),
                end_asserted_at: Assertion::UNKNOWN,
                lifecycle,
                tier: TIER.to_owned(),
                flags: Vec::new(),
                acl: InputAcl::default(),
            },
        });
        self.stats.edges += 1;
    }

    fn original(&mut self, a: &mut Assembly, n: u64) -> BenchResult<()> {
        let kind = self.kind_of(n);
        let uri = self.node_uri(n);
        let scope = self.scope_of(n / BLOCK);
        let from = self.days.d1990 + day_offset(n % BASE_VALID_SPAN)?;
        let asserted = if is_undated(n) {
            None
        } else {
            Some(self.days.d1999 + day_offset(n % BASE_ASSERT_SPAN)?)
        };
        a.staged.nodes.push(InputNode {
            uri: uri.clone(),
            kind: kind.name().to_owned(),
            scope,
            attrs: Self::node_attrs(kind, n, from)?,
            aliases: Vec::new(),
        });
        self.stats.nodes += 1;
        let evidence = if kind == Kind::Holding {
            vec![a.span(n / BLOCK * BLOCK + self.slots.judgment)?]
        } else {
            Vec::new()
        };
        let r = original_ref(n);
        let ranges = self.push_version(
            a,
            NewVersion {
                r: r.clone(),
                uri,
                kind,
                node: n,
                from,
                asserted,
                evidence,
                title: Self::title_of(kind, n),
            },
        )?;
        let first = ranges
            .first()
            .copied()
            .ok_or("a version without passages")?;
        a.ranges.push(first);
        if n == self.slots.judgment {
            self.supernode_terms = a.staged.versions.last().map(|v| {
                v.text
                    .split_whitespace()
                    .take(QUERY_TERMS)
                    .collect::<Vec<_>>()
                    .join(" ")
            });
        }
        if kind == Kind::Statute && a.probes.len() < PROBES_PER_BATCH {
            if let Some(&(byte_start, byte_len)) = ranges.get(ranges.len() / 2) {
                a.probes.push(Probe {
                    version_ref: r.clone(),
                    byte_start,
                    byte_len,
                });
            }
        }
        if kind.draft() && a.draft_refs.len() < DRAFTS_PER_BATCH {
            a.draft_refs.push(r);
        }
        Ok(())
    }

    fn closure_edges(&mut self, a: &mut Assembly, block: u64) -> BenchResult<()> {
        let base = block * BLOCK;
        let statute = base + self.slots.statute;
        let regulation = base + self.slots.regulation;
        let term = base + self.slots.term;
        let judgment = base + self.slots.judgment;
        let statute_span = a.span(statute)?;
        self.push_edge(
            a,
            NewEdge {
                kind: "defined_by",
                src: term,
                dst: statute,
                severity: 0,
                evidence: Some(statute_span.clone()),
                target_span: Some(statute_span),
                asserted: None,
            },
        );
        self.push_edge(
            a,
            NewEdge {
                kind: "uses_term",
                src: statute,
                dst: term,
                severity: 0,
                evidence: None,
                target_span: None,
                asserted: None,
            },
        );
        let regulation_span = a.span(regulation)?;
        self.push_edge(
            a,
            NewEdge {
                kind: "exception_to",
                src: regulation,
                dst: statute,
                severity: 0,
                evidence: Some(regulation_span),
                target_span: None,
                asserted: None,
            },
        );
        let holdings = self.holding_slots.clone();
        for slot in holdings {
            let holding = base + slot;
            let span = a.span(holding)?;
            self.push_edge(
                a,
                NewEdge {
                    kind: "decided_in",
                    src: holding,
                    dst: judgment,
                    severity: 0,
                    evidence: Some(span),
                    target_span: None,
                    asserted: None,
                },
            );
        }
        Ok(())
    }

    fn pick_amendment_key(
        &mut self,
        prior_blocks: u64,
        chain: bool,
        picked: &mut BTreeSet<u64>,
    ) -> Option<u64> {
        let slots = if chain {
            &self.chain_slots
        } else {
            &self.draft_slots
        };
        if slots.is_empty() {
            return None;
        }
        let blocks = usize::try_from(prior_blocks).unwrap_or(usize::MAX);
        for _ in 0..AMEND_ATTEMPTS {
            let block = usize_u64(self.rng.below(blocks));
            let slot = slots.get(self.rng.below(slots.len())).copied()?;
            let n = block * BLOCK + slot;
            if !is_undated(n) && picked.insert(n) {
                return Some(n);
            }
        }
        None
    }

    fn amendments(&mut self, a: &mut Assembly, b: u64) -> BenchResult<()> {
        let prior_blocks = a.first / BLOCK;
        if prior_blocks == 0 {
            return Ok(());
        }
        let count = self.plan.amendments_in(b);
        let asserted = self.days.d2000 + i32::try_from(b)?;
        let evidence_node = a.first + self.slots.judgment;
        let chain_per_mille = self.plan.spec.chain_per_mille;
        let mut picked = BTreeSet::new();
        for _ in 0..count {
            let chain = usize_u64(self.rng.below(PER_MILLE)) < chain_per_mille;
            let Some(n) = self.pick_amendment_key(prior_blocks, chain, &mut picked) else {
                continue;
            };
            let kind = self.kind_of(n);
            let evidence = if kind == Kind::Holding {
                vec![a.span(evidence_node)?]
            } else {
                Vec::new()
            };
            let from = asserted - i32::try_from(self.rng.below(MAX_RETRO_DAYS))?;
            self.push_version(
                a,
                NewVersion {
                    r: amendment_ref(n),
                    uri: self.node_uri(n),
                    kind,
                    node: n,
                    from,
                    asserted: Some(asserted),
                    evidence,
                    title: None,
                },
            )?;
            self.stats.amendments += 1;
            if kind.chain() {
                self.stats.chain_amendments += 1;
            }
        }
        Ok(())
    }

    fn random_source(&mut self, first: u64, end: u64) -> u64 {
        let width = usize::try_from(end.saturating_sub(first)).unwrap_or(usize::MAX);
        let n = first + usize_u64(self.rng.below(width));
        if self.kind_of(n) == Kind::Term {
            n.saturating_sub(1)
        } else {
            n
        }
    }

    fn random_judgment(&mut self, first: u64, end: u64) -> u64 {
        let blocks = usize::try_from(end.saturating_sub(first) / BLOCK).unwrap_or(usize::MAX);
        first + usize_u64(self.rng.below(blocks)) * BLOCK + self.slots.judgment
    }

    fn power_law_target(&mut self, limit: u64) -> u64 {
        let x = u128::from(self.rng.next() >> 32);
        let scaled = u128::from(limit)
            .checked_mul(x * x * x)
            .map_or(0, |v| v >> 96);
        let n = u64::try_from(scaled)
            .unwrap_or(0)
            .min(limit.saturating_sub(1));
        if self.kind_of(n) == Kind::Term {
            n.saturating_sub(1)
        } else {
            n
        }
    }

    fn cites(&mut self, a: &mut Assembly, b: u64, end: u64) -> BenchResult<()> {
        let first = a.first;
        let budget = self
            .plan
            .edges_in(b)
            .saturating_sub(usize_u64(a.staged.edges.len()));
        let supernode_quota = self.plan.supernode_in(b).min(budget);
        let supernode = self.slots.judgment;
        let overrule_batch = b == self.plan.full_batches / 2;
        let asserted = self.days.d2000 + i32::try_from(b)?;
        for i in 0..supernode_quota {
            if i % NEGATIVE_EVERY == 0 {
                let src = self.random_judgment(first, end);
                if src == supernode {
                    continue;
                }
                let (kind, severity) = if overrule_batch && i == 0 {
                    ("overrules", OVERRULE_SEVERITY)
                } else {
                    let pick = self.rng.below(QUESTION_SEVERITIES.len());
                    (
                        "questions",
                        QUESTION_SEVERITIES
                            .get(pick)
                            .copied()
                            .unwrap_or(DEFAULT_QUESTION_SEVERITY),
                    )
                };
                let evidence = Some(a.span(src)?);
                self.push_edge(
                    a,
                    NewEdge {
                        kind,
                        src,
                        dst: supernode,
                        severity,
                        evidence,
                        target_span: None,
                        asserted: Some(asserted),
                    },
                );
            } else {
                let src = self.random_source(first, end);
                if src == supernode {
                    continue;
                }
                self.push_edge(a, cite(src, supernode));
            }
            self.stats.supernode_edges += 1;
        }
        for _ in supernode_quota..budget {
            let src = self.random_source(first, end);
            let dst = self.power_law_target(end);
            if src != dst {
                self.push_edge(a, cite(src, dst));
            }
        }
        Ok(())
    }

    pub(crate) fn next_batch(&mut self) -> BenchResult<Option<GeneratedBatch>> {
        let b = self.next;
        if b >= self.plan.batches {
            return Ok(None);
        }
        self.next += 1;
        let first = b * self.plan.batch_nodes;
        let end = first + self.plan.batch_nodes;
        let mut a = Assembly {
            staged: StagedBatch::new(BatchMetadata::new(batch_id(b)?, PRODUCER)),
            first,
            ranges: Vec::with_capacity(usize::try_from(self.plan.batch_nodes)?),
            probes: Vec::with_capacity(PROBES_PER_BATCH),
            draft_refs: Vec::new(),
        };
        for n in first..end {
            self.original(&mut a, n)?;
        }
        for block in first / BLOCK..end / BLOCK {
            self.closure_edges(&mut a, block)?;
        }
        self.amendments(&mut a, b)?;
        self.cites(&mut a, b, end)?;
        self.stats.batches += 1;
        self.stats.acl_sets = match self.plan.spec.shape {
            Shape::Legal => 1,
            Shape::Matter => usize_u64(self.matters_used.len() + self.extra_sets_used.len()),
        };
        Ok(Some(GeneratedBatch {
            staged: a.staged,
            probes: a.probes,
            draft_refs: a.draft_refs,
        }))
    }
}

const fn cite(src: u64, dst: u64) -> NewEdge {
    NewEdge {
        kind: "cites",
        src,
        dst,
        severity: 0,
        evidence: None,
        target_span: None,
        asserted: None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use normadb_arith::vector::validate_vector;
    use normadb_types::Lifecycle;

    use super::{
        is_undated, seeded_unit_vector, share, BenchResult, Generator, GeneratorConfig, Plan,
        Profile, Shape, BLOCK, DIM,
    };

    fn all_batches(cfg: GeneratorConfig) -> BenchResult<(Generator, Vec<super::GeneratedBatch>)> {
        let mut g = Generator::new(cfg)?;
        let mut out = Vec::new();
        while let Some(b) = g.next_batch()? {
            out.push(b);
        }
        Ok((g, out))
    }

    #[test]
    fn profiles_scale_to_whole_blocks() {
        for p in [
            Profile::Tiny,
            Profile::L1,
            Profile::L10,
            Profile::L100,
            Profile::Matter20,
        ] {
            let plan = Plan::new(&GeneratorConfig::new(p, 1));
            assert_eq!(plan.batch_nodes % BLOCK, 0);
            assert!(plan.batches >= 1);
            assert!(plan.batch_nodes * plan.full_batches <= plan.spec.nodes);
        }
        let l100 = Profile::L100.spec();
        assert_eq!(l100.scaled(100), Profile::L1.spec());
        assert_eq!(l100.scaled(10), Profile::L10.spec());
        assert_eq!(Profile::Matter20.spec().shape, Shape::Matter);
        let capped = Plan::new(&GeneratorConfig {
            max_batches: Some(2),
            ..GeneratorConfig::new(Profile::L1, 1)
        });
        assert_eq!(capped.batches, 2);
    }

    #[test]
    fn shares_sum_to_total() {
        let total: u64 = (0..7).map(|i| share(100, 7, i)).sum();
        assert_eq!(total, 100);
        assert_eq!(share(5, 0, 0), 0);
    }

    #[test]
    fn seeded_vectors_are_unit_and_reproducible() {
        let a = seeded_unit_vector(9, 3, DIM);
        assert_eq!(a, seeded_unit_vector(9, 3, DIM));
        assert_ne!(a, seeded_unit_vector(10, 3, DIM));
        assert!(validate_vector(&a, DIM, true).is_ok());
    }

    #[test]
    fn tiny_batches_are_reproducible_and_well_formed() -> BenchResult<()> {
        let cfg = GeneratorConfig::new(Profile::Tiny, 5);
        let (g1, one) = all_batches(cfg)?;
        let (g2, two) = all_batches(cfg)?;
        assert_eq!(one.len(), two.len());
        for (x, y) in one.iter().zip(&two) {
            assert_eq!(x.staged, y.staged);
        }
        assert_eq!(g1.stats(), g2.stats());
        let s = g1.stats();
        assert!(s.amendments > 0);
        assert!(s.chain_amendments > 0);
        assert!(s.negative_edges > 0);
        assert!(s.supernode_edges > 0);
        assert_eq!(s.vectors, s.passages);
        let supernode = g1.supernode_uri();
        let mut overrules = 0;
        for b in &one {
            let mut keys = BTreeSet::new();
            for v in &b.staged.versions {
                if v.ref_.as_deref().is_some_and(|r| r.starts_with('a')) {
                    assert!(
                        keys.insert(v.node.clone()),
                        "one amendment per key per batch"
                    );
                    assert!(v.state.asserted_at.is_known());
                }
                if v.state.lifecycle == Lifecycle::Verified {
                    assert!(b.staged.reviews.iter().any(|r| r.target.item
                        == normadb_write::build::ItemRef::Ref(v.ref_.clone().unwrap_or_default())));
                }
                if v.node.contains("/holding/") {
                    assert!(!v.evidence.is_empty(), "K12");
                }
            }
            overrules += b
                .staged
                .edges
                .iter()
                .filter(|e| e.kind == "overrules" && e.dst.as_deref() == Some(supernode.as_str()))
                .count();
        }
        assert_eq!(overrules, 1);
        Ok(())
    }

    #[test]
    fn matter_profile_uses_acl_sets_and_metadata_only_skips_vectors() -> BenchResult<()> {
        let cfg = GeneratorConfig {
            metadata_only: true,
            scale_divisor: 10_000,
            ..GeneratorConfig::new(Profile::Matter20, 3)
        };
        let (g, batches) = all_batches(cfg)?;
        let s = g.stats();
        assert_eq!(s.vectors, 0);
        assert!(s.acl_sets > 2);
        assert!(s.evidence_versions > 0);
        assert!(!g.reader_labels().is_empty());
        assert!(g.query_vector(1).is_none());
        for b in &batches {
            assert!(b.staged.passages.iter().all(|p| p.vectors.is_empty()));
            assert!(b.staged.versions.iter().all(|v| v
                .state
                .acl
                .allow
                .iter()
                .all(|l| l.contains(':'))));
        }
        Ok(())
    }

    #[test]
    fn undated_keys_follow_a_fixed_phase() {
        let undated = (0..70).filter(|&n| is_undated(n)).count();
        assert_eq!(undated, 10);
    }
}
