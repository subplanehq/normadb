//! Deterministic golden databases for the two reference packs (spec 09 §9
//! part 1).
//!
//! Every input that could vary between runs is pinned:
//!
//! * the `db_id` is a fixed UUID v4 per pack ([`LEGAL_DB_ID`],
//!   [`CLINICAL_DB_ID`]);
//! * every batch has a fixed ULID ([`batch_id`]);
//! * the creation manifest is stamped [`GOLDEN_COMMITTED_AT`]
//!   (2100-01-01T00:00:00Z). The committer stamps each later manifest with
//!   `max(now, predecessor)`, so every commit of a golden database carries
//!   exactly that instant;
//! * vectors come from a fixed integer generator ([`golden_vector`]);
//! * the query engine's default day is [`GOLDEN_TODAY`].
//!
//! The canonical rows, sidecars, state patches, manifests and therefore
//! every `EvidencePack` of a golden database are then pure functions of
//! the code in this module.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::{Arc, OnceLock};

use normadb_pack::DomainPack;
use normadb_query::QueryEngine;
use normadb_store::{
    CommitSummary, DatabaseStore, Head, Manifest, NextIds, ObjectStoreClient, PackRef,
    ViewDocument, WriterInfo, MANIFEST_FORMAT,
};
use normadb_types::model::PUBLIC_LABEL;
use normadb_types::{
    BatchId, CommitKind, Day, DbId, DbSettings, Identity, LayoutEpoch, NormaError, Permission,
    Result, Sha256, TimestampUs, Tx,
};
use normadb_write::build::{BatchMetadata, StagedBatch};
use normadb_write::commit::{CommitOutcome, Committer};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};

/// The legal reference pack.
pub const LEGAL_PACK: &str = include_str!("../../packs/legal.pack.toml");
/// The clinical reference pack.
pub const CLINICAL_PACK: &str = include_str!("../../packs/clinical.pack.toml");

/// The fixed `db_id` of the legal golden database.
pub const LEGAL_DB_ID: &str = "6a1e0c5b-3f2d-4c8e-9b7a-1d2e3f4a5b6c";
/// The fixed `db_id` of the clinical golden database.
pub const CLINICAL_DB_ID: &str = "0c9d8e7f-6a5b-4c3d-8e2f-1a0b9c8d7e6f";

/// `committed_at` of every golden commit: 2100-01-01T00:00:00Z, in
/// microseconds. It lies after any wall clock the suite runs under, so the
/// committer's `max(now, predecessor)` rule keeps it for every commit.
pub const GOLDEN_COMMITTED_AT: TimestampUs = TimestampUs(4_102_444_800_000_000);

/// The query engine's default `as_of` for golden databases.
pub const GOLDEN_TODAY: &str = "2024-06-01";

/// [`GOLDEN_TODAY`] as a [`Day`] (days since 1970-01-01); a unit test
/// keeps the two in step.
pub const GOLDEN_DAY: Day = Day(19_875);

/// The producer recorded on every golden record.
pub const PRODUCER: &str = "conformance-extractor";

/// The writer ID of the golden committer.
pub const WRITER_ID: &str = "golden-writer";

/// Which reference pack a golden database uses.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GoldenKind {
    /// `packs/legal.pack.toml`.
    Legal,
    /// `packs/clinical.pack.toml`.
    Clinical,
}

impl GoldenKind {
    /// Both golden databases, in publication order.
    pub const ALL: [Self; 2] = [Self::Legal, Self::Clinical];

    /// The name used in the vector files.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Legal => "legal",
            Self::Clinical => "clinical",
        }
    }

    /// The pack TOML.
    #[must_use]
    pub const fn pack_toml(self) -> &'static str {
        match self {
            Self::Legal => LEGAL_PACK,
            Self::Clinical => CLINICAL_PACK,
        }
    }

    /// The fixed database ID.
    ///
    /// # Errors
    ///
    /// `invalid_request` if the pinned ID were not a UUID v4 (it is; the
    /// golden tests would fail first).
    pub fn db_id(self) -> Result<DbId> {
        DbId::parse(match self {
            Self::Legal => LEGAL_DB_ID,
            Self::Clinical => CLINICAL_DB_ID,
        })
    }

    /// The vector dimension of the pack's `default` space.
    #[must_use]
    pub const fn dim(self) -> usize {
        match self {
            Self::Legal => 1024,
            Self::Clinical => 768,
        }
    }

    /// The ULID prefix of this database's batches.
    const fn batch_prefix(self) -> &'static str {
        match self {
            Self::Legal => "01JA",
            Self::Clinical => "01JC",
        }
    }
}

/// The fixed ULID of batch `n` of a golden database: the pack's prefix
/// and `n` as 22 zero-padded decimal digits.
///
/// # Errors
///
/// `invalid_request` if the string were not a canonical ULID (decimal
/// digits always are).
pub fn batch_id(kind: GoldenKind, n: u32) -> Result<BatchId> {
    let mut s = String::with_capacity(26);
    s.push_str(kind.batch_prefix());
    let _ = write!(s, "{n:022}");
    BatchId::parse(&s)
}

/// A human identity holding only `public`, built directly: exactly what
/// `Identity::new` returns for an empty label list, without its (then
/// vacuous) label validation, so it is infallible.
fn trusted_identity(name: &str, perms: &[Permission]) -> Identity {
    Identity {
        principal: name.to_owned(),
        principal_class: "human".to_owned(),
        labels: BTreeSet::from([PUBLIC_LABEL.to_owned()]),
        databases: BTreeSet::from(["db".to_owned()]),
        permissions: perms.iter().copied().collect(),
        grants: Vec::new(),
    }
}

/// The golden writer: a human with every permission.
#[must_use]
pub fn writer() -> Identity {
    trusted_identity(
        "alice",
        &[
            Permission::Read,
            Permission::Write,
            Permission::Review,
            Permission::Erase,
            Permission::Admin,
        ],
    )
}

/// A human reviewer who may also commit batches (`bob` or `carol`).
#[must_use]
pub fn reviewer(name: &str) -> Identity {
    trusted_identity(
        name,
        &[Permission::Read, Permission::Write, Permission::Review],
    )
}

/// A reader holding `labels`.
///
/// # Errors
///
/// `invalid_request` when a label is not `public` or `namespace:value`.
pub fn reader(labels: &[&str]) -> Result<Identity> {
    Identity::new(
        "reader",
        "human",
        labels.iter().copied(),
        ["db"],
        [Permission::Read],
    )
}

const GOLDEN_NOISE_BITS: u32 = 20;
const GOLDEN_NOISE_WIDTH: f64 = 0.1;

/// A deterministic unit vector: a strong component on axis `seed % dim`, a
/// weaker one on `(seed / 7) % dim` and small pseudo-random noise from a
/// 64-bit xorshift seeded by `seed`. Pure integer generation and one
/// `f64` normalization, so it is identical on every platform.
#[must_use]
pub fn golden_vector(seed: u64, dim: usize) -> Vec<f32> {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut v: Vec<f64> = (0..dim)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let n = f64::from(u32::try_from(x >> (u64::BITS - GOLDEN_NOISE_BITS)).unwrap_or(0));
            (n / f64::from(1u32 << GOLDEN_NOISE_BITS) - 0.5) * GOLDEN_NOISE_WIDTH
        })
        .collect();
    let d = u64::try_from(dim).unwrap_or(1).max(1);
    let a = usize::try_from(seed % d).unwrap_or(0);
    let b = usize::try_from((seed / 7) % d).unwrap_or(0);
    if let Some(c) = v.get_mut(a) {
        *c += 1.0;
    }
    if let Some(c) = v.get_mut(b) {
        *c += 0.35;
    }
    let n = v.iter().map(|c| c * c).sum::<f64>().sqrt();
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the published vectors are f32; rounding each unit component is the spec"
    )]
    v.iter().map(|c| (c / n) as f32).collect()
}

/// A long deterministic ASCII text of about `bytes` bytes: numbered
/// paragraphs, so every span and block boundary is reproducible.
#[must_use]
pub fn long_text(bytes: usize, topic: &str) -> String {
    let mut s = String::with_capacity(bytes + 256);
    let mut n = 0u32;
    while s.len() < bytes {
        n += 1;
        let _ = write!(
            s,
            "({n}) Paragraph {n} on {topic}: the Commission shall investigate each charge, \
             give notice to the respondent within ten days, and endeavor to eliminate any \
             unlawful practice by informal methods of conference, conciliation and persuasion. "
        );
    }
    s
}

/// A batch under construction, with fixed batch ID and local text
/// bookkeeping so that spans can be written by needle.
///
/// The builder methods never panic: the first construction mistake (an
/// unknown golden ref, a needle missing from its text, an input that does
/// not parse) is recorded, the offending item is skipped, and
/// [`GoldenBatch::check`] — called by [`GoldenDb::commit_as`] — reports it.
#[derive(Clone, Debug)]
pub struct GoldenBatch {
    /// The staged batch.
    pub staged: StagedBatch,
    texts: BTreeMap<String, String>,
    known: BTreeMap<String, (u64, String)>,
    scope: String,
    error: OnceLock<String>,
}

fn merge(into: &mut Value, extra: Value) {
    if let (Value::Object(a), Value::Object(b)) = (into, extra) {
        a.extend(b);
    }
}

/// A source record of the golden producer.
#[must_use]
pub fn source(uri: &str) -> Value {
    json!({"uri": format!("https://golden.normadb.example{uri}"), "producer": PRODUCER,
           "producer_version": "1.0.0"})
}

/// The passage object of version `r` over `[start, start + len)`, with a
/// vector seeded by `vec`.
fn passage_json(r: &str, seq: u32, start: usize, len: usize, vec: Option<(u64, usize)>) -> Value {
    let mut v = json!({"version": {"ref": r}, "seq": seq, "byte_start": start, "byte_len": len});
    if let Some((seed, dim)) = vec {
        v["vectors"] = json!({"default": golden_vector(seed, dim)});
    }
    v
}

impl GoldenBatch {
    /// A batch with ID `id`; `known` maps committed golden refs to their
    /// IDs and texts.
    #[must_use]
    pub fn new(id: BatchId, known: BTreeMap<String, (u64, String)>) -> Self {
        Self {
            staged: StagedBatch::new(BatchMetadata::new(id, PRODUCER)),
            texts: BTreeMap::new(),
            known,
            scope: "us".to_owned(),
            error: OnceLock::new(),
        }
    }

    /// The first construction error, if any.
    ///
    /// # Errors
    ///
    /// `invalid_request` describing the first mistake made while building
    /// this batch (the affected item was left out of [`Self::staged`]).
    pub fn check(&self) -> Result<()> {
        match self.error.get() {
            None => Ok(()),
            Some(e) => Err(NormaError::invalid_request(format!("golden batch: {e}"))),
        }
    }

    /// Records `msg` unless an earlier error is already recorded.
    fn fail(&self, msg: impl FnOnce() -> String) {
        self.error.get_or_init(msg);
    }

    /// Deserializes a golden input, recording a failure.
    fn parse<T: DeserializeOwned>(&self, v: &Value) -> Option<T> {
        match T::deserialize(v) {
            Ok(t) => Some(t),
            Err(e) => {
                self.fail(|| format!("golden input {v} does not parse: {e}"));
                None
            }
        }
    }

    /// Sets the scope of the nodes added next.
    #[must_use]
    pub fn scope(mut self, scope: &str) -> Self {
        scope.clone_into(&mut self.scope);
        self
    }

    /// A node.
    #[must_use]
    pub fn node(mut self, uri: &str, kind: &str, attrs: Value) -> Self {
        let mut v = json!({"uri": uri, "kind": kind, "scope": self.scope});
        v["attrs"] = attrs;
        if let Some(n) = self.parse(&v) {
            self.staged.nodes.push(n);
        }
        self
    }

    /// Declares node `uri` (of this batch or committed) again, adding the
    /// URI `aliases` to it.
    #[must_use]
    pub fn aliases(mut self, uri: &str, kind: &str, aliases: &[&str]) -> Self {
        let v = json!({"uri": uri, "kind": kind, "scope": self.scope, "aliases": aliases});
        if let Some(n) = self.parse(&v) {
            self.staged.nodes.push(n);
        }
        self
    }

    /// A version; `extra` is merged into the default object.
    #[must_use]
    pub fn version(mut self, r: &str, node: &str, text: &str, extra: Value) -> Self {
        let mut v = json!({
            "ref": r, "node": node, "variant": "en", "text": text,
            "source": source(node),
            "state": {"valid_from": "2000-01-01", "tier": "machine"}
        });
        merge(&mut v, extra);
        if let Some(x) = self.parse(&v) {
            self.staged.versions.push(x);
        }
        self.texts.insert(r.to_owned(), text.to_owned());
        self
    }

    /// A passage of `r` covering the first occurrence of `needle`, with a
    /// vector seeded by `vseed` in a space of `dim` dimensions (`None`: no
    /// vector).
    #[must_use]
    pub fn passage(self, r: &str, seq: u32, needle: &str, vec: Option<(u64, usize)>) -> Self {
        match self.offsets(r, needle) {
            Some((start, len)) => self.passage_at(r, seq, start, len, vec),
            None => self,
        }
    }

    /// A passage of `r` by byte range.
    #[must_use]
    pub fn passage_at(
        mut self,
        r: &str,
        seq: u32,
        start: usize,
        len: usize,
        vec: Option<(u64, usize)>,
    ) -> Self {
        if let Some(p) = self.parse(&passage_json(r, seq, start, len, vec)) {
            self.staged.passages.push(p);
        }
        self
    }

    /// An edge; `extra` is merged into the default object.
    #[must_use]
    pub fn edge(mut self, r: &str, kind: &str, src: &str, dst: &str, extra: Value) -> Self {
        let mut v = json!({
            "ref": r, "kind": kind, "src": src, "dst": dst,
            "source": source("/edges"),
            "state": {"valid_from": "1965-07-02", "tier": "machine"}
        });
        merge(&mut v, extra);
        if let Some(e) = self.parse(&v) {
            self.staged.edges.push(e);
        }
        self
    }

    /// A mention over the first occurrence of `needle` in `r`, resolved to
    /// `node`.
    #[must_use]
    pub fn mention(mut self, r: &str, version: &str, needle: &str, node: &str) -> Self {
        let (Some((start, len)), Some(vref)) =
            (self.offsets(version, needle), self.version_ref(version))
        else {
            return self;
        };
        let v = json!({
            "ref": r, "version": vref, "byte_start": start, "byte_len": len,
            "surface": needle, "source": source("/mentions"),
            "resolution": {"node": node, "confidence": 9000}
        });
        if let Some(m) = self.parse(&v) {
            self.staged.mentions.push(m);
        }
        self
    }

    /// Pushes a state change, recording a failure.
    fn push_change(&mut self, v: &Value) {
        if let Some(c) = self.parse(v) {
            self.staged.state_changes.push(c);
        }
    }

    /// A state change of an existing version or edge, by its golden ref.
    #[must_use]
    pub fn change(mut self, ty: &str, r: &str, set: Value) -> Self {
        if let Some(id) = self.id_of(r) {
            let mut v = json!({"target": {"type": ty, "id": id}});
            v["set"] = set;
            self.push_change(&v);
        }
        self
    }

    /// A state change carrying a `correction` note (K13), by golden ref.
    #[must_use]
    pub fn change_noted(mut self, ty: &str, r: &str, set: Value, note: &str) -> Self {
        if let Some(id) = self.id_of(r) {
            let mut v = json!({"target": {"type": ty, "id": id}, "correction": note});
            v["set"] = set;
            self.push_change(&v);
        }
        self
    }

    /// An approving review of an existing item, by its golden ref.
    #[must_use]
    pub fn approve(mut self, ty: &str, r: &str, tier: Option<&str>) -> Self {
        let Some(id) = self.id_of(r) else {
            return self;
        };
        let mut v = json!({"target": {"type": ty, "id": id}, "verdict": "approve"});
        if let Some(t) = tier {
            v["tier"] = json!(t);
        }
        if let Some(x) = self.parse(&v) {
            self.staged.reviews.push(x);
        }
        self
    }

    /// An approving review of an item of this batch, by local ref.
    #[must_use]
    pub fn approve_local(mut self, ty: &str, r: &str) -> Self {
        let v = json!({"target": {"type": ty, "ref": r}, "verdict": "approve"});
        if let Some(x) = self.parse(&v) {
            self.staged.reviews.push(x);
        }
        self
    }

    /// A raw state change (`target` by ID), as JSON.
    #[must_use]
    pub fn change_raw(mut self, v: &Value) -> Self {
        self.push_change(v);
        self
    }

    /// A redirect.
    #[must_use]
    pub fn redirect(mut self, node: &str, to: &str) -> Self {
        if let Some(x) = self.parse(&json!({"node": node, "to": to})) {
            self.staged.redirects.push(x);
        }
        self
    }

    /// An erasure of an existing version, by its golden ref.
    #[must_use]
    pub fn erase_version(mut self, r: &str, reason: &str) -> Self {
        let Some(id) = self.id_of(r) else {
            return self;
        };
        let v = json!({
            "target": {"type": "version", "id": id}, "reason": reason, "immediate": false
        });
        if let Some(x) = self.parse(&v) {
            self.staged.erasures.push(x);
        }
        self
    }

    /// A span over the first occurrence of `needle` in version `r` (local
    /// or committed). On a mistake the error is recorded (see
    /// [`Self::check`]) and `null` is returned.
    #[must_use]
    pub fn span(&self, r: &str, needle: &str) -> Value {
        match (self.offsets(r, needle), self.version_ref(r)) {
            (Some((start, len)), Some(vref)) => {
                json!({"version": vref, "byte_start": start, "byte_len": len})
            }
            _ => Value::Null,
        }
    }

    fn version_ref(&self, r: &str) -> Option<Value> {
        if self.texts.contains_key(r) {
            Some(json!({"ref": r}))
        } else {
            self.id_of(r).map(|id| json!({"id": id}))
        }
    }

    fn id_of(&self, r: &str) -> Option<u64> {
        let id = self.known.get(r).map(|(id, _)| *id);
        if id.is_none() {
            self.fail(|| format!("golden ref {r} is not committed"));
        }
        id
    }

    fn text_of(&self, r: &str) -> Option<&str> {
        let text = self
            .texts
            .get(r)
            .or_else(|| self.known.get(r).map(|(_, t)| t))
            .map(String::as_str);
        if text.is_none() {
            self.fail(|| format!("no text for golden ref {r}"));
        }
        text
    }

    fn offsets(&self, r: &str, needle: &str) -> Option<(usize, usize)> {
        let start = self.text_of(r)?.find(needle);
        if start.is_none() {
            self.fail(|| format!("{needle:?} not in golden version {r}"));
        }
        start.map(|s| (s, needle.len()))
    }
}

/// A golden database with its committer and query engine.
pub struct GoldenDb {
    /// Which pack.
    pub kind: GoldenKind,
    /// The store.
    pub store: Arc<DatabaseStore>,
    /// The committer.
    pub committer: Committer,
    /// The pack.
    pub pack: DomainPack,
    /// A query engine whose default day is [`GOLDEN_TODAY`].
    pub engine: QueryEngine,
    /// Golden ref → (assigned ID, text for versions).
    pub refs: BTreeMap<String, (u64, String)>,
    /// Whether batches are committed through the write-ahead log.
    pub wal: bool,
    next_batch: u32,
}

impl std::fmt::Debug for GoldenDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GoldenDb")
            .field("kind", &self.kind)
            .field("refs", &self.refs.len())
            .finish_non_exhaustive()
    }
}

/// The query engine's default day ([`GOLDEN_DAY`]).
#[must_use]
#[inline]
pub const fn golden_today() -> Day {
    GOLDEN_DAY
}

/// Creates a database like `normadb_write::commit::create_database`, but with a
/// fixed `db_id` and `committed_at`.
///
/// # Errors
///
/// Any store error, or `invalid_request` when a database already exists
/// on `store`.
pub async fn create_fixed(
    store: &DatabaseStore,
    pack: &DomainPack,
    db_id: DbId,
    committed_at: TimestampUs,
    writer_id: &str,
) -> Result<(Manifest, Sha256)> {
    store.init_marker(db_id, committed_at).await?;
    let path = store.write_pack_if_absent(pack).await?;
    let m = Manifest {
        format: MANIFEST_FORMAT,
        db_id,
        tx: Tx::MIN,
        prev_sha256: None,
        committed_at,
        writer: WriterInfo {
            epoch: 1,
            id: writer_id.to_owned(),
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
        segments: Vec::new(),
        wal: Vec::new(),
        prev_drop_tx: None,
        summary: CommitSummary::default(),
    };
    let Some(sha) = store.commit_manifest(&m).await? else {
        return Err(NormaError::invalid_request(
            "a database already exists here",
        ));
    };
    store
        .write_view(&ViewDocument::from_manifest(&m, sha))
        .await?;
    Ok((m, sha))
}

/// An empty database on a fresh in-memory store with fixed identity and
/// clock, and its started committer.
///
/// # Errors
///
/// As [`empty_db_with_pack`].
pub async fn empty_db(kind: GoldenKind) -> Result<GoldenDb> {
    empty_db_with_pack(kind, kind.pack_toml(), true).await
}

/// An empty database like [`empty_db`] but with any pack; with
/// `fixed_clock = false` the creation manifest is stamped with the wall
/// clock (for scenarios that exercise retention, pins or garbage
/// collection).
///
/// # Errors
///
/// `pack_toml` does not parse as a domain pack, or the in-memory store,
/// the creation commit or the committer fails to start.
pub async fn empty_db_with_pack(
    kind: GoldenKind,
    pack_toml: &str,
    fixed_clock: bool,
) -> Result<GoldenDb> {
    empty_db_on(
        ObjectStoreClient::in_memory("golden")?,
        kind,
        pack_toml,
        fixed_clock,
    )
    .await
}

/// An empty database like [`empty_db_with_pack`] at an empty location of
/// `client` (a local directory, S3, ...).
///
/// # Errors
///
/// As [`empty_db_with_pack`], and `invalid_request` when a database already
/// exists there.
pub async fn empty_db_on(
    client: ObjectStoreClient,
    kind: GoldenKind,
    pack_toml: &str,
    fixed_clock: bool,
) -> Result<GoldenDb> {
    let store = Arc::new(DatabaseStore::new(client));
    let pack = DomainPack::parse(pack_toml)?;
    let at = if fixed_clock {
        GOLDEN_COMMITTED_AT
    } else {
        TimestampUs::now()
    };
    create_fixed(&store, &pack, kind.db_id()?, at, "creator").await?;
    let committer = Committer::start(Arc::clone(&store), WRITER_ID).await?;
    let engine = QueryEngine::new(Arc::clone(&store)).with_today(golden_today());
    Ok(GoldenDb {
        kind,
        store,
        committer,
        pack,
        engine,
        refs: BTreeMap::new(),
        wal: false,
        next_batch: 1,
    })
}

impl GoldenDb {
    /// A new batch with the next fixed batch ID. Should that ID fail to
    /// form, the batch carries the error and [`GoldenBatch::check`] (and
    /// so every commit of it) reports it.
    pub fn batch(&mut self) -> GoldenBatch {
        let n = self.next_batch;
        self.next_batch += 1;
        match batch_id(self.kind, n) {
            Ok(id) => GoldenBatch::new(id, self.refs.clone()),
            Err(e) => {
                let b = GoldenBatch::new(BatchId::generate(), self.refs.clone());
                b.fail(|| format!("batch {n}: {e}"));
                b
            }
        }
    }

    /// Commits `b` as `who` and records the assigned IDs.
    ///
    /// # Errors
    ///
    /// A construction mistake recorded in `b` (see [`GoldenBatch::check`]),
    /// or any staging, build or commit error.
    pub async fn commit_as(&mut self, b: GoldenBatch, who: &Identity) -> Result<CommitOutcome> {
        b.check()?;
        let GoldenBatch {
            staged, mut texts, ..
        } = b;
        let o = if self.wal {
            let op = normadb_write::commit::GroupOp::new(staged, who.clone());
            let g = Box::pin(self.committer.commit_wal_batch(op)).await?;
            CommitOutcome {
                batch_id: g.batch_id,
                tx: g.tx,
                manifest_sha256: g.manifest_sha256,
                kind: g.kind,
                idempotent_replay: g.idempotent_replay,
                assigned: g.assigned,
                triggered: g.triggered,
                segments: Vec::new(),
            }
        } else {
            Box::pin(self.committer.stage_build_and_commit(&staged, who)).await?
        };
        for (r, id) in &o.assigned.versions {
            let text = texts.remove(r).unwrap_or_default();
            self.refs.insert(r.clone(), (id.get(), text));
        }
        for (r, id) in &o.assigned.edges {
            self.refs.insert(r.clone(), (id.get(), String::new()));
        }
        for (r, id) in &o.assigned.mentions {
            self.refs.insert(r.clone(), (id.get(), String::new()));
        }
        Ok(o)
    }

    /// Commits `b` as the golden writer.
    ///
    /// # Errors
    ///
    /// As [`Self::commit_as`].
    pub async fn commit(&mut self, b: GoldenBatch) -> Result<CommitOutcome> {
        Box::pin(self.commit_as(b, &writer())).await
    }

    /// The assigned ID of a golden ref.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `r` was never committed.
    pub fn id(&self, r: &str) -> Result<u64> {
        self.refs
            .get(r)
            .map(|x| x.0)
            .ok_or_else(|| NormaError::invalid_request(format!("unknown golden ref {r}")))
    }

    /// The head manifest.
    ///
    /// # Errors
    ///
    /// Any store error reading the head.
    pub async fn head(&self) -> Result<Head> {
        self.store.read_head(None).await
    }
}

/// Builds the golden database of `kind` from scratch.
///
/// # Errors
///
/// Any error creating the database or committing one of its batches.
pub async fn build(kind: GoldenKind) -> Result<GoldenDb> {
    Box::pin(build_with(kind, false)).await
}

/// Builds the golden database of `kind` with every batch committed through
/// the write-ahead log (spec 03 §7.3): the same history as [`build`], with
/// the rows in `wal[]` entries instead of segments.
///
/// # Errors
///
/// As [`build`].
pub async fn build_through_wal(kind: GoldenKind) -> Result<GoldenDb> {
    Box::pin(build_with(kind, true)).await
}

async fn build_with(kind: GoldenKind, wal: bool) -> Result<GoldenDb> {
    let mut db = empty_db(kind).await?;
    db.wal = wal;
    match kind {
        GoldenKind::Legal => Box::pin(build_legal(&mut db)).await?,
        GoldenKind::Clinical => Box::pin(build_clinical(&mut db)).await?,
    }
    Ok(db)
}

/// URIs of the legal golden database.
pub mod legal {
    /// Title 42, chapter 21 (instrument).
    pub const INSTRUMENT: &str = "/us/usc/42/ch21";
    /// 42 U.S.C. § 2000e-2: unlawful employment practices.
    pub const S703: &str = "/us/usc/42/2000e-2";
    /// 42 U.S.C. § 2000e: definitions.
    pub const DEFS: &str = "/us/usc/42/2000e";
    /// 42 U.S.C. § 2000e-1: exemptions.
    pub const EXEMPT: &str = "/us/usc/42/2000e-1";
    /// 42 U.S.C. § 2000e-5: enforcement (multi-block text).
    pub const ENFORCE: &str = "/us/usc/42/2000e-5";
    /// 42 U.S.C. § 2000e-17 (repealed in the golden history).
    pub const OLD: &str = "/us/usc/42/2000e-17";
    /// Civil Rights Act of 1991 § 105 (the amending section).
    pub const AMENDING: &str = "/us/pl/102-166/105";
    /// A duplicate of § 2000e-2, redirected to it.
    pub const DUP: &str = "/us/usc/42/2000e-2-dup";
    /// The defined term "employer".
    pub const TERM: &str = "/term/employer";
    /// 29 C.F.R. § 1604.11 (implements § 2000e-2).
    pub const REG: &str = "/us/cfr/29/1604-11";
    /// EEOC guidance (implements § 2000e-2).
    pub const GUIDANCE: &str = "/us/eeoc/guidance/harassment";
    /// The Supreme Court.
    pub const COURT: &str = "/court/us/scotus";
    /// Meritor (1986).
    pub const MERITOR: &str = "/us/scotus/1986/meritor";
    /// Meritor's holding.
    pub const HOLDING: &str = "/us/scotus/1986/meritor/h1";
    /// Faragher (1998), follows the holding.
    pub const FARAGHER: &str = "/us/scotus/1998/faragher";
    /// A 2010 judgment overruling the holding.
    pub const OVERRULING: &str = "/us/scotus/2010/overruling";
    /// Vance (2013), questions the holding.
    pub const VANCE: &str = "/us/scotus/2013/vance";
    /// A sealed judgment (ACL `court:sealed`).
    pub const SEALED: &str = "/us/sealed/2001/doe";
    /// A memo behind an ethical wall (deny `wall:firm-a`).
    pub const WALL: &str = "/us/memo/opinion-7";
    /// A French Code du travail article (fr authentic, en translation).
    pub const FR: &str = "/fr/code-du-travail/L1132-1";
    /// A Saudi labour law article (ar authentic, en translation).
    pub const SA: &str = "/sa/labor-law/art-3";
    /// A memo ingested by mistake and erased.
    pub const LEAK: &str = "/us/memo/leaked";
    /// A bulletin amended retroactively (tritemporal motivating case).
    pub const RETRO: &str = "/us/eeoc/guidance/reprisal";
    /// A circular suspended for 2016-2018 by a void version.
    pub const SUSPENDED: &str = "/us/eeoc/guidance/telework";
    /// A memorandum superseded by a sealed amendment.
    pub const HIDDEN: &str = "/us/eeoc/guidance/arbitration";
}

const S703_V1: &str = "Section 703(a) It shall be an unlawful employment practice for an \
employer to fail or refuse to hire or to discharge any individual, or otherwise to \
discriminate against any individual with respect to compensation, terms, conditions, or \
privileges of employment, because of such individual's race, color, religion, sex, or \
national origin. See 42 U.S.C. § 2000e-2(a). The term employer has the meaning given in \
section 701(b).";

const S703_V2: &str = "Section 703(a) It shall be an unlawful employment practice for an \
employer to fail or refuse to hire or to discharge any individual, or otherwise to \
discriminate against any individual with respect to compensation, terms, conditions, or \
privileges of employment, because of such individual's race, color, religion, sex, or \
national origin. See 42 U.S.C. § 2000e-2(a). Section 703(k) An unlawful employment \
practice based on disparate impact is established when a respondent uses a particular \
employment practice that causes a disparate impact, as amended in 1991.";

const DEFS_TEXT: &str = "Section 701 For the purposes of this subchapter (b) The term \
employer means a person engaged in an industry affecting commerce who has fifteen or \
more employees for each working day in each of twenty or more calendar weeks.";

const EXEMPT_TEXT: &str = "Section 702 This subchapter shall not apply to an employer with \
respect to the employment of aliens outside any State, or to a religious corporation with \
respect to the employment of individuals of a particular religion.";

const OLD_TEXT: &str = "Section 717 Nothing in this subchapter shall be construed to repeal \
or modify any Federal, State or local law creating special rights or preference for \
veterans.";

const AMENDING_TEXT: &str = "Section 105 Burden of proof in disparate impact cases. Section \
703 of the Civil Rights Act of 1964 (42 U.S.C. § 2000e-2) is amended by adding at the end \
subsection (k). Section 717 is repealed.";

const MERITOR_TEXT: &str = "Meritor Savings Bank v. Vinson, 477 U.S. 57 (1986). Held: a \
claim of hostile environment sex discrimination is actionable under Title VII of the Civil \
Rights Act of 1964.";

const HOLDING_TEXT: &str = "Hostile environment sexual harassment is a form of sex \
discrimination actionable under Title VII, and employers are not automatically liable for \
harassment by supervisors.";

const FARAGHER_TEXT: &str = "Faragher v. City of Boca Raton, 524 U.S. 775 (1998). Following \
Meritor, an employer is vicariously liable for actionable discrimination caused by a \
supervisor, subject to an affirmative defense.";

const OVERRULING_TEXT: &str = "A 2010 judgment. The holding in Meritor that employers are not \
automatically liable for harassment by supervisors is overruled.";

const VANCE_TEXT: &str = "Vance v. Ball State University, 570 U.S. 421 (2013). We question \
the breadth of the supervisor rule announced in Meritor and distinguish it.";

const SEALED_TEXT: &str = "Doe v. Roe (sealed). Harassment claim under Title VII resolved by \
sealed settlement; the employer admitted no liability.";

const WALL_TEXT: &str = "Privileged opinion 7: litigation strategy for the harassment claim \
against the employer; screened from firm A under an ethical wall.";

const REG_TEXT: &str = "Section 1604.11 Sexual harassment. Harassment on the basis of sex is \
a violation of section 703 of Title VII. Unwelcome sexual advances constitute sexual \
harassment when submission is made a term or condition of employment.";

const GUIDANCE_TEXT: &str = "Enforcement guidance on harassment in the workplace: an employer \
should maintain an anti-harassment policy and a complaint process.";

const TERM_TEXT: &str = "employer";

const FR_TEXT: &str = "Article L1132-1 Aucune personne ne peut être écartée d'une procédure \
de recrutement, aucun salarié ne peut être sanctionné, licencié ou faire l'objet d'une \
mesure discriminatoire en raison de son sexe ou de ses origines.";

const FR_EN_TEXT: &str = "Article L1132-1 No person may be excluded from a recruitment \
procedure, and no employee may be sanctioned, dismissed or subjected to a discriminatory \
measure because of their sex or origin.";

const SA_TEXT: &str = "المادة 3 العمل حق للمواطن، ولا يجوز لغيره ممارسته إلا بعد توافر \
الشروط المنصوص عليها في هذا النظام، والمواطنون متساوون في حق العمل دون أي تمييز على أساس \
الجنس أو الإعاقة أو السن.";

const SA_EN_TEXT: &str = "Article 3 Work is the right of the citizen; citizens are equal in \
the right to work without any discrimination on the basis of sex, disability or age.";

const RETRO_V1: &str = "Whistleblower reprisal bulletin: reporting an irregularity is a \
protected activity.";

const RETRO_V2: &str = "Whistleblower reprisal bulletin, amended: reporting an irregularity is \
a protected activity, and reprisal remedies include reinstatement.";

const SUSPENDED_TEXT: &str = "Telework accommodation circular: remote arrangements are \
reviewed annually.";

const HIDDEN_V1: &str = "Arbitration clause memorandum, public edition: arbitration clauses \
are reviewed for fairness.";

const HIDDEN_V2: &str = "Arbitration clause memorandum, sealed edition: arbitration clauses in \
the pending matter are unenforceable.";

const LEAK_TEXT: &str = "Confidential personal data of an employee: home address and medical \
history, ingested by mistake.";

/// A span over `needle` in a version of the same batch, by local ref.
fn local_span(r: &str, text: &str, needle: &str) -> Result<Value> {
    let start = text
        .find(needle)
        .ok_or_else(|| NormaError::invalid_request(format!("{needle:?} not in {r}")))?;
    Ok(json!({"version": {"ref": r}, "byte_start": start, "byte_len": needle.len()}))
}

fn st(from: &str, to: Option<&str>) -> Value {
    let mut s = json!({"valid_from": from, "tier": "machine"});
    if let Some(t) = to {
        s["valid_to"] = json!(t);
    }
    s
}

/// A machine-tier state with a known assertion day.
fn sta(from: &str, asserted: &str) -> Value {
    json!({"valid_from": from, "asserted_at": asserted, "tier": "machine"})
}

/// A verified state with a known assertion day, and optionally an end and
/// an ACL allow list.
fn vsta(from: &str, to: Option<&str>, asserted: &str, allow: Option<&[&str]>) -> Value {
    let mut s = json!({"valid_from": from, "asserted_at": asserted, "lifecycle": "verified",
                       "tier": "machine"});
    if let Some(t) = to {
        s["valid_to"] = json!(t);
    }
    if let Some(a) = allow {
        s["acl"] = json!({"allow": a, "deny": []});
    }
    s
}

fn st_acl(from: &str, allow: &[&str], deny: &[&str]) -> Value {
    json!({"valid_from": from, "tier": "machine", "acl": {"allow": allow, "deny": deny}})
}

async fn build_legal(db: &mut GoldenDb) -> Result<()> {
    use legal::{
        AMENDING, COURT, DEFS, DUP, ENFORCE, EXEMPT, FARAGHER, FR, GUIDANCE, HIDDEN, HOLDING,
        INSTRUMENT, LEAK, MERITOR, OLD, OVERRULING, REG, RETRO, S703, SA, SEALED, SUSPENDED, TERM,
        VANCE, WALL,
    };
    let dim = GoldenKind::Legal.dim();
    let v = |seed: u64| Some((seed, dim));
    let enforce_text = long_text(150_000, "enforcement of Title VII charges");

    let b = db
        .batch()
        .node(INSTRUMENT, "instrument", json!({"instrument": "usc-42"}))
        .node(
            S703,
            "statute_section",
            json!({"issuer": "congress", "instrument": "usc-42"}),
        )
        .node(
            DEFS,
            "statute_section",
            json!({"issuer": "congress", "instrument": "usc-42"}),
        )
        .node(
            EXEMPT,
            "statute_section",
            json!({"issuer": "congress", "instrument": "usc-42"}),
        )
        .node(
            ENFORCE,
            "statute_section",
            json!({"issuer": "congress", "instrument": "usc-42"}),
        )
        .node(
            OLD,
            "statute_section",
            json!({"issuer": "congress", "instrument": "usc-42"}),
        )
        .node(AMENDING, "statute_section", json!({"issuer": "congress"}))
        .node(DUP, "statute_section", json!({"issuer": "congress"}))
        .node(TERM, "defined_term", json!({}))
        .node(REG, "regulation_section", json!({"issuer": "eeoc"}))
        .node(GUIDANCE, "guidance", json!({"issuer": "eeoc"}))
        .node(COURT, "court", json!({}))
        .node(
            MERITOR,
            "judgment",
            json!({"decision_date": "1986-06-19", "court": "scotus"}),
        )
        .node(HOLDING, "holding", json!({"court": "scotus"}))
        .node(
            FARAGHER,
            "judgment",
            json!({"decision_date": "1998-06-26", "court": "scotus"}),
        )
        .node(
            VANCE,
            "judgment",
            json!({"decision_date": "2013-06-24", "court": "scotus"}),
        )
        .node(
            SEALED,
            "judgment",
            json!({"decision_date": "2001-03-01", "court": "sdny"}),
        )
        .node(WALL, "guidance", json!({"issuer": "firm"}))
        .node(LEAK, "guidance", json!({"issuer": "firm"}))
        .scope("fr")
        .node(FR, "statute_section", json!({"issuer": "parlement"}))
        .scope("sa")
        .node(SA, "statute_section", json!({"issuer": "council-of-ministers"}))
        .scope("us")
        .version(
            "s703_v1",
            S703,
            S703_V1,
            json!({"title": "Unlawful employment practices", "state": st("1965-07-02", None)}),
        )
        .passage("s703_v1", 0, "Section 703(a) It shall be an unlawful employment practice", v(1))
        .passage("s703_v1", 1, "because of such individual's race, color, religion, sex", v(2))
        .version(
            "defs_v1",
            DEFS,
            DEFS_TEXT,
            json!({"title": "Definitions", "state": st("1965-07-02", None)}),
        )
        .passage("defs_v1", 0, "Section 701 For the purposes of this subchapter", v(3))
        .passage(
            "defs_v1",
            1,
            "(b) The term employer means a person engaged in an industry affecting commerce",
            v(4),
        )
        .version(
            "exempt_v1",
            EXEMPT,
            EXEMPT_TEXT,
            json!({"title": "Exemption", "state": st("1965-07-02", None)}),
        )
        .passage("exempt_v1", 0, EXEMPT_TEXT, v(5))
        .version(
            "enforce_v1",
            ENFORCE,
            &enforce_text,
            json!({"title": "Enforcement provisions", "state": st("1972-03-24", None)}),
        )
        .passage_at("enforce_v1", 0, 0, 600, v(6))
        .passage_at("enforce_v1", 1, 65_200, 700, v(7))
        .passage_at("enforce_v1", 2, 131_000, 800, v(8))
        .version(
            "old_v1",
            OLD,
            OLD_TEXT,
            json!({"title": "Effect on veterans' preference", "state": st("1965-07-02", None)}),
        )
        .passage("old_v1", 0, OLD_TEXT, v(9))
        .version(
            "amending_v1",
            AMENDING,
            AMENDING_TEXT,
            json!({"title": "Burden of proof", "state": st("1991-11-21", None)}),
        )
        .passage("amending_v1", 0, AMENDING_TEXT, v(10))
        .version(
            "dup_v1",
            DUP,
            "Duplicate record of section 703 discrimination in employment.",
            json!({"state": st("1965-07-02", None)}),
        )
        .passage("dup_v1", 0, "Duplicate record of section 703", v(11))
        .version("term_v1", TERM, TERM_TEXT, json!({"state": st("1965-07-02", None)}))
        .version(
            "reg_v1",
            REG,
            REG_TEXT,
            json!({"title": "Sexual harassment", "state": st("1980-11-10", None)}),
        )
        .passage("reg_v1", 0, REG_TEXT, v(12))
        .version(
            "guid_v1",
            GUIDANCE,
            GUIDANCE_TEXT,
            json!({"state": st("1999-06-18", None)}),
        )
        .passage("guid_v1", 0, GUIDANCE_TEXT, v(13))
        .version(
            "meritor_v1",
            MERITOR,
            MERITOR_TEXT,
            json!({"title": "Meritor Savings Bank v. Vinson",
                   "state": sta("1986-06-19", "1986-06-19")}),
        )
        .passage("meritor_v1", 0, MERITOR_TEXT, v(14))
        .version(
            "faragher_v1",
            FARAGHER,
            FARAGHER_TEXT,
            json!({"title": "Faragher v. City of Boca Raton", "state": st("1998-06-26", None)}),
        )
        .passage("faragher_v1", 0, FARAGHER_TEXT, v(15))
        .version(
            "vance_v1",
            VANCE,
            VANCE_TEXT,
            json!({"title": "Vance v. Ball State", "state": sta("2013-06-24", "2013-06-24")}),
        )
        .passage("vance_v1", 0, VANCE_TEXT, v(16))
        .version(
            "sealed_v1",
            SEALED,
            SEALED_TEXT,
            json!({"state": st_acl("2001-03-01", &["court:sealed"], &[])}),
        )
        .passage("sealed_v1", 0, SEALED_TEXT, v(17))
        .version(
            "wall_v1",
            WALL,
            WALL_TEXT,
            json!({"state": st_acl("2015-01-01", &["public"], &["wall:firm-a"])}),
        )
        .passage("wall_v1", 0, WALL_TEXT, v(18))
        .version("leak_v1", LEAK, LEAK_TEXT, json!({"state": st("2020-01-01", None)}))
        .passage("leak_v1", 0, LEAK_TEXT, v(19))
        .version(
            "fr_v1",
            FR,
            FR_TEXT,
            json!({"variant": "fr", "title": "Principe de non-discrimination",
                   "state": st("2008-05-27", None)}),
        )
        .passage("fr_v1", 0, FR_TEXT, v(20))
        .version(
            "fr_en_v1",
            FR,
            FR_EN_TEXT,
            json!({"variant": "en", "title": "Principle of non-discrimination",
                   "state": {"valid_from": "2008-05-27", "tier": "machine", "flags": ["translation"]}}),
        )
        .passage("fr_en_v1", 0, FR_EN_TEXT, v(21))
        .version(
            "sa_v1",
            SA,
            SA_TEXT,
            json!({"variant": "ar", "title": "المادة الثالثة", "state": st("2005-09-27", None)}),
        )
        .passage("sa_v1", 0, SA_TEXT, v(22))
        .version(
            "sa_en_v1",
            SA,
            SA_EN_TEXT,
            json!({"variant": "en",
                   "state": {"valid_from": "2005-09-27", "tier": "machine", "flags": ["translation"]}}),
        )
        .passage("sa_en_v1", 0, SA_EN_TEXT, v(23));
    let ev_holding = b.span("meritor_v1", "actionable under Title VII");
    let b = b
        .version(
            "holding_v1",
            HOLDING,
            HOLDING_TEXT,
            json!({"evidence": [ev_holding], "state": sta("1986-06-19", "1986-06-19")}),
        )
        .passage("holding_v1", 0, HOLDING_TEXT, v(24));
    let b = b
        .edge("e_part_s703", "part_of", S703, INSTRUMENT, json!({}))
        .edge("e_part_defs", "part_of", DEFS, INSTRUMENT, json!({}))
        .edge("e_part_exempt", "part_of", EXEMPT, INSTRUMENT, json!({}))
        .edge("e_part_enforce", "part_of", ENFORCE, INSTRUMENT, json!({}))
        .edge("e_part_old", "part_of", OLD, INSTRUMENT, json!({}))
        .edge("e_uses_term", "uses_term", S703, TERM, json!({}));
    let ev_def = b.span("defs_v1", "(b) The term employer means");
    let ts_def = b.span(
        "defs_v1",
        "(b) The term employer means a person engaged in an industry affecting commerce who has \
         fifteen or more employees",
    );
    let ev_exc = b.span(
        "exempt_v1",
        "This subchapter shall not apply to an employer",
    );
    let ev_int = b.span("holding_v1", "actionable under Title VII");
    let ev_dec = b.span("holding_v1", "Hostile environment sexual harassment");
    let ev_q = b.span("vance_v1", "We question the breadth of the supervisor rule");
    let ev_rep = b.span("amending_v1", "Section 717 is repealed.");
    let b = b
        .edge(
            "e_defined_by",
            "defined_by",
            TERM,
            DEFS,
            json!({"evidence": ev_def, "target_span": ts_def}),
        )
        .edge(
            "e_exception",
            "exception_to",
            EXEMPT,
            S703,
            json!({"evidence": ev_exc}),
        )
        .edge("e_implements_reg", "implements", REG, S703, json!({}))
        .edge("e_implements_guid", "implements", GUIDANCE, S703, json!({}))
        .edge(
            "e_interprets",
            "interprets",
            HOLDING,
            S703,
            json!({"evidence": ev_int, "state": st("1986-06-19", None)}),
        )
        .edge(
            "e_decided_in",
            "decided_in",
            HOLDING,
            MERITOR,
            json!({"evidence": ev_dec, "state": st("1986-06-19", None)}),
        )
        .edge("e_decided_by_m", "decided_by", MERITOR, COURT, json!({}))
        .edge("e_decided_by_f", "decided_by", FARAGHER, COURT, json!({}))
        .edge("e_decided_by_v", "decided_by", VANCE, COURT, json!({}))
        .edge(
            "e_follows",
            "follows",
            FARAGHER,
            HOLDING,
            json!({"state": st("1998-06-26", None)}),
        )
        .edge(
            "e_questions",
            "questions",
            VANCE,
            HOLDING,
            json!({"evidence": ev_q, "severity": 150, "state": sta("2013-06-24", "2013-06-24")}),
        )
        .edge(
            "e_repeals",
            "repeals",
            AMENDING,
            OLD,
            json!({"evidence": ev_rep, "severity": 200, "state": sta("1991-11-21", "1991-11-21")}),
        )
        .edge("e_cites", "cites", HOLDING, EXEMPT, json!({}))
        .edge("e_cites_fr", "cites", FR, S703, json!({}))
        .mention("m_title_vii", "holding_v1", "Title VII", S703);
    Box::pin(db.commit(b)).await?;

    let b = db.batch();
    let ev_amd = b.span(
        "amending_v1",
        "is amended by adding at the end subsection (k)",
    );
    let b = b
        .change("version", "s703_v1", json!({"valid_to": "1991-11-21"}))
        .version(
            "s703_v2",
            S703,
            S703_V2,
            json!({"title": "Unlawful employment practices", "state": st("1991-11-21", None)}),
        )
        .passage(
            "s703_v2",
            0,
            "Section 703(a) It shall be an unlawful employment practice",
            v(1),
        )
        .passage(
            "s703_v2",
            1,
            "Section 703(k) An unlawful employment practice based on disparate impact",
            v(25),
        )
        .edge(
            "e_amends",
            "amends",
            AMENDING,
            S703,
            json!({"evidence": ev_amd, "state": st("1991-11-21", None)}),
        );
    Box::pin(db.commit(b)).await?;

    let b = db
        .batch()
        .node(
            OVERRULING,
            "judgment",
            json!({"decision_date": "2010-01-15", "court": "scotus"}),
        )
        .version(
            "overruling_v1",
            OVERRULING,
            OVERRULING_TEXT,
            json!({"title": "Overruling judgment", "state": sta("2010-01-15", "2010-01-15")}),
        )
        .passage("overruling_v1", 0, OVERRULING_TEXT, v(26));
    let ev_ovr = b.span("overruling_v1", "is overruled");
    let b = b
        .edge(
            "e_overrules",
            "overrules",
            OVERRULING,
            HOLDING,
            json!({"evidence": ev_ovr, "severity": 255, "state": sta("2010-01-15", "2010-01-15")}),
        )
        .edge("e_decided_by_o", "decided_by", OVERRULING, COURT, json!({}))
        .redirect(DUP, S703)
        .change("version", "reg_v1", json!({"tier": "reviewed"}))
        .change("version", "guid_v1", json!({"flags_set": ["transitional"]}))
        .change("edge", "e_cites", json!({"valid_to": "2012-01-01"}));
    Box::pin(db.commit(b)).await?;

    let b = db
        .batch()
        .approve("edge", "e_overrules", Some("reviewed"))
        .approve("edge", "e_amends", Some("reviewed"))
        .approve("version", "s703_v2", Some("reviewed"));
    Box::pin(db.commit_as(b, &reviewer("bob"))).await?;
    let b = db
        .batch()
        .approve("edge", "e_overrules", Some("reviewed"))
        .approve("edge", "e_amends", Some("reviewed"))
        .approve("version", "s703_v2", Some("reviewed"))
        .change(
            "version",
            "s703_v2",
            json!({"lifecycle": "verified", "tier": "reviewed"}),
        )
        .change(
            "edge",
            "e_overrules",
            json!({"lifecycle": "verified", "tier": "reviewed"}),
        )
        .change(
            "edge",
            "e_amends",
            json!({"lifecycle": "verified", "tier": "reviewed"}),
        );
    Box::pin(db.commit_as(b, &reviewer("carol"))).await?;

    let b = db
        .batch()
        .erase_version("leak_v1", "privacy request")
        .change(
            "version",
            "exempt_v1",
            json!({"acl": {"allow": ["public"], "deny": ["wall:firm-a"]}}),
        );
    Box::pin(db.commit(b)).await?;

    let b = db
        .batch()
        .node(RETRO, "guidance", json!({"issuer": "eeoc"}))
        .node(SUSPENDED, "guidance", json!({"issuer": "eeoc"}))
        .node(HIDDEN, "guidance", json!({"issuer": "eeoc"}))
        .version(
            "retro_v1",
            RETRO,
            RETRO_V1,
            json!({"title": "Whistleblower reprisal bulletin",
                   "state": vsta("2020-01-01", None, "2019-12-01", None)}),
        )
        .passage("retro_v1", 0, RETRO_V1, None)
        .approve_local("version", "retro_v1")
        .version(
            "susp_v1",
            SUSPENDED,
            SUSPENDED_TEXT,
            json!({"state": vsta("2010-01-01", None, "2009-12-01", None)}),
        )
        .passage("susp_v1", 0, SUSPENDED_TEXT, None)
        .approve_local("version", "susp_v1")
        .version(
            "susp_void",
            SUSPENDED,
            "",
            json!({"void": true,
                   "state": vsta("2016-01-01", Some("2018-01-01"), "2015-06-01", None)}),
        )
        .approve_local("version", "susp_void")
        .version(
            "hidden_v1",
            HIDDEN,
            HIDDEN_V1,
            json!({"state": vsta("2010-01-01", None, "2009-12-01", None)}),
        )
        .passage("hidden_v1", 0, HIDDEN_V1, None)
        .approve_local("version", "hidden_v1")
        .version(
            "hidden_v2",
            HIDDEN,
            HIDDEN_V2,
            json!({"state": vsta("2015-01-01", None, "2014-12-01", Some(&["court:sealed"]))}),
        )
        .passage("hidden_v2", 0, HIDDEN_V2, None)
        .approve_local("version", "hidden_v2");
    Box::pin(db.commit(b)).await?;

    let b = db
        .batch()
        .version(
            "retro_v2",
            RETRO,
            RETRO_V2,
            json!({"title": "Whistleblower reprisal bulletin",
                   "state": vsta("2024-01-01", None, "2024-12-01", None)}),
        )
        .passage("retro_v2", 0, RETRO_V2, None)
        .approve_local("version", "retro_v2");
    Box::pin(db.commit(b)).await?;
    Ok(())
}

/// URIs of the clinical golden database.
pub mod clinical {
    /// The product (container).
    pub const PRODUCT: &str = "/us/product/coumadin";
    /// Warfarin (entity, `inn` unique).
    pub const WARFARIN: &str = "/substance/warfarin";
    /// Aspirin.
    pub const ASPIRIN: &str = "/substance/aspirin";
    /// Pregnancy (condition).
    pub const PREGNANCY: &str = "/condition/pregnancy";
    /// The dosing label section.
    pub const DOSING: &str = "/us/label/coumadin/dosing";
    /// The boxed warning label section.
    pub const BOXED: &str = "/us/label/coumadin/boxed-warning";
    /// The contraindication: warfarin in pregnancy.
    pub const CI: &str = "/ci/warfarin-pregnancy";
    /// The interaction: warfarin with aspirin.
    pub const INTERACTION: &str = "/ix/warfarin-aspirin";
    /// A trial result.
    pub const TRIAL: &str = "/trial/NCT00000001";
    /// A second trial (contradicted).
    pub const TRIAL2: &str = "/trial/NCT00000002";
    /// The current guideline recommendation.
    pub const GUIDELINE: &str = "/guideline/chest/af-anticoagulation";
    /// The superseded guideline recommendation.
    pub const OLD_GUIDELINE: &str = "/guideline/chest/af-anticoagulation-2008";
    /// A safety communication withdrawing the dosing section.
    pub const COMM: &str = "/us/fda/comm/2023-1";
    /// A local formulary rule.
    pub const FORMULARY: &str = "/hospital/formulary/warfarin";
    /// An EU label section (fr authentic, en translation).
    pub const EU_LABEL: &str = "/eu/label/warfarine/posologie";
    /// A restricted paediatric label section.
    pub const PAEDIATRIC: &str = "/us/label/coumadin/paediatric";
}

const DOSING_V1: &str = "Dosage and administration: individualize warfarin dosing based on \
INR response. The usual initial dose is 2 to 5 mg once daily. Adjust the dose to maintain an \
INR of 2.0 to 3.0.";

const DOSING_V2: &str = "Dosage and administration: individualize warfarin dosing based on \
INR response and CYP2C9 genotype. The usual initial dose is 5 mg once daily. Adjust the dose \
to maintain an INR of 2.0 to 3.0; see NDC 0056-0169-70.";

const BOXED_TEXT: &str = "WARNING: BLEEDING RISK. Warfarin can cause major or fatal bleeding. \
Perform regular monitoring of INR in all treated patients. ATC code B01AA03.";

const CI_TEXT: &str = "Warfarin is contraindicated in pregnancy except in pregnant women with \
mechanical heart valves who are at high risk of thromboembolism.";

const IX_TEXT: &str = "Concomitant use of warfarin with aspirin increases the risk of major \
bleeding; monitor INR closely.";

const TRIAL_TEXT: &str = "Trial NCT00000001: warfarin 5 mg daily versus placebo in atrial \
fibrillation reduced stroke by 64 percent with increased bleeding.";

const TRIAL2_TEXT: &str = "Trial NCT00000002: low-dose warfarin 1 mg daily showed a benefit \
in catheter thrombosis that was not replicated.";

const GUIDELINE_TEXT: &str = "Recommendation: in atrial fibrillation with a CHA2DS2-VASc \
score of 2 or more, oral anticoagulation with warfarin (target INR 2.5) or a direct oral \
anticoagulant is recommended.";

const OLD_GUIDELINE_TEXT: &str = "Recommendation (2008): aspirin 325 mg daily is an \
acceptable alternative to warfarin in atrial fibrillation.";

const COMM_TEXT: &str = "FDA safety communication 2023-1: the dosing section is withdrawn \
pending relabelling with genotype-guided dosing.";

const FORMULARY_TEXT: &str = "Formulary rule: warfarin initiation restricted to the \
anticoagulation service; maximum 10 mg per dose.";

const EU_FR_TEXT: &str = "Posologie : la dose initiale habituelle de warfarine est de 5 mg \
par jour, adaptée selon l'INR cible de 2,0 à 3,0.";

const EU_EN_TEXT: &str = "Posology: the usual initial dose of warfarin is 5 mg daily, \
adjusted to a target INR of 2.0 to 3.0.";

const PAED_TEXT: &str = "Paediatric use: dosing of warfarin in children is 0.2 mg/kg \
initially, under specialist supervision only.";

async fn build_clinical(db: &mut GoldenDb) -> Result<()> {
    use clinical::{
        ASPIRIN, BOXED, CI, COMM, DOSING, EU_LABEL, FORMULARY, GUIDELINE, INTERACTION,
        OLD_GUIDELINE, PAEDIATRIC, PREGNANCY, PRODUCT, TRIAL, TRIAL2, WARFARIN,
    };
    let dim = GoldenKind::Clinical.dim();
    let v = |seed: u64| Some((seed, dim));

    let b = db
        .batch()
        .node(PRODUCT, "product", json!({"regulator": "fda"}))
        .node(WARFARIN, "substance", json!({"inn": "warfarin"}))
        .node(ASPIRIN, "substance", json!({"inn": "aspirin"}))
        .node(PREGNANCY, "condition", json!({}))
        .node(DOSING, "label_section", json!({"regulator": "fda"}))
        .node(BOXED, "label_section", json!({"regulator": "fda"}))
        .node(PAEDIATRIC, "label_section", json!({"regulator": "fda"}))
        .node(CI, "contraindication", json!({}))
        .node(INTERACTION, "interaction", json!({}))
        .node(TRIAL, "trial_result", json!({"registry_id": "NCT00000001"}))
        .node(TRIAL2, "trial_result", json!({"registry_id": "NCT00000002"}))
        .node(GUIDELINE, "guideline_recommendation", json!({}))
        .node(OLD_GUIDELINE, "guideline_recommendation", json!({}))
        .node(FORMULARY, "formulary_rule", json!({}))
        .scope("eu")
        .node(EU_LABEL, "label_section", json!({"regulator": "ema"}))
        .scope("us")
        .version(
            "dosing_v1",
            DOSING,
            DOSING_V1,
            json!({"title": "Dosage and administration", "state": st("2011-10-01", None),
                   "attrs": {"population": "adult"}}),
        )
        .passage("dosing_v1", 0, "Dosage and administration: individualize warfarin dosing", v(101))
        .passage("dosing_v1", 1, "The usual initial dose is 2 to 5 mg once daily.", v(102))
        .version(
            "boxed_v1",
            BOXED,
            BOXED_TEXT,
            json!({"title": "Boxed warning", "state": st("2006-10-01", None)}),
        )
        .passage("boxed_v1", 0, BOXED_TEXT, v(103))
        .version(
            "paed_v1",
            PAEDIATRIC,
            PAED_TEXT,
            json!({"title": "Paediatric use",
                   "state": {"valid_from": "2011-10-01", "tier": "machine",
                             "flags": ["paediatric"],
                             "acl": {"allow": ["role:clinician"], "deny": []}},
                   "attrs": {"population": "paediatric"}}),
        )
        .passage("paed_v1", 0, PAED_TEXT, v(104))
        .version(
            "trial_v1",
            TRIAL,
            TRIAL_TEXT,
            json!({"evidence": [local_span("boxed_v1", BOXED_TEXT, "Perform regular monitoring of INR")?],
                   "state": st("1990-01-01", None)}),
        )
        .passage("trial_v1", 0, TRIAL_TEXT, v(105))
        .version(
            "trial2_v1",
            TRIAL2,
            TRIAL2_TEXT,
            json!({"evidence": [local_span("dosing_v1", DOSING_V1, "individualize warfarin dosing")?],
                   "state": st("1995-01-01", None)}),
        )
        .passage("trial2_v1", 0, TRIAL2_TEXT, v(106))
        .version(
            "eu_fr_v1",
            EU_LABEL,
            EU_FR_TEXT,
            json!({"variant": "fr", "title": "Posologie", "state": st("2012-01-01", None)}),
        )
        .passage("eu_fr_v1", 0, EU_FR_TEXT, v(107))
        .version(
            "eu_en_v1",
            EU_LABEL,
            EU_EN_TEXT,
            json!({"variant": "en", "title": "Posology", "state": st("2012-01-01", None)}),
        )
        .passage("eu_en_v1", 0, EU_EN_TEXT, v(108))
        .version(
            "formulary_v1",
            FORMULARY,
            FORMULARY_TEXT,
            json!({"state": st("2015-01-01", None)}),
        )
        .passage("formulary_v1", 0, FORMULARY_TEXT, v(109))
        .version(
            "old_guideline_v1",
            OLD_GUIDELINE,
            OLD_GUIDELINE_TEXT,
            json!({"state": st("2008-06-01", None)}),
        )
        .passage("old_guideline_v1", 0, OLD_GUIDELINE_TEXT, v(110));
    let ev_ci = b.span("boxed_v1", "Warfarin can cause major or fatal bleeding.");
    let ev_ix = b.span("trial_v1", "with increased bleeding");
    let ev_gl = b.span("trial_v1", "reduced stroke by 64 percent");
    let b = b
        .version(
            "ci_v1",
            CI,
            CI_TEXT,
            json!({"evidence": [ev_ci], "state": st("2006-10-01", None)}),
        )
        .passage("ci_v1", 0, CI_TEXT, v(111))
        .version(
            "ix_v1",
            INTERACTION,
            IX_TEXT,
            json!({"evidence": [ev_ix], "state": st("2006-10-01", None)}),
        )
        .passage("ix_v1", 0, IX_TEXT, v(112))
        .version(
            "guideline_v1",
            GUIDELINE,
            GUIDELINE_TEXT,
            json!({"title": "Anticoagulation in AF", "evidence": [ev_gl],
                   "state": st("2012-02-01", None)}),
        )
        .passage("guideline_v1", 0, GUIDELINE_TEXT, v(113));
    let ev_bw = b.span("boxed_v1", "WARNING: BLEEDING RISK.");
    let ev_ciw = b.span("ci_v1", "Warfarin is contraindicated in pregnancy");
    let ev_cisup = b.span("ci_v1", "high risk of thromboembolism");
    let ev_ixw = b.span("ix_v1", "Concomitant use of warfarin with aspirin");
    let ev_ixsup = b.span("ix_v1", "monitor INR closely");
    let ev_glsup = b.span("guideline_v1", "oral anticoagulation with warfarin");
    let ev_sup = b.span("guideline_v1", "Recommendation: in atrial fibrillation");
    let b = b
        .edge("e_part_dosing", "part_of", DOSING, PRODUCT, json!({}))
        .edge("e_part_boxed", "part_of", BOXED, PRODUCT, json!({}))
        .edge("e_part_paed", "part_of", PAEDIATRIC, PRODUCT, json!({}))
        .edge("e_contains", "contains", PRODUCT, WARFARIN, json!({}))
        .edge(
            "e_about_dosing",
            "about_substance",
            DOSING,
            WARFARIN,
            json!({}),
        )
        .edge(
            "e_about_boxed",
            "about_substance",
            BOXED,
            WARFARIN,
            json!({}),
        )
        .edge(
            "e_about_paed",
            "about_substance",
            PAEDIATRIC,
            WARFARIN,
            json!({}),
        )
        .edge(
            "e_about_eu",
            "about_substance",
            EU_LABEL,
            WARFARIN,
            json!({}),
        )
        .edge(
            "e_about_gl",
            "about_substance",
            GUIDELINE,
            WARFARIN,
            json!({}),
        )
        .edge(
            "e_about_trial",
            "about_substance",
            TRIAL,
            WARFARIN,
            json!({}),
        )
        .edge(
            "e_about_form",
            "about_substance",
            FORMULARY,
            WARFARIN,
            json!({}),
        )
        .edge("e_about_ci", "about_substance", CI, WARFARIN, json!({}))
        .edge(
            "e_about_ix",
            "about_substance",
            INTERACTION,
            WARFARIN,
            json!({}),
        )
        .edge("e_about_preg", "about_condition", CI, PREGNANCY, json!({}))
        .edge(
            "e_boxed",
            "boxed_warning_for",
            BOXED,
            WARFARIN,
            json!({"evidence": ev_bw}),
        )
        .edge(
            "e_ci_with",
            "contraindicated_with",
            CI,
            WARFARIN,
            json!({"evidence": ev_ciw}),
        )
        .edge(
            "e_ci_sup",
            "supported_by",
            CI,
            TRIAL,
            json!({"evidence": ev_cisup}),
        )
        .edge(
            "e_ix_with",
            "interacts_with",
            INTERACTION,
            ASPIRIN,
            json!({"evidence": ev_ixw}),
        )
        .edge(
            "e_ix_sup",
            "supported_by",
            INTERACTION,
            DOSING,
            json!({"evidence": ev_ixsup}),
        )
        .edge(
            "e_gl_sup",
            "supported_by",
            GUIDELINE,
            TRIAL,
            json!({"evidence": ev_glsup}),
        )
        .edge(
            "e_gl_sup_label",
            "supported_by",
            GUIDELINE,
            DOSING,
            json!({"evidence": ev_sup}),
        )
        .edge("e_restricts", "restricts", FORMULARY, PRODUCT, json!({}))
        .mention("m_inr", "dosing_v1", "warfarin", WARFARIN);
    Box::pin(db.commit(b)).await?;

    let b = db.batch();
    let ev_sup = b.span(
        "guideline_v1",
        "or a direct oral anticoagulant is recommended",
    );
    let ev_con = b.span("trial2_v1", "that was not replicated");
    let b = b
        .edge(
            "e_supersedes",
            "supersedes",
            GUIDELINE,
            OLD_GUIDELINE,
            json!({"evidence": ev_sup, "severity": 200, "state": st("2012-02-01", None)}),
        )
        .edge(
            "e_contradicts",
            "contradicts",
            GUIDELINE,
            TRIAL2,
            json!({"evidence": ev_con, "severity": 150, "state": st("2012-02-01", None)}),
        );
    Box::pin(db.commit(b)).await?;

    let b = db
        .batch()
        .node(COMM, "safety_communication", json!({"regulator": "fda"}))
        .version(
            "comm_v1",
            COMM,
            COMM_TEXT,
            json!({"title": "Safety communication", "state": st("2023-05-01", None)}),
        )
        .passage("comm_v1", 0, COMM_TEXT, v(114))
        .change("version", "dosing_v1", json!({"valid_to": "2020-01-01"}))
        .version(
            "dosing_v2",
            DOSING,
            DOSING_V2,
            json!({"title": "Dosage and administration", "state": st("2020-01-01", None),
                   "attrs": {"population": "adult"}}),
        )
        .passage(
            "dosing_v2",
            0,
            "Dosage and administration: individualize warfarin dosing",
            v(101),
        )
        .passage(
            "dosing_v2",
            1,
            "The usual initial dose is 5 mg once daily.",
            v(115),
        );
    let ev_wd = b.span("comm_v1", "the dosing section is withdrawn");
    let b = b.edge(
        "e_withdraws",
        "withdraws",
        COMM,
        DOSING,
        json!({"evidence": ev_wd, "severity": 220, "state": st("2023-05-01", None)}),
    );
    Box::pin(db.commit(b)).await?;

    let b = db
        .batch()
        .approve("edge", "e_boxed", None)
        .approve("edge", "e_withdraws", None);
    Box::pin(db.commit_as(b, &reviewer("bob"))).await?;
    let b = db
        .batch()
        .approve("edge", "e_boxed", None)
        .approve("edge", "e_withdraws", None)
        .change("edge", "e_boxed", json!({"lifecycle": "verified"}))
        .change("edge", "e_withdraws", json!({"lifecycle": "verified"}));
    Box::pin(db.commit_as(b, &reviewer("carol"))).await?;

    let b = db.batch().change(
        "version",
        "formulary_v1",
        json!({"acl": {"allow": ["role:clinician"], "deny": ["role:student"]}}),
    );
    Box::pin(db.commit(b)).await?;
    Ok(())
}
