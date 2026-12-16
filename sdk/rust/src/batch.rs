//! Batches (spec 08 §6): open, add records (validated locally), upload as
//! chunked NDJSON, build or commit, and poll until the batch is
//! `committed` or `rejected`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::Method;
use serde::Serialize;
use serde_json::Value;

use crate::client::{Body, Transport};
use crate::error::{NormaClientError, Result};
use crate::spans::validate_span_bytes;
use normadb_protocol::{
    BatchState, BatchStatus, CommitOutcome, InputEdge, InputErasure, InputMention, InputNode,
    InputPassage, InputRedirect, InputResolution, InputReview, InputStateChange, InputTable,
    InputVector, InputVersion, ItemRef, PatchField, Source, StatePatchSet, TargetId, TargetType,
    Tx,
};

/// Options of a batch client.
#[derive(Clone, Debug)]
pub struct BatchOptions {
    /// Validate records locally (days, spans, refs, K13/K14/K15). Default true.
    pub validate: bool,
    /// Upper bound on the NDJSON body of one upload request. Default 8 MiB.
    pub max_upload_bytes: usize,
    /// Delay between status polls. Default 200 ms.
    pub poll_interval: Duration,
    /// Give up waiting after this long (the batch keeps going). Default 10 min.
    pub wait_timeout: Duration,
}

impl Default for BatchOptions {
    fn default() -> Self {
        Self {
            validate: true,
            max_upload_bytes: 8 * 1024 * 1024,
            poll_interval: Duration::from_millis(200),
            wait_timeout: Duration::from_secs(600),
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
enum RefKind {
    Version,
    Edge,
    Mention,
}

/// The refs used so far, one set per kind, so that lookups borrow a `&str`
/// instead of allocating a `(RefKind, String)` key.
#[derive(Clone, Debug, Default)]
struct RefSets {
    version: BTreeSet<String>,
    edge: BTreeSet<String>,
    mention: BTreeSet<String>,
}

impl RefSets {
    fn of(&self, kind: RefKind) -> &BTreeSet<String> {
        match kind {
            RefKind::Version => &self.version,
            RefKind::Edge => &self.edge,
            RefKind::Mention => &self.mention,
        }
    }

    fn contains(&self, kind: RefKind, r: &str) -> bool {
        self.of(kind).contains(r)
    }

    fn insert(&mut self, kind: RefKind, r: String) {
        let set = match kind {
            RefKind::Version => &mut self.version,
            RefKind::Edge => &mut self.edge,
            RefKind::Mention => &mut self.mention,
        };
        set.insert(r);
    }
}

/// A span whose version ref was not known yet when it was added.
#[derive(Clone, Debug)]
struct Deferred {
    table: InputTable,
    index: usize,
    what: String,
    reference: String,
    byte_start: u32,
    byte_len: u32,
}

/// Whether `s` is a `YYYY-MM-DD` day.
pub(crate) fn is_day(s: &str) -> bool {
    let Ok([y0, y1, y2, y3, b'-', m0, m1, b'-', d0, d1]) = <[u8; 10]>::try_from(s.as_bytes())
    else {
        return false;
    };
    if ![y0, y1, y2, y3, m0, m1, d0, d1]
        .iter()
        .all(u8::is_ascii_digit)
    {
        return false;
    }
    let two_ascii_digits = |hi: u8, lo: u8| (hi - b'0') * 10 + (lo - b'0');
    (1..=12).contains(&two_ascii_digits(m0, m1)) && (1..=31).contains(&two_ascii_digits(d0, d1))
}

/// Collects validation problems for one call.
#[derive(Default)]
struct Problems(Vec<String>);

impl Problems {
    fn push(&mut self, msg: impl Into<String>) {
        self.0.push(msg.into());
    }

    fn day(&mut self, at: &str, key: &str, v: Option<&str>) {
        if let Some(d) = v {
            if !is_day(d) {
                self.push(format!("{at}.{key} {d:?} must be a YYYY-MM-DD day"));
            }
        }
    }

    fn finish(self, what: &str) -> Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(NormaClientError::Validation(format!(
                "invalid {what}: {}",
                self.0.join("; ")
            )))
        }
    }
}

/// A batch being written. Records are validated as they are added and
/// buffered locally until [`flush`](Self::flush) (called by `commit` and
/// `build`).
#[derive(Debug)]
pub struct BatchClient {
    transport: Arc<Transport>,
    path: String,
    batch_id: String,
    opts: BatchOptions,
    pending: BTreeMap<InputTable, Vec<Value>>,
    counts: BTreeMap<InputTable, usize>,
    version_text: BTreeMap<String, Vec<u8>>,
    refs: RefSets,
    void_refs: BTreeSet<String>,
    deferred: Vec<Deferred>,
    auto_ref: u64,
    last_status: Option<BatchStatus>,
}

impl BatchClient {
    pub(crate) fn new(
        transport: Arc<Transport>,
        db_path: &str,
        batch_id: String,
        opts: BatchOptions,
    ) -> Self {
        Self {
            path: format!("{db_path}/batches/{batch_id}"),
            transport,
            batch_id,
            opts,
            pending: BTreeMap::new(),
            counts: BTreeMap::new(),
            version_text: BTreeMap::new(),
            refs: RefSets::default(),
            void_refs: BTreeSet::new(),
            deferred: Vec::new(),
            auto_ref: 0,
            last_status: None,
        }
    }

    /// The batch ID (also its idempotency key).
    #[must_use]
    #[inline]
    pub fn batch_id(&self) -> &str {
        &self.batch_id
    }

    /// The last status received, if any.
    #[must_use]
    #[inline]
    pub fn last_status(&self) -> Option<&BatchStatus> {
        self.last_status.as_ref()
    }

    /// Number of records added to each table (uploaded or pending).
    #[must_use]
    pub fn record_counts(&self) -> BTreeMap<&'static str, usize> {
        self.counts.iter().map(|(t, n)| (t.name(), *n)).collect()
    }

    /// Number of records not yet uploaded.
    #[must_use]
    pub fn pending_count(&self) -> usize {
        self.pending.values().map(Vec::len).sum()
    }

    /// The NDJSON lines pending for `table` (what `flush` would upload).
    ///
    /// # Errors
    ///
    /// `Json` if a record cannot be encoded.
    pub fn pending_ndjson(&self, table: InputTable) -> Result<String> {
        let mut out = Vec::new();
        for v in self.pending.get(&table).into_iter().flatten() {
            write_ndjson_line(&mut out, v)?;
        }
        String::from_utf8(out).map_err(|e| {
            NormaClientError::Json(<serde_json::Error as serde::ser::Error>::custom(e))
        })
    }

    fn index(&self, table: InputTable) -> usize {
        self.counts.get(&table).copied().unwrap_or(0)
    }

    fn push<T: Serialize>(&mut self, table: InputTable, row: T) -> Result<()> {
        let v = serde_json::to_value(&row)?;
        self.pending.entry(table).or_default().push(v);
        *self.counts.entry(table).or_default() += 1;
        Ok(())
    }

    fn fresh_ref(&mut self, prefix: &str, kind: RefKind) -> String {
        loop {
            self.auto_ref = self.auto_ref.wrapping_add(1);
            let r = format!("{prefix}{}", self.auto_ref);
            if !self.refs.contains(kind, &r) {
                return r;
            }
        }
    }

    fn check_ref(&self, p: &mut Problems, at: &str, kind: RefKind, r: &str) {
        if r.is_empty() {
            p.push(format!("{at}: ref must be a non-empty string"));
        } else if self.refs.contains(kind, r) {
            p.push(format!("{at}: duplicate ref {r:?}"));
        }
    }

    fn check_source(p: &mut Problems, at: &str, s: &Source) {
        if s.uri.is_empty() || s.producer.is_empty() {
            p.push(format!("{at}: source {{uri, producer}} is required"));
        }
    }

    /// Checks a span against a batch version's text, or defers it when the
    /// version ref is not known yet. Spans over existing IDs are checked by
    /// the server.
    #[expect(
        clippy::too_many_arguments,
        reason = "private helper; the arguments are the span and where it was found"
    )]
    fn check_span(
        &self,
        p: &mut Problems,
        deferred: &mut Vec<Deferred>,
        table: InputTable,
        index: usize,
        what: &str,
        version: &ItemRef,
        byte_start: u32,
        byte_len: u32,
    ) {
        let ItemRef::Ref { reference } = version else {
            return;
        };
        if reference.is_empty() {
            p.push(format!(
                "{}[{index}].{what}: ref must be non-empty",
                table.name()
            ));
            return;
        }
        match self.version_text.get(reference) {
            Some(bytes) => {
                if let Err(e) = validate_span_bytes(bytes, byte_start, byte_len) {
                    p.push(format!(
                        "span: {}[{index}].{what} (version {reference}): {e}",
                        table.name()
                    ));
                }
            }
            None => deferred.push(Deferred {
                table,
                index,
                what: what.to_owned(),
                reference: reference.clone(),
                byte_start,
                byte_len,
            }),
        }
    }

    /// Re-checks deferred spans; with `last`, any remaining problem
    /// (bad span or unknown ref) is an error.
    fn resolve_deferred(&mut self, last: bool) -> Result<()> {
        let mut p = Problems::default();
        let mut still = Vec::new();
        for d in std::mem::take(&mut self.deferred) {
            let err = match self.version_text.get(&d.reference) {
                Some(bytes) => match validate_span_bytes(bytes, d.byte_start, d.byte_len) {
                    Ok(()) => continue,
                    Err(e) => format!("(version {}): {e}", d.reference),
                },
                None => format!(": unknown version ref {:?}", d.reference),
            };
            p.push(format!(
                "span: {}[{}].{} {err}",
                d.table.name(),
                d.index,
                d.what
            ));
            still.push(d);
        }
        self.deferred = still;
        if last {
            p.finish("spans")
        } else {
            Ok(())
        }
    }

    /// Adds a `nodes` row.
    ///
    /// # Errors
    ///
    /// `Validation` without `uri` or `kind`.
    pub fn add_node(&mut self, node: InputNode) -> Result<()> {
        if self.opts.validate {
            let at = format!("nodes[{}]", self.index(InputTable::Nodes));
            let mut p = Problems::default();
            if node.uri.is_empty() {
                p.push(format!("{at}: uri is required"));
            }
            if node.kind.is_empty() {
                p.push(format!("{at}: kind is required"));
            }
            p.finish("nodes record")?;
        }
        self.push(InputTable::Nodes, node)
    }

    /// Adds `alias` to the node row for `uri` added earlier to this batch.
    ///
    /// # Errors
    ///
    /// `Validation` when no pending node row has that URI.
    pub fn add_alias(&mut self, uri: &str, alias: impl Into<String>) -> Result<()> {
        let alias = alias.into();
        if alias.is_empty() {
            return Err(NormaClientError::Validation(
                "alias must be non-empty".into(),
            ));
        }
        let row = self
            .pending
            .get_mut(&InputTable::Nodes)
            .into_iter()
            .flatten()
            .find(|v| v.get("uri").and_then(Value::as_str) == Some(uri))
            .ok_or_else(|| {
                NormaClientError::Validation(format!(
                    "add_alias: no pending node row for {uri:?} (add the node first)"
                ))
            })?;
        let obj = row
            .as_object_mut()
            .ok_or_else(|| NormaClientError::Validation("node row is not an object".into()))?;
        let aliases = obj
            .entry("aliases")
            .or_insert_with(|| Value::Array(Vec::new()));
        if let Value::Array(a) = aliases {
            a.push(Value::String(alias));
        }
        Ok(())
    }

    /// Adds a version and returns a reference to it, assigning a ref
    /// (`v<n>`) when it has none.
    ///
    /// # Errors
    ///
    /// `Validation` on a missing node/source/tier, a bad day, a duplicate
    /// ref, a bad evidence span, or (K15) a void version with text or
    /// evidence.
    pub fn add_version(&mut self, mut version: InputVersion) -> Result<ItemRef> {
        let r = match &version.reference {
            Some(r) => r.clone(),
            None => self.fresh_ref("v", RefKind::Version),
        };
        version.reference = Some(r.clone());
        let index = self.index(InputTable::Versions);
        let mut deferred = Vec::new();
        if self.opts.validate {
            let at = format!("versions[{index}]");
            let mut p = Problems::default();
            if version.node.is_empty() {
                p.push(format!("{at}: node (URI) is required"));
            }
            Self::check_source(&mut p, &at, &version.source);
            if version.state.tier.is_empty() {
                p.push(format!("{at}: state.tier is required"));
            }
            let st = &version.state;
            p.day(&at, "state.valid_from", st.valid_from.as_deref());
            p.day(&at, "state.valid_to", st.valid_to.as_deref());
            p.day(&at, "state.asserted_at", st.asserted_at.as_deref());
            if st.end_asserted_at.is_some() {
                p.push(format!("{at}.state: end_asserted_at is for edges only"));
            }
            if version.void {
                if version.text.as_deref().is_some_and(|t| !t.is_empty()) {
                    p.push(format!("K15: {at}: a void version has empty text"));
                }
                if !version.evidence.is_empty() {
                    p.push(format!("K15: {at}: a void version has no evidence"));
                }
            }
            self.check_ref(&mut p, &at, RefKind::Version, &r);
            for (j, s) in version.evidence.iter().enumerate() {
                self.check_span(
                    &mut p,
                    &mut deferred,
                    InputTable::Versions,
                    index,
                    &format!("evidence[{j}]"),
                    &s.version,
                    s.byte_start,
                    s.byte_len,
                );
            }
            p.finish("versions record")?;
        }
        self.push(InputTable::Versions, &version)?;
        self.refs.insert(RefKind::Version, r.clone());
        self.version_text
            .insert(r.clone(), version.text.unwrap_or_default().into_bytes());
        if version.void {
            self.void_refs.insert(r.clone());
        }
        self.deferred.extend(deferred);
        self.resolve_deferred(false)?;
        Ok(ItemRef::local(r))
    }

    /// Adds a void version (a repeal, annulment or suspension of its version
    /// key over its valid interval) and returns a reference to it. A void
    /// version has empty text and no passages, vectors or evidence (K15).
    ///
    /// # Errors
    ///
    /// As [`add_version`](Self::add_version).
    pub fn add_void_version(&mut self, mut version: InputVersion) -> Result<ItemRef> {
        version.void = true;
        self.add_version(version)
    }

    /// Adds a passage.
    ///
    /// # Errors
    ///
    /// `Validation` on a bad span, or (K15) a passage of a void version.
    pub fn add_passage(&mut self, passage: InputPassage) -> Result<()> {
        if self.opts.validate {
            let index = self.index(InputTable::Passages);
            let mut p = Problems::default();
            let mut deferred = Vec::new();
            if let Some(r) = passage.version.as_ref_str() {
                if self.void_refs.contains(r) {
                    p.push(format!(
                        "K15: passages[{index}]: void version {r:?} has no passages"
                    ));
                    return p.finish("passages record");
                }
            }
            self.check_span(
                &mut p,
                &mut deferred,
                InputTable::Passages,
                index,
                "span",
                &passage.version,
                passage.byte_start,
                passage.byte_len,
            );
            p.finish("passages record")?;
            self.deferred.extend(deferred);
        }
        self.push(InputTable::Passages, passage)
    }

    /// Attaches a vector for `space` to the pending passage `(version, seq)`
    /// added earlier to this batch.
    ///
    /// # Errors
    ///
    /// `Validation` when there is no such pending passage, the vector is
    /// empty, or (K15) the version is void.
    pub fn add_vector(
        &mut self,
        version: &ItemRef,
        seq: u32,
        space: impl Into<String>,
        vector: Vec<f32>,
    ) -> Result<()> {
        if vector.is_empty() || vector.iter().any(|x| !x.is_finite()) {
            return Err(NormaClientError::Validation(
                "add_vector: the vector must be non-empty and finite".into(),
            ));
        }
        if let Some(r) = version.as_ref_str() {
            if self.void_refs.contains(r) {
                return Err(NormaClientError::Validation(format!(
                    "K15: void version {r:?} has no vectors"
                )));
            }
        }
        let want_version = serde_json::to_value(version)?;
        let row = self
            .pending
            .get_mut(&InputTable::Passages)
            .into_iter()
            .flatten()
            .find(|v| {
                v.get("version") == Some(&want_version)
                    && v.get("seq").and_then(Value::as_u64) == Some(u64::from(seq))
            })
            .ok_or_else(|| {
                NormaClientError::Validation(format!(
                    "add_vector: no pending passage {want_version} seq {seq}"
                ))
            })?;
        let obj = row
            .as_object_mut()
            .ok_or_else(|| NormaClientError::Validation("passage row is not an object".into()))?;
        let vectors = obj
            .entry("vectors")
            .or_insert_with(|| Value::Object(serde_json::Map::new()));
        if let Value::Object(m) = vectors {
            m.insert(space.into(), serde_json::to_value(vector)?);
        }
        Ok(())
    }

    /// Adds a vector for a passage of a version committed earlier, in a
    /// space where the passage has no vector yet (the `vectors` table).
    ///
    /// # Errors
    ///
    /// `Validation` when the version ID is 0, the space is empty or the
    /// vector is empty or not finite.
    pub fn add_existing_passage_vector(&mut self, vector: InputVector) -> Result<()> {
        if vector.version == 0
            || vector.space.is_empty()
            || vector.vector.is_empty()
            || vector.vector.iter().any(|x| !x.is_finite())
        {
            return Err(NormaClientError::Validation(
                "vectors record: needs a version ID, a space and a non-empty finite vector".into(),
            ));
        }
        self.push(InputTable::Vectors, vector)
    }

    /// Adds an edge and returns its ref, assigning one (`e<n>`) when it has
    /// none.
    ///
    /// # Errors
    ///
    /// `Validation` on missing fields, a bad day, a bad span, or (K14) an
    /// `end_asserted_at` without a finite `valid_to` or before `asserted_at`.
    pub fn add_edge(&mut self, mut edge: InputEdge) -> Result<String> {
        let r = match &edge.reference {
            Some(r) => r.clone(),
            None => self.fresh_ref("e", RefKind::Edge),
        };
        edge.reference = Some(r.clone());
        let index = self.index(InputTable::Edges);
        let mut deferred = Vec::new();
        if self.opts.validate {
            let at = format!("edges[{index}]");
            let mut p = Problems::default();
            if edge.kind.is_empty() {
                p.push(format!("{at}: kind is required"));
            }
            if edge.src.is_empty() {
                p.push(format!("{at}: src (URI) is required"));
            }
            if edge.dst.is_some() == edge.dst_mention.is_some() {
                p.push(format!(
                    "{at}: exactly one of dst and dst_mention is required"
                ));
            }
            Self::check_source(&mut p, &at, &edge.source);
            let st = &edge.state;
            if st.tier.is_empty() {
                p.push(format!("{at}: state.tier is required"));
            }
            p.day(&at, "state.valid_from", st.valid_from.as_deref());
            p.day(&at, "state.valid_to", st.valid_to.as_deref());
            p.day(&at, "state.asserted_at", st.asserted_at.as_deref());
            p.day(&at, "state.end_asserted_at", st.end_asserted_at.as_deref());
            if let Some(end) = st.end_asserted_at.as_deref() {
                if st.valid_to.is_none() {
                    p.push(format!(
                        "K14: {at}.state: end_asserted_at needs a finite valid_to"
                    ));
                } else if let Some(a) = st.asserted_at.as_deref() {
                    if is_day(a) && is_day(end) && end < a {
                        p.push(format!(
                            "K14: {at}.state: end_asserted_at is before asserted_at"
                        ));
                    }
                }
            }
            self.check_ref(&mut p, &at, RefKind::Edge, &r);
            for (what, s) in [
                ("evidence", &edge.evidence),
                ("target_span", &edge.target_span),
            ] {
                if let Some(s) = s {
                    self.check_span(
                        &mut p,
                        &mut deferred,
                        InputTable::Edges,
                        index,
                        what,
                        &s.version,
                        s.byte_start,
                        s.byte_len,
                    );
                }
            }
            p.finish("edges record")?;
        }
        self.push(InputTable::Edges, edge)?;
        self.refs.insert(RefKind::Edge, r.clone());
        self.deferred.extend(deferred);
        Ok(r)
    }

    /// Adds a mention and returns its ref, assigning one (`m<n>`) when it
    /// has none.
    ///
    /// # Errors
    ///
    /// `Validation` on an empty surface, a duplicate ref or a bad span.
    pub fn add_mention(&mut self, mut mention: InputMention) -> Result<String> {
        let r = match &mention.reference {
            Some(r) => r.clone(),
            None => self.fresh_ref("m", RefKind::Mention),
        };
        mention.reference = Some(r.clone());
        let index = self.index(InputTable::Mentions);
        let mut deferred = Vec::new();
        if self.opts.validate {
            let at = format!("mentions[{index}]");
            let mut p = Problems::default();
            if mention.surface.is_empty() {
                p.push(format!("{at}: surface is required"));
            }
            Self::check_source(&mut p, &at, &mention.source);
            self.check_ref(&mut p, &at, RefKind::Mention, &r);
            self.check_span(
                &mut p,
                &mut deferred,
                InputTable::Mentions,
                index,
                "span",
                &mention.version,
                mention.byte_start,
                mention.byte_len,
            );
            p.finish("mentions record")?;
        }
        self.push(InputTable::Mentions, mention)?;
        self.refs.insert(RefKind::Mention, r.clone());
        self.deferred.extend(deferred);
        Ok(r)
    }

    /// Adds a `state_changes` row. `PatchField::Unset` fields of `set` keep
    /// their value; `PatchField::Null` is sent as `null`.
    ///
    /// # Errors
    ///
    /// `Validation` on a bad day, `end_asserted_at` on a non-edge, an empty
    /// `correction` (K13), or `end_asserted_at` with `valid_to: null` (K14).
    pub fn add_state_change(&mut self, change: InputStateChange) -> Result<()> {
        if self.opts.validate {
            let at = format!("state_changes[{}]", self.index(InputTable::StateChanges));
            let mut p = Problems::default();
            let s = &change.set;
            p.day(
                &at,
                "set.valid_from",
                s.valid_from.as_set().map(String::as_str),
            );
            p.day(&at, "set.valid_to", s.valid_to.as_set().map(String::as_str));
            p.day(
                &at,
                "set.asserted_at",
                s.asserted_at.as_set().map(String::as_str),
            );
            p.day(
                &at,
                "set.end_asserted_at",
                s.end_asserted_at.as_set().map(String::as_str),
            );
            if !s.end_asserted_at.is_unset() && change.target.target_type != TargetType::Edge {
                p.push(format!("{at}.set: end_asserted_at is for edges only"));
            }
            if s.end_asserted_at.as_set().is_some() && s.valid_to == PatchField::Null {
                p.push(format!(
                    "K14: {at}.set: end_asserted_at needs a finite valid_to"
                ));
            }
            if let (Some(end), Some(a)) = (s.end_asserted_at.as_set(), s.asserted_at.as_set()) {
                if is_day(end) && is_day(a) && end < a {
                    p.push(format!(
                        "K14: {at}.set: end_asserted_at is before asserted_at"
                    ));
                }
            }
            if change
                .correction
                .as_deref()
                .is_some_and(|c| c.trim().is_empty())
            {
                p.push(format!("K13: {at}: correction must be a non-empty string"));
            }
            p.finish("state_changes record")?;
        }
        self.push(InputTable::StateChanges, change)
    }

    /// Adds a `state_changes` row that changes time coordinates with a
    /// `correction` note, as K13 requires on an item whose `asserted_at`
    /// is known.
    ///
    /// # Errors
    ///
    /// `Validation` on an empty note, plus the checks of
    /// [`add_state_change`](Self::add_state_change).
    pub fn add_correction(
        &mut self,
        target: TargetId,
        set: StatePatchSet,
        correction: impl Into<String>,
        expect_tx: Option<Tx>,
    ) -> Result<()> {
        let note = correction.into();
        if note.trim().is_empty() {
            return Err(NormaClientError::Validation(
                "K13: a correction needs a non-empty note".into(),
            ));
        }
        self.add_state_change(InputStateChange {
            target,
            set,
            expect_tx,
            correction: Some(note),
        })
    }

    /// Adds a `reviews` row.
    ///
    /// # Errors
    ///
    /// `Validation` unless the target has exactly one of `id` and `ref`.
    pub fn add_review(&mut self, review: InputReview) -> Result<()> {
        if self.opts.validate && review.target.id.is_some() == review.target.reference.is_some() {
            return Err(NormaClientError::Validation(format!(
                "reviews[{}].target needs exactly one of id and ref",
                self.index(InputTable::Reviews)
            )));
        }
        self.push(InputTable::Reviews, review)
    }

    /// Adds an `erasures` row.
    ///
    /// # Errors
    ///
    /// `Validation` on an empty reason.
    pub fn add_erasure(&mut self, erasure: InputErasure) -> Result<()> {
        if self.opts.validate && erasure.reason.trim().is_empty() {
            return Err(NormaClientError::Validation(format!(
                "erasures[{}]: reason is required",
                self.index(InputTable::Erasures)
            )));
        }
        self.push(InputTable::Erasures, erasure)
    }

    /// Adds a `resolutions` row.
    ///
    /// # Errors
    ///
    /// `Json` if the row cannot be encoded.
    pub fn add_resolution(&mut self, resolution: InputResolution) -> Result<()> {
        self.push(InputTable::Resolutions, resolution)
    }

    /// Adds a `redirects` row.
    ///
    /// # Errors
    ///
    /// `Validation` on an empty node URI.
    pub fn add_redirect(&mut self, redirect: InputRedirect) -> Result<()> {
        if self.opts.validate && redirect.node.is_empty() {
            return Err(NormaClientError::Validation(
                "redirects: node (URI) is required".into(),
            ));
        }
        self.push(InputTable::Redirects, redirect)
    }

    /// Adds a raw, unvalidated row to `table` (sent as-is).
    ///
    /// # Errors
    ///
    /// `Validation` when `row` is not a JSON object.
    pub fn add_raw(&mut self, table: InputTable, row: Value) -> Result<()> {
        if !row.is_object() {
            return Err(NormaClientError::Validation(format!(
                "{}: a raw row must be a JSON object",
                table.name()
            )));
        }
        self.push(table, row)
    }

    /// Uploads every pending record, one or more NDJSON requests per table,
    /// in staging order. A failed upload keeps the unsent records, so
    /// `flush` can be retried.
    ///
    /// # Errors
    ///
    /// `Validation` when a deferred span is still invalid; API errors.
    pub async fn flush(&mut self) -> Result<()> {
        if self.opts.validate {
            self.resolve_deferred(true)?;
        }
        for table in InputTable::ALL {
            let Some(rows) = self.pending.remove(&table) else {
                continue;
            };
            let mut sent = 0usize;
            let mut chunk = Vec::new();
            let mut chunk_rows = 0usize;
            let mut line = Vec::new();
            let mut result = Ok(());
            for v in &rows {
                line.clear();
                write_ndjson_line(&mut line, v)?;
                if !chunk.is_empty()
                    && chunk.len().saturating_add(line.len()) > self.opts.max_upload_bytes
                {
                    if let Err(e) = self.upload(table, std::mem::take(&mut chunk)).await {
                        result = Err(e);
                        break;
                    }
                    sent += chunk_rows;
                    chunk_rows = 0;
                }
                chunk.extend_from_slice(&line);
                chunk_rows += 1;
            }
            if result.is_ok() && !chunk.is_empty() {
                result = self.upload(table, chunk).await;
                if result.is_ok() {
                    sent += chunk_rows;
                }
            }
            if let Err(e) = result {
                self.pending
                    .insert(table, rows.into_iter().skip(sent).collect());
                return Err(e);
            }
        }
        Ok(())
    }

    async fn upload(&self, table: InputTable, ndjson: Vec<u8>) -> Result<()> {
        self.transport
            .send(
                Method::PUT,
                &self.subpath(&["/records/", table.name()]),
                &[],
                Body::Raw {
                    bytes: ndjson,
                    content_type: "application/x-ndjson",
                },
            )
            .await?;
        Ok(())
    }

    /// The batch path followed by `parts`.
    fn subpath(&self, parts: &[&str]) -> String {
        let len = parts.iter().map(|p| p.len()).sum::<usize>();
        let mut out = String::with_capacity(self.path.len() + len);
        out.push_str(&self.path);
        for part in parts {
            out.push_str(part);
        }
        out
    }

    /// `GET /batches/{id}`.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn status(&mut self) -> Result<BatchStatus> {
        let s: BatchStatus = self
            .transport
            .json(Method::GET, &self.path, &[], Body::None)
            .await?;
        self.last_status = Some(s.clone());
        Ok(s)
    }

    /// Flushes, commits, and polls until the batch is `committed` or
    /// `rejected`, returning the final status without failing on a
    /// rejection. Committing a committed batch returns its result again.
    ///
    /// # Errors
    ///
    /// `Timeout` after `wait_timeout`; API errors.
    pub async fn commit_status(&mut self) -> Result<BatchStatus> {
        self.flush().await?;
        let first: BatchStatus = self
            .transport
            .json(
                Method::POST,
                &self.subpath(&["/commit"]),
                &[],
                Body::json(&serde_json::json!({}))?,
            )
            .await?;
        self.wait_for(first, |s| {
            matches!(s, BatchState::Committed | BatchState::Rejected)
        })
        .await
    }

    /// Flushes, commits and waits. `committed` → [`CommitOutcome`].
    ///
    /// # Errors
    ///
    /// `BatchRejected` with every violation when the batch is rejected;
    /// `Timeout`; API errors.
    pub async fn commit(&mut self) -> Result<CommitOutcome> {
        let s = self.commit_status().await?;
        outcome(s)
    }

    /// Flushes, then builds the batch without committing it (for an
    /// overlay, spec 08 §7) and waits for the build to finish.
    ///
    /// # Errors
    ///
    /// `Timeout`; API errors.
    pub async fn build(&mut self) -> Result<BatchStatus> {
        self.flush().await?;
        let first: BatchStatus = self
            .transport
            .json(
                Method::POST,
                &self.subpath(&["/build"]),
                &[],
                Body::json(&serde_json::json!({}))?,
            )
            .await?;
        self.wait_for(first, |s| {
            !matches!(s, BatchState::Queued | BatchState::Building)
        })
        .await
    }

    /// `DELETE /batches/{id}`: discards an uncommitted batch and drops the
    /// pending records.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn discard(&mut self) -> Result<()> {
        self.transport
            .send(Method::DELETE, &self.path, &[], Body::None)
            .await?;
        self.pending.clear();
        self.deferred.clear();
        Ok(())
    }

    async fn wait_for(
        &mut self,
        first: BatchStatus,
        done: impl Fn(BatchState) -> bool,
    ) -> Result<BatchStatus> {
        let deadline_unless_unbounded = Instant::now().checked_add(self.opts.wait_timeout);
        let mut s = first;
        self.last_status = Some(s.clone());
        while !done(s.state) {
            let next_poll = Instant::now().checked_add(self.opts.poll_interval);
            if deadline_unless_unbounded.is_some_and(|d| next_poll.is_none_or(|n| n > d)) {
                return Err(NormaClientError::Timeout(format!(
                    "batch {} still {:?} after {:?}",
                    self.batch_id, s.state, self.opts.wait_timeout
                )));
            }
            tokio::time::sleep(self.opts.poll_interval).await;
            s = self.status().await?;
        }
        Ok(s)
    }
}

/// Appends `v` as one NDJSON line (compact JSON and `\n`) to `buf`.
fn write_ndjson_line(buf: &mut Vec<u8>, v: &Value) -> Result<()> {
    serde_json::to_writer(&mut *buf, v)?;
    buf.push(b'\n');
    Ok(())
}

/// The outcome of a terminal status.
pub(crate) fn outcome(s: BatchStatus) -> Result<CommitOutcome> {
    match s.state {
        BatchState::Committed => Ok(CommitOutcome {
            tx: s.tx.ok_or_else(|| {
                NormaClientError::Validation(format!("committed batch {} has no tx", s.batch_id))
            })?,
            batch_id: s.batch_id,
            manifest_sha256: s.manifest_sha256,
            assigned: s.assigned,
            triggered: s.triggered,
        }),
        BatchState::Rejected
        | BatchState::Open
        | BatchState::Queued
        | BatchState::Building
        | BatchState::Built
        | BatchState::Committing
        | BatchState::Unknown => {
            let e = s.error.unwrap_or_default();
            Err(NormaClientError::BatchRejected {
                batch_id: s.batch_id,
                code: if e.code.is_empty() {
                    "rejected".into()
                } else {
                    e.code
                },
                message: if e.message.is_empty() {
                    "no error reported".into()
                } else {
                    e.message
                },
                details: e.details,
            })
        }
    }
}
