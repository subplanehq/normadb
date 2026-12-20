//! `ChangeSet`: the one pure write builder, validated locally as rows are
//! added. It feeds `db.mutate`, `db.drafts().create` and
//! `batch.add_changeset`.

use std::collections::{BTreeMap, BTreeSet};

use crate::error::{NormaError, Result};
use crate::validate::Problems;
use normadb_protocol::{
    InputEdge, InputErasure, InputMention, InputNode, InputPassage, InputRedirect, InputResolution,
    InputReview, InputSpan, InputState, InputVector, InputVersion, ItemRef, MutateRequest,
    MutateStateChange, MutateVersion, Source, StatePatchSet, TargetId, TargetType, Tx,
};

mod entry;

use entry::inline_passages;
pub use entry::{NodeEntry, VersionEntry};

macro_rules! local_ref {
    ($name:ident, $what:literal) => {
        #[doc = concat!("The local ref of ", $what, " added to a [`ChangeSet`].")]
        #[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(String);

        impl $name {
            /// The ref as sent.
            #[must_use]
            #[inline]
            pub fn as_str(&self) -> &str {
                &self.0
            }

            /// As an item reference (`{"ref": …}`).
            #[must_use]
            pub fn item(&self) -> ItemRef {
                ItemRef::local(self.0.clone())
            }
        }

        impl From<&$name> for ItemRef {
            fn from(r: &$name) -> Self {
                r.item()
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

local_ref!(VersionRef, "a version");
local_ref!(EdgeRef, "an edge");
local_ref!(MentionRef, "a mention");

impl VersionRef {
    /// The span `byte_start .. byte_start + byte_len` of this version.
    #[must_use]
    pub fn span(&self, byte_start: u32, byte_len: u32) -> InputSpan {
        InputSpan::new(self.item(), byte_start, byte_len)
    }
}

/// A set of writes built in memory, with no I/O: nodes, versions with
/// their passages, edges, mentions, state changes, reviews, resolutions,
/// redirects and erasures. Every row is checked when it is added: required
/// members, days, duplicate refs, UTF-8 spans (K4), correction notes
/// (K13), edge end bounds (K14) and void versions (K15). Spans that name a
/// version added later are checked by [`validate`](Self::validate), which
/// every network call runs first.
///
/// ```
/// use normadb_client::{chunk_paragraphs, ChangeSet, InputState, Source};
/// # fn main() -> normadb_client::Result<()> {
/// let text = "First paragraph.\n\nSecond one.";
/// let mut cs = ChangeSet::new("statute-extractor").producer_version("2.0");
/// cs.node("/us/ny/lab/s201", "statute_section", "us/ny")?;
/// let v = cs
///     .version("/us/ny/lab/s201", text, Source::new("https://gazette.example/201", "statute-extractor"),
///         InputState::tier("machine").valid_from("2019-01-01").asserted_at("2018-11-20"))?
///     .variant("en")
///     .passages(chunk_paragraphs(text))?;
/// assert_eq!(v.as_str(), "~v1");
/// assert_eq!(cs.request().versions[0].passages.len(), 2);
/// # Ok(()) }
/// ```
#[derive(Clone, Debug, PartialEq)]
pub struct ChangeSet {
    req: MutateRequest,
    versions: BTreeMap<String, usize>,
    edges: BTreeSet<String>,
    mentions: BTreeSet<String>,
    auto: u64,
}

impl ChangeSet {
    /// An empty change set written by `producer`.
    #[must_use]
    pub fn new(producer: impl Into<String>) -> Self {
        Self {
            req: MutateRequest {
                producer: Some(producer.into()),
                ..MutateRequest::default()
            },
            versions: BTreeMap::new(),
            edges: BTreeSet::new(),
            mentions: BTreeSet::new(),
            auto: 0,
        }
    }

    /// Sets the producer's version.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn producer_version(mut self, version: impl Into<String>) -> Self {
        self.req.producer_version = Some(version.into());
        self
    }

    /// Commits only while the head is still `tx`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expected_head_tx(mut self, tx: Tx) -> Self {
        self.req.expected_head_tx = Some(tx);
        self
    }

    /// The mutation as it will be sent.
    #[must_use]
    #[inline]
    pub fn request(&self) -> &MutateRequest {
        &self.req
    }

    /// Whether no row was added.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.req.row_count() == 0
    }

    fn fresh_ref(&mut self, prefix: char, taken: impl Fn(&Self, &str) -> bool) -> String {
        loop {
            self.auto = self.auto.wrapping_add(1);
            let r = format!("{AUTO_REF}{prefix}{}", self.auto);
            if !taken(self, &r) {
                return r;
            }
        }
    }

    /// The text of the version with local ref `r`, if it is in this set.
    pub(crate) fn version_text(&self, r: &str) -> Option<&[u8]> {
        let i = *self.versions.get(r)?;
        let v = &self.req.versions.get(i)?.version;
        Some(v.text.as_deref().unwrap_or_default().as_bytes())
    }

    fn is_void_ref(&self, version: &ItemRef) -> bool {
        version
            .as_ref_str()
            .and_then(|r| self.versions.get(r))
            .and_then(|&i| self.req.versions.get(i))
            .is_some_and(|v| v.version.void)
    }

    /// K4 on a span over a version of this set; a span over an existing
    /// ID, or a ref not added yet, is left to [`validate`](Self::validate)
    /// and the server.
    fn known_span(&self, p: &mut Problems, at: &str, version: &ItemRef, start: u32, len: u32) {
        if let Some(text) = version.as_ref_str().and_then(|r| self.version_text(r)) {
            p.span(at, text, start, len);
        }
    }

    /// Adds a node.
    ///
    /// # Errors
    ///
    /// `invalid_request` without a URI or kind.
    pub fn node(
        &mut self,
        uri: impl Into<String>,
        kind: impl Into<String>,
        scope: impl Into<String>,
    ) -> Result<NodeEntry<'_>> {
        self.push_node(InputNode::new(uri, kind, scope))?;
        let index = self.req.nodes.len() - 1;
        Ok(NodeEntry {
            node: &mut self.req.nodes[index],
        })
    }

    fn push_node(&mut self, node: InputNode) -> Result<()> {
        let at = format!("nodes[{}]", self.req.nodes.len());
        let mut p = Problems::default();
        p.require(!node.uri.is_empty(), &at, "uri");
        p.require(!node.kind.is_empty(), &at, "kind");
        p.finish("node")?;
        self.req.nodes.push(node);
        Ok(())
    }

    /// Adds a version of node `node` with `text`, under local ref `~v<n>`
    /// (rename it with [`VersionEntry::with_ref`]).
    ///
    /// # Errors
    ///
    /// `invalid_request` on a missing node, source or tier or a bad day;
    /// `invariant_violation` (K14) for `end_asserted_at` on a version.
    pub fn version(
        &mut self,
        node: impl Into<String>,
        text: impl Into<String>,
        source: Source,
        state: InputState,
    ) -> Result<VersionEntry<'_>> {
        self.add_version(InputVersion::new(node, text, source, state))
    }

    /// Adds a void version (a repeal, annulment or suspension of its
    /// version key over its valid interval): no text, passages or evidence
    /// (K15).
    ///
    /// # Errors
    ///
    /// As [`version`](Self::version).
    pub fn void_version(
        &mut self,
        node: impl Into<String>,
        source: Source,
        state: InputState,
    ) -> Result<VersionEntry<'_>> {
        self.add_version(InputVersion::void(node, source, state))
    }

    fn add_version(&mut self, version: InputVersion) -> Result<VersionEntry<'_>> {
        let r = self.fresh_ref('v', |cs, r| cs.versions.contains_key(r));
        self.push_version(MutateVersion::from(version.with_ref(r)))?;
        let index = self.req.versions.len() - 1;
        Ok(VersionEntry { cs: self, index })
    }

    /// Checks and adds a version with its inline passages.
    fn push_version(&mut self, v: MutateVersion) -> Result<VersionRef> {
        let index = self.req.versions.len();
        let at = format!("versions[{index}]");
        let mut p = Problems::default();
        let r = v.version.reference.clone().unwrap_or_default();
        self.check_version_ref(&mut p, &at, &r, None);
        let iv = &v.version;
        p.require(!iv.node.is_empty(), &at, "node (URI)");
        source(&mut p, &at, &iv.source);
        state(&mut p, &at, &iv.state, false);
        if iv.void {
            if iv.text.as_deref().is_some_and(|t| !t.is_empty()) {
                p.push("K15", format!("{at}: a void version has empty text"));
            }
            if !iv.evidence.is_empty() {
                p.push("K15", format!("{at}: a void version has no evidence"));
            }
            if !v.passages.is_empty() {
                p.push("K15", format!("{at}: a void version has no passages"));
            }
        }
        let text = iv.text.as_deref().unwrap_or_default().as_bytes();
        for (j, s) in iv.evidence.iter().enumerate() {
            if s.version.as_ref_str() == Some(r.as_str()) {
                p.span(
                    &format!("{at}.evidence[{j}]"),
                    text,
                    s.byte_start,
                    s.byte_len,
                );
            } else {
                self.known_span(
                    &mut p,
                    &format!("{at}.evidence[{j}]"),
                    &s.version,
                    s.byte_start,
                    s.byte_len,
                );
            }
        }
        inline_passages(&mut p, &at, text, &v.passages);
        p.finish("version")?;
        self.versions.insert(r.clone(), index);
        self.req.versions.push(v);
        Ok(VersionRef(r))
    }

    fn check_version_ref(&self, p: &mut Problems, at: &str, r: &str, own: Option<usize>) {
        if r.is_empty() {
            p.push("required", format!("{at}: ref must be non-empty"));
        } else if self.versions.get(r).is_some_and(|&i| Some(i) != own) {
            p.push("duplicate_ref", format!("{at}: duplicate ref {r:?}"));
        }
    }

    /// Adds a passage row, over a version of this set or an existing one.
    ///
    /// # Errors
    ///
    /// `invariant_violation` for a span off character boundaries or past
    /// the text (K4) or a passage of a void version (K15).
    pub fn passage(&mut self, passage: InputPassage) -> Result<()> {
        let at = format!("passages[{}]", self.req.passages.len());
        let mut p = Problems::default();
        if self.is_void_ref(&passage.version) {
            p.push("K15", format!("{at}: a void version has no passages"));
        }
        vectors(&mut p, &at, passage.vectors.values());
        self.known_span(
            &mut p,
            &at,
            &passage.version,
            passage.byte_start,
            passage.byte_len,
        );
        p.finish("passage")?;
        self.req.passages.push(passage);
        Ok(())
    }

    /// Adds a vector for a passage of an existing version, in a space where
    /// it has none yet.
    ///
    /// # Errors
    ///
    /// `invalid_request` without a version ID or space, or for an empty or
    /// non-finite vector.
    pub fn vector(&mut self, vector: InputVector) -> Result<()> {
        let at = format!("vectors[{}]", self.req.vectors.len());
        let mut p = Problems::default();
        p.require(vector.version != 0, &at, "version (ID)");
        p.require(!vector.space.is_empty(), &at, "space");
        vectors(&mut p, &at, [&vector.vector]);
        p.finish("vector")?;
        self.req.vectors.push(vector);
        Ok(())
    }

    /// Adds an edge, under its ref or a new `~e<n>`; a caller-chosen ref may not start with `~`.
    ///
    /// # Errors
    ///
    /// `invalid_request` on missing members, a bad day or a duplicate ref;
    /// `invariant_violation` for a bad span (K4) or an `end_asserted_at`
    /// without a finite `valid_to` or before `asserted_at` (K14).
    pub fn edge(&mut self, edge: InputEdge) -> Result<EdgeRef> {
        caller_ref(edge.reference.as_deref())?;
        self.push_edge(edge)
    }

    fn push_edge(&mut self, mut edge: InputEdge) -> Result<EdgeRef> {
        let r = match edge.reference.take() {
            Some(r) => r,
            None => self.fresh_ref('e', |cs, r| cs.edges.contains(r)),
        };
        let at = format!("edges[{}]", self.req.edges.len());
        let mut p = Problems::default();
        local(&mut p, &at, &r, self.edges.contains(&r));
        p.require(!edge.kind.is_empty(), &at, "kind");
        p.require(!edge.src.is_empty(), &at, "src (URI)");
        if edge.dst.is_some() == edge.dst_mention.is_some() {
            p.push(
                "required",
                format!("{at}: exactly one of dst and dst_mention is required"),
            );
        }
        source(&mut p, &at, &edge.source);
        state(&mut p, &at, &edge.state, true);
        for (what, s) in [
            ("evidence", &edge.evidence),
            ("target_span", &edge.target_span),
        ] {
            if let Some(s) = s {
                self.known_span(
                    &mut p,
                    &format!("{at}.{what}"),
                    &s.version,
                    s.byte_start,
                    s.byte_len,
                );
            }
        }
        p.finish("edge")?;
        edge.reference = Some(r.clone());
        self.edges.insert(r.clone());
        self.req.edges.push(edge);
        Ok(EdgeRef(r))
    }

    /// Adds a mention, under its ref or a new `~m<n>`; a caller-chosen ref may not start with `~`.
    ///
    /// # Errors
    ///
    /// `invalid_request` on an empty surface, a missing source or a
    /// duplicate ref; `invariant_violation` for a bad span (K4).
    pub fn mention(&mut self, mention: InputMention) -> Result<MentionRef> {
        caller_ref(mention.reference.as_deref())?;
        self.push_mention(mention)
    }

    fn push_mention(&mut self, mut mention: InputMention) -> Result<MentionRef> {
        let r = match mention.reference.take() {
            Some(r) => r,
            None => self.fresh_ref('m', |cs, r| cs.mentions.contains(r)),
        };
        let at = format!("mentions[{}]", self.req.mentions.len());
        let mut p = Problems::default();
        local(&mut p, &at, &r, self.mentions.contains(&r));
        p.require(!mention.surface.is_empty(), &at, "surface");
        source(&mut p, &at, &mention.source);
        self.known_span(
            &mut p,
            &at,
            &mention.version,
            mention.byte_start,
            mention.byte_len,
        );
        p.finish("mention")?;
        mention.reference = Some(r.clone());
        self.mentions.insert(r.clone());
        self.req.mentions.push(mention);
        Ok(MentionRef(r))
    }

    /// Adds a state change. `PatchField::Unset` members of `set` keep their
    /// value; `PatchField::Null` is sent as `null`.
    ///
    /// # Errors
    ///
    /// `invalid_request` on a bad day; `invariant_violation` for an empty
    /// `correction` (K13) or a bad `end_asserted_at` (K14).
    pub fn state_change(&mut self, change: impl Into<MutateStateChange>) -> Result<()> {
        let change = change.into();
        let at = format!("state_changes[{}]", self.req.state_changes.len());
        let mut p = Problems::default();
        let c = &change.change;
        p.patch(
            &at,
            &c.set,
            c.correction.as_deref(),
            c.target.target_type == TargetType::Edge,
        );
        p.finish("state change")?;
        self.req.state_changes.push(change);
        Ok(())
    }

    /// Adds a state change of time coordinates with the `correction` note
    /// K13 requires on an item whose `asserted_at` is known.
    ///
    /// # Errors
    ///
    /// `invariant_violation` for an empty note (K13), plus the checks of
    /// [`state_change`](Self::state_change).
    pub fn correction(
        &mut self,
        target: TargetId,
        set: StatePatchSet,
        note: impl Into<String>,
    ) -> Result<()> {
        let mut change = normadb_protocol::InputStateChange::new(target, set);
        change.correction = Some(note.into());
        self.state_change(change)
    }

    /// Adds a review.
    ///
    /// # Errors
    ///
    /// `invalid_request` unless the target has exactly one of `id` and
    /// `ref`.
    pub fn review(&mut self, review: InputReview) -> Result<()> {
        if review.target.id.is_some() == review.target.reference.is_some() {
            return Err(NormaError::invalid(format!(
                "reviews[{}].target needs exactly one of id and ref",
                self.req.reviews.len()
            )));
        }
        self.req.reviews.push(review);
        Ok(())
    }

    /// Adds a mention resolution.
    ///
    /// # Errors
    ///
    /// None today; kept fallible like every other row.
    pub fn resolution(&mut self, resolution: InputResolution) -> Result<()> {
        self.req.resolutions.push(resolution);
        Ok(())
    }

    /// Adds a redirect.
    ///
    /// # Errors
    ///
    /// `invalid_request` on an empty node URI.
    pub fn redirect(&mut self, redirect: InputRedirect) -> Result<()> {
        if redirect.node.is_empty() {
            return Err(NormaError::invalid("redirects: node (URI) is required"));
        }
        self.req.redirects.push(redirect);
        Ok(())
    }

    /// Adds an erasure.
    ///
    /// # Errors
    ///
    /// `invalid_request` on an empty reason.
    pub fn erasure(&mut self, erasure: InputErasure) -> Result<()> {
        if erasure.reason.trim().is_empty() {
            return Err(NormaError::invalid(format!(
                "erasures[{}]: reason is required",
                self.req.erasures.len()
            )));
        }
        self.req.erasures.push(erasure);
        Ok(())
    }

    /// The checks that need the whole set: it adds some row, and every span
    /// over a local ref names a version of the set and lies on its UTF-8
    /// character boundaries (K4).
    ///
    /// # Errors
    ///
    /// `invalid_request` for an empty set or an unknown ref;
    /// `invariant_violation` for a bad span.
    pub fn validate(&self) -> Result<()> {
        if self.is_empty() {
            return Err(NormaError::invalid("the change set adds no row"));
        }
        self.span_problems(|r| self.version_text(r))
            .finish("change set")
    }

    /// Every span over a local ref checked against `text_of`.
    pub(crate) fn span_problems<'t>(
        &'t self,
        text_of: impl Fn(&str) -> Option<&'t [u8]>,
    ) -> Problems {
        let mut p = Problems::default();
        let mut check = |at: String, s: &ItemRef, start: u32, len: u32| {
            let Some(r) = s.as_ref_str() else { return };
            match text_of(r) {
                Some(text) => p.span(&at, text, start, len),
                None => p.push("unknown_ref", format!("{at}: unknown version ref {r:?}")),
            }
        };
        for (i, v) in self.req.versions.iter().enumerate() {
            for (j, s) in v.version.evidence.iter().enumerate() {
                check(
                    format!("versions[{i}].evidence[{j}]"),
                    &s.version,
                    s.byte_start,
                    s.byte_len,
                );
            }
        }
        for (i, x) in self.req.passages.iter().enumerate() {
            check(
                format!("passages[{i}]"),
                &x.version,
                x.byte_start,
                x.byte_len,
            );
        }
        for (i, e) in self.req.edges.iter().enumerate() {
            for (what, s) in [("evidence", &e.evidence), ("target_span", &e.target_span)] {
                if let Some(s) = s {
                    check(
                        format!("edges[{i}].{what}"),
                        &s.version,
                        s.byte_start,
                        s.byte_len,
                    );
                }
            }
        }
        for (i, m) in self.req.mentions.iter().enumerate() {
            check(
                format!("mentions[{i}]"),
                &m.version,
                m.byte_start,
                m.byte_len,
            );
        }
        p
    }
}

impl TryFrom<MutateRequest> for ChangeSet {
    type Error = NormaError;

    /// Re-checks every row of a mutation (e.g. a draft's payload). An
    /// idempotency key in the body is dropped: it is an option of the
    /// call that sends the set.
    fn try_from(req: MutateRequest) -> Result<Self> {
        let mut cs = Self {
            req: MutateRequest {
                producer: req.producer,
                producer_version: req.producer_version,
                expected_head_tx: req.expected_head_tx,
                ..MutateRequest::default()
            },
            versions: BTreeMap::new(),
            edges: BTreeSet::new(),
            mentions: BTreeSet::new(),
            auto: 0,
        };
        for x in req.nodes {
            cs.push_node(x)?;
        }
        for mut v in req.versions {
            if v.version.reference.is_none() {
                let r = cs.fresh_ref('v', |cs, r| cs.versions.contains_key(r));
                v.version.reference = Some(r);
            }
            cs.push_version(v)?;
        }
        for x in req.passages {
            cs.passage(x)?;
        }
        for x in req.vectors {
            cs.vector(x)?;
        }
        for x in req.edges {
            cs.push_edge(x)?;
        }
        for x in req.mentions {
            cs.push_mention(x)?;
        }
        for x in req.state_changes {
            cs.state_change(x)?;
        }
        for x in req.reviews {
            cs.review(x)?;
        }
        for x in req.resolutions {
            cs.resolution(x)?;
        }
        for x in req.redirects {
            cs.redirect(x)?;
        }
        for x in req.erasures {
            cs.erasure(x)?;
        }
        cs.validate()?;
        Ok(cs)
    }
}

/// The prefix of generated refs, which caller-chosen refs may not use.
const AUTO_REF: char = '~';

/// Rejects a caller-chosen ref in the generated-ref namespace.
fn caller_ref(r: Option<&str>) -> Result<()> {
    match r {
        Some(r) if r.starts_with(AUTO_REF) => Err(NormaError::invalid(format!(
            "ref {r:?}: refs starting with \"{AUTO_REF}\" are reserved for generated refs"
        ))
        .at_param("ref")),
        _ => Ok(()),
    }
}

fn local(p: &mut Problems, at: &str, r: &str, taken: bool) {
    if r.is_empty() {
        p.push("required", format!("{at}: ref must be non-empty"));
    } else if taken {
        p.push("duplicate_ref", format!("{at}: duplicate ref {r:?}"));
    }
}

fn source(p: &mut Problems, at: &str, s: &Source) {
    p.require(
        !s.uri.is_empty() && !s.producer.is_empty(),
        at,
        "source {uri, producer}",
    );
}

fn state(p: &mut Problems, at: &str, st: &InputState, is_edge: bool) {
    p.require(!st.tier.is_empty(), at, "state.tier");
    p.day(at, "state.valid_from", st.valid_from.as_deref());
    p.day(at, "state.valid_to", st.valid_to.as_deref());
    p.day(at, "state.asserted_at", st.asserted_at.as_deref());
    p.day(at, "state.end_asserted_at", st.end_asserted_at.as_deref());
    let Some(end) = st.end_asserted_at.as_deref() else {
        return;
    };
    if !is_edge {
        p.push(
            "K14",
            format!("{at}.state: end_asserted_at is for edges only"),
        );
    } else if st.valid_to.is_none() {
        p.push(
            "K14",
            format!("{at}.state: end_asserted_at needs a finite valid_to"),
        );
    } else if st
        .asserted_at
        .as_deref()
        .is_some_and(|a| crate::validate::is_day(a) && crate::validate::is_day(end) && end < a)
    {
        p.push(
            "K14",
            format!("{at}.state: end_asserted_at is before asserted_at"),
        );
    }
}

fn vectors<'v>(p: &mut Problems, at: &str, vs: impl IntoIterator<Item = &'v Vec<f32>>) {
    if vs
        .into_iter()
        .any(|v| v.is_empty() || v.iter().any(|x| !x.is_finite()))
    {
        p.push(
            "vector",
            format!("{at}: a vector must be non-empty and finite"),
        );
    }
}
