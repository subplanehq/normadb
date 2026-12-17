//! The serde model of a Domain Pack document (spec 05).
//!
//! Every table rejects unknown keys, so a misspelt key is a schema error
//! rather than a silently ignored setting. Defaults follow spec 05.
//!
//! This is the *parsed* document. It is checked by
//! [`validate`](crate::validate::validate_definition) and wrapped with lookup
//! maps by [`DomainPack`](crate::DomainPack).

use std::collections::BTreeMap;
use std::fmt;

use serde::de::{self, Deserializer};
use serde::{Deserialize, Serialize, Serializer};

pub use normadb_types::{NodeClass, TargetType};

/// A whole Domain Pack document.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PackDefinition {
    /// `[pack]`: identity (spec 05 §1).
    pub pack: PackInfo,
    /// `[assertion]`: display name of the assertion day (spec 05 §3).
    #[serde(default, skip_serializing_if = "AssertionConfig::is_default")]
    pub assertion: AssertionConfig,
    /// `[[tier]]` (spec 05 §2).
    #[serde(default)]
    pub tier: Vec<TierDef>,
    /// `[[principal_class]]` (spec 05 §2).
    #[serde(default)]
    pub principal_class: Vec<PrincipalClassDef>,
    /// `[[flag]]` (spec 05 §2).
    #[serde(default)]
    pub flag: Vec<FlagDef>,
    /// `[[node_kind]]` (spec 05 §3).
    #[serde(default)]
    pub node_kind: Vec<NodeKindDef>,
    /// `[[edge_kind]]` (spec 05 §4).
    #[serde(default)]
    pub edge_kind: Vec<EdgeKindDef>,
    /// `[graph]` (spec 05 §5).
    #[serde(default)]
    pub graph: GraphConfig,
    /// `[[invariant]]` (spec 05 §6).
    #[serde(default)]
    pub invariant: Vec<InvariantDef>,
    /// `[[trigger]]` (spec 05 §7).
    #[serde(default)]
    pub trigger: Vec<TriggerDef>,
    /// `[[review_rule]]` (spec 05 §8).
    #[serde(default)]
    pub review_rule: Vec<ReviewRuleDef>,
    /// `[[facet]]` (spec 05 §9).
    #[serde(default)]
    pub facet: Vec<FacetDef>,
    /// `[[vector_space]]` (spec 05 §10.1).
    #[serde(default)]
    pub vector_space: Vec<VectorSpaceDef>,
    /// `[[pattern]]` (spec 05 §10.2).
    #[serde(default)]
    pub pattern: Vec<PatternDef>,
    /// `[[analyzer]]` (spec 05 §10.2).
    #[serde(default)]
    pub analyzer: Vec<AnalyzerDef>,
    /// `[[lexical_field]]` (spec 05 §10.3).
    #[serde(default)]
    pub lexical_field: Vec<LexicalFieldDef>,
    /// `[bm25]` (spec 05 §10.3).
    #[serde(default)]
    pub bm25: Bm25Config,
    /// `[rerank]` (spec 05 §10.4).
    #[serde(default)]
    pub rerank: RerankConfig,
    /// `[[closure_profile]]` (spec 05 §10.5).
    #[serde(default)]
    pub closure_profile: Vec<ClosureProfileDef>,
}

/// `[pack]`: the pack's identity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PackInfo {
    /// Pack identifier, for example `"legal"`.
    pub id: String,
    /// Semantic version, for example `"1.0.0"`.
    pub version: String,
    /// Free-form description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// The NormaDB format version the pack targets; must be `"0.1"`.
    pub normadb: String,
}

/// `[assertion]`: how clients name the assertion day (spec 05 §3).
///
/// Display only: requests, responses and canonical files always use
/// `asserted_at`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssertionConfig {
    /// Display name of `asserted_at`, for example `"published_at"`; matches
    /// the name rule of spec 05 §1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

impl AssertionConfig {
    /// Whether the table is absent or empty.
    #[must_use]
    #[inline]
    pub fn is_default(&self) -> bool {
        self.label.is_none()
    }
}

/// Whether a known `asserted_at` is mandatory for a node kind's versions or
/// an edge kind's edges (K8; spec 05 §3, §4).
#[derive(
    Copy, Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum AssertionRequirement {
    /// `asserted_at` may be unknown.
    #[default]
    Optional,
    /// `asserted_at` must be known on new items and on state changes that
    /// modify it.
    Required,
}

impl AssertionRequirement {
    /// Whether a known `asserted_at` is mandatory.
    #[must_use]
    #[inline]
    pub const fn is_required(self) -> bool {
        matches!(self, Self::Required)
    }
}

/// `[[tier]]`: a named verification level.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TierDef {
    /// Tier name.
    pub name: String,
    /// Order of the tier; higher is stronger. Never reused or changed.
    pub rank: u8,
}

/// `[[principal_class]]`: a class of reviewer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrincipalClassDef {
    /// Class name, for example `"human"`.
    pub name: String,
}

/// `[[flag]]`: a pack-declared state flag.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlagDef {
    /// Flag name.
    pub name: String,
    /// Bit in the 32-bit flag set; 8 to 31.
    pub bit: u8,
}

/// Whether versions of a node kind carry text.
#[derive(
    Copy, Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum TextRequirement {
    /// Text must be non-empty.
    #[default]
    Required,
    /// Text may be empty.
    Optional,
    /// Text must be empty.
    None,
}

/// `[[node_kind]]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeKindDef {
    /// Kind name.
    pub name: String,
    /// Node class.
    pub class: NodeClass,
    /// Authority level; higher outranks lower.
    pub authority: u16,
    /// Whether each version key of the kind has a resolution set, in which
    /// later-asserted versions supersede earlier ones (K9), and void
    /// versions are allowed. With `false`, every covering version is
    /// effective and void versions are rejected (K15). Default `true`; never
    /// changed on an existing kind.
    #[serde(default = "default_true")]
    pub supersession: bool,
    /// Whether versions of the kind need a known `asserted_at` (K8).
    #[serde(default)]
    pub assertion: AssertionRequirement,
    /// Text requirement.
    #[serde(default)]
    pub text: TextRequirement,
}

/// Whether an edge kind requires an evidence span.
#[derive(
    Copy, Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceRequirement {
    /// Every edge must carry evidence.
    Required,
    /// Evidence is optional.
    #[default]
    Optional,
}

/// `[[edge_kind]]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EdgeKindDef {
    /// Kind name.
    pub name: String,
    /// Permanent ordinal stored in graph entries.
    pub id: u16,
    /// Allowed source node kinds, or `"class:<class>"`.
    pub from: Vec<String>,
    /// Allowed target node kinds, or `"class:<class>"`.
    pub to: Vec<String>,
    /// Whether the kind weakens or overrides its target.
    #[serde(default)]
    pub negative: bool,
    /// Negative-treatment category, `0..64`; required iff `negative`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<u8>,
    /// Evidence requirement.
    #[serde(default)]
    pub evidence: EvidenceRequirement,
    /// Whether edges of the kind need a known `asserted_at` (K8).
    #[serde(default)]
    pub assertion: AssertionRequirement,
    /// Documentation of acyclicity; enforced through `acyclic` invariants.
    #[serde(default)]
    pub acyclic: bool,
    /// Documentation of severity values; keys are decimal `u8`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub severity_labels: BTreeMap<String, String>,
}

/// The prefix of a class reference in an edge kind's `from`/`to`.
pub const CLASS_PREFIX: &str = "class:";

/// One component of the graph priority tuple.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GraphPriorityComponent {
    /// `verified` before every other lifecycle state.
    VerifiedFirst,
    /// Higher tier rank first.
    TierDesc,
    /// Negative edge kinds first.
    NegativeFirst,
    /// Ascending edge kind `id`.
    Kind,
    /// Higher severity first.
    SeverityDesc,
    /// Higher neighbour authority first.
    AuthorityDesc,
    /// Later `valid_from` first.
    ValidFromDesc,
    /// Earlier `valid_from` first.
    ValidFromAsc,
    /// Later `asserted_at` first; unknown last (`NULLS LAST`).
    AssertedAtDesc,
    /// Earlier `asserted_at` first; unknown last (`NULLS LAST`).
    AssertedAtAsc,
}

/// `[graph]`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GraphConfig {
    /// The priority tuple, most significant first.
    #[serde(default)]
    pub priority: Vec<GraphPriorityComponent>,
}

/// Edge direction relative to a node.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    /// Edges pointing at the node.
    In,
    /// Edges leaving the node.
    Out,
}

/// The relation of an `authority_order` invariant.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthorityRelation {
    /// `authority(src) < authority(dst)`.
    SrcLtDst,
    /// `authority(src) <= authority(dst)`.
    SrcLeDst,
    /// `authority(src) >= authority(dst)`.
    SrcGeDst,
    /// `authority(src) > authority(dst)`.
    SrcGtDst,
}

impl AuthorityRelation {
    /// Whether the endpoint authority levels satisfy the relation.
    #[must_use]
    #[inline]
    pub const fn holds(self, src: u16, dst: u16) -> bool {
        match self {
            Self::SrcLtDst => src < dst,
            Self::SrcLeDst => src <= dst,
            Self::SrcGeDst => src >= dst,
            Self::SrcGtDst => src > dst,
        }
    }
}

/// The scope of a `cardinality` invariant.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CardinalityScope {
    /// At most `max` edges valid on any one day.
    AnyDay,
    /// At most `max` edges ever.
    Ever,
}

/// Which endpoint(s) an `edge_valid_within` invariant checks.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Endpoint {
    /// The source node.
    Src,
    /// The target node.
    Dst,
    /// Both endpoints.
    Both,
}

/// The scope of a `unique_attr` invariant.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UniqueScope {
    /// Unique among nodes of the same scope.
    Scope,
    /// Unique in the whole database.
    Database,
}

fn default_max_depth() -> u32 {
    16
}

/// `[[invariant]]`: one entry from the menu of spec 05 §6.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum InvariantDef {
    /// Adding an edge must not close a cycle of length up to `max_depth + 1`.
    Acyclic {
        /// Edge kinds that together must stay acyclic.
        edge_kinds: Vec<String>,
        /// Search depth; default 16.
        #[serde(default = "default_max_depth")]
        max_depth: u32,
    },
    /// Endpoint authority levels satisfy a relation.
    AuthorityOrder {
        /// Edge kind.
        edge_kind: String,
        /// Relation between source and target authority.
        relation: AuthorityRelation,
    },
    /// A node has at most `max` verified edges of a kind.
    Cardinality {
        /// Edge kind.
        edge_kind: String,
        /// Direction relative to the node.
        direction: Direction,
        /// Maximum count.
        max: u32,
        /// Counting scope.
        scope: CardinalityScope,
    },
    /// The edge's valid interval lies within the hull of days on which a
    /// non-void verified version of its endpoint is effective.
    EdgeValidWithin {
        /// Edge kind.
        edge_kind: String,
        /// Endpoint(s) checked.
        endpoint: Endpoint,
    },
    /// A version may become verified only with `min` verified edges.
    RequiredEdge {
        /// Node kind of the version.
        node_kind: String,
        /// Edge kind required.
        edge_kind: String,
        /// Direction relative to the node.
        direction: Direction,
        /// Minimum count.
        min: u32,
    },
    /// The listed attributes are present and non-empty.
    RequiredAttr {
        /// Node kind (exclusive with `edge_kind`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        node_kind: Option<String>,
        /// Edge kind (exclusive with `node_kind`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        edge_kind: Option<String>,
        /// Attribute keys.
        keys: Vec<String>,
    },
    /// No two nodes share the attribute value.
    UniqueAttr {
        /// Node kind.
        node_kind: String,
        /// Attribute key.
        key: String,
        /// Uniqueness scope.
        within: UniqueScope,
    },
}

impl InvariantDef {
    /// The `type` string of the invariant.
    #[must_use]
    pub const fn type_name(&self) -> &'static str {
        match self {
            Self::Acyclic { .. } => "acyclic",
            Self::AuthorityOrder { .. } => "authority_order",
            Self::Cardinality { .. } => "cardinality",
            Self::EdgeValidWithin { .. } => "edge_valid_within",
            Self::RequiredEdge { .. } => "required_edge",
            Self::RequiredAttr { .. } => "required_attr",
            Self::UniqueAttr { .. } => "unique_attr",
        }
    }
}

/// The event that fires a trigger.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerEvent {
    /// An edge of `edge_kind` became verified.
    EdgeVerified,
    /// An edge of `edge_kind` was retracted.
    EdgeRetracted,
    /// The set of days on which a verified, non-void version of
    /// `node_kind` is effective at unbounded cutoff shrank.
    VersionEnded,
    /// A version of `node_kind` was retracted.
    VersionRetracted,
}

impl TriggerEvent {
    /// Whether this is an edge event (needs `edge_kind` and `anchor`).
    #[must_use]
    #[inline]
    pub const fn is_edge_event(self) -> bool {
        matches!(self, Self::EdgeVerified | Self::EdgeRetracted)
    }
}

/// The anchor node of an edge event.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Anchor {
    /// The triggering edge's source.
    Src,
    /// The triggering edge's target.
    Dst,
}

/// When a selected edge qualifies.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerWhen {
    /// Always.
    Always,
    /// The selected edge's `valid_from` is before the event date.
    StartedBeforeEvent,
    /// The selected edge is valid on the event date.
    ValidAtEvent,
}

/// What a trigger selects around its anchor.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggerSelect {
    /// Edge kind to select.
    pub edge_kind: String,
    /// Direction relative to the anchor.
    pub direction: Direction,
    /// Qualifying condition.
    pub when: TriggerWhen,
}

/// What a trigger flags.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerTarget {
    /// The selected edges.
    Edges,
    /// The non-void verified versions of the selected edges' far
    /// endpoints that are effective at unbounded cutoff.
    FarVersions,
}

fn default_max_targets() -> u64 {
    1_000_000
}

/// `[[trigger]]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggerDef {
    /// Trigger name.
    pub name: String,
    /// Firing event.
    pub event: TriggerEvent,
    /// Edge kind, for edge events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edge_kind: Option<String>,
    /// Node kind, for version events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_kind: Option<String>,
    /// Anchor endpoint, for edge events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<Anchor>,
    /// Selection around the anchor.
    pub select: TriggerSelect,
    /// What is flagged.
    pub target: TriggerTarget,
    /// Flag set on the targets.
    pub set_flag: String,
    /// The commit is rejected if a firing exceeds this many targets.
    #[serde(default = "default_max_targets")]
    pub max_targets: u64,
}

/// `[[review_rule]]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReviewRuleDef {
    /// The kind of item the rule governs.
    pub entity: TargetType,
    /// Node kinds (versions, mentions) or edge kinds (edges); `None` = all.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kinds: Option<Vec<String>>,
    /// Node variants the rule matches; `None` = every variant (version rules only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variants: Option<Vec<String>>,
    /// The tier being granted; `None` = all.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<String>,
    /// Minimum approving reviews.
    pub min_approvals: u32,
    /// Approvals must come from distinct principals.
    #[serde(default = "default_true")]
    pub distinct_principals: bool,
    /// Principal classes whose approvals count; `None` = all.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_classes: Option<Vec<String>>,
    /// The producer may not approve.
    #[serde(default)]
    pub forbid_self_review: bool,
}

/// What a facet is read from.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FacetTarget {
    /// Node attributes.
    Node,
    /// Version attributes.
    Version,
}

/// `[[facet]]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FacetDef {
    /// Facet name.
    pub name: String,
    /// Attribute source.
    pub on: FacetTarget,
    /// Attribute key.
    pub key: String,
    /// Maximum distinct values.
    pub max_values: u32,
}

/// Vector similarity metric.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VectorMetric {
    /// Cosine similarity over unit vectors.
    Cosine,
    /// Raw dot product.
    Dot,
}

/// SQ8 clip of a vector space.
#[derive(Copy, Clone, Debug, PartialEq)]
pub enum ClipSpec {
    /// `4 / sqrt(dim)`; cosine spaces only.
    Auto,
    /// An explicit positive clip.
    Value(f32),
}

impl Serialize for ClipSpec {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Auto => s.serialize_str("auto"),
            Self::Value(v) => s.serialize_f32(*v),
        }
    }
}

impl<'de> Deserialize<'de> for ClipSpec {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl de::Visitor<'_> for V {
            type Value = ClipSpec;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("\"auto\" or a positive number")
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<ClipSpec, E> {
                if v == "auto" {
                    Ok(ClipSpec::Auto)
                } else {
                    Err(E::invalid_value(de::Unexpected::Str(v), &self))
                }
            }
            #[expect(
                clippy::cast_possible_truncation,
                reason = "narrowing to f32 is the documented SQ8 precision (spec 09 §5)"
            )]
            fn visit_f64<E: de::Error>(self, v: f64) -> Result<ClipSpec, E> {
                Ok(ClipSpec::Value(v as f32))
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<ClipSpec, E> {
                Ok(ClipSpec::Value(v as f32))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<ClipSpec, E> {
                Ok(ClipSpec::Value(v as f32))
            }
        }
        d.deserialize_any(V)
    }
}

/// `[[vector_space]]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VectorSpaceDef {
    /// Space name.
    pub name: String,
    /// Dimensions, 8 to 8192.
    pub dim: u32,
    /// Similarity metric.
    pub metric: VectorMetric,
    /// SQ8 clip.
    pub clip: ClipSpec,
}

impl VectorSpaceDef {
    /// The effective clip: `auto_clip(dim)` for `"auto"`.
    #[must_use]
    pub fn resolved_clip(&self) -> f32 {
        match self.clip {
            ClipSpec::Auto => normadb_arith::vector::auto_clip(self.dim),
            ClipSpec::Value(v) => v,
        }
    }
}

/// Normalization applied to an atomic pattern match.
#[derive(
    Copy, Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum PatternNormalize {
    /// Keep the match as is.
    #[default]
    None,
    /// Replace each run of white space by one space.
    CollapseSpace,
    /// Remove all white space.
    RemoveSpace,
}

/// `[[pattern]]`: an atomic pattern.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PatternDef {
    /// Pattern name.
    pub name: String,
    /// RE2-syntax regular expression, at most 1,024 bytes.
    pub regex: String,
    /// Match normalization.
    #[serde(default)]
    pub normalize: PatternNormalize,
}

/// `[[analyzer]]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnalyzerDef {
    /// Analyzer name.
    pub name: String,
    /// Registry tokenizer.
    pub tokenizer: String,
    /// Atomic patterns, by name.
    #[serde(default)]
    pub atomic: Vec<String>,
    /// Registry filters, in order.
    #[serde(default)]
    pub filters: Vec<String>,
}

/// What a lexical field indexes.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LexicalSource {
    /// Passage text.
    Passage,
    /// Version title.
    Title,
}

fn default_boost() -> u32 {
    100
}

/// `[[lexical_field]]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LexicalFieldDef {
    /// Field name.
    pub name: String,
    /// Indexed source.
    pub source: LexicalSource,
    /// Default analyzer.
    pub analyzer: String,
    /// Analyzer per version variant / query `lang`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub analyzer_by_variant: BTreeMap<String, String>,
    /// Field boost, at most 1000; default 100.
    #[serde(default = "default_boost")]
    pub boost: u32,
}

impl LexicalFieldDef {
    /// Every analyzer this field uses: the default first, then the variant
    /// analyzers in variant order.
    pub fn analyzers(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.analyzer.as_str())
            .chain(self.analyzer_by_variant.values().map(String::as_str))
    }

    /// The analyzer for a variant (or query language).
    #[must_use]
    #[inline]
    pub fn analyzer_for(&self, variant: &str) -> &str {
        self.analyzer_by_variant
            .get(variant)
            .map_or(self.analyzer.as_str(), String::as_str)
    }
}

/// `[bm25]`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bm25Config {
    /// `k1 × 1000`; at most 10,000; default 1200.
    #[serde(default = "default_k1_milli")]
    pub k1_milli: u32,
    /// `b × 1000`; at most 1,000; default 750.
    #[serde(default = "default_b_milli")]
    pub b_milli: u32,
}

fn default_k1_milli() -> u32 {
    1200
}

fn default_b_milli() -> u32 {
    750
}

impl Default for Bm25Config {
    fn default() -> Self {
        Self {
            k1_milli: default_k1_milli(),
            b_milli: default_b_milli(),
        }
    }
}

/// `[[rerank.authority]]`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthorityBonus {
    /// Authority level threshold.
    pub level: u16,
    /// Bonus added at or above `level`.
    pub bonus: i64,
}

/// `[[rerank.recency]]`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecencyBonus {
    /// Maximum age in days.
    pub max_age_days: u32,
    /// Bonus for versions at most this old.
    pub bonus: i64,
}

/// `[[rerank.flag]]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlagPenalty {
    /// Flag name (pack flag or `reverify_needed`).
    pub flag: String,
    /// Penalty subtracted when the flag is set.
    pub penalty: i64,
}

/// `[rerank.negative]`.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NegativePenalty {
    /// Penalty for traversable negative treatment.
    #[serde(default)]
    pub penalty: i64,
}

fn default_rrf_k() -> u32 {
    60
}

fn default_weight() -> i64 {
    1
}

/// `[rerank]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RerankConfig {
    /// RRF constant; default 60.
    #[serde(default = "default_rrf_k")]
    pub rrf_k: u32,
    /// Weight of every vector channel; default 1.
    #[serde(default = "default_weight")]
    pub vector_weight: i64,
    /// Weight of the lexical channel; default 1.
    #[serde(default = "default_weight")]
    pub lexical_weight: i64,
    /// Authority bonuses.
    #[serde(default)]
    pub authority: Vec<AuthorityBonus>,
    /// Recency bonuses.
    #[serde(default)]
    pub recency: Vec<RecencyBonus>,
    /// Flag penalties.
    #[serde(default)]
    pub flag: Vec<FlagPenalty>,
    /// Negative-treatment penalty.
    #[serde(default)]
    pub negative: NegativePenalty,
}

impl Default for RerankConfig {
    fn default() -> Self {
        Self {
            rrf_k: default_rrf_k(),
            vector_weight: default_weight(),
            lexical_weight: default_weight(),
            authority: Vec::new(),
            recency: Vec::new(),
            flag: Vec::new(),
            negative: NegativePenalty::default(),
        }
    }
}

impl RerankConfig {
    /// The bonus of the entry with the greatest `level` not above `level`,
    /// or 0 (spec 06 §5).
    #[must_use]
    pub fn authority_bonus(&self, level: u16) -> i64 {
        self.authority
            .iter()
            .filter(|a| a.level <= level)
            .max_by_key(|a| a.level)
            .map_or(0, |a| a.bonus)
    }

    /// The bonus of the entry with the smallest `max_age_days` not below
    /// `age_days`, or 0 (spec 06 §5). Negative ages get 0.
    #[must_use]
    pub fn recency_bonus(&self, age_days: i64) -> i64 {
        if age_days < 0 {
            return 0;
        }
        self.recency
            .iter()
            .filter(|r| i64::from(r.max_age_days) >= age_days)
            .min_by_key(|r| r.max_age_days)
            .map_or(0, |r| r.bonus)
    }
}

/// Which text a closure rule attaches.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExcerptMode {
    /// The last edge's `target_span`, else as `first_passage`.
    TargetSpan,
    /// The passage with `seq = 0`, else the first 4,096 bytes.
    FirstPassage,
    /// The whole text.
    Full,
}

/// One hop of a closure rule.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClosureStep {
    /// Edge kind followed.
    pub edge_kind: String,
    /// Direction relative to the current node.
    pub direction: Direction,
}
/// `[[closure_profile.rule]]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClosureRule {
    /// Rule name.
    pub name: String,
    /// Seed node kinds the rule applies to.
    pub seed_kinds: Vec<String>,
    /// One or two steps.
    pub steps: Vec<ClosureStep>,
    /// Maximum target nodes.
    pub limit: u32,
    /// Attached context is mandatory.
    #[serde(default)]
    pub required: bool,
    /// Excerpt mode.
    pub excerpt: ExcerptMode,
}
/// `[[closure_profile]]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClosureProfileDef {
    /// Profile name.
    pub name: String,
    /// Maximum attached nodes per response.
    pub max_nodes: u32,
    /// Negative treatments kept per seed.
    pub negative_per_seed: u32,
    /// Rules, in pack order.
    #[serde(default)]
    pub rule: Vec<ClosureRule>,
}
fn default_true() -> bool {
    true
}
