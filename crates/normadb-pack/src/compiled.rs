//! The compiled, validated pack: [`DomainPack`].
//!
//! A `DomainPack` holds the validated [`PackDefinition`], its pack hash, the
//! TOML text it was parsed from, its compiled analyzers, and O(1) lookup maps
//! used by the committer, the sidecar builders and the query engine. It also
//! owns the single implementation of the graph priority order (spec 05 §5),
//! shared by `normadb-sidecar` (which sorts adjacency slices) and
//! `normadb-query` (which merges them across segments).

use std::cmp::Ordering;
#[expect(
    clippy::disallowed_types,
    reason = "O(1) pack lookup tables; iteration order never affects output"
)]
use std::collections::{BTreeMap, BTreeSet, HashMap};

use normadb_types::{Assertion, Day, Lifecycle, NormaError, Result, Sha256, TargetType};

use crate::analyzers::{CompiledAnalyzer, CompiledPattern};
use crate::hash;
use crate::model::{
    AnalyzerDef, ClosureProfileDef, EdgeKindDef, FacetDef, FacetTarget, GraphPriorityComponent,
    LexicalFieldDef, NodeKindDef, PackDefinition, PatternDef, ReviewRuleDef, TierDef,
    VectorSpaceDef,
};
use crate::schema::{NodeKindIndex, REVERIFY_NEEDED, REVERIFY_NEEDED_BIT};
use crate::validate::validate_definition;

/// A parsed, validated and indexed Domain Pack.
#[derive(Clone, Debug)]
#[expect(
    clippy::disallowed_types,
    reason = "O(1) pack lookup tables; iteration order never affects output"
)]
pub struct DomainPack {
    def: PackDefinition,
    hash: Sha256,
    toml: String,
    node_kind_by_name: HashMap<String, usize>,
    edge_kind_by_name: HashMap<String, usize>,
    edge_kind_by_id: HashMap<u16, usize>,
    tier_by_name: HashMap<String, u8>,
    tier_by_rank: HashMap<u8, usize>,
    flag_bit_by_name: HashMap<String, u8>,
    /// Flag name per bit of the 32-bit flag set (built-in and declared).
    flag_name_by_bit: [Option<Box<str>>; FLAG_BITS],
    /// Mask of every known flag, precomputed for the committer's hot check.
    known_flags_mask: u32,
    /// Bitset over edge kind `id`s: bit `id` set iff the kind is negative.
    /// Read on every `negative_first` priority comparison, so it avoids a
    /// hash lookup there.
    negative_kind_ids: Box<[u64]>,
    facet_by_name: HashMap<String, usize>,
    vector_space_by_name: HashMap<String, usize>,
    lexical_field_by_name: HashMap<String, usize>,
    analyzer_by_name: HashMap<String, usize>,
    pattern_by_name: HashMap<String, usize>,
    /// The compiled analyzers, in declaration order.
    analyzers: Vec<CompiledAnalyzer>,
    closure_profile_by_name: HashMap<String, usize>,
    principal_classes: BTreeSet<String>,
    /// Per edge kind (by position): admitted source / target node kinds.
    edge_src: Vec<BTreeSet<usize>>,
    edge_dst: Vec<BTreeSet<usize>>,
}

impl PartialEq for DomainPack {
    /// Two packs are equal when their pack hashes are equal.
    fn eq(&self, other: &Self) -> bool {
        self.hash == other.hash
    }
}

impl Eq for DomainPack {}

/// Number of bits in the flag set (spec 05 §2).
const FLAG_BITS: usize = 32;

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<DomainPack>();
    assert_send_sync::<GraphPriorityInput>();
    assert_send_sync::<GraphPriorityKey>();
};

impl DomainPack {
    /// Parses, validates and compiles pack TOML text.
    ///
    /// Errors are `invalid_request`: a TOML syntax error, a schema error
    /// (unknown key, wrong type), or every semantic violation found.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a TOML syntax error, a schema error, or the full
    /// list of semantic violations.
    pub fn parse(toml_text: &str) -> Result<Self> {
        let table = hash::parse_toml(toml_text)?;
        let hash = hash::pack_hash_of_table(&table)?;
        let def: PackDefinition = toml::from_str(toml_text).map_err(|e| {
            NormaError::invalid_request(format!("pack does not match the schema: {e}"))
        })?;
        let patterns = validate_definition(&def)?;
        Self::compile(def, &patterns, hash, toml_text.to_owned())
    }

    #[expect(
        clippy::disallowed_types,
        reason = "O(1) pack lookup tables; iteration order never affects output"
    )]
    fn compile(
        def: PackDefinition,
        patterns: &[CompiledPattern],
        hash: Sha256,
        toml: String,
    ) -> Result<Self> {
        #[expect(
            clippy::disallowed_types,
            reason = "O(1) pack lookup tables; iteration order never affects output"
        )]
        fn index<T>(items: &[T], name: impl Fn(&T) -> &str) -> HashMap<String, usize> {
            items
                .iter()
                .enumerate()
                .map(|(i, x)| (name(x).to_owned(), i))
                .collect()
        }
        let mut flag_bit_by_name: HashMap<String, u8> = HashMap::with_capacity(def.flag.len() + 1);
        flag_bit_by_name.extend(def.flag.iter().map(|f| (f.name.clone(), f.bit)));
        flag_bit_by_name.insert(REVERIFY_NEEDED.to_owned(), REVERIFY_NEEDED_BIT);
        let mut flag_name_by_bit: [Option<Box<str>>; FLAG_BITS] = std::array::from_fn(|_| None);
        let mut known_flags_mask = 0u32;
        for (name, &bit) in &flag_bit_by_name {
            if let Some(slot) = flag_name_by_bit.get_mut(usize::from(bit)) {
                *slot = Some(name.as_str().into());
            }
            known_flags_mask |= 1u32.checked_shl(u32::from(bit)).unwrap_or(0);
        }
        let negative_kind_ids = negative_bitset(&def.edge_kind);
        let nodes = NodeKindIndex::new(&def);
        let edge_src = def
            .edge_kind
            .iter()
            .map(|e| nodes.resolve(&e.from).0)
            .collect();
        let edge_dst = def
            .edge_kind
            .iter()
            .map(|e| nodes.resolve(&e.to).0)
            .collect();
        let pattern_by_name = index(&def.pattern, |p| &p.name);
        let analyzers = def
            .analyzer
            .iter()
            .map(|a| compile_analyzer(a, &pattern_by_name, patterns))
            .collect::<Result<_>>()?;
        Ok(Self {
            node_kind_by_name: index(&def.node_kind, |k| &k.name),
            edge_kind_by_name: index(&def.edge_kind, |k| &k.name),
            edge_kind_by_id: def
                .edge_kind
                .iter()
                .enumerate()
                .map(|(i, e)| (e.id, i))
                .collect(),
            tier_by_name: def.tier.iter().map(|t| (t.name.clone(), t.rank)).collect(),
            tier_by_rank: def
                .tier
                .iter()
                .enumerate()
                .map(|(i, t)| (t.rank, i))
                .collect(),
            flag_bit_by_name,
            flag_name_by_bit,
            known_flags_mask,
            negative_kind_ids,
            facet_by_name: index(&def.facet, |f| &f.name),
            vector_space_by_name: index(&def.vector_space, |v| &v.name),
            lexical_field_by_name: index(&def.lexical_field, |f| &f.name),
            analyzer_by_name: index(&def.analyzer, |a| &a.name),
            pattern_by_name,
            analyzers,
            closure_profile_by_name: index(&def.closure_profile, |p| &p.name),
            principal_classes: def.principal_class.iter().map(|c| c.name.clone()).collect(),
            edge_src,
            edge_dst,
            def,
            hash,
            toml,
        })
    }

    /// The validated definition.
    #[must_use]
    #[inline]
    pub fn definition(&self) -> &PackDefinition {
        &self.def
    }

    /// The validation review rules that govern a review subject of `entity`
    /// and item `kind`, `variant` and `tier`.
    ///
    /// A rule without `variants` matches every variant of its node kind; a
    /// variant-scoped rule matches only its listed variants. When any
    /// variant-scoped rule matches, only those rules apply and unscoped
    /// rules are ignored; otherwise every matching unscoped rule applies.
    /// Pack validation rejects overlapping variant-scoped rules, so at most
    /// one applies to a subject.
    #[must_use]
    pub fn review_rules_for(
        &self,
        entity: TargetType,
        kind: Option<&str>,
        variant: Option<&str>,
        tier: &str,
    ) -> Vec<&ReviewRuleDef> {
        let matches = |r: &ReviewRuleDef| {
            r.entity == entity
                && r.kinds
                    .as_ref()
                    .is_none_or(|ks| kind.is_some_and(|k| ks.iter().any(|x| x == k)))
                && r.variants
                    .as_ref()
                    .is_none_or(|vs| variant.is_some_and(|v| vs.iter().any(|x| x == v)))
                && r.tier.as_deref().is_none_or(|t| t == tier)
        };
        let scoped: Vec<&ReviewRuleDef> = self
            .def
            .review_rule
            .iter()
            .filter(|r| r.variants.is_some() && matches(r))
            .collect();
        if scoped.is_empty() {
            self.def
                .review_rule
                .iter()
                .filter(|r| r.variants.is_none() && matches(r))
                .collect()
        } else {
            scoped
        }
    }

    /// The facet values of a version, in the pack's facet order: node facets
    /// read the node's attributes and version facets read the version's.
    pub fn version_facets<'a>(
        &'a self,
        node_attrs: Option<&'a BTreeMap<String, String>>,
        version_attrs: &'a BTreeMap<String, String>,
    ) -> impl Iterator<Item = (&'a str, &'a str)> + 'a {
        self.def.facet.iter().filter_map(move |f| {
            let source = match f.on {
                FacetTarget::Node => node_attrs?,
                FacetTarget::Version => version_attrs,
            };
            source
                .get(&f.key)
                .map(|value| (f.name.as_str(), value.as_str()))
        })
    }

    /// The pack hash (spec 05 §1).
    #[must_use]
    #[inline]
    pub fn hash(&self) -> Sha256 {
        self.hash
    }

    /// The TOML text the pack was parsed from, byte for byte.
    #[must_use]
    #[inline]
    pub fn toml(&self) -> &str {
        &self.toml
    }

    /// The pack `id`.
    #[must_use]
    #[inline]
    pub fn id(&self) -> &str {
        &self.def.pack.id
    }

    /// The pack `version`.
    #[must_use]
    #[inline]
    pub fn version(&self) -> &str {
        &self.def.pack.version
    }

    /// A node kind by name.
    #[must_use]
    #[inline]
    pub fn node_kind_by_name(&self, name: &str) -> Option<&NodeKindDef> {
        self.node_kind_by_name
            .get(name)
            .map(|&i| &self.def.node_kind[i])
    }

    /// The position of a node kind in the pack (its declaration order).
    #[must_use]
    #[inline]
    pub fn node_kind_index(&self, name: &str) -> Option<usize> {
        self.node_kind_by_name.get(name).copied()
    }

    /// An edge kind by name.
    #[must_use]
    #[inline]
    pub fn edge_kind_by_name(&self, name: &str) -> Option<&EdgeKindDef> {
        self.edge_kind_by_name
            .get(name)
            .map(|&i| &self.def.edge_kind[i])
    }

    /// An edge kind by its permanent `id`.
    #[must_use]
    #[inline]
    pub fn edge_kind_by_id(&self, id: u16) -> Option<&EdgeKindDef> {
        self.edge_kind_by_id
            .get(&id)
            .map(|&i| &self.def.edge_kind[i])
    }

    /// Whether the edge kind with this `id` is negative. Unknown ids are not.
    #[must_use]
    #[inline]
    pub fn is_negative_kind_id(&self, id: u16) -> bool {
        let id = usize::from(id);
        self.negative_kind_ids
            .get(id / 64)
            .is_some_and(|w| w & (1u64 << (id % 64)) != 0)
    }

    /// Whether an edge of `edge_kind` may leave a `src_kind` node.
    #[must_use]
    #[inline]
    pub fn edge_allows_src(&self, edge_kind: &str, src_kind: &str) -> bool {
        match (
            self.edge_kind_by_name.get(edge_kind),
            self.node_kind_by_name.get(src_kind),
        ) {
            (Some(&e), Some(n)) => self.edge_src[e].contains(n),
            _ => false,
        }
    }

    /// Whether an edge of `edge_kind` may point at a `dst_kind` node.
    #[must_use]
    #[inline]
    pub fn edge_allows_dst(&self, edge_kind: &str, dst_kind: &str) -> bool {
        match (
            self.edge_kind_by_name.get(edge_kind),
            self.node_kind_by_name.get(dst_kind),
        ) {
            (Some(&e), Some(n)) => self.edge_dst[e].contains(n),
            _ => false,
        }
    }

    /// Whether node kind `name` uses supersession (spec 05 §3): each version
    /// key has a resolution set (K9) and void versions are allowed. `None`
    /// for an unknown kind.
    #[must_use]
    #[inline]
    pub fn supersession(&self, node_kind: &str) -> Option<bool> {
        self.node_kind_by_name(node_kind).map(|k| k.supersession)
    }

    /// Whether versions of `node_kind` need a known `asserted_at`. Unknown
    /// kinds give `false`.
    #[must_use]
    #[inline]
    pub fn is_node_assertion_required(&self, node_kind: &str) -> bool {
        self.node_kind_by_name(node_kind)
            .is_some_and(|k| k.assertion.is_required())
    }

    /// Whether edges of `edge_kind` need a known `asserted_at`. Unknown
    /// kinds give `false`.
    #[must_use]
    #[inline]
    pub fn is_edge_assertion_required(&self, edge_kind: &str) -> bool {
        self.edge_kind_by_name(edge_kind)
            .is_some_and(|k| k.assertion.is_required())
    }

    /// The rank of a tier.
    #[must_use]
    #[inline]
    pub fn tier_by_name(&self, name: &str) -> Option<u8> {
        self.tier_by_name.get(name).copied()
    }

    /// The tier with a rank.
    #[must_use]
    #[inline]
    pub fn tier_by_rank(&self, rank: u8) -> Option<&TierDef> {
        self.tier_by_rank.get(&rank).map(|&i| &self.def.tier[i])
    }

    /// Whether a principal class is declared.
    #[must_use]
    #[inline]
    pub fn has_principal_class(&self, name: &str) -> bool {
        self.principal_classes.contains(name)
    }

    /// The name of the flag at a bit, including `reverify_needed` (0).
    #[must_use]
    #[inline]
    pub fn flag_name_by_bit(&self, bit: u8) -> Option<&str> {
        self.flag_name_by_bit.get(usize::from(bit))?.as_deref()
    }

    /// The single-bit mask of a flag, including the built-in `reverify_needed`.
    #[must_use]
    #[inline]
    pub fn flag_mask(&self, name: &str) -> Option<u32> {
        self.flag_bit_by_name
            .get(name)
            .and_then(|&b| 1u32.checked_shl(u32::from(b)))
    }

    /// The mask of every flag the pack knows (built-in and declared).
    #[must_use]
    #[inline]
    pub fn known_flags_mask(&self) -> u32 {
        self.known_flags_mask
    }

    /// A facet by name.
    #[must_use]
    #[inline]
    pub fn facet_by_name(&self, name: &str) -> Option<&FacetDef> {
        self.facet_by_name.get(name).map(|&i| &self.def.facet[i])
    }

    /// A vector space by name.
    #[must_use]
    #[inline]
    pub fn vector_space_by_name(&self, name: &str) -> Option<&VectorSpaceDef> {
        self.vector_space_by_name
            .get(name)
            .map(|&i| &self.def.vector_space[i])
    }

    /// A lexical field by name.
    #[must_use]
    #[inline]
    pub fn lexical_field_by_name(&self, name: &str) -> Option<&LexicalFieldDef> {
        self.lexical_field_by_name
            .get(name)
            .map(|&i| &self.def.lexical_field[i])
    }

    /// An analyzer's definition by name.
    #[must_use]
    #[inline]
    pub fn analyzer_by_name(&self, name: &str) -> Option<&AnalyzerDef> {
        self.analyzer_by_name
            .get(name)
            .map(|&i| &self.def.analyzer[i])
    }

    /// The compiled analyzer of a lexical field for a version variant (index
    /// time) or a query language (query time): the field's default when the
    /// variant has none of its own. `None` if the field is not declared.
    #[must_use]
    pub fn field_analyzer(&self, field: &str, variant_or_lang: &str) -> Option<&CompiledAnalyzer> {
        let field = self.lexical_field_by_name(field)?;
        self.compiled_analyzer(field.analyzer_for(variant_or_lang))
    }

    /// A compiled analyzer by name.
    #[must_use]
    #[inline]
    pub fn compiled_analyzer(&self, name: &str) -> Option<&CompiledAnalyzer> {
        self.analyzer_by_name.get(name).map(|&i| &self.analyzers[i])
    }

    /// An atomic pattern by name.
    #[must_use]
    #[inline]
    pub fn pattern_by_name(&self, name: &str) -> Option<&PatternDef> {
        self.pattern_by_name
            .get(name)
            .map(|&i| &self.def.pattern[i])
    }

    /// A closure profile by name.
    #[must_use]
    #[inline]
    pub fn closure_profile_by_name(&self, name: &str) -> Option<&ClosureProfileDef> {
        self.closure_profile_by_name
            .get(name)
            .map(|&i| &self.def.closure_profile[i])
    }

    /// Compares two graph entries by the pack's priority tuple
    /// (spec 05 §5). `Less` means `a` comes first.
    ///
    /// This is the tuple only: within one segment's slice, callers break
    /// ties by `edge_ord` ascending (spec 04 §6); see
    /// [`compare_graph_entries`](Self::compare_graph_entries).
    #[must_use]
    #[inline]
    pub fn compare_graph_priority(
        &self,
        a: &GraphPriorityInput,
        b: &GraphPriorityInput,
    ) -> Ordering {
        for c in &self.def.graph.priority {
            let o = self.component(*c, a).cmp(&self.component(*c, b));
            if o != Ordering::Equal {
                return o;
            }
        }
        Ordering::Equal
    }

    /// The order of entries in one adjacency slice: the priority tuple, then
    /// `edge_ord` ascending (spec 04 §6).
    #[must_use]
    #[inline]
    pub fn compare_graph_entries(
        &self,
        a: &GraphPriorityInput,
        a_edge_ord: u32,
        b: &GraphPriorityInput,
        b_edge_ord: u32,
    ) -> Ordering {
        self.compare_graph_priority(a, b)
            .then(a_edge_ord.cmp(&b_edge_ord))
    }

    /// An owned key whose natural order (`Ord`) equals
    /// [`compare_graph_priority`](Self::compare_graph_priority). Useful for
    /// heap merges across segments.
    #[must_use]
    #[inline]
    pub fn graph_priority_key(&self, e: &GraphPriorityInput) -> GraphPriorityKey {
        GraphPriorityKey(
            self.def
                .graph
                .priority
                .iter()
                .map(|c| self.component(*c, e))
                .collect(),
        )
    }

    /// One component mapped to an ascending `u32` ("smaller sorts first").
    #[inline]
    fn component(&self, c: GraphPriorityComponent, e: &GraphPriorityInput) -> u32 {
        match c {
            GraphPriorityComponent::VerifiedFirst => u32::from(e.lifecycle != Lifecycle::Verified),
            GraphPriorityComponent::TierDesc => u32::from(u8::MAX - e.tier_rank),
            GraphPriorityComponent::NegativeFirst => {
                u32::from(!self.is_negative_kind_id(e.kind_id))
            }
            GraphPriorityComponent::Kind => u32::from(e.kind_id),
            GraphPriorityComponent::SeverityDesc => u32::from(u8::MAX - e.severity),
            GraphPriorityComponent::AuthorityDesc => u32::from(u16::MAX - e.authority),
            GraphPriorityComponent::ValidFromAsc => day_key(e.valid_from),
            GraphPriorityComponent::ValidFromDesc => !day_key(e.valid_from),
            GraphPriorityComponent::AssertedAtAsc => {
                e.asserted_at.as_day().map_or(u32::MAX, day_key)
            }
            GraphPriorityComponent::AssertedAtDesc => {
                e.asserted_at.as_day().map_or(u32::MAX, |d| !day_key(d))
            }
        }
    }
}

#[expect(
    clippy::disallowed_types,
    reason = "O(1) pack lookup tables; iteration order never affects output"
)]
fn compile_analyzer(
    def: &AnalyzerDef,
    pattern_by_name: &HashMap<String, usize>,
    patterns: &[CompiledPattern],
) -> Result<CompiledAnalyzer> {
    let atomic = def
        .atomic
        .iter()
        .map(|p| {
            pattern_by_name
                .get(p)
                .and_then(|&i| patterns.get(i))
                .cloned()
                .ok_or_else(|| {
                    NormaError::invalid_request(format!(
                        "analyzer {:?} names unknown pattern {p:?}",
                        def.name
                    ))
                })
        })
        .collect::<Result<_>>()?;
    Ok(CompiledAnalyzer::with_patterns(
        &def.name,
        &def.tokenizer,
        atomic,
        &def.filters,
    )?)
}

/// `Day` mapped to `u32` preserving order.
///
/// A known assertion day is never `DAY_MIN` or `DAY_MAX`, so its key lies in
/// `1..=u32::MAX - 1` both as is and inverted; `u32::MAX` is left for
/// unknown, which sorts last in both directions (`NULLS LAST`).
#[inline]
fn day_key(d: Day) -> u32 {
    u32::from_be_bytes(d.0.to_be_bytes()) ^ 0x8000_0000
}

/// The fields of a graph entry that the priority tuple reads (spec 04 §6).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct GraphPriorityInput {
    /// Edge kind `id`.
    pub kind_id: u16,
    /// Edge lifecycle state.
    pub lifecycle: Lifecycle,
    /// Tier rank (0 when the edge has no tier).
    pub tier_rank: u8,
    /// Edge severity.
    pub severity: u8,
    /// Authority level of the neighbour's node kind.
    pub authority: u16,
    /// Start of validity.
    pub valid_from: Day,
    /// The edge's assertion day; unknown sorts last under both
    /// `asserted_at_*` components.
    pub asserted_at: Assertion,
}

/// An `Ord` key equivalent to [`DomainPack::compare_graph_priority`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GraphPriorityKey(pub Vec<u32>);

/// The negative-kind bitset: bit `id` set iff edge kind `id` is negative.
/// Sized to the largest negative `id`, so packs without negative kinds
/// allocate nothing.
fn negative_bitset(edge_kinds: &[EdgeKindDef]) -> Box<[u64]> {
    let Some(max) = edge_kinds
        .iter()
        .filter(|e| e.negative)
        .map(|e| usize::from(e.id))
        .max()
    else {
        return Box::default();
    };
    let mut words = vec![0u64; max / 64 + 1];
    for e in edge_kinds.iter().filter(|e| e.negative) {
        let id = usize::from(e.id);
        words[id / 64] |= 1u64 << (id % 64);
    }
    words.into_boxed_slice()
}
