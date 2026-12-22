//! Semantic validation of a parsed pack (spec 05 §1–§12).
//!
//! [`validate_definition`] checks every rule and reports **every** violation
//! found (spec 08 §8), each as an [`ErrorDetail`] with rule `"pack"` and a
//! target `{"path": "<location in the pack>"}`.

use std::collections::{BTreeMap, BTreeSet};

use normadb_types::{ErrorCode, ErrorDetail, NormaError, Result};
use serde_json::json;

use crate::analyzers::{is_known_filter, is_known_tokenizer, CompiledPattern};
use crate::model::{
    Anchor, ClipSpec, Direction, EdgeKindDef, GraphPriorityComponent, InvariantDef, PackDefinition,
    TargetType, VectorMetric,
};
use crate::review_rules::variant_rule_errors;
use crate::schema::{
    check_pattern, check_semver, is_valid_name, NodeKindIndex, FIRST_PACK_FLAG_BIT,
    LAST_PACK_FLAG_BIT, MAX_BOOST, MAX_B_MILLI, MAX_CLOSURE_STEPS, MAX_EDGE_KINDS, MAX_K1_MILLI,
    MAX_LEXICAL_FIELDS, MAX_NEGATIVE_CATEGORIES, MAX_NODE_KINDS, MAX_PACK_FLAGS, MAX_VECTOR_DIM,
    MAX_VECTOR_SPACES, MIN_VECTOR_DIM, NORMADB_FORMAT, REVERIFY_NEEDED,
};

/// The rule name attached to every pack validation detail.
const PACK_RULE: &str = "pack";

/// Validates a parsed pack. Returns its atomic patterns, compiled, in
/// declaration order, or `invalid_request` listing every violation.
///
/// # Errors
///
/// `invalid_request` with every violation in its details.
pub(crate) fn validate_definition(def: &PackDefinition) -> Result<Vec<CompiledPattern>> {
    let mut v = Validator::new(def);
    v.run();
    let Validator {
        errors, compiled, ..
    } = v;
    if errors.is_empty() {
        Ok(compiled)
    } else {
        Err(NormaError::with_details(
            ErrorCode::InvalidRequest,
            format!("invalid domain pack: {} violation(s)", errors.len()),
            errors,
        ))
    }
}

/// First-declaration-wins name index over a list of named items.
///
/// First wins so lookups agree with the linear `find`/`position` scans they
/// replace even on an (already reported) duplicate name.
fn first_index<'a, T>(items: &'a [T], name: impl Fn(&'a T) -> &'a str) -> BTreeMap<&'a str, usize> {
    let mut map = BTreeMap::new();
    for (i, x) in items.iter().enumerate() {
        map.entry(name(x)).or_insert(i);
    }
    map
}

/// A set of item names.
fn name_set<'a, T>(items: &'a [T], name: impl Fn(&'a T) -> &'a str) -> BTreeSet<&'a str> {
    items.iter().map(name).collect()
}

struct Validator<'a> {
    def: &'a PackDefinition,
    errors: Vec<ErrorDetail>,
    /// Node kinds by name and by class.
    nodes: NodeKindIndex<'a>,
    /// Edge kinds by name (position in `def.edge_kind`).
    edges: BTreeMap<&'a str, usize>,
    /// Declared flag names (without the built-in `reverify_needed`).
    flags: BTreeSet<&'a str>,
    tiers: BTreeSet<&'a str>,
    principal_classes: BTreeSet<&'a str>,
    patterns: BTreeSet<&'a str>,
    /// The valid patterns, compiled.
    compiled: Vec<CompiledPattern>,
    analyzers: BTreeSet<&'a str>,
}

impl<'a> Validator<'a> {
    fn new(def: &'a PackDefinition) -> Self {
        Validator {
            def,
            errors: Vec::new(),
            nodes: NodeKindIndex::new(def),
            edges: first_index(&def.edge_kind, |k| k.name.as_str()),
            flags: name_set(&def.flag, |f| f.name.as_str()),
            tiers: name_set(&def.tier, |t| t.name.as_str()),
            principal_classes: name_set(&def.principal_class, |c| c.name.as_str()),
            patterns: name_set(&def.pattern, |p| p.name.as_str()),
            compiled: Vec::with_capacity(def.pattern.len()),
            analyzers: name_set(&def.analyzer, |a| a.name.as_str()),
        }
    }

    /// Records one violation. Out of line and cold: valid packs never
    /// reach it, so the checks stay small.
    #[cold]
    #[inline(never)]
    fn err(&mut self, path: impl Into<String>, message: impl Into<String>) {
        let path = path.into();
        let message = message.into();
        self.errors.push(
            ErrorDetail::rule(PACK_RULE, format!("{path}: {message}"))
                .with_target(json!({ "path": path })),
        );
    }

    fn name(&mut self, path: &str, name: &str) {
        if !is_valid_name(name) {
            self.err(
                format!("{path}.name"),
                format!("{name:?} does not match [a-z][a-z0-9_]{{0,63}}"),
            );
        }
    }

    /// Checks names and uniqueness of a list of named items.
    fn names<'n>(&mut self, section: &str, names: impl Iterator<Item = &'n str>) {
        let mut seen = BTreeSet::new();
        for (i, n) in names.enumerate() {
            let path = format!("{section}[{i}]");
            self.name(&path, n);
            if !seen.insert(n) {
                self.err(
                    format!("{path}.name"),
                    format!("duplicate {section} name {n:?}"),
                );
            }
        }
    }

    #[inline]
    fn edge_kind(&self, n: &str) -> Option<&'a EdgeKindDef> {
        let def = self.def;
        self.edges.get(n).map(|&i| &def.edge_kind[i])
    }

    #[inline]
    fn has_flag(&self, n: &str) -> bool {
        n == REVERIFY_NEEDED || self.flags.contains(n)
    }

    /// Reports `n` if it is not a node kind. `path` is only built on error.
    fn node_kind_ref(&mut self, path: impl FnOnce() -> String, n: &str) {
        if self.nodes.position(n).is_none() {
            self.err(path(), format!("unknown node kind {n:?}"));
        }
    }

    /// Reports `n` if it is not an edge kind. `path` is only built on error.
    fn edge_kind_ref(&mut self, path: impl FnOnce() -> String, n: &str) {
        if !self.edges.contains_key(n) {
            self.err(path(), format!("unknown edge kind {n:?}"));
        }
    }

    /// Node kind indices admitted at the `near` end of an edge traversed in
    /// `dir` (out: sources; in: targets), and at the far end.
    fn ends(&self, ek: &EdgeKindDef, dir: Direction) -> (BTreeSet<usize>, BTreeSet<usize>) {
        let from = self.nodes.resolve(&ek.from).0;
        let to = self.nodes.resolve(&ek.to).0;
        match dir {
            Direction::Out => (from, to),
            Direction::In => (to, from),
        }
    }

    #[inline]
    fn node_index(&self, n: &str) -> Option<usize> {
        self.nodes.position(n)
    }

    fn run(&mut self) {
        self.pack_info();
        self.assertion();
        self.tiers_classes_flags();
        self.node_kinds();
        self.edge_kinds();
        self.graph();
        self.invariants();
        self.triggers();
        self.review_rules();
        self.facets();
        self.vector_spaces();
        self.analysis();
        self.rerank();
        self.closure();
    }

    fn pack_info(&mut self) {
        let p = &self.def.pack;
        if !is_valid_name(&p.id) {
            self.err(
                "pack.id",
                format!("{:?} does not match [a-z][a-z0-9_]{{0,63}}", p.id),
            );
        }
        if let Err(e) = check_semver(&p.version) {
            self.err("pack.version", e.message().to_owned());
        }
        if p.normadb != NORMADB_FORMAT {
            self.err(
                "pack.normadb",
                format!(
                    "unsupported format {:?}; expected {NORMADB_FORMAT:?}",
                    p.normadb
                ),
            );
        }
    }

    fn assertion(&mut self) {
        if let Some(label) = &self.def.assertion.label {
            if !is_valid_name(label) {
                self.err(
                    "assertion.label",
                    format!("{label:?} does not match [a-z][a-z0-9_]{{0,63}}"),
                );
            }
        }
    }

    fn tiers_classes_flags(&mut self) {
        let def = self.def;
        self.names("tier", def.tier.iter().map(|t| t.name.as_str()));
        let mut ranks = BTreeSet::new();
        for (i, t) in def.tier.iter().enumerate() {
            if !ranks.insert(t.rank) {
                self.err(
                    format!("tier[{i}].rank"),
                    format!("duplicate tier rank {}", t.rank),
                );
            }
        }

        self.names(
            "principal_class",
            def.principal_class.iter().map(|c| c.name.as_str()),
        );

        self.names("flag", def.flag.iter().map(|f| f.name.as_str()));
        if def.flag.len() > MAX_PACK_FLAGS {
            self.err(
                "flag",
                format!(
                    "{} flags declared; the limit is {MAX_PACK_FLAGS}",
                    def.flag.len()
                ),
            );
        }
        let mut bits = BTreeSet::new();
        for (i, f) in def.flag.iter().enumerate() {
            if f.name == REVERIFY_NEEDED {
                self.err(
                    format!("flag[{i}].name"),
                    "reverify_needed is built in (bit 0) and may not be declared",
                );
            }
            if !(FIRST_PACK_FLAG_BIT..=LAST_PACK_FLAG_BIT).contains(&f.bit) {
                self.err(
                    format!("flag[{i}].bit"),
                    format!(
                        "bit {} is outside {FIRST_PACK_FLAG_BIT}..={LAST_PACK_FLAG_BIT}",
                        f.bit
                    ),
                );
            }
            if !bits.insert(f.bit) {
                self.err(
                    format!("flag[{i}].bit"),
                    format!("duplicate flag bit {}", f.bit),
                );
            }
        }
    }

    fn node_kinds(&mut self) {
        let def = self.def;
        self.names("node_kind", def.node_kind.iter().map(|k| k.name.as_str()));
        if def.node_kind.len() > MAX_NODE_KINDS {
            self.err(
                "node_kind",
                format!(
                    "{} node kinds declared; the limit is {MAX_NODE_KINDS}",
                    def.node_kind.len()
                ),
            );
        }
    }

    fn edge_kinds(&mut self) {
        let def = self.def;
        self.names("edge_kind", def.edge_kind.iter().map(|k| k.name.as_str()));
        if def.edge_kind.len() > MAX_EDGE_KINDS {
            self.err(
                "edge_kind",
                format!(
                    "{} edge kinds declared; the limit is {MAX_EDGE_KINDS}",
                    def.edge_kind.len()
                ),
            );
        }
        let mut ids = BTreeSet::new();
        for (i, ek) in def.edge_kind.iter().enumerate() {
            let path = format!("edge_kind[{i}]");
            if !ids.insert(ek.id) {
                self.err(
                    format!("{path}.id"),
                    format!("duplicate edge kind id {}", ek.id),
                );
            }
            for (side, refs) in [("from", &ek.from), ("to", &ek.to)] {
                if refs.is_empty() {
                    self.err(format!("{path}.{side}"), "must list at least one node kind");
                }
                let (_, unknown) = self.nodes.resolve(refs);
                for u in unknown {
                    self.err(
                        format!("{path}.{side}"),
                        format!("unknown node kind or class reference {u:?}"),
                    );
                }
                let mut seen = BTreeSet::new();
                for r in refs {
                    if !seen.insert(r) {
                        self.err(format!("{path}.{side}"), format!("duplicate entry {r:?}"));
                    }
                }
            }
            match (ek.negative, ek.category) {
                (true, None) => {
                    self.err(format!("{path}.category"), "required when negative = true");
                }
                (false, Some(_)) => {
                    self.err(
                        format!("{path}.category"),
                        "only allowed when negative = true",
                    );
                }
                (_, Some(c)) if c >= MAX_NEGATIVE_CATEGORIES => {
                    self.err(
                        format!("{path}.category"),
                        format!("category {c} is outside 0..{MAX_NEGATIVE_CATEGORIES}"),
                    );
                }
                _ => {}
            }
            for key in ek.severity_labels.keys() {
                if !is_canonical_u8(key) {
                    self.err(
                        format!("{path}.severity_labels"),
                        format!("key {key:?} is not a severity 0..=255 in canonical decimal"),
                    );
                }
            }
        }
    }

    fn graph(&mut self) {
        let mut seen = BTreeSet::new();
        let mut has_vf = false;
        let mut has_aa = false;
        for (i, c) in self.def.graph.priority.iter().enumerate() {
            let path = format!("graph.priority[{i}]");
            let canon = match c {
                GraphPriorityComponent::ValidFromAsc | GraphPriorityComponent::ValidFromDesc => {
                    if has_vf {
                        self.err(
                            path.clone(),
                            "valid_from_desc and valid_from_asc may appear only once in total",
                        );
                    }
                    has_vf = true;
                    *c
                }
                GraphPriorityComponent::AssertedAtAsc | GraphPriorityComponent::AssertedAtDesc => {
                    if has_aa {
                        self.err(
                            path.clone(),
                            "asserted_at_desc and asserted_at_asc may appear only once in total",
                        );
                    }
                    has_aa = true;
                    *c
                }
                _ => *c,
            };
            if !seen.insert(canon) {
                self.err(path, format!("duplicate priority component {c:?}"));
            }
        }
    }

    fn invariants(&mut self) {
        let def = self.def;
        for (i, inv) in def.invariant.iter().enumerate() {
            let path = format!("invariant[{i}]");
            match inv {
                InvariantDef::Acyclic {
                    edge_kinds,
                    max_depth,
                } => {
                    if edge_kinds.is_empty() {
                        self.err(
                            format!("{path}.edge_kinds"),
                            "must list at least one edge kind",
                        );
                    }
                    for k in edge_kinds {
                        self.edge_kind_ref(|| format!("{path}.edge_kinds"), k);
                    }
                    if *max_depth == 0 {
                        self.err(format!("{path}.max_depth"), "must be at least 1");
                    }
                }
                InvariantDef::AuthorityOrder { edge_kind, .. }
                | InvariantDef::Cardinality { edge_kind, .. }
                | InvariantDef::EdgeValidWithin { edge_kind, .. } => {
                    self.edge_kind_ref(|| format!("{path}.edge_kind"), edge_kind);
                }
                InvariantDef::RequiredEdge {
                    node_kind,
                    edge_kind,
                    direction,
                    min,
                } => {
                    self.node_kind_ref(|| format!("{path}.node_kind"), node_kind);
                    self.edge_kind_ref(|| format!("{path}.edge_kind"), edge_kind);
                    if *min == 0 {
                        self.err(format!("{path}.min"), "must be at least 1");
                    }
                    if let (Some(ek), Some(nk)) =
                        (self.edge_kind(edge_kind), self.node_index(node_kind))
                    {
                        let (near, _) = self.ends(ek, *direction);
                        if !near.contains(&nk) {
                            self.err(
                                format!("{path}.direction"),
                                format!(
                                    "a {node_kind:?} node can never have {direction:?} edges of kind {edge_kind:?}"
                                ),
                            );
                        }
                    }
                }
                InvariantDef::RequiredAttr {
                    node_kind,
                    edge_kind,
                    keys,
                } => {
                    match (node_kind, edge_kind) {
                        (Some(n), None) => self.node_kind_ref(|| format!("{path}.node_kind"), n),
                        (None, Some(e)) => self.edge_kind_ref(|| format!("{path}.edge_kind"), e),
                        _ => self.err(
                            path.clone(),
                            "exactly one of node_kind and edge_kind must be given",
                        ),
                    }
                    if keys.is_empty() {
                        self.err(format!("{path}.keys"), "must list at least one key");
                    }
                    if keys.iter().any(String::is_empty) {
                        self.err(format!("{path}.keys"), "keys must be non-empty");
                    }
                }
                InvariantDef::UniqueAttr { node_kind, key, .. } => {
                    self.node_kind_ref(|| format!("{path}.node_kind"), node_kind);
                    if key.is_empty() {
                        self.err(format!("{path}.key"), "must be non-empty");
                    }
                }
            }
        }
    }

    fn triggers(&mut self) {
        let def = self.def;
        self.names("trigger", def.trigger.iter().map(|t| t.name.as_str()));
        for (i, t) in def.trigger.iter().enumerate() {
            let path = format!("trigger[{i}]");
            let mut anchor_kinds: Option<BTreeSet<usize>> = None;
            if t.event.is_edge_event() {
                if t.node_kind.is_some() {
                    self.err(format!("{path}.node_kind"), "not allowed for edge events");
                }
                match &t.edge_kind {
                    None => self.err(format!("{path}.edge_kind"), "required for edge events"),
                    Some(e) => self.edge_kind_ref(|| format!("{path}.edge_kind"), e),
                }
                if t.anchor.is_none() {
                    self.err(format!("{path}.anchor"), "required for edge events");
                }
                if let (Some(ek), Some(anchor)) = (
                    t.edge_kind.as_deref().and_then(|e| self.edge_kind(e)),
                    t.anchor,
                ) {
                    let refs = match anchor {
                        Anchor::Src => &ek.from,
                        Anchor::Dst => &ek.to,
                    };
                    anchor_kinds = Some(self.nodes.resolve(refs).0);
                }
            } else {
                if t.edge_kind.is_some() {
                    self.err(
                        format!("{path}.edge_kind"),
                        "not allowed for version events",
                    );
                }
                if t.anchor.is_some() {
                    self.err(
                        format!("{path}.anchor"),
                        "not allowed for version events; the anchor is the version's node",
                    );
                }
                match &t.node_kind {
                    None => self.err(format!("{path}.node_kind"), "required for version events"),
                    Some(n) => {
                        self.node_kind_ref(|| format!("{path}.node_kind"), n);
                        anchor_kinds = self.node_index(n).map(|i| BTreeSet::from([i]));
                    }
                }
            }
            self.edge_kind_ref(|| format!("{path}.select.edge_kind"), &t.select.edge_kind);
            if let (Some(anchor), Some(sel)) = (&anchor_kinds, self.edge_kind(&t.select.edge_kind))
            {
                let (near, _) = self.ends(sel, t.select.direction);
                if anchor.is_disjoint(&near) {
                    self.err(
                        format!("{path}.select"),
                        format!(
                            "no anchor node can have {:?} edges of kind {:?}",
                            t.select.direction, t.select.edge_kind
                        ),
                    );
                }
            }
            if !self.has_flag(&t.set_flag) {
                self.err(
                    format!("{path}.set_flag"),
                    format!("unknown flag {:?}", t.set_flag),
                );
            }
            if t.max_targets == 0 {
                self.err(format!("{path}.max_targets"), "must be at least 1");
            }
        }
    }

    fn review_rules(&mut self) {
        let def = self.def;
        for (i, r) in def.review_rule.iter().enumerate() {
            let path = format!("review_rule[{i}]");
            if !r.entity.is_item() {
                self.err(
                    format!("{path}.entity"),
                    format!(
                        "{} is not reviewable; use version, edge or mention",
                        r.entity
                    ),
                );
                continue;
            }
            if let Some(kinds) = &r.kinds {
                if kinds.is_empty() {
                    self.err(
                        format!("{path}.kinds"),
                        "omit kinds to match all; an empty list matches nothing",
                    );
                }
                for k in kinds {
                    match r.entity {
                        TargetType::Edge => self.edge_kind_ref(|| format!("{path}.kinds"), k),
                        TargetType::Version
                        | TargetType::Mention
                        | TargetType::Node
                        | TargetType::NodeAttrs => {
                            self.node_kind_ref(|| format!("{path}.kinds"), k);
                        }
                    }
                }
            }
            for (path, message) in variant_rule_errors(r, i, &def.review_rule[..i]) {
                self.err(path, message);
            }
            if let Some(t) = &r.tier {
                if !self.tiers.contains(t.as_str()) {
                    self.err(format!("{path}.tier"), format!("unknown tier {t:?}"));
                }
            }
            if r.min_approvals == 0 {
                self.err(format!("{path}.min_approvals"), "must be at least 1");
            }
            if let Some(classes) = &r.allowed_classes {
                if classes.is_empty() {
                    self.err(
                        format!("{path}.allowed_classes"),
                        "omit allowed_classes to allow all; an empty list allows none",
                    );
                }
                for c in classes {
                    if !self.principal_classes.contains(c.as_str()) {
                        self.err(
                            format!("{path}.allowed_classes"),
                            format!("unknown principal class {c:?}"),
                        );
                    }
                }
            }
        }
    }
    fn facets(&mut self) {
        let def = self.def;
        self.names("facet", def.facet.iter().map(|f| f.name.as_str()));
        let mut keys = BTreeSet::new();
        for (i, f) in def.facet.iter().enumerate() {
            let path = format!("facet[{i}]");
            if f.key.is_empty() {
                self.err(format!("{path}.key"), "must be non-empty");
            }
            if !keys.insert((f.on, f.key.as_str())) {
                self.err(
                    format!("{path}.key"),
                    format!("another facet already indexes {:?} key {:?}", f.on, f.key),
                );
            }
            if f.max_values == 0 {
                self.err(format!("{path}.max_values"), "must be at least 1");
            }
        }
    }
    fn vector_spaces(&mut self) {
        let def = self.def;
        self.names(
            "vector_space",
            def.vector_space.iter().map(|v| v.name.as_str()),
        );
        if def.vector_space.len() > MAX_VECTOR_SPACES {
            self.err(
                "vector_space",
                format!(
                    "{} vector spaces declared; the limit is {MAX_VECTOR_SPACES}",
                    def.vector_space.len()
                ),
            );
        }
        for (i, v) in def.vector_space.iter().enumerate() {
            let path = format!("vector_space[{i}]");
            if !(MIN_VECTOR_DIM..=MAX_VECTOR_DIM).contains(&v.dim) {
                self.err(
                    format!("{path}.dim"),
                    format!(
                        "dim {} is outside {MIN_VECTOR_DIM}..={MAX_VECTOR_DIM}",
                        v.dim
                    ),
                );
            }
            match v.clip {
                ClipSpec::Auto if v.metric != VectorMetric::Cosine => {
                    self.err(
                        format!("{path}.clip"),
                        "clip = \"auto\" requires metric = \"cosine\"",
                    );
                }
                ClipSpec::Value(c) if !(c.is_finite() && c > 0.0) => {
                    self.err(
                        format!("{path}.clip"),
                        format!("clip {c} must be finite and positive"),
                    );
                }
                _ => {}
            }
        }
    }
    fn analysis(&mut self) {
        let def = self.def;
        self.names("pattern", def.pattern.iter().map(|p| p.name.as_str()));
        for (i, p) in def.pattern.iter().enumerate() {
            match check_pattern(p) {
                Ok(c) => self.compiled.push(c),
                Err(e) => self.err(format!("pattern[{i}].regex"), e),
            }
        }
        self.names("analyzer", def.analyzer.iter().map(|a| a.name.as_str()));
        for (i, a) in def.analyzer.iter().enumerate() {
            let path = format!("analyzer[{i}]");
            if !is_known_tokenizer(&a.tokenizer) {
                self.err(
                    format!("{path}.tokenizer"),
                    format!("unknown registry tokenizer {:?}", a.tokenizer),
                );
            }
            let mut seen = BTreeSet::new();
            for p in &a.atomic {
                if !self.patterns.contains(p.as_str()) {
                    self.err(format!("{path}.atomic"), format!("unknown pattern {p:?}"));
                }
                if !seen.insert(p) {
                    self.err(format!("{path}.atomic"), format!("duplicate pattern {p:?}"));
                }
            }
            for f in &a.filters {
                if !is_known_filter(f) {
                    self.err(
                        format!("{path}.filters"),
                        format!("unknown registry filter {f:?}"),
                    );
                }
            }
        }

        self.names(
            "lexical_field",
            def.lexical_field.iter().map(|f| f.name.as_str()),
        );
        if def.lexical_field.len() > MAX_LEXICAL_FIELDS {
            self.err(
                "lexical_field",
                format!(
                    "{} lexical fields declared; the limit is {MAX_LEXICAL_FIELDS}",
                    def.lexical_field.len()
                ),
            );
        }
        for (i, f) in def.lexical_field.iter().enumerate() {
            let path = format!("lexical_field[{i}]");
            if !self.analyzers.contains(f.analyzer.as_str()) {
                self.err(
                    format!("{path}.analyzer"),
                    format!("unknown analyzer {:?}", f.analyzer),
                );
            }
            for (variant, an) in &f.analyzer_by_variant {
                if variant.is_empty() {
                    self.err(
                        format!("{path}.analyzer_by_variant"),
                        "variant must be non-empty",
                    );
                }
                if !self.analyzers.contains(an.as_str()) {
                    self.err(
                        format!("{path}.analyzer_by_variant.{variant}"),
                        format!("unknown analyzer {an:?}"),
                    );
                }
            }
            if f.boost > MAX_BOOST {
                self.err(
                    format!("{path}.boost"),
                    format!("boost {} exceeds {MAX_BOOST}", f.boost),
                );
            }
        }

        if def.bm25.k1_milli > MAX_K1_MILLI {
            self.err(
                "bm25.k1_milli",
                format!("{} exceeds {MAX_K1_MILLI}", def.bm25.k1_milli),
            );
        }
        if def.bm25.b_milli > MAX_B_MILLI {
            self.err(
                "bm25.b_milli",
                format!("{} exceeds {MAX_B_MILLI}", def.bm25.b_milli),
            );
        }
    }

    fn rerank(&mut self) {
        let r = &self.def.rerank;
        for (name, w) in [
            ("vector_weight", r.vector_weight),
            ("lexical_weight", r.lexical_weight),
            ("negative.penalty", r.negative.penalty),
        ] {
            if w < 0 {
                self.err(format!("rerank.{name}"), "must not be negative");
            }
        }
        let mut levels = BTreeSet::new();
        for (i, a) in r.authority.iter().enumerate() {
            if !levels.insert(a.level) {
                self.err(
                    format!("rerank.authority[{i}].level"),
                    format!("duplicate level {}", a.level),
                );
            }
            if a.bonus < 0 {
                self.err(
                    format!("rerank.authority[{i}].bonus"),
                    "must not be negative",
                );
            }
        }
        let mut ages = BTreeSet::new();
        for (i, a) in r.recency.iter().enumerate() {
            if !ages.insert(a.max_age_days) {
                self.err(
                    format!("rerank.recency[{i}].max_age_days"),
                    format!("duplicate max_age_days {}", a.max_age_days),
                );
            }
            if a.bonus < 0 {
                self.err(format!("rerank.recency[{i}].bonus"), "must not be negative");
            }
        }
        let mut flags = BTreeSet::new();
        for (i, f) in r.flag.iter().enumerate() {
            if !self.has_flag(&f.flag) {
                self.err(
                    format!("rerank.flag[{i}].flag"),
                    format!("unknown flag {:?}", f.flag),
                );
            }
            if !flags.insert(f.flag.as_str()) {
                self.err(
                    format!("rerank.flag[{i}].flag"),
                    format!("duplicate flag {:?}", f.flag),
                );
            }
            if f.penalty < 0 {
                self.err(format!("rerank.flag[{i}].penalty"), "must not be negative");
            }
        }
    }

    fn closure(&mut self) {
        let def = self.def;
        self.names(
            "closure_profile",
            def.closure_profile.iter().map(|p| p.name.as_str()),
        );
        for (pi, p) in def.closure_profile.iter().enumerate() {
            let ppath = format!("closure_profile[{pi}]");
            if p.max_nodes == 0 {
                self.err(format!("{ppath}.max_nodes"), "must be at least 1");
            }
            self.names(
                &format!("{ppath}.rule"),
                p.rule.iter().map(|r| r.name.as_str()),
            );
            for (ri, r) in p.rule.iter().enumerate() {
                let path = format!("{ppath}.rule[{ri}]");
                if r.seed_kinds.is_empty() {
                    self.err(
                        format!("{path}.seed_kinds"),
                        "must list at least one node kind",
                    );
                }
                for k in &r.seed_kinds {
                    self.node_kind_ref(|| format!("{path}.seed_kinds"), k);
                }
                if r.steps.is_empty() || r.steps.len() > MAX_CLOSURE_STEPS {
                    self.err(
                        format!("{path}.steps"),
                        format!("a rule has one or two steps, not {}", r.steps.len()),
                    );
                }
                if r.limit == 0 {
                    self.err(format!("{path}.limit"), "must be at least 1");
                }
                for (si, s) in r.steps.iter().enumerate() {
                    self.edge_kind_ref(|| format!("{path}.steps[{si}].edge_kind"), &s.edge_kind);
                }
                let Some(first) = r.steps.first() else {
                    continue;
                };
                let Some(ek1) = self.edge_kind(&first.edge_kind) else {
                    continue;
                };
                let (near1, far1) = self.ends(ek1, first.direction);
                for k in &r.seed_kinds {
                    if let Some(i) = self.node_index(k) {
                        if !near1.contains(&i) {
                            self.err(
                                format!("{path}.seed_kinds"),
                                format!(
                                    "a {k:?} seed can never have {:?} edges of kind {:?}",
                                    first.direction, first.edge_kind
                                ),
                            );
                        }
                    }
                }
                if let Some(second) = r.steps.get(1) {
                    if let Some(ek2) = self.edge_kind(&second.edge_kind) {
                        let (near2, _) = self.ends(ek2, second.direction);
                        if far1.is_disjoint(&near2) {
                            self.err(
                                format!("{path}.steps[1]"),
                                format!(
                                    "no node reached by step 1 can have {:?} edges of kind {:?}",
                                    second.direction, second.edge_kind
                                ),
                            );
                        }
                    }
                }
            }
        }
    }
}

/// Whether `key` is a `u8` in canonical decimal: ASCII digits only, no sign,
/// no leading zero (except `"0"` itself). Equivalent to
/// `key.parse::<u8>().is_ok_and(|n| n.to_string() == key)` without
/// allocating.
#[inline]
fn is_canonical_u8(key: &str) -> bool {
    let b = key.as_bytes();
    !b.is_empty()
        && b.iter().all(u8::is_ascii_digit)
        && (b.len() == 1 || b[0] != b'0')
        && key.parse::<u8>().is_ok()
}

#[cfg(test)]
mod tests {
    use super::is_canonical_u8;

    #[test]
    fn canonical_u8_matches_round_trip() {
        for key in [
            "", "0", "00", "01", "1", "9", "10", "99", "100", "255", "256", "+1", "-0", " 1", "1 ",
            "1a", "999", "0255",
        ] {
            let reference = key.parse::<u8>().is_ok_and(|n| n.to_string() == key);
            assert_eq!(is_canonical_u8(key), reference, "{key:?}");
        }
    }
}
