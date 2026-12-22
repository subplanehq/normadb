//! Classification of a pack change (spec 05 §11).
//!
//! | Class | Effect |
//! |---|---|
//! | Online | Applies from the `pack` commit |
//! | Layout | Increments `layout_epoch`; the listed sidecars are rebuilt |
//! | Forbidden | Rejected with `pack_change_forbidden`, listing every violation |
//!
//! The classifier sees only the two packs, not the data, so it cannot tell
//! whether a removed item is "in use": removing a node kind, edge kind, tier,
//! flag, principal class or vector space is always forbidden. Removing a
//! facet or lexical field is a layout change (its sidecar is dropped);
//! removing an analyzer, pattern or closure profile is allowed (the new pack
//! is validated, so nothing in it refers to the removed item).
//!
//! Changing a node kind's `supersession` is always forbidden. Changing a
//! kind's `assertion` requirement or the `[assertion]` label is online: K8
//! is checked only on new items and on changes to `asserted_at`, and the
//! label is display only. A priority tuple change, including the
//! `asserted_at_*` components, is a layout change of the graph sidecars.
//!
//! A lexical field changes layout only when its indexed tokens or stored
//! positions change. Its `boost`, like `[bm25]`, is applied when a query is
//! scored, and renaming an analyzer or pattern changes no token.

use std::collections::{BTreeMap, BTreeSet};

use normadb_types::{ErrorCode, ErrorDetail, NormaError, Result};
use serde_json::json;

use crate::compiled::DomainPack;
use crate::model::{
    AnalyzerDef, FacetDef, FacetTarget, LexicalFieldDef, LexicalSource, PatternDef,
    PatternNormalize,
};

/// The rule name attached to every forbidden-change detail.
pub const PACK_CHANGE_RULE: &str = "pack_change";

/// The sidecars a layout change rebuilds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AffectedSidecars {
    /// `graph.out` / `graph.in`: priority order, edge `negative`, neighbour
    /// authority.
    pub graph: bool,
    /// The hints sidecar: which kinds are negative and their categories.
    pub hints: bool,
    /// The bitmaps sidecar: facets, `auth/<level>`.
    pub bitmaps: bool,
    /// Lexical fields to rebuild (or drop, if no longer declared).
    pub lexical_fields: BTreeSet<String>,
    /// Vector spaces to re-quantize.
    pub vector_spaces: BTreeSet<String>,
}

impl AffectedSidecars {
    /// Whether nothing is affected.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        !self.graph
            && !self.hints
            && !self.bitmaps
            && self.lexical_fields.is_empty()
            && self.vector_spaces.is_empty()
    }
}

/// The class of an allowed pack change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PackChangeResult {
    /// Applies from the commit; no sidecar changes.
    Online,
    /// Needs a new layout epoch with these sidecars rebuilt.
    Layout {
        /// What to rebuild.
        affected_sidecars: AffectedSidecars,
    },
}

/// Classifies the change from `old` to `new` (spec 05 §11).
///
/// Returns `pack_change_forbidden` listing every forbidden difference.
///
/// # Errors
///
/// `pack_change_forbidden`, with every forbidden difference in its details.
pub fn classify_pack_change(old: &DomainPack, new: &DomainPack) -> Result<PackChangeResult> {
    let forbidden = forbidden_changes(old, new);
    if !forbidden.is_empty() {
        return Err(NormaError::with_details(
            ErrorCode::PackChangeForbidden,
            format!("pack change is forbidden: {} violation(s)", forbidden.len()),
            forbidden,
        ));
    }
    let affected = layout_changes(old, new);
    Ok(if affected.is_empty() {
        PackChangeResult::Online
    } else {
        PackChangeResult::Layout {
            affected_sidecars: affected,
        }
    })
}

fn detail(what: &str, name: &str, message: String) -> ErrorDetail {
    ErrorDetail::rule(PACK_CHANGE_RULE, message).with_target(json!({ "type": what, "name": name }))
}

fn forbidden_changes(old: &DomainPack, new: &DomainPack) -> Vec<ErrorDetail> {
    let mut out = Vec::new();
    let (o, n) = (old.definition(), new.definition());

    if o.pack.id != n.pack.id {
        out.push(detail(
            "pack",
            &o.pack.id,
            format!("pack id changed from {:?} to {:?}", o.pack.id, n.pack.id),
        ));
    }

    for k in &o.node_kind {
        match new.node_kind_by_name(&k.name) {
            None => out.push(detail(
                "node_kind",
                &k.name,
                format!("node kind {:?} removed or renamed", k.name),
            )),
            Some(nk) => {
                if nk.class != k.class {
                    out.push(detail(
                        "node_kind",
                        &k.name,
                        format!(
                            "node kind {:?} class changed from {:?} to {:?}",
                            k.name, k.class, nk.class
                        ),
                    ));
                }
                if nk.supersession != k.supersession {
                    out.push(detail(
                        "node_kind",
                        &k.name,
                        format!(
                            "node kind {:?} supersession changed from {} to {}",
                            k.name, k.supersession, nk.supersession
                        ),
                    ));
                }
            }
        }
    }

    for e in &o.edge_kind {
        match new.edge_kind_by_name(&e.name) {
            None => out.push(detail(
                "edge_kind",
                &e.name,
                format!("edge kind {:?} removed or renamed", e.name),
            )),
            Some(ne) if ne.id != e.id => out.push(detail(
                "edge_kind",
                &e.name,
                format!(
                    "edge kind {:?} id changed from {} to {}",
                    e.name, e.id, ne.id
                ),
            )),
            Some(_) => {}
        }
    }

    for t in &o.tier {
        match new.tier_by_name(&t.name) {
            None => out.push(detail(
                "tier",
                &t.name,
                format!("tier {:?} removed or renamed", t.name),
            )),
            Some(rank) if rank != t.rank => out.push(detail(
                "tier",
                &t.name,
                format!("tier {:?} rank changed from {} to {rank}", t.name, t.rank),
            )),
            Some(_) => {}
        }
    }

    for f in &o.flag {
        match n.flag.iter().find(|x| x.name == f.name) {
            None => out.push(detail(
                "flag",
                &f.name,
                format!("flag {:?} removed or renamed", f.name),
            )),
            Some(nf) if nf.bit != f.bit => out.push(detail(
                "flag",
                &f.name,
                format!("flag {:?} bit changed from {} to {}", f.name, f.bit, nf.bit),
            )),
            Some(_) => {}
        }
    }

    for c in &o.principal_class {
        if !new.has_principal_class(&c.name) {
            out.push(detail(
                "principal_class",
                &c.name,
                format!("principal class {:?} removed or renamed", c.name),
            ));
        }
    }

    for v in &o.vector_space {
        match new.vector_space_by_name(&v.name) {
            None => out.push(detail(
                "vector_space",
                &v.name,
                format!("vector space {:?} removed or renamed", v.name),
            )),
            Some(nv) => {
                if nv.dim != v.dim {
                    out.push(detail(
                        "vector_space",
                        &v.name,
                        format!(
                            "vector space {:?} dim changed from {} to {}",
                            v.name, v.dim, nv.dim
                        ),
                    ));
                }
                if nv.metric != v.metric {
                    out.push(detail(
                        "vector_space",
                        &v.name,
                        format!(
                            "vector space {:?} metric changed from {:?} to {:?}",
                            v.name, v.metric, nv.metric
                        ),
                    ));
                }
            }
        }
    }
    out
}

/// How an analyzer turns text into tokens: its tokenizer, its filters and
/// its atomic patterns. The names of analyzers and patterns reach no token.
type Tokenization<'a> = (&'a str, &'a [String], Vec<(&'a str, PatternNormalize)>);

fn tokenization<'a>(pack: &'a DomainPack, analyzer: &str) -> Option<Tokenization<'a>> {
    let AnalyzerDef {
        name: _,
        tokenizer,
        atomic,
        filters,
    } = pack.analyzer_by_name(analyzer)?;
    let patterns = atomic
        .iter()
        .map(|p| {
            let PatternDef {
                name: _,
                regex,
                normalize,
            } = pack.pattern_by_name(p)?;
            Some((regex.as_str(), *normalize))
        })
        .collect::<Option<_>>()?;
    Some((tokenizer, filters, patterns))
}

/// What the bytes of a field's lexical sidecars depend on.
#[derive(PartialEq)]
struct LexicalContent<'a> {
    source: LexicalSource,
    positions: bool,
    default: Option<Tokenization<'a>>,
    by_variant: BTreeMap<&'a str, Option<Tokenization<'a>>>,
}

/// The indexed content of the lexical field `name`; `None` when the pack
/// does not declare it. The definition is destructured in full, so a new
/// key does not compile until it is placed here. `boost` is read when a
/// query is scored.
fn lexical_content<'a>(pack: &'a DomainPack, name: &str) -> Option<LexicalContent<'a>> {
    let LexicalFieldDef {
        name: _,
        source,
        analyzer,
        analyzer_by_variant,
        boost: _,
        positions,
    } = pack.lexical_field_by_name(name)?;
    Some(LexicalContent {
        source: *source,
        positions: *positions,
        default: tokenization(pack, analyzer),
        by_variant: analyzer_by_variant
            .iter()
            .map(|(variant, a)| (variant.as_str(), tokenization(pack, a)))
            .collect(),
    })
}

/// What the facet bitmaps depend on. `max_values` is checked on writes.
fn facet_content(facet: &FacetDef) -> (&str, FacetTarget, &str) {
    let FacetDef {
        name,
        on,
        key,
        max_values: _,
    } = facet;
    (name, *on, key)
}

fn layout_changes(old: &DomainPack, new: &DomainPack) -> AffectedSidecars {
    let mut out = AffectedSidecars::default();
    let (o, n) = (old.definition(), new.definition());

    if o.graph.priority != n.graph.priority {
        out.graph = true;
    }

    for k in &o.node_kind {
        if let Some(nk) = new.node_kind_by_name(&k.name) {
            if nk.authority != k.authority {
                out.graph = true;
                out.bitmaps = true;
            }
        }
    }

    for e in &o.edge_kind {
        if let Some(ne) = new.edge_kind_by_name(&e.name) {
            out.graph |= ne.negative != e.negative;
            out.hints |= ne.negative != e.negative || ne.category != e.category;
        }
    }

    let of: BTreeSet<_> = o.facet.iter().map(facet_content).collect();
    let nf: BTreeSet<_> = n.facet.iter().map(facet_content).collect();
    if of != nf {
        out.bitmaps = true;
    }

    let names: BTreeSet<&str> = o
        .lexical_field
        .iter()
        .chain(&n.lexical_field)
        .map(|f| f.name.as_str())
        .collect();
    for name in names {
        if lexical_content(old, name) != lexical_content(new, name) {
            out.lexical_fields.insert(name.to_owned());
        }
    }

    for v in &o.vector_space {
        if let Some(nv) = new.vector_space_by_name(&v.name) {
            if nv.resolved_clip().to_bits() != v.resolved_clip().to_bits() {
                out.vector_spaces.insert(v.name.clone());
            }
        }
    }
    out
}
