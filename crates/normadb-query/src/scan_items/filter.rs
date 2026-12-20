//! Request validation and row filters of edge and mention scans.

use std::collections::{BTreeMap, BTreeSet};

use normadb_pack::model::Direction;
use normadb_types::{validate_uri, Day, EdgeId, NodeId, NormaError, Result, VersionId, DAY_MAX};

use crate::scan::DayBounds;
use crate::stage1;
use crate::state::{EdgeHead, MentionHead};
use crate::types::{ScanMode, ScanOrder, ScanRequest, ScanTarget, MAX_SCAN_ENDPOINT_URIS};
use crate::view::View;

#[cold]
#[inline(never)]
fn not_for_target(what: &str) -> NormaError {
    NormaError::invalid_request(format!("{what} applies to target versions only"))
}

#[cold]
#[inline(never)]
fn not_for_mentions(what: &str) -> NormaError {
    NormaError::invalid_request(format!(
        "mentions have no {what} applies to versions and edges"
    ))
}

fn validate_endpoint(
    one: Option<&String>,
    many: &[String],
    prefix: Option<&String>,
    name: &str,
) -> Result<()> {
    let forms =
        usize::from(one.is_some()) + usize::from(!many.is_empty()) + usize::from(prefix.is_some());
    if forms > 1 {
        return Err(NormaError::invalid_request(format!(
            "give one of filter.{name}_uri, filter.{name}_uris and filter.{name}_uri_prefix"
        )));
    }
    if many.len() > MAX_SCAN_ENDPOINT_URIS {
        return Err(NormaError::invalid_request(format!(
            "filter.{name}_uris takes at most {MAX_SCAN_ENDPOINT_URIS} URIs"
        )));
    }
    if let Some(p) = prefix {
        validate_uri(p).map_err(|e| {
            NormaError::invalid_request(format!("filter.{name}_uri_prefix: {}", e.message()))
        })?;
    }
    Ok(())
}

/// Rejects the members of a scan request that have no meaning for an
/// edge or mention scan.
pub(crate) fn validate(req: &ScanRequest) -> Result<()> {
    let f = &req.filter;
    let version_only = [
        (req.include_superseded, "include_superseded"),
        (req.text.is_some(), "text"),
        (
            req.order != ScanOrder::ValidFromAsc,
            "order valid_from_desc",
        ),
        (!f.scope.is_empty(), "filter.scope"),
        (!f.variants.is_empty(), "filter.variants"),
        (!f.facets.is_empty(), "filter.facets"),
        (!f.nodes.is_empty(), "filter.nodes"),
    ];
    if let Some((_, what)) = version_only.iter().find(|(set, _)| *set) {
        return Err(not_for_target(what));
    }
    if req.projection.include_facets {
        return Err(not_for_target("include_facets"));
    }
    if req.target == ScanTarget::Mentions {
        if let Some(what) = req.projection.first_requested() {
            return Err(not_for_mentions(&format!("metadata projection; {what}")));
        }
        if req.mode == ScanMode::Timeline {
            return Err(not_for_mentions("valid time; mode timeline"));
        }
        if req.valid_from.is_some() {
            return Err(not_for_mentions("valid time; valid_from"));
        }
        if !f.exclude_flags.is_empty() {
            return Err(not_for_mentions("flags; filter.exclude_flags"));
        }
        if let Some(what) = f.first_endpoint() {
            return Err(not_for_mentions(&format!("endpoints; {what}")));
        }
    }
    validate_endpoint(
        f.src_uri.as_ref(),
        &f.src_uris,
        f.src_uri_prefix.as_ref(),
        "src",
    )?;
    validate_endpoint(
        f.dst_uri.as_ref(),
        &f.dst_uris,
        f.dst_uri_prefix.as_ref(),
        "dst",
    )
}

/// One end of an edge scan's endpoint filter: the nodes its URIs, or the
/// URIs starting with its prefix, name: each one's survivor and every
/// node redirected to it.
pub(super) struct Endpoint {
    members: BTreeSet<NodeId>,
}

impl Endpoint {
    async fn resolve(
        view: &View,
        one: Option<&String>,
        many: &[String],
        prefix: Option<&String>,
    ) -> Result<Option<Self>> {
        if one.is_none() && many.is_empty() && prefix.is_none() {
            return Ok(None);
        }
        let mut nodes = BTreeSet::new();
        for uri in one.into_iter().chain(many) {
            nodes.extend(view.resolve_uri(uri).await?);
        }
        if let Some(p) = prefix {
            nodes.extend(view.nodes_by_uri_prefix(p).await?);
        }
        let survivors: BTreeSet<NodeId> = nodes
            .into_iter()
            .map(|n| view.redirects.resolve(n))
            .collect();
        let members = survivors
            .into_iter()
            .flat_map(|s| view.redirects.members_iter(s))
            .collect();
        Ok(Some(Self { members }))
    }

    pub(super) fn matches(&self, node: NodeId) -> bool {
        self.members.contains(&node)
    }

    async fn heads(
        &self,
        view: &View,
        dir: Direction,
        kinds: Option<&BTreeSet<u16>>,
    ) -> Result<BTreeMap<EdgeId, EdgeHead>> {
        view.adjacency_heads(&self.members, dir, kinds).await
    }
}

pub(super) struct Filter {
    timeline: bool,
    bounds: DayBounds,
    pub(super) count: bool,
    kinds: Option<BTreeSet<u16>>,
    pub(super) src: Option<Endpoint>,
    pub(super) dst: Option<Endpoint>,
    mask: u32,
}

#[inline]
fn overlaps(a_from: Day, a_to: Day, b_from: Day, b_to: Day) -> bool {
    a_from.max(b_from) < a_to.min(b_to)
}

impl Filter {
    pub(super) async fn new(view: &View, req: &ScanRequest) -> Result<Self> {
        let pack = view.pack();
        let kinds = if req.filter.kinds.is_empty() {
            None
        } else {
            let mut ids = BTreeSet::new();
            for k in &req.filter.kinds {
                let id = if req.target == ScanTarget::Edges {
                    pack.edge_kind_by_name(k).map(|d| d.id)
                } else {
                    pack.node_kind_index(k).and_then(|i| u16::try_from(i).ok())
                };
                let id = id.ok_or_else(|| {
                    let what = if req.target == ScanTarget::Edges {
                        "edge"
                    } else {
                        "node"
                    };
                    NormaError::invalid_request(format!("unknown {what} kind {k:?}"))
                })?;
                ids.insert(id);
            }
            Some(ids)
        };
        let f = &req.filter;
        let src = Endpoint::resolve(
            view,
            f.src_uri.as_ref(),
            &f.src_uris,
            f.src_uri_prefix.as_ref(),
        )
        .await?;
        let dst = Endpoint::resolve(
            view,
            f.dst_uri.as_ref(),
            &f.dst_uris,
            f.dst_uri_prefix.as_ref(),
        )
        .await?;
        Ok(Self {
            timeline: req.mode == ScanMode::Timeline,
            bounds: DayBounds::of(req),
            count: req.count,
            kinds,
            src,
            dst,
            mask: stage1::exclude_mask(view, f)?,
        })
    }

    pub(super) fn has_endpoints(&self) -> bool {
        self.src.is_some() || self.dst.is_some()
    }

    /// The edges touching the endpoint filter's nodes, from their
    /// adjacency lists: any source node's outgoing edges, any destination
    /// node's incoming edges, and both when both ends are filtered.
    pub(super) async fn endpoint_heads(&self, view: &View) -> Result<Vec<(EdgeId, EdgeHead)>> {
        let kinds = self.kinds.as_ref();
        let src = match &self.src {
            Some(ep) => Some(ep.heads(view, Direction::Out, kinds).await?),
            None => None,
        };
        let dst = match &self.dst {
            Some(ep) => Some(ep.heads(view, Direction::In, kinds).await?),
            None => None,
        };
        Ok(match (src, dst) {
            (Some(s), Some(d)) => s.into_iter().filter(|(id, _)| d.contains_key(id)).collect(),
            (Some(one), None) | (None, Some(one)) => one.into_iter().collect(),
            (None, None) => Vec::new(),
        })
    }

    fn kind_ok(&self, kind: Option<u16>) -> bool {
        self.kinds
            .as_ref()
            .is_none_or(|ks| kind.is_some_and(|k| ks.contains(&k)))
    }

    pub(super) fn edge_ok(&self, view: &View, e: &EdgeHead) -> bool {
        let ctx = &view.ctx;
        let temporal = if self.timeline {
            let cutoff = ctx.assertion_cutoff;
            let end = match (cutoff, e.end_asserted_at.as_day()) {
                (Some(a), Some(ea)) if ea > a => DAY_MAX,
                _ => e.valid_to,
            };
            e.asserted_at.passes_cutoff(cutoff)
                && overlaps(e.valid_from, end, self.bounds.from, self.bounds.to)
        } else {
            ctx.edge_covers(e.valid_from, e.valid_to, e.asserted_at, e.end_asserted_at)
        };
        temporal
            && ctx.lifecycle_ok(e.lifecycle)
            && ctx.tier_ok(e.tier)
            && e.flags & self.mask == 0
            && self.bounds.vf_in_range(e.valid_from)
            && self.kind_ok(Some(e.kind))
            && view.satisfied.contains(e.acl)
    }

    pub(super) fn mention_ok(
        &self,
        view: &View,
        m: &MentionHead,
        anchors: &mut BTreeMap<VersionId, bool>,
    ) -> bool {
        view.ctx.lifecycle_ok(m.lifecycle)
            && self.kind_ok(m.kind)
            && *anchors
                .entry(m.version)
                .or_insert_with(|| super::anchor_visible(view, m.version))
    }
}
