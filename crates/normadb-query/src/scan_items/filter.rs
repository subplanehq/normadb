//! Request validation and row filters of edge and mention scans.

use std::collections::{BTreeMap, BTreeSet};

use normadb_pack::model::Direction;
use normadb_types::{validate_uri, Day, EdgeId, NodeId, NormaError, Result, VersionId, DAY_MAX};

use crate::scan::DayBounds;
use crate::stage1;
use crate::state::{EdgeHead, MentionHead};
use crate::types::{ScanMode, ScanOrder, ScanRequest, ScanTarget, MAX_SCAN_ENDPOINT_URIS};
use crate::view::{Mode, View};

/// The most URI sidecar pages (summed over the segments) a prefix endpoint
/// is expanded from: a prefix that may span more is matched edge by edge
/// instead, so its cost never grows with the URIs under it.
pub(super) const PREFIX_EXPAND_PAGES: usize = 2;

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

/// One end of an edge scan's endpoint filter.
pub(super) enum Endpoint {
    /// The nodes its URIs, or the URIs starting with its prefix, name:
    /// each one's survivor and every node redirected to it.
    Members(BTreeSet<NodeId>),
    /// An index read's prefix that may span more than
    /// [`PREFIX_EXPAND_PAGES`] URI pages: an edge end matches when a node
    /// of its redirect class has a URI starting with it, tested edge by
    /// edge; never expanded.
    Prefix(String),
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
            if matches!(view.mode, Mode::Index)
                && view.uri_prefix_pages(p).await? > PREFIX_EXPAND_PAGES
            {
                return Ok(Some(Self::Prefix(p.clone())));
            }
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
        Ok(Some(Self::Members(members)))
    }

    /// Whether `node` (an edge end, `None` for none) matches; `classes`
    /// caches prefix matches by survivor.
    async fn matches(
        &self,
        view: &View,
        node: Option<NodeId>,
        classes: &mut BTreeMap<NodeId, bool>,
    ) -> Result<bool> {
        let Some(node) = node else {
            return Ok(false);
        };
        match self {
            Self::Members(m) => Ok(m.contains(&node)),
            Self::Prefix(p) => {
                let s = view.redirects.resolve(node);
                if let Some(&hit) = classes.get(&s) {
                    return Ok(hit);
                }
                let hit = view.class_has_uri_prefix(s, p).await?;
                classes.insert(s, hit);
                Ok(hit)
            }
        }
    }
}

/// The prefix matches of the edge ends an edge scan has tested, by end
/// (source, destination) and survivor.
#[derive(Default)]
pub(super) struct EndMatches {
    src: BTreeMap<NodeId, bool>,
    dst: BTreeMap<NodeId, bool>,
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

    /// The edges touching the member nodes of the endpoint filter, from
    /// their adjacency lists: any source node's outgoing edges, any
    /// destination node's incoming edges, and both when both ends list
    /// members. `None` when no end lists members (every filtered end is
    /// an unexpanded prefix): the caller walks every edge instead.
    pub(super) async fn member_heads(
        &self,
        view: &View,
    ) -> Result<Option<Vec<(EdgeId, EdgeHead)>>> {
        let kinds = self.kinds.as_ref();
        let src = match &self.src {
            Some(Endpoint::Members(m)) => {
                Some(view.adjacency_heads(m, Direction::Out, kinds).await?)
            }
            _ => None,
        };
        let dst = match &self.dst {
            Some(Endpoint::Members(m)) => {
                Some(view.adjacency_heads(m, Direction::In, kinds).await?)
            }
            _ => None,
        };
        Ok(match (src, dst) {
            (Some(s), Some(d)) => {
                Some(s.into_iter().filter(|(id, _)| d.contains_key(id)).collect())
            }
            (Some(one), None) | (None, Some(one)) => Some(one.into_iter().collect()),
            (None, None) => None,
        })
    }

    /// Whether both ends of `h` match the endpoint filter (an end it does
    /// not filter always matches).
    pub(super) async fn ends_match(
        &self,
        view: &View,
        h: &EdgeHead,
        seen: &mut EndMatches,
    ) -> Result<bool> {
        self.ends_match_where(view, h, seen, |_| true).await
    }

    /// Whether the unexpanded prefix ends of `h` match: for an edge from
    /// [`Self::member_heads`], whose member ends hold by construction.
    pub(super) async fn prefixes_match(
        &self,
        view: &View,
        h: &EdgeHead,
        seen: &mut EndMatches,
    ) -> Result<bool> {
        self.ends_match_where(view, h, seen, |ep| matches!(ep, Endpoint::Prefix(_)))
            .await
    }

    async fn ends_match_where(
        &self,
        view: &View,
        h: &EdgeHead,
        seen: &mut EndMatches,
        tested: fn(&Endpoint) -> bool,
    ) -> Result<bool> {
        if let Some(ep) = self.src.as_ref().filter(|ep| tested(ep)) {
            if !ep.matches(view, h.src, &mut seen.src).await? {
                return Ok(false);
            }
        }
        match self.dst.as_ref().filter(|ep| tested(ep)) {
            Some(ep) => ep.matches(view, h.dst, &mut seen.dst).await,
            None => Ok(true),
        }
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
