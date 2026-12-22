use std::collections::BTreeMap;

use normadb_arith::bloom::BloomFilter;
use normadb_pack::DomainPack;
use normadb_types::{NodeId, Result};

use crate::container::{ContainerParams, NrmxWriter, SidecarKind};
use crate::le::{invalid, to_u32, to_u64, u32s, u64s};

use super::types::{
    GraphDirection, GraphEdgeInput, GraphEntry, ENTRY_LEN, SKIP_MAX_RUNS, SKIP_MIN_ENTRIES,
};

fn entry_for(e: &GraphEdgeInput, edge_ord: u32, dir: GraphDirection) -> GraphEntry {
    let (neighbour, authority) = match dir {
        GraphDirection::Out => match e.dst {
            Some(d) => (d.get(), e.dst_authority),
            None => (0, 0),
        },
        GraphDirection::In => (e.src.get(), e.src_authority),
    };
    GraphEntry {
        neighbour,
        edge_ord,
        valid_from: e.valid_from,
        valid_to: e.valid_to,
        asserted_at: e.asserted_at,
        end_asserted_at: e.end_asserted_at,
        acl_set_id: e.acl_set_id,
        flags: e.flags,
        kind: e.kind,
        authority,
        severity: e.severity,
        lifecycle: e.lifecycle.as_u8(),
        tier: e.tier_rank,
    }
}

/// The two files of a segment's graph index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphFiles {
    /// `graph.out.nrmx`.
    pub out: Vec<u8>,
    /// `graph.in.nrmx`.
    pub inbound: Vec<u8>,
}

/// Builds both graph files from the edges the segment indexes (any order).
///
/// # Errors
///
/// As [`build_graph_direction`].
pub fn build_graph(
    pack: &DomainPack,
    params: ContainerParams,
    edges: &[GraphEdgeInput],
) -> Result<GraphFiles> {
    Ok(GraphFiles {
        out: build_graph_direction(pack, params, edges, GraphDirection::Out)?,
        inbound: build_graph_direction(pack, params, edges, GraphDirection::In)?,
    })
}

/// Builds one graph file.
///
/// # Errors
///
/// `invalid_request` when an `edge_id` repeats, an edge has neither a target node nor a mention, an assertion day is `DAY_MAX`, or a count exceeds `u32`.
pub fn build_graph_direction(
    pack: &DomainPack,
    params: ContainerParams,
    edges: &[GraphEdgeInput],
    dir: GraphDirection,
) -> Result<Vec<u8>> {
    let mut order: Vec<usize> = (0..edges.len()).collect();
    order.sort_unstable_by_key(|&i| edges[i].edge_id);
    if order
        .windows(2)
        .any(|w| edges[w[0]].edge_id == edges[w[1]].edge_id)
    {
        return Err(invalid("duplicate edge_id in graph input"));
    }
    to_u32(edges.len(), "edge count")?;

    let mut by_node: BTreeMap<u32, Vec<GraphEntry>> = BTreeMap::new();
    let mut ment: Vec<(u64, u32)> = Vec::new();
    for (ord, &i) in order.iter().enumerate() {
        let e = &edges[i];
        if e.dst.is_none() && e.mention_id.is_none() {
            return Err(invalid("an edge without a target node must have a mention"));
        }
        if !e.asserted_at.is_valid() || !e.end_asserted_at.is_valid() {
            return Err(invalid("edge assertion day is DAY_MAX"));
        }
        let ord = to_u32(ord, "edge ordinal")?;
        let node = match dir {
            GraphDirection::Out => Some(e.src.get()),
            GraphDirection::In => e.dst.map(NodeId::get),
        };
        if let Some(node) = node {
            by_node
                .entry(node)
                .or_default()
                .push(entry_for(e, ord, dir));
        }
        if dir == GraphDirection::Out {
            if let Some(m) = e.mention_id {
                ment.push((m.get(), ord));
            }
        }
    }
    ment.sort_unstable();

    let mut nodes = Vec::with_capacity(by_node.len());
    let mut offs = Vec::with_capacity(by_node.len() + 1);
    let mut ents = Vec::with_capacity(edges.len() * ENTRY_LEN);
    let mut skip = Vec::new();
    let mut nfilt = BloomFilter::with_capacity(to_u64(by_node.len()))?;
    let mut count = 0u64;
    for (node_index, (node, mut list)) in by_node.into_iter().enumerate() {
        list.sort_by(|a, b| {
            pack.compare_graph_entries(
                &a.priority_input(),
                a.edge_ord,
                &b.priority_input(),
                b.edge_ord,
            )
        });
        nodes.push(node);
        offs.push(count);
        nfilt.insert_u32(node);
        if list.len() >= SKIP_MIN_ENTRIES {
            let runs = runs_of(&list);
            if runs.len() <= SKIP_MAX_RUNS {
                skip.extend_from_slice(&to_u32(node_index, "node index")?.to_le_bytes());
                skip.extend_from_slice(&to_u32(runs.len(), "run count")?.to_le_bytes());
                for r in &runs {
                    skip.extend_from_slice(&r.kind.to_le_bytes());
                    skip.push(r.lifecycle);
                    skip.push(0);
                    skip.extend_from_slice(&r.first.to_le_bytes());
                    skip.extend_from_slice(&r.count.to_le_bytes());
                }
            }
        }
        for e in &list {
            ents.extend_from_slice(&e.encode());
        }
        count += to_u64(list.len());
    }
    offs.push(count);

    let mut ment_bytes = Vec::with_capacity(ment.len() * 12);
    for (m, o) in &ment {
        ment_bytes.extend_from_slice(&m.to_le_bytes());
        ment_bytes.extend_from_slice(&o.to_le_bytes());
    }

    let mut w = NrmxWriter::new(SidecarKind::Graph, params);
    w.section("nodes", u32s(&nodes))?;
    w.section("offs", u64s(&offs))?;
    w.section("ents", ents)?;
    w.section("skip", skip)?;
    w.section("nfilt", nfilt.into_bytes())?;
    w.section("ment", ment_bytes)?;
    w.finish()
}

/// A maximal run of equal `(kind, lifecycle)` in a slice.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct SkipRun {
    /// Edge kind `id`.
    pub(super) kind: u16,
    /// Lifecycle code.
    pub(super) lifecycle: u8,
    /// First entry of the run, relative to the slice.
    pub(super) first: u32,
    /// Number of entries.
    pub(super) count: u32,
}

fn runs_of(list: &[GraphEntry]) -> Vec<SkipRun> {
    let mut runs: Vec<SkipRun> = Vec::new();
    for (i, e) in list.iter().enumerate() {
        match runs.last_mut() {
            Some(r) if r.kind == e.kind && r.lifecycle == e.lifecycle => r.count += 1,
            _ => runs.push(SkipRun {
                kind: e.kind,
                lifecycle: e.lifecycle,
                first: u32::try_from(i).unwrap_or(u32::MAX),
                count: 1,
            }),
        }
    }
    runs
}
