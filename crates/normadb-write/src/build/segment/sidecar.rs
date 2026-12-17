//! Sidecar containers and parallel sidecar assembly.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};

use normadb_canonical::{VersionRow, VersionStateRow};
use normadb_pack::DomainPack;
use normadb_sidecar::{
    ContainerParams, GraphDirection, GraphEdgeInput, StreamedFile, TempLocation,
};
use normadb_store::{LexicalFieldStats, SegmentZoneMap};
use normadb_types::{Day, LayoutEpoch, NodeId, NormaError, Result, SegmentId, VersionId};
use rayon::prelude::*;

use crate::build::analyzers::PackAnalyzers;
use crate::build::resolution::SupersessionPolicy;

#[cfg(test)]
static SIDECAR_JOBS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Count of sidecar encoding jobs run in this test binary.
#[cfg(test)]
pub(crate) fn sidecar_jobs_run() -> usize {
    SIDECAR_JOBS.load(std::sync::atomic::Ordering::Relaxed)
}

use super::data::corrupt;
use super::jobs::{run_job, Job, Shared};
use super::{SegmentData, SidecarBuildContext};

/// Every sidecar of one segment, with the statistics the manifest records.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BuiltSidecars {
    /// Sidecar bytes by name (`rows`, `temporal`, `bitmaps`, `graph.out`,
    /// `graph.in`, `hints`, `vector.<space>`, `lexical.<field>`, `uri`).
    pub files: BTreeMap<String, Vec<u8>>,
    /// Per lexical field: passages and total token length in this segment.
    pub lexical_stats: BTreeMap<String, LexicalFieldStats>,
    /// The zone map over the segment's versions at build time.
    pub zone: SegmentZoneMap,
}

impl BuiltSidecars {
    /// SHA-256 of every sidecar, by name.
    #[must_use]
    pub fn hashes(&self) -> BTreeMap<String, normadb_types::Sha256> {
        self.files
            .iter()
            .map(|(k, v)| (k.clone(), normadb_types::Sha256::digest(v)))
            .collect()
    }
}

/// One built sidecar: in memory, or in a temporary file.
#[derive(Debug)]
pub enum SidecarFile {
    /// The bytes.
    Memory(Vec<u8>),
    /// A temporary file with its size and SHA-256.
    Streamed(StreamedFile),
}

impl SidecarFile {
    /// The size in bytes.
    #[must_use]
    pub fn size(&self) -> u64 {
        match self {
            Self::Memory(b) => u64::try_from(b.len()).unwrap_or(u64::MAX),
            Self::Streamed(f) => f.size(),
        }
    }

    /// The SHA-256 of the file.
    #[must_use]
    pub fn sha256(&self) -> normadb_types::Sha256 {
        match self {
            Self::Memory(b) => normadb_types::Sha256::digest(b),
            Self::Streamed(f) => f.sha256(),
        }
    }

    /// The bytes, read into memory when streamed.
    ///
    /// # Errors
    ///
    /// The errors of [`StreamedFile::read_to_vec`].
    pub fn into_bytes(self) -> Result<Vec<u8>> {
        match self {
            Self::Memory(b) => Ok(b),
            Self::Streamed(f) => f.read_to_vec(),
        }
    }
}

/// Every sidecar of one segment, the large ones possibly as temporary
/// files: the output of [`build_all_sidecars_streamed`].
#[derive(Debug, Default)]
pub struct StreamedSidecars {
    /// Sidecars by name, as in [`BuiltSidecars::files`].
    pub files: BTreeMap<String, SidecarFile>,
    /// Per lexical field: passages and total token length in this segment.
    pub lexical_stats: BTreeMap<String, LexicalFieldStats>,
    /// The zone map over the segment's versions at build time.
    pub zone: SegmentZoneMap,
}

impl StreamedSidecars {
    /// SHA-256 of every sidecar, by name.
    #[must_use]
    pub fn hashes(&self) -> BTreeMap<String, normadb_types::Sha256> {
        self.files
            .iter()
            .map(|(k, v)| (k.clone(), v.sha256()))
            .collect()
    }

    /// Every sidecar in memory.
    ///
    /// # Errors
    ///
    /// The errors of [`SidecarFile::into_bytes`].
    pub fn into_built(self) -> Result<BuiltSidecars> {
        let mut files = BTreeMap::new();
        for (name, file) in self.files {
            files.insert(name, file.into_bytes()?);
        }
        Ok(BuiltSidecars {
            files,
            lexical_stats: self.lexical_stats,
            zone: self.zone,
        })
    }
}

/// Builds every sidecar of a segment (spec 04 §3–§10). See
/// [`build_all_sidecars_with`].
///
/// # Errors
///
/// As [`build_all_sidecars_with`], and an error if the pack's analyzers do
/// not compile.
pub fn build_all_sidecars(
    data: &SegmentData,
    ctx: &SidecarBuildContext,
    pack: &DomainPack,
    layout_epoch: LayoutEpoch,
    segment_id: SegmentId,
) -> Result<BuiltSidecars> {
    let analyzers = PackAnalyzers::compile(pack)?;
    build_all_sidecars_with(data, ctx, pack, &analyzers, layout_epoch, segment_id)
}

/// Builds every sidecar of a segment with precompiled analyzers.
///
/// `data` must be in the row order of
/// [`sort_segment_data`](crate::build::segment::sort_segment_data). Sidecars are
/// built in parallel on the current rayon pool; the bytes do not depend on
/// the number of threads.
///
/// # Errors
///
/// `invalid_request` if `data` is not in row order, names a vector space,
/// node kind or edge kind the pack does not declare, or yields a duplicate
/// sidecar name; `corrupt` if `data` and `ctx` disagree (a version, node or
/// passage missing from one of them); any error of a sidecar encoder.
pub fn build_all_sidecars_with(
    data: &SegmentData,
    ctx: &SidecarBuildContext,
    pack: &DomainPack,
    analyzers: &PackAnalyzers,
    layout_epoch: LayoutEpoch,
    segment_id: SegmentId,
) -> Result<BuiltSidecars> {
    build_sidecar_files(data, ctx, pack, analyzers, layout_epoch, segment_id, None)?.into_built()
}

/// Builds every sidecar of a segment as [`build_all_sidecars_with`] does,
/// byte for byte, except that vector sidecars are built out of core
/// ([`build_vector_streaming`](normadb_sidecar::build_vector_streaming))
/// into temporary files under `location` instead of in memory.
///
/// # Errors
///
/// As [`build_all_sidecars_with`], and `unavailable` when a temporary file
/// fails.
pub fn build_all_sidecars_streamed(
    data: &SegmentData,
    ctx: &SidecarBuildContext,
    pack: &DomainPack,
    analyzers: &PackAnalyzers,
    layout_epoch: LayoutEpoch,
    segment_id: SegmentId,
    location: &TempLocation,
) -> Result<StreamedSidecars> {
    build_sidecar_files(
        data,
        ctx,
        pack,
        analyzers,
        layout_epoch,
        segment_id,
        Some(location),
    )
}

fn build_sidecar_files(
    data: &SegmentData,
    ctx: &SidecarBuildContext,
    pack: &DomainPack,
    analyzers: &PackAnalyzers,
    layout_epoch: LayoutEpoch,
    segment_id: SegmentId,
    vector_location: Option<&TempLocation>,
) -> Result<StreamedSidecars> {
    let key = |v: &VersionRow| {
        ctx.version_states
            .get(&v.version_id)
            .map(|s| (s.valid_from, v.node_id, v.version_id))
    };
    for w in data.versions.windows(2) {
        let [a, b] = w else { continue };
        if key(a) >= key(b) {
            return Err(NormaError::invalid_request(
                "segment versions are not in (valid_from, node_id, version_id) order",
            ));
        }
    }
    for space in data.vectors.keys() {
        if pack.vector_space_by_name(space).is_none() {
            return Err(NormaError::invalid_request(format!(
                "vectors for space {space:?}, which the pack does not declare"
            )));
        }
    }
    let params = ContainerParams::new(layout_epoch, segment_id, pack.hash());
    let policy = SupersessionPolicy::from_pack(pack);
    let (texts, (graph, shadows)) = rayon::join(
        || data.version_texts(),
        || (graph_inputs(ctx, pack), ctx.shadows(&policy)),
    );
    let graph = graph?;
    let shadows = shadows?;
    let texts = texts?;
    let variants = data
        .versions
        .iter()
        .map(|v| (v.version_id, (v.variant.as_str(), v.title.as_deref())))
        .collect();
    let shared = Shared {
        data,
        ctx,
        pack,
        analyzers,
        params,
        texts,
        graph,
        variants,
        shadows,
        vector_location,
    };

    let mut jobs = vec![
        Job::Rows,
        Job::Temporal,
        Job::Bitmaps,
        Job::Graph(GraphDirection::Out),
        Job::Graph(GraphDirection::In),
        Job::Hints,
    ];
    jobs.extend(
        pack.definition()
            .vector_space
            .iter()
            .map(|s| Job::Vector(s.name.clone())),
    );
    jobs.extend((0..analyzers.fields().len()).map(Job::Lexical));
    jobs.push(Job::Uri);

    let built: Vec<(String, SidecarFile, Option<LexicalFieldStats>)> = jobs
        .par_iter()
        .map(|j| {
            #[cfg(test)]
            SIDECAR_JOBS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            run_job(j, &shared)
        })
        .collect::<Result<_>>()?;

    let mut out = StreamedSidecars {
        zone: zone_map(data, ctx),
        ..Default::default()
    };
    for (name, bytes, stats) in built {
        if let Some(s) = stats {
            let field = name.strip_prefix("lexical.").unwrap_or(&name);
            out.lexical_stats.insert(field.to_owned(), s);
        }
        match out.files.entry(name) {
            Entry::Vacant(slot) => {
                slot.insert(bytes);
            }
            Entry::Occupied(slot) => {
                return Err(NormaError::invalid_request(format!(
                    "duplicate sidecar name {}",
                    slot.key()
                )));
            }
        }
    }
    Ok(out)
}

pub(crate) fn wal_entry_metadata(
    analyzers: &PackAnalyzers,
    data: &SegmentData,
    ctx: &SidecarBuildContext,
) -> Result<(SegmentZoneMap, BTreeMap<String, LexicalFieldStats>)> {
    let zone = zone_map(data, ctx);
    let lexical = super::jobs::lexical_stats_only(analyzers, data)?;
    Ok((zone, lexical))
}

fn zone_map(data: &SegmentData, ctx: &SidecarBuildContext) -> SegmentZoneMap {
    let states = data
        .versions
        .iter()
        .filter_map(|v| ctx.version_states.get(&v.version_id));
    let mut min_from: Option<Day> = None;
    let mut max_to: Option<Day> = None;
    let mut min_asserted: Option<Day> = None;
    let mut has_undated = false;
    let mut assertion = |a: normadb_types::Assertion| match a.as_day() {
        Some(d) => min_asserted = Some(min_asserted.map_or(d, |m| m.min(d))),
        None => has_undated = true,
    };
    for s in states {
        min_from = Some(min_from.map_or(s.valid_from, |d| d.min(s.valid_from)));
        max_to = Some(max_to.map_or(s.valid_to, |d| d.max(s.valid_to)));
        assertion(s.asserted_at);
    }
    for e in &ctx.indexed_edges {
        assertion(e.state.asserted_at);
    }
    let mut scopes = BTreeSet::new();
    let node_ids = data
        .versions
        .iter()
        .map(|v| v.node_id)
        .chain(data.nodes.iter().map(|n| n.node_id));
    for n in node_ids {
        if let Some(m) = ctx.nodes.get(&n) {
            scopes.insert(m.scope.split('/').next().unwrap_or("").to_owned());
        }
    }
    SegmentZoneMap {
        min_valid_from: min_from,
        max_valid_to: max_to,
        min_asserted_at: min_asserted,
        has_undated,
        scopes: scopes.into_iter().collect(),
    }
}

/// The build-time state of a version of the segment.
#[inline]
pub(super) fn build_state(ctx: &SidecarBuildContext, id: VersionId) -> Result<&VersionStateRow> {
    ctx.version_states
        .get(&id)
        .ok_or_else(|| corrupt(format!("version {id} has no build-time state")))
}

fn node_authority(pack: &DomainPack, ctx: &SidecarBuildContext, id: NodeId) -> Result<u16> {
    let meta = ctx
        .nodes
        .get(&id)
        .ok_or_else(|| corrupt(format!("node {id} missing from the build context")))?;
    pack.node_kind_by_name(&meta.kind)
        .map(|k| k.authority)
        .ok_or_else(|| {
            NormaError::invalid_request(format!(
                "node {id} has kind {:?}, which the pack does not declare",
                meta.kind
            ))
        })
}

fn graph_inputs(ctx: &SidecarBuildContext, pack: &DomainPack) -> Result<Vec<GraphEdgeInput>> {
    let mut out = Vec::with_capacity(ctx.indexed_edges.len());
    for ie in &ctx.indexed_edges {
        let e = &ie.edge;
        let kind = pack.edge_kind_by_name(&e.kind).ok_or_else(|| {
            NormaError::invalid_request(format!(
                "edge {} has kind {:?}, which the pack does not declare",
                e.edge_id, e.kind
            ))
        })?;
        let dst = e.dst_node.or_else(|| {
            e.dst_mention
                .and_then(|m| ctx.mention_targets.get(&m).copied())
        });
        out.push(GraphEdgeInput {
            edge_id: e.edge_id,
            src: e.src_node,
            dst,
            mention_id: e.dst_mention,
            valid_from: ie.state.valid_from,
            valid_to: ie.state.valid_to,
            asserted_at: ie.state.asserted_at,
            end_asserted_at: ie.state.end_asserted_at,
            acl_set_id: ie.state.acl_set_id.get(),
            flags: ie.state.flags.bits(),
            kind: kind.id,
            severity: e.severity,
            lifecycle: ie.state.lifecycle,
            tier_rank: pack.tier_by_name(&ie.state.tier).unwrap_or(0),
            src_authority: node_authority(pack, ctx, e.src_node)?,
            dst_authority: match dst {
                Some(d) => node_authority(pack, ctx, d)?,
                None => 0,
            },
        });
    }
    out.sort_by_key(|g| g.edge_id);
    Ok(out)
}
