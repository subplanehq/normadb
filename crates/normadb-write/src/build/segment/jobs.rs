//! Individual sidecar encoders.

use std::collections::BTreeMap;

use normadb_canonical::VectorRow;
use normadb_pack::model::{LexicalFieldDef, LexicalSource, VectorMetric as PackMetric};
use normadb_pack::DomainPack;
use normadb_sidecar::{
    build_bitmaps, build_graph_direction, build_hints, build_lexical, build_rows, build_temporal,
    build_uri, build_vector, build_vector_streaming, ContainerParams, GraphDirection,
    GraphEdgeInput, LexicalFormat, RedirectRow, RowsInput, RowsVersion, TempLocation,
    TemporalVersion, VectorCodeSource, VectorMetric, VectorSpaceParams, VersionAttrs,
};
use normadb_store::LexicalFieldStats;
use normadb_types::{NodeClass, NodeId, NormaError, PassageOrd, Result, ShadowRecord, VersionId};

use super::data::corrupt;
use super::sidecar::build_state;
use super::{SegmentData, SidecarBuildContext, SidecarFile};

fn class_name(c: NodeClass) -> &'static str {
    match c {
        NodeClass::Authority => "authority",
        NodeClass::Claim => "claim",
        NodeClass::Entity => "entity",
        NodeClass::Container => "container",
    }
}

pub(super) enum Job<'a> {
    Rows,
    Temporal,
    Bitmaps,
    Graph(GraphDirection),
    Hints,
    Vector(String),
    Lexical(&'a LexicalFieldDef),
    Uri,
}

pub(super) struct Shared<'a> {
    pub(super) data: &'a SegmentData,
    pub(super) ctx: &'a SidecarBuildContext,
    pub(super) pack: &'a DomainPack,
    pub(super) params: ContainerParams,
    pub(super) texts: BTreeMap<VersionId, String>,
    pub(super) graph: Vec<GraphEdgeInput>,
    pub(super) variants: BTreeMap<VersionId, (&'a str, Option<&'a str>)>,
    pub(super) shadows: BTreeMap<VersionId, Vec<ShadowRecord>>,
    pub(super) vector_location: Option<&'a TempLocation>,
}

pub(super) fn run_job(
    job: &Job<'_>,
    s: &Shared<'_>,
) -> Result<(String, SidecarFile, Option<LexicalFieldStats>)> {
    if let Job::Vector(space) = job {
        return Ok((format!("vector.{space}"), vector_sidecar(s, space)?, None));
    }
    let (name, bytes, stats) = run_memory_job(job, s)?;
    Ok((name, SidecarFile::Memory(bytes), stats))
}

fn run_memory_job(
    job: &Job<'_>,
    s: &Shared<'_>,
) -> Result<(String, Vec<u8>, Option<LexicalFieldStats>)> {
    Ok(match job {
        Job::Rows => ("rows".to_owned(), rows_sidecar(s)?, None),
        Job::Temporal => {
            let versions: Vec<TemporalVersion> = s
                .data
                .versions
                .iter()
                .map(|v| {
                    let st = build_state(s.ctx, v.version_id)?;
                    Ok(
                        TemporalVersion::new(st.valid_from, st.valid_to, st.asserted_at)
                            .with_shadows(
                                s.shadows.get(&v.version_id).cloned().unwrap_or_default(),
                            ),
                    )
                })
                .collect::<Result<_>>()?;
            (
                "temporal".to_owned(),
                build_temporal(s.params, &versions)?,
                None,
            )
        }
        Job::Bitmaps => ("bitmaps".to_owned(), bitmaps_sidecar(s)?, None),
        Job::Graph(dir) => {
            let name = match dir {
                GraphDirection::Out => "graph.out",
                GraphDirection::In => "graph.in",
            };
            let bytes = build_graph_direction(s.pack, s.params, &s.graph, *dir)?;
            (name.to_owned(), bytes, None)
        }
        Job::Hints => (
            "hints".to_owned(),
            build_hints(s.pack, s.params, &s.graph)?,
            None,
        ),
        Job::Vector(space) => (
            format!("vector.{space}"),
            vector_sidecar_in_memory(s, space)?,
            None,
        ),
        Job::Lexical(f) => {
            let (name, bytes, stats) = lexical_sidecar(s, f)?;
            (format!("lexical.{name}"), bytes, Some(stats))
        }
        Job::Uri => {
            let mut uris: Vec<(String, NodeId)> =
                Vec::with_capacity(s.data.nodes.len() + s.data.uri_aliases.len());
            uris.extend(s.data.nodes.iter().map(|n| (n.uri.clone(), n.node_id)));
            uris.extend(
                s.data
                    .uri_aliases
                    .iter()
                    .map(|a| (a.uri.clone(), a.node_id)),
            );
            ("uri".to_owned(), build_uri(s.params, &uris)?, None)
        }
    })
}

fn rows_sidecar(s: &Shared<'_>) -> Result<Vec<u8>> {
    let mut lookup_only_passage_counts: BTreeMap<VersionId, u32> = BTreeMap::new();
    for p in &s.data.passages {
        let n = lookup_only_passage_counts.entry(p.version_id).or_insert(0);
        *n = n.saturating_add(1);
    }
    let mut lookup_only_block_counts: BTreeMap<VersionId, u32> = BTreeMap::new();
    for b in &s.data.text_blocks {
        let n = lookup_only_block_counts.entry(b.version_id).or_insert(0);
        *n = n.saturating_add(1);
    }
    let input = RowsInput {
        versions: s
            .data
            .versions
            .iter()
            .map(|v| RowsVersion {
                version_id: v.version_id,
                node_id: v.node_id,
                passage_count: lookup_only_passage_counts
                    .get(&v.version_id)
                    .copied()
                    .unwrap_or(0),
                block_count: lookup_only_block_counts
                    .get(&v.version_id)
                    .copied()
                    .unwrap_or(0),
            })
            .collect(),
        indexed_edges: s.ctx.indexed_edges.iter().map(|e| e.edge.edge_id).collect(),
        canonical_edges: s.data.edges.iter().map(|e| e.edge_id).collect(),
        redirects: s
            .data
            .node_state
            .iter()
            .map(|r| RedirectRow {
                node_id: r.node_id,
                redirect_to: r.redirect_to,
                tx: r.tx,
            })
            .collect(),
    };
    build_rows(s.params, &input)
}

fn bitmaps_sidecar(s: &Shared<'_>) -> Result<Vec<u8>> {
    let mut attrs = Vec::with_capacity(s.data.versions.len());
    for v in &s.data.versions {
        let st = build_state(s.ctx, v.version_id)?;
        let node =
            s.ctx.nodes.get(&v.node_id).ok_or_else(|| {
                corrupt(format!("node {} missing from the build context", v.node_id))
            })?;
        let kind = s.pack.node_kind_by_name(&node.kind).ok_or_else(|| {
            NormaError::invalid_request(format!(
                "node {} has kind {:?}, which the pack does not declare",
                v.node_id, node.kind
            ))
        })?;
        let flags = (0u8..32)
            .filter(|b| st.flags.bits() & (1u32 << b) != 0)
            .filter_map(|b| s.pack.flag_name_by_bit(b).map(str::to_owned))
            .collect();
        let facet_values = s
            .pack
            .version_facets(Some(&node.attrs), &v.attrs)
            .map(|(name, value)| (name.to_owned(), value.to_owned()))
            .collect();
        attrs.push(VersionAttrs {
            node_kind: node.kind.clone(),
            node_class: class_name(kind.class).to_owned(),
            scope: node.scope.clone(),
            variant: (!v.variant.is_empty()).then(|| v.variant.clone()),
            lifecycle: st.lifecycle,
            tier: (!st.tier.is_empty()).then(|| st.tier.clone()),
            acl_set_id: st.acl_set_id.get(),
            flags,
            authority: kind.authority,
            facets: facet_values,
            void: v.void,
            asserted_at: st.asserted_at,
        });
    }
    build_bitmaps(s.params, &attrs)
}

fn vector_space_params(s: &Shared<'_>, space: &str) -> Result<VectorSpaceParams> {
    let def = s
        .pack
        .vector_space_by_name(space)
        .ok_or_else(|| NormaError::invalid_request(format!("unknown vector space {space:?}")))?;
    Ok(VectorSpaceParams {
        dim: def.dim,
        clip: def.resolved_clip(),
        metric: match def.metric {
            PackMetric::Cosine => VectorMetric::Cosine,
            PackMetric::Dot => VectorMetric::Dot,
        },
    })
}

fn passage_ords(data: &SegmentData) -> BTreeMap<(VersionId, u32), u32> {
    data.passages
        .iter()
        .zip(0u32..)
        .map(|(p, i)| ((p.version_id, p.seq), i))
        .collect()
}

#[cold]
#[inline(never)]
fn vector_without_passage(r: &VectorRow) -> NormaError {
    corrupt(format!(
        "vector of version {} seq {} has no passage",
        r.version_id, r.seq
    ))
}

fn segment_passage_count(data: &SegmentData) -> Result<u32> {
    u32::try_from(data.passages.len())
        .map_err(|_| NormaError::invalid_request("passage count exceeds u32"))
}

/// The vector rows of `space` for the segment's own versions: those of
/// passages of earlier segments are canonical only and get no sidecar
/// entry.
fn own_vector_rows<'d>(data: &'d SegmentData, space: &str) -> Vec<&'d VectorRow> {
    let rows = data.vectors.get(space).map_or(&[][..], Vec::as_slice);
    let own = data.own_version_ids();
    rows.iter()
        .filter(|r| own.contains(&r.version_id))
        .collect()
}

fn vector_sidecar_in_memory(s: &Shared<'_>, space: &str) -> Result<Vec<u8>> {
    let params = vector_space_params(s, space)?;
    let pord = passage_ords(s.data);
    let rows = own_vector_rows(s.data, space);
    let mut codes = Vec::with_capacity(rows.len());
    for r in rows {
        let ord = pord
            .get(&(r.version_id, r.seq))
            .ok_or_else(|| vector_without_passage(r))?;
        codes.push((PassageOrd::new(*ord), params.quantize(&r.vector)?));
    }
    let p = segment_passage_count(s.data)?;
    build_vector(s.params, params, p, &codes)
}

struct SegmentVectorCodes<'a> {
    rows: &'a [VectorRow],
    ords: &'a [u32],
    space: VectorSpaceParams,
}

impl VectorCodeSource for SegmentVectorCodes<'_> {
    fn len(&self) -> usize {
        self.rows.len()
    }

    fn scan(&self, visit: &mut dyn FnMut(PassageOrd, &[i8]) -> Result<()>) -> Result<()> {
        for (r, &ord) in self.rows.iter().zip(self.ords) {
            let code = self.space.quantize(&r.vector)?;
            visit(PassageOrd::new(ord), code.as_slice())?;
        }
        Ok(())
    }
}

fn vector_sidecar(s: &Shared<'_>, space: &str) -> Result<SidecarFile> {
    let Some(location) = s.vector_location else {
        return Ok(SidecarFile::Memory(vector_sidecar_in_memory(s, space)?));
    };
    let params = vector_space_params(s, space)?;
    let all = s.data.vectors.get(space).map_or(&[][..], Vec::as_slice);
    let own = s.data.own_version_ids();
    let own_len = all
        .iter()
        .position(|r| !own.contains(&r.version_id))
        .unwrap_or(all.len());
    let (rows, added) = all.split_at(own_len);
    if added.iter().any(|r| own.contains(&r.version_id)) {
        return Ok(SidecarFile::Memory(vector_sidecar_in_memory(s, space)?));
    }
    drop(own);
    let pord = passage_ords(s.data);
    let mut ords = Vec::with_capacity(rows.len());
    for r in rows {
        let ord = pord
            .get(&(r.version_id, r.seq))
            .ok_or_else(|| vector_without_passage(r))?;
        ords.push(*ord);
    }
    drop(pord);
    if !ords.windows(2).all(|w| matches!(w, [a, b] if a < b)) {
        return Ok(SidecarFile::Memory(vector_sidecar_in_memory(s, space)?));
    }
    let source = SegmentVectorCodes {
        rows,
        ords: &ords,
        space: params,
    };
    let p = segment_passage_count(s.data)?;
    Ok(SidecarFile::Streamed(build_vector_streaming(
        s.params, params, p, &source, location,
    )?))
}

fn lexical_tokens(
    pack: &DomainPack,
    f: &LexicalFieldDef,
    data: &SegmentData,
    texts: &BTreeMap<VersionId, String>,
    variants: &BTreeMap<VersionId, (&str, Option<&str>)>,
) -> Result<Vec<Vec<String>>> {
    let mut tokens: Vec<Vec<String>> = Vec::with_capacity(data.passages.len());
    for p in &data.passages {
        let (variant, title) = variants
            .get(&p.version_id)
            .copied()
            .ok_or_else(|| corrupt(format!("passage of unknown version {}", p.version_id)))?;
        let analyzer = pack
            .field_analyzer(&f.name, variant)
            .ok_or_else(|| corrupt(format!("lexical field {:?} is not in the pack", f.name)))?;
        let toks = match f.source {
            LexicalSource::Passage => {
                let text = texts
                    .get(&p.version_id)
                    .ok_or_else(|| corrupt(format!("no text for version {}", p.version_id)))?;
                let start = usize::try_from(p.byte_start).unwrap_or(usize::MAX);
                let end = start.saturating_add(usize::try_from(p.byte_len).unwrap_or(usize::MAX));
                let slice = text.get(start..end).ok_or_else(|| {
                    corrupt(format!(
                        "passage {}:{} [{start}, {end}) is not a valid span of the version text",
                        p.version_id, p.seq
                    ))
                })?;
                analyzer.analyze(slice)
            }
            LexicalSource::Title => title.map(|t| analyzer.analyze(t)).unwrap_or_default(),
        };
        tokens.push(toks);
    }
    Ok(tokens)
}

fn lexical_field_stats(tokens: &[Vec<String>]) -> LexicalFieldStats {
    LexicalFieldStats {
        docs: u64::try_from(tokens.len()).unwrap_or(u64::MAX),
        total_len: tokens
            .iter()
            .map(|t| {
                u64::try_from(
                    t.iter()
                        .filter(|x| x.len() <= normadb_pack::analyzers::MAX_TOKEN_BYTES)
                        .count(),
                )
                .unwrap_or(u64::MAX)
            })
            .sum(),
    }
}

/// What `data` contributes to the head's `lexical_stats`, from the rows
/// alone: the statistics its lexical sidecars would report, whatever the
/// row order.
///
/// # Errors
///
/// `corrupt` for a passage without its version, its text or a valid span.
pub fn lexical_stats_only(
    pack: &DomainPack,
    data: &SegmentData,
) -> Result<BTreeMap<String, LexicalFieldStats>> {
    let texts = data.version_texts()?;
    let variants = data
        .versions
        .iter()
        .map(|v| (v.version_id, (v.variant.as_str(), v.title.as_deref())))
        .collect();
    let mut out = BTreeMap::new();
    for f in &pack.definition().lexical_field {
        let tokens = lexical_tokens(pack, f, data, &texts, &variants)?;
        out.insert(f.name.clone(), lexical_field_stats(&tokens));
    }
    Ok(out)
}

fn lexical_sidecar(
    s: &Shared<'_>,
    f: &LexicalFieldDef,
) -> Result<(String, Vec<u8>, LexicalFieldStats)> {
    let tokens = lexical_tokens(s.pack, f, s.data, &s.texts, &s.variants)?;
    let stats = lexical_field_stats(&tokens);
    let format = if f.positions {
        LexicalFormat::Positions
    } else {
        LexicalFormat::Plain
    };
    Ok((
        f.name.clone(),
        build_lexical(s.params, &tokens, format)?,
        stats,
    ))
}
