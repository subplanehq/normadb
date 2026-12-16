use std::collections::BTreeMap;

use normadb_canonical::{AclSetRow, EdgeRow, EdgeStateRow, NodeRow, VersionRow, VersionStateRow};
use normadb_types::{
    AclSetId, Assertion, Day, EdgeId, Flags, Lifecycle, NodeId, Result, SegmentId, Sha256, Source,
    Span, Tx, VersionId, DAY_MAX,
};
use normadb_write::build::SegmentData;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Shape {
    pub(crate) nodes: u32,
    pub(crate) versions: u64,
    pub(crate) edges: u64,
    pub(crate) segments: u64,
}

const NODE_KINDS: [(&str, u64); 6] = [
    ("statute_section", 50),
    ("regulation_section", 25),
    ("judgment", 8),
    ("holding", 8),
    ("guidance", 5),
    ("defined_term", 4),
];

const EDGE_KINDS: [(&str, u64); 10] = [
    ("cites", 45),
    ("part_of", 12),
    ("uses_term", 10),
    ("interprets", 8),
    ("amends", 6),
    ("implements", 6),
    ("follows", 5),
    ("decided_in", 4),
    ("exception_to", 2),
    ("repeals", 2),
];

struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            0
        } else {
            self.next_u64() % n
        }
    }

    fn weighted<'a>(&mut self, items: &[(&'a str, u64)]) -> &'a str {
        let total: u64 = items.iter().map(|(_, w)| w).sum();
        let mut r = self.below(total);
        for (name, w) in items {
            if r < *w {
                return name;
            }
            r -= w;
        }
        items.first().map_or("cites", |(n, _)| n)
    }

    fn skewed(&mut self, n: u64) -> u64 {
        let a = self.below(n);
        let b = self.below(n);
        a.saturating_mul(b) / n.max(1)
    }
}

fn source(kind: &str, n: u64) -> Source {
    Source {
        uri: format!("https://www.law.example.gov/{kind}/text/{}/{n}", n % 54),
        locator: Some(format!("§ {n}")),
        retrieved_at: None,
        sha256: None,
        producer: "ingest-uscode".into(),
        producer_version: Some("2.3.1".into()),
    }
}

fn day(rng: &mut Rng) -> Result<Day> {
    let year = 1990 + i64::try_from(rng.below(35)).unwrap_or(0);
    let month = u32::try_from(1 + rng.below(12)).unwrap_or(1);
    Day::from_ymd(year, month, 1)
}

fn batch(t: u64) -> String {
    format!("01JF{t:022}")
}

pub(crate) fn legal_corpus(shape: Shape) -> Result<Vec<(SegmentId, SegmentData)>> {
    let mut rng = Rng(0x5EED);
    let segs = shape.segments.max(1);
    let mut out = Vec::new();
    let mut node_kind: Vec<&str> = Vec::new();
    let mut next_node: u32 = 0;
    let mut next_version: u64 = 0;
    let mut next_edge: u64 = 0;
    for s in 1..=segs {
        let t = Tx::try_new(s)?;
        let mut d = SegmentData::default();
        if s == 1 {
            d.acl_sets.push(AclSetRow {
                acl_set_id: AclSetId::try_new(1)?,
                allow: vec!["public".into()],
                deny: Vec::new(),
                created_tx: t,
            });
        }
        let node_goal = u32::try_from(u64::from(shape.nodes) * s / segs).unwrap_or(shape.nodes);
        while next_node < node_goal {
            next_node += 1;
            let kind = rng.weighted(&NODE_KINDS);
            node_kind.push(kind);
            d.nodes.push(NodeRow {
                node_id: NodeId::try_new(next_node)?,
                uri: format!("/us/usc/t{}/s{next_node}", next_node % 54),
                kind: kind.into(),
                scope: "us-federal".into(),
                attrs: BTreeMap::new(),
                created_tx: t,
            });
        }
        let nodes = u64::from(next_node);
        let version_goal = shape.versions * s / segs;
        while next_version < version_goal {
            next_version += 1;
            let raw = if next_version <= nodes {
                u32::try_from(next_version).unwrap_or(1)
            } else {
                u32::try_from(1 + rng.below(nodes)).unwrap_or(1)
            };
            let node = NodeId::try_new(raw)?;
            let v = VersionId::try_new(next_version)?;
            let kind = node_kind
                .get(usize::try_from(raw - 1).unwrap_or(0))
                .copied()
                .unwrap_or("statute_section");
            let evidence = if kind == "holding" && next_version > 1 {
                vec![Span {
                    version_id: VersionId::try_new(1 + rng.below(next_version - 1))?,
                    byte_start: 0,
                    byte_len: 64,
                }]
            } else {
                Vec::new()
            };
            d.versions.push(VersionRow {
                version_id: v,
                node_id: node,
                variant: "en".into(),
                title: Some(format!("Section {raw}. Definitions and general provisions")),
                text_len: 1_800 + u32::try_from(rng.below(4_000)).unwrap_or(0),
                text_sha256: Sha256::digest(&next_version.to_le_bytes()),
                attrs: BTreeMap::new(),
                evidence,
                void: false,
                source: source(kind, next_version),
                created_tx: t,
                created_by: None,
            });
            let from = day(&mut rng)?;
            d.version_state.push(VersionStateRow {
                version_id: v,
                tx: t,
                valid_from: from,
                valid_to: DAY_MAX,
                asserted_at: Assertion::known(from),
                lifecycle: Lifecycle::Verified,
                tier: if rng.below(4) == 0 {
                    "reviewed"
                } else {
                    "machine"
                }
                .into(),
                flags: Flags(0),
                acl_set_id: AclSetId::try_new(1)?,
                correction: None,
                batch_id: batch(s),
                state_note: None,
            });
        }
        let edge_goal = shape.edges * s / segs;
        while next_edge < edge_goal {
            next_edge += 1;
            let e = EdgeId::try_new(next_edge)?;
            let kind = rng.weighted(&EDGE_KINDS);
            let src = u32::try_from(1 + rng.below(nodes)).unwrap_or(1);
            let dst = u32::try_from(1 + rng.skewed(nodes)).unwrap_or(1);
            let evidence = (next_version > 0 && rng.below(2) == 0)
                .then(|| VersionId::try_new(1 + rng.below(next_version)))
                .transpose()?
                .map(|version_id| Span {
                    version_id,
                    byte_start: 120,
                    byte_len: 40,
                });
            d.edges.push(EdgeRow {
                edge_id: e,
                kind: kind.into(),
                src_node: NodeId::try_new(src)?,
                dst_node: Some(NodeId::try_new(dst)?),
                dst_mention: None,
                severity: 0,
                evidence,
                target_span: None,
                attrs: BTreeMap::new(),
                source: source(kind, next_edge),
                created_tx: t,
                created_by: None,
            });
            let from = day(&mut rng)?;
            d.edge_state.push(EdgeStateRow {
                edge_id: e,
                tx: t,
                valid_from: from,
                valid_to: DAY_MAX,
                asserted_at: Assertion::known(from),
                end_asserted_at: Assertion::UNKNOWN,
                lifecycle: Lifecycle::Verified,
                tier: "machine".into(),
                flags: Flags(0),
                acl_set_id: AclSetId::try_new(1)?,
                correction: None,
                batch_id: batch(s),
                state_note: None,
            });
        }
        out.push((SegmentId::try_new(s)?, d));
    }
    Ok(out)
}

pub(crate) fn cut(
    corpus: &[(SegmentId, SegmentData)],
    versions: bool,
    edges: bool,
) -> Vec<(SegmentId, SegmentData)> {
    corpus
        .iter()
        .map(|(id, d)| {
            let mut c = SegmentData {
                nodes: d.nodes.clone(),
                acl_sets: d.acl_sets.clone(),
                ..SegmentData::default()
            };
            if versions {
                c.versions.clone_from(&d.versions);
                c.version_state.clone_from(&d.version_state);
            }
            if edges {
                c.edges.clone_from(&d.edges);
                c.edge_state.clone_from(&d.edge_state);
            }
            (*id, c)
        })
        .collect()
}
