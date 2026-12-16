//! Random commit histories for property tests of snapshot and adjacency
//! maintenance: segment `i` holds the rows of commit `i + 1`, drawn from
//! small ID pools so that keys collide, states change, aliases move,
//! mentions are re-resolved and batches are withdrawn.
//!
//! Shared by the build snapshot delta tests and the commit adjacency tests,
//! which include this file by path. It only uses `normadb-canonical`,
//! `normadb-types` and `normadb-write::build`, and returns errors instead of
//! panicking so that it is lint-clean in any test crate.

use std::collections::BTreeMap;

use normadb_canonical::{
    AclSetRow, EdgeRow, EdgeStateRow, ErasureRow, MentionRow, MentionStateRow, NodeRow,
    NodeStateRow, ReviewRow, UriAliasRow, VersionRow, VersionStateRow, WithdrawalRow,
};
use normadb_types::{
    AclSetId, Assertion, Day, EdgeId, Flags, Lifecycle, MentionId, NodeId, Result, ReviewId,
    SegmentId, Sha256, Source, Span, Tx, VersionId, DAY_MAX,
};
use normadb_write::build::SegmentData;

/// A small deterministic generator (`SplitMix64`).
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A value in `0..n` (`0` when `n` is 0).
    fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            0
        } else {
            self.next_u64() % n
        }
    }

    /// True with probability `pct` percent.
    fn chance(&mut self, pct: u64) -> bool {
        self.below(100) < pct
    }

    /// A random element of `items`.
    fn pick<T: Copy>(&mut self, items: &[T]) -> Option<T> {
        let n = u64::try_from(items.len()).ok()?;
        let i = usize::try_from(self.below(n)).ok()?;
        items.get(i).copied()
    }
}

/// Edge kinds drawn from.
const EDGE_KINDS: [&str; 3] = ["cites", "amends", "repeals"];

/// Node kinds drawn from: `exempt` is the kind tests exempt from
/// supersession.
const KINDS: [&str; 2] = ["k", "exempt"];

fn source() -> Source {
    Source {
        uri: "https://example.org".into(),
        locator: None,
        retrieved_at: None,
        sha256: None,
        producer: "random".into(),
        producer_version: None,
    }
}

fn day(rng: &mut Rng) -> Result<Day> {
    let year = 2000 + i64::try_from(rng.below(20)).unwrap_or(0);
    let month = u32::try_from(1 + rng.below(12)).unwrap_or(1);
    Day::from_ymd(year, month, 1)
}

/// `(valid_from, valid_to)` with `valid_from < valid_to`.
fn validity(rng: &mut Rng) -> Result<(Day, Day)> {
    let a = day(rng)?;
    if rng.chance(50) {
        return Ok((a, DAY_MAX));
    }
    let b = day(rng)?;
    Ok(if a < b {
        (a, b)
    } else if b < a {
        (b, a)
    } else {
        (a, DAY_MAX)
    })
}

fn assertion(rng: &mut Rng) -> Result<Assertion> {
    Ok(if rng.chance(30) {
        Assertion::UNKNOWN
    } else {
        Assertion::known(day(rng)?)
    })
}

fn lifecycle(rng: &mut Rng) -> Lifecycle {
    match rng.below(10) {
        0..=5 => Lifecycle::Verified,
        6..=7 => Lifecycle::Proposed,
        8 => Lifecycle::Rejected,
        _ => Lifecycle::Retracted,
    }
}

fn batch(t: u64) -> String {
    format!("b{t}")
}

/// IDs handed out so far.
#[derive(Default)]
struct Pools {
    nodes: Vec<u32>,
    versions: Vec<(u64, u32)>,
    edges: Vec<u64>,
    mentions: Vec<u64>,
    acls: Vec<u32>,
    next_node: u32,
    next_version: u64,
    next_edge: u64,
    next_mention: u64,
    next_review: u64,
    next_acl: u32,
}

fn version_state(rng: &mut Rng, v: VersionId, t: Tx, acls: &[u32]) -> Result<VersionStateRow> {
    let (valid_from, valid_to) = validity(rng)?;
    Ok(VersionStateRow {
        version_id: v,
        tx: t,
        valid_from,
        valid_to,
        asserted_at: assertion(rng)?,
        lifecycle: lifecycle(rng),
        tier: if rng.chance(50) {
            "machine"
        } else {
            "reviewed"
        }
        .into(),
        flags: Flags(0),
        acl_set_id: AclSetId::try_new(rng.pick(acls).unwrap_or(1))?,
        correction: None,
        batch_id: batch(t.get()),
        state_note: None,
    })
}

fn edge_state(rng: &mut Rng, e: EdgeId, t: Tx) -> Result<EdgeStateRow> {
    let (valid_from, valid_to) = validity(rng)?;
    Ok(EdgeStateRow {
        edge_id: e,
        tx: t,
        valid_from,
        valid_to,
        asserted_at: assertion(rng)?,
        end_asserted_at: Assertion::UNKNOWN,
        lifecycle: lifecycle(rng),
        tier: "machine".into(),
        flags: Flags(0),
        acl_set_id: AclSetId::try_new(1)?,
        correction: None,
        batch_id: batch(t.get()),
        state_note: None,
    })
}

fn mention_state(rng: &mut Rng, m: MentionId, t: Tx, nodes: &[u32]) -> Result<MentionStateRow> {
    let node_id = match rng.pick(nodes) {
        Some(n) if rng.chance(80) => Some(NodeId::try_new(n)?),
        _ => None,
    };
    Ok(MentionStateRow {
        mention_id: m,
        tx: t,
        node_id,
        lifecycle: lifecycle(rng),
        confidence: 900,
        batch_id: batch(t.get()),
    })
}

/// One commit's rows at `t`.
fn segment(rng: &mut Rng, p: &mut Pools, k: &Kinds<'_>, t: Tx) -> Result<SegmentData> {
    let mut d = SegmentData::default();
    let tn = t.get();
    if p.acls.is_empty() || rng.chance(10) {
        p.next_acl += 1;
        d.acl_sets.push(AclSetRow {
            acl_set_id: AclSetId::try_new(p.next_acl)?,
            allow: vec![format!("label{}", p.next_acl % 3)],
            deny: Vec::new(),
            created_tx: t,
        });
        p.acls.push(p.next_acl);
    }
    for _ in 0..rng.below(3) {
        p.next_node += 1;
        let id = p.next_node;
        d.nodes.push(NodeRow {
            node_id: NodeId::try_new(id)?,
            uri: format!("/n/{id}"),
            kind: rng.pick(k.nodes).unwrap_or("k").into(),
            scope: "s".into(),
            attrs: BTreeMap::new(),
            created_tx: t,
        });
        p.nodes.push(id);
    }
    if rng.chance(10) {
        if let Some(id) = rng.pick(&p.nodes) {
            d.nodes.push(NodeRow {
                node_id: NodeId::try_new(id)?,
                uri: format!("/n/{id}/r{tn}"),
                kind: rng.pick(k.nodes).unwrap_or("k").into(),
                scope: "s".into(),
                attrs: BTreeMap::new(),
                created_tx: t,
            });
        }
    }
    for _ in 0..rng.below(2) {
        if let Some(id) = rng.pick(&p.nodes) {
            d.uri_aliases.push(UriAliasRow {
                uri: format!("/a/{}", rng.below(6)),
                node_id: NodeId::try_new(id)?,
                created_tx: t,
            });
        }
    }
    if rng.chance(30) {
        let from = if rng.chance(20) {
            p.next_node + 1
        } else {
            rng.pick(&p.nodes).unwrap_or(1)
        };
        let to = match rng.pick(&p.nodes) {
            Some(n) if n != from && rng.chance(70) => Some(NodeId::try_new(n)?),
            _ => None,
        };
        d.node_state.push(NodeStateRow {
            node_id: NodeId::try_new(from)?,
            tx: t,
            redirect_to: to,
            batch_id: batch(tn),
        });
    }
    for _ in 0..rng.below(4) {
        let Some(node) = rng.pick(&p.nodes) else {
            break;
        };
        p.next_version += 1;
        let v = VersionId::try_new(p.next_version)?;
        d.versions.push(VersionRow {
            version_id: v,
            node_id: NodeId::try_new(node)?,
            variant: if rng.chance(70) { "en" } else { "fr" }.into(),
            title: None,
            text_len: 0,
            text_sha256: Sha256::digest(b""),
            attrs: BTreeMap::new(),
            evidence: Vec::new(),
            void: false,
            source: source(),
            created_tx: t,
            created_by: None,
        });
        d.version_state.push(version_state(rng, v, t, &p.acls)?);
        p.versions.push((p.next_version, node));
    }
    let older = p.versions.len().saturating_sub(d.versions.len());
    for _ in 0..rng.below(4) {
        let Some((v, _)) = rng.pick(p.versions.get(..older).unwrap_or(&[])) else {
            break;
        };
        let v = VersionId::try_new(v)?;
        if d.version_state.iter().all(|s| s.version_id != v) {
            d.version_state.push(version_state(rng, v, t, &p.acls)?);
        }
    }
    if rng.chance(40) {
        if let Some((v, _)) = rng.pick(&p.versions) {
            p.next_mention += 1;
            let m = MentionId::try_new(p.next_mention)?;
            d.mentions.push(MentionRow {
                mention_id: m,
                span: Span {
                    version_id: VersionId::try_new(v)?,
                    byte_start: 0,
                    byte_len: 0,
                },
                surface: "s".into(),
                expected_kind: None,
                source: source(),
                created_tx: t,
                created_by: None,
            });
            d.mention_state.push(mention_state(rng, m, t, &p.nodes)?);
            p.mentions.push(p.next_mention);
        }
    }
    let older_mentions = p.mentions.len().saturating_sub(d.mentions.len());
    for _ in 0..rng.below(3) {
        let Some(m) = rng.pick(p.mentions.get(..older_mentions).unwrap_or(&[])) else {
            break;
        };
        let m = MentionId::try_new(m)?;
        if d.mention_state.iter().all(|s| s.mention_id != m) {
            d.mention_state.push(mention_state(rng, m, t, &p.nodes)?);
        }
    }
    for _ in 0..rng.below(4) {
        let (Some(src), Some(dst)) = (rng.pick(&p.nodes), rng.pick(&p.nodes)) else {
            break;
        };
        let to_mention = if rng.chance(40) {
            rng.pick(&p.mentions)
        } else {
            None
        };
        p.next_edge += 1;
        let e = EdgeId::try_new(p.next_edge)?;
        d.edges.push(EdgeRow {
            edge_id: e,
            kind: rng.pick(k.edges).unwrap_or("cites").into(),
            src_node: NodeId::try_new(src)?,
            dst_node: match to_mention {
                Some(_) => None,
                None => Some(NodeId::try_new(dst)?),
            },
            dst_mention: to_mention.map(MentionId::try_new).transpose()?,
            severity: 0,
            evidence: None,
            target_span: None,
            attrs: BTreeMap::new(),
            source: source(),
            created_tx: t,
            created_by: None,
        });
        d.edge_state.push(edge_state(rng, e, t)?);
        p.edges.push(p.next_edge);
    }
    let older_edges = p.edges.len().saturating_sub(d.edges.len());
    for _ in 0..rng.below(3) {
        let Some(e) = rng.pick(p.edges.get(..older_edges).unwrap_or(&[])) else {
            break;
        };
        let e = EdgeId::try_new(e)?;
        if d.edge_state.iter().all(|s| s.edge_id != e) {
            d.edge_state.push(edge_state(rng, e, t)?);
        }
    }
    if rng.chance(30) {
        if let Some((v, _)) = rng.pick(&p.versions) {
            p.next_review += 1;
            d.reviews.push(ReviewRow {
                review_id: ReviewId::try_new(p.next_review)?,
                target_type: "version".into(),
                target_id: v,
                principal: "p".into(),
                principal_class: "human".into(),
                verdict: "approve".into(),
                tier: None,
                note: None,
                tx: t,
            });
        }
    }
    if rng.chance(15) {
        let target = match rng.below(3) {
            0 => rng.pick(&p.versions).map(|(v, _)| ("version", v)),
            1 => rng.pick(&p.edges).map(|e| ("edge", e)),
            _ => rng.pick(&p.mentions).map(|m| ("mention", m)),
        };
        if let Some((tt, id)) = target {
            d.erasures.push(ErasureRow {
                target_type: tt.into(),
                target_id: id,
                tx: t,
                reason: "r".into(),
                principal: "p".into(),
            });
        }
    }
    if tn > 1 && rng.chance(15) {
        d.withdrawals.push(WithdrawalRow {
            batch_id: batch(1 + rng.below(tn - 1)),
            tx: t,
            principal: "p".into(),
            reason: "r".into(),
            purge: false,
        });
    }
    Ok(d)
}

pub(crate) struct Kinds<'a> {
    pub(crate) nodes: &'a [&'a str],
    pub(crate) edges: &'a [&'a str],
}

/// A random history of `commits` commits: `(segment id, rows)` in commit
/// order, commit `i + 1` in segment `i + 1`.
pub(crate) fn random_history(seed: u64, commits: u64) -> Result<Vec<(SegmentId, SegmentData)>> {
    let kinds = Kinds {
        nodes: &KINDS,
        edges: &EDGE_KINDS,
    };
    random_history_with(seed, commits, &kinds)
}

pub(crate) fn random_history_with(
    seed: u64,
    commits: u64,
    kinds: &Kinds<'_>,
) -> Result<Vec<(SegmentId, SegmentData)>> {
    let mut rng = Rng::new(seed);
    let mut pools = Pools::default();
    let mut out = Vec::new();
    for t in 1..=commits {
        let d = segment(&mut rng, &mut pools, kinds, Tx::try_new(t)?)?;
        out.push((SegmentId::try_new(t)?, d));
    }
    Ok(out)
}
