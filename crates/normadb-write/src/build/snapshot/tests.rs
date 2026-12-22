use std::collections::{BTreeMap, BTreeSet};

use normadb_canonical::{
    EdgeRow, EdgeStateRow, ErasureRow, MentionRow, MentionStateRow, NodeRow, NodeStateRow,
    ReviewRow, UriAliasRow, VersionRow, VersionStateRow, WithdrawalRow,
};
use normadb_types::{
    AclSetId, EdgeId, Flags, Lifecycle, MentionId, NodeId, ReviewId, SegmentId, Sha256, Source,
    TargetType, Tx, VersionId, DAY_MAX, DAY_MIN,
};

use crate::build::segment::SegmentData;

use super::{
    parse_target_type, target_type_name, DatabaseSnapshot, Located, NodeEntry, VersionEntry,
};

pub(super) fn tx(n: u64) -> Tx {
    Tx::new(n).unwrap()
}
pub(super) fn nid(n: u32) -> NodeId {
    NodeId::new(n).unwrap()
}
pub(super) fn vid(n: u64) -> VersionId {
    VersionId::new(n).unwrap()
}
pub(super) fn node(id: u32, uri: &str, t: u64) -> NodeRow {
    NodeRow {
        node_id: nid(id),
        uri: uri.into(),
        kind: "k".into(),
        scope: "s".into(),
        attrs: BTreeMap::new(),
        created_tx: tx(t),
    }
}
pub(super) fn alias(uri: &str, id: u32, t: u64) -> UriAliasRow {
    UriAliasRow {
        uri: uri.into(),
        node_id: nid(id),
        created_tx: tx(t),
    }
}
pub(super) fn redirect(id: u32, to: Option<u32>, t: u64) -> NodeStateRow {
    NodeStateRow {
        node_id: nid(id),
        tx: tx(t),
        redirect_to: to.map(nid),
        batch_id: format!("b{t}"),
    }
}
pub(super) fn version(id: u64, node: u32, t: u64) -> VersionRow {
    VersionRow {
        version_id: vid(id),
        node_id: nid(node),
        variant: "en".into(),
        title: None,
        text_len: 0,
        text_sha256: Sha256::digest(b""),
        attrs: BTreeMap::new(),
        evidence: Vec::new(),
        void: false,
        source: Source {
            uri: "s".into(),
            locator: None,
            retrieved_at: None,
            sha256: None,
            producer: "p".into(),
            producer_version: None,
        },
        created_tx: tx(t),
        created_by: None,
    }
}
pub(super) fn vstate(id: u64, t: u64, tier: &str) -> VersionStateRow {
    VersionStateRow {
        version_id: vid(id),
        tx: tx(t),
        valid_from: DAY_MIN,
        valid_to: DAY_MAX,
        asserted_at: normadb_types::Assertion::UNKNOWN,
        lifecycle: Lifecycle::Proposed,
        tier: tier.into(),
        flags: Flags(0),
        acl_set_id: AclSetId::new(1).unwrap(),
        correction: None,
        batch_id: format!("b{t}"),
        state_note: None,
    }
}
pub(super) fn review(id: u64, version: u64, t: u64) -> ReviewRow {
    ReviewRow {
        review_id: ReviewId::new(id).unwrap(),
        target_type: "version".into(),
        target_id: version,
        principal: "p".into(),
        principal_class: "human".into(),
        verdict: "approve".into(),
        tier: None,
        note: None,
        tx: tx(t),
    }
}

/// The original two-phase `load`: every segment's rows added, then one
/// pass sorting histories and collecting aliases. Covers the tables the
/// tests below use.
pub(super) fn reference(as_of: Option<Tx>, segs: &[(SegmentId, &SegmentData)]) -> DatabaseSnapshot {
    let vis = |t: Tx| as_of.is_none_or(|a| t <= a);
    let mut uris: BTreeMap<String, NodeId> = BTreeMap::new();
    let mut uris_by_node: BTreeMap<NodeId, BTreeSet<String>> = BTreeMap::new();
    let mut nodes: BTreeMap<NodeId, NodeEntry> = BTreeMap::new();
    let mut orphans: BTreeMap<NodeId, Vec<Located<NodeStateRow>>> = BTreeMap::new();
    let mut versions: BTreeMap<VersionId, VersionEntry> = BTreeMap::new();
    let mut segment_versions: BTreeMap<SegmentId, BTreeSet<VersionId>> = BTreeMap::new();
    let mut versions_by_node: BTreeMap<NodeId, BTreeSet<VersionId>> = BTreeMap::new();
    let mut reviews: BTreeMap<(TargetType, u64), Vec<ReviewRow>> = BTreeMap::new();
    for (seg, d) in segs {
        for n in d.nodes.iter().filter(|n| vis(n.created_tx)) {
            uris.insert(n.uri.clone(), n.node_id);
            let states = match nodes.remove(&n.node_id) {
                Some(old) => old.states,
                None => orphans.remove(&n.node_id).unwrap_or_default(),
            };
            nodes.insert(
                n.node_id,
                NodeEntry {
                    row: n.clone(),
                    segment: *seg,
                    aliases: Vec::new(),
                    states,
                },
            );
        }
        for a in d.uri_aliases.iter().filter(|a| vis(a.created_tx)) {
            uris.insert(a.uri.clone(), a.node_id);
        }
        for st in d.node_state.iter().filter(|x| vis(x.tx)) {
            let loc = Located {
                row: st.clone(),
                segment: *seg,
            };
            match nodes.get_mut(&st.node_id) {
                Some(n) => n.states.push(loc),
                None => orphans.entry(st.node_id).or_default().push(loc),
            }
        }
        for v in d.versions.iter().filter(|v| vis(v.created_tx)) {
            versions.entry(v.version_id).or_default().content = Some(Located {
                row: v.clone(),
                segment: *seg,
            });
            for set in segment_versions.values_mut() {
                set.remove(&v.version_id);
            }
            segment_versions
                .entry(*seg)
                .or_default()
                .insert(v.version_id);
            versions_by_node
                .entry(v.node_id)
                .or_default()
                .insert(v.version_id);
        }
        for st in d.version_state.iter().filter(|x| vis(x.tx)) {
            versions
                .entry(st.version_id)
                .or_default()
                .states
                .push(Located {
                    row: st.clone(),
                    segment: *seg,
                });
        }
        for r in d.reviews.iter().filter(|r| vis(r.tx)) {
            if let Some(t) = parse_target_type(&r.target_type) {
                reviews.entry((t, r.target_id)).or_default().push(r.clone());
            }
        }
    }
    for n in nodes.values_mut() {
        n.states.sort_by_key(|x| x.row.tx);
    }
    for (uri, id) in &uris {
        uris_by_node.entry(*id).or_default().insert(uri.clone());
        if let Some(n) = nodes.get_mut(id) {
            if *uri != n.row.uri {
                n.aliases.push(uri.clone());
            }
        }
    }
    for v in versions.values_mut() {
        v.states.sort_by_key(|x| x.row.tx);
    }
    for r in reviews.values_mut() {
        r.sort_by_key(|r| r.review_id);
    }
    segment_versions.retain(|_, set| !set.is_empty());
    let mut s = DatabaseSnapshot::empty(as_of);
    s.uris = uris.into();
    s.uris_by_node = uris_by_node.into();
    s.nodes = nodes.into();
    s.orphan_node_states = orphans.into();
    s.versions = versions.into();
    s.segment_versions = segment_versions.into();
    s.versions_by_node = versions_by_node.into();
    s.reviews = reviews.into();
    s.recompute_derived();
    s
}

pub(super) fn seg(n: u64) -> SegmentId {
    SegmentId::new(n).unwrap()
}
pub(super) fn eid(n: u64) -> EdgeId {
    EdgeId::new(n).unwrap()
}
pub(super) fn mid(n: u64) -> MentionId {
    MentionId::new(n).unwrap()
}
pub(super) fn provenance() -> Source {
    Source {
        uri: "s".into(),
        locator: None,
        retrieved_at: None,
        sha256: None,
        producer: "p".into(),
        producer_version: None,
    }
}
pub(super) fn rich_version(id: u64, node: u32, t: u64) -> VersionRow {
    VersionRow {
        title: Some("Title".into()),
        text_len: 4,
        text_sha256: Sha256::digest(b"text"),
        attrs: BTreeMap::from([("topic".to_owned(), "tax".to_owned())]),
        ..version(id, node, t)
    }
}
pub(super) fn verified(id: u64, t: u64, tier: &str) -> VersionStateRow {
    VersionStateRow {
        lifecycle: Lifecycle::Verified,
        ..vstate(id, t, tier)
    }
}
pub(super) fn edge(id: u64, src: u32, dst: u32, t: u64) -> EdgeRow {
    EdgeRow {
        edge_id: eid(id),
        kind: "cites".into(),
        src_node: nid(src),
        dst_node: Some(nid(dst)),
        dst_mention: None,
        severity: 0,
        evidence: None,
        target_span: None,
        attrs: BTreeMap::from([("weight".to_owned(), "1".to_owned())]),
        source: provenance(),
        created_tx: tx(t),
        created_by: None,
    }
}
pub(super) fn estate(id: u64, t: u64) -> EdgeStateRow {
    EdgeStateRow {
        edge_id: eid(id),
        tx: tx(t),
        valid_from: DAY_MIN,
        valid_to: DAY_MAX,
        asserted_at: normadb_types::Assertion::UNKNOWN,
        end_asserted_at: normadb_types::Assertion::UNKNOWN,
        lifecycle: Lifecycle::Verified,
        tier: "machine".into(),
        flags: Flags(0),
        acl_set_id: AclSetId::new(1).unwrap(),
        correction: None,
        batch_id: format!("b{t}"),
        state_note: None,
    }
}
pub(super) fn mention(id: u64, version: u64, t: u64) -> MentionRow {
    MentionRow {
        mention_id: mid(id),
        span: normadb_types::Span {
            version_id: vid(version),
            byte_start: 0,
            byte_len: 1,
        },
        surface: "x".into(),
        expected_kind: None,
        source: provenance(),
        created_tx: tx(t),
        created_by: None,
    }
}
pub(super) fn mstate(id: u64, node: u32, t: u64) -> MentionStateRow {
    MentionStateRow {
        mention_id: mid(id),
        tx: tx(t),
        node_id: Some(nid(node)),
        lifecycle: Lifecycle::Verified,
        confidence: 100,
        batch_id: format!("b{t}"),
    }
}
pub(super) fn erasure(t: TargetType, id: u64, at: u64) -> ErasureRow {
    ErasureRow {
        target_type: target_type_name(t).into(),
        target_id: id,
        tx: tx(at),
        reason: "r".into(),
        principal: "p".into(),
    }
}
pub(super) fn blank(mut v: VersionRow) -> VersionRow {
    v.title = None;
    v.text_len = 0;
    v.text_sha256 = Sha256::digest(b"");
    v.attrs.clear();
    v.evidence.clear();
    v
}

pub(super) fn compaction_fixture() -> [SegmentData; 6] {
    let s1 = SegmentData {
        nodes: vec![node(1, "/law/a", 1), node(2, "/law/b", 1)],
        uri_aliases: vec![alias("/law/a-alias", 1, 1)],
        node_state: vec![redirect(2, None, 1)],
        versions: vec![version(10, 1, 1), rich_version(11, 2, 1)],
        version_state: vec![verified(10, 1, "first"), verified(11, 1, "first")],
        edges: vec![edge(100, 1, 2, 1)],
        edge_state: vec![estate(100, 1)],
        mentions: vec![mention(200, 10, 1)],
        mention_state: vec![mstate(200, 2, 1)],
        ..Default::default()
    };
    let s2 = SegmentData {
        node_state: vec![redirect(9, None, 2)],
        versions: vec![rich_version(12, 1, 2)],
        version_state: vec![verified(12, 2, "first"), verified(10, 2, "second")],
        edge_state: vec![estate(100, 2)],
        mentions: vec![mention(201, 11, 2), mention(202, 10, 2)],
        mention_state: vec![mstate(200, 1, 2), mstate(201, 1, 2)],
        reviews: vec![review(1, 10, 2)],
        ..Default::default()
    };
    let s3 = SegmentData {
        versions: vec![version(13, 2, 3)],
        version_state: vec![
            verified(13, 3, "first"),
            verified(10, 3, "third"),
            verified(12, 3, "later"),
        ],
        mention_state: vec![mstate(202, 2, 3)],
        ..Default::default()
    };
    let s4 = SegmentData {
        node_state: vec![redirect(2, None, 4)],
        edge_state: vec![estate(100, 4)],
        mention_state: vec![mstate(200, 2, 4)],
        erasures: vec![
            erasure(TargetType::Version, 11, 4),
            erasure(TargetType::Edge, 100, 4),
            erasure(TargetType::Mention, 201, 4),
            erasure(TargetType::Mention, 202, 4),
        ],
        withdrawals: vec![WithdrawalRow {
            batch_id: "b2".into(),
            tx: tx(4),
            principal: "p".into(),
            reason: "r".into(),
            purge: true,
        }],
        ..Default::default()
    };
    let s21 = SegmentData {
        nodes: vec![node(3, "/law/c", 5)],
        uri_aliases: vec![alias("/law/b2", 2, 5)],
        versions: vec![version(14, 3, 5)],
        version_state: vec![verified(14, 5, "first")],
        edge_state: vec![estate(100, 5)],
        ..Default::default()
    };
    let mut out = SegmentData::default();
    for d in [&s1, &s2, &s4] {
        out.nodes.extend(d.nodes.iter().cloned());
        out.uri_aliases.extend(d.uri_aliases.iter().cloned());
        out.node_state.extend(d.node_state.iter().cloned());
        out.versions.extend(d.versions.iter().cloned());
        out.version_state.extend(d.version_state.iter().cloned());
        out.edges.extend(d.edges.iter().cloned());
        out.edge_state.extend(d.edge_state.iter().cloned());
        out.mentions.extend(d.mentions.iter().cloned());
        out.mention_state.extend(d.mention_state.iter().cloned());
        out.reviews.extend(d.reviews.iter().cloned());
        out.erasures.extend(d.erasures.iter().cloned());
        out.withdrawals.extend(d.withdrawals.iter().cloned());
    }
    out.versions = out
        .versions
        .into_iter()
        .map(|v| match v.version_id.get() {
            11 | 12 => blank(v),
            _ => v,
        })
        .collect();
    for e in &mut out.edges {
        e.attrs.clear();
    }
    out.mentions
        .retain(|m| !matches!(m.mention_id.get(), 201 | 202));
    out.node_state
        .retain(|r| !(r.node_id == nid(2) && r.tx == tx(1)));
    out.edge_state.retain(|r| r.tx != tx(2));
    out.mention_state
        .retain(|r| !(r.mention_id == mid(200) && r.tx == tx(2)));
    [s1, s2, s3, s4, s21, out]
}
