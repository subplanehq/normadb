//! One check that a snapshot view answers every query as a reference
//! view, shared by the compact and spilled equivalence tests.

use std::borrow::Cow;
use std::collections::BTreeSet;

use normadb_types::{SegmentId, TargetType};
use normadb_write::build::{SegmentData, SnapshotView};

#[derive(Default)]
pub(crate) struct Universe {
    nodes: u32,
    versions: u64,
    edges: u64,
    mentions: u64,
    acls: u32,
    segments: u64,
    uris: BTreeSet<String>,
    batches: BTreeSet<String>,
}

impl Universe {
    pub(crate) fn of(history: &[(SegmentId, SegmentData)]) -> Self {
        let mut u = Self::default();
        for (id, d) in history {
            u.segments = u.segments.max(id.get());
            for n in &d.nodes {
                u.nodes = u.nodes.max(n.node_id.get());
                u.uris.insert(n.uri.clone());
            }
            for a in &d.uri_aliases {
                u.uris.insert(a.uri.clone());
            }
            for s in &d.node_state {
                u.nodes = u.nodes.max(s.node_id.get());
                u.batches.insert(s.batch_id.clone());
            }
            for v in &d.versions {
                u.versions = u.versions.max(v.version_id.get());
            }
            for s in &d.version_state {
                u.versions = u.versions.max(s.version_id.get());
                u.batches.insert(s.batch_id.clone());
            }
            for e in &d.edges {
                u.edges = u.edges.max(e.edge_id.get());
            }
            for s in &d.edge_state {
                u.edges = u.edges.max(s.edge_id.get());
                u.batches.insert(s.batch_id.clone());
            }
            for m in &d.mentions {
                u.mentions = u.mentions.max(m.mention_id.get());
            }
            for s in &d.mention_state {
                u.mentions = u.mentions.max(s.mention_id.get());
                u.batches.insert(s.batch_id.clone());
            }
            for a in &d.acl_sets {
                u.acls = u.acls.max(a.acl_set_id.get());
            }
            for w in &d.withdrawals {
                u.batches.insert(w.batch_id.clone());
            }
        }
        u.uris.insert("/missing".to_owned());
        u.batches.insert("missing".to_owned());
        u
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "one assertion per query of the view, kept together"
)]
pub(crate) fn assert_same_view(
    a: &dyn SnapshotView,
    want: &dyn SnapshotView,
    u: &Universe,
    at: &str,
) {
    assert_eq!(a.as_of(), want.as_of(), "{at}");
    assert_eq!(a.supersession_policy(), want.supersession_policy(), "{at}");
    assert_eq!(a.derives_resolution(), want.derives_resolution(), "{at}");
    for uri in &u.uris {
        assert_eq!(a.resolve_uri(uri), want.resolve_uri(uri), "{at} uri {uri}");
    }
    let got: Vec<_> = a.nodes().map(Cow::into_owned).collect();
    let exp: Vec<_> = want.nodes().map(Cow::into_owned).collect();
    assert_eq!(got, exp, "{at} nodes");
    let got: Vec<_> = a.versions().map(|(i, e)| (i, e.into_owned())).collect();
    let exp: Vec<_> = want.versions().map(|(i, e)| (i, e.into_owned())).collect();
    assert_eq!(got, exp, "{at} versions");
    let got: Vec<_> = a.edges().map(|(i, e)| (i, e.into_owned())).collect();
    let exp: Vec<_> = want.edges().map(|(i, e)| (i, e.into_owned())).collect();
    assert_eq!(got, exp, "{at} edges");
    let got: Vec<_> = a.mentions().map(|(i, e)| (i, e.into_owned())).collect();
    let exp: Vec<_> = want.mentions().map(|(i, e)| (i, e.into_owned())).collect();
    assert_eq!(got, exp, "{at} mentions");
    let keys: Vec<_> = a.version_keys().map(Cow::into_owned).collect();
    assert_eq!(keys, owned_keys(want), "{at} version keys");
    assert_eq!(
        a.erasures().map(Cow::into_owned).collect::<Vec<_>>(),
        want.erasures().map(Cow::into_owned).collect::<Vec<_>>(),
        "{at} erasures"
    );
    assert_eq!(
        a.withdrawals().map(Cow::into_owned).collect::<Vec<_>>(),
        want.withdrawals().map(Cow::into_owned).collect::<Vec<_>>(),
        "{at} withdrawals"
    );
    for key in &keys {
        assert_eq!(
            a.versions_of_key(key).collect::<Vec<_>>(),
            want.versions_of_key(key).collect::<Vec<_>>(),
            "{at} key {key:?}"
        );
    }
    for raw in 1..=u.nodes + 2 {
        let Some(n) = normadb_types::NodeId::new(raw) else {
            continue;
        };
        assert_eq!(
            a.node(n).as_deref(),
            want.node(n).as_deref(),
            "{at} node {n}"
        );
        assert_eq!(
            a.node_content(n).as_deref(),
            want.node_content(n).as_deref()
        );
        assert_eq!(
            a.node_state(n).as_deref(),
            want.node_state(n).as_deref(),
            "{at} {n}"
        );
        assert_eq!(
            a.redirect_target(n),
            want.redirect_target(n),
            "{at} redirect {n}"
        );
        assert_eq!(
            a.versions_of_node(n).collect::<Vec<_>>(),
            want.versions_of_node(n).collect::<Vec<_>>(),
            "{at} versions of node {n}"
        );
    }
    for raw in 1..=u.versions + 2 {
        let Some(v) = normadb_types::VersionId::new(raw) else {
            continue;
        };
        assert_eq!(
            a.version(v).as_deref(),
            want.version(v).as_deref(),
            "{at} version {v}"
        );
        assert_eq!(
            a.version_content(v).as_deref(),
            want.version_content(v).as_deref()
        );
        assert_eq!(
            a.version_state(v).as_deref(),
            want.version_state(v).as_deref()
        );
        assert_eq!(a.version_key(v).as_deref(), want.version_key(v).as_deref());
        assert_eq!(
            a.version_created_batch(v).as_deref(),
            want.version_created_batch(v).as_deref(),
            "{at} created batch {v}"
        );
        assert_eq!(
            a.version_withdrawn(v),
            want.version_withdrawn(v),
            "{at} {v}"
        );
        assert_eq!(
            &*a.shadows_for(v),
            &*want.shadows_for(v),
            "{at} shadows {v}"
        );
    }
    for raw in 1..=u.edges + 2 {
        let Some(e) = normadb_types::EdgeId::new(raw) else {
            continue;
        };
        assert_eq!(
            a.edge(e).as_deref(),
            want.edge(e).as_deref(),
            "{at} edge {e}"
        );
        assert_eq!(
            a.edge_content(e).as_deref(),
            want.edge_content(e).as_deref()
        );
        assert_eq!(a.edge_state(e).as_deref(), want.edge_state(e).as_deref());
    }
    for raw in 1..=u.mentions + 2 {
        let Some(m) = normadb_types::MentionId::new(raw) else {
            continue;
        };
        assert_eq!(
            a.mention(m).as_deref(),
            want.mention(m).as_deref(),
            "{at} mention {m}"
        );
        assert_eq!(
            a.mention_content(m).as_deref(),
            want.mention_content(m).as_deref()
        );
        assert_eq!(
            a.mention_state(m).as_deref(),
            want.mention_state(m).as_deref()
        );
        assert_eq!(
            a.mention_target(m),
            want.mention_target(m),
            "{at} target {m}"
        );
    }
    let tts = [TargetType::Version, TargetType::Edge, TargetType::Mention];
    let top = u.versions.max(u.edges).max(u.mentions) + 2;
    for t in tts {
        for id in 0..=top {
            assert_eq!(
                a.exists(t, id),
                want.exists(t, id),
                "{at} exists {t:?} {id}"
            );
            assert_eq!(
                a.state_tx(t, id),
                want.state_tx(t, id),
                "{at} state tx {t:?} {id}"
            );
            assert_eq!(
                a.is_erased(t, id),
                want.is_erased(t, id),
                "{at} erased {t:?} {id}"
            );
            assert_eq!(a.erasure(t, id).as_deref(), want.erasure(t, id).as_deref());
            assert_eq!(
                &*a.reviews(t, id),
                &*want.reviews(t, id),
                "{at} reviews {t:?} {id}"
            );
        }
    }
    for raw in 1..=u.acls + 2 {
        let Some(id) = normadb_types::AclSetId::new(raw) else {
            continue;
        };
        let set = want.acl_set(id);
        assert_eq!(
            a.acl_set(id).as_deref(),
            set.as_deref(),
            "{at} acl set {id}"
        );
        if let Some(set) = set {
            assert_eq!(
                a.acl_set_id(&set),
                want.acl_set_id(&set),
                "{at} acl id {id}"
            );
        }
    }
    for b in &u.batches {
        assert_eq!(
            a.withdrawal(b).as_deref(),
            want.withdrawal(b).as_deref(),
            "{at} {b}"
        );
        assert_eq!(
            a.is_withdrawn(b),
            want.is_withdrawn(b),
            "{at} withdrawn {b}"
        );
        assert_eq!(
            a.versions_created_by(b).collect::<Vec<_>>(),
            want.versions_created_by(b).collect::<Vec<_>>(),
            "{at} created by {b}"
        );
    }
    for raw in 1..=u.segments + 1 {
        let Some(s) = SegmentId::new(raw) else {
            continue;
        };
        assert_eq!(
            a.segment_versions(s).collect::<Vec<_>>(),
            want.segment_versions(s).collect::<Vec<_>>(),
            "{at} segment versions {s}"
        );
        assert_eq!(
            a.segment_edges(s).collect::<Vec<_>>(),
            want.segment_edges(s).collect::<Vec<_>>(),
            "{at} segment edges {s}"
        );
    }
}

fn owned_keys(s: &dyn SnapshotView) -> Vec<normadb_types::VersionKey> {
    s.version_keys().map(Cow::into_owned).collect()
}
