use std::collections::BTreeSet;

use normadb_canonical::VectorRow;
use normadb_types::{validate_uri, NodeId, TargetType, VersionId};
use serde_json::json;

use crate::build::{IdRange, SnapshotView};
use crate::commit::validate::{parse_tt, tgt, Validator};

impl Validator<'_> {
    pub(crate) fn k1(&mut self) {
        let d = self.i.data;
        let post: &dyn SnapshotView = self.i.post;
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        for n in &d.nodes {
            let t = || tgt("node", u64::from(n.node_id.get()));
            if let Err(e) = validate_uri(&n.uri) {
                self.err("K1", t(), e.message().to_owned());
            }
            if let Some(other) = self.i.pre.resolve_uri(&n.uri) {
                self.err(
                    "K1",
                    t(),
                    format!("URI {:?} already names node {other}", n.uri),
                );
            }
            if !seen.insert(&n.uri) {
                self.err(
                    "K1",
                    t(),
                    format!("URI {:?} is created twice in the commit", n.uri),
                );
            }
        }
        for a in &d.uri_aliases {
            let t = || tgt("node", u64::from(a.node_id.get()));
            if let Err(e) = validate_uri(&a.uri) {
                self.err("K1", t(), e.message().to_owned());
            }
            if let Some(other) = self.i.pre.resolve_uri(&a.uri) {
                self.err(
                    "K1",
                    t(),
                    format!("alias {:?} already names node {other}", a.uri),
                );
            }
            if !seen.insert(&a.uri) {
                self.err(
                    "K1",
                    t(),
                    format!("URI {:?} is created twice in the commit", a.uri),
                );
            }
            if post.node(a.node_id).is_none() {
                self.err(
                    "K2",
                    t(),
                    format!("alias {:?} names unknown node {}", a.uri, a.node_id),
                );
            }
        }
    }

    fn new_id(
        &mut self,
        what: &str,
        id: u64,
        exists: bool,
        mark: u64,
        range: Option<IdRange>,
        seen: &mut BTreeSet<u64>,
    ) {
        let t = || tgt(what, id);
        if exists {
            self.err(
                "K3",
                t(),
                format!("{what} {id} is already committed and cannot be rewritten"),
            );
        }
        if !seen.insert(id) {
            self.err(
                "K2",
                t(),
                format!("{what} {id} appears twice in the commit"),
            );
        }
        if let Some(r) = range {
            if id >= mark {
                self.err(
                    "K2",
                    t(),
                    format!("{what} {id} is not below the durable mark {mark}"),
                );
            }
            if !r.contains(id) {
                self.err(
                    "K2",
                    t(),
                    format!(
                        "{what} {id} is outside the reservation [{}, {})",
                        r.start, r.end
                    ),
                );
            }
        }
    }

    pub(crate) fn k2_k3(&mut self) {
        let i = self.i;
        let d = i.data;
        let res = i.reservation;
        let next = i.head_next;
        if let Some(r) = res {
            if !r.segment_id.contains(i.segment_id.get()) || i.segment_id.get() >= next.segment_id {
                self.err(
                    "K2",
                    json!({"type": "segment", "id": i.segment_id.to_hex()}),
                    "segment ID is outside the reservation or not below next.segment_id",
                );
            }
        }
        let mut seen = BTreeSet::new();
        for n in &d.nodes {
            let id = u64::from(n.node_id.get());
            let exists = i.pre.node(n.node_id).is_some();
            self.new_id(
                "node",
                id,
                exists,
                u64::from(next.node_id),
                res.map(|r| r.node_id),
                &mut seen,
            );
        }
        let mut seen = BTreeSet::new();
        for v in &d.versions {
            let exists = i.pre.version_content(v.version_id).is_some();
            self.new_id(
                "version",
                v.version_id.get(),
                exists,
                next.version_id,
                res.map(|r| r.version_id),
                &mut seen,
            );
        }
        let mut seen = BTreeSet::new();
        for e in &d.edges {
            let exists = i.pre.edge_content(e.edge_id).is_some();
            self.new_id(
                "edge",
                e.edge_id.get(),
                exists,
                next.edge_id,
                res.map(|r| r.edge_id),
                &mut seen,
            );
        }
        let mut seen = BTreeSet::new();
        for m in &d.mentions {
            let exists = i.pre.mention_content(m.mention_id).is_some();
            self.new_id(
                "mention",
                m.mention_id.get(),
                exists,
                next.mention_id,
                res.map(|r| r.mention_id),
                &mut seen,
            );
        }
        let mut seen = BTreeSet::new();
        for a in &d.acl_sets {
            let exists = i.pre.acl_set(a.acl_set_id).is_some();
            self.new_id(
                "acl_set",
                u64::from(a.acl_set_id.get()),
                exists,
                u64::from(next.acl_set_id),
                res.map(|r| r.acl_set_id),
                &mut seen,
            );
        }
        let mut seen = BTreeSet::new();
        for r in &d.reviews {
            let exists = parse_tt(&r.target_type).is_some_and(|t| {
                i.pre
                    .reviews(t, r.target_id)
                    .iter()
                    .any(|x| x.review_id == r.review_id)
            });
            self.new_id(
                "review",
                r.review_id.get(),
                exists,
                next.review_id,
                res.map(|x| x.review_id),
                &mut seen,
            );
        }

        let post = i.post;
        let node_ok = |n: NodeId| post.node(n).is_some();
        let version_ok = |v: VersionId| post.version_content(v).is_some();
        for v in &d.versions {
            if !node_ok(v.node_id) {
                self.err(
                    "K2",
                    tgt("version", v.version_id.get()),
                    format!("version names unknown node {}", v.node_id),
                );
            }
            for s in &v.evidence {
                if !version_ok(s.version_id) {
                    self.err(
                        "K2",
                        tgt("version", v.version_id.get()),
                        format!("evidence names unknown version {}", s.version_id),
                    );
                }
            }
        }
        for s in &d.version_state {
            if !version_ok(s.version_id) {
                self.err(
                    "K2",
                    tgt("version", s.version_id.get()),
                    "state row of an unknown version",
                );
            }
            if post.acl_set(s.acl_set_id).is_none() {
                self.err(
                    "K2",
                    tgt("version", s.version_id.get()),
                    format!("unknown ACL set {}", s.acl_set_id),
                );
            }
        }
        for p in &d.passages {
            if !self.new_versions.contains(&p.version_id) {
                self.err(
                    "K2",
                    tgt("version", p.version_id.get()),
                    "a passage must belong to a version of the same segment",
                );
            }
        }
        for b in &d.text_blocks {
            if !self.new_versions.contains(&b.version_id) {
                self.err(
                    "K2",
                    tgt("version", b.version_id.get()),
                    "a text block must belong to a version of the same segment",
                );
            }
        }
        let passages: BTreeSet<(VersionId, u32)> =
            d.passages.iter().map(|p| (p.version_id, p.seq)).collect();
        for (space, rows) in &d.vectors {
            for r in rows {
                if passages.contains(&(r.version_id, r.seq)) {
                    continue;
                }
                if self.new_versions.contains(&r.version_id) {
                    self.err(
                        "K2",
                        tgt("version", r.version_id.get()),
                        format!("vector of passage {} has no passage row", r.seq),
                    );
                    continue;
                }
                self.added_vector(space, r);
            }
        }
        for e in &d.edges {
            let t = || tgt("edge", e.edge_id.get());
            if !node_ok(e.src_node) {
                self.err(
                    "K2",
                    t(),
                    format!("edge names unknown source node {}", e.src_node),
                );
            }
            match (e.dst_node, e.dst_mention) {
                (Some(n), None) => {
                    if !node_ok(n) {
                        self.err("K2", t(), format!("edge names unknown target node {n}"));
                    }
                }
                (None, Some(m)) => {
                    if post.mention_content(m).is_none() {
                        self.err("K2", t(), format!("edge names unknown mention {m}"));
                    }
                }
                _ => self.err(
                    "K2",
                    t(),
                    "exactly one of dst_node and dst_mention must be set",
                ),
            }
            for s in e.evidence.iter().chain(e.target_span.iter()) {
                if !version_ok(s.version_id) {
                    self.err(
                        "K2",
                        t(),
                        format!("span names unknown version {}", s.version_id),
                    );
                }
            }
        }
        for s in &d.edge_state {
            let t = || tgt("edge", s.edge_id.get());
            if post.edge_content(s.edge_id).is_none() {
                self.err("K2", t(), "state row of an unknown edge");
            }
            if post.acl_set(s.acl_set_id).is_none() {
                self.err("K2", t(), format!("unknown ACL set {}", s.acl_set_id));
            }
        }
        for m in &d.mentions {
            if !version_ok(m.span.version_id) {
                self.err(
                    "K2",
                    tgt("mention", m.mention_id.get()),
                    format!("mention span names unknown version {}", m.span.version_id),
                );
            }
        }
        for s in &d.mention_state {
            let t = || tgt("mention", s.mention_id.get());
            if post.mention_content(s.mention_id).is_none() {
                self.err("K2", t(), "state row of an unknown mention");
            }
            if let Some(n) = s.node_id {
                if !node_ok(n) {
                    self.err("K2", t(), format!("mention resolves to unknown node {n}"));
                }
            }
        }
        for s in &d.node_state {
            let t = || tgt("node", u64::from(s.node_id.get()));
            if !node_ok(s.node_id) {
                self.err("K2", t(), "redirect of an unknown node");
            }
            if let Some(n) = s.redirect_to {
                if !node_ok(n) {
                    self.err("K2", t(), format!("redirect to unknown node {n}"));
                }
            }
        }
        for r in &d.reviews {
            match parse_tt(&r.target_type) {
                Some(tt) if tt.is_item() && post.exists(tt, r.target_id) => {}
                _ => self.err(
                    "K2",
                    tgt(&r.target_type, r.target_id),
                    format!("review {} names an unknown target", r.review_id),
                ),
            }
        }
        for e in &d.erasures {
            match parse_tt(&e.target_type) {
                Some(tt) if post.exists(tt, e.target_id) => {}
                _ => self.err(
                    "K2",
                    tgt(&e.target_type, e.target_id),
                    "erasure of an unknown item",
                ),
            }
        }
    }

    /// K2 and K15 for a vector of a passage of an earlier segment: the
    /// version is live and not void, the passage exists, and it has no
    /// vector in `space` yet (spec 01: at most one vector per space; a
    /// vector is never replaced).
    fn added_vector(&mut self, space: &str, r: &VectorRow) {
        let i = self.i;
        let vid = r.version_id;
        let t = || tgt("version", vid.get());
        let Some(row) = i.post.version_content(vid) else {
            self.err(
                "K2",
                t(),
                format!("vector of passage {} names unknown version {vid}", r.seq),
            );
            return;
        };
        if row.void {
            self.err("K15", t(), "a void version has no vectors");
            return;
        }
        if i.pre.is_erased(TargetType::Version, vid.get()) {
            self.err(
                "K2",
                t(),
                format!("version {vid} is erased and has no passages"),
            );
            return;
        }
        if !i.existing.passages.contains(&(vid, r.seq)) {
            self.err(
                "K2",
                t(),
                format!("vector of passage {} has no passage row", r.seq),
            );
            return;
        }
        if i.existing.has_vector(space, (vid, r.seq)) {
            self.err(
                "K2",
                t(),
                format!(
                    "passage {} of version {vid} already has a vector in space {space:?}; \
                     a vector is never replaced",
                    r.seq
                ),
            );
        }
    }
}
