use std::collections::{BTreeMap, BTreeSet};

use crate::build::{CompactSnapshot, DatabaseSnapshot, SegmentData, SnapshotView};
use normadb_arith::heap::CountingAlloc;
use normadb_pack::model::Direction;
use normadb_pack::DomainPack;
use normadb_sidecar::{build_rows, ContainerParams, RowsInput, RowsSidecar, RowsVersion};
use normadb_store::{NextIds, SegmentEntry};
use normadb_types::{EdgeId, LayoutEpoch, NodeId, SegmentId, Tx};
use proptest::prelude::*;

use crate::commit::attrs::{AttrIndex, AttrIndexSpec};
use crate::commit::changelog::ChangeLog;
use crate::commit::conflict::touch_set_of;
use crate::commit::context::random_history::{random_history_with, Kinds};
use crate::commit::context::{policy_of, Adjacency, AdjacencySpec};
use crate::commit::patches::{affected_segments, rebuild_segment_patch};
use crate::commit::triggers::run_triggers;
use crate::commit::validate::{
    validate, validate_snapshot_invariants_with, ValidationInput, ValidationMode,
};

#[path = "../../tests/support/legal_corpus.rs"]
#[expect(
    dead_code,
    reason = "the corpus cuts serve the snapshot measurement only"
)]
mod legal_corpus;

#[global_allocator]
static HEAP: CountingAlloc = CountingAlloc::new();

const CUSTOM: &str = r#"
[[invariant]]
type = "edge_valid_within"
edge_kind = "interprets"
endpoint = "both"

[[invariant]]
type = "cardinality"
edge_kind = "exception_to"
direction = "in"
max = 1
scope = "any_day"

[[invariant]]
type = "required_edge"
node_kind = "defined_term"
edge_kind = "uses_term"
direction = "in"
min = 1

[[invariant]]
type = "acyclic"
edge_kinds = ["cites", "follows"]
max_depth = 8

[[trigger]]
name = "citation_reopens_terms"
event = "edge_verified"
edge_kind = "cites"
anchor = "src"
select = { edge_kind = "uses_term", direction = "out", when = "valid_at_event" }
target = "edges"
set_flag = "reverify_needed"
"#;

fn packs() -> Vec<(&'static str, DomainPack)> {
    let legal = include_str!("../../../../packs/legal.pack.toml");
    vec![
        ("legal", DomainPack::parse(legal).unwrap()),
        (
            "clinical",
            DomainPack::parse(include_str!("../../../../packs/clinical.pack.toml")).unwrap(),
        ),
        (
            "kt",
            DomainPack::parse(include_str!("../../tests/common/kt.pack.toml")).unwrap(),
        ),
        (
            "legal+custom",
            DomainPack::parse(&format!("{legal}\n{CUSTOM}")).unwrap(),
        ),
    ]
}

fn tx(n: usize) -> Tx {
    Tx::try_new(u64::try_from(n.max(1)).unwrap()).unwrap()
}

fn entry(id: SegmentId, t: Tx) -> SegmentEntry {
    SegmentEntry {
        id,
        level: 0,
        tx_min: t,
        tx_max: t,
        rows: Default::default(),
        ids: Default::default(),
        zone: Default::default(),
        canonical: Vec::new(),
        index: Vec::new(),
        patch: None,
        digests: None,
    }
}

fn rows_sidecar(pack: &DomainPack, id: SegmentId, d: &SegmentData) -> RowsSidecar {
    let mut versions: Vec<RowsVersion> = d
        .versions
        .iter()
        .map(|v| RowsVersion {
            version_id: v.version_id,
            node_id: v.node_id,
            passage_count: 0,
            block_count: 0,
        })
        .collect();
    versions.sort_by_key(|v| v.version_id);
    let canonical: BTreeSet<EdgeId> = d.edges.iter().map(|e| e.edge_id).collect();
    let mut indexed = canonical.clone();
    indexed.extend(d.edge_state.iter().map(|s| s.edge_id));
    let input = RowsInput {
        versions,
        indexed_edges: indexed.into_iter().collect(),
        canonical_edges: canonical.into_iter().collect(),
        redirects: Vec::new(),
    };
    let params = ContainerParams::new(LayoutEpoch::MIN, id, pack.hash());
    RowsSidecar::open(build_rows(params, &input).unwrap()).unwrap()
}

struct Side<S> {
    snap: S,
    adj: Adjacency,
    attrs: AttrIndex,
}

fn outcomes(
    pack: &DomainPack,
    pre: &dyn SnapshotView,
    post: &dyn SnapshotView,
    adj: (&Adjacency, &Adjacency),
    attrs: (&AttrIndex, &AttrIndex),
    commit: (SegmentId, &SegmentData, Tx),
    segments: &[(SegmentEntry, RowsSidecar)],
) -> Vec<String> {
    let (id, rows, t) = commit;
    let older = BTreeMap::new();
    let existing = crate::commit::context::ExistingPassages::default();
    let next = NextIds::default();
    let validation = validate(&ValidationInput {
        pack,
        pre,
        post,
        adj: adj.1,
        pre_attrs: attrs.0,
        attrs: attrs.1,
        data: rows,
        tx: t,
        head_next: &next,
        reservation: None,
        segment_id: id,
        older_texts: &older,
        existing: &existing,
        mode: ValidationMode::Full,
    });
    let triggers = run_triggers(pack, pre, post, adj.1, rows, t, "batch");
    let mut log = ChangeLog::default();
    log.record_segment(rows, post, "batch", "request");
    let affected = affected_segments(pack, post, &[rows], &BTreeSet::from([id]));
    let mut out = vec![
        format!("validation {validation:?}"),
        format!("triggers {triggers:?}"),
        format!("touch {:?}", touch_set_of(rows, pre, pack)),
        format!("log {log:?}"),
        format!("affected {affected:?}"),
    ];
    for (seg, sidecar) in segments {
        let patch = rebuild_segment_patch(pack, LayoutEpoch::MIN, post, seg, sidecar, t);
        out.push(format!("patch {} {patch:?}", seg.id));
    }
    out
}

/// The state rows `rows` gives to items it does not create, as triggers
/// give them, apart from the rest.
fn split_flags(rows: &SegmentData) -> (SegmentData, SegmentData) {
    let versions: BTreeSet<_> = rows.versions.iter().map(|v| v.version_id).collect();
    let edges: BTreeSet<_> = rows.edges.iter().map(|e| e.edge_id).collect();
    let mut main = rows.clone();
    let mut flags = SegmentData::default();
    (main.version_state, flags.version_state) = std::mem::take(&mut main.version_state)
        .into_iter()
        .partition(|s| versions.contains(&s.version_id));
    (main.edge_state, flags.edge_state) = std::mem::take(&mut main.edge_state)
        .into_iter()
        .partition(|s| edges.contains(&s.edge_id));
    (main, flags)
}

fn check(pack: &DomainPack, seed: u64, commits: u64) {
    let def = pack.definition();
    let nodes: Vec<&str> = def.node_kind.iter().map(|k| k.name.as_str()).collect();
    let edges: Vec<&str> = def.edge_kind.iter().map(|k| k.name.as_str()).collect();
    let kinds = Kinds {
        nodes: &nodes,
        edges: &edges,
    };
    let history = random_history_with(seed, commits, &kinds).unwrap();
    let spec = AdjacencySpec::from_pack(pack);
    let attr_spec = AttrIndexSpec::from_pack(pack);
    let db = DatabaseSnapshot::empty_with_policy(Some(tx(0)), policy_of(pack));
    let compact = CompactSnapshot::empty_with_policy(Some(tx(0)), policy_of(pack));
    let mut reference = Side {
        adj: Adjacency::build(&db, AdjacencySpec::full()),
        attrs: AttrIndex::build(attr_spec.clone(), &db),
        snap: db,
    };
    let mut head = Side {
        adj: Adjacency::build(&compact, spec.clone()),
        attrs: AttrIndex::build(attr_spec, &compact),
        snap: compact,
    };
    let mut segments: Vec<(SegmentEntry, RowsSidecar)> = Vec::new();
    let mut flagged = 0;
    for (k, (id, rows)) in history.iter().enumerate() {
        let t = tx(k + 1);
        let at = format!("seed {seed} commit {}", k + 1);
        segments.push((entry(*id, t), rows_sidecar(pack, *id, rows)));
        let mut db_post = reference.snap.clone();
        db_post.advance_as_of(t).unwrap();
        db_post.apply_segment_data(*id, rows);
        let mut c_post = head.snap.clone();
        c_post.advance_as_of(t).unwrap();
        c_post.apply_segment_data(*id, rows);
        let db_adj = reference.adj.advanced(&reference.snap, &db_post, &[rows]);
        let c_adj = head.adj.advanced(&head.snap, &c_post, &[rows]);
        assert_eq!(c_adj, Adjacency::build(&c_post, spec.clone()), "{at}");
        let db_attrs = reference.attrs.advanced(&reference.snap, &db_post, &[rows]);
        let c_attrs = head.attrs.advanced(&head.snap, &c_post, &[rows]);
        let (main, flags) = split_flags(rows);
        flagged += flags.row_count();
        let mut checked = head.snap.clone();
        checked.advance_as_of(t).unwrap();
        checked.apply_segment_data(*id, &main);
        let checked_adj = head.adj.advanced(&head.snap, &checked, &[&main]);
        let checked_attrs = head.attrs.advanced(&head.snap, &checked, &[&main]);
        checked.apply_segment_data(*id, &flags);
        assert!(checked == c_post, "{at}: flags on top of the checked state");
        assert_eq!((&checked_adj, &checked_attrs), (&c_adj, &c_attrs), "{at}");
        let want = outcomes(
            pack,
            &reference.snap,
            &db_post,
            (&reference.adj, &db_adj),
            (&reference.attrs, &db_attrs),
            (*id, rows, t),
            &segments,
        );
        let got = outcomes(
            pack,
            &head.snap,
            &c_post,
            (&head.adj, &c_adj),
            (&head.attrs, &c_attrs),
            (*id, rows, t),
            &segments,
        );
        for (g, w) in got.iter().zip(&want) {
            assert_eq!(g, w, "{at}");
        }
        let all: Vec<&SegmentData> = history[..=k].iter().map(|(_, d)| d).collect();
        let next = NextIds::default();
        assert_eq!(
            validate_snapshot_invariants_with(pack, &next, &c_post, &all, spec.clone()),
            validate_snapshot_invariants_with(pack, &next, &db_post, &all, AdjacencySpec::full()),
            "{at} database state"
        );
        c_post.fold();
        let mut c_adj = c_adj;
        c_adj.fold();
        reference = Side {
            snap: db_post,
            adj: db_adj,
            attrs: db_attrs,
        };
        head = Side {
            snap: c_post,
            adj: c_adj,
            attrs: c_attrs,
        };
    }
    assert!(commits < 20 || flagged > 0, "the history flags older items");
}

#[test]
fn compact_state_and_selective_adjacency_decide_every_commit_alike() {
    for (_, pack) in packs() {
        for seed in 0..3 {
            check(&pack, seed, 24);
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(8))]

    #[test]
    fn random_histories_decide_alike(seed in any::<u64>(), commits in 1u64..20) {
        for (_, pack) in packs() {
            check(&pack, seed, commits);
        }
    }
}

fn held<T>(build: impl FnOnce() -> T) -> (T, usize) {
    let before = HEAP.live();
    let built = build();
    (built, HEAP.live().saturating_sub(before))
}

fn owned_lists(adj: &Adjacency, nodes: u32) -> [BTreeMap<NodeId, Vec<EdgeId>>; 2] {
    [Direction::Out, Direction::In].map(|d| {
        (1..=nodes)
            .filter_map(NodeId::new)
            .map(|n| (n, adj.at(n, d).to_vec()))
            .filter(|(_, list)| !list.is_empty())
            .collect()
    })
}

#[test]
fn selective_compact_adjacency_is_a_fraction_of_full_owned_lists() {
    let shape = legal_corpus::Shape {
        nodes: 25_000,
        versions: 80_000,
        edges: 240_000,
        segments: 40,
    };
    let corpus = legal_corpus::legal_corpus(shape).unwrap();
    let snap = CompactSnapshot::from_segments(
        Some(Tx::try_new(shape.segments).unwrap()),
        corpus.iter().map(|(i, d)| (*i, d)),
    );
    let (_, legal) = packs().swap_remove(0);
    let (full, full_bytes) = held(|| Adjacency::build(&snap, AdjacencySpec::full()));
    let (_selective, selective_bytes) =
        held(|| Adjacency::build(&snap, AdjacencySpec::from_pack(&legal)));
    let (_lists, owned) = held(|| owned_lists(&full, shape.nodes));
    let per_edge = |b: usize| b as f64 / shape.edges as f64;
    let mut by_kind: BTreeMap<String, usize> = BTreeMap::new();
    for (_, d) in &corpus {
        for e in &d.edges {
            *by_kind.entry(e.kind.clone()).or_default() += 1;
        }
    }
    println!("edges by kind: {by_kind:?}");
    println!(
        "adjacency: owned full {owned} B ({:.1} B/edge), compact full {} B ({:.1} B/edge), \
         compact selective (legal) {} B ({:.1} B/edge); reduction {:.1}x",
        per_edge(owned),
        full_bytes,
        per_edge(full_bytes),
        selective_bytes,
        per_edge(selective_bytes),
        owned as f64 / selective_bytes as f64
    );
    assert!(selective_bytes * 5 <= owned);
}
