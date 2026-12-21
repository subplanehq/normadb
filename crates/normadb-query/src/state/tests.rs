use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use normadb_canonical::{
    rows_to_batch, CanonicalRow, NodeRow, ParquetFormat, ScanPredicate, FORMAT_PARQUET,
};
use normadb_pack::DomainPack;
use normadb_sidecar::LazyGraphSidecar;
use normadb_store::{DatabaseStore, FileRef, BLOCK_SIZE};
use normadb_types::{Lifecycle, NodeId, SegmentId, Tx};
use tokio::sync::OnceCell;

use super::load::{fetch_ranges, open_sections, FetchLimit};
use super::reads::{memory_nodes, pick_nodes, read_node_rows};
use super::resolve::RedirectTable;

fn n(x: u32) -> NodeId {
    NodeId::new(x).unwrap()
}

#[test]
fn redirect_chains_resolve() {
    let t = BTreeMap::from([(n(1), n(2)), (n(2), n(3)), (n(5), n(3))]);
    let r = RedirectTable::from_targets(&t);
    assert_eq!(r.resolve(n(1)), n(3));
    assert_eq!(r.resolve(n(2)), n(3));
    assert_eq!(r.resolve(n(3)), n(3));
    assert_eq!(r.resolve(n(9)), n(9));
    assert_eq!(r.redirected_from(n(3)), &[n(1), n(2), n(5)]);
    assert_eq!(r.members(n(3)), vec![n(3), n(1), n(2), n(5)]);
    let c = RedirectTable::from_targets(&BTreeMap::from([(n(1), n(2)), (n(2), n(1))]));
    let _ = c.resolve(n(1));
}

fn node_rows(count: u32) -> Vec<NodeRow> {
    (1..=count)
        .map(|i| NodeRow {
            node_id: n(i * 3),
            uri: format!("norma://tn/law/{i}"),
            kind: "law".into(),
            scope: "tn".into(),
            attrs: BTreeMap::new(),
            created_tx: Tx::new(u64::from(i)).unwrap(),
        })
        .collect()
}

fn nodes_file(rows: &[NodeRow], rows_per_group: usize) -> Bytes {
    use normadb_canonical::{CanonicalFormat, FileWriteMeta, TableKind};
    let meta = FileWriteMeta::segment(
        TableKind::Nodes,
        SegmentId::new(1).unwrap(),
        normadb_types::DbId::parse("6f1c2d3e-4f50-4a6b-8c7d-9e0f1a2b3c4d").unwrap(),
    );
    ParquetFormat::new()
        .with_max_row_group_rows(rows_per_group)
        .unwrap()
        .write_table(&meta, NodeRow::schema(), &[rows_to_batch(rows).unwrap()])
        .unwrap()
}

fn full_scan(rows: &[NodeRow], ids: &[NodeId]) -> BTreeMap<NodeId, NodeRow> {
    rows.iter()
        .filter(|r| ids.contains(&r.node_id))
        .map(|r| (r.node_id, r.clone()))
        .collect()
}

fn id_cases() -> Vec<Vec<NodeId>> {
    vec![
        vec![n(1500)],
        vec![n(1501)],
        vec![n(3), n(3000)],
        vec![n(1200), n(1203), n(1200), n(1206)],
        vec![n(2997), n(9000)],
        vec![n(9000)],
        vec![n(1), n(2)],
        vec![],
    ]
}

#[tokio::test]
async fn node_reads_prune_row_groups_and_match_a_full_scan() {
    use normadb_canonical::{CanonicalFormat, CountingReader};

    let rows = node_rows(1000);
    let file = nodes_file(&rows, 100);
    let file_len = u64::try_from(file.len()).unwrap();
    let reader = CountingReader::new(file);
    let footer = OnceCell::new();
    for ids in id_cases() {
        let wanted: BTreeSet<NodeId> = ids.iter().copied().collect();
        let got = read_node_rows(FORMAT_PARQUET, &reader, &footer, &wanted)
            .await
            .unwrap();
        assert_eq!(got, full_scan(&rows, &ids), "{ids:?}");
    }

    let metadata = footer.get().unwrap();
    assert_eq!(metadata.num_row_groups(), 10);
    let one = ScanPredicate::new().equals("node_id", 1500u32).unwrap();
    assert_eq!(
        ParquetFormat::matching_row_groups(metadata, Some(&one)).unwrap(),
        vec![4]
    );

    reader.reset();
    let got = read_node_rows(FORMAT_PARQUET, &reader, &footer, &BTreeSet::from([n(1500)]))
        .await
        .unwrap();
    assert_eq!(got.len(), 1);
    let pruned = reader.bytes_read();
    assert!(pruned > 0);
    assert!(
        pruned * 5 < file_len,
        "a point read took {pruned} of {file_len} bytes"
    );
    reader.reset();
    let all = ParquetFormat::new().scan(&reader, None, None).unwrap();
    assert_eq!(all.iter().map(RecordBatch::num_rows).sum::<usize>(), 1000);
    assert!(pruned < reader.bytes_read());

    reader.reset();
    let got = read_node_rows(FORMAT_PARQUET, &reader, &footer, &BTreeSet::from([n(1501)]))
        .await
        .unwrap();
    assert!(got.is_empty());
    assert_eq!(reader.reads(), 0, "a gap between row groups reads nothing");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn node_reads_through_the_verified_cache_match_a_full_scan() {
    use normadb_store::ObjectStoreClient;

    let rows = node_rows(1000);
    let file = nodes_file(&rows, 100);
    let store = DatabaseStore::new(ObjectStoreClient::in_memory("db").unwrap());
    let f = store
        .put_immutable("segments/0000000000000001/canonical/nodes.parquet", file)
        .await
        .unwrap();
    let reader = store.reader(f);
    let footer = OnceCell::new();
    for ids in id_cases() {
        let wanted: BTreeSet<NodeId> = ids.iter().copied().collect();
        let got = read_node_rows(FORMAT_PARQUET, &reader, &footer, &wanted)
            .await
            .unwrap();
        assert_eq!(got, full_scan(&rows, &ids), "{ids:?}");
    }
    assert!(footer.initialized());
}

#[test]
fn in_memory_node_reads_match_a_full_scan() {
    let rows = node_rows(1000);
    for ids in id_cases() {
        let wanted: BTreeSet<NodeId> = ids.iter().copied().collect();
        assert_eq!(
            memory_nodes(&rows, &wanted),
            full_scan(&rows, &ids),
            "{ids:?}"
        );
    }
}

#[test]
fn picked_nodes_keep_the_first_row_of_each_wanted_id() {
    let mut rows = node_rows(4);
    let mut dup = rows[1].clone();
    dup.uri = "norma://tn/law/dup".into();
    rows.insert(2, dup);
    let got = pick_nodes(rows.clone(), &BTreeSet::from([n(6), n(12), n(99)]));
    assert_eq!(got.len(), 2);
    assert_eq!(got[&n(6)], rows[1]);
    assert_eq!(got[&n(12)], rows[4]);
}

/// Nodes of the chain [`chain_graph`] builds; each continues to the next.
const CHAIN: u32 = 8;

const LEGAL_PACK_CITES_EDGE_KIND: u16 = 16;

/// A `graph.out` of a chain `1 → 2 → … → CHAIN + 1` where every chain
/// node also has `fan_out - 1` edges to nodes that lead nowhere, so the
/// slices of successive nodes lie in successive cache blocks.
fn chain_graph(fan_out: u32) -> Bytes {
    use normadb_sidecar::{build_graph_direction, ContainerParams, GraphDirection, GraphEdgeInput};
    use normadb_types::{Assertion, Day, EdgeId, DAY_MAX};

    let pack = DomainPack::parse(include_str!("../../../../packs/legal.pack.toml")).unwrap();
    let mut edges = Vec::new();
    for src in 1..=CHAIN {
        for j in 0..fan_out {
            let id = u64::from(src) * u64::from(fan_out) + u64::from(j);
            let dst = if j == 0 {
                src + 1
            } else {
                1_000_000 + u32::try_from(id).unwrap()
            };
            edges.push(GraphEdgeInput {
                edge_id: EdgeId::new(id).unwrap(),
                src: n(src),
                dst: NodeId::new(dst),
                mention_id: None,
                valid_from: Day(100),
                valid_to: DAY_MAX,
                asserted_at: Assertion::known(Day(500)),
                end_asserted_at: Assertion::UNKNOWN,
                acl_set_id: 1,
                flags: 0,
                kind: LEGAL_PACK_CITES_EDGE_KIND,
                severity: 0,
                lifecycle: Lifecycle::Verified,
                tier_rank: 0,
                src_authority: 10,
                dst_authority: 80,
            });
        }
    }
    let out = build_graph_direction(
        &pack,
        ContainerParams::default(),
        &edges,
        GraphDirection::Out,
    )
    .unwrap();
    Bytes::from(out)
}

/// Opens `f` lazily, as a cold query does, then walks the chain one
/// stage-4-like step at a time: range-read the node's slice, decode it,
/// follow the chain edge. Returns the nodes visited.
async fn walk_chain(store: &DatabaseStore, f: &FileRef) -> Vec<u32> {
    let g =
        LazyGraphSidecar::from_sections(&open_sections(store, f, false).await.unwrap()).unwrap();
    let limit = FetchLimit::default();
    let mut node = n(1);
    let mut path = vec![node.get()];
    loop {
        let ranges = g.node_fetch_ranges(node, &[], 0..usize::MAX).unwrap();
        if ranges.is_empty() {
            return path;
        }
        let fetched = fetch_ranges(store, f, ranges, &limit).await.unwrap();
        let next = g
            .node_entries(node, &[], 0..usize::MAX, &fetched)
            .unwrap()
            .iter()
            .find_map(|e| e.neighbour_id().filter(|m| m.get() == node.get() + 1));
        let Some(next) = next else {
            return path;
        };
        node = next;
        path.push(node.get());
    }
}

/// A cold traversal of a multi-block graph sidecar costs one
/// object-store read, the open (which streams and verifies the file
/// once and, within the cache's fill budget, keeps every block), however
/// many steps follow. Over budget, the steps read their blocks one by
/// one, with the same result.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_graph_closure_reads_the_store_once() {
    use normadb_store::{CacheConfig, ObjectStoreClient, TwoTierCache};

    let bytes = chain_graph(12_000);
    let blocks = (u64::try_from(bytes.len()).unwrap()).div_ceil(BLOCK_SIZE);
    assert!(blocks >= 4, "{blocks} blocks");
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let path = "segments/0000000000000001/index/e1/graph.out.nrmx";
    assert!(client.put_if_absent(path, bytes.clone()).await.unwrap());
    let f = FileRef::of_bytes(path, &bytes);
    let want: Vec<u32> = (1..=CHAIN + 1).collect();
    let store_with = |ring_blocks: usize| {
        let cache = Arc::new(TwoTierCache::new(CacheConfig {
            ring_blocks,
            small_file_limit: 0,
            ring_dir: None,
            ram_blocks: 0,
            resident_bytes: 0,
        }));
        DatabaseStore::with_cache(client.clone(), cache)
    };

    let store = store_with(normadb_store::CacheConfig::default().ring_blocks);
    assert!(store.cache().fills_whole_file(f.size));
    assert_eq!(walk_chain(&store, &f).await, want);
    let m = store.cache().metrics();
    assert_eq!(m.misses, 1, "{CHAIN} steps after the open read nothing");
    assert_eq!(m.ring_blocks, blocks);

    let store = store_with(usize::try_from(blocks).unwrap() * 4 - 1);
    assert!(!store.cache().fills_whole_file(f.size));
    assert_eq!(walk_chain(&store, &f).await, want);
    assert!(store.cache().metrics().misses > 1);
}
