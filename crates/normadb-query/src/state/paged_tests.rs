use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use normadb_sidecar::container::ContainerParams;
use normadb_sidecar::{build_rows, build_uri, LazyUriSidecar, NrmxLayout, RowsInput, RowsSidecar};
use normadb_store::{
    CacheConfig, DatabaseStore, FileDigests, FileKey, FileRef, ObjectStoreClient, TwoTierCache,
    BLOCK_SIZE,
};
use normadb_types::{EdgeId, EdgeOrd, ErrorCode, NodeId, Sha256};

use super::load::{fetch_ranges, open_sections, search, FetchLimit};

const URIS: u32 = 40_000;

fn uris() -> Vec<(String, NodeId)> {
    (1..=URIS)
        .map(|i| {
            let pad = "x".repeat((i % 23) as usize);
            let mix = u64::from(i).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            (
                format!("norma://t/law/{i:06}/{mix:016x}{pad}"),
                NodeId::new(i).unwrap(),
            )
        })
        .collect()
}

fn cache_config() -> CacheConfig {
    CacheConfig {
        small_file_limit: 0,
        resident_bytes: 0,
        ..CacheConfig::default()
    }
}

/// `bytes` stored at `path` behind a fresh cache that knows the file's
/// persisted block digests, as an adopted format-4 segment does.
async fn stored(client: &ObjectStoreClient, path: &str, bytes: &Bytes) -> (DatabaseStore, FileRef) {
    if client.get(path).await.is_err() {
        assert!(client.put_if_absent(path, bytes.clone()).await.unwrap());
    }
    let f = FileRef::of_bytes(path, bytes);
    let store =
        DatabaseStore::with_cache(client.clone(), Arc::new(TwoTierCache::new(cache_config())));
    let digests = FileDigests::of_bytes(path, bytes);
    store.cache().pin_block_digests(
        Sha256::digest(b"paged-tests"),
        FileKey::of(&f),
        digests.blocks.into(),
    );
    (store, f)
}

fn blocks_of(r: &Range<u64>) -> Range<u64> {
    r.start / BLOCK_SIZE..(r.end - 1) / BLOCK_SIZE + 1
}

/// The `uidx` blocks of 32 URIs whose bytes cross a cache block boundary.
fn straddling_units(file: &[u8]) -> Vec<usize> {
    let layout = NrmxLayout::parse(file).unwrap();
    let uidx = layout.section_range("uidx").unwrap();
    let ustr = layout.section_range("ustr").unwrap();
    let raw = &file[usize::try_from(uidx.start).unwrap()..usize::try_from(uidx.end).unwrap()];
    let starts: Vec<u64> = raw
        .chunks_exact(8)
        .map(|c| u64::from_le_bytes(c.try_into().unwrap()))
        .chain([ustr.end - ustr.start])
        .collect();
    starts
        .windows(2)
        .enumerate()
        .filter(|(_, w)| {
            let r = ustr.start + w[0]..ustr.start + w[1];
            blocks_of(&r).end - blocks_of(&r).start > 1
        })
        .map(|(u, _)| u)
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_paged_uri_sidecar_fetches_only_the_blocks_a_lookup_touches() {
    let uris = uris();
    let bytes = Bytes::from(build_uri(ContainerParams::default(), &uris).unwrap());
    let total = u64::try_from(bytes.len()).unwrap().div_ceil(BLOCK_SIZE);
    assert!(total >= 6, "{total} blocks");
    let straddling = straddling_units(&bytes);
    assert!(!straddling.is_empty());
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let path = "segments/0000000000000001/index/uri.nrmx";
    let (store, f) = stored(&client, path, &bytes).await;

    let u = LazyUriSidecar::from_sections(&open_sections(&store, &f, true).await.unwrap()).unwrap();
    assert!(u.is_paged());
    let opened = store.cache().metrics().ring_blocks;
    assert!(opened <= 2, "the open read {opened} of {total} blocks");

    let limit = FetchLimit::default();
    let lookup = |uri: String| {
        let (store, f, u, limit) = (&store, &f, &u, &limit);
        async move { search(store, Ok(f), limit, |k, g| u.lookup(&uri, k, g)).await }
    };
    let (uri, node) = uris[URIS as usize / 3].clone();
    assert_eq!(lookup(uri.clone()).await.unwrap(), Some(node));
    let cold = store.cache().metrics();
    assert!(
        cold.ring_blocks * 2 < total,
        "one lookup read {} of {total} blocks",
        cold.ring_blocks
    );
    assert_eq!(lookup(uri).await.unwrap(), Some(node));
    let warm = store.cache().metrics();
    assert_eq!(
        warm.misses, cold.misses,
        "a repeat lookup reads no block again"
    );
    assert!(warm.hits > cold.hits);

    for unit in straddling {
        for (uri, node) in uris_of_unit(&uris, unit) {
            assert_eq!(lookup(uri.clone()).await.unwrap(), Some(node), "{uri}");
        }
    }
    for (uri, node) in uris.iter().step_by(997) {
        assert_eq!(lookup(uri.clone()).await.unwrap(), Some(*node), "{uri}");
        assert_eq!(lookup(format!("{uri}~")).await.unwrap(), None);
    }
}

fn uris_of_unit(uris: &[(String, NodeId)], unit: usize) -> Vec<(String, NodeId)> {
    let mut sorted = uris.to_vec();
    sorted.sort();
    sorted.into_iter().skip(unit * 32).take(32).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_corrupted_block_fails_the_lookup_that_reads_it() {
    let uris = uris();
    let bytes = Bytes::from(build_uri(ContainerParams::default(), &uris).unwrap());
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let path = "segments/0000000000000001/index/uri.nrmx";
    let (store, f) = stored(&client, path, &bytes).await;
    let u = LazyUriSidecar::from_sections(&open_sections(&store, &f, true).await.unwrap()).unwrap();

    let mut damaged = bytes.to_vec();
    let ustr = NrmxLayout::parse(&bytes)
        .unwrap()
        .section_range("ustr")
        .unwrap();
    let at = usize::try_from(ustr.end).unwrap() - 10;
    assert!(ustr.end - 10 >= BLOCK_SIZE, "the damage lies past block 0");
    damaged[at] ^= 0x10;
    client.put_overwrite(path, damaged.into()).await.unwrap();

    let limit = FetchLimit::default();
    let mut sorted = uris;
    sorted.sort();
    let (uri, _) = sorted.last().unwrap();
    let e = search(&store, Ok(&f), &limit, |k, g| u.lookup(uri, k, g))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");
    assert!(
        e.to_string().contains("does not match the recorded sha256"),
        "{e}"
    );
    let (first, node) = sorted.first().unwrap();
    assert_eq!(
        search(&store, Ok(&f), &limit, |k, g| u.lookup(first, k, g))
            .await
            .unwrap(),
        Some(*node),
        "blocks the damage does not touch still read"
    );
}

fn eid(x: u64) -> EdgeId {
    EdgeId::new(x).unwrap()
}

fn position(sorted: &[EdgeId], e: &EdgeId) -> Option<u32> {
    sorted
        .binary_search(e)
        .ok()
        .and_then(|i| u32::try_from(i).ok())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_pages_across_block_boundaries_read_like_the_whole_file() {
    let indexed: Vec<EdgeId> = (0..100_000u64).map(|i| eid(5 + i * 7)).collect();
    let canonical: Vec<EdgeId> = (0..60_000u64).map(|i| eid(3 + i * 11)).collect();
    let bytes = Bytes::from(
        build_rows(
            ContainerParams::default(),
            &RowsInput {
                indexed_edges: indexed.clone(),
                canonical_edges: canonical.clone(),
                ..RowsInput::default()
            },
        )
        .unwrap(),
    );
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let (store, f) = stored(&client, "segments/0000000000000001/index/rows.nrmx", &bytes).await;
    let r = RowsSidecar::from_sections(&open_sections(&store, &f, true).await.unwrap()).unwrap();
    assert!(r.is_paged());
    let limit = FetchLimit::default();

    let ords: Vec<EdgeOrd> = (0..100_000u32).step_by(4093).map(EdgeOrd::new).collect();
    let plan = r.edge_id_pages(ords.iter().copied());
    let ranges = r.eid_fetch_ranges(&plan).unwrap();
    assert!(
        ranges
            .iter()
            .any(|x| blocks_of(x).end - blocks_of(x).start > 1),
        "some page crosses a block boundary"
    );
    let fetched = fetch_ranges(&store, &f, ranges, &limit).await.unwrap();
    let pages = r.load_eid_pages(&plan, &fetched).unwrap();
    for &o in &ords {
        assert_eq!(r.edge_id(o, &pages).unwrap(), Some(indexed[o.index()]));
    }

    let probes: Vec<EdgeId> = indexed
        .iter()
        .step_by(1013)
        .flat_map(|e| [eid(e.get() - 1), *e])
        .collect();
    let got = search(&store, Ok(&f), &limit, |k, g| {
        r.find_edge_ords(&probes, k, g)
    })
    .await
    .unwrap();
    let want: Vec<_> = probes
        .iter()
        .map(|e| position(&indexed, e).map(EdgeOrd::new))
        .collect();
    assert_eq!(got, want);
    let probes: Vec<EdgeId> = canonical.iter().step_by(777).copied().collect();
    let got = search(&store, Ok(&f), &limit, |k, g| {
        r.find_canonical_edge_rows(&probes, k, g)
    })
    .await
    .unwrap();
    let want: Vec<_> = probes.iter().map(|e| position(&canonical, e)).collect();
    assert_eq!(got, want);
}
