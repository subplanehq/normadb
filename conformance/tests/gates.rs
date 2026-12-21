//! Spike gates (spec 09 §9, Full conformance): measured properties of the
//! storage and query layers. Each gate prints its measurement.
//!
//! * G1 — fetching one excerpt from a multi-hundred-block `text_blocks`
//!   file through the verified cache reads < 256 KiB, and a warm repeat
//!   makes no store request.
//! * G2 — exact SQ8 search over 2,000 normalized, clustered vectors has
//!   Recall@10 ≥ 0.98 against float32 cosine, at dims 128, 384 and 768.
//! * G3 — the golden databases and golden queries are byte-identical under
//!   1-thread and 8-thread rayon pools.
//! * G6 — a node with 2,500 incoming edges across several segments: its
//!   negative treatment reads a bounded prefix and returns the highest
//!   severity first.
//! * G7 — the manifest stays far below 4 MiB across a long multi-segment
//!   history.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::collections::BTreeMap;
use std::sync::Arc;

use normadb_arith::vector::{auto_clip, dot_i8, quantize_sq8};
use normadb_canonical::{
    batches_to_rows, blocks_for_span, chunk_text, extract_span_from_blocks, rows_to_batch,
    CanonicalFormat, CountingReader, FileWriteMeta, ParquetFormat, TableKind, TextBlockRow,
    MAX_TEXT_BLOCK_BYTES,
};
use normadb_conformance::golden::{build, empty_db_with_pack, reader, GoldenDb, GoldenKind};
use normadb_conformance::queries::golden_queries;
use normadb_conformance::sidecars::manifest_sidecar_hashes;
use normadb_query::QueryRequest;
use normadb_store::{
    CachedByteRangeReader, FileRef, ObjectStoreClient, RequestTally, TwoTierCache,
};
use normadb_types::{DbId, Lifecycle, SegmentId, VersionId};
use serde_json::json;

const ORACLE_PACK: &str = include_str!("../vectors/oracle.pack.toml");

/// `SplitMix64`.
struct Mix(u64);

impl Mix {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    /// A uniform value in [-1, 1).
    fn unit(&mut self) -> f64 {
        #[expect(
            clippy::cast_precision_loss,
            reason = "timings and sizes are reported as approximate floats"
        )]
        let x = (self.next() >> 11) as f64 / (1u64 << 53) as f64;
        2.0 * x - 1.0
    }
    /// An approximately normal value (Irwin–Hall, 12 terms).
    fn normal(&mut self) -> f64 {
        (0..12).map(|_| (self.unit() + 1.0) / 2.0).sum::<f64>() - 6.0
    }
}

fn words(bytes: usize, seed: u64) -> String {
    const W: [&str; 16] = [
        "employer",
        "statute",
        "section",
        "court",
        "held",
        "practice",
        "unlawful",
        "notice",
        "agency",
        "remedy",
        "appeal",
        "liability",
        "damages",
        "claim",
        "order",
        "rule",
    ];
    let mut r = Mix(seed);
    let mut s = String::with_capacity(bytes + 16);
    while s.len() < bytes {
        s.push_str(W[usize::try_from(r.next() % 16).unwrap()]);
        s.push_str(if r.next().is_multiple_of(9) {
            ". "
        } else {
            " "
        });
    }
    s.truncate(bytes);
    s
}

#[tokio::test(flavor = "multi_thread")]
async fn g1_one_excerpt_reads_under_256_kib() {
    let mut rows: Vec<TextBlockRow> = Vec::new();
    let mut texts = Vec::new();
    for v in 0..4u64 {
        let text = words(80 * MAX_TEXT_BLOCK_BYTES - 777, v + 1);
        rows.extend(chunk_text(VersionId::new(1_000 + v).unwrap(), &text));
        texts.push(text);
    }
    assert_eq!(rows.len(), 320);
    let fmt = ParquetFormat::new();
    let batch = rows_to_batch(&rows).unwrap();
    let meta = FileWriteMeta::segment(
        TableKind::TextBlocks,
        SegmentId::new(7).unwrap(),
        DbId::parse("6a1e0c5b-3f2d-4c8e-9b7a-1d2e3f4a5b6c").unwrap(),
    );
    let file = fmt.write_table(&meta, batch.schema(), &[batch]).unwrap();
    let file_len = file.len() as u64;
    let dir = tempfile::tempdir().unwrap();
    let backend = ObjectStoreClient::local_fs(dir.path()).unwrap();
    let file_ref = FileRef::of_bytes(
        "segments/0000000000000007/canonical/text_blocks.parquet",
        &file,
    );
    assert!(backend
        .put_if_absent(&file_ref.path, file.clone())
        .await
        .unwrap());
    let (client, counts) = backend.counted();
    let cache = Arc::new(TwoTierCache::default());

    let v = 2usize;
    let text = &texts[v];
    let first = v * 80;
    let offsets: Vec<u32> = rows[first..first + 80]
        .iter()
        .map(|r| r.byte_offset)
        .collect();
    let boundary = offsets[42] as usize;
    let start = (boundary - 300..)
        .find(|i| text.is_char_boundary(*i))
        .unwrap();
    let len = 600;
    let (bs, be) = blocks_for_span(
        &offsets,
        u32::try_from(text.len()).unwrap(),
        u32::try_from(start).unwrap(),
        len,
    );
    let ords: Vec<u64> = (bs..be).map(|b| (first + b) as u64).collect();
    let excerpt_once = || {
        let reader = CountingReader::new(CachedByteRangeReader::new(
            Arc::clone(&cache),
            client.clone(),
            file_ref.clone(),
        ));
        let t0 = std::time::Instant::now();
        let taken = fmt.take(&reader, &ords, None).unwrap();
        let got = batches_to_rows::<TextBlockRow>(&taken).unwrap();
        let excerpt = extract_span_from_blocks(&got, u32::try_from(start).unwrap(), len).unwrap();
        let elapsed = t0.elapsed();
        assert_eq!(excerpt, &text[start..start + 600]);
        (reader.bytes_read(), reader.reads(), elapsed, counts.take())
    };
    let (bytes, reads, cold_time, cold) = excerpt_once();
    let (warm_bytes, _, warm_time, warm) = excerpt_once();
    println!(
        "G1: one 600-byte excerpt from a 320-block, {file_len}-byte text_blocks.parquet read {bytes} bytes in {reads} range reads through the cache; cold {cold_time:?} with {} store requests downloading {} bytes, warm {warm_time:?} with {} store requests",
        cold.requests(),
        cold.downloaded_bytes,
        warm.requests()
    );
    assert!(bytes < 256 * 1024, "G1: read {bytes} bytes");
    assert_eq!(warm_bytes, bytes, "G1: warm reads the same ranges");
    assert_eq!(
        warm,
        RequestTally::default(),
        "G1: a warm excerpt touches the store"
    );
}

fn normalize(v: &mut [f64]) -> Vec<f32> {
    let n = v.iter().map(|x| x * x).sum::<f64>().sqrt();
    #[expect(
        clippy::cast_possible_truncation,
        reason = "test values are bounded well inside the target type"
    )]
    v.iter().map(|x| (x / n) as f32).collect()
}

/// 2,000 vectors in 50 clusters plus 100 queries near cluster centres;
/// `spread` is the per-coordinate noise relative to the centres' (1.0: equal
/// cluster signal and noise).
fn clustered(dim: usize, seed: u64, spread: f64) -> (Vec<Vec<f32>>, Vec<Vec<f32>>) {
    let mut r = Mix(seed);
    let centres: Vec<Vec<f64>> = (0..50)
        .map(|_| (0..dim).map(|_| r.normal()).collect())
        .collect();
    let point = |r: &mut Mix, c: &[f64]| {
        let mut v: Vec<f64> = c.iter().map(|x| x + spread * r.normal()).collect();
        normalize(&mut v)
    };
    let data = (0..2_000)
        .map(|i| point(&mut r, &centres[i % 50]))
        .collect();
    let queries = (0..100)
        .map(|i| point(&mut r, &centres[(i * 7) % 50]))
        .collect();
    (data, queries)
}

fn top10<T: PartialOrd + Copy>(scores: &[T]) -> Vec<usize> {
    let mut idx: Vec<usize> = (0..scores.len()).collect();
    idx.sort_by(|&a, &b| scores[b].partial_cmp(&scores[a]).unwrap().then(a.cmp(&b)));
    idx.truncate(10);
    idx
}

/// SQ8 exact-mode Recall@10 against float32 cosine at `dim`.
fn recall_at_10(dim: usize, spread: f64) -> f64 {
    let (data, queries) = clustered(dim, dim as u64, spread);
    let clip = auto_clip(u32::try_from(dim).unwrap());
    let q8: Vec<Vec<i8>> = data
        .iter()
        .map(|v| quantize_sq8(v, clip).unwrap())
        .collect();
    let mut hits = 0usize;
    for q in &queries {
        let exact: Vec<f64> = data
            .iter()
            .map(|v| {
                v.iter()
                    .zip(q)
                    .map(|(a, b)| f64::from(*a) * f64::from(*b))
                    .sum()
            })
            .collect();
        let qq = quantize_sq8(q, clip).unwrap();
        let sq8: Vec<i32> = q8.iter().map(|v| dot_i8(v, &qq)).collect();
        let want = top10(&exact);
        hits += top10(&sq8).iter().filter(|g| want.contains(g)).count();
    }
    #[expect(
        clippy::cast_precision_loss,
        reason = "timings and sizes are reported as approximate floats"
    )]
    let recall = hits as f64 / (queries.len() * 10) as f64;
    recall
}

#[test]
fn g2_sq8_exact_recall_at_10() {
    for dim in [128usize, 384, 768] {
        let recall = recall_at_10(dim, 1.0);
        let tight = recall_at_10(dim, 0.35);
        println!(
            "G2: dim {dim}: SQ8 exact Recall@10 = {recall:.4} (2,000 clustered vectors, 100 queries, clip {}); tight-cluster stress (spread 0.35): {tight:.4}",
            auto_clip(u32::try_from(dim).unwrap())
        );
        assert!(recall >= 0.98, "G2: dim {dim} recall {recall}");
    }
}

type Fingerprint = (String, BTreeMap<String, String>, BTreeMap<String, String>);

fn fingerprint(threads: usize, kind: GoldenKind) -> Fingerprint {
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .build()
        .unwrap();
    pool.install(|| {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let db = build(kind).await.unwrap();
            let (head, sha) = db.head().await.unwrap();
            let mut results = BTreeMap::new();
            for q in golden_queries().into_iter().filter(|q| q.db == kind) {
                let resp = q.run(&db).await.unwrap();
                results.insert(q.name.to_owned(), resp.pack.result_sha256.to_string());
            }
            (sha.to_string(), manifest_sidecar_hashes(&head), results)
        })
    })
}

#[test]
fn g3_thread_count_does_not_change_bytes() {
    for kind in GoldenKind::ALL {
        let one = fingerprint(1, kind);
        let eight = fingerprint(8, kind);
        println!(
            "G3: {}: 1 vs 8 threads: head manifest {} = {}; {} sidecar hashes identical: {}; {} result_sha256 identical: {}",
            kind.name(),
            one.0,
            eight.0,
            one.1.len(),
            one.1 == eight.1,
            one.2.len(),
            one.2 == eight.2
        );
        assert_eq!(one.0, eight.0, "G3: {} head manifest", kind.name());
        assert_eq!(one.1, eight.1, "G3: {} sidecars", kind.name());
        assert_eq!(one.2, eight.2, "G3: {} queries", kind.name());
    }
}

async fn heavy_node(per_segment: usize) -> (GoldenDb, usize) {
    let mut db = empty_db_with_pack(GoldenKind::Legal, ORACLE_PACK, true)
        .await
        .unwrap();
    let b = db
        .batch()
        .scope("g")
        .node("/doc/target", "doc", json!({}))
        .version(
            "t",
            "/doc/target",
            "Target holding on tort liability.",
            json!({"state": {"valid_from": "2000-01-01", "lifecycle": "verified", "tier": "machine"}}),
        )
        .approve_local("version", "t")
        .passage_at("t", 0, 0, 33, None);
    db.commit(b).await.unwrap();
    let mut r = Mix(66);
    let mut n = 0usize;
    let mut negatives = 0usize;
    for seg in 0..5 {
        let mut b = db.batch().scope("g");
        for _ in 0..per_segment {
            n += 1;
            let uri = format!("/ent/{n}");
            b = b.node(&uri, "ent", json!({}));
            let (kind, extra) = if seg == 2 && n % per_segment == per_segment / 2 {
                negatives += 1;
                ("attacks", json!({"severity": 255}))
            } else if r.next().is_multiple_of(10) {
                negatives += 1;
                ("attacks", json!({"severity": 1 + r.next() % 250}))
            } else {
                ("refs", json!({}))
            };
            let negative = kind == "attacks";
            let mut extra = extra;
            if negative {
                extra["state"] =
                    json!({"valid_from": "2001-01-01", "lifecycle": "verified", "tier": "machine"});
            }
            b = b.edge(&format!("in{n}"), kind, &uri, "/doc/target", extra);
            if negative {
                b = b.approve_local("edge", &format!("in{n}"));
            }
        }
        db.commit(b).await.unwrap();
    }
    (db, negatives)
}

/// The engine reads adjacency in pages of 64 entries (normadb-query
/// stage 4); a treatment needs at most one page per read of the node.
const GRAPH_PAGE: u64 = 64;

/// Runs the treatment query on the target; returns (severities shown,
/// graph entries read, segments, elapsed).
async fn treatment_of_target(db: &GoldenDb) -> (Vec<u8>, u64, usize, std::time::Duration) {
    let (head, _) = db.head().await.unwrap();
    let req: QueryRequest = serde_json::from_value(json!({
        "query": {"text": "tort liability"},
        "lifecycle": Lifecycle::ALL,
        "filter": {"nodes": ["/doc/target"]},
        "closure": null,
        "explain": true
    }))
    .unwrap();
    let t0 = std::time::Instant::now();
    let resp = db.engine.query(&reader(&[]).unwrap(), &req).await.unwrap();
    let elapsed = t0.elapsed();
    let item = resp
        .pack
        .items
        .iter()
        .find(|i| i.node.uri == "/doc/target")
        .expect("the target is returned");
    let severities = item.treatment.iter().map(|t| t.severity).collect();
    let read = resp.explain.expect("explain").graph_entries_read;
    (severities, read, head.segments.len(), elapsed)
}

#[tokio::test(flavor = "multi_thread")]
async fn g6_negative_treatment_reads_a_bounded_prefix() {
    let mut reads = Vec::new();
    for per_segment in [500usize, 1_000] {
        let (db, negatives) = heavy_node(per_segment).await;
        let (severities, read, segments, elapsed) = treatment_of_target(&db).await;
        let incoming = 5 * per_segment;
        println!(
            "G6: {incoming} incoming edges ({negatives} verified negative, severities 1..=250 plus one 255) in {segments} segments: treatment severities {severities:?}, graph_entries_read {read} ({:.1}% of incoming), query {elapsed:?}",
            read as f64 * 100.0 / incoming as f64
        );
        assert_eq!(severities.first(), Some(&255), "G6: highest severity first");
        assert!(
            severities.windows(2).all(|w| w[0] >= w[1]),
            "G6: severity order {severities:?}"
        );
        assert!(read <= 2 * GRAPH_PAGE, "G6: read {read} graph entries");
        reads.push(read);
    }
    assert_eq!(
        reads[0], reads[1],
        "G6: entries read grew with the node's degree: {reads:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn g7_manifest_stays_small_across_history() {
    let mut db = empty_db_with_pack(GoldenKind::Legal, ORACLE_PACK, true)
        .await
        .unwrap();
    let mut sizes = Vec::new();
    for i in 0..256 {
        let uri = format!("/doc/{i}");
        let text = format!("Document {i} on the history of manifests.");
        let len = text.len();
        let mut b = db
            .batch()
            .scope("g")
            .node(&uri, "doc", json!({}))
            .version(&format!("v{i}"), &uri, &text, json!({}))
            .passage_at(&format!("v{i}"), 0, 0, len, None);
        if i > 0 {
            b = b.change(
                "version",
                &format!("v{}", i - 1),
                json!({"tier": "reviewed"}),
            );
        }
        db.commit(b).await.unwrap();
        if (i + 1) % 64 == 0 {
            let (head, _) = db.head().await.unwrap();
            sizes.push((
                head.segments.len(),
                serde_json::to_vec(&*head).unwrap().len(),
            ));
        }
    }
    let t0 = std::time::Instant::now();
    let (head, _) = db.store.read_head(None).await.unwrap();
    let discovery = t0.elapsed();
    let legal = build(GoldenKind::Legal).await.unwrap();
    let (lh, _) = legal.head().await.unwrap();
    let legal_size = serde_json::to_vec(&*lh).unwrap().len();
    let (segs, last) = *sizes.last().unwrap();
    println!(
        "G7: manifest JSON bytes by live segments {sizes:?}; at {segs} segments {last} bytes = {:.1}% of 4 MiB; head discovery {discovery:?} (in-memory store); golden legal head {legal_size} bytes ({} segments)",
        last as f64 * 100.0 / (4.0 * 1024.0 * 1024.0),
        lh.segments.len()
    );
    assert_eq!(head.segments.len(), 256);
    assert!(segs >= 256, "G7: {segs} segments");
    assert!(last <= 4 * 1024 * 1024, "G7: manifest {last} bytes");
    assert!(
        discovery.as_millis() <= 50,
        "G7: head discovery {discovery:?}"
    );
}
