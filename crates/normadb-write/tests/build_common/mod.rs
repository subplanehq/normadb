//! Shared fixtures: an in-memory database with the legal pack, realistic
//! batches, and a minimal stand-in for the committer.
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]
#![allow(
    dead_code,
    unreachable_pub,
    missing_docs,
    reason = "shared by several test binaries; each uses a different subset, so `expect` would be unfulfilled in some"
)]
#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    reason = "shared test fixtures, not a public API; not every binary trips each lint"
)]

use std::collections::BTreeMap;

use normadb_pack::DomainPack;
use normadb_store::*;
use normadb_types::{
    BatchId, CommitKind, DbId, DbSettings, Identity, LayoutEpoch, Permission, Source, TimestampUs,
    Tx,
};
use normadb_write::build::*;
use serde_json::json;

pub const T0: i64 = 1_765_500_000_000_000;

pub fn legal_pack() -> DomainPack {
    DomainPack::parse(include_str!("../../../../packs/legal.pack.toml")).unwrap()
}

pub fn tx(n: u64) -> Tx {
    Tx::new(n).unwrap()
}

pub fn epoch() -> LayoutEpoch {
    LayoutEpoch::new(2).unwrap()
}

pub fn db_id() -> DbId {
    DbId::parse("6f1c2d3e-4f50-4a6b-8c7d-9e0f1a2b3c4d").unwrap()
}

pub fn writer() -> Identity {
    Identity::new(
        "alice@example.org",
        "human",
        ["team:a"],
        ["legal"],
        [
            Permission::Read,
            Permission::Write,
            Permission::Review,
            Permission::Erase,
        ],
    )
    .unwrap()
}

pub fn source(uri: &str) -> Source {
    Source {
        uri: uri.into(),
        locator: None,
        retrieved_at: Some(TimestampUs(T0)),
        sha256: None,
        producer: "test-extractor".into(),
        producer_version: Some("1.0".into()),
    }
}

/// A deterministic unit-norm vector.
pub fn unit_vector(seed: u64, dim: usize) -> Vec<f32> {
    let mut x = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
    let raw: Vec<f64> = (0..dim)
        .map(|_| {
            x = x
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            ((x >> 11) as f64 / (1u64 << 53) as f64) - 0.5
        })
        .collect();
    let norm = raw.iter().map(|v| v * v).sum::<f64>().sqrt();
    raw.iter().map(|v| (v / norm) as f32).collect()
}

/// Text made of paragraphs, with each paragraph's `(byte_start, byte_len)`.
pub fn paragraphs(parts: &[String]) -> (String, Vec<(u32, u32)>) {
    let mut text = String::new();
    let mut spans = Vec::new();
    for p in parts {
        if !text.is_empty() {
            text.push('\n');
        }
        spans.push((text.len() as u32, p.len() as u32));
        text.push_str(p);
    }
    (text, spans)
}

/// An empty database at tx 1 with the legal pack.
pub async fn create_db() -> (DatabaseStore, Manifest) {
    let store = DatabaseStore::new(ObjectStoreClient::in_memory("db").unwrap());
    store.init_marker(db_id(), TimestampUs(T0)).await.unwrap();
    let pack = legal_pack();
    let path = store.write_pack_if_absent(&pack).await.unwrap();
    let m = Manifest {
        format: MANIFEST_FORMAT,
        db_id: db_id(),
        tx: tx(1),
        prev_sha256: None,
        committed_at: TimestampUs(T0),
        writer: WriterInfo {
            epoch: 1,
            id: "committer-test".into(),
        },
        kind: CommitKind::Create,
        batches: vec![],
        pack: PackRef {
            id: pack.id().into(),
            version: pack.version().into(),
            sha256: pack.hash(),
            path,
        },
        layout_epoch: epoch(),
        next: NextIds::default(),
        settings: DbSettings::default(),
        lexical_stats: BTreeMap::new(),
        segments: vec![],
        summary: CommitSummary::default(),
        wal: Vec::new(),
        prev_drop_tx: None,
    };
    store.commit_manifest(&m).await.unwrap().expect("created");
    (store, m)
}

pub fn generous_request() -> ReservationRequest {
    ReservationRequest {
        node_id: 64,
        version_id: 64,
        edge_id: 64,
        mention_id: 64,
        review_id: 64,
        acl_set_id: 16,
        segment_id: 1,
    }
}

/// Reserves IDs above `head.next`; returns the reservation and the raised
/// marks.
pub fn reserve(head: &Manifest) -> (IdReservation, NextIds) {
    IdReservation::from_next(&head.next, &generous_request()).unwrap()
}

/// The state at `head`, loaded from the store.
pub async fn loaded(store: &DatabaseStore, head: &Manifest) -> DatabaseSnapshot {
    DatabaseSnapshot::load(store, head).await.unwrap()
}

/// A minimal committer: appends the request's segment to `head`.
pub async fn commit(
    store: &DatabaseStore,
    head: &Manifest,
    req: &CommitRequest,
    next: NextIds,
) -> Manifest {
    let mut m = head.clone();
    m.tx = req.target_tx;
    m.prev_sha256 = Some(head.sha256().unwrap());
    m.committed_at = TimestampUs(head.committed_at.0 + 1_000_000);
    m.kind = req.kind;
    m.batches = vec![req.batch_id.clone()];
    m.next = next;
    m.segments.push(req.segment.clone());
    m.segments.sort_by_key(|s| s.id);
    for (f, s) in &req.lexical_stats_delta {
        let e = m.lexical_stats.entry(f.clone()).or_default();
        e.docs += s.docs;
        e.total_len += s.total_len;
    }
    m.summary = CommitSummary {
        added: req.added_counts.clone(),
        state_changes: req.state_change_count,
        triggered: 0,
        extra: BTreeMap::new(),
    };
    store.commit_manifest(&m).await.unwrap().expect("committed");
    m
}

pub const BATCH1: &str = "01JFBATCH00000000000000001";
pub const BATCH2: &str = "01JFBATCH00000000000000002";

/// A realistic first batch: statutes in English, French and Arabic, case
/// law with treatment edges, mentions, passages with 1024-dimension
/// vectors, reviews and several ACL sets.
pub fn batch1() -> StagedBatch {
    let mut b = StagedBatch::new(BatchMetadata {
        batch_id: BatchId::parse(BATCH1).unwrap(),
        producer: "test-extractor".into(),
        producer_version: Some("1.0".into()),
        note: Some("initial load".into()),
        created_by_principal: Some("alice@example.org".into()),
        created_by_class: Some("human".into()),
        import: false,
    });
    let node = |uri: &str, kind: &str, scope: &str, attrs: serde_json::Value, aliases: &[&str]| {
        serde_json::from_value::<InputNode>(json!({
            "uri": uri, "kind": kind, "scope": scope, "attrs": attrs, "aliases": aliases
        }))
        .unwrap()
    };
    b.nodes = vec![
        node("/us/usc", "instrument", "us", json!({}), &[]),
        node(
            "/us/usc/42/1983",
            "statute_section",
            "us",
            json!({"instrument": "usc", "issuer": "congress"}),
            &["urn:usc:42:1983", "usc42-1983"],
        ),
        node(
            "/us/usc/42/1983a",
            "statute_section",
            "us",
            json!({"instrument": "usc"}),
            &[],
        ),
        node(
            "/sa/law/basic/5",
            "statute_section",
            "sa/riyadh",
            json!({"issuer": "royal-court"}),
            &[],
        ),
        node(
            "/us/scotus/1961/monroe",
            "judgment",
            "us/federal",
            json!({"decision_date": "1961-02-20", "court": "scotus"}),
            &[],
        ),
        node(
            "/us/scotus/1978/monell",
            "judgment",
            "us/federal",
            json!({"decision_date": "1978-06-06", "court": "scotus"}),
            &[],
        ),
        node(
            "/us/scotus/1978/monell/h1",
            "holding",
            "us/federal",
            json!({}),
            &[],
        ),
        node(
            "/us/scotus/1961/monroe-dup",
            "judgment",
            "us/federal",
            json!({"decision_date": "1961-02-20"}),
            &[],
        ),
        node("/us/usc", "instrument", "us", json!({}), &[]),
    ];

    let statute_parts: Vec<String> = (0..1400)
        .map(|i| {
            format!(
                "§ {i}. Every person who, under color of any statute of any State, subjects any \
                 citizen to the deprivation of rights shall be liable — see 42 U.S.C. § 1983({i})."
            )
        })
        .collect();
    let (statute_text, statute_spans) = paragraphs(&statute_parts);
    assert!(statute_text.len() > 2 * 65_536);
    let fr_parts = vec![
        "Article 1983. Toute personne qui, sous couvert d'une loi, prive autrui de ses droits \
         est responsable."
            .to_owned(),
        "Les tribunaux fédéraux connaissent des actions intentées en vertu du présent article."
            .to_owned(),
    ];
    let (fr_text, fr_spans) = paragraphs(&fr_parts);
    let ar_parts = vec![
        "المادة 5 تحمي الدولة حقوق الإنسان وفق الشريعة الإسلامية".to_owned(),
        "المادة 6 المجتمع السعودي يقوم على اعتصام أفراده بحبل الله".to_owned(),
    ];
    let (ar_text, ar_spans) = paragraphs(&ar_parts);
    let monell_parts = vec![
        "Monell v. Department of Social Services held that local governments are persons \
         subject to suit under 42 U.S.C. § 1983."
            .to_owned(),
        "To the extent Monroe v. Pape holds otherwise, it is overruled.".to_owned(),
        "The Court relied on the legislative history of the Civil Rights Act of 1871.".to_owned(),
    ];
    let (monell_text, monell_spans) = paragraphs(&monell_parts);
    let monroe_parts = vec![
        "Monroe v. Pape held that municipalities are not persons within the meaning of the \
         statute."
            .to_owned(),
    ];
    let (monroe_text, monroe_spans) = paragraphs(&monroe_parts);
    let amend_parts = vec!["Section 1983a amends section 1983 by adding attorney fees.".to_owned()];
    let (amend_text, amend_spans) = paragraphs(&amend_parts);
    let holding_text = "Local governing bodies can be sued directly under § 1983.".to_owned();

    let version =
        |r: &str, node: &str, variant: &str, title: &str, text: &str, state: serde_json::Value| {
            serde_json::from_value::<InputVersion>(json!({
                "ref": r, "node": node, "variant": variant, "title": title, "text": text,
                "attrs": {"lang": variant}, "source": source(&format!("https://example.org{node}")),
                "state": state
            }))
            .unwrap()
        };
    b.versions = vec![
        version(
            "usc1983_en",
            "/us/usc/42/1983",
            "en",
            "42 U.S.C. § 1983 Civil action for deprivation of rights",
            &statute_text,
            json!({"valid_from": "1996-10-19", "lifecycle": "verified", "tier": "reviewed",
                   "acl": {"allow": ["public"]}}),
        ),
        version(
            "usc1983_fr",
            "urn:usc:42:1983",
            "fr",
            "Article 1983 Action civile",
            &fr_text,
            json!({"valid_from": "1996-10-19", "tier": "machine", "flags": ["translation"],
                   "acl": {"allow": ["team:a", "team:b"], "deny": ["wall:x"]}}),
        ),
        version(
            "sa5_ar",
            "/sa/law/basic/5",
            "ar",
            "النظام الأساسي للحكم المادة 5",
            &ar_text,
            json!({"valid_from": "1992-03-01", "lifecycle": "verified", "tier": "counsel",
                   "acl": {"allow": ["public"]}}),
        ),
        version(
            "monell",
            "/us/scotus/1978/monell",
            "en",
            "Monell v. Department of Social Services, 436 U.S. 658",
            &monell_text,
            json!({"valid_from": "1978-06-06", "lifecycle": "verified", "tier": "reviewed",
                   "acl": {"allow": ["public"]}}),
        ),
        version(
            "monroe",
            "/us/scotus/1961/monroe",
            "en",
            "Monroe v. Pape, 365 U.S. 167",
            &monroe_text,
            json!({"valid_from": "1961-02-20", "tier": "machine",
                   "acl": {"allow": ["team:b", "team:a"], "deny": ["wall:x"]}}),
        ),
        version(
            "usc1983a",
            "/us/usc/42/1983a",
            "en",
            "42 U.S.C. § 1983a",
            &amend_text,
            json!({"valid_from": "2001-01-01", "valid_to": "2030-01-01", "tier": "machine",
                   "flags": ["transitional"], "acl": {"allow": ["team:a"]}}),
        ),
        version(
            "holding",
            "/us/scotus/1978/monell/h1",
            "en",
            "Holding 1",
            &holding_text,
            json!({"valid_from": "1978-06-06", "tier": "machine"}),
        ),
    ];

    let mut passages = Vec::new();
    let mut seed = 0u64;
    let mut add_passages = |r: &str, spans: &[(u32, u32)], with_vectors: bool| {
        for (seq, (start, len)) in spans.iter().enumerate() {
            seed += 1;
            let mut vectors = serde_json::Map::new();
            if with_vectors && seq % 4 != 3 {
                vectors.insert("default".into(), json!(unit_vector(seed, 1024)));
            }
            passages.push(
                serde_json::from_value::<InputPassage>(json!({
                    "version": {"ref": r}, "seq": seq, "byte_start": start, "byte_len": len,
                    "vectors": vectors
                }))
                .unwrap(),
            );
        }
    };
    let coarse: Vec<(u32, u32)> = statute_spans
        .chunks(50)
        .map(|c| {
            let (s, _) = c[0];
            let (ls, ll) = c[c.len() - 1];
            (s, ls + ll - s)
        })
        .collect();
    add_passages("usc1983_en", &coarse, true);
    add_passages("usc1983_fr", &fr_spans, true);
    add_passages("sa5_ar", &ar_spans, true);
    add_passages("monell", &monell_spans, true);
    add_passages("monroe", &monroe_spans, false);
    add_passages("usc1983a", &amend_spans, true);
    passages.swap(0, 3);
    b.passages = passages;

    let monroe_at = monell_text.find("Monroe v. Pape").unwrap() as u32;
    let civil_at = monell_text.find("Civil Rights Act").unwrap() as u32;
    b.mentions = vec![
        serde_json::from_value(json!({
            "ref": "m_monroe", "version": {"ref": "monell"}, "byte_start": monroe_at,
            "byte_len": "Monroe v. Pape".len(), "surface": "Monroe v. Pape",
            "expected_kind": "judgment", "source": source("https://example.org/monell"),
            "resolution": {"node": "/us/scotus/1961/monroe", "confidence": 9500,
                           "lifecycle": "verified"}
        }))
        .unwrap(),
        serde_json::from_value(json!({
            "ref": "m_civil", "version": {"ref": "monell"}, "byte_start": civil_at,
            "byte_len": "Civil Rights Act".len(), "surface": "Civil Rights Act",
            "source": source("https://example.org/monell")
        }))
        .unwrap(),
    ];

    let edge = |v: serde_json::Value| serde_json::from_value::<InputEdge>(v).unwrap();
    let overruled_at = monell_text.find("it is overruled").unwrap() as u32;
    b.edges = vec![
        edge(json!({
            "ref": "e_overrules", "kind": "overrules", "src": "/us/scotus/1978/monell",
            "dst_mention": {"ref": "m_monroe"}, "severity": 200,
            "evidence": {"version": {"ref": "monell"}, "byte_start": overruled_at,
                         "byte_len": "it is overruled".len()},
            "source": source("https://example.org/monell"),
            "state": {"valid_from": "1978-06-06", "tier": "machine"}
        })),
        edge(json!({
            "ref": "e_cites", "kind": "cites", "src": "/us/scotus/1978/monell",
            "dst_mention": {"ref": "m_civil"},
            "source": source("https://example.org/monell"),
            "state": {"valid_from": "1978-06-06", "tier": "machine"}
        })),
        edge(json!({
            "ref": "e_amends", "kind": "amends", "src": "/us/usc/42/1983a",
            "dst": "usc42-1983", "severity": 10,
            "evidence": {"version": {"ref": "usc1983a"}, "byte_start": 0, "byte_len": 13},
            "target_span": {"version": {"ref": "usc1983_en"}, "byte_start": statute_spans[0].0,
                            "byte_len": statute_spans[0].1},
            "attrs": {"note": "fees"},
            "source": source("https://example.org/1983a"),
            "state": {"valid_from": "2001-01-01", "lifecycle": "verified", "tier": "reviewed",
                      "acl": {"allow": ["public"]}}
        })),
        edge(json!({
            "ref": "e_interprets", "kind": "interprets", "src": "/us/scotus/1978/monell/h1",
            "dst": "/us/usc/42/1983",
            "evidence": {"version": {"ref": "holding"}, "byte_start": 0, "byte_len": 5},
            "source": source("https://example.org/monell"),
            "state": {"valid_from": "1978-06-06", "tier": "machine"}
        })),
        edge(json!({
            "ref": "e_part_of", "kind": "part_of", "src": "/us/usc/42/1983", "dst": "/us/usc",
            "source": source("https://example.org/usc"),
            "state": {"tier": "machine"}
        })),
        edge(json!({
            "ref": "e_decided_in", "kind": "decided_in", "src": "/us/scotus/1978/monell/h1",
            "dst": "/us/scotus/1978/monell",
            "evidence": {"version": {"ref": "holding"}, "byte_start": 0, "byte_len": 5},
            "source": source("https://example.org/monell"),
            "state": {"valid_from": "1978-06-06", "tier": "machine"}
        })),
    ];
    b.reviews = vec![
        serde_json::from_value(json!({
            "target": {"type": "version", "ref": "usc1983_en"}, "verdict": "approve",
            "tier": "reviewed", "note": "checked against the official code"
        }))
        .unwrap(),
        serde_json::from_value(json!({
            "target": {"type": "edge", "ref": "e_amends"}, "verdict": "approve",
            "tier": "reviewed"
        }))
        .unwrap(),
        serde_json::from_value(json!({
            "target": {"type": "mention", "ref": "m_civil"}, "verdict": "reject"
        }))
        .unwrap(),
    ];
    b
}

/// A second batch on top of `batch1`'s commit: state changes, a resolution,
/// a redirect, a review by ID, an erasure, and new content naming an
/// existing node by alias.
pub fn batch2(assigned: &AssignedIds) -> StagedBatch {
    let mut b = StagedBatch::new(BatchMetadata::new(
        BatchId::parse(BATCH2).unwrap(),
        "test-extractor",
    ));
    let v = |r: &str| assigned.versions[r].get();
    let e = |r: &str| assigned.edges[r].get();
    let m = |r: &str| assigned.mentions[r].get();
    b.nodes = vec![serde_json::from_value(json!({
        "uri": "/us/scotus/2018/janus", "kind": "judgment", "scope": "us/federal",
        "attrs": {"decision_date": "2018-06-27"}
    }))
    .unwrap()];
    let text = "Janus v. AFSCME considered § 1983 liability.";
    b.versions = vec![serde_json::from_value(json!({
        "ref": "janus", "node": "/us/scotus/2018/janus", "variant": "en", "text": text,
        "evidence": [{"version": {"id": v("monell")}, "byte_start": 0, "byte_len": 6}],
        "source": source("https://example.org/janus"),
        "state": {"valid_from": "2018-06-27", "tier": "machine"}
    }))
    .unwrap()];
    b.passages = vec![serde_json::from_value(json!({
        "version": {"ref": "janus"}, "seq": 0, "byte_start": 0, "byte_len": text.len(),
        "vectors": {"default": unit_vector(999, 1024)}
    }))
    .unwrap()];
    b.edges = vec![serde_json::from_value(json!({
        "ref": "e_janus_cites", "kind": "cites", "src": "/us/scotus/2018/janus",
        "dst": "usc42-1983", "source": source("https://example.org/janus"),
        "state": {"valid_from": "2018-06-27", "tier": "machine"}
    }))
    .unwrap()];
    b.state_changes = vec![
        serde_json::from_value(json!({
            "target": {"type": "version", "id": v("monroe")},
            "set": {"valid_to": "1978-06-06", "flags_set": ["transitional"]},
            "expect_tx": 2
        }))
        .unwrap(),
        serde_json::from_value(json!({
            "target": {"type": "edge", "id": e("e_overrules")},
            "set": {"lifecycle": "verified", "tier": "reviewed"}
        }))
        .unwrap(),
        serde_json::from_value(json!({
            "target": {"type": "version", "id": v("monroe")},
            "set": {"acl": {"allow": ["public"]}, "flags_clear": ["transitional"]}
        }))
        .unwrap(),
        serde_json::from_value(json!({
            "target": {"type": "version", "id": v("usc1983a")},
            "set": {"valid_to": null}
        }))
        .unwrap(),
    ];
    b.resolutions = vec![serde_json::from_value(json!({
        "mention": m("m_civil"), "node": "/us/usc/42/1983", "confidence": 6000
    }))
    .unwrap()];
    b.redirects = vec![serde_json::from_value(json!({
        "node": "/us/scotus/1961/monroe-dup", "to": "/us/scotus/1961/monroe"
    }))
    .unwrap()];
    b.reviews = vec![serde_json::from_value(json!({
        "target": {"type": "edge", "id": e("e_overrules")}, "verdict": "approve",
        "tier": "reviewed"
    }))
    .unwrap()];
    b.erasures = vec![serde_json::from_value(json!({
        "target": {"type": "version", "id": v("holding")}, "reason": "court order",
        "immediate": true
    }))
    .unwrap()];
    b
}
