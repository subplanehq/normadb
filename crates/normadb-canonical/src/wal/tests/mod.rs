use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int8DictionaryArray, RecordBatch, StringArray};
use arrow::compute::concat_batches;
use bytes::Bytes;
use normadb_types::{
    AclSetId, Assertion, Day, DbId, EdgeId, Flags, Lifecycle, MentionId, NodeId, ReviewId,
    SegmentId, Sha256, Source, Span, TimestampUs, Tx, VersionId,
};

use crate::error::CanonicalError;
use crate::format::FileWriteMeta;
use crate::parquet_backend::ParquetFormat;
use crate::rows::{
    AclSetRow, Attrs, EdgeRow, EdgeStateRow, ErasureRow, MentionRow, MentionStateRow, NodeRow,
    NodeStateRow, PassageRow, ReviewRow, TextBlockRow, UriAliasRow, VectorRow, VersionRow,
    VersionStateRow, WithdrawalRow,
};
use crate::schema::wal_schema;
use crate::segment::SegmentData;
use crate::table::TableKind;
use crate::wal::{decode_wal_parquet, encode_wal_parquet};

mod pinned;
mod roundtrip;
mod validation;

fn db() -> DbId {
    DbId::parse("6f1c2a44-6b0e-4f7e-9b1a-2f3d4c5b6a79").unwrap()
}

fn wal_id() -> SegmentId {
    SegmentId::new(0xa1).unwrap()
}

fn tx(n: u64) -> Tx {
    Tx::new(n).unwrap()
}

fn nid(n: u32) -> NodeId {
    NodeId::new(n).unwrap()
}

fn vid(n: u64) -> VersionId {
    VersionId::new(n).unwrap()
}

fn span(v: u64, s: u32, l: u32) -> Span {
    Span {
        version_id: vid(v),
        byte_start: s,
        byte_len: l,
    }
}

fn source(full: bool) -> Source {
    Source {
        uri: "https://example.org/a?q=\"x\"".into(),
        locator: full.then(|| "p. 3 \u{2014} ¶2".into()),
        retrieved_at: full.then_some(TimestampUs(-1_700_000_000_123_456)),
        sha256: full.then(|| Sha256::digest(b"artefact")),
        producer: "extractor\t\u{1}".into(),
        producer_version: full.then(|| "3.1".into()),
    }
}

fn attrs(pairs: &[(&str, &str)]) -> Attrs {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn sample() -> SegmentData {
    let mut vectors = BTreeMap::new();
    vectors.insert(
        "default".to_owned(),
        vec![
            VectorRow {
                version_id: vid(10),
                seq: 0,
                vector: vec![1.0, -0.0, f32::MIN_POSITIVE, f32::MAX],
            },
            VectorRow {
                version_id: vid(10),
                seq: 1,
                vector: vec![0.1, 1e-45, -3.5, f32::MIN],
            },
        ],
    );
    vectors.insert(
        "e5-small".to_owned(),
        vec![VectorRow {
            version_id: vid(11),
            seq: 0,
            vector: vec![0.25, 0.5],
        }],
    );
    SegmentData {
        nodes: vec![
            NodeRow {
                node_id: nid(1),
                uri: "law/ny/§ 1".into(),
                kind: "statute".into(),
                scope: "law".into(),
                attrs: attrs(&[("b", "2"), ("a", "1"), ("\u{e9}", "\u{1F600}")]),
                created_tx: tx(7),
            },
            NodeRow {
                node_id: NodeId::MAX,
                uri: "x".into(),
                kind: "k".into(),
                scope: "s".into(),
                attrs: Attrs::new(),
                created_tx: tx(7),
            },
        ],
        uri_aliases: vec![UriAliasRow {
            uri: "alias/1".into(),
            node_id: nid(1),
            created_tx: tx(7),
        }],
        node_state: vec![
            NodeStateRow {
                node_id: nid(1),
                tx: tx(7),
                redirect_to: None,
                batch_id: "01JREQ1".into(),
            },
            NodeStateRow {
                node_id: nid(2),
                tx: tx(7),
                redirect_to: Some(nid(1)),
                batch_id: "01JREQ1".into(),
            },
        ],
        versions: vec![
            VersionRow {
                version_id: vid(10),
                node_id: nid(1),
                variant: "en".into(),
                title: Some("Title \"quoted\"\n".into()),
                text_len: 11,
                text_sha256: Sha256::digest(b"hello world"),
                attrs: attrs(&[("k", "v")]),
                evidence: vec![span(9, 0, 3), span(9, 5, 2)],
                source: source(true),
                void: false,
                created_tx: tx(7),
                created_by: None,
            },
            VersionRow {
                version_id: VersionId::MAX,
                node_id: nid(2),
                variant: String::new(),
                title: None,
                text_len: 0,
                text_sha256: crate::rows::EMPTY_TEXT_SHA256,
                attrs: Attrs::new(),
                evidence: Vec::new(),
                source: source(false),
                void: true,
                created_tx: tx(7),
                created_by: None,
            },
        ],
        text_blocks: vec![
            TextBlockRow {
                version_id: vid(10),
                block_no: 0,
                byte_offset: 0,
                text: "hello world".into(),
            },
            TextBlockRow {
                version_id: vid(11),
                block_no: 0,
                byte_offset: 0,
                text: "\u{0}\u{1F}\"\\ é 漢字 \u{1F600}\r\n\u{FEFF}".into(),
            },
            TextBlockRow {
                version_id: vid(12),
                block_no: 1,
                byte_offset: 65_536,
                text: String::new(),
            },
        ],
        version_state: vec![
            VersionStateRow {
                version_id: vid(10),
                tx: tx(7),
                valid_from: normadb_types::time::DAY_MIN,
                valid_to: normadb_types::time::DAY_MAX,
                asserted_at: Assertion::UNKNOWN,
                lifecycle: Lifecycle::Proposed,
                tier: "draft".into(),
                flags: Flags(0),
                acl_set_id: AclSetId::new(1).unwrap(),
                correction: None,
                batch_id: "01JREQ1".into(),
                state_note: None,
            },
            VersionStateRow {
                version_id: vid(11),
                tx: tx(7),
                valid_from: Day(-5),
                valid_to: Day(20_000),
                asserted_at: Assertion::known(Day(19_000)),
                lifecycle: Lifecycle::Verified,
                tier: "gold".into(),
                flags: Flags(0xFFFF_FF01),
                acl_set_id: AclSetId::MAX,
                correction: Some("typo fix".into()),
                batch_id: "01JREQ2".into(),
                state_note: None,
            },
        ],
        passages: vec![PassageRow {
            version_id: vid(10),
            seq: 0,
            byte_start: 0,
            byte_len: 11,
        }],
        vectors,
        edges: vec![
            EdgeRow {
                edge_id: EdgeId::new(100).unwrap(),
                kind: "cites".into(),
                src_node: nid(1),
                dst_node: Some(nid(2)),
                dst_mention: None,
                severity: 255,
                evidence: Some(span(10, 0, 5)),
                target_span: None,
                attrs: attrs(&[("w", "1")]),
                source: source(true),
                created_tx: tx(7),
                created_by: None,
            },
            EdgeRow {
                edge_id: EdgeId::MAX,
                kind: "mentions".into(),
                src_node: nid(2),
                dst_node: None,
                dst_mention: Some(MentionId::new(u64::MAX).unwrap()),
                severity: 0,
                evidence: None,
                target_span: Some(span(11, 1, 1)),
                attrs: Attrs::new(),
                source: source(false),
                created_tx: tx(7),
                created_by: None,
            },
        ],
        edge_state: vec![EdgeStateRow {
            edge_id: EdgeId::new(100).unwrap(),
            tx: tx(7),
            valid_from: Day(0),
            valid_to: Day(10),
            asserted_at: Assertion::known(Day(1)),
            end_asserted_at: Assertion::known(Day(9)),
            lifecycle: Lifecycle::Retracted,
            tier: "t".into(),
            flags: Flags(1),
            acl_set_id: AclSetId::new(2).unwrap(),
            correction: None,
            batch_id: "01JREQ1".into(),
            state_note: None,
        }],
        mentions: vec![MentionRow {
            mention_id: MentionId::new(5).unwrap(),
            span: span(10, 6, 5),
            surface: "world".into(),
            expected_kind: Some("place".into()),
            source: source(false),
            created_tx: tx(7),
            created_by: None,
        }],
        mention_state: vec![
            MentionStateRow {
                mention_id: MentionId::new(5).unwrap(),
                tx: tx(7),
                node_id: Some(nid(2)),
                lifecycle: Lifecycle::Verified,
                confidence: u16::MAX,
                batch_id: "01JREQ1".into(),
            },
            MentionStateRow {
                mention_id: MentionId::new(6).unwrap(),
                tx: tx(7),
                node_id: None,
                lifecycle: Lifecycle::Rejected,
                confidence: 0,
                batch_id: String::new(),
            },
        ],
        reviews: vec![ReviewRow {
            review_id: ReviewId::new(3).unwrap(),
            target_type: "version".into(),
            target_id: 10,
            principal: "alice".into(),
            principal_class: "human".into(),
            verdict: "approve".into(),
            tier: Some("gold".into()),
            note: None,
            tx: tx(7),
        }],
        acl_sets: vec![AclSetRow {
            acl_set_id: AclSetId::new(2).unwrap(),
            allow: vec!["org:acme".into(), "public".into()],
            deny: vec!["wall:x".into()],
            created_tx: tx(7),
        }],
        erasures: vec![ErasureRow {
            target_type: "version".into(),
            target_id: u64::MAX,
            tx: tx(7),
            reason: "gdpr".into(),
            principal: "dpo".into(),
        }],
        withdrawals: vec![WithdrawalRow {
            batch_id: "01JOLD".into(),
            tx: tx(7),
            principal: "bob".into(),
            reason: "dup".into(),
            purge: true,
        }],
    }
}

fn bits(v: &[f32]) -> Vec<u32> {
    v.iter().map(|x| x.to_bits()).collect()
}

fn assert_same(a: &SegmentData, b: &SegmentData) {
    assert_eq!(a.nodes, b.nodes);
    assert_eq!(a.uri_aliases, b.uri_aliases);
    assert_eq!(a.node_state, b.node_state);
    assert_eq!(a.versions, b.versions);
    assert_eq!(a.text_blocks, b.text_blocks);
    assert_eq!(a.version_state, b.version_state);
    assert_eq!(a.passages, b.passages);
    assert_eq!(a.edges, b.edges);
    assert_eq!(a.edge_state, b.edge_state);
    assert_eq!(a.mentions, b.mentions);
    assert_eq!(a.mention_state, b.mention_state);
    assert_eq!(a.reviews, b.reviews);
    assert_eq!(a.acl_sets, b.acl_sets);
    assert_eq!(a.erasures, b.erasures);
    assert_eq!(a.withdrawals, b.withdrawals);
    assert_eq!(
        a.vectors.keys().collect::<Vec<_>>(),
        b.vectors.keys().collect::<Vec<_>>()
    );
    for (space, rows) in &a.vectors {
        let other = &b.vectors[space];
        assert_eq!(rows.len(), other.len());
        for (x, y) in rows.iter().zip(other) {
            assert_eq!((x.version_id, x.seq), (y.version_id, y.seq));
            assert_eq!(bits(&x.vector), bits(&y.vector));
        }
    }
}

fn encode(t: &SegmentData) -> Vec<u8> {
    encode_wal_parquet(db(), wal_id(), tx(9), t).unwrap()
}

fn batch_of(bytes: &[u8]) -> RecordBatch {
    let b = Bytes::copy_from_slice(bytes);
    let batches = ParquetFormat::new().scan(&b, None, None).unwrap();
    concat_batches(&wal_schema(), &batches).unwrap()
}

fn rewrite(bytes: &[u8], edit: impl FnOnce(&mut Vec<ArrayRef>)) -> Bytes {
    let batch = batch_of(bytes);
    let mut cols = batch.columns().to_vec();
    edit(&mut cols);
    let batch = RecordBatch::try_new(wal_schema(), cols).unwrap();
    let meta = FileWriteMeta::segment(TableKind::Wal, wal_id(), db());
    ParquetFormat::new()
        .write_table(&meta, wal_schema(), &[batch])
        .unwrap()
}

fn strings(col: &ArrayRef) -> Vec<Option<String>> {
    let a = col.as_any().downcast_ref::<StringArray>().unwrap();
    (0..a.len())
        .map(|i| a.is_valid(i).then(|| a.value(i).to_owned()))
        .collect()
}

fn with_payload(bytes: &[u8], row: usize, f: impl Fn(&str) -> String) -> Bytes {
    rewrite(bytes, |cols| {
        let mut p = strings(&cols[5]);
        p[row] = Some(f(p[row].as_deref().unwrap()));
        cols[5] = Arc::new(StringArray::from(p));
    })
}

fn record_types(bytes: &[u8]) -> Vec<String> {
    let batch = batch_of(bytes);
    let d = batch
        .column(3)
        .as_any()
        .downcast_ref::<Int8DictionaryArray>()
        .unwrap();
    let values = d.values().as_any().downcast_ref::<StringArray>().unwrap();
    d.keys()
        .iter()
        .map(|k| {
            values
                .value(usize::try_from(k.unwrap()).unwrap())
                .to_owned()
        })
        .collect()
}

fn assert_corrupt(bytes: Bytes, needle: &str) {
    match decode_wal_parquet(bytes) {
        Err(CanonicalError::Corrupt(m)) => assert!(m.contains(needle), "{m}"),
        other => panic!("expected corrupt containing {needle:?}, got {other:?}"),
    }
}
