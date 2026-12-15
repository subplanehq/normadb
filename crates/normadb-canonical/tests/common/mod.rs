//! Shared fixtures for the integration tests.
#![allow(
    dead_code,
    unreachable_pub,
    missing_docs,
    reason = "shared by several test binaries; each uses a different subset, so `expect` would be unfulfilled in some"
)]
#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_lossless,
    reason = "shared test fixtures, not a public API; not every binary trips each lint"
)]
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::collections::BTreeMap;
use std::fmt::Debug;

use bytes::Bytes;
use normadb_canonical::*;
use normadb_types::{
    AclSetId, Assertion, Day, DbId, EdgeId, Flags, Lifecycle, MentionId, NodeId, ReviewId,
    SegmentId, Sha256, Source, Span, TimestampUs, Tx, VersionId, DAY_MAX, DAY_MIN,
};

pub fn meta(table: TableKind) -> FileWriteMeta {
    FileWriteMeta::segment(
        table,
        SegmentId::new(0xa1).unwrap(),
        DbId::parse("6f1c2a44-6b0e-4f7e-9b1a-2f3d4c5b6a79").unwrap(),
    )
}

pub fn write<R: CanonicalRow>(fmt: &ParquetFormat, rows: &[R]) -> Bytes {
    let batch = rows_to_batch(rows).unwrap();
    fmt.write_table(&meta(R::table()), R::schema(), &[batch])
        .unwrap()
}

/// Writes, reads back by scan and by take (reversed with a duplicate), and
/// compares with the input.
pub fn round_trip<R: CanonicalRow + PartialEq + Debug + Clone>(rows: &[R]) {
    let fmt = ParquetFormat::new();
    let file = write(&fmt, rows);
    assert_eq!(fmt.read_row_count(&file).unwrap(), rows.len() as u64);
    let schema = fmt.read_schema(&file).unwrap();
    assert_eq!(schema.fields(), R::schema().fields(), "{}", R::table());

    let scanned = fmt.scan(&file, None, None).unwrap();
    assert_eq!(
        batches_to_rows::<R>(&scanned).unwrap(),
        rows,
        "{}",
        R::table()
    );

    let mut idx: Vec<u64> = (0..rows.len() as u64).rev().collect();
    if let Some(first) = idx.first().copied() {
        idx.push(first);
    }
    let taken = fmt.take(&file, &idx, None).unwrap();
    let mut expected: Vec<R> = rows.iter().rev().cloned().collect();
    if let Some(first) = expected.first().cloned() {
        expected.push(first);
    }
    assert_eq!(
        batches_to_rows::<R>(&taken).unwrap(),
        expected,
        "{}",
        R::table()
    );
}

pub fn nid(v: u32) -> NodeId {
    NodeId::new(v).unwrap()
}
pub fn vid(v: u64) -> VersionId {
    VersionId::new(v).unwrap()
}
pub fn tx(v: u64) -> Tx {
    Tx::new(v).unwrap()
}

pub fn full_source() -> Source {
    Source {
        uri: "https://example.org/gazette/2024/17".into(),
        locator: Some("p. 4 ¶ 2".into()),
        retrieved_at: Some(TimestampUs(1_717_171_717_000_001)),
        sha256: Some(Sha256::digest(b"artefact")),
        producer: "extractor-ar".into(),
        producer_version: Some("2.3.1".into()),
    }
}

pub fn min_source() -> Source {
    Source {
        uri: "s3://bucket/key".into(),
        locator: None,
        retrieved_at: None,
        sha256: None,
        producer: "human:alice".into(),
        producer_version: None,
    }
}

pub fn attrs(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

pub fn nodes() -> Vec<NodeRow> {
    (1..=5)
        .map(|i| NodeRow {
            node_id: nid(i),
            uri: format!("norma://tn/law/{i}"),
            kind: if i % 2 == 0 { "law" } else { "decree" }.into(),
            scope: "tn".into(),
            attrs: if i == 3 {
                attrs(&[])
            } else {
                attrs(&[("zeta", "ز"), ("alpha", "1"), ("中文", "😀")])
            },
            created_tx: tx(u64::from(i)),
        })
        .collect()
}

pub fn uri_aliases() -> Vec<UriAliasRow> {
    vec![
        UriAliasRow {
            uri: "eli:tn:2024:1".into(),
            node_id: nid(1),
            created_tx: tx(1),
        },
        UriAliasRow {
            uri: "قانون/١".into(),
            node_id: nid(u32::MAX),
            created_tx: tx(u64::MAX),
        },
    ]
}

pub fn node_state() -> Vec<NodeStateRow> {
    vec![
        NodeStateRow {
            node_id: nid(1),
            tx: tx(1),
            redirect_to: None,
            batch_id: "b1".into(),
        },
        NodeStateRow {
            node_id: nid(1),
            tx: tx(9),
            redirect_to: Some(nid(2)),
            batch_id: "b9".into(),
        },
    ]
}

pub fn versions() -> Vec<VersionRow> {
    vec![
        VersionRow {
            version_id: vid(10),
            node_id: nid(1),
            variant: "ar".into(),
            title: Some("القانون عدد 1".into()),
            text_len: 1234,
            text_sha256: Sha256::digest(b"text"),
            attrs: attrs(&[("b", "2"), ("a", "1")]),
            evidence: vec![Span::new(vid(3), 0, 10), Span::new(vid(4), 7, 0)],
            source: full_source(),
            void: false,
            created_tx: tx(5),
            created_by: None,
        },
        VersionRow {
            version_id: vid(u64::MAX),
            node_id: nid(2),
            variant: "fr".into(),
            title: None,
            text_len: 0,
            text_sha256: Sha256::digest(b""),
            attrs: attrs(&[]),
            evidence: vec![],
            source: min_source(),
            void: false,
            created_tx: tx(6),
            created_by: None,
        },
        VersionRow {
            version_id: vid(12),
            node_id: nid(1),
            variant: "ar".into(),
            title: None,
            text_len: 0,
            text_sha256: EMPTY_TEXT_SHA256,
            attrs: attrs(&[]),
            evidence: vec![],
            source: min_source(),
            void: true,
            created_tx: tx(7),
            created_by: None,
        },
    ]
}

pub fn text_blocks() -> Vec<TextBlockRow> {
    let text: String = "نص قانوني 法律文本 📜 "
        .chars()
        .cycle()
        .take(70_000)
        .collect();
    let mut rows = chunk_text(vid(10), &text);
    rows.extend(chunk_text(vid(11), "short"));
    rows
}

fn state_common(i: usize) -> (Lifecycle, normadb_types::Day, normadb_types::Day) {
    let lc = Lifecycle::ALL[i % Lifecycle::ALL.len()];
    match i % 3 {
        0 => (lc, DAY_MIN, DAY_MAX),
        1 => (lc, normadb_types::Day(19_000), DAY_MAX),
        _ => (lc, DAY_MIN, normadb_types::Day(-5)),
    }
}

pub fn version_state() -> Vec<VersionStateRow> {
    (0..6)
        .map(|i| {
            let (lifecycle, valid_from, valid_to) = state_common(i);
            VersionStateRow {
                version_id: vid(10 + i as u64 / 2),
                tx: tx(1 + i as u64),
                valid_from,
                valid_to,
                asserted_at: if i % 2 == 0 {
                    Assertion::known(Day(18_000 + i as i32))
                } else {
                    Assertion::UNKNOWN
                },
                lifecycle,
                tier: if i % 2 == 0 { "official" } else { "draft" }.into(),
                flags: Flags(if i == 5 { u32::MAX } else { 1 << 8 | 1 }),
                acl_set_id: AclSetId::new(1 + i as u32).unwrap(),
                correction: (i % 3 == 1).then(|| format!("corrected date, row {i} — تصحيح")),
                batch_id: format!("batch-{i}"),
                state_note: (i % 4 == 2).then(|| format!("retracted per review {i} — ملاحظة")),
            }
        })
        .collect()
}

pub fn edge_state() -> Vec<EdgeStateRow> {
    version_state()
        .into_iter()
        .map(|s| EdgeStateRow {
            edge_id: EdgeId::new(s.version_id.get() + 100).unwrap(),
            tx: s.tx,
            valid_from: s.valid_from,
            valid_to: s.valid_to,
            asserted_at: s.asserted_at,
            end_asserted_at: if s.valid_to == DAY_MAX {
                Assertion::UNKNOWN
            } else {
                Assertion::known(Day(18_100 + s.tx.get() as i32))
            },
            lifecycle: s.lifecycle,
            tier: s.tier,
            flags: s.flags,
            acl_set_id: s.acl_set_id,
            correction: s.correction,
            batch_id: s.batch_id,
            state_note: s.state_note,
        })
        .collect()
}

pub fn passages() -> Vec<PassageRow> {
    vec![
        PassageRow {
            version_id: vid(10),
            seq: 0,
            byte_start: 0,
            byte_len: 100,
        },
        PassageRow {
            version_id: vid(10),
            seq: 1,
            byte_start: 50,
            byte_len: u32::MAX,
        },
    ]
}

pub fn vectors(dim: usize, n: usize) -> Vec<VectorRow> {
    (0..n)
        .map(|i| VectorRow {
            version_id: vid(10 + i as u64),
            seq: i as u32,
            vector: (0..dim)
                .map(|d| match (i + d) % 7 {
                    0 => -0.0,
                    1 => f32::MIN_POSITIVE,
                    2 => f32::MAX,
                    _ => (i * dim + d) as f32 * 0.001 - 0.5,
                })
                .collect(),
        })
        .collect()
}

pub fn edges() -> Vec<EdgeRow> {
    vec![
        EdgeRow {
            edge_id: EdgeId::new(1).unwrap(),
            kind: "amends".into(),
            src_node: nid(1),
            dst_node: Some(nid(2)),
            dst_mention: None,
            severity: 255,
            evidence: Some(Span::new(vid(10), 3, 9)),
            target_span: Some(Span::new(vid(11), 0, 4)),
            attrs: attrs(&[("article", "5")]),
            source: full_source(),
            created_tx: tx(3),
            created_by: None,
        },
        EdgeRow {
            edge_id: EdgeId::new(2).unwrap(),
            kind: "cites".into(),
            src_node: nid(2),
            dst_node: None,
            dst_mention: Some(MentionId::new(77).unwrap()),
            severity: 0,
            evidence: None,
            target_span: None,
            attrs: attrs(&[]),
            source: min_source(),
            created_tx: tx(4),
            created_by: None,
        },
    ]
}

pub fn mentions() -> Vec<MentionRow> {
    vec![
        MentionRow {
            mention_id: MentionId::new(77).unwrap(),
            span: Span::new(vid(10), 12, 30),
            surface: "الفصل 5 من القانون".into(),
            expected_kind: Some("law".into()),
            source: full_source(),
            created_tx: tx(3),
            created_by: None,
        },
        MentionRow {
            mention_id: MentionId::new(78).unwrap(),
            span: Span::new(vid(11), 0, 0),
            surface: "".into(),
            expected_kind: None,
            source: min_source(),
            created_tx: tx(4),
            created_by: None,
        },
    ]
}

pub fn mention_state() -> Vec<MentionStateRow> {
    vec![
        MentionStateRow {
            mention_id: MentionId::new(77).unwrap(),
            tx: tx(3),
            node_id: None,
            lifecycle: Lifecycle::ALL[0],
            confidence: 0,
            batch_id: "b3".into(),
        },
        MentionStateRow {
            mention_id: MentionId::new(77).unwrap(),
            tx: tx(4),
            node_id: Some(nid(2)),
            lifecycle: Lifecycle::ALL[Lifecycle::ALL.len() - 1],
            confidence: u16::MAX,
            batch_id: "b4".into(),
        },
    ]
}

pub fn reviews() -> Vec<ReviewRow> {
    vec![
        ReviewRow {
            review_id: ReviewId::new(1).unwrap(),
            target_type: "version".into(),
            target_id: 10,
            principal: "alice".into(),
            principal_class: "editor".into(),
            verdict: "approve".into(),
            tier: Some("official".into()),
            note: Some("checked against JORT".into()),
            tx: tx(7),
        },
        ReviewRow {
            review_id: ReviewId::new(2).unwrap(),
            target_type: "edge".into(),
            target_id: 1,
            principal: "bob".into(),
            principal_class: "reviewer".into(),
            verdict: "reject".into(),
            tier: None,
            note: None,
            tx: tx(8),
        },
    ]
}

pub fn acl_sets() -> Vec<AclSetRow> {
    vec![
        AclSetRow {
            acl_set_id: AclSetId::new(1).unwrap(),
            allow: vec!["public".into()],
            deny: vec![],
            created_tx: tx(1),
        },
        AclSetRow {
            acl_set_id: AclSetId::new(2).unwrap(),
            allow: vec!["a".into(), "b".into(), "مستخدم".into()],
            deny: vec!["blocked".into(), "x".into()],
            created_tx: tx(2),
        },
    ]
}

pub fn erasures() -> Vec<ErasureRow> {
    vec![ErasureRow {
        target_type: "mention".into(),
        target_id: 78,
        tx: tx(9),
        reason: "GDPR art. 17".into(),
        principal: "dpo".into(),
    }]
}

pub fn withdrawals() -> Vec<WithdrawalRow> {
    vec![
        WithdrawalRow {
            batch_id: "b3".into(),
            tx: tx(10),
            principal: "ops".into(),
            reason: "bad import".into(),
            purge: true,
        },
        WithdrawalRow {
            batch_id: "b4".into(),
            tx: tx(11),
            principal: "ops".into(),
            reason: "".into(),
            purge: false,
        },
    ]
}

pub fn changes() -> Vec<ChangeRow> {
    vec![
        ChangeRow {
            tx: tx(12),
            seq: 0,
            op: "add".into(),
            entity: "node".into(),
            id: 1,
            uri: Some("norma://tn/law/1".into()),
            batch_id: "b12".into(),
            cause: "request".into(),
        },
        ChangeRow {
            tx: tx(12),
            seq: 1,
            op: "state".into(),
            entity: "version".into(),
            id: 10,
            uri: None,
            batch_id: "b12".into(),
            cause: "trigger:reverify".into(),
        },
    ]
}

/// Deterministic, poorly compressible text mixing ASCII, Arabic, CJK and
/// emoji, of roughly `bytes` bytes.
pub fn pseudo_random_text(bytes: usize, seed: u64) -> String {
    const ALPHABET: &[char] = &[
        'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm', 'n', 'o', 'p', 'q', 'r',
        's', 't', 'u', 'v', 'w', 'x', 'y', 'z', ' ', '.', '0', '1', '2', '3', 'ا', 'ب', 'ت', 'ث',
        'ج', 'ح', 'خ', 'د', '中', '文', '法', '律', '条', '款', '😀', '📜', '🎉', '🇹',
    ];
    let mut state = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
    let mut s = String::with_capacity(bytes + 4);
    while s.len() < bytes {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        s.push(ALPHABET[((state >> 33) % ALPHABET.len() as u64) as usize]);
    }
    s
}
