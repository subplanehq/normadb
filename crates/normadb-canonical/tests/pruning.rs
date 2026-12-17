//! `scan` with projection and min/max pruning (spec 02 §7 item 3, §7.1).
#![expect(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    reason = "test fixtures use small literal casts"
)]

mod common;

use common::*;
use normadb_canonical::*;
use normadb_types::{AclSetId, Assertion, Day, Flags, Lifecycle, ReviewId, DAY_MAX, DAY_MIN};

/// Passages sorted by `version_id`, with poorly compressible payload columns
/// so that data pages, not metadata, dominate the file.
fn passages(n: u64) -> Vec<PassageRow> {
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = move || {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 32) as u32
    };
    (0..n)
        .map(|i| PassageRow {
            version_id: vid(1 + i),
            seq: next(),
            byte_start: next(),
            byte_len: next(),
        })
        .collect()
}

#[test]
fn row_groups_outside_the_range_are_skipped() {
    let rows = passages(10_000);
    let fmt = ParquetFormat::new().with_max_row_group_rows(1000).unwrap();
    let file = write(&fmt, &rows);

    let full = CountingReader::new(file.clone());
    let all = fmt.scan(&full, None, None).unwrap();
    assert_eq!(all.iter().map(|b| b.num_rows()).sum::<usize>(), 10_000);
    let full_bytes = full.bytes_read();

    let reader = CountingReader::new(file.clone());
    let pred = ScanPredicate::new()
        .range("version_id", Some(2500u64), Some(2600u64))
        .unwrap();
    let got =
        batches_to_rows::<PassageRow>(&fmt.scan(&reader, None, Some(&pred)).unwrap()).unwrap();
    assert_eq!(got.len(), 1000);
    assert_eq!(got.first().unwrap().version_id.get(), 2001);
    assert_eq!(got.last().unwrap().version_id.get(), 3000);
    let matching = got
        .iter()
        .filter(|r| (2500..=2600).contains(&r.version_id.get()))
        .count();
    assert_eq!(matching, 101);
    assert!(
        reader.bytes_read() * 3 < full_bytes,
        "pruned scan read {} of {full_bytes} bytes",
        reader.bytes_read()
    );

    let pred = ScanPredicate::new()
        .range("version_id", Some(3990u64), Some(4010u64))
        .unwrap();
    let got = batches_to_rows::<PassageRow>(&fmt.scan(&file, None, Some(&pred)).unwrap()).unwrap();
    assert_eq!(got.len(), 2000);

    let reader = CountingReader::new(file);
    let pred = ScanPredicate::new()
        .range("version_id", Some(20_000u64), None::<u64>)
        .unwrap();
    assert!(fmt.scan(&reader, None, Some(&pred)).unwrap().is_empty());
    assert!(reader.bytes_read() < full_bytes / 5);
}

#[test]
fn pages_outside_the_range_are_skipped_within_a_row_group() {
    let rows = passages(60_000);
    let fmt = ParquetFormat::new();
    let file = write(&fmt, &rows);
    let pred = ScanPredicate::new()
        .equals("version_id", 45_000u64)
        .unwrap();
    let got = batches_to_rows::<PassageRow>(&fmt.scan(&file, None, Some(&pred)).unwrap()).unwrap();
    assert!(got.iter().any(|r| r.version_id.get() == 45_000));
    assert!(
        got.len() <= 20_000,
        "{} rows survived page pruning",
        got.len()
    );
    assert!(got.windows(2).all(|w| w[0].version_id < w[1].version_id));
}

#[test]
fn unsigned_ids_above_i32_max_prune_correctly() {
    let rows: Vec<UriAliasRow> = (0..300u32)
        .map(|i| UriAliasRow {
            uri: format!("u{i}"),
            node_id: nid(4_000_000_000 + i),
            created_tx: tx(u64::MAX - 300 + u64::from(i)),
        })
        .collect();
    let fmt = ParquetFormat::new().with_max_row_group_rows(100).unwrap();
    let file = write(&fmt, &rows);
    let pred = ScanPredicate::new()
        .equals("node_id", 4_000_000_150u32)
        .unwrap();
    let got = batches_to_rows::<UriAliasRow>(&fmt.scan(&file, None, Some(&pred)).unwrap()).unwrap();
    assert_eq!(got, rows[100..200]);

    let pred = ScanPredicate::new()
        .range("created_tx", Some(u64::MAX - 50), None::<u64>)
        .unwrap();
    let got = batches_to_rows::<UriAliasRow>(&fmt.scan(&file, None, Some(&pred)).unwrap()).unwrap();
    assert_eq!(got, rows[200..300]);
}

#[test]
fn day_columns_prune_with_sentinels() {
    let rows: Vec<VersionStateRow> = (0..1000u64)
        .map(|i| VersionStateRow {
            version_id: vid(1 + i),
            tx: tx(1 + i),
            valid_from: if i < 100 { DAY_MIN } else { Day(i as i32) },
            valid_to: if i < 900 { DAY_MAX } else { Day(5000) },
            asserted_at: Assertion::UNKNOWN,
            lifecycle: Lifecycle::ALL[0],
            tier: "t".into(),
            flags: Flags(0),
            acl_set_id: AclSetId::new(1).unwrap(),
            correction: None,
            batch_id: "b".into(),
            state_note: None,
        })
        .collect();
    let fmt = ParquetFormat::new().with_max_row_group_rows(100).unwrap();
    let file = write(&fmt, &rows);
    let pred = ScanPredicate::new()
        .range("valid_from", None::<i32>, Some(i32::MIN))
        .unwrap();
    let got =
        batches_to_rows::<VersionStateRow>(&fmt.scan(&file, None, Some(&pred)).unwrap()).unwrap();
    assert_eq!(got, rows[..100]);

    let pred = ScanPredicate::new()
        .range("valid_to", None::<i32>, Some(i32::MAX - 1))
        .unwrap();
    let got =
        batches_to_rows::<VersionStateRow>(&fmt.scan(&file, None, Some(&pred)).unwrap()).unwrap();
    assert_eq!(got, rows[900..]);

    let pred = ScanPredicate::new()
        .range("tx", Some(301u64), Some(400u64))
        .unwrap()
        .range("valid_from", Some(350i32), None::<i32>)
        .unwrap();
    let got =
        batches_to_rows::<VersionStateRow>(&fmt.scan(&file, None, Some(&pred)).unwrap()).unwrap();
    assert_eq!(got, rows[300..400]);
}

#[test]
fn projection_follows_the_requested_order() {
    let rows = passages(50);
    let fmt = ParquetFormat::new();
    let file = write(&fmt, &rows);
    let out = fmt.scan(&file, Some(&[3, 0]), None).unwrap();
    let schema = out[0].schema();
    assert_eq!(schema.field(0).name(), "byte_len");
    assert_eq!(schema.field(1).name(), "version_id");
    assert_eq!(out.iter().map(|b| b.num_rows()).sum::<usize>(), 50);
    assert!(fmt.scan(&file, Some(&[9]), None).is_err());

    let pred = ScanPredicate::new().equals("version_id", 7u64).unwrap();
    let out = fmt.scan(&file, Some(&[1]), Some(&pred)).unwrap();
    assert_eq!(out[0].num_columns(), 1);
}

#[test]
fn asserted_at_prunes_and_never_matches_unknown() {
    let rows: Vec<EdgeStateRow> = (0..1000u64)
        .map(|i| EdgeStateRow {
            edge_id: normadb_types::EdgeId::new(1 + i).unwrap(),
            tx: tx(1 + i),
            valid_from: DAY_MIN,
            valid_to: DAY_MAX,
            asserted_at: if i < 100 || i % 10 == 0 {
                Assertion::UNKNOWN
            } else {
                Assertion::known(Day(i as i32))
            },
            end_asserted_at: Assertion::UNKNOWN,
            lifecycle: Lifecycle::ALL[0],
            tier: "t".into(),
            flags: Flags(0),
            acl_set_id: AclSetId::new(1).unwrap(),
            correction: None,
            batch_id: "b".into(),
            state_note: None,
        })
        .collect();
    let fmt = ParquetFormat::new().with_max_row_group_rows(100).unwrap();
    let file = write(&fmt, &rows);

    let pred = ScanPredicate::new()
        .range("asserted_at", Some(350i32), Some(399i32))
        .unwrap();
    let got =
        batches_to_rows::<EdgeStateRow>(&fmt.scan(&file, None, Some(&pred)).unwrap()).unwrap();
    assert_eq!(got, rows[300..400]);
    let exact = got
        .iter()
        .filter(|r| {
            r.asserted_at
                .as_day()
                .is_some_and(|d| (350..=399).contains(&d.0))
        })
        .count();
    assert_eq!(exact, 45);

    let pred = ScanPredicate::new()
        .range("asserted_at", None::<i32>, Some(50i32))
        .unwrap();
    let got =
        batches_to_rows::<EdgeStateRow>(&fmt.scan(&file, None, Some(&pred)).unwrap()).unwrap();
    assert!(got.iter().all(|r| r.asserted_at.is_unknown()));
}

#[test]
fn review_target_id_prunes_row_groups_and_pages() {
    let rows: Vec<ReviewRow> = (0..10_000u64)
        .map(|i| ReviewRow {
            review_id: ReviewId::new(i + 1).unwrap(),
            target_type: if i % 2 == 0 { "version" } else { "edge" }.into(),
            target_id: (i / 1000) * 1000 + (i % 1000) + 1,
            principal: format!("reviewer-{}", i % 7),
            principal_class: "human".into(),
            verdict: "approve".into(),
            tier: None,
            note: None,
            tx: tx(1 + i / 1000),
        })
        .collect();
    let fmt = ParquetFormat::new().with_max_row_group_rows(1000).unwrap();
    let file = write(&fmt, &rows);
    let reader = CountingReader::new(file);
    let metadata = ParquetFormat::load_metadata(&reader).unwrap();
    reader.reset();
    let all = fmt
        .scan_with_metadata(&reader, &metadata, None, None)
        .unwrap();
    assert_eq!(all.iter().map(|b| b.num_rows()).sum::<usize>(), 10_000);
    let full_bytes = reader.bytes_read();
    let pred = ScanPredicate::new()
        .range("target_id", Some(5051u64), Some(5051u64))
        .unwrap();
    assert_eq!(
        ParquetFormat::matching_row_groups(&metadata, Some(&pred)).unwrap(),
        vec![5]
    );
    reader.reset();
    let got = batches_to_rows::<ReviewRow>(
        &fmt.scan_with_metadata(&reader, &metadata, None, Some(&pred))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(got.len(), 1000);
    assert!(got
        .iter()
        .any(|r| r.target_id == 5051 && r.target_type == "version"));
    assert!(got.iter().all(|r| (5001..=6000).contains(&r.target_id)));
    assert!(
        reader.bytes_read() * 4 < full_bytes,
        "pruned review scan read {} of {full_bytes} bytes",
        reader.bytes_read()
    );
}

#[test]
fn scans_over_loaded_metadata_match_plain_scans_and_read_only_matching_pages() {
    let rows: Vec<NodeRow> = (1..=1000u32)
        .map(|i| NodeRow {
            node_id: nid(i),
            uri: format!("norma://tn/law/{i}"),
            kind: "law".into(),
            scope: "tn".into(),
            attrs: attrs(&[]),
            created_tx: tx(u64::from(i)),
        })
        .collect();
    let fmt = ParquetFormat::new().with_max_row_group_rows(100).unwrap();
    let file = write(&fmt, &rows);
    let file_len = u64::try_from(file.len()).unwrap();

    let reader = CountingReader::new(file.clone());
    let metadata = ParquetFormat::load_metadata(&reader).unwrap();
    assert_eq!(metadata.num_row_groups(), 10);
    assert!(reader.reads() > 0);
    assert_eq!(
        ParquetFormat::matching_row_groups(&metadata, None).unwrap(),
        (0..10).collect::<Vec<usize>>()
    );

    let pred = ScanPredicate::new().equals("node_id", 455u32).unwrap();
    assert_eq!(
        ParquetFormat::matching_row_groups(&metadata, Some(&pred)).unwrap(),
        vec![4]
    );
    reader.reset();
    let got = batches_to_rows::<NodeRow>(
        &fmt.scan_with_metadata(&reader, &metadata, None, Some(&pred))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(got, rows[400..500]);
    let plain = batches_to_rows::<NodeRow>(&fmt.scan(&file, None, Some(&pred)).unwrap()).unwrap();
    assert_eq!(got, plain);
    assert!(reader.bytes_read() > 0);
    assert!(
        reader.bytes_read() * 5 < file_len,
        "pruned scan read {} of {file_len} bytes",
        reader.bytes_read()
    );

    let pred = ScanPredicate::new()
        .range("node_id", Some(395u32), Some(605u32))
        .unwrap();
    assert_eq!(
        ParquetFormat::matching_row_groups(&metadata, Some(&pred)).unwrap(),
        vec![3, 4, 5, 6]
    );

    let pred = ScanPredicate::new()
        .range("node_id", Some(5000u32), None::<u32>)
        .unwrap();
    assert!(ParquetFormat::matching_row_groups(&metadata, Some(&pred))
        .unwrap()
        .is_empty());
    reader.reset();
    assert!(fmt
        .scan_with_metadata(&reader, &metadata, None, Some(&pred))
        .unwrap()
        .is_empty());
    assert_eq!(reader.reads(), 0);
}
