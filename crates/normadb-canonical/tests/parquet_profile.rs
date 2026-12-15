//! The physical properties of written files (spec 02 §8).
#![expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_possible_wrap,
    reason = "test fixtures use small literal casts"
)]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use bytes::Bytes;
use common::*;
use normadb_canonical::parquet_backend::{MAX_ROW_GROUP_ROWS, TEXT_PAGE_BYTES};
use normadb_canonical::*;
use parquet::basic::{Compression, Encoding, PageType};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use parquet::file::statistics::Statistics;

fn metadata(file: &Bytes) -> ParquetMetaData {
    ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(file)
        .unwrap()
}

/// Checks the properties every canonical file shares and returns its metadata.
fn check_common(file: &Bytes, table: &TableKind) -> ParquetMetaData {
    let md = metadata(file);
    let fm = md.file_metadata();
    assert_eq!(fm.version(), 2, "Parquet format 2.x writer");

    let kv: std::collections::BTreeMap<_, _> = fm
        .key_value_metadata()
        .unwrap()
        .iter()
        .map(|k| (k.key.as_str(), k.value.clone().unwrap_or_default()))
        .collect();
    assert!(kv.contains_key("ARROW:schema"), "embedded Arrow schema");
    assert_eq!(kv["normadb.table"], table.name());
    assert_eq!(kv["normadb.schema_version"], "3");
    assert_eq!(kv["normadb.segment_id"], "00000000000000a1");
    assert_eq!(kv["normadb.db_id"], "6f1c2a44-6b0e-4f7e-9b1a-2f3d4c5b6a79");

    let ci = md.column_index().expect("column index");
    let oi = md.offset_index().expect("offset index");
    for (r, rg) in md.row_groups().iter().enumerate() {
        assert!(rg.num_rows() as usize <= MAX_ROW_GROUP_ROWS);
        assert_eq!(ci[r].len(), rg.num_columns());
        assert_eq!(oi[r].len(), rg.num_columns());
        for (c, col) in rg.columns().iter().enumerate() {
            let path = col.column_path().string();
            assert!(
                col.bloom_filter_offset().is_none(),
                "{path}: no bloom filter"
            );
            assert!(col.column_index_offset().is_some(), "{path}: column index");
            assert!(col.offset_index_offset().is_some(), "{path}: offset index");
            assert!(
                !oi[r][c].page_locations().is_empty(),
                "{path}: page locations"
            );

            let is_vector = path.starts_with("vector");
            if is_vector {
                assert_eq!(col.compression(), Compression::UNCOMPRESSED, "{path}");
                let enc: Vec<_> = col.encodings().collect();
                assert!(enc.contains(&Encoding::PLAIN), "{path}: {enc:?}");
                assert!(!enc.contains(&Encoding::RLE_DICTIONARY), "{path}: {enc:?}");
                assert!(
                    !enc.contains(&Encoding::PLAIN_DICTIONARY),
                    "{path}: {enc:?}"
                );
            } else {
                assert!(matches!(col.compression(), Compression::ZSTD(_)), "{path}");
            }

            let top = col.column_path().parts()[0].as_str();
            let dict = table.dictionary_columns().contains(&top);
            let has_dict = col.dictionary_page_offset().is_some()
                || col.encodings().any(|e| e == Encoding::RLE_DICTIONARY);
            assert_eq!(dict, has_dict, "{path}: dictionary encoding");

            if let Some(stats) = col.page_encoding_stats() {
                for s in stats {
                    assert_ne!(s.page_type, PageType::DATA_PAGE, "{path}: data page V1");
                }
                assert!(
                    stats.iter().any(|s| s.page_type == PageType::DATA_PAGE_V2)
                        || rg.num_rows() == 0,
                    "{path}: data page V2"
                );
            }

            if STATS_COLUMNS.contains(&path.as_str()) {
                let s = col.statistics().expect("statistics");
                let has = match s {
                    Statistics::Int32(v) => v.min_opt().is_some() && v.max_opt().is_some(),
                    Statistics::Int64(v) => v.min_opt().is_some() && v.max_opt().is_some(),
                    _ => false,
                };
                assert!(has, "{path}: min/max");
            }
        }
    }
    md
}

#[test]
fn every_table_follows_the_profile() {
    let fmt = ParquetFormat::new();
    check_common(&write(&fmt, &nodes()), &TableKind::Nodes);
    check_common(&write(&fmt, &uri_aliases()), &TableKind::UriAliases);
    check_common(&write(&fmt, &node_state()), &TableKind::NodeState);
    check_common(&write(&fmt, &versions()), &TableKind::Versions);
    check_common(&write(&fmt, &text_blocks()), &TableKind::TextBlocks);
    check_common(&write(&fmt, &version_state()), &TableKind::VersionState);
    check_common(&write(&fmt, &passages()), &TableKind::Passages);
    check_common(&write(&fmt, &edges()), &TableKind::Edges);
    check_common(&write(&fmt, &edge_state()), &TableKind::EdgeState);
    check_common(&write(&fmt, &mentions()), &TableKind::Mentions);
    check_common(&write(&fmt, &mention_state()), &TableKind::MentionState);
    check_common(&write(&fmt, &reviews()), &TableKind::Reviews);
    check_common(&write(&fmt, &acl_sets()), &TableKind::AclSets);
    check_common(&write(&fmt, &erasures()), &TableKind::Erasures);
    check_common(&write(&fmt, &withdrawals()), &TableKind::Withdrawals);
    check_common(&write(&fmt, &changes()), &TableKind::Changes);
}

#[test]
fn vector_column_is_plain_and_uncompressed() {
    let fmt = ParquetFormat::new();
    let table = TableKind::vectors("e5").unwrap();
    let batch = vector_rows_to_batch(&vectors(768, 50), 768).unwrap();
    let file = fmt
        .write_table(&meta(table.clone()), batch.schema(), &[batch])
        .unwrap();
    let md = check_common(&file, &table);
    let rg = md.row_group(0);
    let vector = rg
        .columns()
        .iter()
        .find(|c| c.column_path().parts()[0] == "vector")
        .unwrap();
    assert!(vector.compressed_size() >= 50 * 768 * 4);
    let other = rg
        .columns()
        .iter()
        .find(|c| c.column_path().string() == "version_id")
        .unwrap();
    assert!(matches!(other.compression(), Compression::ZSTD(_)));
}

#[test]
fn text_pages_target_64_kib() {
    let fmt = ParquetFormat::new();
    let text = pseudo_random_text(40 * MAX_TEXT_BLOCK_BYTES, 1);
    let rows = chunk_text(vid(1), &text);
    let file = write(&fmt, &rows);
    let md = check_common(&file, &TableKind::TextBlocks);
    let oi = md.offset_index().unwrap();
    let text_col = md
        .row_group(0)
        .columns()
        .iter()
        .position(|c| c.column_path().string() == "text")
        .unwrap();
    let pages = oi[0][text_col].page_locations();
    assert_eq!(pages.len(), rows.len(), "one data page per text block");
    for p in pages {
        assert!(
            (p.compressed_page_size as usize) <= TEXT_PAGE_BYTES + 4096,
            "text page of {} bytes",
            p.compressed_page_size
        );
    }
    let other = md
        .row_group(0)
        .columns()
        .iter()
        .position(|c| c.column_path().string() == "version_id")
        .unwrap();
    assert_eq!(
        oi[0][other].page_locations().len(),
        1,
        "1 MiB target elsewhere"
    );
}

#[test]
fn row_groups_split_by_rows_and_by_bytes() {
    let rows: Vec<PassageRow> = (0..2500)
        .map(|i| PassageRow {
            version_id: vid(1 + i),
            seq: 0,
            byte_start: 0,
            byte_len: 1,
        })
        .collect();
    let fmt = ParquetFormat::new().with_max_row_group_rows(1000).unwrap();
    let md = metadata(&write(&fmt, &rows));
    let sizes: Vec<i64> = md.row_groups().iter().map(|r| r.num_rows()).collect();
    assert_eq!(sizes, vec![1000, 1000, 500]);

    let text = pseudo_random_text(12 * MAX_TEXT_BLOCK_BYTES, 2);
    let blocks = chunk_text(vid(1), &text);
    let fmt = ParquetFormat::new()
        .with_max_row_group_bytes(4 * MAX_TEXT_BLOCK_BYTES)
        .unwrap();
    let file = write(&fmt, &blocks);
    let md = metadata(&file);
    assert!(
        md.num_row_groups() >= 3,
        "{} row groups",
        md.num_row_groups()
    );
    for rg in md.row_groups() {
        assert!(rg.total_byte_size() as usize <= 5 * MAX_TEXT_BLOCK_BYTES);
    }
    let back = batches_to_rows::<TextBlockRow>(&fmt.scan(&file, None, None).unwrap()).unwrap();
    assert_eq!(reassemble_text(&back).unwrap(), text);
}

#[test]
fn day_sentinels_are_int32_extremes() {
    let fmt = ParquetFormat::new();
    let file = write(&fmt, &version_state());
    let md = metadata(&file);
    let rg = md.row_group(0);
    let col = |name: &str| {
        rg.columns()
            .iter()
            .find(|c| c.column_path().string() == name)
            .unwrap()
            .statistics()
            .unwrap()
            .clone()
    };
    match col("valid_from") {
        Statistics::Int32(s) => assert_eq!(*s.min_opt().unwrap(), i32::MIN),
        s => panic!("{s:?}"),
    }
    match col("valid_to") {
        Statistics::Int32(s) => assert_eq!(*s.max_opt().unwrap(), i32::MAX),
        s => panic!("{s:?}"),
    }
}
