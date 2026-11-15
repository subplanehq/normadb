//! Write → read round trips for every canonical table.
#![expect(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    reason = "test fixtures use small literal casts"
)]
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::*;
use normadb_canonical::*;

#[test]
fn nodes_round_trip() {
    round_trip(&nodes());
}

#[test]
fn uri_aliases_round_trip() {
    round_trip(&uri_aliases());
}

#[test]
fn node_state_round_trip() {
    round_trip(&node_state());
}

#[test]
fn versions_round_trip() {
    round_trip(&versions());
}

#[test]
fn text_blocks_round_trip() {
    let rows = text_blocks();
    round_trip(&rows);
    let v10: Vec<_> = rows
        .iter()
        .filter(|r| r.version_id.get() == 10)
        .cloned()
        .collect();
    assert_eq!(reassemble_text(&v10).unwrap().chars().count(), 70_000);
}

#[test]
fn version_state_round_trip() {
    round_trip(&version_state());
}

#[test]
fn passages_round_trip() {
    round_trip(&passages());
}

#[test]
fn edges_round_trip() {
    round_trip(&edges());
}

#[test]
fn edge_state_round_trip() {
    round_trip(&edge_state());
}

#[test]
fn mentions_round_trip() {
    round_trip(&mentions());
}

#[test]
fn mention_state_round_trip() {
    round_trip(&mention_state());
}

#[test]
fn reviews_round_trip() {
    round_trip(&reviews());
}

#[test]
fn acl_sets_round_trip() {
    round_trip(&acl_sets());
}

#[test]
fn erasures_round_trip() {
    round_trip(&erasures());
}

#[test]
fn withdrawals_round_trip() {
    round_trip(&withdrawals());
}

#[test]
fn changes_round_trip() {
    let fmt = ParquetFormat::new();
    let rows = changes();
    let batch = rows_to_batch(&rows).unwrap();
    let meta = FileWriteMeta::changes(common::meta(TableKind::Changes).db_id);
    let file = fmt
        .write_table(&meta, schema::changes_schema(), &[batch])
        .unwrap();
    let kv = fmt.read_key_values(&file).unwrap();
    assert_eq!(kv["normadb.table"], "changes");
    assert_eq!(kv["normadb.segment_id"], "");
    let back = batches_to_rows::<ChangeRow>(&fmt.scan(&file, None, None).unwrap()).unwrap();
    assert_eq!(back, rows);
    round_trip(&rows);
}

#[test]
fn vectors_round_trip_for_several_dimensions() {
    let fmt = ParquetFormat::new();
    for dim in [16usize, 768, 1024] {
        let rows = vectors(dim, 9);
        let table = TableKind::vectors("default").unwrap();
        let batch = vector_rows_to_batch(&rows, dim).unwrap();
        let file = fmt
            .write_table(&meta(table.clone()), batch.schema(), &[batch])
            .unwrap();
        assert_eq!(fmt.read_row_count(&file).unwrap(), 9);
        let schema = fmt.read_schema(&file).unwrap();
        assert_eq!(schema::vector_dim_of(&schema), Some(dim));
        let mut back = Vec::new();
        for b in fmt.scan(&file, None, None).unwrap() {
            back.extend(batch_to_vector_rows(&b).unwrap());
        }
        assert_eq!(back.len(), rows.len());
        for (a, b) in back.iter().zip(&rows) {
            assert_eq!(a.version_id, b.version_id);
            assert_eq!(a.seq, b.seq);
            let bits = |v: &[f32]| v.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
            assert_eq!(bits(&a.vector), bits(&b.vector));
        }
        let taken = fmt.take(&file, &[8, 0], None).unwrap();
        let t = batch_to_vector_rows(&taken[0]).unwrap();
        assert_eq!(t[0].seq, 8);
        assert_eq!(t[1].seq, 0);
    }
    assert!(vector_rows_to_batch(&vectors(16, 2), 15).is_err());
}

#[test]
fn empty_tables_round_trip() {
    round_trip::<NodeRow>(&[]);
    round_trip::<VersionRow>(&[]);
    round_trip::<EdgeRow>(&[]);
    round_trip::<AclSetRow>(&[]);
    let fmt = ParquetFormat::new();
    let file = write::<MentionRow>(&fmt, &[]);
    assert_eq!(fmt.read_row_count(&file).unwrap(), 0);
    let taken = fmt.take(&file, &[], None).unwrap();
    assert_eq!(taken.len(), 1);
    assert_eq!(taken[0].num_rows(), 0);
    assert!(fmt.take(&file, &[0], None).is_err());
}

#[test]
fn invalid_rows_are_rejected_on_write() {
    let mut e = edges();
    e[0].dst_mention = Some(normadb_types::MentionId::new(1).unwrap());
    assert!(rows_to_batch(&e).is_err());
    let mut e = edges();
    e[1].dst_mention = None;
    assert!(rows_to_batch(&e).is_err());

    let mut a = acl_sets();
    a[1].allow.reverse();
    assert!(rows_to_batch(&a).is_err());
    let mut a = acl_sets();
    a[1].deny = vec!["x".into(), "x".into()];
    assert!(rows_to_batch(&a).is_err());

    let mut t = text_blocks();
    t[0].text.push_str(&"x".repeat(MAX_TEXT_BLOCK_BYTES));
    assert!(rows_to_batch(&t).is_err());
}

#[test]
fn writer_rejects_wrong_schema() {
    let fmt = ParquetFormat::new();
    let batch = rows_to_batch(&nodes()).unwrap();
    assert!(fmt
        .write_table(
            &meta(TableKind::Edges),
            batch.schema(),
            std::slice::from_ref(&batch)
        )
        .is_err());
    assert!(fmt
        .write_table(&meta(TableKind::Nodes), schema::edges_schema(), &[batch])
        .is_err());
}

#[test]
fn batch_to_rows_rejects_other_tables() {
    let batch = rows_to_batch(&nodes()).unwrap();
    assert!(batch_to_rows::<EdgeRow>(&batch).is_err());
}

#[test]
fn file_backed_write_and_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("versions.parquet");
    let fmt = ParquetFormat::new();
    let rows = versions();
    let batch = rows_to_batch(&rows).unwrap();
    let m = meta(TableKind::Versions);
    let len = fmt
        .write_table_to_path(
            &m,
            schema::versions_schema(),
            std::slice::from_ref(&batch),
            &path,
        )
        .unwrap();
    assert_eq!(len, std::fs::metadata(&path).unwrap().len());
    assert!(fmt
        .write_table_to_path(&m, schema::versions_schema(), &[batch], &path)
        .is_err());
    let file = std::fs::File::open(&path).unwrap();
    assert_eq!(fmt.read_row_count(&file).unwrap(), rows.len() as u64);
    let back = batches_to_rows::<VersionRow>(&fmt.scan(&file, None, None).unwrap()).unwrap();
    assert_eq!(back, rows);
    let taken = fmt.take(&file, &[1], Some(&[0, 3])).unwrap();
    assert_eq!(taken[0].num_columns(), 2);
    assert_eq!(taken[0].schema().field(1).name(), "title");
}

#[test]
fn streaming_writer_preserves_row_order_across_batches() {
    let fmt = ParquetFormat::new().with_max_row_group_rows(3).unwrap();
    let rows: Vec<PassageRow> = (0..10)
        .map(|i| PassageRow {
            version_id: vid(1 + i),
            seq: i as u32,
            byte_start: 0,
            byte_len: 1,
        })
        .collect();
    let mut buf = Vec::new();
    {
        let mut w = fmt
            .writer(
                &meta(TableKind::Passages),
                schema::passages_schema(),
                Box::new(&mut buf),
            )
            .unwrap();
        for chunk in rows.chunks(4) {
            w.write(&rows_to_batch(chunk).unwrap()).unwrap();
        }
        let written = w.finish().unwrap();
        assert_eq!(written.rows, 10);
        assert_eq!(written.row_groups, 4);
    }
    let file = bytes::Bytes::from(buf);
    let back = batches_to_rows::<PassageRow>(&fmt.scan(&file, None, None).unwrap()).unwrap();
    assert_eq!(back, rows);
}

use std::sync::Arc;

use arrow::array::{Array, BooleanArray, Date32Array, StringArray};
use normadb_types::{Assertion, Day, DAY_MAX, DAY_MIN};

fn column<'a, T: 'static>(batch: &'a arrow::record_batch::RecordBatch, name: &str) -> &'a T {
    batch
        .column_by_name(name)
        .unwrap()
        .as_any()
        .downcast_ref::<T>()
        .unwrap()
}

/// Writes and scans back one batch.
fn scan_one<R: CanonicalRow>(rows: &[R]) -> arrow::record_batch::RecordBatch {
    let fmt = ParquetFormat::new();
    let file = write(&fmt, rows);
    let mut out = fmt.scan(&file, None, None).unwrap();
    assert_eq!(out.len(), 1);
    out.remove(0)
}

#[test]
fn void_versions_round_trip() {
    let rows = versions();
    assert!(rows.iter().any(|r| r.void) && rows.iter().any(|r| !r.void));
    round_trip(&rows);
    let batch = scan_one(&rows);
    let void = column::<BooleanArray>(&batch, "void");
    assert_eq!(void.null_count(), 0);
    let got: Vec<bool> = (0..void.len()).map(|i| void.value(i)).collect();
    assert_eq!(got, rows.iter().map(|r| r.void).collect::<Vec<_>>());
    assert_eq!(EMPTY_TEXT_SHA256, normadb_types::Sha256::digest(b""));
    assert!(chunk_text(vid(12), "").is_empty());
}

#[test]
fn void_shape_helper_catches_malformed_void_versions() {
    let void_ix = versions().iter().position(|r| r.void).unwrap();
    let v = versions();
    assert!(v[void_ix].check_void_shape().is_ok());

    let mut bad = versions();
    bad[void_ix].text_len = 1;
    assert!(bad[void_ix].check_void_shape().is_err());
    round_trip(&bad);

    let mut bad = versions();
    bad[void_ix].text_sha256 = normadb_types::Sha256::digest(b"x");
    assert!(bad[void_ix].check_void_shape().is_err());

    let mut bad = versions();
    bad[void_ix].evidence = vec![normadb_types::Span::new(vid(3), 0, 1)];
    assert!(bad[void_ix].check_void_shape().is_err());

    assert!(v.iter().any(|r| !r.void && r.text_len == 0));
    for r in &v {
        assert!(r.check_void_shape().is_ok());
    }
}

#[test]
fn version_state_assertions_and_corrections_map_to_nulls() {
    let rows = version_state();
    assert!(rows.iter().any(|r| r.asserted_at.is_known()));
    assert!(rows.iter().any(|r| r.asserted_at.is_unknown()));
    assert!(rows.iter().any(|r| r.correction.is_some()));
    assert!(rows.iter().any(|r| r.correction.is_none()));
    round_trip(&rows);

    let batch = scan_one(&rows);
    let a = column::<Date32Array>(&batch, "asserted_at");
    let c = column::<StringArray>(&batch, "correction");
    for (i, r) in rows.iter().enumerate() {
        match r.asserted_at.as_day() {
            None => assert!(a.is_null(i)),
            Some(d) => assert_eq!(a.value(i), d.0),
        }
        match &r.correction {
            None => assert!(c.is_null(i)),
            Some(s) => assert_eq!(c.value(i), s),
        }
    }
}

#[test]
fn edge_state_assertions_and_corrections_map_to_nulls() {
    let rows = edge_state();
    assert!(rows.iter().any(|r| r.asserted_at.is_known()));
    assert!(rows.iter().any(|r| r.asserted_at.is_unknown()));
    assert!(rows.iter().any(|r| r.end_asserted_at.is_known()));
    assert!(rows.iter().any(|r| r.end_asserted_at.is_unknown()));
    assert!(rows.iter().any(|r| r.correction.is_some()));
    assert!(rows.iter().any(|r| r.correction.is_none()));
    round_trip(&rows);

    let batch = scan_one(&rows);
    let a = column::<Date32Array>(&batch, "asserted_at");
    let e = column::<Date32Array>(&batch, "end_asserted_at");
    let c = column::<StringArray>(&batch, "correction");
    for (i, r) in rows.iter().enumerate() {
        for (col, v) in [(a, r.asserted_at), (e, r.end_asserted_at)] {
            match v.as_day() {
                None => assert!(col.is_null(i)),
                Some(d) => assert_eq!(col.value(i), d.0),
            }
        }
        assert_eq!(c.is_null(i), r.correction.is_none());
    }
}

#[test]
fn assertion_extremes_round_trip_and_day_max_is_rejected() {
    let mut rows = edge_state();
    rows[0].asserted_at = Assertion::known(Day(i32::MIN + 1));
    rows[0].end_asserted_at = Assertion::known(Day(i32::MAX - 1));
    round_trip(&rows);

    let mut rows = version_state();
    rows[0].asserted_at = Assertion::from_option(Some(DAY_MAX));
    assert!(matches!(
        rows_to_batch(&rows).unwrap_err(),
        CanonicalError::InvalidInput(_)
    ));
    let mut rows = edge_state();
    rows[0].end_asserted_at = Assertion::from_raw(i32::MAX);
    assert!(rows_to_batch(&rows).is_err());
}

#[test]
fn stored_assertion_sentinels_are_corrupt() {
    for sentinel in [DAY_MIN.0, DAY_MAX.0] {
        for name in ["asserted_at", "end_asserted_at"] {
            let rows = edge_state();
            let batch = rows_to_batch(&rows).unwrap();
            let ix = batch.schema().index_of(name).unwrap();
            let mut cols = batch.columns().to_vec();
            cols[ix] = Arc::new(Date32Array::from(vec![sentinel; rows.len()]));
            let bad = arrow::record_batch::RecordBatch::try_new(batch.schema(), cols).unwrap();
            let err = batch_to_rows::<EdgeStateRow>(&bad).unwrap_err();
            assert!(matches!(err, CanonicalError::Corrupt(_)), "{name}: {err:?}");
        }
    }
}

#[test]
fn change_ops_include_correct() {
    assert_eq!(ChangeRow::OP_CORRECT, "correct");
    assert!(ChangeRow::OPS.contains(&"correct"));
    let mut rows = changes();
    rows[0].op = ChangeRow::OP_CORRECT.into();
    let batch = rows_to_batch(&rows).unwrap();
    assert_eq!(batch_to_rows::<ChangeRow>(&batch).unwrap(), rows);
}

#[test]
fn tritemporal_tables_are_byte_stable() {
    let fmt = ParquetFormat::new();
    assert_eq!(write(&fmt, &versions()), write(&fmt, &versions()));
    assert_eq!(write(&fmt, &version_state()), write(&fmt, &version_state()));
    assert_eq!(write(&fmt, &edge_state()), write(&fmt, &edge_state()));
    let mut v = version_state();
    v[1].asserted_at = Assertion::known(Day(1));
    assert_ne!(write(&fmt, &v), write(&fmt, &version_state()));
}
