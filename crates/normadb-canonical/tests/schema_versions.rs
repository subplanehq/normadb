//! Schema versions "1", "2" and "3" (spec 02 §5.19): old files stay readable,
//! unknown versions and erasure targets are refused.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch, StringArray};
use bytes::Bytes;
use common::*;
use normadb_canonical::schema::{legacy_schema, CREATED_BY_COLUMN, STATE_NOTE_COLUMN};
use normadb_canonical::*;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;

fn raw(table: &str, version: &str, batch: &RecordBatch) -> Bytes {
    let props = WriterProperties::builder()
        .set_key_value_metadata(Some(vec![
            KeyValue::new("normadb.table".to_owned(), table.to_owned()),
            KeyValue::new("normadb.schema_version".to_owned(), version.to_owned()),
        ]))
        .build();
    let mut buf = Vec::new();
    let mut w = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props)).unwrap();
    w.write(batch).unwrap();
    w.close().unwrap();
    Bytes::from(buf)
}

fn without(batch: &RecordBatch, column: &str) -> RecordBatch {
    let keep: Vec<usize> = batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| f.name() != column)
        .map(|(i, _)| i)
        .collect();
    batch.project(&keep).unwrap()
}

fn without_state_note(batch: &RecordBatch) -> RecordBatch {
    without(batch, STATE_NOTE_COLUMN)
}

fn erasures_batch(target: &str) -> RecordBatch {
    let b = rows_to_batch(&erasures()).unwrap();
    let at = b.schema().index_of("target_type").unwrap();
    let mut cols: Vec<ArrayRef> = b.columns().to_vec();
    cols[at] = Arc::new(StringArray::from(vec![target]));
    RecordBatch::try_new(b.schema(), cols).unwrap()
}

#[test]
fn a_version_1_state_file_reads_without_state_note() {
    let rows = version_state();
    assert!(rows.iter().any(|r| r.state_note.is_some()));
    let v1 = without_state_note(&rows_to_batch(&rows).unwrap());
    let schema = legacy_schema(&TableKind::VersionState, "1").unwrap();
    assert_eq!(v1.schema().fields(), schema.fields());
    let file = raw("version_state", "1", &v1);
    let fmt = ParquetFormat::new();
    let read: Vec<VersionStateRow> =
        batches_to_rows(&fmt.scan(&file, None, None).unwrap()).unwrap();
    let expected: Vec<VersionStateRow> = rows
        .into_iter()
        .map(|r| VersionStateRow {
            state_note: None,
            ..r
        })
        .collect();
    assert_eq!(read, expected);
}

#[test]
fn a_state_file_whose_columns_disagree_with_its_version_is_refused() {
    let rows = version_state();
    let v2 = rows_to_batch(&rows).unwrap();
    let fmt = ParquetFormat::new();
    assert!(fmt
        .scan(&raw("version_state", "1", &v2), None, None)
        .is_err());
    let v1 = without_state_note(&v2);
    assert!(fmt
        .scan(&raw("version_state", "2", &v1), None, None)
        .is_err());
}

#[test]
fn an_unknown_schema_version_is_refused() {
    let fmt = ParquetFormat::new();
    let nodes = rows_to_batch(&nodes()).unwrap();
    assert!(fmt.scan(&raw("nodes", "2", &nodes), None, None).is_ok());
    assert!(fmt.scan(&raw("nodes", "3", &nodes), None, None).is_ok());
    let err = fmt
        .scan(&raw("nodes", "4", &nodes), None, None)
        .unwrap_err();
    assert!(err.to_string().contains("schema_version"), "{err}");
}

#[test]
fn erasure_targets_follow_the_schema_version() {
    let fmt = ParquetFormat::new();
    for t in ["version", "edge", "mention"] {
        assert!(fmt
            .scan(&raw("erasures", "1", &erasures_batch(t)), None, None)
            .is_ok());
    }
    for t in ["node", "node_attrs"] {
        assert!(fmt
            .scan(&raw("erasures", "1", &erasures_batch(t)), None, None)
            .is_err());
        let file = raw("erasures", "2", &erasures_batch(t));
        let read: Vec<ErasureRow> = batches_to_rows(&fmt.scan(&file, None, None).unwrap()).unwrap();
        assert_eq!(read[0].target_type, t);
    }
    for v in ["1", "2"] {
        assert!(fmt
            .scan(&raw("erasures", v, &erasures_batch("bogus")), None, None)
            .is_err());
    }
}

#[test]
fn erasure_rows_with_an_unknown_target_never_decode_or_encode() {
    assert!(batches_to_rows::<ErasureRow>(&[erasures_batch("bogus")]).is_err());
    let mut rows = erasures();
    rows[0].target_type = "bogus".to_owned();
    assert!(rows_to_batch(&rows).is_err());
    rows[0].target_id = 7;
    rows[0].target_type = "node".to_owned();
    assert!(rows_to_batch(&rows).is_ok());
}

#[test]
fn version_2_content_files_read_without_created_by() {
    let fmt = ParquetFormat::new();
    let mut versions = versions();
    versions[0].created_by = Some("alice".into());
    let v3 = rows_to_batch(&versions).unwrap();
    let v2 = without(&v3, CREATED_BY_COLUMN);
    let schema = legacy_schema(&TableKind::Versions, "2").unwrap();
    assert_eq!(v2.schema().fields(), schema.fields());
    let read: Vec<VersionRow> =
        batches_to_rows(&fmt.scan(&raw("versions", "2", &v2), None, None).unwrap()).unwrap();
    assert!(read.iter().all(|r| r.created_by.is_none()));
    assert_eq!(read[0].author(), read[0].source.producer);
    let read: Vec<VersionRow> =
        batches_to_rows(&fmt.scan(&raw("versions", "3", &v3), None, None).unwrap()).unwrap();
    assert_eq!(read[0].created_by.as_deref(), Some("alice"));
    assert_eq!(read[0].author(), "alice");
    assert!(fmt.scan(&raw("versions", "3", &v2), None, None).is_err());
    assert!(fmt.scan(&raw("versions", "2", &v3), None, None).is_err());

    let edges = without(&rows_to_batch(&edges()).unwrap(), CREATED_BY_COLUMN);
    let read: Vec<EdgeRow> =
        batches_to_rows(&fmt.scan(&raw("edges", "2", &edges), None, None).unwrap()).unwrap();
    assert!(read.iter().all(|r| r.created_by.is_none()));
    let mentions = without(&rows_to_batch(&mentions()).unwrap(), CREATED_BY_COLUMN);
    let read: Vec<MentionRow> = batches_to_rows(
        &fmt.scan(&raw("mentions", "1", &mentions), None, None)
            .unwrap(),
    )
    .unwrap();
    assert!(read.iter().all(|r| r.created_by.is_none()));
}
