//! The exact bytes of every canonical table, and what a changed column does.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::fmt::Write as _;
use std::sync::Arc;

use arrow::array::{new_null_array, ArrayRef, PrimitiveArray, RecordBatch};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Field, Schema, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
};
use common::*;
use normadb_canonical::*;
use normadb_types::Sha256;

fn filled<T: ArrowPrimitiveType>(value: T::Native, rows: usize) -> ArrayRef {
    Arc::new(PrimitiveArray::<T>::from_value(value, rows))
}

fn constants(column: &ArrayRef) -> Vec<(&'static str, ArrayRef)> {
    let n = column.len();
    match column.data_type() {
        DataType::UInt8 => vec![
            ("0", filled::<UInt8Type>(0, n)),
            ("255", filled::<UInt8Type>(255, n)),
        ],
        DataType::UInt16 => vec![("0", filled::<UInt16Type>(0, n))],
        DataType::UInt32 => vec![("0", filled::<UInt32Type>(0, n))],
        DataType::UInt64 => vec![("0", filled::<UInt64Type>(0, n))],
        _ => Vec::new(),
    }
}

fn outcome<R: CanonicalRow>(fields: Vec<Field>, columns: Vec<ArrayRef>) -> &'static str {
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    match batch_to_rows::<R>(&batch) {
        Ok(rows) => {
            assert_eq!(rows.len(), batch.num_rows());
            "ok"
        }
        Err(CanonicalError::Corrupt(_)) => "corrupt",
        Err(CanonicalError::Schema(_)) => "schema",
        Err(_) => "other",
    }
}

fn describe<R: CanonicalRow>(out: &mut String, rows: &[R]) {
    let file = write(&ParquetFormat::new(), rows);
    writeln!(out, "{} {}", R::table(), Sha256::digest(&file).to_hex()).unwrap();
    let batch = rows_to_batch(rows).unwrap();
    let fields: Vec<Field> = R::schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone().with_nullable(true))
        .collect();
    for (i, column) in batch.columns().iter().enumerate() {
        let with = |column: ArrayRef| {
            let mut fields = fields.clone();
            let mut columns = batch.columns().to_vec();
            fields[i] = Field::new(fields[i].name(), column.data_type().clone(), true);
            columns[i] = column;
            outcome::<R>(fields, columns)
        };
        let mut renamed = fields.clone();
        renamed[i] = renamed[i].clone().with_name("other");
        let (mut fewer, mut columns) = (fields.clone(), batch.columns().to_vec());
        fewer.remove(i);
        columns.remove(i);
        write!(
            out,
            "  {} absent={} renamed={} retyped={} null={}",
            fields[i].name(),
            outcome::<R>(fewer, columns),
            outcome::<R>(renamed, batch.columns().to_vec()),
            with(new_null_array(&DataType::Int8, column.len())),
            with(new_null_array(column.data_type(), column.len())),
        )
        .unwrap();
        for (name, constant) in constants(column) {
            write!(out, " {name}={}", with(constant)).unwrap();
        }
        out.push('\n');
    }
}

#[test]
fn table_bytes_and_column_errors_are_pinned() {
    let mut versions = versions();
    versions[0].created_by = Some("alice".into());
    let mut edges = edges();
    edges[0].created_by = Some("bob".into());
    let mut mentions = mentions();
    mentions[1].created_by = Some(String::new());
    let mut out = String::new();
    describe(&mut out, &nodes());
    describe(&mut out, &uri_aliases());
    describe(&mut out, &node_state());
    describe(&mut out, &versions);
    describe(&mut out, &text_blocks());
    describe(&mut out, &version_state());
    describe(&mut out, &passages());
    describe(&mut out, &edges);
    describe(&mut out, &edge_state());
    describe(&mut out, &mentions);
    describe(&mut out, &mention_state());
    describe(&mut out, &reviews());
    describe(&mut out, &acl_sets());
    describe(&mut out, &erasures());
    describe(&mut out, &withdrawals());
    describe(&mut out, &changes());
    let batch = vector_rows_to_batch(&vectors(16, 9), 16).unwrap();
    let table = TableKind::vectors("default").unwrap();
    let file = ParquetFormat::new()
        .write_table(&meta(table), batch.schema(), &[batch])
        .unwrap();
    writeln!(out, "vectors.default {}", Sha256::digest(&file).to_hex()).unwrap();
    assert_eq!(out, include_str!("pinned_tables.txt"));
}

#[test]
fn nulls_in_a_vector_table_are_corrupt() {
    let batch = vector_rows_to_batch(&vectors(4, 3), 4).unwrap();
    let fields: Vec<Field> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone().with_nullable(true))
        .collect();
    for i in 0..3 {
        let mut columns = batch.columns().to_vec();
        columns[i] = new_null_array(columns[i].data_type(), 3);
        let bad = RecordBatch::try_new(Arc::new(Schema::new(fields.clone())), columns).unwrap();
        assert!(matches!(
            batch_to_vector_rows(&bad),
            Err(CanonicalError::Corrupt(_))
        ));
    }
}
