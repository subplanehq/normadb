use std::sync::Arc;

use arrow::array::{
    Array, Float32Array, Int8DictionaryArray, ListArray, RecordBatch, StringArray, UInt32Array,
    UInt64Array,
};
use arrow::compute::take_record_batch;
use bytes::Bytes;
use normadb_types::Assertion;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;

use crate::error::CanonicalError;
use crate::format::CanonicalFormat;
use crate::parquet_backend::ParquetFormat;
use crate::rows::VectorRow;
use crate::schema::{vector_item_field, wal_schema};
use crate::wal::{decode_wal_parquet, encode_wal_parquet, WalTables, MAX_WAL_VECTOR_SPACES};

use super::{
    assert_corrupt, assert_same, batch_of, db, encode, record_types, rewrite, sample, strings, tx,
    vid, wal_id, with_payload,
};

#[test]
fn rejects_bad_vectors_on_encode() {
    let cases: Vec<(&str, Vec<f32>)> = vec![
        ("default", vec![f32::NAN, 0.0, 0.0, 0.0]),
        ("default", vec![f32::INFINITY, 0.0, 0.0, 0.0]),
        ("default", vec![0.0, f32::NEG_INFINITY, 0.0, 0.0]),
        ("default", vec![0.0, 0.0, 0.0]),
        ("default", Vec::new()),
    ];
    for (space, vector) in cases {
        let mut t = sample();
        t.vectors.get_mut(space).unwrap()[1].vector = vector;
        assert!(matches!(
            encode_wal_parquet(db(), wal_id(), tx(9), &t),
            Err(CanonicalError::InvalidInput(_))
        ));
    }
    let mut t = sample();
    t.vectors.insert("bad space".into(), Vec::new());
    assert!(encode_wal_parquet(db(), wal_id(), tx(9), &t).is_err());
    let mut t = WalTables::default();
    for i in 0..=MAX_WAL_VECTOR_SPACES {
        t.vectors.insert(format!("s{i}"), Vec::new());
    }
    assert!(matches!(
        encode_wal_parquet(db(), wal_id(), tx(9), &t),
        Err(CanonicalError::InvalidInput(_))
    ));
}

#[test]
fn rejects_bad_rows_on_encode() {
    let mut t = sample();
    t.version_state[0].asserted_at = Assertion::from_raw(i32::MAX);
    assert!(encode_wal_parquet(db(), wal_id(), tx(9), &t).is_err());
    let mut t = sample();
    t.edge_state[0].end_asserted_at = Assertion::from_raw(i32::MAX);
    assert!(encode_wal_parquet(db(), wal_id(), tx(9), &t).is_err());
    let mut t = sample();
    t.acl_sets[0].allow = vec!["public".into(), "org:acme".into()];
    assert!(encode_wal_parquet(db(), wal_id(), tx(9), &t).is_err());
    let mut t = sample();
    t.acl_sets[0].deny = vec!["wall:x".into(), "wall:x".into()];
    assert!(encode_wal_parquet(db(), wal_id(), tx(9), &t).is_err());
    let mut t = sample();
    t.reviews[0].target_type = "node".into();
    assert!(encode_wal_parquet(db(), wal_id(), tx(9), &t).is_err());
    let mut t = sample();
    t.erasures[0].target_type = "review".into();
    assert!(encode_wal_parquet(db(), wal_id(), tx(9), &t).is_err());
}

#[test]
fn rejects_unknown_record_type() {
    let bytes = encode(&sample());
    let tampered = rewrite(&bytes, |cols| {
        let mut types = record_types(&bytes);
        types[3] = "bogus".into();
        cols[3] = Arc::new(Int8DictionaryArray::from_iter(
            types.iter().map(|s| Some(s.as_str())),
        ));
    });
    assert_corrupt(tampered, "unknown record_type");
}

#[test]
fn rejects_tampered_payloads() {
    let bytes = encode(&sample());
    assert_corrupt(
        with_payload(&bytes, 0, |p| p[..p.len() - 1].to_owned()),
        "EOF",
    );
    assert_corrupt(
        with_payload(&bytes, 0, |p| format!("{},\"zzz\":1}}", &p[..p.len() - 1])),
        "not the canonical encoding",
    );
    assert_corrupt(
        with_payload(&bytes, 0, |p| p.replace("\"created_tx\":7,", "")),
        "missing field `created_tx`",
    );
    assert_corrupt(
        with_payload(&bytes, 0, |p| p.replacen(',', ", ", 1)),
        "not the canonical encoding",
    );
    assert_corrupt(
        with_payload(&bytes, 0, |p| {
            p.replace("\"created_tx\":7", "\"created_tx\":7.0")
        }),
        "expected a nonzero u64",
    );
    assert_corrupt(
        with_payload(&bytes, 0, |p| p.replace("\"node_id\":1", "\"node_id\":0")),
        "nonzero",
    );
    assert_corrupt(
        with_payload(&bytes, 0, |_| "[]".to_owned()),
        "invalid length",
    );
    let vs = record_types(&bytes)
        .iter()
        .position(|t| t == "version")
        .unwrap();
    assert_corrupt(
        with_payload(&bytes, vs, |p| {
            p.replace("\"producer\":", "\"producer\":1,\"x\":")
        }),
        "",
    );
    assert_corrupt(
        with_payload(&bytes, vs, |p| p.replace("\"locator\":", "\"loc\":")),
        "not the canonical encoding",
    );
    let st = record_types(&bytes)
        .iter()
        .position(|t| t == "version_state")
        .unwrap();
    assert_corrupt(
        with_payload(&bytes, st, |p| p.replace("\"proposed\"", "\"pending\"")),
        "unknown variant",
    );
    assert_corrupt(
        with_payload(&bytes, st, |p| p.replace("\"01JREQ1\"", "\"01JREQX\"")),
        "batch_id column",
    );
    let acl = record_types(&bytes)
        .iter()
        .position(|t| t == "acl_set")
        .unwrap();
    assert_corrupt(
        with_payload(&bytes, acl, |p| {
            p.replace(r#"["org:acme","public"]"#, r#"["public","org:acme"]"#)
        }),
        "not sorted",
    );
}

#[test]
fn rejects_column_inconsistencies() {
    let bytes = encode(&sample());
    let n = batch_of(&bytes).num_rows();
    let tampered = rewrite(&bytes, |cols| {
        let mut s: Vec<u32> = (0..u32::try_from(n).unwrap()).collect();
        s.swap(1, 2);
        cols[0] = Arc::new(UInt32Array::from(s));
    });
    assert_corrupt(tampered, "wal_seq");
    let tampered = rewrite(&bytes, |cols| {
        let s: Vec<u32> = (1..=u32::try_from(n).unwrap()).collect();
        cols[0] = Arc::new(UInt32Array::from(s));
    });
    assert_corrupt(tampered, "wal_seq 1");
    let tampered = rewrite(&bytes, |cols| {
        let mut t = vec![9u64; n];
        t[n - 1] = 8;
        cols[1] = Arc::new(UInt64Array::from(t));
    });
    assert_corrupt(tampered, "differs");
    let tampered = rewrite(&bytes, |cols| {
        cols[1] = Arc::new(UInt64Array::from(vec![0u64; n]));
    });
    assert_corrupt(tampered, "tx is 0");
    let tampered = rewrite(&bytes, |cols| {
        let mut e = cols[4]
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .values()
            .to_vec();
        e[0] += 1;
        cols[4] = Arc::new(UInt64Array::from(e));
    });
    assert_corrupt(tampered, "entity_id");
    let tampered = rewrite(&bytes, |cols| {
        let mut t = strings(&cols[6]);
        t[0] = Some("stray".into());
        cols[6] = Arc::new(StringArray::from(t));
    });
    assert_corrupt(tampered, "text column is set");
    let tb = record_types(&bytes)
        .iter()
        .position(|t| t == "text_block")
        .unwrap();
    let tampered = rewrite(&bytes, |cols| {
        let mut t = strings(&cols[6]);
        t[tb] = None;
        cols[6] = Arc::new(StringArray::from(t));
    });
    assert_corrupt(tampered, "text column is null");
}

#[test]
fn rejects_out_of_order_rows() {
    let bytes = encode(&sample());
    let batch = batch_of(&bytes);
    let n = batch.num_rows();
    let reversed: Vec<u32> = (0..u32::try_from(n).unwrap()).rev().collect();
    let mut taken = take_record_batch(&batch, &UInt32Array::from(reversed))
        .unwrap()
        .columns()
        .to_vec();
    taken[0] = Arc::new(UInt32Array::from(
        (0..u32::try_from(n).unwrap()).collect::<Vec<_>>(),
    ));
    let tampered = rewrite(&bytes, |cols| *cols = taken);
    assert_corrupt(tampered, "canonical table order");

    let mut two = WalTables::default();
    two.vectors.insert(
        "a".into(),
        vec![VectorRow {
            version_id: vid(1),
            seq: 0,
            vector: vec![1.0],
        }],
    );
    two.vectors.insert(
        "b".into(),
        vec![VectorRow {
            version_id: vid(2),
            seq: 0,
            vector: vec![2.0, 3.0],
        }],
    );
    let bytes = encode(&two);
    let back = decode_wal_parquet(Bytes::from(bytes.clone())).unwrap();
    assert_same(&two, &back);
    let swapped = rewrite(&bytes, |cols| {
        cols[7] = Arc::new(Int8DictionaryArray::from_iter([Some("b"), Some("a")]));
    });
    assert_corrupt(swapped, "canonical table order");
}

#[test]
fn rejects_non_finite_and_misplaced_vectors() {
    let bytes = encode(&sample());
    let first = record_types(&bytes)
        .iter()
        .position(|t| t == "vector")
        .unwrap();
    for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        let tampered = rewrite(&bytes, |cols| {
            let list = cols[8].as_any().downcast_ref::<ListArray>().unwrap();
            let mut values = list
                .values()
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap()
                .values()
                .to_vec();
            values[1] = bad;
            cols[8] = Arc::new(ListArray::new(
                vector_item_field(),
                list.offsets().clone(),
                Arc::new(Float32Array::from(values)),
                list.nulls().cloned(),
            ));
        });
        assert_corrupt(tampered, "not finite");
    }
    let tampered = rewrite(&bytes, |cols| {
        let spaces = cols[7]
            .as_any()
            .downcast_ref::<Int8DictionaryArray>()
            .unwrap();
        let values = spaces
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let mut names: Vec<Option<String>> = spaces
            .keys()
            .iter()
            .map(|k| k.map(|k| values.value(usize::try_from(k).unwrap()).to_owned()))
            .collect();
        names[first] = None;
        cols[7] = Arc::new(Int8DictionaryArray::from_iter(
            names.iter().map(Option::as_deref),
        ));
    });
    assert_corrupt(tampered, "vector_space is null");
    let tampered = rewrite(&bytes, |cols| {
        let spaces = cols[7]
            .as_any()
            .downcast_ref::<Int8DictionaryArray>()
            .unwrap();
        let values = spaces
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let mut names: Vec<Option<String>> = spaces
            .keys()
            .iter()
            .map(|k| k.map(|k| values.value(usize::try_from(k).unwrap()).to_owned()))
            .collect();
        names[0] = Some("default".into());
        cols[7] = Arc::new(Int8DictionaryArray::from_iter(
            names.iter().map(Option::as_deref),
        ));
    });
    assert_corrupt(tampered, "vector_space is set");
}

fn raw_file(kv: &[(&str, &str)]) -> Bytes {
    raw_batch_file(&batch_of(&encode(&sample())), kv)
}

pub(super) fn wal_key_values(version: &str) -> [(&'static str, String); 4] {
    [
        ("normadb.table", "wal".to_owned()),
        ("normadb.schema_version", version.to_owned()),
        ("normadb.segment_id", "00000000000000a1".to_owned()),
        ("normadb.db_id", db().to_string()),
    ]
}

pub(super) fn raw_batch_file(batch: &RecordBatch, kv: &[(&str, impl ToString)]) -> Bytes {
    let props = WriterProperties::builder()
        .set_key_value_metadata(Some(
            kv.iter()
                .map(|(k, v)| KeyValue::new((*k).to_owned(), v.to_string()))
                .collect(),
        ))
        .build();
    let mut out = Vec::new();
    let mut w = ArrowWriter::try_new(&mut out, wal_schema(), Some(props)).unwrap();
    w.write(batch).unwrap();
    w.close().unwrap();
    Bytes::from(out)
}

#[test]
fn rejects_bad_file_metadata() {
    let seg = "00000000000000a1";
    let dbs = db().to_string();
    let good = raw_file(&[
        ("normadb.table", "wal"),
        ("normadb.schema_version", "3"),
        ("normadb.segment_id", seg),
        ("normadb.db_id", &dbs),
    ]);
    assert_same(&sample(), &decode_wal_parquet(good).unwrap());

    let v4 = raw_file(&[
        ("normadb.table", "wal"),
        ("normadb.schema_version", "4"),
        ("normadb.segment_id", seg),
        ("normadb.db_id", &dbs),
    ]);
    assert!(matches!(
        ParquetFormat::new().scan(&v4, None, None),
        Err(CanonicalError::Corrupt(_))
    ));
    assert!(matches!(
        ParquetFormat::load_metadata(&v4),
        Err(CanonicalError::Corrupt(_))
    ));
    assert!(matches!(
        decode_wal_parquet(v4),
        Err(CanonicalError::Corrupt(_))
    ));

    let v1 = raw_file(&[
        ("normadb.table", "wal"),
        ("normadb.schema_version", "1"),
        ("normadb.segment_id", seg),
        ("normadb.db_id", &dbs),
    ]);
    assert!(ParquetFormat::new().scan(&v1, None, None).is_ok());
    assert_corrupt(v1, "not \"3\"");

    let nodes = raw_file(&[
        ("normadb.table", "nodes"),
        ("normadb.schema_version", "3"),
        ("normadb.segment_id", seg),
        ("normadb.db_id", &dbs),
    ]);
    assert_corrupt(nodes, "normadb.table");
    let missing = raw_file(&[("normadb.table", "wal"), ("normadb.schema_version", "3")]);
    assert_corrupt(missing, "normadb.segment_id");
    let bad_seg = raw_file(&[
        ("normadb.table", "wal"),
        ("normadb.schema_version", "3"),
        ("normadb.segment_id", "0000000000000000"),
        ("normadb.db_id", &dbs),
    ]);
    assert_corrupt(bad_seg, "segment_id");
    assert!(decode_wal_parquet(Bytes::from_static(b"PAR1 not parquet")).is_err());
}

fn without_created_by(payload: &str) -> String {
    let Some(start) = payload.find("\"created_by\":") else {
        return payload.to_owned();
    };
    let len = payload[start..].find(',').unwrap() + 1;
    let mut out = payload.to_owned();
    out.replace_range(start..start + len, "");
    out
}

#[test]
fn reads_a_v2_file_whose_payloads_lack_created_by() {
    let mut t = sample();
    t.versions[0].created_by = Some("alice".into());
    t.edges[0].created_by = Some("bob".into());
    let v3 = batch_of(&encode(&t));
    let mut cols = v3.columns().to_vec();
    let payloads: Vec<Option<String>> = strings(&cols[5])
        .into_iter()
        .map(|p| p.map(|p| without_created_by(&p)))
        .collect();
    cols[5] = Arc::new(StringArray::from(payloads));
    let v2 = RecordBatch::try_new(wal_schema(), cols).unwrap();
    let mut legacy = t.clone();
    legacy.versions[0].created_by = None;
    legacy.edges[0].created_by = None;
    let back = decode_wal_parquet(raw_batch_file(&v2, &wal_key_values("2"))).unwrap();
    assert_same(&legacy, &back);
    assert!(back.versions.iter().all(|r| r.created_by.is_none()));
    assert!(matches!(
        decode_wal_parquet(raw_batch_file(&v2, &wal_key_values("3"))),
        Err(CanonicalError::Corrupt(_))
    ));
    assert!(matches!(
        decode_wal_parquet(raw_batch_file(&v3, &wal_key_values("2"))),
        Err(CanonicalError::Corrupt(_))
    ));
    assert_same(
        &t,
        &decode_wal_parquet(raw_batch_file(&v3, &wal_key_values("3"))).unwrap(),
    );
}
