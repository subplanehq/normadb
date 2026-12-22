use arrow::array::{Array, Float32Array, ListArray, RecordBatch, UInt32Array, UInt64Array};
use bytes::Bytes;

use crate::error::CanonicalError;
use crate::parquet_backend::ParquetFormat;
use crate::schema::check_schema;
use crate::segment::SegmentData;
use crate::table::TableKind;
use crate::wal::{
    decode_wal_parquet, decode_wal_parquet_with_tx, encode_wal_parquet, WalRecordType,
};

use super::{assert_same, batch_of, bits, db, encode, record_types, sample, strings, tx, wal_id};

#[test]
fn record_types_round_trip_in_canonical_order() {
    let mut sorted = WalRecordType::ALL;
    sorted.sort();
    assert_eq!(sorted, WalRecordType::ALL);
    for t in WalRecordType::ALL {
        assert_eq!(WalRecordType::parse(t.as_str()).unwrap(), t);
    }
    assert!(matches!(
        WalRecordType::parse("nodes"),
        Err(CanonicalError::Corrupt(_))
    ));
}

#[test]
fn round_trips_every_table() {
    let t = sample();
    assert_eq!(t.row_count(), 26);
    let bytes = encode(&t);
    let back = decode_wal_parquet(Bytes::from(bytes.clone())).unwrap();
    assert_same(&t, &back);
    assert_eq!(back.row_count(), t.row_count());
    assert_eq!(
        record_types(&bytes),
        [
            "node",
            "node",
            "uri_alias",
            "node_state",
            "node_state",
            "version",
            "version",
            "text_block",
            "text_block",
            "text_block",
            "version_state",
            "version_state",
            "passage",
            "vector",
            "vector",
            "vector",
            "edge",
            "edge",
            "edge_state",
            "mention",
            "mention_state",
            "mention_state",
            "review",
            "acl_set",
            "erasure",
            "withdrawal",
        ]
        .map(str::to_owned)
        .to_vec()
    );
}

#[test]
fn columns_hold_the_expected_values() {
    let t = sample();
    let bytes = encode(&t);
    let batch = batch_of(&bytes);
    assert_eq!(batch.num_rows(), 26);
    let seq = batch
        .column(0)
        .as_any()
        .downcast_ref::<UInt32Array>()
        .unwrap();
    assert_eq!(seq.values().to_vec(), (0..26).collect::<Vec<u32>>());
    let txs = batch
        .column(1)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert!(txs.values().iter().all(|&v| v == 9));
    let types = record_types(&bytes);
    let entity = batch
        .column(4)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    let batch_ids = strings(batch.column(2));
    let payloads = strings(batch.column(5));
    let texts = strings(batch.column(6));
    for i in 0..batch.num_rows() {
        let t = types[i].as_str();
        assert_eq!(texts[i].is_some(), t == "text_block", "{t}");
        if t == "withdrawal" {
            assert_eq!(entity.value(i), 0);
            assert_eq!(batch_ids[i].as_deref(), Some("01JOLD"));
        }
        if t == "node" || t == "edge" || t == "vector" {
            assert_eq!(batch_ids[i].as_deref(), Some(""));
        }
    }
    let tb = types.iter().position(|t| t == "text_block").unwrap();
    assert_eq!(texts[tb].as_deref(), Some("hello world"));
    assert_eq!(
        payloads[tb].as_deref(),
        Some(r#"{"block_no":0,"byte_offset":0,"version_id":10}"#)
    );
    assert_eq!(
        texts[tb + 1].as_deref(),
        Some("\u{0}\u{1F}\"\\ é 漢字 \u{1F600}\r\n\u{FEFF}")
    );
    let vs = types.iter().position(|t| t == "version_state").unwrap();
    assert_eq!(
        payloads[vs].as_deref(),
        Some(concat!(
            r#"{"acl_set_id":1,"asserted_at":null,"batch_id":"01JREQ1","correction":null,"#,
            r#""flags":0,"lifecycle":"proposed","state_note":null,"tier":"draft","tx":7,"#,
            r#""valid_from":-2147483648,"valid_to":2147483647,"version_id":10}"#
        ))
    );
    let ers = types.iter().position(|t| t == "erasure").unwrap();
    assert_eq!(entity.value(ers), u64::MAX);
    assert!(payloads[ers]
        .as_deref()
        .unwrap()
        .contains(r#""target_id":18446744073709551615"#));
    let first_vector = types.iter().position(|t| t == "vector").unwrap();
    let list = batch
        .column(8)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let v = list.value(first_vector);
    let f = v.as_any().downcast_ref::<Float32Array>().unwrap();
    assert_eq!(bits(f.values()), bits(&t.vectors["default"][0].vector));
    assert!(list.is_null(0));
}

#[test]
fn metadata_marks_a_v3_wal_file() {
    let bytes = Bytes::from(encode(&sample()));
    let kv = ParquetFormat::new().read_key_values(&bytes).unwrap();
    assert_eq!(kv["normadb.table"], "wal");
    assert_eq!(kv["normadb.schema_version"], "3");
    assert_eq!(kv["normadb.segment_id"], "00000000000000a1");
    assert_eq!(kv["normadb.db_id"], db().to_string());
    let schema = ParquetFormat::new().read_schema(&bytes).unwrap();
    check_schema(&TableKind::Wal, &schema).unwrap();
    assert_eq!(ParquetFormat::new().read_row_count(&bytes).unwrap(), 26);
}

#[test]
fn empty_entry_round_trips() {
    let empty = SegmentData::default();
    assert!(empty.is_empty());
    let bytes = encode(&empty);
    let back = decode_wal_parquet(Bytes::from(bytes.clone())).unwrap();
    assert!(back.is_empty());
    assert_eq!(back, empty);
    assert_eq!(bytes, encode(&empty));
    let mut one = SegmentData::default();
    one.vectors.insert("s".into(), Vec::new());
    let back = decode_wal_parquet(Bytes::from(encode(&one))).unwrap();
    assert!(back.vectors.is_empty());
}

#[test]
fn each_table_round_trips_alone_and_appends_to_the_others() {
    let full = sample();
    let mut singles: Vec<SegmentData> = Vec::new();
    macro_rules! single {
        ($($field:ident),*) => {
            $(singles.push(SegmentData { $field: full.$field.clone(), ..SegmentData::default() });)*
        };
    }
    single!(
        nodes,
        uri_aliases,
        node_state,
        versions,
        text_blocks,
        version_state,
        passages,
        vectors,
        edges,
        edge_state,
        mentions,
        mention_state,
        reviews,
        acl_sets,
        erasures,
        withdrawals
    );
    assert_eq!(singles.len(), 16);
    for t in &singles {
        assert!(!t.is_empty());
        let back = decode_wal_parquet(Bytes::from(encode(t))).unwrap();
        assert_same(t, &back);
    }
    let mut joined = SegmentData::default();
    for t in singles {
        joined.append(t);
    }
    assert_same(&full, &joined);
    joined.append(full.clone());
    assert_eq!(joined.row_count(), 2 * full.row_count());
}

#[test]
fn encoding_is_deterministic() {
    let t = sample();
    let a = encode(&t);
    let b = encode(&sample());
    assert_eq!(a, b);
    let back = decode_wal_parquet(Bytes::from(a.clone())).unwrap();
    assert_eq!(encode(&back), a);
    let (encoded_tx, back) = decode_wal_parquet_with_tx(Bytes::from(a.clone())).unwrap();
    assert_eq!(encoded_tx, Some(tx(9)));
    assert_same(&back, &sample());
    let other_tx = encode_wal_parquet(db(), wal_id(), tx(10), &t).unwrap();
    assert_ne!(other_tx, a);
}

#[test]
fn generic_reader_accepts_wal_files() {
    let bytes = Bytes::from(encode(&sample()));
    let batches = ParquetFormat::new().scan(&bytes, None, None).unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 26);
    let meta = ParquetFormat::load_metadata(&bytes).unwrap();
    assert_eq!(meta.num_row_groups(), 1);
}
