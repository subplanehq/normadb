//! The three upload encodings of spec 08 §6.1 parse to the same rows.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, Date32Array, DictionaryArray, Float32Builder, ListBuilder, MapBuilder,
    RecordBatch, StringArray, StringBuilder, StructArray, UInt32Array, UInt8Array,
};
use arrow::datatypes::{DataType, Field, Int32Type};
use normadb_types::{BatchId, Day, Lifecycle};
use normadb_write::build::staging::{
    parse_arrow_stream, parse_ndjson, parse_parquet, parse_upload, CONTENT_TYPE_ARROW_STREAM,
    CONTENT_TYPE_NDJSON, CONTENT_TYPE_PARQUET,
};
use normadb_write::build::{
    BatchMetadata, InputEdge, InputNode, InputPassage, InputTable, InputVersion, ItemRef,
    StagedBatch,
};

fn ipc(batch: &RecordBatch) -> Vec<u8> {
    let mut buf = Vec::new();
    {
        let mut w = arrow::ipc::writer::StreamWriter::try_new(&mut buf, &batch.schema()).unwrap();
        w.write(batch).unwrap();
        w.finish().unwrap();
    }
    buf
}

fn parquet(batch: &RecordBatch) -> Vec<u8> {
    let mut buf = Vec::new();
    {
        let mut w = parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
        w.write(batch).unwrap();
        w.close().unwrap();
    }
    buf
}

fn string_map(rows: &[&[(&str, &str)]]) -> ArrayRef {
    let mut b = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    for row in rows {
        for (k, v) in *row {
            b.keys().append_value(k);
            b.values().append_value(v);
        }
        b.append(true).unwrap();
    }
    Arc::new(b.finish())
}

fn nodes_batch() -> RecordBatch {
    let kinds: DictionaryArray<Int32Type> = vec!["statute_section", "judgment", "statute_section"]
        .into_iter()
        .collect();
    let mut aliases = ListBuilder::new(StringBuilder::new());
    aliases.values().append_value("urn:a");
    aliases.values().append_value("urn:b");
    aliases.append(true);
    aliases.append(false);
    aliases.append(true);
    RecordBatch::try_from_iter(vec![
        (
            "uri",
            Arc::new(StringArray::from(vec!["/us/a", "/us/b", "/sa/c"])) as ArrayRef,
        ),
        ("kind", Arc::new(kinds) as ArrayRef),
        (
            "scope",
            Arc::new(StringArray::from(vec![Some("us"), Some("us"), None])) as ArrayRef,
        ),
        (
            "attrs",
            string_map(&[
                &[("issuer", "congress")],
                &[],
                &[("court", "x"), ("a", "b")],
            ]),
        ),
        ("aliases", Arc::new(aliases.finish()) as ArrayRef),
    ])
    .unwrap()
}

const NODES_NDJSON: &str = r#"{"uri":"/us/a","kind":"statute_section","scope":"us","attrs":{"issuer":"congress"},"aliases":["urn:a","urn:b"]}
{"uri":"/us/b","kind":"judgment","scope":"us","attrs":{}}

{"uri":"/sa/c","kind":"statute_section","attrs":{"court":"x","a":"b"},"aliases":[]}
"#;

fn utf8_field(name: &str, nullable: bool) -> Arc<Field> {
    Arc::new(Field::new(name, DataType::Utf8, nullable))
}

fn versions_batch() -> RecordBatch {
    let source = StructArray::from(vec![
        (
            utf8_field("uri", false),
            Arc::new(StringArray::from(vec!["https://x/1", "https://x/2"])) as ArrayRef,
        ),
        (
            utf8_field("producer", false),
            Arc::new(StringArray::from(vec!["ex", "ex"])) as ArrayRef,
        ),
    ]);
    let mut allow = ListBuilder::new(StringBuilder::new());
    allow.values().append_value("team:a");
    allow.append(true);
    allow.values().append_value("public");
    allow.append(true);
    let allow = allow.finish();
    let acl = StructArray::from(vec![(
        Arc::new(Field::new("allow", allow.data_type().clone(), false)),
        Arc::new(allow) as ArrayRef,
    )]);
    let mut flags = ListBuilder::new(StringBuilder::new());
    flags.values().append_value("translation");
    flags.append(true);
    flags.append(true);
    let flags = flags.finish();
    let state = StructArray::from(vec![
        (
            Arc::new(Field::new("valid_from", DataType::Date32, true)),
            Arc::new(Date32Array::from(vec![
                Day::parse_iso("2019-01-01").unwrap().0,
                Day::parse_iso("1978-06-06").unwrap().0,
            ])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("valid_to", DataType::Date32, true)),
            Arc::new(Date32Array::from(vec![
                None,
                Some(Day::parse_iso("2000-01-01").unwrap().0),
            ])) as ArrayRef,
        ),
        (
            utf8_field("lifecycle", true),
            Arc::new(StringArray::from(vec![None, Some("verified")])) as ArrayRef,
        ),
        (
            utf8_field("tier", false),
            Arc::new(StringArray::from(vec!["machine", "reviewed"])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("flags", flags.data_type().clone(), true)),
            Arc::new(flags) as ArrayRef,
        ),
        (
            Arc::new(Field::new("acl", acl.data_type().clone(), false)),
            Arc::new(acl) as ArrayRef,
        ),
    ]);
    RecordBatch::try_from_iter(vec![
        (
            "ref",
            Arc::new(StringArray::from(vec!["v1", "v2"])) as ArrayRef,
        ),
        (
            "node",
            Arc::new(StringArray::from(vec!["/us/a", "/us/b"])) as ArrayRef,
        ),
        (
            "variant",
            Arc::new(StringArray::from(vec!["en", "ar"])) as ArrayRef,
        ),
        (
            "title",
            Arc::new(StringArray::from(vec![Some("Title"), None])) as ArrayRef,
        ),
        (
            "text",
            Arc::new(StringArray::from(vec!["Hello world", "المادة 5"])) as ArrayRef,
        ),
        ("attrs", string_map(&[&[], &[("lang", "ar")]])),
        ("source", Arc::new(source) as ArrayRef),
        ("state", Arc::new(state) as ArrayRef),
    ])
    .unwrap()
}

const VERSIONS_NDJSON: &str = r#"{"ref":"v1","node":"/us/a","variant":"en","title":"Title","text":"Hello world","attrs":{},"source":{"uri":"https://x/1","producer":"ex"},"state":{"valid_from":"2019-01-01","tier":"machine","flags":["translation"],"acl":{"allow":["team:a"]}}}
{"ref":"v2","node":"/us/b","variant":"ar","text":"المادة 5","attrs":{"lang":"ar"},"source":{"uri":"https://x/2","producer":"ex"},"state":{"valid_from":"1978-06-06","valid_to":"2000-01-01","lifecycle":"verified","tier":"reviewed","flags":[],"acl":{"allow":["public"]}}}
"#;

fn passages_batch() -> RecordBatch {
    let version = StructArray::from(vec![(
        utf8_field("ref", false),
        Arc::new(StringArray::from(vec!["v1", "v1"])) as ArrayRef,
    )]);
    let mut vectors = MapBuilder::new(
        None,
        StringBuilder::new(),
        ListBuilder::new(Float32Builder::new()),
    );
    vectors.keys().append_value("default");
    for x in [0.6f32, 0.8] {
        vectors.values().values().append_value(x);
    }
    vectors.values().append(true);
    vectors.append(true).unwrap();
    vectors.append(true).unwrap();
    RecordBatch::try_from_iter(vec![
        ("version", Arc::new(version) as ArrayRef),
        ("seq", Arc::new(UInt32Array::from(vec![0, 1])) as ArrayRef),
        (
            "byte_start",
            Arc::new(UInt32Array::from(vec![0, 6])) as ArrayRef,
        ),
        (
            "byte_len",
            Arc::new(UInt32Array::from(vec![5, 5])) as ArrayRef,
        ),
        ("vectors", Arc::new(vectors.finish()) as ArrayRef),
    ])
    .unwrap()
}

const PASSAGES_NDJSON: &str = r#"{"version":{"ref":"v1"},"seq":0,"byte_start":0,"byte_len":5,"vectors":{"default":[0.6,0.8]}}
{"version":{"ref":"v1"},"seq":1,"byte_start":6,"byte_len":5}
"#;

#[test]
fn nodes_parse_identically_in_every_encoding() {
    let expected: Vec<InputNode> = parse_ndjson(NODES_NDJSON.as_bytes()).unwrap();
    assert_eq!(expected.len(), 3);
    assert_eq!(expected[0].aliases, ["urn:a", "urn:b"]);
    let batch = nodes_batch();
    let from_ipc: Vec<InputNode> = parse_arrow_stream(&ipc(&batch)).unwrap();
    let from_parquet: Vec<InputNode> = parse_parquet(&parquet(&batch)).unwrap();
    assert_eq!(from_ipc, expected);
    assert_eq!(from_parquet, expected);
    let via_ct: Vec<InputNode> = parse_upload(CONTENT_TYPE_PARQUET, &parquet(&batch)).unwrap();
    assert_eq!(via_ct, expected);
}

#[test]
fn versions_with_nested_state_parse_identically() {
    let expected: Vec<InputVersion> = parse_ndjson(VERSIONS_NDJSON.as_bytes()).unwrap();
    assert_eq!(expected[1].state.lifecycle, Lifecycle::Verified);
    assert_eq!(expected[0].state.lifecycle, Lifecycle::Proposed);
    let batch = versions_batch();
    let from_ipc: Vec<InputVersion> =
        parse_upload(CONTENT_TYPE_ARROW_STREAM, &ipc(&batch)).unwrap();
    let from_parquet: Vec<InputVersion> =
        parse_upload(CONTENT_TYPE_PARQUET, &parquet(&batch)).unwrap();
    assert_eq!(from_ipc, expected);
    assert_eq!(from_parquet, expected);
}

#[test]
fn passages_with_vectors_parse_identically() {
    let expected: Vec<InputPassage> = parse_ndjson(PASSAGES_NDJSON.as_bytes()).unwrap();
    assert_eq!(expected[0].version, ItemRef::Ref("v1".into()));
    let batch = passages_batch();
    let from_ipc: Vec<InputPassage> = parse_arrow_stream(&ipc(&batch)).unwrap();
    let from_parquet: Vec<InputPassage> = parse_parquet(&parquet(&batch)).unwrap();
    assert_eq!(from_ipc, expected);
    assert_eq!(from_parquet, expected);
    assert_eq!(from_ipc[0].vectors["default"], [0.6f32, 0.8]);
}

#[test]
fn unknown_columns_and_bad_rows_are_rejected() {
    let batch = RecordBatch::try_from_iter(vec![
        ("uri", Arc::new(StringArray::from(vec!["/a"])) as ArrayRef),
        (
            "kind",
            Arc::new(StringArray::from(vec!["court"])) as ArrayRef,
        ),
        (
            "colour",
            Arc::new(StringArray::from(vec!["red"])) as ArrayRef,
        ),
    ])
    .unwrap();
    let err = parse_arrow_stream::<InputNode>(&ipc(&batch)).unwrap_err();
    assert!(err.message().contains("colour"), "{}", err.message());
    let err = parse_ndjson::<InputNode>(b"{\"uri\":\"/a\"}\n").unwrap_err();
    assert!(err.message().contains("line 1"), "{}", err.message());
    let batch = RecordBatch::try_from_iter(vec![
        (
            "kind",
            Arc::new(StringArray::from(vec!["cites"])) as ArrayRef,
        ),
        ("src", Arc::new(StringArray::from(vec!["/a"])) as ArrayRef),
        ("dst", Arc::new(StringArray::from(vec!["/b"])) as ArrayRef),
        (
            "severity",
            Arc::new(UInt32Array::from(vec![300])) as ArrayRef,
        ),
    ])
    .unwrap();
    assert!(parse_parquet::<InputEdge>(&parquet(&batch)).is_err());
    let ok = RecordBatch::try_from_iter(vec![(
        "severity",
        Arc::new(UInt8Array::from(vec![7])) as ArrayRef,
    )])
    .unwrap();
    assert!(parse_parquet::<InputEdge>(&parquet(&ok)).is_err());
    assert!(parse_upload::<InputNode>("text/csv", b"").is_err());
    assert!(parse_arrow_stream::<InputNode>(b"not arrow").is_err());
    assert!(parse_parquet::<InputNode>(b"not parquet").is_err());
}

#[test]
fn staged_batch_appends_uploads_per_table() {
    let mut b = StagedBatch::new(BatchMetadata::new(
        BatchId::parse("01JFBATCH00000000000000009").unwrap(),
        "ex",
    ));
    assert_eq!(
        b.append_upload(
            InputTable::Nodes,
            CONTENT_TYPE_NDJSON,
            NODES_NDJSON.as_bytes()
        )
        .unwrap(),
        3
    );
    assert_eq!(
        b.append_upload(
            InputTable::Nodes,
            CONTENT_TYPE_ARROW_STREAM,
            &ipc(&nodes_batch())
        )
        .unwrap(),
        3
    );
    assert_eq!(
        b.append_upload(
            InputTable::Versions,
            CONTENT_TYPE_PARQUET,
            &parquet(&versions_batch())
        )
        .unwrap(),
        2
    );
    assert_eq!(b.nodes.len(), 6);
    assert_eq!(b.table_len(InputTable::Versions), 2);
    let round: Vec<InputNode> = parse_ndjson(&b.table_ndjson(InputTable::Nodes).unwrap()).unwrap();
    assert_eq!(round, b.nodes);
}
