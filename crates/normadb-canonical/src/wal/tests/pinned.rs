use std::fmt::Write as _;
use std::sync::Arc;

use arrow::array::{Array, RecordBatch, StringArray, UInt32Array, UInt64Array};
use bytes::Bytes;
use normadb_types::jcs::to_jcs_string;
use normadb_types::{Assertion, Day, Lifecycle, Sha256};
use serde_json::Value;

use crate::error::CanonicalError;
use crate::rows::{ErasureRow, NodeRow, ReviewRow, VersionStateRow, WithdrawalRow};
use crate::schema::wal_schema;
use crate::segment::SegmentData;
use crate::wal::decode_wal_parquet;

use super::validation::{raw_batch_file, wal_key_values};
use super::{attrs, batch_of, encode, nid, record_types, sample, source, strings};

fn every_variant() -> SegmentData {
    let mut t = sample();
    t.nodes.push(NodeRow {
        node_id: nid(3),
        attrs: attrs(&[("\u{E000}", "bmp"), ("\u{1F600}", "astral"), ("", "")]),
        ..t.nodes[0].clone()
    });
    t.versions[0].created_by = Some("alice".into());
    t.edges[0].created_by = Some(String::new());
    let mut mention = t.mentions[0].clone();
    mention.expected_kind = None;
    mention.source = source(true);
    mention.created_by = Some("carol".into());
    t.mentions.push(mention);
    let state = t.version_state[1].clone();
    t.version_state
        .extend(Lifecycle::ALL.into_iter().map(|lifecycle| VersionStateRow {
            lifecycle,
            asserted_at: Assertion::known(Day(i32::MIN + 1)),
            state_note: Some("checked \u{7f}".into()),
            ..state.clone()
        }));
    let mut edge_state = t.edge_state[0].clone();
    edge_state.asserted_at = Assertion::UNKNOWN;
    edge_state.end_asserted_at = Assertion::UNKNOWN;
    edge_state.correction = Some("c".into());
    edge_state.state_note = Some("n".into());
    t.edge_state.push(edge_state);
    t.reviews.push(ReviewRow {
        target_type: "mention".into(),
        tier: None,
        note: Some("seen".into()),
        ..t.reviews[0].clone()
    });
    let mut acl = t.acl_sets[0].clone();
    acl.allow.clear();
    acl.deny.clear();
    t.acl_sets.push(acl);
    let erasure = t.erasures[0].clone();
    t.erasures.extend(
        ["edge", "mention", "node", "node_attrs"].map(|target| ErasureRow {
            target_type: target.into(),
            ..erasure.clone()
        }),
    );
    t.withdrawals.push(WithdrawalRow {
        purge: false,
        ..t.withdrawals[0].clone()
    });
    t
}

fn entity_ids(batch: &RecordBatch) -> &UInt64Array {
    batch.column(4).as_any().downcast_ref().unwrap()
}

#[test]
fn records_and_file_bytes_are_pinned() {
    let tables = every_variant();
    let bytes = encode(&tables);
    let batch = batch_of(&bytes);
    let mut actual = String::new();
    let ids = strings(batch.column(2));
    let payloads = strings(batch.column(5));
    for (i, name) in record_types(&bytes).iter().enumerate() {
        writeln!(
            actual,
            "{name} {} {:?} {}",
            entity_ids(&batch).value(i),
            ids[i].as_deref().unwrap(),
            payloads[i].as_deref().unwrap()
        )
        .unwrap();
    }
    assert_eq!(actual, include_str!("pinned_records.txt"));
    assert_eq!(
        Sha256::digest(&bytes).to_hex(),
        "a3c56014e89e4cf42e3fb9647d807710963f0a832a8fae138107e389444c9953"
    );
    assert_eq!(decode_wal_parquet(Bytes::from(bytes)).unwrap(), tables);
}

const CANDIDATES: [&str; 40] = [
    "null",
    "false",
    "-9223372036854775809",
    "-9223372036854775808",
    "-2147483649",
    "-2147483648",
    "-2147483647",
    "-1",
    "0",
    "1",
    "1.5",
    "255",
    "256",
    "65535",
    "65536",
    "2147483646",
    "2147483647",
    "2147483648",
    "4294967295",
    "4294967296",
    "9223372036854775807",
    "9223372036854775808",
    "18446744073709551615",
    "18446744073709551616",
    r#""""#,
    r#""verified""#,
    r#""version""#,
    r#""node""#,
    r#""review""#,
    r#""e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855""#,
    r#""E3B0C44298FC1C149AFBF4C8996FB92427AE41E4649B934CA495991B7852B855""#,
    "[]",
    r#"["a","b"]"#,
    r#"["b","a"]"#,
    r#"["a","a"]"#,
    "[1]",
    "{}",
    r#"{"a":"b"}"#,
    r#"{"a":1}"#,
    r#"[{"byte_len":0,"byte_start":0,"version_id":0}]"#,
];

fn member_paths(value: &Value, prefix: &str, out: &mut Vec<String>) {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                let path = format!("{prefix}/{key}");
                member_paths(child, &path, out);
                out.push(path);
            }
            out.push(format!("{prefix}/unknown"));
        }
        Value::Array(items) => {
            for (i, item) in items.iter().enumerate().take(1) {
                member_paths(item, &format!("{prefix}/{i}"), out);
            }
        }
        _ => {}
    }
}

fn accepts(row: &RecordBatch, version: &str, payload: &str) -> bool {
    let mut cols = row.columns().to_vec();
    cols[0] = Arc::new(UInt32Array::from(vec![0]));
    cols[5] = Arc::new(StringArray::from(vec![payload]));
    let file = RecordBatch::try_new(wal_schema(), cols).unwrap();
    match decode_wal_parquet(raw_batch_file(&file, &wal_key_values(version))) {
        Ok(tables) => tables.row_count() == 1,
        Err(CanonicalError::Corrupt(_)) => false,
        Err(e) => panic!("{payload}: {e:?}"),
    }
}

fn with_member(payload: &Value, path: &str, member: Option<Value>) -> Value {
    let (parent, key) = path.rsplit_once('/').unwrap();
    let mut out = payload.clone();
    let object = out.pointer_mut(parent).unwrap().as_object_mut().unwrap();
    match member {
        Some(v) => object.insert(key.to_owned(), v),
        None => object.remove(key),
    };
    out
}

fn first_rows() -> Vec<(String, RecordBatch, Value)> {
    let bytes = encode(&sample());
    let batch = batch_of(&bytes);
    let payloads = strings(batch.column(5));
    let mut out: Vec<(String, RecordBatch, Value)> = Vec::new();
    for (i, name) in record_types(&bytes).into_iter().enumerate() {
        if out.last().is_none_or(|(last, ..)| *last != name) {
            let payload = serde_json::from_str(payloads[i].as_deref().unwrap()).unwrap();
            out.push((name, batch.slice(i, 1), payload));
        }
    }
    out
}

fn entity_member(record_type: &str) -> &'static str {
    match record_type {
        "node" | "uri_alias" | "node_state" => "/node_id",
        "edge" | "edge_state" => "/edge_id",
        "mention" | "mention_state" => "/mention_id",
        "review" => "/review_id",
        "acl_set" => "/acl_set_id",
        "erasure" => "/target_id",
        "withdrawal" => "",
        _ => "/version_id",
    }
}

fn with_id_columns(record_type: &str, row: &RecordBatch, payload: &Value) -> RecordBatch {
    let mut cols = row.columns().to_vec();
    let entity = payload.pointer(entity_member(record_type));
    if let Some(id) = entity.and_then(Value::as_u64) {
        cols[4] = Arc::new(UInt64Array::from(vec![id]));
    }
    if let Some(id) = payload.pointer("/batch_id").and_then(Value::as_str) {
        cols[2] = Arc::new(StringArray::from(vec![id]));
    }
    RecordBatch::try_new(wal_schema(), cols).unwrap()
}

fn decisions(version: &str, wanted: impl Fn(&str) -> bool) -> String {
    let mut out = String::new();
    for (name, row, payload) in first_rows() {
        let mut paths = Vec::new();
        member_paths(&payload, "", &mut paths);
        for path in paths.iter().filter(|p| wanted(p)) {
            write!(out, "{version} {name}{path}:").unwrap();
            for text in std::iter::once("absent").chain(CANDIDATES) {
                let member = (text != "absent").then(|| serde_json::from_str(text).unwrap());
                let edited = with_member(&payload, path, member);
                let row = with_id_columns(&name, &row, &edited);
                if accepts(&row, version, &to_jcs_string(&edited).unwrap()) {
                    write!(out, " {text}").unwrap();
                }
            }
            out.push('\n');
        }
    }
    out
}

#[test]
fn the_values_each_member_accepts_are_pinned() {
    let created_by = |path: &str| path == "/created_by";
    let actual = decisions("3", |_| true) + &decisions("2", created_by);
    assert_eq!(actual, include_str!("pinned_decisions.txt"));
}

#[test]
fn only_the_canonical_spelling_of_a_payload_is_accepted() {
    for (name, row, payload) in first_rows() {
        let text = to_jcs_string(&payload).unwrap();
        let version = if payload.get("created_by").is_some() {
            "3"
        } else {
            "2"
        };
        assert!(accepts(&row, version, &text), "{name}");
        let body = &text[1..text.len() - 1];
        let (first, rest) = body.split_once(',').unwrap();
        let nested = format!("{}{}", "[".repeat(100_000), "]".repeat(100_000));
        for bad in [
            String::new(),
            "null".to_owned(),
            "1".to_owned(),
            format!("[{text}]"),
            format!("{text} "),
            format!("{text}{text}"),
            format!("{{ {body}}}"),
            format!("{{{rest},{first}}}"),
            format!("{{{first},{body}}}"),
            format!("{{{body},{first}}}"),
            format!("{{{body},\"z\":{nested}}}"),
            format!("{{\"\\u0061{}", &text[3..]),
            nested,
        ] {
            assert!(!accepts(&row, version, &bad), "{name}: {bad:.80}");
        }
    }
}
