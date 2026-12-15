//! Write-ahead log entries `wal/<wal_id>.parquet` ([`TableKind::Wal`],
//! `normadb.schema_version = "3"`, version `"2"` still read, spec 02 §5.18).
//!
//! One file holds every row a group commit adds, across all segment tables,
//! in the frozen schema of [`wal_schema`]:
//!
//! | Column | Content |
//! |---|---|
//! | `wal_seq` | `0..N`, the row's position in the file |
//! | `tx` | the committing transaction, the same on every row |
//! | `batch_id` | the row's `batch_id` for state rows and withdrawals, `""` otherwise |
//! | `record_type` | one of [`WalRecordType`] |
//! | `entity_id` | the row's primary permanent ID (`0` for a withdrawal) |
//! | `payload_jcs` | the row's other fields as RFC 8785 canonical JSON |
//! | `text` | `text_blocks.text`, verbatim (text block rows only) |
//! | `vector_space` | the vector space (vector rows only) |
//! | `vector` | the exact IEEE-754 `float32` vector (vector rows only) |
//!
//! Rows appear in canonical table order (spec 02 §4.1): nodes, URI aliases,
//! node state, versions, text blocks, version state, passages, vectors by
//! space name, edges, edge state, mentions, mention state, reviews, ACL sets,
//! erasures and withdrawals; within a table, in the order given. Decoding
//! therefore returns exactly the [`WalTables`] that were encoded.
//!
//! # Payloads
//!
//! Every payload is an object holding every field of its row (`null` for an
//! absent optional value), except `text_blocks.text` and `vectors.vector`,
//! which have their own columns. IDs, counts, flags and days are integers
//! (`Day` as its `i32` day number), lifecycles their wire names, hashes
//! lowercase hex, spans `{version_id, byte_start, byte_len}`, sources the
//! provenance object of spec 01 §10, and attribute maps JSON objects. The
//! decoder rejects unknown or missing members and any payload that is not the
//! exact canonical encoding of the row it decodes to. Version, edge and
//! mention payloads of schema version 2 files have no `created_by` member.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, DictionaryArray, Float32Array, Float32Builder, ListArray, ListBuilder,
    RecordBatch, StringArray, StringBuilder, StringDictionaryBuilder, UInt32Array, UInt64Array,
};
use arrow::datatypes::Int8Type;
use bytes::Bytes;
use normadb_types::jcs::to_jcs_string;
use normadb_types::{
    AclSetId, Assertion, Day, DbId, EdgeId, Flags, Lifecycle, MentionId, NodeId, ReviewId,
    SegmentId, Sha256, Source, Span, TargetType, TimestampUs, Tx, VersionId,
};
use serde_json::{Map, Value};

use crate::error::{CanonicalError, Result};
use crate::format::{CanonicalFormat, FileWriteMeta};
use crate::parquet_backend::ParquetFormat;
use crate::rows::{
    AclSetRow, Attrs, EdgeRow, EdgeStateRow, ErasureRow, MentionRow, MentionStateRow, NodeRow,
    NodeStateRow, PassageRow, ReviewRow, TextBlockRow, UriAliasRow, VectorRow, VersionRow,
    VersionStateRow, WithdrawalRow,
};
use crate::schema::{
    check_erasure_target, check_schema, vector_item_field, wal_schema, CREATED_BY_COLUMN,
    SCHEMA_VERSION, SCHEMA_VERSION_KEY, SCHEMA_VERSION_V2,
};
use crate::table::{validate_space, TableKind, WAL_TABLE};

/// The most distinct vector spaces one WAL file can hold (the `int8`
/// dictionary key range).
pub const MAX_WAL_VECTOR_SPACES: usize = 128;

/// The kind of a WAL row, in canonical table order.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum WalRecordType {
    /// A `nodes` row.
    Node,
    /// A `uri_aliases` row.
    UriAlias,
    /// A `node_state` row.
    NodeState,
    /// A `versions` row.
    Version,
    /// A `text_blocks` row.
    TextBlock,
    /// A `version_state` row.
    VersionState,
    /// A `passages` row.
    Passage,
    /// A `vectors.<space>` row.
    Vector,
    /// An `edges` row.
    Edge,
    /// An `edge_state` row.
    EdgeState,
    /// A `mentions` row.
    Mention,
    /// A `mention_state` row.
    MentionState,
    /// A `reviews` row.
    Review,
    /// An `acl_sets` row.
    AclSet,
    /// An `erasures` row.
    Erasure,
    /// A `withdrawals` row.
    Withdrawal,
}

impl WalRecordType {
    /// Every record type, in canonical table order.
    pub const ALL: [Self; 16] = [
        Self::Node,
        Self::UriAlias,
        Self::NodeState,
        Self::Version,
        Self::TextBlock,
        Self::VersionState,
        Self::Passage,
        Self::Vector,
        Self::Edge,
        Self::EdgeState,
        Self::Mention,
        Self::MentionState,
        Self::Review,
        Self::AclSet,
        Self::Erasure,
        Self::Withdrawal,
    ];

    /// The `record_type` value, for example `"version_state"`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Node => "node",
            Self::UriAlias => "uri_alias",
            Self::NodeState => "node_state",
            Self::Version => "version",
            Self::TextBlock => "text_block",
            Self::VersionState => "version_state",
            Self::Passage => "passage",
            Self::Vector => "vector",
            Self::Edge => "edge",
            Self::EdgeState => "edge_state",
            Self::Mention => "mention",
            Self::MentionState => "mention_state",
            Self::Review => "review",
            Self::AclSet => "acl_set",
            Self::Erasure => "erasure",
            Self::Withdrawal => "withdrawal",
        }
    }

    /// The record type named `name`.
    ///
    /// # Errors
    ///
    /// [`CanonicalError::Corrupt`] if `name` is not a record type.
    pub fn parse(name: &str) -> Result<Self> {
        Self::ALL
            .into_iter()
            .find(|t| t.as_str() == name)
            .ok_or_else(|| CanonicalError::corrupt(format!("wal: unknown record_type {name:?}")))
    }
}

/// The rows of one WAL entry, by canonical table.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WalTables {
    /// `nodes` rows.
    pub nodes: Vec<NodeRow>,
    /// `uri_aliases` rows.
    pub uri_aliases: Vec<UriAliasRow>,
    /// `node_state` rows.
    pub node_state: Vec<NodeStateRow>,
    /// `versions` rows.
    pub versions: Vec<VersionRow>,
    /// `text_blocks` rows.
    pub text_blocks: Vec<TextBlockRow>,
    /// `version_state` rows.
    pub version_state: Vec<VersionStateRow>,
    /// `passages` rows.
    pub passages: Vec<PassageRow>,
    /// `vectors.<space>` rows, by space name.
    pub vectors: BTreeMap<String, Vec<VectorRow>>,
    /// `edges` rows.
    pub edges: Vec<EdgeRow>,
    /// `edge_state` rows.
    pub edge_state: Vec<EdgeStateRow>,
    /// `mentions` rows.
    pub mentions: Vec<MentionRow>,
    /// `mention_state` rows.
    pub mention_state: Vec<MentionStateRow>,
    /// `reviews` rows.
    pub reviews: Vec<ReviewRow>,
    /// `acl_sets` rows.
    pub acl_sets: Vec<AclSetRow>,
    /// `erasures` rows.
    pub erasures: Vec<ErasureRow>,
    /// `withdrawals` rows.
    pub withdrawals: Vec<WithdrawalRow>,
}

impl WalTables {
    /// The total number of rows, vectors included.
    #[must_use]
    pub fn row_count(&self) -> usize {
        self.nodes.len()
            + self.uri_aliases.len()
            + self.node_state.len()
            + self.versions.len()
            + self.text_blocks.len()
            + self.version_state.len()
            + self.passages.len()
            + self.vectors.values().map(Vec::len).sum::<usize>()
            + self.edges.len()
            + self.edge_state.len()
            + self.mentions.len()
            + self.mention_state.len()
            + self.reviews.len()
            + self.acl_sets.len()
            + self.erasures.len()
            + self.withdrawals.len()
    }

    /// True when the entry holds no row.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.row_count() == 0
    }
}

#[cold]
#[inline(never)]
fn corrupt(msg: impl Into<String>) -> CanonicalError {
    CanonicalError::corrupt(format!("wal: {}", msg.into()))
}

#[cold]
#[inline(never)]
fn invalid(msg: impl Into<String>) -> CanonicalError {
    CanonicalError::invalid(format!("wal: {}", msg.into()))
}

#[derive(Default)]
struct Obj(Map<String, Value>);

impl Obj {
    fn put(mut self, key: &str, v: impl Into<Value>) -> Self {
        self.0.insert(key.to_owned(), v.into());
        self
    }

    fn into_value(self) -> Value {
        Value::Object(self.0)
    }
}

fn assertion_value(a: Assertion, what: &str) -> Result<Value> {
    if !a.is_valid() {
        return Err(invalid(format!(
            "{what}: DAY_MAX is not a valid assertion day"
        )));
    }
    Ok(a.as_day().map_or(Value::Null, |d| Value::from(d.0)))
}

fn span_value(s: &Span) -> Value {
    Obj::default()
        .put("version_id", s.version_id.get())
        .put("byte_start", s.byte_start)
        .put("byte_len", s.byte_len)
        .into_value()
}

fn source_value(s: &Source) -> Value {
    Obj::default()
        .put("uri", s.uri.as_str())
        .put("locator", s.locator.as_deref())
        .put("retrieved_at", s.retrieved_at.map(|t| t.0))
        .put("sha256", s.sha256.map(|h| h.to_hex()))
        .put("producer", s.producer.as_str())
        .put("producer_version", s.producer_version.as_deref())
        .into_value()
}

fn attrs_value(a: &Attrs) -> Value {
    Value::Object(
        a.iter()
            .map(|(k, v)| (k.clone(), Value::from(v.as_str())))
            .collect(),
    )
}

fn strings_value(v: &[String]) -> Value {
    Value::Array(v.iter().map(|s| Value::from(s.as_str())).collect())
}

struct Fields {
    map: Map<String, Value>,
    what: &'static str,
}

impl Fields {
    fn new(v: Value, what: &'static str) -> Result<Self> {
        match v {
            Value::Object(map) => Ok(Self { map, what }),
            _ => Err(corrupt(format!("{what}: payload is not a JSON object"))),
        }
    }

    fn parse(payload: &str, what: &'static str) -> Result<Self> {
        let v: Value = serde_json::from_str(payload)
            .map_err(|e| corrupt(format!("{what}: payload is not JSON: {e}")))?;
        Self::new(v, what)
    }

    fn bad(&self, key: &str, expected: &str) -> CanonicalError {
        corrupt(format!("{}.{key}: expected {expected}", self.what))
    }

    fn take(&mut self, key: &str) -> Result<Value> {
        self.map
            .remove(key)
            .ok_or_else(|| corrupt(format!("{}: missing field `{key}`", self.what)))
    }

    fn u64(&mut self, key: &str) -> Result<u64> {
        let v = self.take(key)?;
        v.as_u64()
            .ok_or_else(|| self.bad(key, "an unsigned integer"))
    }

    fn opt_u64(&mut self, key: &str) -> Result<Option<u64>> {
        match self.take(key)? {
            Value::Null => Ok(None),
            v => v
                .as_u64()
                .map(Some)
                .ok_or_else(|| self.bad(key, "an unsigned integer or null")),
        }
    }

    fn u32(&mut self, key: &str) -> Result<u32> {
        let v = self.u64(key)?;
        u32::try_from(v).map_err(|_| self.bad(key, "a u32"))
    }

    fn opt_u32(&mut self, key: &str) -> Result<Option<u32>> {
        match self.opt_u64(key)? {
            None => Ok(None),
            Some(v) => u32::try_from(v)
                .map(Some)
                .map_err(|_| self.bad(key, "a u32")),
        }
    }

    fn u16(&mut self, key: &str) -> Result<u16> {
        let v = self.u64(key)?;
        u16::try_from(v).map_err(|_| self.bad(key, "a u16"))
    }

    fn u8(&mut self, key: &str) -> Result<u8> {
        let v = self.u64(key)?;
        u8::try_from(v).map_err(|_| self.bad(key, "a u8"))
    }

    fn i64_value(&self, key: &str, v: &Value) -> Result<i64> {
        v.as_i64().ok_or_else(|| self.bad(key, "an integer"))
    }

    fn day(&mut self, key: &str) -> Result<Day> {
        let v = self.take(key)?;
        let n = self.i64_value(key, &v)?;
        i32::try_from(n)
            .map(Day)
            .map_err(|_| self.bad(key, "an i32 day number"))
    }

    fn assertion(&mut self, key: &str) -> Result<Assertion> {
        match self.take(key)? {
            Value::Null => Ok(Assertion::UNKNOWN),
            v => {
                let n = self.i64_value(key, &v)?;
                i32::try_from(n)
                    .ok()
                    .and_then(|d| Assertion::try_known(Day(d)))
                    .ok_or_else(|| self.bad(key, "a non-sentinel day number or null"))
            }
        }
    }

    fn bool(&mut self, key: &str) -> Result<bool> {
        let v = self.take(key)?;
        v.as_bool().ok_or_else(|| self.bad(key, "a boolean"))
    }

    fn string(&mut self, key: &str) -> Result<String> {
        match self.take(key)? {
            Value::String(s) => Ok(s),
            _ => Err(self.bad(key, "a string")),
        }
    }

    fn opt_string(&mut self, key: &str) -> Result<Option<String>> {
        match self.take(key)? {
            Value::Null => Ok(None),
            Value::String(s) => Ok(Some(s)),
            _ => Err(self.bad(key, "a string or null")),
        }
    }

    fn lifecycle(&mut self, key: &str) -> Result<Lifecycle> {
        let s = self.string(key)?;
        Lifecycle::ALL
            .into_iter()
            .find(|l| l.as_str() == s)
            .ok_or_else(|| self.bad(key, "a lifecycle name"))
    }

    fn sha256(&mut self, key: &str) -> Result<Sha256> {
        let s = self.string(key)?;
        Sha256::from_hex(&s).map_err(|_| self.bad(key, "a SHA-256 hex string"))
    }

    fn opt_sha256(&mut self, key: &str) -> Result<Option<Sha256>> {
        match self.opt_string(key)? {
            None => Ok(None),
            Some(s) => Sha256::from_hex(&s)
                .map(Some)
                .map_err(|_| self.bad(key, "a SHA-256 hex string or null")),
        }
    }

    fn node_id(&mut self, key: &str) -> Result<NodeId> {
        let v = self.u32(key)?;
        NodeId::new(v).ok_or_else(|| self.bad(key, "a non-zero node ID"))
    }

    fn opt_node_id(&mut self, key: &str) -> Result<Option<NodeId>> {
        match self.opt_u32(key)? {
            None => Ok(None),
            Some(v) => NodeId::new(v)
                .map(Some)
                .ok_or_else(|| self.bad(key, "a non-zero node ID or null")),
        }
    }

    fn version_id(&mut self, key: &str) -> Result<VersionId> {
        let v = self.u64(key)?;
        VersionId::new(v).ok_or_else(|| self.bad(key, "a non-zero version ID"))
    }

    fn edge_id(&mut self, key: &str) -> Result<EdgeId> {
        let v = self.u64(key)?;
        EdgeId::new(v).ok_or_else(|| self.bad(key, "a non-zero edge ID"))
    }

    fn mention_id(&mut self, key: &str) -> Result<MentionId> {
        let v = self.u64(key)?;
        MentionId::new(v).ok_or_else(|| self.bad(key, "a non-zero mention ID"))
    }

    fn opt_mention_id(&mut self, key: &str) -> Result<Option<MentionId>> {
        match self.opt_u64(key)? {
            None => Ok(None),
            Some(v) => MentionId::new(v)
                .map(Some)
                .ok_or_else(|| self.bad(key, "a non-zero mention ID or null")),
        }
    }

    fn review_id(&mut self, key: &str) -> Result<ReviewId> {
        let v = self.u64(key)?;
        ReviewId::new(v).ok_or_else(|| self.bad(key, "a non-zero review ID"))
    }

    fn acl_set_id(&mut self, key: &str) -> Result<AclSetId> {
        let v = self.u32(key)?;
        AclSetId::new(v).ok_or_else(|| self.bad(key, "a non-zero ACL set ID"))
    }

    fn tx(&mut self, key: &str) -> Result<Tx> {
        let v = self.u64(key)?;
        Tx::new(v).ok_or_else(|| self.bad(key, "a non-zero tx"))
    }

    fn nested(&mut self, key: &str) -> Result<Self> {
        let v = self.take(key)?;
        Self::new(v, self.what)
    }

    fn span_of(mut self) -> Result<Span> {
        let span = Span {
            version_id: self.version_id("version_id")?,
            byte_start: self.u32("byte_start")?,
            byte_len: self.u32("byte_len")?,
        };
        self.finish()?;
        Ok(span)
    }

    fn span(&mut self, key: &str) -> Result<Span> {
        self.nested(key)?.span_of()
    }

    fn opt_span(&mut self, key: &str) -> Result<Option<Span>> {
        match self.take(key)? {
            Value::Null => Ok(None),
            v => Self::new(v, self.what)?.span_of().map(Some),
        }
    }

    fn spans(&mut self, key: &str) -> Result<Vec<Span>> {
        match self.take(key)? {
            Value::Array(items) => items
                .into_iter()
                .map(|v| Self::new(v, self.what)?.span_of())
                .collect(),
            _ => Err(self.bad(key, "an array of spans")),
        }
    }

    fn source(&mut self, key: &str) -> Result<Source> {
        let mut s = self.nested(key)?;
        let source = Source {
            uri: s.string("uri")?,
            locator: s.opt_string("locator")?,
            retrieved_at: match s.take("retrieved_at")? {
                Value::Null => None,
                v => Some(TimestampUs(s.i64_value("retrieved_at", &v)?)),
            },
            sha256: s.opt_sha256("sha256")?,
            producer: s.string("producer")?,
            producer_version: s.opt_string("producer_version")?,
        };
        s.finish()?;
        Ok(source)
    }

    fn attrs(&mut self, key: &str) -> Result<Attrs> {
        match self.take(key)? {
            Value::Object(map) => map
                .into_iter()
                .map(|(k, v)| match v {
                    Value::String(s) => Ok((k, s)),
                    _ => Err(self.bad(key, "an object of strings")),
                })
                .collect(),
            _ => Err(self.bad(key, "an object of strings")),
        }
    }

    fn strings(&mut self, key: &str) -> Result<Vec<String>> {
        match self.take(key)? {
            Value::Array(items) => items
                .into_iter()
                .map(|v| match v {
                    Value::String(s) => Ok(s),
                    _ => Err(self.bad(key, "an array of strings")),
                })
                .collect(),
            _ => Err(self.bad(key, "an array of strings")),
        }
    }

    fn finish(self) -> Result<()> {
        match self.map.keys().next() {
            None => Ok(()),
            Some(k) => Err(corrupt(format!("{}: unknown field `{k}`", self.what))),
        }
    }
}

trait WalRecord: Sized {
    const TYPE: WalRecordType;

    const HAS_CREATED_BY: bool = false;

    fn entity_id(&self) -> u64;

    fn batch_id(&self) -> &str {
        ""
    }

    fn text(&self) -> Option<&str> {
        None
    }

    fn payload(&self) -> Result<Value>;

    fn from_payload(f: &mut Fields, text: Option<String>) -> Result<Self>;
}

impl WalRecord for NodeRow {
    const TYPE: WalRecordType = WalRecordType::Node;

    fn entity_id(&self) -> u64 {
        u64::from(self.node_id.get())
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("node_id", self.node_id.get())
            .put("uri", self.uri.as_str())
            .put("kind", self.kind.as_str())
            .put("scope", self.scope.as_str())
            .put("attrs", attrs_value(&self.attrs))
            .put("created_tx", self.created_tx.get())
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            node_id: f.node_id("node_id")?,
            uri: f.string("uri")?,
            kind: f.string("kind")?,
            scope: f.string("scope")?,
            attrs: f.attrs("attrs")?,
            created_tx: f.tx("created_tx")?,
        })
    }
}

impl WalRecord for UriAliasRow {
    const TYPE: WalRecordType = WalRecordType::UriAlias;

    fn entity_id(&self) -> u64 {
        u64::from(self.node_id.get())
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("uri", self.uri.as_str())
            .put("node_id", self.node_id.get())
            .put("created_tx", self.created_tx.get())
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            uri: f.string("uri")?,
            node_id: f.node_id("node_id")?,
            created_tx: f.tx("created_tx")?,
        })
    }
}

impl WalRecord for NodeStateRow {
    const TYPE: WalRecordType = WalRecordType::NodeState;

    fn entity_id(&self) -> u64 {
        u64::from(self.node_id.get())
    }

    fn batch_id(&self) -> &str {
        &self.batch_id
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("node_id", self.node_id.get())
            .put("tx", self.tx.get())
            .put("redirect_to", self.redirect_to.map(NodeId::get))
            .put("batch_id", self.batch_id.as_str())
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            node_id: f.node_id("node_id")?,
            tx: f.tx("tx")?,
            redirect_to: f.opt_node_id("redirect_to")?,
            batch_id: f.string("batch_id")?,
        })
    }
}

impl WalRecord for VersionRow {
    const TYPE: WalRecordType = WalRecordType::Version;

    const HAS_CREATED_BY: bool = true;

    fn entity_id(&self) -> u64 {
        self.version_id.get()
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("version_id", self.version_id.get())
            .put("node_id", self.node_id.get())
            .put("variant", self.variant.as_str())
            .put("title", self.title.as_deref())
            .put("text_len", self.text_len)
            .put("text_sha256", self.text_sha256.to_hex())
            .put("attrs", attrs_value(&self.attrs))
            .put(
                "evidence",
                Value::Array(self.evidence.iter().map(span_value).collect()),
            )
            .put("source", source_value(&self.source))
            .put("void", self.void)
            .put("created_tx", self.created_tx.get())
            .put(CREATED_BY_COLUMN, self.created_by.as_deref())
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            version_id: f.version_id("version_id")?,
            node_id: f.node_id("node_id")?,
            variant: f.string("variant")?,
            title: f.opt_string("title")?,
            text_len: f.u32("text_len")?,
            text_sha256: f.sha256("text_sha256")?,
            attrs: f.attrs("attrs")?,
            evidence: f.spans("evidence")?,
            source: f.source("source")?,
            void: f.bool("void")?,
            created_tx: f.tx("created_tx")?,
            created_by: f.opt_string(CREATED_BY_COLUMN)?,
        })
    }
}

impl WalRecord for TextBlockRow {
    const TYPE: WalRecordType = WalRecordType::TextBlock;

    fn entity_id(&self) -> u64 {
        self.version_id.get()
    }

    fn text(&self) -> Option<&str> {
        Some(&self.text)
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("version_id", self.version_id.get())
            .put("block_no", self.block_no)
            .put("byte_offset", self.byte_offset)
            .into_value())
    }

    fn from_payload(f: &mut Fields, text: Option<String>) -> Result<Self> {
        Ok(Self {
            version_id: f.version_id("version_id")?,
            block_no: f.u32("block_no")?,
            byte_offset: f.u32("byte_offset")?,
            text: text.ok_or_else(|| corrupt("text_block: null text"))?,
        })
    }
}

fn item_state_payload(
    obj: Obj,
    tx: Tx,
    valid_from: Day,
    valid_to: Day,
    asserted_at: Assertion,
) -> Result<Obj> {
    Ok(obj
        .put("tx", tx.get())
        .put("valid_from", valid_from.0)
        .put("valid_to", valid_to.0)
        .put("asserted_at", assertion_value(asserted_at, "asserted_at")?))
}

impl WalRecord for VersionStateRow {
    const TYPE: WalRecordType = WalRecordType::VersionState;

    fn entity_id(&self) -> u64 {
        self.version_id.get()
    }

    fn batch_id(&self) -> &str {
        &self.batch_id
    }

    fn payload(&self) -> Result<Value> {
        let obj = Obj::default().put("version_id", self.version_id.get());
        Ok(item_state_payload(
            obj,
            self.tx,
            self.valid_from,
            self.valid_to,
            self.asserted_at,
        )?
        .put("lifecycle", self.lifecycle.as_str())
        .put("tier", self.tier.as_str())
        .put("flags", self.flags.bits())
        .put("acl_set_id", self.acl_set_id.get())
        .put("correction", self.correction.as_deref())
        .put("batch_id", self.batch_id.as_str())
        .put("state_note", self.state_note.as_deref())
        .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            version_id: f.version_id("version_id")?,
            tx: f.tx("tx")?,
            valid_from: f.day("valid_from")?,
            valid_to: f.day("valid_to")?,
            asserted_at: f.assertion("asserted_at")?,
            lifecycle: f.lifecycle("lifecycle")?,
            tier: f.string("tier")?,
            flags: Flags(f.u32("flags")?),
            acl_set_id: f.acl_set_id("acl_set_id")?,
            correction: f.opt_string("correction")?,
            batch_id: f.string("batch_id")?,
            state_note: f.opt_string("state_note")?,
        })
    }
}

impl WalRecord for PassageRow {
    const TYPE: WalRecordType = WalRecordType::Passage;

    fn entity_id(&self) -> u64 {
        self.version_id.get()
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("version_id", self.version_id.get())
            .put("seq", self.seq)
            .put("byte_start", self.byte_start)
            .put("byte_len", self.byte_len)
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            version_id: f.version_id("version_id")?,
            seq: f.u32("seq")?,
            byte_start: f.u32("byte_start")?,
            byte_len: f.u32("byte_len")?,
        })
    }
}

impl WalRecord for EdgeRow {
    const TYPE: WalRecordType = WalRecordType::Edge;

    const HAS_CREATED_BY: bool = true;

    fn entity_id(&self) -> u64 {
        self.edge_id.get()
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("edge_id", self.edge_id.get())
            .put("kind", self.kind.as_str())
            .put("src_node", self.src_node.get())
            .put("dst_node", self.dst_node.map(NodeId::get))
            .put("dst_mention", self.dst_mention.map(MentionId::get))
            .put("severity", self.severity)
            .put("evidence", self.evidence.as_ref().map(span_value))
            .put("target_span", self.target_span.as_ref().map(span_value))
            .put("attrs", attrs_value(&self.attrs))
            .put("source", source_value(&self.source))
            .put("created_tx", self.created_tx.get())
            .put(CREATED_BY_COLUMN, self.created_by.as_deref())
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            edge_id: f.edge_id("edge_id")?,
            kind: f.string("kind")?,
            src_node: f.node_id("src_node")?,
            dst_node: f.opt_node_id("dst_node")?,
            dst_mention: f.opt_mention_id("dst_mention")?,
            severity: f.u8("severity")?,
            evidence: f.opt_span("evidence")?,
            target_span: f.opt_span("target_span")?,
            attrs: f.attrs("attrs")?,
            source: f.source("source")?,
            created_tx: f.tx("created_tx")?,
            created_by: f.opt_string(CREATED_BY_COLUMN)?,
        })
    }
}

impl WalRecord for EdgeStateRow {
    const TYPE: WalRecordType = WalRecordType::EdgeState;

    fn entity_id(&self) -> u64 {
        self.edge_id.get()
    }

    fn batch_id(&self) -> &str {
        &self.batch_id
    }

    fn payload(&self) -> Result<Value> {
        let obj = Obj::default().put("edge_id", self.edge_id.get());
        Ok(item_state_payload(
            obj,
            self.tx,
            self.valid_from,
            self.valid_to,
            self.asserted_at,
        )?
        .put(
            "end_asserted_at",
            assertion_value(self.end_asserted_at, "end_asserted_at")?,
        )
        .put("lifecycle", self.lifecycle.as_str())
        .put("tier", self.tier.as_str())
        .put("flags", self.flags.bits())
        .put("acl_set_id", self.acl_set_id.get())
        .put("correction", self.correction.as_deref())
        .put("batch_id", self.batch_id.as_str())
        .put("state_note", self.state_note.as_deref())
        .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            edge_id: f.edge_id("edge_id")?,
            tx: f.tx("tx")?,
            valid_from: f.day("valid_from")?,
            valid_to: f.day("valid_to")?,
            asserted_at: f.assertion("asserted_at")?,
            end_asserted_at: f.assertion("end_asserted_at")?,
            lifecycle: f.lifecycle("lifecycle")?,
            tier: f.string("tier")?,
            flags: Flags(f.u32("flags")?),
            acl_set_id: f.acl_set_id("acl_set_id")?,
            correction: f.opt_string("correction")?,
            batch_id: f.string("batch_id")?,
            state_note: f.opt_string("state_note")?,
        })
    }
}

impl WalRecord for MentionRow {
    const TYPE: WalRecordType = WalRecordType::Mention;

    const HAS_CREATED_BY: bool = true;

    fn entity_id(&self) -> u64 {
        self.mention_id.get()
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("mention_id", self.mention_id.get())
            .put("span", span_value(&self.span))
            .put("surface", self.surface.as_str())
            .put("expected_kind", self.expected_kind.as_deref())
            .put("source", source_value(&self.source))
            .put("created_tx", self.created_tx.get())
            .put(CREATED_BY_COLUMN, self.created_by.as_deref())
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            mention_id: f.mention_id("mention_id")?,
            span: f.span("span")?,
            surface: f.string("surface")?,
            expected_kind: f.opt_string("expected_kind")?,
            source: f.source("source")?,
            created_tx: f.tx("created_tx")?,
            created_by: f.opt_string(CREATED_BY_COLUMN)?,
        })
    }
}

impl WalRecord for MentionStateRow {
    const TYPE: WalRecordType = WalRecordType::MentionState;

    fn entity_id(&self) -> u64 {
        self.mention_id.get()
    }

    fn batch_id(&self) -> &str {
        &self.batch_id
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("mention_id", self.mention_id.get())
            .put("tx", self.tx.get())
            .put("node_id", self.node_id.map(NodeId::get))
            .put("lifecycle", self.lifecycle.as_str())
            .put("confidence", self.confidence)
            .put("batch_id", self.batch_id.as_str())
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            mention_id: f.mention_id("mention_id")?,
            tx: f.tx("tx")?,
            node_id: f.opt_node_id("node_id")?,
            lifecycle: f.lifecycle("lifecycle")?,
            confidence: f.u16("confidence")?,
            batch_id: f.string("batch_id")?,
        })
    }
}

impl WalRecord for ReviewRow {
    const TYPE: WalRecordType = WalRecordType::Review;

    fn entity_id(&self) -> u64 {
        self.review_id.get()
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("review_id", self.review_id.get())
            .put("target_type", self.target_type.as_str())
            .put("target_id", self.target_id)
            .put("principal", self.principal.as_str())
            .put("principal_class", self.principal_class.as_str())
            .put("verdict", self.verdict.as_str())
            .put("tier", self.tier.as_deref())
            .put("note", self.note.as_deref())
            .put("tx", self.tx.get())
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        let review_id = f.review_id("review_id")?;
        let target_type = f.string("target_type")?;
        if !TargetType::V1.iter().any(|t| t.as_str() == target_type) {
            return Err(corrupt(format!(
                "review {review_id}: unknown target_type {target_type:?}"
            )));
        }
        Ok(Self {
            review_id,
            target_type,
            target_id: f.u64("target_id")?,
            principal: f.string("principal")?,
            principal_class: f.string("principal_class")?,
            verdict: f.string("verdict")?,
            tier: f.opt_string("tier")?,
            note: f.opt_string("note")?,
            tx: f.tx("tx")?,
        })
    }
}

fn check_sorted_distinct(labels: &[String], what: &str) -> std::result::Result<(), String> {
    if labels.windows(2).all(|w| w[0] < w[1]) {
        Ok(())
    } else {
        Err(format!("acl_set: {what} is not sorted and distinct"))
    }
}

impl WalRecord for AclSetRow {
    const TYPE: WalRecordType = WalRecordType::AclSet;

    fn entity_id(&self) -> u64 {
        u64::from(self.acl_set_id.get())
    }

    fn payload(&self) -> Result<Value> {
        check_sorted_distinct(&self.allow, "allow").map_err(invalid)?;
        check_sorted_distinct(&self.deny, "deny").map_err(invalid)?;
        Ok(Obj::default()
            .put("acl_set_id", self.acl_set_id.get())
            .put("allow", strings_value(&self.allow))
            .put("deny", strings_value(&self.deny))
            .put("created_tx", self.created_tx.get())
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        let row = Self {
            acl_set_id: f.acl_set_id("acl_set_id")?,
            allow: f.strings("allow")?,
            deny: f.strings("deny")?,
            created_tx: f.tx("created_tx")?,
        };
        check_sorted_distinct(&row.allow, "allow").map_err(corrupt)?;
        check_sorted_distinct(&row.deny, "deny").map_err(corrupt)?;
        Ok(row)
    }
}

impl WalRecord for ErasureRow {
    const TYPE: WalRecordType = WalRecordType::Erasure;

    fn entity_id(&self) -> u64 {
        self.target_id
    }

    fn payload(&self) -> Result<Value> {
        check_erasure_target(SCHEMA_VERSION, &self.target_type)
            .map_err(|e| CanonicalError::invalid(e.to_string()))?;
        Ok(Obj::default()
            .put("target_type", self.target_type.as_str())
            .put("target_id", self.target_id)
            .put("tx", self.tx.get())
            .put("reason", self.reason.as_str())
            .put("principal", self.principal.as_str())
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        let target_type = f.string("target_type")?;
        check_erasure_target(SCHEMA_VERSION, &target_type)?;
        Ok(Self {
            target_type,
            target_id: f.u64("target_id")?,
            tx: f.tx("tx")?,
            reason: f.string("reason")?,
            principal: f.string("principal")?,
        })
    }
}

impl WalRecord for WithdrawalRow {
    const TYPE: WalRecordType = WalRecordType::Withdrawal;

    fn entity_id(&self) -> u64 {
        0
    }

    fn batch_id(&self) -> &str {
        &self.batch_id
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("batch_id", self.batch_id.as_str())
            .put("tx", self.tx.get())
            .put("principal", self.principal.as_str())
            .put("reason", self.reason.as_str())
            .put("purge", self.purge)
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            batch_id: f.string("batch_id")?,
            tx: f.tx("tx")?,
            principal: f.string("principal")?,
            reason: f.string("reason")?,
            purge: f.bool("purge")?,
        })
    }
}

fn vector_payload(row: &VectorRow) -> Value {
    Obj::default()
        .put("version_id", row.version_id.get())
        .put("seq", row.seq)
        .into_value()
}

fn jcs(v: &Value) -> Result<String> {
    Ok(to_jcs_string(v)?)
}

struct Encoder {
    tx: u64,
    seq: u32,
    wal_seq: Vec<u32>,
    txs: Vec<u64>,
    batch_id: StringBuilder,
    record_type: StringDictionaryBuilder<Int8Type>,
    entity_id: Vec<u64>,
    payload: StringBuilder,
    text: StringBuilder,
    vector_space: StringDictionaryBuilder<Int8Type>,
    vector: ListBuilder<Float32Builder>,
}

impl Encoder {
    fn new(tx: Tx, rows: usize) -> Self {
        Self {
            tx: tx.get(),
            seq: 0,
            wal_seq: Vec::with_capacity(rows),
            txs: Vec::with_capacity(rows),
            batch_id: StringBuilder::with_capacity(rows, 0),
            record_type: StringDictionaryBuilder::new(),
            entity_id: Vec::with_capacity(rows),
            payload: StringBuilder::with_capacity(rows, rows.saturating_mul(64)),
            text: StringBuilder::with_capacity(rows, 0),
            vector_space: StringDictionaryBuilder::new(),
            vector: ListBuilder::new(Float32Builder::new()).with_field(vector_item_field()),
        }
    }

    fn head(
        &mut self,
        t: WalRecordType,
        entity_id: u64,
        batch_id: &str,
        payload: &Value,
    ) -> Result<()> {
        self.wal_seq.push(self.seq);
        self.seq = self
            .seq
            .checked_add(1)
            .ok_or_else(|| invalid("more than u32::MAX rows"))?;
        self.txs.push(self.tx);
        self.batch_id.append_value(batch_id);
        self.record_type.append(t.as_str())?;
        self.entity_id.push(entity_id);
        self.payload.append_value(jcs(payload)?);
        Ok(())
    }

    fn push<R: WalRecord>(&mut self, rows: &[R]) -> Result<()> {
        for r in rows {
            self.head(R::TYPE, r.entity_id(), r.batch_id(), &r.payload()?)?;
            self.text.append_option(r.text());
            self.vector_space.append_null();
            self.vector.append_null();
        }
        Ok(())
    }

    fn push_vectors(&mut self, space: &str, rows: &[VectorRow]) -> Result<()> {
        validate_space(space)?;
        let dim = rows.first().map_or(0, |r| r.vector.len());
        for r in rows {
            if r.vector.is_empty() || r.vector.len() != dim {
                return Err(invalid(format!(
                    "vectors.{space}: every vector must have the same non-zero dimension"
                )));
            }
            if let Some(i) = r.vector.iter().position(|x| !x.is_finite()) {
                return Err(invalid(format!(
                    "vectors.{space}: version {} seq {} component {i} is not finite",
                    r.version_id, r.seq
                )));
            }
            self.head(
                WalRecordType::Vector,
                r.version_id.get(),
                "",
                &vector_payload(r),
            )?;
            self.text.append_null();
            self.vector_space.append(space)?;
            self.vector.values().append_slice(&r.vector);
            self.vector.append(true);
        }
        Ok(())
    }

    fn finish(mut self) -> Result<RecordBatch> {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(UInt32Array::from(self.wal_seq)),
            Arc::new(UInt64Array::from(self.txs)),
            Arc::new(self.batch_id.finish()),
            Arc::new(self.record_type.finish()),
            Arc::new(UInt64Array::from(self.entity_id)),
            Arc::new(self.payload.finish()),
            Arc::new(self.text.finish()),
            Arc::new(self.vector_space.finish()),
            Arc::new(self.vector.finish()),
        ];
        Ok(RecordBatch::try_new(wal_schema(), columns)?)
    }
}

/// Encodes one WAL entry as a canonical Parquet file (`normadb.table =
/// "wal"`, `normadb.schema_version = "3"`, the `normadb.segment_id` of
/// `wal_id` and the `normadb.db_id` of `db_id`), in the profile of spec 02
/// §8. Every row's `tx` column holds `tx`. The same input always gives the
/// same bytes.
///
/// # Errors
///
/// [`CanonicalError::InvalidInput`] if a vector space name is invalid, the
/// vectors of a space are empty or of different dimensions, a vector
/// component is not finite, an assertion day is `DAY_MAX`, an ACL set's
/// labels are not sorted and distinct, there are more than
/// [`MAX_WAL_VECTOR_SPACES`] vector spaces or more than `u32::MAX` rows; a
/// backend error if the file cannot be written.
pub fn encode_wal_parquet(
    db_id: DbId,
    wal_id: SegmentId,
    tx: Tx,
    tables: &WalTables,
) -> Result<Vec<u8>> {
    if tables.vectors.len() > MAX_WAL_VECTOR_SPACES {
        return Err(invalid(format!(
            "{} vector spaces; the limit is {MAX_WAL_VECTOR_SPACES}",
            tables.vectors.len()
        )));
    }
    let rows = tables.row_count();
    let mut e = Encoder::new(tx, rows);
    e.push(&tables.nodes)?;
    e.push(&tables.uri_aliases)?;
    e.push(&tables.node_state)?;
    e.push(&tables.versions)?;
    e.push(&tables.text_blocks)?;
    e.push(&tables.version_state)?;
    e.push(&tables.passages)?;
    for (space, vectors) in &tables.vectors {
        e.push_vectors(space, vectors)?;
    }
    e.push(&tables.edges)?;
    e.push(&tables.edge_state)?;
    e.push(&tables.mentions)?;
    e.push(&tables.mention_state)?;
    e.push(&tables.reviews)?;
    e.push(&tables.acl_sets)?;
    e.push(&tables.erasures)?;
    e.push(&tables.withdrawals)?;
    let batch = e.finish()?;
    let meta = FileWriteMeta::segment(TableKind::Wal, wal_id, db_id);
    let batches: &[RecordBatch] = if rows == 0 {
        &[]
    } else {
        std::slice::from_ref(&batch)
    };
    let bytes = ParquetFormat::new().write_table(&meta, wal_schema(), batches)?;
    Ok(bytes.to_vec())
}

fn column<'a, T: Array + 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T> {
    batch
        .column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<T>())
        .ok_or_else(|| corrupt(format!("column `{name}` is missing or mistyped")))
}

fn dict_value<'a>(
    keys: &DictionaryArray<Int8Type>,
    values: &'a StringArray,
    i: usize,
    what: &str,
) -> Result<Option<&'a str>> {
    if keys.is_null(i) {
        return Ok(None);
    }
    let k = keys.keys().value(i);
    usize::try_from(k)
        .ok()
        .filter(|k| *k < values.len() && values.is_valid(*k))
        .map(|k| Some(values.value(k)))
        .ok_or_else(|| corrupt(format!("{what}: dictionary key {k} out of range")))
}

fn dict_values<'a>(keys: &'a DictionaryArray<Int8Type>, what: &str) -> Result<&'a StringArray> {
    keys.values()
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| corrupt(format!("{what}: dictionary values are not strings")))
}

/// Checks the key-value metadata of a WAL file; returns whether it is a
/// schema version 2 file, whose payloads lack `created_by`.
fn check_key_values(kv: &BTreeMap<String, String>) -> Result<bool> {
    let get = |k: &str| {
        kv.get(k)
            .map(String::as_str)
            .ok_or_else(|| corrupt(format!("missing key-value `{k}`")))
    };
    let table = get("normadb.table")?;
    if table != WAL_TABLE {
        return Err(corrupt(format!("normadb.table is {table:?}, not \"wal\"")));
    }
    let version = get(SCHEMA_VERSION_KEY)?;
    if version != SCHEMA_VERSION && version != SCHEMA_VERSION_V2 {
        return Err(corrupt(format!(
            "{SCHEMA_VERSION_KEY} is {version:?}, not {SCHEMA_VERSION:?} or {SCHEMA_VERSION_V2:?}"
        )));
    }
    SegmentId::from_hex(get("normadb.segment_id")?)
        .map_err(|e| corrupt(format!("normadb.segment_id: {e}")))?;
    DbId::parse(get("normadb.db_id")?).map_err(|e| corrupt(format!("normadb.db_id: {e}")))?;
    Ok(version == SCHEMA_VERSION_V2)
}

fn decode_record<R: WalRecord>(
    payload: &str,
    text: Option<String>,
    entity_id: u64,
    batch_id: &str,
    v2: bool,
) -> Result<R> {
    let what = R::TYPE.as_str();
    let has_text = text.is_some();
    if has_text != (R::TYPE == WalRecordType::TextBlock) {
        return Err(corrupt(format!(
            "{what}: text column is {}",
            if has_text { "set" } else { "null" }
        )));
    }
    let mut f = Fields::parse(payload, what)?;
    let legacy = v2 && R::HAS_CREATED_BY;
    if legacy
        && f.map
            .insert(CREATED_BY_COLUMN.to_owned(), Value::Null)
            .is_some()
    {
        return Err(corrupt(format!(
            "{what}: unknown field `{CREATED_BY_COLUMN}`"
        )));
    }
    let row = R::from_payload(&mut f, text)?;
    f.finish()?;
    if row.entity_id() != entity_id {
        return Err(corrupt(format!(
            "{what}: entity_id {entity_id} does not match the payload ({})",
            row.entity_id()
        )));
    }
    if row.batch_id() != batch_id {
        return Err(corrupt(format!(
            "{what}: batch_id column does not match the payload"
        )));
    }
    let mut canonical = row.payload().map_err(|e| corrupt(e.to_string()))?;
    if legacy {
        if let Value::Object(m) = &mut canonical {
            m.remove(CREATED_BY_COLUMN);
        }
    }
    if jcs(&canonical)? != payload {
        return Err(corrupt(format!(
            "{what}: payload is not the canonical encoding of its row"
        )));
    }
    Ok(row)
}

fn decode_vector(
    payload: &str,
    entity_id: u64,
    batch_id: &str,
    list: &ListArray,
    i: usize,
) -> Result<VectorRow> {
    if !batch_id.is_empty() {
        return Err(corrupt("vector: batch_id is not empty"));
    }
    if list.is_null(i) {
        return Err(corrupt("vector: null vector"));
    }
    let values = list.value(i);
    let floats = values
        .as_any()
        .downcast_ref::<Float32Array>()
        .ok_or_else(|| corrupt("vector: components are not float32"))?;
    if floats.null_count() != 0 {
        return Err(corrupt("vector: null component"));
    }
    let vector: Vec<f32> = floats.values().to_vec();
    if let Some(at) = vector.iter().position(|x| !x.is_finite()) {
        return Err(corrupt(format!("vector: component {at} is not finite")));
    }
    let mut f = Fields::parse(payload, "vector")?;
    let row = VectorRow {
        version_id: f.version_id("version_id")?,
        seq: f.u32("seq")?,
        vector,
    };
    f.finish()?;
    if row.version_id.get() != entity_id {
        return Err(corrupt("vector: entity_id does not match the payload"));
    }
    if jcs(&vector_payload(&row))? != payload {
        return Err(corrupt(
            "vector: payload is not the canonical encoding of its row",
        ));
    }
    Ok(row)
}

struct Cursor {
    next_seq: u32,
    tx: Option<u64>,
    last: Option<(WalRecordType, Option<String>)>,
}

impl Cursor {
    fn advance(&mut self, seq: u32, tx: u64, t: WalRecordType, space: Option<&str>) -> Result<()> {
        if seq != self.next_seq {
            return Err(corrupt(format!(
                "wal_seq {seq} where {} was expected",
                self.next_seq
            )));
        }
        self.next_seq = seq
            .checked_add(1)
            .ok_or_else(|| corrupt("wal_seq overflows u32"))?;
        if tx == 0 {
            return Err(corrupt("tx is 0"));
        }
        match self.tx {
            Some(t0) if t0 != tx => {
                return Err(corrupt(format!("tx {tx} differs from the file's tx {t0}")));
            }
            Some(_) => {}
            None => self.tx = Some(tx),
        }
        if let Some((pt, ps)) = &self.last {
            let prev = (*pt, ps.as_deref());
            if prev > (t, space) {
                return Err(corrupt(format!(
                    "row {seq} ({}) is out of canonical table order",
                    t.as_str()
                )));
            }
            if prev == (t, space) {
                return Ok(());
            }
        }
        self.last = Some((t, space.map(str::to_owned)));
        Ok(())
    }
}

fn decode_batch(
    batch: &RecordBatch,
    cur: &mut Cursor,
    out: &mut WalTables,
    v2: bool,
) -> Result<()> {
    let seq = column::<UInt32Array>(batch, "wal_seq")?;
    let txs = column::<UInt64Array>(batch, "tx")?;
    let batch_ids = column::<StringArray>(batch, "batch_id")?;
    let record_types = column::<DictionaryArray<Int8Type>>(batch, "record_type")?;
    let rt_values = dict_values(record_types, "record_type")?;
    let entity_ids = column::<UInt64Array>(batch, "entity_id")?;
    let payloads = column::<StringArray>(batch, "payload_jcs")?;
    let texts = column::<StringArray>(batch, "text")?;
    let spaces = column::<DictionaryArray<Int8Type>>(batch, "vector_space")?;
    let space_values = dict_values(spaces, "vector_space")?;
    let vectors = column::<ListArray>(batch, "vector")?;
    for i in 0..batch.num_rows() {
        if seq.is_null(i)
            || txs.is_null(i)
            || batch_ids.is_null(i)
            || entity_ids.is_null(i)
            || payloads.is_null(i)
        {
            return Err(corrupt(format!("row {i}: null in a non-null column")));
        }
        let name = dict_value(record_types, rt_values, i, "record_type")?
            .ok_or_else(|| corrupt(format!("row {i}: null record_type")))?;
        let t = WalRecordType::parse(name)?;
        let space = dict_value(spaces, space_values, i, "vector_space")?;
        if space.is_some() != (t == WalRecordType::Vector) {
            return Err(corrupt(format!(
                "row {i} ({name}): vector_space is {}",
                if space.is_some() { "set" } else { "null" }
            )));
        }
        if t != WalRecordType::Vector && vectors.is_valid(i) {
            return Err(corrupt(format!("row {i} ({name}): vector is set")));
        }
        cur.advance(seq.value(i), txs.value(i), t, space)?;
        let p = payloads.value(i);
        let e = entity_ids.value(i);
        let b = batch_ids.value(i);
        let text = texts.is_valid(i).then(|| texts.value(i).to_owned());
        match t {
            WalRecordType::Node => out.nodes.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::UriAlias => out.uri_aliases.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::NodeState => out.node_state.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::Version => out.versions.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::TextBlock => out.text_blocks.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::VersionState => {
                out.version_state.push(decode_record(p, text, e, b, v2)?);
            }
            WalRecordType::Passage => out.passages.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::Vector => {
                if text.is_some() {
                    return Err(corrupt(format!("row {i} (vector): text is set")));
                }
                let space = space.unwrap_or_default();
                validate_space(space).map_err(|e| corrupt(e.to_string()))?;
                let row = decode_vector(p, e, b, vectors, i)?;
                let rows = out.vectors.entry(space.to_owned()).or_default();
                if rows
                    .first()
                    .is_some_and(|r| r.vector.len() != row.vector.len())
                {
                    return Err(corrupt(format!(
                        "vectors.{space}: vectors of different dimensions"
                    )));
                }
                rows.push(row);
            }
            WalRecordType::Edge => out.edges.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::EdgeState => out.edge_state.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::Mention => out.mentions.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::MentionState => {
                out.mention_state.push(decode_record(p, text, e, b, v2)?);
            }
            WalRecordType::Review => out.reviews.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::AclSet => out.acl_sets.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::Erasure => out.erasures.push(decode_record(p, text, e, b, v2)?),
            WalRecordType::Withdrawal => out.withdrawals.push(decode_record(p, text, e, b, v2)?),
        }
    }
    Ok(())
}

/// Decodes and validates a WAL entry written by [`encode_wal_parquet`].
///
/// # Errors
///
/// [`CanonicalError::Corrupt`] if the file is not a `wal` table of schema
/// version 2 or 3, its schema is not [`wal_schema`], `wal_seq` is not `0..N`, the
/// rows carry different or zero `tx` values or are out of canonical table
/// order, a `record_type` is unknown, a column is set or null against its
/// record type, a vector component is not finite, or a payload is not JSON,
/// has missing, unknown or mistyped fields, or is not the canonical encoding
/// of its row; a backend error if the Parquet bytes cannot be decoded.
pub fn decode_wal_parquet(bytes: impl Into<Bytes>) -> Result<WalTables> {
    let bytes: Bytes = bytes.into();
    let format = ParquetFormat::new();
    let v2 = check_key_values(&format.read_key_values(&bytes)?)?;
    let schema = format.read_schema(&bytes)?;
    check_schema(&TableKind::Wal, &schema).map_err(|e| corrupt(e.to_string()))?;
    let mut out = WalTables::default();
    let mut cur = Cursor {
        next_seq: 0,
        tx: None,
        last: None,
    };
    for batch in format.scan(&bytes, None, None)? {
        decode_batch(&batch, &mut cur, &mut out, v2)?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int8DictionaryArray, UInt32Array};
    use arrow::compute::{concat_batches, take_record_batch};
    use normadb_types::Span;
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::KeyValue;
    use parquet::file::properties::WriterProperties;

    fn db() -> DbId {
        DbId::parse("6f1c2a44-6b0e-4f7e-9b1a-2f3d4c5b6a79").unwrap()
    }

    fn wal_id() -> SegmentId {
        SegmentId::new(0xa1).unwrap()
    }

    fn tx(n: u64) -> Tx {
        Tx::new(n).unwrap()
    }

    fn nid(n: u32) -> NodeId {
        NodeId::new(n).unwrap()
    }

    fn vid(n: u64) -> VersionId {
        VersionId::new(n).unwrap()
    }

    fn span(v: u64, s: u32, l: u32) -> Span {
        Span {
            version_id: vid(v),
            byte_start: s,
            byte_len: l,
        }
    }

    fn source(full: bool) -> Source {
        Source {
            uri: "https://example.org/a?q=\"x\"".into(),
            locator: full.then(|| "p. 3 \u{2014} ¶2".into()),
            retrieved_at: full.then_some(TimestampUs(-1_700_000_000_123_456)),
            sha256: full.then(|| Sha256::digest(b"artefact")),
            producer: "extractor\t\u{1}".into(),
            producer_version: full.then(|| "3.1".into()),
        }
    }

    fn attrs(pairs: &[(&str, &str)]) -> Attrs {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    fn sample() -> WalTables {
        let mut vectors = BTreeMap::new();
        vectors.insert(
            "default".to_owned(),
            vec![
                VectorRow {
                    version_id: vid(10),
                    seq: 0,
                    vector: vec![1.0, -0.0, f32::MIN_POSITIVE, f32::MAX],
                },
                VectorRow {
                    version_id: vid(10),
                    seq: 1,
                    vector: vec![0.1, 1e-45, -3.5, f32::MIN],
                },
            ],
        );
        vectors.insert(
            "e5-small".to_owned(),
            vec![VectorRow {
                version_id: vid(11),
                seq: 0,
                vector: vec![0.25, 0.5],
            }],
        );
        WalTables {
            nodes: vec![
                NodeRow {
                    node_id: nid(1),
                    uri: "law/ny/§ 1".into(),
                    kind: "statute".into(),
                    scope: "law".into(),
                    attrs: attrs(&[("b", "2"), ("a", "1"), ("\u{e9}", "\u{1F600}")]),
                    created_tx: tx(7),
                },
                NodeRow {
                    node_id: NodeId::MAX,
                    uri: "x".into(),
                    kind: "k".into(),
                    scope: "s".into(),
                    attrs: Attrs::new(),
                    created_tx: tx(7),
                },
            ],
            uri_aliases: vec![UriAliasRow {
                uri: "alias/1".into(),
                node_id: nid(1),
                created_tx: tx(7),
            }],
            node_state: vec![
                NodeStateRow {
                    node_id: nid(1),
                    tx: tx(7),
                    redirect_to: None,
                    batch_id: "01JREQ1".into(),
                },
                NodeStateRow {
                    node_id: nid(2),
                    tx: tx(7),
                    redirect_to: Some(nid(1)),
                    batch_id: "01JREQ1".into(),
                },
            ],
            versions: vec![
                VersionRow {
                    version_id: vid(10),
                    node_id: nid(1),
                    variant: "en".into(),
                    title: Some("Title \"quoted\"\n".into()),
                    text_len: 11,
                    text_sha256: Sha256::digest(b"hello world"),
                    attrs: attrs(&[("k", "v")]),
                    evidence: vec![span(9, 0, 3), span(9, 5, 2)],
                    source: source(true),
                    void: false,
                    created_tx: tx(7),
                    created_by: None,
                },
                VersionRow {
                    version_id: VersionId::MAX,
                    node_id: nid(2),
                    variant: String::new(),
                    title: None,
                    text_len: 0,
                    text_sha256: crate::rows::EMPTY_TEXT_SHA256,
                    attrs: Attrs::new(),
                    evidence: Vec::new(),
                    source: source(false),
                    void: true,
                    created_tx: tx(7),
                    created_by: None,
                },
            ],
            text_blocks: vec![
                TextBlockRow {
                    version_id: vid(10),
                    block_no: 0,
                    byte_offset: 0,
                    text: "hello world".into(),
                },
                TextBlockRow {
                    version_id: vid(11),
                    block_no: 0,
                    byte_offset: 0,
                    text: "\u{0}\u{1F}\"\\ é 漢字 \u{1F600}\r\n\u{FEFF}".into(),
                },
                TextBlockRow {
                    version_id: vid(12),
                    block_no: 1,
                    byte_offset: 65_536,
                    text: String::new(),
                },
            ],
            version_state: vec![
                VersionStateRow {
                    version_id: vid(10),
                    tx: tx(7),
                    valid_from: normadb_types::time::DAY_MIN,
                    valid_to: normadb_types::time::DAY_MAX,
                    asserted_at: Assertion::UNKNOWN,
                    lifecycle: Lifecycle::Proposed,
                    tier: "draft".into(),
                    flags: Flags(0),
                    acl_set_id: AclSetId::new(1).unwrap(),
                    correction: None,
                    batch_id: "01JREQ1".into(),
                    state_note: None,
                },
                VersionStateRow {
                    version_id: vid(11),
                    tx: tx(7),
                    valid_from: Day(-5),
                    valid_to: Day(20_000),
                    asserted_at: Assertion::known(Day(19_000)),
                    lifecycle: Lifecycle::Verified,
                    tier: "gold".into(),
                    flags: Flags(0xFFFF_FF01),
                    acl_set_id: AclSetId::MAX,
                    correction: Some("typo fix".into()),
                    batch_id: "01JREQ2".into(),
                    state_note: None,
                },
            ],
            passages: vec![PassageRow {
                version_id: vid(10),
                seq: 0,
                byte_start: 0,
                byte_len: 11,
            }],
            vectors,
            edges: vec![
                EdgeRow {
                    edge_id: EdgeId::new(100).unwrap(),
                    kind: "cites".into(),
                    src_node: nid(1),
                    dst_node: Some(nid(2)),
                    dst_mention: None,
                    severity: 255,
                    evidence: Some(span(10, 0, 5)),
                    target_span: None,
                    attrs: attrs(&[("w", "1")]),
                    source: source(true),
                    created_tx: tx(7),
                    created_by: None,
                },
                EdgeRow {
                    edge_id: EdgeId::MAX,
                    kind: "mentions".into(),
                    src_node: nid(2),
                    dst_node: None,
                    dst_mention: Some(MentionId::new(u64::MAX).unwrap()),
                    severity: 0,
                    evidence: None,
                    target_span: Some(span(11, 1, 1)),
                    attrs: Attrs::new(),
                    source: source(false),
                    created_tx: tx(7),
                    created_by: None,
                },
            ],
            edge_state: vec![EdgeStateRow {
                edge_id: EdgeId::new(100).unwrap(),
                tx: tx(7),
                valid_from: Day(0),
                valid_to: Day(10),
                asserted_at: Assertion::known(Day(1)),
                end_asserted_at: Assertion::known(Day(9)),
                lifecycle: Lifecycle::Retracted,
                tier: "t".into(),
                flags: Flags(1),
                acl_set_id: AclSetId::new(2).unwrap(),
                correction: None,
                batch_id: "01JREQ1".into(),
                state_note: None,
            }],
            mentions: vec![MentionRow {
                mention_id: MentionId::new(5).unwrap(),
                span: span(10, 6, 5),
                surface: "world".into(),
                expected_kind: Some("place".into()),
                source: source(false),
                created_tx: tx(7),
                created_by: None,
            }],
            mention_state: vec![
                MentionStateRow {
                    mention_id: MentionId::new(5).unwrap(),
                    tx: tx(7),
                    node_id: Some(nid(2)),
                    lifecycle: Lifecycle::Verified,
                    confidence: u16::MAX,
                    batch_id: "01JREQ1".into(),
                },
                MentionStateRow {
                    mention_id: MentionId::new(6).unwrap(),
                    tx: tx(7),
                    node_id: None,
                    lifecycle: Lifecycle::Rejected,
                    confidence: 0,
                    batch_id: String::new(),
                },
            ],
            reviews: vec![ReviewRow {
                review_id: ReviewId::new(3).unwrap(),
                target_type: "version".into(),
                target_id: 10,
                principal: "alice".into(),
                principal_class: "human".into(),
                verdict: "approve".into(),
                tier: Some("gold".into()),
                note: None,
                tx: tx(7),
            }],
            acl_sets: vec![AclSetRow {
                acl_set_id: AclSetId::new(2).unwrap(),
                allow: vec!["org:acme".into(), "public".into()],
                deny: vec!["wall:x".into()],
                created_tx: tx(7),
            }],
            erasures: vec![ErasureRow {
                target_type: "version".into(),
                target_id: u64::MAX,
                tx: tx(7),
                reason: "gdpr".into(),
                principal: "dpo".into(),
            }],
            withdrawals: vec![WithdrawalRow {
                batch_id: "01JOLD".into(),
                tx: tx(7),
                principal: "bob".into(),
                reason: "dup".into(),
                purge: true,
            }],
        }
    }

    fn bits(v: &[f32]) -> Vec<u32> {
        v.iter().map(|x| x.to_bits()).collect()
    }

    fn assert_same(a: &WalTables, b: &WalTables) {
        assert_eq!(a.nodes, b.nodes);
        assert_eq!(a.uri_aliases, b.uri_aliases);
        assert_eq!(a.node_state, b.node_state);
        assert_eq!(a.versions, b.versions);
        assert_eq!(a.text_blocks, b.text_blocks);
        assert_eq!(a.version_state, b.version_state);
        assert_eq!(a.passages, b.passages);
        assert_eq!(a.edges, b.edges);
        assert_eq!(a.edge_state, b.edge_state);
        assert_eq!(a.mentions, b.mentions);
        assert_eq!(a.mention_state, b.mention_state);
        assert_eq!(a.reviews, b.reviews);
        assert_eq!(a.acl_sets, b.acl_sets);
        assert_eq!(a.erasures, b.erasures);
        assert_eq!(a.withdrawals, b.withdrawals);
        assert_eq!(
            a.vectors.keys().collect::<Vec<_>>(),
            b.vectors.keys().collect::<Vec<_>>()
        );
        for (space, rows) in &a.vectors {
            let other = &b.vectors[space];
            assert_eq!(rows.len(), other.len());
            for (x, y) in rows.iter().zip(other) {
                assert_eq!((x.version_id, x.seq), (y.version_id, y.seq));
                assert_eq!(bits(&x.vector), bits(&y.vector));
            }
        }
    }

    fn encode(t: &WalTables) -> Vec<u8> {
        encode_wal_parquet(db(), wal_id(), tx(9), t).unwrap()
    }

    fn batch_of(bytes: &[u8]) -> RecordBatch {
        let b = Bytes::copy_from_slice(bytes);
        let batches = ParquetFormat::new().scan(&b, None, None).unwrap();
        concat_batches(&wal_schema(), &batches).unwrap()
    }

    fn rewrite(bytes: &[u8], edit: impl FnOnce(&mut Vec<ArrayRef>)) -> Bytes {
        let batch = batch_of(bytes);
        let mut cols = batch.columns().to_vec();
        edit(&mut cols);
        let batch = RecordBatch::try_new(wal_schema(), cols).unwrap();
        let meta = FileWriteMeta::segment(TableKind::Wal, wal_id(), db());
        ParquetFormat::new()
            .write_table(&meta, wal_schema(), &[batch])
            .unwrap()
    }

    fn strings(col: &ArrayRef) -> Vec<Option<String>> {
        let a = col.as_any().downcast_ref::<StringArray>().unwrap();
        (0..a.len())
            .map(|i| a.is_valid(i).then(|| a.value(i).to_owned()))
            .collect()
    }

    fn with_payload(bytes: &[u8], row: usize, f: impl Fn(&str) -> String) -> Bytes {
        rewrite(bytes, |cols| {
            let mut p = strings(&cols[5]);
            p[row] = Some(f(p[row].as_deref().unwrap()));
            cols[5] = Arc::new(StringArray::from(p));
        })
    }

    fn record_types(bytes: &[u8]) -> Vec<String> {
        let batch = batch_of(bytes);
        let d = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int8DictionaryArray>()
            .unwrap();
        let values = d.values().as_any().downcast_ref::<StringArray>().unwrap();
        d.keys()
            .iter()
            .map(|k| {
                values
                    .value(usize::try_from(k.unwrap()).unwrap())
                    .to_owned()
            })
            .collect()
    }

    fn assert_corrupt(bytes: Bytes, needle: &str) {
        match decode_wal_parquet(bytes) {
            Err(CanonicalError::Corrupt(m)) => assert!(m.contains(needle), "{m}"),
            other => panic!("expected corrupt containing {needle:?}, got {other:?}"),
        }
    }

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
        let empty = WalTables::default();
        assert!(empty.is_empty());
        let bytes = encode(&empty);
        let back = decode_wal_parquet(Bytes::from(bytes.clone())).unwrap();
        assert!(back.is_empty());
        assert_eq!(back, empty);
        assert_eq!(bytes, encode(&empty));
        let mut one = WalTables::default();
        one.vectors.insert("s".into(), Vec::new());
        let back = decode_wal_parquet(Bytes::from(encode(&one))).unwrap();
        assert!(back.vectors.is_empty());
    }

    #[test]
    fn each_table_round_trips_alone() {
        let full = sample();
        let mut singles: Vec<WalTables> = Vec::new();
        macro_rules! single {
            ($($field:ident),*) => {
                $(singles.push(WalTables { $field: full.$field.clone(), ..WalTables::default() });)*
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
    }

    #[test]
    fn encoding_is_deterministic() {
        let t = sample();
        let a = encode(&t);
        let b = encode(&sample());
        assert_eq!(a, b);
        let back = decode_wal_parquet(Bytes::from(a.clone())).unwrap();
        assert_eq!(encode(&back), a);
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
            "not JSON",
        );
        assert_corrupt(
            with_payload(&bytes, 0, |p| format!("{},\"zzz\":1}}", &p[..p.len() - 1])),
            "unknown field `zzz`",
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
            "expected",
        );
        assert_corrupt(
            with_payload(&bytes, 0, |p| p.replace("\"node_id\":1", "\"node_id\":0")),
            "non-zero",
        );
        assert_corrupt(
            with_payload(&bytes, 0, |_| "[]".to_owned()),
            "not a JSON object",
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
            "missing field `locator`",
        );
        let st = record_types(&bytes)
            .iter()
            .position(|t| t == "version_state")
            .unwrap();
        assert_corrupt(
            with_payload(&bytes, st, |p| p.replace("\"proposed\"", "\"pending\"")),
            "lifecycle",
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

    fn raw_batch_file(batch: &RecordBatch, kv: &[(&str, &str)]) -> Bytes {
        let props = WriterProperties::builder()
            .set_key_value_metadata(Some(
                kv.iter()
                    .map(|(k, v)| KeyValue::new((*k).to_owned(), (*v).to_owned()))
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
        let dbs = db().to_string();
        let kv = |version| {
            [
                ("normadb.table", "wal"),
                ("normadb.schema_version", version),
                ("normadb.segment_id", "00000000000000a1"),
                ("normadb.db_id", dbs.as_str()),
            ]
        };
        let mut legacy = t.clone();
        legacy.versions[0].created_by = None;
        legacy.edges[0].created_by = None;
        let back = decode_wal_parquet(raw_batch_file(&v2, &kv("2"))).unwrap();
        assert_same(&legacy, &back);
        assert!(back.versions.iter().all(|r| r.created_by.is_none()));
        assert!(matches!(
            decode_wal_parquet(raw_batch_file(&v2, &kv("3"))),
            Err(CanonicalError::Corrupt(_))
        ));
        assert!(matches!(
            decode_wal_parquet(raw_batch_file(&v3, &kv("2"))),
            Err(CanonicalError::Corrupt(_))
        ));
        assert_same(
            &t,
            &decode_wal_parquet(raw_batch_file(&v3, &kv("3"))).unwrap(),
        );
    }
}
