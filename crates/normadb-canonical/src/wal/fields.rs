use normadb_types::jcs::to_jcs_string;
use normadb_types::{
    AclSetId, Assertion, Day, EdgeId, Lifecycle, MentionId, NodeId, ReviewId, Sha256, Source, Span,
    TimestampUs, Tx, VersionId,
};
use serde_json::{Map, Value};

use crate::error::{CanonicalError, Result};
use crate::rows::{Attrs, VectorRow};

#[cold]
#[inline(never)]
pub(super) fn corrupt(msg: impl Into<String>) -> CanonicalError {
    CanonicalError::corrupt(format!("wal: {}", msg.into()))
}

#[cold]
#[inline(never)]
pub(super) fn invalid(msg: impl Into<String>) -> CanonicalError {
    CanonicalError::invalid(format!("wal: {}", msg.into()))
}

#[derive(Default)]
pub(super) struct Obj(Map<String, Value>);

impl Obj {
    pub(super) fn put(mut self, key: &str, v: impl Into<Value>) -> Self {
        self.0.insert(key.to_owned(), v.into());
        self
    }

    pub(super) fn into_value(self) -> Value {
        Value::Object(self.0)
    }
}

pub(super) fn assertion_value(a: Assertion, what: &str) -> Result<Value> {
    if !a.is_valid() {
        return Err(invalid(format!(
            "{what}: DAY_MAX is not a valid assertion day"
        )));
    }
    Ok(a.as_day().map_or(Value::Null, |d| Value::from(d.0)))
}

pub(super) fn span_value(s: &Span) -> Value {
    Obj::default()
        .put("version_id", s.version_id.get())
        .put("byte_start", s.byte_start)
        .put("byte_len", s.byte_len)
        .into_value()
}

pub(super) fn source_value(s: &Source) -> Value {
    Obj::default()
        .put("uri", s.uri.as_str())
        .put("locator", s.locator.as_deref())
        .put("retrieved_at", s.retrieved_at.map(|t| t.0))
        .put("sha256", s.sha256.map(|h| h.to_hex()))
        .put("producer", s.producer.as_str())
        .put("producer_version", s.producer_version.as_deref())
        .into_value()
}

pub(super) fn attrs_value(a: &Attrs) -> Value {
    Value::Object(
        a.iter()
            .map(|(k, v)| (k.clone(), Value::from(v.as_str())))
            .collect(),
    )
}

pub(super) fn strings_value(v: &[String]) -> Value {
    Value::Array(v.iter().map(|s| Value::from(s.as_str())).collect())
}

pub(super) struct Fields {
    pub(super) map: Map<String, Value>,
    what: &'static str,
}

impl Fields {
    pub(super) fn new(v: Value, what: &'static str) -> Result<Self> {
        match v {
            Value::Object(map) => Ok(Self { map, what }),
            _ => Err(corrupt(format!("{what}: payload is not a JSON object"))),
        }
    }

    pub(super) fn parse(payload: &str, what: &'static str) -> Result<Self> {
        let v: Value = serde_json::from_str(payload)
            .map_err(|e| corrupt(format!("{what}: payload is not JSON: {e}")))?;
        Self::new(v, what)
    }

    pub(super) fn bad(&self, key: &str, expected: &str) -> CanonicalError {
        corrupt(format!("{}.{key}: expected {expected}", self.what))
    }

    pub(super) fn take(&mut self, key: &str) -> Result<Value> {
        self.map
            .remove(key)
            .ok_or_else(|| corrupt(format!("{}: missing field `{key}`", self.what)))
    }

    pub(super) fn u64(&mut self, key: &str) -> Result<u64> {
        let v = self.take(key)?;
        v.as_u64()
            .ok_or_else(|| self.bad(key, "an unsigned integer"))
    }

    pub(super) fn opt_u64(&mut self, key: &str) -> Result<Option<u64>> {
        match self.take(key)? {
            Value::Null => Ok(None),
            v => v
                .as_u64()
                .map(Some)
                .ok_or_else(|| self.bad(key, "an unsigned integer or null")),
        }
    }

    pub(super) fn u32(&mut self, key: &str) -> Result<u32> {
        let v = self.u64(key)?;
        u32::try_from(v).map_err(|_| self.bad(key, "a u32"))
    }

    pub(super) fn opt_u32(&mut self, key: &str) -> Result<Option<u32>> {
        match self.opt_u64(key)? {
            None => Ok(None),
            Some(v) => u32::try_from(v)
                .map(Some)
                .map_err(|_| self.bad(key, "a u32")),
        }
    }

    pub(super) fn u16(&mut self, key: &str) -> Result<u16> {
        let v = self.u64(key)?;
        u16::try_from(v).map_err(|_| self.bad(key, "a u16"))
    }

    pub(super) fn u8(&mut self, key: &str) -> Result<u8> {
        let v = self.u64(key)?;
        u8::try_from(v).map_err(|_| self.bad(key, "a u8"))
    }

    pub(super) fn i64_value(&self, key: &str, v: &Value) -> Result<i64> {
        v.as_i64().ok_or_else(|| self.bad(key, "an integer"))
    }

    pub(super) fn day(&mut self, key: &str) -> Result<Day> {
        let v = self.take(key)?;
        let n = self.i64_value(key, &v)?;
        i32::try_from(n)
            .map(Day)
            .map_err(|_| self.bad(key, "an i32 day number"))
    }

    pub(super) fn assertion(&mut self, key: &str) -> Result<Assertion> {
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

    pub(super) fn bool(&mut self, key: &str) -> Result<bool> {
        let v = self.take(key)?;
        v.as_bool().ok_or_else(|| self.bad(key, "a boolean"))
    }

    pub(super) fn string(&mut self, key: &str) -> Result<String> {
        match self.take(key)? {
            Value::String(s) => Ok(s),
            _ => Err(self.bad(key, "a string")),
        }
    }

    pub(super) fn opt_string(&mut self, key: &str) -> Result<Option<String>> {
        match self.take(key)? {
            Value::Null => Ok(None),
            Value::String(s) => Ok(Some(s)),
            _ => Err(self.bad(key, "a string or null")),
        }
    }

    pub(super) fn lifecycle(&mut self, key: &str) -> Result<Lifecycle> {
        let s = self.string(key)?;
        Lifecycle::ALL
            .into_iter()
            .find(|l| l.as_str() == s)
            .ok_or_else(|| self.bad(key, "a lifecycle name"))
    }

    pub(super) fn sha256(&mut self, key: &str) -> Result<Sha256> {
        let s = self.string(key)?;
        Sha256::from_hex(&s).map_err(|_| self.bad(key, "a SHA-256 hex string"))
    }

    pub(super) fn opt_sha256(&mut self, key: &str) -> Result<Option<Sha256>> {
        match self.opt_string(key)? {
            None => Ok(None),
            Some(s) => Sha256::from_hex(&s)
                .map(Some)
                .map_err(|_| self.bad(key, "a SHA-256 hex string or null")),
        }
    }

    pub(super) fn node_id(&mut self, key: &str) -> Result<NodeId> {
        let v = self.u32(key)?;
        NodeId::new(v).ok_or_else(|| self.bad(key, "a non-zero node ID"))
    }

    pub(super) fn opt_node_id(&mut self, key: &str) -> Result<Option<NodeId>> {
        match self.opt_u32(key)? {
            None => Ok(None),
            Some(v) => NodeId::new(v)
                .map(Some)
                .ok_or_else(|| self.bad(key, "a non-zero node ID or null")),
        }
    }

    pub(super) fn version_id(&mut self, key: &str) -> Result<VersionId> {
        let v = self.u64(key)?;
        VersionId::new(v).ok_or_else(|| self.bad(key, "a non-zero version ID"))
    }

    pub(super) fn edge_id(&mut self, key: &str) -> Result<EdgeId> {
        let v = self.u64(key)?;
        EdgeId::new(v).ok_or_else(|| self.bad(key, "a non-zero edge ID"))
    }

    pub(super) fn mention_id(&mut self, key: &str) -> Result<MentionId> {
        let v = self.u64(key)?;
        MentionId::new(v).ok_or_else(|| self.bad(key, "a non-zero mention ID"))
    }

    pub(super) fn opt_mention_id(&mut self, key: &str) -> Result<Option<MentionId>> {
        match self.opt_u64(key)? {
            None => Ok(None),
            Some(v) => MentionId::new(v)
                .map(Some)
                .ok_or_else(|| self.bad(key, "a non-zero mention ID or null")),
        }
    }

    pub(super) fn review_id(&mut self, key: &str) -> Result<ReviewId> {
        let v = self.u64(key)?;
        ReviewId::new(v).ok_or_else(|| self.bad(key, "a non-zero review ID"))
    }

    pub(super) fn acl_set_id(&mut self, key: &str) -> Result<AclSetId> {
        let v = self.u32(key)?;
        AclSetId::new(v).ok_or_else(|| self.bad(key, "a non-zero ACL set ID"))
    }

    pub(super) fn tx(&mut self, key: &str) -> Result<Tx> {
        let v = self.u64(key)?;
        Tx::new(v).ok_or_else(|| self.bad(key, "a non-zero tx"))
    }

    pub(super) fn nested(&mut self, key: &str) -> Result<Self> {
        let v = self.take(key)?;
        Self::new(v, self.what)
    }

    pub(super) fn span_of(mut self) -> Result<Span> {
        let span = Span {
            version_id: self.version_id("version_id")?,
            byte_start: self.u32("byte_start")?,
            byte_len: self.u32("byte_len")?,
        };
        self.finish()?;
        Ok(span)
    }

    pub(super) fn span(&mut self, key: &str) -> Result<Span> {
        self.nested(key)?.span_of()
    }

    pub(super) fn opt_span(&mut self, key: &str) -> Result<Option<Span>> {
        match self.take(key)? {
            Value::Null => Ok(None),
            v => Self::new(v, self.what)?.span_of().map(Some),
        }
    }

    pub(super) fn spans(&mut self, key: &str) -> Result<Vec<Span>> {
        match self.take(key)? {
            Value::Array(items) => items
                .into_iter()
                .map(|v| Self::new(v, self.what)?.span_of())
                .collect(),
            _ => Err(self.bad(key, "an array of spans")),
        }
    }

    pub(super) fn source(&mut self, key: &str) -> Result<Source> {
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

    pub(super) fn attrs(&mut self, key: &str) -> Result<Attrs> {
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

    pub(super) fn strings(&mut self, key: &str) -> Result<Vec<String>> {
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

    pub(super) fn finish(self) -> Result<()> {
        match self.map.keys().next() {
            None => Ok(()),
            Some(k) => Err(corrupt(format!("{}: unknown field `{k}`", self.what))),
        }
    }
}

pub(super) fn vector_payload(row: &VectorRow) -> Value {
    Obj::default()
        .put("version_id", row.version_id.get())
        .put("seq", row.seq)
        .into_value()
}

pub(super) fn jcs(v: &Value) -> Result<String> {
    Ok(to_jcs_string(v)?)
}
