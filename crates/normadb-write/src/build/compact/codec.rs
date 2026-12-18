//! Compact byte encodings of snapshot keys and values.
//!
//! Values are LEB128 varints, zigzag varints for signed numbers, raw
//! length-prefixed bytes for high-cardinality strings, and [`SymbolTable`]
//! IDs for low-cardinality strings (kinds, scopes, variants, tiers, batch
//! IDs, producers, attribute keys). Keys are encoded without symbols, so a
//! key decodes on its own.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use normadb_canonical::{
    Attrs, EdgeRow, EdgeStateRow, ErasureRow, MentionRow, MentionStateRow, NodeRow, NodeStateRow,
    ReviewRow, VersionRow, VersionStateRow, WithdrawalRow,
};
use normadb_types::{
    AclSet, AclSetId, Assertion, Day, EdgeId, Flags, Lifecycle, MentionId, NodeId, ReviewId,
    SegmentId, Sha256, ShadowRecord, Source, Span, TargetType, TimestampUs, Tx, VersionId,
    VersionKey,
};

use crate::build::snapshot::{ItemEntry, Located, NodeEntry};

/// An append-only table of interned strings, shared by every encoded
/// value of one map.
#[derive(Clone, Debug, Default)]
pub struct SymbolTable {
    strings: Vec<Arc<str>>,
    index: BTreeMap<Arc<str>, u64>,
}

impl SymbolTable {
    /// The ID of `s`, interning it when new.
    pub fn intern(&mut self, s: &str) -> u64 {
        if let Some(&id) = self.index.get(s) {
            return id;
        }
        let id = u64::try_from(self.strings.len()).unwrap_or(u64::MAX);
        let shared: Arc<str> = Arc::from(s);
        self.strings.push(Arc::clone(&shared));
        self.index.insert(shared, id);
        id
    }

    /// The string of `id`.
    #[must_use]
    pub fn resolve(&self, id: u64) -> Option<&str> {
        let i = usize::try_from(id).ok()?;
        self.strings.get(i).map(|s| &**s)
    }

    pub(crate) fn symbols(&self) -> impl Iterator<Item = &str> + '_ {
        self.strings.iter().map(|s| &**s)
    }

    pub(crate) fn from_symbols(symbols: impl IntoIterator<Item = String>) -> Option<Self> {
        let mut table = Self::default();
        for (i, s) in symbols.into_iter().enumerate() {
            if table.intern(&s) != u64::try_from(i).ok()? {
                return None;
            }
        }
        Some(table)
    }

    /// The number of interned strings.
    #[must_use]
    pub fn len(&self) -> usize {
        self.strings.len()
    }

    /// Whether no string is interned.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.strings.is_empty()
    }

    /// Estimated heap bytes of the table.
    #[must_use]
    pub fn heap_bytes(&self) -> usize {
        let strings: usize = self
            .strings
            .iter()
            .map(|s| super::heap::alloc_bytes(16 + s.len()))
            .sum();
        strings
            + super::heap::alloc_bytes(self.strings.capacity() * 16)
            + super::heap::btree_bytes::<Arc<str>, u64>(self.index.len())
    }
}

/// Appends the LEB128 encoding of `v`.
#[inline]
#[expect(
    clippy::cast_possible_truncation,
    reason = "each byte keeps exactly the seven low bits it was masked to"
)]
pub fn put_var(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v & 0x7f) as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// Reads one LEB128 varint, accepting only the bytes [`put_var`] writes.
#[inline]
pub fn get_var(buf: &mut &[u8]) -> Option<u64> {
    let mut v = 0u64;
    for shift in (0..u64::BITS).step_by(7) {
        let (&b, rest) = buf.split_first()?;
        *buf = rest;
        v |= u64::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return (v >> shift == u64::from(b) && (b != 0 || shift == 0)).then_some(v);
        }
    }
    None
}

#[inline]
#[expect(
    clippy::cast_sign_loss,
    reason = "zigzag maps signed values onto u64 bit for bit"
)]
fn zig(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

#[inline]
fn unzig(v: u64) -> i64 {
    ((v >> 1) as i64) ^ -((v & 1) as i64)
}

pub(crate) fn put_raw(out: &mut Vec<u8>, s: &[u8]) {
    put_var(out, u64::try_from(s.len()).unwrap_or(u64::MAX));
    out.extend_from_slice(s);
}

fn take<'a>(buf: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    if buf.len() < n {
        return None;
    }
    let (head, rest) = buf.split_at(n);
    *buf = rest;
    Some(head)
}

pub(crate) fn get_raw<'a>(buf: &mut &'a [u8]) -> Option<&'a [u8]> {
    let n = usize::try_from(get_var(buf)?).ok()?;
    take(buf, n)
}

fn get_string(buf: &mut &[u8]) -> Option<String> {
    let b = get_raw(buf)?;
    std::str::from_utf8(b).ok().map(str::to_owned)
}

/// An encoder writing values into a buffer, interning symbols.
#[derive(Debug)]
pub struct Enc<'a> {
    out: &'a mut Vec<u8>,
    pool: &'a mut SymbolTable,
}

impl<'a> Enc<'a> {
    /// An encoder appending to `out`.
    pub fn new(out: &'a mut Vec<u8>, pool: &'a mut SymbolTable) -> Self {
        Self { out, pool }
    }

    #[inline]
    fn byte(&mut self, b: u8) {
        self.out.push(b);
    }

    #[inline]
    fn var(&mut self, v: u64) {
        put_var(self.out, v);
    }

    #[inline]
    fn int(&mut self, v: i64) {
        put_var(self.out, zig(v));
    }

    fn raw(&mut self, s: &str) {
        put_raw(self.out, s.as_bytes());
    }

    fn sym(&mut self, s: &str) {
        let id = self.pool.intern(s);
        self.var(id);
    }

    fn opt_raw(&mut self, s: Option<&str>) {
        match s {
            Some(s) => {
                self.byte(1);
                self.raw(s);
            }
            None => self.byte(0),
        }
    }

    fn opt_sym(&mut self, s: Option<&str>) {
        match s {
            Some(s) => {
                self.byte(1);
                self.sym(s);
            }
            None => self.byte(0),
        }
    }

    fn len(&mut self, n: usize) {
        self.var(u64::try_from(n).unwrap_or(u64::MAX));
    }

    fn opt<T: Codec>(&mut self, v: Option<&T>) {
        match v {
            Some(v) => {
                self.byte(1);
                v.encode(self);
            }
            None => self.byte(0),
        }
    }

    fn seq<T: Codec>(&mut self, items: &[T]) {
        self.len(items.len());
        for i in items {
            i.encode(self);
        }
    }
}

/// A decoder reading values from a buffer, resolving symbols.
#[derive(Debug)]
pub struct Dec<'a> {
    buf: &'a [u8],
    pool: &'a SymbolTable,
}

impl<'a> Dec<'a> {
    /// A decoder over `buf`.
    #[must_use]
    pub fn new(buf: &'a [u8], pool: &'a SymbolTable) -> Self {
        Self { buf, pool }
    }

    #[inline]
    fn byte(&mut self) -> Option<u8> {
        let (&b, rest) = self.buf.split_first()?;
        self.buf = rest;
        Some(b)
    }

    #[inline]
    fn var(&mut self) -> Option<u64> {
        get_var(&mut self.buf)
    }

    #[inline]
    fn int(&mut self) -> Option<i64> {
        self.var().map(unzig)
    }

    fn i32(&mut self) -> Option<i32> {
        i32::try_from(self.int()?).ok()
    }

    fn u32(&mut self) -> Option<u32> {
        u32::try_from(self.var()?).ok()
    }

    fn raw(&mut self) -> Option<String> {
        get_string(&mut self.buf)
    }

    fn sym(&mut self) -> Option<String> {
        let id = self.var()?;
        self.pool.resolve(id).map(str::to_owned)
    }

    fn flag(&mut self) -> Option<bool> {
        match self.byte()? {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }
    }

    fn opt_raw(&mut self) -> Option<Option<String>> {
        if self.flag()? {
            self.raw().map(Some)
        } else {
            Some(None)
        }
    }

    fn opt_sym(&mut self) -> Option<Option<String>> {
        if self.flag()? {
            self.sym().map(Some)
        } else {
            Some(None)
        }
    }

    fn len(&mut self) -> Option<usize> {
        usize::try_from(self.var()?).ok()
    }

    fn opt<T: Codec>(&mut self) -> Option<Option<T>> {
        if self.flag()? {
            T::decode(self).map(Some)
        } else {
            Some(None)
        }
    }

    fn seq<T: Codec>(&mut self) -> Option<Vec<T>> {
        let n = self.len()?;
        let mut out = Vec::with_capacity(n.min(self.buf.len()));
        for _ in 0..n {
            out.push(T::decode(self)?);
        }
        Some(out)
    }
}

/// A value stored in compact form.
pub trait Codec: Sized {
    /// Appends the encoding of `self`.
    fn encode(&self, e: &mut Enc<'_>);
    /// Reads one value (`None` on malformed input).
    fn decode(d: &mut Dec<'_>) -> Option<Self>;
}

/// A map key stored in compact form, with no symbol table.
pub trait KeyCodec: Ord + Clone + Probe {
    /// Whether keys of this type are dense IDs, stored by position.
    const DENSE: bool;
    /// The dense index of the key, when keys of this type are dense IDs.
    fn dense_index(&self) -> Option<u64>;
    /// The key at a dense index.
    fn from_dense(index: u64) -> Option<Self>;
    /// Appends the encoding of `self`.
    fn encode_key(&self, out: &mut Vec<u8>);
    /// Reads one key.
    fn decode_key(buf: &mut &[u8]) -> Option<Self>;
}

/// A borrowed form a map can be probed with.
pub trait Probe: Ord {
    /// The dense index of the key, when keys of this type are dense IDs.
    fn probe_index(&self) -> Option<u64>;
}

macro_rules! dense_id {
    ($t:ty, $raw:ty) => {
        impl Probe for $t {
            #[inline]
            fn probe_index(&self) -> Option<u64> {
                Some(u64::from(self.get()))
            }
        }
        impl KeyCodec for $t {
            const DENSE: bool = true;
            #[inline]
            fn dense_index(&self) -> Option<u64> {
                Some(u64::from(self.get()))
            }
            #[inline]
            fn from_dense(index: u64) -> Option<Self> {
                <$t>::new(<$raw>::try_from(index).ok()?)
            }
            fn encode_key(&self, out: &mut Vec<u8>) {
                put_var(out, u64::from(self.get()));
            }
            fn decode_key(buf: &mut &[u8]) -> Option<Self> {
                <$t>::new(<$raw>::try_from(get_var(buf)?).ok()?)
            }
        }
    };
}

dense_id!(NodeId, u32);
dense_id!(VersionId, u64);
dense_id!(EdgeId, u64);
dense_id!(MentionId, u64);

macro_rules! sparse_key {
    ($t:ty) => {
        impl Probe for $t {
            #[inline]
            fn probe_index(&self) -> Option<u64> {
                None
            }
        }
    };
}

sparse_key!(str);
sparse_key!(String);
sparse_key!(SegmentId);
sparse_key!(AclSetId);
sparse_key!(AclSet);
sparse_key!(VersionKey);
sparse_key!((TargetType, u64));

impl KeyCodec for String {
    const DENSE: bool = false;
    fn dense_index(&self) -> Option<u64> {
        None
    }
    fn from_dense(_: u64) -> Option<Self> {
        None
    }
    fn encode_key(&self, out: &mut Vec<u8>) {
        put_raw(out, self.as_bytes());
    }
    fn decode_key(buf: &mut &[u8]) -> Option<Self> {
        get_string(buf)
    }
}

impl KeyCodec for SegmentId {
    const DENSE: bool = false;
    fn dense_index(&self) -> Option<u64> {
        None
    }
    fn from_dense(_: u64) -> Option<Self> {
        None
    }
    fn encode_key(&self, out: &mut Vec<u8>) {
        put_var(out, self.get());
    }
    fn decode_key(buf: &mut &[u8]) -> Option<Self> {
        Self::new(get_var(buf)?)
    }
}

impl KeyCodec for AclSetId {
    const DENSE: bool = false;
    fn dense_index(&self) -> Option<u64> {
        None
    }
    fn from_dense(_: u64) -> Option<Self> {
        None
    }
    fn encode_key(&self, out: &mut Vec<u8>) {
        put_var(out, u64::from(self.get()));
    }
    fn decode_key(buf: &mut &[u8]) -> Option<Self> {
        Self::new(u32::try_from(get_var(buf)?).ok()?)
    }
}

fn put_labels(out: &mut Vec<u8>, labels: &[String]) {
    put_var(out, u64::try_from(labels.len()).unwrap_or(u64::MAX));
    for l in labels {
        put_raw(out, l.as_bytes());
    }
}

fn get_labels(buf: &mut &[u8]) -> Option<Vec<String>> {
    let n = usize::try_from(get_var(buf)?).ok()?;
    let mut out = Vec::with_capacity(n.min(buf.len()));
    for _ in 0..n {
        out.push(get_string(buf)?);
    }
    Some(out)
}

impl KeyCodec for AclSet {
    const DENSE: bool = false;
    fn dense_index(&self) -> Option<u64> {
        None
    }
    fn from_dense(_: u64) -> Option<Self> {
        None
    }
    fn encode_key(&self, out: &mut Vec<u8>) {
        put_labels(out, self.allow());
        put_labels(out, self.deny());
    }
    fn decode_key(buf: &mut &[u8]) -> Option<Self> {
        let allow = get_labels(buf)?;
        let deny = get_labels(buf)?;
        Self::new(allow, deny).ok()
    }
}

impl KeyCodec for VersionKey {
    const DENSE: bool = false;
    fn dense_index(&self) -> Option<u64> {
        None
    }
    fn from_dense(_: u64) -> Option<Self> {
        None
    }
    fn encode_key(&self, out: &mut Vec<u8>) {
        put_var(out, u64::from(self.node_id.get()));
        put_raw(out, self.variant.as_bytes());
    }
    fn decode_key(buf: &mut &[u8]) -> Option<Self> {
        let node = NodeId::new(u32::try_from(get_var(buf)?).ok()?)?;
        Some(Self::new(node, get_string(buf)?))
    }
}

fn target_code(t: TargetType) -> u8 {
    match t {
        TargetType::Version => 0,
        TargetType::Edge => 1,
        TargetType::Mention => 2,
        TargetType::Node => 3,
        TargetType::NodeAttrs => 4,
    }
}

fn target_of(code: u8) -> Option<TargetType> {
    match code {
        0 => Some(TargetType::Version),
        1 => Some(TargetType::Edge),
        2 => Some(TargetType::Mention),
        3 => Some(TargetType::Node),
        4 => Some(TargetType::NodeAttrs),
        _ => None,
    }
}

impl KeyCodec for (TargetType, u64) {
    const DENSE: bool = false;
    fn dense_index(&self) -> Option<u64> {
        None
    }
    fn from_dense(_: u64) -> Option<Self> {
        None
    }
    fn encode_key(&self, out: &mut Vec<u8>) {
        out.push(target_code(self.0));
        put_var(out, self.1);
    }
    fn decode_key(buf: &mut &[u8]) -> Option<Self> {
        let (&code, rest) = buf.split_first()?;
        *buf = rest;
        Some((target_of(code)?, get_var(buf)?))
    }
}

macro_rules! id_value {
    ($t:ty, $raw:ty) => {
        impl Codec for $t {
            #[inline]
            fn encode(&self, e: &mut Enc<'_>) {
                e.var(u64::from(self.get()));
            }
            #[inline]
            fn decode(d: &mut Dec<'_>) -> Option<Self> {
                <$t>::new(<$raw>::try_from(d.var()?).ok()?)
            }
        }
    };
}

id_value!(NodeId, u32);
id_value!(VersionId, u64);
id_value!(EdgeId, u64);
id_value!(MentionId, u64);
id_value!(ReviewId, u64);
id_value!(AclSetId, u32);
id_value!(Tx, u64);
id_value!(SegmentId, u64);

impl Codec for String {
    fn encode(&self, e: &mut Enc<'_>) {
        e.sym(self);
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        d.sym()
    }
}

impl Codec for Day {
    fn encode(&self, e: &mut Enc<'_>) {
        e.int(i64::from(self.0));
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        d.i32().map(Day)
    }
}

impl Codec for Assertion {
    fn encode(&self, e: &mut Enc<'_>) {
        e.int(i64::from(self.raw()));
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        d.i32().map(Self::from_raw)
    }
}

impl Codec for Lifecycle {
    fn encode(&self, e: &mut Enc<'_>) {
        e.byte(self.as_u8());
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        Self::from_u8(d.byte()?).ok()
    }
}

impl Codec for Flags {
    fn encode(&self, e: &mut Enc<'_>) {
        e.var(u64::from(self.0));
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        d.u32().map(Flags)
    }
}

impl Codec for Sha256 {
    fn encode(&self, e: &mut Enc<'_>) {
        e.out.extend_from_slice(&self.0);
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        let b = take(&mut d.buf, 32)?;
        <[u8; 32]>::try_from(b).ok().map(Sha256)
    }
}

impl Codec for Span {
    fn encode(&self, e: &mut Enc<'_>) {
        e.var(self.version_id.get());
        e.var(u64::from(self.byte_start));
        e.var(u64::from(self.byte_len));
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        let v = VersionId::new(d.var()?)?;
        Some(Self::new(v, d.u32()?, d.u32()?))
    }
}

impl Codec for TimestampUs {
    fn encode(&self, e: &mut Enc<'_>) {
        e.int(self.0);
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        d.int().map(TimestampUs)
    }
}

impl Codec for Source {
    fn encode(&self, e: &mut Enc<'_>) {
        e.raw(&self.uri);
        e.opt_raw(self.locator.as_deref());
        e.opt(self.retrieved_at.as_ref());
        e.opt(self.sha256.as_ref());
        e.sym(&self.producer);
        e.opt_sym(self.producer_version.as_deref());
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        Some(Self {
            uri: d.raw()?,
            locator: d.opt_raw()?,
            retrieved_at: d.opt()?,
            sha256: d.opt()?,
            producer: d.sym()?,
            producer_version: d.opt_sym()?,
        })
    }
}

fn enc_attrs(e: &mut Enc<'_>, attrs: &Attrs) {
    e.len(attrs.len());
    for (k, v) in attrs {
        e.sym(k);
        e.raw(v);
    }
}

fn dec_attrs(d: &mut Dec<'_>) -> Option<Attrs> {
    let n = d.len()?;
    let mut out = Attrs::new();
    for _ in 0..n {
        let k = d.sym()?;
        out.insert(k, d.raw()?);
    }
    Some(out)
}

impl Codec for NodeRow {
    fn encode(&self, e: &mut Enc<'_>) {
        self.node_id.encode(e);
        e.raw(&self.uri);
        e.sym(&self.kind);
        e.sym(&self.scope);
        enc_attrs(e, &self.attrs);
        self.created_tx.encode(e);
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        Some(Self {
            node_id: Codec::decode(d)?,
            uri: d.raw()?,
            kind: d.sym()?,
            scope: d.sym()?,
            attrs: dec_attrs(d)?,
            created_tx: Codec::decode(d)?,
        })
    }
}

impl Codec for NodeStateRow {
    fn encode(&self, e: &mut Enc<'_>) {
        self.node_id.encode(e);
        self.tx.encode(e);
        e.opt(self.redirect_to.as_ref());
        e.sym(&self.batch_id);
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        Some(Self {
            node_id: Codec::decode(d)?,
            tx: Codec::decode(d)?,
            redirect_to: d.opt()?,
            batch_id: d.sym()?,
        })
    }
}

impl Codec for VersionRow {
    fn encode(&self, e: &mut Enc<'_>) {
        self.version_id.encode(e);
        self.node_id.encode(e);
        e.sym(&self.variant);
        e.opt_raw(self.title.as_deref());
        e.var(u64::from(self.text_len));
        self.text_sha256.encode(e);
        enc_attrs(e, &self.attrs);
        e.seq(&self.evidence);
        self.source.encode(e);
        e.byte(u8::from(self.void));
        self.created_tx.encode(e);
        e.opt_sym(self.created_by.as_deref());
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        Some(Self {
            version_id: Codec::decode(d)?,
            node_id: Codec::decode(d)?,
            variant: d.sym()?,
            title: d.opt_raw()?,
            text_len: d.u32()?,
            text_sha256: Codec::decode(d)?,
            attrs: dec_attrs(d)?,
            evidence: d.seq()?,
            source: Codec::decode(d)?,
            void: d.flag()?,
            created_tx: Codec::decode(d)?,
            created_by: d.opt_sym()?,
        })
    }
}

impl Codec for VersionStateRow {
    fn encode(&self, e: &mut Enc<'_>) {
        self.version_id.encode(e);
        self.tx.encode(e);
        self.valid_from.encode(e);
        self.valid_to.encode(e);
        self.asserted_at.encode(e);
        self.lifecycle.encode(e);
        e.sym(&self.tier);
        self.flags.encode(e);
        self.acl_set_id.encode(e);
        e.opt_raw(self.correction.as_deref());
        e.sym(&self.batch_id);
        e.opt_raw(self.state_note.as_deref());
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        Some(Self {
            version_id: Codec::decode(d)?,
            tx: Codec::decode(d)?,
            valid_from: Codec::decode(d)?,
            valid_to: Codec::decode(d)?,
            asserted_at: Codec::decode(d)?,
            lifecycle: Codec::decode(d)?,
            tier: d.sym()?,
            flags: Codec::decode(d)?,
            acl_set_id: Codec::decode(d)?,
            correction: d.opt_raw()?,
            batch_id: d.sym()?,
            state_note: d.opt_raw()?,
        })
    }
}

impl Codec for EdgeRow {
    fn encode(&self, e: &mut Enc<'_>) {
        self.edge_id.encode(e);
        e.sym(&self.kind);
        self.src_node.encode(e);
        e.opt(self.dst_node.as_ref());
        e.opt(self.dst_mention.as_ref());
        e.byte(self.severity);
        e.opt(self.evidence.as_ref());
        e.opt(self.target_span.as_ref());
        enc_attrs(e, &self.attrs);
        self.source.encode(e);
        self.created_tx.encode(e);
        e.opt_sym(self.created_by.as_deref());
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        Some(Self {
            edge_id: Codec::decode(d)?,
            kind: d.sym()?,
            src_node: Codec::decode(d)?,
            dst_node: d.opt()?,
            dst_mention: d.opt()?,
            severity: d.byte()?,
            evidence: d.opt()?,
            target_span: d.opt()?,
            attrs: dec_attrs(d)?,
            source: Codec::decode(d)?,
            created_tx: Codec::decode(d)?,
            created_by: d.opt_sym()?,
        })
    }
}

impl Codec for EdgeStateRow {
    fn encode(&self, e: &mut Enc<'_>) {
        self.edge_id.encode(e);
        self.tx.encode(e);
        self.valid_from.encode(e);
        self.valid_to.encode(e);
        self.asserted_at.encode(e);
        self.end_asserted_at.encode(e);
        self.lifecycle.encode(e);
        e.sym(&self.tier);
        self.flags.encode(e);
        self.acl_set_id.encode(e);
        e.opt_raw(self.correction.as_deref());
        e.sym(&self.batch_id);
        e.opt_raw(self.state_note.as_deref());
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        Some(Self {
            edge_id: Codec::decode(d)?,
            tx: Codec::decode(d)?,
            valid_from: Codec::decode(d)?,
            valid_to: Codec::decode(d)?,
            asserted_at: Codec::decode(d)?,
            end_asserted_at: Codec::decode(d)?,
            lifecycle: Codec::decode(d)?,
            tier: d.sym()?,
            flags: Codec::decode(d)?,
            acl_set_id: Codec::decode(d)?,
            correction: d.opt_raw()?,
            batch_id: d.sym()?,
            state_note: d.opt_raw()?,
        })
    }
}

impl Codec for MentionRow {
    fn encode(&self, e: &mut Enc<'_>) {
        self.mention_id.encode(e);
        self.span.encode(e);
        e.raw(&self.surface);
        e.opt_sym(self.expected_kind.as_deref());
        self.source.encode(e);
        self.created_tx.encode(e);
        e.opt_sym(self.created_by.as_deref());
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        Some(Self {
            mention_id: Codec::decode(d)?,
            span: Codec::decode(d)?,
            surface: d.raw()?,
            expected_kind: d.opt_sym()?,
            source: Codec::decode(d)?,
            created_tx: Codec::decode(d)?,
            created_by: d.opt_sym()?,
        })
    }
}

impl Codec for MentionStateRow {
    fn encode(&self, e: &mut Enc<'_>) {
        self.mention_id.encode(e);
        self.tx.encode(e);
        e.opt(self.node_id.as_ref());
        self.lifecycle.encode(e);
        e.var(u64::from(self.confidence));
        e.sym(&self.batch_id);
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        Some(Self {
            mention_id: Codec::decode(d)?,
            tx: Codec::decode(d)?,
            node_id: d.opt()?,
            lifecycle: Codec::decode(d)?,
            confidence: u16::try_from(d.var()?).ok()?,
            batch_id: d.sym()?,
        })
    }
}

impl Codec for ReviewRow {
    fn encode(&self, e: &mut Enc<'_>) {
        self.review_id.encode(e);
        e.sym(&self.target_type);
        e.var(self.target_id);
        e.sym(&self.principal);
        e.sym(&self.principal_class);
        e.sym(&self.verdict);
        e.opt_sym(self.tier.as_deref());
        e.opt_raw(self.note.as_deref());
        self.tx.encode(e);
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        Some(Self {
            review_id: Codec::decode(d)?,
            target_type: d.sym()?,
            target_id: d.var()?,
            principal: d.sym()?,
            principal_class: d.sym()?,
            verdict: d.sym()?,
            tier: d.opt_sym()?,
            note: d.opt_raw()?,
            tx: Codec::decode(d)?,
        })
    }
}

impl Codec for ErasureRow {
    fn encode(&self, e: &mut Enc<'_>) {
        e.sym(&self.target_type);
        e.var(self.target_id);
        self.tx.encode(e);
        e.raw(&self.reason);
        e.sym(&self.principal);
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        Some(Self {
            target_type: d.sym()?,
            target_id: d.var()?,
            tx: Codec::decode(d)?,
            reason: d.raw()?,
            principal: d.sym()?,
        })
    }
}

impl Codec for WithdrawalRow {
    fn encode(&self, e: &mut Enc<'_>) {
        e.sym(&self.batch_id);
        self.tx.encode(e);
        e.sym(&self.principal);
        e.raw(&self.reason);
        e.byte(u8::from(self.purge));
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        Some(Self {
            batch_id: d.sym()?,
            tx: Codec::decode(d)?,
            principal: d.sym()?,
            reason: d.raw()?,
            purge: d.flag()?,
        })
    }
}

impl Codec for AclSet {
    fn encode(&self, e: &mut Enc<'_>) {
        e.len(self.allow().len());
        for l in self.allow() {
            e.sym(l);
        }
        e.len(self.deny().len());
        for l in self.deny() {
            e.sym(l);
        }
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        let mut lists: [Vec<String>; 2] = [Vec::new(), Vec::new()];
        for list in &mut lists {
            let n = d.len()?;
            for _ in 0..n {
                list.push(d.sym()?);
            }
        }
        let [allow, deny] = lists;
        Self::new(allow, deny).ok()
    }
}

impl Codec for VersionKey {
    fn encode(&self, e: &mut Enc<'_>) {
        self.node_id.encode(e);
        e.sym(&self.variant);
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        let node = NodeId::decode(d)?;
        Some(Self::new(node, d.sym()?))
    }
}

impl Codec for ShadowRecord {
    fn encode(&self, e: &mut Enc<'_>) {
        self.from.encode(e);
        self.to.encode(e);
        self.a.encode(e);
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        Some(Self {
            from: Codec::decode(d)?,
            to: Codec::decode(d)?,
            a: Codec::decode(d)?,
        })
    }
}

impl<T: Codec> Codec for Located<T> {
    fn encode(&self, e: &mut Enc<'_>) {
        self.row.encode(e);
        self.segment.encode(e);
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        Some(Self {
            row: T::decode(d)?,
            segment: Codec::decode(d)?,
        })
    }
}

impl<C: Codec, S: Codec> Codec for ItemEntry<C, S> {
    fn encode(&self, e: &mut Enc<'_>) {
        e.opt(self.content.as_ref());
        e.seq(&self.states);
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        Some(Self {
            content: d.opt()?,
            states: d.seq()?,
        })
    }
}

impl Codec for NodeEntry {
    fn encode(&self, e: &mut Enc<'_>) {
        self.row.encode(e);
        self.segment.encode(e);
        e.len(self.aliases.len());
        for a in &self.aliases {
            e.raw(a);
        }
        e.seq(&self.states);
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        let row = NodeRow::decode(d)?;
        let segment = SegmentId::decode(d)?;
        let n = d.len()?;
        let mut aliases = Vec::with_capacity(n.min(d.buf.len()));
        for _ in 0..n {
            aliases.push(d.raw()?);
        }
        Some(Self {
            row,
            segment,
            aliases,
            states: d.seq()?,
        })
    }
}

macro_rules! seq_value {
    ($t:ty) => {
        impl Codec for Vec<$t> {
            fn encode(&self, e: &mut Enc<'_>) {
                e.seq(self);
            }
            fn decode(d: &mut Dec<'_>) -> Option<Self> {
                d.seq()
            }
        }
    };
}

seq_value!(Located<NodeStateRow>);
seq_value!(ReviewRow);
seq_value!(ShadowRecord);

macro_rules! sorted_ids {
    ($t:ty) => {
        impl Codec for BTreeSet<$t> {
            fn encode(&self, e: &mut Enc<'_>) {
                e.len(self.len());
                let mut prev = 0u64;
                for id in self {
                    e.var(id.get().wrapping_sub(prev));
                    prev = id.get();
                }
            }
            fn decode(d: &mut Dec<'_>) -> Option<Self> {
                let n = d.len()?;
                let mut out = BTreeSet::new();
                let mut prev = 0u64;
                for _ in 0..n {
                    prev = prev.wrapping_add(d.var()?);
                    out.insert(<$t>::new(prev)?);
                }
                Some(out)
            }
        }
    };
}

sorted_ids!(VersionId);
sorted_ids!(EdgeId);

impl Codec for Vec<EdgeId> {
    fn encode(&self, e: &mut Enc<'_>) {
        e.len(self.len());
        let mut prev = 0i64;
        for id in self {
            let cur = i64::try_from(id.get()).unwrap_or(i64::MAX);
            e.int(cur.wrapping_sub(prev));
            prev = cur;
        }
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        let n = d.len()?;
        let mut out = Self::with_capacity(n.min(d.buf.len()));
        let mut prev = 0i64;
        for _ in 0..n {
            prev = prev.wrapping_add(d.int()?);
            out.push(EdgeId::new(u64::try_from(prev).ok()?)?);
        }
        Some(out)
    }
}

impl Codec for BTreeSet<String> {
    fn encode(&self, e: &mut Enc<'_>) {
        e.len(self.len());
        for s in self {
            e.raw(s);
        }
    }
    fn decode(d: &mut Dec<'_>) -> Option<Self> {
        let n = d.len()?;
        let mut out = Self::new();
        for _ in 0..n {
            out.insert(d.raw()?);
        }
        Some(out)
    }
}

/// Encodes `v` into a fresh buffer.
pub fn encode_value<V: Codec>(v: &V, pool: &mut SymbolTable) -> Vec<u8> {
    let mut out = Vec::new();
    v.encode(&mut Enc::new(&mut out, pool));
    out
}

/// Decodes a whole buffer as one value.
#[must_use]
pub fn decode_value<V: Codec>(buf: &[u8], pool: &SymbolTable) -> Option<V> {
    let mut d = Dec::new(buf, pool);
    let v = V::decode(&mut d)?;
    d.buf.is_empty().then_some(v)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varints_round_trip_and_reject_bytes_put_var_never_writes() {
        for v in [0u64, 1, 127, 128, 300, u64::from(u32::MAX), u64::MAX] {
            let mut out = Vec::new();
            put_var(&mut out, v);
            assert_eq!(get_var(&mut out.as_slice()), Some(v));
        }
        let past_64_bits = [0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02];
        for bad in [&past_64_bits[..], &[0x80, 0x00], &[0x80; 10]] {
            assert_eq!(get_var(&mut &*bad), None);
        }
        for v in [0i64, -1, 1, i64::MIN, i64::MAX] {
            assert_eq!(unzig(zig(v)), v);
        }
    }

    #[test]
    fn values_round_trip_through_symbols() {
        let mut pool = SymbolTable::default();
        let key = VersionKey::new(NodeId::new(9).unwrap(), "en");
        let buf = encode_value(&key, &mut pool);
        assert_eq!(decode_value::<VersionKey>(&buf, &pool), Some(key));
        let ids: BTreeSet<VersionId> = [3u64, 9, 1_000_000]
            .into_iter()
            .filter_map(VersionId::new)
            .collect();
        let buf = encode_value(&ids, &mut pool);
        assert_eq!(decode_value::<BTreeSet<VersionId>>(&buf, &pool), Some(ids));
        let edges: Vec<EdgeId> = [9u64, 3, 70_000]
            .into_iter()
            .filter_map(EdgeId::new)
            .collect();
        let buf = encode_value(&edges, &mut pool);
        assert_eq!(decode_value::<Vec<EdgeId>>(&buf, &pool), Some(edges));
        assert_eq!(pool.len(), 1);
    }
}
