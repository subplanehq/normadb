//! Identifiers (spec 01 §2).
//!
//! * **Permanent IDs** are assigned by the committer, start at 1 and are
//!   never reused. Zero is never valid; the types store a non-zero integer so
//!   that `Option<NodeId>` is as small as `NodeId`. In JSON they are numbers.
//! * **Segment-local ordinals** are `u32` positions inside one segment. They
//!   change at compaction and MUST NOT appear in any API response, log or
//!   `EvidencePack`, so they deliberately implement neither `Serialize` nor
//!   `Deserialize` nor `Display`.
//! * [`SegmentId`] is serialized as 16 lowercase hexadecimal digits, the form
//!   used in object-store paths and manifest `segments[].id`.

use std::fmt;
use std::num::{NonZeroU32, NonZeroU64};
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::{NormaError, Result};

/// True for `0-9` and `a-f`: the only digits of the canonical hex forms.
#[inline]
const fn is_lower_hex(b: u8) -> bool {
    matches!(b, b'0'..=b'9' | b'a'..=b'f')
}

macro_rules! permanent_id {
    ($(#[$meta:meta])* $name:ident, $raw:ty, $nz:ty) => {
        $(#[$meta])*
        #[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name($nz);

        impl $name {
            /// The smallest valid ID, 1.
            pub const MIN: Self = match <$nz>::new(1) {
                Some(v) => Self(v),
                None => unreachable!(),
            };

            /// The largest representable ID.
            pub const MAX: Self = Self(<$nz>::MAX);

            /// Wraps a raw value; `None` when `raw` is zero.
            #[must_use]
            #[inline]
            pub const fn new(raw: $raw) -> Option<Self> {
                match <$nz>::new(raw) {
                    Some(v) => Some(Self(v)),
                    None => None,
                }
            }

            /// Wraps a raw value, rejecting zero with `invalid_request`.
            ///
            /// # Errors
            ///
            /// `invalid_request` when `raw` is zero.
            #[inline]
            pub fn try_new(raw: $raw) -> Result<Self> {
                match Self::new(raw) {
                    Some(id) => Ok(id),
                    None => Err(NormaError::invalid_request(concat!(
                        stringify!($name),
                        " must not be 0"
                    ))),
                }
            }

            /// The raw integer value (never zero).
            #[must_use]
            #[inline]
            pub const fn get(self) -> $raw {
                self.0.get()
            }

            /// The next ID, or `None` on overflow.
            #[must_use]
            #[inline]
            pub const fn checked_next(self) -> Option<Self> {
                match self.0.checked_add(1) {
                    Some(v) => Some(Self(v)),
                    None => None,
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(&self.0, f)
            }
        }

        impl TryFrom<$raw> for $name {
            type Error = NormaError;

            fn try_from(raw: $raw) -> Result<Self> {
                Self::try_new(raw)
            }
        }

        impl From<$name> for $raw {
            #[inline]
            fn from(id: $name) -> $raw {
                id.get()
            }
        }
    };
}

permanent_id!(
    /// A node (spec 01 §3).
    NodeId, u32, NonZeroU32
);
permanent_id!(
    /// A version of a node (spec 01 §4).
    VersionId, u64, NonZeroU64
);
permanent_id!(
    /// An edge (spec 01 §6.3).
    EdgeId, u64, NonZeroU64
);
permanent_id!(
    /// A mention (spec 01 §9.1).
    MentionId, u64, NonZeroU64
);
permanent_id!(
    /// A review record (spec 01 §7.4).
    ReviewId, u64, NonZeroU64
);
permanent_id!(
    /// A distinct ACL set (spec 01 §8.1).
    AclSetId, u32, NonZeroU32
);
permanent_id!(
    /// A commit (transaction) number.
    Tx, u64, NonZeroU64
);
permanent_id!(
    /// A layout epoch (spec 03 §2, spec 05 §11); used in sidecar paths
    /// `index/e<layout_epoch>/`.
    LayoutEpoch, u32, NonZeroU32
);

/// A segment, allocated by the committer (spec 02 §2).
///
/// Formatted, serialized and parsed as exactly 16 lowercase hexadecimal
/// digits, for example `00000000000000a1`. Use [`SegmentId::get`] where a
/// manifest field holds the raw number (`next.segment_id`).
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SegmentId(NonZeroU64);

impl SegmentId {
    /// The smallest valid segment ID, 1.
    pub const MIN: Self = match NonZeroU64::new(1) {
        Some(v) => Self(v),
        None => unreachable!(),
    };

    /// Wraps a raw value; `None` when `raw` is zero.
    #[must_use]
    #[inline]
    pub const fn new(raw: u64) -> Option<Self> {
        match NonZeroU64::new(raw) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }

    /// Wraps a raw value, rejecting zero with `invalid_request`.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `raw` is zero.
    #[inline]
    pub fn try_new(raw: u64) -> Result<Self> {
        match Self::new(raw) {
            Some(id) => Ok(id),
            None => Err(NormaError::invalid_request("SegmentId must not be 0")),
        }
    }

    /// The raw integer value (never zero).
    #[must_use]
    #[inline]
    pub const fn get(self) -> u64 {
        self.0.get()
    }

    /// The next segment ID, or `None` on overflow.
    #[must_use]
    #[inline]
    pub const fn checked_next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }

    /// The 16-digit lowercase hexadecimal form.
    #[must_use]
    pub fn to_hex(self) -> String {
        self.to_string()
    }

    /// Parses exactly 16 lowercase hexadecimal digits.
    ///
    /// # Errors
    ///
    /// `invalid_request` unless `s` is exactly 16 lowercase hexadecimal
    /// digits naming a non-zero value.
    pub fn from_hex(s: &str) -> Result<Self> {
        let ok = s.len() == 16 && s.bytes().all(is_lower_hex);
        if !ok {
            return Err(NormaError::invalid_request(format!(
                "segment id must be 16 lowercase hex digits, got {s:?}"
            )));
        }
        let raw = u64::from_str_radix(s, 16)
            .map_err(|e| NormaError::invalid_request(format!("bad segment id {s:?}: {e}")))?;
        Self::try_new(raw)
    }
}

impl fmt::Display for SegmentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}", self.get())
    }
}

impl FromStr for SegmentId {
    type Err = NormaError;

    fn from_str(s: &str) -> Result<Self> {
        Self::from_hex(s)
    }
}

impl Serialize for SegmentId {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for SegmentId {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let s = <std::borrow::Cow<'de, str>>::deserialize(d)?;
        Self::from_hex(&s).map_err(serde::de::Error::custom)
    }
}

macro_rules! ordinal {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        ///
        /// Segment-local: never serialized, logged or returned by the API.
        #[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
        pub struct $name(u32);

        impl $name {
            /// Wraps a raw position.
            #[must_use]
            #[inline]
            pub const fn new(raw: u32) -> Self {
                Self(raw)
            }

            /// The raw position.
            #[must_use]
            #[inline]
            pub const fn get(self) -> u32 {
                self.0
            }

            /// The position as an index into a slice.
            #[must_use]
            #[inline]
            pub const fn index(self) -> usize {
                self.0 as usize
            }

            /// Converts a slice index into an ordinal, failing past `u32::MAX`.
            ///
            /// # Errors
            ///
            /// `invalid_request` when `index` exceeds `u32::MAX`.
            #[inline]
            pub fn from_index(index: usize) -> Result<Self> {
                u32::try_from(index).map(Self).map_err(|_| {
                    NormaError::invalid_request(concat!(stringify!($name), " exceeds u32"))
                })
            }

            /// The next ordinal, or `None` on overflow.
            #[must_use]
            #[inline]
            pub const fn checked_next(self) -> Option<Self> {
                match self.0.checked_add(1) {
                    Some(v) => Some(Self(v)),
                    None => None,
                }
            }
        }
    };
}

const _: () = assert!(usize::BITS >= u32::BITS);

ordinal!(
    /// Position of a version row within a segment.
    VersionOrd
);
ordinal!(
    /// Position of a passage row within a segment.
    PassageOrd
);
ordinal!(
    /// Position of an edge row within a segment.
    EdgeOrd
);
ordinal!(
    /// Position of a text block within a segment.
    BlockOrd
);

/// A database identifier: a UUID v4 fixed at creation (spec 01 §1).
///
/// Serialized as the lowercase hyphenated UUID string.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct DbId(uuid::Uuid);

impl DbId {
    /// A fresh random database ID. Not deterministic: only for creation.
    #[must_use]
    pub fn generate() -> Self {
        Self(uuid::Uuid::new_v4())
    }

    /// Wraps a UUID, requiring version 4.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `u` is not a version-4 UUID.
    pub fn from_uuid(u: uuid::Uuid) -> Result<Self> {
        if u.get_version_num() == 4 {
            Ok(Self(u))
        } else {
            Err(NormaError::invalid_request(format!(
                "db_id must be a UUID v4, got {u}"
            )))
        }
    }

    /// Parses a UUID v4 string.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `s` is not a UUID, or not a version-4 one.
    pub fn parse(s: &str) -> Result<Self> {
        let u = uuid::Uuid::parse_str(s)
            .map_err(|e| NormaError::invalid_request(format!("bad db_id {s:?}: {e}")))?;
        Self::from_uuid(u)
    }

    /// The UUID.
    #[must_use]
    #[inline]
    pub const fn as_uuid(&self) -> &uuid::Uuid {
        &self.0
    }
}

impl fmt::Display for DbId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0.hyphenated(), f)
    }
}

impl FromStr for DbId {
    type Err = NormaError;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s)
    }
}

impl<'de> Deserialize<'de> for DbId {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let u = uuid::Uuid::deserialize(d)?;
        Self::from_uuid(u).map_err(serde::de::Error::custom)
    }
}

/// A batch identifier: a ULID in its canonical 26-character uppercase
/// Crockford base32 form (spec 03 §5).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct BatchId(String);

impl BatchId {
    /// A fresh ULID. Not deterministic: only for staging new batches.
    #[must_use]
    pub fn generate() -> Self {
        Self(ulid::Ulid::new().to_string())
    }

    /// Validates a canonical ULID string.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `s` is not a ULID, or not in its canonical
    /// 26-character uppercase form.
    pub fn parse(s: &str) -> Result<Self> {
        let u = ulid::Ulid::from_string(s)
            .map_err(|e| NormaError::invalid_request(format!("bad batch_id {s:?}: {e}")))?;
        let mut buf = [0u8; ulid::ULID_LEN];
        let canonical = u.array_to_str(&mut buf);
        if &*canonical != s {
            return Err(NormaError::invalid_request(format!(
                "batch_id {s:?} is not in canonical uppercase ULID form"
            )));
        }
        Ok(Self(s.to_owned()))
    }

    /// The ULID string.
    #[must_use]
    #[inline]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for BatchId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for BatchId {
    type Err = NormaError;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s)
    }
}

impl<'de> Deserialize<'de> for BatchId {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let s = <std::borrow::Cow<'de, str>>::deserialize(d)?;
        Self::parse(&s).map_err(serde::de::Error::custom)
    }
}

/// A SHA-256 digest. Serialized as 64 lowercase hexadecimal digits.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Sha256(pub [u8; 32]);

impl Sha256 {
    /// The digest bytes.
    #[must_use]
    #[inline]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Computes the SHA-256 of `bytes`.
    #[must_use]
    pub fn digest(bytes: &[u8]) -> Self {
        use sha2::Digest as _;
        Self(sha2::Sha256::digest(bytes).into())
    }

    /// The 64-digit lowercase hexadecimal form.
    #[must_use]
    pub fn to_hex(&self) -> String {
        hex::encode(self.0)
    }

    /// The 64 lowercase hexadecimal digits, on the stack.
    fn hex_digits(&self) -> [u8; 64] {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut out = [0u8; 64];
        for (pair, &b) in out.chunks_exact_mut(2).zip(&self.0) {
            pair[0] = HEX[usize::from(b >> 4)];
            pair[1] = HEX[usize::from(b & 0x0F)];
        }
        out
    }

    /// Parses exactly 64 lowercase hexadecimal digits.
    ///
    /// # Errors
    ///
    /// `invalid_request` unless `s` is exactly 64 lowercase hexadecimal
    /// digits.
    pub fn from_hex(s: &str) -> Result<Self> {
        let ok = s.len() == 64 && s.bytes().all(is_lower_hex);
        if !ok {
            return Err(NormaError::invalid_request(format!(
                "sha256 must be 64 lowercase hex digits, got {s:?}"
            )));
        }
        let mut out = [0u8; 32];
        hex::decode_to_slice(s, &mut out)
            .map_err(|e| NormaError::invalid_request(format!("bad sha256 {s:?}: {e}")))?;
        Ok(Self(out))
    }
}

impl fmt::Debug for Sha256 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Sha256({self})")
    }
}

impl fmt::Display for Sha256 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let digits = self.hex_digits();
        f.write_str(std::str::from_utf8(&digits).map_err(|_| fmt::Error)?)
    }
}

impl FromStr for Sha256 {
    type Err = NormaError;

    fn from_str(s: &str) -> Result<Self> {
        Self::from_hex(s)
    }
}

impl From<[u8; 32]> for Sha256 {
    fn from(b: [u8; 32]) -> Self {
        Self(b)
    }
}

impl Serialize for Sha256 {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        let digits = self.hex_digits();
        let hex = std::str::from_utf8(&digits).map_err(serde::ser::Error::custom)?;
        s.serialize_str(hex)
    }
}

impl<'de> Deserialize<'de> for Sha256 {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let s = <std::borrow::Cow<'de, str>>::deserialize(d)?;
        Self::from_hex(&s).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permanent_ids_reject_zero() {
        assert!(NodeId::new(0).is_none());
        assert!(VersionId::try_new(0).is_err());
        assert_eq!(NodeId::new(7).unwrap().get(), 7);
        assert_eq!(Tx::MIN.get(), 1);
        assert_eq!(std::mem::size_of::<Option<NodeId>>(), 4);
        assert!(serde_json::from_str::<EdgeId>("0").is_err());
        assert_eq!(serde_json::from_str::<EdgeId>("42").unwrap().get(), 42);
        assert_eq!(
            serde_json::to_string(&MentionId::new(9).unwrap()).unwrap(),
            "9"
        );
        assert_eq!(AclSetId::MAX.checked_next(), None);
        assert_eq!(ReviewId::MIN.checked_next().unwrap().get(), 2);
        assert_eq!(LayoutEpoch::new(2).unwrap().to_string(), "2");
    }

    #[test]
    fn segment_id_hex() {
        let s = SegmentId::new(0xa1).unwrap();
        assert_eq!(s.to_string(), "00000000000000a1");
        assert_eq!(serde_json::to_string(&s).unwrap(), "\"00000000000000a1\"");
        assert_eq!("00000000000000a1".parse::<SegmentId>().unwrap(), s);
        for bad in [
            "a1",
            "00000000000000A1",
            "0000000000000000",
            "000000000000000g",
            "",
        ] {
            assert!(SegmentId::from_hex(bad).is_err(), "{bad}");
        }
        assert_eq!(
            SegmentId::new(u64::MAX).unwrap().to_hex(),
            "ffffffffffffffff"
        );
    }

    #[test]
    fn ordinals() {
        let o = PassageOrd::from_index(5).unwrap();
        assert_eq!(o.get(), 5);
        assert_eq!(o.index(), 5);
        assert_eq!(VersionOrd::new(u32::MAX).checked_next(), None);
    }

    #[test]
    fn db_and_batch_ids() {
        let d = DbId::generate();
        assert_eq!(DbId::parse(&d.to_string()).unwrap(), d);
        assert!(DbId::parse("6f1c0000-0000-1000-8000-000000000000").is_err());
        let b = BatchId::generate();
        assert_eq!(BatchId::parse(b.as_str()).unwrap(), b);
        assert!(BatchId::parse(&b.as_str().to_lowercase()).is_err());
        assert!(BatchId::parse("01JEXAMPLEBATCH").is_err());
        let j = serde_json::to_string(&b).unwrap();
        assert_eq!(serde_json::from_str::<BatchId>(&j).unwrap(), b);
    }

    #[test]
    fn sha256_hex() {
        let h = Sha256::digest(b"abc");
        let hex = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
        assert_eq!(h.to_hex(), hex);
        assert_eq!(Sha256::from_hex(hex).unwrap(), h);
        assert!(Sha256::from_hex(&hex.to_uppercase()).is_err());
        assert!(Sha256::from_hex(&hex[..62]).is_err());
        assert_eq!(h.to_string(), hex);
        assert_eq!(format!("{h:?}"), format!("Sha256({hex})"));
        let all = Sha256(std::array::from_fn(|i| u8::try_from(i * 8).unwrap()));
        assert_eq!(all.to_string(), all.to_hex());
        let j = serde_json::to_string(&h).unwrap();
        assert_eq!(j, format!("\"{hex}\""));
        assert_eq!(serde_json::from_str::<Sha256>(&j).unwrap(), h);
    }
}
