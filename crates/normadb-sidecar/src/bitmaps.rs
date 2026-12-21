//! The bitmaps sidecar (spec 04 §5, kind 3): named bitmaps over
//! `VersionOrd`, stored as one bitmap directory (`dir`, `data`).
//!
//! | Key | Members |
//! |---|---|
//! | `kind/<node kind>` | Versions of nodes of that kind |
//! | `class/<node class>` | Versions of nodes of that class |
//! | `scope/<path>` | Versions whose scope is `<path>` or under it; every prefix, and `scope/` for all |
//! | `variant/<variant>` | Versions with that variant |
//! | `lifecycle/<state>` | Versions in that lifecycle state |
//! | `tier/<tier>` | Versions at that tier |
//! | `acl/<acl_set_id>` | Versions with that ACL set (decimal) |
//! | `flag/<flag name>` | Versions with that flag set |
//! | `auth/<level>` | Versions whose node has that authority level (decimal) |
//! | `facet/<facet>/<value>` | Versions with that facet value |
//! | `void` | Void versions |
//! | `assertion/unknown` | Versions whose `asserted_at` is unknown |
//!
//! `lifecycle/`, `tier/`, `acl/`, `flag/` and `assertion/unknown` reflect
//! state at the build commit and are corrected by patches; the others cover
//! immutable attributes.

use bytes::Bytes;
use normadb_types::{scope_prefixes, validate_scope, Assertion, Lifecycle, Result, VersionOrd};
use roaring::RoaringBitmap;

use crate::container::{
    BitmapDirectory, BitmapDirectoryBuilder, ContainerParams, NrmxReader, NrmxWriter, SidecarKind,
};
use crate::le::corrupt;

/// The key of the void versions (immutable).
pub const KEY_VOID: &str = "void";
/// The key of the versions whose `asserted_at` is unknown (state at the
/// build commit; corrected by patches).
pub const KEY_ASSERTION_UNKNOWN: &str = "assertion/unknown";

/// The `kind/` key.
#[must_use]
pub fn key_kind(kind: &str) -> String {
    format!("kind/{kind}")
}
/// The `class/` key.
#[must_use]
pub fn key_class(class: &str) -> String {
    format!("class/{class}")
}
/// The `scope/` key (`scope/` for the global scope).
#[must_use]
pub fn key_scope(scope: &str) -> String {
    format!("scope/{scope}")
}
/// The `variant/` key.
#[must_use]
pub fn key_variant(variant: &str) -> String {
    format!("variant/{variant}")
}
/// The `lifecycle/` key.
#[must_use]
pub fn key_lifecycle(l: Lifecycle) -> String {
    format!("lifecycle/{}", l.as_str())
}
/// The `tier/` key.
#[must_use]
pub fn key_tier(tier: &str) -> String {
    format!("tier/{tier}")
}
/// The `acl/` key.
#[must_use]
pub fn key_acl(acl_set_id: u32) -> String {
    format!("acl/{acl_set_id}")
}
/// The `flag/` key.
#[must_use]
pub fn key_flag(flag: &str) -> String {
    format!("flag/{flag}")
}
/// The `auth/` key.
#[must_use]
pub fn key_auth(level: u16) -> String {
    format!("auth/{level}")
}
/// The `facet/` key.
#[must_use]
pub fn key_facet(facet: &str, value: &str) -> String {
    format!("facet/{facet}/{value}")
}

/// The bitmap-relevant attributes of one version.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct VersionAttrs {
    /// Node kind name.
    pub node_kind: String,
    /// Node class name (`authority`, `claim`, `entity`, `container`).
    pub node_class: String,
    /// Scope path (`""` for global).
    pub scope: String,
    /// Variant, if any.
    pub variant: Option<String>,
    /// Lifecycle state.
    pub lifecycle: Lifecycle,
    /// Tier name, if any.
    pub tier: Option<String>,
    /// ACL set ID.
    pub acl_set_id: u32,
    /// Names of the flags set.
    pub flags: Vec<String>,
    /// Authority level of the node's kind.
    pub authority: u16,
    /// `(facet, value)` pairs.
    pub facets: Vec<(String, String)>,
    /// True for a void version.
    pub void: bool,
    /// The assertion day at the build commit.
    pub asserted_at: Assertion,
}

/// Collects the bitmaps of one segment.
#[derive(Clone, Debug, Default)]
pub struct BitmapsBuilder {
    dir: BitmapDirectoryBuilder,
}

impl BitmapsBuilder {
    /// An empty builder.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a version to a raw key.
    pub fn insert(&mut self, key: &str, vord: VersionOrd) {
        self.dir.insert(key, vord.get());
    }

    /// Adds a version to `prefix` followed by `parts`, built in the reused
    /// `key` buffer (the same bytes as the `key_*` functions produce).
    fn insert_parts(&mut self, key: &mut String, parts: &[&str], vord: VersionOrd) {
        key.clear();
        for p in parts {
            key.push_str(p);
        }
        self.dir.insert(key.as_bytes(), vord.get());
    }

    /// Adds a version to every key its attributes imply (spec 04 §5),
    /// including every prefix of its scope.
    ///
    /// Every key is built in one reused buffer (`mem-reuse-collections`)
    /// rather than with a fresh `format!` per key.
    ///
    /// # Errors
    ///
    /// `invalid_request` when the scope path is not valid.
    pub fn add_version(&mut self, vord: VersionOrd, a: &VersionAttrs) -> Result<()> {
        use std::fmt::Write as _;

        validate_scope(&a.scope)?;
        let mut key = String::with_capacity(64);
        self.insert_parts(&mut key, &["kind/", &a.node_kind], vord);
        self.insert_parts(&mut key, &["class/", &a.node_class], vord);
        for p in scope_prefixes(&a.scope) {
            self.insert_parts(&mut key, &["scope/", p], vord);
        }
        if let Some(v) = &a.variant {
            self.insert_parts(&mut key, &["variant/", v], vord);
        }
        self.insert_parts(&mut key, &["lifecycle/", a.lifecycle.as_str()], vord);
        if let Some(t) = &a.tier {
            self.insert_parts(&mut key, &["tier/", t], vord);
        }
        key.clear();
        let _ = write!(key, "acl/{}", a.acl_set_id);
        self.dir.insert(key.as_bytes(), vord.get());
        for f in &a.flags {
            self.insert_parts(&mut key, &["flag/", f], vord);
        }
        key.clear();
        let _ = write!(key, "auth/{}", a.authority);
        self.dir.insert(key.as_bytes(), vord.get());
        for (f, v) in &a.facets {
            self.insert_parts(&mut key, &["facet/", f, "/", v], vord);
        }
        if a.void {
            self.insert(KEY_VOID, vord);
        }
        if a.asserted_at.is_unknown() {
            self.insert(KEY_ASSERTION_UNKNOWN, vord);
        }
        Ok(())
    }

    /// Writes the sidecar.
    ///
    /// # Errors
    ///
    /// `invalid_request` when a key is longer than 65,535 bytes or there are more than `u32::MAX` keys.
    pub fn build(&self, params: ContainerParams) -> Result<Vec<u8>> {
        let (dir, data) = self.dir.encode()?;
        let mut w = NrmxWriter::new(SidecarKind::Bitmaps, params);
        w.section("dir", dir)?;
        w.section("data", data)?;
        w.finish()
    }
}

/// Builds the bitmaps sidecar from the attributes of each version, by
/// `VersionOrd`.
///
/// # Errors
///
/// `invalid_request` when a version's scope is not valid, or as [`BitmapsBuilder::build`].
pub fn build_bitmaps(params: ContainerParams, versions: &[VersionAttrs]) -> Result<Vec<u8>> {
    let mut b = BitmapsBuilder::new();
    for (i, a) in versions.iter().enumerate() {
        b.add_version(VersionOrd::from_index(i)?, a)?;
    }
    b.build(params)
}

/// A validated bitmaps sidecar.
#[derive(Clone, Debug)]
pub struct BitmapsSidecar {
    dir: BitmapDirectory,
}

impl BitmapsSidecar {
    /// Opens and validates a whole file.
    ///
    /// # Errors
    ///
    /// `corrupt` when `bytes` is not a valid container of this kind or any section fails validation.
    pub fn open(bytes: impl Into<Bytes>) -> Result<Self> {
        Self::from_reader(&NrmxReader::open(bytes)?)
    }

    /// Validates the sections of an opened container.
    ///
    /// # Errors
    ///
    /// `corrupt` when the container is of another kind or any section fails validation.
    pub fn from_reader(reader: &NrmxReader) -> Result<Self> {
        reader.expect_kind(SidecarKind::Bitmaps)?;
        let dir = BitmapDirectory::parse(reader.section("dir")?, reader.section("data")?)?;
        if dir.keys().any(|k| std::str::from_utf8(k).is_err()) {
            return Err(corrupt("bitmap key is not UTF-8"));
        }
        Ok(Self { dir })
    }

    /// The bitmap of a key, if present.
    ///
    /// # Errors
    ///
    /// `corrupt` when the stored bitmap does not deserialize.
    pub fn get(&self, key: &str) -> Result<Option<RoaringBitmap>> {
        self.dir.get(key.as_bytes())
    }

    /// The bitmap of a key, decoded once and memoized; `None` when absent.
    ///
    /// # Errors
    ///
    /// `corrupt` when the stored bitmap does not deserialize.
    pub fn decoded(&self, key: &str) -> Result<Option<&RoaringBitmap>> {
        self.dir.decoded(key.as_bytes())
    }

    /// The bitmap of a key, or the empty bitmap.
    ///
    /// # Errors
    ///
    /// `corrupt` when the stored bitmap does not deserialize.
    pub fn get_or_empty(&self, key: &str) -> Result<RoaringBitmap> {
        Ok(self.get(key)?.unwrap_or_default())
    }

    /// The void versions (`void`); empty when the segment has none.
    ///
    /// # Errors
    ///
    /// `corrupt` when the stored bitmap does not deserialize.
    pub fn void_versions(&self) -> Result<RoaringBitmap> {
        self.get_or_empty(KEY_VOID)
    }

    /// The versions whose `asserted_at` was unknown at the build commit
    /// (`assertion/unknown`); empty when the segment has none.
    ///
    /// # Errors
    ///
    /// `corrupt` when the stored bitmap does not deserialize.
    pub fn assertion_unknown(&self) -> Result<RoaringBitmap> {
        self.get_or_empty(KEY_ASSERTION_UNKNOWN)
    }

    /// Every key, in byte order.
    pub fn keys(&self) -> impl Iterator<Item = &str> + '_ {
        self.dir
            .keys()
            .map(|k| std::str::from_utf8(k).unwrap_or(""))
    }

    /// The underlying directory.
    #[must_use]
    #[inline]
    pub fn directory(&self) -> &BitmapDirectory {
        &self.dir
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use normadb_arith::hash::sha256;

    fn attrs(kind: &str, scope: &str, l: Lifecycle) -> VersionAttrs {
        VersionAttrs {
            node_kind: kind.into(),
            node_class: "authority".into(),
            scope: scope.into(),
            variant: Some("en".into()),
            lifecycle: l,
            tier: None,
            acl_set_id: 7,
            flags: vec!["reverify_needed".into()],
            authority: 80,
            facets: vec![("issuer".into(), "acme".into())],
            void: false,
            asserted_at: Assertion::known(normadb_types::Day(100)),
        }
    }

    fn sample() -> Vec<VersionAttrs> {
        vec![
            attrs("section", "us/ny/nyc", Lifecycle::Verified),
            attrs("judgment", "us/ca", Lifecycle::Proposed),
            attrs("section", "", Lifecycle::Verified),
            VersionAttrs {
                tier: Some("expert".into()),
                flags: vec![],
                acl_set_id: 12,
                void: true,
                asserted_at: Assertion::UNKNOWN,
                ..attrs("section", "us/nyc", Lifecycle::Retracted)
            },
            VersionAttrs {
                asserted_at: Assertion::UNKNOWN,
                ..attrs("section", "us", Lifecycle::Verified)
            },
        ]
    }

    fn set(v: &[u32]) -> RoaringBitmap {
        v.iter().copied().collect()
    }

    #[test]
    fn keys_and_members() {
        let f = build_bitmaps(ContainerParams::default(), &sample()).unwrap();
        let b = BitmapsSidecar::open(f).unwrap();
        assert_eq!(b.get("scope/").unwrap().unwrap(), set(&[0, 1, 2, 3, 4]));
        assert_eq!(b.get("scope/us").unwrap().unwrap(), set(&[0, 1, 3, 4]));
        assert_eq!(b.get(KEY_VOID).unwrap().unwrap(), set(&[3]));
        assert_eq!(b.void_versions().unwrap(), set(&[3]));
        assert_eq!(b.assertion_unknown().unwrap(), set(&[3, 4]));
        assert_eq!(b.get("scope/us/ny").unwrap().unwrap(), set(&[0]));
        assert_eq!(b.get("scope/us/ny/nyc").unwrap().unwrap(), set(&[0]));
        assert_eq!(b.get("scope/us/nyc").unwrap().unwrap(), set(&[3]));
        assert_eq!(b.get("kind/section").unwrap().unwrap(), set(&[0, 2, 3, 4]));
        assert_eq!(
            b.get("lifecycle/verified").unwrap().unwrap(),
            set(&[0, 2, 4])
        );
        assert_eq!(b.get("lifecycle/retracted").unwrap().unwrap(), set(&[3]));
        assert!(b.get("lifecycle/rejected").unwrap().is_none());
        assert_eq!(b.get("tier/expert").unwrap().unwrap(), set(&[3]));
        assert_eq!(b.get("acl/7").unwrap().unwrap(), set(&[0, 1, 2, 4]));
        assert_eq!(b.get("acl/12").unwrap().unwrap(), set(&[3]));
        assert_eq!(
            b.get("flag/reverify_needed").unwrap().unwrap(),
            set(&[0, 1, 2, 4])
        );
        assert_eq!(b.get("auth/80").unwrap().unwrap(), set(&[0, 1, 2, 3, 4]));
        assert_eq!(
            b.get("facet/issuer/acme").unwrap().unwrap(),
            set(&[0, 1, 2, 3, 4])
        );
        assert_eq!(b.get("variant/en").unwrap().unwrap(), set(&[0, 1, 2, 3, 4]));
        assert_eq!(
            b.get("class/authority").unwrap().unwrap(),
            set(&[0, 1, 2, 3, 4])
        );
        let plain: Vec<VersionAttrs> = sample().into_iter().take(3).collect();
        let p = BitmapsSidecar::open(build_bitmaps(ContainerParams::default(), &plain).unwrap())
            .unwrap();
        assert!(p.get(KEY_VOID).unwrap().is_none());
        assert!(p.void_versions().unwrap().is_empty());
        assert!(p.assertion_unknown().unwrap().is_empty());
        let keys: Vec<&str> = b.keys().collect();
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        assert_eq!(keys, sorted);
        assert!(keys.contains(&"scope/"));
    }

    #[test]
    fn deterministic_rebuild() {
        let a = build_bitmaps(ContainerParams::default(), &sample()).unwrap();
        let b = build_bitmaps(ContainerParams::default(), &sample()).unwrap();
        assert_eq!(sha256(&a), sha256(&b));
        let mut x = BitmapsBuilder::new();
        let mut y = BitmapsBuilder::new();
        let pairs = [("kind/a", 3u32), ("kind/b", 1), ("kind/a", 0)];
        for (k, v) in pairs {
            x.insert(k, VersionOrd::new(v));
        }
        for (k, v) in pairs.iter().rev() {
            y.insert(k, VersionOrd::new(*v));
        }
        assert_eq!(
            x.build(ContainerParams::default()).unwrap(),
            y.build(ContainerParams::default()).unwrap()
        );
    }

    #[test]
    fn rejects_bad_scope() {
        let mut v = sample();
        v[0].scope = "/us".into();
        assert!(build_bitmaps(ContainerParams::default(), &v).is_err());
    }
}
