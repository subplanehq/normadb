//! Object keys of the database layout (spec 02 §3).
//!
//! Every function returns a key relative to the database root prefix. Keys
//! use `/` separators and never start or end with one.
//!
//! ```text
//! _normadb.json                         database marker
//! _head.json                            hint to the latest manifest
//! _batches.json                         legacy batch_id index checkpoint (read on upgrade)
//! _batches/<shard>.json                 sharded batch_id index checkpoint
//! _deleting.json                        database deletion tombstone
//! manifests/<tx>.json                   <tx> is 20 decimal digits
//! lists/<sha256>.json                   segment list of a manifest root (format 4)
//! packs/<pack_hash>.toml
//! segments/<segment_id>/canonical/<table>.parquet
//! segments/<segment_id>/index/e<layout_epoch>/<name>.nrmx
//! patches/<segment_id>/<tx>.nrmx
//! changes/<tx>.parquet
//! wal/<wal_id>.parquet                  write-ahead log entry (create-if-absent)
//! wal/<wal_id>.patch.nrmx               by-ID delta patch of a WAL entry
//! drafts/<draft_id>.json                mutable work-in-progress draft
//! views/<tx>.json
//! staging/<batch_id>/...
//! leases/<reader_id>.json
//! pins/<pin_id>.json
//! gc/<tx>.json
//! multipart/<upload_hash>.json          in-flight multipart segment uploads
//! ```
//!
//! Because `<tx>` is zero-padded to 20 digits (enough for every `u64`), the
//! lexicographic order of manifest keys is their numeric order, which head
//! discovery relies on (spec 03 §3).

use normadb_types::{BatchId, LayoutEpoch, NormaError, Result, SegmentId, Sha256, Tx};

/// The database marker, written once with create-if-absent.
pub const MARKER: &str = "_normadb.json";
/// The head hint; rewritten best-effort after each commit, not authoritative.
pub const HEAD: &str = "_head.json";
/// The committer's checkpoint of its `batch_id` index over a prefix of the
/// manifest log; rewritten best-effort, verified against the log before use.
pub const BATCH_INDEX: &str = "_batches.json";

/// Prefix of the sharded `batch_id` index checkpoint.
pub const BATCH_SHARDS: &str = "_batches";
/// The shard of `batch_id`s that do not start with two ASCII alphanumerics.
pub const BATCH_SHARD_MISC: &str = "_misc";
/// The name of the sharded index's root record, `_batches/_index.json`,
/// which lists the shards and the commit they are complete up to.
pub const BATCH_SHARD_INDEX: &str = "_index";
/// The tombstone written before a database is deleted.
pub const DELETING: &str = "_deleting.json";
/// Prefix of write-ahead log entries.
pub const WAL: &str = "wal";
/// Prefix of work-in-progress drafts.
pub const DRAFTS: &str = "drafts";

/// Prefix of the manifest log.
pub const MANIFESTS: &str = "manifests";
/// Prefix of the content-addressed segment lists of manifest roots.
pub const LISTS: &str = "lists";
/// Prefix of Domain Pack files.
pub const PACKS: &str = "packs";
/// Prefix of segment directories.
pub const SEGMENTS: &str = "segments";
/// Prefix of state patches.
pub const PATCHES: &str = "patches";
/// Prefix of change logs.
pub const CHANGES: &str = "changes";
/// Prefix of external-engine views.
pub const VIEWS: &str = "views";
/// Prefix of staged batches.
pub const STAGING: &str = "staging";
/// Prefix of reader leases.
pub const LEASES: &str = "leases";
/// Prefix of commit pins.
pub const PINS: &str = "pins";
/// Prefix of garbage-collection plans.
pub const GC: &str = "gc";
/// Prefix of the journal of in-flight multipart segment uploads.
pub const MULTIPART: &str = "multipart";

/// A `tx` as the 20-digit zero-padded decimal used in keys.
#[must_use]
#[inline]
pub fn tx_digits(tx: Tx) -> String {
    format!("{:020}", tx.get())
}

/// Parses exactly 20 decimal digits as a non-zero `tx`.
#[must_use]
pub fn parse_tx_digits(s: &str) -> Option<Tx> {
    if s.len() != 20 || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse::<u64>().ok().and_then(Tx::new)
}

/// The manifest key just below `manifests/<tx:020>.json`: listing the
/// keys after it lists the manifest log from `tx` on.
#[must_use]
#[inline]
pub fn manifest_key_before(tx: Tx) -> String {
    format!("{MANIFESTS}/{:020}.json", tx.get().saturating_sub(1))
}

/// `lists/<sha256>.json`: a segment list named by its hash.
#[must_use]
#[inline]
pub fn list_path(sha256: &Sha256) -> String {
    format!("{LISTS}/{}.json", sha256.to_hex())
}

/// `manifests/<tx:020>.json`.
#[must_use]
#[inline]
pub fn manifest_path(tx: Tx) -> String {
    format!("{MANIFESTS}/{:020}.json", tx.get())
}

/// The `tx` of a manifest key (`manifests/<20 digits>.json`), or `None` for
/// any other key.
#[must_use]
pub fn parse_manifest_tx(path: &str) -> Option<Tx> {
    let name = path.strip_prefix(MANIFESTS)?.strip_prefix('/')?;
    parse_tx_digits(name.strip_suffix(".json")?)
}

/// `packs/<pack_hash>.toml`.
#[must_use]
#[inline]
pub fn pack_path(pack_hash: &Sha256) -> String {
    format!("{PACKS}/{pack_hash}.toml")
}

/// `segments/<segment_id:016x>`.
#[must_use]
#[inline]
pub fn segment_dir(segment: SegmentId) -> String {
    format!("{SEGMENTS}/{segment}")
}

/// `segments/<segment_id:016x>/canonical/<table>.parquet`.
///
/// # Errors
///
/// `invalid_request` when `table` is not a valid name (see [`validate_name`]).
pub fn canonical_path(segment: SegmentId, table: &str) -> Result<String> {
    validate_name("table", table)?;
    Ok(format!("{SEGMENTS}/{segment}/canonical/{table}.parquet"))
}

/// `segments/<segment_id:016x>/index/e<layout_epoch>/<name>.nrmx`.
///
/// # Errors
///
/// `invalid_request` when `name` is not a valid name (see [`validate_name`]).
pub fn index_path(segment: SegmentId, layout_epoch: LayoutEpoch, name: &str) -> Result<String> {
    validate_name("sidecar name", name)?;
    Ok(format!(
        "{SEGMENTS}/{segment}/index/e{}/{name}.nrmx",
        layout_epoch.get()
    ))
}

/// `segments/<segment_id:016x>/digests/e<layout_epoch>.bin`: the block
/// digests of the segment's canonical files and of its sidecars at
/// `layout_epoch`.
#[must_use]
#[inline]
pub fn digests_path(segment: SegmentId, layout_epoch: LayoutEpoch) -> String {
    format!("{SEGMENTS}/{segment}/digests/e{}.bin", layout_epoch.get())
}

/// `patches/<segment_id:016x>/<tx:020>.nrmx`.
#[must_use]
#[inline]
pub fn patch_path(segment: SegmentId, tx: Tx) -> String {
    format!("{PATCHES}/{segment}/{:020}.nrmx", tx.get())
}

/// Whether `path` is a cumulative state patch
/// (`patches/<segment_id:016x>/<tx:020>.nrmx`).
#[must_use]
pub fn is_patch_file(path: &str) -> bool {
    let Some(rest) = path.strip_prefix(PATCHES).and_then(|r| r.strip_prefix('/')) else {
        return false;
    };
    let Some((segment, file)) = rest.split_once('/') else {
        return false;
    };
    let Some(stem) = file.strip_suffix(".nrmx") else {
        return false;
    };
    parse_segment_hex(segment).is_some() && parse_tx_digits(stem).is_some()
}

/// `changes/<tx:020>.parquet`.
#[must_use]
#[inline]
pub fn change_path(tx: Tx) -> String {
    format!("{CHANGES}/{:020}.parquet", tx.get())
}

/// `views/<tx:020>.json`.
#[must_use]
#[inline]
pub fn view_path(tx: Tx) -> String {
    format!("{VIEWS}/{:020}.json", tx.get())
}

/// `wal/<wal_id:016x>.parquet`.
#[must_use]
#[inline]
pub fn wal_path(wal_id: SegmentId) -> String {
    format!("{WAL}/{wal_id}.parquet")
}

/// `wal/<wal_id:016x>.patch.nrmx`.
#[must_use]
#[inline]
pub fn wal_patch_path(wal_id: SegmentId) -> String {
    format!("{WAL}/{wal_id}.patch.nrmx")
}

/// A key under `wal/`: an entry or its delta patch.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum WalFile {
    /// `wal/<wal_id>.parquet`.
    Data(SegmentId),
    /// `wal/<wal_id>.patch.nrmx`.
    DeltaPatch(SegmentId),
}

impl WalFile {
    /// The WAL entry the file belongs to.
    #[must_use]
    pub const fn wal_id(self) -> SegmentId {
        match self {
            Self::Data(id) | Self::DeltaPatch(id) => id,
        }
    }
}

/// Parses a `wal/` key; `None` for anything else.
#[must_use]
pub fn parse_wal_path(path: &str) -> Option<WalFile> {
    let name = path.strip_prefix(WAL)?.strip_prefix('/')?;
    if let Some(stem) = name.strip_suffix(".patch.nrmx") {
        return parse_segment_hex(stem).map(WalFile::DeltaPatch);
    }
    parse_segment_hex(name.strip_suffix(".parquet")?).map(WalFile::Data)
}

/// A 16-digit lowercase hexadecimal segment ID.
fn parse_segment_hex(s: &str) -> Option<SegmentId> {
    SegmentId::from_hex(s).ok()
}

/// `drafts/<draft_id>.json`.
///
/// # Errors
///
/// `invalid_request` when `draft_id` is not a valid name.
pub fn draft_path(draft_id: &str) -> Result<String> {
    validate_name("draft_id", draft_id)?;
    Ok(format!("{DRAFTS}/{draft_id}.json"))
}

/// The `draft_id` of a `drafts/<draft_id>.json` key.
#[must_use]
pub fn parse_draft_path(path: &str) -> Option<&str> {
    json_stem(DRAFTS, path).filter(|s| is_valid_name(s))
}

/// The shard of the `batch_id` index that holds `batch_id`: its first two
/// characters when both are ASCII alphanumerics, else [`BATCH_SHARD_MISC`].
#[must_use]
pub fn batch_shard(batch_id: &str) -> String {
    match batch_id.as_bytes() {
        [a, b, ..] if a.is_ascii_alphanumeric() && b.is_ascii_alphanumeric() => {
            let mut shard = String::with_capacity(2);
            shard.push(char::from(*a));
            shard.push(char::from(*b));
            shard
        }
        _ => BATCH_SHARD_MISC.to_owned(),
    }
}

/// `_batches/<shard>.json`.
///
/// # Errors
///
/// `invalid_request` when `shard` is not a valid name.
pub fn batch_shard_path(shard: &str) -> Result<String> {
    validate_name("batch index shard", shard)?;
    Ok(format!("{BATCH_SHARDS}/{shard}.json"))
}

/// The shard of a `_batches/<shard>.json` key.
#[must_use]
pub fn parse_batch_shard_path(path: &str) -> Option<&str> {
    json_stem(BATCH_SHARDS, path).filter(|s| is_valid_name(s))
}

/// `staging/<batch_id>`.
#[must_use]
#[inline]
pub fn staging_dir(batch: &BatchId) -> String {
    format!("{STAGING}/{}", batch.as_str())
}

/// `staging/<batch_id>/<rel>`; `rel` may contain `/`-separated components,
/// each a valid name.
///
/// # Errors
///
/// `invalid_request` when `rel` is empty or any component is not a valid name.
pub fn staging_path(batch: &BatchId, rel: &str) -> Result<String> {
    if rel.is_empty() {
        return Err(NormaError::invalid_request("empty staging file name"));
    }
    for part in rel.split('/') {
        validate_name("staging path component", part)?;
    }
    Ok(format!("{STAGING}/{}/{rel}", batch.as_str()))
}

/// `leases/<reader_id>.json`.
///
/// # Errors
///
/// `invalid_request` when `reader_id` is not a valid name.
pub fn lease_path(reader_id: &str) -> Result<String> {
    validate_name("reader_id", reader_id)?;
    Ok(format!("{LEASES}/{reader_id}.json"))
}

/// `pins/<pin_id>.json`.
///
/// # Errors
///
/// `invalid_request` when `pin_id` is not a valid name.
pub fn pin_path(pin_id: &str) -> Result<String> {
    validate_name("pin_id", pin_id)?;
    Ok(format!("{PINS}/{pin_id}.json"))
}

/// `gc/<tx:020>.json`.
#[must_use]
#[inline]
pub fn gc_plan_path(tx: Tx) -> String {
    format!("{GC}/{:020}.json", tx.get())
}

/// The `tx` of a GC plan key (`gc/<20 digits>.json`).
#[must_use]
pub fn parse_gc_plan_tx(path: &str) -> Option<Tx> {
    let name = path.strip_prefix(GC)?.strip_prefix('/')?;
    parse_tx_digits(name.strip_suffix(".json")?)
}

/// `multipart/<sha256(path NUL upload_id)>.json`: the journal record of one
/// in-flight multipart upload of the segment file `rel_path`.
#[must_use]
pub fn multipart_record_path(rel_path: &str, upload_id: &str) -> String {
    let mut material = Vec::with_capacity(rel_path.len() + upload_id.len() + 1);
    material.extend_from_slice(rel_path.as_bytes());
    material.push(0);
    material.extend_from_slice(upload_id.as_bytes());
    format!("{MULTIPART}/{}.json", Sha256::digest(&material))
}

/// Whether `path` is a file of a segment directory
/// (`segments/<segment_id>/...`), the only keys that may be written by
/// multipart upload (spec 02 §2.1). `wal/` files are never segment files:
/// they are always written with a single create-if-absent PUT.
#[must_use]
pub fn is_segment_file(path: &str) -> bool {
    let Some(rest) = path
        .strip_prefix(SEGMENTS)
        .and_then(|r| r.strip_prefix('/'))
    else {
        return false;
    };
    let Some((segment, file)) = rest.split_once('/') else {
        return false;
    };
    segment.len() == 16
        && segment
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        && !file.is_empty()
        && file.split('/').all(is_valid_name)
}

/// The stem of `<prefix>/<stem>.json`, for lease and pin keys.
#[must_use]
pub fn json_stem<'a>(prefix: &str, path: &'a str) -> Option<&'a str> {
    let stem = path
        .strip_prefix(prefix)?
        .strip_prefix('/')?
        .strip_suffix(".json")?;
    (!stem.is_empty() && !stem.contains('/')).then_some(stem)
}

/// The longest name accepted as one key component.
pub const MAX_NAME_LEN: usize = 128;

/// Checks that `name` is safe as one key component: 1 to 128 characters of
/// `[A-Za-z0-9._@:-]`, not starting with `.`.
///
/// This keeps caller-chosen identifiers (pin IDs, reader IDs, table names)
/// from escaping their directory or colliding with another layout prefix.
///
/// # Errors
///
/// `invalid_request` naming `what` when `name` is not a valid key component.
pub fn validate_name(what: &str, name: &str) -> Result<()> {
    if is_valid_name(name) {
        Ok(())
    } else {
        Err(NormaError::invalid_request(format!(
            "{what} {name:?} must be 1-{MAX_NAME_LEN} characters of [A-Za-z0-9._@:-] \
             and must not start with '.'"
        )))
    }
}

/// Whether `name` is safe as one key component (see [`validate_name`]).
/// Allocation-free and usable in `const` contexts.
#[must_use]
pub const fn is_valid_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > MAX_NAME_LEN || bytes[0] == b'.' {
        return false;
    }
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if !(b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'@' | b':')) {
            return false;
        }
        i += 1;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn system_of_record_keys() {
        let id = SegmentId::new(0xa2).unwrap();
        assert_eq!(wal_path(id), "wal/00000000000000a2.parquet");
        assert_eq!(wal_patch_path(id), "wal/00000000000000a2.patch.nrmx");
        assert_eq!(parse_wal_path(&wal_path(id)), Some(WalFile::Data(id)));
        assert_eq!(
            parse_wal_path(&wal_patch_path(id)),
            Some(WalFile::DeltaPatch(id))
        );
        assert_eq!(WalFile::DeltaPatch(id).wal_id(), id);
        for bad in [
            "wal/a2.parquet",
            "wal/00000000000000A2.parquet",
            "wal/00000000000000a2.json",
            "wal/0000000000000000.parquet",
            "segments/00000000000000a2.parquet",
            "wal/x/00000000000000a2.parquet",
        ] {
            assert_eq!(parse_wal_path(bad), None, "{bad}");
        }
        assert!(!is_segment_file(&wal_path(id)));
        assert!(!is_segment_file(&wal_patch_path(id)));
        assert_eq!(draft_path("d-1").unwrap(), "drafts/d-1.json");
        assert_eq!(parse_draft_path("drafts/d-1.json"), Some("d-1"));
        assert!(draft_path("../x").is_err());
        assert_eq!(parse_draft_path("drafts/a/b.json"), None);
        assert_eq!(batch_shard("01JREQ1"), "01");
        assert_eq!(batch_shard("x"), BATCH_SHARD_MISC);
        assert_eq!(batch_shard("é1"), BATCH_SHARD_MISC);
        assert_eq!(batch_shard("-a"), BATCH_SHARD_MISC);
        assert_eq!(batch_shard_path("01").unwrap(), "_batches/01.json");
        assert_eq!(
            batch_shard_path(BATCH_SHARD_MISC).unwrap(),
            "_batches/_misc.json"
        );
        assert_eq!(parse_batch_shard_path("_batches/01.json"), Some("01"));
        assert_eq!(parse_batch_shard_path(BATCH_INDEX), None);
        assert_eq!(DELETING, "_deleting.json");
    }

    fn tx(n: u64) -> Tx {
        Tx::new(n).unwrap()
    }

    #[test]
    fn paths_match_spec() {
        let seg = SegmentId::new(0xa1).unwrap();
        let epoch = LayoutEpoch::new(2).unwrap();
        assert_eq!(manifest_path(tx(42)), "manifests/00000000000000000042.json");
        assert_eq!(
            manifest_path(Tx::MAX),
            "manifests/18446744073709551615.json"
        );
        assert_eq!(
            canonical_path(seg, "versions").unwrap(),
            "segments/00000000000000a1/canonical/versions.parquet"
        );
        assert_eq!(
            canonical_path(seg, "vectors.body").unwrap(),
            "segments/00000000000000a1/canonical/vectors.body.parquet"
        );
        assert_eq!(
            index_path(seg, epoch, "rows").unwrap(),
            "segments/00000000000000a1/index/e2/rows.nrmx"
        );
        assert_eq!(
            patch_path(seg, tx(7)),
            "patches/00000000000000a1/00000000000000000007.nrmx"
        );
        assert_eq!(change_path(tx(7)), "changes/00000000000000000007.parquet");
        assert_eq!(view_path(tx(7)), "views/00000000000000000007.json");
        assert_eq!(gc_plan_path(tx(7)), "gc/00000000000000000007.json");
        assert_eq!(lease_path("q-7f3a").unwrap(), "leases/q-7f3a.json");
        assert_eq!(
            pin_path("audit-2026-q4").unwrap(),
            "pins/audit-2026-q4.json"
        );
        let h = Sha256::digest(b"x");
        assert_eq!(pack_path(&h), format!("packs/{}.toml", h.to_hex()));
        let b = BatchId::generate();
        assert_eq!(
            staging_path(&b, "input/records.ndjson").unwrap(),
            format!("staging/{}/input/records.ndjson", b.as_str())
        );
    }

    #[test]
    fn single_format_paths_match_legacy_construction() {
        let seg = SegmentId::new(0xdead_beef).unwrap();
        let h = Sha256::digest(b"pack");
        for n in [1, 7, 42, u64::MAX] {
            let t = tx(n);
            assert_eq!(manifest_path(t), format!("manifests/{}.json", tx_digits(t)));
            assert_eq!(change_path(t), format!("changes/{}.parquet", tx_digits(t)));
            assert_eq!(view_path(t), format!("views/{}.json", tx_digits(t)));
            assert_eq!(gc_plan_path(t), format!("gc/{}.json", tx_digits(t)));
            assert_eq!(
                patch_path(seg, t),
                format!("patches/{}/{}.nrmx", seg.to_hex(), tx_digits(t))
            );
        }
        assert_eq!(segment_dir(seg), format!("segments/{}", seg.to_hex()));
        assert_eq!(pack_path(&h), format!("packs/{}.toml", h.to_hex()));
        let b = BatchId::generate();
        assert_eq!(staging_dir(&b), format!("staging/{}", b.as_str()));
        assert_eq!(
            staging_path(&b, "x/y").unwrap(),
            format!("{}/x/y", staging_dir(&b))
        );
        const _: () = assert!(is_valid_name("rows") && !is_valid_name(".x"));
    }

    #[test]
    fn manifest_tx_round_trip() {
        for n in [1, 42, 999_999, u64::MAX] {
            assert_eq!(parse_manifest_tx(&manifest_path(tx(n))), Some(tx(n)));
        }
        for bad in [
            "manifests/42.json",
            "manifests/00000000000000000000.json",
            "manifests/0000000000000000004a.json",
            "manifests/00000000000000000042.json.tmp",
            "manifest/00000000000000000042.json",
            "x/manifests/00000000000000000042.json",
            "manifests/99999999999999999999.json",
        ] {
            assert_eq!(parse_manifest_tx(bad), None, "{bad}");
        }
        assert_eq!(parse_gc_plan_tx(&gc_plan_path(tx(9))), Some(tx(9)));
        assert_eq!(json_stem(PINS, "pins/a.json"), Some("a"));
        assert_eq!(json_stem(PINS, "pins/a/b.json"), None);
    }

    #[test]
    fn segment_files_are_recognised() {
        let seg = SegmentId::new(0xa1).unwrap();
        let epoch = LayoutEpoch::new(2).unwrap();
        assert!(is_segment_file(&canonical_path(seg, "versions").unwrap()));
        assert!(is_segment_file(&index_path(seg, epoch, "rows").unwrap()));
        for other in [
            manifest_path(tx(1)),
            MARKER.to_owned(),
            HEAD.to_owned(),
            pin_path("p").unwrap(),
            pack_path(&Sha256::digest(b"p")),
            patch_path(seg, tx(1)),
            change_path(tx(1)),
            segment_dir(seg),
            "segments/00000000000000A1/canonical/x.parquet".to_owned(),
            "segments/a1/canonical/x.parquet".to_owned(),
            "segments/00000000000000a1/../x".to_owned(),
            "segments/00000000000000a1/".to_owned(),
        ] {
            assert!(!is_segment_file(&other), "{other}");
        }
    }

    #[test]
    fn multipart_records_are_keyed_by_path_and_upload() {
        let a = multipart_record_path("segments/00000000000000a1/canonical/v.parquet", "u1");
        let b = multipart_record_path("segments/00000000000000a1/canonical/v.parquet", "u2");
        assert_ne!(a, b);
        assert!(json_stem(MULTIPART, &a).is_some_and(|s| s.len() == 64));
        assert_eq!(
            a,
            multipart_record_path("segments/00000000000000a1/canonical/v.parquet", "u1")
        );
    }

    #[test]
    fn names_are_validated() {
        for bad in ["", ".", "..", "../x", "a/b", ".hidden", "a b", "é"] {
            assert!(validate_name("x", bad).is_err(), "{bad:?}");
            assert!(pin_path(bad).is_err());
        }
        assert!(validate_name("x", &"a".repeat(129)).is_err());
        assert!(validate_name("x", "alice@example.org:1").is_ok());
        let b = BatchId::generate();
        assert!(staging_path(&b, "a//b").is_err());
        assert!(staging_path(&b, "../x").is_err());
        assert!(staging_path(&b, "").is_err());
    }
}
