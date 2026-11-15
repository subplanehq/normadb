//! Sidecar inventories and G-REBUILD (spec 09 §1, §9 part 1).
//!
//! A sidecar is named in the vector files as `segment/<16 hex>/<name>` for
//! index sidecars (`rows`, `temporal`, `bitmaps`, `graph.out`, `graph.in`,
//! `hints`, `vector.<space>`, `lexical.<field>`, `uri`) and
//! `segment/<16 hex>/patch` for the segment's current state patch.

use std::collections::BTreeMap;

use normadb_build::rebuild_segment_sidecars_from_canonical;
use normadb_pack::DomainPack;
use normadb_store::{DatabaseStore, FileRef, Manifest};
use normadb_types::{NormaError, Result, Sha256};

use crate::oracle::CanonicalOracle;

/// The vector-file key of a sidecar.
#[must_use]
pub fn sidecar_key(segment_hex: &str, name: &str) -> String {
    format!("segment/{segment_hex}/{name}")
}

/// The SHA-256 (hex) of every sidecar and state patch the manifest names,
/// as recorded in the manifest.
#[must_use]
pub fn manifest_sidecar_hashes(m: &Manifest) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for s in &m.segments {
        let hex = s.id.to_hex();
        for f in &s.index {
            out.insert(sidecar_key(&hex, &f.name), f.sha256.to_hex());
        }
        if let Some(p) = &s.patch {
            out.insert(sidecar_key(&hex, "patch"), p.sha256.to_hex());
        }
    }
    out
}

/// Reads every sidecar and patch the manifest names and hashes the bytes
/// actually stored (so a manifest that lies is caught too).
///
/// # Errors
///
/// Any store read error.
pub async fn stored_sidecar_hashes(
    store: &DatabaseStore,
    m: &Manifest,
) -> Result<BTreeMap<String, String>> {
    let mut out = BTreeMap::new();
    for s in &m.segments {
        let hex = s.id.to_hex();
        for f in &s.index {
            let bytes = store.client().get(&f.path).await?;
            out.insert(sidecar_key(&hex, &f.name), Sha256::digest(&bytes).to_hex());
        }
        if let Some(p) = &s.patch {
            let bytes = store.client().get(&p.path).await?;
            out.insert(sidecar_key(&hex, "patch"), Sha256::digest(&bytes).to_hex());
        }
    }
    Ok(out)
}

/// Rebuilds every index sidecar of every live segment from the canonical
/// files with `rebuild_segment_sidecars_from_canonical`, and every state
/// patch with the independent [`CanonicalOracle::rebuild_patch`]; returns
/// the SHA-256 of each rebuilt file, keyed like
/// [`manifest_sidecar_hashes`].
///
/// # Errors
///
/// Any store, decoding or rebuild error, or `corrupt` for a segment
/// without a `rows` sidecar.
pub async fn rebuilt_sidecar_hashes(
    store: &DatabaseStore,
    m: &Manifest,
    pack: &DomainPack,
) -> Result<BTreeMap<String, String>> {
    let mut out = BTreeMap::new();
    let oracle = CanonicalOracle::load(store, m).await?;
    for s in &m.segments {
        let hex = s.id.to_hex();
        let built =
            rebuild_segment_sidecars_from_canonical(store, m, pack, s.id, m.layout_epoch).await?;
        for (name, h) in built.hashes() {
            out.insert(sidecar_key(&hex, &name), h.to_hex());
        }
        if let Some(p) = &s.patch {
            let rows = s
                .index
                .iter()
                .find(|f| f.name == "rows")
                .ok_or_else(|| NormaError::corrupt("segment without rows"))?;
            let rows = store
                .read_file(&FileRef::new(rows.path.clone(), rows.size, rows.sha256))
                .await?;
            if let Some(bytes) = oracle.rebuild_patch(pack, s, &rows, m.layout_epoch, p.tx)? {
                out.insert(sidecar_key(&hex, "patch"), Sha256::digest(&bytes).to_hex());
            }
        }
    }
    Ok(out)
}

/// The kinds of sidecar present in an inventory (the part after the
/// segment), sorted and without duplicates.
#[must_use]
pub fn sidecar_kinds(hashes: &BTreeMap<String, String>) -> Vec<String> {
    let mut kinds: Vec<&str> = hashes
        .keys()
        .filter_map(|k| k.splitn(3, '/').nth(2))
        .collect();
    kinds.sort_unstable();
    kinds.dedup();
    kinds.into_iter().map(str::to_owned).collect()
}
