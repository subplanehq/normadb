//! Sidecar inventories and G-REBUILD (spec 09 §1, §9 part 1).
//!
//! A sidecar is named in the vector files as `segment/<16 hex>/<name>` for
//! index sidecars (`rows`, `temporal`, `bitmaps`, `graph.out`, `graph.in`,
//! `hints`, `vector.<space>`, `lexical.<field>`, `uri`) and
//! `segment/<16 hex>/patch` for the segment's current state patch.

use std::collections::BTreeMap;

use normadb_pack::DomainPack;
use normadb_sidecar::{
    build_patch, ContainerParams, FetchedRanges, PatchOverride, RowsSidecar, VersionStateOverride,
};
use normadb_store::{DatabaseStore, FileRef, Manifest, SegmentEntry};
use normadb_types::{
    compute_shadows, EdgeOrd, LayoutEpoch, NormaError, ResolutionMember, Result, Sha256, Tx,
};
use normadb_write::build::rebuild_segment_sidecars_from_canonical;
use roaring::RoaringBitmap;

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
/// patch with the independent [`rebuild_patch`]; returns the SHA-256 of each
/// rebuilt file, keyed like [`manifest_sidecar_hashes`].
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
            if let Some(bytes) = rebuild_patch(&oracle, pack, s, &rows, m.layout_epoch, p.tx)? {
                out.insert(sidecar_key(&hex, "patch"), Sha256::digest(&bytes).to_hex());
            }
        }
    }
    Ok(out)
}

/// Rebuilds the state patch of segment `seg` as of commit `tx` from the
/// canonical state rows (spec 04 §11): each version whose content the
/// segment holds and that has a later state row, is erased or withdrawn, or
/// whose version key (of a superseding kind) saw activity after the segment,
/// with its latest state and complete shadow list; and a tombstone for each
/// edge with a state row in the segment that is superseded, erased or
/// withdrawn. `None` when the segment needs no patch.
///
/// # Errors
///
/// `rows_sidecar` is not a valid rows sidecar, or the patch cannot be
/// encoded.
pub fn rebuild_patch(
    oracle: &CanonicalOracle,
    pack: &DomainPack,
    seg: &SegmentEntry,
    rows_sidecar: &[u8],
    layout_epoch: LayoutEpoch,
    tx: Tx,
) -> Result<Option<Vec<u8>>> {
    let rows = RowsSidecar::open(rows_sidecar.to_vec())?;
    let mut overrides = Vec::new();
    for v in oracle.version_ids() {
        if oracle.version_segment(v) != Some(seg.id) {
            continue;
        }
        let Some(latest) = oracle.version_state(v, tx) else {
            continue;
        };
        let gone = oracle.version_gone(v, tx);
        let changed = oracle
            .version_state_rows(v)
            .iter()
            .any(|s| s.tx > seg.tx_max && s.tx <= tx);
        let key_active = oracle
            .key_activity(pack, v, tx)
            .is_some_and(|a| a > seg.tx_max);
        if !(changed || gone || key_active) {
            continue;
        }
        let Some(vord) = rows.find_version_ord(v) else {
            continue;
        };
        let shadows = if gone || !oracle.in_resolution_set(pack, v, tx) {
            Vec::new()
        } else {
            let members: Vec<ResolutionMember> = oracle
                .resolution_set(pack, v, tx)
                .into_iter()
                .filter_map(|w| {
                    let s = oracle.version_state(w, tx)?;
                    Some(ResolutionMember {
                        version_id: w,
                        valid_from: s.valid_from,
                        valid_to: s.valid_to,
                        asserted_at: s.asserted_at,
                        void: oracle.version(w)?.void,
                    })
                })
                .collect();
            compute_shadows(&members)
                .into_iter()
                .find(|(id, _)| *id == v)
                .map(|(_, r)| r)
                .unwrap_or_default()
        };
        overrides.push(PatchOverride {
            ord: vord,
            state: VersionStateOverride {
                valid_from: latest.valid_from,
                valid_to: latest.valid_to,
                asserted_at: latest.asserted_at,
                acl_set_id: latest.acl_set_id.get(),
                flags: latest.flags.bits(),
                lifecycle: latest.lifecycle,
                tier: pack.tier_by_name(&latest.tier).unwrap_or(0),
                gone,
            },
            shadows,
        });
    }
    let mut replaced = Vec::new();
    for e in oracle.edge_state_ids() {
        let states = oracle.edge_state_rows(e);
        if !states.iter().any(|(s, _)| *s == seg.id) {
            continue;
        }
        let superseded = states.iter().any(|(_, s)| s.tx > seg.tx_max && s.tx <= tx);
        if !superseded && !oracle.edge_gone(e, tx) {
            continue;
        }
        replaced.push(e);
    }
    let tomb: RoaringBitmap = rows
        .find_edge_ords(&replaced, &FetchedRanges::new(), 1)?
        .done()?
        .into_iter()
        .flatten()
        .map(EdgeOrd::get)
        .collect();
    if overrides.is_empty() && tomb.is_empty() {
        return Ok(None);
    }
    let params = ContainerParams::new(layout_epoch, seg.id, pack.hash());
    Ok(Some(build_patch(params, tx, &overrides, &tomb)?))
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
