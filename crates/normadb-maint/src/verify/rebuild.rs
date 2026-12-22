//! The `rebuild` check: G-REBUILD (spec 07 §7).
//!
//! * **Sidecars.** Every sidecar of every live segment is rebuilt from the
//!   canonical rows live at its build commit (including the temporal
//!   sidecar's `vast`, `eto`, `frag`, shadow directory and `meta`, the
//!   `void` and `assertion/unknown` bitmaps, the 40-byte graph entries and
//!   the hints `hast` section) and compared byte for byte with the recorded
//!   hash and the stored bytes. A stored sidecar at a known older kind
//!   version is reported as a `stale` issue (needs a rebuild), never as a
//!   hash mismatch. The rebuilt zone map (`min_asserted_at`,
//!   `has_undated`, …) must equal the manifest's.
//! * **State patches.** Every live patch is rebuilt with
//!   [`normadb_write::commit::rebuild_segment_patch`] from the canonical rows at
//!   the patch's commit, under the pack and layout epoch its header names,
//!   and compared byte for byte (24-byte overrides and `soff`/`srec` shadow
//!   lists included). The patch must also not be stale: rebuilt from the
//!   head state it holds the same overrides. A segment without a patch must
//!   need none at the head. A patch written at commit `t` covers the
//!   write-ahead log entries at or below `t`; later entries' changes are
//!   carried by their delta patches.
//! * **Lexical totals.** Once every sidecar matches, the head's
//!   `lexical_stats` must equal the sum of what each live segment and
//!   write-ahead log entry contributes, computed from its rows. Lexical
//!   scores use these totals. Compacting every segment while the log is
//!   empty, or a layout rebuild, corrects totals that are too low.
//! * **Block digests.** Every live segment's block digests sidecar is
//!   rebuilt from the bytes of the canonical files and sidecars it covers,
//!   read straight from the store, and compared with the recorded hash. A
//!   segment written before format 4 has none and is not reported.
//! * **Delta patches.** Every live WAL entry's delta patch is rebuilt with
//!   [`normadb_write::commit::rebuild_wal_delta_patch`] from the canonical rows of
//!   the manifest that wrote it and compared byte for byte (D44); an entry
//!   whose commit state lost a file to erasure or retention is skipped.
//!
//! Object reads (segment metadata, `rows` sidecars, stored patches, stored
//! sidecar bytes) run concurrently in bounded windows; every finding is
//! still produced in manifest (and sidecar-name) order, so the report is
//! identical to a sequential run. Rebuilds themselves stay sequential: each
//! holds a whole segment in memory.

use std::collections::{BTreeMap, BTreeSet};

use normadb_pack::DomainPack;
use normadb_sidecar::container::NrmxLayout;
use normadb_sidecar::RowsSidecar;
use normadb_store::offload::{hash_in_place, in_place, off_worker};
use normadb_store::{
    is_missing_object, DatabaseStore, FileDigests, LexicalFieldStats, Manifest, SegmentDigests,
    SegmentEntry,
};
use normadb_types::{LayoutEpoch, NormaError, Result, SegmentId, Sha256, Tx};
use normadb_write::build::segment::{
    lexical_stats_only, load_segment_data, load_wal_data, rebuild_segment_sidecars_from_canonical,
    LoadScope,
};
use normadb_write::build::{DatabaseSnapshot, PackAnalyzers};
use normadb_write::commit::{
    rebuild_segment_patch, rebuild_wal_delta_patch, segment_patch_overrides,
};

use super::{CheckResult, Issues, VerifyCheck};
use crate::content::{
    add_stats, load_segments_ordered, pack_for, read_pack_by_hash, rows_of, snapshot_of,
};
use crate::fanout::{join_ordered, IO_CONCURRENCY};

/// The most sidecar bytes a stale check reads: one header.
const HEADER_LEN_U64: u64 = 64;

/// The pack a segment's sidecars were built under, as named by the header
/// of its first readable sidecar. Online pack changes keep sidecars built
/// under an earlier pack, whose hash their headers embed. Using the header
/// is sound: the rebuilt bytes are still compared with the recorded hash,
/// which covers the header too.
async fn build_pack_of(store: &DatabaseStore, seg: &SegmentEntry) -> Option<Sha256> {
    for f in &seg.index {
        let Ok(bytes) = store.client().get(&f.path).await else {
            continue;
        };
        if let Ok(h) = NrmxLayout::parse_header(&bytes) {
            return Some(Sha256(h.params.pack_sha256));
        }
    }
    None
}

/// Rebuilds every live state patch and checks that no segment lacks one it
/// needs (see the module documentation).
async fn check_patches(
    store: &DatabaseStore,
    head: &Manifest,
    packs: &mut BTreeMap<Sha256, DomainPack>,
    is: &mut Issues,
) {
    let meta = match load_segments_ordered(store, &head.segments, LoadScope::Metadata).await {
        Ok(meta) => meta,
        Err((id, e)) => {
            is.add("patch", format!("segment {id}"), e.message().to_owned());
            return;
        }
    };
    let Some(head_pack) = packs.get(&head.pack.sha256).cloned() else {
        is.add(
            "pack",
            head.pack.path.clone(),
            "the head pack is not loaded",
        );
        return;
    };
    let head_snap = snapshot_of(
        &head_pack,
        Some(head.tx),
        meta.iter().map(|(id, d)| (*id, d)),
    );
    let mut wal = Vec::with_capacity(head.wal.len());
    for w in &head.wal {
        match load_wal_data(store, w).await {
            Ok(d) => wal.push((w.id, w.tx, d)),
            Err(e) => {
                is.add("wal", format!("wal entry {}", w.id), e.message().to_owned());
                return;
            }
        }
    }
    check_wal_patches(store, head, &head_pack, &meta, &wal, is).await;
    let cx = PatchContext {
        store,
        head,
        head_pack: &head_pack,
        head_snap: &head_snap,
        meta: &meta,
        wal: &wal,
    };
    let mut snaps: BTreeMap<Tx, DatabaseSnapshot> = BTreeMap::new();
    for window in head.segments.chunks(IO_CONCURRENCY) {
        let reads: Vec<_> = window
            .iter()
            .map(|seg| async move {
                let rows = rows_of(store, seg).await;
                let stored = match &seg.patch {
                    Some(p) => Some(store.client().get(&p.path).await),
                    None => None,
                };
                (rows, stored)
            })
            .collect();
        let fetched = join_ordered(reads, IO_CONCURRENCY).await;
        for (seg, (rows, stored)) in window.iter().zip(fetched) {
            check_patch(&cx, packs, &mut snaps, seg, rows, stored, is).await;
        }
    }
    in_place(|| drop((snaps, head_snap, meta, wal)));
}

/// What every segment's patch check shares (read-only).
struct PatchContext<'a> {
    store: &'a DatabaseStore,
    head: &'a Manifest,
    head_pack: &'a DomainPack,
    head_snap: &'a DatabaseSnapshot,
    meta: &'a [(SegmentId, normadb_write::build::SegmentData)],
    wal: &'a [(SegmentId, Tx, normadb_write::build::SegmentData)],
}

/// Checks the state patch (or its absence) of one segment, from its
/// prefetched `rows` sidecar and stored patch bytes.
async fn check_patch(
    cx: &PatchContext<'_>,
    packs: &mut BTreeMap<Sha256, DomainPack>,
    snaps: &mut BTreeMap<Tx, DatabaseSnapshot>,
    seg: &SegmentEntry,
    rows: Result<RowsSidecar>,
    stored: Option<Result<bytes::Bytes>>,
    is: &mut Issues,
) {
    let PatchContext {
        store,
        head,
        head_pack,
        head_snap,
        meta,
        wal,
    } = *cx;
    let with_wal = |as_of: Tx, through: Tx| -> DatabaseSnapshot {
        let logged = wal
            .iter()
            .filter(|(_, t, _)| *t <= through)
            .map(|(id, _, d)| (*id, d));
        snapshot_of(
            head_pack,
            Some(as_of),
            meta.iter().map(|(id, d)| (*id, d)).chain(logged),
        )
    };
    let at = |tx: Tx| -> DatabaseSnapshot { with_wal(tx, tx) };
    let target = format!("segment {}", seg.id);
    let rows = match rows {
        Ok(r) => r,
        Err(e) => {
            is.add(
                "patch",
                target,
                format!("rows sidecar unreadable: {}", e.message()),
            );
            return;
        }
    };
    let Some(p) = &seg.patch else {
        is.checked += 1;
        let (overrides, tomb) =
            match in_place(|| segment_patch_overrides(head_pack, head_snap, seg, &rows)) {
                Ok(needed) => needed,
                Err(e) => {
                    is.add("patch", target, e.message().to_owned());
                    return;
                }
            };
        if !overrides.is_empty() || !tomb.is_empty() {
            is.add(
                "patch",
                target,
                format!(
                    "the segment has no state patch, but the state at tx {} needs {} \
                     override(s) and {} edge tombstone(s)",
                    head.tx,
                    overrides.len(),
                    tomb.len()
                ),
            );
        }
        return;
    };
    is.checked += 1;
    let stored = match stored {
        Some(Ok(b)) => b,
        Some(Err(e)) => {
            is.add("patch", p.path.clone(), e.message().to_owned());
            return;
        }
        None => return,
    };
    let stored_sha = Sha256::digest(&stored);
    if stored_sha != p.sha256 {
        is.add(
            "patch",
            p.path.clone(),
            format!(
                "stored patch has sha256 {stored_sha}, the manifest records {}",
                p.sha256
            ),
        );
    }
    let (pack_sha, epoch) = match NrmxLayout::parse_header(&stored) {
        Ok(h) => (
            Sha256(h.params.pack_sha256),
            LayoutEpoch::new(h.params.layout_epoch),
        ),
        Err(_) => (head.pack.sha256, Some(head.layout_epoch)),
    };
    let epoch = epoch.unwrap_or(head.layout_epoch);
    let pack = match pack_for(store, packs, pack_sha).await {
        Ok(p) => p,
        Err(e) => {
            is.add(
                "pack",
                target,
                format!("the pack the patch was written under is unreadable: {e}"),
            );
            return;
        }
    };
    let snap = snaps.entry(p.tx).or_insert_with(|| at(p.tx));
    match in_place(|| rebuild_segment_patch(pack, epoch, snap, seg, &rows, p.tx)) {
        Err(e) => is.add(
            "patch",
            p.path.clone(),
            format!("the patch cannot be rebuilt: {}", e.message()),
        ),
        Ok(None) => is.add(
            "patch",
            p.path.clone(),
            format!(
                "the manifest names a patch, but the state at tx {} needs none",
                p.tx
            ),
        ),
        Ok(Some(bytes)) => {
            let h = Sha256::digest(&bytes);
            if h != p.sha256 {
                is.add(
                    "patch",
                    p.path.clone(),
                    format!(
                        "rebuilt patch has sha256 {h}, the manifest records {}",
                        p.sha256
                    ),
                );
            }
        }
    }
    let logged_snap;
    let current = if wal.iter().any(|(_, t, _)| *t <= p.tx) {
        logged_snap = with_wal(head.tx, p.tx);
        &logged_snap
    } else {
        head_snap
    };
    match in_place(|| rebuild_segment_patch(pack, epoch, current, seg, &rows, p.tx)) {
        Ok(Some(bytes)) if Sha256::digest(&bytes) == p.sha256 => {}
        Ok(_) | Err(_) => is.add(
            "patch",
            p.path.clone(),
            format!(
                "the patch (as of tx {}) is stale: the state at tx {} needs different \
                 overrides",
                p.tx, head.tx
            ),
        ),
    }
}

/// The rows live at manifest `m`: segment metadata and WAL entries, taken
/// from the head's already-loaded rows when the same entry is still live,
/// read otherwise. `None` when a file is gone (an erasure or retention
/// collected it), so the state at `m` cannot be rebuilt exactly.
async fn rows_at(
    store: &DatabaseStore,
    m: &Manifest,
    meta: &[(SegmentId, normadb_write::build::SegmentData)],
    wal: &[(SegmentId, Tx, normadb_write::build::SegmentData)],
) -> Result<Option<Vec<(SegmentId, normadb_write::build::SegmentData)>>> {
    let known: BTreeMap<SegmentId, &normadb_write::build::SegmentData> = meta
        .iter()
        .map(|(i, d)| (*i, d))
        .chain(wal.iter().map(|(i, _, d)| (*i, d)))
        .collect();
    let mut out = Vec::with_capacity(m.segments.len() + m.wal.len());
    for s in &m.segments {
        let d = match known.get(&s.id) {
            Some(d) => (*d).clone(),
            None => match load_segment_data(store, s, LoadScope::Metadata).await {
                Ok(d) => d,
                Err(e) if is_missing_object(&e) => return Ok(None),
                Err(e) => return Err(e),
            },
        };
        out.push((s.id, d));
    }
    for w in &m.wal {
        let d = match known.get(&w.id) {
            Some(d) => (*d).clone(),
            None => match load_wal_data(store, w).await {
                Ok(d) => d,
                Err(e) if is_missing_object(&e) => return Ok(None),
                Err(e) => return Err(e),
            },
        };
        out.push((w.id, d));
    }
    Ok(Some(out))
}

/// Rebuilds the delta patch of every live WAL entry from the canonical
/// rows of the manifest that wrote it and compares it byte for byte with
/// the manifest and the stored file. An entry whose commit state is no
/// longer complete (a file of that manifest was collected) is skipped.
async fn check_wal_patches(
    store: &DatabaseStore,
    head: &Manifest,
    pack: &DomainPack,
    meta: &[(SegmentId, normadb_write::build::SegmentData)],
    wal: &[(SegmentId, Tx, normadb_write::build::SegmentData)],
    is: &mut Issues,
) {
    for (entry, (id, tx, data)) in head.wal.iter().zip(wal) {
        let target = format!("wal entry {id}");
        let at = match store.read_manifest_arc(*tx).await {
            Ok((m, _)) => rows_at(store, &m, meta, wal).await,
            Err(e) if is_missing_object(&e) => Ok(None),
            Err(e) => Err(e),
        };
        let rows = match at {
            Ok(Some(rows)) => rows,
            Ok(None) => continue,
            Err(e) => {
                is.add("wal_patch", target, e.message().to_owned());
                continue;
            }
        };
        is.checked += 1;
        let post = snapshot_of(pack, Some(*tx), rows.iter().map(|(i, d)| (*i, d)));
        drop(rows);
        let rebuilt = match in_place(|| {
            rebuild_wal_delta_patch(pack, head.layout_epoch, &post, *id, data, *tx)
        }) {
            Ok(r) => r,
            Err(e) => {
                is.add(
                    "wal_patch",
                    target,
                    format!("the delta patch cannot be rebuilt: {}", e.message()),
                );
                continue;
            }
        };
        match (&entry.delta_patch, rebuilt) {
            (None, None) => {}
            (None, Some(_)) => is.add(
                "wal_patch",
                target,
                format!("the entry names no delta patch, but the state at tx {tx} needs one"),
            ),
            (Some(p), None) => is.add(
                "wal_patch",
                p.path.clone(),
                format!("the entry names a delta patch, but the state at tx {tx} needs none"),
            ),
            (Some(p), Some(bytes)) => {
                let h = Sha256::digest(&bytes);
                if h != p.sha256 {
                    is.add(
                        "wal_patch",
                        p.path.clone(),
                        format!(
                            "rebuilt delta patch has sha256 {h}, the manifest records {}",
                            p.sha256
                        ),
                    );
                    continue;
                }
                match store.client().get(&p.path).await {
                    Ok(stored) if Sha256::digest(&stored) == h => {}
                    Ok(stored) => is.add(
                        "wal_patch",
                        p.path.clone(),
                        format!(
                            "stored delta patch has sha256 {}, a rebuild yields {h}",
                            Sha256::digest(&stored)
                        ),
                    ),
                    Err(e) => is.add("wal_patch", p.path.clone(), e.message().to_owned()),
                }
            }
        }
    }
}

pub(super) async fn check_rebuild(store: &DatabaseStore, head: &Manifest) -> CheckResult {
    let mut is = Issues::default();
    let head_pack = match store.read_pack(&head.pack).await {
        Ok(p) => p,
        Err(e) => {
            is.add("pack", head.pack.path.clone(), e.message().to_owned());
            return is.finish(VerifyCheck::Rebuild);
        }
    };
    let mut packs: BTreeMap<Sha256, DomainPack> = BTreeMap::new();
    packs.insert(head.pack.sha256, head_pack.clone());
    let mut totals = BTreeMap::new();
    for seg in &head.segments {
        let target = format!("segment {}", seg.id);
        let sha = build_pack_of(store, seg).await.unwrap_or(head.pack.sha256);
        if let std::collections::btree_map::Entry::Vacant(slot) = packs.entry(sha) {
            match read_pack_by_hash(store, sha).await {
                Ok(p) => {
                    slot.insert(p);
                }
                Err(e) => {
                    is.add(
                        "pack",
                        target,
                        format!("the pack its sidecars were built under is unreadable: {e}"),
                    );
                    continue;
                }
            }
        }
        let Some(pack) = packs.get(&sha) else {
            continue;
        };
        let built = match rebuild_segment_sidecars_from_canonical(
            store,
            head,
            pack,
            seg.id,
            head.layout_epoch,
        )
        .await
        {
            Ok(b) => b,
            Err(e) => {
                is.add(
                    "rebuild",
                    target,
                    format!("sidecars cannot be rebuilt: {}", e.message()),
                );
                continue;
            }
        };
        is.checked += 1;
        if built.zone != seg.zone {
            is.add(
                "zone",
                target.clone(),
                format!(
                    "rebuilt zone map {:?} differs from the manifest's {:?}",
                    built.zone, seg.zone
                ),
            );
        }
        let rebuilt = in_place(|| built.hashes());
        add_stats(&mut totals, &built.lexical_stats);
        drop(built);
        let recorded: BTreeMap<&str, _> = seg.index.iter().map(|f| (f.name.as_str(), f)).collect();
        for name in rebuilt.keys() {
            if !recorded.contains_key(name.as_str()) {
                is.add(
                    "rebuild",
                    target.clone(),
                    format!("rebuilding yields sidecar {name:?}, which the manifest does not list"),
                );
            }
        }
        let findings: Vec<_> = recorded
            .iter()
            .map(|(&name, &f)| {
                let expected = rebuilt.get(name).copied();
                async move {
                    let (rule, msg) = match expected {
                        None => (
                            "rebuild",
                            format!("sidecar {name:?} is not produced by a rebuild"),
                        ),
                        Some(h) if h != f.sha256 => {
                            let stale = match store
                                .client()
                                .get_range(&f.path, 0..HEADER_LEN_U64)
                                .await
                            {
                                Ok(bytes) => NrmxLayout::parse_header(&bytes)
                                    .ok()
                                    .and_then(|h| h.stale()),
                                Err(_) => None,
                            };
                            match stale {
                                Some(st) => (
                                    "stale",
                                    format!(
                                        "sidecar {name:?} is stale at kind version {} (current kind version {}); needs a rebuild",
                                        st.kind_version, st.current_version
                                    ),
                                ),
                                None => (
                                    "rebuild",
                                    format!(
                                        "rebuilt sidecar {name:?} has sha256 {h}, the manifest records {}",
                                        f.sha256
                                    ),
                                ),
                            }
                        }
                        Some(h) => match store.client().get(&f.path).await {
                            Ok(bytes) => {
                                let stored = hash_in_place(&bytes, Sha256::digest);
                                if stored == h {
                                    return None;
                                }
                                (
                                    "rebuild",
                                    format!(
                                        "stored sidecar {name:?} has sha256 {stored}, a rebuild yields {h}"
                                    ),
                                )
                            }
                            Err(e) => ("rebuild", e.message().to_owned()),
                        },
                    };
                    Some((rule, f.path.clone(), msg))
                }
            })
            .collect();
        is.checked += u64::try_from(findings.len()).unwrap_or(u64::MAX);
        for (rule, path, msg) in join_ordered(findings, IO_CONCURRENCY)
            .await
            .into_iter()
            .flatten()
        {
            is.add(rule, path, msg);
        }
        check_digests(store, seg, &mut is).await;
    }
    if is.list.is_empty() {
        check_lexical_totals(store, head, &head_pack, totals, &mut is).await;
    }
    check_patches(store, head, &mut packs, &mut is).await;
    is.finish(VerifyCheck::Rebuild)
}

/// Compares the head's `lexical_stats` with `totals`, the contributions of
/// the live segments, plus those of the write-ahead log entries. A field
/// without documents equals an absent one.
async fn check_lexical_totals(
    store: &DatabaseStore,
    head: &Manifest,
    pack: &DomainPack,
    mut totals: BTreeMap<String, LexicalFieldStats>,
    is: &mut Issues,
) {
    let logged = async {
        let analyzers = PackAnalyzers::compile(pack)?;
        for w in &head.wal {
            let data = load_wal_data(store, w).await?;
            add_stats(&mut totals, &lexical_stats_only(&analyzers, &data)?);
        }
        Ok::<_, NormaError>(())
    };
    if let Err(e) = logged.await {
        is.add("lexical_stats", None, e.message().to_owned());
        return;
    }
    is.checked += 1;
    let fields: BTreeSet<&String> = totals.keys().chain(head.lexical_stats.keys()).collect();
    for field in fields {
        let rows = totals.get(field).copied().unwrap_or_default();
        let recorded = head.lexical_stats.get(field).copied().unwrap_or_default();
        if rows != recorded {
            is.add(
                "lexical_stats",
                field.clone(),
                format!("the rows hold {rows:?}, the manifest records {recorded:?}"),
            );
        }
    }
}

/// Rebuilds the block digests sidecar of `seg` from the files it covers,
/// read straight from the store, and compares it with the recorded hash.
async fn check_digests(store: &DatabaseStore, seg: &SegmentEntry, is: &mut Issues) {
    let Some(recorded) = &seg.digests else {
        return;
    };
    is.checked += 1;
    let reads: Vec<_> = seg
        .digested_files()
        .map(|f| async move {
            let bytes = store.client().get(&f.path).await?;
            off_worker("block digests", move || {
                Ok(FileDigests::of_bytes(f.path, &bytes))
            })
            .await
        })
        .collect();
    let mut files = Vec::with_capacity(reads.len());
    for r in join_ordered(reads, IO_CONCURRENCY).await {
        match r {
            Ok(d) => files.push(d),
            Err(e) => {
                is.add("digests", recorded.path.clone(), e.message().to_owned());
                return;
            }
        }
    }
    let rebuilt = SegmentDigests::new(files).and_then(|d| d.to_bytes());
    match rebuilt.map(|b| Sha256::digest(&b)) {
        Ok(h) if h == recorded.sha256 => {}
        Ok(h) => is.add(
            "digests",
            recorded.path.clone(),
            format!(
                "rebuilt block digests have sha256 {h}, the manifest records {}",
                recorded.sha256
            ),
        ),
        Err(e) => is.add("digests", recorded.path.clone(), e.message().to_owned()),
    }
}
