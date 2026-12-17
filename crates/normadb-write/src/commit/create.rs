//! Database creation (spec 03 §5, spec 08 §3.1).

use std::collections::BTreeMap;

use normadb_pack::DomainPack;
use normadb_store::{
    CommitSummary, DatabaseStore, Manifest, NextIds, PackRef, WriterInfo, MANIFEST_FORMAT,
};
use normadb_types::{
    CommitKind, DbId, DbSettings, ErrorCode, LayoutEpoch, NormaError, Result, Sha256, TimestampUs,
    Tx,
};

use crate::commit::changelog::write_view;

/// Creates a database in an empty location: writes the marker
/// (`_normadb.json`, a fresh UUID v4 `db_id`), the pack file
/// `packs/<pack_hash>.toml` and commits manifest `tx = 1` (kind `create`,
/// no segments, `writer.epoch = 1`, `layout_epoch = 1`, every `next` mark
/// at 1), then writes `views/1.json`.
///
/// A location that already holds a database, or the manifest log of one
/// left without its marker, is `conflict`: a leftover log is never adopted.
///
/// # Errors
///
/// `conflict` when the location already holds a database or a manifest
/// log, and store errors writing the marker, the pack, the manifest or the
/// view.
pub async fn create_database(
    store: &DatabaseStore,
    pack: &DomainPack,
    settings: Option<DbSettings>,
    writer_id: &str,
) -> Result<(Manifest, Sha256)> {
    if let Some(tx) = store.find_head_tx(None).await? {
        return Err(NormaError::new(
            ErrorCode::Conflict,
            format!("the location already holds a manifest log up to tx {tx}"),
        ));
    }
    let db_id = DbId::generate();
    let now = TimestampUs::now();
    store.init_marker(db_id, now).await?;
    let path = store.write_pack_if_absent(pack).await?;
    let m = Manifest {
        format: MANIFEST_FORMAT,
        db_id,
        tx: Tx::MIN,
        prev_sha256: None,
        committed_at: now,
        writer: WriterInfo {
            epoch: 1,
            id: writer_id.to_owned(),
        },
        kind: CommitKind::Create,
        batches: Vec::new(),
        pack: PackRef {
            id: pack.id().to_owned(),
            version: pack.version().to_owned(),
            sha256: pack.hash(),
            path,
        },
        layout_epoch: LayoutEpoch::MIN,
        next: NextIds::default(),
        settings: settings.unwrap_or_default(),
        lexical_stats: BTreeMap::new(),
        segments: Vec::new(),
        summary: CommitSummary::default(),
        wal: Vec::new(),
        prev_drop_tx: None,
    };
    let Some(sha) = store.commit_manifest(&m).await? else {
        return Err(NormaError::new(
            ErrorCode::Conflict,
            "a database already exists at this location",
        ));
    };
    write_view(store, &m, sha).await?;
    tracing::info!(db_id = %db_id, "database created");
    Ok((m, sha))
}
