//! The `chain` check: the manifest hash chain, and the `prev_drop_tx`
//! drop history of format 2 manifests that garbage collection relies on.
//!
//! Manifests are read a bounded window at a time, concurrently, and checked
//! strictly in `tx` order, so findings are those of a sequential walk while
//! at most one window of manifests is held in memory.

use normadb_store::{layout, DatabaseStore, Manifest};
use normadb_types::{ErrorCode, Sha256, Tx};

use super::{read_raw_manifest, CheckResult, Issues, VerifyCheck};
use crate::fanout::{join_ordered, IO_CONCURRENCY};

pub(super) async fn check_chain(store: &DatabaseStore, head_tx: Tx) -> CheckResult {
    let mut is = Issues::default();
    let mut prev: Option<Prev> = None;
    let txs: Vec<Tx> = (1..=head_tx.get()).filter_map(Tx::new).collect();
    for window in txs.chunks(IO_CONCURRENCY) {
        let reads: Vec<_> = window
            .iter()
            .map(|&tx| async move { (tx, read_raw_manifest(store, tx).await) })
            .collect();
        for (tx, read) in join_ordered(reads, IO_CONCURRENCY).await {
            check_one(&mut is, &mut prev, tx, read);
        }
    }
    is.finish(VerifyCheck::Chain)
}

/// The predecessor of the manifest being checked: the manifest, its hash,
/// and whether it dropped a file its own predecessor named (`None` when
/// that predecessor could not be read).
struct Prev {
    m: Manifest,
    sha: Sha256,
    dropped: Option<bool>,
}

/// Checks manifest `tx` (as read) against its predecessor `prev`, then makes
/// it the predecessor of the next one.
fn check_one(
    is: &mut Issues,
    prev: &mut Option<Prev>,
    tx: Tx,
    read: normadb_types::Result<(Manifest, Sha256)>,
) {
    is.checked += 1;
    let target = || format!("manifest {tx}");
    let (m, sha) = match read {
        Ok(x) => x,
        Err(e) if e.code() == ErrorCode::NotFound => {
            is.add(
                "gap",
                target(),
                format!("manifest {tx} is missing: the log has a gap"),
            );
            *prev = None;
            return;
        }
        Err(e) => {
            is.add("parse", target(), e.message().to_owned());
            *prev = None;
            return;
        }
    };
    if m.tx != tx {
        is.add(
            "tx",
            target(),
            format!(
                "{} holds the manifest of tx {}",
                layout::manifest_path(tx),
                m.tx
            ),
        );
    }
    if let Err(e) = m.validate_self() {
        is.add("manifest", target(), e.message().to_owned());
    }
    if tx == Tx::MIN && m.prev_sha256.is_some() {
        is.add("prev_sha256", target(), "prev_sha256 must be null at tx 1");
    }
    if tx == Tx::MIN && m.prev_drop_tx.is_some() {
        is.add(
            "prev_drop_tx",
            target(),
            "prev_drop_tx must be null at tx 1",
        );
    }
    let mut dropped = None;
    if let Some(Prev {
        m: p,
        sha: ph,
        dropped: p_dropped,
    }) = prev.as_ref()
    {
        dropped = Some(m.drops_files_from(p));
        if let Some(pd) = p_dropped.filter(|_| m.format != normadb_store::MANIFEST_FORMAT_V1) {
            let want = Manifest::successor_prev_drop_tx(p, pd);
            if m.prev_drop_tx != want {
                is.add(
                    "prev_drop_tx",
                    target(),
                    format!(
                        "prev_drop_tx {} is not the last commit before it that dropped a file ({})",
                        m.prev_drop_tx
                            .map_or_else(|| "null".to_owned(), |t| t.to_string()),
                        want.map_or_else(|| "null".to_owned(), |t| t.to_string())
                    ),
                );
            }
        }
        if m.prev_sha256 != Some(*ph) {
            is.add(
                "prev_sha256",
                target(),
                format!(
                    "prev_sha256 {} does not match the hash {ph} of manifest {}",
                    m.prev_sha256
                        .map_or_else(|| "null".to_owned(), |h| h.to_hex()),
                    p.tx
                ),
            );
        }
        if m.db_id != p.db_id {
            is.add("db_id", target(), "db_id differs from the predecessor's");
        }
        if m.committed_at < p.committed_at {
            is.add(
                "committed_at",
                target(),
                format!(
                    "committed_at {} is before the predecessor's {}",
                    m.committed_at.0, p.committed_at.0
                ),
            );
        }
        if m.writer.epoch < p.writer.epoch {
            is.add(
                "writer_epoch",
                target(),
                format!(
                    "writer.epoch {} is below the predecessor's {} (fenced writer)",
                    m.writer.epoch, p.writer.epoch
                ),
            );
        }
        if m.layout_epoch < p.layout_epoch {
            is.add("layout_epoch", target(), "layout_epoch decreased");
        }
        for mark in m.next.regressions(&p.next) {
            is.add("next", target(), format!("next.{mark} decreased"));
        }
    }
    if tx == Tx::MIN {
        dropped = Some(false);
    }
    *prev = Some(Prev { m, sha, dropped });
}
