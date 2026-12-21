//! Where the bench's databases keep their read cache's block ring.
//!
//! By default every database gets [`TwoTierCache::default`]: the ring is in
//! RAM. With `--ring-dir`, each database gets a disk-backed ring in a fresh
//! directory under the given one (removed when the database is dropped),
//! with the RAM tier above it sized by `--cache-ram-blocks` and the
//! resident tier at its default, the way `normad` runs with `ring_dir` set.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use normadb_store::{CacheConfig, CacheMetrics, TwoTierCache, DEFAULT_RAM_BLOCKS};
use serde_json::{json, Value};
use tempfile::TempDir;

use crate::BenchResult;

/// The ring options of the workload command line.
#[derive(clap::Args, Debug, Clone, Default)]
pub(crate) struct RingArgs {
    /// Keep each database's ring blocks on disk, in a fresh directory under
    /// DIR (default `/var/tmp`; use a real disk, not a `tmpfs`).
    #[arg(
        long,
        value_name = "DIR",
        num_args = 0..=1,
        default_missing_value = "/var/tmp"
    )]
    ring_dir: Option<PathBuf>,
    /// Blocks of the RAM tier above the disk ring; 0 turns the tier off.
    #[arg(long, value_name = "BLOCKS", requires = "ring_dir")]
    cache_ram_blocks: Option<usize>,
}

impl RingArgs {
    /// A fresh cache as configured, and the ring directory it owns (removed
    /// when dropped).
    ///
    /// # Errors
    ///
    /// Fails when the ring directory cannot be created.
    pub(crate) fn cache(&self) -> BenchResult<(Arc<TwoTierCache>, Option<TempDir>)> {
        let Some(parent) = &self.ring_dir else {
            return Ok((Arc::new(TwoTierCache::default()), None));
        };
        std::fs::create_dir_all(parent)?;
        let dir = tempfile::Builder::new()
            .prefix("normadb-bench-ring-")
            .tempdir_in(parent)?;
        let cache = TwoTierCache::try_new(CacheConfig {
            ring_dir: Some(dir.path().to_path_buf()),
            ram_blocks: self.cache_ram_blocks.unwrap_or(DEFAULT_RAM_BLOCKS),
            ..CacheConfig::default()
        })?;
        Ok((Arc::new(cache), Some(dir)))
    }

    /// A one-line label of the setup, for the run header and JSON.
    pub(crate) fn label(&self) -> String {
        match &self.ring_dir {
            None => "ram ring".to_owned(),
            Some(d) => format!(
                "disk ring under {}, {} ram blocks",
                d.display(),
                self.cache_ram_blocks.unwrap_or(DEFAULT_RAM_BLOCKS)
            ),
        }
    }
}

/// Records what the measured iterations did to the cache (`before` to
/// `after`) and where its blocks sat at the end.
pub(crate) fn cache_notes(
    before: CacheMetrics,
    after: CacheMetrics,
    notes: &mut BTreeMap<String, Value>,
) {
    let delta = |a: u64, b: u64| a.saturating_sub(b);
    let entries = [
        ("cache_hits", delta(after.hits, before.hits)),
        ("cache_misses", delta(after.misses, before.misses)),
        (
            "cache_disk_reads",
            delta(after.disk_reads, before.disk_reads),
        ),
        ("cache_ring_blocks", after.ring_blocks),
        ("cache_ram_blocks", after.ram_blocks),
        ("cache_resident_files", after.resident_files),
        ("cache_pinned_files", after.pinned_files),
    ];
    for (k, v) in entries {
        notes.insert(k.into(), json!(v));
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;
    use serde_json::json;

    use crate::{all_lifecycles, request, Batch, BenchResult, Cli, Db, LEGAL_PACK};

    async fn warm_queries(db: &mut Db) -> BenchResult<normadb_store::CacheMetrics> {
        let mut b = Batch::default();
        let text = "The employer is liable for the negligence of its agents.";
        b.node("/doc/0", "guidance", "us", json!({"issuer": "agency"}));
        b.version("v0", "/doc/0", text, Some("Guidance"), "1990-01-01");
        b.passage("v0", 0, (0, text.len()), None);
        db.commit(b).await?;
        let q = request(json!({
            "query": {"text": "employer negligence"},
            "assertion_cutoff": null,
            "lifecycle": all_lifecycles(),
            "closure": null
        }))?;
        for _ in 0..3 {
            assert_eq!(db.query(&q).await?.pack.items.len(), 1);
        }
        Ok(db.store.cache().metrics())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_disk_ring_serves_warm_queries_and_is_removed_after() -> BenchResult<()> {
        let parent = tempfile::tempdir()?;
        let dir = parent.path().to_str().ok_or("utf-8 temp dir")?;
        for ram in ["0", "4"] {
            let cli = Cli::try_parse_from([
                "normadb-bench",
                "--ring-dir",
                dir,
                "--cache-ram-blocks",
                ram,
            ])?;
            let mut db = Db::new(LEGAL_PACK, &cli.ring).await?;
            let ring = db
                .store
                .cache()
                .ring_dir()
                .ok_or("no disk ring")?
                .to_path_buf();
            assert!(ring.starts_with(dir));
            let m = warm_queries(&mut db).await?;
            assert!(m.ring_blocks > 0, "ram {ram}: {m:?}");
            assert!(std::fs::read_dir(&ring)?.count() > 0, "ram {ram}");
            drop(db);
            assert_eq!(std::fs::read_dir(dir)?.count(), 0, "ram {ram}");
        }
        assert!(Cli::try_parse_from(["normadb-bench", "--cache-ram-blocks", "4"]).is_err());
        let bare = Cli::try_parse_from(["normadb-bench", "--ring-dir"])?;
        assert_eq!(
            bare.ring.ring_dir.as_deref(),
            Some(std::path::Path::new("/var/tmp"))
        );
        Ok(())
    }
}
