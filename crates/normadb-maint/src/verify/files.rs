//! The `files` check: every live file's size and SHA-256.
//!
//! Files are fetched concurrently in a bounded window; each fetch reduces to
//! its finding inside its own future (so at most a window of file bodies is
//! in memory) and findings are reported in manifest order, exactly as a
//! sequential scan reports them.

use normadb_store::{backend::verify_bytes, DatabaseStore, Manifest};

use super::{CheckResult, Issues, VerifyCheck};
use crate::fanout::{join_ordered, IO_CONCURRENCY};

pub(super) async fn check_files(store: &DatabaseStore, head: &Manifest) -> CheckResult {
    let mut is = Issues::default();
    is.checked += 1;
    match store.client().get(&head.pack.path).await {
        Ok(bytes) => match std::str::from_utf8(&bytes)
            .ok()
            .and_then(|t| normadb_pack::hash::pack_hash(t).ok())
        {
            Some(h) if h == head.pack.sha256 => {}
            _ => is.add(
                "pack",
                head.pack.path.clone(),
                "the pack file does not hash to the recorded pack hash",
            ),
        },
        Err(e) => is.add("missing", head.pack.path.clone(), e.message().to_owned()),
    }
    let fetches: Vec<_> = head
        .files()
        .map(|f| async move {
            let finding = match store.client().get(&f.path).await {
                Ok(bytes) => verify_bytes(&f.path, &bytes, f.size, f.sha256)
                    .err()
                    .map(|e| {
                        let rule = if u64::try_from(bytes.len()).ok() == Some(f.size) {
                            "sha256"
                        } else {
                            "size"
                        };
                        (rule, e.message().to_owned())
                    }),
                Err(e) => Some(("missing", e.message().to_owned())),
            };
            finding.map(|(rule, msg)| (rule, f.path, msg))
        })
        .collect();
    is.checked += u64::try_from(fetches.len()).unwrap_or(u64::MAX);
    for (rule, path, msg) in join_ordered(fetches, IO_CONCURRENCY)
        .await
        .into_iter()
        .flatten()
    {
        is.add(rule, path, msg);
    }
    is.finish(VerifyCheck::Files)
}
