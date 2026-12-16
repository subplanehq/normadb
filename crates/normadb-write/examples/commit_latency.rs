//! Commit latency at a fixed batch size over a growing database (plan
//! step 2, "commit latency is flat as the database grows").
//!
//! Grows an in-memory database to 1×, 4× and 16× a base size in large
//! batches, then times commits of one fixed small batch at each size: new
//! sections with versions and `refines` edges, one edge into the oldest
//! segment and a later version of an old key (a supersession, so a state
//! patch of an older segment is written too).
//!
//! ```sh
//! cargo run -p normadb-write --release --example commit_latency -- [base] [samples] [growth]
//! ```
//!
//! `base` is the number of sections at 1× (default 2000), `samples` the
//! timed commits per size (default 9; the median is reported), `growth`
//! the sections per growth batch (default 1000; larger means fewer
//! segments for the same database size).

use std::sync::Arc;
use std::time::{Duration, Instant};

use normadb_pack::DomainPack;
use normadb_store::{DatabaseStore, ObjectStoreClient};
use normadb_types::{BatchId, Identity, Permission};
use normadb_write::build::{BatchMetadata, StagedBatch};
use normadb_write::commit::{create_database, Committer};
use serde_json::{json, Value};

type Error = Box<dyn std::error::Error + Send + Sync>;

const PACK: &str = include_str!("../tests/common/kt.pack.toml");
/// New sections per timed batch (each with a version; one `refines` edge
/// between consecutive ones).
const TIMED_SECTIONS: usize = 8;

fn source() -> Value {
    json!({"uri": "https://example.org", "producer": "bench"})
}

fn row<T: serde::de::DeserializeOwned>(v: Value) -> Result<T, Error> {
    Ok(serde_json::from_value(v)?)
}

/// `count` new sections `/{prefix}/{first..}`, each with one version.
fn sections(b: &mut StagedBatch, prefix: &str, first: usize, count: usize) -> Result<(), Error> {
    for n in first..first + count {
        let uri = format!("/{prefix}/{n}");
        b.nodes
            .push(row(json!({"uri": uri, "kind": "section", "scope": "x"}))?);
        b.versions.push(row(json!({
            "node": uri, "variant": "en",
            "text": format!("Section {n} of the {prefix} corpus, on rule {}.", n % 97),
            "source": source(),
            "state": {"valid_from": "2000-01-01", "tier": "machine"}
        }))?);
    }
    Ok(())
}

fn growth_batch(first: usize, count: usize) -> Result<StagedBatch, Error> {
    let mut b = StagedBatch::new(BatchMetadata::new(BatchId::generate(), "bench"));
    sections(&mut b, "base", first, count)?;
    Ok(b)
}

/// The fixed timed batch number `k`: 8 sections and versions, 7 edges
/// among them, one edge into `/base/0` and a later version of `/base/1`.
fn timed_batch(k: usize) -> Result<StagedBatch, Error> {
    let mut b = StagedBatch::new(BatchMetadata::new(BatchId::generate(), "bench"));
    let prefix = format!("t{k}");
    sections(&mut b, &prefix, 0, TIMED_SECTIONS)?;
    let state = json!({"valid_from": "2000-01-01", "tier": "machine"});
    for n in 1..TIMED_SECTIONS {
        b.edges.push(row(json!({
            "kind": "refines", "src": format!("/{prefix}/{n}"), "dst": format!("/{prefix}/0"),
            "source": source(), "state": state
        }))?);
    }
    b.edges.push(row(json!({
        "kind": "refines", "src": format!("/{prefix}/0"), "dst": "/base/0",
        "source": source(), "state": state
    }))?);
    b.versions.push(row(json!({
        "node": "/base/1", "variant": "en",
        "text": format!("Section 1, revision {k}."),
        "source": source(),
        "state": {"valid_from": format!("{}-01-01", 2001 + k), "tier": "machine"}
    }))?);
    Ok(b)
}

fn median(mut v: Vec<Duration>) -> Duration {
    v.sort();
    v.get(v.len() / 2).copied().unwrap_or_default()
}

#[tokio::main]
#[expect(clippy::print_stdout, reason = "a measurement tool reports on stdout")]
async fn main() -> Result<(), Error> {
    let mut args = std::env::args().skip(1);
    let base: usize = args.next().map_or(Ok(2000), |a| a.parse())?;
    let samples: usize = args.next().map_or(Ok(9), |a| a.parse())?;
    let growth: usize = args.next().map_or(Ok(1000), |a| a.parse())?;

    let store = Arc::new(DatabaseStore::new(ObjectStoreClient::in_memory("bench")?));
    let pack = DomainPack::parse(PACK)?;
    create_database(&store, &pack, None, "bench").await?;
    let c = Committer::start(Arc::clone(&store), "bench").await?;
    let who = Identity::new(
        "bench",
        "human",
        Vec::<String>::new(),
        ["db"],
        [Permission::Read, Permission::Write],
    )?;

    println!("sections  segments  scale  median_ms  min_ms  max_ms  (batch: 9 versions, 8 edges)");
    let mut size = 0usize;
    let mut k = 0usize;
    for scale in [1usize, 4, 16] {
        while size < base * scale {
            let count = growth.min(base * scale - size);
            c.stage_build_and_commit(&growth_batch(size, count)?, &who)
                .await?;
            size += count;
        }
        c.stage_build_and_commit(&timed_batch(k)?, &who).await?;
        k += 1;
        let mut times = Vec::with_capacity(samples);
        for _ in 0..samples {
            let b = timed_batch(k)?;
            k += 1;
            let t = Instant::now();
            c.stage_build_and_commit(&b, &who).await?;
            times.push(t.elapsed());
        }
        let (min, max) = (
            times.iter().min().copied().unwrap_or_default(),
            times.iter().max().copied().unwrap_or_default(),
        );
        let segments = store.read_head(None).await?.0.segments.len();
        println!(
            "{size:>8}  {segments:>8}  {scale:>4}x  {:>9.2}  {:>6.2}  {:>6.2}",
            median(times).as_secs_f64() * 1e3,
            min.as_secs_f64() * 1e3,
            max.as_secs_f64() * 1e3,
        );
    }
    Ok(())
}
