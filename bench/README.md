# normadb-bench

The local benchmark suite: deterministic, seeded workloads tracking NormaDB's
performance targets and bounded-read goals. Every input comes from a fixed
`SplitMix64` generator seeded by `--seed`.

## Usage

```sh
cargo run --release -p normadb-bench -- --list
cargo run --release -p normadb-bench -- --quick
cargo run --release -p normadb-bench -- --only <workload,...> --json-out results.json
cargo run --release -p normadb-bench -- gates --help
```

`--quick` runs fewer iterations for smoke runs; its numbers are not
comparable to a full run. The `gates` subcommand generates a seeded scale
profile into an object store and runs the gate checks.

For `file://` latency measurements, put `--store-url` and `--g12-doc-root`
on the disk being measured: the default temporary directory is often a
`tmpfs`, where `fsync` costs nothing. For example, the large bulk-sync
variant on local disk:

```sh
cargo run --release -p normadb-bench -- gates --profile l1 --metadata-only \
  --max-batches 1 --gates g12-doc --g12-doc-root file:///var/tmp/g12doc
```

On glibc the suite runs under the same allocator settings as the server
(`normad::malloc::reexec_with_tunables`), so freed memory goes back to
the kernel and the peak RSS it prints compares with a running `normad`.

Every workload database gets the default read cache, whose block ring is
in RAM. `--ring-dir [DIR]` gives each database a disk-backed ring in a
fresh directory under `DIR` (default `/var/tmp`), removed when the
workload ends, with the RAM tier above it (`--cache-ram-blocks`, default
512, 0 turns it off) and the default resident tier, as `normad` runs with
`ring_dir` set. The query workloads note the cache counters of their
measured iterations (`cache_hits`, `cache_misses`, `cache_disk_reads`) and
where blocks sat at the end (`cache_ring_blocks`, `cache_ram_blocks`,
`cache_resident_files`, `cache_pinned_files`).

The G1 gate's cold reads count store requests and downloaded bytes through
`ObjectStoreClient::counted` (`cold_requests_mean`,
`cold_downloaded_bytes_mean`, `cold_downloaded_bytes_max`). For fixed
per-read request ceilings see the conformance
[request-count gate](../conformance/README.md#request-count-gate).

## Results

### Read cache tiers: warm query latency

Release build, seed 42, 12 logical CPUs, Linux 7.0 x86_64, ring on ext4,
2026-12-21. The machine was shared with other jobs. Five runs of each setup,
interleaved; the table gives the median of the five per-run percentiles
and, in brackets, their range. `p99` is nearest-rank over 50 samples
(lexical, supernode) or 30 (hybrid), so it is the slowest sample of a run.

```sh
B=target/release/normadb-bench
W=lexical_selective,hybrid_closure,supernode_treatment
$B --only $W                                                  # (a) RAM ring
$B --only $W --ring-dir "$RING"                               # (b) disk ring + RAM tier
$B --only $W --ring-dir "$RING" --cache-ram-blocks 0          # (c) disk ring, no RAM tier
```

| workload | setup | p50 ms | p99 ms | disk reads / run |
|---|---|---|---|---|
| lexical_selective | (a) RAM ring | 4.56 (1.02–4.64) | 7.99 (4.82–8.26) | 0 |
| lexical_selective | (b) disk + RAM tier | 4.60 (4.56–4.62) | 7.73 (7.48–7.96) | 0 |
| lexical_selective | (c) disk, no RAM tier | 4.60 (1.17–4.61) | 10.18 (3.17–11.93) | 48 |
| hybrid_closure | (a) RAM ring | 20.71 (20.44–20.85) | 30.65 (30.10–30.97) | 0 |
| hybrid_closure | (b) disk + RAM tier | 20.63 (20.41–20.71) | 30.44 (29.95–30.61) | 0 |
| hybrid_closure | (c) disk, no RAM tier | 22.89 (22.14–23.14) | 37.93 (37.25–38.80) | 529 |
| supernode_treatment | (a) RAM ring | 2.62 (2.61–2.65) | 2.80 (2.77–3.28) | 0 |
| supernode_treatment | (b) disk + RAM tier | 2.64 (2.63–2.71) | 2.85 (2.83–2.95) | 0 |
| supernode_treatment | (c) disk, no RAM tier | 2.66 (2.60–2.69) | 2.86 (2.77–3.01) | 0 |

Every warm read was a cache hit. The working sets (65, 153 and 100 ring
blocks) fit the 512-block RAM tier, so (b) matches the RAM ring. Without the
RAM tier, every hit on a block outside the resident tier reads and hashes
its block file again: hybrid p50 rises about 11% and p99 about 25%, and
lexical p99 about 30%. The supernode reads are served by the pinned and
resident tiers, which touch no block file. One run each of (a) and (c)
had a lexical p50 near 1 ms; the other runs agree within 2%.

### WAL group commit: G11 throughput and G10 latency

Release build, L1/12 (`--profile l1 --scale-divisor 12 --metadata-only`,
60,957 versions), `file://` store on ext4 over NVMe, Intel i5-10500T
(12 logical CPUs) with `intel_pstate` in `powersave` and EPP `power`,
2026-12-21. No other job ran; the 1-minute load average stayed between
1.3 and 2.2 (the bench's own data generation). Three runs of each binary,
interleaved; median and, in brackets, range.

```sh
B=target/release/normadb-bench
P="gates --profile l1 --scale-divisor 12 --metadata-only"
$B $P --gates g10,g11 --store-url "file://$DIR/a"
$B $P --gates g11 --g11-clients 256 --g11-ops 32 --store-url "file://$DIR/b"
```

Time inside the commit lock per group, before the change (timing spans,
G11 at 32 clients, 278 groups of about 26 writes; G10 commits one write
per group):

| phase | G11 ms/group | G10 ms/write |
|---|---|---|
| lock held, total | 23.9 | 15.4 |
| replay check | 0.26 | 0.02 |
| pack, head snapshot, adjacency | 0.31 | 0.31 |
| validate and build rows (plan, validate, triggers) | 4.41 | 0.26 |
| build WAL entry | 1.11 | 0.21 |
| tables, delta patch, summary | 0.63 | 0.18 |
| change log, WAL Parquet encode wait | 1.45 | 0.97 |
| WAL and patch upload (file fsyncs) | 5.00 | 4.88 |
| manifest prepare and view (beside the upload) | 4.05 | 2.86 |
| manifest publish: file fsync beside the directory syncs | 8.36 | 8.12 |
| settle snapshot, head update, outcomes | 1.96 | 0.17 |
| after the lock: manifest directory sync, head hint | 4.53 | 4.60 |

Each fsync costs about 4 ms on this disk, and two concurrent ones often
take two journal commits (the manifest file fsync beside the directory
syncs took 7.5 ms). The CPU phases run near 800 MHz: the governor does not
raise the clock for these short bursts, so they take 4 to 5 times their
full-clock time (manifest prepare costs 0.6 ms in a tight loop and 3.5 ms
here), and `RAYON_NUM_THREADS=1` changes nothing. About 60% of manifest
prepare is SHA-256 of the 47 to 58 KB root: the CPU lacks SHA-NI.

The manifest is now staged (written and fsynced under a hidden name)
while the WAL files upload, and only the directory sync and the link
follow them. File and directory sync counts per group are unchanged.

| measure | before | after |
|---|---|---|
| G11 32 clients, ops/s | 925 (911–1029) | 997 (970–1001) |
| G11 32 clients, groups / WAL flushes | 279 / 9 | 279 / 9 |
| G11 32 clients, p95 ms | 59.7 (57.8–60.5) | 58.1 (56.4–58.3) |
| G11 256 clients, ops/s | 2270 (2245–2275) | 2446 (2416–2450) |
| G11 256 clients, groups / WAL flushes | 64 / 2 | 64 / 2 |
| G10 p50 ms | 19.9 (17.4–20.3) | 20.2 (20.0–20.3) |

Two earlier interleaved batches agree: base at 32 clients 912 to 947
ops/s, staged manifest 977 to 996. At 256 clients every group holds 128
operations, so full-group pipelining engages; at 32 clients groups hold
about 26 and never pipeline. After the change the prepare (about 3.7 ms
here) plus the manifest fsync is the longer leg beside the 5 ms upload,
which is why G10 p50 does not move. Reusing the encoded text of unchanged
WAL and segment entries halved prepare in isolation but did not improve
G11 or G10 and was dropped, as was starting the post-publish directory
sync before the snapshot settles.

## Tests

Unit tests in `src/` cover argument parsing and the generators, and run
warm queries through a disk ring with and without the RAM tier. Bench
results are measurements, not pass or fail tests, except the `gates` runner.

## Gates

`just check`. Report bench numbers with the command, profile and machine in
the pull request when a change claims a performance effect.

Overview: [ARCHITECTURE.md](../ARCHITECTURE.md#4-module-map--dependency-boundaries).
