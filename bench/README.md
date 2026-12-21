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

The G1 gate's cold reads count store requests and downloaded bytes through
`ObjectStoreClient::counted` (`cold_requests_mean`,
`cold_downloaded_bytes_mean`, `cold_downloaded_bytes_max`). For fixed
per-read request ceilings see the conformance
[request-count gate](../conformance/README.md#request-count-gate).

## Tests

Unit tests in `src/` cover argument parsing and the generators. Bench
results are measurements, not pass or fail tests, except the `gates` runner.

## Gates

`just check`. Report bench numbers with the command, profile and machine in
the pull request when a change claims a performance effect.

Overview: [ARCHITECTURE.md](../ARCHITECTURE.md#4-module-map--dependency-boundaries).
