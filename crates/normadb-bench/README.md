# normadb-bench

The local benchmark suite: deterministic, seeded workloads that track the
design targets of spec 00 §7 and the validation gates of spec 10 §4. Every
input comes from a fixed `SplitMix64` generator seeded by `--seed`.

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

## Tests

Unit tests in `src/` cover argument parsing and the generators. Bench
results are measurements, not pass or fail tests, except the `gates` runner.

## Gates

`just check`. Report bench numbers with the command, profile and machine in
the pull request when a change claims a performance effect.

Spec: [00 §7](../../spec/00-overview.md#7-design-targets-informative),
[10 §3 and §4](../../spec/10-roadmap.md#3-reference-benchmark).
