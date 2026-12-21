# Contributing

Practical setup and local workflows for NormaDB. Process and change policy live
in [.github/GOVERNANCE.md](.github/GOVERNANCE.md), implementation design laws
in [CODE_RULES.md](CODE_RULES.md), and binding technical rules in
[AGENTS.md](AGENTS.md). When this page disagrees with `AGENTS.md`, `AGENTS.md`
wins.

## Start in the right place

| I want to… | Go to |
|---|---|
| Report broken behaviour, a wrong result or a regression | The **Bug report** issue form |
| Propose a new capability or a change to behaviour, a format or architecture | The **Feature or design proposal** issue form |
| Fix something or implement an accepted change | A pull request linking its issue |
| Report a security vulnerability | [.github/SECURITY.md](.github/SECURITY.md) (never a public issue) |

See [.github/GOVERNANCE.md](.github/GOVERNANCE.md#change-sizes) for which
changes require an accepted issue before opening a pull request.

## Prerequisites

| Tool | Source of truth / why | Install |
|---|---|---|
| Rust + `rustfmt` + `clippy` | Pinned in [`rust-toolchain.toml`](rust-toolchain.toml); rustup picks it up automatically | `curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \| sh` |
| Rust MSRV toolchain | Pinned as `msrv_toolchain` in [`justfile`](justfile) (`just msrv`) | `rustup toolchain install <msrv_toolchain>` |
| Nightly with Miri | Pinned as `miri_toolchain` in [`justfile`](justfile) (`just miri`) | `rustup toolchain install <miri_toolchain> --component miri` |
| `just` | Task runner; all gate recipes live in [`justfile`](justfile) | `cargo install just` |
| `cargo-nextest` | Test runner used by `just test` | `cargo install cargo-nextest --locked` |
| `cargo-deny` | Supply-chain policy in [`deny.toml`](deny.toml) | `cargo install cargo-deny --locked` |
| `typos-cli` | Spell check configured by `.typos.toml` | `cargo install typos-cli --locked` |
| Python + `mypy` | Version pinned in [`.github/workflows/ci.yml`](.github/workflows/ci.yml); runs Python SDK checks and helper scripts | `pip install mypy==<version>` |
| `bun` and Node.js | Versions pinned in [`.github/workflows/ci.yml`](.github/workflows/ci.yml); runs TypeScript SDK checks | [bun.sh](https://bun.sh) and [nodejs.org](https://nodejs.org) |
| RustFS (optional) | Local S3 for `just s3-live`; digest pinned in [`.github/workflows/slow-checks.yml`](.github/workflows/slow-checks.yml) | see [Live S3 suites](#live-s3-suites) |

## First build

```sh
cargo build --workspace
cargo build -p normad
just test
```

The first build compiles Arrow, Parquet and `object_store` and takes a few
minutes. For a short edit loop, check or test only the crate you changed:

```sh
cargo check -p normadb-query
cargo nextest run -p normadb-query
cargo test -p normadb-query --doc
```

`.cargo/config.toml` defines `cargo dev-test`, `cargo dev-nextest` and
`cargo dev-clippy`. Build `normad` first so `NORMAD_BIN` live E2E tests run
instead of skipping.

## Gates

Run `just check` before marking a pull request ready (runs `fmt`, `clippy`,
`doc`, `test`, `doctest`, `schemas-check`, and `lint`, including comments,
ignored tests, pins, docs, and typos). Run additional recipes from [`justfile`](justfile) based on
what changed:

| You changed | Also run |
|---|---|
| Arithmetic, analyzers, canonical encoding, sidecars, builder, committer or query | `just g3` (portable `x86-64` vs `-C target-cpu=native`) |
| `normadb-arith` | `just miri` |
| HTTP API or an SDK | `just sdk-python` and `just sdk-ts` |
| `schemas/` or a `normadb-protocol` type | `just schemas-check` (part of `just check`) |
| Dependencies, `Cargo.toml` or `Cargo.lock` | `just deny` and `just msrv` |

`just ci-local` runs every CI gate that needs no external service. Gate
integrity, code-comment, and ignored-test rules live in
[AGENTS.md](AGENTS.md#1-mandatory-check-gate) and
[AGENTS.md §3](AGENTS.md#3-code-invariants).

### Published schemas

`schemas/*.schema.json` are the wire contract and stay hand-written: they carry
the patterns, bounds, descriptions, examples and `additionalProperties: false`
the server enforces. `just schemas-check` generates a JSON Schema for every
`normadb-protocol` wire type (the optional `schemars` feature) and compares
each published definition with it structurally: the same property names, the
required fields each side relies on, and types and enum values compatible in
the direction the type travels (what the SDK sends must be accepted, what the
server sends must parse). The contract table and the few reasoned, exact
exceptions (`KNOWN`) live in
[`crates/normadb-protocol/tests/schemas/main.rs`](crates/normadb-protocol/tests/schemas/main.rs);
an exception nothing matches any more fails the check.

### MSRV and `mypy` on their own

`just msrv` checks the workspace, `normadb-store --features s3-mock` and
`normadb-protocol --features schemars` on the MSRV toolchain. `just sdk-python-mypy` runs `mypy --strict src` without
building `normad`.

Without a system `rustup`, install into a private directory so neither your
shell setup nor `target/` changes:

```sh
export RUSTUP_HOME="$HOME/.cache/normadb/rustup" CARGO_HOME="$HOME/.cache/normadb/cargo"
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
  | sh -s -- -y --no-modify-path --profile minimal --default-toolchain none
"$CARGO_HOME/bin/rustup" toolchain install 1.88.0 --profile minimal
PATH="$CARGO_HOME/bin:$PATH" CARGO_TARGET_DIR=target/msrv just msrv
```

Without a local `mypy`, run the CI-pinned version via `uv`:

```sh
cd sdk/python && uvx --python 3.12 mypy==2.4.1 --strict src
```

### Live S3 suites

`just s3-live` runs `s3_compat`, `chaos` and the conformance request-count
gate (`requests`) against `NORMADB_S3_ENDPOINT` (without it they run against
an in-process mock, or a local directory for `requests`). Start RustFS with Docker or
the standalone binary, then create the bucket:

```sh
docker run -d --name rustfs -p 127.0.0.1:9000:9000 \
  -e RUSTFS_ACCESS_KEY=normadbrustfs -e RUSTFS_SECRET_KEY=normadbrustfs-secret \
  rustfs/rustfs:1.0.6@sha256:ee717072290bec9b11abfc0365f8310b00df1cd9b3639943edae47bdef05044a
RUSTFS_ACCESS_KEY=normadbrustfs RUSTFS_SECRET_KEY=normadbrustfs-secret \
  RUSTFS_ADDRESS=127.0.0.1:9000 ./rustfs server /path/to/rustfs-data
curl -fsS http://127.0.0.1:9000/health
curl -fsS --aws-sigv4 aws:amz:us-east-1:s3 \
  --user normadbrustfs:normadbrustfs-secret -X PUT http://127.0.0.1:9000/normadb-test
```

Then run the suites:

```sh
export NORMADB_S3_ENDPOINT=http://127.0.0.1:9000 NORMADB_S3_BUCKET=normadb-test \
  AWS_ACCESS_KEY_ID=normadbrustfs AWS_SECRET_ACCESS_KEY=normadbrustfs-secret \
  AWS_REGION=us-east-1 AWS_ALLOW_HTTP=true
just s3-live
```

Each test writes under its own random prefix, so the bucket can be reused.
`NORMADB_FENCING_ROUNDS` (default 12 in `chaos`, 40 in `normadb-store` `log`
tests) controls dual-committer fencing rounds.

## Pull requests

- **Title:** `type(scope)!: description`, enforced by `scripts/check-pr-title.py`
  (run `python3 scripts/check-pr-title.py --list-scopes` for the current list).
  Examples: `fix(query): keep undated versions out of bounded cutoffs`,
  `feat(normad)!: rename the db_root flag`, `docs: fix a broken spec link`.
- **Description:** Follow [`.github/PULL_REQUEST_TEMPLATE.md`](.github/PULL_REQUEST_TEMPLATE.md).
- **Process, format changes & golden vectors:** See
  [.github/GOVERNANCE.md](.github/GOVERNANCE.md#pull-requests),
  [AGENTS.md §4](AGENTS.md#4-determinism-invariants), and
  [AGENTS.md §6](AGENTS.md#6-documentation-map).

New to the code? Start with [ARCHITECTURE.md](ARCHITECTURE.md),
[CODE_RULES.md](CODE_RULES.md) and [AGENTS.md](AGENTS.md).
