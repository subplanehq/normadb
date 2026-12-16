# Contributing

Thanks for your interest in NormaDB. This page is the practical how-to. The
rules and decision authority behind it are in [GOVERNANCE.md](GOVERNANCE.md),
and the binding rules for changing code are in [AGENTS.md](AGENTS.md). When
this page and AGENTS.md disagree, AGENTS.md wins.

## Start in the right place

| I want to… | Go to |
|---|---|
| Report broken behaviour, a wrong result or a regression | The **Bug report** issue form |
| Propose a new capability or a change to intended behaviour, a format or the spec | The **Feature or design proposal** issue form |
| Fix something or implement an accepted change | A pull request that links its issue |
| Report a security vulnerability | [SECURITY.md](SECURITY.md). Never a public issue |

Issues are the only inbound channel. A trivial change (typo, wording, doc
fix, dependency bump, one-line CI tweak) can go straight to a pull request.
Anything else needs an accepted issue first, so the *why* is agreed before
the *how* is reviewed. If you cannot tell whether a change is trivial, treat
it as not trivial.

## Prerequisites

| Tool | Why | Install |
|---|---|---|
| Rust 1.95.0 with rustfmt and clippy | Pinned in [`rust-toolchain.toml`](rust-toolchain.toml); rustup picks it up automatically | `curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \| sh` |
| Rust 1.88.0 | MSRV check (`just msrv`) | `rustup toolchain install 1.88.0` |
| A dated nightly with Miri | `just miri` on `normadb-arith`; the exact date is pinned in the CI workflow | `rustup toolchain install nightly-<date> --component miri` |
| `just` | Task runner; every gate is a recipe in the [`justfile`](justfile) | `cargo install just` |
| `cargo-nextest` | Test runner used by `just test` | `cargo install cargo-nextest --locked` |
| `cargo-deny` | Licence, advisory and source policy in `deny.toml` | `cargo install cargo-deny --locked` |
| `typos-cli` | Spell check configured by `.typos.toml` | `cargo install typos-cli --locked` |
| Python 3.12 and `mypy` 2.4.1 | Python SDK tests and `mypy --strict` (CI pins this `mypy` version); also runs `scripts/check-pr-title.py` and `scripts/check-docs.sh` | `pip install mypy==2.4.1` |
| `bun` and Node.js 18+ | TypeScript SDK typecheck and tests | see [bun.sh](https://bun.sh) and [nodejs.org](https://nodejs.org) |
| RustFS 1.0.6 (optional) | A local S3 service for `just s3-live`; the Docker image or the release binary | see [Live S3 suites](#live-s3-suites) |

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

`.cargo/config.toml` also defines the aliases `cargo dev-test`,
`cargo dev-nextest` and `cargo dev-clippy` for the common local loops.
Tests that talk to a live server read `NORMAD_BIN`; build `normad` first
rather than letting them skip.

## Gates

`just check` is the mandatory gate and mirrors CI. Run it before marking a
pull request ready. The other recipes depend on what you touched:

| You changed | Also run |
|---|---|
| Anything | `just check` (fmt, clippy, doc, nextest, doctests), `just typos`, `just lint-comments` |
| Arithmetic, analyzers, canonical encoding, sidecars, builder, committer or query | `just g3` (portable x86-64 against `-C target-cpu=native`) |
| `normadb-arith` | `just miri` |
| The HTTP API or an SDK | `just sdk-python` and `just sdk-ts` |
| Dependencies or `Cargo.lock` | `just deny` and `just msrv` |
| `.github/workflows/**` | `just pins` |
| Markdown | `scripts/check-docs.sh` |

`just ci-local` runs everything CI runs that needs no external service.

### MSRV and `mypy` on their own

`just msrv` runs the CI `msrv` job: `cargo +1.88.0 check` over the
workspace and over `normadb-store` with `s3-mock`. `just sdk-python-mypy`
runs `mypy --strict src` in `sdk/python` without building `normad`.

Without rustup, for example with a distribution Rust, install rustup and
the MSRV toolchain into a private directory and give the check its own
target directory, so neither your shell setup nor `target/` changes:

```sh
export RUSTUP_HOME="$HOME/.cache/normadb/rustup" CARGO_HOME="$HOME/.cache/normadb/cargo"
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
  | sh -s -- -y --no-modify-path --profile minimal --default-toolchain none
"$CARGO_HOME/bin/rustup" toolchain install 1.88.0 --profile minimal
PATH="$CARGO_HOME/bin:$PATH" CARGO_TARGET_DIR=target/msrv just msrv
```

Without a `mypy` install, `uv` runs the pinned version directly:

```sh
cd sdk/python && uvx --python 3.12 mypy==2.4.1 --strict src
```
The nightly workflow covers the slow suites.

Never weaken a gate to get green: no `-A` flags, no lint downgrades, no
`#[ignore]` on a failing test (`scripts/check-ignored-tests` enforces this),
no skipped steps. AGENTS.md §3 forbids code comments beyond the rustdoc the
lints require and `// SAFETY:` on `unsafe`; `scripts/check-no-comments.sh`
enforces it.

### Live S3 suites

`just s3-live` runs the suites of the CI `s3-live` job (`s3_compat` and
`chaos`) against the S3 service named by `NORMADB_S3_ENDPOINT`; without it
they run against an in-process mock. CI uses RustFS 1.0.6 with the
credentials below. Start it with the image CI pins, or without Docker with
the `rustfs-linux-x86_64-musl-v1.0.6.zip` binary from the RustFS GitHub
release (checked against its `SHA256SUMS`), then create the bucket:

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

Use the first command or the second, then run the suites:

```sh
export NORMADB_S3_ENDPOINT=http://127.0.0.1:9000 NORMADB_S3_BUCKET=normadb-test \
  AWS_ACCESS_KEY_ID=normadbrustfs AWS_SECRET_ACCESS_KEY=normadbrustfs-secret \
  AWS_REGION=us-east-1 AWS_ALLOW_HTTP=true
just s3-live
```

Each test writes under its own random prefix, so the bucket can be reused.
`NORMADB_FENCING_ROUNDS` (default 12 in `chaos`, 40 in the store `log`
tests) sets how many groups the dual-committer WAL group-commit race
commits while the two committers keep fencing each other.

## Pull requests

**Title.** `type(scope)!: description`, checked by the `PR Title` job
(`scripts/check-pr-title.py`). Merges are squash-only and the squash subject
is the title, so the title is the line `git log` keeps.

- `type` is one of `feat`, `fix`, `perf`, `refactor`, `docs`, `test`,
  `build`, `ci`, `chore`, `revert`, `style`.
- `scope` is optional: a crate short name with `normadb-` dropped (`types`,
  `arith`, `pack`, `analyzers`, `canonical`, `sidecar`, `store`, `build`,
  `commit`, `query`, `maint`, `bench`), or one of `normad`, `conformance`,
  `sdk`, `spec`, `format`, `agents`, `decisions`, `plans`, `deps`, `ci`,
  `docs`. Separate several with commas.
- `!` marks a breaking change to a format, the HTTP API or an SDK.
- Examples: `fix(query): keep undated versions out of bounded cutoffs`,
  `feat(normad)!: rename the db_root flag`, `docs: fix a broken spec link`.

**Description.** Fill in the template: what was wrong or missing (open with
`Closes #N`), what changes and the one guard that keeps it correct, how you
know, and a "For review:" paragraph naming format, spec or golden-vector
impact, G3 relevance, and gates CI does not run with their results. Write
prose for the reviewer now and for whoever follows the commit back in a year.

**Scope.** One logical change per pull request. Add tests for behaviour
changes. Keep docs reachable (see [AGENTS.md](AGENTS.md#6-documentation-map)).
There is no changelog file; release notes are written by hand at release
time.

## Spec updates

`spec/` is normative. Update it in the same pull request when a change:

- alters an on-disk format, a canonical schema, a sidecar layout or a
  version field ([spec/10 §8](spec/10-roadmap.md#8-format-versions));
- changes what a query returns, how a result is hashed, or an HTTP endpoint;
- adds or changes a Domain Pack field or a kernel invariant;

Behaviour that is only an implementation choice (caching, parallelism, I/O
strategy) needs neither. When unsure, ask in the issue.

## Golden vectors

`conformance/vectors/golden_*.json` pin the bytes of sidecars, manifests and
query results. Rewriting them with `NORMADB_BLESS=1` is allowed only when a
change intentionally bumps a spec or format version, and the commit message
must say so and name the version. A golden hash that changes for any other
reason is a determinism bug.

## Reporting bugs and security issues

Use the bug form with a version or commit, the storage backend, the pack, a
minimal reproduction (request JSON or SDK snippet), and the actual and
expected results. Say whether determinism or golden hashes are involved.

Report vulnerabilities privately as described in [SECURITY.md](SECURITY.md).

New to the code? Start with [AGENTS.md](AGENTS.md) and
[spec/00](spec/00-overview.md).
