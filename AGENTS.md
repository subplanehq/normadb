# AGENTS.md — NormaDB contributor & agent rules

Binding rules for humans and AI agents changing this repository. Specs live in
`spec/`; this file covers *how* to change code.

## 1. Mandatory check gate

A change is not done until this passes locally. It mirrors the CI `rust` and
`lint` jobs, which the required `CI Gate` check aggregates:

```sh
just check
```

Equivalent without `just`:

```sh
cargo fmt --all -- --check
cargo dev-clippy
cargo dev-clippy-store
RUSTDOCFLAGS="-D warnings" cargo dev-doc
cargo build -p normad --locked
NORMAD_BIN=$PWD/target/debug/normad cargo nextest run --workspace --profile ci --locked
cargo test --workspace --doc --locked
scripts/check-workflow-action-pins.sh
scripts/check-no-comments.sh
python3 scripts/check-ignored-tests.py
python3 scripts/check-pr-title.py --self-test
scripts/check-docs.sh
typos
```

Run `just deny` (`cargo deny --locked check`) when `Cargo.toml`, `Cargo.lock`
or `deny.toml` changes. Run **`just g3`** (Gate G3, portable x86-64 vs
`-C target-cpu=native`) whenever you touch arithmetic, analyzers, canonical
encoding, sidecars, builder, committer, or query. Run `just miri` when touching
`normadb-arith`, and `just sdk-python` / `just sdk-ts` when changing the HTTP
API or SDKs. `just ci-local` runs all of it. Install commands are in
`CONTRIBUTING.md`.

Never weaken a gate to get green: no `-A` flags, no lint downgrades in
`Cargo.toml`/`clippy.toml`, no new `deny.toml` exemption without a `reason`,
no unpinned actions or images, no `#[ignore]` on failing tests, no skipped steps.

## 2. Toolchain & MSRV

- Toolchain pinned in `rust-toolchain.toml` (`1.95.0`, rustfmt + clippy); CI uses the same.
- Workspace `edition = "2021"`, `rust-version = "1.88"` (CI `msrv` job runs
  `cargo +1.88.0 check`). Never use stdlib APIs stabilized after 1.88 or
  2024-edition syntax (e.g. let-chains in `if`).
- Adding a dependency: verify its MSRV is ≤ 1.88, check the `Cargo.lock` diff,
  prefer workspace-declared versions, and pass `just deny`. Several deps are
  pinned deliberately for MSRV; bump them together, never singly.
- Workflow actions are pinned to commit SHAs and images to `@sha256:` digests.

## 3. Non-lintable `rust-skills` invariants

**No comments** (enforced by `scripts/check-no-comments.sh`)
- Never write comments. No `//`, `/* */`, `#`, or explanatory prose in code,
  config, scripts, tests or workflows. Express intent through names, types,
  tests and constants instead. Never add spec, doc or plan references to code.
- The only allowed forms: Rust `///`/`//!` docs required by `missing_docs`
  (with `# Errors` / `# Panics`), `// SAFETY:` directly above an `unsafe`
  block, TypeScript `/** ... */` JSDoc on exported API, and a `#!` shebang on
  line 1 of a script. Keep docs to the minimum the lint demands. Markdown is
  prose and is exempt.

**Ignored tests** (enforced by `scripts/check-ignored-tests.py`)
- Never `#[ignore]` a failing test. Every `#[ignore = "..."]` reason starts with
  a kind: `nightly:` (runs in the nightly workflow), `manual:`, or
  `needs-env: VAR` naming the environment variable it needs.

**Unsafe**
- `unsafe_code = "deny"` workspace-wide. The only permitted `unsafe` is in
  `normadb-arith` (AVX2 dot kernel, `bytes_as_i8`), each site marked
  `#[expect(unsafe_code, reason = "...")]` with a `// SAFETY:` comment, and run
  under Miri in CI. New `unsafe` anywhere else requires an explicit design decision.

**Panics & lint overrides**
- Zero `.unwrap()` / `.expect()` / `panic!()` / `unreachable!()` in non-test
  production code: return typed errors (`thiserror`) and propagate with `?`.
- When a lint override is genuinely unavoidable use
  `#[expect(lint, reason = "...")]`, never `#[allow]`.

**Async & locking**
- Never hold a `Mutex`/`RwLock` guard across `.await`; scope guards in a block or drop them first.
- Keep blocking disk I/O and CPU-heavy work off Tokio workers (`spawn_blocking` / rayon).
- Public types stay `Send + Sync` and public async futures stay `Send`; the
  compile-time assertions enforcing this must not be removed.
- `Box::pin` large futures (> 16 KiB) instead of nesting them by value.

**Secrets & observability** (`obs-no-sensitive-data`)
- Redact tokens, secrets, passwords and URL credentials in every `Debug` impl
  and `tracing` event/span field. Never derive `Debug` on types holding secrets.

**Allocations & hot paths**
- Borrow (`&str`, `&[T]`, `Cow`) rather than clone; `with_capacity` when the size is known.
- Reuse buffers; prefer `write!` into an existing `String` over `format!` in loops.
- `#[cold] #[inline(never)]` on error constructors; `#[inline]` on tiny hot helpers.

**API hygiene**
- `#[must_use]` on pure constructors, getters and builders.
- Explicit re-exports only (no `pub use foo::*`).
- Public fallible/panicking functions document `# Errors` / `# Panics`.

## 4. NormaDB determinism & Gate G3 invariants

- Never replace `BTreeMap`/`BTreeSet` with `HashMap`/`HashSet` where iteration
  order affects serialized output, hashing, tie-breaking, sidecar layout, or Parquet rows.
- Canonical Parquet bytes, NRMX sidecar bytes, JCS JSON, and fixed-point
  arithmetic (`normadb-arith`) MUST be bit-for-bit identical across portable
  x86-64 and `-C target-cpu=native`. SIMD paths must produce exactly the scalar result.
- Never re-bless `conformance/vectors/golden_*.json` (`NORMADB_BLESS=1`) unless
  the change intentionally bumps a spec/format version — say so in the commit message.
- Keep `VersionRow::check_void_shape()` out of Parquet `to_columns`/`from_batch`,
  so K15 validation can still inspect untrusted staged void rows.
- The `conformance` oracle stays independent of `normadb-query` sidecar/index
  paths (spec 09 §3.1); it must not import them.
- No wall-clock, randomness, thread-count or locale dependence in anything that
  feeds canonical bytes or hashes.

## 5. Working conventions

- Commits and PR titles: `type(scope)!: description`, checked by the `PR Title`
  workflow (`scripts/check-pr-title.py`). Types: `feat`, `fix`, `perf`,
  `refactor`, `docs`, `test`, `build`, `ci`, `chore`, `revert`, `style`. Scopes
  are crate short names (`query`, `store`, …), `normad`, `conformance`, `sdk`,
  or a listed extra (`--list-scopes`). The description starts lowercase, has
  no trailing period, and the title is at most 100 characters.
- There is no changelog requirement; release notes are written by hand.
- Keep diffs scoped; update the relevant `spec/` section or crate README in
  the same change when behavior or format changes.
- Tests that need a server use `NORMAD_BIN`; build `normad` first rather than
  letting live E2E tests skip.

## 6. Documentation map

- [spec/](spec/00-overview.md): the normative specification, `00` to `10`.
- [CONTRIBUTING.md](CONTRIBUTING.md), [GOVERNANCE.md](GOVERNANCE.md),
  [SECURITY.md](SECURITY.md): process, decision rules, private reporting.
- Each crate directory has a `README.md` with its entry points, tests and gates.

Every Markdown file under `spec/` must stay reachable by links
from `README.md` or `AGENTS.md`, and every relative link and `#anchor` must
resolve. `scripts/check-docs.sh` enforces this; run it after adding, moving or
renaming a doc or a heading.
