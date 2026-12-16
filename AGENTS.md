# AGENTS.md — NormaDB contributor & agent rules

Binding rules for humans and AI agents. Read [ARCHITECTURE.md](ARCHITECTURE.md)
for end goals and module boundaries, [CODE_RULES.md](CODE_RULES.md) for
implementation laws, and the Rust crates and tests for exact current details.

## 0. Implementation design (`CODE_RULES.md`)

- **First Law — Fix the model, not the test.** When a change feels awkward,
  stop adding branches; rethink how the entities connect until the simple path
  is obvious.
- Follow all nine laws in [CODE_RULES.md](CODE_RULES.md) and pass its
  [self-check](CODE_RULES.md#mandatory-self-check) before finishing.

## 1. Mandatory check gate

Run before declaring any change done (mirrors CI `rust` + `lint`):

```sh
just check
```

- Also run `just deny` (`Cargo.toml`/`Cargo.lock`/`deny.toml`), `just miri`
  (`normadb-arith`), `just sdk-python` / `just sdk-ts` (HTTP API or SDKs), or
  `just ci-local` for everything. See [justfile](justfile) for recipes and
  [CONTRIBUTING.md](CONTRIBUTING.md) for setup.
- Never weaken a gate: no `-A`, no lint downgrades, no unreasoned `deny.toml`
  exemptions, no unpinned actions/images, no `#[ignore]` on failing tests, no
  skipped steps.

## 2. Toolchain & MSRV

- Toolchain: `1.95.0` (`rust-toolchain.toml`). Workspace: `edition = "2021"`,
  MSRV `1.88` (no post-1.88 stdlib APIs or 2024 syntax like `if let`-chains).
- New deps: MSRV ≤ 1.88, workspace-declared, pass `just deny`; bump
  MSRV-pinned deps together.
- Pin workflow actions to commit SHAs and container images to `@sha256:`.

## 3. Code invariants

- **No comments** (`scripts/check-no-comments.sh`): zero `//`, `/* */`, `#`, or
  spec/plan refs in code, tests, config, scripts, or workflows. Allowed only:
  minimal `///`/`//!` docs required by `missing_docs`, `// SAFETY:` directly
  above `unsafe`, exported TS `/** ... */` JSDoc, line-1 `#!` shebang, Markdown.
- **Ignored tests** (`scripts/check-ignored-tests.py`): never `#[ignore]` a
  failing test; reason must start with `nightly:`, `manual:`, or `needs-env: VAR`.
- **Unsafe**: `unsafe_code = "deny"` workspace-wide; permitted only in
  `normadb-arith` with `#[expect(unsafe_code, reason = "...")]`, `// SAFETY:`,
  and Miri.
- **Panics & lints**: zero `.unwrap()`/`.expect()`/`panic!()`/`unreachable!()` in
  production code (use typed `thiserror` + `?`); use `#[expect(..., reason = "...")]`,
  never `#[allow]`.
- **Async & locking**: never hold locks across `.await`; keep blocking I/O and
  heavy CPU off Tokio (`spawn_blocking`/rayon); keep public types `Send + Sync`
  and futures `Send` (keep compile-time asserts); `Box::pin` futures > 16 KiB.
- **Secrets**: redact tokens/passwords/URL credentials in every `Debug` and
  `tracing` field; never derive `Debug` on secret-holding types.
- **Perf & API**: borrow over clone, `with_capacity`, `write!` over `format!`
  in loops, `#[cold] #[inline(never)]` on error constructors, `#[inline]` on
  tiny hot helpers, `#[must_use]` on pure constructors/getters/builders, no
  `pub use foo::*`, document `# Errors` / `# Panics`.

## 4. Determinism invariants

- Never use `HashMap`/`HashSet` where iteration affects bytes, hashes,
  tie-breaking, sidecars, or Parquet; use `BTreeMap`/`BTreeSet`.
- Canonical Parquet, NRMX sidecars, JCS JSON, and `normadb-arith` MUST be
  bit-identical across portable `x86-64` and `-C target-cpu=native` (SIMD == scalar).
- Never re-bless `conformance/vectors/golden_*.json` (`NORMADB_BLESS=1`)
  without an intentional format version bump noted in the commit.
- Keep `VersionRow::check_void_shape()` out of Parquet `to_columns`/`from_batch`
  so K15 can inspect untrusted void rows.
- `conformance` oracle must never import `normadb-query` sidecar/index paths.
- No wall-clock, randomness, thread-count, or locale in canonical bytes/hashes.

## 5. Working conventions

- Commits/PRs: `type(scope)!: lowercase description` (≤ 100 chars, no trailing
  period), verified by `scripts/check-pr-title.py` (`--list-scopes`).
- Keep diffs scoped; update [ARCHITECTURE.md](ARCHITECTURE.md),
  [docs/semantics.md](docs/semantics.md), or crate `README.md` only when module
  boundaries or guarantees change. No changelog needed.
- Build `normad` first so `NORMAD_BIN` E2E tests run instead of skipping.

## 6. Documentation map

- [ARCHITECTURE.md](ARCHITECTURE.md): end goals, module map and data flows.
- [docs/semantics.md](docs/semantics.md): core concepts, tritemporal model and
  system guarantees.
- [docs/laws.md](docs/laws.md): whole-system engineering laws and gate matrix.
- [CODE_RULES.md](CODE_RULES.md): implementation design laws and self-check.
- [CONTRIBUTING.md](CONTRIBUTING.md),
  [.github/GOVERNANCE.md](.github/GOVERNANCE.md),
  [.github/SECURITY.md](.github/SECURITY.md), and per-crate `README.md` files.

All `docs/` Markdown files must remain reachable from `README.md` or `AGENTS.md`
with valid links and `#anchors` (`scripts/check-docs.sh`).
