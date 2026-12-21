set shell := ["bash", "-euo", "pipefail", "-c"]

normad_bin := justfile_directory() / "target/debug/normad"
miri_toolchain := "nightly-2026-11-28"
msrv_toolchain := "1.88.0"

[doc("List available recipes")]
default:
    @just --list

[doc("Mandatory local gate: mirrors the CI rust and lint jobs")]
check: fmt clippy doc test doctest schemas-check lint

[doc("Everything CI runs that works locally: check, deny, msrv, g3, miri and both SDKs")]
ci-local: check deny msrv g3 miri sdk-python sdk-ts

[doc("Formatting check")]
fmt:
    cargo fmt --all -- --check

[doc("Clippy with warnings denied (workspace, the normadb-store s3-mock and normadb-protocol schemars features)")]
clippy:
    cargo dev-clippy
    cargo dev-clippy-store
    cargo dev-clippy-protocol

[doc("Rustdoc with warnings denied")]
doc:
    RUSTDOCFLAGS="-D warnings" cargo dev-doc

[doc("Doctests only (nextest does not run them)")]
doctest:
    cargo dev-doctest

[doc("Build normad, needed by the live E2E tests")]
build-normad:
    cargo build -p normad --locked

[doc("Workspace tests with nextest (ci profile), including the Rust SDK live E2E against target/debug/normad")]
test: build-normad
    NORMAD_BIN="{{normad_bin}}" cargo dev-nextest-ci

[doc("Live S3 suites of the CI s3-live job against NORMADB_S3_ENDPOINT, e.g. a local RustFS")]
s3-live:
    : "${NORMADB_S3_ENDPOINT:?set NORMADB_S3_ENDPOINT, NORMADB_S3_BUCKET and AWS_* as in CONTRIBUTING.md}"
    : "${NORMADB_S3_BUCKET:?set NORMADB_S3_BUCKET to an existing bucket}"
    cargo test --locked -p normadb-store --test s3_compat
    cargo test --locked -p normadb-maint --test chaos
    cargo test --locked -p normadb-conformance --test requests -- --nocapture

[doc("Regenerate JSON Schemas from the normadb-protocol types and diff them against schemas/")]
schemas-check:
    cargo dev-schemas-check

[doc("Repository lint checks run across the CI lint and rust jobs")]
lint: pins lint-comments ignored-tests pr-title docs typos boundaries file-sizes

[doc("Every workflow action, container image and docker run image is pinned")]
pins:
    scripts/check-workflow-action-pins.sh --self-test
    scripts/check-workflow-action-pins.sh

[doc("No comments outside the AGENTS.md section 3 allowed set")]
lint-comments:
    scripts/check-no-comments.sh --self-test
    scripts/check-no-comments.sh

[doc("Every #[ignore] reason starts with a kind prefix")]
ignored-tests:
    python3 scripts/check-ignored-tests.py --self-test
    python3 scripts/check-ignored-tests.py

[doc("Architectural dependency boundaries and unsafe audit")]
boundaries:
    python3 scripts/check-boundaries.py --self-test
    python3 scripts/check-boundaries.py

[doc("Production source file size ceiling and legacy ratchet")]
file-sizes:
    python3 scripts/check-file-sizes.py --self-test
    python3 scripts/check-file-sizes.py

[doc("Self-test the PR title checker")]
pr-title:
    python3 scripts/check-pr-title.py --self-test

[doc("Documentation checks")]
docs:
    scripts/check-docs.sh

[doc("Spell check (crate-ci/typos)")]
typos:
    typos

[doc("Supply-chain policy: advisories, licenses, bans and sources (deny.toml)")]
deny:
    cargo deny --locked check

[doc("Gate G3: conformance must pass on portable x86-64 and native CPU targets")]
g3:
    RUSTFLAGS="-C target-cpu=x86-64" cargo test --locked --release -p normadb-conformance
    RUSTFLAGS="-C target-cpu=native" cargo test --locked --release -p normadb-conformance

[doc("MSRV check (requires the rustup toolchain in msrv_toolchain)")]
msrv:
    cargo +{{msrv_toolchain}} check --workspace --all-targets --locked
    cargo +{{msrv_toolchain}} check -p normadb-store --all-targets --features s3-mock --locked
    cargo +{{msrv_toolchain}} check -p normadb-protocol --all-targets --features schemars --locked

[doc("Miri over the crates containing unsafe, on the pinned nightly")]
miri:
    cargo +{{miri_toolchain}} miri test -p normadb-arith --locked

[doc("Python SDK: unittest (including live E2E) and mypy --strict")]
sdk-python: build-normad && sdk-python-mypy
    NORMAD_BIN="{{normad_bin}}" python3 -m unittest discover -s sdk/python/tests -v

[doc("Python SDK: mypy --strict only, no server needed")]
sdk-python-mypy:
    cd sdk/python && mypy --strict src

[doc("TypeScript SDK: typecheck, bun test and node --test (including live E2E)")]
sdk-ts: build-normad
    cd sdk/typescript && bun install --frozen-lockfile
    cd sdk/typescript && bun run typecheck
    cd sdk/typescript && NORMAD_BIN="{{normad_bin}}" bun test
    cd sdk/typescript && NORMAD_BIN="{{normad_bin}}" node --test test/*.test.ts
