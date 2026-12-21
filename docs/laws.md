# NormaDB Design Laws & Gate Matrix

Whole-system engineering laws for NormaDB, paired with the automated gates that
enforce them today and the remaining gaps to close.

> **Meta-law:** A design law without an automated gate is just a wish. Every law
> forbids something tempting and maps to a mechanical check.

## 1. The 12 Laws

### I. Truth & Storage

1. **Canonical truth is open and boring; speed is always disposable.**
   Open Parquet and immutable manifests on object storage are the only source of
   truth. Every `.nrmx` sidecar, cache, and in-memory structure can be deleted
   and rebuilt byte-for-byte without losing a bit.
   *Forbids:* proprietary primary storage, unrebuildable indexes, and treating
   cache as durable state.

2. **Immutable bytes, one linear history.**
   Published data is never overwritten in place; every commit is one atomic
   manifest swap on a single linear log. Time travel, audit replay, and
   lock-free reads fall out for free.
   *Forbids:* in-place mutations, branches/merges, and indexes that can drift
   from canonical data.

3. **Content-addressed integrity, verified on admission.**
   Every durable object is hash-verified against the manifest when entering a
   node and never silently trusted from disk or network — without paying
   redundant re-hash tax on hot reads.
   *Forbids:* unverified object reads, silent bit-rot, and mutable object keys.

### II. Correctness & Determinism

4. **Bit-exact determinism over clever heuristics.**
   Same commit + same read context produces a byte-identical `EvidencePack`
   across machines, CPU flags, SIMD paths, and implementations. Any optimisation
   that shifts tie-breaking or rounding is a bug.
   *Forbids:* floating-point nondeterminism, unordered map iteration in outputs,
   wall-clock or thread-count dependence, and approximate shortcuts that
   silently alter answers.

5. **Every fast path proves itself against a dumb oracle.**
   Every index, SIMD kernel, cache tier, and compaction path must match a simple
   brute-force scan over canonical Parquet. The conformance oracle never shares
   the query engine's shortcuts.
   *Forbids:* index-only semantics, "close enough" rankings, and testing an
   engine only against itself.

6. **Enforce truth in the kernel, never in the prompt.**
   Tritemporal visibility, authority, ACLs, lifecycle, and mandatory closure are
   enforced identically at every query stage. Callers cannot forget a filter and
   leak future, superseded, or retracted facts.
   *Forbids:* advisory filters, client-side post-filtering for correctness, and
   silent temporal leakage.

### III. Execution & Operations

7. **Bounded by construction.**
   Every query stage, supernode traversal, cache tier, batch, and compaction
   step has an explicit ceiling on memory, bytes read, and work. A 100,000-edge
   node is a bounded prefix read, never an OOM.
   *Forbids:* unbounded scans, unbudgeted allocations, and "works on small
   datasets."

8. **Crash-only, stateless compute.**
   `SIGKILL` any `normad` process at any microsecond: zero committed data is
   lost, zero local state needs repair, and a fresh node boots straight from
   object storage. Local NVMe is a warm cache, never a pet.
   *Forbids:* graceful-shutdown requirements for durability, local-only WALs,
   and stateful query replicas.

9. **One kernel, zero embedded magic.**
   `normad` runs no LLMs, no embedding models, no user scripts, and no WASM
   plugins. Domain behaviour is declarative data (Domain Packs), never untrusted
   code executing inside the database process.
   *Forbids:* model weights in the engine, hidden network/LLM calls, and
   Turing-complete triggers.

10. **Fail loud, fail closed, never guess.**
    Corrupt bytes, violated invariants, or stale preconditions halt with a
    typed, actionable error. Never silently drop rows, serve stale data past a
    boundary, or panic in production.
    *Forbids:* silent partial results, `.unwrap()` / `.expect()` / `panic!()` in
    production code, and hidden fallback paths.

### IV. Interface & Craft

11. **One mental model, one behaviour everywhere.**
    Spec, HTTP `/v1`, Python, TypeScript, and Rust share the same nouns, verbs,
    and wire `snake_case` names — with no global "strict vs loose" dialect flags
    and no hidden I/O.
    *Forbids:* SDK abstractions that fight the wire protocol, behavioural mode
    switches, and surprise network calls.

12. **Safety through ergonomics, never friction.**
    The shortest line of code is also the safest: `ReadView` physically lacks
    write methods, mutations are idempotent by default, evidence packs carry
    provenance and warnings automatically, and errors name the exact rule and
    fix.
    *Forbids:* verbose "safe APIs" developers bypass, opaque error codes, and
    footguns disguised as convenience.

## 2. Gate Matrix

| # | Law | Status | Enforced today | Gap |
|---|---|---|---|---|
| 1 | Open canonical truth; disposable speed | **Strong** | `crates/normadb-maint/tests/verify.rs` (`VerifyCheck::Rebuild`), `crates/normadb-query/tests/lazy_sidecars.rs`, `sdk/python/tests/test_open_parquet.py` (PyArrow reads a committed segment straight from disk) | — |
| 2 | Immutable bytes, linear history | **Strong** | `conformance/tests/commits.rs`, `crates/normadb-query/tests/replay.rs`, `crates/normadb-maint/tests/gc.rs` | — |
| 3 | Verified on admission | **Strong** | `crates/normadb-store/tests/cache.rs` (`corrupted_bytes_are_rejected_and_never_cached`), `crates/normadb-store/tests/disk_ring.rs` (`ram_tier_reads_and_hashes_each_disk_block_once`, `tampered_block_file_is_rejected_at_promotion`), `crates/normadb-maint/tests/verify.rs` | — |
| 4 | Bit-exact determinism | **Strong** | `.github/workflows/slow-checks.yml` (`determinism-g3`: `portable-x86-64` vs `native` vs ARM64 SHA diff + Miri on `normadb-arith`), `conformance/tests/gates.rs` (`g3_thread_count_does_not_change_bytes`), `clippy.toml` (`disallowed-types` bans `HashMap` and `HashSet`, `disallowed-methods` the wall clock; each exception states its reason) | — |
| 5 | Fast paths match a dumb oracle | **Strong** | `scripts/check-boundaries.py` (dependency boundary laws; `normadb-oracle` has no `normadb-query`, `normadb-sidecar`, `normadb-write`, `normadb-maint`, or `normad` dependency), `conformance/tests/oracle.rs`, `conformance/tests/wal_oracle.rs`, `conformance/tests/wal_equivalence.rs` | — |
| 6 | Enforce truth in the kernel | **Strong** | `crates/normadb-query/tests/tritemporal.rs`, `crates/normadb-query/tests/legal.rs`, `crates/normadb-query/tests/clinical.rs`, `conformance/tests/queries.rs` | — |
| 7 | Bounded by construction | **Partial** | `conformance/tests/gates.rs` (`g1` < 256 KiB excerpt, `g6` supernode prefix, `g7` manifest size), `crates/normad/tests/hardening.rs`, `crates/normad/tests/body_budget.rs` (request bodies: authorized before they are read, bounded in total), `conformance/tests/peak_memory.rs` (peak heap ceilings, counted by `normadb_arith::heap::CountingAlloc`, of a query and a traverse page over a 100,000-edge supernode, which stream a bounded prefix of its graph slices, and of a cold segment read), `scripts/check-file-sizes.py` (800-line production source ceiling with legacy ratchet) | No RSS ceiling test of a live `normad` under adversarial load |
| 8 | Crash-only, stateless compute | **Strong** | `crates/normadb-store/tests/power_loss.rs` (cuts after every write step), `crates/normadb-maint/tests/chaos.rs` (S3 fault injection against live RustFS), `crates/normad/tests/sigkill_recovery.rs` (`SIGKILL` a live `normad`, wipe its local cache, restart) | — |
| 9 | One kernel, zero embedded magic | **Strong** | `deny.toml` bans the ML, WebAssembly and scripting runtimes (`ort`, `candle-core`, `wasmtime`, `wasmer`, `mlua`, `rquickjs`), checked by the `deny` job of `.github/workflows/ci.yml` | — |
| 10 | Fail loud, fail closed | **Strong** | Workspace lints in `Cargo.toml` (`unsafe_code = "deny"`, `unwrap_used`, `expect_used`, `panic`, `allow_attributes`, `await_holding_lock` + `-D warnings`), `scripts/check-boundaries.py` (unsafe audit: zero `unsafe` outside `crates/normadb-arith`), `crates/normad/tests/hardening.rs` | — |
| 11 | One mental model, one behaviour | **Strong** | Per-SDK live E2E in `.github/workflows/ci.yml` (Rust, Python `mypy --strict`, TS `bun` + `node`), shared [HTTP contract fixture](../conformance/http-contract/README.md) executed by `sdk/rust/tests/contract.rs`, `sdk/python/tests/test_contract.py`, and `sdk/typescript/test/contract.test.ts`, raw HTTP bodies checked against `schemas/` without an SDK by `crates/normad/tests/schemas.rs` | `/changes`, pin and maintenance responses have no published schema |
| 12 | Safety through ergonomics | **Strong** | `ReadView` without writes: `sdk/python/tests/test_views.py`, `sdk/typescript/test/view.test.ts` (types and runtime); one generated `Idempotency-Key` per mutation, kept across retries: `sdk/python/tests/test_retries.py`, `sdk/typescript/test/retry.test.ts`, `sdk/rust/tests/unit/retries.rs`; warnings in the prompt text: the [`format_context` golden](../conformance/http-contract/README.md#format_context-golden), rendered by all three SDKs; errors naming rule, field and fix: `crates/normad/tests/errors.rs`; the `README.md` example runs: `sdk/python/tests/test_readme.py` | No test holds the Rust `ReadView` to having no write methods |
