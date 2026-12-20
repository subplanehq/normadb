# Cross-SDK HTTP contract

`fixtures.json` is the single declarative fixture executed identically by the
Rust, Python, and TypeScript SDKs against a live `normad` server.

## Fixture

- `pack_path` is the reference Legal pack (`packs/legal.pack.toml`); `database`,
  `pack_id`, `producer`, `api_version`, `lifecycle`, `as_of`, and
  `assertion_cutoff` define the shared read and write context.
- `seed` defines the node URI and kind, version text, variant, title, temporal
  state (`valid_from`, `asserted_at`, `tier`), provenance `source`, inline
  passage span, and the explicit `idempotency_key` used to commit it.
- `query` is the lexical query whose `EvidencePack` is replayed exactly.
- `errors` lists the negative contract. Each case names an `operation`, the
  `database` it runs against and the expected `status` and `code`, plus
  optional `rule` and `param`: when a case has one, the error must carry
  exactly that value (`null` for none). `query` and `lookup` against a
  missing database return `404 not_found`; `compact` with a malformed
  segment ID (`segment_ids`) returns `400 invalid_request`; moving the
  seeded version's `valid_to` without a correction note returns
  `422 invariant_violation` with rule `K13` and the correction field as
  `param`, both through `update_version_state`
  (`PATCH /versions/{id}/state`, param `correction`) and through a
  `mutate_state_change` (`POST /mutate` with one state change, param
  `state_changes[0].correction`).

## `format_context` golden

`format-context.json` holds one `EvidencePack` (`pack`) and the exact text
(`expected`, one entry per line) that `pack.format_context()` must return.
The Rust, Python, and TypeScript SDKs each render it offline and compare
byte for byte, so the three surfaces cannot drift.

## Batch ID vectors

`batch-ids.json` lists `idempotency` cases (`principal`, `key`, `batch_id`)
and `sync` cases (`key`, `batch_id`): the batch an interactive write or a
`sync` with that idempotency key commits under. The server (`normad`'s
idempotency routes and the write crate's `sync_batch_id`), the protocol
crate and each SDK's `idempotency_batch_id` and `sync_batch_id` must
reproduce every case. The derivation is described under read metadata in
[docs/semantics.md](../../docs/semantics.md#3-authority-lifecycle-permissions--closure).

## Assertions

Every runner loads `fixtures.json` and performs the same sequence:

1. Create the database from `pack_path` with a committer and assert `head`
   before the commit (`tx >= 1`) and that the pack id matches.
2. Submit the interactive `mutate` with its `idempotency_key`, check that
   `head.tx` increases monotonically, then resend the identical request with
   the same key and verify `idempotent_replay` is true with the original `tx`
   and no further head advance.
3. `lookup` the seeded URI under `as_of` and `assertion_cutoff` and verify the
   returned node URI, version ID, variant, title, temporal state, lifecycle,
   tier, source, state hash, and text.
4. Fetch the full seeded passage with `text` and verify the span identity,
   verbatim text, and UTF-8 byte length.
5. `query` under the same read context and verify the `EvidencePack` version
   and seeded node URI, then replay `pack.audit_record()` and require
   `match: true` with the same `result_sha256`.
6. Execute every `errors` entry and require the typed `status` and `code`,
   and the `rule` and `param` where the entry gives them.

## Runners

- Rust: `sdk/rust/tests/contract.rs`
- Python: `sdk/python/tests/test_contract.py`
- TypeScript: `sdk/typescript/test/contract.test.ts`

Each runner uses `$NORMAD_BIN` or `<repo>/target/debug/normad` and skips when
the binary is not built (`cargo build -p normad`).

```sh
cargo test -p normadb-client --test contract
python3 -m unittest discover -s sdk/python/tests -p 'test_contract.py' -v
cd sdk/typescript && bun test test/contract.test.ts
cd sdk/typescript && node --test test/contract.test.ts
```
