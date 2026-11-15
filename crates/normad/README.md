# normad

The NormaDB server binary: the `/v1` HTTP API, authentication, Prometheus
metrics, background maintenance, and the offline maintenance subcommands
(`init`, `verify`, `check`, `compact`, `gc`).

## Entry points

- Binary `normad`; `cli::main_with_args` parses and runs a subcommand.
- `NormadApp::new(config)`, then `serve(addr)` (returns a `RunningServer`)
  or `run_until_shutdown_signal()`.
- `NormadApp::router()`: the Axum router, for in-process tests.
- `config::ServerConfig`: the TOML configuration.
- `routes`: one module per endpoint group (reads, writes, reviews, mutate,
  sync, drafts, admin).

Run `normad --help` and `normad <command> --help` for flags.

## Tests

`tests/http.rs`, `cli.rs`, `boot.rs`, `hardening.rs`, `leases.rs`,
`multitenant.rs`, `density.rs`, `editorial.rs`, `sync_http.rs` and
`schemas.rs` (responses against `schemas/`). The SDK live E2E tests start
the built binary from `NORMAD_BIN`.

## Gates

`just check`, and `just sdk-python` and `just sdk-ts` when the HTTP API
changes. Never log tokens or URL credentials: redact them in `Debug` impls
and `tracing` fields.

Spec: [08 API](../../spec/08-api.md).
