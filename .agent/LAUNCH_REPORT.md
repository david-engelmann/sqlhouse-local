# Launch Report — sqlhouse-local `0.1.0`

**Date:** 2027-01-01  
**Status:** Ready for `0.1.0` push to `main` (not published to crates.io yet)

> Not affiliated with or endorsed by Databricks.

## Workspace Architecture
Five MIT-licensed Rust crates (edition 2021, MSRV `1.95.0`):
- `sqlhouse-catalog`: Persisted Unity Catalog metastore (`metastore.json`), real ACID Delta tables via `delta-rs`, UC Volumes local filesystem backend with strict path-traversal and symlink-escape rejection, local OAuth 2.0 `/oidc/v1/token` HS256 JWT issuer, and hierarchical RBAC evaluator.
- `sqlhouse-engine`: Apache DataFusion (`55`) + `delta-rs` (`1.1`) + `pipesql-core` (`0.2.2`) SQL execution engine with automatic Databricks Pipe Syntax (`|>`) lowering, safe named parameter binding (`:name` -> DataFusion `$name` `ParamValues`), async statement state machine (`PENDING -> RUNNING -> SUCCEEDED | FAILED | CANCELED`), `wait_timeout`/`on_wait_timeout`, `cancel`, `INLINE` (`JSON_ARRAY`, `CSV`), and HMAC-SHA256 signed `EXTERNAL_LINKS` chunked downloads (`ARROW_STREAM`, `JSON_ARRAY`, `CSV`).
- `sqlhouse-api`: Wire-compatible Axum REST API covering SQL statements/chunks/cancel, SQL warehouses, Unity Catalog metadata (`catalogs`, `schemas`, `tables`, `volumes`), Volumes FS (`/api/2.0/fs/files/...`, `/api/2.0/fs/directories/...`), `/_sqlhouse/chunks/{token}`, `/healthz`, `/readyz`, and Prometheus `/metrics`.
- `sqlhouse-vcr`: Token-scrubbing HTTP VCR recorder, secret leak scanner, and `--strict-diff` wire-shape conformance replayer.
- `sqlhoused`: CLI binary (`serve`, `init`, `query`, `vcr-capture`, `vcr-replay`) with exit codes `0`/`1`/`2`/`3`.

## Live Databricks VCR Capture & Wire-Shape Reconciliation
- Executed one minimal live capture batch scoped strictly to `workspace.sqlhouse_vcr_capture` on the shared serverless SQL warehouse (never modified or stopped).
- Captured **11 scrubbed cases** into `tests/fixtures/live/databricks_live.json`:
  - `sql_inline_json`, `sql_external_links_arrow`, `sql_parameterized`, `sql_pipe_syntax`, `sql_parse_syntax_error`, `sql_statement_not_found`, `sql_unauthenticated`, `volume_put_file`, `volume_get_file`, `volume_list_dir`, `volume_delete_file`.
- Immediate teardown completed and verified: `schema_dropped=true`, `schema_verified_absent=true`.
- Reconciled 2 real Databricks wire-shape mismatches caught by `vcr-replay --strict-diff`:
  1. Placed `sql_state` directly on `status` (`status.sql_state`) instead of nested inside `status.error`.
  2. Returned numeric `error_code: 401` and matching message format on HTTP 401 responses.
- Re-ran `sqlhoused vcr-replay --fixtures tests/fixtures/live --strict-diff` -> **11/11 clean**.

## Local Verification Gates
- `cargo fmt --all -- --check`: PASS
- `cargo clippy --offline --workspace --all-targets -- -D warnings`: PASS
- `cargo test --offline --workspace` (including `proptest` fuzz suites for volume path sanitization, `:param` binding, and VCR scrubbing, plus integration and strict-diff replay tests): PASS (21/21)
- `RUSTDOCFLAGS="-D warnings" cargo doc --offline --workspace --no-deps`: PASS
- `cargo deny --offline check`: PASS (`advisories ok`, `bans ok`, `licenses ok`, `sources ok`)
- `cargo package --offline --workspace --allow-dirty --no-verify`: PASS (all 5 crates)
- `sqlhoused vcr-replay --fixtures tests/fixtures/live --strict-diff`: PASS (11/11 cases)
- `actionlint .github/workflows/*.yml`: PASS
- Secret leak scan across `tests/fixtures` and `.agent/LAUNCH_REPORT.md`: PASS

## CI Layout
- `.github/workflows/ci.yml`: Ubuntu `fmt`, `clippy`, `test`, `doc`, MSRV `1.95.0`, `cargo-deny`, offline VCR strict-diff replay, and Python secret leak scan.
- `.github/workflows/macos-advisory.yml`: `schedule` + `workflow_dispatch` only.
- `.github/workflows/release.yml`: Linux release binary, crates.io publishing on `v*` tags, GitHub Release creation.
- `.github/workflows/release-macos.yml`: `workflow_dispatch` only.
