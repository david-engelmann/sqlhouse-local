# Launch Report — sqlhouse-local `0.1.0`

**Date:** 2027-01-01  
**Status:** Launch-ready on `main` (not published to crates.io yet)

> Not affiliated with or endorsed by Databricks.

## Workspace Architecture
Five MIT-licensed Rust crates (edition 2021, MSRV `1.95.0`):
- `sqlhouse-catalog`: Persisted Unity Catalog metastore (`metastore.json`), real ACID Delta tables via `delta-rs` (including multi-version `SaveMode::Append`), UC Volumes local filesystem backend with strict path-traversal and symlink-escape rejection, local OAuth 2.0 `/oidc/v1/token` HS256 JWT issuer, and hierarchical RBAC evaluator.
- `sqlhouse-engine`: Apache DataFusion (`55`) + `delta-rs` (`1.1`) + `pipesql-core` (`0.2.2`) SQL execution engine with automatic Databricks Pipe Syntax (`|>`) lowering, safe named parameter binding (`:name` -> DataFusion `$name` `ParamValues`), RBAC-enforced SQL DDL/DML (`SHOW`, `DESCRIBE`, `CREATE/DROP SCHEMA`, `CREATE/DROP TABLE`, CTAS, `CREATE/DROP VOLUME`, `INSERT INTO`/`OVERWRITE`), race-free `watch` statement state machine, `wait_timeout`/`on_wait_timeout`, `cancel`, configurable chunk sizing, `INLINE` (`JSON_ARRAY`, `CSV`), and HMAC-SHA256 signed `EXTERNAL_LINKS` downloads (`ARROW_STREAM`, `JSON_ARRAY`, `CSV`).
- `sqlhouse-api`: Wire-compatible Axum REST API, zero-CDN embedded Web Console (`GET /`), and `SqlhouseTestServer` in-process HTTP test harness.
- `sqlhouse-vcr`: Token-scrubbing HTTP VCR recorder, secret leak scanner, and `--strict-diff` wire-shape conformance replayer.
- `sqlhoused`: CLI binary (`serve`, `init`, `query`, `token`, `inspect`, `vcr-capture`, `vcr-replay`) with exit codes `0`/`1`/`2`/`3` and `cargo-binstall` metadata.

## Live Databricks VCR Capture & Wire-Shape Reconciliation
- Executed one minimal live capture batch scoped strictly to `workspace.sqlhouse_vcr_capture` on the shared serverless SQL warehouse (never modified or stopped).
- Captured **11 scrubbed cases** into `tests/fixtures/live/databricks_live.json`:
  - `sql_inline_json`, `sql_external_links_arrow`, `sql_parameterized`, `sql_pipe_syntax`, `sql_parse_syntax_error`, `sql_statement_not_found`, `sql_unauthenticated`, `volume_put_file`, `volume_get_file`, `volume_list_dir`, `volume_delete_file`.
- Immediate teardown completed and verified: `schema_dropped=true`, `schema_verified_absent=true`.
- Reconciled 2 real Databricks wire-shape mismatches caught by `vcr-replay --strict-diff`:
  1. Placed `sql_state` directly on `status` (`status.sql_state`) instead of nested inside `status.error`.
  2. Returned numeric `error_code: 401` and matching message format on HTTP 401 responses.
- Re-ran `sqlhoused vcr-replay --fixtures tests/fixtures/live --strict-diff` -> **11/11 clean**.

## Packaging, Containers & DX
- `rust-toolchain.toml`, multi-stage non-root `Dockerfile`, `.dockerignore`, `docker-compose.yml` (port `8086`, healthcheck on `/healthz`), `Makefile`, and `docs/DEPLOYMENT.md`.
- GitHub Pages site (`site/index.html`, `site/demo.html`, `site/assets/{favicon,architecture,og-card}.svg`) deployed by `.github/workflows/pages.yml`.
- Upgraded embedded zero-CDN obsidian/amber/emerald Web Console (`GET /`) with principal switcher, preset chips, live `/metrics` counter, copyable `curl` snippet, and Volumes FS panel.
- Examples: `examples/sqlhouse.toml`, `examples/python_sdk_quickstart.py`, `examples/curl_quickstart.sh`.
- Community & project docs: `README.md`, `ROADMAP.md`, `COMPATIBILITY.md`, `CHANGELOG.md`, `DATABRICKS_CAPTURE.md`, `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, `SECURITY.md`.

## CI Layout
- `.github/workflows/ci.yml`: Ubuntu `fmt`, `clippy`, `test`, `doc`, MSRV `1.95.0`, `cargo-deny`, offline VCR strict-diff replay, and Python secret leak scan (`actions/checkout@v5`).
- `.github/workflows/macos-advisory.yml`: `schedule` + `workflow_dispatch` only.
- `.github/workflows/release.yml`: Linux release binary, crates.io publishing on `v*` tags, GHCR container image publishing, GitHub Release creation.
- `.github/workflows/release-macos.yml`: `workflow_dispatch` only.
