# Changelog

All notable changes to `sqlhouse-local` are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2027-01-01

### Added
- Five-crate Rust workspace (`sqlhouse-catalog`, `sqlhouse-engine`, `sqlhouse-api`, `sqlhouse-vcr`, `sqlhoused`) with MIT license, MSRV `1.95.0`, and `cargo-binstall` metadata.
- Local Unity Catalog metastore (`catalogs`, `schemas`, `tables`, `volumes`, `warehouses`) backed by persisted `metastore.json`, real ACID Delta tables via `delta-rs` (including multi-version `SaveMode::Append` commits), and local filesystem directories for UC Volumes.
- Strict path-traversal defense on `/api/2.0/fs/files/...` and `/api/2.0/fs/directories/...` rejecting dot-segments, dot/space-only segments, backslashes, null bytes, multi-encoded separators, drive prefixes, and symlink escapes.
- Local OAuth 2.0 `POST /oidc/v1/token` (form-urlencoded, JSON, Basic auth) HS256 JWT issuer and hierarchical Unity Catalog RBAC evaluator enforced before query execution and volume filesystem access.
- Live Databricks wire-shape parity verified against 11 scrubbed cassettes (`status.sql_state` placement and numeric `error_code: 401` on HTTP 401 responses).
- SQL Statement Execution API engine powered by Apache DataFusion, `delta-rs`, and `pipesql-core` (`0.2.2`):
  - Automatic lowering of Databricks SQL Pipe Syntax (`|>`) to DataFusion SQL.
  - Safe named parameter binding (`:name` -> DataFusion `$name` `ParamValues`), preserving `::` casts, quoted strings, identifiers, and comments.
  - RBAC-enforced SQL metadata, DDL, and DML (`SHOW CATALOGS/SCHEMAS/TABLES/VOLUMES`, `DESCRIBE [TABLE]`, `CREATE/DROP SCHEMA`, `CREATE/DROP TABLE`, CTAS, `CREATE/DROP VOLUME`, `INSERT INTO`/`OVERWRITE`).
  - Async statement state machine (`PENDING -> RUNNING -> SUCCEEDED | FAILED | CANCELED`) using race-free `tokio::sync::watch` notifications, `wait_timeout`, `on_wait_timeout`, `cancel`, `row_limit`, `byte_limit`, and configurable `chunk_rows`.
  - `INLINE` (`JSON_ARRAY`, `CSV`) and multi-chunk `EXTERNAL_LINKS` downloads (`ARROW_STREAM`, `JSON_ARRAY`, `CSV`) signed with expiring HMAC-SHA256 tokens verified in constant time.
- Embedded zero-CDN dark-mode Web Console (`GET /`) with SQL/Pipe SQL editor and Unity Catalog browser.
- In-process HTTP test harness (`sqlhouse_api::SqlhouseTestServer`).
- CLI subcommands: `serve`, `init`, `query`, `token`, `inspect`, `vcr-capture`, and `vcr-replay` (exit codes `0`/`1`/`2`/`3`).
- `Dockerfile`, `docker-compose.yml`, `rust-toolchain.toml`, `examples/` (TOML config, Python `databricks-sdk`, `curl`), `ROADMAP.md`, `CODE_OF_CONDUCT.md`, and `DATABRICKS_CAPTURE.md`.
- Token-scrubbing HTTP VCR recorder, secret leak scanner, and `--strict-diff` offline conformance replayer.
- `proptest` fuzzing suites covering volume path sanitization, named parameter binding, and VCR secret scrubbing.
- Observability endpoints (`GET /healthz`, `GET /readyz`, `GET /metrics`).
- GitHub Actions CI (`ubuntu-latest` build/lint/test/doc, MSRV `1.95.0`, `cargo-deny`, offline VCR strict-diff & leak scan), advisory macOS workflows, GitHub Pages deployment (`site/` with interactive browser simulator and SVG architecture/OG assets), and `release.yml` with GHCR container image publishing.
- Deployment & release tooling: `.dockerignore`, `Makefile`, and `docs/DEPLOYMENT.md`.
