# sqlhouse-local (`sqlhoused`) Product Roadmap

This roadmap tracks how `sqlhouse-local` evolves from core wire compatibility (`v0.1.0`) into full local Databricks SQL & Unity Catalog infrastructure.

> Not affiliated with or endorsed by Databricks.

---

## `v0.1.0` — Core Wire Compatibility, DDL/DML, Web Console & Live Conformance (Complete)

- [x] Wire-compatible Databricks SQL Statement Execution API (`/api/2.0/sql/statements`, polling, `cancel`, `wait_timeout`, `on_wait_timeout`, `row_limit`, `byte_limit`)
- [x] `INLINE` (`JSON_ARRAY`, `CSV`) and signed `EXTERNAL_LINKS` multi-chunk downloads (`ARROW_STREAM`, `JSON_ARRAY`, `CSV`) with constant-time HMAC-SHA256 verification
- [x] Automatic Databricks SQL Pipe Syntax (`|>`) compilation via `pipesql-core` (`0.2.2`)
- [x] Safe named parameter binding (`:name` -> DataFusion `$name` `ParamValues`)
- [x] Real ACID Delta Lake tables via `delta-rs` including multi-version appends (`SaveMode::Append`)
- [x] RBAC-enforced SQL metadata, DDL, and DML (`SHOW`, `DESCRIBE`, `CREATE/DROP SCHEMA`, `CREATE/DROP TABLE`, CTAS, `CREATE/DROP VOLUME`, `INSERT INTO`/`OVERWRITE`)
- [x] Unity Catalog REST metadata (`/api/2.1/unity-catalog/{catalogs,schemas,tables,volumes}`) and Volumes FS (`/api/2.0/fs/files/...`, `/api/2.0/fs/directories/...`) with strict path-traversal and symlink-escape rejection
- [x] Local OAuth 2.0 `POST /oidc/v1/token` (form, JSON, Basic auth) and hierarchical RBAC (`401`/`403` Databricks error shapes)
- [x] Token-scrubbing VCR recorder, secret leak scanner, and 11/11 `--strict-diff` replay verified against scrubbed live Databricks cassettes
- [x] Embedded zero-CDN dark-mode Web Console (`GET /`), Prometheus `/metrics`, `/healthz`, `/readyz`
- [x] In-process HTTP test harness (`sqlhouse_api::SqlhouseTestServer`)
- [x] CLI (`serve`, `init`, `query`, `token`, `inspect`, `vcr-capture`, `vcr-replay`) and `[package.metadata.binstall]`
- [x] `Dockerfile`, `docker-compose.yml`, `rust-toolchain.toml`, Python SDK & `curl` quickstarts
- [x] Ubuntu CI, MSRV `1.95.0`, `cargo-deny`, advisory macOS workflows, GHCR & crates.io release workflow

---

## `v0.2.0` — Expanded DML, Time Travel & Multi-SDK CI

- [ ] `UPDATE`, `DELETE`, `MERGE INTO`, and `ALTER TABLE` on real Delta tables
- [ ] Delta time travel (`VERSION AS OF` / `TIMESTAMP AS OF`) and `DESCRIBE HISTORY`
- [ ] `OPTIMIZE` / `VACUUM` SQL commands and CLI subcommands
- [ ] Complex nested types (`ARRAY<T>`, `MAP<K, V>`, `STRUCT<...>`) in SQL DDL and `JSON_ARRAY` formatting
- [ ] Live S3 / SeaweedFS storage backend for Delta tables and UC Volumes
- [ ] Official Python (`databricks-sdk`) & Go SDK CI integration test matrix

---

## `v1.0.0` — Stable Local SQL & Unity Catalog Platform

- [ ] SemVer 1.0 stability guarantees across workspace crates
- [ ] Homebrew formula (`brew install sqlhoused`) and Testcontainers modules
- [ ] Fine-grained column masking and row-level security policies in local RBAC
- [ ] Continuous performance & memory regression benchmarks
