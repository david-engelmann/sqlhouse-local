# Changelog

All notable changes to `sqlhouse-local` are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-29

### Added
- Five-crate Rust workspace (`sqlhouse-catalog`, `sqlhouse-engine`, `sqlhouse-api`, `sqlhouse-vcr`, `sqlhoused`) with MIT license and MSRV `1.95.0`.
- Local Unity Catalog metastore (`catalogs`, `schemas`, `tables`, `volumes`, `warehouses`) backed by persisted `metastore.json`, real ACID Delta tables via `delta-rs`, and local filesystem directories for UC Volumes.
- Strict path-traversal defense on `/api/2.0/fs/files/...` and `/api/2.0/fs/directories/...` rejecting dot-segments, backslashes, null bytes, multi-encoded separators, drive prefixes, and symlink escapes.
- Local OAuth 2.0 `POST /oidc/v1/token` HS256 JWT issuer and hierarchical Unity Catalog RBAC evaluator enforced before query execution and volume filesystem access (`401`/`403` Databricks error shapes).
- SQL Statement Execution API engine powered by Apache DataFusion, `delta-rs`, and `pipesql-core` (`0.2.2`):
  - Automatic lowering of Databricks SQL Pipe Syntax (`|>`) to DataFusion SQL.
  - Safe named parameter binding (`:name` -> DataFusion `$name` `ParamValues`), preserving `::` casts, quoted strings, identifiers, and comments.
  - Async statement state machine (`PENDING -> RUNNING -> SUCCEEDED | FAILED | CANCELED`) with `wait_timeout`, `on_wait_timeout`, `cancel`, `row_limit`, and `byte_limit`.
  - `INLINE` (`JSON_ARRAY`, `CSV`) and `EXTERNAL_LINKS` chunked downloads (`ARROW_STREAM`, `JSON_ARRAY`, `CSV`) signed with expiring HMAC-SHA256 tokens verified in constant time.
- Token-scrubbing HTTP VCR recorder, secret leak scanner, and `--strict-diff` offline conformance replayer verified against scrubbed live Databricks fixtures.
- `proptest` fuzzing suites covering volume path sanitization, named parameter binding, and VCR secret scrubbing.
- Observability endpoints (`GET /healthz`, `GET /readyz`, `GET /metrics`).
