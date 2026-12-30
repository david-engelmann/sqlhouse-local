# AGENTS.md — sqlhouse-local

`sqlhouse-local` (`sqlhoused`) is a local, wire-compatible Databricks SQL Statement Execution API (`/api/2.0/sql/statements`) + Unity Catalog Volumes & RBAC daemon powered by Apache DataFusion, `delta-rs`, and `pipesql-core`.

## Workspace Layout
- `crates/sqlhouse-catalog`: Local Unity Catalog metastore (catalogs, schemas, Delta tables via `delta-rs`, UC Volumes metadata + local filesystem backend for `/api/2.0/fs/files/...`, local OAuth 2.0 `/oidc/v1/token`, and RBAC evaluator).
- `crates/sqlhouse-engine`: Apache DataFusion + `delta-rs` + `pipesql-core` SQL execution engine with async statement state machine (`PENDING -> RUNNING -> SUCCEEDED|FAILED|CANCELED`), `INLINE` JSON/array results, and `EXTERNAL_LINKS` chunked JSON/Arrow IPC/Parquet download links.
- `crates/sqlhouse-api`: Wire-compatible Axum REST API (`/api/2.0/sql/statements`, `/statements/{id}`, `/result/chunks/{idx}`, `/cancel`, `/api/2.0/sql/warehouses`, `/api/2.1/unity-catalog/{catalogs,schemas,tables,volumes}`, `/api/2.0/fs/files/...`, `/healthz`, `/readyz`, `/metrics`).
- `crates/sqlhouse-vcr`: Token-scrubbing HTTP VCR recorder, leak scanner, and `--strict-diff` conformance replayer.
- `crates/sqlhoused`: Main daemon CLI (`serve`, `init`, `query`, `vcr-capture`, `vcr-replay`).
