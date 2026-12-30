# SPEC.md — sqlhouse-local

## Goal
Run the official Databricks SQL Statement Execution API (`databricks-sdk`, `databricks sql`, `curl`) and Unity Catalog Volumes API locally against real Delta tables via DataFusion + `delta-rs` + `pipesql-core`, with exact wire shapes verified against live scrubbed Databricks cassettes.

## Wire Endpoints (default bind `127.0.0.1:8086`)
- **OAuth 2.0:** `POST /oidc/v1/token` (local synthetic principals + Databricks `401`/`403` error shapes).
- **SQL Statement Execution API:**
  - `POST /api/2.0/sql/statements` (`statement`, `warehouse_id`, `catalog`, `schema`, `parameters`, `wait_timeout`, `on_wait_timeout`, `disposition`: `INLINE|EXTERNAL_LINKS`, `format`: `JSON_ARRAY|ARROW_STREAM|CSV`, `row_limit`, `byte_limit`)
  - `GET /api/2.0/sql/statements/{statement_id}`
  - `GET /api/2.0/sql/statements/{statement_id}/result/chunks/{chunk_index}`
  - `POST /api/2.0/sql/statements/{statement_id}/cancel`
  - `GET /api/2.0/sql/warehouses`
- **Unity Catalog & Volumes:**
  - `GET/POST /api/2.1/unity-catalog/catalogs`, `/schemas`, `/tables`, `/volumes`
  - `GET/PUT/DELETE/HEAD /api/2.0/fs/files/Volumes/{catalog}/{schema}/{volume}/{path}`
  - `GET /api/2.0/fs/directories/Volumes/{catalog}/{schema}/{volume}/{path}`
- **Observability:** `GET /healthz`, `GET /readyz`, `GET /metrics`.

## Key Features
- Automatically compiles Databricks SQL Pipe Syntax (`|>`) queries through `pipesql-core` (`PipeDialect::Databricks` -> `Dialect::DataFusion`) before executing on DataFusion!
- Supports parameterized queries (`:param` named markers).
- Serves real `EXTERNAL_LINKS` chunk URLs (signed local HMAC tokens with expiry, scrubbed by VCR).
- Supports path-traversal defense on `/api/2.0/fs/files/...`.

## Exit Codes (`sqlhoused`)
- `0`: Success · `1`: Runtime/config/storage error · `2`: Invalid CLI usage · `3`: VCR leak-audit or strict-diff failure

## Out of Scope (v0.1.0)
- Distributed multi-node SQL shuffles, full Spark SQL UDF/Photon parity, or cloud Unity Catalog lineage.
