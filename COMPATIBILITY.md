# Compatibility Matrix — sqlhouse-local `0.1.0`

`sqlhouse-local` targets wire compatibility with the Databricks SQL Statement Execution API and Unity Catalog Volumes REST APIs for offline local development and CI.

> Not affiliated with or endorsed by Databricks.

## Supported Endpoints

| Surface | Endpoint | Status | Notes |
| --- | --- | --- | --- |
| Web Console | `GET /` | Supported | Zero-CDN dark-mode SQL/Pipe SQL editor & UC browser |
| OAuth 2.0 | `POST /oidc/v1/token` | Supported | `client_credentials` (form, JSON, Basic auth) -> HS256 JWT |
| SQL Execution | `POST /api/2.0/sql/statements` | Supported | `INLINE` (`JSON_ARRAY`, `CSV`), `EXTERNAL_LINKS` (`ARROW_STREAM`, `JSON_ARRAY`, `CSV`) |
| SQL Execution | `GET /api/2.0/sql/statements/{statement_id}` | Supported | Returns state, `sql_state`, manifest, and inline/first-chunk result |
| SQL Execution | `GET /api/2.0/sql/statements/{statement_id}/result/chunks/{chunk_index}` | Supported | Refreshes signed local HMAC download link & pagination metadata |
| SQL Execution | `POST /api/2.0/sql/statements/{statement_id}/cancel` | Supported | Cancels pending/running statement via `CancellationToken` |
| SQL Warehouses | `GET /api/2.0/sql/warehouses`, `/{warehouse_id}` | Supported | Local serverless warehouse descriptor |
| Unity Catalog | `GET/POST/DELETE /api/2.1/unity-catalog/{catalogs,schemas,tables,volumes}` | Supported | Persisted in `metastore.json`; tables backed by real Delta logs |
| Volumes FS | `GET/PUT/DELETE/HEAD /api/2.0/fs/files/Volumes/{c}/{s}/{v}/{path}` | Supported | Strict traversal & symlink escape rejection |
| Volumes FS | `GET /api/2.0/fs/directories/Volumes/{c}/{s}/{v}[/{path}]` | Supported | Sorted directory listing (with and without trailing slash) |
| Observability | `GET /healthz`, `/readyz`, `/metrics` | Supported | Liveness, readiness, and Prometheus text metrics |

## SQL, Pipe Syntax & DDL/DML

- **Queries:** Standard SQL (`SELECT`, `WITH`, joins, aggregations, filters, `ORDER BY`, `LIMIT`) executed via Apache DataFusion against real Delta tables opened with `delta-rs`.
- **Pipe Syntax (`|>`):** Automatically validated and lowered via `pipesql-core` (`PipeDialect::Databricks` -> `Dialect::DataFusion`).
- **Parameters:** Named markers (`:name`) bind safely to DataFusion `ParamValues`; missing parameters return SQLSTATE `42P02` (`UNBOUND_SQL_PARAMETER`).
- **Errors:** Invalid syntax returns statement state `FAILED` with `status.sql_state = "42601"` and `status.error.error_code = "BAD_REQUEST"`. HTTP 401 returns numeric `error_code: 401`.
- **Metadata & DDL/DML (RBAC-enforced):**
  - `SHOW CATALOGS`, `SHOW SCHEMAS [IN <catalog>]`, `SHOW TABLES [IN [<catalog>.]<schema>]`, `SHOW VOLUMES [IN [<catalog>.]<schema>]`
  - `DESCRIBE [TABLE] [<catalog>.][<schema>.]<table>`
  - `CREATE SCHEMA [IF NOT EXISTS]`, `DROP SCHEMA [IF EXISTS] ... [CASCADE]`
  - `CREATE TABLE [IF NOT EXISTS] (...) [USING DELTA]`, CTAS (`CREATE TABLE ... AS SELECT ...`), `DROP TABLE [IF EXISTS]`
  - `CREATE VOLUME [IF NOT EXISTS]`, `DROP VOLUME [IF EXISTS]`
  - `INSERT INTO` (real Delta append) and `INSERT OVERWRITE` with `VALUES` or `SELECT`

## Out of Scope (`0.1.0`)

- `UPDATE`, `DELETE`, `MERGE INTO`, `ALTER TABLE`, Delta time travel (`VERSION AS OF`).
- Distributed multi-node SQL shuffles, full Spark SQL UDF or Photon parity.
- Cloud Unity Catalog lineage, HMS federation, or external cloud storage credentials.
