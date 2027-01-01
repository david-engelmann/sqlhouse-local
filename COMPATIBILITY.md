# Compatibility Matrix — sqlhouse-local `0.1.0`

`sqlhouse-local` targets wire compatibility with the Databricks SQL Statement Execution API and Unity Catalog Volumes REST APIs for offline local development and CI.

> Not affiliated with or endorsed by Databricks.

## Supported Endpoints

| Surface | Endpoint | Status | Notes |
| --- | --- | --- | --- |
| OAuth 2.0 | `POST /oidc/v1/token` | Supported | `client_credentials` (form, JSON, Basic auth) -> HS256 JWT |
| SQL Execution | `POST /api/2.0/sql/statements` | Supported | `INLINE` (`JSON_ARRAY`, `CSV`), `EXTERNAL_LINKS` (`ARROW_STREAM`, `JSON_ARRAY`, `CSV`) |
| SQL Execution | `GET /api/2.0/sql/statements/{statement_id}` | Supported | Returns state, manifest, and inline/first-chunk result |
| SQL Execution | `GET /api/2.0/sql/statements/{statement_id}/result/chunks/{chunk_index}` | Supported | Refreshes signed local HMAC download link |
| SQL Execution | `POST /api/2.0/sql/statements/{statement_id}/cancel` | Supported | Cancels pending/running statement via `CancellationToken` |
| SQL Warehouses | `GET /api/2.0/sql/warehouses`, `/{warehouse_id}` | Supported | Local serverless warehouse descriptor |
| Unity Catalog | `GET/POST/DELETE /api/2.1/unity-catalog/{catalogs,schemas,tables,volumes}` | Supported | Persisted in `metastore.json`; tables backed by real Delta logs |
| Volumes FS | `GET/PUT/DELETE/HEAD /api/2.0/fs/files/Volumes/{c}/{s}/{v}/{path}` | Supported | Strict traversal & symlink escape rejection |
| Volumes FS | `GET /api/2.0/fs/directories/Volumes/{c}/{s}/{v}[/{path}]` | Supported | Sorted directory listing |
| Observability | `GET /healthz`, `/readyz`, `/metrics` | Supported | Liveness, readiness, and Prometheus text metrics |

## SQL & Pipe Syntax

- Standard SQL queries (`SELECT`, `WITH`, joins, aggregations, filters, `ORDER BY`, `LIMIT`) execute via Apache DataFusion against real Delta tables opened with `delta-rs`.
- Databricks SQL Pipe Syntax (`|>`) queries are compiled automatically via `pipesql-core` (`PipeDialect::Databricks` -> `Dialect::DataFusion`).
- Named parameters (`:name`) bind safely to DataFusion `ParamValues`; missing parameters return SQLSTATE `42P02` (`UNBOUND_SQL_PARAMETER`).
- Invalid syntax returns statement state `FAILED` with SQLSTATE `42601` (`PARSE_SYNTAX_ERROR`).
- Metadata commands supported: `SHOW CATALOGS`, `SHOW SCHEMAS [IN <catalog>]`, `SHOW TABLES`.

## Out of Scope (`0.1.0`)

- Distributed multi-node SQL shuffles.
- Full Spark SQL UDF or Photon parity.
- Cloud Unity Catalog lineage, HMS federation, or external cloud storage credentials.
