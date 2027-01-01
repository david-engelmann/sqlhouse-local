# Live Databricks VCR Capture Guide

`sqlhouse-local` verifies its wire contracts offline against scrubbed cassettes recorded from a live Databricks SQL warehouse (`tests/fixtures/live/databricks_live.json`).

> Not affiliated with or endorsed by Databricks.

## Safety Rules

- Capture **only** into an isolated temporary schema matching `workspace.sqlhouse_vcr_capture*`.
- Never modify or stop shared SQL warehouses.
- Fetch tokens inline from `databricks auth token` — never print, log, or commit tokens, JWTs, presigned URLs, workspace hostnames, or warehouse IDs.
- Always run the scrubber and secret leak scanner before keeping any cassette.

## Running a Capture

```bash
export PATH="$HOME/.cargo/bin:/opt/homebrew/bin:$PATH"
databricks auth login --profile <YOUR_PROFILE>

DATABRICKS_HOST="https://<YOUR_WORKSPACE_HOST>" \
DATABRICKS_TOKEN="$(databricks auth token -p <YOUR_PROFILE> -o json | jq -r .access_token)" \
  cargo run --bin sqlhoused -- vcr-capture \
    --warehouse-id <YOUR_WAREHOUSE_ID> \
    --catalog workspace \
    --schema sqlhouse_vcr_capture \
    --out tests/fixtures/live
```

`sqlhoused vcr-capture`:
1. Creates minimal fixture objects inside `workspace.sqlhouse_vcr_capture`.
2. Captures 11 REST interactions (`INLINE` JSON, `EXTERNAL_LINKS` Arrow IPC manifest, parameterized query, Pipe SQL, `PARSE_SYNTAX_ERROR` / `42601`, `404` statement-not-found, `401` invalid token, and Volume `PUT`/`GET`/`LIST`/`DELETE`).
3. Scrubs all tokens, JWTs, AWS keys, presigned URLs, workspace hosts, warehouse IDs, metastore IDs, and owner fields in memory **before** writing JSON to disk.
4. Always runs `DROP SCHEMA IF EXISTS workspace.sqlhouse_vcr_capture CASCADE` and verifies `SHOW SCHEMAS IN workspace LIKE 'sqlhouse_vcr_capture'` succeeds with `0` rows.
5. Audits the output directory for secret-shaped strings and deletes the file (exiting `3`) on any finding.

## Offline Replay & Strict Diff

```bash
cargo run --bin sqlhoused -- vcr-replay --fixtures tests/fixtures/live --strict-diff
```
