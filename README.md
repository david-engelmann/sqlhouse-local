# sqlhouse-local (`sqlhoused`)

**Local Databricks SQL Statement Execution API (`/api/2.0/sql/statements`) + Unity Catalog Volumes & RBAC** — powered by Apache DataFusion, `delta-rs`, and `pipesql-core`, verified offline against scrubbed live Databricks fixtures.

> Not affiliated with or endorsed by Databricks.

## Highlights
- **Wire-compatible SQL Statement Execution API:** `POST /api/2.0/sql/statements`, polling, cancellation, `wait_timeout` / `on_wait_timeout`, `INLINE` (`JSON_ARRAY`, `CSV`), and signed `EXTERNAL_LINKS` chunk downloads (`ARROW_STREAM`, `JSON_ARRAY`, `CSV`).
- **Databricks SQL Pipe Syntax (`|>`):** Automatically validates and lowers Pipe SQL queries via [`pipesql-core`](https://crates.io/crates/pipesql-core) (`PipeDialect::Databricks` -> `Dialect::DataFusion`) before executing on DataFusion.
- **Parameterized queries:** Safe `:name` binding to DataFusion `ParamValues` (leaving strings, comments, identifiers, and `::` casts intact).
- **Real Delta tables & Unity Catalog metadata:** Persisted local metastore (`catalogs`, `schemas`, `tables`, `volumes`, `warehouses`) backed by `delta-rs`.
- **Unity Catalog Volumes FS with traversal defense:** `GET`/`PUT`/`DELETE`/`HEAD` `/api/2.0/fs/files/Volumes/...` and directory listings rejecting dot-segments, encoded traversal, backslashes, null bytes, and symlink escapes.
- **Local OAuth 2.0 & RBAC:** `POST /oidc/v1/token` HS256 JWT issuer and hierarchical privilege checks enforced before touching storage (`401`/`403` Databricks error payloads).
- **Observability:** `/healthz`, `/readyz`, and Prometheus `/metrics`.
- **Verified offline VCR conformance:** Scrubbed live Databricks cassettes replayed with `sqlhoused vcr-replay --strict-diff` plus secret leak scanning in CI.

## Quickstart

```bash
# Initialize sample catalog, Delta table, volume, and local dev config
cargo run --bin sqlhoused -- init --data-dir .sqlhouse-data

# Start the daemon on 127.0.0.1:8086
cargo run --bin sqlhoused -- serve --bind 127.0.0.1:8086 --data-dir .sqlhouse-data

# Execute a Databricks Pipe SQL query
cargo run --bin sqlhoused -- query \
  --sql "FROM workspace.default.sample_events |> WHERE id >= 2 |> SELECT id, name |> ORDER BY id"
```

## Documentation
- [SPEC.md](SPEC.md) — Wire contract & exit codes
- [COMPATIBILITY.md](COMPATIBILITY.md) — Supported API matrix & known limits
- [CONTRIBUTING.md](CONTRIBUTING.md) — Local checks & contribution guidelines
- [SECURITY.md](SECURITY.md) — Security model & disclosure policy
- [CHANGELOG.md](CHANGELOG.md) — Release notes

## Exit Codes (`sqlhoused`)
- `0`: Success
- `1`: Runtime / config / storage error
- `2`: Invalid CLI usage
- `3`: VCR leak-audit or strict-diff failure

## Part of [localhouse.dev](https://localhouse.dev)
- [`zerobus-local`](https://zerobus.localhouse.dev) · [`pipesql-rs`](https://pipesql.localhouse.dev) · [`opensharing-rs`](https://opensharing.localhouse.dev) · [`icegauge`](https://icegauge.localhouse.dev) · [`lakewatch-local`](https://lakewatch.localhouse.dev)

## License
MIT — see [LICENSE](LICENSE).
