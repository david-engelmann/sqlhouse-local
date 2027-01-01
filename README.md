# sqlhouse-local (`sqlhoused`)

[![CI](https://github.com/david-engelmann/sqlhouse-local/actions/workflows/ci.yml/badge.svg)](https://github.com/david-engelmann/sqlhouse-local/actions/workflows/ci.yml)
[![Pages](https://github.com/david-engelmann/sqlhouse-local/actions/workflows/pages.yml/badge.svg)](https://david-engelmann.github.io/sqlhouse-local/)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![MSRV: 1.95.0](https://img.shields.io/badge/rustc-1.95.0+-orange.svg)](Cargo.toml)

**Local Databricks SQL Statement Execution API (`/api/2.0/sql/statements`) + Unity Catalog Volumes & RBAC** — powered by Apache DataFusion, `delta-rs`, and `pipesql-core`, verified offline against scrubbed live Databricks fixtures.

**[Landing Page](https://david-engelmann.github.io/sqlhouse-local/)** &middot; **[Interactive Browser Demo](https://david-engelmann.github.io/sqlhouse-local/demo.html)** &middot; **[Deployment Guide](docs/DEPLOYMENT.md)**

> Not affiliated with or endorsed by Databricks.

## Architecture

![sqlhouse-local architecture](site/assets/architecture.svg)

## Highlights
- **Wire-compatible SQL Statement Execution API:** `POST /api/2.0/sql/statements`, polling, cancellation, `wait_timeout` / `on_wait_timeout`, `row_limit`, `byte_limit`, `INLINE` (`JSON_ARRAY`, `CSV`), and multi-chunk HMAC-SHA256 signed `EXTERNAL_LINKS` downloads (`ARROW_STREAM`, `JSON_ARRAY`, `CSV`).
- **Databricks SQL Pipe Syntax (`|>`):** Automatically validates and lowers Pipe SQL queries via [`pipesql-core`](https://crates.io/crates/pipesql-core) (`PipeDialect::Databricks` -> `Dialect::DataFusion`) before executing on DataFusion.
- **Parameterized queries:** Safe `:name` binding to DataFusion `ParamValues` (leaving strings, comments, identifiers, and `::` casts intact).
- **Real Delta tables with SQL DDL/DML:** `SHOW`, `DESCRIBE`, `CREATE/DROP SCHEMA`, `CREATE/DROP TABLE`, CTAS, `CREATE/DROP VOLUME`, and `INSERT INTO`/`OVERWRITE` (real Delta appends via `delta-rs`).
- **Unity Catalog Volumes FS with traversal defense:** `GET`/`PUT`/`DELETE`/`HEAD` `/api/2.0/fs/files/Volumes/...` and directory listings rejecting dot-segments, dot/space-only segments, multi-level encoded traversal, backslashes, null bytes, and symlink escapes.
- **Local OAuth 2.0 & RBAC:** `POST /oidc/v1/token` (form, JSON, Basic auth) and hierarchical privilege checks enforced before touching tables or volume storage (`401` numeric `error_code: 401` / `403` `PERMISSION_DENIED` matching live Databricks).
- **Embedded Web Console (`GET /`):** Zero-CDN obsidian/amber/emerald SQL/Pipe SQL editor, Unity Catalog browser, and Volumes FS panel.
- **In-process Rust test harness:** `sqlhouse_api::SqlhouseTestServer` binds `127.0.0.1:0` with isolated temp storage and pre-minted principal tokens.
- **Observability:** `/healthz`, `/readyz`, and Prometheus `/metrics`.
- **Verified offline VCR conformance:** 11 scrubbed live Databricks cases replayed with `sqlhoused vcr-replay --strict-diff` plus secret leak scanning in CI.

## Quickstart

### CLI
```bash
# Initialize sample catalog, Delta table, volume, and local dev config
cargo run --bin sqlhoused -- init --data-dir .sqlhouse-data

# Inspect catalogs, schemas, live Delta versions, and volumes
cargo run --bin sqlhoused -- inspect --data-dir .sqlhouse-data

# Start the daemon on 127.0.0.1:8086 (Web Console at http://127.0.0.1:8086/)
cargo run --bin sqlhoused -- serve --bind 127.0.0.1:8086 --data-dir .sqlhouse-data

# Mint a local OAuth token or run a Pipe SQL query
cargo run --bin sqlhoused -- token --raw
cargo run --bin sqlhoused -- query \
  --sql "FROM workspace.default.sample_events |> WHERE id >= 2 |> SELECT id, name |> ORDER BY id"
```

### Docker Compose
```bash
docker compose up --build
```

### Python (`databricks-sdk`) & `curl`
- See [examples/python_sdk_quickstart.py](examples/python_sdk_quickstart.py)
- See [examples/curl_quickstart.sh](examples/curl_quickstart.sh)
- See [examples/sqlhouse.toml](examples/sqlhouse.toml)

### Offline VCR Conformance & Release Preflight
```bash
make check
make release-preflight
```

## Documentation
- [Landing Page](https://david-engelmann.github.io/sqlhouse-local/) & [Interactive Browser Demo](https://david-engelmann.github.io/sqlhouse-local/demo.html)
- [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md) — Local, Docker, Kubernetes & `v0.1.0` release guide
- [SPEC.md](SPEC.md) — Wire contract & exit codes
- [COMPATIBILITY.md](COMPATIBILITY.md) — Supported API matrix & known limits
- [DATABRICKS_CAPTURE.md](DATABRICKS_CAPTURE.md) — Live scrubbed VCR capture procedure
- [ROADMAP.md](ROADMAP.md) — Completed work & upcoming milestones
- [CONTRIBUTING.md](CONTRIBUTING.md) — Local checks & contribution guidelines
- [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) — Community standards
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
