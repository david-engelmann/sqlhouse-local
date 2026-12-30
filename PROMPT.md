# PROMPT.md — sqlhouse-local: launch-ready 0.1.0

You own `/Users/david/personal/databricks-explorer/sqlhouse-local` (`https://github.com/david-engelmann/sqlhouse-local`).

## Goal
Build and ship a clean, launch-ready **`0.1.0`** of `sqlhouse-local` (`sqlhoused`) — a local, wire-compatible Databricks SQL Statement Execution API (`/api/2.0/sql/statements`) + Unity Catalog Volumes & RBAC daemon powered by Apache DataFusion, `delta-rs`, and `pipesql-core`. Teams should be able to point `databricks-sdk` / SQL Statement Execution clients at `http://127.0.0.1:8086` and get identical response shapes, errors, and Pipe SQL execution offline.

## Environment & Ground Rules
- **Rust toolchain:** macOS — always start cargo/rustc shell commands with `export PATH="$HOME/.cargo/bin:$PATH"`.
- **GitHub CLI:** prefix `gh` commands with `export PATH="/opt/homebrew/bin:$PATH"`.
- **Live Databricks (1 short capture batch, tiny spend):**
  - Workspace: `https://dbc-c794b2b2-01dc.cloud.databricks.com` (ID `7474650857898981`, CLI profile `explorer`).
  - Only compute allowed: shared serverless SQL warehouse `explorer-wh` ID `569bedf228f62f15` (**never modify or stop it!**).
  - Namespace: ONLY `workspace.sqlhouse_vcr_capture` — create minimal fixture table + volume, capture `INLINE` JSON, `EXTERNAL_LINKS` manifest, parameterized query, `PARSE_SYNTAX_ERROR` (`42601`), Pipe SQL query, `404` statement-not-found, `401` bad token, and Volume `PUT`/`GET`/`LIST`/`DELETE` JSON shapes, then **immediately drop schema & verify empty**.
  - **Secrets:** Fetch token inline (`DATABRICKS_TOKEN="$(databricks auth token -p explorer -o json | jq -r .access_token)"`), NEVER print tokens, presigned URLs, or workspace hosts. Every captured cassette must pass your secret scrubber and leak check before keeping it.
- Read `AGENTS.md`, `SPEC.md`, and `.agent/rules/00-architecture.md` first.
- Do NOT publish to crates.io yet (ensure `cargo package --workspace --allow-dirty` succeeds). Commit cleanly and push to `origin main` with green GitHub Actions CI.

## Milestones (execute autonomously in order)
1. **Scaffold Cargo workspace (`0.1.0`, MSRV `1.95.0`, MIT):** `sqlhouse-catalog`, `sqlhouse-engine`, `sqlhouse-api`, `sqlhouse-vcr`, `sqlhoused` + `deny.toml` + complete crates.io metadata.
2. **Catalog, Volumes & RBAC (`sqlhouse-catalog`):** Local UC metastore, Delta tables via `delta-rs`, UC Volumes `/api/2.0/fs/files/...` with strict path-traversal rejection, local OAuth `/oidc/v1/token`, and RBAC evaluator (`401`/`403`).
3. **Engine (`sqlhouse-engine`):** DataFusion + `delta-rs` + `pipesql-core` (`0.2.2`), async statement state machine, `wait_timeout`, `cancel`, parameterized queries (`:name`), `INLINE` (`JSON_ARRAY`, `CSV`) + `EXTERNAL_LINKS` signed chunked downloads (Arrow IPC / JSON / CSV).
4. **Live Databricks VCR Capture & Strict Conformance (`sqlhouse-vcr` + `sqlhouse-api`):**
   - Run 1 short capture against `explorer-wh` (`workspace.sqlhouse_vcr_capture`), scrub & audit, tear down immediately (verify schema gone!).
   - Match captured wire shapes (`statement_id`, `status.state`, `manifest.schema.columns`, `result.data_array`, `error_code`, `request_id`) and pass `vcr-replay --strict-diff` offline.
   - Add `proptest` fuzzing on parameter binder, volume path sanitizer, and VCR scrubber.
5. **Polish, CI & Verification:**
   - `.github/workflows/ci.yml` (Ubuntu), `macos-advisory.yml`, `release.yml`, `release-macos.yml`. Lint with `actionlint`.
   - `README.md`, `CHANGELOG.md`, `COMPATIBILITY.md`, `CONTRIBUTING.md`, `SECURITY.md` (`"Not affiliated with or endorsed by Databricks."`, `Part of localhouse.dev` links).
   - Prove clean `cargo fmt`, `clippy -D warnings`, `cargo test --workspace`, `cargo doc --no-deps`, `cargo deny check`, `cargo package --workspace --allow-dirty`, `vcr-replay --strict-diff`.
   - Commit & push to `origin main`, verify GitHub Actions CI green, and write `.agent/LAUNCH_REPORT.md`.
