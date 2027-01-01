# Contributing to sqlhouse-local

Thank you for contributing! `sqlhouse-local` aims to stay fast, safe, offline-testable, and faithful to Databricks SQL & Unity Catalog wire contracts.

## Prerequisites
- Rust `1.95.0` or newer (stable recommended)
- `cargo-deny` (optional locally, enforced in CI)
- `actionlint` (optional locally, for workflow edits)

## Development Checks
Run the full offline verification suite before opening a PR:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
cargo deny check
cargo run --bin sqlhoused -- vcr-replay --fixtures tests/fixtures/live --strict-diff
```

## Guidelines
- Keep default tests 100% offline with zero cloud accounts required.
- Avoid `unwrap()` / `expect()` in library crates outside `#[cfg(test)]`; return typed errors via `thiserror`.
- Enforce authentication and Unity Catalog RBAC before touching tables or volume storage.
- Reuse `pipesql-core` for Databricks Pipe Syntax (`|>`) compilation.
- Never commit tokens, JWTs, signed URLs, or workspace hostnames; run the VCR leak scanner whenever updating fixtures.
- Keep `macos-latest` jobs in `.github/workflows/macos-advisory.yml` and `.github/workflows/release-macos.yml` (`schedule` / `workflow_dispatch` only).
