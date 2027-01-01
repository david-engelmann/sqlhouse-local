FROM rust:1-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    cmake \
    pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY Cargo.toml Cargo.lock rust-toolchain.toml README.md LICENSE ./
COPY crates ./crates
COPY tests ./tests

RUN cargo build --release --locked --bin sqlhoused

FROM debian:bookworm-slim AS runtime

LABEL org.opencontainers.image.title="sqlhoused" \
      org.opencontainers.image.description="Local wire-compatible Databricks SQL Statement Execution API & Unity Catalog Volumes daemon powered by DataFusion, delta-rs, and pipesql-core." \
      org.opencontainers.image.url="https://github.com/david-engelmann/sqlhouse-local" \
      org.opencontainers.image.source="https://github.com/david-engelmann/sqlhouse-local" \
      org.opencontainers.image.licenses="MIT"

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -m -u 10001 sqlhouse

WORKDIR /app
COPY --from=builder /app/target/release/sqlhoused /usr/local/bin/sqlhoused

RUN mkdir -p /var/lib/sqlhouse && chown -R sqlhouse:sqlhouse /app /var/lib/sqlhouse

USER sqlhouse
ENV SQLHOUSE_DATA_DIR=/var/lib/sqlhouse \
    SQLHOUSE_BIND=0.0.0.0:8086
VOLUME ["/var/lib/sqlhouse"]
EXPOSE 8086

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD curl -sf http://127.0.0.1:8086/healthz || exit 1

ENTRYPOINT ["sqlhoused"]
CMD ["serve", "--bind", "0.0.0.0:8086", "--data-dir", "/var/lib/sqlhouse"]
