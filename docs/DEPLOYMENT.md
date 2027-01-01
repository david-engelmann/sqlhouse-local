# Deployment & Release Guide — `sqlhouse-local`

This guide covers running `sqlhoused` locally, in containers, in production-like self-hosted environments, and cutting a `v*` release.

> Not affiliated with or endorsed by Databricks.

## 1. Local Binary

```bash
# Install prebuilt binary (after a GitHub Release is published)
cargo binstall sqlhoused

# Or build from source
cargo install --path crates/sqlhoused

# Initialize data directory + sample Delta table & Volume
sqlhoused init --data-dir .sqlhouse-data

# Inspect live Delta versions & volumes
sqlhoused inspect --data-dir .sqlhouse-data

# Serve on loopback (Web Console at http://127.0.0.1:8086/)
sqlhoused serve --bind 127.0.0.1:8086 --data-dir .sqlhouse-data
```

## 2. Docker & Docker Compose

```bash
# Local compose stack with persistent volume and /healthz check
docker compose up --build -d

# Or pull the published GHCR container image (after tagging a release)
docker run --rm -p 127.0.0.1:8086:8086 \
  -v sqlhouse_data:/var/lib/sqlhouse \
  ghcr.io/david-engelmann/sqlhouse-local:latest
```

The container runs as non-root user `sqlhouse` (`uid 10001`), stores all Delta tables, UC Volumes, and `metastore.json` under `/var/lib/sqlhouse`, and exposes port `8086`.

## 3. Environment Variables & Hardening

| Variable | Default | Purpose |
| --- | --- | --- |
| `SQLHOUSE_BIND` | `127.0.0.1:8086` | Listen address (`0.0.0.0:8086` in containers) |
| `SQLHOUSE_DATA_DIR` | `.sqlhouse-data` | Persistent directory for `metastore.json`, Delta tables, and Volumes |
| `SQLHOUSE_WAREHOUSE_ID` | `local-wh-0001` | Default local SQL warehouse ID |
| `SQLHOUSE_PUBLIC_BASE_URL` | `http://<bind>` | Base URL embedded in signed `EXTERNAL_LINKS` download URLs |

Before exposing `sqlhoused` beyond loopback:
- Pass a custom `--config /etc/sqlhouse/sqlhouse.toml` replacing all default dev `client_secret` values and setting a strong 32-byte hex `jwt_secret_hex`.
- Terminate TLS at a reverse proxy (Caddy, nginx, Envoy, or Kubernetes Ingress) and set `SQLHOUSE_PUBLIC_BASE_URL` to the public HTTPS URL.
- Restrict network access to `/metrics` if scraped internally.

## 4. Health Probes & Observability

- **Liveness:** `GET /healthz` -> `200 {"status":"ok"}`
- **Readiness:** `GET /readyz` -> `200 {"status":"ready","catalogs":...}`
- **Metrics:** `GET /metrics` -> Prometheus text exposition (`sqlhouse_statements_total`, `sqlhouse_statements_succeeded_total`, `sqlhouse_statements_failed_total`, `sqlhouse_statements_canceled_total`, `sqlhouse_pipe_queries_lowered_total`, `sqlhouse_auth_failures_total`, `sqlhouse_rbac_denials_total`, `sqlhouse_volume_ops_total`)

## 5. Kubernetes Example

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: sqlhoused
spec:
  serviceName: sqlhoused
  replicas: 1
  selector:
    matchLabels:
      app: sqlhoused
  template:
    metadata:
      labels:
        app: sqlhoused
    spec:
      containers:
        - name: sqlhoused
          image: ghcr.io/david-engelmann/sqlhouse-local:latest
          args: ["serve", "--bind", "0.0.0.0:8086", "--data-dir", "/var/lib/sqlhouse", "--config", "/etc/sqlhouse/sqlhouse.toml"]
          ports:
            - containerPort: 8086
          livenessProbe:
            httpGet: { path: /healthz, port: 8086 }
          readinessProbe:
            httpGet: { path: /readyz, port: 8086 }
          volumeMounts:
            - name: data
              mountPath: /var/lib/sqlhouse
            - name: config
              mountPath: /etc/sqlhouse
              readOnly: true
      volumes:
        - name: config
          secret:
            secretName: sqlhouse-config
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        accessModes: ["ReadWriteOnce"]
        resources:
          requests:
            storage: 5Gi
```

## 6. Cutting a `v0.1.0` Release

The repository is pre-configured with the `crates-io` GitHub Environment and `.github/workflows/release.yml` (Linux binary, crates.io publish via OIDC Trusted Publishing, GHCR container image, GitHub Release):

1. Run `make release-preflight` locally and confirm all checks pass.
2. On [crates.io](https://crates.io), bootstrap the initial `0.1.0` publish (either with a temporary `CRATES_IO_BOOTSTRAP=true` repo variable + `CRATES_IO_BOOTSTRAP_TOKEN` secret in the `crates-io` environment, or by configuring Trusted Publishing for each crate pointing to `david-engelmann/sqlhouse-local` / `release.yml`).
3. Tag and push the release:
   ```bash
   git tag v0.1.0
   git push origin v0.1.0
   ```
4. *(Optional)* Dispatch `.github/workflows/release-macos.yml` with `tag=v0.1.0` to attach `aarch64-apple-darwin` and `x86_64-apple-darwin` binaries to the GitHub Release.
