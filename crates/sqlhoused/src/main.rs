use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use arrow::array::{Float64Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use clap::{Parser, Subcommand};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing_subscriber::EnvFilter;

use sqlhouse_api::{build_router, AppState};
use sqlhouse_catalog::{
    store_save_mode_overwrite, AuthConfig, AuthManager, CatalogStore, CreateVolumeRequest,
};
use sqlhouse_engine::{ChunkStore, SqlEngine};
use sqlhouse_vcr::{replay_fixtures, run_live_capture, CaptureOptions, VcrError};

#[derive(Parser, Debug)]
#[command(
    name = "sqlhoused",
    version,
    about = "Local Databricks SQL Statement Execution API & Unity Catalog Volumes daemon"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Start the local sqlhoused HTTP server.
    Serve {
        #[arg(long, default_value = "127.0.0.1:8086", env = "SQLHOUSE_BIND")]
        bind: String,
        #[arg(long, default_value = ".sqlhouse-data", env = "SQLHOUSE_DATA_DIR")]
        data_dir: PathBuf,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long, default_value = "local-wh-0001", env = "SQLHOUSE_WAREHOUSE_ID")]
        warehouse_id: String,
        #[arg(long, env = "SQLHOUSE_PUBLIC_BASE_URL")]
        public_base_url: Option<String>,
    },
    /// Initialize a local data directory with sample catalog, Delta table, volume, and config.
    Init {
        #[arg(long, default_value = ".sqlhouse-data")]
        data_dir: PathBuf,
        #[arg(long, default_value = "local-wh-0001")]
        warehouse_id: String,
    },
    /// Execute a SQL or Pipe SQL query against a running sqlhoused instance.
    Query {
        #[arg(long, default_value = "http://127.0.0.1:8086")]
        endpoint: String,
        #[arg(long)]
        sql: String,
        #[arg(long, default_value = "local-wh-0001")]
        warehouse_id: String,
        #[arg(long, default_value = "workspace")]
        catalog: String,
        #[arg(long, default_value = "default")]
        schema: String,
        #[arg(long, default_value = "INLINE")]
        disposition: String,
        #[arg(long, default_value = "JSON_ARRAY")]
        format: String,
        #[arg(long = "param")]
        params: Vec<String>,
        #[arg(long, env = "SQLHOUSE_TOKEN")]
        token: Option<String>,
        #[arg(long, default_value = "sqlhouse-admin")]
        client_id: String,
        #[arg(long, default_value = "local-admin-dev-secret")]
        client_secret: String,
    },
    /// Capture minimal scrubbed live Databricks VCR fixtures and immediately drop fixture schema.
    VcrCapture {
        #[arg(long, env = "DATABRICKS_HOST")]
        host: String,
        #[arg(long, env = "DATABRICKS_TOKEN", hide_env_values = true)]
        token: String,
        #[arg(long)]
        warehouse_id: String,
        #[arg(long, default_value = "workspace")]
        catalog: String,
        #[arg(long, default_value = "sqlhouse_vcr_capture")]
        schema: String,
        #[arg(long, default_value = "tests/fixtures/live")]
        out: PathBuf,
    },
    /// Replay committed VCR fixtures for secret leaks and optionally with --strict-diff.
    VcrReplay {
        #[arg(long, default_value = "tests/fixtures/live")]
        fixtures: PathBuf,
        #[arg(long)]
        strict_diff: bool,
    },
    /// Mint a local OAuth 2.0 bearer token from /oidc/v1/token.
    Token {
        #[arg(long, default_value = "http://127.0.0.1:8086")]
        endpoint: String,
        #[arg(long, default_value = "sqlhouse-admin")]
        client_id: String,
        #[arg(long, default_value = "local-admin-dev-secret")]
        client_secret: String,
        #[arg(long)]
        raw: bool,
    },
    /// Inspect local Unity Catalog metadata and live Delta table versions on disk.
    Inspect {
        #[arg(long, default_value = ".sqlhouse-data")]
        data_dir: PathBuf,
        #[arg(long, default_value = "local-wh-0001")]
        warehouse_id: String,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct DaemonConfig {
    #[serde(default)]
    auth: AuthConfig,
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = match Cli::try_parse() {
        Ok(c) => c,
        Err(err) => {
            let _ = err.print();
            return if err.use_stderr() {
                ExitCode::from(2)
            } else {
                ExitCode::SUCCESS
            };
        }
    };

    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(AppExit::Vcr(msg)) => {
            eprintln!("error: {msg}");
            ExitCode::from(3)
        }
        Err(AppExit::Usage(msg)) => {
            eprintln!("usage error: {msg}");
            ExitCode::from(2)
        }
        Err(AppExit::Runtime(msg)) => {
            eprintln!("error: {msg}");
            ExitCode::from(1)
        }
    }
}

enum AppExit {
    Runtime(String),
    Usage(String),
    Vcr(String),
}

async fn run(cli: Cli) -> Result<(), AppExit> {
    match cli.command {
        Commands::Serve {
            bind,
            data_dir,
            config,
            warehouse_id,
            public_base_url,
        } => {
            let addr: SocketAddr = bind
                .parse()
                .map_err(|e| AppExit::Usage(format!("invalid --bind address '{bind}': {e}")))?;
            let cfg_path = config.unwrap_or_else(|| data_dir.join("config.toml"));
            let daemon_cfg = load_config(&cfg_path)?;
            let catalog = CatalogStore::open(&data_dir, &warehouse_id)
                .await
                .map_err(|e| AppExit::Runtime(e.to_string()))?;
            let auth =
                AuthManager::new(daemon_cfg.auth).map_err(|e| AppExit::Runtime(e.to_string()))?;
            let chunks = ChunkStore::new(None, None, None);
            let base_url = public_base_url.unwrap_or_else(|| format!("http://{addr}"));
            let engine = SqlEngine::new(catalog.clone(), chunks, base_url);
            let app = build_router(AppState::new(catalog, engine, auth));

            let listener = tokio::net::TcpListener::bind(addr)
                .await
                .map_err(|e| AppExit::Runtime(format!("failed to bind {addr}: {e}")))?;
            tracing::info!(%addr, warehouse_id = %warehouse_id, "sqlhoused listening");
            axum::serve(listener, app)
                .with_graceful_shutdown(shutdown_signal())
                .await
                .map_err(|e| AppExit::Runtime(format!("server error: {e}")))?;
            Ok(())
        }
        Commands::Init {
            data_dir,
            warehouse_id,
        } => {
            let catalog = CatalogStore::open(&data_dir, &warehouse_id)
                .await
                .map_err(|e| AppExit::Runtime(e.to_string()))?;
            let cfg_path = data_dir.join("config.toml");
            if !cfg_path.exists() {
                let raw = toml::to_string_pretty(&DaemonConfig::default())
                    .map_err(|e| AppExit::Runtime(e.to_string()))?;
                tokio::fs::write(&cfg_path, raw)
                    .await
                    .map_err(|e| AppExit::Runtime(e.to_string()))?;
            }

            // Seed sample Delta table `workspace.default.sample_events` and volume `workspace.default.sample_vol`.
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("name", DataType::Utf8, false),
                Field::new("score", DataType::Float64, false),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int64Array::from(vec![1, 2, 3])),
                    Arc::new(StringArray::from(vec!["alpha", "beta", "gamma"])),
                    Arc::new(Float64Array::from(vec![10.5, 20.0, 30.25])),
                ],
            )
            .map_err(|e| AppExit::Runtime(e.to_string()))?;
            catalog
                .write_delta_table(
                    "workspace",
                    "default",
                    "sample_events",
                    vec![batch],
                    store_save_mode_overwrite(),
                    "sqlhouse-init",
                )
                .await
                .map_err(|e| AppExit::Runtime(e.to_string()))?;

            if catalog
                .get_volume("workspace.default.sample_vol")
                .await
                .is_err()
            {
                let _ = catalog
                    .create_volume(
                        CreateVolumeRequest {
                            name: "sample_vol".to_string(),
                            catalog_name: "workspace".to_string(),
                            schema_name: "default".to_string(),
                            volume_type: Some("MANAGED".to_string()),
                            storage_location: None,
                            comment: Some("Sample local UC Volume".to_string()),
                        },
                        "sqlhouse-init",
                    )
                    .await
                    .map_err(|e| AppExit::Runtime(e.to_string()))?;
            }

            println!(
                "Initialized sqlhouse-local at {} (warehouse: {warehouse_id})",
                data_dir.display()
            );
            Ok(())
        }
        Commands::Query {
            endpoint,
            sql,
            warehouse_id,
            catalog,
            schema,
            disposition,
            format,
            params,
            token,
            client_id,
            client_secret,
        } => {
            let client = reqwest::Client::new();
            let base = endpoint.trim_end_matches('/');
            let bearer = match token {
                Some(t) => t,
                None => {
                    let resp = client
                        .post(format!("{base}/oidc/v1/token"))
                        .form(&[
                            ("grant_type", "client_credentials"),
                            ("client_id", &client_id),
                            ("client_secret", &client_secret),
                        ])
                        .send()
                        .await
                        .map_err(|e| AppExit::Runtime(e.to_string()))?;
                    if !resp.status().is_success() {
                        return Err(AppExit::Runtime(format!(
                            "token exchange failed with HTTP {}",
                            resp.status()
                        )));
                    }
                    let tok: Value = resp
                        .json()
                        .await
                        .map_err(|e| AppExit::Runtime(e.to_string()))?;
                    tok.get("access_token")
                        .and_then(Value::as_str)
                        .ok_or_else(|| AppExit::Runtime("missing access_token in response".into()))?
                        .to_string()
                }
            };

            let mut parsed_params = Vec::new();
            for p in params {
                let Some((k, v)) = p.split_once('=') else {
                    return Err(AppExit::Usage(format!(
                        "invalid --param '{p}', expected key=value"
                    )));
                };
                parsed_params.push(json!({ "name": k, "value": v, "type": "STRING" }));
            }

            let resp = client
                .post(format!("{base}/api/2.0/sql/statements"))
                .bearer_auth(&bearer)
                .json(&json!({
                    "statement": sql,
                    "warehouse_id": warehouse_id,
                    "catalog": catalog,
                    "schema": schema,
                    "disposition": disposition,
                    "format": format,
                    "parameters": parsed_params,
                    "wait_timeout": "30s"
                }))
                .send()
                .await
                .map_err(|e| AppExit::Runtime(e.to_string()))?;
            let status = resp.status();
            let val: Value = resp
                .json()
                .await
                .map_err(|e| AppExit::Runtime(e.to_string()))?;
            println!(
                "{}",
                serde_json::to_string_pretty(&val).map_err(|e| AppExit::Runtime(e.to_string()))?
            );
            if !status.is_success() {
                return Err(AppExit::Runtime(format!("query failed with HTTP {status}")));
            }
            Ok(())
        }
        Commands::VcrCapture {
            host,
            token,
            warehouse_id,
            catalog,
            schema,
            out,
        } => {
            let report = run_live_capture(&CaptureOptions {
                host,
                token,
                warehouse_id,
                catalog,
                schema,
                out_dir: out,
            })
            .await
            .map_err(|e| match e {
                VcrError::LeakAuditFailed(_) | VcrError::StrictDiffFailed(_) => {
                    AppExit::Vcr(e.to_string())
                }
                other => AppExit::Runtime(other.to_string()),
            })?;
            println!(
                "Captured {} scrubbed cases to {} (schema_dropped={}, schema_verified_absent={})",
                report.cases_captured,
                report.cassette_path.display(),
                report.schema_dropped,
                report.schema_verified_absent
            );
            if !report.schema_dropped || !report.schema_verified_absent {
                return Err(AppExit::Runtime(
                    "fixture schema cleanup could not be verified absent".to_string(),
                ));
            }
            Ok(())
        }
        Commands::VcrReplay {
            fixtures,
            strict_diff,
        } => {
            let count = replay_fixtures(&fixtures, strict_diff)
                .await
                .map_err(|e| AppExit::Vcr(e.to_string()))?;
            println!("VCR replay clean across {count} case(s) (strict_diff={strict_diff}).");
            Ok(())
        }
        Commands::Token {
            endpoint,
            client_id,
            client_secret,
            raw,
        } => {
            let client = reqwest::Client::new();
            let base = endpoint.trim_end_matches('/');
            let resp = client
                .post(format!("{base}/oidc/v1/token"))
                .form(&[
                    ("grant_type", "client_credentials"),
                    ("client_id", &client_id),
                    ("client_secret", &client_secret),
                ])
                .send()
                .await
                .map_err(|e| AppExit::Runtime(e.to_string()))?;
            if !resp.status().is_success() {
                return Err(AppExit::Runtime(format!(
                    "token exchange failed with HTTP {}",
                    resp.status()
                )));
            }
            let tok: Value = resp
                .json()
                .await
                .map_err(|e| AppExit::Runtime(e.to_string()))?;
            if raw {
                let access = tok
                    .get("access_token")
                    .and_then(Value::as_str)
                    .ok_or_else(|| AppExit::Runtime("missing access_token in response".into()))?;
                println!("{access}");
            } else {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&tok)
                        .map_err(|e| AppExit::Runtime(e.to_string()))?
                );
            }
            Ok(())
        }
        Commands::Inspect {
            data_dir,
            warehouse_id,
            json: as_json,
        } => {
            let catalog = CatalogStore::open(&data_dir, &warehouse_id)
                .await
                .map_err(|e| AppExit::Runtime(e.to_string()))?;
            let catalogs = catalog.list_catalogs().await;
            let mut summary = Vec::new();
            for cat in &catalogs {
                let schemas = catalog
                    .list_schemas(&cat.name)
                    .await
                    .map_err(|e| AppExit::Runtime(e.to_string()))?;
                let mut schema_entries = Vec::new();
                for sch in &schemas {
                    let tables = catalog
                        .list_tables(&cat.name, &sch.name)
                        .await
                        .map_err(|e| AppExit::Runtime(e.to_string()))?;
                    let mut table_entries = Vec::new();
                    for tbl in &tables {
                        let version = catalog
                            .open_delta_table(&tbl.full_name)
                            .await
                            .ok()
                            .and_then(|dt| dt.version());
                        table_entries.push(json!({
                            "full_name": tbl.full_name,
                            "format": tbl.data_source_format,
                            "delta_version": version,
                            "columns": tbl.columns.len(),
                        }));
                    }
                    let volumes = catalog
                        .list_volumes(&cat.name, &sch.name)
                        .await
                        .map_err(|e| AppExit::Runtime(e.to_string()))?;
                    let volume_names: Vec<String> =
                        volumes.iter().map(|v| v.full_name.clone()).collect();
                    schema_entries.push(json!({
                        "full_name": sch.full_name,
                        "tables": table_entries,
                        "volumes": volume_names,
                    }));
                }
                summary.push(json!({
                    "name": cat.name,
                    "schemas": schema_entries,
                }));
            }
            let report = json!({
                "data_dir": data_dir.display().to_string(),
                "catalogs": summary,
            });
            if as_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report)
                        .map_err(|e| AppExit::Runtime(e.to_string()))?
                );
            } else {
                println!("Catalog store: {}", data_dir.display());
                for cat in summary {
                    println!("  catalog: {}", cat["name"].as_str().unwrap_or(""));
                    if let Some(schemas) = cat["schemas"].as_array() {
                        for sch in schemas {
                            println!("    schema: {}", sch["full_name"].as_str().unwrap_or(""));
                            if let Some(tables) = sch["tables"].as_array() {
                                for tbl in tables {
                                    let ver = tbl["delta_version"]
                                        .as_i64()
                                        .map(|v| format!("v{v}"))
                                        .unwrap_or_else(|| "uninitialized".to_string());
                                    println!(
                                        "      table: {} (DELTA, {ver}, {} cols)",
                                        tbl["full_name"].as_str().unwrap_or(""),
                                        tbl["columns"].as_u64().unwrap_or(0)
                                    );
                                }
                            }
                            if let Some(vols) = sch["volumes"].as_array() {
                                for vol in vols {
                                    println!("      volume: {}", vol.as_str().unwrap_or(""));
                                }
                            }
                        }
                    }
                }
            }
            Ok(())
        }
    }
}

fn load_config(path: &PathBuf) -> Result<DaemonConfig, AppExit> {
    if !path.exists() {
        return Ok(DaemonConfig::default());
    }
    let raw = std::fs::read_to_string(path).map_err(|e| AppExit::Runtime(e.to_string()))?;
    toml::from_str(&raw).map_err(|e| AppExit::Runtime(format!("invalid config file: {e}")))
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    tracing::info!("shutdown signal received");
}
