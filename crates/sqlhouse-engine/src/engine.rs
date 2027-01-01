use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::catalog::{CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::common::TableReference;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionConfig;
use serde::{Deserialize, Serialize};
use tokio::sync::{RwLock, Semaphore};
use tokio_util::sync::CancellationToken;

use sqlhouse_catalog::{AuthManager, CatalogStore, Principal, Privilege};

use crate::chunks::ChunkStore;
use crate::error::{EngineError, ServiceError};
use crate::format::{
    arrow_schema_to_manifest, batches_to_arrow_stream, batches_to_csv, batches_to_json_array,
    ManifestSchema,
};
use crate::params::{bind_parameters, StatementParameter};
use crate::pipe::lower_if_pipe_sql;

const DEFAULT_MAX_CONCURRENCY: usize = 8;
const DEFAULT_MAX_STATEMENTS: usize = 512;
const DEFAULT_CHUNK_ROWS: usize = 1000;

/// Statement execution state matching Databricks SQL Statement Execution API.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum StatementState {
    Pending,
    Running,
    Succeeded,
    Failed,
    Canceled,
    Closed,
}

/// Request payload for `POST /api/2.0/sql/statements`.
#[derive(Debug, Clone, Deserialize)]
pub struct ExecuteStatementRequest {
    pub statement: String,
    pub warehouse_id: String,
    #[serde(default)]
    pub catalog: Option<String>,
    #[serde(default)]
    pub schema: Option<String>,
    #[serde(default)]
    pub parameters: Vec<StatementParameter>,
    #[serde(default)]
    pub wait_timeout: Option<String>,
    #[serde(default)]
    pub on_wait_timeout: Option<String>,
    #[serde(default)]
    pub disposition: Option<String>,
    #[serde(default)]
    pub format: Option<String>,
    #[serde(default)]
    pub row_limit: Option<usize>,
    #[serde(default)]
    pub byte_limit: Option<usize>,
}

/// Statement status object.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatementStatus {
    pub state: StatementState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sql_state: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ServiceError>,
}

/// Manifest chunk descriptor.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestChunk {
    pub chunk_index: usize,
    pub row_offset: usize,
    pub row_count: usize,
    pub byte_count: usize,
}

/// Statement result manifest object.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatementManifest {
    pub format: String,
    pub schema: ManifestSchema,
    pub total_chunk_count: usize,
    pub chunks: Vec<ManifestChunk>,
    pub total_row_count: usize,
    pub total_byte_count: usize,
    pub truncated: bool,
}

/// External link object returned for `EXTERNAL_LINKS` chunks.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExternalLink {
    pub chunk_index: usize,
    pub internal_link: String,
    pub external_link: String,
    pub expiration: String,
    pub byte_count: usize,
    pub row_count: usize,
    pub row_offset: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_chunk_index: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_chunk_internal_link: Option<String>,
}

/// Statement result data object.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatementResultData {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chunk_index: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_offset: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub byte_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_array: Option<Vec<Vec<Option<String>>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub external_links: Option<Vec<ExternalLink>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_chunk_index: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_chunk_internal_link: Option<String>,
}

/// Full response payload for `POST /api/2.0/sql/statements` and `GET /api/2.0/sql/statements/{id}`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatementResponse {
    pub statement_id: String,
    pub status: StatementStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub manifest: Option<StatementManifest>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<StatementResultData>,
}

/// Basic runtime counters exposed via `/metrics`.
#[derive(Default)]
pub struct EngineMetrics {
    pub statements_total: AtomicU64,
    pub statements_succeeded: AtomicU64,
    pub statements_failed: AtomicU64,
    pub statements_canceled: AtomicU64,
    pub pipe_queries_lowered: AtomicU64,
}

#[derive(Clone)]
struct StatementRecord {
    owner: String,
    response: StatementResponse,
    cancel_token: CancellationToken,
    done_notify: Arc<tokio::sync::Notify>,
}

/// Local SQL execution engine backed by Apache DataFusion, `delta-rs`, and `pipesql-core`.
#[derive(Clone)]
pub struct SqlEngine {
    catalog: CatalogStore,
    chunks: ChunkStore,
    public_base_url: String,
    semaphore: Arc<Semaphore>,
    statements: Arc<RwLock<HashMap<String, StatementRecord>>>,
    statement_order: Arc<RwLock<VecDeque<String>>>,
    max_statements: usize,
    chunk_rows: usize,
    metrics: Arc<EngineMetrics>,
}

impl SqlEngine {
    pub fn new(
        catalog: CatalogStore,
        chunks: ChunkStore,
        public_base_url: impl Into<String>,
    ) -> Self {
        Self {
            catalog,
            chunks,
            public_base_url: public_base_url.into().trim_end_matches('/').to_string(),
            semaphore: Arc::new(Semaphore::new(DEFAULT_MAX_CONCURRENCY)),
            statements: Arc::new(RwLock::new(HashMap::new())),
            statement_order: Arc::new(RwLock::new(VecDeque::new())),
            max_statements: DEFAULT_MAX_STATEMENTS,
            chunk_rows: DEFAULT_CHUNK_ROWS,
            metrics: Arc::new(EngineMetrics::default()),
        }
    }

    pub fn metrics(&self) -> &EngineMetrics {
        &self.metrics
    }

    pub fn chunks(&self) -> &ChunkStore {
        &self.chunks
    }

    /// Execute a SQL statement asynchronously with `wait_timeout` and `on_wait_timeout` support.
    pub async fn execute_statement(
        &self,
        principal: &Principal,
        req: ExecuteStatementRequest,
    ) -> Result<StatementResponse, EngineError> {
        let _wh = self
            .catalog
            .get_warehouse(&req.warehouse_id)
            .await
            .map_err(|_| {
                EngineError::NotFound(format!("SQL warehouse '{}' not found.", req.warehouse_id))
            })?;

        let disposition = req
            .disposition
            .as_deref()
            .unwrap_or("INLINE")
            .to_ascii_uppercase();
        if disposition != "INLINE" && disposition != "EXTERNAL_LINKS" {
            return Err(EngineError::InvalidRequest(format!(
                "unsupported disposition: {disposition}"
            )));
        }

        let format = req
            .format
            .as_deref()
            .unwrap_or("JSON_ARRAY")
            .to_ascii_uppercase();
        if format != "JSON_ARRAY" && format != "ARROW_STREAM" && format != "CSV" {
            return Err(EngineError::InvalidRequest(format!(
                "unsupported format: {format}"
            )));
        }
        if disposition == "INLINE" && format == "ARROW_STREAM" {
            return Err(EngineError::InvalidRequest(
                "ARROW_STREAM format requires EXTERNAL_LINKS disposition".to_string(),
            ));
        }

        let wait_timeout = parse_wait_timeout(req.wait_timeout.as_deref())?;
        let on_wait_timeout = req
            .on_wait_timeout
            .as_deref()
            .unwrap_or("CONTINUE")
            .to_ascii_uppercase();
        if on_wait_timeout != "CONTINUE" && on_wait_timeout != "CANCEL" {
            return Err(EngineError::InvalidRequest(format!(
                "unsupported on_wait_timeout: {on_wait_timeout}"
            )));
        }

        let default_catalog = req.catalog.as_deref().unwrap_or("workspace").to_string();
        let default_schema = req.schema.as_deref().unwrap_or("default").to_string();

        // Enforce base catalog/schema access before touching tables or storage.
        AuthManager::require_privilege(principal, Privilege::UseCatalog, &default_catalog)
            .map_err(|e| EngineError::PermissionDenied(e.to_string()))?;
        AuthManager::require_privilege(
            principal,
            Privilege::UseSchema,
            &format!("{default_catalog}.{default_schema}"),
        )
        .map_err(|e| EngineError::PermissionDenied(e.to_string()))?;

        let statement_id = uuid::Uuid::new_v4().to_string();
        let cancel_token = CancellationToken::new();
        let done_notify = Arc::new(tokio::sync::Notify::new());

        let initial = StatementResponse {
            statement_id: statement_id.clone(),
            status: StatementStatus {
                state: StatementState::Pending,
                sql_state: None,
                error: None,
            },
            manifest: None,
            result: None,
        };

        self.insert_statement(StatementRecord {
            owner: principal.client_id.clone(),
            response: initial.clone(),
            cancel_token: cancel_token.clone(),
            done_notify: done_notify.clone(),
        })
        .await;
        self.metrics
            .statements_total
            .fetch_add(1, Ordering::Relaxed);

        let engine = self.clone();
        let principal_owned = principal.clone();
        let stmt_id_task = statement_id.clone();
        let cancel_task = cancel_token.clone();
        let notify_task = done_notify.clone();

        tokio::spawn(async move {
            let permit = match engine.semaphore.clone().try_acquire_owned() {
                Ok(p) => p,
                Err(_) => match engine.semaphore.clone().acquire_owned().await {
                    Ok(p) => p,
                    Err(_) => return,
                },
            };

            if cancel_task.is_cancelled() {
                engine
                    .update_state(
                        &stmt_id_task,
                        StatementState::Canceled,
                        None,
                        None,
                        None,
                        None,
                    )
                    .await;
                engine
                    .metrics
                    .statements_canceled
                    .fetch_add(1, Ordering::Relaxed);
                notify_task.notify_waiters();
                return;
            }

            engine
                .update_state(
                    &stmt_id_task,
                    StatementState::Running,
                    None,
                    None,
                    None,
                    None,
                )
                .await;

            let exec_fut = engine.run_statement_inner(
                &stmt_id_task,
                &principal_owned,
                &req,
                &default_catalog,
                &default_schema,
                &disposition,
                &format,
            );

            let outcome = tokio::select! {
                _ = cancel_task.cancelled() => {
                    Err(EngineError::InvalidRequest("Statement canceled.".to_string()))
                }
                res = exec_fut => res,
            };

            drop(permit);

            if cancel_task.is_cancelled() {
                engine
                    .update_state(
                        &stmt_id_task,
                        StatementState::Canceled,
                        None,
                        None,
                        None,
                        None,
                    )
                    .await;
                engine
                    .metrics
                    .statements_canceled
                    .fetch_add(1, Ordering::Relaxed);
            } else {
                match outcome {
                    Ok((manifest, result)) => {
                        engine
                            .update_state(
                                &stmt_id_task,
                                StatementState::Succeeded,
                                None,
                                None,
                                Some(manifest),
                                Some(result),
                            )
                            .await;
                        engine
                            .metrics
                            .statements_succeeded
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    Err(err) => {
                        engine
                            .update_state(
                                &stmt_id_task,
                                StatementState::Failed,
                                err.sql_state().map(str::to_string),
                                Some(err.to_service_error()),
                                None,
                                None,
                            )
                            .await;
                        engine
                            .metrics
                            .statements_failed
                            .fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            notify_task.notify_waiters();
        });

        if wait_timeout.is_zero() {
            return self.get_statement_unchecked(&statement_id).await;
        }

        let waited = tokio::time::timeout(wait_timeout, done_notify.notified()).await;
        if waited.is_err() && on_wait_timeout == "CANCEL" {
            let _ = self.cancel_statement(principal, &statement_id).await;
        }

        self.get_statement_unchecked(&statement_id).await
    }

    /// Fetch statement status and inline/first-chunk result by ID.
    pub async fn get_statement(
        &self,
        principal: &Principal,
        statement_id: &str,
    ) -> Result<StatementResponse, EngineError> {
        let rec = self
            .statements
            .read()
            .await
            .get(statement_id)
            .cloned()
            .ok_or_else(|| {
                EngineError::StatementNotFound(format!("Statement not found: {statement_id}"))
            })?;
        if !principal.is_admin && rec.owner != principal.client_id {
            return Err(EngineError::PermissionDenied(
                "User does not have access to this statement.".to_string(),
            ));
        }
        Ok(rec.response)
    }

    async fn get_statement_unchecked(
        &self,
        statement_id: &str,
    ) -> Result<StatementResponse, EngineError> {
        self.statements
            .read()
            .await
            .get(statement_id)
            .map(|r| r.response.clone())
            .ok_or_else(|| {
                EngineError::StatementNotFound(format!("Statement not found: {statement_id}"))
            })
    }

    /// Fetch a specific `EXTERNAL_LINKS` result chunk with a refreshed signed local download URL.
    pub async fn get_statement_chunk(
        &self,
        principal: &Principal,
        statement_id: &str,
        chunk_index: usize,
    ) -> Result<StatementResultData, EngineError> {
        let stmt = self.get_statement(principal, statement_id).await?;
        let total = stmt
            .manifest
            .as_ref()
            .map(|m| m.total_chunk_count)
            .unwrap_or(0);
        if chunk_index >= total {
            return Err(EngineError::ChunkNotFound(format!(
                "chunk index {chunk_index} out of range for statement {statement_id}"
            )));
        }
        let (stored, token) = self.chunks.refresh_link(statement_id, chunk_index).await?;
        let next_chunk_index = (chunk_index + 1 < total).then_some(chunk_index + 1);
        let next_chunk_internal_link = next_chunk_index
            .map(|idx| format!("/api/2.0/sql/statements/{statement_id}/result/chunks/{idx}"));
        let link = ExternalLink {
            chunk_index,
            internal_link: format!(
                "/api/2.0/sql/statements/{statement_id}/result/chunks/{chunk_index}"
            ),
            external_link: format!("{}/_sqlhouse/chunks/{token}", self.public_base_url),
            expiration: stored.expires_at.to_rfc3339(),
            byte_count: stored.byte_count,
            row_count: stored.row_count,
            row_offset: stored.row_offset,
            next_chunk_index,
            next_chunk_internal_link: next_chunk_internal_link.clone(),
        };
        Ok(StatementResultData {
            chunk_index: Some(chunk_index),
            row_offset: Some(stored.row_offset),
            row_count: Some(stored.row_count),
            byte_count: Some(stored.byte_count),
            data_array: None,
            external_links: Some(vec![link]),
            next_chunk_index,
            next_chunk_internal_link,
        })
    }

    /// Cancel a running or pending statement.
    pub async fn cancel_statement(
        &self,
        principal: &Principal,
        statement_id: &str,
    ) -> Result<(), EngineError> {
        let rec = {
            let mut st = self.statements.write().await;
            let rec = st.get_mut(statement_id).ok_or_else(|| {
                EngineError::StatementNotFound(format!("Statement not found: {statement_id}"))
            })?;
            if !principal.is_admin && rec.owner != principal.client_id {
                return Err(EngineError::PermissionDenied(
                    "User does not have access to this statement.".to_string(),
                ));
            }
            rec.cancel_token.cancel();
            if matches!(
                rec.response.status.state,
                StatementState::Pending | StatementState::Running
            ) {
                rec.response.status = StatementStatus {
                    state: StatementState::Canceled,
                    sql_state: None,
                    error: None,
                };
            }
            rec.done_notify.clone()
        };
        rec.notify_waiters();
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_statement_inner(
        &self,
        statement_id: &str,
        principal: &Principal,
        req: &ExecuteStatementRequest,
        default_catalog: &str,
        default_schema: &str,
        disposition: &str,
        format: &str,
    ) -> Result<(StatementManifest, StatementResultData), EngineError> {
        let trimmed = req.statement.trim().trim_end_matches(';');
        if trimmed.is_empty() {
            return Err(EngineError::syntax("SQL statement must not be empty"));
        }

        // Fast-path metadata SHOW commands with RBAC filtering.
        if let Some(batch) = self
            .try_handle_show(trimmed, default_catalog, default_schema, principal)
            .await?
        {
            return self
                .package_results(
                    statement_id,
                    batch.schema(),
                    vec![batch],
                    disposition,
                    format,
                    req.row_limit,
                    req.byte_limit,
                )
                .await;
        }

        // Collect table column schemas for Pipe SQL PIVOT lowering.
        let mut schemas_map = BTreeMap::new();
        let all_tables = self.catalog.list_all_tables().await;
        for t in &all_tables {
            let cols: Vec<String> = t.columns.iter().map(|c| c.name.clone()).collect();
            schemas_map.insert(t.name.clone(), cols.clone());
            schemas_map.insert(t.full_name.clone(), cols);
        }

        // Lower Databricks Pipe Syntax (`|>`) via `pipesql-core`.
        let (sql_after_pipe, was_pipe) = lower_if_pipe_sql(trimmed, &schemas_map)?;
        if was_pipe {
            self.metrics
                .pipe_queries_lowered
                .fetch_add(1, Ordering::Relaxed);
        }

        // Bind named parameters (`:name` -> `$name`).
        let (bound_sql, param_values) = bind_parameters(&sql_after_pipe, &req.parameters)?;

        // Build DataFusion SessionContext populated with real Delta tables from CatalogStore.
        let ctx = self
            .build_session_context(default_catalog, default_schema, &all_tables)
            .await?;

        let df = ctx
            .sql(&bound_sql)
            .await
            .map_err(|e| map_datafusion_error(&e.to_string()))?;

        // Enforce table-level SELECT RBAC on the resolved LogicalPlan BEFORE execution.
        enforce_plan_rbac(
            df.logical_plan(),
            principal,
            default_catalog,
            default_schema,
        )?;

        let df = df
            .with_param_values(param_values)
            .map_err(|e| EngineError::InvalidRequest(format!("parameter binding failed: {e}")))?;

        let schema = df.schema().as_arrow().clone();
        let schema_ref = Arc::new(schema);
        let batches = df
            .collect()
            .await
            .map_err(|e| map_datafusion_error(&e.to_string()))?;

        self.package_results(
            statement_id,
            schema_ref,
            batches,
            disposition,
            format,
            req.row_limit,
            req.byte_limit,
        )
        .await
    }

    async fn build_session_context(
        &self,
        default_catalog: &str,
        default_schema: &str,
        tables: &[sqlhouse_catalog::TableInfo],
    ) -> Result<SessionContext, EngineError> {
        let cfg = SessionConfig::new()
            .with_default_catalog_and_schema(default_catalog, default_schema)
            .with_information_schema(true);
        let ctx = SessionContext::new_with_config(cfg);

        // Register all catalogs/schemas present in CatalogStore.
        for cat in self.catalog.list_catalogs().await {
            let cat_provider = Arc::new(MemoryCatalogProvider::new());
            if let Ok(schemas) = self.catalog.list_schemas(&cat.name).await {
                for sch in schemas {
                    let sch_provider = Arc::new(MemorySchemaProvider::new());
                    let _ = cat_provider.register_schema(&sch.name, sch_provider);
                }
            }
            ctx.register_catalog(&cat.name, cat_provider);
        }

        // Register every Delta table via delta-rs TableProvider.
        for tbl in tables {
            let delta_table = self.catalog.open_delta_table(&tbl.full_name).await?;
            let state = ctx.state();
            delta_table
                .update_datafusion_session(&state)
                .map_err(|e| EngineError::Execution(format!("delta session setup failed: {e}")))?;
            let provider = delta_table.table_provider().await.map_err(|e| {
                EngineError::Execution(format!(
                    "failed to build table provider for '{}': {e}",
                    tbl.full_name
                ))
            })?;
            let tref = TableReference::full(
                tbl.catalog_name.as_str(),
                tbl.schema_name.as_str(),
                tbl.name.as_str(),
            );
            ctx.register_table(tref, provider).map_err(|e| {
                EngineError::Execution(format!("failed to register table '{}': {e}", tbl.full_name))
            })?;
        }

        Ok(ctx)
    }

    async fn try_handle_show(
        &self,
        sql: &str,
        default_catalog: &str,
        default_schema: &str,
        principal: &Principal,
    ) -> Result<Option<RecordBatch>, EngineError> {
        let upper = sql.to_ascii_uppercase();
        if upper == "SHOW CATALOGS" {
            let names: Vec<String> = self
                .catalog
                .list_catalogs()
                .await
                .into_iter()
                .filter(|c| AuthManager::has_privilege(principal, Privilege::UseCatalog, &c.name))
                .map(|c| c.name)
                .collect();
            let schema = Arc::new(Schema::new(vec![Field::new(
                "catalog",
                DataType::Utf8,
                false,
            )]));
            let batch = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(names))])
                .map_err(|e| EngineError::Execution(e.to_string()))?;
            return Ok(Some(batch));
        }
        if upper == "SHOW SCHEMAS" || upper.starts_with("SHOW SCHEMAS IN ") {
            let cat = if upper.starts_with("SHOW SCHEMAS IN ") {
                sql[16..].trim().trim_matches('`').to_string()
            } else {
                default_catalog.to_string()
            };
            let names: Vec<String> = self
                .catalog
                .list_schemas(&cat)
                .await?
                .into_iter()
                .filter(|s| {
                    AuthManager::has_privilege(principal, Privilege::UseSchema, &s.full_name)
                })
                .map(|s| s.name)
                .collect();
            let schema = Arc::new(Schema::new(vec![Field::new(
                "databaseName",
                DataType::Utf8,
                false,
            )]));
            let batch = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(names))])
                .map_err(|e| EngineError::Execution(e.to_string()))?;
            return Ok(Some(batch));
        }
        if upper == "SHOW TABLES" {
            let tables = self
                .catalog
                .list_tables(default_catalog, default_schema)
                .await?;
            let schema_col: Vec<String> = tables.iter().map(|t| t.schema_name.clone()).collect();
            let name_col: Vec<String> = tables.iter().map(|t| t.name.clone()).collect();
            let schema = Arc::new(Schema::new(vec![
                Field::new("database", DataType::Utf8, false),
                Field::new("tableName", DataType::Utf8, false),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(schema_col)),
                    Arc::new(StringArray::from(name_col)),
                ],
            )
            .map_err(|e| EngineError::Execution(e.to_string()))?;
            return Ok(Some(batch));
        }
        Ok(None)
    }

    #[allow(clippy::too_many_arguments)]
    async fn package_results(
        &self,
        statement_id: &str,
        schema: Arc<Schema>,
        batches: Vec<RecordBatch>,
        disposition: &str,
        format: &str,
        row_limit: Option<usize>,
        byte_limit: Option<usize>,
    ) -> Result<(StatementManifest, StatementResultData), EngineError> {
        let manifest_schema = arrow_schema_to_manifest(&schema);

        if disposition == "INLINE" {
            let (rows, truncated, total_bytes) =
                batches_to_json_array(&batches, row_limit, byte_limit)?;
            let row_count = rows.len();
            let data_array = if format == "CSV" {
                let csv_bytes = batches_to_csv(&batches, true)?;
                let csv_str = String::from_utf8_lossy(&csv_bytes).to_string();
                vec![vec![Some(csv_str)]]
            } else {
                rows
            };
            let manifest = StatementManifest {
                format: format.to_string(),
                schema: manifest_schema,
                total_chunk_count: 1,
                chunks: vec![ManifestChunk {
                    chunk_index: 0,
                    row_offset: 0,
                    row_count,
                    byte_count: total_bytes,
                }],
                total_row_count: row_count,
                total_byte_count: total_bytes,
                truncated,
            };
            let result = StatementResultData {
                chunk_index: Some(0),
                row_offset: Some(0),
                row_count: Some(row_count),
                byte_count: None,
                data_array: Some(data_array),
                external_links: None,
                next_chunk_index: None,
                next_chunk_internal_link: None,
            };
            return Ok((manifest, result));
        }

        // EXTERNAL_LINKS: chunk rows and persist signed chunks.
        let (limited_batches, truncated) = apply_row_limit(batches, row_limit);
        let chunk_groups = split_into_chunk_groups(limited_batches, self.chunk_rows);
        let mut manifest_chunks = Vec::new();
        let mut external_links = Vec::new();
        let mut total_rows = 0usize;
        let mut total_bytes = 0usize;
        let total_chunk_count = chunk_groups.len().max(1);

        let groups = if chunk_groups.is_empty() {
            vec![Vec::new()]
        } else {
            chunk_groups
        };

        for (idx, group) in groups.into_iter().enumerate() {
            let row_count: usize = group.iter().map(|b| b.num_rows()).sum();
            let (payload, content_type) = match format {
                "ARROW_STREAM" => (
                    batches_to_arrow_stream(&schema, &group)?,
                    "application/vnd.apache.arrow.stream",
                ),
                "CSV" => (batches_to_csv(&group, idx == 0)?, "text/csv; charset=utf-8"),
                _ => {
                    let (rows, _, _) = batches_to_json_array(&group, None, None)?;
                    let bytes = serde_json::to_vec(&rows)
                        .map_err(|e| EngineError::Execution(format!("json encode failed: {e}")))?;
                    (bytes, "application/json")
                }
            };
            let row_offset = total_rows;
            let (stored, token) = self
                .chunks
                .put_chunk(
                    statement_id,
                    idx,
                    row_offset,
                    row_count,
                    content_type,
                    payload,
                )
                .await?;
            total_rows += row_count;
            total_bytes += stored.byte_count;

            manifest_chunks.push(ManifestChunk {
                chunk_index: idx,
                row_offset,
                row_count,
                byte_count: stored.byte_count,
            });

            if idx == 0 {
                let next_chunk_index = (total_chunk_count > 1).then_some(1);
                let next_chunk_internal_link = next_chunk_index
                    .map(|ni| format!("/api/2.0/sql/statements/{statement_id}/result/chunks/{ni}"));
                external_links.push(ExternalLink {
                    chunk_index: 0,
                    internal_link: format!(
                        "/api/2.0/sql/statements/{statement_id}/result/chunks/0"
                    ),
                    external_link: format!("{}/_sqlhouse/chunks/{token}", self.public_base_url),
                    expiration: stored.expires_at.to_rfc3339(),
                    byte_count: stored.byte_count,
                    row_count,
                    row_offset,
                    next_chunk_index,
                    next_chunk_internal_link,
                });
            }
        }

        let manifest = StatementManifest {
            format: format.to_string(),
            schema: manifest_schema,
            total_chunk_count,
            chunks: manifest_chunks,
            total_row_count: total_rows,
            total_byte_count: total_bytes,
            truncated,
        };
        let result = StatementResultData {
            chunk_index: Some(0),
            row_offset: Some(0),
            row_count: Some(manifest.chunks.first().map(|c| c.row_count).unwrap_or(0)),
            byte_count: manifest.chunks.first().map(|c| c.byte_count),
            data_array: None,
            external_links: Some(external_links),
            next_chunk_index: (total_chunk_count > 1).then_some(1),
            next_chunk_internal_link: (total_chunk_count > 1)
                .then(|| format!("/api/2.0/sql/statements/{statement_id}/result/chunks/1")),
        };

        Ok((manifest, result))
    }

    async fn insert_statement(&self, record: StatementRecord) {
        let id = record.response.statement_id.clone();
        let mut order = self.statement_order.write().await;
        let mut st = self.statements.write().await;
        while order.len() >= self.max_statements {
            if let Some(old_id) = order.pop_front() {
                st.remove(&old_id);
            }
        }
        order.push_back(id.clone());
        st.insert(id, record);
    }

    async fn update_state(
        &self,
        statement_id: &str,
        state: StatementState,
        sql_state: Option<String>,
        error: Option<ServiceError>,
        manifest: Option<StatementManifest>,
        result: Option<StatementResultData>,
    ) {
        let mut st = self.statements.write().await;
        if let Some(rec) = st.get_mut(statement_id) {
            rec.response.status = StatementStatus {
                state,
                sql_state,
                error,
            };
            if manifest.is_some() {
                rec.response.manifest = manifest;
            }
            if result.is_some() {
                rec.response.result = result;
            }
        }
    }
}

fn enforce_plan_rbac(
    plan: &LogicalPlan,
    principal: &Principal,
    default_catalog: &str,
    default_schema: &str,
) -> Result<(), EngineError> {
    if principal.is_admin {
        return Ok(());
    }
    let mut visited = Vec::new();
    collect_scanned_tables(plan, &mut visited);
    for tref in visited {
        let cat = tref.catalog().unwrap_or(default_catalog);
        let sch = tref.schema().unwrap_or(default_schema);
        let tbl = tref.table();
        if sch.eq_ignore_ascii_case("information_schema") {
            continue;
        }
        let full = format!("{cat}.{sch}.{tbl}");
        AuthManager::require_privilege(principal, Privilege::Select, &full)
            .map_err(|e| EngineError::PermissionDenied(e.to_string()))?;
    }
    Ok(())
}

fn collect_scanned_tables(plan: &LogicalPlan, out: &mut Vec<TableReference>) {
    if let LogicalPlan::TableScan(scan) = plan {
        out.push(scan.table_name.clone());
    }
    for input in plan.inputs() {
        collect_scanned_tables(input, out);
    }
}

fn apply_row_limit(
    batches: Vec<RecordBatch>,
    row_limit: Option<usize>,
) -> (Vec<RecordBatch>, bool) {
    let Some(limit) = row_limit else {
        return (batches, false);
    };
    let mut remaining = limit;
    let mut out = Vec::new();
    let mut truncated = false;
    for batch in batches {
        if remaining == 0 {
            if batch.num_rows() > 0 {
                truncated = true;
            }
            break;
        }
        if batch.num_rows() <= remaining {
            remaining -= batch.num_rows();
            out.push(batch);
        } else {
            out.push(batch.slice(0, remaining));
            remaining = 0;
            truncated = true;
        }
    }
    (out, truncated)
}

fn split_into_chunk_groups(batches: Vec<RecordBatch>, max_rows: usize) -> Vec<Vec<RecordBatch>> {
    let mut groups: Vec<Vec<RecordBatch>> = Vec::new();
    let mut current: Vec<RecordBatch> = Vec::new();
    let mut current_rows = 0usize;

    for batch in batches {
        let mut offset = 0usize;
        while offset < batch.num_rows() {
            let take = (batch.num_rows() - offset).min(max_rows - current_rows);
            current.push(batch.slice(offset, take));
            current_rows += take;
            offset += take;
            if current_rows >= max_rows {
                groups.push(std::mem::take(&mut current));
                current_rows = 0;
            }
        }
    }
    if !current.is_empty() {
        groups.push(current);
    }
    groups
}

fn parse_wait_timeout(raw: Option<&str>) -> Result<Duration, EngineError> {
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(Duration::from_secs(10));
    };
    let secs_str = s.strip_suffix('s').ok_or_else(|| {
        EngineError::InvalidRequest(format!("wait_timeout must end in 's': '{s}'"))
    })?;
    let secs: u64 = secs_str
        .parse()
        .map_err(|_| EngineError::InvalidRequest(format!("invalid wait_timeout: '{s}'")))?;
    if secs > 50 {
        return Err(EngineError::InvalidRequest(
            "wait_timeout must be between 0s and 50s".to_string(),
        ));
    }
    Ok(Duration::from_secs(secs))
}

fn map_datafusion_error(msg: &str) -> EngineError {
    if msg.contains("SQL error:") || msg.contains("ParserError") {
        EngineError::syntax(msg)
    } else if msg.contains("not found") && msg.contains("table") {
        EngineError::NotFound(msg.to_string())
    } else {
        EngineError::Execution(msg.to_string())
    }
}
