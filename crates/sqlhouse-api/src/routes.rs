use std::sync::atomic::Ordering;

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use serde::Deserialize;
use serde_json::{json, Value};

use sqlhouse_catalog::{
    AuthManager, CreateCatalogRequest, CreateSchemaRequest, CreateTableRequest,
    CreateVolumeRequest, Principal, Privilege, VolumeFs,
};
use sqlhouse_engine::ExecuteStatementRequest;

use crate::console::web_console;
use crate::error::ApiError;
use crate::state::AppState;

/// Build the full wire-compatible Databricks REST router.
pub fn build_router(state: AppState) -> Router {
    Router::new()
        // Embedded Web Console
        .route("/", get(web_console))
        // Observability
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        // OAuth 2.0
        .route("/oidc/v1/token", post(oidc_token))
        // SQL Statement Execution API
        .route("/api/2.0/sql/statements", post(execute_statement))
        .route("/api/2.0/sql/statements/{statement_id}", get(get_statement))
        .route(
            "/api/2.0/sql/statements/{statement_id}/result/chunks/{chunk_index}",
            get(get_statement_chunk),
        )
        .route(
            "/api/2.0/sql/statements/{statement_id}/cancel",
            post(cancel_statement),
        )
        .route("/api/2.0/sql/warehouses", get(list_warehouses))
        .route("/api/2.0/sql/warehouses/{warehouse_id}", get(get_warehouse))
        // Signed local EXTERNAL_LINKS chunk download endpoint
        .route("/_sqlhouse/chunks/{token}", get(download_chunk))
        // Unity Catalog metadata
        .route(
            "/api/2.1/unity-catalog/catalogs",
            get(list_catalogs).post(create_catalog),
        )
        .route(
            "/api/2.1/unity-catalog/catalogs/{name}",
            get(get_catalog).delete(delete_catalog),
        )
        .route(
            "/api/2.1/unity-catalog/schemas",
            get(list_schemas).post(create_schema),
        )
        .route(
            "/api/2.1/unity-catalog/schemas/{full_name}",
            get(get_schema).delete(delete_schema),
        )
        .route(
            "/api/2.1/unity-catalog/tables",
            get(list_tables).post(create_table),
        )
        .route(
            "/api/2.1/unity-catalog/tables/{full_name}",
            get(get_table).delete(delete_table),
        )
        .route(
            "/api/2.1/unity-catalog/volumes",
            get(list_volumes).post(create_volume),
        )
        .route(
            "/api/2.1/unity-catalog/volumes/{full_name}",
            get(get_volume).delete(delete_volume),
        )
        // Unity Catalog Volumes Files API
        .route(
            "/api/2.0/fs/files/Volumes/{catalog}/{schema}/{volume}/{*path}",
            get(volume_get_file)
                .put(volume_put_file)
                .delete(volume_delete_file)
                .head(volume_head_file),
        )
        .route(
            "/api/2.0/fs/directories/Volumes/{catalog}/{schema}/{volume}",
            get(volume_list_root),
        )
        .route(
            "/api/2.0/fs/directories/Volumes/{catalog}/{schema}/{volume}/",
            get(volume_list_root),
        )
        .route(
            "/api/2.0/fs/directories/Volumes/{catalog}/{schema}/{volume}/{*path}",
            get(volume_list_dir),
        )
        // Register explicit aliases for clean HTTP method matching if needed
        .route("/_sqlhouse/health", get(healthz))
        .with_state(state)
}

fn require_auth(state: &AppState, headers: &HeaderMap) -> Result<Principal, ApiError> {
    state.metrics.requests_total.fetch_add(1, Ordering::Relaxed);
    let auth_header = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    state.auth.authenticate_header(auth_header).map_err(|err| {
        state
            .metrics
            .auth_failures_total
            .fetch_add(1, Ordering::Relaxed);
        ApiError::from_catalog(err)
    })
}

fn check_privilege(
    state: &AppState,
    principal: &Principal,
    privilege: Privilege,
    scope: &str,
) -> Result<(), ApiError> {
    AuthManager::require_privilege(principal, privilege, scope).map_err(|err| {
        state
            .metrics
            .rbac_denials_total
            .fetch_add(1, Ordering::Relaxed);
        ApiError::from_catalog(err)
    })
}

fn with_request_id(mut resp: Response) -> Response {
    let req_id = uuid::Uuid::new_v4().to_string();
    if let Ok(val) = HeaderValue::from_str(&req_id) {
        resp.headers_mut().insert("x-request-id", val);
    }
    resp
}

async fn healthz() -> Json<Value> {
    Json(json!({ "status": "ok" }))
}

async fn readyz(State(state): State<AppState>) -> Json<Value> {
    let catalogs = state.catalog.list_catalogs().await.len();
    Json(json!({ "status": "ready", "catalogs": catalogs }))
}

async fn metrics(State(state): State<AppState>) -> Response {
    let text = state.metrics.render_prometheus(&state.engine);
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        text,
    )
        .into_response()
}

#[derive(Debug, Default, Deserialize)]
struct TokenForm {
    grant_type: Option<String>,
    client_id: Option<String>,
    client_secret: Option<String>,
    scope: Option<String>,
}

async fn oidc_token(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, ApiError> {
    state.metrics.requests_total.fetch_add(1, Ordering::Relaxed);
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/x-www-form-urlencoded");

    let form: TokenForm = if content_type.contains("application/json") {
        serde_json::from_slice(&body).map_err(|e| {
            ApiError::new(
                StatusCode::BAD_REQUEST,
                "INVALID_PARAMETER_VALUE",
                e.to_string(),
            )
        })?
    } else {
        serde_urlencoded::from_bytes(&body).map_err(|e| {
            ApiError::new(
                StatusCode::BAD_REQUEST,
                "INVALID_PARAMETER_VALUE",
                e.to_string(),
            )
        })?
    };

    let (basic_id, basic_secret) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| {
            v.strip_prefix("Basic ")
                .or_else(|| v.strip_prefix("basic "))
        })
        .and_then(|b64| {
            base64::engine::general_purpose::STANDARD
                .decode(b64.trim())
                .ok()
        })
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .and_then(|pair| {
            pair.split_once(':')
                .map(|(u, p)| (Some(u.to_string()), Some(p.to_string())))
        })
        .unwrap_or((None, None));

    let grant_type = form
        .grant_type
        .unwrap_or_else(|| "client_credentials".to_string());
    let client_id = form.client_id.or(basic_id).ok_or_else(|| {
        state
            .metrics
            .auth_failures_total
            .fetch_add(1, Ordering::Relaxed);
        ApiError::new(
            StatusCode::UNAUTHORIZED,
            "UNAUTHENTICATED",
            "Missing client_id.",
        )
    })?;
    let client_secret = form.client_secret.or(basic_secret).ok_or_else(|| {
        state
            .metrics
            .auth_failures_total
            .fetch_add(1, Ordering::Relaxed);
        ApiError::new(
            StatusCode::UNAUTHORIZED,
            "UNAUTHENTICATED",
            "Missing client_secret.",
        )
    })?;

    let resp = state
        .auth
        .issue_token(&grant_type, &client_id, &client_secret, form.scope)
        .map_err(|e| {
            state
                .metrics
                .auth_failures_total
                .fetch_add(1, Ordering::Relaxed);
            ApiError::from_catalog(e)
        })?;
    Ok(with_request_id(
        (StatusCode::OK, Json(resp)).into_response(),
    ))
}

async fn execute_statement(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<ExecuteStatementRequest>,
) -> Result<Response, ApiError> {
    let principal = require_auth(&state, &headers)?;
    let resp = state
        .engine
        .execute_statement(&principal, req)
        .await
        .map_err(|e| {
            if matches!(e, sqlhouse_engine::EngineError::PermissionDenied(_)) {
                state
                    .metrics
                    .rbac_denials_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            ApiError::from_engine(e)
        })?;
    Ok(with_request_id(
        (StatusCode::OK, Json(resp)).into_response(),
    ))
}

async fn get_statement(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(statement_id): Path<String>,
) -> Result<Response, ApiError> {
    let principal = require_auth(&state, &headers)?;
    let resp = state
        .engine
        .get_statement(&principal, &statement_id)
        .await?;
    Ok(with_request_id(
        (StatusCode::OK, Json(resp)).into_response(),
    ))
}

async fn get_statement_chunk(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((statement_id, chunk_index)): Path<(String, usize)>,
) -> Result<Response, ApiError> {
    let principal = require_auth(&state, &headers)?;
    let resp = state
        .engine
        .get_statement_chunk(&principal, &statement_id, chunk_index)
        .await?;
    Ok(with_request_id(
        (StatusCode::OK, Json(resp)).into_response(),
    ))
}

async fn cancel_statement(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(statement_id): Path<String>,
) -> Result<Response, ApiError> {
    let principal = require_auth(&state, &headers)?;
    state
        .engine
        .cancel_statement(&principal, &statement_id)
        .await?;
    Ok(with_request_id(
        (StatusCode::OK, Json(json!({}))).into_response(),
    ))
}

async fn download_chunk(
    State(state): State<AppState>,
    Path(token): Path<String>,
) -> Result<Response, ApiError> {
    let chunk = state.engine.chunks().verify_and_get(&token).await?;
    let mut resp = (StatusCode::OK, chunk.payload).into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(chunk.content_type),
    );
    Ok(resp)
}

async fn list_warehouses(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let _principal = require_auth(&state, &headers)?;
    let warehouses = state.catalog.list_warehouses().await;
    Ok(with_request_id(
        (StatusCode::OK, Json(json!({ "warehouses": warehouses }))).into_response(),
    ))
}

async fn get_warehouse(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(warehouse_id): Path<String>,
) -> Result<Response, ApiError> {
    let _principal = require_auth(&state, &headers)?;
    let warehouse = state.catalog.get_warehouse(&warehouse_id).await?;
    Ok(with_request_id(
        (StatusCode::OK, Json(warehouse)).into_response(),
    ))
}

// --- Unity Catalog metadata ---

async fn list_catalogs(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let principal = require_auth(&state, &headers)?;
    let catalogs: Vec<_> = state
        .catalog
        .list_catalogs()
        .await
        .into_iter()
        .filter(|c| AuthManager::has_privilege(&principal, Privilege::UseCatalog, &c.name))
        .collect();
    Ok(with_request_id(
        (StatusCode::OK, Json(json!({ "catalogs": catalogs }))).into_response(),
    ))
}

async fn create_catalog(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<CreateCatalogRequest>,
) -> Result<Response, ApiError> {
    let principal = require_auth(&state, &headers)?;
    check_privilege(&state, &principal, Privilege::CreateCatalog, "*")?;
    let info = state
        .catalog
        .create_catalog(req, &principal.display_name)
        .await?;
    Ok(with_request_id(
        (StatusCode::OK, Json(info)).into_response(),
    ))
}

async fn get_catalog(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    let principal = require_auth(&state, &headers)?;
    check_privilege(&state, &principal, Privilege::UseCatalog, &name)?;
    let info = state.catalog.get_catalog(&name).await?;
    Ok(with_request_id(
        (StatusCode::OK, Json(info)).into_response(),
    ))
}

async fn delete_catalog(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    let principal = require_auth(&state, &headers)?;
    check_privilege(&state, &principal, Privilege::Manage, &name)?;
    state.catalog.delete_catalog(&name).await?;
    Ok(with_request_id(
        (StatusCode::OK, Json(json!({}))).into_response(),
    ))
}

#[derive(Debug, Deserialize)]
struct SchemaQuery {
    catalog_name: String,
}

async fn list_schemas(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<SchemaQuery>,
) -> Result<Response, ApiError> {
    let principal = require_auth(&state, &headers)?;
    check_privilege(&state, &principal, Privilege::UseCatalog, &q.catalog_name)?;
    let schemas: Vec<_> = state
        .catalog
        .list_schemas(&q.catalog_name)
        .await?
        .into_iter()
        .filter(|s| AuthManager::has_privilege(&principal, Privilege::UseSchema, &s.full_name))
        .collect();
    Ok(with_request_id(
        (StatusCode::OK, Json(json!({ "schemas": schemas }))).into_response(),
    ))
}

async fn create_schema(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<CreateSchemaRequest>,
) -> Result<Response, ApiError> {
    let principal = require_auth(&state, &headers)?;
    check_privilege(
        &state,
        &principal,
        Privilege::CreateSchema,
        &req.catalog_name,
    )?;
    let info = state
        .catalog
        .create_schema(req, &principal.display_name)
        .await?;
    Ok(with_request_id(
        (StatusCode::OK, Json(info)).into_response(),
    ))
}

async fn get_schema(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(full_name): Path<String>,
) -> Result<Response, ApiError> {
    let principal = require_auth(&state, &headers)?;
    check_privilege(&state, &principal, Privilege::UseSchema, &full_name)?;
    let info = state.catalog.get_schema(&full_name).await?;
    Ok(with_request_id(
        (StatusCode::OK, Json(info)).into_response(),
    ))
}

async fn delete_schema(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(full_name): Path<String>,
) -> Result<Response, ApiError> {
    let principal = require_auth(&state, &headers)?;
    check_privilege(&state, &principal, Privilege::Manage, &full_name)?;
    state.catalog.delete_schema(&full_name).await?;
    Ok(with_request_id(
        (StatusCode::OK, Json(json!({}))).into_response(),
    ))
}

#[derive(Debug, Deserialize)]
struct TableOrVolumeQuery {
    catalog_name: String,
    schema_name: String,
}

async fn list_tables(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<TableOrVolumeQuery>,
) -> Result<Response, ApiError> {
    let principal = require_auth(&state, &headers)?;
    let scope = format!("{}.{}", q.catalog_name, q.schema_name);
    check_privilege(&state, &principal, Privilege::UseSchema, &scope)?;
    let tables: Vec<_> = state
        .catalog
        .list_tables(&q.catalog_name, &q.schema_name)
        .await?
        .into_iter()
        .filter(|t| AuthManager::has_privilege(&principal, Privilege::Select, &t.full_name))
        .collect();
    Ok(with_request_id(
        (StatusCode::OK, Json(json!({ "tables": tables }))).into_response(),
    ))
}

async fn create_table(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<CreateTableRequest>,
) -> Result<Response, ApiError> {
    let principal = require_auth(&state, &headers)?;
    let scope = format!("{}.{}", req.catalog_name, req.schema_name);
    check_privilege(&state, &principal, Privilege::CreateTable, &scope)?;
    let info = state
        .catalog
        .create_table(req, &principal.display_name)
        .await?;
    Ok(with_request_id(
        (StatusCode::OK, Json(info)).into_response(),
    ))
}

async fn get_table(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(full_name): Path<String>,
) -> Result<Response, ApiError> {
    let principal = require_auth(&state, &headers)?;
    check_privilege(&state, &principal, Privilege::Select, &full_name)?;
    let info = state.catalog.get_table(&full_name).await?;
    Ok(with_request_id(
        (StatusCode::OK, Json(info)).into_response(),
    ))
}

async fn delete_table(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(full_name): Path<String>,
) -> Result<Response, ApiError> {
    let principal = require_auth(&state, &headers)?;
    check_privilege(&state, &principal, Privilege::Manage, &full_name)?;
    state.catalog.delete_table(&full_name).await?;
    Ok(with_request_id(
        (StatusCode::OK, Json(json!({}))).into_response(),
    ))
}

async fn list_volumes(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<TableOrVolumeQuery>,
) -> Result<Response, ApiError> {
    let principal = require_auth(&state, &headers)?;
    let scope = format!("{}.{}", q.catalog_name, q.schema_name);
    check_privilege(&state, &principal, Privilege::UseSchema, &scope)?;
    let volumes: Vec<_> = state
        .catalog
        .list_volumes(&q.catalog_name, &q.schema_name)
        .await?
        .into_iter()
        .filter(|v| AuthManager::has_privilege(&principal, Privilege::ReadVolume, &v.full_name))
        .collect();
    Ok(with_request_id(
        (StatusCode::OK, Json(json!({ "volumes": volumes }))).into_response(),
    ))
}

async fn create_volume(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<CreateVolumeRequest>,
) -> Result<Response, ApiError> {
    let principal = require_auth(&state, &headers)?;
    let scope = format!("{}.{}", req.catalog_name, req.schema_name);
    check_privilege(&state, &principal, Privilege::CreateVolume, &scope)?;
    let info = state
        .catalog
        .create_volume(req, &principal.display_name)
        .await?;
    Ok(with_request_id(
        (StatusCode::OK, Json(info)).into_response(),
    ))
}

async fn get_volume(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(full_name): Path<String>,
) -> Result<Response, ApiError> {
    let principal = require_auth(&state, &headers)?;
    check_privilege(&state, &principal, Privilege::ReadVolume, &full_name)?;
    let info = state.catalog.get_volume(&full_name).await?;
    Ok(with_request_id(
        (StatusCode::OK, Json(info)).into_response(),
    ))
}

async fn delete_volume(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(full_name): Path<String>,
) -> Result<Response, ApiError> {
    let principal = require_auth(&state, &headers)?;
    check_privilege(&state, &principal, Privilege::Manage, &full_name)?;
    state.catalog.delete_volume(&full_name).await?;
    Ok(with_request_id(
        (StatusCode::OK, Json(json!({}))).into_response(),
    ))
}

// --- Unity Catalog Volumes FS API ---

#[derive(Debug, Default, Deserialize)]
struct PutFileQuery {
    #[serde(default = "default_true")]
    overwrite: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Default, Deserialize)]
struct ListDirQuery {
    page_size: Option<usize>,
}

async fn volume_put_file(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((catalog, schema, volume, path)): Path<(String, String, String, String)>,
    Query(q): Query<PutFileQuery>,
    body: Bytes,
) -> Result<Response, ApiError> {
    state
        .metrics
        .volume_ops_total
        .fetch_add(1, Ordering::Relaxed);
    let principal = require_auth(&state, &headers)?;
    let full_name = format!("{catalog}.{schema}.{volume}");
    check_privilege(&state, &principal, Privilege::WriteVolume, &full_name)?;
    let info = state.catalog.get_volume(&full_name).await?;
    let root = state.catalog.volume_root_dir(&info);
    VolumeFs::put_file(&root, &path, &body, q.overwrite).await?;
    Ok(with_request_id(StatusCode::NO_CONTENT.into_response()))
}

async fn volume_get_file(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((catalog, schema, volume, path)): Path<(String, String, String, String)>,
) -> Result<Response, ApiError> {
    state
        .metrics
        .volume_ops_total
        .fetch_add(1, Ordering::Relaxed);
    let principal = require_auth(&state, &headers)?;
    let full_name = format!("{catalog}.{schema}.{volume}");
    check_privilege(&state, &principal, Privilege::ReadVolume, &full_name)?;
    let info = state.catalog.get_volume(&full_name).await?;
    let root = state.catalog.volume_root_dir(&info);
    let data = VolumeFs::get_file(&root, &path).await?;
    let mut resp = (StatusCode::OK, data).into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    Ok(with_request_id(resp))
}

async fn volume_head_file(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((catalog, schema, volume, path)): Path<(String, String, String, String)>,
) -> Result<Response, ApiError> {
    state
        .metrics
        .volume_ops_total
        .fetch_add(1, Ordering::Relaxed);
    let principal = require_auth(&state, &headers)?;
    let full_name = format!("{catalog}.{schema}.{volume}");
    check_privilege(&state, &principal, Privilege::ReadVolume, &full_name)?;
    let info = state.catalog.get_volume(&full_name).await?;
    let root = state.catalog.volume_root_dir(&info);
    let meta = VolumeFs::head_file(&root, &path).await?;
    let mut resp = StatusCode::OK.into_response();
    if let Ok(len) = HeaderValue::from_str(&meta.content_length.to_string()) {
        resp.headers_mut().insert(header::CONTENT_LENGTH, len);
    }
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(meta.content_type),
    );
    Ok(with_request_id(resp))
}

async fn volume_delete_file(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((catalog, schema, volume, path)): Path<(String, String, String, String)>,
) -> Result<Response, ApiError> {
    state
        .metrics
        .volume_ops_total
        .fetch_add(1, Ordering::Relaxed);
    let principal = require_auth(&state, &headers)?;
    let full_name = format!("{catalog}.{schema}.{volume}");
    check_privilege(&state, &principal, Privilege::WriteVolume, &full_name)?;
    let info = state.catalog.get_volume(&full_name).await?;
    let root = state.catalog.volume_root_dir(&info);
    VolumeFs::delete_file(&root, &path).await?;
    Ok(with_request_id(StatusCode::NO_CONTENT.into_response()))
}

async fn volume_list_root(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((catalog, schema, volume)): Path<(String, String, String)>,
    Query(q): Query<ListDirQuery>,
) -> Result<Response, ApiError> {
    volume_list_inner(state, headers, catalog, schema, volume, String::new(), q).await
}

async fn volume_list_dir(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((catalog, schema, volume, path)): Path<(String, String, String, String)>,
    Query(q): Query<ListDirQuery>,
) -> Result<Response, ApiError> {
    volume_list_inner(state, headers, catalog, schema, volume, path, q).await
}

async fn volume_list_inner(
    state: AppState,
    headers: HeaderMap,
    catalog: String,
    schema: String,
    volume: String,
    path: String,
    q: ListDirQuery,
) -> Result<Response, ApiError> {
    state
        .metrics
        .volume_ops_total
        .fetch_add(1, Ordering::Relaxed);
    let principal = require_auth(&state, &headers)?;
    let full_name = format!("{catalog}.{schema}.{volume}");
    check_privilege(&state, &principal, Privilege::ReadVolume, &full_name)?;
    let info = state.catalog.get_volume(&full_name).await?;
    let root = state.catalog.volume_root_dir(&info);
    let list =
        VolumeFs::list_directory(&root, &catalog, &schema, &volume, &path, q.page_size).await?;
    Ok(with_request_id(
        (StatusCode::OK, Json(list)).into_response(),
    ))
}
