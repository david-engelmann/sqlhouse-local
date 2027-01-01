use std::sync::Arc;

use arrow::array::{Float64Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::ipc::reader::StreamReader;
use axum::body::Body;
use http::{Method, Request, StatusCode};
use serde_json::{json, Value};
use sqlhouse_api::{build_router, AppState};
use sqlhouse_catalog::{
    store_save_mode_overwrite, AuthConfig, AuthManager, CatalogStore, CreateVolumeRequest,
};
use sqlhouse_engine::{ChunkStore, SqlEngine};
use tempfile::tempdir;
use tower::ServiceExt;

async fn setup_app() -> (axum::Router, tempfile::TempDir, String, String, String) {
    let tmp = tempdir().unwrap();
    let catalog = CatalogStore::open(tmp.path(), "local-wh-0001")
        .await
        .unwrap();
    let auth = AuthManager::new(AuthConfig::default()).unwrap();
    let chunks = ChunkStore::new(None, None, None);
    let engine = SqlEngine::new(catalog.clone(), chunks, "http://127.0.0.1:8086");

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
    .unwrap();
    catalog
        .write_delta_table(
            "workspace",
            "default",
            "events",
            vec![batch],
            store_save_mode_overwrite(),
            "test",
        )
        .await
        .unwrap();
    catalog
        .create_volume(
            CreateVolumeRequest {
                name: "raw".to_string(),
                catalog_name: "workspace".to_string(),
                schema_name: "default".to_string(),
                volume_type: Some("MANAGED".to_string()),
                storage_location: None,
                comment: None,
            },
            "test",
        )
        .await
        .unwrap();

    let admin_tok = auth
        .mint_for_principal(&auth.principal("sqlhouse-admin").unwrap())
        .unwrap();
    let reader_tok = auth
        .mint_for_principal(&auth.principal("sqlhouse-reader").unwrap())
        .unwrap();
    let guest_tok = auth
        .mint_for_principal(&auth.principal("sqlhouse-guest").unwrap())
        .unwrap();

    let router = build_router(AppState::new(catalog, engine, auth));
    (router, tmp, admin_tok, reader_tok, guest_tok)
}

async fn send_json(
    router: &axum::Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut b = Request::builder().method(method).uri(uri);
    if let Some(t) = token {
        b = b.header("authorization", format!("Bearer {t}"));
    }
    let payload = if let Some(v) = body {
        b = b.header("content-type", "application/json");
        Body::from(serde_json::to_vec(&v).unwrap())
    } else {
        Body::empty()
    };
    let resp = router
        .clone()
        .oneshot(b.body(payload).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    let json = if bytes.is_empty() {
        json!(null)
    } else {
        serde_json::from_slice(&bytes).unwrap_or(json!(null))
    };
    (status, json)
}

#[tokio::test]
async fn sql_inline_pipe_params_and_external_links_end_to_end() {
    let (router, _tmp, admin_tok, reader_tok, guest_tok) = setup_app().await;

    // Health and metrics
    let (st, _) = send_json(&router, Method::GET, "/healthz", None, None).await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = send_json(&router, Method::GET, "/readyz", None, None).await;
    assert_eq!(st, StatusCode::OK);

    // 401 on missing/bad token (matches Databricks numeric error_code: 401)
    let (st, err) = send_json(&router, Method::GET, "/api/2.0/sql/warehouses", None, None).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);
    assert_eq!(err["error_code"], 401);

    // 403 for guest principal
    let (st, err) = send_json(
        &router,
        Method::POST,
        "/api/2.0/sql/statements",
        Some(&guest_tok),
        Some(json!({
            "statement": "SELECT id FROM workspace.default.events",
            "warehouse_id": "local-wh-0001"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert_eq!(err["error_code"], "PERMISSION_DENIED");

    // Reader can execute INLINE JSON SELECT
    let (st, resp) = send_json(
        &router,
        Method::POST,
        "/api/2.0/sql/statements",
        Some(&reader_tok),
        Some(json!({
            "statement": "SELECT id, name, score FROM workspace.default.events ORDER BY id",
            "warehouse_id": "local-wh-0001",
            "disposition": "INLINE",
            "format": "JSON_ARRAY"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(resp["status"]["state"], "SUCCEEDED");
    assert_eq!(resp["manifest"]["schema"]["column_count"], 3);
    assert_eq!(resp["result"]["data_array"].as_array().unwrap().len(), 3);
    assert_eq!(resp["result"]["data_array"][0][1], "alpha");

    // Pipe SQL query automatically compiled via pipesql-core
    let (st, resp) = send_json(
        &router,
        Method::POST,
        "/api/2.0/sql/statements",
        Some(&admin_tok),
        Some(json!({
            "statement": "FROM workspace.default.events |> WHERE id >= 2 |> SELECT id, name |> ORDER BY id",
            "warehouse_id": "local-wh-0001"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(resp["status"]["state"], "SUCCEEDED");
    assert_eq!(resp["result"]["data_array"].as_array().unwrap().len(), 2);
    assert_eq!(resp["result"]["data_array"][0][1], "beta");

    // Named parameter query
    let (st, resp) = send_json(
        &router,
        Method::POST,
        "/api/2.0/sql/statements",
        Some(&admin_tok),
        Some(json!({
            "statement": "SELECT id, name FROM workspace.default.events WHERE name = :target",
            "warehouse_id": "local-wh-0001",
            "parameters": [{ "name": "target", "value": "gamma", "type": "STRING" }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(resp["status"]["state"], "SUCCEEDED");
    assert_eq!(resp["result"]["data_array"][0][0], "3");

    // Syntax error returns FAILED with sql_state 42601
    let (st, resp) = send_json(
        &router,
        Method::POST,
        "/api/2.0/sql/statements",
        Some(&admin_tok),
        Some(json!({
            "statement": "SELECT * FROM (",
            "warehouse_id": "local-wh-0001"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(resp["status"]["state"], "FAILED");
    assert_eq!(resp["status"]["sql_state"], "42601", "got resp: {resp}");

    // EXTERNAL_LINKS ARROW_STREAM download + Arrow IPC decode
    let (st, resp) = send_json(
        &router,
        Method::POST,
        "/api/2.0/sql/statements",
        Some(&admin_tok),
        Some(json!({
            "statement": "SELECT id, name FROM workspace.default.events ORDER BY id",
            "warehouse_id": "local-wh-0001",
            "disposition": "EXTERNAL_LINKS",
            "format": "ARROW_STREAM"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(resp["status"]["state"], "SUCCEEDED");
    let stmt_id = resp["statement_id"].as_str().unwrap().to_string();
    let ext_url = resp["result"]["external_links"][0]["external_link"]
        .as_str()
        .unwrap()
        .to_string();
    let path = ext_url.strip_prefix("http://127.0.0.1:8086").unwrap();

    let dl = router
        .clone()
        .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(dl.status(), StatusCode::OK);
    let arrow_bytes = axum::body::to_bytes(dl.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    let mut reader = StreamReader::try_new(std::io::Cursor::new(arrow_bytes), None).unwrap();
    let batch = reader.next().unwrap().unwrap();
    assert_eq!(batch.num_rows(), 3);

    // Chunk refresh endpoint
    let (st, chunk_meta) = send_json(
        &router,
        Method::GET,
        &format!("/api/2.0/sql/statements/{stmt_id}/result/chunks/0"),
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(chunk_meta["external_links"][0]["external_link"].is_string());

    // Tampered chunk signature rejected
    let bad = router
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("{path}ff"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad.status(), StatusCode::FORBIDDEN);

    // 404 unknown statement
    let (st, _) = send_json(
        &router,
        Method::GET,
        "/api/2.0/sql/statements/00000000-0000-0000-0000-000000000000",
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn volumes_crud_rbac_and_traversal_defense() {
    let (router, _tmp, admin_tok, reader_tok, _guest_tok) = setup_app().await;

    // Reader cannot PUT into volume (only READ_VOLUME)
    let resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/api/2.0/fs/files/Volumes/workspace/default/raw/test.txt")
                .header("authorization", format!("Bearer {reader_tok}"))
                .body(Body::from("nope"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // Admin PUT -> GET -> HEAD -> LIST -> DELETE
    let resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/api/2.0/fs/files/Volumes/workspace/default/raw/test.txt?overwrite=true")
                .header("authorization", format!("Bearer {admin_tok}"))
                .body(Body::from("hello-volumes"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    let resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/api/2.0/fs/files/Volumes/workspace/default/raw/test.txt")
                .header("authorization", format!("Bearer {reader_tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = axum::body::to_bytes(resp.into_body(), 1024).await.unwrap();
    assert_eq!(&body[..], b"hello-volumes");

    let (st, list) = send_json(
        &router,
        Method::GET,
        "/api/2.0/fs/directories/Volumes/workspace/default/raw",
        Some(&reader_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(list["contents"][0]["name"], "test.txt");

    // Encoded traversal rejected with 400
    let resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/api/2.0/fs/files/Volumes/workspace/default/raw/%2e%2e/secret.txt")
                .header("authorization", format!("Bearer {admin_tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}
