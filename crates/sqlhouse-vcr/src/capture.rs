use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::Utc;
use reqwest::Client;
use serde_json::{json, Value};

use crate::cassette::{VcrCase, VcrCassette, VcrRequest, VcrResponse};
use crate::error::VcrError;
use crate::scrub::{audit_dir, scrub_cassette, ScrubContext};

/// Options for live Databricks VCR capture (always scoped to a dedicated fixture schema).
#[derive(Debug, Clone)]
pub struct CaptureOptions {
    pub host: String,
    pub token: String,
    pub warehouse_id: String,
    pub catalog: String,
    pub schema: String,
    pub out_dir: PathBuf,
}

/// Summary returned after capture and guaranteed teardown.
#[derive(Debug, Clone)]
pub struct CaptureReport {
    pub cassette_path: PathBuf,
    pub cases_captured: usize,
    pub schema_dropped: bool,
    pub schema_verified_absent: bool,
}

/// Run one minimal live Databricks capture batch, scrub secrets BEFORE writing to disk,
/// audit the output directory, and ALWAYS drop the temporary fixture schema.
pub async fn run_live_capture(opts: &CaptureOptions) -> Result<CaptureReport, VcrError> {
    if opts.catalog != "workspace" || !opts.schema.starts_with("sqlhouse_vcr_capture") {
        return Err(VcrError::Capture(
            "capture is restricted to workspace.sqlhouse_vcr_capture*".to_string(),
        ));
    }
    if opts.token.trim().is_empty() || opts.token.trim() == "null" {
        return Err(VcrError::Capture(
            "missing or null DATABRICKS_TOKEN; reauthenticate with `databricks auth login --profile explorer`".to_string(),
        ));
    }

    let host = opts.host.trim_end_matches('/').to_string();
    let client = Client::builder()
        .timeout(Duration::from_secs(60))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;

    let scrub_ctx = ScrubContext {
        extra_secrets: vec![
            opts.token.clone(),
            host.clone(),
            host.trim_start_matches("https://").to_string(),
        ],
        warehouse_id: Some(opts.warehouse_id.clone()),
    };

    let capture_res = capture_cases(&client, &host, opts).await;

    // Guaranteed teardown regardless of whether capture succeeded.
    let drop_sql = format!(
        "DROP SCHEMA IF EXISTS {}.{} CASCADE",
        opts.catalog, opts.schema
    );
    let drop_ok = exec_sql_and_poll(
        &client,
        &host,
        &opts.token,
        &opts.warehouse_id,
        &drop_sql,
        None,
        None,
        &[],
    )
    .await
    .map(|(_, val)| {
        val.pointer("/status/state")
            .and_then(Value::as_str)
            .is_some_and(|s| s == "SUCCEEDED")
    })
    .unwrap_or(false);

    let verify_sql = format!("SHOW SCHEMAS IN {} LIKE '{}'", opts.catalog, opts.schema);
    let absent_verified = exec_sql_and_poll(
        &client,
        &host,
        &opts.token,
        &opts.warehouse_id,
        &verify_sql,
        None,
        None,
        &[],
    )
    .await
    .map(|(_, val)| {
        let succeeded = val
            .pointer("/status/state")
            .and_then(Value::as_str)
            .is_some_and(|s| s == "SUCCEEDED");
        let rows = val
            .pointer("/result/data_array")
            .and_then(Value::as_array)
            .map(|a| a.len())
            .unwrap_or(0);
        succeeded && rows == 0
    })
    .unwrap_or(false);

    let cases = capture_res?;
    let mut cassette = VcrCassette {
        schema_version: 1,
        source: "live-databricks".to_string(),
        captured_date: Utc::now().format("%Y-%m-%d").to_string(),
        cases,
    };
    scrub_cassette(&mut cassette, &scrub_ctx);

    let cassette_path = opts.out_dir.join("databricks_live.json");
    cassette.save(&cassette_path)?;

    let findings = audit_dir(&opts.out_dir)?;
    if !findings.is_empty() {
        let _ = std::fs::remove_file(&cassette_path);
        return Err(VcrError::LeakAuditFailed(findings.len()));
    }

    Ok(CaptureReport {
        cassette_path,
        cases_captured: cassette.cases.len(),
        schema_dropped: drop_ok,
        schema_verified_absent: absent_verified,
    })
}

async fn capture_cases(
    client: &Client,
    host: &str,
    opts: &CaptureOptions,
) -> Result<Vec<VcrCase>, VcrError> {
    let fq_schema = format!("{}.{}", opts.catalog, opts.schema);
    let fq_table = format!("{fq_schema}.events");
    let vol_name = "sample_vol";
    let vol_path = format!(
        "/api/2.0/fs/files/Volumes/{}/{}/{vol_name}/hello.txt",
        opts.catalog, opts.schema
    );
    let dir_path = format!(
        "/api/2.0/fs/directories/Volumes/{}/{}/{vol_name}/",
        opts.catalog, opts.schema
    );

    // Setup minimal fixtures.
    let setup_stmts = [
        format!("CREATE SCHEMA IF NOT EXISTS {fq_schema}"),
        format!(
            "CREATE TABLE IF NOT EXISTS {fq_table} (id BIGINT, name STRING, score DOUBLE) USING DELTA"
        ),
        format!("INSERT OVERWRITE {fq_table} VALUES (1, 'alpha', 10.5), (2, 'beta', 20.0), (3, 'gamma', 30.25)"),
        format!("CREATE VOLUME IF NOT EXISTS {fq_schema}.{vol_name}"),
    ];
    for sql in setup_stmts {
        let (status, val) = exec_sql_and_poll(
            client,
            host,
            &opts.token,
            &opts.warehouse_id,
            &sql,
            None,
            None,
            &[],
        )
        .await?;
        let state = val
            .pointer("/status/state")
            .and_then(Value::as_str)
            .unwrap_or("UNKNOWN");
        if status >= 400 || state != "SUCCEEDED" {
            return Err(VcrError::Capture(format!(
                "fixture setup failed (HTTP {status}, state={state})"
            )));
        }
    }

    let mut cases = Vec::new();

    // 1. INLINE JSON_ARRAY
    let inline_sql = format!("SELECT id, name, score FROM {fq_table} ORDER BY id");
    let inline_req = json!({
        "statement": inline_sql,
        "warehouse_id": opts.warehouse_id,
        "catalog": opts.catalog,
        "schema": opts.schema,
        "disposition": "INLINE",
        "format": "JSON_ARRAY",
        "wait_timeout": "30s"
    });
    let (st, val) = exec_sql_and_poll(
        client,
        host,
        &opts.token,
        &opts.warehouse_id,
        &inline_sql,
        Some("INLINE"),
        Some("JSON_ARRAY"),
        &[],
    )
    .await?;
    cases.push(make_json_case(
        "sql_inline_json",
        "INLINE JSON_ARRAY SELECT against Delta fixture table",
        "POST",
        "/api/2.0/sql/statements",
        Some(inline_req),
        st,
        val,
        false,
    ));

    // 2. EXTERNAL_LINKS ARROW_STREAM
    let ext_req = json!({
        "statement": inline_sql,
        "warehouse_id": opts.warehouse_id,
        "catalog": opts.catalog,
        "schema": opts.schema,
        "disposition": "EXTERNAL_LINKS",
        "format": "ARROW_STREAM",
        "wait_timeout": "30s"
    });
    let (st, val) = exec_sql_and_poll(
        client,
        host,
        &opts.token,
        &opts.warehouse_id,
        &inline_sql,
        Some("EXTERNAL_LINKS"),
        Some("ARROW_STREAM"),
        &[],
    )
    .await?;
    cases.push(make_json_case(
        "sql_external_links_arrow",
        "EXTERNAL_LINKS ARROW_STREAM manifest shape",
        "POST",
        "/api/2.0/sql/statements",
        Some(ext_req),
        st,
        val,
        false,
    ));

    // 3. Parameterized query
    let param_sql = format!("SELECT id, name FROM {fq_table} WHERE name = :target");
    let params = vec![json!({ "name": "target", "value": "alpha", "type": "STRING" })];
    let param_req = json!({
        "statement": param_sql,
        "warehouse_id": opts.warehouse_id,
        "catalog": opts.catalog,
        "schema": opts.schema,
        "parameters": params,
        "disposition": "INLINE",
        "format": "JSON_ARRAY",
        "wait_timeout": "30s"
    });
    let (st, val) = exec_sql_and_poll(
        client,
        host,
        &opts.token,
        &opts.warehouse_id,
        &param_sql,
        Some("INLINE"),
        Some("JSON_ARRAY"),
        &params,
    )
    .await?;
    cases.push(make_json_case(
        "sql_parameterized",
        "Named :param query binding",
        "POST",
        "/api/2.0/sql/statements",
        Some(param_req),
        st,
        val,
        false,
    ));

    // 4. Pipe SQL query
    let pipe_sql = format!("FROM {fq_table} |> WHERE id >= 2 |> SELECT id, name |> ORDER BY id");
    let pipe_req = json!({
        "statement": pipe_sql,
        "warehouse_id": opts.warehouse_id,
        "catalog": opts.catalog,
        "schema": opts.schema,
        "disposition": "INLINE",
        "format": "JSON_ARRAY",
        "wait_timeout": "30s"
    });
    let (st, val) = exec_sql_and_poll(
        client,
        host,
        &opts.token,
        &opts.warehouse_id,
        &pipe_sql,
        Some("INLINE"),
        Some("JSON_ARRAY"),
        &[],
    )
    .await?;
    cases.push(make_json_case(
        "sql_pipe_syntax",
        "Databricks SQL Pipe Syntax (|>) execution",
        "POST",
        "/api/2.0/sql/statements",
        Some(pipe_req),
        st,
        val,
        false,
    ));

    // 5. PARSE_SYNTAX_ERROR (42601)
    let bad_sql = "SELECT * FROM (";
    let bad_req = json!({
        "statement": bad_sql,
        "warehouse_id": opts.warehouse_id,
        "catalog": opts.catalog,
        "schema": opts.schema,
        "disposition": "INLINE",
        "format": "JSON_ARRAY",
        "wait_timeout": "30s"
    });
    let (st, val) = exec_sql_and_poll(
        client,
        host,
        &opts.token,
        &opts.warehouse_id,
        bad_sql,
        Some("INLINE"),
        Some("JSON_ARRAY"),
        &[],
    )
    .await?;
    cases.push(make_json_case(
        "sql_parse_syntax_error",
        "Invalid SQL syntax returning PARSE_SYNTAX_ERROR / 42601",
        "POST",
        "/api/2.0/sql/statements",
        Some(bad_req),
        st,
        val,
        false,
    ));

    // 6. 404 statement-not-found
    let not_found_path = "/api/2.0/sql/statements/00000000-0000-0000-0000-000000000000";
    let resp = client
        .get(format!("{host}{not_found_path}"))
        .bearer_auth(&opts.token)
        .send()
        .await?;
    let st = resp.status().as_u16();
    let val: Value = resp.json().await.unwrap_or_else(|_| json!({}));
    cases.push(make_json_case(
        "sql_statement_not_found",
        "GET unknown statement returns 404",
        "GET",
        not_found_path,
        None,
        st,
        val,
        false,
    ));

    // 7. 401 bad token
    let resp = client
        .get(format!("{host}/api/2.0/sql/warehouses"))
        .bearer_auth("invalid-local-probe-token")
        .send()
        .await?;
    let st = resp.status().as_u16();
    let text = resp.text().await.unwrap_or_default();
    let body_json = serde_json::from_str::<Value>(&text).ok();
    cases.push(VcrCase {
        name: "sql_unauthenticated".to_string(),
        description: "Bad bearer token returns 401".to_string(),
        request: VcrRequest {
            method: "GET".to_string(),
            path: "/api/2.0/sql/warehouses".to_string(),
            headers: BTreeMap::new(),
            body: None,
            body_text: None,
            expect_unauthenticated: true,
        },
        response: VcrResponse {
            status: st,
            headers: BTreeMap::new(),
            body: body_json,
            body_text: if text.is_empty() { None } else { Some(text) },
        },
    });

    // 8. Volume PUT
    let resp = client
        .put(format!("{host}{vol_path}?overwrite=true"))
        .bearer_auth(&opts.token)
        .body("hello-vcr")
        .send()
        .await?;
    let st = resp.status().as_u16();
    let text = resp.text().await.unwrap_or_default();
    cases.push(VcrCase {
        name: "volume_put_file".to_string(),
        description: "PUT file into Unity Catalog Volume".to_string(),
        request: VcrRequest {
            method: "PUT".to_string(),
            path: format!("{vol_path}?overwrite=true"),
            headers: BTreeMap::new(),
            body: None,
            body_text: Some("hello-vcr".to_string()),
            expect_unauthenticated: false,
        },
        response: VcrResponse {
            status: st,
            headers: BTreeMap::new(),
            body: None,
            body_text: if text.is_empty() { None } else { Some(text) },
        },
    });

    // 9. Volume GET
    let resp = client
        .get(format!("{host}{vol_path}"))
        .bearer_auth(&opts.token)
        .send()
        .await?;
    let st = resp.status().as_u16();
    let text = resp.text().await.unwrap_or_default();
    cases.push(VcrCase {
        name: "volume_get_file".to_string(),
        description: "GET file from Unity Catalog Volume".to_string(),
        request: VcrRequest {
            method: "GET".to_string(),
            path: vol_path.clone(),
            headers: BTreeMap::new(),
            body: None,
            body_text: None,
            expect_unauthenticated: false,
        },
        response: VcrResponse {
            status: st,
            headers: BTreeMap::new(),
            body: None,
            body_text: Some(text),
        },
    });

    // 10. Volume LIST
    let resp = client
        .get(format!("{host}{dir_path}"))
        .bearer_auth(&opts.token)
        .send()
        .await?;
    let st = resp.status().as_u16();
    let val: Value = resp.json().await.unwrap_or_else(|_| json!({}));
    cases.push(make_json_case(
        "volume_list_dir",
        "GET directory listing for Unity Catalog Volume",
        "GET",
        &dir_path,
        None,
        st,
        val,
        false,
    ));

    // 11. Volume DELETE
    let resp = client
        .delete(format!("{host}{vol_path}"))
        .bearer_auth(&opts.token)
        .send()
        .await?;
    let st = resp.status().as_u16();
    let text = resp.text().await.unwrap_or_default();
    cases.push(VcrCase {
        name: "volume_delete_file".to_string(),
        description: "DELETE file from Unity Catalog Volume".to_string(),
        request: VcrRequest {
            method: "DELETE".to_string(),
            path: vol_path,
            headers: BTreeMap::new(),
            body: None,
            body_text: None,
            expect_unauthenticated: false,
        },
        response: VcrResponse {
            status: st,
            headers: BTreeMap::new(),
            body: None,
            body_text: if text.is_empty() { None } else { Some(text) },
        },
    });

    Ok(cases)
}

#[allow(clippy::too_many_arguments)]
fn make_json_case(
    name: &str,
    description: &str,
    method: &str,
    path: &str,
    req_body: Option<Value>,
    status: u16,
    resp_body: Value,
    expect_unauthenticated: bool,
) -> VcrCase {
    VcrCase {
        name: name.to_string(),
        description: description.to_string(),
        request: VcrRequest {
            method: method.to_string(),
            path: path.to_string(),
            headers: BTreeMap::new(),
            body: req_body,
            body_text: None,
            expect_unauthenticated,
        },
        response: VcrResponse {
            status,
            headers: BTreeMap::new(),
            body: Some(resp_body),
            body_text: None,
        },
    }
}

#[allow(clippy::too_many_arguments)]
async fn exec_sql_and_poll(
    client: &Client,
    host: &str,
    token: &str,
    warehouse_id: &str,
    sql: &str,
    disposition: Option<&str>,
    format: Option<&str>,
    parameters: &[Value],
) -> Result<(u16, Value), VcrError> {
    let mut payload = json!({
        "statement": sql,
        "warehouse_id": warehouse_id,
        "wait_timeout": "30s",
        "on_wait_timeout": "CONTINUE",
    });
    if let Some(d) = disposition {
        payload["disposition"] = json!(d);
    }
    if let Some(f) = format {
        payload["format"] = json!(f);
    }
    if !parameters.is_empty() {
        payload["parameters"] = json!(parameters);
    }

    let resp = client
        .post(format!("{host}/api/2.0/sql/statements"))
        .bearer_auth(token)
        .json(&payload)
        .send()
        .await?;
    let mut status = resp.status().as_u16();
    let mut val: Value = resp.json().await.unwrap_or_else(|_| json!({}));

    for _ in 0..20 {
        let state = val.pointer("/status/state").and_then(Value::as_str);
        if !matches!(state, Some("PENDING") | Some("RUNNING")) {
            break;
        }
        let Some(stmt_id) = val.get("statement_id").and_then(Value::as_str) else {
            break;
        };
        tokio::time::sleep(Duration::from_millis(500)).await;
        let poll = client
            .get(format!("{host}/api/2.0/sql/statements/{stmt_id}"))
            .bearer_auth(token)
            .send()
            .await?;
        status = poll.status().as_u16();
        val = poll.json().await.unwrap_or_else(|_| json!({}));
    }

    Ok((status, val))
}

/// Replay all JSON cassettes in `fixtures_dir` against an isolated in-process `sqlhoused` router
/// seeded with the matching `workspace.sqlhouse_vcr_capture` Delta table & volume.
pub async fn replay_fixtures(fixtures_dir: &Path, strict_diff: bool) -> Result<usize, VcrError> {
    let findings = audit_dir(fixtures_dir)?;
    if !findings.is_empty() {
        for f in &findings {
            tracing::error!(location = %f.location, rule = f.rule, "secret leak finding");
        }
        return Err(VcrError::LeakAuditFailed(findings.len()));
    }

    let tmp = tempfile::tempdir()?;
    let local_wh = "local-wh-0001";
    let catalog = sqlhouse_catalog::CatalogStore::open(tmp.path(), local_wh)
        .await
        .map_err(|e| VcrError::Replay(e.to_string()))?;
    let auth = sqlhouse_catalog::AuthManager::new(sqlhouse_catalog::AuthConfig::default())
        .map_err(|e| VcrError::Replay(e.to_string()))?;
    let chunks = sqlhouse_engine::ChunkStore::new(None, None, None);
    let engine = sqlhouse_engine::SqlEngine::new(catalog.clone(), chunks, "http://127.0.0.1:8086");

    // Seed matching fixture schema, Delta table, and volume.
    catalog
        .create_schema(
            sqlhouse_catalog::CreateSchemaRequest {
                name: "sqlhouse_vcr_capture".to_string(),
                catalog_name: "workspace".to_string(),
                comment: None,
                properties: BTreeMap::new(),
            },
            "vcr-replay",
        )
        .await
        .map_err(|e| VcrError::Replay(e.to_string()))?;

    let schema = std::sync::Arc::new(arrow::datatypes::Schema::new(vec![
        arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
        arrow::datatypes::Field::new("name", arrow::datatypes::DataType::Utf8, false),
        arrow::datatypes::Field::new("score", arrow::datatypes::DataType::Float64, false),
    ]));
    let batch = arrow::array::RecordBatch::try_new(
        schema,
        vec![
            std::sync::Arc::new(arrow::array::Int64Array::from(vec![1, 2, 3])),
            std::sync::Arc::new(arrow::array::StringArray::from(vec![
                "alpha", "beta", "gamma",
            ])),
            std::sync::Arc::new(arrow::array::Float64Array::from(vec![10.5, 20.0, 30.25])),
        ],
    )
    .map_err(|e| VcrError::Replay(e.to_string()))?;
    catalog
        .write_delta_table(
            "workspace",
            "sqlhouse_vcr_capture",
            "events",
            vec![batch],
            sqlhouse_catalog::store_save_mode_overwrite(),
            "vcr-replay",
        )
        .await
        .map_err(|e| VcrError::Replay(e.to_string()))?;

    catalog
        .create_volume(
            sqlhouse_catalog::CreateVolumeRequest {
                name: "sample_vol".to_string(),
                catalog_name: "workspace".to_string(),
                schema_name: "sqlhouse_vcr_capture".to_string(),
                volume_type: Some("MANAGED".to_string()),
                storage_location: None,
                comment: None,
            },
            "vcr-replay",
        )
        .await
        .map_err(|e| VcrError::Replay(e.to_string()))?;

    let admin_principal = auth
        .principal("sqlhouse-admin")
        .ok_or_else(|| VcrError::Replay("missing sqlhouse-admin principal".into()))?;
    let local_token = auth
        .mint_for_principal(&admin_principal)
        .map_err(|e| VcrError::Replay(e.to_string()))?;

    let router = sqlhouse_api::build_router(sqlhouse_api::AppState::new(catalog, engine, auth));

    let mut total_cases = 0usize;
    let mut total_diffs = 0usize;

    let mut paths: Vec<PathBuf> = Vec::new();
    for entry in std::fs::read_dir(fixtures_dir)? {
        let p = entry?.path();
        if p.extension().and_then(|e| e.to_str()) == Some("json") {
            paths.push(p);
        }
    }
    paths.sort();

    for path in paths {
        let cassette = VcrCassette::load(&path)?;
        for case in &cassette.cases {
            total_cases += 1;
            let req_bytes = if let Some(mut body) = case.request.body.clone() {
                if let Some(obj) = body.as_object_mut() {
                    if obj.contains_key("warehouse_id") {
                        obj.insert("warehouse_id".to_string(), json!(local_wh));
                    }
                }
                serde_json::to_vec(&body)?
            } else if let Some(text) = &case.request.body_text {
                text.as_bytes().to_vec()
            } else {
                Vec::new()
            };

            let method = http::Method::from_bytes(case.request.method.as_bytes())
                .map_err(|e| VcrError::Replay(format!("invalid method: {e}")))?;

            let mut builder = http::Request::builder()
                .method(method)
                .uri(&case.request.path);
            if case.request.expect_unauthenticated {
                builder = builder.header(http::header::AUTHORIZATION, "Bearer invalid-token");
            } else {
                builder =
                    builder.header(http::header::AUTHORIZATION, format!("Bearer {local_token}"));
            }
            if case.request.body.is_some() {
                builder = builder.header(http::header::CONTENT_TYPE, "application/json");
            }
            let req = builder
                .body(axum::body::Body::from(req_bytes))
                .map_err(|e| VcrError::Replay(e.to_string()))?;

            let Ok(resp) = tower::ServiceExt::oneshot(router.clone(), req).await;
            let actual_status = resp.status().as_u16();
            let body_bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
                .await
                .map_err(|e| VcrError::Replay(e.to_string()))?;
            let actual_json = if body_bytes.is_empty() {
                None
            } else {
                serde_json::from_slice::<Value>(&body_bytes).ok()
            };

            if strict_diff {
                let diffs = crate::diff::compare_case_response(
                    &case.name,
                    case.response.status,
                    actual_status,
                    case.response.body.as_ref(),
                    actual_json.as_ref(),
                );
                for d in &diffs {
                    tracing::error!(
                        case = %d.case_name,
                        path = %d.path,
                        expected = %d.expected,
                        actual = %d.actual,
                        "strict-diff mismatch"
                    );
                }
                total_diffs += diffs.len();
            }
        }
    }

    if total_diffs > 0 {
        return Err(VcrError::StrictDiffFailed(total_diffs));
    }
    Ok(total_cases)
}
