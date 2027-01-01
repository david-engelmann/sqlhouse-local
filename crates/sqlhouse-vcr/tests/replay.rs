use std::collections::BTreeMap;

use serde_json::json;
use sqlhouse_vcr::{replay_fixtures, VcrCase, VcrCassette, VcrRequest, VcrResponse};
use tempfile::tempdir;

#[tokio::test]
async fn strict_diff_replay_passes_on_matching_scrubbed_cassette() {
    let tmp = tempdir().unwrap();
    let cassette = VcrCassette {
        schema_version: 1,
        source: "synthetic-unit-test".to_string(),
        captured_date: "2026-12-29".to_string(),
        cases: vec![
            VcrCase {
                name: "inline_select".to_string(),
                description: "INLINE JSON_ARRAY SELECT".to_string(),
                request: VcrRequest {
                    method: "POST".to_string(),
                    path: "/api/2.0/sql/statements".to_string(),
                    headers: BTreeMap::new(),
                    body: Some(json!({
                        "statement": "SELECT id, name FROM workspace.sqlhouse_vcr_capture.events ORDER BY id",
                        "warehouse_id": "<WAREHOUSE_ID>",
                        "disposition": "INLINE",
                        "format": "JSON_ARRAY"
                    })),
                    body_text: None,
                    expect_unauthenticated: false,
                },
                response: VcrResponse {
                    status: 200,
                    headers: BTreeMap::new(),
                    body: Some(json!({
                        "statement_id": "<STATEMENT_ID>",
                        "status": { "state": "SUCCEEDED" },
                        "manifest": {
                            "format": "JSON_ARRAY",
                            "schema": {
                                "column_count": 2,
                                "columns": [
                                    { "name": "id", "type_text": "BIGINT", "type_name": "LONG", "position": 0 },
                                    { "name": "name", "type_text": "STRING", "type_name": "STRING", "position": 1 }
                                ]
                            },
                            "total_row_count": 3
                        },
                        "result": {
                            "data_array": [
                                ["1", "alpha"],
                                ["2", "beta"],
                                ["3", "gamma"]
                            ]
                        }
                    })),
                    body_text: None,
                },
            },
            VcrCase {
                name: "pipe_select".to_string(),
                description: "Pipe SQL query".to_string(),
                request: VcrRequest {
                    method: "POST".to_string(),
                    path: "/api/2.0/sql/statements".to_string(),
                    headers: BTreeMap::new(),
                    body: Some(json!({
                        "statement": "FROM workspace.sqlhouse_vcr_capture.events |> WHERE id >= 2 |> SELECT id, name |> ORDER BY id",
                        "warehouse_id": "<WAREHOUSE_ID>"
                    })),
                    body_text: None,
                    expect_unauthenticated: false,
                },
                response: VcrResponse {
                    status: 200,
                    headers: BTreeMap::new(),
                    body: Some(json!({
                        "statement_id": "<STATEMENT_ID>",
                        "status": { "state": "SUCCEEDED" },
                        "result": {
                            "data_array": [["2", "beta"], ["3", "gamma"]]
                        }
                    })),
                    body_text: None,
                },
            },
            VcrCase {
                name: "unauth_401".to_string(),
                description: "Bad token returns 401".to_string(),
                request: VcrRequest {
                    method: "GET".to_string(),
                    path: "/api/2.0/sql/warehouses".to_string(),
                    headers: BTreeMap::new(),
                    body: None,
                    body_text: None,
                    expect_unauthenticated: true,
                },
                response: VcrResponse {
                    status: 401,
                    headers: BTreeMap::new(),
                    body: Some(json!({
                        "error_code": 401,
                        "message": "Credential was not sent or was of an unsupported type for this API."
                    })),
                    body_text: None,
                },
            },
            VcrCase {
                name: "missing_stmt_404".to_string(),
                description: "Unknown statement returns 404".to_string(),
                request: VcrRequest {
                    method: "GET".to_string(),
                    path: "/api/2.0/sql/statements/00000000-0000-0000-0000-000000000000"
                        .to_string(),
                    headers: BTreeMap::new(),
                    body: None,
                    body_text: None,
                    expect_unauthenticated: false,
                },
                response: VcrResponse {
                    status: 404,
                    headers: BTreeMap::new(),
                    body: Some(json!({
                        "error_code": "NOT_FOUND",
                        "message": "Statement not found"
                    })),
                    body_text: None,
                },
            },
        ],
    };
    cassette.save(&tmp.path().join("synthetic.json")).unwrap();
    let count = replay_fixtures(tmp.path(), true).await.unwrap();
    assert_eq!(count, 4);
}
