use serde_json::Value;

/// Single structural or semantic diff entry discovered during `--strict-diff` replay.
#[derive(Debug, Clone)]
pub struct DiffMismatch {
    pub case_name: String,
    pub path: String,
    pub expected: String,
    pub actual: String,
}

/// Compare HTTP status and JSON wire shape between a scrubbed recorded cassette response
/// and a live replay response from `sqlhoused`.
pub fn compare_case_response(
    case_name: &str,
    expected_status: u16,
    actual_status: u16,
    expected_body: Option<&Value>,
    actual_body: Option<&Value>,
) -> Vec<DiffMismatch> {
    let mut diffs = Vec::new();
    if expected_status != actual_status {
        diffs.push(DiffMismatch {
            case_name: case_name.to_string(),
            path: "$http_status".to_string(),
            expected: expected_status.to_string(),
            actual: actual_status.to_string(),
        });
        return diffs;
    }

    if let (Some(exp), Some(act)) = (expected_body, actual_body) {
        compare_json(case_name, "$", exp, act, &mut diffs);
    }
    diffs
}

fn compare_json(
    case_name: &str,
    path: &str,
    expected: &Value,
    actual: &Value,
    diffs: &mut Vec<DiffMismatch>,
) {
    // Allow dynamic server-assigned fields to differ in value as long as type matches.
    let key = path.rsplit('.').next().unwrap_or(path);
    let is_dynamic_scalar = matches!(
        key,
        "statement_id"
            | "request_id"
            | "expiration"
            | "external_link"
            | "internal_link"
            | "next_chunk_internal_link"
            | "next_chunk_external_link"
            | "byte_count"
            | "total_byte_count"
            | "last_modified"
            | "message"
    );

    match (expected, actual) {
        (Value::Object(em), Value::Object(am)) => {
            for (k, ev) in em {
                let child_path = format!("{path}.{k}");
                // Optional Databricks detail arrays or tracing metadata vary by backend version.
                if matches!(
                    k.as_str(),
                    "details"
                        | "truncated"
                        | "chunks"
                        | "total_chunk_count"
                        | "row_offset"
                        | "row_count"
                        | "chunk_index"
                ) {
                    if let Some(av) = am.get(k) {
                        if json_kind(ev) != json_kind(av) {
                            diffs.push(DiffMismatch {
                                case_name: case_name.to_string(),
                                path: child_path,
                                expected: json_kind(ev).to_string(),
                                actual: json_kind(av).to_string(),
                            });
                        }
                    }
                    continue;
                }
                match am.get(k) {
                    Some(av) => compare_json(case_name, &child_path, ev, av, diffs),
                    None => {
                        diffs.push(DiffMismatch {
                            case_name: case_name.to_string(),
                            path: child_path,
                            expected: json_kind(ev).to_string(),
                            actual: "<missing>".to_string(),
                        });
                    }
                }
            }
        }
        (Value::Array(ea), Value::Array(aa)) => {
            if !ea.is_empty()
                && !aa.is_empty()
                && (key == "columns" || key == "data_array")
                && ea.len() != aa.len()
            {
                diffs.push(DiffMismatch {
                    case_name: case_name.to_string(),
                    path: format!("{path}.length"),
                    expected: ea.len().to_string(),
                    actual: aa.len().to_string(),
                });
            }
            for (idx, (ev, av)) in ea.iter().zip(aa.iter()).enumerate() {
                compare_json(case_name, &format!("{path}[{idx}]"), ev, av, diffs);
            }
        }
        (Value::String(es), Value::String(as_)) => {
            if is_dynamic_scalar || es.starts_with('<') || es.contains("redacted.invalid") {
                return;
            }
            // Enforce exact enum values for state/format/error_code/sql_state/type_name.
            if matches!(
                key,
                "state" | "format" | "error_code" | "sql_state" | "type_name"
            ) && !es.eq_ignore_ascii_case(as_)
            {
                diffs.push(DiffMismatch {
                    case_name: case_name.to_string(),
                    path: path.to_string(),
                    expected: es.clone(),
                    actual: as_.clone(),
                });
            }
        }
        (Value::Bool(eb), Value::Bool(ab)) => {
            if eb != ab && !is_dynamic_scalar {
                diffs.push(DiffMismatch {
                    case_name: case_name.to_string(),
                    path: path.to_string(),
                    expected: eb.to_string(),
                    actual: ab.to_string(),
                });
            }
        }
        (Value::Number(_), Value::Number(_)) | (Value::Null, Value::Null) => {}
        (ev, av) => {
            diffs.push(DiffMismatch {
                case_name: case_name.to_string(),
                path: path.to_string(),
                expected: json_kind(ev).to_string(),
                actual: json_kind(av).to_string(),
            });
        }
    }
}

fn json_kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}
