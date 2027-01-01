use std::collections::{BTreeMap, BTreeSet};

use arrow::datatypes::TimeUnit;
use chrono::{DateTime, NaiveDate, NaiveDateTime};
use datafusion::common::metadata::ScalarAndMetadata;
use datafusion::common::{ParamValues, ScalarValue};
use serde::{Deserialize, Serialize};

use crate::error::EngineError;

/// Databricks SQL Statement Execution API parameter entry.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatementParameter {
    pub name: String,
    #[serde(default)]
    pub value: Option<String>,
    #[serde(rename = "type", default)]
    pub param_type: Option<String>,
}

/// Output of scanning and rewriting `:param` markers to DataFusion `$param` placeholders.
#[derive(Debug, Clone)]
pub struct BoundQuery {
    pub sql: String,
    pub referenced_params: Vec<String>,
}

/// Rewrite `:name` markers outside strings, quoted identifiers, and comments into `$name`,
/// leaving `::type` casts untouched.
pub fn rewrite_named_params(sql: &str) -> BoundQuery {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut referenced = BTreeSet::new();
    let mut i = 0;

    while i < bytes.len() {
        let ch = bytes[i];

        // Single-line comment --
        if ch == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            let start = i;
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            out.push_str(&sql[start..i]);
            continue;
        }

        // Block comment /* ... */
        if ch == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            let start = i;
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            out.push_str(&sql[start..i]);
            continue;
        }

        // Single-quoted string literal ('...' with '' escape or \' escape)
        if ch == b'\'' {
            let start = i;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\\' && i + 1 < bytes.len() {
                    i += 2;
                    continue;
                }
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push_str(&sql[start..i]);
            continue;
        }

        // Double-quoted or backtick-quoted identifier
        if ch == b'"' || ch == b'`' {
            let quote = ch;
            let start = i;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == quote {
                    if i + 1 < bytes.len() && bytes[i + 1] == quote {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push_str(&sql[start..i]);
            continue;
        }

        // PostgreSQL-style cast `::` — emit verbatim
        if ch == b':' && i + 1 < bytes.len() && bytes[i + 1] == b':' {
            out.push_str("::");
            i += 2;
            continue;
        }

        // Named parameter marker `:ident`
        if ch == b':' && i + 1 < bytes.len() && is_ident_start(bytes[i + 1]) {
            let prev_is_ident_or_colon =
                i > 0 && (is_ident_continue(bytes[i - 1]) || bytes[i - 1] == b':');
            if !prev_is_ident_or_colon {
                let start = i + 1;
                let mut end = start + 1;
                while end < bytes.len() && is_ident_continue(bytes[end]) {
                    end += 1;
                }
                let name = &sql[start..end];
                referenced.insert(name.to_string());
                out.push('$');
                out.push_str(name);
                i = end;
                continue;
            }
        }

        // Safe UTF-8 char step
        let rest = &sql[i..];
        if let Some(c) = rest.chars().next() {
            out.push(c);
            i += c.len_utf8();
        } else {
            break;
        }
    }

    BoundQuery {
        sql: out,
        referenced_params: referenced.into_iter().collect(),
    }
}

/// Rewrite `:param` markers and build DataFusion [`ParamValues`].
pub fn bind_parameters(
    sql: &str,
    parameters: &[StatementParameter],
) -> Result<(String, ParamValues), EngineError> {
    let rewritten = rewrite_named_params(sql);
    let mut provided: BTreeMap<String, &StatementParameter> = BTreeMap::new();
    for p in parameters {
        let name = p.name.trim().trim_start_matches(':');
        if name.is_empty() || !name.bytes().all(is_ident_continue) {
            return Err(EngineError::InvalidRequest(format!(
                "invalid parameter name: '{}'",
                p.name
            )));
        }
        provided.insert(name.to_string(), p);
    }

    let mut map: std::collections::HashMap<String, ScalarAndMetadata> =
        std::collections::HashMap::new();
    for name in &rewritten.referenced_params {
        let param = provided.get(name).ok_or_else(|| {
            EngineError::UnboundParameter(format!(
                "Found the unbound parameter: {name}. Please, fix `args` and provide a mapping of the parameter to either a SQL literal or collection constructor."
            ))
        })?;
        let scalar = parse_scalar_value(param)?;
        map.insert(name.clone(), ScalarAndMetadata::from(scalar));
    }

    Ok((rewritten.sql, ParamValues::Map(map)))
}

/// Parse a Databricks parameter descriptor into a DataFusion [`ScalarValue`].
pub fn parse_scalar_value(param: &StatementParameter) -> Result<ScalarValue, EngineError> {
    let type_hint = param
        .param_type
        .as_deref()
        .unwrap_or("STRING")
        .trim()
        .to_ascii_uppercase();

    let Some(raw) = param.value.as_deref() else {
        return Ok(match type_hint.as_str() {
            "INT" | "INTEGER" => ScalarValue::Int32(None),
            "LONG" | "BIGINT" => ScalarValue::Int64(None),
            "SHORT" | "SMALLINT" => ScalarValue::Int16(None),
            "BYTE" | "TINYINT" => ScalarValue::Int8(None),
            "FLOAT" => ScalarValue::Float32(None),
            "DOUBLE" => ScalarValue::Float64(None),
            "BOOLEAN" | "BOOL" => ScalarValue::Boolean(None),
            "DATE" => ScalarValue::Date32(None),
            "TIMESTAMP" => ScalarValue::TimestampMicrosecond(None, Some("UTC".into())),
            _ => ScalarValue::Utf8(None),
        });
    };

    match type_hint.as_str() {
        "INT" | "INTEGER" => raw
            .parse::<i32>()
            .map(|v| ScalarValue::Int32(Some(v)))
            .map_err(|_| invalid_param_val(param, raw, "INT")),
        "LONG" | "BIGINT" => raw
            .parse::<i64>()
            .map(|v| ScalarValue::Int64(Some(v)))
            .map_err(|_| invalid_param_val(param, raw, "BIGINT")),
        "SHORT" | "SMALLINT" => raw
            .parse::<i16>()
            .map(|v| ScalarValue::Int16(Some(v)))
            .map_err(|_| invalid_param_val(param, raw, "SMALLINT")),
        "BYTE" | "TINYINT" => raw
            .parse::<i8>()
            .map(|v| ScalarValue::Int8(Some(v)))
            .map_err(|_| invalid_param_val(param, raw, "TINYINT")),
        "FLOAT" => raw
            .parse::<f32>()
            .map(|v| ScalarValue::Float32(Some(v)))
            .map_err(|_| invalid_param_val(param, raw, "FLOAT")),
        "DOUBLE" => raw
            .parse::<f64>()
            .map(|v| ScalarValue::Float64(Some(v)))
            .map_err(|_| invalid_param_val(param, raw, "DOUBLE")),
        "BOOLEAN" | "BOOL" => match raw.to_ascii_lowercase().as_str() {
            "true" | "1" => Ok(ScalarValue::Boolean(Some(true))),
            "false" | "0" => Ok(ScalarValue::Boolean(Some(false))),
            _ => Err(invalid_param_val(param, raw, "BOOLEAN")),
        },
        "DATE" => {
            let date = NaiveDate::parse_from_str(raw, "%Y-%m-%d")
                .map_err(|_| invalid_param_val(param, raw, "DATE"))?;
            let epoch = NaiveDate::from_ymd_opt(1970, 1, 1)
                .ok_or_else(|| EngineError::Execution("epoch construction failed".into()))?;
            let days = (date - epoch).num_days() as i32;
            Ok(ScalarValue::Date32(Some(days)))
        }
        "TIMESTAMP" => {
            let micros = if let Ok(dt) = DateTime::parse_from_rfc3339(raw) {
                dt.timestamp_micros()
            } else if let Ok(ndt) = NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S") {
                ndt.and_utc().timestamp_micros()
            } else {
                return Err(invalid_param_val(param, raw, "TIMESTAMP"));
            };
            let _ = TimeUnit::Microsecond;
            Ok(ScalarValue::TimestampMicrosecond(
                Some(micros),
                Some("UTC".into()),
            ))
        }
        _ => Ok(ScalarValue::Utf8(Some(raw.to_string()))),
    }
}

fn invalid_param_val(param: &StatementParameter, raw: &str, expected: &str) -> EngineError {
    EngineError::InvalidRequest(format!(
        "invalid value '{raw}' for parameter '{}' of type {expected}",
        param.name
    ))
}

fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}

fn is_ident_continue(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn rewrites_only_unquoted_single_colon_params() {
        let sql = "SELECT ':ignored', col::INT, :region, /* :comment */ :min_val -- :line\nFROM t";
        let bound = rewrite_named_params(sql);
        assert_eq!(
            bound.sql,
            "SELECT ':ignored', col::INT, $region, /* :comment */ $min_val -- :line\nFROM t"
        );
        assert_eq!(bound.referenced_params, vec!["min_val", "region"]);
    }

    #[test]
    fn missing_param_returns_unbound_error() {
        let err = bind_parameters("SELECT :missing", &[]).unwrap_err();
        assert_eq!(err.sql_state(), Some("42P02"));
        assert!(err
            .to_service_error()
            .message
            .contains("UNBOUND_SQL_PARAMETER"));
    }

    proptest! {
        #[test]
        fn quoted_strings_are_never_rewritten(body in "[a-zA-Z0-9_ :]{0,32}") {
            let sql = format!("SELECT '{body}'");
            let bound = rewrite_named_params(&sql);
            prop_assert_eq!(bound.sql, sql);
            prop_assert!(bound.referenced_params.is_empty());
        }

        #[test]
        fn valid_param_names_always_bind(name in "[a-zA-Z_][a-zA-Z0-9_]{0,16}", val in ".*") {
            let sql = format!("SELECT :{name}");
            let params = vec![StatementParameter {
                name: name.clone(),
                value: Some(val.clone()),
                param_type: Some("STRING".to_string()),
            }];
            let (rewritten, pv) = bind_parameters(&sql, &params).unwrap();
            prop_assert_eq!(rewritten, format!("SELECT ${name}"));
            if let ParamValues::Map(m) = pv {
                prop_assert_eq!(m.get(&name).map(|v| &v.value), Some(&ScalarValue::Utf8(Some(val))));
            } else {
                prop_assert!(false, "expected map param values");
            }
        }
    }
}
