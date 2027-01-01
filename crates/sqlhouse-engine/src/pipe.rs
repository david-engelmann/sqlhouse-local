use std::collections::BTreeMap;

use pipesql_core::lexer::{tokenize, TokenKind};
use pipesql_core::{compile_with_schemas, CompileOptions, Dialect, PipeDialect};

use crate::error::EngineError;

/// Return `true` if `sql` uses Databricks SQL Pipe Syntax (`|>`) outside string literals/comments.
pub fn contains_pipe_operator(sql: &str) -> bool {
    match tokenize(sql) {
        Ok(tokens) => tokens.iter().any(|t| matches!(t.kind, TokenKind::Pipe)),
        Err(_) => sql.contains("|>"),
    }
}

/// If `sql` contains pipe syntax (`|>`), validate and compile it via `pipesql-core`
/// (`PipeDialect::Databricks` -> `Dialect::DataFusion`). Otherwise return `sql` unchanged.
pub fn lower_if_pipe_sql(
    sql: &str,
    schemas: &BTreeMap<String, Vec<String>>,
) -> Result<(String, bool), EngineError> {
    if !contains_pipe_operator(sql) {
        return Ok((sql.to_string(), false));
    }

    let opts = CompileOptions {
        dialect: Dialect::DataFusion,
        source_dialect: PipeDialect::Databricks,
        pretty: false,
    };

    let compiled = compile_with_schemas(sql.trim().trim_end_matches(';'), &opts, schemas)
        .map_err(|err| EngineError::syntax(err.to_string()))?;

    Ok((compiled, true))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lowers_databricks_pipe_sql_to_datafusion() {
        let schemas = BTreeMap::new();
        let (sql, lowered) =
            lower_if_pipe_sql("FROM events |> WHERE status = 'OK' |> LIMIT 5", &schemas).unwrap();
        assert!(lowered);
        assert!(sql.to_ascii_uppercase().contains("SELECT"));
        assert!(sql.contains("events"));
    }

    #[test]
    fn leaves_string_literal_pipe_untouched() {
        let schemas = BTreeMap::new();
        let input = "SELECT 'a |> b' AS txt";
        let (sql, lowered) = lower_if_pipe_sql(input, &schemas).unwrap();
        assert!(!lowered);
        assert_eq!(sql, input);
    }

    #[test]
    fn rejects_google_only_pipe_operator_in_databricks_mode() {
        let schemas = BTreeMap::new();
        let err = lower_if_pipe_sql("FROM events |> RENAME a AS b", &schemas).unwrap_err();
        assert_eq!(err.sql_state(), Some("42601"));
    }
}
