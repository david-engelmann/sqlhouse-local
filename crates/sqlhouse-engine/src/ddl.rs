use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::execution::context::SessionContext;

use sqlhouse_catalog::{
    store_save_mode_append, store_save_mode_overwrite, AuthManager, CatalogStore,
    CreateSchemaRequest, CreateTableRequest, CreateVolumeRequest, Principal, Privilege,
    TableColumnInfo,
};

use crate::engine::{enforce_plan_rbac, map_datafusion_error};
use crate::error::EngineError;

/// Attempt to parse and execute a metadata (`SHOW`/`DESCRIBE`), DDL (`CREATE`/`DROP`),
/// or DML (`INSERT`) statement against `catalog` and DataFusion with full RBAC enforcement.
///
/// Returns `Ok(None)` if `sql` is a regular query to execute through DataFusion.
pub async fn try_execute_ddl_dml(
    catalog: &CatalogStore,
    ctx: &SessionContext,
    sql: &str,
    default_catalog: &str,
    default_schema: &str,
    principal: &Principal,
) -> Result<Option<RecordBatch>, EngineError> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let words = tokenize_leading_words(trimmed, 8);
    let first = words.first().map(String::as_str).unwrap_or("");
    let second = words.get(1).map(String::as_str).unwrap_or("");

    match (first, second) {
        ("SHOW", "CATALOGS") => handle_show_catalogs(catalog, principal).await.map(Some),
        ("SHOW", "SCHEMAS") | ("SHOW", "DATABASES") => {
            handle_show_schemas(catalog, trimmed, default_catalog, principal)
                .await
                .map(Some)
        }
        ("SHOW", "TABLES") => {
            handle_show_tables(catalog, trimmed, default_catalog, default_schema, principal)
                .await
                .map(Some)
        }
        ("SHOW", "VOLUMES") => {
            handle_show_volumes(catalog, trimmed, default_catalog, default_schema, principal)
                .await
                .map(Some)
        }
        ("DESCRIBE", _) | ("DESC", _) => {
            handle_describe(catalog, trimmed, default_catalog, default_schema, principal)
                .await
                .map(Some)
        }
        ("CREATE", "SCHEMA") | ("CREATE", "DATABASE") => {
            handle_create_schema(catalog, trimmed, default_catalog, principal)
                .await
                .map(Some)
        }
        ("DROP", "SCHEMA") | ("DROP", "DATABASE") => {
            handle_drop_schema(catalog, trimmed, default_catalog, principal)
                .await
                .map(Some)
        }
        ("CREATE", "TABLE") => handle_create_table(
            catalog,
            ctx,
            trimmed,
            default_catalog,
            default_schema,
            principal,
        )
        .await
        .map(Some),
        ("DROP", "TABLE") => {
            handle_drop_table(catalog, trimmed, default_catalog, default_schema, principal)
                .await
                .map(Some)
        }
        ("CREATE", "VOLUME") => {
            handle_create_volume(catalog, trimmed, default_catalog, default_schema, principal)
                .await
                .map(Some)
        }
        ("DROP", "VOLUME") => {
            handle_drop_volume(catalog, trimmed, default_catalog, default_schema, principal)
                .await
                .map(Some)
        }
        ("INSERT", "INTO") | ("INSERT", "OVERWRITE") => handle_insert(
            catalog,
            ctx,
            trimmed,
            default_catalog,
            default_schema,
            principal,
        )
        .await
        .map(Some),
        _ => Ok(None),
    }
}

async fn handle_show_catalogs(
    catalog: &CatalogStore,
    principal: &Principal,
) -> Result<RecordBatch, EngineError> {
    let names: Vec<String> = catalog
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
    RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(names))])
        .map_err(|e| EngineError::Execution(e.to_string()))
}

async fn handle_show_schemas(
    catalog: &CatalogStore,
    sql: &str,
    default_catalog: &str,
    principal: &Principal,
) -> Result<RecordBatch, EngineError> {
    let rest = skip_words(sql, 2);
    let cat = if let Some(after_in) = strip_keyword_prefix(rest, "IN") {
        let ident = take_identifier(after_in.trim()).0;
        clean_ident(&ident)
    } else {
        default_catalog.to_string()
    };
    let names: Vec<String> = catalog
        .list_schemas(&cat)
        .await?
        .into_iter()
        .filter(|s| AuthManager::has_privilege(principal, Privilege::UseSchema, &s.full_name))
        .map(|s| s.name)
        .collect();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "databaseName",
        DataType::Utf8,
        false,
    )]));
    RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(names))])
        .map_err(|e| EngineError::Execution(e.to_string()))
}

async fn handle_show_tables(
    catalog: &CatalogStore,
    sql: &str,
    default_catalog: &str,
    default_schema: &str,
    principal: &Principal,
) -> Result<RecordBatch, EngineError> {
    let (cat, sch) = parse_optional_in_schema(skip_words(sql, 2), default_catalog, default_schema)?;
    let tables: Vec<_> = catalog
        .list_tables(&cat, &sch)
        .await?
        .into_iter()
        .filter(|t| AuthManager::has_privilege(principal, Privilege::Select, &t.full_name))
        .collect();
    let schema_col: Vec<String> = tables.iter().map(|t| t.schema_name.clone()).collect();
    let name_col: Vec<String> = tables.iter().map(|t| t.name.clone()).collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("database", DataType::Utf8, false),
        Field::new("tableName", DataType::Utf8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(schema_col)),
            Arc::new(StringArray::from(name_col)),
        ],
    )
    .map_err(|e| EngineError::Execution(e.to_string()))
}

async fn handle_show_volumes(
    catalog: &CatalogStore,
    sql: &str,
    default_catalog: &str,
    default_schema: &str,
    principal: &Principal,
) -> Result<RecordBatch, EngineError> {
    let (cat, sch) = parse_optional_in_schema(skip_words(sql, 2), default_catalog, default_schema)?;
    let vols: Vec<_> = catalog
        .list_volumes(&cat, &sch)
        .await?
        .into_iter()
        .filter(|v| AuthManager::has_privilege(principal, Privilege::ReadVolume, &v.full_name))
        .collect();
    let database_col: Vec<String> = vols.iter().map(|v| v.schema_name.clone()).collect();
    let name_col: Vec<String> = vols.iter().map(|v| v.name.clone()).collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("database", DataType::Utf8, false),
        Field::new("volume_name", DataType::Utf8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(database_col)),
            Arc::new(StringArray::from(name_col)),
        ],
    )
    .map_err(|e| EngineError::Execution(e.to_string()))
}

async fn handle_describe(
    catalog: &CatalogStore,
    sql: &str,
    default_catalog: &str,
    default_schema: &str,
    principal: &Principal,
) -> Result<RecordBatch, EngineError> {
    let mut rest = skip_words(sql, 1);
    if let Some(after_table) = strip_keyword_prefix(rest, "TABLE") {
        rest = after_table;
    }
    let (ident, _) = take_identifier(rest.trim());
    let (cat, sch, tbl) = resolve_three_part_name(&ident, default_catalog, default_schema)?;
    let full = format!("{cat}.{sch}.{tbl}");
    AuthManager::require_privilege(principal, Privilege::Select, &full)
        .map_err(|e| EngineError::PermissionDenied(e.to_string()))?;

    let info = catalog.get_table(&full).await?;
    let col_names: Vec<String> = info.columns.iter().map(|c| c.name.clone()).collect();
    let data_types: Vec<String> = info
        .columns
        .iter()
        .map(|c| c.type_text.to_ascii_lowercase())
        .collect();
    let comments: Vec<Option<String>> = info.columns.iter().map(|c| c.comment.clone()).collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("col_name", DataType::Utf8, false),
        Field::new("data_type", DataType::Utf8, false),
        Field::new("comment", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(col_names)),
            Arc::new(StringArray::from(data_types)),
            Arc::new(StringArray::from(comments)),
        ],
    )
    .map_err(|e| EngineError::Execution(e.to_string()))
}

async fn handle_create_schema(
    catalog: &CatalogStore,
    sql: &str,
    default_catalog: &str,
    principal: &Principal,
) -> Result<RecordBatch, EngineError> {
    let (if_not_exists, rest) = strip_if_not_exists(skip_words(sql, 2));
    let (ident, _) = take_identifier(rest.trim());
    let (cat, sch) = resolve_two_part_name(&ident, default_catalog)?;

    AuthManager::require_privilege(principal, Privilege::CreateSchema, &cat)
        .map_err(|e| EngineError::PermissionDenied(e.to_string()))?;

    let full = format!("{cat}.{sch}");
    if if_not_exists && catalog.schema_exists(&full).await {
        return empty_ok_batch();
    }
    catalog
        .create_schema(
            CreateSchemaRequest {
                name: sch,
                catalog_name: cat,
                comment: None,
                properties: BTreeMap::new(),
            },
            &principal.display_name,
        )
        .await?;
    empty_ok_batch()
}

async fn handle_drop_schema(
    catalog: &CatalogStore,
    sql: &str,
    default_catalog: &str,
    principal: &Principal,
) -> Result<RecordBatch, EngineError> {
    let (if_exists, rest) = strip_if_exists(skip_words(sql, 2));
    let (ident, _) = take_identifier(rest.trim());
    let (cat, sch) = resolve_two_part_name(&ident, default_catalog)?;
    let full = format!("{cat}.{sch}");

    AuthManager::require_privilege(principal, Privilege::Manage, &full)
        .map_err(|e| EngineError::PermissionDenied(e.to_string()))?;

    if if_exists && !catalog.schema_exists(&full).await {
        return empty_ok_batch();
    }
    catalog.delete_schema(&full).await?;
    empty_ok_batch()
}

async fn handle_create_table(
    catalog: &CatalogStore,
    ctx: &SessionContext,
    sql: &str,
    default_catalog: &str,
    default_schema: &str,
    principal: &Principal,
) -> Result<RecordBatch, EngineError> {
    let (if_not_exists, rest) = strip_if_not_exists(skip_words(sql, 2));
    let (ident, mut after_name) = take_identifier(rest.trim());
    let (cat, sch, tbl) = resolve_three_part_name(&ident, default_catalog, default_schema)?;
    let schema_scope = format!("{cat}.{sch}");
    let full = format!("{schema_scope}.{tbl}");

    AuthManager::require_privilege(principal, Privilege::CreateTable, &schema_scope)
        .map_err(|e| EngineError::PermissionDenied(e.to_string()))?;

    after_name = after_name.trim_start();
    if after_name.starts_with('(') {
        let (cols_str, trailing) = extract_paren_group(after_name)?;
        let _ = trailing;
        let columns = parse_column_defs(cols_str)?;
        if if_not_exists && catalog.get_table(&full).await.is_ok() {
            return empty_ok_batch();
        }
        catalog
            .create_table(
                CreateTableRequest {
                    name: tbl,
                    catalog_name: cat,
                    schema_name: sch,
                    table_type: Some("MANAGED".to_string()),
                    data_source_format: Some("DELTA".to_string()),
                    storage_location: None,
                    comment: None,
                    columns,
                    properties: BTreeMap::new(),
                },
                &principal.display_name,
            )
            .await?;
        return empty_ok_batch();
    }

    // CTAS: CREATE TABLE [IF NOT EXISTS] name [USING DELTA] AS <select_query>
    let mut ctas_tail = after_name;
    if let Some(after_using) = strip_keyword_prefix(ctas_tail, "USING") {
        let (_fmt, rem) = take_identifier(after_using.trim());
        ctas_tail = rem.trim_start();
    }
    let Some(query_sql) = strip_keyword_prefix(ctas_tail, "AS") else {
        return Err(EngineError::syntax(
            "CREATE TABLE requires a column list '(...)' or 'AS <query>'",
        ));
    };

    if if_not_exists && catalog.get_table(&full).await.is_ok() {
        return empty_ok_batch();
    }

    let df = ctx
        .sql(query_sql.trim())
        .await
        .map_err(|e| map_datafusion_error(&e.to_string()))?;
    enforce_plan_rbac(
        df.logical_plan(),
        principal,
        default_catalog,
        default_schema,
    )?;
    let batches = df
        .collect()
        .await
        .map_err(|e| map_datafusion_error(&e.to_string()))?;
    if batches.is_empty() {
        let arrow_schema = Arc::new(Schema::empty());
        let empty = RecordBatch::new_empty(arrow_schema);
        catalog
            .write_delta_table(
                &cat,
                &sch,
                &tbl,
                vec![empty],
                store_save_mode_overwrite(),
                &principal.display_name,
            )
            .await?;
    } else {
        catalog
            .write_delta_table(
                &cat,
                &sch,
                &tbl,
                batches,
                store_save_mode_overwrite(),
                &principal.display_name,
            )
            .await?;
    }
    empty_ok_batch()
}

async fn handle_drop_table(
    catalog: &CatalogStore,
    sql: &str,
    default_catalog: &str,
    default_schema: &str,
    principal: &Principal,
) -> Result<RecordBatch, EngineError> {
    let (if_exists, rest) = strip_if_exists(skip_words(sql, 2));
    let (ident, _) = take_identifier(rest.trim());
    let (cat, sch, tbl) = resolve_three_part_name(&ident, default_catalog, default_schema)?;
    let full = format!("{cat}.{sch}.{tbl}");

    AuthManager::require_privilege(principal, Privilege::Manage, &full)
        .map_err(|e| EngineError::PermissionDenied(e.to_string()))?;

    if if_exists && catalog.get_table(&full).await.is_err() {
        return empty_ok_batch();
    }
    catalog.delete_table(&full).await?;
    empty_ok_batch()
}

async fn handle_create_volume(
    catalog: &CatalogStore,
    sql: &str,
    default_catalog: &str,
    default_schema: &str,
    principal: &Principal,
) -> Result<RecordBatch, EngineError> {
    let (if_not_exists, rest) = strip_if_not_exists(skip_words(sql, 2));
    let (ident, _) = take_identifier(rest.trim());
    let (cat, sch, vol) = resolve_three_part_name(&ident, default_catalog, default_schema)?;
    let schema_scope = format!("{cat}.{sch}");
    let full = format!("{schema_scope}.{vol}");

    AuthManager::require_privilege(principal, Privilege::CreateVolume, &schema_scope)
        .map_err(|e| EngineError::PermissionDenied(e.to_string()))?;

    if if_not_exists && catalog.get_volume(&full).await.is_ok() {
        return empty_ok_batch();
    }
    catalog
        .create_volume(
            CreateVolumeRequest {
                name: vol,
                catalog_name: cat,
                schema_name: sch,
                volume_type: Some("MANAGED".to_string()),
                storage_location: None,
                comment: None,
            },
            &principal.display_name,
        )
        .await?;
    empty_ok_batch()
}

async fn handle_drop_volume(
    catalog: &CatalogStore,
    sql: &str,
    default_catalog: &str,
    default_schema: &str,
    principal: &Principal,
) -> Result<RecordBatch, EngineError> {
    let (if_exists, rest) = strip_if_exists(skip_words(sql, 2));
    let (ident, _) = take_identifier(rest.trim());
    let (cat, sch, vol) = resolve_three_part_name(&ident, default_catalog, default_schema)?;
    let full = format!("{cat}.{sch}.{vol}");

    AuthManager::require_privilege(principal, Privilege::Manage, &full)
        .map_err(|e| EngineError::PermissionDenied(e.to_string()))?;

    if if_exists && catalog.get_volume(&full).await.is_err() {
        return empty_ok_batch();
    }
    catalog.delete_volume(&full).await?;
    empty_ok_batch()
}

async fn handle_insert(
    catalog: &CatalogStore,
    ctx: &SessionContext,
    sql: &str,
    default_catalog: &str,
    default_schema: &str,
    principal: &Principal,
) -> Result<RecordBatch, EngineError> {
    let words = tokenize_leading_words(sql, 3);
    let overwrite = words.get(1).is_some_and(|w| w == "OVERWRITE");
    let mut rest = skip_words(sql, 2);
    if let Some(after_table) = strip_keyword_prefix(rest, "TABLE") {
        rest = after_table;
    }

    let (ident, source_sql) = take_identifier(rest.trim());
    let (cat, sch, tbl) = resolve_three_part_name(&ident, default_catalog, default_schema)?;
    let full = format!("{cat}.{sch}.{tbl}");

    AuthManager::require_privilege(principal, Privilege::Modify, &full)
        .map_err(|e| EngineError::PermissionDenied(e.to_string()))?;

    let table_info = catalog.get_table(&full).await?;
    let source_trimmed = source_sql.trim();
    if source_trimmed.is_empty() {
        return Err(EngineError::syntax(
            "INSERT requires VALUES (...) or SELECT ...",
        ));
    }

    let eval_sql = if strip_keyword_prefix(source_trimmed, "VALUES").is_some() {
        format!("SELECT * FROM ({source_trimmed}) AS _v")
    } else {
        source_trimmed.to_string()
    };

    let df = ctx
        .sql(&eval_sql)
        .await
        .map_err(|e| map_datafusion_error(&e.to_string()))?;
    enforce_plan_rbac(
        df.logical_plan(),
        principal,
        default_catalog,
        default_schema,
    )?;
    let raw_batches = df
        .collect()
        .await
        .map_err(|e| map_datafusion_error(&e.to_string()))?;

    let target_schema = Arc::new(Schema::new(
        table_info
            .columns
            .iter()
            .map(|c| Field::new(&c.name, sql_type_to_arrow(&c.type_name), c.nullable))
            .collect::<Vec<_>>(),
    ));

    let mut aligned_batches = Vec::with_capacity(raw_batches.len());
    let mut affected_rows: i64 = 0;
    for batch in raw_batches {
        if batch.num_columns() != target_schema.fields().len() {
            return Err(EngineError::InvalidRequest(format!(
                "INSERT column count mismatch for '{full}': expected {}, got {}",
                target_schema.fields().len(),
                batch.num_columns()
            )));
        }
        let mut cols = Vec::with_capacity(batch.num_columns());
        for (idx, field) in target_schema.fields().iter().enumerate() {
            let col = batch.column(idx);
            if col.data_type() == field.data_type() {
                cols.push(col.clone());
            } else {
                let casted = cast(col.as_ref(), field.data_type()).map_err(|e| {
                    EngineError::InvalidRequest(format!(
                        "failed to cast column '{}' to {:?}: {e}",
                        field.name(),
                        field.data_type()
                    ))
                })?;
                cols.push(casted);
            }
        }
        affected_rows += batch.num_rows() as i64;
        let aligned = RecordBatch::try_new(target_schema.clone(), cols)
            .map_err(|e| EngineError::Execution(e.to_string()))?;
        aligned_batches.push(aligned);
    }

    if !aligned_batches.is_empty() {
        let mode = if overwrite {
            store_save_mode_overwrite()
        } else {
            store_save_mode_append()
        };
        catalog
            .write_delta_table(
                &cat,
                &sch,
                &tbl,
                aligned_batches,
                mode,
                &principal.display_name,
            )
            .await?;
    }

    let result_schema = Arc::new(Schema::new(vec![Field::new(
        "num_affected_rows",
        DataType::Int64,
        false,
    )]));
    RecordBatch::try_new(
        result_schema,
        vec![Arc::new(Int64Array::from(vec![affected_rows]))],
    )
    .map_err(|e| EngineError::Execution(e.to_string()))
}

fn empty_ok_batch() -> Result<RecordBatch, EngineError> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "status",
        DataType::Utf8,
        false,
    )]));
    RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec!["OK"]))])
        .map_err(|e| EngineError::Execution(e.to_string()))
}

fn tokenize_leading_words(sql: &str, max: usize) -> Vec<String> {
    sql.split_whitespace()
        .take(max)
        .map(|w| {
            w.trim_matches(|c| c == '(' || c == ')')
                .to_ascii_uppercase()
        })
        .collect()
}

fn skip_words(sql: &str, count: usize) -> &str {
    let mut s = sql.trim_start();
    for _ in 0..count {
        let mut iter = s.char_indices().skip_while(|(_, c)| !c.is_whitespace());
        if let Some((idx, _)) = iter.next() {
            s = s[idx..].trim_start();
        } else {
            return "";
        }
    }
    s
}

fn strip_keyword_prefix<'a>(sql: &'a str, kw: &str) -> Option<&'a str> {
    let s = sql.trim_start();
    let len = kw.len();
    if s.len() < len || !s.is_char_boundary(len) {
        return None;
    }
    if !s[..len].eq_ignore_ascii_case(kw) {
        return None;
    }
    let rest = &s[len..];
    if rest.is_empty() || rest.starts_with(char::is_whitespace) || rest.starts_with('(') {
        Some(rest.trim_start())
    } else {
        None
    }
}

fn strip_if_not_exists(sql: &str) -> (bool, &str) {
    if let Some(a) = strip_keyword_prefix(sql, "IF") {
        if let Some(b) = strip_keyword_prefix(a, "NOT") {
            if let Some(c) = strip_keyword_prefix(b, "EXISTS") {
                return (true, c);
            }
        }
    }
    (false, sql)
}

fn strip_if_exists(sql: &str) -> (bool, &str) {
    if let Some(a) = strip_keyword_prefix(sql, "IF") {
        if let Some(b) = strip_keyword_prefix(a, "EXISTS") {
            return (true, b);
        }
    }
    (false, sql)
}

fn take_identifier(sql: &str) -> (String, &str) {
    let s = sql.trim_start();
    let bytes = s.as_bytes();
    let mut i = 0;
    let mut in_tick = false;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'`' {
            in_tick = !in_tick;
            i += 1;
            continue;
        }
        if !in_tick && (b.is_ascii_whitespace() || b == b'(' || b == b',' || b == b';') {
            break;
        }
        i += 1;
    }
    (s[..i].to_string(), &s[i..])
}

fn clean_ident(raw: &str) -> String {
    raw.trim().trim_matches('`').trim_matches('"').to_string()
}

fn split_qualified(raw: &str) -> Vec<String> {
    raw.split('.')
        .map(clean_ident)
        .filter(|s| !s.is_empty())
        .collect()
}

fn parse_optional_in_schema(
    rest: &str,
    default_catalog: &str,
    default_schema: &str,
) -> Result<(String, String), EngineError> {
    if let Some(after_in) = strip_keyword_prefix(rest, "IN") {
        let (ident, _) = take_identifier(after_in.trim());
        resolve_two_part_name(&ident, default_catalog)
    } else {
        Ok((default_catalog.to_string(), default_schema.to_string()))
    }
}

fn resolve_two_part_name(
    raw: &str,
    default_catalog: &str,
) -> Result<(String, String), EngineError> {
    let parts = split_qualified(raw);
    match parts.as_slice() {
        [sch] => Ok((default_catalog.to_string(), sch.clone())),
        [cat, sch] => Ok((cat.clone(), sch.clone())),
        _ => Err(EngineError::syntax(format!(
            "invalid schema identifier: '{raw}'"
        ))),
    }
}

fn resolve_three_part_name(
    raw: &str,
    default_catalog: &str,
    default_schema: &str,
) -> Result<(String, String, String), EngineError> {
    let parts = split_qualified(raw);
    match parts.as_slice() {
        [obj] => Ok((
            default_catalog.to_string(),
            default_schema.to_string(),
            obj.clone(),
        )),
        [sch, obj] => Ok((default_catalog.to_string(), sch.clone(), obj.clone())),
        [cat, sch, obj] => Ok((cat.clone(), sch.clone(), obj.clone())),
        _ => Err(EngineError::syntax(format!(
            "invalid object identifier: '{raw}'"
        ))),
    }
}

fn extract_paren_group(sql: &str) -> Result<(&str, &str), EngineError> {
    let s = sql.trim_start();
    if !s.starts_with('(') {
        return Err(EngineError::syntax("expected '('"));
    }
    let mut depth = 0usize;
    for (idx, ch) in s.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Ok((&s[1..idx], &s[idx + 1..]));
                }
            }
            _ => {}
        }
    }
    Err(EngineError::syntax("unclosed '(' in column list"))
}

fn parse_column_defs(cols_str: &str) -> Result<Vec<TableColumnInfo>, EngineError> {
    let mut items = Vec::new();
    let mut depth = 0usize;
    let mut start = 0usize;
    for (idx, ch) in cols_str.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                items.push(cols_str[start..idx].trim());
                start = idx + 1;
            }
            _ => {}
        }
    }
    let tail = cols_str[start..].trim();
    if !tail.is_empty() {
        items.push(tail);
    }

    let mut cols = Vec::with_capacity(items.len());
    for (pos, item) in items.into_iter().enumerate() {
        let mut parts = item.split_whitespace();
        let name = parts
            .next()
            .map(clean_ident)
            .ok_or_else(|| EngineError::syntax(format!("invalid column definition: '{item}'")))?;
        let raw_type = parts
            .next()
            .ok_or_else(|| EngineError::syntax(format!("missing type for column '{name}'")))?;
        let (type_text, type_name) = normalize_sql_type(raw_type);
        let rest_upper = parts.collect::<Vec<_>>().join(" ").to_ascii_uppercase();
        let nullable = !rest_upper.contains("NOT NULL");
        cols.push(TableColumnInfo {
            name,
            type_text,
            type_name,
            position: pos,
            nullable,
            comment: None,
        });
    }
    if cols.is_empty() {
        return Err(EngineError::syntax(
            "CREATE TABLE requires at least one column",
        ));
    }
    Ok(cols)
}

fn normalize_sql_type(raw: &str) -> (String, String) {
    let upper = raw.trim().to_ascii_uppercase();
    match upper.as_str() {
        "INT" | "INTEGER" => ("INT".to_string(), "INT".to_string()),
        "BIGINT" | "LONG" => ("BIGINT".to_string(), "LONG".to_string()),
        "SMALLINT" | "SHORT" => ("SMALLINT".to_string(), "SHORT".to_string()),
        "TINYINT" | "BYTE" => ("TINYINT".to_string(), "BYTE".to_string()),
        "FLOAT" | "REAL" => ("FLOAT".to_string(), "FLOAT".to_string()),
        "DOUBLE" => ("DOUBLE".to_string(), "DOUBLE".to_string()),
        "BOOLEAN" | "BOOL" => ("BOOLEAN".to_string(), "BOOLEAN".to_string()),
        "DATE" => ("DATE".to_string(), "DATE".to_string()),
        "TIMESTAMP" => ("TIMESTAMP".to_string(), "TIMESTAMP".to_string()),
        "BINARY" => ("BINARY".to_string(), "BINARY".to_string()),
        _ if upper.starts_with("DECIMAL") => (upper, "DECIMAL".to_string()),
        _ => ("STRING".to_string(), "STRING".to_string()),
    }
}

fn sql_type_to_arrow(type_name: &str) -> DataType {
    match type_name.to_ascii_uppercase().as_str() {
        "INT" | "INTEGER" => DataType::Int32,
        "LONG" | "BIGINT" => DataType::Int64,
        "SHORT" | "SMALLINT" => DataType::Int16,
        "BYTE" | "TINYINT" => DataType::Int8,
        "FLOAT" => DataType::Float32,
        "DOUBLE" => DataType::Float64,
        "BOOLEAN" | "BOOL" => DataType::Boolean,
        "DATE" => DataType::Date32,
        "BINARY" => DataType::Binary,
        _ => DataType::Utf8,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_qualified_and_backtick_identifiers() {
        assert_eq!(
            resolve_three_part_name("events", "workspace", "default").unwrap(),
            ("workspace".into(), "default".into(), "events".into())
        );
        assert_eq!(
            resolve_three_part_name("`analytics`.`events`", "workspace", "default").unwrap(),
            ("workspace".into(), "analytics".into(), "events".into())
        );
        assert_eq!(
            resolve_three_part_name("`c1`.`s1`.`t1`", "workspace", "default").unwrap(),
            ("c1".into(), "s1".into(), "t1".into())
        );
    }

    #[test]
    fn parses_column_definitions_with_decimals_and_not_null() {
        let cols = parse_column_defs(
            "id BIGINT NOT NULL, price DECIMAL(10,2), label STRING, active BOOLEAN",
        )
        .unwrap();
        assert_eq!(cols.len(), 4);
        assert_eq!(cols[0].name, "id");
        assert!(!cols[0].nullable);
        assert_eq!(cols[0].type_name, "LONG");
        assert_eq!(cols[1].type_text, "DECIMAL(10,2)");
        assert_eq!(cols[1].type_name, "DECIMAL");
        assert!(cols[2].nullable);
        assert_eq!(cols[3].type_name, "BOOLEAN");
    }

    #[test]
    fn strips_if_clauses_cleanly() {
        assert_eq!(
            strip_if_not_exists("IF NOT EXISTS workspace.s1"),
            (true, "workspace.s1")
        );
        assert_eq!(strip_if_exists("IF EXISTS t1"), (true, "t1"));
        assert_eq!(strip_if_exists("t1"), (false, "t1"));
    }
}
