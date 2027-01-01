use arrow::array::RecordBatch;
use arrow::csv::WriterBuilder as CsvWriterBuilder;
use arrow::datatypes::{DataType, SchemaRef};
use arrow::ipc::writer::StreamWriter;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use serde::{Deserialize, Serialize};

use crate::error::EngineError;

/// Databricks manifest column descriptor.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestColumn {
    pub name: String,
    pub type_text: String,
    pub type_name: String,
    pub position: usize,
}

/// Databricks manifest schema object.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestSchema {
    pub column_count: usize,
    pub columns: Vec<ManifestColumn>,
}

/// Convert an Arrow [`SchemaRef`] into Databricks `manifest.schema`.
pub fn arrow_schema_to_manifest(schema: &SchemaRef) -> ManifestSchema {
    let columns = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(position, field)| {
            let (type_text, type_name) = arrow_type_to_databricks(field.data_type());
            ManifestColumn {
                name: field.name().clone(),
                type_text,
                type_name,
                position,
            }
        })
        .collect::<Vec<_>>();
    ManifestSchema {
        column_count: columns.len(),
        columns,
    }
}

/// Map Arrow [`DataType`] to Databricks `(type_text, type_name)`.
pub fn arrow_type_to_databricks(dt: &DataType) -> (String, String) {
    match dt {
        DataType::Boolean => ("BOOLEAN".to_string(), "BOOLEAN".to_string()),
        DataType::Int8 => ("TINYINT".to_string(), "BYTE".to_string()),
        DataType::Int16 => ("SMALLINT".to_string(), "SHORT".to_string()),
        DataType::Int32 => ("INT".to_string(), "INT".to_string()),
        DataType::Int64 => ("BIGINT".to_string(), "LONG".to_string()),
        DataType::UInt8 => ("SMALLINT".to_string(), "SHORT".to_string()),
        DataType::UInt16 => ("INT".to_string(), "INT".to_string()),
        DataType::UInt32 | DataType::UInt64 => ("BIGINT".to_string(), "LONG".to_string()),
        DataType::Float32 => ("FLOAT".to_string(), "FLOAT".to_string()),
        DataType::Float64 => ("DOUBLE".to_string(), "DOUBLE".to_string()),
        DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => {
            (format!("DECIMAL({p},{s})"), "DECIMAL".to_string())
        }
        DataType::Date32 | DataType::Date64 => ("DATE".to_string(), "DATE".to_string()),
        DataType::Timestamp(_, _) => ("TIMESTAMP".to_string(), "TIMESTAMP".to_string()),
        DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) => {
            ("BINARY".to_string(), "BINARY".to_string())
        }
        DataType::Null => ("VOID".to_string(), "NULL".to_string()),
        _ => ("STRING".to_string(), "STRING".to_string()),
    }
}

/// Stringified row matrix matching Databricks `JSON_ARRAY` result payloads.
pub type JsonArrayRows = Vec<Vec<Option<String>>>;

/// Convert [`RecordBatch`] rows into Databricks `JSON_ARRAY` string matrix (`Option<String>` per cell).
pub fn batches_to_json_array(
    batches: &[RecordBatch],
    row_limit: Option<usize>,
    byte_limit: Option<usize>,
) -> Result<(JsonArrayRows, bool, usize), EngineError> {
    let mut rows = Vec::new();
    let mut truncated = false;
    let mut total_bytes = 2usize; // "[]"
    let fmt_opts = FormatOptions::default();

    'outer: for batch in batches {
        let formatters: Vec<ArrayFormatter<'_>> = batch
            .columns()
            .iter()
            .map(|col| ArrayFormatter::try_new(col.as_ref(), &fmt_opts))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| EngineError::Execution(format!("failed to format column: {e}")))?;

        for row_idx in 0..batch.num_rows() {
            if row_limit.is_some_and(|limit| rows.len() >= limit) {
                truncated = true;
                break 'outer;
            }
            let mut row = Vec::with_capacity(batch.num_columns());
            let mut row_bytes = 2usize;
            for (col_idx, fmt) in formatters.iter().enumerate() {
                if batch.column(col_idx).is_null(row_idx) {
                    row.push(None);
                    row_bytes += 5;
                } else {
                    let s = fmt.value(row_idx).to_string();
                    row_bytes += s.len() + 3;
                    row.push(Some(s));
                }
            }
            if byte_limit.is_some_and(|limit| total_bytes + row_bytes > limit) && !rows.is_empty() {
                truncated = true;
                break 'outer;
            }
            total_bytes += row_bytes;
            rows.push(row);
        }
    }

    Ok((rows, truncated, total_bytes))
}

/// Serialize [`RecordBatch`]es as an Arrow IPC Stream (`ARROW_STREAM`).
pub fn batches_to_arrow_stream(
    schema: &SchemaRef,
    batches: &[RecordBatch],
) -> Result<Vec<u8>, EngineError> {
    let mut buf = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut buf, schema.as_ref())
            .map_err(|e| EngineError::Execution(format!("arrow IPC init failed: {e}")))?;
        for batch in batches {
            writer
                .write(batch)
                .map_err(|e| EngineError::Execution(format!("arrow IPC write failed: {e}")))?;
        }
        writer
            .finish()
            .map_err(|e| EngineError::Execution(format!("arrow IPC finish failed: {e}")))?;
    }
    Ok(buf)
}

/// Serialize [`RecordBatch`]es as CSV bytes (with header).
pub fn batches_to_csv(
    batches: &[RecordBatch],
    include_header: bool,
) -> Result<Vec<u8>, EngineError> {
    let mut buf = Vec::new();
    {
        let mut writer = CsvWriterBuilder::new()
            .with_header(include_header)
            .build(&mut buf);
        for batch in batches {
            writer
                .write(batch)
                .map_err(|e| EngineError::Execution(format!("CSV write failed: {e}")))?;
        }
    }
    Ok(buf)
}
