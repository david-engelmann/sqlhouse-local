//! Apache DataFusion, `delta-rs`, and `pipesql-core` SQL Statement Execution engine
//! with async state machine, named parameter binding, and signed `EXTERNAL_LINKS` chunks.

pub mod chunks;
pub mod ddl;
pub mod engine;
pub mod error;
pub mod format;
pub mod params;
pub mod pipe;

pub use chunks::{ChunkStore, StoredChunk};
pub use engine::{
    EngineMetrics, ExecuteStatementRequest, ExternalLink, ManifestChunk, SqlEngine,
    StatementManifest, StatementResponse, StatementResultData, StatementState, StatementStatus,
};
pub use error::{EngineError, ServiceError};
pub use format::{
    arrow_schema_to_manifest, arrow_type_to_databricks, ManifestColumn, ManifestSchema,
};
pub use params::{bind_parameters, rewrite_named_params, StatementParameter};
pub use pipe::{contains_pipe_operator, lower_if_pipe_sql};
