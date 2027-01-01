use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Databricks statement `status.error` object.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServiceError {
    pub error_code: String,
    pub message: String,
}

/// Typed errors produced during SQL compilation, binding, RBAC checking, or execution.
#[derive(Debug, Error)]
pub enum EngineError {
    #[error("{message}")]
    SyntaxError { message: String, sql_state: String },

    #[error("{0}")]
    UnboundParameter(String),

    #[error("{0}")]
    InvalidRequest(String),

    #[error("{0}")]
    PermissionDenied(String),

    #[error("{0}")]
    NotFound(String),

    #[error("{0}")]
    StatementNotFound(String),

    #[error("{0}")]
    ChunkNotFound(String),

    #[error("execution error: {0}")]
    Execution(String),

    #[error("catalog error: {0}")]
    Catalog(#[from] sqlhouse_catalog::CatalogError),

    #[error("engine busy: {0}")]
    TooManyRequests(String),
}

impl EngineError {
    pub fn syntax(message: impl Into<String>) -> Self {
        Self::SyntaxError {
            message: message.into(),
            sql_state: "42601".to_string(),
        }
    }

    /// HTTP status code for request-level errors (as opposed to statement `FAILED` responses).
    pub fn http_status(&self) -> u16 {
        match self {
            Self::StatementNotFound(_) | Self::ChunkNotFound(_) | Self::NotFound(_) => 404,
            Self::PermissionDenied(_) => 403,
            Self::SyntaxError { .. } | Self::UnboundParameter(_) | Self::InvalidRequest(_) => 400,
            Self::TooManyRequests(_) => 429,
            Self::Catalog(c) => c.status_code(),
            Self::Execution(_) => 500,
        }
    }

    /// Databricks `error_code`.
    pub fn error_code(&self) -> &'static str {
        match self {
            Self::StatementNotFound(_) | Self::ChunkNotFound(_) | Self::NotFound(_) => "NOT_FOUND",
            Self::PermissionDenied(_) => "PERMISSION_DENIED",
            Self::SyntaxError { .. } | Self::UnboundParameter(_) | Self::InvalidRequest(_) => {
                "BAD_REQUEST"
            }
            Self::TooManyRequests(_) => "TEMPORARILY_UNAVAILABLE",
            Self::Catalog(c) => c.error_code(),
            Self::Execution(_) => "INTERNAL_ERROR",
        }
    }

    /// Optional SQLSTATE (e.g. `42601` for syntax errors).
    pub fn sql_state(&self) -> Option<&'static str> {
        match self {
            Self::SyntaxError { .. } => Some("42601"),
            Self::UnboundParameter(_) => Some("42P02"),
            Self::PermissionDenied(_) => Some("42501"),
            Self::NotFound(_) => Some("42P01"),
            _ => None,
        }
    }

    /// Convert into a Databricks `status.error` struct.
    pub fn to_service_error(&self) -> ServiceError {
        let message = match self {
            Self::SyntaxError { message, .. } => {
                if message.contains("[PARSE_SYNTAX_ERROR]") {
                    message.clone()
                } else {
                    format!("[PARSE_SYNTAX_ERROR] {message}")
                }
            }
            Self::UnboundParameter(msg) => {
                if msg.contains("[UNBOUND_SQL_PARAMETER]") {
                    msg.clone()
                } else {
                    format!("[UNBOUND_SQL_PARAMETER] {msg}")
                }
            }
            other => other.to_string(),
        };
        ServiceError {
            error_code: self.error_code().to_string(),
            message,
        }
    }
}
