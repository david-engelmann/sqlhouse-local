use thiserror::Error;

/// Typed errors returned by the local Unity Catalog metastore, Volumes FS, OAuth issuer, and RBAC evaluator.
#[derive(Debug, Error)]
pub enum CatalogError {
    #[error("unauthenticated: {0}")]
    Unauthenticated(String),

    #[error("permission denied: {0}")]
    PermissionDenied(String),

    #[error("not found: {0}")]
    NotFound(String),

    #[error("already exists: {0}")]
    AlreadyExists(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("invalid path: {0}")]
    InvalidPath(String),

    #[error("delta table error: {0}")]
    Delta(String),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),

    #[error("config error: {0}")]
    Config(String),
}

impl CatalogError {
    /// HTTP status code matching Databricks REST semantics.
    pub fn status_code(&self) -> u16 {
        match self {
            Self::Unauthenticated(_) => 401,
            Self::PermissionDenied(_) => 403,
            Self::NotFound(_) => 404,
            Self::AlreadyExists(_) => 409,
            Self::InvalidArgument(_) | Self::InvalidPath(_) => 400,
            Self::Delta(_) | Self::Io(_) | Self::Serde(_) | Self::Config(_) => 500,
        }
    }

    /// Databricks REST `error_code` string.
    pub fn error_code(&self) -> &'static str {
        match self {
            Self::Unauthenticated(_) => "UNAUTHENTICATED",
            Self::PermissionDenied(_) => "PERMISSION_DENIED",
            Self::NotFound(_) => "RESOURCE_DOES_NOT_EXIST",
            Self::AlreadyExists(_) => "RESOURCE_ALREADY_EXISTS",
            Self::InvalidArgument(_) | Self::InvalidPath(_) => "INVALID_PARAMETER_VALUE",
            Self::Delta(_) => "INTERNAL_ERROR",
            Self::Io(_) | Self::Serde(_) | Self::Config(_) => "INTERNAL_ERROR",
        }
    }
}
