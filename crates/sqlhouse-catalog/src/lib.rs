//! Local Unity Catalog metastore, Delta table registry, UC Volumes filesystem backend,
//! OAuth 2.0 JWT issuer, and RBAC evaluator for `sqlhouse-local`.

pub mod auth;
pub mod error;
pub mod store;
pub mod types;
pub mod volume_fs;

pub use auth::{AuthConfig, AuthManager};
pub use error::CatalogError;
pub use store::CatalogStore;
pub use types::{
    CatalogInfo, CreateCatalogRequest, CreateSchemaRequest, CreateTableRequest,
    CreateVolumeRequest, DirectoryEntry, DirectoryListResponse, FileMetadata, Grant, Principal,
    PrincipalConfig, Privilege, SchemaInfo, TableColumnInfo, TableInfo, TokenResponse, VolumeInfo,
    WarehouseInfo,
};
pub use volume_fs::{
    resolve_safe_volume_path, sanitize_volume_relative_path, validate_uc_identifier, VolumeFs,
};

/// Re-export `SaveMode::Overwrite` so downstream fixtures avoid importing `deltalake` directly.
pub fn store_save_mode_overwrite() -> deltalake::protocol::SaveMode {
    deltalake::protocol::SaveMode::Overwrite
}

/// Re-export `SaveMode::Append` so downstream SQL/fixture code avoids importing `deltalake` directly.
pub fn store_save_mode_append() -> deltalake::protocol::SaveMode {
    deltalake::protocol::SaveMode::Append
}
