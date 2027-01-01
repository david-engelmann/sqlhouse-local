use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Unity Catalog securable privilege names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Privilege {
    AllPrivileges,
    Manage,
    UseCatalog,
    UseSchema,
    Select,
    Modify,
    CreateCatalog,
    CreateSchema,
    CreateTable,
    CreateVolume,
    ReadVolume,
    WriteVolume,
}

impl Privilege {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AllPrivileges => "ALL_PRIVILEGES",
            Self::Manage => "MANAGE",
            Self::UseCatalog => "USE_CATALOG",
            Self::UseSchema => "USE_SCHEMA",
            Self::Select => "SELECT",
            Self::Modify => "MODIFY",
            Self::CreateCatalog => "CREATE_CATALOG",
            Self::CreateSchema => "CREATE_SCHEMA",
            Self::CreateTable => "CREATE_TABLE",
            Self::CreateVolume => "CREATE_VOLUME",
            Self::ReadVolume => "READ_VOLUME",
            Self::WriteVolume => "WRITE_VOLUME",
        }
    }
}

/// Scope at which an RBAC grant applies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Grant {
    /// Target scope: `"*"`, `"catalog"`, `"catalog.schema"`, or `"catalog.schema.object"`.
    pub scope: String,
    pub privileges: Vec<Privilege>,
}

/// Configured local OAuth 2.0 principal.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrincipalConfig {
    pub client_id: String,
    pub client_secret: String,
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub is_admin: bool,
    #[serde(default)]
    pub grants: Vec<Grant>,
}

/// Authenticated principal attached to a request context.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Principal {
    pub client_id: String,
    pub display_name: String,
    pub is_admin: bool,
    pub grants: Vec<Grant>,
}

/// OAuth 2.0 `/oidc/v1/token` response body.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenResponse {
    pub access_token: String,
    pub token_type: String,
    pub expires_in: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
}

/// Unity Catalog catalog metadata matching `/api/2.1/unity-catalog/catalogs`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogInfo {
    pub name: String,
    pub full_name: String,
    pub catalog_type: String,
    pub metastore_id: String,
    pub owner: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
    pub isolation_mode: String,
    pub created_at: i64,
    pub updated_at: i64,
}

/// Unity Catalog schema metadata matching `/api/2.1/unity-catalog/schemas`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaInfo {
    pub name: String,
    pub catalog_name: String,
    pub full_name: String,
    pub owner: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
    pub created_at: i64,
    pub updated_at: i64,
}

/// Column definition inside Unity Catalog table metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableColumnInfo {
    pub name: String,
    pub type_text: String,
    pub type_name: String,
    pub position: usize,
    pub nullable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
}

/// Unity Catalog table metadata matching `/api/2.1/unity-catalog/tables`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableInfo {
    pub name: String,
    pub catalog_name: String,
    pub schema_name: String,
    pub full_name: String,
    pub table_type: String,
    pub data_source_format: String,
    pub storage_location: String,
    pub owner: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(default)]
    pub columns: Vec<TableColumnInfo>,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
    pub created_at: i64,
    pub updated_at: i64,
}

/// Unity Catalog volume metadata matching `/api/2.1/unity-catalog/volumes`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VolumeInfo {
    pub name: String,
    pub catalog_name: String,
    pub schema_name: String,
    pub full_name: String,
    pub volume_type: String,
    pub storage_location: String,
    pub owner: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

/// SQL Warehouse metadata matching `/api/2.0/sql/warehouses`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WarehouseInfo {
    pub id: String,
    pub name: String,
    pub cluster_size: String,
    pub min_num_clusters: u32,
    pub max_num_clusters: u32,
    pub auto_stop_mins: u32,
    pub state: String,
    pub warehouse_type: String,
    pub enable_serverless_compute: bool,
    pub creator_name: String,
}

/// Entry returned by `GET /api/2.0/fs/directories/Volumes/...`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DirectoryEntry {
    pub path: String,
    pub is_directory: bool,
    pub file_size: u64,
    pub last_modified: i64,
    pub name: String,
}

/// Response body returned by `GET /api/2.0/fs/directories/Volumes/...`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DirectoryListResponse {
    pub contents: Vec<DirectoryEntry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
}

/// Metadata returned by `HEAD /api/2.0/fs/files/Volumes/...`.
#[derive(Debug, Clone)]
pub struct FileMetadata {
    pub content_length: u64,
    pub last_modified_ms: i64,
    pub content_type: &'static str,
}

/// Request to create a catalog.
#[derive(Debug, Clone, Deserialize)]
pub struct CreateCatalogRequest {
    pub name: String,
    #[serde(default)]
    pub comment: Option<String>,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

/// Request to create a schema.
#[derive(Debug, Clone, Deserialize)]
pub struct CreateSchemaRequest {
    pub name: String,
    pub catalog_name: String,
    #[serde(default)]
    pub comment: Option<String>,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

/// Request to create a table.
#[derive(Debug, Clone, Deserialize)]
pub struct CreateTableRequest {
    pub name: String,
    pub catalog_name: String,
    pub schema_name: String,
    #[serde(default)]
    pub table_type: Option<String>,
    #[serde(default)]
    pub data_source_format: Option<String>,
    #[serde(default)]
    pub storage_location: Option<String>,
    #[serde(default)]
    pub comment: Option<String>,
    #[serde(default)]
    pub columns: Vec<TableColumnInfo>,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

/// Request to create a volume.
#[derive(Debug, Clone, Deserialize)]
pub struct CreateVolumeRequest {
    pub name: String,
    pub catalog_name: String,
    pub schema_name: String,
    #[serde(default)]
    pub volume_type: Option<String>,
    #[serde(default)]
    pub storage_location: Option<String>,
    #[serde(default)]
    pub comment: Option<String>,
}
