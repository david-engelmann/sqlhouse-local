use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::datatypes::Schema as ArrowSchema;
use chrono::Utc;
use deltalake::kernel::{DataType as DeltaDataType, PrimitiveType, StructField};
use deltalake::protocol::SaveMode;
use deltalake::{open_table, DeltaTable};
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use url::Url;

use crate::error::CatalogError;
use crate::types::{
    CatalogInfo, CreateCatalogRequest, CreateSchemaRequest, CreateTableRequest,
    CreateVolumeRequest, SchemaInfo, TableColumnInfo, TableInfo, VolumeInfo, WarehouseInfo,
};
use crate::volume_fs::validate_uc_identifier;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct MetastoreState {
    metastore_id: String,
    catalogs: BTreeMap<String, CatalogInfo>,
    schemas: BTreeMap<String, SchemaInfo>,
    tables: BTreeMap<String, TableInfo>,
    volumes: BTreeMap<String, VolumeInfo>,
    warehouses: BTreeMap<String, WarehouseInfo>,
}

/// Persistent local Unity Catalog metastore backed by `metastore.json`, real Delta tables,
/// and local filesystem directories for UC Volumes.
#[derive(Clone)]
pub struct CatalogStore {
    root_dir: PathBuf,
    metastore_path: PathBuf,
    state: Arc<RwLock<MetastoreState>>,
}

impl CatalogStore {
    /// Open or initialize a `CatalogStore` at `root_dir`.
    pub async fn open(
        root_dir: impl AsRef<Path>,
        default_warehouse_id: &str,
    ) -> Result<Self, CatalogError> {
        let root_dir = root_dir.as_ref().to_path_buf();
        tokio::fs::create_dir_all(root_dir.join("tables")).await?;
        tokio::fs::create_dir_all(root_dir.join("volumes")).await?;

        let metastore_path = root_dir.join("metastore.json");
        let mut state: MetastoreState = if tokio::fs::try_exists(&metastore_path)
            .await
            .unwrap_or(false)
        {
            let bytes = tokio::fs::read(&metastore_path).await?;
            serde_json::from_slice(&bytes)?
        } else {
            MetastoreState {
                metastore_id: uuid::Uuid::new_v4().to_string(),
                ..Default::default()
            }
        };

        if state.metastore_id.is_empty() {
            state.metastore_id = uuid::Uuid::new_v4().to_string();
        }

        // Ensure default warehouse exists.
        if !state.warehouses.contains_key(default_warehouse_id) {
            state.warehouses.insert(
                default_warehouse_id.to_string(),
                WarehouseInfo {
                    id: default_warehouse_id.to_string(),
                    name: "local-serverless-wh".to_string(),
                    cluster_size: "2X-Small".to_string(),
                    min_num_clusters: 1,
                    max_num_clusters: 1,
                    auto_stop_mins: 0,
                    state: "RUNNING".to_string(),
                    warehouse_type: "PRO".to_string(),
                    enable_serverless_compute: true,
                    creator_name: "sqlhouse-local".to_string(),
                },
            );
        }

        let store = Self {
            root_dir,
            metastore_path,
            state: Arc::new(RwLock::new(state)),
        };

        // Ensure default `workspace` catalog and `default` schema exist.
        if !store.catalog_exists("workspace").await {
            let _ = store
                .create_catalog(
                    CreateCatalogRequest {
                        name: "workspace".to_string(),
                        comment: Some("Default local Unity Catalog catalog".to_string()),
                        properties: BTreeMap::new(),
                    },
                    "sqlhouse-local",
                )
                .await;
        }
        if !store.schema_exists("workspace.default").await {
            let _ = store
                .create_schema(
                    CreateSchemaRequest {
                        name: "default".to_string(),
                        catalog_name: "workspace".to_string(),
                        comment: Some("Default local schema".to_string()),
                        properties: BTreeMap::new(),
                    },
                    "sqlhouse-local",
                )
                .await;
        }

        store.persist().await?;
        Ok(store)
    }

    pub fn root_dir(&self) -> &Path {
        &self.root_dir
    }

    pub async fn persist(&self) -> Result<(), CatalogError> {
        let snapshot = self.state.read().await.clone();
        let data = serde_json::to_vec_pretty(&snapshot)?;
        let tmp = self
            .root_dir
            .join(format!("metastore.json.tmp-{}", uuid::Uuid::new_v4()));
        tokio::fs::write(&tmp, data).await?;
        tokio::fs::rename(&tmp, &self.metastore_path).await?;
        Ok(())
    }

    pub async fn catalog_exists(&self, name: &str) -> bool {
        self.state
            .read()
            .await
            .catalogs
            .contains_key(&name.to_ascii_lowercase())
    }

    pub async fn schema_exists(&self, full_name: &str) -> bool {
        self.state
            .read()
            .await
            .schemas
            .contains_key(&full_name.to_ascii_lowercase())
    }

    pub async fn list_warehouses(&self) -> Vec<WarehouseInfo> {
        self.state
            .read()
            .await
            .warehouses
            .values()
            .cloned()
            .collect()
    }

    pub async fn get_warehouse(&self, warehouse_id: &str) -> Result<WarehouseInfo, CatalogError> {
        self.state
            .read()
            .await
            .warehouses
            .get(warehouse_id)
            .cloned()
            .ok_or_else(|| CatalogError::NotFound(format!("warehouse not found: {warehouse_id}")))
    }

    pub async fn list_catalogs(&self) -> Vec<CatalogInfo> {
        self.state.read().await.catalogs.values().cloned().collect()
    }

    pub async fn get_catalog(&self, name: &str) -> Result<CatalogInfo, CatalogError> {
        self.state
            .read()
            .await
            .catalogs
            .get(&name.to_ascii_lowercase())
            .cloned()
            .ok_or_else(|| CatalogError::NotFound(format!("Catalog '{name}' does not exist.")))
    }

    pub async fn create_catalog(
        &self,
        req: CreateCatalogRequest,
        owner: &str,
    ) -> Result<CatalogInfo, CatalogError> {
        let name = validate_uc_identifier(&req.name, "catalog name")?;
        let key = name.to_ascii_lowercase();
        let now = Utc::now().timestamp_millis();
        let info = {
            let mut st = self.state.write().await;
            if st.catalogs.contains_key(&key) {
                return Err(CatalogError::AlreadyExists(format!(
                    "Catalog '{name}' already exists."
                )));
            }
            let info = CatalogInfo {
                name: name.clone(),
                full_name: name,
                catalog_type: "MANAGED_CATALOG".to_string(),
                metastore_id: st.metastore_id.clone(),
                owner: owner.to_string(),
                comment: req.comment,
                properties: req.properties,
                isolation_mode: "OPEN".to_string(),
                created_at: now,
                updated_at: now,
            };
            st.catalogs.insert(key, info.clone());
            info
        };
        self.persist().await?;
        Ok(info)
    }

    pub async fn delete_catalog(&self, name: &str) -> Result<(), CatalogError> {
        let key = name.to_ascii_lowercase();
        {
            let mut st = self.state.write().await;
            if st.catalogs.remove(&key).is_none() {
                return Err(CatalogError::NotFound(format!(
                    "Catalog '{name}' does not exist."
                )));
            }
            st.schemas
                .retain(|_, s| s.catalog_name.to_ascii_lowercase() != key);
            st.tables
                .retain(|_, t| t.catalog_name.to_ascii_lowercase() != key);
            st.volumes
                .retain(|_, v| v.catalog_name.to_ascii_lowercase() != key);
        }
        self.persist().await?;
        Ok(())
    }

    pub async fn list_schemas(&self, catalog_name: &str) -> Result<Vec<SchemaInfo>, CatalogError> {
        let cat_key = catalog_name.to_ascii_lowercase();
        let st = self.state.read().await;
        if !st.catalogs.contains_key(&cat_key) {
            return Err(CatalogError::NotFound(format!(
                "Catalog '{catalog_name}' does not exist."
            )));
        }
        Ok(st
            .schemas
            .values()
            .filter(|s| s.catalog_name.to_ascii_lowercase() == cat_key)
            .cloned()
            .collect())
    }

    pub async fn get_schema(&self, full_name: &str) -> Result<SchemaInfo, CatalogError> {
        self.state
            .read()
            .await
            .schemas
            .get(&full_name.to_ascii_lowercase())
            .cloned()
            .ok_or_else(|| CatalogError::NotFound(format!("Schema '{full_name}' does not exist.")))
    }

    pub async fn create_schema(
        &self,
        req: CreateSchemaRequest,
        owner: &str,
    ) -> Result<SchemaInfo, CatalogError> {
        let catalog_name = validate_uc_identifier(&req.catalog_name, "catalog_name")?;
        let name = validate_uc_identifier(&req.name, "schema name")?;
        let full_name = format!("{catalog_name}.{name}");
        let key = full_name.to_ascii_lowercase();
        let now = Utc::now().timestamp_millis();

        let info = {
            let mut st = self.state.write().await;
            if !st.catalogs.contains_key(&catalog_name.to_ascii_lowercase()) {
                return Err(CatalogError::NotFound(format!(
                    "Catalog '{catalog_name}' does not exist."
                )));
            }
            if st.schemas.contains_key(&key) {
                return Err(CatalogError::AlreadyExists(format!(
                    "Schema '{full_name}' already exists."
                )));
            }
            let info = SchemaInfo {
                name,
                catalog_name,
                full_name,
                owner: owner.to_string(),
                comment: req.comment,
                properties: req.properties,
                created_at: now,
                updated_at: now,
            };
            st.schemas.insert(key, info.clone());
            info
        };
        self.persist().await?;
        Ok(info)
    }

    pub async fn delete_schema(&self, full_name: &str) -> Result<(), CatalogError> {
        let key = full_name.to_ascii_lowercase();
        {
            let mut st = self.state.write().await;
            if st.schemas.remove(&key).is_none() {
                return Err(CatalogError::NotFound(format!(
                    "Schema '{full_name}' does not exist."
                )));
            }
            st.tables.retain(|_, t| {
                format!("{}.{}", t.catalog_name, t.schema_name).to_ascii_lowercase() != key
            });
            st.volumes.retain(|_, v| {
                format!("{}.{}", v.catalog_name, v.schema_name).to_ascii_lowercase() != key
            });
        }
        self.persist().await?;
        Ok(())
    }

    pub async fn list_tables(
        &self,
        catalog_name: &str,
        schema_name: &str,
    ) -> Result<Vec<TableInfo>, CatalogError> {
        let schema_key = format!("{catalog_name}.{schema_name}").to_ascii_lowercase();
        let st = self.state.read().await;
        if !st.schemas.contains_key(&schema_key) {
            return Err(CatalogError::NotFound(format!(
                "Schema '{catalog_name}.{schema_name}' does not exist."
            )));
        }
        Ok(st
            .tables
            .values()
            .filter(|t| {
                format!("{}.{}", t.catalog_name, t.schema_name).to_ascii_lowercase() == schema_key
            })
            .cloned()
            .collect())
    }

    pub async fn list_all_tables(&self) -> Vec<TableInfo> {
        self.state.read().await.tables.values().cloned().collect()
    }

    pub async fn get_table(&self, full_name: &str) -> Result<TableInfo, CatalogError> {
        self.state
            .read()
            .await
            .tables
            .get(&full_name.to_ascii_lowercase())
            .cloned()
            .ok_or_else(|| CatalogError::NotFound(format!("Table '{full_name}' does not exist.")))
    }

    pub fn table_dir(&self, catalog_name: &str, schema_name: &str, table_name: &str) -> PathBuf {
        self.root_dir
            .join("tables")
            .join(catalog_name)
            .join(schema_name)
            .join(table_name)
    }

    /// Create a managed Delta table in the local metastore (initializing `_delta_log`).
    pub async fn create_table(
        &self,
        req: CreateTableRequest,
        owner: &str,
    ) -> Result<TableInfo, CatalogError> {
        let catalog_name = validate_uc_identifier(&req.catalog_name, "catalog_name")?;
        let schema_name = validate_uc_identifier(&req.schema_name, "schema_name")?;
        let name = validate_uc_identifier(&req.name, "table name")?;
        let schema_key = format!("{catalog_name}.{schema_name}").to_ascii_lowercase();
        let full_name = format!("{catalog_name}.{schema_name}.{name}");
        let key = full_name.to_ascii_lowercase();

        {
            let st = self.state.read().await;
            if !st.schemas.contains_key(&schema_key) {
                return Err(CatalogError::NotFound(format!(
                    "Schema '{catalog_name}.{schema_name}' does not exist."
                )));
            }
            if st.tables.contains_key(&key) {
                return Err(CatalogError::AlreadyExists(format!(
                    "Table '{full_name}' already exists."
                )));
            }
        }

        let storage_dir = match req.storage_location.as_deref() {
            Some(loc) if loc.starts_with("file://") => {
                let url = Url::parse(loc).map_err(|e| {
                    CatalogError::InvalidArgument(format!("invalid storage_location: {e}"))
                })?;
                url.to_file_path().map_err(|_| {
                    CatalogError::InvalidArgument("invalid file:// storage_location".into())
                })?
            }
            _ => self.table_dir(&catalog_name, &schema_name, &name),
        };
        tokio::fs::create_dir_all(&storage_dir).await?;

        let delta_fields: Vec<StructField> = req
            .columns
            .iter()
            .map(|c| StructField::new(c.name.clone(), parse_delta_type(&c.type_name), c.nullable))
            .collect();

        if !delta_fields.is_empty() {
            let table_url = Url::from_directory_path(&storage_dir)
                .map_err(|_| CatalogError::InvalidPath("invalid delta table directory".into()))?;
            let _ = DeltaTable::try_from_url(table_url.clone())
                .await
                .map_err(|e| CatalogError::Delta(e.to_string()))?;
            deltalake::operations::create::CreateBuilder::new()
                .with_location(table_url.as_str())
                .with_table_name(full_name.clone())
                .with_columns(delta_fields)
                .with_save_mode(SaveMode::Ignore)
                .await
                .map_err(|e| CatalogError::Delta(e.to_string()))?;
        }

        let storage_location = Url::from_directory_path(&storage_dir)
            .map_err(|_| CatalogError::InvalidPath("invalid delta table directory".into()))?
            .to_string();
        let now = Utc::now().timestamp_millis();
        let info = TableInfo {
            name,
            catalog_name,
            schema_name,
            full_name,
            table_type: req.table_type.unwrap_or_else(|| "MANAGED".to_string()),
            data_source_format: req
                .data_source_format
                .unwrap_or_else(|| "DELTA".to_string()),
            storage_location,
            owner: owner.to_string(),
            comment: req.comment,
            columns: req.columns,
            properties: req.properties,
            created_at: now,
            updated_at: now,
        };

        self.state.write().await.tables.insert(key, info.clone());
        self.persist().await?;
        Ok(info)
    }

    /// Create or replace a Delta table from Arrow [`RecordBatch`]es and register it in UC.
    pub async fn write_delta_table(
        &self,
        catalog_name: &str,
        schema_name: &str,
        table_name: &str,
        batches: Vec<RecordBatch>,
        save_mode: SaveMode,
        owner: &str,
    ) -> Result<TableInfo, CatalogError> {
        let catalog_name = validate_uc_identifier(catalog_name, "catalog_name")?;
        let schema_name = validate_uc_identifier(schema_name, "schema_name")?;
        let table_name = validate_uc_identifier(table_name, "table_name")?;
        let full_name = format!("{catalog_name}.{schema_name}.{table_name}");

        if !self
            .schema_exists(&format!("{catalog_name}.{schema_name}"))
            .await
        {
            return Err(CatalogError::NotFound(format!(
                "Schema '{catalog_name}.{schema_name}' does not exist."
            )));
        }

        let storage_dir = self.table_dir(&catalog_name, &schema_name, &table_name);
        tokio::fs::create_dir_all(&storage_dir).await?;
        let table_url = Url::from_directory_path(&storage_dir)
            .map_err(|_| CatalogError::InvalidPath("invalid delta table directory".into()))?;

        let arrow_schema: ArrowSchema = batches
            .first()
            .map(|b| (*b.schema()).clone())
            .ok_or_else(|| CatalogError::InvalidArgument("batches must not be empty".into()))?;

        let log_exists = tokio::fs::try_exists(storage_dir.join("_delta_log"))
            .await
            .unwrap_or(false);
        let (log_store, existing_snapshot) = if log_exists {
            let existing = open_table(table_url.clone()).await.map_err(|e| {
                CatalogError::Delta(format!(
                    "failed to open existing delta table '{full_name}': {e}"
                ))
            })?;
            let snap = existing
                .snapshot()
                .map_err(|e| CatalogError::Delta(e.to_string()))?
                .snapshot()
                .clone();
            (existing.log_store(), Some(snap))
        } else {
            let store = deltalake::logstore::logstore_for(
                &table_url,
                deltalake::logstore::StorageConfig::default(),
            )
            .map_err(|e| CatalogError::Delta(e.to_string()))?;
            (store, None)
        };

        let table = deltalake::operations::write::WriteBuilder::new(log_store, existing_snapshot)
            .with_input_batches(batches)
            .with_save_mode(save_mode)
            .with_table_name(full_name.clone())
            .await
            .map_err(|e| CatalogError::Delta(e.to_string()))?;

        let _ = table;
        let columns = arrow_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| TableColumnInfo {
                name: f.name().clone(),
                type_text: arrow_type_to_sql(f.data_type()).to_string(),
                type_name: arrow_type_to_uc_name(f.data_type()).to_string(),
                position: i,
                nullable: f.is_nullable(),
                comment: None,
            })
            .collect();

        let key = full_name.to_ascii_lowercase();
        let now = Utc::now().timestamp_millis();
        let created_at = self
            .state
            .read()
            .await
            .tables
            .get(&key)
            .map(|t| t.created_at)
            .unwrap_or(now);
        let info = TableInfo {
            name: table_name,
            catalog_name,
            schema_name,
            full_name: full_name.clone(),
            table_type: "MANAGED".to_string(),
            data_source_format: "DELTA".to_string(),
            storage_location: table_url.to_string(),
            owner: owner.to_string(),
            comment: None,
            columns,
            properties: BTreeMap::new(),
            created_at,
            updated_at: now,
        };
        self.state.write().await.tables.insert(key, info.clone());
        self.persist().await?;
        Ok(info)
    }

    /// Open a registered Delta table via `delta-rs`.
    pub async fn open_delta_table(&self, full_name: &str) -> Result<DeltaTable, CatalogError> {
        let info = self.get_table(full_name).await?;
        let url = Url::parse(&info.storage_location)
            .map_err(|e| CatalogError::Delta(format!("invalid storage URL: {e}")))?;
        open_table(url).await.map_err(|e| {
            CatalogError::Delta(format!("failed to open delta table '{full_name}': {e}"))
        })
    }

    pub async fn delete_table(&self, full_name: &str) -> Result<(), CatalogError> {
        let key = full_name.to_ascii_lowercase();
        let removed = self.state.write().await.tables.remove(&key);
        let info = removed.ok_or_else(|| {
            CatalogError::NotFound(format!("Table '{full_name}' does not exist."))
        })?;
        if let Ok(url) = Url::parse(&info.storage_location) {
            if let Ok(path) = url.to_file_path() {
                if path.starts_with(&self.root_dir) {
                    let _ = tokio::fs::remove_dir_all(path).await;
                }
            }
        }
        self.persist().await?;
        Ok(())
    }

    pub async fn list_volumes(
        &self,
        catalog_name: &str,
        schema_name: &str,
    ) -> Result<Vec<VolumeInfo>, CatalogError> {
        let schema_key = format!("{catalog_name}.{schema_name}").to_ascii_lowercase();
        let st = self.state.read().await;
        if !st.schemas.contains_key(&schema_key) {
            return Err(CatalogError::NotFound(format!(
                "Schema '{catalog_name}.{schema_name}' does not exist."
            )));
        }
        Ok(st
            .volumes
            .values()
            .filter(|v| {
                format!("{}.{}", v.catalog_name, v.schema_name).to_ascii_lowercase() == schema_key
            })
            .cloned()
            .collect())
    }

    pub async fn get_volume(&self, full_name: &str) -> Result<VolumeInfo, CatalogError> {
        self.state
            .read()
            .await
            .volumes
            .get(&full_name.to_ascii_lowercase())
            .cloned()
            .ok_or_else(|| CatalogError::NotFound(format!("Volume '{full_name}' does not exist.")))
    }

    pub fn volume_root_dir(&self, info: &VolumeInfo) -> PathBuf {
        self.root_dir
            .join("volumes")
            .join(&info.catalog_name)
            .join(&info.schema_name)
            .join(&info.name)
    }

    pub async fn create_volume(
        &self,
        req: CreateVolumeRequest,
        owner: &str,
    ) -> Result<VolumeInfo, CatalogError> {
        let catalog_name = validate_uc_identifier(&req.catalog_name, "catalog_name")?;
        let schema_name = validate_uc_identifier(&req.schema_name, "schema_name")?;
        let name = validate_uc_identifier(&req.name, "volume name")?;
        let schema_key = format!("{catalog_name}.{schema_name}").to_ascii_lowercase();
        let full_name = format!("{catalog_name}.{schema_name}.{name}");
        let key = full_name.to_ascii_lowercase();

        let dir = self
            .root_dir
            .join("volumes")
            .join(&catalog_name)
            .join(&schema_name)
            .join(&name);

        let info = {
            let mut st = self.state.write().await;
            if !st.schemas.contains_key(&schema_key) {
                return Err(CatalogError::NotFound(format!(
                    "Schema '{catalog_name}.{schema_name}' does not exist."
                )));
            }
            if st.volumes.contains_key(&key) {
                return Err(CatalogError::AlreadyExists(format!(
                    "Volume '{full_name}' already exists."
                )));
            }
            let now = Utc::now().timestamp_millis();
            let info = VolumeInfo {
                name,
                catalog_name,
                schema_name,
                full_name: full_name.clone(),
                volume_type: req.volume_type.unwrap_or_else(|| "MANAGED".to_string()),
                storage_location: format!("file://{}", dir.display()),
                owner: owner.to_string(),
                comment: req.comment,
                created_at: now,
                updated_at: now,
            };
            st.volumes.insert(key, info.clone());
            info
        };
        tokio::fs::create_dir_all(&dir).await?;
        self.persist().await?;
        Ok(info)
    }

    pub async fn delete_volume(&self, full_name: &str) -> Result<(), CatalogError> {
        let key = full_name.to_ascii_lowercase();
        let info = self
            .state
            .write()
            .await
            .volumes
            .remove(&key)
            .ok_or_else(|| {
                CatalogError::NotFound(format!("Volume '{full_name}' does not exist."))
            })?;
        let dir = self.volume_root_dir(&info);
        if dir.starts_with(&self.root_dir) {
            let _ = tokio::fs::remove_dir_all(dir).await;
        }
        self.persist().await?;
        Ok(())
    }
}

fn parse_delta_type(type_name: &str) -> DeltaDataType {
    match type_name.to_ascii_uppercase().as_str() {
        "INT" | "INTEGER" => DeltaDataType::Primitive(PrimitiveType::Integer),
        "LONG" | "BIGINT" => DeltaDataType::Primitive(PrimitiveType::Long),
        "SHORT" | "SMALLINT" => DeltaDataType::Primitive(PrimitiveType::Short),
        "BYTE" | "TINYINT" => DeltaDataType::Primitive(PrimitiveType::Byte),
        "FLOAT" => DeltaDataType::Primitive(PrimitiveType::Float),
        "DOUBLE" => DeltaDataType::Primitive(PrimitiveType::Double),
        "BOOLEAN" | "BOOL" => DeltaDataType::Primitive(PrimitiveType::Boolean),
        "DATE" => DeltaDataType::Primitive(PrimitiveType::Date),
        "TIMESTAMP" => DeltaDataType::Primitive(PrimitiveType::Timestamp),
        "BINARY" => DeltaDataType::Primitive(PrimitiveType::Binary),
        _ => DeltaDataType::Primitive(PrimitiveType::String),
    }
}

fn arrow_type_to_sql(dt: &arrow::datatypes::DataType) -> &'static str {
    use arrow::datatypes::DataType;
    match dt {
        DataType::Boolean => "BOOLEAN",
        DataType::Int8 => "TINYINT",
        DataType::Int16 => "SMALLINT",
        DataType::Int32 => "INT",
        DataType::Int64 => "BIGINT",
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => "BIGINT",
        DataType::Float32 => "FLOAT",
        DataType::Float64 => "DOUBLE",
        DataType::Date32 | DataType::Date64 => "DATE",
        DataType::Timestamp(_, _) => "TIMESTAMP",
        DataType::Binary | DataType::LargeBinary => "BINARY",
        _ => "STRING",
    }
}

fn arrow_type_to_uc_name(dt: &arrow::datatypes::DataType) -> &'static str {
    use arrow::datatypes::DataType;
    match dt {
        DataType::Boolean => "BOOLEAN",
        DataType::Int8 => "BYTE",
        DataType::Int16 => "SHORT",
        DataType::Int32 => "INT",
        DataType::Int64 => "LONG",
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => "LONG",
        DataType::Float32 => "FLOAT",
        DataType::Float64 => "DOUBLE",
        DataType::Date32 | DataType::Date64 => "DATE",
        DataType::Timestamp(_, _) => "TIMESTAMP",
        DataType::Binary | DataType::LargeBinary => "BINARY",
        _ => "STRING",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field};
    use std::sync::Arc;
    use tempfile::tempdir;

    #[tokio::test]
    async fn delta_append_increments_version_and_preserves_created_at() {
        let tmp = tempdir().unwrap();
        let store = CatalogStore::open(tmp.path(), "local-wh-0001")
            .await
            .unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let b1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["a", "b"])),
            ],
        )
        .unwrap();
        let b2 = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![3])),
                Arc::new(StringArray::from(vec!["c"])),
            ],
        )
        .unwrap();

        let t0 = store
            .write_delta_table(
                "workspace",
                "default",
                "items",
                vec![b1],
                SaveMode::Overwrite,
                "test",
            )
            .await
            .unwrap();
        let dt0 = store
            .open_delta_table("workspace.default.items")
            .await
            .unwrap();
        assert_eq!(dt0.version(), Some(0));

        let t1 = store
            .write_delta_table(
                "workspace",
                "default",
                "items",
                vec![b2],
                SaveMode::Append,
                "test",
            )
            .await
            .unwrap();
        let dt1 = store
            .open_delta_table("workspace.default.items")
            .await
            .unwrap();
        assert_eq!(dt1.version(), Some(1));
        assert_eq!(t0.created_at, t1.created_at);
    }
}
