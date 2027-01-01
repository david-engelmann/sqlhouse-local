use std::net::SocketAddr;
use std::path::PathBuf;

use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use sqlhouse_catalog::{AuthConfig, AuthManager, CatalogError, CatalogStore};
use sqlhouse_engine::{ChunkStore, SqlEngine};

use crate::routes::build_router;
use crate::state::AppState;

/// In-process HTTP test server binding `127.0.0.1:0` with an isolated temp data directory
/// and pre-minted local tokens for `admin`, `reader`, and `guest` principals.
pub struct SqlhouseTestServer {
    base_url: String,
    warehouse_id: String,
    admin_token: String,
    reader_token: String,
    guest_token: String,
    catalog: CatalogStore,
    data_dir: PathBuf,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl SqlhouseTestServer {
    /// Start a test server with default settings (`127.0.0.1:0`, temp data dir).
    pub async fn start() -> Result<Self, CatalogError> {
        Self::start_with_chunk_rows(1000).await
    }

    /// Start a test server with a custom maximum row count per `EXTERNAL_LINKS` chunk.
    pub async fn start_with_chunk_rows(chunk_rows: usize) -> Result<Self, CatalogError> {
        let data_dir = std::env::temp_dir().join(format!("sqlhouse-test-{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir_all(&data_dir).await?;
        let warehouse_id = "local-wh-0001".to_string();

        let catalog = CatalogStore::open(&data_dir, &warehouse_id).await?;
        let auth = AuthManager::new(AuthConfig::default())?;

        let admin_token = mint(&auth, "sqlhouse-admin")?;
        let reader_token = mint(&auth, "sqlhouse-reader")?;
        let guest_token = mint(&auth, "sqlhouse-guest")?;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr: SocketAddr = listener.local_addr()?;
        let base_url = format!("http://{addr}");

        let chunks = ChunkStore::new(None, None, None);
        let engine =
            SqlEngine::new(catalog.clone(), chunks, base_url.clone()).with_chunk_rows(chunk_rows);
        let app = build_router(AppState::new(catalog.clone(), engine, auth));

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.await;
                })
                .await;
        });

        Ok(Self {
            base_url,
            warehouse_id,
            admin_token,
            reader_token,
            guest_token,
            catalog,
            data_dir,
            shutdown_tx: Some(shutdown_tx),
            task: Some(task),
        })
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn warehouse_id(&self) -> &str {
        &self.warehouse_id
    }

    pub fn admin_token(&self) -> &str {
        &self.admin_token
    }

    pub fn reader_token(&self) -> &str {
        &self.reader_token
    }

    pub fn guest_token(&self) -> &str {
        &self.guest_token
    }

    pub fn catalog(&self) -> &CatalogStore {
        &self.catalog
    }
}

impl Drop for SqlhouseTestServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            task.abort();
        }
        let _ = std::fs::remove_dir_all(&self.data_dir);
    }
}

fn mint(auth: &AuthManager, client_id: &str) -> Result<String, CatalogError> {
    let p = auth
        .principal(client_id)
        .ok_or_else(|| CatalogError::Config(format!("missing principal: {client_id}")))?;
    auth.mint_for_principal(&p)
}
