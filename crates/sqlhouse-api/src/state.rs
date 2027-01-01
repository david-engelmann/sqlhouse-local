use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use sqlhouse_catalog::{AuthManager, CatalogStore};
use sqlhouse_engine::SqlEngine;

/// Lightweight Prometheus-friendly API counters.
#[derive(Default)]
pub struct ApiMetrics {
    pub requests_total: AtomicU64,
    pub auth_failures_total: AtomicU64,
    pub rbac_denials_total: AtomicU64,
    pub volume_ops_total: AtomicU64,
}

impl ApiMetrics {
    pub fn render_prometheus(&self, engine: &SqlEngine) -> String {
        let em = engine.metrics();
        format!(
            "# HELP sqlhouse_http_requests_total Total HTTP requests handled.\n\
             # TYPE sqlhouse_http_requests_total counter\n\
             sqlhouse_http_requests_total {}\n\
             # HELP sqlhouse_auth_failures_total Total 401 authentication failures.\n\
             # TYPE sqlhouse_auth_failures_total counter\n\
             sqlhouse_auth_failures_total {}\n\
             # HELP sqlhouse_rbac_denials_total Total 403 RBAC permission denials.\n\
             # TYPE sqlhouse_rbac_denials_total counter\n\
             sqlhouse_rbac_denials_total {}\n\
             # HELP sqlhouse_volume_ops_total Total Unity Catalog Volume FS operations.\n\
             # TYPE sqlhouse_volume_ops_total counter\n\
             sqlhouse_volume_ops_total {}\n\
             # HELP sqlhouse_statements_total Total SQL statements submitted.\n\
             # TYPE sqlhouse_statements_total counter\n\
             sqlhouse_statements_total {}\n\
             # HELP sqlhouse_statements_succeeded_total Total SQL statements succeeded.\n\
             # TYPE sqlhouse_statements_succeeded_total counter\n\
             sqlhouse_statements_succeeded_total {}\n\
             # HELP sqlhouse_statements_failed_total Total SQL statements failed.\n\
             # TYPE sqlhouse_statements_failed_total counter\n\
             sqlhouse_statements_failed_total {}\n\
             # HELP sqlhouse_statements_canceled_total Total SQL statements canceled.\n\
             # TYPE sqlhouse_statements_canceled_total counter\n\
             sqlhouse_statements_canceled_total {}\n\
             # HELP sqlhouse_pipe_queries_lowered_total Total Pipe SQL queries compiled via pipesql-core.\n\
             # TYPE sqlhouse_pipe_queries_lowered_total counter\n\
             sqlhouse_pipe_queries_lowered_total {}\n",
            self.requests_total.load(Ordering::Relaxed),
            self.auth_failures_total.load(Ordering::Relaxed),
            self.rbac_denials_total.load(Ordering::Relaxed),
            self.volume_ops_total.load(Ordering::Relaxed),
            em.statements_total.load(Ordering::Relaxed),
            em.statements_succeeded.load(Ordering::Relaxed),
            em.statements_failed.load(Ordering::Relaxed),
            em.statements_canceled.load(Ordering::Relaxed),
            em.pipe_queries_lowered.load(Ordering::Relaxed),
        )
    }
}

/// Shared Axum application state.
#[derive(Clone)]
pub struct AppState {
    pub catalog: CatalogStore,
    pub engine: SqlEngine,
    pub auth: AuthManager,
    pub metrics: Arc<ApiMetrics>,
}

impl AppState {
    pub fn new(catalog: CatalogStore, engine: SqlEngine, auth: AuthManager) -> Self {
        Self {
            catalog,
            engine,
            auth,
            metrics: Arc::new(ApiMetrics::default()),
        }
    }
}
