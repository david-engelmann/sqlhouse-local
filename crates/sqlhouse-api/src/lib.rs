//! Wire-compatible Axum REST API for the Databricks SQL Statement Execution API,
//! Unity Catalog metadata, Volumes FS, OAuth 2.0, and Prometheus observability.

pub mod error;
pub mod routes;
pub mod state;

pub use error::{ApiError, ApiErrorBody};
pub use routes::build_router;
pub use state::{ApiMetrics, AppState};
