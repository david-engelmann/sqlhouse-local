use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use sqlhouse_catalog::CatalogError;
use sqlhouse_engine::EngineError;

/// Databricks REST error envelope.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiErrorBody {
    pub error_code: serde_json::Value,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
}

/// Typed HTTP error converted to a Databricks JSON response.
#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub error_code: String,
    pub message: String,
    pub request_id: String,
}

impl ApiError {
    pub fn new(
        status: StatusCode,
        error_code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            status,
            error_code: error_code.into(),
            message: message.into(),
            request_id: uuid::Uuid::new_v4().to_string(),
        }
    }

    pub fn from_catalog(err: CatalogError) -> Self {
        let status =
            StatusCode::from_u16(err.status_code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        Self::new(status, err.error_code(), err.to_string())
    }

    pub fn from_engine(err: EngineError) -> Self {
        let status =
            StatusCode::from_u16(err.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        Self::new(status, err.error_code(), err.to_string())
    }
}

impl From<CatalogError> for ApiError {
    fn from(value: CatalogError) -> Self {
        Self::from_catalog(value)
    }
}

impl From<EngineError> for ApiError {
    fn from(value: EngineError) -> Self {
        Self::from_engine(value)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        // Live Databricks returns numeric `error_code: 401` on HTTP 401 responses.
        let (error_code, message, request_id) = if self.status == StatusCode::UNAUTHORIZED {
            (
                serde_json::Value::Number(401.into()),
                format!(
                    "Credential was not sent or was of an unsupported type for this API. [ReqId: {}]",
                    self.request_id
                ),
                None,
            )
        } else {
            (
                serde_json::Value::String(self.error_code),
                self.message,
                Some(self.request_id.clone()),
            )
        };
        let body = ApiErrorBody {
            error_code,
            message,
            request_id,
        };
        let mut resp = (self.status, Json(body)).into_response();
        if let Ok(val) = axum::http::HeaderValue::from_str(&self.request_id) {
            resp.headers_mut().insert("x-request-id", val);
        }
        resp
    }
}
