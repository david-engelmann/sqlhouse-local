use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::VcrError;

/// Versioned HTTP VCR cassette holding scrubbed Databricks wire fixtures.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VcrCassette {
    pub schema_version: u32,
    pub source: String,
    pub captured_date: String,
    pub cases: Vec<VcrCase>,
}

/// Single recorded HTTP request/response interaction.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VcrCase {
    pub name: String,
    pub description: String,
    pub request: VcrRequest,
    pub response: VcrResponse,
}

/// Recorded HTTP request (scrubbed of credentials and hostnames).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VcrRequest {
    pub method: String,
    pub path: String,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body_text: Option<String>,
    /// When `true`, replay sends an intentionally invalid Authorization header.
    #[serde(default)]
    pub expect_unauthenticated: bool,
}

/// Recorded HTTP response (scrubbed of tokens, presigned URLs, and workspace identifiers).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VcrResponse {
    pub status: u16,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body_text: Option<String>,
}

impl VcrCassette {
    pub fn load(path: &Path) -> Result<Self, VcrError> {
        let raw = std::fs::read_to_string(path)?;
        Ok(serde_json::from_str(&raw)?)
    }

    pub fn save(&self, path: &Path) -> Result<(), VcrError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let json = serde_json::to_string_pretty(self)?;
        std::fs::write(path, format!("{json}\n"))?;
        Ok(())
    }
}
