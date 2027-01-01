use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use hmac::{Hmac, Mac};
use rand::RngCore;
use sha2::Sha256;
use subtle::ConstantTimeEq;
use tokio::sync::RwLock;

use crate::error::EngineError;

type HmacSha256 = Hmac<Sha256>;

const DEFAULT_MAX_CHUNKS: usize = 256;
const DEFAULT_TTL_SECS: i64 = 900;

/// Stored serialized chunk bytes for `EXTERNAL_LINKS` downloads.
#[derive(Debug, Clone)]
pub struct StoredChunk {
    pub chunk_id: String,
    pub statement_id: String,
    pub chunk_index: usize,
    pub row_offset: usize,
    pub row_count: usize,
    pub byte_count: usize,
    pub content_type: &'static str,
    pub payload: Vec<u8>,
    pub expires_at: DateTime<Utc>,
}

/// Bounded in-memory chunk store with HMAC-SHA256 signed download tokens.
#[derive(Clone)]
pub struct ChunkStore {
    inner: Arc<ChunkStoreInner>,
}

struct ChunkStoreInner {
    hmac_key: Vec<u8>,
    max_chunks: usize,
    ttl_secs: i64,
    state: RwLock<ChunkState>,
}

#[derive(Default)]
struct ChunkState {
    entries: HashMap<String, StoredChunk>,
    order: VecDeque<String>,
}

impl ChunkStore {
    pub fn new(
        hmac_key: Option<Vec<u8>>,
        max_chunks: Option<usize>,
        ttl_secs: Option<i64>,
    ) -> Self {
        let key = hmac_key.filter(|k| k.len() >= 16).unwrap_or_else(|| {
            let mut buf = vec![0u8; 32];
            rand::thread_rng().fill_bytes(&mut buf);
            buf
        });
        Self {
            inner: Arc::new(ChunkStoreInner {
                hmac_key: key,
                max_chunks: max_chunks.unwrap_or(DEFAULT_MAX_CHUNKS).max(16),
                ttl_secs: ttl_secs.unwrap_or(DEFAULT_TTL_SECS).max(30),
                state: RwLock::new(ChunkState::default()),
            }),
        }
    }

    /// Store a serialized chunk and return its metadata + signed token.
    pub async fn put_chunk(
        &self,
        statement_id: &str,
        chunk_index: usize,
        row_offset: usize,
        row_count: usize,
        content_type: &'static str,
        payload: Vec<u8>,
    ) -> Result<(StoredChunk, String), EngineError> {
        let chunk_id = uuid::Uuid::new_v4().to_string();
        let expires_at = Utc::now() + Duration::seconds(self.inner.ttl_secs);
        let byte_count = payload.len();
        let stored = StoredChunk {
            chunk_id: chunk_id.clone(),
            statement_id: statement_id.to_string(),
            chunk_index,
            row_offset,
            row_count,
            byte_count,
            content_type,
            payload,
            expires_at,
        };
        let token = self.sign_token(&chunk_id, expires_at.timestamp())?;

        let mut st = self.inner.state.write().await;
        while st.order.len() >= self.inner.max_chunks {
            if let Some(old_id) = st.order.pop_front() {
                st.entries.remove(&old_id);
            }
        }
        st.order.push_back(chunk_id.clone());
        st.entries.insert(chunk_id, stored.clone());
        Ok((stored, token))
    }

    /// Mint a fresh signed token for an existing chunk owned by `statement_id` and `chunk_index`.
    pub async fn refresh_link(
        &self,
        statement_id: &str,
        chunk_index: usize,
    ) -> Result<(StoredChunk, String), EngineError> {
        let mut st = self.inner.state.write().await;
        let Some(chunk) = st
            .entries
            .values_mut()
            .find(|c| c.statement_id == statement_id && c.chunk_index == chunk_index)
        else {
            return Err(EngineError::ChunkNotFound(format!(
                "result chunk {chunk_index} for statement {statement_id} not found"
            )));
        };
        chunk.expires_at = Utc::now() + Duration::seconds(self.inner.ttl_secs);
        let cloned = chunk.clone();
        drop(st);
        let token = self.sign_token(&cloned.chunk_id, cloned.expires_at.timestamp())?;
        Ok((cloned, token))
    }

    /// Verify an HMAC-signed download token in constant time and fetch the chunk.
    pub async fn verify_and_get(&self, token: &str) -> Result<StoredChunk, EngineError> {
        let parts: Vec<&str> = token.split('.').collect();
        if parts.len() != 3 {
            return Err(EngineError::ChunkNotFound("invalid chunk token".into()));
        }
        let chunk_id = parts[0];
        let exp_unix: i64 = parts[1]
            .parse()
            .map_err(|_| EngineError::ChunkNotFound("invalid chunk expiration".into()))?;
        let provided_sig = hex::decode(parts[2])
            .map_err(|_| EngineError::ChunkNotFound("invalid chunk signature encoding".into()))?;

        let expected_sig = self.compute_mac(chunk_id, exp_unix)?;
        if !bool::from(provided_sig.as_slice().ct_eq(expected_sig.as_slice())) {
            return Err(EngineError::PermissionDenied(
                "invalid chunk signature".into(),
            ));
        }

        if Utc::now().timestamp() > exp_unix {
            return Err(EngineError::ChunkNotFound("chunk link has expired".into()));
        }

        let st = self.inner.state.read().await;
        st.entries
            .get(chunk_id)
            .cloned()
            .ok_or_else(|| EngineError::ChunkNotFound("chunk not found".into()))
    }

    fn sign_token(&self, chunk_id: &str, exp_unix: i64) -> Result<String, EngineError> {
        let sig = self.compute_mac(chunk_id, exp_unix)?;
        Ok(format!("{chunk_id}.{exp_unix}.{}", hex::encode(sig)))
    }

    fn compute_mac(&self, chunk_id: &str, exp_unix: i64) -> Result<Vec<u8>, EngineError> {
        let mut mac = HmacSha256::new_from_slice(&self.inner.hmac_key)
            .map_err(|e| EngineError::Execution(format!("HMAC init failed: {e}")))?;
        mac.update(chunk_id.as_bytes());
        mac.update(b".");
        mac.update(exp_unix.to_string().as_bytes());
        Ok(mac.finalize().into_bytes().to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn signed_chunk_roundtrip_and_tamper_rejection() {
        let store = ChunkStore::new(None, None, Some(60));
        let (chunk, token) = store
            .put_chunk("stmt-1", 0, 0, 2, "application/json", b"[[\"a\"]]".to_vec())
            .await
            .unwrap();
        let fetched = store.verify_and_get(&token).await.unwrap();
        assert_eq!(fetched.chunk_id, chunk.chunk_id);
        assert_eq!(fetched.payload, b"[[\"a\"]]");

        let tampered = format!("{token}00");
        assert!(store.verify_and_get(&tampered).await.is_err());
    }
}
