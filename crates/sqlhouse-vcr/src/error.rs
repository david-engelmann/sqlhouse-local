use thiserror::Error;

/// Typed errors for VCR capture, scrubbing, leak auditing, and strict-diff replay.
#[derive(Debug, Error)]
pub enum VcrError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("http client error: {0}")]
    Http(#[from] reqwest::Error),

    #[error("regex error: {0}")]
    Regex(#[from] regex::Error),

    #[error("leak audit failed with {0} finding(s)")]
    LeakAuditFailed(usize),

    #[error("strict diff failed with {0} mismatch(es)")]
    StrictDiffFailed(usize),

    #[error("capture error: {0}")]
    Capture(String),

    #[error("replay setup error: {0}")]
    Replay(String),
}
