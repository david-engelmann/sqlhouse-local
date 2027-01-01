use std::collections::BTreeMap;
use std::path::Path;
use std::sync::OnceLock;

use regex::Regex;
use serde_json::Value;

use crate::cassette::VcrCassette;
use crate::error::VcrError;

/// Additional runtime values to redact before persisting a cassette.
#[derive(Debug, Clone, Default)]
pub struct ScrubContext {
    pub extra_secrets: Vec<String>,
    pub warehouse_id: Option<String>,
}

/// Finding reported by the secret leak scanner.
#[derive(Debug, Clone)]
pub struct LeakFinding {
    pub location: String,
    pub rule: &'static str,
}

struct CompiledPatterns {
    dapi: Regex,
    dose: Regex,
    dkea: Regex,
    aws_key: Regex,
    bearer_jwt: Regex,
    bare_jwt: Regex,
    databricks_host: Regex,
    presigned_s3: Regex,
    presigned_az: Regex,
    presigned_gcs: Regex,
    amz_sig_param: Regex,
    local_chunk_token: Regex,
}

fn patterns() -> Option<&'static CompiledPatterns> {
    static PATS: OnceLock<Option<CompiledPatterns>> = OnceLock::new();
    PATS.get_or_init(|| {
        Some(CompiledPatterns {
            dapi: Regex::new(r"dapi[A-Za-z0-9]{12,}").ok()?,
            dose: Regex::new(r"dose[A-Za-z0-9]{12,}").ok()?,
            dkea: Regex::new(r"dkea[A-Za-z0-9]{12,}").ok()?,
            aws_key: Regex::new(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b").ok()?,
            bearer_jwt: Regex::new(
                r"(?i)Bearer\s+[A-Za-z0-9\-_=]{12,}\.[A-Za-z0-9\-_=]{12,}\.[A-Za-z0-9\-_=]{12,}",
            )
            .ok()?,
            bare_jwt: Regex::new(
                r"eyJ[A-Za-z0-9\-_=]{10,}\.[A-Za-z0-9\-_=]{10,}\.[A-Za-z0-9\-_=]{10,}",
            )
            .ok()?,
            databricks_host: Regex::new(
                r"https?://[a-zA-Z0-9-]+\.(?:cloud\.databricks\.com|azuredatabricks\.net|gcp\.databricks\.com)",
            )
            .ok()?,
            presigned_s3: Regex::new(
                r"https?://[^\s\x22']*(?:amazonaws\.com|r2\.cloudflarestorage\.com)[^\s\x22']*(?:X-Amz-|Signature=)[^\s\x22']*",
            )
            .ok()?,
            presigned_az: Regex::new(
                r"https?://[^\s\x22']*blob\.core\.windows\.net[^\s\x22']*\?[^\s\x22']*sig=[^\s\x22']*",
            )
            .ok()?,
            presigned_gcs: Regex::new(
                r"https?://[^\s\x22']*storage\.googleapis\.com[^\s\x22']*(?:X-Goog-|Signature=)[^\s\x22']*",
            )
            .ok()?,
            amz_sig_param: Regex::new(r"(?i)(?:X-Amz-Signature|X-Amz-Credential|X-Amz-Security-Token|X-Goog-Signature)=[^&\s\x22']+").ok()?,
            local_chunk_token: Regex::new(r"/_sqlhouse/chunks/[A-Za-z0-9.\-]+").ok()?,
        })
    })
    .as_ref()
}

/// Scrub secret-shaped substrings and caller-supplied sensitive literals from text.
pub fn scrub_string(input: &str, ctx: &ScrubContext) -> String {
    let mut out = input.to_string();
    for secret in &ctx.extra_secrets {
        let trimmed = secret.trim();
        if !trimmed.is_empty() && trimmed.len() >= 4 {
            out = out.replace(trimmed, "<REDACTED>");
        }
    }
    if let Some(wh) = &ctx.warehouse_id {
        if !wh.is_empty() {
            out = out.replace(wh, "<WAREHOUSE_ID>");
        }
    }

    if let Some(p) = patterns() {
        out = p
            .bearer_jwt
            .replace_all(&out, "Bearer <REDACTED_JWT>")
            .into_owned();
        out = p.bare_jwt.replace_all(&out, "<REDACTED_JWT>").into_owned();
        out = p.dapi.replace_all(&out, "<REDACTED_TOKEN>").into_owned();
        out = p.dose.replace_all(&out, "<REDACTED_TOKEN>").into_owned();
        out = p.dkea.replace_all(&out, "<REDACTED_TOKEN>").into_owned();
        out = p
            .aws_key
            .replace_all(&out, "<REDACTED_AWS_KEY>")
            .into_owned();
        out = p
            .databricks_host
            .replace_all(&out, "https://workspace.redacted.invalid")
            .into_owned();
        out = p
            .presigned_s3
            .replace_all(
                &out,
                "https://presigned.redacted.invalid/chunk/redacted?redacted=1",
            )
            .into_owned();
        out = p
            .presigned_az
            .replace_all(
                &out,
                "https://presigned.redacted.invalid/chunk/redacted?redacted=1",
            )
            .into_owned();
        out = p
            .presigned_gcs
            .replace_all(
                &out,
                "https://presigned.redacted.invalid/chunk/redacted?redacted=1",
            )
            .into_owned();
        out = p
            .amz_sig_param
            .replace_all(&out, "sig=<REDACTED>")
            .into_owned();
        out = p
            .local_chunk_token
            .replace_all(&out, "/_sqlhouse/chunks/<REDACTED>")
            .into_owned();
    }
    out
}

/// Recursively scrub JSON keys and string values.
pub fn scrub_json(value: &Value, ctx: &ScrubContext) -> Value {
    match value {
        Value::String(s) => Value::String(scrub_string(s, ctx)),
        Value::Array(items) => Value::Array(items.iter().map(|v| scrub_json(v, ctx)).collect()),
        Value::Object(map) => {
            let mut out = serde_json::Map::new();
            for (k, v) in map {
                let lk = k.to_ascii_lowercase();
                let scrubbed_val = match lk.as_str() {
                    "external_link" | "next_chunk_external_link" => Value::String(
                        "https://presigned.redacted.invalid/chunk/redacted?redacted=1".to_string(),
                    ),
                    "access_token" | "client_secret" | "authorization" | "cookie"
                    | "set-cookie" => Value::String("<REDACTED>".to_string()),
                    "warehouse_id" => Value::String("<WAREHOUSE_ID>".to_string()),
                    "workspace_id" | "org_id" => Value::String("<WORKSPACE_ID>".to_string()),
                    "metastore_id" => Value::String("<METASTORE_ID>".to_string()),
                    "owner" | "creator_name" => Value::String("<PRINCIPAL>".to_string()),
                    "statement_id" => {
                        if matches!(v, Value::String(_)) {
                            Value::String(scrub_string(v.as_str().unwrap_or_default(), ctx))
                        } else {
                            scrub_json(v, ctx)
                        }
                    }
                    _ => scrub_json(v, ctx),
                };
                out.insert(k.clone(), scrubbed_val);
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}

/// Scrub HTTP header maps, always redacting sensitive headers.
pub fn scrub_headers(
    headers: &BTreeMap<String, String>,
    ctx: &ScrubContext,
) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for (k, v) in headers {
        let lk = k.to_ascii_lowercase();
        let val = if matches!(
            lk.as_str(),
            "authorization"
                | "cookie"
                | "set-cookie"
                | "x-databricks-org-id"
                | "proxy-authorization"
        ) {
            "<REDACTED>".to_string()
        } else {
            scrub_string(v, ctx)
        };
        out.insert(lk, val);
    }
    out
}

/// Scrub an entire [`VcrCassette`] in place.
pub fn scrub_cassette(cassette: &mut VcrCassette, ctx: &ScrubContext) {
    cassette.source = scrub_string(&cassette.source, ctx);
    for case in &mut cassette.cases {
        case.request.path = scrub_string(&case.request.path, ctx);
        case.request.headers = scrub_headers(&case.request.headers, ctx);
        case.request.body = case.request.body.as_ref().map(|b| scrub_json(b, ctx));
        case.request.body_text = case
            .request
            .body_text
            .as_ref()
            .map(|t| scrub_string(t, ctx));

        case.response.headers = scrub_headers(&case.response.headers, ctx);
        case.response.body = case.response.body.as_ref().map(|b| scrub_json(b, ctx));
        case.response.body_text = case
            .response
            .body_text
            .as_ref()
            .map(|t| scrub_string(t, ctx));
    }
}

/// Scan text for any unredacted secret-shaped strings.
pub fn audit_text(location: &str, text: &str) -> Vec<LeakFinding> {
    let mut findings = Vec::new();
    let Some(p) = patterns() else {
        return findings;
    };
    let rules: [(&Regex, &'static str); 10] = [
        (&p.dapi, "databricks_dapi_token"),
        (&p.dose, "databricks_dose_token"),
        (&p.dkea, "databricks_dkea_token"),
        (&p.aws_key, "aws_access_key"),
        (&p.bearer_jwt, "raw_bearer_jwt"),
        (&p.bare_jwt, "raw_jwt"),
        (&p.databricks_host, "databricks_workspace_host"),
        (&p.presigned_s3, "presigned_s3_url"),
        (&p.presigned_az, "presigned_azure_url"),
        (&p.presigned_gcs, "presigned_gcs_url"),
    ];
    for (re, rule) in rules {
        if re.is_match(text) {
            findings.push(LeakFinding {
                location: location.to_string(),
                rule,
            });
        }
    }
    if p.amz_sig_param.is_match(text) {
        findings.push(LeakFinding {
            location: location.to_string(),
            rule: "signed_query_param",
        });
    }
    findings
}

/// Recursively audit all JSON files in a directory for leaks.
pub fn audit_dir(dir: &Path) -> Result<Vec<LeakFinding>, VcrError> {
    let mut findings = Vec::new();
    if !dir.exists() {
        return Ok(findings);
    }
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            findings.extend(audit_dir(&path)?);
        } else if path.extension().and_then(|e| e.to_str()) == Some("json") {
            let text = std::fs::read_to_string(&path)?;
            findings.extend(audit_text(&path.display().to_string(), &text));
        }
    }
    Ok(findings)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use serde_json::json;

    #[test]
    fn scrub_and_audit_redacts_secrets_and_presigned_urls() {
        let fake_tok = format!("{}{}", "da", "pi0123456789abcdef0123");
        let fake_host = format!("https://dbc-fake1234.{}.com", "cloud.databricks");
        let fake_presigned = format!(
            "https://bucket.s3.us-east-1.{}.com/path?X-Amz-Signature=deadbeef",
            "amazonaws"
        );
        let ctx = ScrubContext {
            extra_secrets: vec!["super-secret-value".to_string()],
            warehouse_id: Some("wh123456".to_string()),
        };

        let val = json!({
            "host": fake_host,
            "tok": fake_tok,
            "external_link": fake_presigned,
            "warehouse_id": "wh123456",
            "note": "contains super-secret-value"
        });
        let scrubbed = scrub_json(&val, &ctx);
        let text = serde_json::to_string(&scrubbed).unwrap();
        assert!(audit_text("test", &text).is_empty(), "leaked: {text}");
        assert!(!text.contains("deadbeef"));
        assert!(!text.contains("wh123456"));
        assert!(!text.contains("super-secret-value"));
    }

    proptest! {
        #[test]
        fn scrubbed_synthetic_dapi_tokens_always_pass_audit(suffix in "[a-zA-Z0-9]{16,32}") {
            let tok = format!("{}{}{}", "da", "pi", suffix);
            let ctx = ScrubContext::default();
            let scrubbed = scrub_string(&format!("token={tok}"), &ctx);
            prop_assert!(audit_text("prop", &scrubbed).is_empty());
        }

        #[test]
        fn scrubbed_synthetic_workspace_hosts_always_pass_audit(sub in "[a-z0-9]{4,12}") {
            let host = format!("https://dbc-{sub}.{}.com/api/2.0/sql", "cloud.databricks");
            let ctx = ScrubContext::default();
            let scrubbed = scrub_string(&host, &ctx);
            prop_assert!(audit_text("prop", &scrubbed).is_empty());
        }
    }
}
