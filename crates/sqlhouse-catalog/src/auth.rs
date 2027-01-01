use std::collections::HashMap;
use std::sync::Arc;

use chrono::Utc;
use jsonwebtoken::{decode, encode, Algorithm, DecodingKey, EncodingKey, Header, Validation};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;

use crate::error::CatalogError;
use crate::types::{Grant, Principal, PrincipalConfig, Privilege, TokenResponse};

const DEFAULT_TOKEN_TTL_SECS: u64 = 3600;
const JWT_ISSUER: &str = "sqlhouse-local";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Claims {
    sub: String,
    iss: String,
    iat: i64,
    exp: i64,
    #[serde(default)]
    name: String,
    #[serde(default)]
    is_admin: bool,
    #[serde(default)]
    grants: Vec<Grant>,
}

/// Configuration for local OAuth 2.0 token issuance and RBAC enforcement.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthConfig {
    /// Hex-encoded HMAC-SHA256 signing secret (if omitted, generated randomly at startup).
    #[serde(default)]
    pub jwt_secret_hex: Option<String>,
    #[serde(default = "default_token_ttl")]
    pub token_ttl_secs: u64,
    #[serde(default)]
    pub principals: Vec<PrincipalConfig>,
}

fn default_token_ttl() -> u64 {
    DEFAULT_TOKEN_TTL_SECS
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            jwt_secret_hex: None,
            token_ttl_secs: DEFAULT_TOKEN_TTL_SECS,
            principals: vec![
                PrincipalConfig {
                    client_id: "sqlhouse-admin".to_string(),
                    client_secret: "local-admin-dev-secret".to_string(),
                    display_name: Some("sqlhouse-admin".to_string()),
                    is_admin: true,
                    grants: vec![Grant {
                        scope: "*".to_string(),
                        privileges: vec![Privilege::AllPrivileges],
                    }],
                },
                PrincipalConfig {
                    client_id: "sqlhouse-reader".to_string(),
                    client_secret: "local-reader-dev-secret".to_string(),
                    display_name: Some("sqlhouse-reader".to_string()),
                    is_admin: false,
                    grants: vec![Grant {
                        scope: "workspace".to_string(),
                        privileges: vec![
                            Privilege::UseCatalog,
                            Privilege::UseSchema,
                            Privilege::Select,
                            Privilege::ReadVolume,
                        ],
                    }],
                },
                PrincipalConfig {
                    client_id: "sqlhouse-guest".to_string(),
                    client_secret: "local-guest-dev-secret".to_string(),
                    display_name: Some("sqlhouse-guest".to_string()),
                    is_admin: false,
                    grants: vec![],
                },
            ],
        }
    }
}

/// Local OAuth 2.0 JWT issuer, bearer authenticator, and Unity Catalog RBAC evaluator.
#[derive(Clone)]
pub struct AuthManager {
    inner: Arc<AuthInner>,
}

struct AuthInner {
    encoding_key: EncodingKey,
    decoding_key: DecodingKey,
    token_ttl_secs: u64,
    principals: HashMap<String, PrincipalConfig>,
}

impl AuthManager {
    /// Construct an `AuthManager` from `AuthConfig`.
    pub fn new(config: AuthConfig) -> Result<Self, CatalogError> {
        let secret_bytes = match config.jwt_secret_hex {
            Some(hex_str) => hex::decode(hex_str.trim())
                .map_err(|e| CatalogError::Config(format!("invalid jwt_secret_hex: {e}")))?,
            None => {
                let mut bytes = vec![0u8; 32];
                rand::thread_rng().fill_bytes(&mut bytes);
                bytes
            }
        };
        if secret_bytes.len() < 16 {
            return Err(CatalogError::Config(
                "jwt signing secret must be at least 16 bytes".to_string(),
            ));
        }

        let principals = config
            .principals
            .into_iter()
            .map(|p| (p.client_id.clone(), p))
            .collect();

        Ok(Self {
            inner: Arc::new(AuthInner {
                encoding_key: EncodingKey::from_secret(&secret_bytes),
                decoding_key: DecodingKey::from_secret(&secret_bytes),
                token_ttl_secs: config.token_ttl_secs.max(60),
                principals,
            }),
        })
    }

    /// Authenticate OAuth 2.0 `client_credentials` and mint a local HS256 JWT.
    pub fn issue_token(
        &self,
        grant_type: &str,
        client_id: &str,
        client_secret: &str,
        scope: Option<String>,
    ) -> Result<TokenResponse, CatalogError> {
        if grant_type != "client_credentials" {
            return Err(CatalogError::InvalidArgument(format!(
                "unsupported grant_type: {grant_type}"
            )));
        }

        let cfg =
            self.inner.principals.get(client_id).ok_or_else(|| {
                CatalogError::Unauthenticated("Invalid client credentials.".into())
            })?;

        let secret_ok = bool::from(cfg.client_secret.as_bytes().ct_eq(client_secret.as_bytes()));
        if !secret_ok {
            return Err(CatalogError::Unauthenticated(
                "Invalid client credentials.".into(),
            ));
        }

        let principal = Principal {
            client_id: cfg.client_id.clone(),
            display_name: cfg
                .display_name
                .clone()
                .unwrap_or_else(|| cfg.client_id.clone()),
            is_admin: cfg.is_admin,
            grants: cfg.grants.clone(),
        };
        let access_token = self.mint_for_principal(&principal)?;

        Ok(TokenResponse {
            access_token,
            token_type: "Bearer".to_string(),
            expires_in: self.inner.token_ttl_secs,
            scope,
        })
    }

    /// Mint a JWT directly for a known [`Principal`] (used internally by CLI/tests).
    pub fn mint_for_principal(&self, principal: &Principal) -> Result<String, CatalogError> {
        let now = Utc::now().timestamp();
        let exp = now + self.inner.token_ttl_secs as i64;
        let claims = Claims {
            sub: principal.client_id.clone(),
            iss: JWT_ISSUER.to_string(),
            iat: now,
            exp,
            name: principal.display_name.clone(),
            is_admin: principal.is_admin,
            grants: principal.grants.clone(),
        };
        encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &self.inner.encoding_key,
        )
        .map_err(|e| CatalogError::Config(format!("failed to sign JWT: {e}")))
    }

    /// Look up a configured principal by `client_id`.
    pub fn principal(&self, client_id: &str) -> Option<Principal> {
        self.inner.principals.get(client_id).map(|cfg| Principal {
            client_id: cfg.client_id.clone(),
            display_name: cfg
                .display_name
                .clone()
                .unwrap_or_else(|| cfg.client_id.clone()),
            is_admin: cfg.is_admin,
            grants: cfg.grants.clone(),
        })
    }

    /// Verify a `Bearer <jwt>` Authorization header value and return the [`Principal`].
    pub fn authenticate_header(
        &self,
        header_value: Option<&str>,
    ) -> Result<Principal, CatalogError> {
        let raw = header_value
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| CatalogError::Unauthenticated("Invalid access token.".into()))?;

        let token = raw
            .strip_prefix("Bearer ")
            .or_else(|| raw.strip_prefix("bearer "))
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| CatalogError::Unauthenticated("Invalid access token.".into()))?;

        self.verify_token(token)
    }

    /// Verify a raw JWT string.
    pub fn verify_token(&self, token: &str) -> Result<Principal, CatalogError> {
        let mut validation = Validation::new(Algorithm::HS256);
        validation.set_issuer(&[JWT_ISSUER]);
        validation.validate_exp = true;

        let data = decode::<Claims>(token, &self.inner.decoding_key, &validation)
            .map_err(|_| CatalogError::Unauthenticated("Invalid access token.".into()))?;

        Ok(Principal {
            client_id: data.claims.sub,
            display_name: data.claims.name,
            is_admin: data.claims.is_admin,
            grants: data.claims.grants,
        })
    }

    /// Check whether `principal` holds `required` privilege on `target_scope`.
    ///
    /// Scopes match hierarchically (`"*"` covers everything; `"workspace"` covers
    /// `"workspace.default"` and `"workspace.default.events"`).
    pub fn has_privilege(principal: &Principal, required: Privilege, target_scope: &str) -> bool {
        if principal.is_admin {
            return true;
        }
        let target = target_scope.trim().to_ascii_lowercase();
        principal.grants.iter().any(|grant| {
            scope_covers(&grant.scope, &target)
                && grant.privileges.iter().any(|p| {
                    *p == Privilege::AllPrivileges
                        || *p == Privilege::Manage
                        || *p == required
                        || (*p == Privilege::Modify && required == Privilege::Select)
                        || (*p == Privilege::WriteVolume && required == Privilege::ReadVolume)
                })
        })
    }

    /// Enforce a required privilege, returning a Databricks `403 PERMISSION_DENIED` error if denied.
    pub fn require_privilege(
        principal: &Principal,
        required: Privilege,
        target_scope: &str,
    ) -> Result<(), CatalogError> {
        if Self::has_privilege(principal, required, target_scope) {
            Ok(())
        } else {
            Err(CatalogError::PermissionDenied(format!(
                "User does not have {} on '{}'.",
                required.as_str(),
                target_scope
            )))
        }
    }
}

fn scope_covers(grant_scope: &str, target: &str) -> bool {
    let gs = grant_scope.trim().to_ascii_lowercase();
    if gs == "*" {
        return true;
    }
    if gs == target {
        return true;
    }
    target
        .strip_prefix(&gs)
        .is_some_and(|rest| rest.starts_with('.'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oauth_roundtrip_and_rbac_hierarchy() {
        let auth = AuthManager::new(AuthConfig::default()).unwrap();
        let tok = auth
            .issue_token(
                "client_credentials",
                "sqlhouse-reader",
                "local-reader-dev-secret",
                Some("all-apis".to_string()),
            )
            .unwrap();
        let principal = auth
            .authenticate_header(Some(&format!("Bearer {}", tok.access_token)))
            .unwrap();
        assert_eq!(principal.client_id, "sqlhouse-reader");
        assert!(AuthManager::has_privilege(
            &principal,
            Privilege::Select,
            "workspace.default.events"
        ));
        assert!(AuthManager::has_privilege(
            &principal,
            Privilege::ReadVolume,
            "workspace.default.raw"
        ));
        assert!(!AuthManager::has_privilege(
            &principal,
            Privilege::WriteVolume,
            "workspace.default.raw"
        ));
        assert!(!AuthManager::has_privilege(
            &principal,
            Privilege::Select,
            "other_catalog.default.secret"
        ));
    }

    #[test]
    fn rejects_bad_credentials_and_tokens() {
        let auth = AuthManager::new(AuthConfig::default()).unwrap();
        assert_eq!(
            auth.issue_token("client_credentials", "sqlhouse-admin", "wrong", None)
                .unwrap_err()
                .status_code(),
            401
        );
        assert_eq!(
            auth.authenticate_header(None).unwrap_err().status_code(),
            401
        );
        assert_eq!(
            auth.authenticate_header(Some("Bearer not-a-jwt"))
                .unwrap_err()
                .status_code(),
            401
        );
    }
}
