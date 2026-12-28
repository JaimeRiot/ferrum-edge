use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use ferrum_core::{AuthConfig, FerrumError};
use jsonwebtoken::{decode, decode_header, jwk::JwkSet, Algorithm, DecodingKey, Validation};
use serde_json::Value;
use tokio::sync::Mutex;
use tracing::{debug, warn};

#[derive(Debug, Clone)]
pub struct AuthIdentity {
    pub subject: Option<String>,
    pub tenant_id: Option<String>,
    pub roles: Vec<String>,
    pub claims: serde_json::Map<String, Value>,
}

impl AuthIdentity {
    pub fn get_claim_str(&self, key: &str) -> Option<String> {
        self.claims.get(key).and_then(|v| match v {
            Value::String(s) => Some(s.clone()),
            Value::Number(n) => Some(n.to_string()),
            _ => None,
        })
    }
}

#[derive(Clone)]
struct KeyMaterial {
    decoding_key: DecodingKey,
    algorithm: Algorithm,
}

pub struct JwtVerifier {
    config: AuthConfig,
    http: reqwest::Client,
    jwks_keys: Arc<ArcSwap<HashMap<String, KeyMaterial>>>,
    static_key: Option<KeyMaterial>,
    last_jwks_refresh: Arc<Mutex<Instant>>,
    last_kid_miss_refresh: Arc<Mutex<Instant>>,
}

impl JwtVerifier {
    pub fn new(config: AuthConfig) -> Result<Self, FerrumError> {
        let static_key = if let Some(secret) = &config.hs256_secret {
            Some(KeyMaterial {
                decoding_key: DecodingKey::from_secret(secret.as_bytes()),
                algorithm: Algorithm::HS256,
            })
        } else if let Some(pem) = &config.pem_public_key {
            let key = DecodingKey::from_rsa_pem(pem.as_bytes())
                .or_else(|_| DecodingKey::from_ec_pem(pem.as_bytes()))
                .or_else(|_| DecodingKey::from_ed_pem(pem.as_bytes()))
                .map_err(|e| FerrumError::Internal(format!("invalid PEM public key: {e}")))?;
            let algo = if pem.contains("EC ") {
                Algorithm::ES256
            } else {
                Algorithm::RS256
            };
            Some(KeyMaterial {
                decoding_key: key,
                algorithm: algo,
            })
        } else {
            None
        };

        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .map_err(|e| FerrumError::Internal(format!("failed to build JWKS http client: {e}")))?;

        Ok(Self {
            config,
            http,
            jwks_keys: Arc::new(ArcSwap::from_pointee(HashMap::new())),
            static_key,
            last_jwks_refresh: Arc::new(Mutex::new(Instant::now() - Duration::from_secs(3600))),
            last_kid_miss_refresh: Arc::new(Mutex::new(Instant::now() - Duration::from_secs(3600))),
        })
    }

    pub fn is_configured(&self) -> bool {
        self.static_key.is_some() || self.config.jwks_url.is_some()
    }

    pub async fn refresh_jwks(&self) -> Result<(), FerrumError> {
        self.refresh_jwks_inner(false).await
    }

    async fn refresh_jwks_on_unknown_kid(&self) -> Result<(), FerrumError> {
        let mut kid_guard = self.last_kid_miss_refresh.lock().await;
        if kid_guard.elapsed() < Duration::from_secs(1) && !self.jwks_keys.load().is_empty() {
            return Ok(());
        }
        let res = self.refresh_jwks_inner(true).await;
        if res.is_ok() {
            *kid_guard = Instant::now();
        }
        res
    }

    async fn refresh_jwks_inner(&self, force: bool) -> Result<(), FerrumError> {
        let Some(url) = &self.config.jwks_url else {
            return Ok(());
        };
        let mut guard = self.last_jwks_refresh.lock().await;
        // Rate-limit routine refreshes to at most once every 10 seconds unless rotating kid
        if !force && guard.elapsed() < Duration::from_secs(10) && !self.jwks_keys.load().is_empty()
        {
            return Ok(());
        }

        let jwks: JwkSet = self
            .http
            .get(url)
            .send()
            .await
            .map_err(|e| FerrumError::Unauthorized(format!("JWKS fetch failed: {e}")))?
            .error_for_status()
            .map_err(|e| FerrumError::Unauthorized(format!("JWKS status error: {e}")))?
            .json()
            .await
            .map_err(|e| FerrumError::Unauthorized(format!("JWKS parse failed: {e}")))?;

        let mut map = HashMap::new();
        for jwk in jwks.keys {
            if let Some(kid) = jwk.common.key_id.clone() {
                if let Ok(key) = DecodingKey::from_jwk(&jwk) {
                    let algo = jwk
                        .common
                        .key_algorithm
                        .and_then(|a| match a {
                            jsonwebtoken::jwk::KeyAlgorithm::RS256 => Some(Algorithm::RS256),
                            jsonwebtoken::jwk::KeyAlgorithm::RS384 => Some(Algorithm::RS384),
                            jsonwebtoken::jwk::KeyAlgorithm::RS512 => Some(Algorithm::RS512),
                            jsonwebtoken::jwk::KeyAlgorithm::ES256 => Some(Algorithm::ES256),
                            jsonwebtoken::jwk::KeyAlgorithm::ES384 => Some(Algorithm::ES384),
                            jsonwebtoken::jwk::KeyAlgorithm::EdDSA => Some(Algorithm::EdDSA),
                            _ => None,
                        })
                        .unwrap_or(Algorithm::RS256);
                    map.insert(
                        kid,
                        KeyMaterial {
                            decoding_key: key,
                            algorithm: algo,
                        },
                    );
                }
            }
        }
        debug!(count = map.len(), "Refreshed JWKS key cache");
        self.jwks_keys.store(Arc::new(map));
        *guard = Instant::now();
        Ok(())
    }

    pub fn spawn_background_refresh(self: &Arc<Self>) {
        if self.config.jwks_url.is_none() {
            return;
        }
        let verifier = Arc::clone(self);
        let interval = Duration::from_secs(self.config.jwks_refresh_secs.max(30));
        tokio::spawn(async move {
            loop {
                if let Err(err) = verifier.refresh_jwks().await {
                    warn!(error = %err, "Background JWKS refresh failed");
                }
                tokio::time::sleep(interval).await;
            }
        });
    }

    pub async fn verify_bearer(
        &self,
        auth_header: Option<&str>,
    ) -> Result<AuthIdentity, FerrumError> {
        let raw = auth_header
            .ok_or_else(|| FerrumError::Unauthorized("Missing Authorization header".into()))?;
        let token = raw
            .strip_prefix("Bearer ")
            .or_else(|| raw.strip_prefix("bearer "))
            .ok_or_else(|| FerrumError::Unauthorized("Invalid Bearer scheme".into()))?
            .trim();

        let header = decode_header(token)
            .map_err(|e| FerrumError::Unauthorized(format!("Invalid JWT header: {e}")))?;

        let key_mat = if let Some(static_key) = &self.static_key {
            static_key.clone()
        } else if self.config.jwks_url.is_some() {
            let kid = header
                .kid
                .as_deref()
                .ok_or_else(|| FerrumError::Unauthorized("JWT missing kid".into()))?;
            let cached = self.jwks_keys.load();
            if let Some(found) = cached.get(kid) {
                found.clone()
            } else {
                drop(cached);
                self.refresh_jwks_on_unknown_kid().await?;
                self.jwks_keys
                    .load()
                    .get(kid)
                    .cloned()
                    .ok_or_else(|| FerrumError::Unauthorized("Unknown JWT kid".into()))?
            }
        } else {
            return Err(FerrumError::Unauthorized(
                "No JWT verification key configured".into(),
            ));
        };

        let mut validation = Validation::new(key_mat.algorithm);
        if let Some(iss) = &self.config.issuer {
            validation.set_issuer(&[iss]);
        }
        if let Some(aud) = &self.config.audience {
            validation.set_audience(&[aud]);
        }

        let token_data =
            decode::<serde_json::Map<String, Value>>(token, &key_mat.decoding_key, &validation)
                .map_err(|e| FerrumError::Unauthorized(format!("JWT verification failed: {e}")))?;

        let claims = token_data.claims;
        let subject = claims
            .get(&self.config.subject_claim)
            .and_then(|v| v.as_str().map(ToString::to_string));
        let tenant_id = claims.get(&self.config.tenant_claim).and_then(|v| match v {
            Value::String(s) => Some(s.clone()),
            Value::Number(n) => Some(n.to_string()),
            _ => None,
        });
        let roles = claims
            .get(&self.config.roles_claim)
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|item| item.as_str().map(ToString::to_string))
                    .collect()
            })
            .unwrap_or_default();

        Ok(AuthIdentity {
            subject,
            tenant_id,
            roles,
            claims,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{encode, EncodingKey, Header};
    use serde_json::json;

    #[tokio::test]
    async fn verifies_hs256_token_and_extracts_tenant_and_roles() {
        let secret = "super-secret-test-key";
        let cfg = AuthConfig {
            hs256_secret: Some(secret.into()),
            ..AuthConfig::default()
        };
        let verifier = JwtVerifier::new(cfg).unwrap();

        let exp = chrono::Utc::now().timestamp() + 300;
        let claims = json!({
            "sub": "user-42",
            "tenantId": "tenant-acme",
            "roles": ["admin", "reader"],
            "exp": exp
        });
        let token = encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(secret.as_bytes()),
        )
        .unwrap();

        let id = verifier
            .verify_bearer(Some(&format!("Bearer {token}")))
            .await
            .unwrap();
        assert_eq!(id.subject.as_deref(), Some("user-42"));
        assert_eq!(id.tenant_id.as_deref(), Some("tenant-acme"));
        assert_eq!(id.roles, vec!["admin", "reader"]);
    }

    #[tokio::test]
    async fn rejects_invalid_signature() {
        let cfg = AuthConfig {
            hs256_secret: Some("right-secret".into()),
            ..AuthConfig::default()
        };
        let verifier = JwtVerifier::new(cfg).unwrap();
        let exp = chrono::Utc::now().timestamp() + 300;
        let token = encode(
            &Header::default(),
            &json!({ "sub": "u1", "exp": exp }),
            &EncodingKey::from_secret(b"wrong-secret"),
        )
        .unwrap();

        assert!(verifier
            .verify_bearer(Some(&format!("Bearer {token}")))
            .await
            .is_err());
    }
}
