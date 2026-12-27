use serde::{Deserialize, Serialize};

/// Top-level runtime configuration for the FerrumEdge Rust daemon.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct EdgeConfig {
    /// Address to bind the public HTTP edge listener (e.g. "0.0.0.0:3000").
    pub listen_addr: String,
    /// Upstream NestJS HTTP address (e.g. "http://127.0.0.1:3001").
    pub upstream_url: String,
    /// Path to compiled manifest JSON (optional in Phase 1 proxy/cache mode).
    pub manifest_path: Option<String>,
    /// Maximum memory budget for the lock-free response cache in bytes.
    pub cache_max_bytes: u64,
    /// Read-your-own-writes bypass window in milliseconds after mutations.
    pub ryow_window_ms: u64,
    /// Secret used to sign RYOW bypass tokens (HMAC-SHA256). Auto-generated if empty.
    pub ryow_secret: String,
    /// Graceful shutdown drain timeout in seconds.
    pub shutdown_drain_secs: u64,
    /// Request timeout to upstream NestJS in milliseconds.
    pub upstream_timeout_ms: u64,
    /// Optional PostgreSQL pool configuration.
    pub postgres: Option<PoolConfig>,
    /// Optional PostgreSQL CDC logical replication configuration.
    pub cdc: Option<CdcConfig>,
    /// Edge JWT authentication configuration.
    pub auth: AuthConfig,
    /// Edge rate limiting defaults.
    pub rate_limit: RateLimitConfig,
}

impl Default for EdgeConfig {
    fn default() -> Self {
        Self {
            listen_addr: "0.0.0.0:3000".to_string(),
            upstream_url: "http://127.0.0.1:3001".to_string(),
            manifest_path: None,
            cache_max_bytes: 256 * 1024 * 1024, // 256 MiB
            ryow_window_ms: 1500,
            ryow_secret: String::new(),
            shutdown_drain_secs: 10,
            upstream_timeout_ms: 30_000,
            postgres: None,
            cdc: None,
            auth: AuthConfig::default(),
            rate_limit: RateLimitConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "kebab-case")]
pub enum PgSslMode {
    #[default]
    Disable,
    Require,
    VerifyCa,
    VerifyFull,
}

impl PgSslMode {
    /// Parses `sslmode` from explicit override or `?sslmode=...` query parameter in a PostgreSQL DSN.
    pub fn resolve(explicit: Option<Self>, dsn: &str) -> Self {
        if let Some(mode) = explicit {
            return mode;
        }
        if let Some((_, query)) = dsn.split_once('?') {
            for pair in query.split('&') {
                if let Some((k, v)) = pair.split_once('=') {
                    if k.eq_ignore_ascii_case("sslmode") {
                        return match v.to_ascii_lowercase().as_str() {
                            "require" => Self::Require,
                            "verify-ca" => Self::VerifyCa,
                            "verify-full" => Self::VerifyFull,
                            _ => Self::Disable,
                        };
                    }
                }
            }
        }
        Self::Disable
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct PoolConfig {
    pub dsn: String,
    pub max_connections: usize,
    pub min_idle: usize,
    pub acquire_timeout_ms: u64,
    pub ssl_mode: Option<PgSslMode>,
    pub ca_pem_path: Option<String>,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            dsn: String::new(),
            max_connections: 32,
            min_idle: 4,
            acquire_timeout_ms: 3_000,
            ssl_mode: None,
            ca_pem_path: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CdcConfig {
    pub enabled: bool,
    pub dsn: String,
    pub publication_name: String,
    pub slot_name: String,
    pub reconnect_base_ms: u64,
    pub reconnect_max_ms: u64,
    pub ssl_mode: Option<PgSslMode>,
    pub ca_pem_path: Option<String>,
}

impl Default for CdcConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            dsn: String::new(),
            publication_name: "ferrum_pub".to_string(),
            slot_name: "ferrum_slot".to_string(),
            reconnect_base_ms: 250,
            reconnect_max_ms: 15_000,
            ssl_mode: None,
            ca_pem_path: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthConfig {
    pub jwks_url: Option<String>,
    pub hs256_secret: Option<String>,
    pub pem_public_key: Option<String>,
    pub issuer: Option<String>,
    pub audience: Option<String>,
    pub jwks_refresh_secs: u64,
    pub tenant_claim: String,
    pub subject_claim: String,
    pub roles_claim: String,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            jwks_url: None,
            hs256_secret: None,
            pem_public_key: None,
            issuer: None,
            audience: None,
            jwks_refresh_secs: 300,
            tenant_claim: "tenantId".to_string(),
            subject_claim: "sub".to_string(),
            roles_claim: "roles".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RateLimitConfig {
    pub enabled: bool,
    /// Sustained requests per second per key.
    pub requests_per_second: u32,
    /// Maximum burst size allowed.
    pub burst_size: u32,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            requests_per_second: 100,
            burst_size: 200,
        }
    }
}
