use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Top-level runtime configuration for the FerrumEdge Rust daemon.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct EdgeConfig {
    /// Stable replica/pod identifier (auto-resolved from env or UUID if unset).
    pub instance_id: Option<String>,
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
    /// Optional Redis configuration for multi-replica L2 cache, RYOW, Pub/Sub invalidation, and rate limiting.
    pub redis: Option<RedisConfig>,
    /// Edge JWT authentication configuration.
    pub auth: AuthConfig,
    /// Edge rate limiting defaults.
    pub rate_limit: RateLimitConfig,
}

impl Default for EdgeConfig {
    fn default() -> Self {
        Self {
            instance_id: None,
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
            redis: None,
            auth: AuthConfig::default(),
            rate_limit: RateLimitConfig::default(),
        }
    }
}

impl EdgeConfig {
    /// Resolves a stable `instance_id` once for this daemon (explicit -> env -> random short UUID).
    pub fn ensure_instance_id(&mut self) -> String {
        if let Some(id) = &self.instance_id {
            if !id.trim().is_empty() {
                return id.trim().to_string();
            }
        }
        let resolved = std::env::var("FERRUM_INSTANCE_ID")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                std::env::var("POD_NAME")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
            })
            .or_else(|| {
                std::env::var("HOSTNAME")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
            })
            .unwrap_or_else(|| format!("inst_{}", &Uuid::new_v4().simple().to_string()[..8]));
        self.instance_id = Some(resolved.clone());
        resolved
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
    /// When true (or when `slot_name` contains `{instance}`), creates an isolated slot per replica.
    pub per_replica_slot: bool,
    /// Drop the replication slot cleanly on SIGTERM/SIGINT shutdown (defaults to `per_replica_slot`).
    pub drop_slot_on_shutdown: Option<bool>,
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
            per_replica_slot: false,
            drop_slot_on_shutdown: None,
            reconnect_base_ms: 250,
            reconnect_max_ms: 15_000,
            ssl_mode: None,
            ca_pem_path: None,
        }
    }
}

impl CdcConfig {
    /// Resolves a PostgreSQL-safe logical replication slot identifier (`[a-z0-9_]`, max 63 chars).
    pub fn resolved_slot_name(&self, instance_id: &str) -> String {
        let sanitized_inst: String = instance_id
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() {
                    c.to_ascii_lowercase()
                } else {
                    '_'
                }
            })
            .collect();
        let inst_part = if sanitized_inst.is_empty() {
            "replica".to_string()
        } else {
            sanitized_inst
        };

        let raw = if self.slot_name.contains("{instance}") {
            self.slot_name.replace("{instance}", &inst_part)
        } else if self.per_replica_slot {
            format!("{}_{}", self.slot_name, inst_part)
        } else {
            self.slot_name.clone()
        };

        let mut pg_safe: String = raw
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '_' {
                    c.to_ascii_lowercase()
                } else {
                    '_'
                }
            })
            .collect();
        if pg_safe.is_empty() {
            pg_safe = "ferrum_slot".to_string();
        }
        if pg_safe.len() > 63 {
            pg_safe.truncate(63);
        }
        pg_safe
    }

    pub fn should_drop_slot_on_shutdown(&self) -> bool {
        self.drop_slot_on_shutdown.unwrap_or(self.per_replica_slot)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RedisConfig {
    /// Redis / Valkey URL (e.g. "redis://127.0.0.1:6379" or "rediss://...").
    pub url: String,
    /// Namespace prefix for all FerrumEdge keys and Pub/Sub channels.
    pub key_prefix: String,
    /// Share L2 response cache entries across replicas via Redis.
    pub l2_cache_enabled: bool,
    /// Enforce shared rate-limit quotas across replicas via Redis (falls back locally on error).
    pub distributed_rate_limit: bool,
    /// Per-operation timeout in milliseconds before falling back locally.
    pub op_timeout_ms: u64,
}

impl Default for RedisConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            key_prefix: "ferrum".to_string(),
            l2_cache_enabled: true,
            distributed_rate_limit: true,
            op_timeout_ms: 150,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_pg_safe_per_replica_slot_names() {
        let cfg = CdcConfig {
            slot_name: "ferrum_slot".into(),
            per_replica_slot: true,
            ..Default::default()
        };
        assert_eq!(
            cfg.resolved_slot_name("Pod-East-01"),
            "ferrum_slot_pod_east_01"
        );

        let long_id = "k8s-deployment-abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let resolved = cfg.resolved_slot_name(long_id);
        assert!(resolved.len() <= 63);
        assert!(resolved
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'));
    }
}
