use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use ferrum_core::{FerrumError, RedisConfig};
use futures_util::StreamExt;
use http::StatusCode;
use metrics::counter;
use redis::aio::ConnectionManager;
use redis::{AsyncCommands, Script};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::store::{CachedResponse, ResponseCache};

const GCRA_LUA: &str = r#"
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local rps = math.max(1, tonumber(ARGV[1]))
local burst = math.max(1, tonumber(ARGV[2]))
local emission_ms = 1000.0 / rps
local delay_tol_ms = emission_ms * (burst - 1)
local tat = tonumber(redis.call('GET', KEYS[1]))
if not tat or tat < now_ms then
  tat = now_ms
end
local allow_at = tat - delay_tol_ms
if now_ms < allow_at then
  local retry_s = math.max(1, math.floor((allow_at - now_ms) / 1000.0))
  local reset_s = math.max(1, math.floor((tat - now_ms) / 1000.0))
  return {0, 0, reset_s, retry_s}
end
local new_tat = math.ceil(tat + emission_ms)
local ttl_ms = math.max(1000, math.ceil(new_tat - now_ms + delay_tol_ms))
redis.call('PSETEX', KEYS[1], ttl_ms, tostring(new_tat))
local used_tokens = math.floor(math.max(0, new_tat - now_ms) / emission_ms)
local remaining = math.max(0, burst - used_tokens)
local reset_s = math.max(1, math.ceil((new_tat - now_ms) / 1000.0))
return {1, remaining, reset_s, 0}
"#;

#[derive(Debug, Clone, Copy)]
pub struct DistributedRateDecision {
    pub allowed: bool,
    pub limit: u32,
    pub remaining: u32,
    pub reset_after_secs: u64,
    pub retry_after_secs: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct InvalidationMessage {
    origin: String,
    table: String,
    tenant: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct L2Metadata {
    status: u16,
    headers: Vec<(String, String)>,
    etag: String,
    created_at_unix_ms: u64,
    ttl_ms: u64,
    swr_ms: u64,
    tables: Vec<String>,
    tenant_id: Option<String>,
}

/// Optional Redis coordinator providing cross-replica L2 cache, instant Pub/Sub
/// invalidation, shared RYOW consistency, and distributed GCRA rate limiting.
pub struct ClusterCoordinator {
    instance_id: String,
    config: RedisConfig,
    conn: ConnectionManager,
    connected: Arc<AtomicBool>,
    rl_script: Script,
}

impl ClusterCoordinator {
    /// Connects to Redis and starts the background Pub/Sub invalidation listener.
    pub async fn connect(
        instance_id: String,
        config: RedisConfig,
        l1_cache: Arc<ResponseCache>,
        shutdown: CancellationToken,
    ) -> Result<Arc<Self>, FerrumError> {
        let client = redis::Client::open(config.url.as_str())
            .map_err(|e| FerrumError::Internal(format!("invalid redis URL: {e}")))?;
        let conn_mgr_cfg = redis::aio::ConnectionManagerConfig::new()
            .set_response_timeout(Duration::from_millis(config.op_timeout_ms.max(50)))
            .set_connection_timeout(Duration::from_secs(3));
        let conn = ConnectionManager::new_with_config(client.clone(), conn_mgr_cfg)
            .await
            .map_err(|e| FerrumError::Internal(format!("redis connect failed: {e}")))?;

        let connected = Arc::new(AtomicBool::new(true));
        let coord = Arc::new(Self {
            instance_id: instance_id.clone(),
            config: config.clone(),
            conn,
            connected: Arc::clone(&connected),
            rl_script: Script::new(GCRA_LUA),
        });

        spawn_pubsub_listener(client, instance_id, config, l1_cache, connected, shutdown);
        Ok(coord)
    }

    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Relaxed)
    }

    fn timeout(&self) -> Duration {
        Duration::from_millis(self.config.op_timeout_ms.max(50))
    }

    fn record_error(&self, op: &str, err: &str) {
        self.connected.store(false, Ordering::Relaxed);
        counter!("ferrum_redis_errors_total", "op" => op.to_string()).increment(1);
        warn!(op, error = %err, "Redis coordination error; degrading safely to local state");
    }

    fn inv_channel(&self) -> String {
        format!("{}:inv", self.config.key_prefix)
    }

    fn gen_key(&self, norm_table: &str, scope: &str) -> String {
        format!("{}:gen:{norm_table}:{scope}", self.config.key_prefix)
    }

    async fn resolve_epoch_signature(
        &self,
        tables: &[String],
        tenant_id: Option<&str>,
    ) -> Result<String, String> {
        if tables.is_empty() {
            return Ok("0".to_string());
        }
        let mut keys = Vec::with_capacity(tables.len() * 2);
        for t in tables {
            let norm = t.to_ascii_lowercase();
            keys.push(self.gen_key(&norm, "_all"));
            if let Some(tid) = tenant_id {
                keys.push(self.gen_key(&norm, tid));
            } else {
                keys.push(self.gen_key(&norm, "_global"));
            }
        }
        let mut conn = self.conn.clone();
        let fut = conn.get::<Vec<String>, Vec<Option<u64>>>(keys);
        let vals = match tokio::time::timeout(self.timeout(), fut).await {
            Ok(Ok(v)) => {
                self.connected.store(true, Ordering::Relaxed);
                v
            }
            Ok(Err(e)) => return Err(e.to_string()),
            Err(_) => return Err("redis MGET timeout".into()),
        };
        let mut hasher = Sha256::new();
        for v in vals {
            hasher.update(v.unwrap_or(0).to_le_bytes());
        }
        Ok(hex::encode(&hasher.finalize()[..8]))
    }

    /// Reads an entry from shared L2 Redis cache and returns a reconstructed `CachedResponse`.
    pub async fn get_l2(
        &self,
        cache_key: &str,
        tables: &[String],
        tenant_id: Option<&str>,
    ) -> Option<Arc<CachedResponse>> {
        if !self.config.l2_cache_enabled || !self.is_connected() {
            return None;
        }
        let epoch_sig = match self.resolve_epoch_signature(tables, tenant_id).await {
            Ok(s) => s,
            Err(e) => {
                self.record_error("l2_epoch", &e);
                return None;
            }
        };
        let l2_key = format!("{}:l2:{cache_key}:{epoch_sig}", self.config.key_prefix);
        let mut conn = self.conn.clone();
        let raw: Option<Vec<u8>> =
            match tokio::time::timeout(self.timeout(), conn.get::<_, Option<Vec<u8>>>(&l2_key))
                .await
            {
                Ok(Ok(v)) => {
                    self.connected.store(true, Ordering::Relaxed);
                    v
                }
                Ok(Err(e)) => {
                    self.record_error("l2_get", &e.to_string());
                    return None;
                }
                Err(_) => {
                    self.record_error("l2_get", "timeout");
                    return None;
                }
            };
        let payload = raw?;
        decode_l2_payload(&payload)
    }

    /// Writes a cached response into shared L2 Redis cache versioned by table/tenant epochs.
    pub async fn put_l2(&self, cache_key: &str, entry: &CachedResponse) {
        if !self.config.l2_cache_enabled || !self.is_connected() {
            return;
        }
        let total_ms = (entry.ttl + entry.swr).as_millis() as u64;
        if total_ms == 0 {
            return;
        }
        let Ok(epoch_sig) = self
            .resolve_epoch_signature(&entry.tables, entry.tenant_id.as_deref())
            .await
            .map_err(|e| self.record_error("l2_epoch_put", &e))
        else {
            return;
        };
        let Ok(encoded) = encode_l2_payload(entry) else {
            return;
        };
        let l2_key = format!("{}:l2:{cache_key}:{epoch_sig}", self.config.key_prefix);
        let mut conn = self.conn.clone();
        let fut = conn.pset_ex::<_, _, ()>(&l2_key, encoded, total_ms);
        match tokio::time::timeout(self.timeout(), fut).await {
            Ok(Ok(())) => {
                self.connected.store(true, Ordering::Relaxed);
            }
            Ok(Err(e)) => self.record_error("l2_put", &e.to_string()),
            Err(_) => self.record_error("l2_put", "timeout"),
        }
    }

    /// Atomically bumps table/tenant epochs in Redis and publishes L1 eviction to peer replicas.
    pub async fn broadcast_invalidation(&self, table: &str, tenant_id: Option<&str>) {
        if !self.is_connected() {
            return;
        }
        let norm = table.to_ascii_lowercase();
        let mut pipe = redis::pipe();
        if let Some(tid) = tenant_id {
            pipe.incr(self.gen_key(&norm, tid), 1u64).ignore();
            pipe.incr(self.gen_key(&norm, "_global"), 1u64).ignore();
        } else {
            pipe.incr(self.gen_key(&norm, "_all"), 1u64).ignore();
        }
        let msg = serde_json::to_string(&InvalidationMessage {
            origin: self.instance_id.clone(),
            table: norm,
            tenant: tenant_id.map(ToString::to_string),
        })
        .unwrap_or_default();
        pipe.publish(self.inv_channel(), msg).ignore();

        let mut conn = self.conn.clone();
        let fut = pipe.query_async::<()>(&mut conn);
        match tokio::time::timeout(self.timeout(), fut).await {
            Ok(Ok(())) => {
                self.connected.store(true, Ordering::Relaxed);
            }
            Ok(Err(e)) => self.record_error("invalidate_pub", &e.to_string()),
            Err(_) => self.record_error("invalidate_pub", "timeout"),
        }
    }

    pub async fn record_ryow(&self, subject: &str, window_ms: u64) {
        if !self.is_connected() || subject.is_empty() || window_ms == 0 {
            return;
        }
        let key = format!("{}:ryow:{subject}", self.config.key_prefix);
        let mut conn = self.conn.clone();
        let fut = conn.pset_ex::<_, _, ()>(&key, "1", window_ms);
        match tokio::time::timeout(self.timeout(), fut).await {
            Ok(Ok(())) => {
                self.connected.store(true, Ordering::Relaxed);
            }
            Ok(Err(e)) => self.record_error("ryow_set", &e.to_string()),
            Err(_) => self.record_error("ryow_set", "timeout"),
        }
    }

    pub async fn has_ryow(&self, subject: &str) -> bool {
        if !self.is_connected() || subject.is_empty() {
            return false;
        }
        let key = format!("{}:ryow:{subject}", self.config.key_prefix);
        let mut conn = self.conn.clone();
        let fut = conn.exists::<_, bool>(&key);
        match tokio::time::timeout(self.timeout(), fut).await {
            Ok(Ok(exists)) => {
                self.connected.store(true, Ordering::Relaxed);
                exists
            }
            Ok(Err(e)) => {
                self.record_error("ryow_get", &e.to_string());
                false
            }
            Err(_) => {
                self.record_error("ryow_get", "timeout");
                false
            }
        }
    }

    /// Executes atomic distributed GCRA rate limiting in Redis; returns `None` on failure so callers fall back locally.
    pub async fn check_rate_limit(
        &self,
        key: &str,
        rps: u32,
        burst: u32,
    ) -> Option<DistributedRateDecision> {
        if !self.config.distributed_rate_limit || !self.is_connected() {
            return None;
        }
        let redis_key = format!("{}:rl:{key}", self.config.key_prefix);
        let mut conn = self.conn.clone();
        let rps_arg = rps.max(1);
        let burst_arg = burst.max(1);
        let mut script_inv = self.rl_script.key(&redis_key);
        script_inv.arg(rps_arg).arg(burst_arg);
        let fut = script_inv.invoke_async::<Vec<i64>>(&mut conn);

        match tokio::time::timeout(self.timeout(), fut).await {
            Ok(Ok(res)) if res.len() >= 4 => {
                self.connected.store(true, Ordering::Relaxed);
                Some(DistributedRateDecision {
                    allowed: res[0] == 1,
                    limit: burst_arg,
                    remaining: u32::try_from(res[1].max(0)).unwrap_or(0),
                    reset_after_secs: u64::try_from(res[2].max(0)).unwrap_or(1),
                    retry_after_secs: u64::try_from(res[3].max(0)).unwrap_or(1),
                })
            }
            Ok(Ok(_)) => {
                self.record_error("rate_limit", "unexpected Lua return shape");
                None
            }
            Ok(Err(e)) => {
                self.record_error("rate_limit", &e.to_string());
                None
            }
            Err(_) => {
                self.record_error("rate_limit", "timeout");
                None
            }
        }
    }
}

fn spawn_pubsub_listener(
    client: redis::Client,
    instance_id: String,
    config: RedisConfig,
    l1_cache: Arc<ResponseCache>,
    connected: Arc<AtomicBool>,
    shutdown: CancellationToken,
) {
    tokio::spawn(async move {
        let mut backoff_ms = 150u64;
        let mut needs_purge = false;
        loop {
            if shutdown.is_cancelled() {
                break;
            }
            match run_pubsub_session(
                &client,
                &instance_id,
                &config,
                &l1_cache,
                &connected,
                &mut needs_purge,
                &mut backoff_ms,
                &shutdown,
            )
            .await
            {
                Ok(()) => break,
                Err(err) => {
                    connected.store(false, Ordering::Relaxed);
                    needs_purge = true;
                    warn!(error = %err, backoff_ms, "Redis Pub/Sub disconnected; reconnecting");
                }
            }
            tokio::select! {
                _ = shutdown.cancelled() => return,
                _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
            }
            backoff_ms = (backoff_ms * 2).min(2000);
        }
    });
}

#[allow(clippy::too_many_arguments)]
async fn run_pubsub_session(
    client: &redis::Client,
    instance_id: &str,
    config: &RedisConfig,
    l1_cache: &Arc<ResponseCache>,
    connected: &Arc<AtomicBool>,
    needs_purge: &mut bool,
    backoff_ms: &mut u64,
    shutdown: &CancellationToken,
) -> Result<(), String> {
    let mut pubsub = client
        .get_async_pubsub()
        .await
        .map_err(|e| format!("connect failed: {e}"))?;
    let channel = format!("{}:inv", config.key_prefix);
    pubsub
        .subscribe(&channel)
        .await
        .map_err(|e| format!("subscribe failed: {e}"))?;

    connected.store(true, Ordering::Relaxed);
    *backoff_ms = 150;
    if *needs_purge {
        // Safety: purge L1 after reconnect in case peer invalidations were missed.
        l1_cache.invalidate_all();
        *needs_purge = false;
        info!(%channel, "Redis Pub/Sub reconnected; local L1 purged");
    } else {
        info!(%channel, "Redis Pub/Sub cluster invalidation listener active");
    }

    let mut stream = pubsub.on_message();
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            msg_opt = stream.next() => {
                let Some(msg) = msg_opt else {
                    return Err("Pub/Sub stream closed".into());
                };
                if let Ok(text) = msg.get_payload::<String>() {
                    if let Ok(parsed) = serde_json::from_str::<InvalidationMessage>(&text) {
                        if parsed.origin != instance_id {
                            let evicted = l1_cache
                                .invalidate_table(&parsed.table, parsed.tenant.as_deref())
                                .await;
                            debug!(table = %parsed.table, evicted, "Peer cluster invalidation applied");
                        }
                    }
                }
            }
        }
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn encode_l2_payload(entry: &CachedResponse) -> Result<Vec<u8>, ()> {
    let elapsed_ms = entry.created_at.elapsed().as_millis() as u64;
    let remaining_ttl_ms = (entry.ttl.as_millis() as u64).saturating_sub(elapsed_ms);
    let meta = L2Metadata {
        status: entry.status.as_u16(),
        headers: entry.headers.clone(),
        etag: entry.etag.clone(),
        created_at_unix_ms: now_unix_ms(),
        ttl_ms: remaining_ttl_ms,
        swr_ms: entry.swr.as_millis() as u64,
        tables: entry.tables.clone(),
        tenant_id: entry.tenant_id.clone(),
    };
    let meta_bytes = serde_json::to_vec(&meta).map_err(|_| ())?;
    let meta_len = u32::try_from(meta_bytes.len()).map_err(|_| ())?;
    let mut out = Vec::with_capacity(4 + meta_bytes.len() + entry.body.len());
    out.extend_from_slice(&meta_len.to_be_bytes());
    out.extend_from_slice(&meta_bytes);
    out.extend_from_slice(&entry.body);
    Ok(out)
}

fn decode_l2_payload(payload: &[u8]) -> Option<Arc<CachedResponse>> {
    if payload.len() < 4 {
        return None;
    }
    let meta_len = u32::from_be_bytes(payload[..4].try_into().ok()?) as usize;
    if payload.len() < 4 + meta_len {
        return None;
    }
    let meta: L2Metadata = serde_json::from_slice(&payload[4..4 + meta_len]).ok()?;
    let status = StatusCode::from_u16(meta.status).ok()?;
    let age_ms = now_unix_ms().saturating_sub(meta.created_at_unix_ms);
    if age_ms >= meta.ttl_ms.saturating_add(meta.swr_ms) {
        return None;
    }
    let remaining_ttl_ms = meta.ttl_ms.saturating_sub(age_ms);
    let swr_elapsed = age_ms.saturating_sub(meta.ttl_ms);
    let remaining_swr_ms = meta.swr_ms.saturating_sub(swr_elapsed);
    let body = Bytes::copy_from_slice(&payload[4 + meta_len..]);
    Some(Arc::new(CachedResponse {
        status,
        headers: meta.headers,
        body,
        etag: meta.etag,
        created_at: Instant::now(),
        ttl: Duration::from_millis(remaining_ttl_ms),
        swr: Duration::from_millis(remaining_swr_ms),
        tables: meta.tables,
        tenant_id: meta.tenant_id,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn l2_payload_roundtrips_binary_body_and_metadata() {
        let entry = CachedResponse {
            status: StatusCode::OK,
            headers: vec![("content-type".into(), "application/json".into())],
            body: Bytes::from_static(b"{\"hello\":\"world\"}"),
            etag: "\"abc\"".into(),
            created_at: Instant::now(),
            ttl: Duration::from_secs(30),
            swr: Duration::from_secs(5),
            tables: vec!["orders".into()],
            tenant_id: Some("t1".into()),
        };
        let encoded = encode_l2_payload(&entry).unwrap();
        let decoded = decode_l2_payload(&encoded).unwrap();
        assert_eq!(decoded.status, StatusCode::OK);
        assert_eq!(decoded.body.as_ref(), b"{\"hello\":\"world\"}");
        assert_eq!(decoded.tenant_id.as_deref(), Some("t1"));
        assert!(decoded.ttl.as_secs() >= 29);
    }
}
