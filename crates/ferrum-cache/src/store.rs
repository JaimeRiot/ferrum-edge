use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::{DashMap, DashSet};
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use moka::future::Cache;
use sha2::{Digest, Sha256};

#[derive(Debug, Clone)]
pub struct CachedResponse {
    pub status: StatusCode,
    pub headers: Vec<(String, String)>,
    pub body: Bytes,
    pub etag: String,
    pub created_at: Instant,
    pub ttl: Duration,
    pub swr: Duration,
    pub tables: Vec<String>,
    pub tenant_id: Option<String>,
}

impl CachedResponse {
    pub fn byte_weight(&self) -> u32 {
        let hdr_size: usize = self.headers.iter().map(|(k, v)| k.len() + v.len()).sum();
        let total = self.body.len() + hdr_size + self.etag.len() + 128;
        u32::try_from(total).unwrap_or(u32::MAX)
    }

    pub fn freshness(&self) -> EntryFreshness {
        let elapsed = self.created_at.elapsed();
        if elapsed <= self.ttl {
            EntryFreshness::Fresh
        } else if elapsed <= self.ttl + self.swr {
            EntryFreshness::StaleRevalidate
        } else {
            EntryFreshness::Expired
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryFreshness {
    Fresh,
    StaleRevalidate,
    Expired,
}

#[derive(Debug, Clone)]
pub enum CacheLookup {
    Hit(Arc<CachedResponse>),
    Stale(Arc<CachedResponse>),
    Miss,
}

#[derive(Debug)]
pub struct CacheInsert<'a> {
    pub key: String,
    pub status: StatusCode,
    pub headers: &'a HeaderMap,
    pub body: Bytes,
    pub ttl: Duration,
    pub swr: Duration,
    pub tables: Vec<String>,
    pub tenant_id: Option<String>,
}

/// Lock-free memory-bounded response cache with multi-tenant table invalidation indexes.
pub struct ResponseCache {
    inner: Cache<String, Arc<CachedResponse>>,
    /// table -> all cache keys depending on that table
    table_all_index: DashMap<String, DashSet<String>>,
    /// (table, tenant_id) -> cache keys scoped to that tenant
    table_tenant_index: DashMap<(String, String), DashSet<String>>,
    /// table -> cache keys without tenant scope (invalidated on any tenant change)
    table_global_index: DashMap<String, DashSet<String>>,
    /// active background SWR revalidations to coalesce stampedes
    revalidating: DashSet<String>,
}

impl ResponseCache {
    pub fn new(max_bytes: u64) -> Self {
        let inner = Cache::builder()
            .max_capacity(max_bytes.max(1024 * 1024))
            .weigher(|_k: &String, v: &Arc<CachedResponse>| v.byte_weight())
            .build();
        Self {
            inner,
            table_all_index: DashMap::new(),
            table_tenant_index: DashMap::new(),
            table_global_index: DashMap::new(),
            revalidating: DashSet::new(),
        }
    }

    pub async fn get(&self, key: &str) -> CacheLookup {
        let Some(entry) = self.inner.get(key).await else {
            return CacheLookup::Miss;
        };
        match entry.freshness() {
            EntryFreshness::Fresh => CacheLookup::Hit(entry),
            EntryFreshness::StaleRevalidate => CacheLookup::Stale(entry),
            EntryFreshness::Expired => {
                self.inner.invalidate(key).await;
                CacheLookup::Miss
            }
        }
    }

    /// Marks a key as currently revalidating in background; returns false if already in flight.
    pub fn try_begin_revalidate(&self, key: &str) -> bool {
        self.revalidating.insert(key.to_string())
    }

    pub fn finish_revalidate(&self, key: &str) {
        self.revalidating.remove(key);
    }

    pub async fn insert(&self, params: CacheInsert<'_>) -> Arc<CachedResponse> {
        let CacheInsert {
            key,
            status,
            headers,
            body,
            ttl,
            swr,
            tables,
            tenant_id,
        } = params;
        let etag = compute_etag(&body);
        let filtered_headers = filter_cacheable_headers(headers);
        let entry = Arc::new(CachedResponse {
            status,
            headers: filtered_headers,
            body,
            etag,
            created_at: Instant::now(),
            ttl,
            swr,
            tables: tables.clone(),
            tenant_id: tenant_id.clone(),
        });

        for table in &tables {
            let norm = table.to_ascii_lowercase();
            self.table_all_index
                .entry(norm.clone())
                .or_default()
                .insert(key.clone());
            if let Some(tid) = &tenant_id {
                self.table_tenant_index
                    .entry((norm, tid.clone()))
                    .or_default()
                    .insert(key.clone());
            } else {
                self.table_global_index
                    .entry(norm)
                    .or_default()
                    .insert(key.clone());
            }
        }

        self.inner.insert(key, Arc::clone(&entry)).await;
        entry
    }

    /// Invalidates all entries linked to `table`, optionally scoped to `tenant_id`.
    /// When `tenant_id` is None, all entries for `table` across all tenants are invalidated.
    pub async fn invalidate_table(&self, table: &str, tenant_id: Option<&str>) -> usize {
        let norm = table.to_ascii_lowercase();
        let mut keys_to_evict = Vec::new();

        match tenant_id {
            Some(tid) => {
                if let Some((_, set)) = self
                    .table_tenant_index
                    .remove(&(norm.clone(), tid.to_string()))
                {
                    for k in set.iter() {
                        keys_to_evict.push(k.clone());
                    }
                }
                if let Some((_, set)) = self.table_global_index.remove(&norm) {
                    for k in set.iter() {
                        keys_to_evict.push(k.clone());
                    }
                }
            }
            None => {
                if let Some((_, set)) = self.table_all_index.remove(&norm) {
                    for k in set.iter() {
                        keys_to_evict.push(k.clone());
                    }
                }
                self.table_global_index.remove(&norm);
                self.table_tenant_index.retain(|(t, _), _| t != &norm);
            }
        }

        let count = keys_to_evict.len();
        for k in keys_to_evict {
            self.inner.invalidate(&k).await;
        }
        count
    }

    pub fn invalidate_all(&self) {
        self.inner.invalidate_all();
        self.table_all_index.clear();
        self.table_tenant_index.clear();
        self.table_global_index.clear();
    }

    pub fn entry_count(&self) -> u64 {
        self.inner.entry_count()
    }
}

/// Checks HTTP response headers and status for strict cache safety.
/// Never caches Set-Cookie, errors, or `Cache-Control: no-store` / `private` (unless `allow_private`).
pub fn is_response_cacheable(status: StatusCode, headers: &HeaderMap, allow_private: bool) -> bool {
    if !status.is_success() {
        return false;
    }
    if headers.contains_key(http::header::SET_COOKIE) {
        return false;
    }
    if let Some(cc) = headers
        .get(http::header::CACHE_CONTROL)
        .and_then(|v| v.to_str().ok())
    {
        let lower = cc.to_ascii_lowercase();
        if lower.contains("no-store") {
            return false;
        }
        if !allow_private && lower.contains("private") {
            return false;
        }
    }
    true
}

fn filter_cacheable_headers(headers: &HeaderMap) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for (name, value) in headers.iter() {
        let lower = name.as_str().to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "connection"
                | "keep-alive"
                | "proxy-authenticate"
                | "proxy-authorization"
                | "te"
                | "trailer"
                | "transfer-encoding"
                | "upgrade"
                | "content-length"
                | "set-cookie"
        ) {
            continue;
        }
        if let Ok(val_str) = value.to_str() {
            out.push((name.as_str().to_string(), val_str.to_string()));
        }
    }
    out
}

pub fn apply_cached_headers(target: &mut HeaderMap, cached: &CachedResponse) {
    for (k, v) in &cached.headers {
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            target.insert(name, val);
        }
    }
    if let Ok(etag_val) = HeaderValue::from_str(&cached.etag) {
        target.insert(http::header::ETAG, etag_val);
    }
}

pub fn compute_etag(body: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(body);
    let digest = hex::encode(hasher.finalize());
    format!("W/\"{}\"", &digest[..16])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn tenant_scoped_invalidation_preserves_other_tenants() {
        let cache = ResponseCache::new(16 * 1024 * 1024);
        let headers = HeaderMap::new();

        cache
            .insert(CacheInsert {
                key: "k-t1".into(),
                status: StatusCode::OK,
                headers: &headers,
                body: Bytes::from_static(b"{\"tenant\":1}"),
                ttl: Duration::from_secs(60),
                swr: Duration::from_secs(0),
                tables: vec!["orders".into()],
                tenant_id: Some("t1".into()),
            })
            .await;

        cache
            .insert(CacheInsert {
                key: "k-t2".into(),
                status: StatusCode::OK,
                headers: &headers,
                body: Bytes::from_static(b"{\"tenant\":2}"),
                ttl: Duration::from_secs(60),
                swr: Duration::from_secs(0),
                tables: vec!["orders".into()],
                tenant_id: Some("t2".into()),
            })
            .await;

        let evicted = cache.invalidate_table("orders", Some("t1")).await;
        assert_eq!(evicted, 1);

        assert!(matches!(cache.get("k-t1").await, CacheLookup::Miss));
        assert!(matches!(cache.get("k-t2").await, CacheLookup::Hit(_)));
    }

    #[test]
    fn refuses_set_cookie_and_no_store() {
        let mut hdrs = HeaderMap::new();
        assert!(is_response_cacheable(StatusCode::OK, &hdrs, false));

        hdrs.insert(http::header::SET_COOKIE, HeaderValue::from_static("a=b"));
        assert!(!is_response_cacheable(StatusCode::OK, &hdrs, false));

        let mut hdrs2 = HeaderMap::new();
        hdrs2.insert(
            http::header::CACHE_CONTROL,
            HeaderValue::from_static("no-store"),
        );
        assert!(!is_response_cacheable(StatusCode::OK, &hdrs2, true));
    }
}
