use std::collections::BTreeMap;

use http::HeaderMap;
use sha2::{Digest, Sha256};
use url::form_urlencoded;

#[derive(Debug, Clone)]
pub struct CacheKeyInput<'a> {
    pub method: &'a str,
    pub path: &'a str,
    pub query: Option<&'a str>,
    pub headers: &'a HeaderMap,
    pub vary_headers: &'a [String],
    pub tenant_id: Option<&'a str>,
    pub user_scope: Option<&'a str>,
}

/// Builds a normalized, collision-resistant SHA-256 cache key.
/// Query parameters are parsed and canonically sorted to avoid cache poisoning
/// or duplicate entries for equivalent parameter orderings.
pub fn build_cache_key(input: &CacheKeyInput<'_>) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.method.as_bytes());
    hasher.update(b"\x00");
    hasher.update(input.path.as_bytes());
    hasher.update(b"\x00");

    if let Some(raw_q) = input.query {
        let mut pairs: Vec<(String, String)> = form_urlencoded::parse(raw_q.as_bytes())
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        pairs.sort();
        for (k, v) in pairs {
            hasher.update(k.as_bytes());
            hasher.update(b"=");
            hasher.update(v.as_bytes());
            hasher.update(b"&");
        }
    }
    hasher.update(b"\x00");

    if let Some(tenant) = input.tenant_id {
        hasher.update(b"t:");
        hasher.update(tenant.as_bytes());
    }
    hasher.update(b"\x00");

    if let Some(user) = input.user_scope {
        hasher.update(b"u:");
        hasher.update(user.as_bytes());
    }
    hasher.update(b"\x00");

    // Canonicalize vary headers in lowercase alphabetical order
    let mut vary_map: BTreeMap<String, String> = BTreeMap::new();
    for h in input.vary_headers {
        let lower = h.to_ascii_lowercase();
        let val = input
            .headers
            .get(lower.as_str())
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        vary_map.insert(lower, val);
    }
    for (k, v) in vary_map {
        hasher.update(k.as_bytes());
        hasher.update(b":");
        hasher.update(v.as_bytes());
        hasher.update(b"\x00");
    }

    hex::encode(hasher.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonicalizes_query_order_and_isolates_tenants() {
        let headers = HeaderMap::new();
        let k1 = build_cache_key(&CacheKeyInput {
            method: "GET",
            path: "/api/orders",
            query: Some("page=2&status=paid"),
            headers: &headers,
            vary_headers: &[],
            tenant_id: Some("t1"),
            user_scope: None,
        });
        let k2 = build_cache_key(&CacheKeyInput {
            method: "GET",
            path: "/api/orders",
            query: Some("status=paid&page=2"),
            headers: &headers,
            vary_headers: &[],
            tenant_id: Some("t1"),
            user_scope: None,
        });
        let k_other_tenant = build_cache_key(&CacheKeyInput {
            method: "GET",
            path: "/api/orders",
            query: Some("page=2&status=paid"),
            headers: &headers,
            vary_headers: &[],
            tenant_id: Some("t2"),
            user_scope: None,
        });

        assert_eq!(k1, k2);
        assert_ne!(k1, k_other_tenant);
    }
}
