use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use axum::body::Body;
use axum::extract::ws::{Message as AxumWsMsg, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, FromRequestParts, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use bytes::Bytes;
use ferrum_auth::{AuthIdentity, GcraRateLimiter, JwtVerifier};
use ferrum_cache::{
    build_cache_key, store::apply_cached_headers, store::is_response_cacheable, CacheInsert,
    CacheKeyInput, CacheLookup, ClusterCoordinator, ResponseCache, RyowTracker,
};
use ferrum_cdc::CdcStatus;
use ferrum_core::{EdgeConfig, FerrumError, FerrumManifest, RouteMode, RouteSpec};
use ferrum_pool::PgPool;
use ferrum_query::{execute_query_ir, validate_request_inputs_compiled, CompiledValidation};
use futures_util::{SinkExt, StreamExt};
use metrics::{counter, histogram};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio_tungstenite::tungstenite::Message as TungWsMsg;
use tokio_util::sync::CancellationToken;
use tower_http::compression::CompressionLayer;
use tracing::{debug, error, info, warn};
use url::form_urlencoded;
use uuid::Uuid;

use crate::router::CompiledRouter;
use crate::shadow::diff_json;

const MAX_BUFFERABLE_BODY_BYTES: u64 = 4 * 1024 * 1024;

pub struct AppState {
    pub config: EdgeConfig,
    pub manifest: ArcSwap<FerrumManifest>,
    pub router: ArcSwap<CompiledRouter>,
    pub http_client: reqwest::Client,
    pub jwt: Arc<JwtVerifier>,
    pub rate_limiter: Arc<GcraRateLimiter>,
    pub cache: Arc<ResponseCache>,
    pub cluster: Option<Arc<ClusterCoordinator>>,
    pub ryow: Arc<RyowTracker>,
    pub pool: Option<PgPool>,
    pub cdc_status: CdcStatus,
    pub prometheus: PrometheusHandle,
    pub shadow_semaphore: Arc<Semaphore>,
    pub swr_semaphore: Arc<Semaphore>,
    pub canary_counter: AtomicU64,
}

impl AppState {
    pub fn build(
        config: EdgeConfig,
        manifest: FerrumManifest,
        pool: Option<PgPool>,
        cache: Arc<ResponseCache>,
        cluster: Option<Arc<ClusterCoordinator>>,
        cdc_status: CdcStatus,
    ) -> Result<Arc<Self>, FerrumError> {
        let prometheus = PrometheusBuilder::new()
            .install_recorder()
            .map_err(|e| FerrumError::Internal(format!("prometheus init failed: {e}")))?;

        let http_client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .pool_max_idle_per_host(128)
            .timeout(Duration::from_millis(config.upstream_timeout_ms.max(1000)))
            .build()
            .map_err(|e| FerrumError::Internal(format!("http client build failed: {e}")))?;

        let jwt = Arc::new(JwtVerifier::new(config.auth.clone())?);
        jwt.spawn_background_refresh();

        let compiled_router = CompiledRouter::from_manifest(&manifest);
        let ryow = Arc::new(RyowTracker::new(config.ryow_window_ms, &config.ryow_secret));

        Ok(Arc::new(Self {
            config,
            manifest: ArcSwap::from_pointee(manifest),
            router: ArcSwap::from_pointee(compiled_router),
            http_client,
            jwt,
            rate_limiter: Arc::new(GcraRateLimiter::new(100_000)),
            cache,
            cluster,
            ryow,
            pool,
            cdc_status,
            prometheus,
            shadow_semaphore: Arc::new(Semaphore::new(64)),
            swr_semaphore: Arc::new(Semaphore::new(64)),
            canary_counter: AtomicU64::new(0),
        }))
    }

    pub fn reload_manifest(&self, new_manifest: FerrumManifest) -> Result<(), FerrumError> {
        new_manifest.verify_integrity()?;
        let new_router = CompiledRouter::from_manifest(&new_manifest);
        self.manifest.store(Arc::new(new_manifest));
        self.router.store(Arc::new(new_router));
        info!("Reloaded manifest and compiled route table atomically");
        Ok(())
    }
}

pub fn build_app(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/_ferrum/health", get(health_handler))
        .route("/_ferrum/metrics", get(metrics_handler))
        .fallback(handle_edge_request)
        .layer(CompressionLayer::new())
        .with_state(state)
}

pub async fn serve(state: Arc<AppState>, shutdown: CancellationToken) -> Result<(), FerrumError> {
    let app = build_app(Arc::clone(&state));
    let listener = TcpListener::bind(&state.config.listen_addr)
        .await
        .map_err(|e| {
            FerrumError::Internal(format!("failed to bind {}: {e}", state.config.listen_addr))
        })?;
    info!(addr = %state.config.listen_addr, upstream = %state.config.upstream_url, "FerrumEdge listening");

    let drain_secs = state.config.shutdown_drain_secs.max(1);
    let server_shutdown = shutdown.clone();
    let server = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        server_shutdown.cancelled().await;
        info!(
            drain_secs,
            "Shutdown signal received; draining active connections"
        );
    });

    tokio::select! {
        res = server => {
            res.map_err(|e| FerrumError::Internal(format!("server error: {e}")))?;
        }
        _ = async move {
            shutdown.cancelled().await;
            tokio::time::sleep(Duration::from_secs(drain_secs)).await;
        } => {
            warn!(drain_secs, "Graceful drain timeout reached; forcing listener close");
        }
    }

    Ok(())
}

async fn health_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let db_ok = match &state.pool {
        Some(p) => p.health_check().await.is_ok(),
        None => true,
    };
    let manifest = state.manifest.load();
    let payload = json!({
        "status": if db_ok { "ok" } else { "degraded" },
        "instanceId": state.config.instance_id,
        "manifestVersion": manifest.version,
        "routesCount": manifest.routes.len(),
        "cacheEntries": state.cache.entry_count(),
        "cdcConnected": state.cdc_status.is_connected(),
        "redisConnected": state.cluster.as_ref().map(|c| c.is_connected()),
        "dbConnected": db_ok,
    });
    let code = if db_ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (code, Json(payload))
}

async fn metrics_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    state.prometheus.render()
}

async fn handle_edge_request(
    State(state): State<Arc<AppState>>,
    ConnectInfo(peer_addr): ConnectInfo<SocketAddr>,
    req: Request,
) -> Response {
    let start = Instant::now();
    let method = req.method().clone();
    let uri = req.uri().clone();
    let path = uri.path().to_string();
    let query_str = uri.query().map(ToString::to_string);
    let headers = req.headers().clone();

    let traceparent = headers
        .get("traceparent")
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string)
        .unwrap_or_else(generate_traceparent);

    let router_guard = state.router.load();
    let matched = router_guard.match_route(&method, &path);

    let mut identity: Option<AuthIdentity> = None;
    let mut force_pass_through = false;
    if let Some(m) = &matched {
        if m.route.auth.required {
            // Only enforce edge JWT when this route is edge-accelerated AND JWT verifier is configured.
            // PASS_THROUGH routes (or custom NestJS cookie/API-key guards) fall back cleanly to NestJS.
            if m.route.mode == RouteMode::PassThrough || !state.jwt.is_configured() {
                force_pass_through = true;
            } else {
                match state
                    .jwt
                    .verify_bearer(
                        headers
                            .get(http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok()),
                    )
                    .await
                {
                    Ok(id) => {
                        if !m.route.auth.required_roles.is_empty()
                            && !m
                                .route
                                .auth
                                .required_roles
                                .iter()
                                .any(|req_role| id.roles.iter().any(|r| r == req_role))
                        {
                            return error_response(&FerrumError::Forbidden(
                                "Insufficient role".into(),
                            ));
                        }
                        identity = Some(id);
                    }
                    Err(err) => return error_response(&err),
                }
            }
        }
    }

    // Best-effort identity extraction when auth isn't strictly required at edge
    if identity.is_none() && state.jwt.is_configured() {
        if let Some(auth_hdr) = headers
            .get(http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
        {
            if let Ok(id) = state.jwt.verify_bearer(Some(auth_hdr)).await {
                identity = Some(id);
            }
        }
    }

    // Rate limiting (route override or global default)
    let (rl_enabled, rl_rps, rl_burst) = match &matched {
        Some(m) if m.route.auth.rate_limit_rps.is_some() => (
            true,
            m.route.auth.rate_limit_rps.unwrap_or(100),
            m.route.auth.rate_limit_burst.unwrap_or(200),
        ),
        _ => (
            state.config.rate_limit.enabled,
            state.config.rate_limit.requests_per_second,
            state.config.rate_limit.burst_size,
        ),
    };
    if rl_enabled {
        let rl_key = identity
            .as_ref()
            .and_then(|i| i.subject.clone())
            .unwrap_or_else(|| peer_addr.ip().to_string());
        let scoped_rl_key = format!("{path}:{rl_key}");
        let (allowed, retry_after_secs) = match &state.cluster {
            Some(cluster) => {
                if let Some(dist) = cluster
                    .check_rate_limit(&scoped_rl_key, rl_rps, rl_burst)
                    .await
                {
                    (dist.allowed, dist.retry_after_secs)
                } else {
                    let local = state.rate_limiter.check(&scoped_rl_key, rl_rps, rl_burst);
                    (local.allowed, local.retry_after_secs)
                }
            }
            None => {
                let local = state.rate_limiter.check(&scoped_rl_key, rl_rps, rl_burst);
                (local.allowed, local.retry_after_secs)
            }
        };
        if !allowed {
            let mut resp = error_response(&FerrumError::RateLimited { retry_after_secs });
            if let Ok(v) = HeaderValue::from_str(&retry_after_secs.to_string()) {
                resp.headers_mut().insert(http::header::RETRY_AFTER, v);
            }
            return resp;
        }
    }

    if is_websocket_upgrade(&headers) {
        return proxy_websocket(&state, req).await;
    }

    let is_read = method == Method::GET || method == Method::HEAD;
    let is_mutation = matches!(
        method,
        Method::POST | Method::PUT | Method::PATCH | Method::DELETE
    );
    let subject_key = identity
        .as_ref()
        .and_then(|i| i.subject.clone())
        .unwrap_or_else(|| peer_addr.ip().to_string());

    if is_mutation {
        let mut resp = proxy_to_upstream(&state, req, &traceparent).await;
        if resp.status().is_success() {
            state.ryow.record_write(&subject_key);
            if let Some(cluster) = &state.cluster {
                cluster
                    .record_ryow(&subject_key, state.config.ryow_window_ms)
                    .await;
            }
            if let Some(m) = &matched {
                let tid = identity.as_ref().and_then(|i| i.tenant_id.as_deref());
                for tbl in &m.route.invalidate_tables {
                    state.cache.invalidate_table(tbl, tid).await;
                    if let Some(cluster) = &state.cluster {
                        cluster.broadcast_invalidation(tbl, tid).await;
                    }
                }
            }
            if let Ok(v) = HeaderValue::from_str(&state.ryow.mint_token(&subject_key)) {
                resp.headers_mut()
                    .insert(HeaderName::from_static("x-ferrum-ryow"), v);
            }
        }
        record_metrics(&method, &path, resp.status(), "mutation-proxy", start);
        return resp;
    }

    if is_read && !force_pass_through {
        if let Some(m) = &matched {
            let route = m.route;
            let ryow_header = headers.get("x-ferrum-ryow").and_then(|v| v.to_str().ok());
            let mut bypass_cache = state.ryow.should_bypass(Some(&subject_key), ryow_header);
            if !bypass_cache {
                if let Some(cluster) = &state.cluster {
                    bypass_cache = cluster.has_ryow(&subject_key).await;
                }
            }

            // Phase 2: Compiled Direct Execution (with Shadow & Canary support)
            if route.mode == RouteMode::CompiledDirect {
                if let (Some(query_ir), Some(pool)) = (&route.query_ir, &state.pool) {
                    let raw_query = parse_query_map(query_str.as_deref());
                    let use_canary = !route.rollout.shadow
                        && should_route_canary(
                            &state.canary_counter,
                            route.rollout.canary_percent.unwrap_or(100),
                        );

                    if use_canary {
                        match handle_compiled_direct(
                            &state,
                            route,
                            m.validation,
                            &path,
                            query_str.as_deref(),
                            &m.params,
                            &raw_query,
                            &headers,
                            identity.as_ref(),
                            pool,
                            query_ir,
                            bypass_cache,
                        )
                        .await
                        {
                            Ok(resp) => {
                                record_metrics(
                                    &method,
                                    &path,
                                    resp.status(),
                                    "compiled-direct",
                                    start,
                                );
                                return resp;
                            }
                            Err(err) => {
                                warn!(route = %route.id, error = %err, "Compiled direct failed; falling back to NestJS upstream");
                                counter!("ferrum_fallback_total", "route" => route.id.clone())
                                    .increment(1);
                                let mut fallback_resp =
                                    proxy_to_upstream(&state, req, &traceparent).await;
                                fallback_resp.headers_mut().insert(
                                    HeaderName::from_static("x-ferrum-mode"),
                                    HeaderValue::from_static("fallback-upstream"),
                                );
                                record_metrics(
                                    &method,
                                    &path,
                                    fallback_resp.status(),
                                    "fallback-upstream",
                                    start,
                                );
                                return fallback_resp;
                            }
                        }
                    } else if route.rollout.shadow {
                        // Serve via NestJS and asynchronously diff against Ferrum compiled executor
                        let (mut upstream_resp, maybe_body) =
                            proxy_and_buffer_if_cacheable(&state, req, &traceparent).await;
                        upstream_resp.headers_mut().insert(
                            HeaderName::from_static("x-ferrum-mode"),
                            HeaderValue::from_static("shadow"),
                        );
                        spawn_shadow_verification(ShadowContext {
                            state: Arc::clone(&state),
                            route: route.clone(),
                            validation: m.validation.cloned(),
                            params: m.params.clone(),
                            raw_query,
                            identity: identity.clone(),
                            upstream_status: upstream_resp.status(),
                            upstream_body: maybe_body,
                        });
                        record_metrics(
                            &method,
                            &path,
                            upstream_resp.status(),
                            "shadow-upstream",
                            start,
                        );
                        return upstream_resp;
                    }
                }
            }

            // Phase 1: Edge Cached Proxy
            if let Some(policy) = &route.cache_policy {
                let cdc_ready = is_cdc_safe_for_cache(&state, policy);
                if !bypass_cache && cdc_ready {
                    if let Some((tenant_id, user_scope)) =
                        resolve_cache_scope(route, policy, identity.as_ref())
                    {
                        let cache_key = build_cache_key(&CacheKeyInput {
                            method: method.as_str(),
                            path: &path,
                            query: query_str.as_deref(),
                            headers: &headers,
                            vary_headers: &policy.vary_headers,
                            tenant_id: tenant_id.as_deref(),
                            user_scope: user_scope.as_deref(),
                        });

                        match state.cache.get(&cache_key).await {
                            CacheLookup::Hit(entry) => {
                                if is_etag_match(&headers, &entry.etag) {
                                    let mut r = Response::new(Body::empty());
                                    *r.status_mut() = StatusCode::NOT_MODIFIED;
                                    r.headers_mut().insert(
                                        HeaderName::from_static("x-ferrum-cache"),
                                        HeaderValue::from_static("HIT-304"),
                                    );
                                    record_metrics(
                                        &method,
                                        &path,
                                        StatusCode::NOT_MODIFIED,
                                        "cache-hit",
                                        start,
                                    );
                                    return r;
                                }
                                let mut r = Response::new(Body::from(entry.body.clone()));
                                *r.status_mut() = entry.status;
                                apply_cached_headers(r.headers_mut(), &entry);
                                r.headers_mut().insert(
                                    HeaderName::from_static("x-ferrum-cache"),
                                    HeaderValue::from_static("HIT"),
                                );
                                record_metrics(&method, &path, entry.status, "cache-hit", start);
                                return r;
                            }
                            CacheLookup::Stale(entry) => {
                                if state.cache.try_begin_revalidate(&cache_key) {
                                    spawn_swr_revalidation(
                                        Arc::clone(&state),
                                        cache_key.clone(),
                                        method.clone(),
                                        uri.to_string(),
                                        headers.clone(),
                                        policy.clone(),
                                        tenant_id.clone(),
                                        traceparent.clone(),
                                    );
                                }
                                let mut r = Response::new(Body::from(entry.body.clone()));
                                *r.status_mut() = entry.status;
                                apply_cached_headers(r.headers_mut(), &entry);
                                r.headers_mut().insert(
                                    HeaderName::from_static("x-ferrum-cache"),
                                    HeaderValue::from_static("STALE"),
                                );
                                record_metrics(&method, &path, entry.status, "cache-stale", start);
                                return r;
                            }
                            CacheLookup::Miss => {
                                if let Some(cluster) = &state.cluster {
                                    if let Some(l2_entry) = cluster
                                        .get_l2(
                                            &cache_key,
                                            &policy.depends_on_tables,
                                            tenant_id.as_deref(),
                                        )
                                        .await
                                    {
                                        if !l2_entry.ttl.is_zero() {
                                            state
                                                .cache
                                                .insert_prebuilt(
                                                    cache_key.clone(),
                                                    Arc::clone(&l2_entry),
                                                )
                                                .await;
                                            if is_etag_match(&headers, &l2_entry.etag) {
                                                let mut r = Response::new(Body::empty());
                                                *r.status_mut() = StatusCode::NOT_MODIFIED;
                                                r.headers_mut().insert(
                                                    HeaderName::from_static("x-ferrum-cache"),
                                                    HeaderValue::from_static("HIT-L2-304"),
                                                );
                                                record_metrics(
                                                    &method,
                                                    &path,
                                                    StatusCode::NOT_MODIFIED,
                                                    "cache-hit-l2",
                                                    start,
                                                );
                                                return r;
                                            }
                                            let mut r =
                                                Response::new(Body::from(l2_entry.body.clone()));
                                            *r.status_mut() = l2_entry.status;
                                            apply_cached_headers(r.headers_mut(), &l2_entry);
                                            r.headers_mut().insert(
                                                HeaderName::from_static("x-ferrum-cache"),
                                                HeaderValue::from_static("HIT-L2"),
                                            );
                                            record_metrics(
                                                &method,
                                                &path,
                                                l2_entry.status,
                                                "cache-hit-l2",
                                                start,
                                            );
                                            return r;
                                        }
                                    }
                                }

                                let epoch_snap =
                                    state.cache.snapshot_epochs(&policy.depends_on_tables);
                                let (mut resp, maybe_body) =
                                    proxy_and_buffer_if_cacheable(&state, req, &traceparent).await;
                                if let Some(body) = maybe_body {
                                    if is_response_cacheable(
                                        resp.status(),
                                        resp.headers(),
                                        policy.scope_by_user || user_scope.is_some(),
                                    ) {
                                        let (entry, stored) = state
                                            .cache
                                            .insert_if_epochs_match(
                                                CacheInsert {
                                                    key: cache_key.clone(),
                                                    status: resp.status(),
                                                    headers: resp.headers(),
                                                    body,
                                                    ttl: Duration::from_millis(policy.ttl_ms),
                                                    swr: Duration::from_millis(
                                                        policy.swr_ms.unwrap_or(0),
                                                    ),
                                                    tables: policy.depends_on_tables.clone(),
                                                    tenant_id,
                                                },
                                                &epoch_snap,
                                            )
                                            .await;
                                        if stored {
                                            if let Some(cluster) = &state.cluster {
                                                cluster.put_l2(&cache_key, &entry).await;
                                            }
                                        }
                                        if let Ok(etag_v) = HeaderValue::from_str(&entry.etag) {
                                            resp.headers_mut().insert(http::header::ETAG, etag_v);
                                        }
                                    }
                                }
                                resp.headers_mut().insert(
                                    HeaderName::from_static("x-ferrum-cache"),
                                    HeaderValue::from_static("MISS"),
                                );
                                record_metrics(&method, &path, resp.status(), "cache-miss", start);
                                return resp;
                            }
                        }
                    }
                }
            }
        }
    }

    let mut resp = proxy_to_upstream(&state, req, &traceparent).await;
    resp.headers_mut().insert(
        HeaderName::from_static("x-ferrum-mode"),
        HeaderValue::from_static("pass-through"),
    );
    record_metrics(&method, &path, resp.status(), "pass-through", start);
    resp
}

#[allow(clippy::too_many_arguments)]
async fn handle_compiled_direct(
    state: &Arc<AppState>,
    route: &RouteSpec,
    validation: Option<&CompiledValidation>,
    actual_path: &str,
    actual_query: Option<&str>,
    params: &HashMap<String, String>,
    raw_query: &HashMap<String, String>,
    req_headers: &HeaderMap,
    identity: Option<&AuthIdentity>,
    pool: &PgPool,
    query_ir: &ferrum_core::QueryIr,
    bypass_cache: bool,
) -> Result<Response, FerrumError> {
    let validated = match validate_request_inputs_compiled(validation, params, raw_query) {
        Ok(v) => v,
        Err(err) => return Ok(error_response(&err)),
    };

    let cache_entry_meta = route.cache_policy.as_ref().and_then(|policy| {
        if !is_cdc_safe_for_cache(state, policy) {
            return None;
        }
        let (tid, user_scope) = resolve_cache_scope(route, policy, identity)?;
        let key = build_cache_key(&CacheKeyInput {
            method: "GET",
            path: actual_path,
            query: actual_query,
            headers: req_headers,
            vary_headers: &policy.vary_headers,
            tenant_id: tid.as_deref(),
            user_scope: user_scope.as_deref(),
        });
        Some((key, policy, tid))
    });

    if !bypass_cache {
        if let Some((key, policy, tid)) = &cache_entry_meta {
            if let CacheLookup::Hit(entry) = state.cache.get(key).await {
                let mut r = Response::new(Body::from(entry.body.clone()));
                *r.status_mut() = entry.status;
                apply_cached_headers(r.headers_mut(), &entry);
                r.headers_mut().insert(
                    HeaderName::from_static("x-ferrum-mode"),
                    HeaderValue::from_static("compiled-direct-hit"),
                );
                return Ok(r);
            }
            if let Some(cluster) = &state.cluster {
                if let Some(l2_entry) = cluster
                    .get_l2(key, &policy.depends_on_tables, tid.as_deref())
                    .await
                {
                    if !l2_entry.ttl.is_zero() {
                        state
                            .cache
                            .insert_prebuilt(key.clone(), Arc::clone(&l2_entry))
                            .await;
                        let mut r = Response::new(Body::from(l2_entry.body.clone()));
                        *r.status_mut() = l2_entry.status;
                        apply_cached_headers(r.headers_mut(), &l2_entry);
                        r.headers_mut().insert(
                            HeaderName::from_static("x-ferrum-mode"),
                            HeaderValue::from_static("compiled-direct-hit"),
                        );
                        return Ok(r);
                    }
                }
            }
        }
    }

    let epoch_snap = cache_entry_meta
        .as_ref()
        .map(|(_, policy, _)| state.cache.snapshot_epochs(&policy.depends_on_tables));

    match execute_query_ir(pool, query_ir, &validated, identity).await {
        Ok(json_bytes) => {
            let mut r = Response::new(Body::from(json_bytes.clone()));
            *r.status_mut() = StatusCode::OK;
            r.headers_mut().insert(
                http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json; charset=utf-8"),
            );
            r.headers_mut().insert(
                HeaderName::from_static("x-ferrum-mode"),
                HeaderValue::from_static("compiled-direct"),
            );
            if let (Some((key, policy, tid)), Some(snap)) = (cache_entry_meta, epoch_snap) {
                let (entry, stored) = state
                    .cache
                    .insert_if_epochs_match(
                        CacheInsert {
                            key: key.clone(),
                            status: StatusCode::OK,
                            headers: r.headers(),
                            body: json_bytes,
                            ttl: Duration::from_millis(policy.ttl_ms),
                            swr: Duration::from_millis(policy.swr_ms.unwrap_or(0)),
                            tables: policy.depends_on_tables.clone(),
                            tenant_id: tid,
                        },
                        &snap,
                    )
                    .await;
                if stored {
                    if let Some(cluster) = &state.cluster {
                        cluster.put_l2(&key, &entry).await;
                    }
                }
            }
            Ok(r)
        }
        Err(
            err @ (FerrumError::NotFound(_)
            | FerrumError::Forbidden(_)
            | FerrumError::Validation(_)),
        ) => Ok(error_response(&err)),
        Err(err) => Err(err),
    }
}

struct ShadowContext {
    state: Arc<AppState>,
    route: RouteSpec,
    validation: Option<CompiledValidation>,
    params: HashMap<String, String>,
    raw_query: HashMap<String, String>,
    identity: Option<AuthIdentity>,
    upstream_status: StatusCode,
    upstream_body: Option<Bytes>,
}

fn spawn_shadow_verification(ctx: ShadowContext) {
    let ShadowContext {
        state,
        route,
        validation,
        params,
        raw_query,
        identity,
        upstream_status,
        upstream_body,
    } = ctx;
    let Ok(permit) = state.shadow_semaphore.clone().try_acquire_owned() else {
        return;
    };
    tokio::spawn(async move {
        let _permit = permit;
        let (Some(query_ir), Some(pool)) = (&route.query_ir, &state.pool) else {
            return;
        };
        let validated = match validate_request_inputs_compiled(
            validation.as_ref(),
            &params,
            &raw_query,
        ) {
            Ok(v) => v,
            Err(e) => {
                if upstream_status == e.status_code() {
                    counter!("ferrum_shadow_matches_total", "route" => route.id.clone())
                        .increment(1);
                } else {
                    warn!(route = %route.id, ?e, upstream_status = %upstream_status, "Shadow validation status mismatch");
                    counter!("ferrum_shadow_mismatches_total", "route" => route.id.clone())
                        .increment(1);
                }
                return;
            }
        };
        match execute_query_ir(pool, query_ir, &validated, identity.as_ref()).await {
            Ok(compiled_bytes) => {
                if upstream_status.is_success() {
                    if let (Some(expected_bytes), Ok(compiled_json)) = (
                        upstream_body,
                        serde_json::from_slice::<serde_json::Value>(&compiled_bytes),
                    ) {
                        if let Ok(expected_json) =
                            serde_json::from_slice::<serde_json::Value>(&expected_bytes)
                        {
                            let diffs = diff_json(&expected_json, &compiled_json);
                            if diffs.is_empty() {
                                counter!("ferrum_shadow_matches_total", "route" => route.id.clone()).increment(1);
                            } else {
                                warn!(
                                    route = %route.id,
                                    mismatch_count = diffs.len(),
                                    first_path = %diffs[0].path,
                                    first_detail = %diffs[0].detail,
                                    "Shadow JSON parity mismatch"
                                );
                                counter!("ferrum_shadow_mismatches_total", "route" => route.id.clone()).increment(1);
                            }
                        }
                    }
                } else {
                    warn!(route = %route.id, upstream_status = %upstream_status, "Shadow succeeded while upstream returned non-2xx");
                    counter!("ferrum_shadow_mismatches_total", "route" => route.id.clone())
                        .increment(1);
                }
            }
            Err(err) => {
                if upstream_status == err.status_code() {
                    counter!("ferrum_shadow_matches_total", "route" => route.id.clone())
                        .increment(1);
                } else {
                    warn!(route = %route.id, error = %err, upstream_status = %upstream_status, "Shadow compiled execution error mismatch");
                    counter!("ferrum_shadow_mismatches_total", "route" => route.id.clone())
                        .increment(1);
                }
            }
        }
    });
}

fn is_websocket_upgrade(headers: &HeaderMap) -> bool {
    headers
        .get(http::header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.eq_ignore_ascii_case("websocket"))
        .unwrap_or(false)
}

async fn proxy_websocket(state: &Arc<AppState>, req: Request) -> Response {
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| "/".to_string());
    let (mut parts, _) = req.into_parts();
    let ws = match WebSocketUpgrade::from_request_parts(&mut parts, state).await {
        Ok(ws) => ws,
        Err(err) => {
            return error_response(&FerrumError::Upstream(format!(
                "WebSocket upgrade failed: {err}"
            )));
        }
    };

    let ws_base = state
        .config
        .upstream_url
        .trim_end_matches('/')
        .replacen("https://", "wss://", 1)
        .replacen("http://", "ws://", 1);
    let target_ws_url = format!("{ws_base}{path_and_query}");

    ws.on_upgrade(move |client_socket| async move {
        if let Err(err) = bridge_websockets(client_socket, &target_ws_url).await {
            debug!(error = %err, url = %target_ws_url, "WebSocket tunnel closed");
        }
    })
}

async fn bridge_websockets(client: WebSocket, target_url: &str) -> Result<(), String> {
    let (upstream, _) = tokio_tungstenite::connect_async(target_url)
        .await
        .map_err(|e| format!("upstream WS connect failed: {e}"))?;

    let (mut client_tx, mut client_rx) = client.split();
    let (mut up_tx, mut up_rx) = upstream.split();

    let c_to_u = async {
        while let Some(Ok(msg)) = client_rx.next().await {
            let mapped = match msg {
                AxumWsMsg::Text(t) => TungWsMsg::Text(t.to_string().into()),
                AxumWsMsg::Binary(b) => TungWsMsg::Binary(b),
                AxumWsMsg::Ping(p) => TungWsMsg::Ping(p),
                AxumWsMsg::Pong(p) => TungWsMsg::Pong(p),
                AxumWsMsg::Close(_) => {
                    let _ = up_tx.send(TungWsMsg::Close(None)).await;
                    break;
                }
            };
            if up_tx.send(mapped).await.is_err() {
                break;
            }
        }
    };

    let u_to_c = async {
        while let Some(Ok(msg)) = up_rx.next().await {
            let mapped = match msg {
                TungWsMsg::Text(t) => AxumWsMsg::Text(t.to_string().into()),
                TungWsMsg::Binary(b) => AxumWsMsg::Binary(b),
                TungWsMsg::Ping(p) => AxumWsMsg::Ping(p),
                TungWsMsg::Pong(p) => AxumWsMsg::Pong(p),
                TungWsMsg::Close(_) => {
                    let _ = client_tx.send(AxumWsMsg::Close(None)).await;
                    break;
                }
                TungWsMsg::Frame(_) => continue,
            };
            if client_tx.send(mapped).await.is_err() {
                break;
            }
        }
    };

    tokio::select! {
        _ = c_to_u => {}
        _ = u_to_c => {}
    }
    Ok(())
}

struct RevalidateGuard {
    cache: Arc<ResponseCache>,
    key: String,
}

impl Drop for RevalidateGuard {
    fn drop(&mut self) {
        self.cache.finish_revalidate(&self.key);
    }
}

fn is_cdc_safe_for_cache(state: &AppState, policy: &ferrum_core::CachePolicy) -> bool {
    if policy.depends_on_tables.is_empty() {
        return true;
    }
    let cdc_enabled = state
        .config
        .cdc
        .as_ref()
        .map(|c| c.enabled)
        .unwrap_or(false);
    if !cdc_enabled {
        return true;
    }
    state.cdc_status.is_connected()
}

/// Fail-safe tenant & user isolation for cached responses.
/// Authenticated routes without a tenant claim automatically isolate by `subject`
/// so one user's data is never served to another user.
fn resolve_cache_scope(
    route: &RouteSpec,
    policy: &ferrum_core::CachePolicy,
    identity: Option<&AuthIdentity>,
) -> Option<(Option<String>, Option<String>)> {
    let tenant_id = policy
        .tenant_claim
        .as_deref()
        .and_then(|c| identity.and_then(|id| id.get_claim_str(c)))
        .or_else(|| identity.and_then(|id| id.tenant_id.clone()));

    let mut user_scope = if policy.scope_by_user {
        identity.and_then(|id| id.subject.clone())
    } else {
        None
    };

    if route.auth.required {
        let id = identity?;
        if tenant_id.is_none() && user_scope.is_none() {
            // Fail-safe fallback: isolate per authenticated subject if no tenant_id exists
            user_scope = id.subject.clone();
            user_scope.as_ref()?;
        }
    }

    Some((tenant_id, user_scope))
}

#[allow(clippy::too_many_arguments)]
fn spawn_swr_revalidation(
    state: Arc<AppState>,
    cache_key: String,
    method: Method,
    uri_path_and_query: String,
    req_headers: HeaderMap,
    policy: ferrum_core::CachePolicy,
    tenant_id: Option<String>,
    traceparent: String,
) {
    let Ok(permit) = state.swr_semaphore.clone().try_acquire_owned() else {
        state.cache.finish_revalidate(&cache_key);
        return;
    };
    tokio::spawn(async move {
        let _permit = permit;
        let _guard = RevalidateGuard {
            cache: Arc::clone(&state.cache),
            key: cache_key.clone(),
        };

        let upstream = format!(
            "{}{}",
            state.config.upstream_url.trim_end_matches('/'),
            uri_path_and_query
        );
        let mut builder = state.http_client.request(method, &upstream);
        for (k, v) in req_headers.iter() {
            if !is_hop_by_hop(k.as_str()) && k != http::header::HOST {
                builder = builder.header(k, v);
            }
        }
        builder = builder.header("traceparent", traceparent);

        let epoch_snap = state.cache.snapshot_epochs(&policy.depends_on_tables);
        if let Ok(resp) = builder.send().await {
            let status = resp.status();
            let resp_headers = resp.headers().clone();
            let too_large = resp_headers
                .get(http::header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok())
                .map(|n| n > MAX_BUFFERABLE_BODY_BYTES)
                .unwrap_or(false);
            if !too_large {
                if let Ok(body) = resp.bytes().await {
                    if body.len() as u64 <= MAX_BUFFERABLE_BODY_BYTES
                        && is_response_cacheable(status, &resp_headers, policy.scope_by_user)
                    {
                        let (entry, stored) = state
                            .cache
                            .insert_if_epochs_match(
                                CacheInsert {
                                    key: cache_key.clone(),
                                    status,
                                    headers: &resp_headers,
                                    body,
                                    ttl: Duration::from_millis(policy.ttl_ms),
                                    swr: Duration::from_millis(policy.swr_ms.unwrap_or(0)),
                                    tables: policy.depends_on_tables.clone(),
                                    tenant_id,
                                },
                                &epoch_snap,
                            )
                            .await;
                        if stored {
                            if let Some(cluster) = &state.cluster {
                                cluster.put_l2(&cache_key, &entry).await;
                            }
                        }
                    }
                }
            }
        }
    });
}

async fn proxy_to_upstream(state: &Arc<AppState>, req: Request, traceparent: &str) -> Response {
    let (resp, _) = proxy_inner(state, req, traceparent, false).await;
    resp
}

async fn proxy_and_buffer_if_cacheable(
    state: &Arc<AppState>,
    req: Request,
    traceparent: &str,
) -> (Response, Option<Bytes>) {
    proxy_inner(state, req, traceparent, true).await
}

async fn proxy_inner(
    state: &Arc<AppState>,
    req: Request,
    traceparent: &str,
    buffer_body: bool,
) -> (Response, Option<Bytes>) {
    let method = req.method().clone();
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/");
    let target_url = format!(
        "{}{}",
        state.config.upstream_url.trim_end_matches('/'),
        path_and_query
    );

    let req_headers = req.headers().clone();
    let body_bytes = match axum::body::to_bytes(req.into_body(), 32 * 1024 * 1024).await {
        Ok(b) => b,
        Err(e) => {
            return (
                error_response(&FerrumError::Upstream(format!(
                    "request body read error: {e}"
                ))),
                None,
            );
        }
    };

    let mut builder = state.http_client.request(method, &target_url);
    for (k, v) in req_headers.iter() {
        if !is_hop_by_hop(k.as_str())
            && k != http::header::HOST
            && k != http::header::CONTENT_LENGTH
        {
            builder = builder.header(k, v);
        }
    }
    builder = builder.header("traceparent", traceparent);
    if !body_bytes.is_empty() {
        builder = builder.body(body_bytes);
    }

    let upstream_resp = match builder.send().await {
        Ok(r) => r,
        Err(err) => {
            error!(error = %err, url = %target_url, "Upstream NestJS request failed");
            let ferr = if err.is_timeout() {
                FerrumError::UpstreamTimeout
            } else {
                FerrumError::Upstream("Upstream NestJS unreachable".into())
            };
            return (error_response(&ferr), None);
        }
    };

    let status = upstream_resp.status();
    let resp_headers = upstream_resp.headers().clone();
    let is_sse = resp_headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_ascii_lowercase().contains("text/event-stream"))
        .unwrap_or(false);
    let exceeds_buffer_cap = resp_headers
        .get(http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .map(|n| n > MAX_BUFFERABLE_BODY_BYTES)
        .unwrap_or(false);

    if buffer_body && !is_sse && !exceeds_buffer_cap {
        match upstream_resp.bytes().await {
            Ok(bytes) => {
                let maybe_buf = if bytes.len() as u64 <= MAX_BUFFERABLE_BODY_BYTES {
                    Some(bytes.clone())
                } else {
                    None
                };
                let mut out = Response::new(Body::from(bytes));
                *out.status_mut() = status;
                copy_response_headers(&resp_headers, out.headers_mut());
                (out, maybe_buf)
            }
            Err(err) => (
                error_response(&FerrumError::Upstream(format!(
                    "upstream read failed: {err}"
                ))),
                None,
            ),
        }
    } else {
        let stream = upstream_resp.bytes_stream();
        let mut out = Response::new(Body::from_stream(stream));
        *out.status_mut() = status;
        copy_response_headers(&resp_headers, out.headers_mut());
        (out, None)
    }
}

fn copy_response_headers(src: &HeaderMap, dst: &mut HeaderMap) {
    for (k, v) in src.iter() {
        if !is_hop_by_hop(k.as_str()) {
            dst.append(k, v.clone());
        }
    }
}

fn is_hop_by_hop(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
    )
}

fn is_etag_match(req_headers: &HeaderMap, etag: &str) -> bool {
    req_headers
        .get(http::header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.trim() == etag)
        .unwrap_or(false)
}

fn should_route_canary(counter: &AtomicU64, percent: u8) -> bool {
    if percent >= 100 {
        return true;
    }
    if percent == 0 {
        return false;
    }
    let n = counter.fetch_add(1, Ordering::Relaxed) % 100;
    n < u64::from(percent)
}

fn parse_query_map(raw: Option<&str>) -> HashMap<String, String> {
    let mut map = HashMap::new();
    if let Some(q) = raw {
        for (k, v) in form_urlencoded::parse(q.as_bytes()) {
            map.insert(k.into_owned(), v.into_owned());
        }
    }
    map
}

fn error_response(err: &FerrumError) -> Response {
    let status = err.status_code();
    let body = err.to_nest_body();
    let mut resp = Json(body).into_response();
    *resp.status_mut() = status;
    resp
}

fn generate_traceparent() -> String {
    let trace_id = Uuid::new_v4().simple().to_string();
    let span_id = &Uuid::new_v4().simple().to_string()[..16];
    format!("00-{trace_id}-{span_id}-01")
}

fn record_metrics(method: &Method, path: &str, status: StatusCode, mode: &str, start: Instant) {
    let elapsed = start.elapsed().as_secs_f64();
    let status_str = status.as_u16().to_string();
    counter!(
        "ferrum_http_requests_total",
        "method" => method.as_str().to_string(),
        "mode" => mode.to_string(),
        "status" => status_str
    )
    .increment(1);
    histogram!(
        "ferrum_http_request_duration_seconds",
        "method" => method.as_str().to_string(),
        "mode" => mode.to_string(),
        "path" => path.to_string()
    )
    .record(elapsed);
}
