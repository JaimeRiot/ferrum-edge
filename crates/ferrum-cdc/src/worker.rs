use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use ferrum_cache::{ClusterCoordinator, ResponseCache};
use ferrum_core::{CdcConfig, PgSslMode};
use ferrum_pool::build_rustls_connect;
use pgwire_replication::{Lsn, ReplicationClient, ReplicationConfig, ReplicationEvent, TlsConfig};
use std::path::PathBuf;
use tokio::task::JoinHandle;
use tokio_postgres::NoTls;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};
use url::Url;

use crate::pgoutput::{decode_pgoutput, PgOutputEvent, RelationMeta};

#[derive(Clone, Default)]
pub struct CdcStatus {
    pub connected: Arc<AtomicBool>,
}

impl CdcStatus {
    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Relaxed)
    }
}

pub struct CdcWorkerHandle {
    pub status: CdcStatus,
    task: Option<JoinHandle<()>>,
}

impl CdcWorkerHandle {
    pub async fn wait_shutdown(mut self) {
        if let Some(handle) = self.task.take() {
            let _ = tokio::time::timeout(Duration::from_secs(3), handle).await;
        }
    }
}

pub fn spawn_cdc_worker(
    cfg: CdcConfig,
    instance_id: &str,
    cache: Arc<ResponseCache>,
    cluster: Option<Arc<ClusterCoordinator>>,
    shutdown: CancellationToken,
) -> CdcWorkerHandle {
    let status = CdcStatus::default();
    if !cfg.enabled || cfg.dsn.trim().is_empty() {
        return CdcWorkerHandle { status, task: None };
    }
    let mut resolved_cfg = cfg.clone();
    resolved_cfg.slot_name = cfg.resolved_slot_name(instance_id);
    let drop_on_shutdown = cfg.should_drop_slot_on_shutdown();

    let worker_status = status.clone();
    let task = tokio::spawn(async move {
        let mut backoff_ms = resolved_cfg.reconnect_base_ms.max(100);
        loop {
            if shutdown.is_cancelled() {
                break;
            }
            match run_cdc_session(
                &resolved_cfg,
                &cache,
                cluster.as_deref(),
                &worker_status,
                &shutdown,
            )
            .await
            {
                Ok(()) => break,
                Err(err) => {
                    worker_status.connected.store(false, Ordering::Relaxed);
                    // Safety first: purge cache when WAL stream drops so stale rows are never served
                    cache.invalidate_all();
                    error!(error = %err, backoff_ms, "CDC stream interrupted; cache purged and reconnecting");
                    tokio::select! {
                        _ = shutdown.cancelled() => break,
                        _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                    }
                    backoff_ms = (backoff_ms * 2).min(resolved_cfg.reconnect_max_ms.max(1000));
                }
            }
        }
        worker_status.connected.store(false, Ordering::Relaxed);
        if drop_on_shutdown {
            if let Err(err) = drop_replication_slot(&resolved_cfg).await {
                warn!(slot = %resolved_cfg.slot_name, error = %err, "Failed to drop ephemeral CDC slot on shutdown");
            }
        }
    });
    CdcWorkerHandle {
        status,
        task: Some(task),
    }
}

async fn connect_pg_admin(cfg: &CdcConfig) -> Result<tokio_postgres::Client, String> {
    let ssl_mode = PgSslMode::resolve(cfg.ssl_mode, &cfg.dsn);
    let client = match ssl_mode {
        PgSslMode::Disable => {
            let (client, connection) = tokio_postgres::connect(&cfg.dsn, NoTls)
                .await
                .map_err(|e| format!("CDC setup connect failed: {e}"))?;
            tokio::spawn(async move {
                if let Err(e) = connection.await {
                    debug!(error = %e, "CDC setup connection closed");
                }
            });
            client
        }
        mode => {
            let tls = build_rustls_connect(mode, cfg.ca_pem_path.as_deref())
                .map_err(|e| format!("CDC TLS setup failed: {e}"))?;
            let (client, connection) = tokio_postgres::connect(&cfg.dsn, tls)
                .await
                .map_err(|e| format!("CDC TLS setup connect failed: {e}"))?;
            tokio::spawn(async move {
                if let Err(e) = connection.await {
                    debug!(error = %e, "CDC TLS setup connection closed");
                }
            });
            client
        }
    };
    Ok(client)
}

async fn ensure_publication_and_slot(cfg: &CdcConfig) -> Result<(), String> {
    let client = connect_pg_admin(cfg).await?;

    let pub_exists: bool = client
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname = $1)",
            &[&cfg.publication_name],
        )
        .await
        .map_err(|e| format!("publication check failed: {e}"))?
        .get(0);
    if !pub_exists {
        let sql = format!(
            "CREATE PUBLICATION {} FOR ALL TABLES",
            quote_ident(&cfg.publication_name)
        );
        match client.batch_execute(&sql).await {
            Ok(()) => {
                info!(publication = %cfg.publication_name, "Created PostgreSQL CDC publication");
            }
            Err(e) => {
                if !is_duplicate_pg_error(&e) {
                    return Err(format!(
                        "failed to create publication: {}",
                        format_pg_err(&e)
                    ));
                }
            }
        }
    }

    let slot_exists: bool = client
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)",
            &[&cfg.slot_name],
        )
        .await
        .map_err(|e| format!("slot check failed: {e}"))?
        .get(0);
    if !slot_exists {
        match client
            .query_one(
                "SELECT pg_create_logical_replication_slot($1, 'pgoutput')",
                &[&cfg.slot_name],
            )
            .await
        {
            Ok(_) => {
                info!(slot = %cfg.slot_name, "Created PostgreSQL logical replication slot");
            }
            Err(e) => {
                if !is_duplicate_pg_error(&e) {
                    return Err(format!(
                        "failed to create logical replication slot: {}",
                        format_pg_err(&e)
                    ));
                }
            }
        }
    }
    Ok(())
}

fn is_duplicate_pg_error(e: &tokio_postgres::Error) -> bool {
    e.code()
        .map(|c| matches!(c.code(), "42710" | "23505"))
        .unwrap_or(false)
        || e.as_db_error()
            .map(|d| d.message().contains("already exists"))
            .unwrap_or(false)
}

fn format_pg_err(e: &tokio_postgres::Error) -> String {
    e.as_db_error()
        .map(|d| format!("{}: {}", d.code().code(), d.message()))
        .unwrap_or_else(|| e.to_string())
}

async fn drop_replication_slot(cfg: &CdcConfig) -> Result<(), String> {
    let client = connect_pg_admin(cfg).await?;
    for attempt in 0..5 {
        let active: Option<bool> = client
            .query_opt(
                "SELECT active FROM pg_replication_slots WHERE slot_name = $1",
                &[&cfg.slot_name],
            )
            .await
            .map_err(|e| format!("slot inspect failed: {e}"))?
            .map(|r| r.get(0));
        match active {
            None => return Ok(()),
            Some(false) => {
                client
                    .execute("SELECT pg_drop_replication_slot($1)", &[&cfg.slot_name])
                    .await
                    .map_err(|e| format!("pg_drop_replication_slot failed: {e}"))?;
                info!(slot = %cfg.slot_name, "Dropped per-replica CDC slot on clean shutdown");
                return Ok(());
            }
            Some(true) if attempt < 4 => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Some(true) => {
                return Err("replication slot remained active during shutdown window".into());
            }
        }
    }
    Ok(())
}

async fn run_cdc_session(
    cfg: &CdcConfig,
    cache: &Arc<ResponseCache>,
    cluster: Option<&ClusterCoordinator>,
    status: &CdcStatus,
    shutdown: &CancellationToken,
) -> Result<(), String> {
    ensure_publication_and_slot(cfg).await?;

    let repl_cfg = build_replication_config(cfg)?;
    let mut client = ReplicationClient::connect(repl_cfg)
        .await
        .map_err(|e| format!("replication connect failed: {e}"))?;

    status.connected.store(true, Ordering::Relaxed);
    info!(slot = %cfg.slot_name, publication = %cfg.publication_name, "CDC logical replication connected");

    let mut relations: HashMap<u32, RelationMeta> = HashMap::new();
    // Buffered changes inside current Postgres transaction: (table_name, Option<tenant_id>)
    let mut pending_tx_changes: HashSet<(String, Option<String>)> = HashSet::new();

    loop {
        let ev_opt = tokio::select! {
            _ = shutdown.cancelled() => {
                drop(client);
                info!("CDC worker shutting down cleanly");
                return Ok(());
            }
            res = client.recv() => {
                res.map_err(|e| format!("replication recv error: {e}"))?
            }
        };

        let Some(ev) = ev_opt else {
            return Err("replication stream ended unexpectedly".into());
        };

        match ev {
            ReplicationEvent::Begin { .. } => {
                pending_tx_changes.clear();
            }
            ReplicationEvent::XLogData { wal_end, data, .. } => {
                if let Some(decoded) =
                    decode_pgoutput(&data, &relations, &["tenant_id", "tenantId"])
                {
                    match decoded {
                        PgOutputEvent::Relation(meta) => {
                            relations.insert(meta.id, meta);
                        }
                        PgOutputEvent::Insert(ch)
                        | PgOutputEvent::Update(ch)
                        | PgOutputEvent::Delete(ch) => {
                            if let Some(rel) = relations.get(&ch.relation_id) {
                                pending_tx_changes.insert((rel.name.clone(), ch.tenant_id));
                            }
                        }
                        PgOutputEvent::Truncate(rel_ids) => {
                            for id in rel_ids {
                                if let Some(rel) = relations.get(&id) {
                                    pending_tx_changes.insert((rel.name.clone(), None));
                                }
                            }
                        }
                        PgOutputEvent::Commit => {
                            flush_tx_invalidations(cache, cluster, &mut pending_tx_changes).await;
                        }
                        PgOutputEvent::Begin { .. } | PgOutputEvent::Unknown(_) => {}
                    }
                }
                client.update_applied_lsn(wal_end);
            }
            ReplicationEvent::Commit { .. } => {
                flush_tx_invalidations(cache, cluster, &mut pending_tx_changes).await;
            }
            ReplicationEvent::KeepAlive { wal_end, .. } => {
                client.update_applied_lsn(wal_end);
            }
            ReplicationEvent::StoppedAt { .. } => {
                return Err("replication stopped at LSN".into());
            }
            _ => {}
        }
    }
}

async fn flush_tx_invalidations(
    cache: &Arc<ResponseCache>,
    cluster: Option<&ClusterCoordinator>,
    pending: &mut HashSet<(String, Option<String>)>,
) {
    for (table, tenant) in pending.drain() {
        let evicted = cache.invalidate_table(&table, tenant.as_deref()).await;
        if let Some(c) = cluster {
            c.broadcast_invalidation(&table, tenant.as_deref()).await;
        }
        if evicted > 0 {
            debug!(%table, ?tenant, evicted, "CDC invalidated cached entries");
        }
    }
}

fn build_replication_config(cfg: &CdcConfig) -> Result<ReplicationConfig, String> {
    let url = Url::parse(&cfg.dsn).map_err(|e| format!("invalid PostgreSQL DSN: {e}"))?;
    let host = url
        .host_str()
        .ok_or_else(|| "DSN missing host".to_string())?
        .to_string();
    let port = url.port().unwrap_or(5432);
    let user = if url.username().is_empty() {
        "postgres".to_string()
    } else {
        url.username().to_string()
    };
    let password = url.password().unwrap_or("").to_string();
    let database = url.path().trim_start_matches('/').to_string();
    if database.is_empty() {
        return Err("DSN missing database name".into());
    }

    let ssl_mode = PgSslMode::resolve(cfg.ssl_mode, &cfg.dsn);
    let ca_path = cfg.ca_pem_path.as_ref().map(PathBuf::from);
    let tls_cfg = match ssl_mode {
        PgSslMode::Disable => TlsConfig::disabled(),
        PgSslMode::Require => TlsConfig::require(),
        PgSslMode::VerifyCa => TlsConfig::verify_ca(ca_path),
        PgSslMode::VerifyFull => TlsConfig::verify_full(ca_path),
    };

    let mut repl = ReplicationConfig::new(
        host,
        user,
        password,
        database,
        cfg.slot_name.clone(),
        cfg.publication_name.clone(),
    );
    repl.port = port;
    repl = repl.with_start_lsn(Lsn::ZERO).with_tls(tls_cfg);
    Ok(repl)
}

fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}
