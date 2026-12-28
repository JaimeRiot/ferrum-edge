use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use ferrum_cache::{ClusterCoordinator, ResponseCache};
use ferrum_cdc::{spawn_cdc_worker, CdcWorkerHandle};
use ferrum_core::{EdgeConfig, FerrumManifest};
use ferrum_pool::PgPool;
use ferrum_proxy::{serve, AppState};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

#[derive(Parser)]
#[command(
    name = "ferrum-edge",
    version,
    about = "FerrumEdge native Rust accelerator for NestJS + PostgreSQL"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Start the FerrumEdge HTTP edge accelerator daemon.
    Start {
        /// Path to JSON configuration file.
        #[arg(long, env = "FERRUM_CONFIG")]
        config: Option<PathBuf>,
        /// Listen address override (e.g. 0.0.0.0:3000).
        #[arg(long, env = "FERRUM_LISTEN")]
        listen: Option<String>,
        /// Upstream NestJS URL override (e.g. http://127.0.0.1:3001).
        #[arg(long, env = "FERRUM_UPSTREAM")]
        upstream: Option<String>,
        /// Manifest IR file path.
        #[arg(long, env = "FERRUM_MANIFEST")]
        manifest: Option<PathBuf>,
        /// Emit structured JSON logs.
        #[arg(long, default_value_t = false)]
        json_logs: bool,
    },
    /// Verify a compiled ferrum.manifest.json checksum and structure.
    VerifyManifest {
        #[arg(long)]
        manifest: PathBuf,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::VerifyManifest { manifest } => {
            let raw = std::fs::read_to_string(&manifest)
                .with_context(|| format!("failed to read {}", manifest.display()))?;
            let parsed: FerrumManifest = serde_json::from_str(&raw)?;
            parsed.verify_integrity()?;
            println!(
                "Manifest valid (version={}, routes={})",
                parsed.version,
                parsed.routes.len()
            );
            Ok(())
        }
        Commands::Start {
            config,
            listen,
            upstream,
            manifest,
            json_logs,
        } => {
            init_tracing(json_logs);
            let mut edge_cfg = if let Some(cfg_path) = config {
                let raw = std::fs::read_to_string(&cfg_path)
                    .with_context(|| format!("failed to read {}", cfg_path.display()))?;
                serde_json::from_str::<EdgeConfig>(&raw)?
            } else {
                EdgeConfig::default()
            };

            if let Some(l) = listen {
                edge_cfg.listen_addr = l;
            }
            if let Some(u) = upstream {
                edge_cfg.upstream_url = u;
            }
            if let Some(m) = &manifest {
                edge_cfg.manifest_path = Some(m.to_string_lossy().into_owned());
            }
            apply_env_overrides(&mut edge_cfg);

            let instance_id = edge_cfg.ensure_instance_id();
            if edge_cfg
                .redis
                .as_ref()
                .is_some_and(|r| !r.url.trim().is_empty())
                && edge_cfg.ryow_secret.trim().is_empty()
            {
                warn!("Multi-replica Redis enabled without ryow_secret; set FERRUM_RYOW_SECRET to share signed X-Ferrum-RYOW header tokens across replicas");
            }
            let loaded_manifest = load_manifest(edge_cfg.manifest_path.as_deref())?;
            let pool = match &edge_cfg.postgres {
                Some(pg_cfg) if !pg_cfg.dsn.trim().is_empty() => Some(PgPool::from_config(pg_cfg)?),
                _ => None,
            };

            let cache = Arc::new(ResponseCache::new(edge_cfg.cache_max_bytes));
            let shutdown = CancellationToken::new();

            let cluster = match &edge_cfg.redis {
                Some(redis_cfg) if !redis_cfg.url.trim().is_empty() => Some(
                    ClusterCoordinator::connect(
                        instance_id.clone(),
                        redis_cfg.clone(),
                        Arc::clone(&cache),
                        shutdown.clone(),
                    )
                    .await?,
                ),
                _ => None,
            };

            let cdc_handle: Option<CdcWorkerHandle> = match &edge_cfg.cdc {
                Some(cdc_cfg) if cdc_cfg.enabled => Some(spawn_cdc_worker(
                    cdc_cfg.clone(),
                    &instance_id,
                    Arc::clone(&cache),
                    cluster.clone(),
                    shutdown.clone(),
                )),
                _ => None,
            };
            let cdc_status = cdc_handle
                .as_ref()
                .map(|h| h.status.clone())
                .unwrap_or_default();

            let state =
                AppState::build(edge_cfg, loaded_manifest, pool, cache, cluster, cdc_status)?;

            spawn_signal_handlers(Arc::clone(&state), shutdown.clone());
            serve(state, shutdown).await?;
            if let Some(handle) = cdc_handle {
                handle.wait_shutdown().await;
            }
            Ok(())
        }
    }
}

fn apply_env_overrides(cfg: &mut EdgeConfig) {
    if let Ok(v) = std::env::var("FERRUM_RYOW_SECRET") {
        if !v.trim().is_empty() {
            cfg.ryow_secret = v;
        }
    }
    if let Ok(v) = std::env::var("FERRUM_POSTGRES_DSN") {
        if !v.trim().is_empty() {
            cfg.postgres.get_or_insert_with(Default::default).dsn = v;
        }
    }
    if let Ok(v) = std::env::var("FERRUM_CDC_DSN") {
        if !v.trim().is_empty() {
            cfg.cdc.get_or_insert_with(Default::default).dsn = v;
        }
    }
    if let Ok(v) = std::env::var("FERRUM_REDIS_URL") {
        if !v.trim().is_empty() {
            cfg.redis.get_or_insert_with(Default::default).url = v;
        }
    }
    if let Ok(v) = std::env::var("FERRUM_JWT_SECRET") {
        if !v.trim().is_empty() {
            cfg.auth.hs256_secret = Some(v);
        }
    }
}

fn load_manifest(path: Option<&str>) -> Result<FerrumManifest> {
    let Some(p) = path else {
        return Ok(FerrumManifest::new(vec![]));
    };
    let raw = std::fs::read_to_string(p).with_context(|| format!("failed to read manifest {p}"))?;
    let manifest: FerrumManifest = serde_json::from_str(&raw)?;
    manifest.verify_integrity()?;
    Ok(manifest)
}

fn init_tracing(json_logs: bool) {
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    if json_logs {
        tracing_subscriber::fmt()
            .with_env_filter(env_filter)
            .json()
            .init();
    } else {
        tracing_subscriber::fmt().with_env_filter(env_filter).init();
    }
}

fn spawn_signal_handlers(state: Arc<AppState>, shutdown: CancellationToken) {
    let ctrlc_shutdown = shutdown.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        ctrlc_shutdown.cancel();
    });
    let term_shutdown = shutdown;

    #[cfg(unix)]
    tokio::spawn(async move {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut sigterm) = signal(SignalKind::terminate()) {
            sigterm.recv().await;
            info!("SIGTERM received; initiating graceful shutdown");
            term_shutdown.cancel();
        }
    });

    #[cfg(unix)]
    tokio::spawn(async move {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut sighup) = signal(SignalKind::hangup()) {
            while sighup.recv().await.is_some() {
                if let Some(path) = &state.config.manifest_path {
                    info!(%path, "SIGHUP received; reloading manifest");
                    match load_manifest(Some(path)) {
                        Ok(m) => {
                            if let Err(e) = state.reload_manifest(m) {
                                error!(error = %e, "Failed to apply reloaded manifest");
                            }
                        }
                        Err(e) => error!(error = %e, "Failed to load manifest on SIGHUP"),
                    }
                }
            }
        }
    });
}
