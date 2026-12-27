use std::sync::Arc;
use std::time::Duration;

use deadpool_postgres::{Config, ManagerConfig, Pool, RecyclingMethod, Runtime};
use ferrum_core::{FerrumError, PgSslMode, PoolConfig};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{pem::PemObject, CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use tokio_postgres::NoTls;
use tokio_postgres_rustls::MakeRustlsConnect;

#[derive(Clone)]
pub struct PgPool {
    inner: Pool,
}

impl PgPool {
    pub fn from_config(cfg: &PoolConfig) -> Result<Self, FerrumError> {
        if cfg.dsn.trim().is_empty() {
            return Err(FerrumError::Database("PostgreSQL DSN is empty".into()));
        }
        let mut pg_cfg = Config::new();
        pg_cfg.url = Some(cfg.dsn.clone());
        pg_cfg.manager = Some(ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        });
        pg_cfg.pool = Some(deadpool_postgres::PoolConfig {
            max_size: cfg.max_connections.max(1),
            timeouts: deadpool_postgres::Timeouts {
                wait: Some(Duration::from_millis(cfg.acquire_timeout_ms.max(100))),
                create: Some(Duration::from_secs(5)),
                recycle: Some(Duration::from_secs(2)),
            },
            ..Default::default()
        });

        let ssl_mode = PgSslMode::resolve(cfg.ssl_mode, &cfg.dsn);
        let inner = match ssl_mode {
            PgSslMode::Disable => {
                pg_cfg
                    .create_pool(Some(Runtime::Tokio1), NoTls)
                    .map_err(|e| {
                        FerrumError::Database(format!("failed to create postgres pool: {e}"))
                    })?
            }
            mode => {
                let tls = build_rustls_connect(mode, cfg.ca_pem_path.as_deref())?;
                pg_cfg
                    .create_pool(Some(Runtime::Tokio1), tls)
                    .map_err(|e| {
                        FerrumError::Database(format!("failed to create TLS postgres pool: {e}"))
                    })?
            }
        };
        Ok(Self { inner })
    }

    pub async fn get(&self) -> Result<deadpool_postgres::Object, FerrumError> {
        self.inner
            .get()
            .await
            .map_err(|e| FerrumError::Database(format!("failed to acquire pooled connection: {e}")))
    }

    pub async fn health_check(&self) -> Result<(), FerrumError> {
        let client = self.get().await?;
        client
            .simple_query("SELECT 1")
            .await
            .map_err(|e| FerrumError::Database(format!("health query failed: {e}")))?;
        Ok(())
    }

    pub fn status(&self) -> deadpool_postgres::Status {
        self.inner.status()
    }
}

/// Builds a `MakeRustlsConnect` connector for `tokio-postgres` / `deadpool-postgres`.
pub fn build_rustls_connect(
    mode: PgSslMode,
    ca_pem_path: Option<&str>,
) -> Result<MakeRustlsConnect, FerrumError> {
    let client_cfg = build_rustls_client_config(mode, ca_pem_path)?;
    Ok(MakeRustlsConnect::new(client_cfg))
}

pub fn build_rustls_client_config(
    mode: PgSslMode,
    ca_pem_path: Option<&str>,
) -> Result<ClientConfig, FerrumError> {
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    if mode == PgSslMode::Require {
        let cfg = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| FerrumError::Database(format!("rustls protocol config error: {e}")))?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoVerifyServerCert))
            .with_no_client_auth();
        return Ok(cfg);
    }

    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

    if let Some(path) = ca_pem_path {
        let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(path)
            .map_err(|e| FerrumError::Database(format!("failed to read CA PEM {path}: {e}")))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| FerrumError::Database(format!("invalid CA PEM {path}: {e}")))?;
        for cert in certs {
            roots
                .add(cert)
                .map_err(|e| FerrumError::Database(format!("failed to add CA cert: {e}")))?;
        }
    }

    let cfg = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| FerrumError::Database(format!("rustls protocol config error: {e}")))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(cfg)
}

#[derive(Debug)]
struct NoVerifyServerCert;

impl ServerCertVerifier for NoVerifyServerCert {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![
            SignatureScheme::RSA_PKCS1_SHA256,
            SignatureScheme::RSA_PKCS1_SHA384,
            SignatureScheme::RSA_PKCS1_SHA512,
            SignatureScheme::ECDSA_NISTP256_SHA256,
            SignatureScheme::ECDSA_NISTP384_SHA384,
            SignatureScheme::RSA_PSS_SHA256,
            SignatureScheme::RSA_PSS_SHA384,
            SignatureScheme::RSA_PSS_SHA512,
            SignatureScheme::ED25519,
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_tls_connectors_for_all_ssl_modes() {
        assert_eq!(
            PgSslMode::resolve(
                None,
                "postgres://u:p@db.example.com/app?sslmode=verify-full"
            ),
            PgSslMode::VerifyFull
        );
        assert!(build_rustls_client_config(PgSslMode::Require, None).is_ok());
        assert!(build_rustls_client_config(PgSslMode::VerifyFull, None).is_ok());
    }
}
