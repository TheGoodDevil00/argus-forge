use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use deadpool_postgres::{
    Config as DeadpoolConfig, ManagerConfig, Pool, PoolConfig, RecyclingMethod, Runtime, Timeouts,
};
use parking_lot::Mutex;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{ClientConfig, RootCertStore};
use serde_json::json;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_postgres::tls::{ChannelBinding, MakeTlsConnect, TlsConnect, TlsStream};
use tokio_rustls::TlsConnector;

use crate::core::clock::{Clock, default_clock};
use crate::core::errors::{ArgusError, ArgusResult};
use crate::core::lifecycle::{HealthReport, HealthStatus, Lifecycle};
use crate::core::metrics::{Metrics, noop_metrics};
use crate::core::settings::{EnvReader, SecretStr};
use crate::resilience::run_with_timeout;

/// PostgreSQL & PgBouncer connection and pooling configuration.
#[derive(Debug, Clone)]
pub struct DatabaseSettings {
    pub dsn: SecretStr,
    pub pool_size: usize,
    pub max_overflow: usize,
    pub pool_timeout_seconds: f64,
    pub pool_recycle_seconds: u64,
    pub pool_pre_ping: bool,
    pub statement_timeout_ms: u64,
    pub lock_timeout_ms: u64,
    pub application_name: String,
    pub pgbouncer_transaction_mode: bool,
    pub use_null_pool: Option<bool>,
    pub pgbouncer_prepared_statements: bool,
    pub statement_cache_size: usize,
    pub prepared_statement_cache_size: usize,
    pub ssl_root_cert: Option<String>,
}

impl DatabaseSettings {
    #[must_use]
    pub fn new(dsn: SecretStr) -> Self {
        Self {
            dsn,
            pool_size: 10,
            max_overflow: 10,
            pool_timeout_seconds: 10.0,
            pool_recycle_seconds: 1800,
            pool_pre_ping: true,
            statement_timeout_ms: 15_000,
            lock_timeout_ms: 5_000,
            application_name: "argus-forge".to_owned(),
            pgbouncer_transaction_mode: false,
            use_null_pool: None,
            pgbouncer_prepared_statements: false,
            statement_cache_size: 100,
            prepared_statement_cache_size: 100,
            ssl_root_cert: None,
        }
    }

    pub fn validate(&mut self) -> ArgusResult<()> {
        if !self.dsn.is_set() {
            return Err(ArgusError::configuration("Database DSN must be non-empty"));
        }
        if self.pool_size < 1 {
            return Err(ArgusError::configuration("pool_size must be >= 1")
                .with_detail("pool_size", json!(self.pool_size)));
        }
        if !self.pool_timeout_seconds.is_finite() || self.pool_timeout_seconds <= 0.0 {
            return Err(ArgusError::configuration(
                "pool_timeout_seconds must be a finite number > 0",
            )
            .with_detail("pool_timeout_seconds", json!(self.pool_timeout_seconds)));
        }
        if self.application_name.is_empty() {
            self.application_name = "argus-forge".to_owned();
        }
        Ok(())
    }

    /// Loads `DatabaseSettings` from environment variables (default prefix `ARGUS_DB_`).
    pub fn from_env(
        env: Option<HashMap<String, String>>,
        prefix: Option<&str>,
    ) -> ArgusResult<Self> {
        let reader = EnvReader::new(env, Some(prefix.unwrap_or("ARGUS_DB_")));
        let mut settings = Self {
            dsn: reader.require_secret("DSN")?,
            pool_size: reader.get_int("POOL_SIZE", 10, Some(1))? as usize,
            max_overflow: reader.get_int("MAX_OVERFLOW", 10, Some(0))? as usize,
            pool_timeout_seconds: reader.get_float("POOL_TIMEOUT_SECONDS", 10.0, Some(0.001))?,
            pool_recycle_seconds: reader.get_int("POOL_RECYCLE_SECONDS", 1800, Some(0))? as u64,
            pool_pre_ping: reader.get_bool("POOL_PRE_PING", true)?,
            statement_timeout_ms: reader.get_int("STATEMENT_TIMEOUT_MS", 15_000, Some(0))? as u64,
            lock_timeout_ms: reader.get_int("LOCK_TIMEOUT_MS", 5_000, Some(0))? as u64,
            application_name: reader.get_str("APPLICATION_NAME", "argus-forge"),
            pgbouncer_transaction_mode: reader.get_bool("PGBOUNCER_TRANSACTION_MODE", false)?,
            use_null_pool: reader.get_optional_bool("USE_NULL_POOL")?,
            pgbouncer_prepared_statements: reader
                .get_bool("PGBOUNCER_PREPARED_STATEMENTS", false)?,
            statement_cache_size: reader.get_int("STATEMENT_CACHE_SIZE", 100, Some(0))? as usize,
            prepared_statement_cache_size: reader.get_int(
                "PREPARED_STATEMENT_CACHE_SIZE",
                100,
                Some(0),
            )? as usize,
            ssl_root_cert: match reader.get_str("SSL_ROOT_CERT", "") {
                s if s.is_empty() => None,
                s => Some(s),
            },
        };
        settings.validate()?;
        Ok(settings)
    }

    /// Resolves whether NullPool mode is active (`use_null_pool` overrides auto-detection).
    #[must_use]
    pub fn effective_use_null_pool(&self) -> bool {
        self.use_null_pool
            .unwrap_or(self.pgbouncer_transaction_mode)
    }

    /// Resolves whether named prepared statements must be disabled (PgBouncer transaction mode without prepared statement support).
    #[must_use]
    pub fn disable_prepared_statements(&self) -> bool {
        self.pgbouncer_transaction_mode && !self.pgbouncer_prepared_statements
    }
}

/// Converts SQLAlchemy-style `postgresql+asyncpg://` DSNs into standard `postgresql://` DSNs.
#[must_use]
pub fn normalize_dsn(raw: &str) -> String {
    raw.replacen("postgresql+asyncpg://", "postgresql://", 1)
}

#[derive(Clone)]
struct RustlsPgConnector {
    connector: TlsConnector,
}

impl RustlsPgConnector {
    fn from_settings(ssl_root_cert: Option<&str>) -> ArgusResult<Self> {
        // lettre 0.11's tokio1-rustls-tls already pulls ring; keep a single provider without aws-lc-sys CMake/NASM deps.
        #[allow(deprecated)]
        let ring_provider = rustls::crypto::ring::default_provider();
        let provider = Arc::new(ring_provider.clone());
        let _ = ring_provider.install_default();
        let mut root_store = RootCertStore::empty();
        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        if let Some(ca_path) = ssl_root_cert {
            let pem_bytes = std::fs::read(ca_path).map_err(|e| {
                ArgusError::configuration(format!(
                    "Failed to read Postgres SSL root cert {ca_path:?}: {e}"
                ))
            })?;
            let certs = CertificateDer::pem_slice_iter(&pem_bytes)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| {
                    ArgusError::configuration(format!(
                        "Invalid PEM in Postgres SSL root cert {ca_path:?}: {e}"
                    ))
                })?;
            if certs.is_empty() {
                return Err(ArgusError::configuration(format!(
                    "No certificates found in Postgres SSL root cert {ca_path:?}"
                )));
            }
            for cert in certs {
                root_store.add(cert).map_err(|e| {
                    ArgusError::configuration(format!(
                        "Failed to add Postgres SSL root cert {ca_path:?}: {e}"
                    ))
                })?;
            }
        }
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| {
                ArgusError::configuration(format!(
                    "Failed to configure Postgres TLS protocol versions: {e}"
                ))
            })?
            .with_root_certificates(root_store)
            .with_no_client_auth();
        Ok(Self {
            connector: TlsConnector::from(Arc::new(config)),
        })
    }
}

struct RustlsPgTlsConnect {
    connector: TlsConnector,
    server_name: ServerName<'static>,
}

struct RustlsPgStream<S>(tokio_rustls::client::TlsStream<S>);

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for RustlsPgStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for RustlsPgStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> TlsStream for RustlsPgStream<S> {
    fn channel_binding(&self) -> ChannelBinding {
        ChannelBinding::none()
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static> TlsConnect<S> for RustlsPgTlsConnect {
    type Stream = RustlsPgStream<S>;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Stream, Self::Error>> + Send>>;

    fn connect(self, stream: S) -> Self::Future {
        Box::pin(async move {
            let tls_stream = self.connector.connect(self.server_name, stream).await?;
            Ok(RustlsPgStream(tls_stream))
        })
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static> MakeTlsConnect<S> for RustlsPgConnector {
    type Stream = RustlsPgStream<S>;
    type TlsConnect = RustlsPgTlsConnect;
    type Error = io::Error;

    fn make_tls_connect(&mut self, domain: &str) -> Result<Self::TlsConnect, Self::Error> {
        let server_name = ServerName::try_from(domain.to_owned())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        Ok(RustlsPgTlsConnect {
            connector: self.connector.clone(),
            server_name,
        })
    }
}

/// Wrapper around a checked-out `deadpool_postgres::Object` that drops the physical connection
/// instead of returning it to the pool when `null_pool` is enabled.
pub struct ManagedConnection {
    inner: Option<deadpool_postgres::Object>,
    null_pool: bool,
}

impl ManagedConnection {
    #[must_use]
    pub fn new(inner: deadpool_postgres::Object, null_pool: bool) -> Self {
        Self {
            inner: Some(inner),
            null_pool,
        }
    }

    pub fn client_mut(&mut self) -> &mut deadpool_postgres::ClientWrapper {
        self.inner.as_mut().expect("connection active")
    }

    pub fn client(&self) -> &deadpool_postgres::ClientWrapper {
        self.inner.as_ref().expect("connection active")
    }
}

impl Drop for ManagedConnection {
    fn drop(&mut self) {
        if let Some(obj) = self.inner.take()
            && self.null_pool
        {
            // Detach and drop physical connection immediately (NullPool parity).
            let _ = deadpool_postgres::Object::take(obj);
        }
    }
}

/// Managed PostgreSQL connection pool with PgBouncer transaction-mode awareness and `Lifecycle` support.
pub struct DatabaseEngine {
    name: String,
    settings: DatabaseSettings,
    health_timeout_seconds: f64,
    clock: Arc<dyn Clock>,
    metrics: Arc<dyn Metrics>,
    pool: Mutex<Option<Pool>>,
    pgbouncer_timeout_sql: Option<Arc<str>>,
}

impl DatabaseEngine {
    pub fn new(
        mut settings: DatabaseSettings,
        name: impl Into<String>,
        health_timeout_seconds: Option<f64>,
        clock: Option<Arc<dyn Clock>>,
        metrics: Option<Arc<dyn Metrics>>,
    ) -> ArgusResult<Self> {
        settings.validate()?;
        let ht = health_timeout_seconds.unwrap_or(2.0);
        if !ht.is_finite() || ht <= 0.0 {
            return Err(
                ArgusError::configuration("health_timeout_seconds must be > 0")
                    .with_detail("health_timeout_seconds", json!(ht)),
            );
        }
        let raw_name = name.into();
        let final_name = if raw_name.is_empty() {
            "postgres".to_owned()
        } else {
            raw_name
        };

        let pgbouncer_timeout_sql = if settings.pgbouncer_transaction_mode {
            let mut clauses = Vec::new();
            if settings.statement_timeout_ms > 0 {
                clauses.push(format!(
                    "set_config('statement_timeout', '{}', true)",
                    settings.statement_timeout_ms
                ));
            }
            if settings.lock_timeout_ms > 0 {
                clauses.push(format!(
                    "set_config('lock_timeout', '{}', true)",
                    settings.lock_timeout_ms
                ));
            }
            if clauses.is_empty() {
                None
            } else {
                Some(Arc::from(format!("SELECT {}", clauses.join(", "))))
            }
        } else {
            None
        };

        Ok(Self {
            name: final_name,
            settings,
            health_timeout_seconds: ht,
            clock: clock.unwrap_or_else(default_clock),
            metrics: metrics.unwrap_or_else(noop_metrics),
            pool: Mutex::new(None),
            pgbouncer_timeout_sql,
        })
    }

    #[must_use]
    pub const fn settings(&self) -> &DatabaseSettings {
        &self.settings
    }

    #[must_use]
    pub fn pgbouncer_timeout_sql(&self) -> Option<&str> {
        self.pgbouncer_timeout_sql.as_deref()
    }

    #[must_use]
    pub(crate) fn pgbouncer_timeout_sql_arc(&self) -> Option<Arc<str>> {
        self.pgbouncer_timeout_sql.clone()
    }

    #[must_use]
    pub fn disable_prepared_statements(&self) -> bool {
        self.settings.disable_prepared_statements()
    }

    #[must_use]
    pub fn pool(&self) -> Option<Pool> {
        self.pool.lock().clone()
    }

    fn build_pool(&self) -> ArgusResult<Pool> {
        let dsn = normalize_dsn(self.settings.dsn.secret_value());
        let mut pg_cfg: tokio_postgres::Config = dsn
            .parse()
            .map_err(|e| ArgusError::configuration(format!("Invalid PostgreSQL DSN: {e}")))?;
        pg_cfg.application_name(&self.settings.application_name);

        if !self.settings.pgbouncer_transaction_mode {
            let mut opts = Vec::new();
            if self.settings.statement_timeout_ms > 0 {
                opts.push(format!(
                    "-c statement_timeout={}",
                    self.settings.statement_timeout_ms
                ));
            }
            if self.settings.lock_timeout_ms > 0 {
                opts.push(format!("-c lock_timeout={}", self.settings.lock_timeout_ms));
            }
            if !opts.is_empty() {
                pg_cfg.options(opts.join(" "));
            }
        }

        let mut cfg = DeadpoolConfig::new();
        let max_size = (self.settings.pool_size + self.settings.max_overflow).max(1);
        let timeout_dur = Duration::from_secs_f64(self.settings.pool_timeout_seconds);
        cfg.pool = Some(PoolConfig {
            max_size,
            timeouts: Timeouts {
                wait: Some(timeout_dur),
                create: Some(timeout_dur),
                recycle: Some(timeout_dur),
            },
            ..Default::default()
        });
        let recycling = if self.settings.pool_pre_ping
            && !self.settings.pgbouncer_transaction_mode
            && !self.settings.effective_use_null_pool()
        {
            RecyclingMethod::Verified
        } else {
            RecyclingMethod::Fast
        };
        cfg.manager = Some(ManagerConfig {
            recycling_method: recycling,
        });

        let tls_connector =
            RustlsPgConnector::from_settings(self.settings.ssl_root_cert.as_deref())?;
        let mgr = deadpool_postgres::Manager::from_config(
            pg_cfg,
            tls_connector,
            cfg.manager.expect("manager config set"),
        );
        let pool = Pool::builder(mgr)
            .config(cfg.pool.expect("pool config set"))
            .runtime(Runtime::Tokio1)
            .build()
            .map_err(|e| {
                ArgusError::external_dependency(format!("Failed to build Postgres pool: {e}"))
            })?;
        Ok(pool)
    }

    /// Acquires a managed connection from the pool, retiring connections older than `pool_recycle_seconds`.
    pub async fn acquire(&self) -> ArgusResult<ManagedConnection> {
        let pool = self
            .pool()
            .ok_or_else(|| ArgusError::configuration("DatabaseEngine has not been started"))?;
        let use_null = self.settings.effective_use_null_pool();
        let recycle_after = (!use_null && self.settings.pool_recycle_seconds > 0)
            .then(|| Duration::from_secs(self.settings.pool_recycle_seconds));
        let max_attempts = (self.settings.pool_size + self.settings.max_overflow).max(1) + 1;

        for _ in 0..max_attempts {
            let obj = pool.get().await.map_err(|e| {
                ArgusError::external_dependency(format!(
                    "Failed to acquire Postgres connection: {e}"
                ))
            })?;
            if let Some(max_age) = recycle_after
                && deadpool_postgres::Object::metrics(&obj).created.elapsed() >= max_age
            {
                let _ = deadpool_postgres::Object::take(obj);
                continue;
            }
            return Ok(ManagedConnection::new(obj, use_null));
        }

        let obj = pool.get().await.map_err(|e| {
            ArgusError::external_dependency(format!("Failed to acquire Postgres connection: {e}"))
        })?;
        Ok(ManagedConnection::new(obj, use_null))
    }

    /// Executes `SELECT 1` to verify database connectivity.
    pub async fn ping(&self) -> ArgusResult<()> {
        let conn = self.acquire().await?;
        conn.client()
            .simple_query("SELECT 1")
            .await
            .map_err(|e| ArgusError::external_dependency(format!("Postgres ping failed: {e}")))?;
        Ok(())
    }

    /// Starts the engine pool and verifies initial connectivity.
    pub async fn start_engine(&self) -> ArgusResult<()> {
        {
            let mut guard = self.pool.lock();
            if guard.is_none() {
                *guard = Some(self.build_pool()?);
            }
        }
        run_with_timeout(
            Some(self.health_timeout_seconds),
            None,
            Some(self.clock.clone()),
            Some(self.metrics.clone()),
            || self.ping(),
        )
        .await
    }

    /// Closes the underlying connection pool.
    pub async fn stop_engine(&self) -> ArgusResult<()> {
        let taken = self.pool.lock().take();
        if let Some(pool) = taken {
            pool.close();
        }
        Ok(())
    }
}

#[async_trait]
impl Lifecycle for DatabaseEngine {
    fn name(&self) -> &str {
        &self.name
    }

    async fn start(&self) -> ArgusResult<()> {
        self.start_engine().await
    }

    async fn stop(&self) -> ArgusResult<()> {
        self.stop_engine().await
    }

    async fn health_check(&self) -> HealthReport {
        let res = run_with_timeout(
            Some(self.health_timeout_seconds),
            None,
            Some(self.clock.clone()),
            Some(self.metrics.clone()),
            || self.ping(),
        )
        .await;
        if let Err(err) = res {
            return HealthReport::new(&self.name, HealthStatus::Unhealthy)
                .with_detail("error", json!(err.to_string()));
        }
        let mut rep =
            HealthReport::new(&self.name, HealthStatus::Healthy).with_detail("ok", json!(true));
        if let Some(pool) = self.pool() {
            let st = pool.status();
            rep = rep
                .with_detail("pool_size", json!(st.size))
                .with_detail("available", json!(st.available))
                .with_detail("max_size", json!(st.max_size));
        }
        rep
    }
}
