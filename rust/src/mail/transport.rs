use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use lettre::address::Envelope;
use lettre::transport::smtp::PoolConfig;
use lettre::transport::smtp::authentication::Credentials;
use lettre::transport::smtp::client::{Certificate, Identity, Tls, TlsParameters};
use lettre::{Address, AsyncSmtpTransport, AsyncTransport, Tokio1Executor};
use parking_lot::Mutex;
use serde_json::json;

use crate::concurrency::ConcurrencyLimiter;
use crate::core::clock::{Clock, default_clock};
use crate::core::context::{OperationContext, get_current_context};
use crate::core::errors::{ArgusError, ArgusResult};
use crate::core::lifecycle::{HealthReport, HealthStatus, Lifecycle};
use crate::core::metrics::{Metrics, noop_metrics};
use crate::core::settings::{EnvReader, SecretStr};

use super::classify::{SmtpClassification, SmtpOutcome, classify_smtp_reply};
use super::message::{EmailMessageData, build_mime_message};

/// SMTP transport configuration.
#[derive(Debug, Clone)]
pub struct SmtpSettings {
    pub host: String,
    pub port: u16,
    pub username: Option<String>,
    pub password: Option<SecretStr>,
    pub use_tls: bool,
    pub start_tls: bool,
    pub timeout_seconds: f64,
    pub max_connections: usize,
    pub max_connection_age_seconds: f64,
    pub ca_file: Option<String>,
    pub client_cert: Option<String>,
    pub client_key: Option<String>,
}

impl SmtpSettings {
    #[must_use]
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
            username: None,
            password: None,
            use_tls: false,
            start_tls: true,
            timeout_seconds: 15.0,
            max_connections: 5,
            max_connection_age_seconds: 300.0,
            ca_file: None,
            client_cert: None,
            client_key: None,
        }
    }

    pub fn validate(&self) -> ArgusResult<()> {
        if self.host.is_empty() {
            return Err(ArgusError::configuration("SMTP host must be non-empty"));
        }
        if self.port == 0 {
            return Err(
                ArgusError::configuration("SMTP port must be between 1 and 65535")
                    .with_detail("port", json!(self.port)),
            );
        }
        if self.use_tls && self.start_tls {
            return Err(ArgusError::configuration(
                "use_tls and start_tls are mutually exclusive",
            ));
        }
        if !self.timeout_seconds.is_finite() || self.timeout_seconds <= 0.0 {
            return Err(ArgusError::configuration(
                "timeout_seconds must be a finite number > 0",
            ));
        }
        if self.max_connections < 1 {
            return Err(ArgusError::configuration("max_connections must be >= 1"));
        }
        if !self.max_connection_age_seconds.is_finite() || self.max_connection_age_seconds <= 0.0 {
            return Err(ArgusError::configuration(
                "max_connection_age_seconds must be a finite number > 0",
            ));
        }
        Ok(())
    }

    /// Loads [`SmtpSettings`] from environment variables (default prefix `ARGUS_SMTP_`).
    pub fn from_env(
        env: Option<HashMap<String, String>>,
        prefix: Option<&str>,
    ) -> ArgusResult<Self> {
        let reader = EnvReader::new(env, Some(prefix.unwrap_or("ARGUS_SMTP_")));
        let host = reader.require_str("HOST")?;
        let port_i = reader.get_int("PORT", 587, Some(1))?;
        if port_i > 65535 {
            return Err(
                ArgusError::configuration("SMTP port must be between 1 and 65535")
                    .with_detail("port", json!(port_i)),
            );
        }
        let user_raw = reader.get_str("USERNAME", "");
        let pw_raw = reader.get_str("PASSWORD", "");
        let ca_raw = reader.get_str("CA_FILE", "");
        let cert_raw = reader.get_str("CLIENT_CERT", "");
        let key_raw = reader.get_str("CLIENT_KEY", "");

        let settings = Self {
            host,
            port: port_i as u16,
            username: if user_raw.is_empty() {
                None
            } else {
                Some(user_raw)
            },
            password: if pw_raw.is_empty() {
                None
            } else {
                Some(SecretStr::new(pw_raw))
            },
            use_tls: reader.get_bool("USE_TLS", false)?,
            start_tls: reader.get_bool("START_TLS", true)?,
            timeout_seconds: reader.get_float("TIMEOUT_SECONDS", 15.0, Some(0.001))?,
            max_connections: reader.get_int("MAX_CONNECTIONS", 5, Some(1))? as usize,
            max_connection_age_seconds: reader.get_float(
                "MAX_CONNECTION_AGE_SECONDS",
                300.0,
                Some(0.001),
            )?,
            ca_file: if ca_raw.is_empty() {
                None
            } else {
                Some(ca_raw)
            },
            client_cert: if cert_raw.is_empty() {
                None
            } else {
                Some(cert_raw)
            },
            client_key: if key_raw.is_empty() {
                None
            } else {
                Some(key_raw)
            },
        };
        settings.validate()?;
        Ok(settings)
    }
}

/// Helper to build a structured `ExternalDependency` [`ArgusError`] carrying SMTP classification details.
#[must_use]
pub fn make_smtp_transport_error(
    message: impl Into<String>,
    classification: &SmtpClassification,
    recipients: &[String],
    suppress_recipients: &[String],
    partial_success: bool,
) -> ArgusError {
    ArgusError::external_dependency(message)
        .with_retryable(classification.outcome == SmtpOutcome::Retry)
        .with_detail("smtp_code", json!(classification.code))
        .with_detail("enhanced_code", json!(classification.enhanced_code))
        .with_detail("outcome", json!(classification.outcome.as_str()))
        .with_detail("reason", json!(classification.reason))
        .with_detail("recipients", json!(recipients))
        .with_detail("suppress_recipients", json!(suppress_recipients))
        .with_detail("partial_success", json!(partial_success))
}

#[async_trait]
pub trait MailTransport: Send + Sync {
    async fn send(
        &self,
        message: &EmailMessageData,
        context: Option<OperationContext>,
    ) -> ArgusResult<String>;
}

/// Pooled async SMTP transport backed by `lettre::AsyncSmtpTransport` and a [`ConcurrencyLimiter`] bulkhead.
pub struct SmtpTransport {
    settings: SmtpSettings,
    name: String,
    clock: Arc<dyn Clock>,
    metrics: Arc<dyn Metrics>,
    limiter: ConcurrencyLimiter,
    mailer: Mutex<Option<AsyncSmtpTransport<Tokio1Executor>>>,
}

impl SmtpTransport {
    pub fn new(
        settings: SmtpSettings,
        name: impl Into<String>,
        clock: Option<Arc<dyn Clock>>,
        metrics: Option<Arc<dyn Metrics>>,
    ) -> ArgusResult<Self> {
        settings.validate()?;
        let clk = clock.unwrap_or_else(default_clock);
        let met = metrics.unwrap_or_else(noop_metrics);
        let raw_name = name.into();
        let final_name = if raw_name.is_empty() {
            "smtp".to_owned()
        } else {
            raw_name
        };
        let limiter = ConcurrencyLimiter::new(
            settings.max_connections,
            format!("{final_name}-pool"),
            Some(settings.timeout_seconds),
            Some(clk.clone()),
            Some(met.clone()),
        )?;
        Ok(Self {
            settings,
            name: final_name,
            clock: clk,
            metrics: met,
            limiter,
            mailer: Mutex::new(None),
        })
    }

    fn build_tls_parameters(&self) -> ArgusResult<TlsParameters> {
        let mut builder = TlsParameters::builder(self.settings.host.clone());
        if let Some(ca_path) = &self.settings.ca_file {
            let ca_pem = std::fs::read(ca_path).map_err(|e| {
                ArgusError::configuration(format!("Failed to read SMTP CA file {ca_path:?}: {e}"))
            })?;
            let cert = Certificate::from_pem(&ca_pem).map_err(|e| {
                ArgusError::configuration(format!("Invalid SMTP CA certificate PEM: {e}"))
            })?;
            builder = builder.add_root_certificate(cert);
        }
        if let Some(cert_path) = &self.settings.client_cert {
            let cert_pem = std::fs::read(cert_path).map_err(|e| {
                ArgusError::configuration(format!(
                    "Failed to read SMTP client certificate {cert_path:?}: {e}"
                ))
            })?;
            let key_path = self.settings.client_key.as_deref().unwrap_or(cert_path);
            let key_pem = std::fs::read(key_path).map_err(|e| {
                ArgusError::configuration(format!(
                    "Failed to read SMTP client key {key_path:?}: {e}"
                ))
            })?;
            let identity = Identity::from_pem(&cert_pem, &key_pem).map_err(|e| {
                ArgusError::configuration(format!("Invalid SMTP client identity PEM: {e}"))
            })?;
            builder = builder.identify_with(identity);
        }
        builder.build().map_err(|e| {
            ArgusError::configuration(format!("Failed to build SMTP TLS parameters: {e}"))
        })
    }

    fn build_mailer(&self) -> ArgusResult<AsyncSmtpTransport<Tokio1Executor>> {
        let mut builder =
            AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous(&self.settings.host)
                .port(self.settings.port)
                .timeout(Some(Duration::from_secs_f64(self.settings.timeout_seconds)))
                .pool_config(
                    PoolConfig::new()
                        .max_size(self.settings.max_connections as u32)
                        .idle_timeout(Duration::from_secs_f64(
                            self.settings.max_connection_age_seconds,
                        )),
                );

        if self.settings.use_tls {
            let tls_params = self.build_tls_parameters()?;
            builder = builder.tls(Tls::Wrapper(tls_params));
        } else if self.settings.start_tls {
            let tls_params = self.build_tls_parameters()?;
            builder = builder.tls(Tls::Required(tls_params));
        } else {
            builder = builder.tls(Tls::None);
        }

        if let Some(user) = &self.settings.username {
            let pw = self
                .settings
                .password
                .as_ref()
                .map(|s| s.secret_value().to_owned())
                .unwrap_or_default();
            builder = builder.credentials(Credentials::new(user.clone(), pw));
        }

        Ok(builder.build())
    }

    fn get_or_build_mailer(&self) -> ArgusResult<AsyncSmtpTransport<Tokio1Executor>> {
        let mut guard = self.mailer.lock();
        if let Some(m) = guard.as_ref() {
            return Ok(m.clone());
        }
        let m = self.build_mailer()?;
        *guard = Some(m.clone());
        Ok(m)
    }

    pub async fn start_transport(&self) -> ArgusResult<()> {
        let mailer = self.get_or_build_mailer()?;
        let ok = mailer.test_connection().await.map_err(|e| {
            let code = e.status().map_or(-1, |c| i32::from(u16::from(c)));
            let cls = classify_smtp_reply(code, &e.to_string(), None);
            make_smtp_transport_error(
                format!("SMTP startup probe failed: {e}"),
                &cls,
                &[],
                &[],
                false,
            )
        })?;
        if !ok {
            return Err(ArgusError::external_dependency(
                "SMTP NOOP probe returned false",
            ));
        }
        Ok(())
    }

    pub async fn stop_transport(&self) -> ArgusResult<()> {
        let taken = self.mailer.lock().take();
        if let Some(m) = taken {
            m.shutdown().await;
        }
        Ok(())
    }
}

#[async_trait]
impl Lifecycle for SmtpTransport {
    fn name(&self) -> &str {
        &self.name
    }

    async fn start(&self) -> ArgusResult<()> {
        self.start_transport().await
    }

    async fn stop(&self) -> ArgusResult<()> {
        self.stop_transport().await
    }

    async fn health_check(&self) -> HealthReport {
        let mailer = match self.get_or_build_mailer() {
            Ok(m) => m,
            Err(e) => {
                return HealthReport::new(&self.name, HealthStatus::Unhealthy)
                    .with_detail("error", json!(e.to_string()));
            }
        };
        match mailer.test_connection().await {
            Ok(true) => HealthReport::new(&self.name, HealthStatus::Healthy),
            Ok(false) => HealthReport::new(&self.name, HealthStatus::Unhealthy)
                .with_detail("error", json!("NOOP returned false")),
            Err(e) => HealthReport::new(&self.name, HealthStatus::Unhealthy)
                .with_detail("error", json!(e.to_string())),
        }
    }
}

#[async_trait]
impl MailTransport for SmtpTransport {
    async fn send(
        &self,
        message: &EmailMessageData,
        context: Option<OperationContext>,
    ) -> ArgusResult<String> {
        let ctx = context.or_else(get_current_context);
        if let Some(c) = &ctx {
            c.check_active(&*self.clock)?;
        }

        let mime = build_mime_message(message)?;
        let recipients = message.all_recipients();

        // Build explicit Envelope preserving Bcc recipients while keeping them hidden from headers.
        let sender_addr: Address = message
            .sender
            .address
            .parse()
            .map_err(|e| ArgusError::configuration(format!("Invalid sender address: {e}")))?;
        let rcpt_addrs: Vec<Address> = recipients
            .iter()
            .map(|r| {
                r.parse::<Address>().map_err(|e| {
                    ArgusError::configuration(format!("Invalid recipient address {r:?}: {e}"))
                })
            })
            .collect::<ArgusResult<_>>()?;
        let envelope = Envelope::new(Some(sender_addr), rcpt_addrs)
            .map_err(|e| ArgusError::configuration(format!("Invalid SMTP envelope: {e}")))?;
        let raw_bytes = mime.formatted();

        let _permit = self.limiter.acquire(ctx).await?;
        let mailer = self.get_or_build_mailer()?;
        let resp = mailer.send_raw(&envelope, &raw_bytes).await.map_err(|e| {
            let code = e.status().map_or(-1, |c| i32::from(u16::from(c)));
            let err_str = e.to_string();
            let cls = classify_smtp_reply(code, &err_str, None);
            let suppress_list = if cls.outcome == SmtpOutcome::Suppress && recipients.len() == 1 {
                recipients.clone()
            } else {
                Vec::new()
            };
            make_smtp_transport_error(
                format!("SMTP send failed ({code}): {err_str}"),
                &cls,
                &recipients,
                &suppress_list,
                false,
            )
        })?;

        self.metrics.increment(
            "smtp_sent_total",
            1.0,
            Some(&[("transport", self.name.as_str())]),
        );
        let msg = resp.message().collect::<Vec<_>>().join(" ");
        Ok(format!("{} {}", resp.code(), msg))
    }
}
