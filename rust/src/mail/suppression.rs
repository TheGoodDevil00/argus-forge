use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio_postgres::types::{ToSql, Type};

use crate::core::clock::{Clock, default_clock};
use crate::core::errors::{ArgusError, ArgusResult};
use crate::db::{DatabaseEngine, DbSession, SessionOptions};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SuppressionReason {
    HardBounce,
    Complaint,
    Manual,
}

impl SuppressionReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::HardBounce => "HARD_BOUNCE",
            Self::Complaint => "COMPLAINT",
            Self::Manual => "MANUAL",
        }
    }
}

#[derive(Debug, Clone)]
pub struct SuppressionEntry {
    pub email: String,
    pub reason: SuppressionReason,
    pub detail: Option<String>,
    pub created_at: DateTime<Utc>,
}

pub fn normalize_email(address: &str) -> ArgusResult<String> {
    let cleaned = address.trim().to_ascii_lowercase();
    if cleaned.is_empty() || !cleaned.contains('@') {
        return Err(
            ArgusError::configuration("Invalid email address").with_detail("email", json!(address))
        );
    }
    Ok(cleaned)
}

#[async_trait]
pub trait SuppressionStore: Send + Sync {
    async fn is_suppressed(&self, email: &str) -> ArgusResult<bool>;
    async fn suppress(
        &self,
        email: &str,
        reason: SuppressionReason,
        detail: Option<&str>,
    ) -> ArgusResult<()>;
    async fn unsuppress(&self, email: &str) -> ArgusResult<()>;
}

/// Thread-safe in-memory [`SuppressionStore`] for tests.
pub struct InMemorySuppressionStore {
    clock: Arc<dyn Clock>,
    entries: Mutex<HashMap<String, SuppressionEntry>>,
}

impl InMemorySuppressionStore {
    #[must_use]
    pub fn new(clock: Option<Arc<dyn Clock>>) -> Self {
        Self {
            clock: clock.unwrap_or_else(default_clock),
            entries: Mutex::new(HashMap::new()),
        }
    }
}

#[async_trait]
impl SuppressionStore for InMemorySuppressionStore {
    async fn is_suppressed(&self, email: &str) -> ArgusResult<bool> {
        let norm = normalize_email(email)?;
        Ok(self.entries.lock().contains_key(&norm))
    }

    async fn suppress(
        &self,
        email: &str,
        reason: SuppressionReason,
        detail: Option<&str>,
    ) -> ArgusResult<()> {
        let norm = normalize_email(email)?;
        self.entries.lock().insert(
            norm.clone(),
            SuppressionEntry {
                email: norm,
                reason,
                detail: detail.map(str::to_owned),
                created_at: self.clock.utc_now(),
            },
        );
        Ok(())
    }

    async fn unsuppress(&self, email: &str) -> ArgusResult<()> {
        let norm = normalize_email(email)?;
        self.entries.lock().remove(&norm);
        Ok(())
    }
}

/// PostgreSQL-backed [`SuppressionStore`] using `argus_mail_suppressions`.
pub struct PostgresSuppressionStore {
    engine: Arc<DatabaseEngine>,
    clock: Arc<dyn Clock>,
}

impl PostgresSuppressionStore {
    #[must_use]
    pub fn new(engine: Arc<DatabaseEngine>, clock: Option<Arc<dyn Clock>>) -> Self {
        Self {
            engine,
            clock: clock.unwrap_or_else(default_clock),
        }
    }
}

#[async_trait]
impl SuppressionStore for PostgresSuppressionStore {
    async fn is_suppressed(&self, email: &str) -> ArgusResult<bool> {
        let norm = normalize_email(email)?;
        let mut session = DbSession::acquire(&self.engine).await?;
        let db_tx = session
            .begin(
                SessionOptions {
                    isolation_level: None,
                    read_only: true,
                },
                true,
            )
            .await?;
        let res = db_tx
            .query_opt_typed(
                "SELECT email FROM argus_mail_suppressions WHERE email = $1 LIMIT 1",
                &[(&norm, Type::VARCHAR)],
            )
            .await;
        match res {
            Ok(row_opt) => {
                db_tx.commit().await?;
                Ok(row_opt.is_some())
            }
            Err(err) => {
                let _ = db_tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn suppress(
        &self,
        email: &str,
        reason: SuppressionReason,
        detail: Option<&str>,
    ) -> ArgusResult<()> {
        let norm = normalize_email(email)?;
        let now = self.clock.utc_now();
        let reason_str = reason.as_str();
        let mut session = DbSession::acquire(&self.engine).await?;
        let db_tx = session.begin(SessionOptions::default(), true).await?;
        let res = db_tx
            .execute_typed(
                "INSERT INTO argus_mail_suppressions (email, reason, detail, created_at) VALUES ($1, $2, $3, $4) ON CONFLICT (email) DO UPDATE SET reason = EXCLUDED.reason, detail = EXCLUDED.detail",
                &[
                    (&norm as &(dyn ToSql + Sync), Type::VARCHAR),
                    (&reason_str, Type::VARCHAR),
                    (&detail, Type::TEXT),
                    (&now, Type::TIMESTAMPTZ),
                ],
            )
            .await;
        match res {
            Ok(_) => db_tx.commit().await,
            Err(err) => {
                let _ = db_tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn unsuppress(&self, email: &str) -> ArgusResult<()> {
        let norm = normalize_email(email)?;
        let mut session = DbSession::acquire(&self.engine).await?;
        let db_tx = session.begin(SessionOptions::default(), true).await?;
        let res = db_tx
            .execute_typed(
                "DELETE FROM argus_mail_suppressions WHERE email = $1",
                &[(&norm, Type::VARCHAR)],
            )
            .await;
        match res {
            Ok(_) => db_tx.commit().await,
            Err(err) => {
                let _ = db_tx.rollback().await;
                Err(err)
            }
        }
    }
}
