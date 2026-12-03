use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use parking_lot::Mutex;
use serde_json::Value;
use tokio_postgres::types::Type;

use crate::core::clock::{Clock, default_clock};
use crate::core::errors::{ArgusError, ArgusResult};
use crate::db::{DatabaseEngine, DbSession, SessionOptions};

/// Resumable pipeline checkpoint record matching `spec/schema/003_data_checkpoints.sql`.
#[derive(Debug, Clone, PartialEq)]
pub struct Checkpoint {
    pub job_name: String,
    pub cursor: Value,
    pub updated_at: DateTime<Utc>,
}

#[async_trait]
pub trait CheckpointStore: Send + Sync {
    async fn load(&self, job_name: &str) -> ArgusResult<Option<Checkpoint>>;
    async fn save(&self, job_name: &str, cursor: Value) -> ArgusResult<Checkpoint>;
    async fn clear(&self, job_name: &str) -> ArgusResult<()>;
}

/// Thread-safe in-memory [`CheckpointStore`] for testing.
pub struct InMemoryCheckpointStore {
    clock: Arc<dyn Clock>,
    data: Mutex<HashMap<String, Checkpoint>>,
}

impl InMemoryCheckpointStore {
    #[must_use]
    pub fn new(clock: Option<Arc<dyn Clock>>) -> Self {
        Self {
            clock: clock.unwrap_or_else(default_clock),
            data: Mutex::new(HashMap::new()),
        }
    }
}

#[async_trait]
impl CheckpointStore for InMemoryCheckpointStore {
    async fn load(&self, job_name: &str) -> ArgusResult<Option<Checkpoint>> {
        if job_name.is_empty() {
            return Err(ArgusError::configuration("job_name must be non-empty"));
        }
        Ok(self.data.lock().get(job_name).cloned())
    }

    async fn save(&self, job_name: &str, cursor: Value) -> ArgusResult<Checkpoint> {
        if job_name.is_empty() {
            return Err(ArgusError::configuration("job_name must be non-empty"));
        }
        let cp = Checkpoint {
            job_name: job_name.to_owned(),
            cursor,
            updated_at: self.clock.utc_now(),
        };
        self.data.lock().insert(job_name.to_owned(), cp.clone());
        Ok(cp)
    }

    async fn clear(&self, job_name: &str) -> ArgusResult<()> {
        if job_name.is_empty() {
            return Err(ArgusError::configuration("job_name must be non-empty"));
        }
        self.data.lock().remove(job_name);
        Ok(())
    }
}

/// PostgreSQL-backed [`CheckpointStore`] using `argus_data_checkpoints`.
pub struct PostgresCheckpointStore {
    engine: Arc<DatabaseEngine>,
    clock: Arc<dyn Clock>,
}

impl PostgresCheckpointStore {
    #[must_use]
    pub fn new(engine: Arc<DatabaseEngine>, clock: Option<Arc<dyn Clock>>) -> Self {
        Self {
            engine,
            clock: clock.unwrap_or_else(default_clock),
        }
    }
}

#[async_trait]
impl CheckpointStore for PostgresCheckpointStore {
    async fn load(&self, job_name: &str) -> ArgusResult<Option<Checkpoint>> {
        if job_name.is_empty() {
            return Err(ArgusError::configuration("job_name must be non-empty"));
        }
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
        let row_opt = match db_tx
            .query_opt_typed(
                "SELECT job_name, cursor_json, updated_at FROM argus_data_checkpoints WHERE job_name = $1",
                &[(&job_name, Type::VARCHAR)],
            )
            .await
        {
            Ok(r) => r,
            Err(err) => {
                let _ = db_tx.rollback().await;
                return Err(err);
            }
        };
        db_tx.commit().await?;
        let Some(row) = row_opt else {
            return Ok(None);
        };
        let raw_json: String = row.get(1);
        let cursor: Value = serde_json::from_str(&raw_json).map_err(|e| {
            ArgusError::configuration(format!("Invalid checkpoint cursor JSON: {e}"))
        })?;
        Ok(Some(Checkpoint {
            job_name: row.get(0),
            cursor,
            updated_at: row.get(2),
        }))
    }

    async fn save(&self, job_name: &str, cursor: Value) -> ArgusResult<Checkpoint> {
        if job_name.is_empty() {
            return Err(ArgusError::configuration("job_name must be non-empty"));
        }
        let now = self.clock.utc_now();
        let encoded = serde_json::to_string(&cursor).map_err(|e| {
            ArgusError::configuration(format!("Failed to serialize checkpoint cursor: {e}"))
        })?;
        let mut session = DbSession::acquire(&self.engine).await?;
        let db_tx = session.begin(SessionOptions::default(), true).await?;
        if let Err(err) = db_tx
            .execute_typed(
                "INSERT INTO argus_data_checkpoints (job_name, cursor_json, updated_at) VALUES ($1, $2, $3) ON CONFLICT (job_name) DO UPDATE SET cursor_json = EXCLUDED.cursor_json, updated_at = EXCLUDED.updated_at",
                &[
                    (&job_name as &(dyn tokio_postgres::types::ToSql + Sync), Type::VARCHAR),
                    (&encoded, Type::TEXT),
                    (&now, Type::TIMESTAMPTZ),
                ],
            )
            .await
        {
            let _ = db_tx.rollback().await;
            return Err(err);
        }
        db_tx.commit().await?;
        Ok(Checkpoint {
            job_name: job_name.to_owned(),
            cursor,
            updated_at: now,
        })
    }

    async fn clear(&self, job_name: &str) -> ArgusResult<()> {
        if job_name.is_empty() {
            return Err(ArgusError::configuration("job_name must be non-empty"));
        }
        let mut session = DbSession::acquire(&self.engine).await?;
        let db_tx = session.begin(SessionOptions::default(), true).await?;
        if let Err(err) = db_tx
            .execute_typed(
                "DELETE FROM argus_data_checkpoints WHERE job_name = $1",
                &[(&job_name, Type::VARCHAR)],
            )
            .await
        {
            let _ = db_tx.rollback().await;
            return Err(err);
        }
        db_tx.commit().await
    }
}
