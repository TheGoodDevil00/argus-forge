use crate::core::errors::ArgusResult;

use super::engine::DatabaseEngine;
use super::locking::acquire_advisory_xact_lock;
use super::session::{DbSession, SessionOptions};

/// Canonical PostgreSQL DDL embedded directly from `spec/schema/*.sql`.
pub const SCHEMA_001_IDEMPOTENCY: &str =
    include_str!("../../../spec/schema/001_idempotency_keys.sql");
pub const SCHEMA_002_OUTBOX: &str = include_str!("../../../spec/schema/002_outbox_events.sql");
pub const SCHEMA_003_CHECKPOINTS: &str =
    include_str!("../../../spec/schema/003_data_checkpoints.sql");
pub const SCHEMA_004_SUPPRESSIONS: &str =
    include_str!("../../../spec/schema/004_mail_suppressions.sql");

pub const CANONICAL_SCHEMA_SQL: &[&str] = &[
    SCHEMA_001_IDEMPOTENCY,
    SCHEMA_002_OUTBOX,
    SCHEMA_003_CHECKPOINTS,
    SCHEMA_004_SUPPRESSIONS,
];

/// Runs a list of SQL migration scripts sequentially inside an advisory-locked transaction
/// (`pg_advisory_xact_lock`), safe behind both direct Postgres and PgBouncer transaction mode.
pub async fn run_sql_migrations(
    engine: &DatabaseEngine,
    statements: &[&str],
    lock_key: Option<&str>,
) -> ArgusResult<()> {
    let key = lock_key.unwrap_or("argus:migrations");
    let mut session = DbSession::acquire(engine).await?;
    let db_tx = session.begin(SessionOptions::default(), true).await?;
    if let Err(err) = acquire_advisory_xact_lock(&db_tx, key).await {
        let _ = db_tx.rollback().await;
        return Err(err);
    }
    for sql in statements {
        if let Err(err) = db_tx.batch_execute(sql).await {
            let _ = db_tx.rollback().await;
            return Err(err);
        }
    }
    db_tx.commit().await
}

/// Provisions all canonical Argus Forge tables (`argus_idempotency_keys`, `argus_outbox_events`,
/// `argus_data_checkpoints`, `argus_mail_suppressions`) from `spec/schema/*.sql`.
pub async fn ensure_canonical_schema(engine: &DatabaseEngine) -> ArgusResult<()> {
    run_sql_migrations(engine, CANONICAL_SCHEMA_SQL, None).await
}
