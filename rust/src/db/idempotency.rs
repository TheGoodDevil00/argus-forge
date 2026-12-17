use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio_postgres::Row;
use tokio_postgres::types::{ToSql, Type};

use crate::core::clock::{Clock, default_clock};
use crate::core::errors::{ArgusError, ArgusResult};
use crate::core::metrics::{Metrics, noop_metrics};
use crate::core::{AcquireOutcome, IdempotencyRecord, IdempotencyStatus, IdempotencyStore};

use super::engine::DatabaseEngine;
use super::session::{DbSession, DbTx, IsolationLevel, SessionOptions, TxFuture, map_pg_error};

/// Stored PostgreSQL idempotency record matching `spec/schema/001_idempotency_keys.sql`.
#[derive(Debug, Clone)]
pub struct PgIdempotencyRecord {
    pub key: String,
    pub request_hash: String,
    pub status: String,
    pub response_payload: Option<Value>,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

/// Result of [`PostgresIdempotencyStore::try_acquire`].
#[derive(Debug, Clone)]
pub struct PgAcquireOutcome {
    pub acquired: bool,
    pub record: Option<PgIdempotencyRecord>,
}

fn write_canonical_json(value: &Value, buf: &mut Vec<u8>) -> ArgusResult<()> {
    match value {
        Value::Null => buf.extend_from_slice(b"null"),
        Value::Bool(b) => buf.extend_from_slice(if *b { b"true" } else { b"false" }),
        Value::Number(n) => {
            let s = n.to_string();
            if s == "NaN" || s.contains("inf") || s.contains("Inf") {
                return Err(ArgusError::configuration(
                    "Idempotency payload must be canonical JSON serializable",
                ));
            }
            buf.extend_from_slice(s.as_bytes());
        }
        Value::String(s) => serde_json::to_writer(&mut *buf, s).map_err(|_| {
            ArgusError::configuration("Idempotency payload must be canonical JSON serializable")
        })?,
        Value::Array(items) => {
            buf.push(b'[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    buf.push(b',');
                }
                write_canonical_json(item, buf)?;
            }
            buf.push(b']');
        }
        Value::Object(map) => {
            let mut prev: Option<&str> = None;
            let mut sorted = true;
            for k in map.keys() {
                if let Some(p) = prev
                    && p > k.as_str()
                {
                    sorted = false;
                    break;
                }
                prev = Some(k.as_str());
            }
            buf.push(b'{');
            if sorted {
                for (idx, (k, v)) in map.iter().enumerate() {
                    if idx > 0 {
                        buf.push(b',');
                    }
                    serde_json::to_writer(&mut *buf, k).map_err(|_| {
                        ArgusError::configuration(
                            "Idempotency payload must be canonical JSON serializable",
                        )
                    })?;
                    buf.push(b':');
                    write_canonical_json(v, buf)?;
                }
            } else {
                let mut entries: Vec<(&String, &Value)> = map.iter().collect();
                entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
                for (idx, (k, v)) in entries.into_iter().enumerate() {
                    if idx > 0 {
                        buf.push(b',');
                    }
                    serde_json::to_writer(&mut *buf, k).map_err(|_| {
                        ArgusError::configuration(
                            "Idempotency payload must be canonical JSON serializable",
                        )
                    })?;
                    buf.push(b':');
                    write_canonical_json(v, buf)?;
                }
            }
            buf.push(b'}');
        }
    }
    Ok(())
}

pub(crate) fn canonical_request_hash(payload: &Value) -> ArgusResult<String> {
    let mut buf = Vec::with_capacity(128);
    write_canonical_json(payload, &mut buf)?;
    Ok(hex::encode(Sha256::digest(&buf)))
}

fn serialize_response_json(payload: &Value) -> ArgusResult<String> {
    let mut buf = Vec::with_capacity(128);
    write_canonical_json(payload, &mut buf)?;
    String::from_utf8(buf).map_err(|_| {
        ArgusError::configuration("Idempotency response_payload must be valid UTF-8 JSON")
    })
}

const ACQUIRE_OR_GET_SQL: &str = r#"
WITH upsert AS (
    INSERT INTO argus_idempotency_keys (key, request_hash, status, response_json, created_at, expires_at)
    VALUES ($1, $2, 'IN_PROGRESS', NULL, $3, $4)
    ON CONFLICT (key) DO UPDATE
    SET request_hash = EXCLUDED.request_hash,
        status = EXCLUDED.status,
        response_json = NULL,
        created_at = EXCLUDED.created_at,
        expires_at = EXCLUDED.expires_at
    WHERE argus_idempotency_keys.expires_at <= $3
    RETURNING true AS acquired, key, request_hash, status, response_json, created_at, expires_at
)
SELECT acquired, key, request_hash, status, response_json, created_at, expires_at FROM upsert
UNION ALL
SELECT false AS acquired, key, request_hash, status, response_json, created_at, expires_at
FROM argus_idempotency_keys
WHERE key = $1 AND NOT EXISTS (SELECT 1 FROM upsert)
"#;

const ACQUIRE_OR_GET_DB_CLOCK_SQL: &str = r#"
WITH clock_bounds AS (
    SELECT clock_timestamp() AS now_ts
),
upsert AS (
    INSERT INTO argus_idempotency_keys (key, request_hash, status, response_json, created_at, expires_at)
    SELECT $1, $2, 'IN_PROGRESS', NULL, cb.now_ts, cb.now_ts + make_interval(secs => $3)
    FROM clock_bounds cb
    ON CONFLICT (key) DO UPDATE
    SET request_hash = EXCLUDED.request_hash,
        status = EXCLUDED.status,
        response_json = NULL,
        created_at = EXCLUDED.created_at,
        expires_at = EXCLUDED.expires_at
    WHERE argus_idempotency_keys.expires_at <= (SELECT now_ts FROM clock_bounds)
    RETURNING true AS acquired, key, request_hash, status, response_json, created_at, expires_at
)
SELECT acquired, key, request_hash, status, response_json, created_at, expires_at FROM upsert
UNION ALL
SELECT false AS acquired, key, request_hash, status, response_json, created_at, expires_at
FROM argus_idempotency_keys
WHERE key = $1 AND NOT EXISTS (SELECT 1 FROM upsert)
"#;

const SELECT_KEY_SQL: &str = r#"
SELECT key, request_hash, status, response_json, created_at, expires_at
FROM argus_idempotency_keys
WHERE key = $1
"#;

const COMPLETE_SQL: &str = r#"
UPDATE argus_idempotency_keys
SET status = 'COMPLETED', response_json = $1
WHERE key = $2 AND request_hash = $3 AND status = 'IN_PROGRESS'
"#;

const RELEASE_SQL: &str = r#"
DELETE FROM argus_idempotency_keys
WHERE key = $1 AND request_hash = $2 AND status = 'IN_PROGRESS'
"#;

fn row_to_record(row: &Row, offset: usize) -> ArgusResult<PgIdempotencyRecord> {
    let raw_json: Option<String> = row.get(offset + 3);
    let response_payload = match raw_json {
        Some(s) => Some(serde_json::from_str::<Value>(&s).map_err(|e| {
            ArgusError::configuration(format!("Failed to decode stored idempotency response: {e}"))
        })?),
        None => None,
    };
    Ok(PgIdempotencyRecord {
        key: row.get(offset),
        request_hash: row.get(offset + 1),
        status: row.get(offset + 2),
        response_payload,
        created_at: row.get(offset + 4),
        expires_at: row.get(offset + 5),
    })
}

enum AcquireClock {
    App {
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    },
    Db {
        ttl_seconds: f64,
    },
}

async fn acquire_in_tx(
    db_tx: &DbTx<'_>,
    timeout_sql: Option<&str>,
    key: &str,
    request_hash: &str,
    clock_mode: AcquireClock,
    can_reselect: bool,
) -> ArgusResult<Option<PgAcquireOutcome>> {
    let rows = match &clock_mode {
        AcquireClock::App { now, expires_at } => {
            let params: [(&(dyn ToSql + Sync), Type); 4] = [
                (&key, Type::VARCHAR),
                (&request_hash, Type::VARCHAR),
                (now, Type::TIMESTAMPTZ),
                (expires_at, Type::TIMESTAMPTZ),
            ];
            if let Some(t_sql) = timeout_sql {
                if db_tx.disable_prepared_statements {
                    let (t_res, q_res) = tokio::join!(
                        db_tx.tx.client().batch_execute(t_sql),
                        db_tx.tx.client().query_typed(ACQUIRE_OR_GET_SQL, &params)
                    );
                    t_res.map_err(map_pg_error)?;
                    q_res.map_err(map_pg_error)?
                } else {
                    db_tx.batch_execute(t_sql).await?;
                    db_tx.query_typed(ACQUIRE_OR_GET_SQL, &params).await?
                }
            } else {
                db_tx.query_typed(ACQUIRE_OR_GET_SQL, &params).await?
            }
        }
        AcquireClock::Db { ttl_seconds } => {
            let params: [(&(dyn ToSql + Sync), Type); 3] = [
                (&key, Type::VARCHAR),
                (&request_hash, Type::VARCHAR),
                (ttl_seconds, Type::FLOAT8),
            ];
            if let Some(t_sql) = timeout_sql {
                if db_tx.disable_prepared_statements {
                    let (t_res, q_res) = tokio::join!(
                        db_tx.tx.client().batch_execute(t_sql),
                        db_tx
                            .tx
                            .client()
                            .query_typed(ACQUIRE_OR_GET_DB_CLOCK_SQL, &params)
                    );
                    t_res.map_err(map_pg_error)?;
                    q_res.map_err(map_pg_error)?
                } else {
                    db_tx.batch_execute(t_sql).await?;
                    db_tx
                        .query_typed(ACQUIRE_OR_GET_DB_CLOCK_SQL, &params)
                        .await?
                }
            } else {
                db_tx
                    .query_typed(ACQUIRE_OR_GET_DB_CLOCK_SQL, &params)
                    .await?
            }
        }
    };

    if let Some(row) = rows.first() {
        let acquired: bool = row.get(0);
        let rec = row_to_record(row, 1)?;
        return Ok(Some(PgAcquireOutcome {
            acquired,
            record: Some(rec),
        }));
    }

    if !can_reselect {
        return Ok(None);
    }

    // Under READ COMMITTED, re-read immediately inside the same session after peer commit.
    let fb_rows = db_tx
        .query_typed(SELECT_KEY_SQL, &[(&key, Type::VARCHAR)])
        .await?;
    if let Some(fb) = fb_rows.first() {
        let rec = row_to_record(fb, 0)?;
        return Ok(Some(PgAcquireOutcome {
            acquired: false,
            record: Some(rec),
        }));
    }
    Ok(None)
}

/// PostgreSQL-backed idempotency store implementing single-CTE acquire and inline expired-key reclamation.
pub struct PostgresIdempotencyStore {
    engine: Arc<DatabaseEngine>,
    clock: Arc<dyn Clock>,
    use_db_clock: bool,
}

impl PostgresIdempotencyStore {
    #[must_use]
    pub fn new(engine: Arc<DatabaseEngine>, clock: Option<Arc<dyn Clock>>) -> Self {
        let use_db_clock = clock.is_none();
        Self {
            engine,
            clock: clock.unwrap_or_else(default_clock),
            use_db_clock,
        }
    }

    pub async fn try_acquire(
        &self,
        key: &str,
        request_hash: &str,
        ttl_seconds: f64,
    ) -> ArgusResult<PgAcquireOutcome> {
        if key.is_empty() {
            return Err(ArgusError::configuration(
                "Idempotency key must be non-empty",
            ));
        }
        if !ttl_seconds.is_finite() || ttl_seconds <= 0.0 {
            return Err(
                ArgusError::configuration("ttl_seconds must be a finite number > 0")
                    .with_detail("ttl_seconds", json!(ttl_seconds)),
            );
        }
        let ttl_ns = (ttl_seconds * 1_000_000_000.0).round() as i64;
        for _ in 0..5 {
            let clock_mode = if self.use_db_clock {
                AcquireClock::Db { ttl_seconds }
            } else {
                let now = self.clock.utc_now();
                AcquireClock::App {
                    now,
                    expires_at: now + ChronoDuration::nanoseconds(ttl_ns),
                }
            };
            let mut session = DbSession::acquire(&self.engine).await?;
            let db_tx = session.begin(SessionOptions::default(), false).await?;
            let res = acquire_in_tx(
                &db_tx,
                self.engine.pgbouncer_timeout_sql(),
                key,
                request_hash,
                clock_mode,
                true,
            )
            .await;
            match res {
                Ok(Some(out)) => {
                    db_tx.commit().await?;
                    return Ok(out);
                }
                Ok(None) => {
                    db_tx.commit().await?;
                }
                Err(err) => {
                    let _ = db_tx.rollback().await;
                    return Err(err);
                }
            }
        }
        Err(
            ArgusError::conflict("Unable to acquire idempotency key after concurrent contention")
                .with_detail("key", json!(key)),
        )
    }

    pub async fn complete(
        &self,
        key: &str,
        request_hash: &str,
        response_payload: &Value,
    ) -> ArgusResult<()> {
        let encoded = serialize_response_json(response_payload)?;
        let mut session = DbSession::acquire(&self.engine).await?;
        let db_tx = session.begin(SessionOptions::default(), true).await?;
        let res = db_tx
            .execute_typed(
                COMPLETE_SQL,
                &[
                    (&encoded as &(dyn ToSql + Sync), Type::TEXT),
                    (&key, Type::VARCHAR),
                    (&request_hash, Type::VARCHAR),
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

    pub async fn release(&self, key: &str, request_hash: &str) -> ArgusResult<()> {
        let mut session = DbSession::acquire(&self.engine).await?;
        let db_tx = session.begin(SessionOptions::default(), true).await?;
        let res = db_tx
            .execute_typed(
                RELEASE_SQL,
                &[
                    (&key as &(dyn ToSql + Sync), Type::VARCHAR),
                    (&request_hash, Type::VARCHAR),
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

    /// Deletes up to `batch_size` expired keys out-of-band.
    pub async fn cleanup_expired(&self, batch_size: i64) -> ArgusResult<u64> {
        if batch_size < 1 {
            return Err(ArgusError::configuration("batch_size must be >= 1")
                .with_detail("batch_size", json!(batch_size)));
        }
        let mut session = DbSession::acquire(&self.engine).await?;
        let db_tx = session.begin(SessionOptions::default(), true).await?;
        let res = if self.use_db_clock {
            db_tx
                .execute_counting_typed(
                    "DELETE FROM argus_idempotency_keys WHERE key IN (SELECT key FROM argus_idempotency_keys WHERE expires_at <= clock_timestamp() LIMIT $1)",
                    &[(&batch_size, Type::INT8)],
                )
                .await
        } else {
            let now = self.clock.utc_now();
            db_tx
                .execute_counting_typed(
                    "DELETE FROM argus_idempotency_keys WHERE key IN (SELECT key FROM argus_idempotency_keys WHERE expires_at <= $1 LIMIT $2)",
                    &[(&now as &(dyn ToSql + Sync), Type::TIMESTAMPTZ), (&batch_size, Type::INT8)],
                )
                .await
        };
        match res {
            Ok(cnt) => {
                db_tx.commit().await?;
                Ok(cnt)
            }
            Err(err) => {
                let _ = db_tx.rollback().await;
                Err(err)
            }
        }
    }
}

#[async_trait]
impl IdempotencyStore for PostgresIdempotencyStore {
    async fn try_acquire(
        &self,
        key: &str,
        request_hash: &str,
        ttl_seconds: f64,
    ) -> ArgusResult<AcquireOutcome> {
        let out =
            PostgresIdempotencyStore::try_acquire(self, key, request_hash, ttl_seconds).await?;
        let record = out.record.map(|r| {
            let status =
                IdempotencyStatus::parse(&r.status).unwrap_or(IdempotencyStatus::InProgress);
            IdempotencyRecord {
                key: r.key,
                request_hash: r.request_hash,
                status,
                response_payload: r.response_payload,
                created_at: r.created_at,
                expires_at: r.expires_at,
            }
        });
        Ok(AcquireOutcome {
            acquired: out.acquired,
            record,
        })
    }

    async fn complete(
        &self,
        key: &str,
        request_hash: &str,
        response_payload: Value,
    ) -> ArgusResult<()> {
        PostgresIdempotencyStore::complete(self, key, request_hash, &response_payload).await
    }

    async fn release(&self, key: &str, request_hash: &str) -> ArgusResult<()> {
        PostgresIdempotencyStore::release(self, key, request_hash).await
    }
}

/// Executes pure-DB + outbox mutations inside a single atomic transaction guarded by Postgres idempotency.
/// Do NOT perform external HTTP/SMTP/RPC network I/O inside `fn_op`.
#[allow(clippy::too_many_arguments)]
pub async fn execute_idempotent_tx<F>(
    engine: &DatabaseEngine,
    key: &str,
    request_payload: &Value,
    ttl_seconds: Option<f64>,
    isolation_level: Option<IsolationLevel>,
    clock: Option<Arc<dyn Clock>>,
    metrics: Option<Arc<dyn Metrics>>,
    mut fn_op: F,
) -> ArgusResult<Value>
where
    F: for<'tx, 'conn> FnMut(&'tx mut DbTx<'conn>) -> TxFuture<'tx, Value> + Send,
{
    if key.is_empty() {
        return Err(ArgusError::configuration(
            "Idempotency key must be non-empty",
        ));
    }
    let ttl = ttl_seconds.unwrap_or(86_400.0);
    if !ttl.is_finite() || ttl <= 0.0 {
        return Err(
            ArgusError::configuration("ttl_seconds must be a finite number > 0")
                .with_detail("ttl_seconds", json!(ttl)),
        );
    }

    let use_db_clock = clock.is_none();
    let clk = clock.unwrap_or_else(default_clock);
    let met = metrics.unwrap_or_else(noop_metrics);
    let req_hash = canonical_request_hash(request_payload)?;
    let can_reselect = matches!(isolation_level, None | Some(IsolationLevel::ReadCommitted));
    let ttl_ns = (ttl * 1_000_000_000.0).round() as i64;
    let opts = SessionOptions {
        isolation_level,
        read_only: false,
    };

    for _ in 0..5 {
        let clock_mode = if use_db_clock {
            AcquireClock::Db { ttl_seconds: ttl }
        } else {
            let now = clk.utc_now();
            AcquireClock::App {
                now,
                expires_at: now + ChronoDuration::nanoseconds(ttl_ns),
            }
        };
        let mut session = DbSession::acquire(engine).await?;
        let mut db_tx = session.begin(opts, false).await?;

        let outcome = match acquire_in_tx(
            &db_tx,
            engine.pgbouncer_timeout_sql(),
            key,
            &req_hash,
            clock_mode,
            can_reselect,
        )
        .await
        {
            Ok(out) => out,
            Err(err) => {
                let _ = db_tx.rollback().await;
                return Err(err);
            }
        };

        let Some(out) = outcome else {
            db_tx.commit().await?;
            continue;
        };

        if !out.acquired {
            let rec = match out.record {
                Some(r) => r,
                None => {
                    let _ = db_tx.rollback().await;
                    return Err(ArgusError::unknown(
                        "Idempotency acquire returned no record",
                    ));
                }
            };
            if rec.request_hash != req_hash {
                let _ = db_tx.rollback().await;
                met.increment("idempotency_conflict_total", 1.0, None);
                return Err(ArgusError::idempotency_conflict(format!(
                    "Idempotency key {key:?} already used with a different payload"
                ))
                .with_detail("key", json!(key)));
            }
            if rec.status == "IN_PROGRESS" {
                let _ = db_tx.rollback().await;
                return Err(ArgusError::conflict(format!(
                    "Request for idempotency key {key:?} is still in progress"
                ))
                .with_detail("key", json!(key)));
            }
            db_tx.commit().await?;
            met.increment("idempotency_replayed_total", 1.0, None);
            return Ok(rec.response_payload.unwrap_or(Value::Null));
        }

        let val = match fn_op(&mut db_tx).await {
            Ok(v) => v,
            Err(err) => {
                let _ = db_tx.rollback().await;
                return Err(err);
            }
        };
        let encoded = match serialize_response_json(&val) {
            Ok(s) => s,
            Err(err) => {
                let _ = db_tx.rollback().await;
                return Err(err);
            }
        };
        if let Err(err) = db_tx
            .execute_typed(
                COMPLETE_SQL,
                &[
                    (&encoded as &(dyn ToSql + Sync), Type::TEXT),
                    (&key, Type::VARCHAR),
                    (&req_hash, Type::VARCHAR),
                ],
            )
            .await
        {
            let _ = db_tx.rollback().await;
            return Err(err);
        }
        db_tx.commit().await?;
        met.increment("idempotency_executed_total", 1.0, None);
        return Ok(val);
    }

    Err(
        ArgusError::conflict("Unable to acquire idempotency key after concurrent contention")
            .with_detail("key", json!(key)),
    )
}
