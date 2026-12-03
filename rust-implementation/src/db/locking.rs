use std::future::Future;

use blake2::digest::consts::U8;
use blake2::{Blake2b, Digest};
use serde_json::json;
use tokio_postgres::types::{ToSql, Type};

use crate::core::errors::{ArgusError, ArgusResult};

use super::engine::ManagedConnection;
use super::session::{DbTx, map_pg_error};

type Blake2b64 = Blake2b<U8>;

/// Returns the SQL `FOR UPDATE` locking modifier clause.
pub fn for_update_clause(skip_locked: bool, nowait: bool) -> ArgusResult<&'static str> {
    if skip_locked && nowait {
        return Err(ArgusError::configuration(
            "skip_locked and nowait cannot both be True",
        ));
    }
    if skip_locked {
        Ok("FOR UPDATE SKIP LOCKED")
    } else if nowait {
        Ok("FOR UPDATE NOWAIT")
    } else {
        Ok("FOR UPDATE")
    }
}

/// Computes a deterministic signed 64-bit PostgreSQL advisory lock ID from `key` using `BLAKE2b-64`.
pub fn advisory_lock_id(key: &str) -> ArgusResult<i64> {
    if key.is_empty() {
        return Err(ArgusError::configuration(
            "Advisory lock key must be non-empty",
        ));
    }
    let digest = Blake2b64::digest(key.as_bytes());
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&digest[..8]);
    Ok(i64::from_be_bytes(bytes))
}

/// Acquires a transaction-scoped PostgreSQL advisory lock (`pg_advisory_xact_lock`), safe behind PgBouncer transaction mode.
pub async fn acquire_advisory_xact_lock(tx: &DbTx<'_>, key: &str) -> ArgusResult<()> {
    let lock_id = advisory_lock_id(key)?;
    tx.query_typed(
        "SELECT pg_advisory_xact_lock($1)",
        &[(&lock_id, Type::INT8)],
    )
    .await?;
    Ok(())
}

/// Attempts to acquire a transaction-scoped advisory lock without blocking.
pub async fn try_advisory_xact_lock(tx: &DbTx<'_>, key: &str) -> ArgusResult<bool> {
    let lock_id = advisory_lock_id(key)?;
    let row = tx
        .query_one_typed(
            "SELECT pg_try_advisory_xact_lock($1)",
            &[(&lock_id, Type::INT8)],
        )
        .await?;
    Ok(row.get(0))
}

/// Executes `fn_op` while holding a session-level PostgreSQL advisory lock (`pg_advisory_lock`).
/// Note: session-level locks require direct Postgres or PgBouncer session mode.
pub async fn advisory_session_lock<F, Fut, T>(
    conn: &ManagedConnection,
    key: &str,
    fn_op: F,
) -> ArgusResult<T>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = ArgusResult<T>>,
{
    let lock_id = advisory_lock_id(key)?;
    conn.client()
        .query_typed("SELECT pg_advisory_lock($1)", &[(&lock_id, Type::INT8)])
        .await
        .map_err(map_pg_error)?;
    let res = fn_op().await;
    let _ = conn
        .client()
        .query_typed("SELECT pg_advisory_unlock($1)", &[(&lock_id, Type::INT8)])
        .await;
    res
}

/// Performs an optimistic compare-and-swap update (`WHERE pk = $pk AND version = $expected`),
/// raising `ConflictError` if zero rows were updated.
#[allow(clippy::too_many_arguments)]
pub async fn optimistic_update(
    tx: &DbTx<'_>,
    table: &str,
    pk_column: &str,
    pk_value: (&(dyn ToSql + Sync), Type),
    version_column: &str,
    expected_version: i64,
    set_columns: &[(&str, &(dyn ToSql + Sync), Type)],
) -> ArgusResult<i64> {
    let next_version = expected_version + 1;
    let mut set_clauses = Vec::with_capacity(set_columns.len() + 1);
    let mut params: Vec<(&(dyn ToSql + Sync), Type)> = Vec::with_capacity(set_columns.len() + 3);

    for (idx, (col, val, ty)) in set_columns.iter().enumerate() {
        set_clauses.push(format!("{col} = ${}", idx + 1));
        params.push((*val, ty.clone()));
    }
    let ver_param_idx = params.len() + 1;
    set_clauses.push(format!("{version_column} = ${ver_param_idx}"));
    params.push((&next_version, Type::INT8));

    let pk_param_idx = params.len() + 1;
    params.push(pk_value);

    let exp_param_idx = params.len() + 1;
    params.push((&expected_version, Type::INT8));

    let sql = format!(
        "UPDATE {table} SET {} WHERE {pk_column} = ${pk_param_idx} AND {version_column} = ${exp_param_idx}",
        set_clauses.join(", ")
    );
    let affected = tx.execute_counting_typed(&sql, &params).await?;
    if affected == 0 {
        return Err(ArgusError::conflict(format!(
            "Optimistic lock conflict on {table} at version {expected_version}"
        ))
        .with_detail("table", json!(table))
        .with_detail("expected_version", json!(expected_version)));
    }
    Ok(next_version)
}
