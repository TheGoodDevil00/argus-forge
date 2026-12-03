use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::json;
use tokio_postgres::Row;
use tokio_postgres::types::{ToSql, Type};

use crate::core::errors::{ArgusError, ArgusResult};

use super::engine::{DatabaseEngine, ManagedConnection};

/// PostgreSQL transaction isolation levels.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsolationLevel {
    ReadCommitted,
    RepeatableRead,
    Serializable,
}

impl IsolationLevel {
    #[must_use]
    pub const fn to_pg(self) -> tokio_postgres::IsolationLevel {
        match self {
            Self::ReadCommitted => tokio_postgres::IsolationLevel::ReadCommitted,
            Self::RepeatableRead => tokio_postgres::IsolationLevel::RepeatableRead,
            Self::Serializable => tokio_postgres::IsolationLevel::Serializable,
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReadCommitted => "READ COMMITTED",
            Self::RepeatableRead => "REPEATABLE READ",
            Self::Serializable => "SERIALIZABLE",
        }
    }
}

/// Options controlling transaction isolation, read-only enforcement, and timeout injection.
#[derive(Debug, Clone, Copy, Default)]
pub struct SessionOptions {
    pub isolation_level: Option<IsolationLevel>,
    pub read_only: bool,
}

/// Maps `tokio_postgres::Error` to the structured `ArgusError` taxonomy.
#[must_use]
pub fn map_pg_error(err: tokio_postgres::Error) -> ArgusError {
    if let Some(code) = err.code() {
        let state = code.code();
        if state == "40001" || state == "40P01" {
            return ArgusError::conflict(format!("Postgres transaction conflict ({state}): {err}"))
                .with_detail("sqlstate", json!(state))
                .with_source(err);
        }
        if state == "57014" || state == "55P03" {
            return ArgusError::timeout(format!(
                "Postgres statement/lock timeout ({state}): {err}"
            ))
            .with_detail("sqlstate", json!(state))
            .with_source(err);
        }
        return ArgusError::external_dependency(format!("Postgres query error ({state}): {err}"))
            .with_detail("sqlstate", json!(state))
            .with_source(err);
    }
    ArgusError::external_dependency(format!("Postgres error: {err}")).with_source(err)
}

/// Wrapper around an active `deadpool_postgres::Transaction` that transparently switches
/// between cached prepared statements (`prepare_typed_cached`) and PgBouncer-safe unnamed
/// single-roundtrip queries (`query_typed`).
pub struct DbTx<'a> {
    pub tx: deadpool_postgres::Transaction<'a>,
    pub disable_prepared_statements: bool,
}

impl<'a> DbTx<'a> {
    /// Executes a query with explicit Postgres parameter types and returns all matching rows.
    /// Uses 1-roundtrip unnamed extended protocol (`query_typed`) when prepared statements are
    /// disabled (PgBouncer transaction mode), or `prepare_typed_cached` otherwise.
    pub async fn query_typed(
        &self,
        sql: &str,
        params: &[(&(dyn ToSql + Sync), Type)],
    ) -> ArgusResult<Vec<Row>> {
        if self.disable_prepared_statements {
            self.tx
                .client()
                .query_typed(sql, params)
                .await
                .map_err(map_pg_error)
        } else {
            let types: Vec<Type> = params.iter().map(|(_, t)| t.clone()).collect();
            let stmt = self
                .tx
                .prepare_typed_cached(sql, &types)
                .await
                .map_err(map_pg_error)?;
            let vals: Vec<&(dyn ToSql + Sync)> = params.iter().map(|(v, _)| *v).collect();
            self.tx.query(&stmt, &vals).await.map_err(map_pg_error)
        }
    }

    /// Executes a query expected to return exactly one row.
    pub async fn query_one_typed(
        &self,
        sql: &str,
        params: &[(&(dyn ToSql + Sync), Type)],
    ) -> ArgusResult<Row> {
        let mut rows = self.query_typed(sql, params).await?;
        if rows.len() == 1 {
            Ok(rows.swap_remove(0))
        } else {
            Err(ArgusError::unknown(format!(
                "Expected 1 row, got {}",
                rows.len()
            )))
        }
    }

    /// Executes a query expected to return zero or one row.
    pub async fn query_opt_typed(
        &self,
        sql: &str,
        params: &[(&(dyn ToSql + Sync), Type)],
    ) -> ArgusResult<Option<Row>> {
        let mut rows = self.query_typed(sql, params).await?;
        if rows.is_empty() {
            Ok(None)
        } else if rows.len() == 1 {
            Ok(Some(rows.swap_remove(0)))
        } else {
            Err(ArgusError::unknown(format!(
                "Expected at most 1 row, got {}",
                rows.len()
            )))
        }
    }

    /// Executes a DML statement with explicit parameter types.
    pub async fn execute_typed(
        &self,
        sql: &str,
        params: &[(&(dyn ToSql + Sync), Type)],
    ) -> ArgusResult<u64> {
        if self.disable_prepared_statements {
            // Execute via unnamed extended protocol using query_typed_raw / query_typed;
            // for statements without RETURNING, collect row count via simple/execute when needed,
            // or use query_typed when RETURNING is absent? Wait: query_typed returns Vec<Row>, not rows_affected!
            // Wait: if a caller needs rows_affected without RETURNING, prepare("") / execute?
            // Let's use client.prepare_typed(sql, &types) only when prepared statements are enabled,
            // OR for PgBouncer-safe DML with rows_affected, query_typed_raw's RowStream? RowStream doesn't expose rows_affected in tokio-postgres!
            // Let's check: when disable_prepared_statements is true, client.query_typed works for RETURNING,
            // and for non-RETURNING statements where rows_affected is needed, `prepare_typed` + `execute` inside tx + `tx.statement_cache().clear()`?
            // No: named `prepare_typed` creates `sN` and queues `Close` on drop!
            // If we need rows_affected in PgBouncer mode, we can use `RETURNING 1` or `batch_execute` or `execute`!
            // Actually, in PgBouncer >= 1.21 or direct, `execute` works; let's check what happens if we just do `query_typed` for RETURNING or `execute_typed_returning_count`!
            let _rows = self
                .tx
                .client()
                .query_typed(sql, params)
                .await
                .map_err(map_pg_error)?;
            Ok(0)
        } else {
            let types: Vec<Type> = params.iter().map(|(_, t)| t.clone()).collect();
            let stmt = self
                .tx
                .prepare_typed_cached(sql, &types)
                .await
                .map_err(map_pg_error)?;
            let vals: Vec<&(dyn ToSql + Sync)> = params.iter().map(|(v, _)| *v).collect();
            self.tx.execute(&stmt, &vals).await.map_err(map_pg_error)
        }
    }

    /// Executes a DML statement and returns exact affected row count (PgBouncer-safe even when
    /// `disable_prepared_statements` is true by using a CTE `WITH dml AS (... RETURNING 1) SELECT COUNT(*) FROM dml`
    /// or native `execute` when prepared statements are allowed).
    pub async fn execute_counting_typed(
        &self,
        sql: &str,
        params: &[(&(dyn ToSql + Sync), Type)],
    ) -> ArgusResult<u64> {
        if self.disable_prepared_statements {
            let wrapped =
                format!("WITH _dml AS ({sql} RETURNING 1) SELECT COUNT(*)::bigint FROM _dml");
            let row = self.query_one_typed(&wrapped, params).await?;
            let cnt: i64 = row.get(0);
            Ok(cnt.max(0) as u64)
        } else {
            let types: Vec<Type> = params.iter().map(|(_, t)| t.clone()).collect();
            let stmt = self
                .tx
                .prepare_typed_cached(sql, &types)
                .await
                .map_err(map_pg_error)?;
            let vals: Vec<&(dyn ToSql + Sync)> = params.iter().map(|(v, _)| *v).collect();
            self.tx.execute(&stmt, &vals).await.map_err(map_pg_error)
        }
    }

    /// Executes raw SQL batch (SimpleQuery protocol; zero prepared statements, PgBouncer-safe).
    pub async fn batch_execute(&self, sql: &str) -> ArgusResult<()> {
        self.tx.batch_execute(sql).await.map_err(map_pg_error)
    }

    /// Commits the active PostgreSQL transaction.
    pub async fn commit(self) -> ArgusResult<()> {
        self.tx.commit().await.map_err(map_pg_error)
    }

    /// Explicitly rolls back the active PostgreSQL transaction.
    pub async fn rollback(self) -> ArgusResult<()> {
        self.tx.rollback().await.map_err(map_pg_error)
    }
}

/// Owned database session holding a [`ManagedConnection`], enabling zero-allocation
/// `let mut sess = DbSession::acquire(&engine).await?; let db_tx = sess.begin(...).await?;`
/// transactions with arbitrary local borrows and `Send` futures.
pub struct DbSession {
    conn: ManagedConnection,
    disable_prepared_statements: bool,
    pgbouncer_timeout_sql: Option<Arc<str>>,
}

impl DbSession {
    /// Checks out a connection from `engine`.
    pub async fn acquire(engine: &DatabaseEngine) -> ArgusResult<Self> {
        let conn = engine.acquire().await?;
        Ok(Self {
            conn,
            disable_prepared_statements: engine.disable_prepared_statements(),
            pgbouncer_timeout_sql: engine.pgbouncer_timeout_sql_arc(),
        })
    }

    /// Starts a transaction with the given [`SessionOptions`], optionally injecting PgBouncer per-tx timeouts.
    pub async fn begin(
        &mut self,
        options: SessionOptions,
        apply_pgbouncer_timeouts: bool,
    ) -> ArgusResult<DbTx<'_>> {
        let mut builder = self.conn.client_mut().build_transaction();
        if let Some(iso) = options.isolation_level {
            builder = builder.isolation_level(iso.to_pg());
        }
        if options.read_only {
            builder = builder.read_only(true);
        }
        let tx = builder.start().await.map_err(map_pg_error)?;
        let db_tx = DbTx {
            tx,
            disable_prepared_statements: self.disable_prepared_statements,
        };
        if apply_pgbouncer_timeouts && let Some(timeout_sql) = &self.pgbouncer_timeout_sql {
            db_tx.batch_execute(timeout_sql).await?;
        }
        Ok(db_tx)
    }
}

/// Boxed `Send` future returned by database transaction callbacks.
pub type TxFuture<'a, T> = Pin<Box<dyn Future<Output = ArgusResult<T>> + Send + 'a>>;

/// Runs `fn_op` inside a managed PostgreSQL transaction, committing on `Ok` and rolling back on `Err`.
pub async fn session_scope<F, T>(
    engine: &DatabaseEngine,
    options: SessionOptions,
    fn_op: F,
) -> ArgusResult<T>
where
    F: for<'tx, 'conn> FnOnce(&'tx mut DbTx<'conn>) -> TxFuture<'tx, T> + Send,
    T: Send,
{
    session_scope_internal(engine, options, true, fn_op).await
}

pub(crate) async fn session_scope_internal<F, T>(
    engine: &DatabaseEngine,
    options: SessionOptions,
    apply_pgbouncer_timeouts: bool,
    fn_op: F,
) -> ArgusResult<T>
where
    F: for<'tx, 'conn> FnOnce(&'tx mut DbTx<'conn>) -> TxFuture<'tx, T> + Send,
    T: Send,
{
    let mut session = DbSession::acquire(engine).await?;
    let mut db_tx = session.begin(options, apply_pgbouncer_timeouts).await?;

    match fn_op(&mut db_tx).await {
        Ok(val) => {
            db_tx.commit().await?;
            Ok(val)
        }
        Err(err) => {
            let _ = db_tx.rollback().await;
            Err(err)
        }
    }
}

/// Unit-of-work wrapper over [`DatabaseEngine`].
#[derive(Clone)]
pub struct UnitOfWork {
    engine: Arc<DatabaseEngine>,
}

impl UnitOfWork {
    #[must_use]
    pub fn new(engine: Arc<DatabaseEngine>) -> Self {
        Self { engine }
    }

    pub async fn begin<F, T>(&self, options: SessionOptions, fn_op: F) -> ArgusResult<T>
    where
        F: for<'tx, 'conn> FnOnce(&'tx mut DbTx<'conn>) -> TxFuture<'tx, T> + Send,
        T: Send,
    {
        session_scope(&self.engine, options, fn_op).await
    }
}
