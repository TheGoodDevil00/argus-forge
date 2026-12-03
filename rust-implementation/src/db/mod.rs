pub mod bulk;
pub mod engine;
pub mod idempotency;
pub mod locking;
pub mod migrations;
pub mod outbox;
pub mod pagination;
pub mod repository;
pub mod routing;
pub mod session;
pub mod tx_retry;

pub use bulk::{bulk_insert_chunks, bulk_upsert_chunks, copy_records_postgres};
pub use engine::{DatabaseEngine, DatabaseSettings, normalize_dsn};
pub use idempotency::{
    PgAcquireOutcome, PgIdempotencyRecord, PostgresIdempotencyStore, execute_idempotent_tx,
};
pub use locking::{
    acquire_advisory_xact_lock, advisory_lock_id, advisory_session_lock, for_update_clause,
    optimistic_update, try_advisory_xact_lock,
};
pub use migrations::{CANONICAL_SCHEMA_SQL, ensure_canonical_schema, run_sql_migrations};
pub use outbox::{OutboxEvent, OutboxHandler, OutboxRelay, OutboxStatus, OutboxWriter};
pub use pagination::{
    CursorDirection, CursorValue, DecodedCursor, KeysetPage, OffsetPage, OrderSpec, decode_cursor,
    encode_cursor, paginate_keyset, paginate_offset,
};
pub use repository::Repository;
pub use routing::{ReadWriteRouter, ReplicaEndpoint};
pub use session::{
    DbSession, DbTx, IsolationLevel, SessionOptions, TxFuture, UnitOfWork, map_pg_error,
    session_scope,
};
pub use tx_retry::{
    TRANSIENT_PG_SQLSTATES, extract_sqlstate, is_retryable_db_error, run_in_tx_with_retry,
};

use crate::core::errors::{ArgusError, ArgusResult};

/// Quotes a single PostgreSQL identifier (`"ident"`) after rejecting empty or NUL-containing names.
pub(crate) fn quote_pg_ident(ident: &str) -> ArgusResult<String> {
    if ident.is_empty() || ident.contains('\0') {
        return Err(ArgusError::configuration(
            "PostgreSQL identifier must be non-empty and free of NUL bytes",
        ));
    }
    Ok(format!("\"{}\"", ident.replace('"', "\"\"")))
}

/// Validates and quotes a column reference (`col` or `table.col` / `schema.table.col`).
pub(crate) fn quote_pg_column_ref(expr: &str) -> ArgusResult<String> {
    let trimmed = expr.trim();
    if trimmed.is_empty() || trimmed.contains('\0') {
        return Err(ArgusError::configuration(
            "PostgreSQL column reference must be non-empty",
        ));
    }
    let parts: Vec<&str> = trimmed.split('.').collect();
    if parts.len() > 3 {
        return Err(ArgusError::configuration(format!(
            "Invalid PostgreSQL column reference: {expr:?}"
        )));
    }
    let mut quoted = Vec::with_capacity(parts.len());
    for part in parts {
        if part.is_empty()
            || part.chars().any(|c| {
                c.is_whitespace()
                    || c.is_control()
                    || matches!(c, ';' | '(' | ')' | '\'' | '"' | '-' | '/' | '*' | '\\')
            })
        {
            return Err(ArgusError::configuration(format!(
                "Unsafe or invalid PostgreSQL column identifier: {expr:?}"
            )));
        }
        quoted.push(quote_pg_ident(part)?);
    }
    Ok(quoted.join("."))
}

#[cfg(test)]
mod tests {
    use super::{quote_pg_column_ref, quote_pg_ident};

    #[test]
    fn identifier_quoting_and_injection_rejection() {
        assert_eq!(quote_pg_ident("orders").unwrap(), "\"orders\"");
        assert_eq!(quote_pg_ident("weird\"col").unwrap(), "\"weird\"\"col\"");
        assert!(quote_pg_ident("").is_err());
        assert!(quote_pg_ident("bad\0col").is_err());

        assert_eq!(quote_pg_column_ref("created_at").unwrap(), "\"created_at\"");
        assert_eq!(
            quote_pg_column_ref("orders.id").unwrap(),
            "\"orders\".\"id\""
        );
        assert!(quote_pg_column_ref("id; DROP TABLE users").is_err());
        assert!(quote_pg_column_ref("id -- comment").is_err());
        assert!(quote_pg_column_ref("a.b.c.d").is_err());
    }
}
