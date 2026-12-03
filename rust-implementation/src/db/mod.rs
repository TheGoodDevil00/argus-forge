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
