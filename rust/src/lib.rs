pub mod concurrency;
pub mod core;
pub mod data;
pub mod db;
pub mod http_adapter;
pub mod mail;
pub mod resilience;
pub mod testing;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub use concurrency::{
    AcquireOutcome, BulkheadRegistry, BulkheadSnapshot, ConcurrencyLimiter, IdempotencyExecutor,
    IdempotencyRecord, IdempotencyStatus, IdempotencyStore, InMemoryIdempotencyStore,
    LimiterPermit, RateLimitDecision, RateLimiter, SingleFlight, SingleFlightResult,
    TokenBucketRateLimiter, WorkerPool, compute_request_hash,
};
pub use core::{
    ArgusError, ArgusResult, AsyncJsonLogger, Clock, CoreSettings, EnvReader, ErrorCode,
    HealthReport, HealthStatus, JsonLogger, Lifecycle, LifecycleManager, LogLevel, LoggerConfig,
    Metrics, NoopMetrics, OperationContext, SecretStr, SystemClock, Tags, default_clock,
    get_current_context, http_status_for_code, http_status_for_error, measure_duration,
    noop_metrics, use_context,
};
pub use data::{
    Checkpoint, CheckpointStore, InMemoryCheckpointStore, KeyRange, PipelineBuilder,
    PostgresCheckpointStore, batch_async, group_by_partition, hash_partition, partition_int_range,
    stream_batches, stream_rows, windowed_batch_async,
};
pub use db::{
    CANONICAL_SCHEMA_SQL, CursorDirection, CursorValue, DatabaseEngine, DatabaseSettings,
    DbSession, DbTx, DecodedCursor, IsolationLevel, KeysetPage, OffsetPage, OrderSpec, OutboxEvent,
    OutboxHandler, OutboxRelay, OutboxStatus, OutboxWriter, PgAcquireOutcome, PgIdempotencyRecord,
    PostgresIdempotencyStore, ReadWriteRouter, ReplicaEndpoint, Repository, SessionOptions,
    TRANSIENT_PG_SQLSTATES, TxFuture, UnitOfWork, acquire_advisory_xact_lock, advisory_lock_id,
    advisory_session_lock, bulk_insert_chunks, bulk_upsert_chunks, copy_records_postgres,
    decode_cursor, encode_cursor, ensure_canonical_schema, execute_idempotent_tx, extract_sqlstate,
    for_update_clause, is_retryable_db_error, normalize_dsn, optimistic_update, paginate_keyset,
    paginate_offset, run_in_tx_with_retry, run_sql_migrations, session_scope,
    try_advisory_xact_lock,
};
pub use mail::{
    Attachment, AttachmentResolver, EMAIL_OUTBOX_TOPIC, EmailAddress, EmailMessageData,
    InMemorySuppressionStore, MailDeliveryQueue, MailSender, MailTransport,
    PostgresSuppressionStore, RenderedEmail, SendResult, SmtpClassification, SmtpOutcome,
    SmtpSettings, SmtpTransport, SuppressionEntry, SuppressionReason, SuppressionStore,
    TemplateRenderer, build_mime_bytes, build_mime_message, classify_smtp_reply,
    extract_enhanced_code, html_to_plain_text, normalize_email,
};
pub use resilience::{
    BackoffStrategy, CircuitBreaker, CircuitState, DecorrelatedJitterBackoff, ExponentialBackoff,
    FixedBackoff, RetryPolicy, default_retry_predicate, default_trip_predicate, retry_async,
    run_with_timeout,
};
