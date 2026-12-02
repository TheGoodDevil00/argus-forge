# Public API surface for argus_forge.
from __future__ import annotations

from argus_forge.concurrency.idempotency import IdempotencyExecutor, InMemoryIdempotencyStore
from argus_forge.concurrency.limiter import BulkheadRegistry, ConcurrencyLimiter
from argus_forge.concurrency.rate_limiter import RateLimiter, TokenBucketRateLimiter
from argus_forge.concurrency.single_flight import SingleFlight
from argus_forge.concurrency.worker_pool import WorkerPool
from argus_forge.core.clock import DEFAULT_CLOCK, Clock, SystemClock
from argus_forge.core.context import OperationContext, get_current_context, use_context
from argus_forge.core.errors import (
    ArgusError,
    BackpressureError,
    CircuitOpenError,
    ConfigurationError,
    ConflictError,
    ErrorCode,
    ExternalDependencyError,
    IdempotencyConflictError,
    NotFoundError,
    OperationCanceledError,
    OperationTimeoutError,
    PermanentError,
    RetryExhaustedError,
    TransientError,
    http_status_for_error,
)
from argus_forge.core.lifecycle import HealthReport, HealthStatus, Lifecycle, LifecycleManager
from argus_forge.core.logging import configure_async_logging, configure_logging, get_logger
from argus_forge.core.metrics import NOOP_METRICS, Metrics, NoopMetrics, measure_duration
from argus_forge.core.settings import CoreSettings, EnvReader, SecretStr
from argus_forge.data.batching import batch_async, windowed_batch_async
from argus_forge.data.checkpoint import CheckpointStore, InMemoryCheckpointStore, PostgresCheckpointStore
from argus_forge.data.partitioning import KeyRange, group_by_partition, hash_partition, partition_int_range
from argus_forge.data.pipeline import PipelineBuilder
from argus_forge.data.streaming import stream_batches, stream_rows
from argus_forge.db.bulk import bulk_insert_chunks, bulk_upsert_chunks, copy_records_postgres
from argus_forge.db.engine import DatabaseEngine, DatabaseSettings
from argus_forge.db.idempotency import PostgresIdempotencyStore, execute_idempotent_tx
from argus_forge.db.outbox import OutboxEvent, OutboxRelay, OutboxStatus, OutboxWriter
from argus_forge.db.pagination import (
    CursorDirection,
    KeysetPage,
    OrderSpec,
    decode_cursor,
    encode_cursor,
    paginate_keyset,
)
from argus_forge.db.repository import AsyncRepository
from argus_forge.db.routing import ReadWriteRouter, ReplicaEndpoint
from argus_forge.db.session import IsolationLevel, UnitOfWork, session_scope
from argus_forge.db.tx_retry import run_in_tx_with_retry
from argus_forge.mail.classify import SmtpClassification, SmtpOutcome, classify_smtp_reply
from argus_forge.mail.delivery import MailDeliveryQueue
from argus_forge.mail.message import Attachment, EmailAddress, EmailMessageData, build_mime_message
from argus_forge.mail.sender import MailSender, SendResult
from argus_forge.mail.suppression import InMemorySuppressionStore, PostgresSuppressionStore, SuppressionReason
from argus_forge.mail.templates import RenderedEmail, TemplateRenderer
from argus_forge.mail.transport import MailTransport, SmtpSettings, SmtpTransport, SmtpTransportError
from argus_forge.resilience.backoff import DecorrelatedJitterBackoff, ExponentialBackoff, FixedBackoff
from argus_forge.resilience.circuit_breaker import CircuitBreaker, CircuitState
from argus_forge.resilience.retry import RetryPolicy, retry_async
from argus_forge.resilience.timeout import run_with_timeout

__version__ = "0.1.0"

__all__ = [
    "ArgusError",
    "AsyncRepository",
    "Attachment",
    "BackpressureError",
    "BulkheadRegistry",
    "CheckpointStore",
    "CircuitBreaker",
    "CircuitOpenError",
    "CircuitState",
    "Clock",
    "ConcurrencyLimiter",
    "ConfigurationError",
    "ConflictError",
    "CoreSettings",
    "CursorDirection",
    "DEFAULT_CLOCK",
    "DatabaseEngine",
    "DatabaseSettings",
    "DecorrelatedJitterBackoff",
    "EmailAddress",
    "EmailMessageData",
    "EnvReader",
    "ErrorCode",
    "ExponentialBackoff",
    "ExternalDependencyError",
    "FixedBackoff",
    "HealthReport",
    "HealthStatus",
    "IdempotencyConflictError",
    "IdempotencyExecutor",
    "InMemoryCheckpointStore",
    "InMemoryIdempotencyStore",
    "InMemorySuppressionStore",
    "IsolationLevel",
    "KeyRange",
    "KeysetPage",
    "Lifecycle",
    "LifecycleManager",
    "MailDeliveryQueue",
    "MailSender",
    "MailTransport",
    "Metrics",
    "NOOP_METRICS",
    "NoopMetrics",
    "NotFoundError",
    "OperationCanceledError",
    "OperationContext",
    "OperationTimeoutError",
    "OrderSpec",
    "OutboxEvent",
    "OutboxRelay",
    "OutboxStatus",
    "OutboxWriter",
    "PermanentError",
    "PipelineBuilder",
    "PostgresCheckpointStore",
    "PostgresIdempotencyStore",
    "PostgresSuppressionStore",
    "RateLimiter",
    "ReadWriteRouter",
    "RenderedEmail",
    "ReplicaEndpoint",
    "RetryExhaustedError",
    "RetryPolicy",
    "SecretStr",
    "SendResult",
    "SingleFlight",
    "SmtpClassification",
    "SmtpOutcome",
    "SmtpSettings",
    "SmtpTransport",
    "SmtpTransportError",
    "SuppressionReason",
    "SystemClock",
    "TemplateRenderer",
    "TokenBucketRateLimiter",
    "TransientError",
    "UnitOfWork",
    "WorkerPool",
    "__version__",
    "batch_async",
    "build_mime_message",
    "bulk_insert_chunks",
    "bulk_upsert_chunks",
    "classify_smtp_reply",
    "configure_async_logging",
    "configure_logging",
    "copy_records_postgres",
    "decode_cursor",
    "encode_cursor",
    "execute_idempotent_tx",
    "get_current_context",
    "get_logger",
    "group_by_partition",
    "hash_partition",
    "http_status_for_error",
    "measure_duration",
    "paginate_keyset",
    "partition_int_range",
    "retry_async",
    "run_in_tx_with_retry",
    "run_with_timeout",
    "session_scope",
    "stream_batches",
    "stream_rows",
    "use_context",
    "windowed_batch_async",
]
