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
)
from argus_forge.core.lifecycle import HealthReport, HealthStatus, Lifecycle, LifecycleManager
from argus_forge.core.logging import configure_logging, get_logger
from argus_forge.core.metrics import NOOP_METRICS, Metrics, NoopMetrics, measure_duration
from argus_forge.core.settings import CoreSettings, EnvReader, SecretStr
from argus_forge.resilience.backoff import DecorrelatedJitterBackoff, ExponentialBackoff, FixedBackoff
from argus_forge.resilience.circuit_breaker import CircuitBreaker, CircuitState
from argus_forge.resilience.retry import RetryPolicy, retry_async
from argus_forge.resilience.timeout import run_with_timeout

__version__ = "0.1.0"

__all__ = [
    "ArgusError",
    "BackpressureError",
    "BulkheadRegistry",
    "CircuitBreaker",
    "CircuitOpenError",
    "CircuitState",
    "Clock",
    "ConcurrencyLimiter",
    "ConfigurationError",
    "ConflictError",
    "CoreSettings",
    "DEFAULT_CLOCK",
    "DecorrelatedJitterBackoff",
    "EnvReader",
    "ErrorCode",
    "ExponentialBackoff",
    "ExternalDependencyError",
    "FixedBackoff",
    "HealthReport",
    "HealthStatus",
    "IdempotencyConflictError",
    "IdempotencyExecutor",
    "InMemoryIdempotencyStore",
    "Lifecycle",
    "LifecycleManager",
    "Metrics",
    "NOOP_METRICS",
    "NoopMetrics",
    "NotFoundError",
    "OperationCanceledError",
    "OperationContext",
    "OperationTimeoutError",
    "PermanentError",
    "RateLimiter",
    "RetryExhaustedError",
    "RetryPolicy",
    "SecretStr",
    "SingleFlight",
    "SystemClock",
    "TokenBucketRateLimiter",
    "TransientError",
    "WorkerPool",
    "__version__",
    "configure_logging",
    "get_current_context",
    "get_logger",
    "measure_duration",
    "retry_async",
    "run_with_timeout",
    "use_context",
]
