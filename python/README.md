# Argus Forge (Python)

Async-first backend primitives targeting **Python >= 3.12**, **SQLAlchemy 2.0 (`asyncpg`)**, and **`aiosmtplib`**. Implements the language-neutral contracts, SQL schemas, and conformance vectors in [`spec/`](../spec/README.md).

## Packages (`src/argus_forge/`)

| Package | What it provides |
|---|---|
| `core/` | Structured `ArgusError` taxonomy & HTTP status mapping, injectable `Clock`, `OperationContext` deadlines/cancellation, LIFO `LifecycleManager`, masked `SecretStr` settings, JSON logging, `Metrics`, and canonical JSON request hashing |
| `resilience/` | Fixed/Exponential/DecorrelatedJitter backoff, deadline-aware `RetryPolicy`, `run_with_timeout`, and generation-isolated `CircuitBreaker` |
| `concurrency/` | Permit-leak-free `ConcurrencyLimiter` bulkheads, token-bucket `TokenBucketRateLimiter`, bounded `WorkerPool`, `SingleFlight`, and 2-phase `IdempotencyExecutor` |
| `db/` | Async SQLAlchemy 2.0 + `asyncpg` `DatabaseEngine` (direct Postgres and PgBouncer `POOL_MODE=transaction`), isolation-scoped `session_scope`, `40001`/`40P01` `run_in_tx_with_retry`, single-CTE `execute_idempotent_tx` + `PostgresIdempotencyStore`, thin `AsyncRepository`, typed `paginate_keyset`, bulk/`COPY`, advisory/optimistic locking, lag-aware `ReadWriteRouter`, 3-phase `SKIP LOCKED` `OutboxRelay`, and advisory-locked Alembic runner |
| `mail/` | Header-safe MIME builder, autoescaped Jinja2 renderer, SMTP reply classifier, pooled `SmtpTransport`, bounce/complaint `SuppressionStore`, `MailSender`, and durable outbox `MailDeliveryQueue` |
| `data/` | Size/time-windowed async batching, server-side cursor streaming, bounded multi-stage `PipelineBuilder`, resumable `PostgresCheckpointStore`, and deterministic `BLAKE2b` partitioning |
| `testing/` | `FakeClock`, `FakeMetrics`, `FakeMailTransport`, conformance vector runners, and test factories |

## Installation

```bash
cd python
uv sync --extra dev
```

## Quick Verification

```bash
# Offline static, type, architecture, unit, conformance, and stress gates
uv run ruff check src tests examples ../benchmarks
uv run ruff format --check src tests examples
uv run mypy src
uv run lint-imports
uv run pytest tests/unit tests/conformance tests/stress

# Live Postgres 16, PgBouncer (6432), and Mailpit integration tests
docker compose -f ../deploy/docker-compose.yml up -d
ARGUS_RUN_INTEGRATION=1 uv run pytest tests/integration
```

## Examples & Benchmarks

- Runnable patterns (outbox, signup email, bulk import pipeline, resilience, ASGI/FastAPI adapter): [`examples/README.md`](examples/README.md)
- Cross-language benchmarks and optimization baselines: [`docs/benchmarks.md`](../docs/benchmarks.md)
