# Argus Forge

Reusable, async-first backend primitives for **Postgres, SMTP, high-concurrency control, and data-intensive pipelines**. Python first; language-neutral specifications and conformance vectors live in [`spec/`](spec/README.md).

## Packages (`python/src/argus_forge/`)

| Package | What it provides |
|---|---|
| `core/` | Structured errors, injectable `Clock`, `OperationContext` deadlines/cancellation, `LifecycleManager`, masked `SecretStr` settings, JSON logging, and `Metrics` |
| `resilience/` | Fixed/Exponential/DecorrelatedJitter backoff, deadline-aware `RetryPolicy`, `run_with_timeout`, and `CircuitBreaker` |
| `concurrency/` | Dependency bulkheads (`ConcurrencyLimiter`), token-bucket `RateLimiter`, bounded `WorkerPool`, `SingleFlight`, and `IdempotencyExecutor` |
| `db/` | Async SQLAlchemy 2.0 + `asyncpg` engine, isolation-scoped sessions, deadlock/serialization tx retry, thin repository, keyset pagination, bulk/COPY, locking, lag-aware R/W router, transactional outbox, and advisory-locked Alembic runner |
| `mail/` | Header-safe MIME builder, autoescaped Jinja2 renderer, SMTP reply classifier, pooled `SmtpTransport`, bounce/complaint `SuppressionStore`, `MailSender`, and durable outbox `MailDeliveryQueue` |
| `data/` | Size/time-windowed async batching, server-side cursor streaming, bounded multi-stage `PipelineBuilder`, resumable checkpoints, and deterministic partitioning |
| `testing/` | `FakeClock`, `FakeMetrics`, `FakeMailTransport`, conformance runners, and test factories |

## 5-Minute Quickstart

```bash
make setup
make lint typecheck arch test
```

Start local Postgres + PgBouncer + Mailpit for integration tests:
```bash
make stack-up
ARGUS_RUN_INTEGRATION=1 make integration
```
