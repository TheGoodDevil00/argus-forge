# Argus Forge

Reusable, async-first backend primitives for **Postgres, SMTP, high-concurrency control, and data-intensive pipelines**. Python first; language-neutral specifications, SQL schemas, and conformance vectors live in [spec/](spec/README.md).

## Packages (`python/src/argus_forge/`)

| Package | What it provides |
|---|---|
| `core/` | Structured errors, injectable `Clock`, `OperationContext` deadlines/cancellation, `LifecycleManager`, masked `SecretStr` settings, JSON logging, and `Metrics` |
| `resilience/` | Fixed/Exponential/DecorrelatedJitter backoff, deadline-aware `RetryPolicy`, `run_with_timeout`, and `CircuitBreaker` |
| `concurrency/` | Dependency bulkheads (`ConcurrencyLimiter`), token-bucket `RateLimiter`, bounded `WorkerPool`, `SingleFlight`, and `IdempotencyExecutor` |
| `db/` | Async SQLAlchemy 2.0 + `asyncpg` engine, isolation-scoped sessions, deadlock/serialization tx retry, CTE-backed `PostgresIdempotencyStore` + `execute_idempotent_tx`, thin repository, keyset pagination, bulk/COPY, locking, lag-aware R/W router, lease/CAS outbox, and advisory-locked Alembic runner |
| `mail/` | Header-safe MIME builder, autoescaped Jinja2 renderer, SMTP reply classifier, pooled `SmtpTransport`, bounce/complaint `SuppressionStore`, `MailSender`, and durable outbox `MailDeliveryQueue` |
| `data/` | Size/time-windowed async batching, server-side cursor streaming, bounded multi-stage `PipelineBuilder`, resumable checkpoints, and deterministic partitioning |
| `testing/` | `FakeClock`, `FakeMetrics`, `FakeMailTransport`, conformance runners, and test factories |

## Quickstart

| Command | Action |
|---|---|
| `make setup` | Install Python runtime and dev dependencies via `uv` |
| `make lint typecheck arch test` | Run `ruff`, `mypy --strict`, `import-linter`, unit, and conformance checks |
| `make stack-up` | Start local Postgres 16, PgBouncer (`transaction` mode), and Mailpit |
| `ARGUS_RUN_INTEGRATION=1 make integration` | Run live Postgres, PgBouncer, and SMTP integration tests |

## Benchmarks

Measured on a Docker stack pinned to 2 CPU cores (`cpuset=0,1`) and 4 GiB total RAM (`postgres:16-alpine` 2560 MiB, backend 1024 MiB, `pgbouncer` transaction mode 256 MiB, `mailpit` 256 MiB), with load generators isolated on separate cores (`cpuset=2-11`).

### End-to-End Backend (`execute_idempotent_tx` + PgBouncer + `OutboxRelay` 20% email)

| Run | Workload | Throughput (req/s) | p50 (ms) | p99 (ms) | Notes |
|---|---|---:|---:|---:|---|
| Baseline (`NullPool`, 2-phase idempotency) | 1,500 reqs, `c=32` | 72.9 | 436.91 | 489.22 | 0 errors |
| Optimized (warm client pool, sweep optimum) | 1,200 reqs, `c=20` | 242.5 | 78.23 | 148.81 | 0 errors; pool checkout p50 0.014 ms |
| Optimized (same concurrency as baseline) | 1,200 reqs, `c=32` | 225.6 | 133.09 | 245.09 | 0 errors; pool checkout p50 0.015 ms |
| Idempotency replay (`c=64`) | 1,500 reqs, `c=64` | 330.7 | 179.86 | 316.91 | 0 errors; 0 duplicate DB writes |
| Sustained load (`60s`) | 13,810 reqs, `c=20` | 229.9 | 82.74 | 164.30 | 0 errors; checkout p50 0.015 ms; 0 CPU throttles |
| Soak (`13m`, 15s buckets) | `c=20` | 236.85 mean (242.55 med) | 80.48 mean (78.53 med) | 158.02 mean (152.22 med) | Min 169.9 req/s, max 250.5 req/s |

### Component Benchmarks (2-vCPU Stack)

| Component | Workload | Observed Result |
|---|---|---|
| `WorkerPool` (`64` workers) | 2,000 async jobs | 30,599 jobs/s (`0.065 s`) |
| `copy_records_postgres` vs chunked / row insert | 5,000 / 5,000 / 500 rows | `0.011 s` vs `0.040 s` vs `0.190 s` |
| `paginate_keyset` vs `OFFSET` | Depth 10,000 / 45,000 | `0.74 ms` vs `5.50 ms` / `0.74 ms` vs `3.52 ms` |
| Pooled `SmtpTransport` (`10` conns) | 100 messages | 807.7 msg/s (`0.124 s`) |
