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

### k6 HTTP Load Benchmarks (2-vCPU Stack, `POST /orders` + PgBouncer + 20% Outbox Email)

Measured with `grafana/k6:latest` (`cpuset=2-11`) over HTTP/1.1 keep-alive against containerized backends pinned to 2 vCPUs / 1 GiB RAM (`cpuset=0,1`): Python (`uvicorn` 2 workers + `uvloop` + `httptools`), Go (`net/http` + `pgxpool`), and Rust (`axum` + `tokio-postgres`). All scenarios recorded `0` HTTP errors, `0` failed checks, and `0` dropped iterations (`replay_c64` inserted exactly `100` DB rows across all backends). See [benchmarks/k6/orders_bench.js](benchmarks/k6/orders_bench.js) and [benchmarks/k6/k6_results.json](benchmarks/k6/k6_results.json).

| Scenario | Backend | Reqs | Throughput (req/s) | avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | max (ms) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **Steady `c=20`** (`20s` constant VUs) | Python | 4,718 | 235.5 | 84.68 | 80.48 | 166.88 | 222.96 | 356.46 |
| **Steady `c=20`** (`20s` constant VUs) | Go | 22,541 | 1,125.7 | 17.63 | 16.40 | 30.31 | 37.88 | 68.50 |
| **Steady `c=20`** (`20s` constant VUs) | Rust | 22,512 | 1,125.1 | 17.65 | 16.34 | 31.36 | 43.75 | 66.56 |
| **Steady `c=32`** (`20s` constant VUs) | Python | 5,684 | 282.6 | 112.82 | 108.42 | 168.57 | 207.74 | 254.85 |
| **Steady `c=32`** (`20s` constant VUs) | Go | 24,025 | 1,199.7 | 26.54 | 25.60 | 40.88 | 50.48 | 87.40 |
| **Steady `c=32`** (`20s` constant VUs) | Rust | 25,267 | 1,262.6 | 25.22 | 24.60 | 38.18 | 48.10 | 86.04 |
| **Steady `c=64`** (`20s` constant VUs) | Python | 5,738 | 284.7 | 223.78 | 201.84 | 388.05 | 490.05 | 744.13 |
| **Steady `c=64`** (`20s` constant VUs) | Go | 24,635 | 1,229.5 | 51.88 | 50.10 | 70.19 | 84.12 | 121.42 |
| **Steady `c=64`** (`20s` constant VUs) | Rust | 27,013 | 1,347.9 | 47.31 | 46.20 | 61.81 | 73.90 | 123.37 |
| **Idempotency Replay `c=64`** (`15s`, 100 keys) | Python | 6,982 | 432.3 | 137.81 | 124.54 | 263.68 | 319.37 | 531.65 |
| **Idempotency Replay `c=64`** (`15s`, 100 keys) | Go | 27,947 | 1,825.1 | 34.28 | 32.99 | 46.48 | 65.49 | 116.82 |
| **Idempotency Replay `c=64`** (`15s`, 100 keys) | Rust | 26,675 | 1,731.6 | 35.91 | 35.07 | 47.51 | 59.31 | 108.12 |
| **Open-Loop `150 req/s`** (`20s` arrival rate) | Python | 3,000 | 149.9 | 42.73 | 24.25 | 138.32 | 204.59 | 318.87 |
| **Open-Loop `150 req/s`** (`20s` arrival rate) | Go | 3,001 | 150.0 | 3.88 | 3.72 | 5.42 | 6.97 | 13.12 |
| **Open-Loop `150 req/s`** (`20s` arrival rate) | Rust | 3,000 | 150.0 | 3.16 | 2.95 | 4.41 | 6.40 | 19.61 |
| **Ramping Stress** (`10→20→50→100→0` VUs, `35s`) | Python | 8,201 | 234.3 | 186.35 | 150.03 | 462.35 | 580.63 | 875.93 |
| **Ramping Stress** (`10→20→50→100→0` VUs, `35s`) | Go | 37,299 | 1,065.6 | 40.63 | 36.02 | 90.34 | 114.87 | 160.05 |
| **Ramping Stress** (`10→20→50→100→0` VUs, `35s`) | Rust | 43,273 | 1,236.3 | 35.00 | 31.49 | 73.43 | 84.40 | 114.33 |
