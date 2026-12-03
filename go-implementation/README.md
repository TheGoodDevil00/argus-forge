# Argus Forge (Go)

Reusable, concurrency-safe Go backend primitives for **Postgres, SMTP, high-concurrency control, and data-intensive pipelines**, implementing the language-neutral specifications, SQL schemas, and conformance vectors in [spec/](../spec/README.md).

## Packages

| Package | What it provides |
|---|---|
| `core/` | Structured `ArgusError` taxonomy & HTTP status mapping, injectable `Clock`, `OperationContext` deadlines/cancellation, `LifecycleManager`, masked `SecretStr` settings, compact JSON logging, and `Metrics` |
| `resilience/` | Fixed/Exponential/DecorrelatedJitter backoff, deadline-aware `RetryExecute` / `RetryPolicy`, `RunWithTimeout`, and generation-isolated `CircuitBreaker` |
| `concurrency/` | Dependency bulkheads (`ConcurrencyLimiter`), sharded token-bucket `TokenBucketRateLimiter`, bounded `WorkerPool`, `SingleFlight`, and 2-phase `IdempotencyExecutor` |
| `db/` | `pgxpool` `DatabaseEngine` (with PgBouncer transaction-mode `QueryExecModeCacheDescribe`), `SessionScope`, `40001`/`40P01` `RunInTxWithRetry`, CTE-backed `PostgresIdempotencyStore` + pipelined `ExecuteIdempotentTx`, `Repository`, keyset pagination, bulk/COPY (`pgx.CopyFrom`), advisory/optimistic locking, lag-aware `ReadWriteRouter`, 3-phase `SKIP LOCKED` `OutboxRelay`, and advisory-locked DDL migrations |
| `mail/` | Header-safe MIME builder, autoescaped `html/template` + `text/template` renderer, SMTP reply classifier, pooled `SmtpTransport`, bounce/complaint `SuppressionStore`, `MailSender`, and durable outbox `MailDeliveryQueue` |
| `data/` | Channel/windowed batching, server-side cursor streaming, bounded multi-stage `PipelineBuilder`, resumable checkpoints, and `blake2b` deterministic partitioning |
| `testutil/` | `FakeClock` (virtual timers), `FakeMetrics`, and `FakeMailTransport` |
| `examples/httpadapter/` | `net/http` service adapter (`OrdersApp`) with `LifecycleManager`, `OperationContext` middleware, `/healthz`, and atomic `ExecuteIdempotentTx` + outbox writes |

## Quickstart

| Command | Action |
|---|---|
| `go vet ./...` | Run static checks across all Go packages |
| `go test ./tests/conformance/... ./tests/unit/... ./tests/stress/...` | Run conformance vectors, unit, architecture-layer, and stress tests |
| `docker compose -f ../deploy/docker-compose.yml up -d` | Start local Postgres 16, PgBouncer (`transaction` mode), and Mailpit |
| `ARGUS_RUN_INTEGRATION=1 go test ./tests/integration/...` | Run live Postgres 16 and Mailpit integration tests |
| `ARGUS_RUN_INTEGRATION=1 ARGUS_TEST_PGBOUNCER=1 go test ./tests/integration/...` | Run integration tests through PgBouncer (`6432`) |

## Benchmarks

Measured on the same Docker stack pinned to 2 CPU cores (`cpuset=0,1`) and 4 GiB total RAM (`postgres:16-alpine` 2560 MiB, backend 1024 MiB, `pgbouncer` transaction mode 256 MiB, `mailpit` 256 MiB), with load generators isolated on `cpuset=2-11` ([benchmarks/cmd/bench/main.go](benchmarks/cmd/bench/main.go)).

### End-to-End Backend (`ExecuteIdempotentTx` + PgBouncer + `OutboxRelay` 20% email)

| Run | Workload | Throughput (req/s) | p50 (ms) | p99 (ms) | Notes (vs. [Python Baseline](../README.md)) |
|---|---|---:|---:|---:|---|
| Warm pool (`c=20`) | 1,200 reqs, `c=20` | 1,096.0 | 16.66 | 44.50 | 0 errors; **+352.0%** req/s vs. 242.5 (-78.7% p50, -70.1% p99) |
| Same concurrency (`c=32`) | 1,200 reqs, `c=32` | 979.6 | 30.68 | 68.46 | 0 errors; **+334.2%** req/s vs. 225.6 (-76.9% p50, -72.1% p99) |
| Idempotency replay (`c=64`) | 1,500 reqs, `c=64` | 1,612.2 | 36.29 | 55.32 | 0 errors; **+387.5%** req/s vs. 330.7 (-79.8% p50, -82.5% p99) |
| Sustained load (`30s`) | 32,368 reqs, `c=20` | 1,078.3 | 17.48 | 38.58 | 0 errors; **+369.0%** req/s vs. 229.9 (60s) (-78.9% p50, -76.5% p99) |

### Component Benchmarks (2-vCPU Stack)

| Component | Workload | Observed Result | Delta vs. [Python Baseline](../README.md) |
|---|---|---|---|
| `WorkerPool` (`64` workers) | 2,000 jobs | 50,370 jobs/s (`0.040 s`) | **+64.6%** throughput (vs. 30,599 jobs/s) |
| `CopyRecordsPostgres` vs. chunked / row insert | 5,000 / 5,000 / 500 rows | `0.011 s` vs. `0.027 s` vs. `0.100 s` | Parity COPY / **-32.5%** chunked / **-47.4%** row |
| `PaginateKeyset` vs. `OFFSET` | Depth 10,000 / 45,000 | `0.40 ms` vs. `1.28 ms` / `0.48 ms` vs. `4.47 ms` | **-45.9%** / **-35.1%** keyset latency (vs. `0.74 ms`) |
| Pooled `SmtpTransport` (`10` conns) | 100 messages | 1,739.3 msg/s (`0.057 s`) | **+115.3%** throughput (vs. 807.7 msg/s) |

### k6 HTTP Benchmarks (2-vCPU Stack, `net/http` vs. Python Baseline)

Measured with `grafana/k6:latest` (`cpuset=2-11`) against `bench --mode http_e2e_server` (`POST /orders`, PgBouncer transaction mode, `OutboxRelay` 20% email) pinned to `cpuset=0,1` / `1024m` ([../benchmarks/k6/orders_bench.js](../benchmarks/k6/orders_bench.js)). `0` HTTP errors and `0` dropped iterations across all scenarios.

| Scenario | Workload | Reqs | Throughput (req/s) | avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Delta vs. [Python k6 Baseline](../README.md) |
|---|---|---:|---:|---:|---:|---:|---:|---|
| **Steady `c=20`** | `20` VUs, `20s` | 22,541 | 1,125.7 | 17.63 | 16.40 | 30.31 | 37.88 | **+378.0%** (`4.78x`) req/s vs. `235.5` (`p50 -79.6%`, `p99 -83.0%`) |
| **Steady `c=32`** | `32` VUs, `20s` | 24,025 | 1,199.7 | 26.54 | 25.60 | 40.88 | 50.48 | **+324.5%** (`4.25x`) req/s vs. `282.6` (`p50 -76.4%`, `p99 -75.7%`) |
| **Steady `c=64`** | `64` VUs, `20s` | 24,635 | 1,229.5 | 51.88 | 50.10 | 70.19 | 84.12 | **+331.9%** (`4.32x`) req/s vs. `284.7` (`p50 -75.2%`, `p99 -82.8%`) |
| **Idempotency Replay `c=64`** | `64` VUs, `15s`, `100` keys | 27,947 | 1,825.1 | 34.28 | 32.99 | 46.48 | 65.49 | **+322.2%** (`4.22x`) req/s vs. `432.3` (`p50 -73.5%`, `p99 -79.5%`; `100` DB rows) |
| **Open-Loop `150 req/s`** | `150 req/s` arrival rate, `20s` | 3,001 | 150.0 | 3.88 | 3.72 | 5.42 | 6.97 | `p50 -84.7%`, `p99 -96.6%` vs. Python (`p50 24.25 ms`, `p99 204.59 ms`) |
| **Ramping Stress** | `10→20→50→100→0` VUs, `35s` | 37,299 | 1,065.6 | 40.63 | 36.02 | 90.34 | 114.87 | **+354.8%** (`4.55x`) req/s vs. `234.3` (`p50 -76.0%`, `p99 -80.2%`) |
