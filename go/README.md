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

### k6 HTTP Benchmarks (2-vCPU Stack, 5-Run Mean, `net/http` vs. Python Baseline)

Measured across 5 independent runs with `grafana/k6:2.4.0` (`cpuset=2-11`) against `bench --mode http_e2e_server` (`POST /orders`, PgBouncer transaction mode, `OutboxRelay` 20% email) pinned to `cpuset=0,1` / `1024m` ([../benchmarks/k6/orders_bench.js](../benchmarks/k6/orders_bench.js)). `0` HTTP errors and `0` dropped iterations across all 5 runs (`k6_results.json` metadata: `git_commit=29ebd485d9af257bca35e27035308b125e7653c5`, `git_dirty=true`, WSL2 `Windows-11-10.0.26300-SP0`).

| Scenario | Workload | Reqs (Mean) | Throughput (req/s) | avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Delta vs. [Python k6 Baseline](../README.md) |
|---|---|---:|---:|---:|---:|---:|---:|---|
| **Steady `c=20`** | `20` VUs, `20s` | 22,768 | 1,137.6 | 17.52 | 16.22 | 30.03 | 40.63 | **+269.9%** (`3.70x`) req/s vs. `307.6` (`p50 -73.9%`, `p99 -73.6%`) |
| **Steady `c=32`** | `32` VUs, `20s` | 22,564 | 1,127.1 | 28.45 | 25.87 | 48.99 | 84.65 | **+254.7%** (`3.55x`) req/s vs. `317.8` (`p50 -72.9%`, `p99 -58.1%`) |
| **Steady `c=64`** | `64` VUs, `20s` | 23,803 | 1,186.9 | 53.86 | 51.42 | 76.36 | 96.51 | **+276.9%** (`3.77x`) req/s vs. `314.9` (`p50 -72.7%`, `p99 -76.4%`) |
| **Idempotency Replay `c=64`** | `64` VUs, `15s`, `100` keys | 28,093 | 1,827.1 | 34.17 | 33.13 | 45.65 | 54.85 | **+277.9%** (`3.78x`) req/s vs. `483.5` (`p50 -71.2%`, `p99 -80.5%`; `100` DB rows) |
| **Open-Loop `150 req/s`** | `150 req/s` arrival rate, `20s` | 3,001 | 150.0 | 3.62 | 3.10 | 7.33 | 12.01 | `p50 -72.2%`, `p99 -91.0%` vs. Python (`p50 11.18 ms`, `p99 133.09 ms`) |
| **Ramping Stress** | `10→20→50→100→0` VUs, `35s` | 40,259 | 1,150.2 | 37.76 | 33.54 | 81.80 | 99.23 | **+282.3%** (`3.82x`) req/s vs. `300.9` (`p50 -72.0%`, `p99 -78.1%`) |

### k6 HTTP Per-Run Results (Runs 1–5)

| Scenario | Run | Reqs | Throughput (req/s) | avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | max (ms) | Dropped |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Steady `c=20` | 1 | 22,541 | 1,125.7 | 17.63 | 16.40 | 30.31 | 37.88 | 68.50 | 0 |
| Steady `c=20` | 2 | 21,681 | 1,083.5 | 18.34 | 16.75 | 31.71 | 45.38 | 101.00 | 0 |
| Steady `c=20` | 3 | 24,787 | 1,238.6 | 16.04 | 15.08 | 26.81 | 33.16 | 78.18 | 0 |
| Steady `c=20` | 4 | 23,472 | 1,173.4 | 16.94 | 15.49 | 29.41 | 45.19 | 120.04 | 0 |
| Steady `c=20` | 5 | 21,358 | 1,066.8 | 18.62 | 17.40 | 31.93 | 41.52 | 81.97 | 0 |
| Steady `c=32` | 1 | 24,025 | 1,199.7 | 26.54 | 25.60 | 40.88 | 50.48 | 87.40 | 0 |
| Steady `c=32` | 2 | 22,963 | 1,147.3 | 27.77 | 26.74 | 43.34 | 53.22 | 96.11 | 0 |
| Steady `c=32` | 3 | 22,950 | 1,146.4 | 27.80 | 25.53 | 50.07 | 68.22 | 182.68 | 0 |
| Steady `c=32` | 4 | 19,230 | 960.5 | 33.19 | 25.67 | 67.95 | 198.33 | 483.75 | 0 |
| Steady `c=32` | 5 | 23,654 | 1,181.8 | 26.96 | 25.80 | 42.71 | 53.02 | 106.04 | 0 |
| Steady `c=64` | 1 | 24,635 | 1,229.5 | 51.88 | 50.10 | 70.19 | 84.12 | 121.42 | 0 |
| Steady `c=64` | 2 | 24,714 | 1,233.4 | 51.72 | 50.06 | 69.22 | 82.30 | 129.81 | 0 |
| Steady `c=64` | 3 | 23,956 | 1,195.5 | 53.38 | 51.23 | 74.03 | 91.56 | 134.02 | 0 |
| Steady `c=64` | 4 | 21,591 | 1,073.6 | 59.28 | 54.38 | 96.77 | 142.68 | 192.52 | 0 |
| Steady `c=64` | 5 | 24,118 | 1,202.8 | 53.02 | 51.33 | 71.57 | 81.89 | 108.56 | 0 |
| Idempotency Replay `c=64` | 1 | 27,947 | 1,825.1 | 34.28 | 32.99 | 46.48 | 65.49 | 116.82 | 0 |
| Idempotency Replay `c=64` | 2 | 28,944 | 1,883.2 | 33.11 | 32.75 | 41.17 | 47.07 | 70.19 | 0 |
| Idempotency Replay `c=64` | 3 | 26,048 | 1,693.0 | 36.83 | 34.89 | 51.92 | 57.72 | 75.78 | 0 |
| Idempotency Replay `c=64` | 4 | 28,806 | 1,863.3 | 33.27 | 32.14 | 46.36 | 54.30 | 78.89 | 0 |
| Idempotency Replay `c=64` | 5 | 28,721 | 1,870.7 | 33.37 | 32.88 | 42.30 | 49.64 | 83.46 | 0 |
| Open-Loop `150 req/s` | 1 | 3,001 | 150.0 | 3.88 | 3.72 | 5.42 | 6.97 | 13.12 | 0 |
| Open-Loop `150 req/s` | 2 | 3,001 | 150.0 | 3.06 | 2.96 | 3.88 | 5.41 | 10.26 | 0 |
| Open-Loop `150 req/s` | 3 | 3,001 | 150.0 | 4.96 | 3.02 | 18.52 | 33.44 | 84.66 | 0 |
| Open-Loop `150 req/s` | 4 | 3,000 | 150.0 | 3.16 | 2.91 | 4.80 | 8.13 | 19.77 | 0 |
| Open-Loop `150 req/s` | 5 | 3,000 | 150.0 | 3.05 | 2.91 | 4.04 | 6.09 | 15.05 | 0 |
| Ramping Stress | 1 | 37,299 | 1,065.6 | 40.63 | 36.02 | 90.34 | 114.87 | 160.05 | 0 |
| Ramping Stress | 2 | 43,211 | 1,234.5 | 35.05 | 30.85 | 76.97 | 89.88 | 132.57 | 0 |
| Ramping Stress | 3 | 40,735 | 1,163.7 | 37.20 | 32.35 | 80.66 | 97.16 | 140.07 | 0 |
| Ramping Stress | 4 | 38,042 | 1,086.9 | 39.84 | 36.65 | 82.58 | 99.67 | 145.38 | 0 |
| Ramping Stress | 5 | 42,007 | 1,200.2 | 36.07 | 31.84 | 78.44 | 94.57 | 128.82 | 0 |
