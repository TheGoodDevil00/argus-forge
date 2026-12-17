# Argus Forge (Go)

Idiomatic, concurrency-safe Go backend primitives for **Postgres, PgBouncer, SMTP, high-concurrency control, and data-intensive pipelines**, implementing all specifications, canonical SQL schemas, and conformance vectors in [`spec/`](../spec/README.md).

Module path: `github.com/TheGoodDevil00/argus-forge/go` (Go 1.26+).

## Packages

Layer boundaries are enforced by [`tests/unit/architecture_test.go`](tests/unit/architecture_test.go):

| Package | What it provides |
|---|---|
| `core/` | Structured `ArgusError` taxonomy & HTTP status mapping, injectable `Clock`, `OperationContext` deadlines/cancellation, `LifecycleManager`, masked `SecretStr` settings, compact JSON logging, `Metrics`, and canonical JSON hashing |
| `resilience/` | Fixed/Exponential/DecorrelatedJitter backoff, deadline-aware `RetryExecute` / `RetryPolicy`, `RunWithTimeout`, and generation-isolated `CircuitBreaker` |
| `concurrency/` | Dependency bulkheads (`ConcurrencyLimiter`), sharded token-bucket `TokenBucketRateLimiter`, bounded `WorkerPool`, `SingleFlight`, and 2-phase `IdempotencyExecutor` |
| `db/` | `pgxpool` `DatabaseEngine` (with PgBouncer transaction-mode `QueryExecModeCacheDescribe`), `SessionScope`, `40001`/`40P01` `RunInTxWithRetry`, CTE-backed `PostgresIdempotencyStore` + pipelined `ExecuteIdempotentTx`, `Repository`, keyset & offset pagination, bulk/COPY (`pgx.CopyFrom`), advisory/optimistic locking, lag-aware `ReadWriteRouter`, 3-phase `SKIP LOCKED` `OutboxRelay`, and advisory-locked DDL migrations |
| `mail/` | Header-safe MIME builder, autoescaped `html/template` + `text/template` renderer, SMTP reply classifier, pooled `SmtpTransport`, bounce/complaint `SuppressionStore`, `MailSender`, and durable outbox `MailDeliveryQueue` |
| `data/` | Channel/windowed batching, server-side cursor streaming, bounded multi-stage `PipelineBuilder`, resumable checkpoints, and `blake2b` deterministic partitioning |
| `testutil/` | `FakeClock` (virtual timers), `FakeMetrics`, and `FakeMailTransport` |
| `examples/httpadapter/` | `net/http` service adapter (`OrdersApp`) with `LifecycleManager`, `OperationContext` middleware, `/healthz`, `/orders`, optional micro-batch coalescer, and bounded replay cache |

## Quickstart

From `go/`:

```bash
# Offline static, architecture, conformance, unit, stress, example, and bench tests
go vet ./...
go test -race ./tests/unit ./tests/conformance ./tests/stress ./examples/... ./benchmarks/...

# Live Postgres 16 + Mailpit integration tests (direct and PgBouncer transaction mode)
docker compose -f ../deploy/docker-compose.yml up -d
ARGUS_RUN_INTEGRATION=1 go test -race ./tests/integration -count=1
ARGUS_RUN_INTEGRATION=1 ARGUS_TEST_PGBOUNCER=1 go test -race ./tests/integration -count=1

# Run the reference HTTP adapter (listens on :8080 by default)
go run ./examples/httpadapter/cmd
```

## Benchmark Summary

### AWS EC2 3-Node Spike & 1-Hour Soak

- **3-Node Spike (`c7i-flex.large` Go + `m7i-flex.large` DB/PgBouncer, `ap-south-1a`):** Sustained **`7,094.2 req/s`** for 2 full minutes (`8,114.2 req/s` ceiling calibration, `1,158,743` ACID Postgres orders + 20% outbox email, `0` server errors, `0` goroutine/heap/FD leaks). See [`deploy/SPIKE-TEST-RESULTS.md`](../deploy/SPIKE-TEST-RESULTS.md).
- **1-Hour Stability Soak (`2 × c7i-flex.large`):** `1,260,001` HTTP `201`s at `350.00 req/s` (`p50=2.58 ms`, `p99=8.59 ms`, flat `20 MiB` RSS, `0` errors).

### 2-vCPU Container k6 HTTP Suite (5-Run Mean vs. Python Baseline)

Measured with `grafana/k6:2.4.0` (`cpuset=2-11`) against `bench --mode http_e2e_server` pinned to `cpuset=0,1` / `1024m` (`POST /orders` + PgBouncer + 20% outbox email, `0` errors, `0` dropped iterations).

| Scenario | Reqs (Mean) | Throughput (req/s) | p50 (ms) | p99 (ms) | Delta vs. Python k6 |
|---|---:|---:|---:|---:|---|
| **Steady `c=20`** (`20s`) | 22,768 | 1,137.6 | 16.22 | 40.63 | **+269.9%** (`3.70x`) req/s (`p99 -73.6%`) |
| **Steady `c=32`** (`20s`) | 22,564 | 1,127.1 | 25.87 | 84.65 | **+254.7%** (`3.55x`) req/s (`p99 -58.1%`) |
| **Steady `c=64`** (`20s`) | 23,803 | 1,186.9 | 51.42 | 96.51 | **+276.9%** (`3.77x`) req/s (`p99 -76.4%`) |
| **Idempotency Replay `c=64`** (`15s`, 100 keys) | 28,093 | 1,827.1 | 33.13 | 54.85 | **+277.9%** (`3.78x`) req/s (`p99 -80.5%`) |
| **Open-Loop `150 req/s`** (`20s`) | 3,001 | 150.0 | 3.10 | 12.01 | `p50 -72.2%`, `p99 -91.0%` |
| **Ramping Stress** (`10->100` VUs, `35s`) | 40,259 | 1,150.2 | 33.54 | 99.23 | **+282.3%** (`3.82x`) req/s (`p99 -78.1%`) |

### 2-vCPU Component Benchmarks

| Component | Workload | Go Result | Delta vs. Python |
|---|---|---:|---|
| `WorkerPool` (`64` workers) | 2,000 jobs | 50,370 jobs/s (`0.040 s`) | **+64.6%** throughput |
| `CopyRecordsPostgres` / chunked / row | 5,000 / 5,000 / 500 rows | `0.011 s` / `0.027 s` / `0.100 s` | Parity COPY / **-32.5%** chunked / **-47.4%** row |
| `PaginateKeyset` vs. `OFFSET` | Depth 10k / 45k | `0.40 ms` / `0.48 ms` | **-45.9%** / **-35.1%** keyset latency |
| Pooled `SmtpTransport` (`10` conns) | 100 messages | 1,739.3 msg/s (`0.057 s`) | **+115.3%** throughput |

Full per-run tables (Runs 1–5) and hardware details live in [`docs/benchmarks.md`](../docs/benchmarks.md).
