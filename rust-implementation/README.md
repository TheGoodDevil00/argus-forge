# Argus Forge — Rust Implementation

A complete, production-quality Rust port of Argus Forge ([`spec/`](../spec/)), preserving the layered architecture, state machines, conformance invariants, PostgreSQL/PgBouncer transaction-mode support, SMTP delivery pipeline, and HTTP ASGI adapter semantics in [`python/examples/05_http_asgi_adapter.py`](../python/examples/05_http_asgi_adapter.py).

## Architecture & Module Layout

Layer boundaries follow `AGENTS.md` Section 1 and are enforced by [`tests/architecture.rs`](tests/architecture.rs):

| Module | Path | Permitted Internal Dependencies | Key Primitives |
|---|---|---|---|
| `core` | [`src/core/`](src/core/) | None | `ErrorCode`, `ArgusError`, `http_status_for_code`, `Clock`/`SystemClock`, `OperationContext`, `LifecycleManager`, `JsonLogger`/`AsyncJsonLogger`, `Metrics`/`NoopMetrics`, `SecretStr`, `EnvReader`, `CoreSettings` |
| `resilience` | [`src/resilience/`](src/resilience/) | `core` | `FixedBackoff`, `ExponentialBackoff`, `DecorrelatedJitterBackoff`, `run_with_timeout`, `RetryPolicy`/`retry_async`, `CircuitBreaker` (with RAII probe guard) |
| `concurrency` | [`src/concurrency/`](src/concurrency/) | `core`, `resilience` | `ConcurrencyLimiter`, `BulkheadRegistry`, `TokenBucketRateLimiter`, `SingleFlight`, `WorkerPool`, `IdempotencyExecutor`, `InMemoryIdempotencyStore`, `canonical_json_bytes`, `compute_request_hash` |
| `db` | [`src/db/`](src/db/) | `core`, `resilience` | `DatabaseEngine`, `DbSession`/`DbTx`, `run_in_tx_with_retry`, `PostgresIdempotencyStore`, `execute_idempotent_tx`, `OutboxWriter`/`OutboxRelay`, `paginate_keyset`/`paginate_offset`, `bulk_insert_chunks`/`bulk_upsert_chunks`/`copy_records_postgres`, `acquire_advisory_xact_lock`/`optimistic_update`, `Repository`, `ReadWriteRouter`, `run_sql_migrations`/`ensure_canonical_schema` |
| `data` | [`src/data/`](src/data/) | `core`, `resilience`, `concurrency`, `db` | `batch_async`, `windowed_batch_async`, `CheckpointStore`/`InMemoryCheckpointStore`/`PostgresCheckpointStore`, `partition_int_range`/`hash_partition`/`group_by_partition`, `PipelineBuilder`, `stream_batches`/`stream_rows` |
| `mail` | [`src/mail/`](src/mail/) | `core`, `resilience`, `concurrency`, `db` | `classify_smtp_reply`, `EmailMessageData`/`build_mime_message`, `TemplateRenderer`/`html_to_plain_text`, `SuppressionStore`/`InMemorySuppressionStore`/`PostgresSuppressionStore`, `SmtpTransport`, `MailSender`, `MailDeliveryQueue` |
| `testing` | [`src/testing/`](src/testing/) | `core`, `mail` | `FakeClock`, `FakeMetrics`, `FakeMailTransport` |
| `http_adapter` | [`src/http_adapter.rs`](src/http_adapter.rs) | Library public API | Axum `OrdersApp` matching `05_http_asgi_adapter.py` |

## Key Design & Crate Decisions

- **Async Runtime & HTTP (`tokio` + `axum`):** Multi-threaded `tokio` work-stealing runtime and `axum` `0.8` for zero-cost async handlers, middleware correlation/deadline binding (`OperationContext`), and clean `ErrorCode` -> HTTP status mapping.
- **PostgreSQL & PgBouncer Transaction Mode (`tokio-postgres` + `deadpool-postgres`):**
  - When `pgbouncer_transaction_mode = true` and `pgbouncer_prepared_statements = false`, `DbTx` executes unnamed single-roundtrip extended-protocol queries via `Client::query_typed` (`Parse("") + Bind + Describe + Execute + Sync`) rather than named `PREPARE`, preventing prepared-statement collisions across pooled PgBouncer server backends.
  - Per-transaction timeouts (`statement_timeout_ms`, `lock_timeout_ms`) run inside transactions via `SELECT set_config(..., true)` and pipeline in 1 network round-trip alongside idempotency acquisition (`tokio::join!`) in [`src/db/idempotency.rs`](src/db/idempotency.rs).
  - `use_null_pool` defaults to `pgbouncer_transaction_mode` (`NullPool` via immediate `deadpool_postgres::Object::take` on drop) or `Some(false)` for fixed-pool deployments where `processes * (pool_size + max_overflow) < MAX_CLIENT_CONN`.
  - Streaming (`stream_batches` / `stream_rows`) executes PostgreSQL named portals (`bind` + `query_portal`) inside a transaction with zero unclosed cursor state.
- **SMTP & Templates (`lettre` + `minijinja`):** Async TLS/STARTTLS/plain pooled SMTP transport via `lettre::AsyncSmtpTransport` guarded by a `ConcurrencyLimiter` bulkhead and classified by `classify_smtp_reply` (auto-suppressing permanent 5xx hard bounces). Jinja2-compatible strict template rendering with `.html`/`.xml` autoescaping via `minijinja`.

## Prerequisites & Verification Commands

### Offline Gates (No Docker Required)

From `rust-implementation/`:

```powershell
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --test architecture --test conformance --test unit --test stress
```

### Integration Gates (Docker Stack Required)

Start the Docker stack (`postgres:16-alpine` on `5432`, `pgbouncer` transaction mode on `6432`, `mailpit` on `1025`/`8025`) from repo root:

```powershell
docker compose -f deploy/docker-compose.yml up -d
```

Run live integration tests in `rust-implementation/` (direct Postgres + Mailpit, then PgBouncer transaction mode):

```powershell
$env:ARGUS_RUN_INTEGRATION = "1"
Remove-Item Env:ARGUS_TEST_PGBOUNCER -ErrorAction SilentlyContinue
cargo test --test integration

$env:ARGUS_TEST_PGBOUNCER = "1"
cargo test --test integration
```

Run the Axum HTTP adapter example:

```powershell
cargo run --example http_adapter
```

## Section 6 Benchmarks & Baseline Comparison

### Methodology

Benchmarks are implemented in [`src/bin/bench.rs`](src/bin/bench.rs) and containerized via [`benchmarks/Dockerfile.bench`](benchmarks/Dockerfile.bench) to match the 2-vCPU / 4 GiB Docker topology (`postgres` `cpuset=0,1` / `cpus=2.0` / `2560 MiB`, `pgbouncer` `256 MiB`, `mailpit` `256 MiB`, backend container `--cpuset-cpus=0,1 --cpus=2.0 --memory=1024m` on `deploy_default`):

```powershell
# Build from repository root using a clean context
cmd /c "tar.exe --exclude=rust-implementation/target -cf - spec/schema rust-implementation/Cargo.toml rust-implementation/src rust-implementation/examples rust-implementation/benchmarks/Dockerfile.bench | docker build -f rust-implementation/benchmarks/Dockerfile.bench -t argus-rust-bench -"

# Component equivalents (2-vCPU Linux container)
docker run --rm --cpuset-cpus=0,1 --cpus=2.0 --memory=1024m argus-rust-bench --mode worker_pool
docker run --rm --network deploy_default --cpuset-cpus=0,1 --cpus=2.0 --memory=1024m argus-rust-bench --mode bulk --dsn "postgresql://argus:argus@postgres:5432/argus_forge"
docker run --rm --network deploy_default --cpuset-cpus=0,1 --cpus=2.0 --memory=1024m argus-rust-bench --mode pagination --dsn "postgresql://argus:argus@postgres:5432/argus_forge"
docker run --rm --network deploy_default --cpuset-cpus=0,1 --cpus=2.0 --memory=1024m argus-rust-bench --mode smtp --smtp-host mailpit --smtp-port 1025
```

For E2E (`execute_idempotent_tx` + PgBouncer `use_null_pool=false` `pool_size=24, max_overflow=12` + `ConcurrencyLimiter(64)` + `TokenBucketRateLimiter` + `OutboxRelay` with 20% transactional email delivery to Mailpit):

```powershell
docker run -d --name argus-rust-e2e --network deploy_default --cpuset-cpus=0,1 --cpus=2.0 --memory=1024m argus-rust-bench --mode e2e_server --host 0.0.0.0 --port 9002 --dsn "postgresql://argus:argus@pgbouncer:5432/argus_forge" --pgbouncer --smtp-host mailpit --smtp-port 1025
docker run --rm --network deploy_default argus-rust-bench --mode loadgen --host argus-rust-e2e --port 9002 --concurrency 20 --requests 1200 --email-ratio 0.2
```

### Measured End-to-End Results (2-vCPU Stack, 20% Outbox Email)

| Scenario | Python Baseline ([`README.md`](../README.md)) | Go ([`go-implementation`](../go-implementation/README.md)) | Rust (Measured) | Rust vs. Python Delta | Errors |
|---|---:|---:|---:|---:|---:|
| **Baseline NullPool** (`c=32`, 1500 reqs) | `72.9 req/s` (`p50 436.91 ms`, `p99 489.22 ms`) | — | **`477.8 req/s`** (`p50 65.30 ms`, `p99 103.50 ms`) | **`+555.4%`** (`6.55x`), p50 `-85.1%` | `0` (`0.0%`) |
| **Warm Pool** (`c=20`, 1200 reqs, warmed) | `242.5 req/s` (`p50 78.23 ms`, `p99 148.81 ms`) | `1,096.0 req/s` (`p50 16.66 ms`, `p99 44.50 ms`) | **`893.0 req/s`** (`p50 21.32 ms`, `p99 47.83 ms`)* | **`+268.2%`** (`3.68x`), p50 `-72.7%` | `0` (`0.0%`) |
| **Warm Pool** (`c=32`, 1200 reqs) | `225.6 req/s` (`p50 133.09 ms`, `p99 245.09 ms`) | `979.6 req/s` (`p50 30.68 ms`, `p99 68.46 ms`) | **`941.3 req/s`** (`p50 33.34 ms`, `p99 55.09 ms`) | **`+317.2%`** (`4.17x`), p50 `-74.9%` | `0` (`0.0%`) |
| **Idempotency Replay** (`c=64`, 1500 reqs) | `330.7 req/s` (`p50 179.86 ms`, `p99 316.91 ms`) | `1,612.2 req/s` (`p50 36.29 ms`, `p99 55.32 ms`) | **`1,372.5 req/s`** (`p50 44.44 ms`, `p99 71.62 ms`) | **`+315.0%`** (`4.15x`), p50 `-75.3%` | `0` (`0.0%`) |
| **Sustained Load** (`c=20`, 30s Rust / 60s Py) | `229.9 req/s` (`p50 82.74 ms`, `p99 164.30 ms`) | `1,078.3 req/s` (`p50 17.48 ms`, `p99 38.58 ms`) | **`930.6 req/s`** (`p50 20.33 ms`, `p99 45.91 ms`, 27,925 reqs) | **`+304.8%`** (`4.05x`), p50 `-75.4%` | `0` (`0.0%`) |

*\*Cold un-warmed `c=20` initial burst measured `806.4 req/s` (`p50 21.21 ms`, `p99 86.95 ms`, `+232.5%` vs Python).*

### Measured Component Results (2-vCPU Stack)

| Component Benchmark | Python Baseline | Go | Rust (Measured) | Rust vs. Python Delta |
|---|---:|---:|---:|---:|
| **`WorkerPool` (64 workers, 2000 jobs, 1 ms)** | `30,599 jobs/s` (`0.065 s`) | `50,370 jobs/s` (`0.040 s`) | `28,051 jobs/s` (`0.071 s`)** | `-8.3%` (WSL2 timer tick bound)** |
| **Bulk Postgres `COPY` (5000 rows)** | `0.011 s` | `0.011 s` | **`0.011 s`** | `0.0%` (WAL/wire saturated) |
| **Bulk Chunked `INSERT` (5000 rows)** | `0.040 s` | `0.027 s` | **`0.027 s`** | **`-32.5%` time** (`+48.1%` faster) |
| **Bulk Row-by-Row `INSERT` (500 rows)** | `0.190 s` | `0.100 s` | **`0.116 s`** | **`-38.9%` time** (`+63.8%` faster) |
| **Pagination Keyset vs. Offset (50k rows, depth 10,000)** | `0.74 ms` vs `5.50 ms` | `0.40 ms` vs `1.28 ms` | **`1.02 ms`** vs `3.16 ms` | `-67.7%` vs Rust `OFFSET` |
| **Pagination Keyset vs. Offset (50k rows, depth 45,000)** | `0.74 ms` vs `3.52 ms` | `0.48 ms` vs `4.47 ms` | **`1.71 ms`** vs `6.00 ms` | `-71.5%` vs Rust `OFFSET` |
| **Pooled `SmtpTransport` (10 conns, 100 msgs)** | `807.7 msg/s` (`0.124 s`) | `1,739.3 msg/s` (`0.057 s`) | **`1,195.7 msg/s`** (`0.084 s`) | **`+48.0%` msg/s** |

*\*\*`WorkerPool` scaling on this WSL2 Linux kernel measured `463 jobs/s` at `workers=1` (`4.316 s` for 2,000 sequential `1ms` sleeps = ~`2.16 ms` actual sleep per `1 ms` request due to WSL2 virtualized clock/timer slack, giving `1,854 jobs/s` at `workers=4` and `7,410 jobs/s` at `workers=16`).*

### Measured k6 HTTP Results (2-vCPU Stack, 5-Run Mean, `axum` vs. Python & Go)

Measured across 5 independent runs with `grafana/k6:latest` (`cpuset=2-11`) against `argus-bench --mode http_e2e_server` (`POST /orders`, `axum 0.8`, PgBouncer transaction mode, `OutboxRelay` 20% email) pinned to `cpuset=0,1` / `1024m` ([../benchmarks/k6/orders_bench.js](../benchmarks/k6/orders_bench.js)). All 5 runs recorded `0` errors, `0` dropped iterations for Go/Rust (`13` dropped in Python Run 4 `open_loop_150rps`), and `100` DB rows on `replay_c64`.

| Scenario | Python k6 ([`README.md`](../README.md)) | Go k6 ([`go-implementation`](../go-implementation/README.md)) | Rust k6 (Measured) | Rust vs. Python Delta | Errors |
|---|---:|---:|---:|---:|---:|
| **Steady `c=20`** (`20s`) | `307.6 req/s` (`p50 62.22 ms`, `p95 112.64 ms`, `p99 153.86 ms`) | `1,137.6 req/s` (`p50 16.22 ms`, `p95 30.03 ms`, `p99 40.63 ms`) | **`1,206.5 req/s`** (`p50 15.28 ms`, `p95 28.03 ms`, `p99 40.51 ms`) | **`+292.3%`** (`3.92x`), `p50 -75.4%`, `p99 -73.7%` | `0` (`0.0%`) |
| **Steady `c=32`** (`20s`) | `317.8 req/s` (`p50 95.51 ms`, `p95 156.72 ms`, `p99 202.26 ms`) | `1,127.1 req/s` (`p50 25.87 ms`, `p95 48.99 ms`, `p99 84.65 ms`) | **`1,226.4 req/s`** (`p50 24.90 ms`, `p95 42.13 ms`, `p99 59.70 ms`) | **`+285.9%`** (`3.86x`), `p50 -73.9%`, `p99 -70.5%` | `0` (`0.0%`) |
| **Steady `c=64`** (`20s`) | `314.9 req/s` (`p50 188.56 ms`, `p95 333.60 ms`, `p99 409.37 ms`) | `1,186.9 req/s` (`p50 51.42 ms`, `p95 76.36 ms`, `p99 96.51 ms`) | **`1,325.3 req/s`** (`p50 46.76 ms`, `p95 64.57 ms`, `p99 83.45 ms`) | **`+320.9%`** (`4.21x`), `p50 -75.2%`, `p99 -79.6%` | `0` (`0.0%`) |
| **Idempotency Replay `c=64`** (`15s`, `100` keys) | `483.5 req/s` (`p50 115.22 ms`, `p95 233.10 ms`, `p99 281.14 ms`) | `1,827.1 req/s` (`p50 33.13 ms`, `p95 45.65 ms`, `p99 54.85 ms`) | **`1,983.6 req/s`** (`p50 31.07 ms`, `p95 40.75 ms`, `p99 49.42 ms`) | **`+310.2%`** (`4.10x`), `p50 -73.0%`, `p99 -82.4%` | `0` (`0.0%`) |
| **Open-Loop `150 req/s`** (`20s` arrival rate) | `149.8 req/s` (`p50 11.18 ms`, `p95 53.81 ms`, `p99 133.09 ms`) | `150.0 req/s` (`p50 3.10 ms`, `p95 7.33 ms`, `p99 12.01 ms`) | **`150.0 req/s`** (`p50 2.82 ms`, `p95 5.40 ms`, `p99 9.58 ms`) | `p50 -74.8%`, **`p99 -92.8%`** (`13.9x` lower p99) | `0` (`0.0%`) |
| **Ramping Stress** (`10→20→50→100→0` VUs, `35s`) | `300.9 req/s` (`p50 120.00 ms`, `p95 353.09 ms`, `p99 452.59 ms`) | `1,150.2 req/s` (`p50 33.54 ms`, `p95 81.80 ms`, `p99 99.23 ms`) | **`1,218.1 req/s`** (`p50 32.43 ms`, `p95 71.85 ms`, `p99 87.53 ms`) | **`+304.9%`** (`4.05x`), `p50 -73.0%`, `p99 -80.7%` | `0` (`0.0%`) |

### k6 HTTP Per-Run Results (Runs 1–5)

| Scenario | Run | Reqs | Throughput (req/s) | avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | max (ms) | Dropped |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Steady `c=20` | 1 | 22,512 | 1,125.1 | 17.65 | 16.34 | 31.36 | 43.75 | 66.56 | 0 |
| Steady `c=20` | 2 | 26,674 | 1,332.6 | 14.90 | 14.30 | 23.79 | 29.74 | 61.23 | 0 |
| Steady `c=20` | 3 | 22,179 | 1,108.2 | 17.93 | 15.97 | 30.38 | 50.19 | 219.80 | 0 |
| Steady `c=20` | 4 | 23,324 | 1,165.8 | 17.04 | 15.17 | 30.08 | 48.01 | 124.53 | 0 |
| Steady `c=20` | 5 | 26,035 | 1,301.1 | 15.26 | 14.62 | 24.56 | 30.87 | 67.78 | 0 |
| Steady `c=32` | 1 | 25,267 | 1,262.6 | 25.22 | 24.60 | 38.18 | 48.10 | 86.04 | 0 |
| Steady `c=32` | 2 | 25,907 | 1,294.2 | 24.61 | 24.07 | 37.44 | 50.08 | 80.98 | 0 |
| Steady `c=32` | 3 | 22,021 | 1,100.0 | 28.96 | 26.47 | 53.53 | 86.49 | 120.88 | 0 |
| Steady `c=32` | 4 | 23,658 | 1,181.9 | 26.96 | 25.10 | 45.18 | 70.67 | 267.41 | 0 |
| Steady `c=32` | 5 | 25,888 | 1,293.5 | 24.63 | 24.29 | 36.33 | 43.15 | 80.37 | 0 |
| Steady `c=64` | 1 | 27,013 | 1,347.9 | 47.31 | 46.20 | 61.81 | 73.90 | 123.37 | 0 |
| Steady `c=64` | 2 | 28,030 | 1,398.6 | 45.61 | 44.77 | 58.06 | 66.46 | 90.33 | 0 |
| Steady `c=64` | 3 | 26,669 | 1,331.0 | 47.92 | 46.89 | 61.59 | 75.49 | 102.59 | 0 |
| Steady `c=64` | 4 | 23,692 | 1,182.0 | 53.97 | 50.09 | 81.78 | 131.05 | 243.65 | 0 |
| Steady `c=64` | 5 | 27,394 | 1,367.1 | 46.66 | 45.86 | 59.61 | 70.35 | 98.77 | 0 |
| Idempotency Replay `c=64` | 1 | 26,675 | 1,731.6 | 35.91 | 35.07 | 47.51 | 59.31 | 108.12 | 0 |
| Idempotency Replay `c=64` | 2 | 31,677 | 2,068.3 | 30.25 | 29.80 | 38.65 | 45.82 | 63.06 | 0 |
| Idempotency Replay `c=64` | 3 | 30,692 | 2,007.6 | 31.20 | 30.86 | 39.02 | 45.42 | 63.49 | 0 |
| Idempotency Replay `c=64` | 4 | 31,680 | 2,067.5 | 30.23 | 29.69 | 38.94 | 45.90 | 75.39 | 0 |
| Idempotency Replay `c=64` | 5 | 31,286 | 2,043.2 | 30.61 | 29.92 | 39.64 | 50.63 | 77.39 | 0 |
| Open-Loop `150 req/s` | 1 | 3,000 | 150.0 | 3.16 | 2.95 | 4.41 | 6.40 | 19.61 | 0 |
| Open-Loop `150 req/s` | 2 | 3,001 | 150.0 | 4.11 | 2.83 | 10.86 | 24.07 | 77.22 | 0 |
| Open-Loop `150 req/s` | 3 | 3,001 | 150.0 | 2.92 | 2.73 | 4.03 | 6.00 | 14.89 | 0 |
| Open-Loop `150 req/s` | 4 | 3,001 | 150.0 | 2.92 | 2.78 | 3.91 | 5.75 | 12.14 | 0 |
| Open-Loop `150 req/s` | 5 | 3,000 | 150.0 | 2.92 | 2.80 | 3.79 | 5.69 | 9.73 | 0 |
| Ramping Stress | 1 | 43,273 | 1,236.3 | 35.00 | 31.49 | 73.43 | 84.40 | 114.33 | 0 |
| Ramping Stress | 2 | 41,385 | 1,182.3 | 36.60 | 32.92 | 70.78 | 87.23 | 246.10 | 0 |
| Ramping Stress | 3 | 39,363 | 1,124.6 | 38.50 | 36.79 | 72.05 | 89.71 | 198.06 | 0 |
| Ramping Stress | 4 | 44,516 | 1,271.8 | 34.02 | 30.56 | 71.71 | 85.86 | 120.86 | 0 |
| Ramping Stress | 5 | 44,655 | 1,275.7 | 33.92 | 30.40 | 71.29 | 90.44 | 128.57 | 0 |
