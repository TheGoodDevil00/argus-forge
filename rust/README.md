# Argus Forge (Rust)

Production-grade Rust port of Argus Forge ([`spec/`](../spec/README.md)), preserving the enforced 6-layer architecture, state machines, conformance invariants, PostgreSQL/PgBouncer transaction-mode support, SMTP delivery pipeline, and Axum HTTP adapter semantics.

Targets **Rust 1.85+ (edition 2024)**.

## Module Layout

Layer boundaries are enforced by [`tests/architecture.rs`](tests/architecture.rs):

| Module | Path | Permitted Dependencies | Key Primitives |
|---|---|---|---|
| `core` | [`src/core/`](src/core/) | None | `ErrorCode`, `ArgusError`, `http_status_for_code`, `Clock`/`SystemClock`, `OperationContext`, `LifecycleManager`, `JsonLogger`/`AsyncJsonLogger`, `Metrics`/`NoopMetrics`, `SecretStr`, `EnvReader`, `CoreSettings`, canonical JSON hashing |
| `resilience` | [`src/resilience/`](src/resilience/) | `core` | `FixedBackoff`, `ExponentialBackoff`, `DecorrelatedJitterBackoff`, `run_with_timeout`, `RetryPolicy`/`retry_async`, `CircuitBreaker` (with RAII probe guard) |
| `concurrency` | [`src/concurrency/`](src/concurrency/) | `core`, `resilience` | `ConcurrencyLimiter`, `BulkheadRegistry`, `TokenBucketRateLimiter`, `SingleFlight`, `WorkerPool`, `IdempotencyExecutor`, `InMemoryIdempotencyStore` |
| `db` | [`src/db/`](src/db/) | `core`, `resilience` | `DatabaseEngine`, `DbSession`/`DbTx`, `run_in_tx_with_retry`, `PostgresIdempotencyStore`, `execute_idempotent_tx`, `OutboxWriter`/`OutboxRelay`, `paginate_keyset`/`paginate_offset`, `bulk_insert_chunks`/`bulk_upsert_chunks`/`copy_records_postgres`, `acquire_advisory_xact_lock`/`optimistic_update`, `Repository`, `ReadWriteRouter`, `run_sql_migrations`/`ensure_canonical_schema` |
| `data` | [`src/data/`](src/data/) | `core`, `resilience`, `concurrency`, `db` | `batch_async`, `windowed_batch_async`, `CheckpointStore`/`PostgresCheckpointStore`, `partition_int_range`/`hash_partition`, `PipelineBuilder`, `stream_batches`/`stream_rows` |
| `mail` | [`src/mail/`](src/mail/) | `core`, `resilience`, `concurrency`, `db` | `classify_smtp_reply`, `EmailMessageData`/`build_mime_message`, `TemplateRenderer`/`html_to_plain_text`, `SuppressionStore`/`PostgresSuppressionStore`, `SmtpTransport`, `MailSender`, `MailDeliveryQueue` |
| `testing` | [`src/testing/`](src/testing/) | `core`, `mail` | `FakeClock`, `FakeMetrics`, `FakeMailTransport` |
| `http_adapter` | [`src/http_adapter.rs`](src/http_adapter.rs) | Public API | Axum `OrdersApp` matching [`python/examples/05_http_asgi_adapter.py`](../python/examples/05_http_asgi_adapter.py) |

## Key Design Decisions

- **Async Runtime & HTTP (`tokio` + `axum`):** Multi-threaded `tokio` work-stealing runtime and `axum 0.8` with middleware `OperationContext` binding and `ErrorCode` -> HTTP status mapping.
- **PostgreSQL & PgBouncer Transaction Mode (`tokio-postgres` + `deadpool-postgres`):**
  - When `pgbouncer_transaction_mode = true` and `pgbouncer_prepared_statements = false`, `DbTx` uses unnamed single-roundtrip extended-protocol queries (`Client::query_typed`) to prevent prepared-statement collisions across PgBouncer server backends.
  - Per-transaction timeouts (`statement_timeout_ms`, `lock_timeout_ms`) run via `SELECT set_config(..., true)` and pipeline in 1 round-trip alongside idempotency acquisition (`tokio::join!`).
  - Streaming (`stream_batches` / `stream_rows`) uses PostgreSQL named portals (`bind` + `query_portal`) inside a transaction with zero leaked cursor state.
- **SMTP & Templates (`lettre` + `minijinja`):** Async pooled TLS/STARTTLS/plain SMTP guarded by `ConcurrencyLimiter` and auto-suppression of 5xx hard bounces, paired with strict `.html`/`.xml` autoescaping via `minijinja`.

## Quickstart

From `rust/`:

```bash
# Offline format, clippy, architecture, conformance, unit, and stress gates
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --tests

# Live Postgres 16 + Mailpit integration tests (direct and PgBouncer transaction mode)
docker compose -f ../deploy/docker-compose.yml up -d
ARGUS_RUN_INTEGRATION=1 cargo test --test integration -- --ignored --test-threads=1
ARGUS_RUN_INTEGRATION=1 ARGUS_TEST_PGBOUNCER=1 cargo test --test integration -- --ignored --test-threads=1

# Run the Axum HTTP adapter example (listens on 127.0.0.1:8080)
cargo run --example http_adapter
```

### Containerized Benchmark Build

Build from the repository root:

```bash
docker build -f rust/benchmarks/Dockerfile.bench -t argus-rust-bench .
```

## Benchmark Summary (2-vCPU Stack)

Measured with `grafana/k6:2.4.0` (`cpuset=2-11`) against `argus-bench --mode http_e2e_server` (`axum 0.8`, `POST /orders`, PgBouncer transaction mode, 20% outbox email) pinned to `cpuset=0,1` / `1024m`. `0` HTTP errors and `0` dropped iterations across all 5 runs:

| Scenario | Throughput (req/s) | p50 (ms) | p99 (ms) | Delta vs. Python k6 |
|---|---:|---:|---:|---|
| **Steady `c=20`** (`20s`) | **1,206.5** | 15.28 | 40.51 | **+292.3%** (`3.92x`) req/s (`p99 -73.7%`) |
| **Steady `c=32`** (`20s`) | **1,226.4** | 24.90 | 59.70 | **+285.9%** (`3.86x`) req/s (`p99 -70.5%`) |
| **Steady `c=64`** (`20s`) | **1,325.3** | 46.76 | 83.45 | **+320.9%** (`4.21x`) req/s (`p99 -79.6%`) |
| **Idempotency Replay `c=64`** (`15s`, 100 keys) | **1,983.6** | 31.07 | 49.42 | **+310.2%** (`4.10x`) req/s (`p99 -82.4%`) |
| **Open-Loop `150 req/s`** (`20s`) | **150.0** | 2.82 | 9.58 | `p50 -74.8%`, **`p99 -92.8%`** |
| **Ramping Stress** (`10->100` VUs, `35s`) | **1,218.1** | 32.43 | 87.53 | **+304.9%** (`4.05x`) req/s (`p99 -80.7%`) |

Full component numbers, per-run tables (Runs 1–5), and methodology live in [`docs/benchmarks.md`](../docs/benchmarks.md).
