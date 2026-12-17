# Argus Forge

[![CI](https://github.com/TheGoodDevil00/argus-forge/actions/workflows/ci.yml/badge.svg)](https://github.com/TheGoodDevil00/argus-forge/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.12+](https://img.shields.io/badge/Python-3.12%2B-3776AB.svg)](python/)
[![Go 1.26+](https://img.shields.io/badge/Go-1.26%2B-00ADD8.svg)](go/)
[![Rust 1.85+](https://img.shields.io/badge/Rust-1.85%2B-DEA584.svg)](rust/)

**Spec-first, async-native backend primitives for PostgreSQL, PgBouncer, SMTP, resilience, and high-concurrency pipelines — verified identically across Python, Go, and Rust.**

Most backend services end up rewriting the same failure-prone plumbing: idempotency keys that race under `READ COMMITTED`, outbox pollers that hold database locks across outbound HTTP/SMTP calls, connection pools that silently break behind PgBouncer transaction pooling, or retry loops that ignore request deadlines.

Argus Forge implements these primitives once as **language-neutral specifications, canonical PostgreSQL schemas, and conformance test vectors** ([`spec/`](spec/README.md)), then ships idiomatic, zero-framework-lock-in libraries in **Python**, **Go**, and **Rust** backed by live PostgreSQL 16, PgBouncer, and Mailpit integration tests.

---

## Architecture

Layer boundaries are strictly acyclic and enforced automatically in CI (`import-linter` in Python, AST/source checks in Go and Rust):

```mermaid
graph LR
    subgraph Spec ["spec/ (Language-Neutral Contract)"]
        S1["15 Component Specs"]
        S2["4 Canonical SQL Schemas"]
        S3["7 Conformance Vector Suites"]
    end

    subgraph Layers ["Enforced 6-Layer DAG (Python · Go · Rust)"]
        core["core<br/>stdlib only"]
        resilience["resilience<br/>timeouts · retry · breaker"]
        concurrency["concurrency<br/>bulkheads · rate limit · pools"]
        db["db<br/>PgBouncer · idempotency · outbox"]
        data["data<br/>pipelines · streaming · checkpoints"]
        mail["mail<br/>MIME · pooled SMTP · suppression"]

        resilience --> core
        concurrency --> resilience
        db --> resilience
        data --> concurrency
        data --> db
        mail --> db
        mail --> concurrency
    end

    Spec -.->|100% vector parity| Layers
```

- **`core/`** imports standard library modules only and never depends on any sibling package.
- **`db/`** never depends on `concurrency/`, `mail/`, or `data/`.
- **`OperationContext`** threads correlation IDs, monotonic deadlines, and cooperative cancellation down through every layer — inner timeouts shrink deadlines rather than extending them.

See [`docs/architecture.md`](docs/architecture.md) and [`docs/adr/`](docs/adr/0001-spec-first-monorepo.md) for the design rationale.

---

## What's Inside

| Layer | Primitives | Spec |
|---|---|---|
| **`core`** | Structured `ArgusError` taxonomy & HTTP status mapping, injectable `Clock`, `OperationContext` deadlines/cancellation, LIFO `LifecycleManager`, masked `SecretStr` settings, structured JSON logger, `Metrics` protocol, canonical JSON request hashing | [`errors-and-telemetry.md`](spec/components/errors-and-telemetry.md) · [`operation-context.md`](spec/components/operation-context.md) |
| **`resilience`** | Fixed, Exponential, and DecorrelatedJitter backoff; deadline-aware `RetryPolicy`; cooperative `run_with_timeout`; generation-isolated `CircuitBreaker` (stale `HALF_OPEN` probes cannot corrupt newer cycles) | [`retry-backoff.md`](spec/components/retry-backoff.md) · [`circuit-breaker.md`](spec/components/circuit-breaker.md) |
| **`concurrency`** | Permit-leak-free `ConcurrencyLimiter` bulkheads, token-bucket `RateLimiter`, bounded `WorkerPool`, `SingleFlight` deduplication, 2-phase `IdempotencyExecutor` for external HTTP/RPC I/O | [`concurrency-limiter.md`](spec/components/concurrency-limiter.md) · [`rate-limiter.md`](spec/components/rate-limiter.md) · [`worker-pool.md`](spec/components/worker-pool.md) · [`single-flight.md`](spec/components/single-flight.md) |
| **`db`** | PgBouncer transaction-mode `DatabaseEngine` (`NullPool` or warm client pool, unnamed queries, per-tx `set_config` timeouts), `40001`/`40P01` tx retry, single-CTE atomic `execute_idempotent_tx` + `PostgresIdempotencyStore`, 3-phase lease/CAS `FOR UPDATE SKIP LOCKED` `OutboxRelay`, typed keyset pagination, bulk `COPY`, advisory/optimistic locking, lag-aware R/W router, advisory-locked migrations | [`database-engine.md`](spec/components/database-engine.md) · [`idempotency.md`](spec/components/idempotency.md) · [`outbox.md`](spec/components/outbox.md) · [`keyset-pagination.md`](spec/components/keyset-pagination.md) · [`read-write-router.md`](spec/components/read-write-router.md) |
| **`mail`** | Header-injection-safe MIME builder, autoescaped HTML/text templates, RFC SMTP reply classifier, pooled `SmtpTransport` with idle `NOOP` gating, bounce/complaint `SuppressionStore`, `MailSender`, durable outbox `MailDeliveryQueue` | [`smtp-delivery.md`](spec/components/smtp-delivery.md) |
| **`data`** | Size and time-windowed async batching, server-side cursor streaming, abort-safe bounded multi-stage `PipelineBuilder`, resumable Postgres `CheckpointStore`, deterministic `BLAKE2b` partitioning | [`pipeline-and-checkpoints.md`](spec/components/pipeline-and-checkpoints.md) |

---

## Engineering Highlights

### Atomic Idempotency + Transactional Outbox in One WAL Commit

For pure-DB mutations, `execute_idempotent_tx` reclaims expired keys inline with a single CTE (`INSERT ... ON CONFLICT DO UPDATE ... WHERE expires_at <= clock_timestamp()`), handles `READ COMMITTED` MVCC races without blocking concurrent replays, and commits the domain write, idempotency record, and outbox event atomically:

```python
from sqlalchemy import insert
from argus_forge import (
    OperationContext,
    OutboxWriter,
    execute_idempotent_tx,
    use_context,
)

outbox = OutboxWriter()

with use_context(OperationContext.create(correlation_id=request_id, timeout_seconds=5.0)):
    async def create_order(session):
        order_id = (
            await session.execute(insert(orders).values(sku=payload["sku"]).returning(orders.c.id))
        ).scalar_one()
        await outbox.enqueue(session, topic="order.created", payload={"order_id": order_id})
        return {"order_id": int(order_id), "sku": payload["sku"]}

    # 1 transaction, 1 WAL commit. Replays return the cached response with 0 duplicate writes;
    # reusing the same key with a different payload raises IdempotencyConflictError (HTTP 409).
    result = await execute_idempotent_tx(
        db.session_factory,
        idempotency_key,
        request_payload=payload,
        fn=create_order,
    )
```

Meanwhile, `OutboxRelay` claims rows in a short `FOR UPDATE SKIP LOCKED` transaction with a lease + `claim_version`, **releases all database locks before invoking handlers**, re-binds the original `correlation_id`, and finalizes with optimistic CAS updates. For handlers that must call external HTTP/RPC APIs before writing to Postgres, pair `IdempotencyExecutor` with `PostgresIdempotencyStore` (2-phase lock outside DB transactions).

---

## Verified Benchmarks

All runs below use real PostgreSQL 16 (`synchronous_commit = on`, `fsync = on`), PgBouncer (`POOL_MODE = transaction`), atomic idempotent `POST /orders` writes, and `OutboxRelay` delivering 20% transactional emails to Mailpit.

### AWS EC2 3-Node Go Spike Test (`7,094.2 req/s` Sustained Peak)

3 isolated nodes in `ap-south-1a` (`c7i-flex.large` 2-vCPU Go backend, `m7i-flex.large` 2-vCPU Postgres/PgBouncer/Mailpit, `m7i-flex.large` k6 load generator). Calibrated `c=128` ceiling: **`8,114.2 req/s`** (`0` errors). Full report: [`deploy/SPIKE-TEST-RESULTS.md`](deploy/SPIKE-TEST-RESULTS.md).

| Phase | Duration | Throughput | Server Errors | p50 | p99 |
|---|---|---:|---:|---:|---:|
| Warm-up (`810 req/s` target) | 2 min | **805.1 req/s** | 0 | 2.08 ms | 6.37 ms |
| **Peak Hold (`7,150 req/s` target)** | **2 min** | **7,094.2 req/s** | **0** | **23.53 ms** | **118.30 ms** |
| Post-Drain Recovery (`810 req/s`) | 3 min | **810.0 req/s** | 0 | 2.09 ms | 8.07–11.75 ms |

- **`1,158,743`** total orders = **`1,158,743`** `COMPLETED` idempotency keys (`1:1` ACID match), `65,267` peak buffered outbox emails drained to `0` in `106s`, and post-test Go heap/goroutines/FDs returned exactly to baseline (`17` goroutines, `78` FDs, `42 MiB` live heap).

### 2-vCPU Cross-Language k6 Comparison (5-Run Mean)

Identical containerized `POST /orders` + PgBouncer + 20% outbox email backends pinned to `2 vCPU / 1 GiB RAM` (`cpuset=0,1`), driven by `grafana/k6:2.4.0` (`cpuset=2-11`). `0` HTTP errors across all 5 runs for every language:

| Scenario | Python (`uvicorn`) | Go (`net/http`) | Rust (`axum`) |
|---|---:|---:|---:|
| **Steady `c=64`** (`20s`) | `314.9 req/s` (`p99 409.4 ms`) | `1,186.9 req/s` (`p99 96.5 ms`) | **`1,325.3 req/s`** (`p99 83.5 ms`) |
| **Idempotency Replay `c=64`** (`15s`, 100 keys) | `483.5 req/s` (`p99 281.1 ms`) | `1,827.1 req/s` (`p99 54.9 ms`) | **`1,983.6 req/s`** (`p99 49.4 ms`) |
| **Open-Loop `150 req/s`** (`20s`) | `p50 11.18 ms` / `p99 133.1 ms` | `p50 3.10 ms` / `p99 12.0 ms` | **`p50 2.82 ms` / `p99 9.6 ms`** |
| **Ramping Stress** (`10->100` VUs, `35s`) | `300.9 req/s` (`p99 452.6 ms`) | `1,150.2 req/s` (`p99 99.2 ms`) | **`1,218.1 req/s`** (`p99 87.5 ms`) |

### Additional Verified Campaigns

- **AWS EC2 1-Hour Go Soak (`2 × c7i-flex.large`):** `1,260,001` HTTP `201`s at `350.00 req/s`, `0` errors, `p50=2.58 ms`, `p99=8.59 ms`, flat `20 MiB` RSS across all 60 minutes.
- **Cloudflare Edge Cache 90-Minute Zipfian Soak:** `24/24` tag-purge & TTL correctness passes, **`88.09%`** hit ratio (`89.05%` settled), **`89.02%`** origin egress offload (`HIT p50=7.11 ms` vs `MISS p50=18.45 ms`).

Full per-run tables, component microbenchmarks, hardware specs, and honest caveats live in [`docs/benchmarks.md`](docs/benchmarks.md).

---

## Repository Layout

```text
argus-forge/
├── spec/          # 15 component specs, 4 canonical SQL schemas, 7 conformance vector suites
├── python/        # Reference Python 3.12+ library (SQLAlchemy 2.0 + asyncpg + aiosmtplib)
├── go/            # Idiomatic Go port (pgxpool + net/http), importable as .../argus-forge/go
├── rust/          # Idiomatic Rust port (tokio + tokio-postgres + axum + lettre)
├── web/           # Dependency-free Edge Console & live Tenancy dashboard (HTML/JS + CF Worker)
├── benchmarks/    # Component microbenchmarks, k6 HTTP suites, edge cache & tenancy harnesses
├── deploy/        # Local Docker stack (Postgres 16 + PgBouncer + Mailpit), AWS CFN & CF Workers
└── docs/          # Architecture guide, ADRs, benchmarks dossier, language porting guide
```

---

## Quickstart

### Run Offline Quality & Conformance Gates

```bash
# Python (ruff lint + format, mypy --strict, import-linter, unit, conformance, stress)
make setup
make lint format-check typecheck arch test stress

# Go (go vet + unit, conformance, stress, example, and bench tests)
make go-test

# Rust (rustfmt, clippy -D warnings, architecture, conformance, unit, stress)
make rust-test

# Edge Console syntax verification (Node 18+, zero npm dependencies)
make web-check
```

### Run Live Postgres 16, PgBouncer & Mailpit Integration Tests

```bash
make stack-up                              # Postgres :5432, PgBouncer :6432, Mailpit :1025/:8025
ARGUS_RUN_INTEGRATION=1 make integration   # Python integration suite
make go-integration                        # Go integration suite
make rust-integration                      # Rust integration suite
make stack-down
```

### Launch the Edge Console (`web/`)

A zero-dependency browser UI to fire real `POST /orders` requests, replay `Idempotency-Key` headers, inspect `/healthz` components, and measure CDN/POP cache headers against any of the three reference backends (or preview with `?demo=1`):

```bash
cd web
npm run dev   # http://127.0.0.1:4173 (proxies /api/* -> http://localhost:8080)
```

---

## Documentation & Guides

- **Specifications & Schemas:** [`spec/README.md`](spec/README.md)
- **Architecture & ADRs:** [`docs/architecture.md`](docs/architecture.md) · [`docs/adr/`](docs/adr/0001-spec-first-monorepo.md)
- **Complete Benchmarks & Methodology:** [`docs/benchmarks.md`](docs/benchmarks.md) · [`deploy/SPIKE-TEST-RESULTS.md`](deploy/SPIKE-TEST-RESULTS.md)
- **Porting to Another Language:** [`docs/porting-guide.md`](docs/porting-guide.md)
- **Language Guides:** [`python/README.md`](python/README.md) · [`go/README.md`](go/README.md) · [`rust/README.md`](rust/README.md) · [`web/README.md`](web/README.md)
- **Contributing & Security:** [`CONTRIBUTING.md`](CONTRIBUTING.md) · [`SECURITY.md`](SECURITY.md)

## License

[MIT](LICENSE)
