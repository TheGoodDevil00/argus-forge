# Agent Guide for Argus Forge

Argus Forge is a framework-agnostic starter kit of production backend primitives (`core`, `resilience`, `concurrency`, `db`, `mail`, `data`).

## 1. Architecture & Layering Rules

Package dependencies in Python (`python/src/argus_forge/`) are enforced by `import-linter` (`make arch`):

- `core/` imports Python stdlib only and NEVER depends on any sibling package.
- `resilience/` depends only on `core/`.
- `concurrency/` depends only on `core/` and `resilience/`.
- `db/` depends only on `core/` and `resilience/` (never `concurrency/`, `mail/`, or `data/`).
- `data/` may depend on `core/`, `resilience/`, `concurrency/`, and `db/` (never `mail/`).
- `mail/` composes `core/`, `resilience/`, `concurrency/`, and `db/`.

## 2. Adapting to Python Web Frameworks (FastAPI / Litestar / Starlette)

See [`python/examples/05_http_asgi_adapter.py`](python/examples/05_http_asgi_adapter.py):
- Register `DatabaseEngine`, `SmtpTransport`, and `OutboxRelay` with `LifecycleManager` inside framework lifespan startup/shutdown.
- Create and bind `OperationContext.create(correlation_id=..., timeout_seconds=...)` via `use_context()` at the ingress middleware boundary.
- Choose idempotency mode deliberately:
  - Use **`execute_idempotent_tx()`** (`db/idempotency.py`) for **pure-DB + outbox mutations** (1 transaction / 1 WAL commit; zero external network calls inside `fn`).
  - Use **`IdempotencyExecutor`** (`concurrency/idempotency.py`) + `PostgresIdempotencyStore` when handlers call external HTTP/RPC APIs (2-phase lock outside DB transactions).
- Map `ErrorCode` (`core/errors.py`) cleanly:
  - `RATE_LIMIT` / `BACKPRESSURE` -> `429`
  - `CONFLICT` / `IDEMPOTENCY_CONFLICT` -> `409`
  - `CANCELED` -> `499`
  - `TIMEOUT` -> `504`, `CIRCUIT_OPEN` / `RETRY_EXHAUSTED` -> `503`, `EXTERNAL_DEPENDENCY` -> `502`
  - `NOT_FOUND` -> `404`, `CONFIGURATION` / `UNKNOWN` -> `500`

## 3. PostgreSQL & PgBouncer Rules

- Enable `pgbouncer_transaction_mode=True` when connecting through PgBouncer (`POOL_MODE=transaction`).
- **Pooling choice (`use_null_pool`):** `None` (default) uses `NullPool` (safe for multi-pod / serverless). For long-lived fixed services where `processes * (pool_size + max_overflow) < MAX_CLIENT_CONN`, set `use_null_pool=False` (or `ARGUS_DB_USE_NULL_POOL=false`) to eliminate per-transaction TCP/SCRAM handshakes.
- Keep `pgbouncer_prepared_statements=False` unless PgBouncer `>= 1.21` runs with `MAX_PREPARED_STATEMENTS > 0`.
- Per-transaction `statement_timeout_ms` / `lock_timeout_ms` run via `SELECT set_config(..., true)`; set both to `0` if configured on the Postgres role (`ALTER ROLE ...`) instead.

## 4. Rewriting in Another Language (Go, Rust, TypeScript)

1. Read [`spec/components/`](spec/components/) (including [`errors-and-telemetry.md`](spec/components/errors-and-telemetry.md)) for invariants, error/telemetry contracts, and state machines.
2. Provision stateful tables from canonical DDL in [`spec/schema/`](spec/schema/).
3. Implement pure logic (`backoff`, `circuit-breaker`, `rate-limiter`, `keyset-pagination`, `smtp-classify`, `idempotency` hashing, `errors`) and verify 100% parity against [`spec/conformance/*.vectors.json`](spec/conformance/).
4. Verify DB/SMTP behavior against [`deploy/docker-compose.yml`](deploy/docker-compose.yml).

## 5. Mandatory Verification Gates

- Static + unit + conformance + stress (Python): `make lint typecheck arch test stress`
- Direct Postgres + Mailpit integration: `make stack-up && ARGUS_RUN_INTEGRATION=1 make integration`
- PgBouncer transaction-mode verification: run with `ARGUS_TEST_PGBOUNCER=1` against port `6432`.

## 6. Mandatory Post-Rewrite Benchmark Gate

After adapting Argus Forge to a Python web framework or rewriting it in another language, benchmark against the Python baseline in [`README.md`](README.md) and [`benchmarks/`](benchmarks/README.md) under matching container/CPU limits and Postgres/PgBouncer topology:
- Run the component equivalents (`WorkerPool`, bulk/`COPY`, keyset vs. offset pagination, pooled SMTP) and an end-to-end idempotent write + outbox workload.
- Report `req/s`, `p50`, `p99`, and error rate alongside the **delta (% speedup/regression)** vs. the Python baseline; treat unexpected regressions or error spikes as failed verification.
