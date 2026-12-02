# Argus Forge: Proposed Project Structure (v2, focused)

A library of reusable backend components for **relational databases, SMTP, high-concurrency systems, data-intensive applications, and highly scalable systems**. Python first, other languages later.

---

## 1. Scope

Four focus areas map to five packages:

| Focus area | Package | What it gives you |
|---|---|---|
| Relational DBs | `db/` | Pooling, transactions with retry, repositories, keyset pagination, bulk writes, locking, read/write routing, transactional outbox |
| SMTP | `mail/` | Async SMTP pool, MIME message builder, error classification, rate-limited sender, durable DB-backed delivery queue |
| High concurrency | `concurrency/` + `resilience/` | Bounded worker pool, backpressure, limiters, rate limiting, retry/backoff, circuit breaker, timeouts, idempotency |
| Data-intensive apps | `data/` | Batching, streaming large results, bounded pipelines, resumable checkpoints, partitioning helpers |
| Scalable systems | all of the above | Stateless by default, horizontal-friendly, observable (logging + metrics live in `core/`) |

**Deliberately left out until there is a real need:** auth/security, HTTP/framework adapters, validation, general-purpose messaging brokers, caching, job scheduler, config-source plumbing, Go implementation. Several of these (cache, distributed lock via Redis) are natural *later* additions to `concurrency/`, not day-one work.

---

## 2. Design rules

1. **Async-first.** High concurrency plus DB and SMTP I/O means `asyncio` from the start (SQLAlchemy 2.0 async + `asyncpg`, `aiosmtplib`). Do not build a sync API first and bolt async on later. A sync wrapper can come later if needed.
2. **Postgres first.** Target one relational database properly (locking, `SKIP LOCKED`, `COPY`, advisory locks) before abstracting over others.
3. **Abstract only where a second implementation is real.** The SMTP transport (real vs in-memory fake) and the rate limiter (in-process vs Redis, later) justify an interface. A repository over SQLAlchemy does not need three layers of ports.
4. **Cross-language reuse comes from `spec/`, not shared code.** Behavioural specs plus language-neutral test vectors define what a Go port must do. This only works for components with pure logic (retry/backoff, circuit breaker, rate limiter, cursor encoding, SMTP error classification). DB and SMTP I/O are verified by integration tests against real services, not vectors.
5. **Everything has a timeout, a bound, and a way to shut down.** No unbounded queues, no unbounded concurrency, no un-cancellable loops.

---

## 3. Top-level layout

```
argus-forge/
├── README.md                 # What it is, install, 5-minute quickstart
├── LICENSE                   # License text
├── Makefile                  # make setup / lint / test / integration / bench
├── .gitignore                # Python, venv, IDE, build artifacts
│
├── docs/                     # Small, decision-focused documentation
├── spec/                     # Language-neutral behaviour specs + test vectors
├── python/                   # Python implementation
├── benchmarks/               # Load and throughput benchmarks (proof, not claims)
├── deploy/                   # Local infrastructure for integration tests
└── .github/workflows/ci.yml  # Lint, types, unit + conformance + integration tests
```

---

## 4. `docs/`

```
docs/
├── architecture.md                    # Package map, dependency rules, how a request flows through db/mail/concurrency
├── porting-guide.md                   # How to implement a component in another language from spec/
└── adr/                               # Architecture Decision Records (one short file per decision)
    ├── 0001-spec-first-monorepo.md    # Why spec/ is the source of truth
    ├── 0002-async-first.md            # Why asyncio from day one
    └── 0003-postgres-first.md         # Why one database is targeted before abstracting
```

---

## 5. `spec/`

```
spec/
├── README.md                          # How specs and vectors are organised and consumed
├── components/
│   ├── retry-backoff.md               # Backoff formulas, jitter rules, retryable vs non-retryable
│   ├── circuit-breaker.md             # States, thresholds, transition rules
│   ├── rate-limiter.md                # Token-bucket semantics and edge cases
│   ├── keyset-pagination.md           # Cursor format, ordering rules, tie-breaking
│   ├── outbox.md                      # Transactional outbox guarantees: at-least-once, ordering, claiming rows
│   └── smtp-delivery.md               # SMTP reply-code classification, retry policy, suppression rules
└── conformance/                       # Input -> expected output, language-neutral
    ├── retry-backoff.vectors.json     # Attempt N + config -> expected delay bounds
    ├── circuit-breaker.vectors.json   # Success/failure sequence -> expected state
    ├── rate-limiter.vectors.json      # Request timeline -> allowed/denied
    ├── keyset-pagination.vectors.json # Cursor encode/decode round-trips
    └── smtp-classify.vectors.json     # SMTP reply code + text -> retry / permanent / suppress
```

---

## 6. `python/`

### 6.1 Project files

```
python/
├── pyproject.toml            # Metadata, deps, optional extras (redis later), ruff/mypy/pytest config
├── README.md                 # Python-specific install and usage
├── src/argus_forge/          # The importable package (src layout)
├── tests/                    # See 6.4
└── examples/                 # See 6.5
```

### 6.2 Package: `src/argus_forge/`

```
src/argus_forge/
├── __init__.py                       # Public API; re-exports only what is stable
├── py.typed                          # Type-checker marker
│
├── core/                             # Foundation; stdlib only
│   ├── errors.py                     # Base exception hierarchy and error codes
│   ├── clock.py                      # Injectable time source (makes timing logic testable)
│   ├── context.py                    # Operation context: correlation id, deadline, cancellation
│   ├── lifecycle.py                  # start/stop/health protocol for anything that owns resources
│   ├── settings.py                   # Typed settings objects (env-driven), secrets masked in reprs
│   ├── logging.py                    # Structured JSON logging with correlation id
│   └── metrics.py                    # Counter/gauge/histogram interface, no-op default
│
├── resilience/                       # Survive failing dependencies
│   ├── backoff.py                    # Fixed, exponential, decorrelated-jitter strategies
│   ├── retry.py                      # Async retry executor driven by a predicate + backoff
│   ├── timeout.py                    # Deadline-aware timeout wrapper
│   └── circuit_breaker.py            # Closed / open / half-open state machine
│
├── concurrency/                      # Control load and parallelism
│   ├── limiter.py                    # Semaphore-style concurrency limit / bulkhead per dependency
│   ├── rate_limiter.py               # Token bucket (in-process now, interface ready for Redis later)
│   ├── worker_pool.py                # Bounded queue + N workers, backpressure, graceful drain on shutdown
│   ├── single_flight.py              # Collapse concurrent identical work into one execution
│   └── idempotency.py                # Idempotency-key store (DB-backed) and replay logic
│
├── db/                               # Relational database toolkit (Postgres first)
│   ├── engine.py                     # Async engine and pool creation, sizing guidance, health check
│   ├── session.py                    # Transaction scope / unit of work with explicit isolation level
│   ├── tx_retry.py                   # Retry on serialization failure and deadlock (uses resilience/)
│   ├── repository.py                 # Thin generic repository over SQLAlchemy models
│   ├── pagination.py                 # Keyset (cursor) pagination; offset only as a documented fallback
│   ├── bulk.py                       # Batched insert/upsert, COPY-based loading
│   ├── locking.py                    # SELECT ... FOR UPDATE [SKIP LOCKED], advisory locks, optimistic version column
│   ├── routing.py                    # Read/write split and replica selection with lag awareness
│   ├── outbox.py                     # Transactional outbox: write event with the data, relay claims rows via SKIP LOCKED
│   └── migrations/
│       ├── runner.py                 # Programmatic Alembic runner, safe for concurrent app startup
│       └── README.md                 # Zero-downtime migration rules (expand/contract, no long locks)
│
├── mail/                             # SMTP delivery
│   ├── message.py                    # MIME message builder: headers, HTML/text, attachments, encoding
│   ├── templates.py                  # Template rendering (Jinja2) with HTML + plain-text parity
│   ├── transport.py                  # Transport interface + real async SMTP implementation with connection pool
│   ├── classify.py                   # SMTP reply code -> retry / permanent failure / suppress (matches spec)
│   ├── sender.py                     # Send with retry, per-provider rate limit, concurrency cap
│   ├── delivery.py                   # Durable queue on db/outbox: enqueue in-transaction, workers deliver, track status
│   └── suppression.py                # Suppression list for hard bounces and complaints
│
├── data/                             # Data-intensive workloads
│   ├── batching.py                   # Chunk async iterables by size or time window
│   ├── streaming.py                  # Stream large result sets with server-side cursors, constant memory
│   ├── pipeline.py                   # Compose stages connected by bounded queues (backpressure end to end)
│   ├── checkpoint.py                 # Persist progress so a long job can resume after a crash
│   └── partitioning.py               # Key-range and hash partitioning helpers for parallel work
│
└── testing/                          # Shipped helpers for testing code built on Argus Forge
    ├── fakes.py                      # Fake clock, in-memory SMTP transport, fake sleeper
    ├── conformance.py                # Loads spec/conformance/*.json and runs them against this implementation
    └── factories.py                  # Test database setup/teardown helpers
```

### 6.3 Dependency rules (enforce in CI with `import-linter`)

```
core  <-  resilience  <-  concurrency
core  <-  resilience  <-  db  <-  mail
core  <-  concurrency <-  data  (data may also use db)
```

- `core` imports nothing from the project.
- `mail` depends on `db` (outbox) and `resilience`; `db` never imports `mail`.
- No package reaches into another package's private modules.

### 6.4 Tests

```
tests/
├── conftest.py                       # Shared fixtures (event loop, test DB, fake clock)
├── unit/                             # Fast, no I/O; mirrors src/ layout
│   ├── core/
│   ├── resilience/
│   ├── concurrency/
│   ├── db/
│   ├── mail/
│   └── data/
├── conformance/
│   └── test_conformance.py           # Runs spec/conformance vectors against this implementation
├── integration/                      # Real Postgres + SMTP sink via deploy/docker-compose.yml
│   ├── test_tx_retry_deadlock.py     # Forces a real deadlock and checks the retry recovers
│   ├── test_outbox_skip_locked.py    # Multiple relays claim rows without double delivery
│   ├── test_keyset_pagination.py     # Correct under concurrent inserts
│   ├── test_bulk_copy.py             # Bulk load correctness and throughput floor
│   └── test_smtp_delivery.py         # Send through the sink, verify message and retry behaviour
└── stress/                           # Concurrency correctness under load
    ├── test_worker_pool_shutdown.py  # No lost or duplicated work on cancellation
    └── test_rate_limiter_accuracy.py # Limit holds under many concurrent callers
```

### 6.5 Examples

```
examples/
├── README.md                         # Index
├── 01_transactional_outbox.py        # Write a row and an event atomically, relay delivers it
├── 02_email_on_signup.py             # Enqueue an email inside the signup transaction, worker sends it
├── 03_bulk_import_pipeline.py        # Stream CSV -> batch -> bulk insert with checkpointing
└── 04_resilient_service_call.py      # Retry + timeout + circuit breaker + concurrency cap
```

---

## 7. Other directories

```
benchmarks/
├── README.md                         # How to run and how to read results
├── bench_worker_pool.py              # Throughput and latency vs. worker count
├── bench_bulk_insert.py              # Row-by-row vs. batched vs. COPY
├── bench_keyset_vs_offset.py         # Pagination cost at depth
└── bench_smtp_sender.py              # Messages/sec against the sink with pooling on and off

deploy/
├── docker-compose.yml                # Postgres, PgBouncer, Mailpit (SMTP sink with web UI)
└── README.md                         # Start/stop the local stack
```

---

## 8. Suggested build order

1. **Skeleton**: `pyproject.toml`, `core/` (errors, clock, context), CI running lint + type check + a single test.
2. **`resilience/`** (backoff, retry, timeout, circuit breaker), with `spec/` and conformance vectors written first. This proves the spec-first workflow on the simplest, purest logic.
3. **`db/` core**: `engine`, `session`, `tx_retry`, `repository`, `pagination`. Get the Postgres integration tests running early.
4. **`concurrency/`**: `limiter`, `rate_limiter`, `worker_pool`, plus the stress tests.
5. **`db/outbox` then `mail/`**: transport, classify, sender, then `delivery` on top of the outbox. This is the first place all the pieces meet, so it is a good milestone to stop and benchmark.
6. **`data/`**: batching, streaming, pipeline, checkpoint, plus `db/bulk`.
7. Anything in the "left out" list, only if a real use case demands it.

A reasonable first milestone is steps 1 to 3: a working, tested, documented Postgres toolkit with retry and pagination. Everything else builds on it.
