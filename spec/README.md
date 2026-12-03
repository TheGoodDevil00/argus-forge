# Argus Forge Specifications & Conformance Vectors

This directory is the language-neutral source of truth for Argus Forge across implementations.

## Layout

- `components/` — Behavioural specifications describing state machines, formulas, invariants, Postgres protocols, and error/telemetry contracts (`errors-and-telemetry.md`, `operation-context.md`, `database-engine.md`, `worker-pool.md`, `concurrency-limiter.md`, `single-flight.md`, `read-write-router.md`, `pipeline-and-checkpoints.md`, `circuit-breaker.md`, `retry-backoff.md`, `rate-limiter.md`, `idempotency.md`, `outbox.md`, `keyset-pagination.md`, `smtp-delivery.md`).
- `conformance/` — Language-neutral `*.vectors.json` test suites consumed by each language implementation (`python/src/argus_forge/testing/conformance.py`).
- `schema/` — Canonical PostgreSQL DDL (`*.sql`) for stateful tables (`argus_idempotency_keys`, `argus_outbox_events`, `argus_data_checkpoints`, `argus_mail_suppressions`).

## What belongs here vs. integration tests

- **Pure deterministic logic** belongs in `conformance/*.vectors.json`: backoff math, circuit breaker transitions/concurrency/cancellation, token-bucket refill/throttling, keyset cursor wire encoding/decoding, canonical idempotency hashing, SMTP reply classification, and error-to-HTTP mapping.
- **I/O and concurrency timing** (Postgres `SKIP LOCKED`, `COPY`, deadlocks, MVCC races, live SMTP sockets, task cancellation) belong in integration/stress tests against `deploy/docker-compose.yml`.
