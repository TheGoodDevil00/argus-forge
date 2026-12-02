# Argus Forge Specifications & Conformance Vectors

This directory is the language-neutral source of truth for pure-logic components in Argus Forge.

## Layout

- `components/` — Behavioural specifications describing state machines, formulas, invariants, and edge cases.
- `conformance/` — Language-neutral `*.vectors.json` test suites consumed by each language implementation (`python/src/argus_forge/testing/conformance.py`).

## What belongs here vs. integration tests

- **Pure deterministic logic** belongs here: backoff math, circuit breaker transitions, token-bucket refill/throttling, keyset cursor encoding, and SMTP reply classification.
- **I/O and concurrency timing** (Postgres `SKIP LOCKED`, `COPY`, deadlocks, live SMTP sockets, task cancellation races) belong in `python/tests/integration/` and `python/tests/stress/`.
