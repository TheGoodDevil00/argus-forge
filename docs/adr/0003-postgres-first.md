# ADR 0003: Postgres-First Relational Toolkit

## Status
Accepted

## Context
Abstracting over multiple SQL dialects too early reduces everything to the lowest common denominator and hides features that matter most for scalable backends.

## Decision
Target PostgreSQL explicitly first—leveraging `FOR UPDATE SKIP LOCKED`, `COPY` wire loading via `asyncpg`, advisory locks, `ON CONFLICT` upserts, and SQLSTATE `40001`/`40P01` retry detection—via thin helpers over SQLAlchemy 2.0.

## Consequences
- No unnecessary multi-layer repository abstractions.
- Features like `SKIP LOCKED`, `COPY`, and advisory locks work cleanly out of the box with production Postgres and PgBouncer.
