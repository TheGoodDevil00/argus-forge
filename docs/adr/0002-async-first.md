# ADR 0002: Async-First Design

## Status
Accepted

## Context
High-concurrency backend workloads spend most of their time waiting on Postgres sockets, SMTP handshakes, and bounded queues. Bolting `asyncio` onto a synchronous core later forces leaky thread pools or duplicated APIs.

## Decision
Build every I/O boundary, limiter, worker pool, and pipeline `asyncio`-native from day one (SQLAlchemy 2.0 async + `asyncpg`, `aiosmtplib`, `asyncio.timeout`, `asyncio.TaskGroup`).

## Consequences
- Everything has an explicit timeout, bound, and cooperative cancellation path.
- Synchronous wrappers can be added selectively at the edges if ever needed, without compromising concurrency inside the core.
