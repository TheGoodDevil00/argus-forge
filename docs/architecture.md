# Argus Forge Architecture

## Enforced Dependency Graph

All three implementations (`python/`, `go/`, `rust/`) enforce the same acyclic 6-layer dependency graph automatically in CI (`import-linter` in Python, [`go/tests/unit/architecture_test.go`](../go/tests/unit/architecture_test.go), and [`rust/tests/architecture.rs`](../rust/tests/architecture.rs)):

```mermaid
graph LR
    core["core (stdlib only)"]
    resilience["resilience"]
    concurrency["concurrency"]
    db["db"]
    data["data"]
    mail["mail"]

    resilience --> core
    concurrency --> core
    concurrency --> resilience
    db --> core
    db --> resilience
    data --> core
    data --> resilience
    data --> concurrency
    data --> db
    mail --> core
    mail --> resilience
    mail --> concurrency
    mail --> db
```

### Boundary Rules
- `core/` imports **standard library only** and never depends on any sibling package.
- `resilience/` depends only on `core/`.
- `concurrency/` depends only on `core/` and `resilience/`.
- `db/` depends only on `core/` and `resilience/` (never `concurrency/`, `mail/`, or `data/`).
- `data/` may depend on `core/`, `resilience/`, `concurrency/`, and `db/` (never `mail/`).
- `mail/` composes `core/`, `resilience/`, `concurrency/`, and `db/`.

## Request & Background Execution Flow

1. **Ingress boundary:** Create an `OperationContext` (`correlation_id`, monotonic `deadline_at`, cooperative cancel signal) and bind it via `use_context()` (Python `ContextVar`), `context.Context` (Go), or task-local / explicit passing (Rust).
2. **Resilience & concurrency wrappers:** `run_with_timeout`, `RetryPolicy`, `CircuitBreaker`, `ConcurrencyLimiter`, and `TokenBucketRateLimiter` clamp waits to the remaining deadline rather than extending it, and classify failures via `TransientError` vs. `PermanentError`.
3. **Atomic DB + outbox writes:** `execute_idempotent_tx` / `session_scope` + `OutboxWriter` commit domain changes, idempotency records, and outbox events in a single PostgreSQL transaction (1 WAL commit).
4. **Lock-free outbox relay:** `OutboxRelay` claims rows in a short `FOR UPDATE SKIP LOCKED` transaction with a lease and `claim_version`, releases all database connections/locks before dispatching handlers concurrently (re-binding the original `correlation_id`), and finalizes via optimistic CAS updates.
5. **Lifecycle management:** `LifecycleManager` starts components in registration order with LIFO rollback on partial failure and stops them in reverse order with bounded shutdown timeouts.

## Architecture Decision Records

- [`0001-spec-first-monorepo.md`](adr/0001-spec-first-monorepo.md) — Spec-first polyglot monorepo layout and conformance vectors
- [`0002-async-first.md`](adr/0002-async-first.md) — Async-first I/O concurrency model
- [`0003-postgres-first.md`](adr/0003-postgres-first.md) — PostgreSQL-first stateful primitives and PgBouncer transaction-mode compatibility
