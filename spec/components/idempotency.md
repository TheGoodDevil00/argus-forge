# Idempotency Specification

## Purpose
Prevent duplicate side effects across retries while catching key reuse with mismatched payloads (`IdempotencyConflictError`).

## Request Hash
- Canonicalize the request payload as compact UTF-8 JSON with sorted object keys (`separators=(",", ":")`, `sort_keys=True`).
- Compute lowercase hex `SHA-256` over those UTF-8 bytes (`64`-char hex string). Implementations across languages MUST produce identical digests for the conformance vectors in `spec/conformance/idempotency.vectors.json`.

## Postgres Storage & Acquire Semantics
Canonical DDL: [`spec/schema/001_idempotency_keys.sql`](../schema/001_idempotency_keys.sql).

- Acquire (`try_acquire`) uses a single CTE to insert (`status = 'IN_PROGRESS'`), reclaim expired keys inline (`ON CONFLICT (key) DO UPDATE ... WHERE expires_at <= now`), or return the active row via `UNION ALL SELECT ... WHERE NOT EXISTS (SELECT 1 FROM upsert)`:
  - Avoids hot-path `DELETE` writes and keeps active `COMPLETED` replays lock-free (`ON CONFLICT ... WHERE` skips heap update).
  - Expired keys should be pruned out-of-band in bounded batches (`cleanup_expired`).
- **MVCC Snapshot Race:** Under Postgres `READ COMMITTED`, if a peer commits while `INSERT ON CONFLICT` waits, the `UNION ALL SELECT` branch sees the pre-commit snapshot (0 rows). Implementations MUST re-read `SELECT ... WHERE key = :key` inside the same `READ COMMITTED` session (or retry the outer transaction under `REPEATABLE READ` / `SERIALIZABLE`), and raise `ConflictError` (not `ConfigurationError`) if contention retries exhaust.

## Two Execution Modes
1. **Two-phase (`IdempotencyExecutor`):** Opens tx 1 (`IN_PROGRESS`), executes arbitrary async work (including external HTTP/RPC I/O) outside any DB transaction, shields `release()` on cancellation/error, and commits tx 2 (`COMPLETED`). Prefer when `fn()` performs external network I/O.
2. **Single-transaction DB fast path (`execute_idempotent_tx`):** Opens one transaction for acquire + pure DB/outbox work + `COMPLETED` update -> 1 atomic WAL `COMMIT` and automatic rollback on failure. Handlers MUST NOT perform external network/SMTP/HTTP I/O inside this transaction.
