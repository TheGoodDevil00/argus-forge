# Idempotency Specification

## Purpose
Prevent duplicate side effects across retries while catching key reuse with mismatched payloads (`IdempotencyConflictError`).

## Request Hash
Canonicalize the request payload before hashing:
- Accepted values: strictly JSON-native primitives (`object`, `array`, `string`, finite `number`, `boolean`, `null`). Reject non-JSON types (e.g., arbitrary objects) and `NaN`/`Infinity` with `ConfigurationError` — do NOT use implicit string coercion (`default=str`).
- Recursive object key sorting in ascending lexicographic UTF-8 order.
- Compact encoding (`separators=(",", ":")` — no whitespace after commas or colons).
- **Raw UTF-8 without HTML or ASCII escaping:**
  - Python: `json.dumps(..., sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")`.
  - Go: `encoding/json.NewEncoder(&buf)` with `enc.SetEscapeHTML(false)` (leaving `<`, `>`, `&` unescaped!) and canonical key-sorted map serialization.
  - **Number formatting caveat across languages:** Integer fields (`1`) serialize as `1` in Python, Go, and Rust, whereas a whole-number Python `float` (`1.0`) serializes as `"1.0"` in `json.dumps` vs `"1"` in Go `encoding/json`. Keep integer quantities integer-typed and represent exact decimal amounts as strings when hashing payloads shared across multiple language backends.
- Compute lowercase hex `SHA-256` (`64`-char hex string) over those UTF-8 bytes. Implementations MUST pass every vector in `spec/conformance/idempotency.vectors.json`.

## Postgres Storage & Acquire Semantics
Canonical DDL: [`spec/schema/001_idempotency_keys.sql`](../schema/001_idempotency_keys.sql).

- Stored `response_json` MUST be strict JSON-serializable (`ensure_ascii=False`, `allow_nan=False`); returning non-JSON objects or `NaN`/`Infinity` from handlers backed by Postgres MUST raise `ConfigurationError` (note: in-memory test stores hold arbitrary objects in-process without serialization).
- Acquire (`try_acquire`) uses a single CTE to insert (`status = 'IN_PROGRESS'`), reclaim expired keys inline (`ON CONFLICT (key) DO UPDATE ... WHERE expires_at <= now`), or return the active row via `UNION ALL SELECT ... WHERE NOT EXISTS (SELECT 1 FROM upsert)`:
  - Avoids hot-path `DELETE` writes and keeps active `COMPLETED` replays lock-free (`ON CONFLICT ... WHERE` skips heap update).
  - Expired keys should be pruned out-of-band in bounded batches (`cleanup_expired`).
- **MVCC Snapshot Race:** Under Postgres `READ COMMITTED`, if a peer commits while `INSERT ON CONFLICT` waits, the `UNION ALL SELECT` branch sees the pre-commit snapshot (0 rows). Implementations MUST re-read `SELECT ... WHERE key = :key` inside the same `READ COMMITTED` session (or retry the outer transaction under `REPEATABLE READ` / `SERIALIZABLE`), and raise `ConflictError` (not `ConfigurationError`) if contention retries exhaust.

## Two Execution Modes
1. **Two-phase (`IdempotencyExecutor`):** Opens tx 1 (`IN_PROGRESS`), executes arbitrary async work (including external HTTP/RPC I/O) outside any DB transaction, shields `release()` on cancellation/error, and commits tx 2 (`COMPLETED`). Prefer when `fn()` performs external network I/O.
2. **Single-transaction DB fast path (`execute_idempotent_tx`):** Opens one transaction for acquire + pure DB/outbox work + `COMPLETED` update -> 1 atomic WAL `COMMIT` and automatic rollback on failure. Handlers MUST NOT perform external network/SMTP/HTTP I/O inside this transaction.
