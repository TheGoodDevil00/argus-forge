# DatabaseEngine, Pooling & PgBouncer Specification

## Purpose
Provide lifecycle-managed PostgreSQL connection pools with safe defaults for both direct Postgres and PgBouncer (`POOL_MODE=transaction`).

## Required Settings & Validation
- `dsn`: Non-empty `SecretStr` (`ConfigurationError` if empty).
- `pool_size >= 1`, `max_overflow >= 0`, `pool_timeout_seconds > 0` (finite).
- `statement_timeout_ms >= 0`, `lock_timeout_ms >= 0` (default `15000` / `5000`; `0` disables per-session/tx injection).
- `pgbouncer_transaction_mode`: Boolean (default `false`).
- `use_null_pool`: Optional boolean (`None` auto-selects `NullPool` when `pgbouncer_transaction_mode=true`; `false` keeps a warm client pool).
- `pgbouncer_prepared_statements`: Boolean (default `false`; set `true` only with PgBouncer `>= 1.21` and `MAX_PREPARED_STATEMENTS > 0`).

## PgBouncer Transaction-Mode Rules
1. **Prepared statements:** When `pgbouncer_transaction_mode=true` and `pgbouncer_prepared_statements=false`, implementations MUST disable named prepared statement caches (use unnamed extended protocol / `QueryExecModeCacheDescribe` / `query_typed`).
2. **Client pooling:**
   - `use_null_pool=true` (or `None` in PgBouncer mode): close/drop physical client connections after checkout so multi-pod / serverless callers never hold idle PgBouncer client slots.
   - `use_null_pool=false`: keep a warm client pool (`pool_size + max_overflow`) to avoid per-transaction TCP/SCRAM handshakes in fixed-replica services.
3. **Timeouts:** PgBouncer rejects startup `statement_timeout` / `lock_timeout` parameters. When `pgbouncer_transaction_mode=true` and timeouts are `> 0`, inject `SELECT set_config('statement_timeout', '...', true), set_config('lock_timeout', '...', true)` inside the transaction (`LOCAL` / `is_local=true`).
4. **Pre-ping:** Skip extra `SELECT 1` pre-ping per checkout when `pgbouncer_transaction_mode=true` or `use_null_pool=true`.
5. **TLS:** Respect DSN `sslmode` (`disable`, `prefer`, `require`, `verify-full`) and optional root CA certificate paths.

## SQLSTATE Classification & Transaction Retry (`tx_retry`)
- Core retryable concurrency SQLSTATEs: `40001` (`serialization_failure`) and `40P01` (`deadlock_detected`). Implementations may also classify connection/lock-timeout SQLSTATEs (`55P03`, `57014`, `08000`/`08003`/`08006`, `57P01`–`57P03`) as transient at the engine or transport boundary.
- `run_in_tx_with_retry` retries `40001` and `40P01` with backoff (wrapping or surfacing `RetryExhaustedError` once retry attempts are exhausted).
