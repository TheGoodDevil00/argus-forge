# Error Codes, HTTP Status Mapping, & Telemetry Specification

## 1. Error Taxonomy (`ErrorCode`)

Every error emitted across boundaries MUST carry a stable machine-readable `ErrorCode`, human `message`, boolean `retryable` flag, and structured `details` map (`{"error_code": ..., "message": ..., "retryable": ..., "details": {...}}`).

| Error Code | Default Retryable | Recommended HTTP Status | Semantics |
|---|---:|---:|---|
| `UNKNOWN` | `false` | `500` | Unclassified internal error |
| `CONFIGURATION` | `false` | `500` | Invalid settings, bad inputs, malformed cursor/payload |
| `NOT_FOUND` | `false` | `404` | Missing record/resource |
| `CANCELED` | `false` | `499` | Caller or lifecycle shutdown cancellation |
| `RETRY_EXHAUSTED` | `false` | `503` | Retry budget exhausted (non-retryable by outer wrappers to avoid retry amplification) |
| `IDEMPOTENCY_CONFLICT` | `false` | `409` | Same idempotency key reused with a different request payload hash |
| `CONFLICT` | `true` | `409` | Optimistic lock mismatch, Postgres `40001`/`40P01`, in-progress idempotency contention |
| `RATE_LIMIT` | `true` | `429` | Token bucket limit exceeded |
| `BACKPRESSURE` | `true` | `429` | Concurrency bulkhead or bounded queue full |
| `CIRCUIT_OPEN` | `true` | `503` | Breaker open or `HALF_OPEN` probe slot full (`retry_after_seconds` attached) |
| `TIMEOUT` | `true` | `504` | Operation exceeded deadline |
| `EXTERNAL_DEPENDENCY` | `true` | `502` | Transient upstream Postgres/SMTP/HTTP dependency failure |

## 2. Structured JSON Logging Contract

Log records serialize as single-line compact UTF-8 JSON (`separators=(",", ":")`) with:

- Required keys: `timestamp` (ISO-8601 UTC), `level`, `logger`, `service`, `environment`, `message`
- Optional keys:
  - `correlation_id`: Propagated from active `OperationContext` when present
  - `fields`: Structured caller metadata (`extra` attributes)
  - `error`: Present on logged exceptions (`type`, `traceback`, plus `error_code`, `message`, `retryable`, `details` when error is an `ArgusError`)

## 3. Canonical Metric Names & Tags

| Metric Counter | Tags | Emitted When |
|---|---|---|
| `operation_timeout_total` | — | Timeout wrapper aborts due to expired deadline |
| `operation_canceled_total` | — | Operation observes cooperative cancellation |
| `retry_attempts_total` | `attempt` | Before each retry sleep |
| `retry_exhausted_total` | `attempts` | Retry policy exhausts max attempts |
| `circuit_breaker_transitions_total` | `breaker`, `from`, `to` | Breaker state transitions |
| `circuit_breaker_rejected_total` | `breaker` | Fast-fail while `OPEN` or `HALF_OPEN` full |
| `worker_pool_rejected_total` | `pool` | Submission rejected due to closed/full queue |
| `worker_pool_completed_total` | `pool` | Worker finishes task normally |
| `worker_pool_failed_total` | `pool` | Worker task raises error |
| `single_flight_leaders_total` | `group` | First in-flight execution for key |
| `single_flight_coalesced_total` | `group` | Coalesced waiter joins in-flight leader |
| `rate_limiter_allowed_total` | `limiter` | Token bucket grants request |
| `rate_limiter_throttled_total` | `limiter` | Token bucket denies request |
| `limiter_rejected_total` | `limiter` | Bulkhead concurrency slots exhausted |
| `idempotency_executed_total` | — | Fresh idempotent request completed |
| `idempotency_replayed_total` | — | Duplicate key replayed cached payload |
| `idempotency_conflict_total` | — | Same key reused with mismatched payload |
| `db_route_total` | `target`, `reason` | R/W router picks `primary` or replica (`replica`/`sticky`/`fallback`/`write`) |
| `outbox_sent_total` | `topic` | Outbox row finalized as `SENT` |
| `outbox_retried_total` | `topic` | Outbox row re-queued `PENDING` with backoff |
| `outbox_dead_letter_total` | `topic` | Outbox row moved to `DEAD_LETTER` |
| `mail_suppressed_skipped_total` | — | Suppressed recipient skipped before SMTP |
| `mail_delivered_total` | — | Mail sender delivers message |
| `smtp_sent_total` | `transport` | SMTP transport sends message cleanly |
