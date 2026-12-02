# Transactional Outbox Specification

## Guarantee
**At-least-once delivery** with atomic database commit: business state changes and outbox event rows are written inside the **same Postgres transaction**. Consumers must be idempotent.

## Schema & Lifecycle
- States: `PENDING` -> `PROCESSING` (transient claim via `FOR UPDATE SKIP LOCKED`) -> `SENT` or `DEAD_LETTER`.
- Each row tracks: `id`, `topic`, `payload_json`, `correlation_id`, `status`, `attempts`, `max_attempts`, `available_at`, `last_error`, `created_at`, `sent_at`.

## Claiming Rows Safely Across Multiple Relays
- Query `WHERE status = 'PENDING' AND available_at <= now ORDER BY available_at ASC, id ASC LIMIT batch_size FOR UPDATE SKIP LOCKED`.
- `SKIP LOCKED` ensures concurrent relay workers claim disjoint batches without blocking each other.
- On handler failure:
  - If `attempts + 1 >= max_attempts`: mark `DEAD_LETTER`.
  - Otherwise: increment `attempts`, compute backoff delay, set `available_at = now + delay`, keep `PENDING`.
