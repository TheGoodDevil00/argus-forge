# Transactional Outbox Specification

## Guarantee
**At-least-once delivery** with atomic database commit: business state changes and outbox event rows are written inside the **same Postgres transaction**. Consumers must be idempotent.

## Schema & Lifecycle
Canonical DDL: [`spec/schema/002_outbox_events.sql`](../schema/002_outbox_events.sql).

- States: `PENDING` -> `PROCESSING` (leased claim via `FOR UPDATE SKIP LOCKED`) -> `SENT` or `DEAD_LETTER`.
- Each row tracks: `id`, `topic`, `payload_json`, `correlation_id`, `status`, `attempts`, `max_attempts`, `available_at`, `lease_until`, `claim_version`, `last_error`, `created_at`, `sent_at`.

## 3-Phase Claim / Dispatch / Finalize Protocol
Relay workers MUST NOT hold database connections or row locks across external I/O (SMTP/HTTP):

1. **Claim (short DB tx):**
   Execute a single atomic CTE query (`WITH picked AS (SELECT id ... FOR UPDATE SKIP LOCKED) UPDATE ... SET status = 'PROCESSING', lease_until = :lease_until, claim_version = claim_version + 1 FROM picked ... RETURNING *`) matching either:
   - `status = 'PENDING' AND available_at <= now`, or
   - `status = 'PROCESSING' AND lease_until <= now` (expired worker crash recovery).
   Commit before dispatching any handler.
2. **Dispatch (no open DB tx):**
   Run handlers concurrently up to `handler_concurrency` while restoring `correlation_id` in context.
3. **Finalize (short DB tx with optimistic CAS):**
   Flush completed outcomes in ascending `id` order guarded by `WHERE id = :id AND status = 'PROCESSING' AND claim_version = :claim_version` so delayed zombie workers cannot overwrite reclaimed rows:
   - Success -> `status = 'SENT'`, `lease_until = NULL`, `sent_at = now`, `last_error = NULL` (multi-row `SENT` batches may finalize in one tuple-`IN` `UPDATE`).
   - Failure with `attempts + 1 >= max_attempts` -> `status = 'DEAD_LETTER'`, `lease_until = NULL`, `attempts = attempts + 1`, `last_error = err`.
   - Failure otherwise -> `status = 'PENDING'`, `lease_until = NULL`, `attempts = attempts + 1`, `available_at = now + backoff(attempts + 1)`, `last_error = err`.
