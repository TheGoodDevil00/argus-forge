# Argus Forge Architecture

## Dependency Graph

Enforced automatically in CI via `import-linter`:

```
core  <-  resilience  <-  concurrency
core  <-  resilience  <-  db  <-  mail
core  <-  concurrency <-  data  (data may also use db)
```

### Rules
- `core/` imports **stdlib only** and never depends on any sibling package.
- `db/` never imports `concurrency/`, `mail/`, or `data/`.
- `mail/` builds on `db/` (transactional outbox), `concurrency/` (rate limit & pool bulkhead), and `resilience/`.
- `data/` builds on `concurrency/`, `core/`, and optionally `db/` (`streaming.py`, `checkpoint.py`).

## Request & Background Flow
1. An ingress boundary creates an `OperationContext` (`correlation_id`, monotonic `deadline_at`, cooperative cancel signal) and binds it via `use_context()`.
2. Resilience wrappers (`run_with_timeout`, `RetryPolicy`, `CircuitBreaker`) shrink deadlines rather than extending them and classify failures via `TransientError` vs `PermanentError`.
3. `db/session_scope` + `OutboxWriter` commit domain changes and outbox events atomically; `OutboxRelay` claims rows via `FOR UPDATE SKIP LOCKED` and re-binds the original `correlation_id` while executing handlers (such as `MailDeliveryQueue`).
