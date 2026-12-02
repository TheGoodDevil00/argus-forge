# Argus Forge Runnable Examples

All examples run directly from the `python/` environment:

- [01_transactional_outbox.py](01_transactional_outbox.py) — Write business data and an outbox event atomically, then relay it with `SKIP LOCKED`.
- [02_email_on_signup.py](02_email_on_signup.py) — Enqueue a rendered signup email inside the DB transaction and deliver it via `MailSender`.
- [03_bulk_import_pipeline.py](03_bulk_import_pipeline.py) — Stream records through a bounded backpressure pipeline into batched chunks with resumable checkpoints.
- [04_resilient_service_call.py](04_resilient_service_call.py) — Compose timeout, circuit breaker, retry/backoff, and bulkhead concurrency limit around a flaky call.
- [05_http_asgi_adapter.py](05_http_asgi_adapter.py) — Wire `LifecycleManager`, `OperationContext`, `ArgusError` HTTP status mapping, and `execute_idempotent_tx` into an ASGI/FastAPI boundary.
