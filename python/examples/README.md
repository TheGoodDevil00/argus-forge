# Argus Forge Python Examples

Run any example from the `python/` directory via `uv run python examples/<file>.py`:

| Example | What it demonstrates | Requires `make stack-up`? |
|---|---|---|
| [`01_transactional_outbox.py`](01_transactional_outbox.py) | Atomic domain write + `OutboxWriter` + `SKIP LOCKED` `OutboxRelay` delivery | Yes (Postgres) |
| [`02_email_on_signup.py`](02_email_on_signup.py) | Enqueue a rendered Jinja2 signup email inside a DB transaction and deliver via `MailSender` | Yes (Postgres + Mailpit) |
| [`03_bulk_import_pipeline.py`](03_bulk_import_pipeline.py) | Bounded backpressure `PipelineBuilder` into batched chunks with resumable checkpoints | No (standalone) |
| [`04_resilient_service_call.py`](04_resilient_service_call.py) | Compose `run_with_timeout`, `CircuitBreaker`, `RetryPolicy`, and `ConcurrencyLimiter` | No (standalone) |
| [`05_http_asgi_adapter.py`](05_http_asgi_adapter.py) | Framework-agnostic ASGI/FastAPI boundary with `LifecycleManager`, `OperationContext`, `ArgusError` HTTP status mapping, and `execute_idempotent_tx` | Yes (Postgres) |

Start local Postgres 16, PgBouncer, and Mailpit from the repository root with `make stack-up`.
