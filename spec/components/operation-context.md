# OperationContext & Deadline Propagation Specification

## Purpose
Propagate `correlation_id`, monotonic request deadlines, and cooperative cancellation across async boundaries without extending parent budgets.

## Fields & Invariants
- `correlation_id`: Non-empty trace identifier (defaults to UUID4 hex string if omitted/empty).
- `deadline_at`: Optional monotonic timestamp (`clock.monotonic() + timeout_seconds`). `timeout_seconds` MUST be finite and `>= 0` (else `ConfigurationError`).
- `cancel_signal`: Cooperative cancellation primitive shared across child scopes derived via `with_timeout()`.

## Deadline Clamping (`with_timeout`)
1. Compute `candidate = clock.monotonic() + timeout_seconds`.
2. If parent `deadline_at` is `None`, child `deadline_at = candidate`.
3. Otherwise, `child.deadline_at = min(parent.deadline_at, candidate)` — child scopes MUST NEVER extend an ancestor's deadline.
4. Child scopes share the parent's `correlation_id` and cancellation signal.

## Active Checks & Precedence (`check_active`)
1. Check cooperative cancellation **first**: if canceled, raise `OperationCanceledError` (`CANCELED`, `retryable=false`) so graceful shutdown is never misclassified as a retryable timeout.
2. Check expiration **second**: if `deadline_at is not None and clock.monotonic() >= deadline_at`, raise `OperationTimeoutError` (`TIMEOUT`, `retryable=true`).
3. `remaining_seconds()` returns `None` when unbounded, or `max(0.0, deadline_at - clock.monotonic())`.

## Context Binding (`use_context` / `get_current_context`)
- Scoped binding MUST restore the exact prior context on exit (including exceptions/cancellation) using task/coroutine-local storage (`ContextVar` in Python, `context.Context` in Go, `tokio::task_local!` in Rust).
