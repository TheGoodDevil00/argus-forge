# ConcurrencyLimiter (Bulkhead) Specification

## Purpose
Isolate downstream dependencies with a bounded in-flight semaphore (`max_concurrency`), bounded queue wait, and zero permit leaks under timeout or cancellation.

## Parameters & Validation
- `max_concurrency >= 1`
- `wait_timeout_seconds`: Optional finite number `>= 0` (`None` waits up to `OperationContext` deadline; `0.0` sheds immediately when saturated).

## Acquire & Leak-Prevention Invariants
1. Check `context.check_active()` before attempting acquisition.
2. Fast path: acquire immediately if a permit is free.
3. Saturated path:
   - `effective_wait = min(wait_timeout_seconds, context.remaining_seconds())`.
   - If `effective_wait <= 0`, increment `limiter_rejected_total` (`tags={"limiter": name}`) and raise `BackpressureError`.
   - Race permit acquisition against `effective_wait` timer and `context` cancellation.
   - **Critical permit-leak guard:** If a permit is acquired on the exact tick timeout or cancellation wins, immediately release the permit back to the semaphore so bulkhead capacity never leaks permanently.
4. Always release the permit in `finally` / RAII `Drop` when the guarded call exits (success, error, or panic/cancellation).
