# WorkerPool Specification

## Purpose
Execute bounded async/concurrent background tasks with explicit backpressure, `OperationContext` propagation, and graceful drain-on-shutdown.

## Parameters & Validation
- `worker_count >= 1`
- `max_queue_size >= 1`
- `enqueue_timeout_seconds`: Optional finite number `>= 0` (`0.0` sheds immediately when full; `None` waits until `OperationContext` deadline or cancellation).
- `drain_timeout_seconds`: Optional finite number `>= 0` (default `30.0`).
- Invalid parameters MUST raise `ConfigurationError`.

## Enqueue & Backpressure Semantics
1. If pool is not running or not accepting work (`stop()` started), increment `worker_pool_rejected_total` (`tags={"pool": name}`) and raise `BackpressureError` (`BACKPRESSURE`).
2. Check `context.check_active()` before enqueueing.
3. Fast path: if queue has free capacity, enqueue immediately without allocating timers.
4. When full:
   - `effective_wait = min(enqueue_timeout_seconds, context.remaining_seconds())` (ignoring `None`).
   - If `effective_wait <= 0`, increment `worker_pool_rejected_total` and shed immediately with `BackpressureError`.
   - If `context` cancels while waiting, raise `OperationCanceledError` (`CANCELED`).
   - If `effective_wait` expires and `context.is_expired()`, raise `OperationTimeoutError` (`TIMEOUT`); otherwise raise `BackpressureError`.
   - **Abort-on-race guard:** If enqueue completes on the exact tick a timeout or cancellation fires, mark the item aborted so workers skip it instead of executing orphaned work.

## Execution & Shutdown
- Workers MUST restore the submitter's `OperationContext` while running the task, emit `worker_pool_completed_total` or `worker_pool_failed_total`, and update `worker_pool_queue_depth` / `worker_pool_active_workers` gauges.
- `stop()` MUST be idempotent, stop accepting new items immediately, drain queued work up to `drain_timeout_seconds`, and forcibly cancel remaining workers only if the drain deadline expires.
