# Retry & Backoff Specification

## Attempt Indexing
- Attempts are **1-indexed** (`attempt >= 1`). `attempt = 1` represents the first retry sleep after the initial call fails.
- `attempt < 1` MUST raise a configuration/validation error.

## Strategies
1. **Fixed (`fixed`)**
   - `delay(attempt) = delay_seconds`, where `delay_seconds >= 0` and finite.
2. **Exponential (`exponential`)**
   - Parameters: `base_seconds > 0`, `max_seconds >= base_seconds`, `multiplier >= 1.0`.
   - `raw = base_seconds * (multiplier ** (attempt - 1))` (overflow-safe, clamped to `max_seconds`).
   - `capped = min(max_seconds, raw)`.
   - With `jitter = false`: returns `capped`.
   - With `jitter = true` (AWS Full Jitter): returns a uniform sample in `[0.0, capped]`.
3. **Decorrelated Jitter (`decorrelated_jitter`)**
   - `previous = base_seconds` if `prev_delay is None` else `max(base_seconds, prev_delay)`.
   - Returns a uniform sample in `[base_seconds, min(max_seconds, previous * 3.0)]`.

## Retry Execution Invariants
- Never retry `PermanentError` or cancellation (`OperationCanceledError`, `asyncio.CancelledError`).
- Abort before sleeping if `OperationContext` remaining budget is `<= delay`.
- When `max_attempts` is exhausted, raise `RetryExhaustedError` chaining the last failure (`__cause__`).
