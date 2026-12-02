# Circuit Breaker Specification

## States
- `CLOSED`: Requests execute normally. Consecutive counted failures increment `failure_count`; any success resets `failure_count = 0`.
- `OPEN`: Requests fail fast (`CircuitOpenError`) with `retry_after_seconds` without invoking the dependency.
- `HALF_OPEN`: Entered lazily once `monotonic_now - opened_at >= recovery_timeout_seconds`. Allows up to `half_open_max_calls` concurrent probe calls.

## Transition Rules & Generation Isolation
1. `CLOSED -> OPEN`: When `failure_count >= failure_threshold`.
2. `OPEN -> HALF_OPEN`: When `elapsed >= recovery_timeout_seconds`.
3. `HALF_OPEN -> OPEN`: Immediately on any counted probe failure.
4. `HALF_OPEN -> CLOSED`: Once consecutive probe successes reach `success_threshold`.
5. **Generation / epoch guard:** Every state transition increments a monotonic generation counter so stale in-flight probes started in an earlier `HALF_OPEN` cycle MUST be ignored if they finish after the breaker has moved on to a newer cycle.

## Failure Classification
- Non-retryable errors (`PermanentError`) and cancellations MUST NOT increment failure counts or trip the breaker.
- Cancelled `HALF_OPEN` probes MUST release their probe slot without tripping the breaker.
