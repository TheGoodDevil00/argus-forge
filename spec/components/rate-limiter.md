# Rate Limiter Specification (Token Bucket)

## Model
- Parameters: `rate_per_second > 0` (finite), `capacity > 0` (finite).
- Each distinct `key` initializes with `tokens = capacity` (full burst available) at `last_refill = now`.

## Refill & Decision
1. `elapsed = max(0.0, now - last_refill)`.
2. `tokens = min(capacity, tokens + elapsed * rate_per_second)`; `last_refill = now`.
3. If `tokens + requested * 1e-9 >= requested`:
   - Deduct `tokens = max(0.0, tokens - requested)`.
   - Return `allowed = true`, `remaining = tokens`, `retry_after_seconds = 0.0`.
4. Otherwise:
   - Do **not** modify `tokens`.
   - `retry_after_seconds = max(0.0, requested - tokens) / rate_per_second`.
   - Return `allowed = false`, `remaining = tokens`, `retry_after_seconds`.

## Edge Cases
- Requesting `tokens > capacity` MUST fail fast with a configuration error rather than waiting forever.
- Empty `key` MUST be rejected.
