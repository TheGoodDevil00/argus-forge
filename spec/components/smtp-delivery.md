# SMTP Delivery & Error Classification Specification

## Reply Classification (`classify.py`)
Classifies SMTP `(reply_code, enhanced_code, message)` into one of three actions:
1. **`RETRY`** (transient failure):
   - All `4xx` reply codes (e.g., `421` service unavailable, `450`/`451` temp failure, `452` insufficient storage, `454` TLS temp failure).
   - Rate-limit/greylisting messages (`421 4.7.0`, `451 4.7.1`, etc.).
2. **`SUPPRESS`** (hard bounce / address permanently invalid or blocked):
   - `550` / `551` / `553` with enhanced codes `5.1.1` (bad destination mailbox), `5.1.2` (bad host), `5.1.10` (recipient not found), `5.2.1` (mailbox disabled), or bounce text indicating unknown user / no such user / disabled mailbox / unsubscribe complaint.
3. **`PERMANENT`** (non-retryable protocol/auth/content rejection that should NOT suppress the recipient):
   - `5xx` syntax/auth/policy/size errors (`500`–`504`, `530`, `535`, `552` message too large, `554` policy/relay rejection when not recipient-invalid).

## Delivery Pipeline
1. Check suppression list *before* calling SMTP.
2. Enforce per-provider `RateLimiter` + `ConcurrencyLimiter` + `CircuitBreaker`.
3. Retry `RETRY` outcomes with exponential backoff; record `SUPPRESS` addresses automatically in the suppression store.
