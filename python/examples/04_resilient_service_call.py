# Example 04: Composing bulkhead + circuit breaker + retry + timeout around a flaky upstream call.
from __future__ import annotations

import asyncio

from argus_forge.concurrency.limiter import ConcurrencyLimiter
from argus_forge.core.context import OperationContext, use_context
from argus_forge.core.errors import TransientError
from argus_forge.resilience.backoff import ExponentialBackoff
from argus_forge.resilience.circuit_breaker import CircuitBreaker
from argus_forge.resilience.retry import RetryPolicy
from argus_forge.resilience.timeout import run_with_timeout


async def main() -> None:
    limiter = ConcurrencyLimiter(4, name="upstream_api", wait_timeout_seconds=1.0)
    breaker = CircuitBreaker(name="upstream_api", failure_threshold=3, recovery_timeout_seconds=5.0)
    retry = RetryPolicy(max_attempts=3, backoff=ExponentialBackoff(base_seconds=0.05, max_seconds=0.5))

    attempts = 0

    async def flaky_upstream() -> str:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise TransientError("Upstream returned 503")
        return "upstream-ok"

    ctx = OperationContext.create(correlation_id="api-call-1", timeout_seconds=5.0)
    with use_context(ctx):
        result = await retry.execute(
            lambda: limiter.run(
                lambda: breaker.call(lambda: run_with_timeout(flaky_upstream, timeout_seconds=1.0))
            )
        )
    print(f"Result={result!r} after {attempts} attempt(s)")


if __name__ == "__main__":
    asyncio.run(main())
