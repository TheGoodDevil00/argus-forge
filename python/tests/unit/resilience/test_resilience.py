# Unit tests for argus_forge.resilience modules.
from __future__ import annotations

import asyncio
import random

import pytest

from argus_forge.core.context import OperationContext
from argus_forge.core.errors import (
    CircuitOpenError,
    OperationCanceledError,
    OperationTimeoutError,
    PermanentError,
    RetryExhaustedError,
    TransientError,
)
from argus_forge.resilience.backoff import DecorrelatedJitterBackoff, ExponentialBackoff, FixedBackoff
from argus_forge.resilience.circuit_breaker import CircuitBreaker, CircuitState
from argus_forge.resilience.retry import RetryPolicy
from argus_forge.resilience.timeout import run_with_timeout
from argus_forge.testing.fakes import FakeClock


def test_backoff_strategies() -> None:
    assert FixedBackoff(0.2).next_delay(3) == 0.2
    det = ExponentialBackoff(base_seconds=0.1, max_seconds=0.5, jitter=False)
    assert [det.next_delay(i) for i in (1, 2, 3, 4)] == [0.1, 0.2, 0.4, 0.5]
    dj = DecorrelatedJitterBackoff(base_seconds=0.1, max_seconds=1.0, rng=random.Random(7))
    assert 0.1 <= dj.next_delay(1) <= 1.0


async def test_retry_policy_and_timeout() -> None:
    clock = FakeClock()
    attempts = 0

    async def flaky() -> str:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise TransientError("try again")
        return "ok"

    policy = RetryPolicy(max_attempts=3, backoff=FixedBackoff(0.1), clock=clock)
    assert await policy.execute(flaky) == "ok"
    assert clock.sleep_history == [0.1, 0.1]

    async def perm() -> None:
        raise PermanentError("bad")

    with pytest.raises(PermanentError):
        await policy.execute(perm)

    async def always_fail() -> None:
        raise TransientError("down")

    with pytest.raises(RetryExhaustedError):
        await RetryPolicy(max_attempts=2, backoff=FixedBackoff(0.0), clock=clock).execute(always_fail)

    async def slow() -> None:
        await asyncio.sleep(5.0)

    with pytest.raises(OperationTimeoutError):
        await run_with_timeout(slow, timeout_seconds=0.03)

    ctx = OperationContext.create()
    ctx.cancel()
    with pytest.raises(OperationCanceledError):
        await run_with_timeout(slow, timeout_seconds=5.0, context=ctx)


async def test_circuit_breaker_lifecycle() -> None:
    clock = FakeClock()
    breaker = CircuitBreaker(failure_threshold=2, recovery_timeout_seconds=5.0, success_threshold=1, clock=clock)

    async def fail() -> None:
        raise TransientError("err")

    for _ in range(2):
        with pytest.raises(TransientError):
            await breaker.call(fail)

    assert breaker.state == CircuitState.OPEN
    with pytest.raises(CircuitOpenError):
        await breaker.call(lambda: asyncio.sleep(0))

    clock.advance(5.0)
    assert breaker.state == CircuitState.HALF_OPEN

    async def ok() -> str:
        return "recovered"

    assert await breaker.call(ok) == "recovered"
    assert breaker.state == CircuitState.CLOSED
