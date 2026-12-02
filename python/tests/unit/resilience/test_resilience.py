# Unit tests for argus_forge.resilience modules.
from __future__ import annotations

import asyncio
import random

import pytest

from argus_forge.core.context import OperationContext, get_current_context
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


async def test_retry_policy_context_binding_and_timeout() -> None:
    clock = FakeClock()
    attempts = 0
    seen_corr_ids: list[str | None] = []

    async def flaky() -> str:
        nonlocal attempts
        attempts += 1
        ctx = get_current_context()
        seen_corr_ids.append(ctx.correlation_id if ctx else None)
        if attempts < 3:
            raise TransientError("try again")
        return "ok"

    explicit_ctx = OperationContext.create(correlation_id="retry-corr-1", clock=clock)
    policy = RetryPolicy(max_attempts=3, backoff=FixedBackoff(0.1), clock=clock)
    assert await policy.execute(flaky, context=explicit_ctx) == "ok"
    assert seen_corr_ids == ["retry-corr-1", "retry-corr-1", "retry-corr-1"]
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

    # Deterministic virtual-clock timeout with zero wall-clock sleep.
    vclock = FakeClock(manual_advance=True)

    async def advance_soon() -> None:
        await asyncio.sleep(0)
        vclock.advance(1.0)

    adv_task = asyncio.create_task(advance_soon())
    with pytest.raises(OperationTimeoutError):
        await run_with_timeout(slow, timeout_seconds=1.0, clock=vclock)
    await adv_task

    ctx = OperationContext.create()
    ctx.cancel()
    with pytest.raises(OperationCanceledError):
        await run_with_timeout(slow, timeout_seconds=5.0, context=ctx)


async def test_circuit_breaker_lifecycle_and_generation_isolation() -> None:
    clock = FakeClock()
    breaker = CircuitBreaker(
        failure_threshold=1,
        recovery_timeout_seconds=5.0,
        success_threshold=1,
        half_open_max_calls=2,
        clock=clock,
    )

    async def fail() -> None:
        raise TransientError("err")

    with pytest.raises(TransientError):
        await breaker.call(fail)
    assert breaker.state == CircuitState.OPEN

    clock.advance(5.0)
    assert breaker.state == CircuitState.HALF_OPEN

    # Launch stale probe 1 from generation 2; probe 2 fails immediately -> OPEN -> advance -> HALF_OPEN (gen 4).
    gate = asyncio.Event()

    async def stale_probe() -> str:
        await gate.wait()
        return "late-success"

    p1 = asyncio.create_task(breaker.call(stale_probe))
    await asyncio.sleep(0)
    with pytest.raises(TransientError):
        await breaker.call(fail)
    assert breaker.state == CircuitState.OPEN

    clock.advance(5.0)
    assert breaker.state == CircuitState.HALF_OPEN

    # Let stale probe 1 from earlier generation finish; it MUST NOT close the new HALF_OPEN cycle.
    gate.set()
    assert await p1 == "late-success"
    assert breaker.state == CircuitState.HALF_OPEN

    # Fresh probe in current generation closes breaker cleanly.
    async def ok() -> str:
        return "recovered"

    assert await breaker.call(ok) == "recovered"
    assert breaker.state == CircuitState.CLOSED

    # Sanity check OPEN rejection.
    with pytest.raises(TransientError):
        await breaker.call(fail)
    with pytest.raises(CircuitOpenError):
        await breaker.call(ok)
