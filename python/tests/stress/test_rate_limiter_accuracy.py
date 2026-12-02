# Stress test: verifies TokenBucketRateLimiter enforces burst + sustained ceiling under high contention.
from __future__ import annotations

import asyncio

import pytest

from argus_forge.concurrency.rate_limiter import TokenBucketRateLimiter
from argus_forge.testing.fakes import FakeClock

pytestmark = pytest.mark.stress


async def test_rate_limiter_accuracy_under_contention() -> None:
    clock = FakeClock(monotonic_start=1_000.0)
    limiter = TokenBucketRateLimiter(rate_per_second=20.0, capacity=5.0, clock=clock)

    allowed_count = 0

    async def _burst_caller() -> None:
        nonlocal allowed_count
        decision = await limiter.allow("shared-key")
        if decision.allowed:
            allowed_count += 1

    # 100 concurrent callers at the exact same instant must only ever receive the 5-token burst.
    await asyncio.gather(*(_burst_caller() for _ in range(100)))
    assert allowed_count == 5

    # Advance 1 second in 4 x 0.25s steps (5 tokens per step = 20 total sustained rate).
    second_wave = 0
    for _ in range(4):
        clock.advance(0.25)

        async def _wave_step() -> None:
            nonlocal second_wave
            if (await limiter.allow("shared-key")).allowed:
                second_wave += 1

        await asyncio.gather(*(_wave_step() for _ in range(25)))

    assert second_wave == 20
