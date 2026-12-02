# Unit tests for argus_forge.concurrency modules.
from __future__ import annotations

import asyncio

import pytest

from argus_forge.concurrency.idempotency import IdempotencyExecutor, InMemoryIdempotencyStore
from argus_forge.concurrency.limiter import BulkheadRegistry
from argus_forge.concurrency.rate_limiter import RateLimitExceededError, TokenBucketRateLimiter
from argus_forge.concurrency.single_flight import SingleFlight
from argus_forge.concurrency.worker_pool import WorkerPool
from argus_forge.core.context import OperationContext, get_current_context, use_context
from argus_forge.core.errors import BackpressureError, ConfigurationError, IdempotencyConflictError
from argus_forge.testing.fakes import FakeClock


async def test_limiter_and_bulkhead_registry() -> None:
    reg = BulkheadRegistry()
    lim = reg.get_or_create("pg", max_concurrency=1, wait_timeout_seconds=0.0)
    with pytest.raises(ConfigurationError):
        reg.get_or_create("pg", max_concurrency=1, wait_timeout_seconds=1.0)

    entered = asyncio.Event()
    release = asyncio.Event()

    async def hold() -> None:
        async with lim.acquire():
            entered.set()
            await release.wait()

    t = asyncio.create_task(hold())
    await entered.wait()
    with pytest.raises(BackpressureError):
        await lim.run(lambda: asyncio.sleep(0))
    release.set()
    await t


async def test_rate_limiter_lru_and_wait() -> None:
    clock = FakeClock(monotonic_start=10.0)
    limiter = TokenBucketRateLimiter(rate_per_second=10.0, capacity=1.0, max_keys=2, clock=clock)
    assert (await limiter.allow("a")).allowed is True
    with pytest.raises(RateLimitExceededError):
        await limiter.acquire("a", wait=False)
    assert (await limiter.acquire("a", wait=True)).allowed is True
    await limiter.allow("b")
    await limiter.allow("c")  # evicts LRU key "a" without error


async def test_worker_pool_single_flight_and_idempotency() -> None:
    pool = WorkerPool(worker_count=2, max_queue_size=4)
    await pool.start()
    try:
        with use_context(OperationContext.create(correlation_id="job-7")):
            seen = await pool.submit(lambda: asyncio.sleep(0, result=get_current_context()))
            assert seen is not None and seen.correlation_id == "job-7"
    finally:
        await pool.stop()

    sf = SingleFlight()
    runs = 0

    async def expensive() -> str:
        nonlocal runs
        runs += 1
        await asyncio.sleep(0.02)
        return "value"

    r1, r2 = await asyncio.gather(sf.call_detailed("k", expensive), sf.call_detailed("k", expensive))
    assert runs == 1
    assert r1.value == "value" and r2.value == "value"
    assert r1.shared and r2.shared

    clock = FakeClock()
    idem = IdempotencyExecutor(InMemoryIdempotencyStore(clock=clock), ttl_seconds=60.0)
    exec_count = 0

    async def charge() -> dict[str, int]:
        nonlocal exec_count
        exec_count += 1
        return {"charged": 100}

    first = await idem.execute("idem-1", request_payload={"amount": 100}, fn=charge)
    second = await idem.execute("idem-1", request_payload={"amount": 100}, fn=charge)
    assert first == second == {"charged": 100}
    assert exec_count == 1
    with pytest.raises(IdempotencyConflictError):
        await idem.execute("idem-1", request_payload={"amount": 200}, fn=charge)
