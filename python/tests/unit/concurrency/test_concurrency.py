# Unit tests for argus_forge.concurrency modules.
from __future__ import annotations

import asyncio

import pytest

from argus_forge.concurrency.idempotency import (
    IdempotencyExecutor,
    InMemoryIdempotencyStore,
    compute_request_hash,
)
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
    await limiter.allow("c")


async def test_worker_pool_single_flight_and_idempotency() -> None:
    pool = WorkerPool(worker_count=2, max_queue_size=4)
    await pool.start()
    try:
        with use_context(OperationContext.create(correlation_id="job-7")):
            seen = await pool.submit(lambda: asyncio.sleep(0, result=get_current_context()))
            assert seen is not None and seen.correlation_id == "job-7"
    finally:
        # Concurrent stop() calls must serialize cleanly without errors.
        await asyncio.gather(pool.stop(), pool.stop())

    # SingleFlight must isolate Caller 1's short deadline from Caller 2.
    sf = SingleFlight()
    gate = asyncio.Event()

    async def work() -> str:
        await gate.wait()
        return "value"

    short_ctx = OperationContext.create(timeout_seconds=0.01)
    long_ctx = OperationContext.create(timeout_seconds=5.0)

    async def caller1() -> str:
        with use_context(short_ctx):
            return await sf.call("shared-k", work)

    async def caller2() -> str:
        with use_context(long_ctx):
            return await sf.call("shared-k", work)

    t1 = asyncio.create_task(caller1())
    t2 = asyncio.create_task(caller2())
    await asyncio.sleep(0.02)
    short_ctx.cancel()
    gate.set()
    assert await t1 == "value"
    assert await t2 == "value"
    assert sf.in_flight_keys == 0

    # Idempotency shielded release on outer cancellation + max_keys LRU eviction.
    clock = FakeClock()
    store = InMemoryIdempotencyStore(max_keys=2, clock=clock)
    idem = IdempotencyExecutor(store, ttl_seconds=60.0)

    async def slow_op() -> dict[str, int]:
        await asyncio.sleep(5.0)
        return {"done": 1}

    task = asyncio.create_task(idem.execute("cancel-key", request_payload={"x": 1}, fn=slow_op))
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    # Key must have been released cleanly despite cancellation, so retrying succeeds.
    res = await idem.execute(
        "cancel-key", request_payload={"x": 1}, fn=lambda: asyncio.sleep(0, result={"done": 2})
    )
    assert res == {"done": 2}
    with pytest.raises(IdempotencyConflictError):
        await idem.execute("cancel-key", request_payload={"x": 99}, fn=slow_op)

    # Stale owner fencing: slow worker A cannot overwrite or delete worker B's reclaimed record.
    h = compute_request_hash({"v": 1})
    acq1 = await store.try_acquire("fenced", request_hash=h, ttl_seconds=5.0)
    assert acq1.acquired and acq1.record is not None
    clock.advance(6.0)
    acq2 = await store.try_acquire("fenced", request_hash=h, ttl_seconds=5.0)
    assert acq2.acquired and acq2.record is not None
    await store.complete(
        "fenced",
        request_hash=h,
        response_payload={"owner": "stale"},
        expected_created_at=acq1.record.created_at,
    )
    await store.release("fenced", request_hash=h, expected_created_at=acq1.record.created_at)
    await store.complete(
        "fenced",
        request_hash=h,
        response_payload={"owner": "fresh"},
        expected_created_at=acq2.record.created_at,
    )
    replay = await store.try_acquire("fenced", request_hash=h, ttl_seconds=5.0)
    assert not replay.acquired and replay.record is not None
    assert replay.record.response_payload == {"owner": "fresh"}
