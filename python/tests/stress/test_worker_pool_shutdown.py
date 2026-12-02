# Stress test: verifies WorkerPool drains all accepted work without lost or duplicated jobs on shutdown.
from __future__ import annotations

import asyncio

import pytest

from argus_forge.concurrency.worker_pool import WorkerPool
from argus_forge.core.errors import BackpressureError

pytestmark = pytest.mark.stress


async def test_worker_pool_no_lost_or_duplicated_jobs_on_drain() -> None:
    pool = WorkerPool(
        worker_count=8,
        max_queue_size=200,
        enqueue_timeout_seconds=1.0,
        drain_timeout_seconds=10.0,
    )
    await pool.start()

    processed: list[int] = []
    accepted: list[int] = []

    async def _submit_item(idx: int) -> None:
        async def _job() -> int:
            await asyncio.sleep(0.002)
            processed.append(idx)
            return idx

        try:
            res = await pool.submit(_job)
            accepted.append(res)
        except BackpressureError:
            pass

    producers = [asyncio.create_task(_submit_item(i)) for i in range(150)]
    await asyncio.sleep(0.01)
    stop_task = asyncio.create_task(pool.stop())
    await asyncio.gather(*producers, stop_task)

    assert sorted(processed) == sorted(accepted)
    assert len(processed) == len(set(processed))
    assert len(processed) > 0
    assert pool.is_running is False
