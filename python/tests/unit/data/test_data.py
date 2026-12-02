# Unit tests for argus_forge.data modules including pipeline abort-deadlock regression.
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import aclosing

import pytest

from argus_forge.data.batching import batch_async, windowed_batch_async
from argus_forge.data.checkpoint import InMemoryCheckpointStore
from argus_forge.data.partitioning import group_by_partition, hash_partition, partition_int_range
from argus_forge.data.pipeline import PipelineBuilder
from argus_forge.testing.fakes import FakeClock


async def _gen(n: int) -> AsyncIterator[int]:
    for i in range(n):
        await asyncio.sleep(0)
        yield i


async def test_batching_closes_generator_and_virtual_window() -> None:
    closed = False

    async def tracked_gen() -> AsyncIterator[int]:
        nonlocal closed
        try:
            for i in range(100):
                await asyncio.sleep(0)
                yield i
        finally:
            closed = True

    async with aclosing(batch_async(tracked_gen(), max_size=2)) as batches_gen:
        async for batch in batches_gen:
            assert batch == [0, 1]
            break
    assert closed is True

    clock = FakeClock(manual_advance=True)

    async def timed_stream() -> AsyncIterator[int]:
        yield 1
        await asyncio.sleep(0.01)
        clock.advance(0.5)
        await asyncio.sleep(0.01)
        yield 2

    batches = [
        b
        async for b in windowed_batch_async(
            timed_stream(),
            max_size=10,
            max_wait_seconds=0.2,
            clock=clock,
        )
    ]
    assert batches == [[1], [2]]


async def test_pipeline_does_not_deadlock_when_downstream_stage_fails() -> None:
    async def stage1(x: int) -> int:
        return x + 1

    async def failing_stage2(x: int) -> int:
        if x >= 2:
            raise RuntimeError("stage 2 exploded")
        return x * 10

    pipeline = PipelineBuilder(buffer_size=1).map(stage1).map(failing_stage2)
    # Must fail cleanly and immediately rather than deadlocking on full queues with _END sentinels.
    async with asyncio.timeout(0.5):
        with pytest.raises(ExceptionGroup) as exc_info:
            await pipeline.run(_gen(100))
        assert any(isinstance(e, RuntimeError) for e in exc_info.value.exceptions)


async def test_pipeline_checkpoint_and_partitioning() -> None:
    async def double(x: int) -> int:
        return x * 2

    out = await PipelineBuilder(buffer_size=4).map(double, concurrency=2).run(_gen(6))
    assert sorted(out) == [0, 2, 4, 6, 8, 10]

    cp_store = InMemoryCheckpointStore(clock=FakeClock())
    await cp_store.save("job-1", {"offset": 500})
    loaded = await cp_store.load("job-1")
    assert loaded is not None and loaded.cursor == {"offset": 500}

    ranges = partition_int_range(0, 10, 3)
    assert [(r.start, r.end) for r in ranges] == [(0, 4), (4, 7), (7, 10)]
    assert hash_partition("tenant-42", 8) == hash_partition("tenant-42", 8)
    grouped = group_by_partition(["a", "b", "c"], key_fn=lambda x: x, num_partitions=4)
    assert sum(len(v) for v in grouped.values()) == 3
