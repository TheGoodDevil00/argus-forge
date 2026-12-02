# Unit tests for argus_forge.data modules.
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

from argus_forge.data.batching import batch_async, windowed_batch_async
from argus_forge.data.checkpoint import InMemoryCheckpointStore
from argus_forge.data.partitioning import group_by_partition, hash_partition, partition_int_range
from argus_forge.data.pipeline import PipelineBuilder
from argus_forge.testing.fakes import FakeClock


async def _gen(n: int) -> AsyncIterator[int]:
    for i in range(n):
        await asyncio.sleep(0)
        yield i


async def test_batching_and_windowed_batching() -> None:
    batches = [b async for b in batch_async(_gen(5), max_size=2)]
    assert batches == [[0, 1], [2, 3], [4]]

    async def slow_stream() -> AsyncIterator[int]:
        yield 1
        await asyncio.sleep(0.05)
        yield 2

    windowed = [b async for b in windowed_batch_async(slow_stream(), max_size=10, max_wait_seconds=0.02)]
    assert windowed == [[1], [2]]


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
