# Example 03: Bounded async streaming -> batching -> checkpointed bulk pipeline.
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

from argus_forge.data.batching import batch_async
from argus_forge.data.checkpoint import InMemoryCheckpointStore
from argus_forge.data.pipeline import PipelineBuilder


async def fake_csv_rows(total: int) -> AsyncIterator[dict[str, int]]:
    for row_id in range(1, total + 1):
        await asyncio.sleep(0)
        yield {"id": row_id, "amount": row_id * 10}


async def enrich_batch(batch: list[dict[str, int]]) -> list[dict[str, int]]:
    return [{**row, "amount_cents": row["amount"] * 100} for row in batch]


async def main() -> None:
    checkpoints = InMemoryCheckpointStore()
    total_written = 0

    async def write_sink(batch: list[dict[str, int]]) -> None:
        nonlocal total_written
        total_written += len(batch)
        last_id = batch[-1]["id"]
        await checkpoints.save("csv_import", {"last_id": last_id})

    pipeline = PipelineBuilder(buffer_size=4).map(enrich_batch, name="enrich", concurrency=2)
    await pipeline.run(batch_async(fake_csv_rows(25), max_size=5), sink=write_sink)
    cp = await checkpoints.load("csv_import")
    print(f"Imported {total_written} rows; last checkpoint={cp.cursor if cp else None}")


if __name__ == "__main__":
    asyncio.run(main())
