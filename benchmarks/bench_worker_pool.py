# Benchmark: WorkerPool throughput and latency across worker counts.
from __future__ import annotations

import asyncio
import time

from argus_forge.concurrency.worker_pool import WorkerPool


async def run_benchmark(*, worker_count: int, total_jobs: int = 2000, io_delay: float = 0.001) -> None:
    pool = WorkerPool(
        worker_count=worker_count,
        max_queue_size=total_jobs,
        enqueue_timeout_seconds=5.0,
    )
    await pool.start()
    start = time.perf_counter()
    try:
        async def _job() -> None:
            await asyncio.sleep(io_delay)

        await asyncio.gather(*(pool.submit(_job) for _ in range(total_jobs)))
    finally:
        await pool.stop()
    elapsed = time.perf_counter() - start
    rate = total_jobs / elapsed
    print(f"workers={worker_count:>3} jobs={total_jobs} elapsed={elapsed:.3f}s throughput={rate:,.0f} jobs/s")


async def main() -> None:
    for workers in (1, 4, 16, 64):
        await run_benchmark(worker_count=workers)


if __name__ == "__main__":
    asyncio.run(main())
