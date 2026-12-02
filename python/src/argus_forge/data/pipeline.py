# Bounded multi-stage async pipelines with end-to-end backpressure and clean cancellation.
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterable, Awaitable, Callable
from typing import Any, TypeVar

from argus_forge.core.errors import ConfigurationError

InT = TypeVar("InT")
OutT = TypeVar("OutT")

_END = object()


class PipelineBuilder:
    def __init__(self, *, buffer_size: int = 64) -> None:
        if buffer_size < 1:
            raise ConfigurationError("buffer_size must be >= 1", details={"buffer_size": buffer_size})
        self._buffer_size = buffer_size
        self._transforms: list[tuple[str, Callable[[Any], Awaitable[Any]], int]] = []

    def map(
        self,
        fn: Callable[[Any], Awaitable[Any]],
        *,
        name: str | None = None,
        concurrency: int = 1,
    ) -> PipelineBuilder:
        if concurrency < 1:
            raise ConfigurationError("Stage concurrency must be >= 1", details={"concurrency": concurrency})
        stage_name = name or str(getattr(fn, "__name__", f"stage_{len(self._transforms)}"))
        self._transforms.append((stage_name, fn, concurrency))
        return self

    async def run(
        self,
        source: AsyncIterable[Any],
        *,
        sink: Callable[[Any], Awaitable[None]] | None = None,
    ) -> list[Any]:
        # Bounded queues between stages ensure slow sinks throttle upstream producers automatically.
        queues: list[asyncio.Queue[Any]] = [
            asyncio.Queue(maxsize=self._buffer_size) for _ in range(len(self._transforms) + 1)
        ]
        results: list[Any] = []

        async def _produce() -> None:
            async for item in source:
                await queues[0].put(item)
            workers = self._transforms[0][2] if self._transforms else 1
            for _ in range(workers):
                await queues[0].put(_END)

        async def _stage_worker(
            in_q: asyncio.Queue[Any],
            out_q: asyncio.Queue[Any],
            fn: Callable[[Any], Awaitable[Any]],
            done_counter: list[int],
            worker_count: int,
            next_workers: int,
        ) -> None:
            try:
                while True:
                    item = await in_q.get()
                    if item is _END:
                        return
                    output = await fn(item)
                    await out_q.put(output)
            finally:
                done_counter[0] += 1
                # Emit _END sentinels downstream only after the last worker in this stage exits.
                if done_counter[0] == worker_count:
                    for _ in range(next_workers):
                        await out_q.put(_END)

        async def _consume(last_q: asyncio.Queue[Any]) -> None:
            while True:
                item = await last_q.get()
                if item is _END:
                    return
                if sink is not None:
                    await sink(item)
                else:
                    results.append(item)

        # TaskGroup automatically cancels all sibling stages if any stage or source raises an exception.
        async with asyncio.TaskGroup() as tg:
            tg.create_task(_produce(), name="pipeline-producer")
            for idx, (stage_name, fn, concurrency) in enumerate(self._transforms):
                in_q = queues[idx]
                out_q = queues[idx + 1]
                next_workers = self._transforms[idx + 1][2] if idx + 1 < len(self._transforms) else 1
                done_counter = [0]
                for w in range(concurrency):
                    tg.create_task(
                        _stage_worker(in_q, out_q, fn, done_counter, concurrency, next_workers),
                        name=f"pipeline-{stage_name}-{w}",
                    )
            tg.create_task(_consume(queues[-1]), name="pipeline-consumer")

        return results


__all__ = ["PipelineBuilder"]
