# Size-based and time-windowed chunking over async iterables with clean generator closure.
from __future__ import annotations

import asyncio
import math
from collections.abc import AsyncIterable, AsyncIterator
from typing import Any, TypeVar

from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.errors import ConfigurationError

T = TypeVar("T")


async def _close_async_iterator(iterator: Any) -> None:
    aclose = getattr(iterator, "aclose", None)
    if callable(aclose):
        await aclose()


async def batch_async(items: AsyncIterable[T], *, max_size: int) -> AsyncIterator[list[T]]:
    if max_size < 1:
        raise ConfigurationError("max_size must be >= 1", details={"max_size": max_size})
    iterator = aiter(items)
    batch: list[T] = []
    try:
        async for item in iterator:
            batch.append(item)
            if len(batch) >= max_size:
                yield batch
                batch = []
        if batch:
            yield batch
    finally:
        await _close_async_iterator(iterator)


async def windowed_batch_async(
    items: AsyncIterable[T],
    *,
    max_size: int,
    max_wait_seconds: float,
    clock: Clock = DEFAULT_CLOCK,
) -> AsyncIterator[list[T]]:
    if max_size < 1:
        raise ConfigurationError("max_size must be >= 1", details={"max_size": max_size})
    if not math.isfinite(max_wait_seconds) or max_wait_seconds <= 0:
        raise ConfigurationError(
            "max_wait_seconds must be a finite number > 0",
            details={"max_wait_seconds": max_wait_seconds},
        )

    iterator = aiter(items)
    batch: list[T] = []
    batch_deadline: float | None = None
    next_task: asyncio.Task[T] | None = None
    use_virtual_timer = bool(getattr(clock, "supports_virtual_timers", False))

    async def _pull_next() -> T:
        return await anext(iterator)

    try:
        while True:
            if next_task is None:
                next_task = asyncio.create_task(_pull_next())

            if batch_deadline is None:
                # No partial batch buffered yet: wait without timer so idle streams don't spin.
                try:
                    item = await asyncio.shield(next_task)
                except StopAsyncIteration:
                    next_task = None
                    break
                next_task = None
                batch.append(item)
                if len(batch) >= max_size:
                    yield batch
                    batch = []
                else:
                    batch_deadline = clock.monotonic() + max_wait_seconds
                continue

            remaining = max(0.0, batch_deadline - clock.monotonic())
            if use_virtual_timer:
                sleep_task = asyncio.create_task(clock.sleep(remaining))
                try:
                    done, _ = await asyncio.wait(
                        {next_task, sleep_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    if not sleep_task.done():
                        sleep_task.cancel()
                        await asyncio.gather(sleep_task, return_exceptions=True)

                if sleep_task in done and next_task not in done:
                    if batch:
                        yield batch
                        batch = []
                    batch_deadline = None
                    continue

                try:
                    item = await asyncio.shield(next_task)
                except StopAsyncIteration:
                    next_task = None
                    break
                next_task = None
                batch.append(item)
                if len(batch) >= max_size:
                    yield batch
                    batch = []
                    batch_deadline = None
                continue

            try:
                async with asyncio.timeout(remaining):
                    item = await asyncio.shield(next_task)
            except TimeoutError:
                # Time window expired: flush the buffered items while keeping next_task alive for the next cycle.
                if batch:
                    yield batch
                    batch = []
                batch_deadline = None
            except StopAsyncIteration:
                next_task = None
                break
            else:
                next_task = None
                batch.append(item)
                if len(batch) >= max_size:
                    yield batch
                    batch = []
                    batch_deadline = None

        if batch:
            yield batch
    finally:
        if next_task is not None and not next_task.done():
            next_task.cancel()
            await asyncio.gather(next_task, return_exceptions=True)
        await _close_async_iterator(iterator)


__all__ = [
    "batch_async",
    "windowed_batch_async",
]
