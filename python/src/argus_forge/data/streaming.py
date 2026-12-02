# Server-side cursor streaming over large SQLAlchemy queries in constant memory.
from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

from sqlalchemy import Select
from sqlalchemy.ext.asyncio import AsyncSession

from argus_forge.core.errors import ConfigurationError


async def stream_batches(
    session: AsyncSession,
    stmt: Select[Any],
    *,
    batch_size: int = 500,
) -> AsyncIterator[list[Any]]:
    if batch_size < 1:
        raise ConfigurationError("batch_size must be >= 1", details={"batch_size": batch_size})

    # yield_per instructs SQLAlchemy + asyncpg to stream rows using a server-side cursor
    # instead of buffering the entire result set into Python RAM.
    result = await session.stream_scalars(stmt.execution_options(yield_per=batch_size))
    try:
        async for partition in result.partitions(batch_size):
            yield list(partition)
    finally:
        await result.close()


async def stream_rows(
    session: AsyncSession,
    stmt: Select[Any],
    *,
    batch_size: int = 500,
) -> AsyncIterator[Any]:
    async for chunk in stream_batches(session, stmt, batch_size=batch_size):
        for row in chunk:
            yield row


__all__ = [
    "stream_batches",
    "stream_rows",
]
