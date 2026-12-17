# Resumable job checkpoint persistence (in-memory and Postgres-backed).
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol, runtime_checkable

from sqlalchemy import Column, DateTime, MetaData, String, Table, Text, delete, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.errors import ConfigurationError
from argus_forge.db.session import session_scope


@dataclass(frozen=True, slots=True)
class Checkpoint:
    job_name: str
    cursor: Any
    updated_at: datetime


@runtime_checkable
class CheckpointStore(Protocol):
    async def load(self, job_name: str) -> Checkpoint | None: ...

    async def save(self, job_name: str, cursor: Any) -> Checkpoint: ...

    async def clear(self, job_name: str) -> None: ...


class InMemoryCheckpointStore:
    def __init__(self, *, clock: Clock = DEFAULT_CLOCK) -> None:
        self._clock = clock
        self._data: dict[str, Checkpoint] = {}

    async def load(self, job_name: str) -> Checkpoint | None:
        if not job_name:
            raise ConfigurationError("job_name must be non-empty")
        return self._data.get(job_name)

    async def save(self, job_name: str, cursor: Any) -> Checkpoint:
        if not job_name:
            raise ConfigurationError("job_name must be non-empty")
        cp = Checkpoint(job_name=job_name, cursor=cursor, updated_at=self._clock.utc_now())
        self._data[job_name] = cp
        return cp

    async def clear(self, job_name: str) -> None:
        if not job_name:
            raise ConfigurationError("job_name must be non-empty")
        self._data.pop(job_name, None)


_METADATA = MetaData()

checkpoints_table = Table(
    "argus_data_checkpoints",
    _METADATA,
    Column("job_name", String(128), primary_key=True),
    Column("cursor_json", Text, nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False),
)


class PostgresCheckpointStore:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        clock: Clock = DEFAULT_CLOCK,
    ) -> None:
        self._session_factory = session_factory
        self._clock = clock

    async def load(self, job_name: str) -> Checkpoint | None:
        if not job_name:
            raise ConfigurationError("job_name must be non-empty")
        async with session_scope(self._session_factory, read_only=True) as session:
            row = (
                (
                    await session.execute(
                        select(checkpoints_table).where(checkpoints_table.c.job_name == job_name)
                    )
                )
                .mappings()
                .one_or_none()
            )
            if row is None:
                return None
            return Checkpoint(
                job_name=str(row["job_name"]),
                cursor=json.loads(str(row["cursor_json"])),
                updated_at=row["updated_at"],
            )

    async def save(self, job_name: str, cursor: Any) -> Checkpoint:
        if not job_name:
            raise ConfigurationError("job_name must be non-empty")
        now = self._clock.utc_now()
        encoded = json.dumps(cursor, separators=(",", ":"), default=str)
        async with session_scope(self._session_factory) as session:
            stmt = (
                pg_insert(checkpoints_table)
                .values(job_name=job_name, cursor_json=encoded, updated_at=now)
                .on_conflict_do_update(
                    index_elements=[checkpoints_table.c.job_name],
                    set_={"cursor_json": encoded, "updated_at": now},
                )
            )
            await session.execute(stmt)
        return Checkpoint(job_name=job_name, cursor=cursor, updated_at=now)

    async def clear(self, job_name: str) -> None:
        if not job_name:
            raise ConfigurationError("job_name must be non-empty")
        async with session_scope(self._session_factory) as session:
            await session.execute(delete(checkpoints_table).where(checkpoints_table.c.job_name == job_name))


__all__ = [
    "Checkpoint",
    "CheckpointStore",
    "InMemoryCheckpointStore",
    "PostgresCheckpointStore",
    "checkpoints_table",
]
