# Transaction scope and unit-of-work helpers with explicit Postgres isolation levels.
from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from enum import StrEnum

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


class IsolationLevel(StrEnum):
    READ_COMMITTED = "READ COMMITTED"
    REPEATABLE_READ = "REPEATABLE READ"
    SERIALIZABLE = "SERIALIZABLE"


@asynccontextmanager
async def session_scope(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    isolation_level: IsolationLevel | None = None,
    read_only: bool = False,
) -> AsyncIterator[AsyncSession]:
    async with session_factory() as session:
        if isolation_level is not None:
            # connection(execution_options=...) applies isolation_level before issuing BEGIN and autobegins the session tx.
            await session.connection(execution_options={"isolation_level": str(isolation_level)})
            try:
                if read_only:
                    dialect = session.bind.dialect.name if session.bind is not None else ""
                    if dialect == "postgresql":
                        await session.execute(text("SET TRANSACTION READ ONLY"))
                yield session
                await session.commit()
            except BaseException:
                await session.rollback()
                raise
            return

        async with session.begin():
            if read_only:
                dialect = session.bind.dialect.name if session.bind is not None else ""
                if dialect == "postgresql":
                    # Postgres rejects accidental writes inside read-only transactions and enables replica safety.
                    await session.execute(text("SET TRANSACTION READ ONLY"))
            yield session


class UnitOfWork:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    @asynccontextmanager
    async def begin(
        self,
        *,
        isolation_level: IsolationLevel | None = None,
        read_only: bool = False,
    ) -> AsyncIterator[AsyncSession]:
        async with session_scope(
            self._session_factory,
            isolation_level=isolation_level,
            read_only=read_only,
        ) as session:
            yield session


__all__ = [
    "IsolationLevel",
    "UnitOfWork",
    "session_scope",
]
