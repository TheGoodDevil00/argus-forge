# Integration test: forces a real Postgres deadlock (40P01) and verifies run_in_tx_with_retry recovers.
from __future__ import annotations

import asyncio

import pytest
from sqlalchemy import Column, Integer, MetaData, Table, insert, text

from argus_forge.db.engine import DatabaseEngine
from argus_forge.db.tx_retry import run_in_tx_with_retry
from argus_forge.testing.factories import create_schema, drop_schema

pytestmark = pytest.mark.integration

_META = MetaData()
_accounts = Table(
    "it_deadlock_accounts",
    _META,
    Column("id", Integer, primary_key=True),
    Column("balance", Integer, nullable=False),
)


async def test_deadlock_recovery(pg_engine: DatabaseEngine) -> None:
    await create_schema(pg_engine.engine, _META)
    try:
        async with pg_engine.session_factory() as s:
            async with s.begin():
                await s.execute(
                    insert(_accounts).values([{"id": 1, "balance": 100}, {"id": 2, "balance": 100}])
                )

        barrier = asyncio.Barrier(2)
        retries = 0

        async def _worker(first_id: int, second_id: int) -> None:
            nonlocal retries

            async def _tx(session):  # type: ignore[no-untyped-def]
                nonlocal retries
                retries += 1
                await session.execute(
                    text("UPDATE it_deadlock_accounts SET balance = balance + 1 WHERE id = :id"),
                    {"id": first_id},
                )
                try:
                    async with asyncio.timeout(2.0):
                        await barrier.wait()
                except TimeoutError:
                    pass
                await session.execute(
                    text("UPDATE it_deadlock_accounts SET balance = balance + 1 WHERE id = :id"),
                    {"id": second_id},
                )

            await run_in_tx_with_retry(pg_engine.session_factory, _tx)

        await asyncio.gather(_worker(1, 2), _worker(2, 1))
        assert retries >= 3
    finally:
        await drop_schema(pg_engine.engine, _META)
