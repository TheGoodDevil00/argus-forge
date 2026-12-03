# Integration test: verifies Postgres COPY loading correctness and row count.
from __future__ import annotations

import pytest
from sqlalchemy import Column, Integer, MetaData, String, Table, func, select

from argus_forge.db.bulk import bulk_upsert_chunks, copy_records_postgres
from argus_forge.db.engine import DatabaseEngine
from argus_forge.db.session import session_scope
from argus_forge.testing.factories import create_schema, drop_schema

pytestmark = pytest.mark.integration

_META = MetaData()
_events = Table(
    "it_bulk_copy_events",
    _META,
    Column("id", Integer, primary_key=True),
    Column("name", String(64), nullable=False),
)


async def test_bulk_copy_postgres(pg_engine: DatabaseEngine) -> None:
    await create_schema(pg_engine.engine, _META)
    try:
        records = [(i, f"event-{i}") for i in range(1, 1001)]
        async with session_scope(pg_engine.session_factory) as session:
            inserted = await copy_records_postgres(
                session,
                "it_bulk_copy_events",
                columns=["id", "name"],
                records=records,
            )
            assert inserted == 1000

        async with session_scope(pg_engine.session_factory, read_only=True) as session:
            count = await session.scalar(select(func.count()).select_from(_events))
            assert count == 1000

        # Duplicate conflict on bulk_upsert_chunks DO NOTHING must return exact affected rowcount (0).
        async with session_scope(pg_engine.session_factory) as session:
            affected = await bulk_upsert_chunks(
                session,
                _events,
                [{"id": 1, "name": "dup"}, {"id": 2, "name": "dup2"}],
                conflict_columns=["id"],
                chunk_size=10,
            )
            assert affected == 0
    finally:
        await drop_schema(pg_engine.engine, _META)
