# Integration test: verifies keyset pagination remains stable under concurrent inserts.
from __future__ import annotations

import pytest
from sqlalchemy import Column, Integer, MetaData, String, Table, insert, select

from argus_forge.db.engine import DatabaseEngine
from argus_forge.db.pagination import CursorDirection, paginate_keyset
from argus_forge.db.session import session_scope
from argus_forge.testing.factories import create_schema, drop_schema

pytestmark = pytest.mark.integration

_META = MetaData()
_items = Table(
    "it_keyset_items",
    _META,
    Column("id", Integer, primary_key=True),
    Column("label", String(64), nullable=False),
)


async def test_keyset_pagination_under_concurrent_inserts(pg_engine: DatabaseEngine) -> None:
    await create_schema(pg_engine.engine, _META)
    try:
        async with session_scope(pg_engine.session_factory) as session:
            await session.execute(insert(_items).values([{"id": i, "label": f"row-{i}"} for i in range(1, 11)]))

        seen: list[int] = []
        async with session_scope(pg_engine.session_factory) as session:
            page1 = await paginate_keyset(
                session,
                select(_items.c.id),
                order_columns=[_items.c.id],
                extract_cursor_values=lambda row_id: [row_id],
                limit=4,
                direction=CursorDirection.ASC,
            )
            seen.extend(page1.items)

        # Insert new row below page1 cursor; keyset pagination must not shift page 2 items.
        async with session_scope(pg_engine.session_factory) as session:
            await session.execute(insert(_items).values({"id": 0, "label": "late-insert"}))

        cursor = page1.next_cursor
        while cursor is not None:
            async with session_scope(pg_engine.session_factory) as session:
                page = await paginate_keyset(
                    session,
                    select(_items.c.id),
                    order_columns=[_items.c.id],
                    extract_cursor_values=lambda row_id: [row_id],
                    cursor=cursor,
                    limit=4,
                )
                seen.extend(page.items)
                cursor = page.next_cursor

        assert seen == list(range(1, 11))
    finally:
        await drop_schema(pg_engine.engine, _META)
