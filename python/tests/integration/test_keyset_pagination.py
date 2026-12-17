# Integration test: verifies keyset pagination with concurrent inserts, timestamps, UUIDs, and mixed order.
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Column, DateTime, Integer, MetaData, String, Table, Uuid, insert, select

from argus_forge.db.engine import DatabaseEngine
from argus_forge.db.pagination import CursorDirection, OrderSpec, paginate_keyset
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
_events = Table(
    "it_keyset_events",
    _META,
    Column("id", Uuid, primary_key=True),
    Column("created_at", DateTime(timezone=True), nullable=False),
)


async def test_keyset_pagination_under_concurrent_inserts(pg_engine: DatabaseEngine) -> None:
    await create_schema(pg_engine.engine, _META)
    try:
        async with session_scope(pg_engine.session_factory) as session:
            await session.execute(
                insert(_items).values([{"id": i, "label": f"row-{i}"} for i in range(1, 11)])
            )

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


async def test_keyset_pagination_with_timestamps_uuids_and_mixed_order(pg_engine: DatabaseEngine) -> None:
    await create_schema(pg_engine.engine, _META)
    try:
        base_ts = datetime(2026, 12, 1, 12, 0, 0, tzinfo=UTC)
        rows = [
            {
                "id": UUID(f"00000000-0000-0000-0000-{i:012d}"),
                "created_at": base_ts + timedelta(seconds=i // 2),
            }
            for i in range(1, 7)
        ]
        async with session_scope(pg_engine.session_factory) as session:
            await session.execute(insert(_events).values(rows))

        collected: list[tuple[datetime, UUID]] = []
        cursor: str | None = None
        while True:
            async with session_scope(pg_engine.session_factory, read_only=True) as session:
                stmt = select(_events)
                res = (
                    await session.execute(stmt.order_by(_events.c.created_at.desc(), _events.c.id.asc()))
                ).all()
                assert len(res) == 6
                page = await paginate_keyset(
                    session,
                    select(_events.c.id),
                    order_columns=[
                        OrderSpec(_events.c.created_at, CursorDirection.DESC),
                        OrderSpec(_events.c.id, CursorDirection.ASC),
                    ],
                    extract_cursor_values=lambda row_id: [
                        next(r["created_at"] for r in rows if r["id"] == row_id),
                        row_id,
                    ],
                    cursor=cursor,
                    limit=2,
                )
                for row_id in page.items:
                    ts = next(r["created_at"] for r in rows if r["id"] == row_id)
                    collected.append((ts, row_id))
                if not page.has_more:
                    break
                cursor = page.next_cursor

        expected = sorted(
            ((r["created_at"], r["id"]) for r in rows), key=lambda pair: (-pair[0].timestamp(), pair[1])
        )
        assert collected == expected
        _ = uuid4()
    finally:
        await drop_schema(pg_engine.engine, _META)
