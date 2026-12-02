# Benchmark: keyset seek pagination vs OFFSET pagination at increasing depth.
from __future__ import annotations

import asyncio
import os
import time

from sqlalchemy import Column, Integer, MetaData, String, Table, select, text

from argus_forge.core.settings import SecretStr
from argus_forge.db.bulk import copy_records_postgres
from argus_forge.db.engine import DatabaseEngine, DatabaseSettings
from argus_forge.db.pagination import encode_cursor, paginate_keyset, paginate_offset
from argus_forge.db.session import session_scope

_META = MetaData()
_items = Table(
    "bench_pagination_items",
    _META,
    Column("id", Integer, primary_key=True),
    Column("label", String(64), nullable=False),
)


async def main() -> None:
    dsn = os.getenv("ARGUS_DB_DSN", "postgresql+asyncpg://argus:argus@localhost:5432/argus_forge")
    db = DatabaseEngine(DatabaseSettings(dsn=SecretStr(dsn)))
    await db.start()
    total = 50_000
    try:
        async with db.engine.begin() as conn:
            await conn.run_sync(_META.create_all)
        async with session_scope(db.session_factory) as session:
            await session.execute(text("TRUNCATE TABLE bench_pagination_items"))
            await copy_records_postgres(
                session,
                "bench_pagination_items",
                columns=["id", "label"],
                records=((i, f"item-{i}") for i in range(1, total + 1)),
            )

        for depth in (100, 10_000, 45_000):
            async with session_scope(db.session_factory, read_only=True) as session:
                t0 = time.perf_counter()
                await paginate_offset(session, select(_items.c.id).order_by(_items.c.id), offset=depth, limit=50)
                offset_ms = (time.perf_counter() - t0) * 1000

                cursor = encode_cursor([depth])
                t1 = time.perf_counter()
                await paginate_keyset(
                    session,
                    select(_items.c.id),
                    order_columns=[_items.c.id],
                    extract_cursor_values=lambda x: [x],
                    cursor=cursor,
                    limit=50,
                )
                keyset_ms = (time.perf_counter() - t1) * 1000
                print(f"depth={depth:>5}: offset={offset_ms:.2f}ms  keyset={keyset_ms:.2f}ms")
    finally:
        await db.stop()


if __name__ == "__main__":
    asyncio.run(main())
