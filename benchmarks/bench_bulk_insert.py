# Benchmark: row-by-row inserts vs chunked INSERT vs Postgres COPY.
from __future__ import annotations

import asyncio
import os
import time

from sqlalchemy import Column, Integer, MetaData, String, Table, insert, text

from argus_forge.core.settings import SecretStr
from argus_forge.db.bulk import bulk_insert_chunks, copy_records_postgres
from argus_forge.db.engine import DatabaseEngine, DatabaseSettings
from argus_forge.db.session import session_scope

_META = MetaData()
_bench_rows = Table(
    "bench_bulk_rows",
    _META,
    Column("id", Integer, primary_key=True),
    Column("payload", String(64), nullable=False),
)


async def main() -> None:
    dsn = os.getenv("ARGUS_DB_DSN", "postgresql+asyncpg://argus:argus@localhost:5432/argus_forge")
    db = DatabaseEngine(DatabaseSettings(dsn=SecretStr(dsn)))
    await db.start()
    total = 5000
    try:
        async with db.engine.begin() as conn:
            await conn.run_sync(_META.create_all)

        # 1. Row-by-row
        async with session_scope(db.session_factory) as session:
            await session.execute(text("TRUNCATE TABLE bench_bulk_rows"))
        t0 = time.perf_counter()
        async with session_scope(db.session_factory) as session:
            for i in range(500):
                await session.execute(insert(_bench_rows).values(id=i, payload=f"row-{i}"))
        print(f"row_by_row (500):   {time.perf_counter() - t0:.3f}s")

        # 2. Chunked insert
        async with session_scope(db.session_factory) as session:
            await session.execute(text("TRUNCATE TABLE bench_bulk_rows"))
        t1 = time.perf_counter()
        async with session_scope(db.session_factory) as session:
            await bulk_insert_chunks(
                session,
                _bench_rows,
                ({"id": i, "payload": f"row-{i}"} for i in range(total)),
                chunk_size=1000,
            )
        print(f"chunked_insert ({total}): {time.perf_counter() - t1:.3f}s")

        # 3. Postgres COPY
        async with session_scope(db.session_factory) as session:
            await session.execute(text("TRUNCATE TABLE bench_bulk_rows"))
        t2 = time.perf_counter()
        async with session_scope(db.session_factory) as session:
            await copy_records_postgres(
                session,
                "bench_bulk_rows",
                columns=["id", "payload"],
                records=((i, f"row-{i}") for i in range(total)),
            )
        print(f"postgres_copy ({total}):  {time.perf_counter() - t2:.3f}s")
    finally:
        await db.stop()


if __name__ == "__main__":
    asyncio.run(main())
