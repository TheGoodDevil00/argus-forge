# Batched chunk inserts, Postgres ON CONFLICT upserts, and high-throughput COPY loading.
from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping, Sequence
from typing import Any

from sqlalchemy import Table, insert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from argus_forge.core.errors import ConfigurationError


def _chunked(items: Iterable[Any], chunk_size: int) -> Iterator[list[Any]]:
    if chunk_size < 1:
        raise ConfigurationError("chunk_size must be >= 1", details={"chunk_size": chunk_size})
    batch: list[Any] = []
    for item in items:
        batch.append(item)
        if len(batch) >= chunk_size:
            yield batch
            batch = []
    if batch:
        yield batch


async def bulk_insert_chunks(
    session: AsyncSession,
    table: Table,
    rows: Iterable[Mapping[str, Any]],
    *,
    chunk_size: int = 1000,
) -> int:
    # Chunking avoids exceeding Postgres's 65,535 bind-parameter protocol limit per statement.
    total = 0
    for chunk in _chunked(rows, chunk_size):
        await session.execute(insert(table), chunk)
        total += len(chunk)
    return total


async def bulk_upsert_chunks(
    session: AsyncSession,
    table: Table,
    rows: Iterable[Mapping[str, Any]],
    *,
    conflict_columns: Sequence[str],
    update_columns: Sequence[str] | None = None,
    chunk_size: int = 1000,
) -> int:
    if not conflict_columns:
        raise ConfigurationError("conflict_columns must be non-empty")

    total = 0
    for chunk in _chunked(rows, chunk_size):
        stmt = pg_insert(table).values(chunk)
        if update_columns:
            set_map = {col: getattr(stmt.excluded, col) for col in update_columns}
            stmt = stmt.on_conflict_do_update(index_elements=list(conflict_columns), set_=set_map)
        else:
            stmt = stmt.on_conflict_do_nothing(index_elements=list(conflict_columns))
        await session.execute(stmt)
        total += len(chunk)
    return total


async def copy_records_postgres(
    session: AsyncSession,
    table_name: str,
    *,
    columns: Sequence[str],
    records: Iterable[Sequence[Any]],
    schema_name: str | None = None,
) -> int:
    if not columns:
        raise ConfigurationError("columns must be non-empty for COPY")
    record_list = list(records)
    if not record_list:
        return 0

    conn = await session.connection()
    raw_conn = await conn.get_raw_connection()
    driver_conn: Any = raw_conn.driver_connection
    if driver_conn is None or not hasattr(driver_conn, "copy_records_to_table"):
        raise ConfigurationError(
            "copy_records_postgres requires an asyncpg-backed PostgreSQL connection",
            details={"table_name": table_name},
        )
    # Uses Postgres binary/wire COPY protocol, bypassing SQL parsing and per-row bind overhead.
    await driver_conn.copy_records_to_table(
        table_name,
        records=record_list,
        columns=list(columns),
        schema_name=schema_name,
    )
    return len(record_list)


__all__ = [
    "bulk_insert_chunks",
    "bulk_upsert_chunks",
    "copy_records_postgres",
]
