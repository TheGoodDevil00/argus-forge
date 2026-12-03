# Batched chunk inserts, Postgres ON CONFLICT upserts, and streaming Postgres COPY loading.
from __future__ import annotations

from collections.abc import AsyncIterable, Iterable, Iterator, Mapping, Sequence
from typing import Any

from sqlalchemy import Table, insert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from argus_forge.core.errors import ConfigurationError

# Postgres wire protocol binds use a signed 16-bit parameter count limit (max 32,767).
_PG_MAX_BIND_PARAMS = 32_767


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


def _effective_chunk_size(requested: int, num_columns: int) -> int:
    if requested < 1:
        raise ConfigurationError("chunk_size must be >= 1", details={"chunk_size": requested})
    safe_cols = max(1, num_columns)
    return max(1, min(requested, _PG_MAX_BIND_PARAMS // safe_cols))


async def bulk_insert_chunks(
    session: AsyncSession,
    table: Table,
    rows: Iterable[Mapping[str, Any]],
    *,
    chunk_size: int = 1000,
) -> int:
    row_iter = iter(rows)
    first = next(row_iter, None)
    if first is None:
        return 0

    eff_size = _effective_chunk_size(chunk_size, max(len(first), len(table.columns)))

    def _with_first() -> Iterator[Mapping[str, Any]]:
        yield first
        yield from row_iter

    total = 0
    for chunk in _chunked(_with_first(), eff_size):
        res = await session.execute(insert(table), chunk)
        rowcount = getattr(res, "rowcount", None)
        total += int(rowcount) if isinstance(rowcount, int) and rowcount >= 0 else len(chunk)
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

    row_iter = iter(rows)
    first = next(row_iter, None)
    if first is None:
        return 0

    eff_size = _effective_chunk_size(chunk_size, max(len(first), len(table.columns)))

    def _with_first() -> Iterator[Mapping[str, Any]]:
        yield first
        yield from row_iter

    total = 0
    for chunk in _chunked(_with_first(), eff_size):
        stmt = pg_insert(table).values(chunk)
        if update_columns:
            set_map = {col: getattr(stmt.excluded, col) for col in update_columns}
            stmt = stmt.on_conflict_do_update(index_elements=list(conflict_columns), set_=set_map)
        else:
            stmt = stmt.on_conflict_do_nothing(index_elements=list(conflict_columns))
        res = await session.execute(stmt)
        rowcount = getattr(res, "rowcount", None)
        total += int(rowcount) if isinstance(rowcount, int) and rowcount >= 0 else len(chunk)
    return total


def _parse_copy_count(status: Any) -> int:
    if isinstance(status, str) and status.startswith("COPY "):
        try:
            return int(status.split(" ", 1)[1])
        except ValueError:
            pass
    return 0


async def copy_records_postgres(
    session: AsyncSession,
    table_name: str,
    *,
    columns: Sequence[str],
    records: Iterable[Sequence[Any]] | AsyncIterable[Sequence[Any]],
    schema_name: str | None = None,
) -> int:
    if not columns:
        raise ConfigurationError("columns must be non-empty for COPY")

    conn = await session.connection()
    raw_conn = await conn.get_raw_connection()
    driver_conn: Any = raw_conn.driver_connection
    if driver_conn is None or not hasattr(driver_conn, "copy_records_to_table"):
        raise ConfigurationError(
            "copy_records_postgres requires an asyncpg-backed PostgreSQL connection",
            details={"table_name": table_name},
        )
    # Pass iterable / async iterable directly so asyncpg streams COPY wire frames in constant memory.
    status = await driver_conn.copy_records_to_table(
        table_name,
        records=records,
        columns=list(columns),
        schema_name=schema_name,
    )
    return _parse_copy_count(status)


__all__ = [
    "bulk_insert_chunks",
    "bulk_upsert_chunks",
    "copy_records_postgres",
]
