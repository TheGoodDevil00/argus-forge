# Postgres row locking (FOR UPDATE / SKIP LOCKED), advisory locks, and optimistic version CAS.
from __future__ import annotations

import hashlib
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from typing import Any

from sqlalchemy import Select, Table, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from argus_forge.core.errors import ConfigurationError, ConflictError


def for_update(
    stmt: Select[Any],
    *,
    skip_locked: bool = False,
    nowait: bool = False,
) -> Select[Any]:
    if skip_locked and nowait:
        raise ConfigurationError("skip_locked and nowait cannot both be True")
    return stmt.with_for_update(skip_locked=skip_locked, nowait=nowait)


def advisory_lock_id(key: str) -> int:
    if not key:
        raise ConfigurationError("Advisory lock key must be non-empty")
    # Postgres advisory locks require a signed 64-bit integer; blake2b gives stable cross-process mapping.
    digest = hashlib.blake2b(key.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, byteorder="big", signed=True)


async def acquire_advisory_xact_lock(session: AsyncSession, key: str) -> None:
    lock_id = advisory_lock_id(key)
    await session.execute(text("SELECT pg_advisory_xact_lock(:lock_id)"), {"lock_id": lock_id})


async def try_advisory_xact_lock(session: AsyncSession, key: str) -> bool:
    lock_id = advisory_lock_id(key)
    result = await session.scalar(text("SELECT pg_try_advisory_xact_lock(:lock_id)"), {"lock_id": lock_id})
    return bool(result)


@asynccontextmanager
async def advisory_session_lock(session: AsyncSession, key: str) -> AsyncIterator[None]:
    # Note: session-level advisory locks require a dedicated session-mode connection (not PgBouncer transaction mode);
    # prefer acquire_advisory_xact_lock() when operating inside PgBouncer transaction pooling.
    lock_id = advisory_lock_id(key)
    await session.execute(text("SELECT pg_advisory_lock(:lock_id)"), {"lock_id": lock_id})
    failed = False
    try:
        yield
    except BaseException:
        failed = True
        raise
    finally:
        # Roll back an aborted transaction before unlocking so pg_advisory_unlock never fails with InFailedSQLTransactionError.
        if failed and session.in_transaction():
            await session.rollback()
        await session.execute(text("SELECT pg_advisory_unlock(:lock_id)"), {"lock_id": lock_id})


async def optimistic_update(
    session: AsyncSession,
    table: Table,
    *,
    pk_column: str,
    pk_value: Any,
    version_column: str,
    expected_version: int,
    values: Mapping[str, Any],
) -> int:
    pk_col = table.c[pk_column]
    ver_col = table.c[version_column]
    next_version = expected_version + 1
    stmt = (
        update(table)
        .where(pk_col == pk_value, ver_col == expected_version)
        .values(**dict(values), **{version_column: next_version})
    )
    result = await session.execute(stmt)
    if (result.rowcount or 0) == 0:  # type: ignore[attr-defined]
        raise ConflictError(
            f"Optimistic lock conflict on {table.name}({pk_value!r}) at version {expected_version}",
            details={"table": table.name, "pk": pk_value, "expected_version": expected_version},
        )
    return next_version


__all__ = [
    "acquire_advisory_xact_lock",
    "advisory_lock_id",
    "advisory_session_lock",
    "for_update",
    "optimistic_update",
    "try_advisory_xact_lock",
]
