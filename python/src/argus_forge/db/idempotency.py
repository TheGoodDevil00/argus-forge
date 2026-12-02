# Postgres-backed IdempotencyStore adapter living cleanly inside db/ without cross-layer cycles.
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import Column, DateTime, MetaData, String, Table, delete, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.errors import ConfigurationError

from .session import session_scope

_METADATA = MetaData()

idempotency_keys_table = Table(
    "argus_idempotency_keys",
    _METADATA,
    Column("key", String(255), primary_key=True),
    Column("request_hash", String(64), nullable=False),
    Column("status", String(32), nullable=False),
    Column("response_json", String, nullable=True),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("expires_at", DateTime(timezone=True), nullable=False),
)


@dataclass(frozen=True, slots=True)
class PgIdempotencyRecord:
    key: str
    request_hash: str
    status: str
    response_payload: Any
    created_at: datetime
    expires_at: datetime


@dataclass(frozen=True, slots=True)
class PgAcquireOutcome:
    acquired: bool
    record: PgIdempotencyRecord | None = None


class PostgresIdempotencyStore:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        clock: Clock = DEFAULT_CLOCK,
    ) -> None:
        self._session_factory = session_factory
        self._clock = clock

    async def try_acquire(
        self,
        key: str,
        *,
        request_hash: str,
        ttl_seconds: float,
    ) -> PgAcquireOutcome:
        if not key:
            raise ConfigurationError("Idempotency key must be non-empty")

        now = self._clock.utc_now()
        expires_at = now + timedelta(seconds=ttl_seconds)

        # Retry loop handles the race where another worker releases an IN_PROGRESS row between
        # our ON CONFLICT DO NOTHING and the subsequent SELECT.
        for _ in range(3):
            async with session_scope(self._session_factory) as session:
                await session.execute(
                    delete(idempotency_keys_table).where(
                        idempotency_keys_table.c.key == key,
                        idempotency_keys_table.c.expires_at <= now,
                    )
                )
                stmt = (
                    pg_insert(idempotency_keys_table)
                    .values(
                        key=key,
                        request_hash=request_hash,
                        status="IN_PROGRESS",
                        response_json=None,
                        created_at=now,
                        expires_at=expires_at,
                    )
                    .on_conflict_do_nothing(index_elements=[idempotency_keys_table.c.key])
                    .returning(idempotency_keys_table.c.key)
                )
                inserted = (await session.execute(stmt)).scalar_one_or_none()
                if inserted is not None:
                    return PgAcquireOutcome(
                        acquired=True,
                        record=PgIdempotencyRecord(
                            key=key,
                            request_hash=request_hash,
                            status="IN_PROGRESS",
                            response_payload=None,
                            created_at=now,
                            expires_at=expires_at,
                        ),
                    )
                row = (
                    await session.execute(
                        select(idempotency_keys_table).where(idempotency_keys_table.c.key == key)
                    )
                ).mappings().one_or_none()
                if row is None:
                    continue
                return PgAcquireOutcome(
                    acquired=False,
                    record=PgIdempotencyRecord(
                        key=str(row["key"]),
                        request_hash=str(row["request_hash"]),
                        status=str(row["status"]),
                        response_payload=(
                            json.loads(str(row["response_json"]))
                            if row["response_json"] is not None
                            else None
                        ),
                        created_at=row["created_at"],
                        expires_at=row["expires_at"],
                    ),
                )
        raise ConfigurationError("Unable to acquire idempotency key after concurrent release race", details={"key": key})

    async def complete(
        self,
        key: str,
        *,
        request_hash: str,
        response_payload: Any,
    ) -> None:
        encoded = json.dumps(response_payload, separators=(",", ":"))
        async with session_scope(self._session_factory) as session:
            await session.execute(
                idempotency_keys_table.update()
                .where(
                    idempotency_keys_table.c.key == key,
                    idempotency_keys_table.c.request_hash == request_hash,
                )
                .values(status="COMPLETED", response_json=encoded)
            )

    async def release(self, key: str, *, request_hash: str) -> None:
        async with session_scope(self._session_factory) as session:
            await session.execute(
                delete(idempotency_keys_table).where(
                    idempotency_keys_table.c.key == key,
                    idempotency_keys_table.c.request_hash == request_hash,
                    idempotency_keys_table.c.status == "IN_PROGRESS",
                )
            )


__all__ = [
    "PgAcquireOutcome",
    "PgIdempotencyRecord",
    "PostgresIdempotencyStore",
    "idempotency_keys_table",
]
