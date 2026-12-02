# Suppression list for hard bounces and complaints so known-bad addresses are never re-mailed.
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Protocol, runtime_checkable

from sqlalchemy import Column, DateTime, MetaData, String, Table, Text, delete, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.errors import ConfigurationError


class SuppressionReason(StrEnum):
    HARD_BOUNCE = "HARD_BOUNCE"
    COMPLAINT = "COMPLAINT"
    MANUAL = "MANUAL"


@dataclass(frozen=True, slots=True)
class SuppressionEntry:
    email: str
    reason: SuppressionReason
    detail: str | None
    created_at: datetime


def normalize_email(address: str) -> str:
    cleaned = address.strip().lower()
    if not cleaned or "@" not in cleaned:
        raise ConfigurationError("Invalid email address", details={"email": address})
    return cleaned


@runtime_checkable
class SuppressionStore(Protocol):
    async def is_suppressed(self, email: str) -> bool: ...

    async def suppress(
        self,
        email: str,
        *,
        reason: SuppressionReason,
        detail: str | None = None,
    ) -> None: ...

    async def unsuppress(self, email: str) -> None: ...


class InMemorySuppressionStore:
    def __init__(self, *, clock: Clock = DEFAULT_CLOCK) -> None:
        self._clock = clock
        self._entries: dict[str, SuppressionEntry] = {}

    async def is_suppressed(self, email: str) -> bool:
        return normalize_email(email) in self._entries

    async def suppress(
        self,
        email: str,
        *,
        reason: SuppressionReason,
        detail: str | None = None,
    ) -> None:
        normalized = normalize_email(email)
        self._entries[normalized] = SuppressionEntry(
            email=normalized,
            reason=reason,
            detail=detail,
            created_at=self._clock.utc_now(),
        )

    async def unsuppress(self, email: str) -> None:
        self._entries.pop(normalize_email(email), None)


_METADATA = MetaData()

suppressions_table = Table(
    "argus_mail_suppressions",
    _METADATA,
    Column("email", String(320), primary_key=True),
    Column("reason", String(32), nullable=False),
    Column("detail", Text, nullable=True),
    Column("created_at", DateTime(timezone=True), nullable=False),
)


class PostgresSuppressionStore:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        clock: Clock = DEFAULT_CLOCK,
    ) -> None:
        self._session_factory = session_factory
        self._clock = clock

    async def is_suppressed(self, email: str) -> bool:
        normalized = normalize_email(email)
        async with self._session_factory() as session:
            stmt = select(suppressions_table.c.email).where(suppressions_table.c.email == normalized).limit(1)
            return (await session.scalar(stmt)) is not None

    async def suppress(
        self,
        email: str,
        *,
        reason: SuppressionReason,
        detail: str | None = None,
    ) -> None:
        normalized = normalize_email(email)
        now = self._clock.utc_now()
        async with self._session_factory() as session:
            async with session.begin():
                stmt = (
                    pg_insert(suppressions_table)
                    .values(email=normalized, reason=str(reason), detail=detail, created_at=now)
                    .on_conflict_do_update(
                        index_elements=[suppressions_table.c.email],
                        set_={"reason": str(reason), "detail": detail},
                    )
                )
                await session.execute(stmt)

    async def unsuppress(self, email: str) -> None:
        normalized = normalize_email(email)
        async with self._session_factory() as session:
            async with session.begin():
                await session.execute(
                    delete(suppressions_table).where(suppressions_table.c.email == normalized)
                )


__all__ = [
    "InMemorySuppressionStore",
    "PostgresSuppressionStore",
    "SuppressionEntry",
    "SuppressionReason",
    "SuppressionStore",
    "normalize_email",
    "suppressions_table",
]
