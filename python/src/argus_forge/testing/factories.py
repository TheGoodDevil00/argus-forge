# Test database schema/engine setup helpers and sample object factories.
from __future__ import annotations

from collections.abc import Sequence

from sqlalchemy import MetaData
from sqlalchemy.ext.asyncio import AsyncEngine

from argus_forge.core.context import OperationContext
from argus_forge.core.settings import SecretStr
from argus_forge.db.engine import DatabaseSettings
from argus_forge.mail.message import EmailAddress, EmailMessageData


def make_database_settings(
    dsn: str = "postgresql+asyncpg://argus:argus@localhost:5432/argus_forge",
    *,
    pool_size: int = 5,
    max_overflow: int = 5,
) -> DatabaseSettings:
    return DatabaseSettings(
        dsn=SecretStr(dsn),
        pool_size=pool_size,
        max_overflow=max_overflow,
    )


def make_test_email(
    *,
    sender: str = "noreply@argus-forge.local",
    to: Sequence[str] = ("user@example.com",),
    subject: str = "Test Notification",
    text_body: str = "Hello from Argus Forge.",
    html_body: str | None = "<p>Hello from Argus Forge.</p>",
) -> EmailMessageData:
    return EmailMessageData(
        sender=EmailAddress(sender, "Argus Forge"),
        to=[EmailAddress(addr) for addr in to],
        subject=subject,
        text_body=text_body,
        html_body=html_body,
    )


def make_context(
    *, correlation_id: str = "test-correlation-id", timeout_seconds: float | None = 5.0
) -> OperationContext:
    return OperationContext.create(correlation_id=correlation_id, timeout_seconds=timeout_seconds)


async def create_schema(engine: AsyncEngine, metadata: MetaData) -> None:
    async with engine.begin() as conn:
        await conn.run_sync(metadata.create_all)


async def drop_schema(engine: AsyncEngine, metadata: MetaData) -> None:
    async with engine.begin() as conn:
        await conn.run_sync(metadata.drop_all)


__all__ = [
    "create_schema",
    "drop_schema",
    "make_context",
    "make_database_settings",
    "make_test_email",
]
