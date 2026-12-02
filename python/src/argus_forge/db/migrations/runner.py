# Programmatic Alembic runner executing via async connection.run_sync (no sync driver required).
from __future__ import annotations

import asyncio
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import Connection, text
from sqlalchemy.ext.asyncio import create_async_engine

from argus_forge.core.errors import ConfigurationError
from argus_forge.core.settings import SecretStr
from argus_forge.db.locking import advisory_lock_id


def _run_alembic_with_connection(
    connection: Connection,
    *,
    alembic_ini: Path,
    revision: str,
) -> None:
    cfg = Config(str(alembic_ini))
    # Pass active Connection directly so env.py can run without a separate psycopg/psycopg2 sync driver
    # and without configparser interpolation crashing on URL-encoded '%' characters in passwords.
    cfg.attributes["connection"] = connection
    command.upgrade(cfg, revision)


async def run_migrations(
    alembic_ini_path: str | Path,
    *,
    dsn: SecretStr | str,
    target_revision: str = "head",
    lock_key: str = "argus:alembic:migrations",
) -> None:
    ini_path = Path(alembic_ini_path)
    if not await asyncio.to_thread(ini_path.exists):
        raise ConfigurationError("alembic.ini not found", details={"path": str(ini_path)})

    raw_dsn = dsn.get_secret_value() if isinstance(dsn, SecretStr) else dsn
    if not raw_dsn:
        raise ConfigurationError("Migration DSN must be non-empty")

    engine = create_async_engine(raw_dsn)
    try:
        async with engine.begin() as conn:
            if raw_dsn.startswith("postgresql"):
                # Transaction-scoped advisory lock works safely behind both direct Postgres and PgBouncer.
                lock_id = advisory_lock_id(lock_key)
                await conn.execute(text("SELECT pg_advisory_xact_lock(:lock_id)"), {"lock_id": lock_id})
            await conn.run_sync(
                _run_alembic_with_connection,
                alembic_ini=ini_path,
                revision=target_revision,
            )
    finally:
        await engine.dispose()


__all__ = ["run_migrations"]
