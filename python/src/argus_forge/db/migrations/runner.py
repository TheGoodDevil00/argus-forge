# Programmatic Alembic runner guarded by a Postgres advisory lock for safe concurrent startup.
from __future__ import annotations

import asyncio
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy.ext.asyncio import create_async_engine

from argus_forge.core.errors import ConfigurationError
from argus_forge.core.settings import SecretStr
from argus_forge.db.locking import advisory_session_lock
from argus_forge.db.session import session_scope
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _run_alembic_upgrade(alembic_ini: Path, *, sync_dsn: str, revision: str) -> None:
    cfg = Config(str(alembic_ini))
    cfg.set_main_option("sqlalchemy.url", sync_dsn)
    command.upgrade(cfg, revision)


def _to_sync_dsn(dsn: str) -> str:
    # Alembic's default env.py runs synchronously unless configured for async; normalize driver suffix cleanly.
    return dsn.replace("postgresql+asyncpg://", "postgresql://")


async def run_migrations(
    alembic_ini_path: str | Path,
    *,
    dsn: SecretStr | str,
    target_revision: str = "head",
    lock_key: str = "argus:alembic:migrations",
) -> None:
    ini_path = Path(alembic_ini_path)
    if not ini_path.exists():
        raise ConfigurationError("alembic.ini not found", details={"path": str(ini_path)})

    raw_dsn = dsn.get_secret_value() if isinstance(dsn, SecretStr) else dsn
    if not raw_dsn:
        raise ConfigurationError("Migration DSN must be non-empty")

    engine = create_async_engine(raw_dsn)
    session_factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    try:
        async with session_scope(session_factory) as session:
            if raw_dsn.startswith("postgresql"):
                # Serialize concurrent container startups so only one pod executes DDL migrations at a time.
                async with advisory_session_lock(session, lock_key):
                    await asyncio.to_thread(
                        _run_alembic_upgrade,
                        ini_path,
                        sync_dsn=_to_sync_dsn(raw_dsn),
                        revision=target_revision,
                    )
            else:
                await asyncio.to_thread(
                    _run_alembic_upgrade,
                    ini_path,
                    sync_dsn=_to_sync_dsn(raw_dsn),
                    revision=target_revision,
                )
    finally:
        await engine.dispose()


__all__ = ["run_migrations"]
