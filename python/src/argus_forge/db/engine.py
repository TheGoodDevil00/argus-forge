# Async SQLAlchemy 2.0 + asyncpg engine and pool lifecycle management for Postgres & PgBouncer.
from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from sqlalchemy import NullPool, event, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.errors import ConfigurationError
from argus_forge.core.lifecycle import HealthReport, HealthStatus
from argus_forge.core.metrics import NOOP_METRICS, Metrics
from argus_forge.core.settings import EnvReader, SecretStr
from argus_forge.resilience.timeout import run_with_timeout


@dataclass(frozen=True, slots=True)
class DatabaseSettings:
    dsn: SecretStr
    # Keep pool_size conservative per process: total DB connections = workers * (pool_size + max_overflow).
    pool_size: int = 10
    max_overflow: int = 10
    pool_timeout_seconds: float = 10.0
    pool_recycle_seconds: int = 1800
    pool_pre_ping: bool = True
    # Server-side timeouts protect Postgres from runaway queries and long lock queues.
    statement_timeout_ms: int = 15_000
    lock_timeout_ms: int = 5_000
    echo: bool = False
    application_name: str = "argus-forge"
    # Enable when routing through PgBouncer in POOL_MODE=transaction: disables prepared caches and client pooling.
    pgbouncer_transaction_mode: bool = False
    use_null_pool: bool = False
    statement_cache_size: int = 100
    prepared_statement_cache_size: int = 100

    def __post_init__(self) -> None:
        if not self.dsn.get_secret_value():
            raise ConfigurationError("Database DSN must be non-empty")
        if self.pool_size < 1:
            raise ConfigurationError("pool_size must be >= 1", details={"pool_size": self.pool_size})
        if self.max_overflow < 0:
            raise ConfigurationError("max_overflow must be >= 0", details={"max_overflow": self.max_overflow})
        if not math.isfinite(self.pool_timeout_seconds) or self.pool_timeout_seconds <= 0:
            raise ConfigurationError(
                "pool_timeout_seconds must be a finite number > 0",
                details={"pool_timeout_seconds": self.pool_timeout_seconds},
            )
        if self.statement_timeout_ms < 0 or self.lock_timeout_ms < 0:
            raise ConfigurationError("statement_timeout_ms and lock_timeout_ms must be >= 0")
        if self.statement_cache_size < 0 or self.prepared_statement_cache_size < 0:
            raise ConfigurationError("Prepared statement cache sizes must be >= 0")

    @classmethod
    def from_env(
        cls,
        env: Mapping[str, str] | None = None,
        *,
        prefix: str = "ARGUS_DB_",
    ) -> DatabaseSettings:
        reader = EnvReader(env, prefix=prefix)
        return cls(
            dsn=reader.require_secret("DSN"),
            pool_size=reader.get_int("POOL_SIZE", 10, min_value=1),
            max_overflow=reader.get_int("MAX_OVERFLOW", 10, min_value=0),
            pool_timeout_seconds=reader.get_float("POOL_TIMEOUT_SECONDS", 10.0, min_value=0.001),
            pool_recycle_seconds=reader.get_int("POOL_RECYCLE_SECONDS", 1800, min_value=0),
            pool_pre_ping=reader.get_bool("POOL_PRE_PING", True),
            statement_timeout_ms=reader.get_int("STATEMENT_TIMEOUT_MS", 15_000, min_value=0),
            lock_timeout_ms=reader.get_int("LOCK_TIMEOUT_MS", 5_000, min_value=0),
            echo=reader.get_bool("ECHO", False),
            application_name=reader.get_str("APPLICATION_NAME", "argus-forge"),
            pgbouncer_transaction_mode=reader.get_bool("PGBOUNCER_TRANSACTION_MODE", False),
            use_null_pool=reader.get_bool("USE_NULL_POOL", False),
            statement_cache_size=reader.get_int("STATEMENT_CACHE_SIZE", 100, min_value=0),
            prepared_statement_cache_size=reader.get_int("PREPARED_STATEMENT_CACHE_SIZE", 100, min_value=0),
        )


def create_engine_and_session_factory(
    settings: DatabaseSettings,
) -> tuple[AsyncEngine, async_sessionmaker[AsyncSession]]:
    raw_dsn = settings.dsn.get_secret_value()
    engine_kwargs: dict[str, Any] = {
        "echo": settings.echo,
        "pool_pre_ping": settings.pool_pre_ping,
    }
    if raw_dsn.startswith("postgresql+asyncpg"):
        stmt_cache = 0 if settings.pgbouncer_transaction_mode else settings.statement_cache_size
        prep_cache = 0 if settings.pgbouncer_transaction_mode else settings.prepared_statement_cache_size
        use_null_pool = settings.pgbouncer_transaction_mode or settings.use_null_pool

        server_settings: dict[str, str] = {"application_name": settings.application_name}
        if not settings.pgbouncer_transaction_mode:
            server_settings["statement_timeout"] = str(settings.statement_timeout_ms)
            server_settings["lock_timeout"] = str(settings.lock_timeout_ms)

        connect_args: dict[str, Any] = {
            "statement_cache_size": stmt_cache,
            "prepared_statement_cache_size": prep_cache,
            "server_settings": server_settings,
        }
        engine_kwargs["connect_args"] = connect_args
        if use_null_pool:
            # NullPool avoids double-pooling in front of PgBouncer and skips pre-ping overhead per checkout.
            engine_kwargs["poolclass"] = NullPool
            engine_kwargs["pool_pre_ping"] = False
        else:
            engine_kwargs.update(
                {
                    "pool_size": settings.pool_size,
                    "max_overflow": settings.max_overflow,
                    "pool_timeout": settings.pool_timeout_seconds,
                    "pool_recycle": settings.pool_recycle_seconds,
                }
            )

    engine = create_async_engine(raw_dsn, **engine_kwargs)
    if raw_dsn.startswith("postgresql+asyncpg") and settings.pgbouncer_transaction_mode:
        # PgBouncer rejects statement_timeout/lock_timeout in startup packets; apply them safely per-tx via SET LOCAL.
        stmt_ms = int(settings.statement_timeout_ms)
        lock_ms = int(settings.lock_timeout_ms)

        @event.listens_for(engine.sync_engine, "begin")
        def _apply_pgbouncer_tx_timeouts(conn: Any) -> None:
            conn.exec_driver_sql(f"SET LOCAL statement_timeout = {stmt_ms}")
            conn.exec_driver_sql(f"SET LOCAL lock_timeout = {lock_ms}")

    # expire_on_commit=False prevents async MissingGreenlet errors when reading attributes after commit().
    session_factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    return engine, session_factory


class DatabaseEngine:
    def __init__(
        self,
        settings: DatabaseSettings,
        *,
        name: str = "postgres",
        health_timeout_seconds: float = 2.0,
        clock: Clock = DEFAULT_CLOCK,
        metrics: Metrics = NOOP_METRICS,
    ) -> None:
        self._settings = settings
        self._name = name
        self._health_timeout_seconds = health_timeout_seconds
        self._clock = clock
        self._metrics = metrics
        self.engine, self.session_factory = create_engine_and_session_factory(settings)

    @property
    def name(self) -> str:
        return self._name

    async def ping(self) -> None:
        async with self.engine.connect() as conn:
            await conn.execute(text("SELECT 1"))

    async def start(self) -> None:
        await run_with_timeout(
            self.ping,
            timeout_seconds=self._health_timeout_seconds,
            clock=self._clock,
            metrics=self._metrics,
        )

    async def stop(self) -> None:
        await self.engine.dispose()

    async def health_check(self) -> HealthReport:
        try:
            await run_with_timeout(
                self.ping,
                timeout_seconds=self._health_timeout_seconds,
                clock=self._clock,
                metrics=self._metrics,
            )
        except Exception as exc:
            return HealthReport(
                name=self._name,
                status=HealthStatus.UNHEALTHY,
                details={"error": str(exc)},
            )

        details: dict[str, Any] = {"ok": True}
        pool = self.engine.pool
        if hasattr(pool, "size") and hasattr(pool, "checkedout"):
            details["pool_size"] = pool.size()
            details["checked_out"] = pool.checkedout()
        return HealthReport(name=self._name, status=HealthStatus.HEALTHY, details=details)


__all__ = [
    "DatabaseEngine",
    "DatabaseSettings",
    "create_engine_and_session_factory",
]
