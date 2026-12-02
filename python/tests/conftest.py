# Shared pytest fixtures for unit, conformance, integration, and stress tests.
from __future__ import annotations

import os
from collections.abc import AsyncIterator

import pytest

from argus_forge.core.settings import SecretStr
from argus_forge.db.engine import DatabaseEngine, DatabaseSettings
from argus_forge.testing.fakes import FakeClock, FakeMailTransport, FakeMetrics


@pytest.fixture
def fake_clock() -> FakeClock:
    return FakeClock(monotonic_start=100.0)


@pytest.fixture
def fake_metrics() -> FakeMetrics:
    return FakeMetrics()


@pytest.fixture
def fake_mail_transport() -> FakeMailTransport:
    return FakeMailTransport()


@pytest.fixture
def integration_dsn() -> str:
    return os.getenv(
        "ARGUS_TEST_DB_DSN",
        "postgresql+asyncpg://argus:argus@localhost:5432/argus_forge",
    )


@pytest.fixture
def smtp_test_endpoint() -> tuple[str, int]:
    host = os.getenv("ARGUS_TEST_SMTP_HOST", "localhost")
    port = int(os.getenv("ARGUS_TEST_SMTP_PORT", "1025"))
    return host, port


@pytest.fixture
async def pg_engine(integration_dsn: str) -> AsyncIterator[DatabaseEngine]:
    if os.getenv("ARGUS_RUN_INTEGRATION") != "1":
        pytest.skip("Set ARGUS_RUN_INTEGRATION=1 with deploy/docker-compose.yml running")
    pgbouncer = os.getenv("ARGUS_TEST_PGBOUNCER") == "1"
    db = DatabaseEngine(
        DatabaseSettings(
            dsn=SecretStr(integration_dsn),
            pgbouncer_transaction_mode=pgbouncer,
        )
    )
    await db.start()
    try:
        yield db
    finally:
        await db.stop()
