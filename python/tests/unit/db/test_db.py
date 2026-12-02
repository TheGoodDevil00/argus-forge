# Unit tests for pure/in-process argus_forge.db logic (settings, sqlstate, cursors, routing).
from __future__ import annotations

import pytest
from sqlalchemy.exc import DBAPIError

from argus_forge.core.errors import ConfigurationError
from argus_forge.db.engine import DatabaseSettings
from argus_forge.db.locking import advisory_lock_id, for_update
from argus_forge.db.pagination import CursorDirection, decode_cursor, encode_cursor
from argus_forge.db.routing import ReadWriteRouter, ReplicaEndpoint
from argus_forge.db.tx_retry import extract_sqlstate, is_retryable_db_error
from argus_forge.testing.fakes import FakeClock


def test_db_settings_and_lock_id() -> None:
    cfg = DatabaseSettings.from_env({"ARGUS_DB_DSN": "postgresql+asyncpg://u:p@localhost:5432/db"})
    assert cfg.dsn.get_secret_value().startswith("postgresql+asyncpg://")
    assert "***" in repr(cfg)
    assert advisory_lock_id("migrations") == advisory_lock_id("migrations")
    assert advisory_lock_id("a") != advisory_lock_id("b")


def test_sqlstate_extraction() -> None:
    class FakePgErr(Exception):
        sqlstate = "40P01"

    wrapped = DBAPIError("stmt", {}, FakePgErr("deadlock"))
    assert extract_sqlstate(wrapped) == "40P01"
    assert is_retryable_db_error(wrapped) is True


def test_cursor_round_trip_and_errors() -> None:
    cur = encode_cursor(["2026-01-01", 99], direction=CursorDirection.DESC)
    decoded = decode_cursor(cur)
    assert decoded.values == ["2026-01-01", 99]
    assert decoded.direction == CursorDirection.DESC
    with pytest.raises(ConfigurationError):
        decode_cursor("bad!!!")

    from sqlalchemy import column, select

    with pytest.raises(ConfigurationError):
        for_update(select(column("id")), skip_locked=True, nowait=True)


def test_read_write_router_lag_and_stickiness() -> None:
    clock = FakeClock(monotonic_start=0.0)
    primary = object()
    rep_fast = ReplicaEndpoint("rep-1", session_factory=object(), weight=1, lag_seconds=0.1)  # type: ignore[arg-type]
    rep_slow = ReplicaEndpoint("rep-2", session_factory=object(), weight=1, lag_seconds=9.0)  # type: ignore[arg-type]

    router = ReadWriteRouter(
        primary,  # type: ignore[arg-type]
        replicas=[rep_fast, rep_slow],
        max_replica_lag_seconds=2.0,
        sticky_primary_seconds=5.0,
        clock=clock,
    )
    assert router.select_read_factory()[0] == "rep-1"
    router.mark_write("user:1")
    assert router.select_read_factory(sticky_key="user:1")[0] == "primary"
    clock.advance(5.0)
    assert router.select_read_factory(sticky_key="user:1")[0] == "rep-1"
