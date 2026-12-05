# Unit tests for argus_forge.db modules (PgBouncer config, cursors, bulk chunking, advisory rollback, outbox).
from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID

import pytest
from sqlalchemy import Column, Integer, MetaData, String, Table, column, select
from sqlalchemy.exc import DBAPIError

from argus_forge.core.errors import ConfigurationError
from argus_forge.db.bulk import _effective_chunk_size
from argus_forge.db.engine import DatabaseSettings, create_engine_and_session_factory
from argus_forge.db.idempotency import _serialize_response_json
from argus_forge.db.locking import advisory_lock_id, advisory_session_lock, for_update
from argus_forge.db.outbox import OutboxEvent, OutboxRelay, OutboxStatus, OutboxWriter
from argus_forge.db.pagination import (
    CursorDirection,
    OrderSpec,
    _build_lexicographic_seek,
    decode_cursor,
    encode_cursor,
    paginate_keyset,
)
from argus_forge.db.routing import ReadWriteRouter, ReplicaEndpoint
from argus_forge.db.tx_retry import extract_sqlstate, is_retryable_db_error
from argus_forge.testing.fakes import FakeClock


async def test_outbox_relay_releases_db_session_before_handler_io() -> None:
    session_open = False
    events: list[str] = []

    class FakeResult:
        rowcount = 1

        def mappings(self) -> FakeResult:
            return self

        def all(self) -> list[dict[str, object]]:
            return [
                {
                    "id": 1,
                    "topic": "mail.send",
                    "payload_json": '{"ok":true}',
                    "correlation_id": "corr-1",
                    "attempts": 0,
                    "max_attempts": 3,
                    "claim_version": 0,
                }
            ]

    class FakeSession:
        bind = None

        async def execute(self, stmt, params=None) -> FakeResult:  # type: ignore[no-untyped-def]
            return FakeResult()

    class FakeFactory:
        def __call__(self) -> FakeFactory:
            return self

        async def __aenter__(self) -> FakeSession:
            nonlocal session_open
            session_open = True
            return FakeSession()

        async def __aexit__(self, *args: object) -> None:
            nonlocal session_open
            session_open = False

        def begin(self) -> FakeFactory:
            return self

    # Simplify session_scope behavior via FakeSession implementing begin()
    class FakeSessionWithBegin(FakeSession):
        def begin(self) -> FakeTx:
            return FakeTx()

    class FakeTx:
        async def __aenter__(self) -> None:
            events.append("tx_begin")

        async def __aexit__(self, *args: object) -> None:
            events.append("tx_commit")

    class CleanFactory:
        def __call__(self) -> CleanFactory:
            return self

        async def __aenter__(self) -> FakeSessionWithBegin:
            nonlocal session_open
            session_open = True
            return FakeSessionWithBegin()

        async def __aexit__(self, *args: object) -> None:
            nonlocal session_open
            session_open = False

    relay = OutboxRelay(CleanFactory())  # type: ignore[arg-type]

    async def handler(ev: OutboxEvent) -> None:
        assert session_open is False, "DB session/locks must NOT be held during handler I/O"
        assert ev.claim_version == 1
        events.append("handler")

    relay.register_handler("mail.send", handler)
    count = await relay.process_once()
    assert count == 1
    assert events == ["tx_begin", "tx_commit", "handler", "tx_begin", "tx_commit"]


def test_db_settings_pgbouncer_and_lock_id() -> None:
    cfg = DatabaseSettings.from_env(
        {
            "ARGUS_DB_DSN": "postgresql+asyncpg://u:p@localhost:6432/db",
            "ARGUS_DB_PGBOUNCER_TRANSACTION_MODE": "true",
        }
    )
    assert cfg.pgbouncer_transaction_mode is True
    engine, _ = create_engine_and_session_factory(cfg)
    assert engine.pool.__class__.__name__ == "NullPool"
    assert advisory_lock_id("migrations") == advisory_lock_id("migrations")
    assert advisory_lock_id("a") != advisory_lock_id("b")


async def test_advisory_session_lock_rolls_back_on_error() -> None:
    calls: list[str] = []

    class FakeSession:
        def in_transaction(self) -> bool:
            return True

        async def rollback(self) -> None:
            calls.append("rollback")

        async def execute(self, stmt, params=None) -> None:  # type: ignore[no-untyped-def]
            sql = str(stmt)
            if "pg_advisory_lock" in sql:
                calls.append("lock")
            elif "pg_advisory_unlock" in sql:
                calls.append("unlock")

    with pytest.raises(RuntimeError):
        async with advisory_session_lock(FakeSession(), "ddl"):  # type: ignore[arg-type]
            raise RuntimeError("boom")

    assert calls == ["lock", "rollback", "unlock"]


def test_sqlstate_extraction_and_bind_param_capping() -> None:
    class FakePgErr(Exception):
        sqlstate = "40P01"

    wrapped = DBAPIError("stmt", {}, FakePgErr("deadlock"))
    assert extract_sqlstate(wrapped) == "40P01"
    assert is_retryable_db_error(wrapped) is True

    # 50 columns * 1000 rows would exceed 32,767; effective chunk size must cap cleanly.
    assert _effective_chunk_size(1000, 50) == 655
    _ = Table("t", MetaData(), *(Column(f"c{i}", Integer) for i in range(40)), Column("s", String))
    assert OutboxStatus.PROCESSING == "PROCESSING"


def test_cursor_typed_round_trip_mixed_directions_and_strict_validation() -> None:
    ts = datetime(2026, 12, 1, 10, 30, 0, tzinfo=UTC)
    uid = UUID("01937d6e-91c2-7000-8000-000000000001")
    cur = encode_cursor(
        [ts, uid],
        direction=CursorDirection.DESC,
        directions=[CursorDirection.DESC, CursorDirection.ASC],
    )
    decoded = decode_cursor(cur)
    assert decoded.values == [ts, uid]
    assert isinstance(decoded.values[0], datetime)
    assert isinstance(decoded.values[1], UUID)
    assert decoded.directions == (CursorDirection.DESC, CursorDirection.ASC)

    # Strict Base64 validation must reject trailing garbage.
    with pytest.raises(ConfigurationError):
        decode_cursor(cur + "!!!")

    # Mixed-direction seek must expand into lexicographic OR branches.
    expr = _build_lexicographic_seek(
        [column("created_at"), column("id")],
        [ts, uid],
        [CursorDirection.DESC, CursorDirection.ASC],
    )
    compiled = str(expr.compile())
    assert "created_at <" in compiled and "id >" in compiled

    with pytest.raises(ConfigurationError):
        for_update(select(column("id")), skip_locked=True, nowait=True)
    assert OrderSpec(column("id"), CursorDirection.ASC).direction == CursorDirection.ASC


def test_read_write_router_lag_stickiness_and_bounds() -> None:
    clock = FakeClock(monotonic_start=0.0)
    primary = object()
    rep_fast = ReplicaEndpoint("rep-1", session_factory=object(), weight=1, lag_seconds=0.1)  # type: ignore[arg-type]
    rep_slow = ReplicaEndpoint("rep-2", session_factory=object(), weight=1, lag_seconds=9.0)  # type: ignore[arg-type]

    router = ReadWriteRouter(
        primary,  # type: ignore[arg-type]
        replicas=[rep_fast, rep_slow],
        max_replica_lag_seconds=2.0,
        sticky_primary_seconds=5.0,
        max_sticky_keys=2,
        clock=clock,
    )
    assert router.select_read_factory()[0] == "rep-1"
    router.mark_write("user:1")
    router.mark_write("user:2")
    router.mark_write("user:3")
    assert router.select_read_factory(sticky_key="user:1")[0] == "rep-1"  # LRU evicted
    assert router.select_read_factory(sticky_key="user:3")[0] == "primary"
    clock.advance(5.0)
    assert router.select_read_factory(sticky_key="user:3")[0] == "rep-1"


def test_db_settings_pgbouncer_client_pool_override() -> None:
    cfg = DatabaseSettings.from_env(
        {
            "ARGUS_DB_DSN": "postgresql+asyncpg://u:p@localhost:6432/db",
            "ARGUS_DB_PGBOUNCER_TRANSACTION_MODE": "true",
            "ARGUS_DB_USE_NULL_POOL": "false",
            "ARGUS_DB_PGBOUNCER_PREPARED_STATEMENTS": "true",
            "ARGUS_DB_POOL_SIZE": "16",
        }
    )
    assert cfg.use_null_pool is False
    assert cfg.pgbouncer_prepared_statements is True
    engine, _ = create_engine_and_session_factory(cfg)
    assert engine.pool.__class__.__name__ != "NullPool"


def test_postgres_idempotency_strict_json_response_serialization() -> None:
    assert _serialize_response_json({"note": "café"}) == '{"note":"café"}'
    with pytest.raises(ConfigurationError):
        _serialize_response_json({"bad": {1, 2}})
    with pytest.raises(ConfigurationError):
        _serialize_response_json({"bad": float("nan")})


async def test_outbox_writer_rejects_nan_payload() -> None:
    class DummySession:
        async def execute(self, stmt) -> None:  # type: ignore[no-untyped-def]
            raise AssertionError("execute must not run for invalid payload")

    writer = OutboxWriter()
    with pytest.raises(ConfigurationError):
        await writer.enqueue(DummySession(), topic="orders", payload={"bad": float("nan")})  # type: ignore[arg-type]


async def test_paginate_keyset_rejects_pre_ordered_statement() -> None:
    class DummySession:
        async def execute(self, stmt) -> None:  # type: ignore[no-untyped-def]
            raise AssertionError("execute must not run")

    stmt = select(column("id")).order_by(column("id").asc())
    with pytest.raises(ConfigurationError, match="must not include an existing ORDER BY"):
        await paginate_keyset(
            DummySession(),  # type: ignore[arg-type]
            stmt,
            order_columns=[OrderSpec(column("id"), CursorDirection.ASC)],
            extract_cursor_values=lambda row: [row],
            limit=10,
        )


async def test_read_write_router_probe_timeout_isolates_hung_replica() -> None:
    import asyncio
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def make_session(label: str):  # type: ignore[no-untyped-def]
        yield label

    primary = object()
    rep_ok = ReplicaEndpoint("ok", session_factory=lambda: make_session("ok"))  # type: ignore[arg-type]
    rep_hung = ReplicaEndpoint("hung", session_factory=lambda: make_session("hung"))  # type: ignore[arg-type]
    router = ReadWriteRouter(
        primary,  # type: ignore[arg-type]
        replicas=[rep_ok, rep_hung],
        probe_timeout_seconds=0.05,
    )

    async def probe(session: object) -> float:
        if session == "hung":
            await asyncio.sleep(5.0)
        return 0.05

    res = await router.probe_replicas(lag_probe=probe)
    assert res["ok"] is True
    assert res["hung"] is False
    assert rep_ok.healthy is True
    assert rep_hung.healthy is False


def test_read_write_router_az_locality_preference_and_fallback() -> None:
    primary = object()
    rep_local = ReplicaEndpoint(
        "rep-a",
        session_factory=object(),  # type: ignore[arg-type]
        weight=1,
        lag_seconds=0.1,
        availability_zone="ap-south-1a",
    )
    rep_remote = ReplicaEndpoint(
        "rep-b",
        session_factory=object(),  # type: ignore[arg-type]
        weight=3,
        lag_seconds=0.1,
        availability_zone="ap-south-1b",
    )
    router = ReadWriteRouter(
        primary,  # type: ignore[arg-type]
        replicas=[rep_local, rep_remote],
        local_availability_zone="ap-south-1a",
    )

    # All reads pin to the local-AZ replica even when remote replica has higher weight.
    for _ in range(5):
        assert router.select_read_factory()[0] == "rep-a"

    # Unhealthy or lagging local replica fails over cleanly to remote-AZ replica.
    rep_local.healthy = False
    assert router.select_read_factory()[0] == "rep-b"

    rep_local.healthy = True
    rep_local.lag_seconds = 9.0
    assert router.select_read_factory()[0] == "rep-b"

    # All replicas unhealthy -> fallback to primary.
    rep_remote.healthy = False
    assert router.select_read_factory()[0] == "primary"


async def test_outbox_relay_backoff_validation_cleanup_sent_and_batched_finalize() -> None:
    tx_events: list[str] = []
    executed_sqls: list[str] = []

    class FakeResult:
        rowcount = 2

        def mappings(self) -> FakeResult:
            return self

        def all(self) -> list[dict[str, object]]:
            return [
                {
                    "id": 1,
                    "topic": "mail.send",
                    "payload_json": '{"n":1}',
                    "correlation_id": "c1",
                    "attempts": 0,
                    "max_attempts": 3,
                    "claim_version": 0,
                },
                {
                    "id": 2,
                    "topic": "mail.send",
                    "payload_json": '{"n":2}',
                    "correlation_id": "c2",
                    "attempts": 0,
                    "max_attempts": 3,
                    "claim_version": 0,
                },
            ]

    class FakeTx:
        async def __aenter__(self) -> None:
            tx_events.append("begin")

        async def __aexit__(self, *args: object) -> None:
            tx_events.append("commit")

    class FakeSession:
        bind = None

        def begin(self) -> FakeTx:
            return FakeTx()

        async def execute(self, stmt, params=None) -> FakeResult:  # type: ignore[no-untyped-def]
            executed_sqls.append(str(stmt))
            return FakeResult()

    class CleanFactory:
        def __call__(self) -> CleanFactory:
            return self

        async def __aenter__(self) -> FakeSession:
            return FakeSession()

        async def __aexit__(self, *args: object) -> None:
            return None

    with pytest.raises(ConfigurationError):
        OutboxRelay(
            CleanFactory(),  # type: ignore[arg-type]
            poll_interval_seconds=1.0,
            max_poll_interval_seconds=0.5,
        )

    relay = OutboxRelay(
        CleanFactory(),  # type: ignore[arg-type]
        poll_interval_seconds=0.1,
        max_poll_interval_seconds=1.0,
        clock=FakeClock(),
    )

    with pytest.raises(ConfigurationError):
        await relay.cleanup_sent(older_than_seconds=-1.0)
    with pytest.raises(ConfigurationError):
        await relay.cleanup_sent(batch_size=0)

    deleted = await relay.cleanup_sent(older_than_seconds=60.0, batch_size=500)
    assert deleted == 2
    assert any("DELETE FROM argus_outbox_events" in sql for sql in executed_sqls)

    tx_events.clear()

    async def fast_handler(ev: OutboxEvent) -> None:
        return None

    relay.register_handler("mail.send", fast_handler)
    claimed_count = await relay.process_once()
    assert claimed_count == 2
    # 1 tx for claim + 1 batched tx for finalizing both completed items.
    assert tx_events == ["begin", "commit", "begin", "commit"]
