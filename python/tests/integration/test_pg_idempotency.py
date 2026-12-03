# Integration tests for CTE-based PostgresIdempotencyStore and single-transaction execute_idempotent_tx.
from __future__ import annotations

import pytest
from sqlalchemy import Column, Integer, MetaData, String, Table, insert, select

from argus_forge.concurrency.idempotency import IdempotencyExecutor, compute_request_hash
from argus_forge.core.errors import IdempotencyConflictError
from argus_forge.db.engine import DatabaseEngine
from argus_forge.db.idempotency import (
    PostgresIdempotencyStore,
    execute_idempotent_tx,
    idempotency_keys_table,
)
from argus_forge.db.session import IsolationLevel, session_scope
from argus_forge.testing.factories import create_schema, drop_schema
from argus_forge.testing.fakes import FakeClock

pytestmark = pytest.mark.integration

_META = MetaData()
_items = Table(
    "test_idem_tx_items",
    _META,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("label", String(64), nullable=False),
)


async def test_postgres_idempotency_cte_and_cleanup(pg_engine: DatabaseEngine) -> None:
    await create_schema(pg_engine.engine, idempotency_keys_table.metadata)
    try:
        clock = FakeClock()
        store = PostgresIdempotencyStore(pg_engine.session_factory, clock=clock)
        req_hash = compute_request_hash({"sku": "pro"})

        first = await store.try_acquire("k-1", request_hash=req_hash, ttl_seconds=10.0)
        assert first.acquired is True
        await store.complete("k-1", request_hash=req_hash, response_payload={"ok": 1})

        replay = await store.try_acquire("k-1", request_hash=req_hash, ttl_seconds=10.0)
        assert replay.acquired is False
        assert replay.record is not None
        assert replay.record.response_payload == {"ok": 1}

        # Advance past TTL -> reclaims in place without separate DELETE.
        clock.advance(11.0)
        reclaimed = await store.try_acquire("k-1", request_hash=req_hash, ttl_seconds=10.0)
        assert reclaimed.acquired is True

        clock.advance(11.0)
        deleted = await store.cleanup_expired(batch_size=10)
        assert deleted == 1
    finally:
        await drop_schema(pg_engine.engine, idempotency_keys_table.metadata)


async def test_execute_idempotent_tx_atomic_commit_replay_and_rollback(
    pg_engine: DatabaseEngine,
) -> None:
    await create_schema(pg_engine.engine, idempotency_keys_table.metadata)
    await create_schema(pg_engine.engine, _META)
    try:
        calls = 0

        async def create_item(session):  # type: ignore[no-untyped-def]
            nonlocal calls
            calls += 1
            row_id = (
                await session.execute(insert(_items).values(label="alpha").returning(_items.c.id))
            ).scalar_one()
            return {"id": int(row_id)}

        out1 = await execute_idempotent_tx(
            pg_engine.session_factory,
            "tx-key-1",
            request_payload={"label": "alpha"},
            fn=create_item,
        )
        out2 = await execute_idempotent_tx(
            pg_engine.session_factory,
            "tx-key-1",
            request_payload={"label": "alpha"},
            fn=create_item,
        )
        assert out1 == out2
        assert calls == 1

        with pytest.raises(IdempotencyConflictError):
            await execute_idempotent_tx(
                pg_engine.session_factory,
                "tx-key-1",
                request_payload={"label": "different"},
                fn=create_item,
            )

        async def failing_item(session):  # type: ignore[no-untyped-def]
            await session.execute(insert(_items).values(label="should-rollback"))
            raise RuntimeError("boom")

        with pytest.raises(RuntimeError, match="boom"):
            await execute_idempotent_tx(
                pg_engine.session_factory,
                "tx-key-fail",
                request_payload={"label": "fail"},
                fn=failing_item,
            )

        async with session_scope(pg_engine.session_factory) as session:
            labels = (await session.execute(select(_items.c.label))).scalars().all()
            assert labels == ["alpha"]

        # Non-default isolation levels on both session_scope and execute_idempotent_tx.
        async with session_scope(
            pg_engine.session_factory, isolation_level=IsolationLevel.SERIALIZABLE
        ) as session:
            level = (await session.execute(select(_items.c.label))).scalars().all()
            assert level == ["alpha"]

        iso_res = await execute_idempotent_tx(
            pg_engine.session_factory,
            "tx-key-iso",
            request_payload={"iso": "repeatable"},
            isolation_level=IsolationLevel.REPEATABLE_READ,
            fn=create_item,
        )
        assert iso_res["id"] > 0

        # Flagship cross-module composition: IdempotencyExecutor + PostgresIdempotencyStore.
        exec_clock = FakeClock()
        pg_store = PostgresIdempotencyStore(pg_engine.session_factory, clock=exec_clock)
        executor = IdempotencyExecutor(pg_store, ttl_seconds=10.0)
        ext_calls = 0

        async def ext_op() -> dict[str, int]:
            nonlocal ext_calls
            ext_calls += 1
            return {"ext": ext_calls}

        e1 = await executor.execute("exec-pg-1", request_payload={"v": 1}, fn=ext_op)
        e2 = await executor.execute("exec-pg-1", request_payload={"v": 1}, fn=ext_op)
        assert e1 == {"ext": 1}
        assert e2 == {"ext": 1}
        assert ext_calls == 1

        # Fencing: after expiry and new owner reclaim, stale worker A cannot overwrite worker B's record.
        h_stale = compute_request_hash({"owner": "stale"})
        acq_a = await pg_store.try_acquire("exec-fence", request_hash=h_stale, ttl_seconds=5.0)
        assert acq_a.acquired and acq_a.record is not None
        exec_clock.advance(6.0)
        acq_b = await pg_store.try_acquire("exec-fence", request_hash=h_stale, ttl_seconds=5.0)
        assert acq_b.acquired and acq_b.record is not None
        await pg_store.complete(
            "exec-fence",
            request_hash=h_stale,
            response_payload={"winner": "stale"},
            expected_created_at=acq_a.record.created_at,
        )
        await pg_store.complete(
            "exec-fence",
            request_hash=h_stale,
            response_payload={"winner": "fresh"},
            expected_created_at=acq_b.record.created_at,
        )
        replay_fence = await pg_store.try_acquire("exec-fence", request_hash=h_stale, ttl_seconds=5.0)
        assert not replay_fence.acquired
        assert replay_fence.record is not None
        assert replay_fence.record.response_payload == {"winner": "fresh"}
    finally:
        await drop_schema(pg_engine.engine, _META)
        await drop_schema(pg_engine.engine, idempotency_keys_table.metadata)
