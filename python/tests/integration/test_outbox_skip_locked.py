# Integration test: verifies concurrent OutboxRelay instances claim disjoint rows via SKIP LOCKED.
from __future__ import annotations

import asyncio

import pytest
from sqlalchemy import select

from argus_forge.db.engine import DatabaseEngine
from argus_forge.db.outbox import (
    OutboxEvent,
    OutboxRelay,
    OutboxStatus,
    OutboxWriter,
    outbox_events_table,
)
from argus_forge.db.session import session_scope
from argus_forge.resilience.backoff import FixedBackoff
from argus_forge.testing.factories import create_schema, drop_schema
from argus_forge.testing.fakes import FakeClock

pytestmark = pytest.mark.integration


async def test_outbox_skip_locked_no_double_delivery(pg_engine: DatabaseEngine) -> None:
    await create_schema(pg_engine.engine, outbox_events_table.metadata)
    try:
        writer = OutboxWriter()
        async with session_scope(pg_engine.session_factory) as session:
            for idx in range(20):
                await writer.enqueue(session, topic="test.item", payload={"idx": idx})

        delivered: list[int] = []
        relay_a = OutboxRelay(pg_engine.session_factory, batch_size=5)
        relay_b = OutboxRelay(pg_engine.session_factory, batch_size=5)

        async def _handle(event: OutboxEvent) -> None:
            await asyncio.sleep(0.01)
            delivered.append(int(event.payload["idx"]))

        relay_a.register_handler("test.item", _handle)
        relay_b.register_handler("test.item", _handle)

        while len(delivered) < 20:
            counts = await asyncio.gather(relay_a.process_once(), relay_b.process_once())
            if sum(counts) == 0:
                break

        assert sorted(delivered) == list(range(20))
    finally:
        await drop_schema(pg_engine.engine, outbox_events_table.metadata)


async def test_outbox_lease_expiry_cas_backoff_and_dead_letter(pg_engine: DatabaseEngine) -> None:
    await create_schema(pg_engine.engine, outbox_events_table.metadata)
    try:
        clock = FakeClock()
        writer = OutboxWriter(clock=clock)
        async with session_scope(pg_engine.session_factory) as session:
            event_id = await writer.enqueue(
                session, topic="test.lifecycle", payload={"order": 99}, max_attempts=2
            )

        entered_zombie = asyncio.Event()
        release_zombie = asyncio.Event()

        async def zombie_handler(_event: OutboxEvent) -> None:
            entered_zombie.set()
            await release_zombie.wait()

        relay_zombie = OutboxRelay(
            pg_engine.session_factory,
            batch_size=1,
            lease_seconds=2.0,
            backoff=FixedBackoff(delay_seconds=5.0),
            clock=clock,
        )
        relay_zombie.register_handler("test.lifecycle", zombie_handler)

        zombie_task = asyncio.create_task(relay_zombie.process_once())
        await entered_zombie.wait()

        # Advance clock past 2s lease so relay_fresh reclaims and increments claim_version.
        clock.advance(3.0)
        attempts_seen = 0

        async def flaky_handler(_event: OutboxEvent) -> None:
            nonlocal attempts_seen
            attempts_seen += 1
            raise RuntimeError(f"boom-{attempts_seen}")

        relay_fresh = OutboxRelay(
            pg_engine.session_factory,
            batch_size=1,
            lease_seconds=2.0,
            backoff=FixedBackoff(delay_seconds=5.0),
            clock=clock,
        )
        relay_fresh.register_handler("test.lifecycle", flaky_handler)

        assert await relay_fresh.process_once() == 1
        assert attempts_seen == 1

        # Verify row is PENDING with attempts=1, claim_version=2, and next_attempt_at in future (+5s).
        async with session_scope(pg_engine.session_factory) as session:
            row = (
                (
                    await session.execute(
                        select(outbox_events_table).where(outbox_events_table.c.id == event_id)
                    )
                )
                .mappings()
                .one()
            )
            assert row["status"] == OutboxStatus.PENDING.value
            assert row["attempts"] == 1
            assert row["claim_version"] == 2

        # Release zombie now; its finalize CAS (claim_version=1) must be ignored and leave row untouched!
        release_zombie.set()
        await zombie_task

        # Before backoff elapses, nothing is claimed.
        clock.advance(2.0)
        assert await relay_fresh.process_once() == 0

        # After backoff elapses, attempt 2 fails and hits max_attempts=2 -> DEAD_LETTER.
        clock.advance(4.0)
        assert await relay_fresh.process_once() == 1
        assert attempts_seen == 2

        async with session_scope(pg_engine.session_factory) as session:
            row2 = (
                (
                    await session.execute(
                        select(outbox_events_table).where(outbox_events_table.c.id == event_id)
                    )
                )
                .mappings()
                .one()
            )
            assert row2["status"] == OutboxStatus.DEAD_LETTER.value
            assert row2["attempts"] == 2
            assert row2["last_error"] is not None and "boom-2" in str(row2["last_error"])
    finally:
        await drop_schema(pg_engine.engine, outbox_events_table.metadata)
