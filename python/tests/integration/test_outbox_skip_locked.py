# Integration test: verifies concurrent OutboxRelay instances claim disjoint rows via SKIP LOCKED.
from __future__ import annotations

import asyncio

import pytest

from argus_forge.db.engine import DatabaseEngine
from argus_forge.db.outbox import OutboxEvent, OutboxRelay, OutboxWriter, outbox_events_table
from argus_forge.db.session import session_scope
from argus_forge.testing.factories import create_schema, drop_schema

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
