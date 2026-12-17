# Example 01: Atomic business write + transactional outbox + relay delivery.
from __future__ import annotations

import asyncio
import os

from sqlalchemy import Column, Integer, MetaData, String, Table, insert

from argus_forge.core.context import OperationContext, use_context
from argus_forge.core.settings import SecretStr
from argus_forge.db.engine import DatabaseEngine, DatabaseSettings
from argus_forge.db.outbox import OutboxEvent, OutboxRelay, OutboxWriter, outbox_events_table
from argus_forge.db.session import session_scope

_META = MetaData()
orders_table = Table(
    "example_orders",
    _META,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("item", String(64), nullable=False),
)


async def main() -> None:
    dsn = os.getenv("ARGUS_DB_DSN", "postgresql+asyncpg://argus:argus@localhost:5432/argus_forge")
    db = DatabaseEngine(DatabaseSettings(dsn=SecretStr(dsn)))
    await db.start()
    try:
        async with db.engine.begin() as conn:
            await conn.run_sync(_META.create_all)
            await conn.run_sync(outbox_events_table.metadata.create_all)

        writer = OutboxWriter()
        relay = OutboxRelay(db.session_factory, batch_size=10)

        async def handle_order_created(event: OutboxEvent) -> None:
            print(f"Relayed outbox event {event.id} (corr={event.correlation_id}): {event.payload}")

        relay.register_handler("order.created", handle_order_created)

        with use_context(OperationContext.create(correlation_id="signup-req-001")):
            async with session_scope(db.session_factory) as session:
                order_id = (
                    await session.execute(
                        insert(orders_table).values(item="pro-plan").returning(orders_table.c.id)
                    )
                ).scalar_one()
                await writer.enqueue(
                    session, topic="order.created", payload={"order_id": order_id, "item": "pro-plan"}
                )

        processed = await relay.process_once()
        print(f"Processed {processed} outbox event(s).")
    finally:
        await db.stop()


if __name__ == "__main__":
    asyncio.run(main())
