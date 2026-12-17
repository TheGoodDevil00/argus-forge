# Example 05: Minimal ASGI / FastAPI-style service adapter for Argus Forge.
# Shows LifecycleManager lifespan, OperationContext propagation, ArgusError HTTP status mapping,
# and single-transaction idempotency + outbox writes with zero external web-framework dependencies.
from __future__ import annotations

import asyncio
import gzip
import json
import os
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

from sqlalchemy import Column, Integer, MetaData, String, Table, insert

from argus_forge import (
    ArgusError,
    DatabaseEngine,
    DatabaseSettings,
    LifecycleManager,
    OperationContext,
    OutboxWriter,
    SecretStr,
    execute_idempotent_tx,
    use_context,
)
from argus_forge.core.errors import http_status_for_error
from argus_forge.db.idempotency import idempotency_keys_table
from argus_forge.db.outbox import outbox_events_table

_META = MetaData()
_orders = Table(
    "example_http_orders",
    _META,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("sku", String(64), nullable=False),
)


_MAX_BODY_BYTES = 1_048_576


class _PayloadTooLargeError(Exception):
    pass


def error_to_http_status(exc: ArgusError) -> int:
    return http_status_for_error(exc)


class OrdersApp:
    """Drop-in ASGI app (easily adapted to FastAPI/Starlette lifespan + exception handlers)."""

    def __init__(self, db: DatabaseEngine) -> None:
        self._db = db
        self._outbox = OutboxWriter()
        self._lifecycle = LifecycleManager()
        self._lifecycle.register(db)

    async def __call__(
        self,
        scope: Mapping[str, Any],
        receive: Callable[[], Awaitable[Mapping[str, Any]]],
        send: Callable[[Mapping[str, Any]], Awaitable[None]],
    ) -> None:
        if scope["type"] == "lifespan":
            while True:
                msg = await receive()
                if msg["type"] == "lifespan.startup":
                    try:
                        await self._lifecycle.start_all()
                        async with self._db.engine.begin() as conn:
                            await conn.run_sync(_META.create_all)
                            await conn.run_sync(idempotency_keys_table.metadata.create_all)
                            await conn.run_sync(outbox_events_table.metadata.create_all)
                        await send({"type": "lifespan.startup.complete"})
                    except Exception as exc:
                        await send({"type": "lifespan.startup.failed", "message": str(exc)})
                        return
                elif msg["type"] == "lifespan.shutdown":
                    await self._lifecycle.stop_all()
                    await send({"type": "lifespan.shutdown.complete"})
                    return
            return

        if scope["type"] != "http":
            return

        headers = {k.lower(): v.decode("latin-1") for k, v in scope.get("headers", [])}
        corr_id = headers.get(b"x-request-id")
        accept_encoding = headers.get(b"accept-encoding", "")
        ctx = OperationContext.create(correlation_id=corr_id, timeout_seconds=5.0)
        try:
            body = await self._read_body(receive)
        except _PayloadTooLargeError:
            await self._send_json(send, 413, {"error": "Payload too large"}, accept_encoding=accept_encoding)
            return

        with use_context(ctx):
            if scope.get("path") == "/healthz":
                reports = await self._lifecycle.health_check_all()
                healthy = all(str(r.status) != "UNHEALTHY" for r in reports.values())
                await self._send_json(
                    send,
                    200 if healthy else 503,
                    {"healthy": healthy},
                    accept_encoding=accept_encoding,
                )
                return

            if scope.get("method") == "POST" and scope.get("path") == "/orders":
                idem_key = headers.get(b"idempotency-key")
                if not idem_key:
                    await self._send_json(
                        send,
                        400,
                        {"error": "Missing Idempotency-Key header"},
                        accept_encoding=accept_encoding,
                    )
                    return
                try:
                    payload = json.loads(body)
                except Exception:
                    await self._send_json(
                        send, 400, {"error": "Invalid JSON body"}, accept_encoding=accept_encoding
                    )
                    return
                if (
                    not isinstance(payload, dict)
                    or not isinstance(payload.get("sku"), str)
                    or not payload["sku"]
                ):
                    await self._send_json(
                        send, 400, {"error": "Missing or invalid sku"}, accept_encoding=accept_encoding
                    )
                    return
                sku = payload["sku"]
                try:

                    async def _create_order(session: Any) -> dict[str, Any]:
                        order_id = (
                            await session.execute(insert(_orders).values(sku=sku).returning(_orders.c.id))
                        ).scalar_one()
                        await self._outbox.enqueue(
                            session, topic="order.created", payload={"order_id": order_id}
                        )
                        return {"order_id": int(order_id), "sku": sku}

                    result = await execute_idempotent_tx(
                        self._db.session_factory,
                        idem_key,
                        request_payload=payload,
                        fn=_create_order,
                    )
                    await self._send_json(send, 201, result, accept_encoding=accept_encoding)
                except ArgusError as exc:
                    await self._send_json(
                        send,
                        error_to_http_status(exc),
                        exc.to_dict(),
                        accept_encoding=accept_encoding,
                    )
                return

        await self._send_json(send, 404, {"error": "Not found"}, accept_encoding=accept_encoding)

    @staticmethod
    async def _read_body(receive: Callable[[], Awaitable[Mapping[str, Any]]]) -> bytes:
        chunks: list[bytes] = []
        total = 0
        while True:
            event = await receive()
            chunk = bytes(event.get("body", b""))
            total += len(chunk)
            if total > _MAX_BODY_BYTES:
                raise _PayloadTooLargeError()
            chunks.append(chunk)
            if not event.get("more_body", False):
                return b"".join(chunks)

    @staticmethod
    async def _send_json(
        send: Callable[[Mapping[str, Any]], Awaitable[None]],
        status: int,
        payload: Any,
        *,
        accept_encoding: str = "",
    ) -> None:
        raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        resp_headers: list[tuple[bytes, bytes]] = [
            (b"content-type", b"application/json"),
            (b"cache-control", b"no-store"),
        ]
        if len(raw) > 1024 and "gzip" in accept_encoding.lower():
            raw = gzip.compress(raw, compresslevel=6)
            resp_headers.append((b"content-encoding", b"gzip"))
            resp_headers.append((b"vary", b"Accept-Encoding"))
        resp_headers.append((b"content-length", str(len(raw)).encode("ascii")))
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": resp_headers,
            }
        )
        await send({"type": "http.response.body", "body": raw})


async def _smoke_demo() -> None:
    dsn = os.getenv("ARGUS_DB_DSN", "postgresql+asyncpg://argus:argus@localhost:5432/argus_forge")
    db = DatabaseEngine(DatabaseSettings(dsn=SecretStr(dsn)))
    app = OrdersApp(db)

    sent: list[Mapping[str, Any]] = []
    lifespan_msgs = iter([{"type": "lifespan.startup"}, {"type": "lifespan.shutdown"}])

    async def _recv() -> Mapping[str, Any]:
        return next(lifespan_msgs)

    async def _send(msg: Mapping[str, Any]) -> None:
        sent.append(msg)

    await app({"type": "lifespan"}, _recv, _send)
    print("ASGI lifespan smoke:", sent)


if __name__ == "__main__":
    asyncio.run(_smoke_demo())
