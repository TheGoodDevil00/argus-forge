"""HTTP ASGI benchmark server for Argus Forge (Python) matching Go and Rust E2E benchmarks."""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

from sqlalchemy import Column, Integer, MetaData, String, Table, insert, text

from argus_forge import (
    ArgusError,
    ConcurrencyLimiter,
    DatabaseEngine,
    DatabaseSettings,
    EmailAddress,
    EmailMessageData,
    LifecycleManager,
    MailDeliveryQueue,
    MailSender,
    OperationContext,
    OutboxRelay,
    OutboxWriter,
    SecretStr,
    SmtpSettings,
    SmtpTransport,
    TokenBucketRateLimiter,
    execute_idempotent_tx,
    session_scope,
    use_context,
)
from argus_forge.core.errors import http_status_for_error
from argus_forge.db.idempotency import idempotency_keys_table
from argus_forge.db.outbox import outbox_events_table

_META = MetaData()
_orders = Table(
    "hetzner_bench_orders",
    _META,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("sku", String(64), nullable=False),
)


class HttpBenchApp:
    """ASGI 3.0 application exposing /healthz, /admin/reset, and /orders."""

    def __init__(self) -> None:
        dsn = os.environ["ARGUS_DB_DSN"]
        pgbouncer = os.getenv("ARGUS_PGBOUNCER", "1") == "1"
        smtp_host = os.getenv("ARGUS_SMTP_HOST", "mailpit")
        smtp_port = int(os.getenv("ARGUS_SMTP_PORT", "1025"))

        pool_size = int(os.getenv("ARGUS_POOL_SIZE", "24"))
        max_overflow = int(os.getenv("ARGUS_MAX_OVERFLOW", "12"))
        limiter_cap = int(os.getenv("ARGUS_LIMITER_CAP", "64"))
        rate_per_sec = float(os.getenv("ARGUS_RATE_PER_SEC", "10000"))
        rate_cap = float(os.getenv("ARGUS_RATE_CAP", "2000"))
        relay_conc = int(os.getenv("ARGUS_RELAY_CONCURRENCY", "10"))

        self._pool_size = pool_size
        self._db = DatabaseEngine(
            DatabaseSettings(
                dsn=SecretStr(dsn),
                pgbouncer_transaction_mode=pgbouncer,
                use_null_pool=False,
                pool_size=pool_size,
                max_overflow=max_overflow,
            )
        )
        self._transport = SmtpTransport(
            SmtpSettings(host=smtp_host, port=smtp_port, start_tls=False, max_connections=10)
        )
        self._limiter = ConcurrencyLimiter(limiter_cap, name="db-write", wait_timeout_seconds=10.0)
        self._rate_limiter = TokenBucketRateLimiter(rate_per_second=rate_per_sec, capacity=rate_cap)
        self._writer = OutboxWriter()
        self._sender = MailSender(self._transport)
        self._mail_queue = MailDeliveryQueue(writer=self._writer, sender=self._sender)
        self._relay = OutboxRelay(
            self._db.session_factory,
            batch_size=50,
            poll_interval_seconds=0.05,
            handler_concurrency=relay_conc,
        )
        self._mail_queue.register_with_relay(self._relay)
        self._lifecycle = LifecycleManager()
        self._lifecycle.register(self._db)
        self._lifecycle.register(self._transport)

    async def _startup(self) -> None:
        await self._lifecycle.start_all()
        async with self._db.engine.begin() as conn:
            await conn.execute(text("SELECT pg_advisory_xact_lock(948102)"))
            await conn.run_sync(_META.create_all)
            await conn.run_sync(idempotency_keys_table.metadata.create_all)
            await conn.run_sync(outbox_events_table.metadata.create_all)

        # Warm the client connection pool up to pool_size before serving traffic.
        async def _warm_one() -> None:
            async with self._db.engine.connect() as conn:
                await conn.execute(text("SELECT 1"))

        await asyncio.gather(*(_warm_one() for _ in range(self._pool_size)))
        await self._relay.start()
        print("PYTHON_HTTP_BACKEND_READY", flush=True)

    async def _shutdown(self) -> None:
        await self._relay.stop()
        await self._lifecycle.stop_all()

    async def _reset_tables(self) -> None:
        async with session_scope(self._db.session_factory) as session:
            await session.execute(
                text(
                    "TRUNCATE TABLE hetzner_bench_orders, argus_idempotency_keys, argus_outbox_events RESTART IDENTITY"
                )
            )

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
                        await self._startup()
                        await send({"type": "lifespan.startup.complete"})
                    except Exception as exc:
                        await send({"type": "lifespan.startup.failed", "message": str(exc)})
                        return
                elif msg["type"] == "lifespan.shutdown":
                    await self._shutdown()
                    await send({"type": "lifespan.shutdown.complete"})
                    return
            return

        if scope["type"] != "http":
            return

        headers = {k.lower(): v.decode("latin-1") for k, v in scope.get("headers", [])}
        corr_id = headers.get(b"x-request-id")
        ctx = OperationContext.create(correlation_id=corr_id, timeout_seconds=5.0)
        body = await self._read_body(receive)
        method = scope.get("method")
        path = scope.get("path")

        with use_context(ctx):
            if method == "GET" and path == "/healthz":
                await self._send_json(send, 200, {"healthy": True}, ctx.correlation_id)
                return

            if method == "POST" and path == "/admin/reset":
                await self._reset_tables()
                await self._send_json(send, 200, {"ok": True}, ctx.correlation_id)
                return

            if method == "POST" and path == "/orders":
                idem_key = headers.get(b"idempotency-key")
                if not idem_key:
                    await self._send_json(
                        send, 400, {"error": "Missing Idempotency-Key header"}, ctx.correlation_id
                    )
                    return

                try:
                    payload = json.loads(body)
                except Exception:
                    await self._send_json(send, 400, {"error": "Invalid JSON body"}, ctx.correlation_id)
                    return

                sku = payload.get("sku")
                if not isinstance(sku, str) or not sku:
                    await self._send_json(send, 400, {"error": "Missing sku"}, ctx.correlation_id)
                    return
                send_email = bool(payload.get("send_email", False))

                try:
                    await self._rate_limiter.acquire("ingress")

                    async def _run_atomic() -> dict[str, Any]:
                        async def _tx_work(session: Any) -> dict[str, Any]:
                            order_id = (
                                await session.execute(
                                    insert(_orders).values(sku=sku).returning(_orders.c.id)
                                )
                            ).scalar_one()
                            if send_email:
                                msg = EmailMessageData(
                                    sender=EmailAddress("noreply@argus-forge.local"),
                                    to=[EmailAddress("bench@example.com")],
                                    subject=f"Order {order_id}",
                                    text_body=f"Confirmed {sku}",
                                )
                                await self._mail_queue.enqueue_email(session, msg)
                            return {"order_id": int(order_id), "sku": sku}

                        return await execute_idempotent_tx(
                            self._db.session_factory,
                            idem_key,
                            request_payload={"sku": sku},
                            fn=_tx_work,
                            ttl_seconds=300.0,
                        )

                    result = await self._limiter.run(_run_atomic)
                    await self._send_json(send, 201, result, ctx.correlation_id)
                except ArgusError as exc:
                    await self._send_json(send, http_status_for_error(exc), exc.to_dict(), ctx.correlation_id)
                return

        await self._send_json(send, 404, {"error": "Not found"}, ctx.correlation_id)

    @staticmethod
    async def _read_body(receive: Callable[[], Awaitable[Mapping[str, Any]]]) -> bytes:
        chunks: list[bytes] = []
        while True:
            event = await receive()
            chunks.append(bytes(event.get("body", b"")))
            if not event.get("more_body", False):
                return b"".join(chunks)

    @staticmethod
    async def _send_json(
        send: Callable[[Mapping[str, Any]], Awaitable[None]],
        status: int,
        payload: Any,
        correlation_id: str,
    ) -> None:
        raw = json.dumps(payload).encode("utf-8")
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(raw)).encode("ascii")),
                    (b"x-request-id", correlation_id.encode("latin-1")),
                ],
            }
        )
        await send({"type": "http.response.body", "body": raw})


app = HttpBenchApp()
