"""HTTP ASGI benchmark server for Argus Forge (Python) matching Go and Rust E2E benchmarks."""

from __future__ import annotations

import asyncio
import gzip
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


_MAX_BODY_BYTES = 1_048_576


class _PayloadTooLargeError(Exception):
    pass


def _env_flag(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


class HttpBenchApp:
    """ASGI 3.0 application exposing /healthz, /admin/reset, and /orders."""

    def __init__(self) -> None:
        dsn = os.environ["ARGUS_DB_DSN"]
        pgbouncer = _env_flag("ARGUS_PGBOUNCER", True)
        smtp_host = os.getenv("ARGUS_SMTP_HOST", "mailpit")
        smtp_port = int(os.getenv("ARGUS_SMTP_PORT", "1025"))

        pool_size = int(os.getenv("ARGUS_POOL_SIZE", "24"))
        max_overflow = int(os.getenv("ARGUS_MAX_OVERFLOW", "12"))
        limiter_cap = int(os.getenv("ARGUS_LIMITER_CAP", "64"))
        rate_per_sec = float(os.getenv("ARGUS_RATE_PER_SEC", "10000"))
        rate_cap = float(os.getenv("ARGUS_RATE_CAP", "2000"))
        relay_conc = int(os.getenv("ARGUS_RELAY_CONCURRENCY", "10"))
        stmt_timeout_ms = int(os.getenv("ARGUS_DB_STATEMENT_TIMEOUT_MS", "15000"))
        lock_timeout_ms = int(os.getenv("ARGUS_DB_LOCK_TIMEOUT_MS", "5000"))
        pgb_prep = _env_flag("ARGUS_DB_PGBOUNCER_PREPARED_STATEMENTS", False)
        self._enable_relay = _env_flag("ARGUS_ENABLE_OUTBOX_RELAY", True)

        self._pool_size = pool_size
        self._db = DatabaseEngine(
            DatabaseSettings(
                dsn=SecretStr(dsn),
                pgbouncer_transaction_mode=pgbouncer,
                use_null_pool=False,
                pool_size=pool_size,
                max_overflow=max_overflow,
                statement_timeout_ms=stmt_timeout_ms,
                lock_timeout_ms=lock_timeout_ms,
                pgbouncer_prepared_statements=pgb_prep,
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
            max_poll_interval_seconds=1.0,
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
        if self._enable_relay:
            await self._relay.start()
        print("PYTHON_HTTP_BACKEND_READY", flush=True)

    async def _shutdown(self) -> None:
        if self._enable_relay:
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
        accept_encoding = headers.get(b"accept-encoding", "")
        ctx = OperationContext.create(correlation_id=corr_id, timeout_seconds=5.0)
        try:
            body = await self._read_body(receive)
        except _PayloadTooLargeError:
            await self._send_json(
                send,
                413,
                {"error": "Payload too large"},
                ctx.correlation_id,
                accept_encoding=accept_encoding,
            )
            return
        method = scope.get("method")
        path = scope.get("path")

        with use_context(ctx):
            if method == "GET" and path == "/healthz":
                await self._send_json(
                    send, 200, {"healthy": True}, ctx.correlation_id, accept_encoding=accept_encoding
                )
                return

            if method == "POST" and path == "/admin/reset":
                await self._reset_tables()
                await self._send_json(
                    send, 200, {"ok": True}, ctx.correlation_id, accept_encoding=accept_encoding
                )
                return

            if method == "POST" and path == "/orders":
                idem_key = headers.get(b"idempotency-key")
                if not idem_key:
                    await self._send_json(
                        send,
                        400,
                        {"error": "Missing Idempotency-Key header"},
                        ctx.correlation_id,
                        accept_encoding=accept_encoding,
                    )
                    return

                try:
                    payload = json.loads(body)
                except Exception:
                    await self._send_json(
                        send,
                        400,
                        {"error": "Invalid JSON body"},
                        ctx.correlation_id,
                        accept_encoding=accept_encoding,
                    )
                    return

                sku = payload.get("sku")
                if not isinstance(sku, str) or not sku:
                    await self._send_json(
                        send,
                        400,
                        {"error": "Missing sku"},
                        ctx.correlation_id,
                        accept_encoding=accept_encoding,
                    )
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
                    await self._send_json(
                        send, 201, result, ctx.correlation_id, accept_encoding=accept_encoding
                    )
                except ArgusError as exc:
                    await self._send_json(
                        send,
                        http_status_for_error(exc),
                        exc.to_dict(),
                        ctx.correlation_id,
                        accept_encoding=accept_encoding,
                    )
                return

        await self._send_json(
            send, 404, {"error": "Not found"}, ctx.correlation_id, accept_encoding=accept_encoding
        )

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
        correlation_id: str,
        *,
        accept_encoding: str = "",
    ) -> None:
        raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        resp_headers: list[tuple[bytes, bytes]] = [
            (b"content-type", b"application/json"),
            (b"cache-control", b"no-store"),
            (b"x-request-id", correlation_id.encode("latin-1")),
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


app = HttpBenchApp()
