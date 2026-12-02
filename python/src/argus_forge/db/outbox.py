# Transactional outbox writer and SKIP LOCKED background relay for at-least-once event delivery.
from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any

from sqlalchemy import Column, DateTime, Index, Integer, MetaData, String, Table, Text, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.context import OperationContext, get_current_context, use_context
from argus_forge.core.errors import ConfigurationError
from argus_forge.core.lifecycle import HealthReport, HealthStatus
from argus_forge.core.logging import get_logger
from argus_forge.core.metrics import NOOP_METRICS, Metrics
from argus_forge.resilience.backoff import BackoffStrategy, ExponentialBackoff

from .locking import for_update
from .session import session_scope

_logger = get_logger(__name__)
_METADATA = MetaData()


class OutboxStatus(StrEnum):
    PENDING = "PENDING"
    SENT = "SENT"
    DEAD_LETTER = "DEAD_LETTER"


outbox_events_table = Table(
    "argus_outbox_events",
    _METADATA,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("topic", String(128), nullable=False),
    Column("payload_json", Text, nullable=False),
    Column("correlation_id", String(64), nullable=True),
    Column("status", String(24), nullable=False, default=str(OutboxStatus.PENDING)),
    Column("attempts", Integer, nullable=False, default=0),
    Column("max_attempts", Integer, nullable=False, default=5),
    Column("available_at", DateTime(timezone=True), nullable=False),
    Column("last_error", Text, nullable=True),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("sent_at", DateTime(timezone=True), nullable=True),
    Index("ix_argus_outbox_pending_avail", "status", "available_at", "id"),
)


@dataclass(frozen=True, slots=True)
class OutboxEvent:
    id: int
    topic: str
    payload: Any
    correlation_id: str | None
    attempts: int
    max_attempts: int


OutboxHandler = Callable[[OutboxEvent], Awaitable[None]]


class OutboxWriter:
    def __init__(self, *, clock: Clock = DEFAULT_CLOCK) -> None:
        self._clock = clock

    async def enqueue(
        self,
        session: AsyncSession,
        *,
        topic: str,
        payload: Any,
        max_attempts: int = 5,
        available_at: datetime | None = None,
        correlation_id: str | None = None,
    ) -> int:
        if not topic:
            raise ConfigurationError("Outbox topic must be non-empty")
        if max_attempts < 1:
            raise ConfigurationError("max_attempts must be >= 1")

        ctx = get_current_context()
        corr_id = correlation_id if correlation_id is not None else (ctx.correlation_id if ctx is not None else None)
        now = self._clock.utc_now()
        avail = now if available_at is None else available_at

        stmt = (
            outbox_events_table.insert()
            .values(
                topic=topic,
                payload_json=json.dumps(payload, separators=(",", ":"), default=str),
                correlation_id=corr_id,
                status=str(OutboxStatus.PENDING),
                attempts=0,
                max_attempts=max_attempts,
                available_at=avail,
                last_error=None,
                created_at=now,
                sent_at=None,
            )
            .returning(outbox_events_table.c.id)
        )
        event_id = (await session.execute(stmt)).scalar_one()
        return int(event_id)


class OutboxRelay:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        name: str = "outbox_relay",
        batch_size: int = 50,
        poll_interval_seconds: float = 0.5,
        backoff: BackoffStrategy | None = None,
        clock: Clock = DEFAULT_CLOCK,
        metrics: Metrics = NOOP_METRICS,
    ) -> None:
        if batch_size < 1:
            raise ConfigurationError("batch_size must be >= 1")
        if poll_interval_seconds <= 0:
            raise ConfigurationError("poll_interval_seconds must be > 0")

        self._session_factory = session_factory
        self._name = name
        self._batch_size = batch_size
        self._poll_interval = poll_interval_seconds
        self._backoff = ExponentialBackoff(base_seconds=1.0, max_seconds=300.0) if backoff is None else backoff
        self._clock = clock
        self._metrics = metrics
        self._handlers: dict[str, OutboxHandler] = {}
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    @property
    def name(self) -> str:
        return self._name

    def register_handler(self, topic: str, handler: OutboxHandler) -> None:
        if not topic:
            raise ConfigurationError("Outbox topic must be non-empty")
        self._handlers[topic] = handler

    async def process_once(self) -> int:
        now = self._clock.utc_now()
        processed = 0
        async with session_scope(self._session_factory) as session:
            # SKIP LOCKED lets multiple relay instances claim disjoint batches concurrently without blocking.
            claim_stmt = for_update(
                select(outbox_events_table)
                .where(
                    outbox_events_table.c.status == str(OutboxStatus.PENDING),
                    outbox_events_table.c.available_at <= now,
                )
                .order_by(outbox_events_table.c.available_at.asc(), outbox_events_table.c.id.asc())
                .limit(self._batch_size),
                skip_locked=True,
            )
            rows = (await session.execute(claim_stmt)).mappings().all()

            for row in rows:
                processed += 1
                event = OutboxEvent(
                    id=int(row["id"]),
                    topic=str(row["topic"]),
                    payload=json.loads(str(row["payload_json"])),
                    correlation_id=row["correlation_id"],
                    attempts=int(row["attempts"]),
                    max_attempts=int(row["max_attempts"]),
                )
                handler = self._handlers.get(event.topic)
                if handler is None:
                    await self._mark_failed(
                        session,
                        event=event,
                        error=f"No handler registered for topic {event.topic!r}",
                        now=now,
                    )
                    continue

                ctx = OperationContext.create(correlation_id=event.correlation_id, clock=self._clock)
                try:
                    with use_context(ctx):
                        await handler(event)
                except Exception as exc:
                    _logger.warning(
                        "Outbox event delivery failed",
                        extra={"event_id": event.id, "topic": event.topic, "attempt": event.attempts + 1},
                    )
                    await self._mark_failed(session, event=event, error=str(exc), now=now)
                else:
                    await session.execute(
                        update(outbox_events_table)
                        .where(outbox_events_table.c.id == event.id)
                        .values(status=str(OutboxStatus.SENT), sent_at=self._clock.utc_now(), last_error=None)
                    )
                    self._metrics.increment("outbox_sent_total", tags={"topic": event.topic})

        return processed

    async def _mark_failed(
        self,
        session: AsyncSession,
        *,
        event: OutboxEvent,
        error: str,
        now: datetime,
    ) -> None:
        next_attempt = event.attempts + 1
        if next_attempt >= event.max_attempts:
            await session.execute(
                update(outbox_events_table)
                .where(outbox_events_table.c.id == event.id)
                .values(
                    status=str(OutboxStatus.DEAD_LETTER),
                    attempts=next_attempt,
                    last_error=error,
                )
            )
            self._metrics.increment("outbox_dead_letter_total", tags={"topic": event.topic})
            return

        delay = self._backoff.next_delay(next_attempt)
        await session.execute(
            update(outbox_events_table)
            .where(outbox_events_table.c.id == event.id)
            .values(
                attempts=next_attempt,
                available_at=now + timedelta(seconds=delay),
                last_error=error,
            )
        )
        self._metrics.increment("outbox_retried_total", tags={"topic": event.topic})

    async def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                count = await self.process_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                _logger.exception("Outbox relay poll cycle failed")
                count = 0

            # Drain immediately when a full batch was processed; otherwise sleep until poll_interval or stop().
            if count >= self._batch_size:
                await asyncio.sleep(0)
                continue
            try:
                async with asyncio.timeout(self._poll_interval):
                    await self._stop_event.wait()
            except TimeoutError:
                pass

    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stop_event.clear()
        self._task = asyncio.create_task(self._run_loop(), name=self._name)

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task is not None:
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None

    async def health_check(self) -> HealthReport:
        running = self._task is not None and not self._task.done()
        return HealthReport(
            name=self._name,
            status=HealthStatus.HEALTHY if running else HealthStatus.UNHEALTHY,
            details={"running": running, "topics": sorted(self._handlers.keys())},
        )


__all__ = [
    "OutboxEvent",
    "OutboxHandler",
    "OutboxRelay",
    "OutboxStatus",
    "OutboxWriter",
    "outbox_events_table",
]
