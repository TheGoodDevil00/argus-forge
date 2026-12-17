# Transactional outbox writer and lease-based SKIP LOCKED relay (commits claim before external I/O).
from __future__ import annotations

import asyncio
import json
import math
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any

from sqlalchemy import (
    BigInteger,
    Column,
    DateTime,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    and_,
    delete,
    or_,
    select,
    text,
    tuple_,
    update,
)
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
    PROCESSING = "PROCESSING"
    SENT = "SENT"
    DEAD_LETTER = "DEAD_LETTER"


outbox_events_table = Table(
    "argus_outbox_events",
    _METADATA,
    Column("id", BigInteger().with_variant(Integer, "sqlite"), primary_key=True, autoincrement=True),
    Column("topic", String(128), nullable=False),
    Column("payload_json", Text, nullable=False),
    Column("correlation_id", String(64), nullable=True),
    Column("status", String(24), nullable=False, default=str(OutboxStatus.PENDING)),
    Column("attempts", Integer, nullable=False, default=0),
    Column("max_attempts", Integer, nullable=False, default=5),
    Column("available_at", DateTime(timezone=True), nullable=False),
    Column("lease_until", DateTime(timezone=True), nullable=True),
    Column("claim_version", Integer, nullable=False, default=0),
    Column("last_error", Text, nullable=True),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("sent_at", DateTime(timezone=True), nullable=True),
    Index(
        "ix_argus_outbox_pending_avail",
        "available_at",
        "id",
        postgresql_where=text("status = 'PENDING'"),
    ),
    Index(
        "ix_argus_outbox_processing_lease",
        "lease_until",
        "id",
        postgresql_where=text("status = 'PROCESSING'"),
    ),
    Index(
        "ix_argus_outbox_sent_at",
        "sent_at",
        postgresql_where=text("status = 'SENT'"),
    ),
    Index(
        "ix_argus_outbox_dead_letter",
        "created_at",
        "id",
        postgresql_where=text("status = 'DEAD_LETTER'"),
    ),
)


@dataclass(frozen=True, slots=True)
class OutboxEvent:
    id: int
    topic: str
    payload: Any
    correlation_id: str | None
    attempts: int
    max_attempts: int
    claim_version: int = 0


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
        corr_id = (
            correlation_id
            if correlation_id is not None
            else (ctx.correlation_id if ctx is not None else None)
        )
        now = self._clock.utc_now()
        avail = now if available_at is None else available_at

        try:
            payload_json = json.dumps(
                payload,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            )
        except (TypeError, ValueError) as exc:
            raise ConfigurationError("Outbox payload must be strict JSON serializable") from exc

        stmt = (
            outbox_events_table.insert()
            .values(
                topic=topic,
                payload_json=payload_json,
                correlation_id=corr_id,
                status=str(OutboxStatus.PENDING),
                attempts=0,
                max_attempts=max_attempts,
                available_at=avail,
                lease_until=None,
                claim_version=0,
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
        max_poll_interval_seconds: float | None = None,
        lease_seconds: float = 30.0,
        handler_concurrency: int = 10,
        backoff: BackoffStrategy | None = None,
        clock: Clock = DEFAULT_CLOCK,
        metrics: Metrics = NOOP_METRICS,
    ) -> None:
        if batch_size < 1:
            raise ConfigurationError("batch_size must be >= 1")
        if not math.isfinite(poll_interval_seconds) or poll_interval_seconds <= 0:
            raise ConfigurationError("poll_interval_seconds must be > 0")
        effective_max_poll = (
            poll_interval_seconds if max_poll_interval_seconds is None else max_poll_interval_seconds
        )
        if not math.isfinite(effective_max_poll) or effective_max_poll < poll_interval_seconds:
            raise ConfigurationError("max_poll_interval_seconds must be finite and >= poll_interval_seconds")
        if not math.isfinite(lease_seconds) or lease_seconds <= 0:
            raise ConfigurationError("lease_seconds must be > 0")
        if handler_concurrency < 1:
            raise ConfigurationError("handler_concurrency must be >= 1")

        self._session_factory = session_factory
        self._name = name
        self._batch_size = batch_size
        self._poll_interval = poll_interval_seconds
        self._max_poll_interval = effective_max_poll
        self._lease_seconds = lease_seconds
        self._handler_concurrency = handler_concurrency
        self._backoff = (
            ExponentialBackoff(base_seconds=1.0, max_seconds=300.0) if backoff is None else backoff
        )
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

    async def _claim_batch(self) -> list[OutboxEvent]:
        now = self._clock.utc_now()
        lease_until = now + timedelta(seconds=self._lease_seconds)
        eligible = or_(
            and_(
                outbox_events_table.c.status == str(OutboxStatus.PENDING),
                outbox_events_table.c.available_at <= now,
            ),
            and_(
                outbox_events_table.c.status == str(OutboxStatus.PROCESSING),
                outbox_events_table.c.lease_until <= now,
            ),
        )

        # Phase 1: short DB transaction claims rows with a lease and commits BEFORE any external SMTP/HTTP I/O.
        async with session_scope(self._session_factory) as session:
            dialect = session.bind.dialect.name if session.bind is not None else ""
            if dialect == "postgresql":
                # Single-statement CTE collapses SELECT FOR UPDATE SKIP LOCKED + N updates into 1 round-trip.
                picked = for_update(
                    select(outbox_events_table.c.id)
                    .where(eligible)
                    .order_by(outbox_events_table.c.available_at.asc(), outbox_events_table.c.id.asc())
                    .limit(self._batch_size),
                    skip_locked=True,
                ).cte("picked")
                claim_stmt = (
                    update(outbox_events_table)
                    .where(outbox_events_table.c.id == picked.c.id)
                    .values(
                        status=str(OutboxStatus.PROCESSING),
                        lease_until=lease_until,
                        claim_version=outbox_events_table.c.claim_version + 1,
                    )
                    .returning(outbox_events_table)
                )
                rows = (await session.execute(claim_stmt)).mappings().all()
                ordered_rows = sorted(rows, key=lambda r: (r["available_at"], int(r["id"])))
                return [
                    OutboxEvent(
                        id=int(row["id"]),
                        topic=str(row["topic"]),
                        payload=json.loads(str(row["payload_json"])),
                        correlation_id=row["correlation_id"],
                        attempts=int(row["attempts"]),
                        max_attempts=int(row["max_attempts"]),
                        claim_version=int(row["claim_version"]),
                    )
                    for row in ordered_rows
                ]

            claimed: list[OutboxEvent] = []
            fallback_stmt = for_update(
                select(outbox_events_table)
                .where(eligible)
                .order_by(outbox_events_table.c.available_at.asc(), outbox_events_table.c.id.asc())
                .limit(self._batch_size),
                skip_locked=True,
            )
            rows = (await session.execute(fallback_stmt)).mappings().all()
            if not rows:
                return []

            for row in rows:
                event_id = int(row["id"])
                next_version = int(row["claim_version"]) + 1
                await session.execute(
                    update(outbox_events_table)
                    .where(outbox_events_table.c.id == event_id)
                    .values(
                        status=str(OutboxStatus.PROCESSING),
                        lease_until=lease_until,
                        claim_version=next_version,
                    )
                )
                claimed.append(
                    OutboxEvent(
                        id=event_id,
                        topic=str(row["topic"]),
                        payload=json.loads(str(row["payload_json"])),
                        correlation_id=row["correlation_id"],
                        attempts=int(row["attempts"]),
                        max_attempts=int(row["max_attempts"]),
                        claim_version=next_version,
                    )
                )
            return claimed

    async def _dispatch_one(
        self, event: OutboxEvent, sem: asyncio.Semaphore
    ) -> tuple[OutboxEvent, str | None]:
        async with sem:
            handler = self._handlers.get(event.topic)
            error_msg: str | None = None
            if handler is None:
                error_msg = f"No handler registered for topic {event.topic!r}"
            else:
                ctx = OperationContext.create(correlation_id=event.correlation_id, clock=self._clock)
                try:
                    # Phase 2: execute I/O outside any open DB transaction or row lock.
                    with use_context(ctx):
                        await handler(event)
                except Exception as exc:
                    error_msg = str(exc)
                    _logger.warning(
                        "Outbox event delivery failed",
                        extra={"event_id": event.id, "topic": event.topic, "attempt": event.attempts + 1},
                    )
            return event, error_msg

    async def _finalize_batch(self, outcomes: list[tuple[OutboxEvent, str | None]]) -> None:
        if not outcomes:
            return
        # Phase 3: finalize completed outcomes in ascending id order inside one short transaction.
        ordered = sorted(outcomes, key=lambda item: item[0].id)
        sent = [ev for ev, err in ordered if err is None]
        failed = [(ev, err) for ev, err in ordered if err is not None]
        now = self._clock.utc_now()

        async with session_scope(self._session_factory) as session:
            if len(sent) == 1:
                ev = sent[0]
                res = await session.execute(
                    update(outbox_events_table)
                    .where(
                        and_(
                            outbox_events_table.c.id == ev.id,
                            outbox_events_table.c.status == str(OutboxStatus.PROCESSING),
                            outbox_events_table.c.claim_version == ev.claim_version,
                        )
                    )
                    .values(
                        status=str(OutboxStatus.SENT),
                        lease_until=None,
                        sent_at=now,
                        last_error=None,
                    )
                )
                if (res.rowcount or 0) > 0:  # type: ignore[attr-defined]
                    self._metrics.increment("outbox_sent_total", tags={"topic": ev.topic})
            elif len(sent) > 1:
                sent_pairs = [(ev.id, ev.claim_version) for ev in sent]
                updated_rows = (
                    (
                        await session.execute(
                            update(outbox_events_table)
                            .where(
                                and_(
                                    outbox_events_table.c.status == str(OutboxStatus.PROCESSING),
                                    tuple_(outbox_events_table.c.id, outbox_events_table.c.claim_version).in_(
                                        sent_pairs
                                    ),
                                )
                            )
                            .values(
                                status=str(OutboxStatus.SENT),
                                lease_until=None,
                                sent_at=now,
                                last_error=None,
                            )
                            .returning(outbox_events_table.c.topic)
                        )
                    )
                    .mappings()
                    .all()
                )
                for row in updated_rows:
                    self._metrics.increment("outbox_sent_total", tags={"topic": str(row["topic"])})

            for event, error_msg in failed:
                base_where = and_(
                    outbox_events_table.c.id == event.id,
                    outbox_events_table.c.status == str(OutboxStatus.PROCESSING),
                    outbox_events_table.c.claim_version == event.claim_version,
                )
                next_attempt = event.attempts + 1
                if next_attempt >= event.max_attempts:
                    res = await session.execute(
                        update(outbox_events_table)
                        .where(base_where)
                        .values(
                            status=str(OutboxStatus.DEAD_LETTER),
                            lease_until=None,
                            attempts=next_attempt,
                            last_error=error_msg,
                        )
                    )
                    if (res.rowcount or 0) > 0:  # type: ignore[attr-defined]
                        self._metrics.increment("outbox_dead_letter_total", tags={"topic": event.topic})
                else:
                    delay = self._backoff.next_delay(next_attempt)
                    res = await session.execute(
                        update(outbox_events_table)
                        .where(base_where)
                        .values(
                            status=str(OutboxStatus.PENDING),
                            lease_until=None,
                            attempts=next_attempt,
                            available_at=now + timedelta(seconds=delay),
                            last_error=error_msg,
                        )
                    )
                    if (res.rowcount or 0) > 0:  # type: ignore[attr-defined]
                        self._metrics.increment("outbox_retried_total", tags={"topic": event.topic})

    async def cleanup_sent(
        self,
        *,
        older_than_seconds: float = 86_400.0,
        batch_size: int = 1000,
    ) -> int:
        """Delete up to batch_size SENT outbox events older than older_than_seconds."""
        if not math.isfinite(older_than_seconds) or older_than_seconds < 0:
            raise ConfigurationError(
                "older_than_seconds must be a finite number >= 0",
                details={"older_than_seconds": older_than_seconds},
            )
        if batch_size < 1:
            raise ConfigurationError("batch_size must be >= 1", details={"batch_size": batch_size})

        cutoff = self._clock.utc_now() - timedelta(seconds=older_than_seconds)
        stale_ids = (
            select(outbox_events_table.c.id)
            .where(
                and_(
                    outbox_events_table.c.status == str(OutboxStatus.SENT),
                    outbox_events_table.c.sent_at <= cutoff,
                )
            )
            .limit(batch_size)
        )
        async with session_scope(self._session_factory) as session:
            res = await session.execute(
                delete(outbox_events_table).where(outbox_events_table.c.id.in_(stale_ids))
            )
            return int(res.rowcount or 0)  # type: ignore[attr-defined]

    async def process_once(self) -> int:
        claimed = await self._claim_batch()
        if not claimed:
            return 0
        sem = asyncio.Semaphore(self._handler_concurrency)
        pending: set[asyncio.Task[tuple[OutboxEvent, str | None]]] = {
            asyncio.create_task(self._dispatch_one(event, sem)) for event in claimed
        }
        ready: list[tuple[OutboxEvent, str | None]] = []
        try:
            while pending:
                # Batch completed outcomes in chunks of 10 (or on drain) to cut DB finalization round-trips.
                done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                ready.extend(task.result() for task in done)
                if len(ready) >= 10 or not pending:
                    batch = ready
                    ready = []
                    await self._finalize_batch(batch)
        except BaseException:
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            raise
        return len(claimed)

    async def _run_loop(self) -> None:
        current_interval = self._poll_interval
        while not self._stop_event.is_set():
            try:
                count = await self.process_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                _logger.exception("Outbox relay poll cycle failed")
                count = 0

            if count > 0:
                current_interval = self._poll_interval
                # Drain immediately when a full batch was processed; otherwise sleep base poll_interval.
                if count >= self._batch_size:
                    await asyncio.sleep(0)
                    continue
            try:
                async with asyncio.timeout(current_interval):
                    await self._stop_event.wait()
            except TimeoutError:
                pass
            if count == 0:
                current_interval = min(self._max_poll_interval, current_interval * 2.0)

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
