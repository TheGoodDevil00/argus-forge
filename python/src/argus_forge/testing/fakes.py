# Deterministic test doubles for Clock, Metrics, and MailTransport.
from __future__ import annotations

import asyncio
import heapq
from collections import deque
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from argus_forge.core.context import OperationContext
from argus_forge.core.metrics import Tags
from argus_forge.mail.message import EmailMessageData


class FakeClock:
    def __init__(
        self,
        *,
        monotonic_start: float = 0.0,
        utc_start: datetime | None = None,
        manual_advance: bool = False,
    ) -> None:
        self._monotonic = monotonic_start
        self._utc = utc_start or datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)
        self._manual_advance = manual_advance
        self._waiter_seq = 0
        self._waiters: list[tuple[float, int, asyncio.Future[None]]] = []
        self.sleep_history: list[float] = []

    @property
    def supports_virtual_timers(self) -> bool:
        return self._manual_advance

    def monotonic(self) -> float:
        return self._monotonic

    def utc_now(self) -> datetime:
        return self._utc

    def advance(self, seconds: float) -> None:
        self._monotonic += seconds
        self._utc += timedelta(seconds=seconds)
        while self._waiters and self._waiters[0][0] <= self._monotonic:
            _, _, fut = heapq.heappop(self._waiters)
            if not fut.done():
                fut.set_result(None)

    async def sleep(self, seconds: float) -> None:
        self.sleep_history.append(seconds)
        if not self._manual_advance:
            if seconds > 0:
                self.advance(seconds)
            await asyncio.sleep(0)
            return

        if seconds <= 0:
            await asyncio.sleep(0)
            return

        loop = asyncio.get_running_loop()
        fut: asyncio.Future[None] = loop.create_future()
        self._waiter_seq += 1
        heapq.heappush(self._waiters, (self._monotonic + seconds, self._waiter_seq, fut))
        await fut


@dataclass(slots=True)
class FakeMetrics:
    counters: list[tuple[str, float, dict[str, str]]] = field(default_factory=list)
    gauges: list[tuple[str, float, dict[str, str]]] = field(default_factory=list)
    observations: list[tuple[str, float, dict[str, str]]] = field(default_factory=list)

    def increment(self, name: str, value: float = 1.0, *, tags: Tags | None = None) -> None:
        self.counters.append((name, value, dict(tags) if tags else {}))

    def gauge(self, name: str, value: float, *, tags: Tags | None = None) -> None:
        self.gauges.append((name, value, dict(tags) if tags else {}))

    def observe(self, name: str, value: float, *, tags: Tags | None = None) -> None:
        self.observations.append((name, value, dict(tags) if tags else {}))


class FakeMailTransport:
    def __init__(self) -> None:
        self.sent_messages: list[EmailMessageData] = []
        self._scripted_errors: deque[Exception] = deque()

    def fail_next(self, exc: Exception) -> None:
        self._scripted_errors.append(exc)

    async def send(
        self,
        message: EmailMessageData,
        *,
        context: OperationContext | None = None,
    ) -> str:
        if self._scripted_errors:
            raise self._scripted_errors.popleft()
        self.sent_messages.append(message)
        return f"250 OK fake-msg-{len(self.sent_messages)}"


__all__ = [
    "FakeClock",
    "FakeMailTransport",
    "FakeMetrics",
]
