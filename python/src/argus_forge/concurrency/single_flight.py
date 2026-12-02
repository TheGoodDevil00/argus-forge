# Coalesces concurrent identical work by key so cache stampedes / duplicate lookups execute once.
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Generic, TypeVar

from argus_forge.core.context import OperationContext, get_current_context, use_context
from argus_forge.core.errors import ConfigurationError
from argus_forge.core.metrics import NOOP_METRICS, Metrics

T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class SingleFlightResult(Generic[T]):
    value: T
    # True when multiple concurrent callers shared one underlying execution.
    shared: bool


@dataclass(slots=True)
class _Flight(Generic[T]):
    task: asyncio.Task[T]
    waiters: int = 0
    # Tracks whether more than one caller joined so shared=True reflects real coalescing.
    total_callers: int = 0


class SingleFlight:
    def __init__(self, *, name: str = "single_flight", metrics: Metrics = NOOP_METRICS) -> None:
        self._name = name
        self._metrics = metrics
        self._flights: dict[str, _Flight[Any]] = {}

    @property
    def in_flight_keys(self) -> int:
        return len(self._flights)

    async def call_detailed(
        self,
        key: str,
        fn: Callable[[], Awaitable[T]],
    ) -> SingleFlightResult[T]:
        if not key:
            raise ConfigurationError("SingleFlight key must be non-empty")

        existing: _Flight[T] | None = self._flights.get(key)
        if existing is None:
            caller_ctx = get_current_context()
            # Isolate leader execution from Caller 1's short deadline/cancellation so Follower 2 is not poisoned.
            leader_ctx = (
                OperationContext.create(correlation_id=caller_ctx.correlation_id)
                if caller_ctx is not None
                else None
            )

            async def _run_leader() -> T:
                try:
                    if leader_ctx is not None:
                        with use_context(leader_ctx):
                            return await fn()
                    return await fn()
                finally:
                    # Evict key immediately upon leader completion so future calls never join a finished flight.
                    if self._flights.get(key) is flight:
                        self._flights.pop(key, None)

            task: asyncio.Task[T] = asyncio.create_task(_run_leader(), name=f"{self._name}:{key}")
            flight: _Flight[T] = _Flight(task=task)
            self._flights[key] = flight
            self._metrics.increment("single_flight_leaders_total", tags={"group": self._name})
        else:
            flight = existing
            self._metrics.increment("single_flight_coalesced_total", tags={"group": self._name})

        flight.waiters += 1
        flight.total_callers += 1
        try:
            # asyncio.shield protects the shared leader task if just one follower cancels its own request.
            value = await asyncio.shield(flight.task)
            return SingleFlightResult(value=value, shared=flight.total_callers > 1)
        finally:
            flight.waiters -= 1
            if flight.waiters == 0:
                if self._flights.get(key) is flight:
                    self._flights.pop(key, None)
                # If every single caller abandoned the flight, cancel the orphaned task to save downstream I/O.
                if not flight.task.done():
                    flight.task.cancel()
                    await asyncio.gather(flight.task, return_exceptions=True)

    async def call(self, key: str, fn: Callable[[], Awaitable[T]]) -> T:
        result = await self.call_detailed(key, fn)
        return result.value


__all__ = [
    "SingleFlight",
    "SingleFlightResult",
]
