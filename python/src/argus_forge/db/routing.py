# Primary/replica read-write routing with lag awareness, live health probing, and bounded primary stickiness.
from __future__ import annotations

import asyncio
import math
from collections import OrderedDict
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.errors import ConfigurationError
from argus_forge.core.metrics import NOOP_METRICS, Metrics

from .session import IsolationLevel, session_scope


@dataclass(slots=True)
class ReplicaEndpoint:
    name: str
    session_factory: async_sessionmaker[AsyncSession]
    weight: int = 1
    lag_seconds: float = 0.0
    healthy: bool = True
    availability_zone: str | None = None

    def __post_init__(self) -> None:
        if not self.name:
            raise ConfigurationError("Replica name must be non-empty")
        if self.weight < 1:
            raise ConfigurationError("Replica weight must be >= 1", details={"weight": self.weight})
        if not math.isfinite(self.lag_seconds) or self.lag_seconds < 0:
            raise ConfigurationError(
                "Replica lag_seconds must be >= 0", details={"lag_seconds": self.lag_seconds}
            )
        if self.availability_zone is not None:
            self.availability_zone = self.availability_zone.strip() or None


class ReadWriteRouter:
    def __init__(
        self,
        primary: async_sessionmaker[AsyncSession],
        replicas: Sequence[ReplicaEndpoint] = (),
        *,
        max_replica_lag_seconds: float = 2.0,
        sticky_primary_seconds: float = 2.0,
        max_sticky_keys: int = 10_000,
        probe_timeout_seconds: float = 2.0,
        local_availability_zone: str | None = None,
        clock: Clock = DEFAULT_CLOCK,
        metrics: Metrics = NOOP_METRICS,
    ) -> None:
        if not math.isfinite(max_replica_lag_seconds) or max_replica_lag_seconds < 0:
            raise ConfigurationError("max_replica_lag_seconds must be >= 0")
        if not math.isfinite(sticky_primary_seconds) or sticky_primary_seconds < 0:
            raise ConfigurationError("sticky_primary_seconds must be >= 0")
        if max_sticky_keys < 1:
            raise ConfigurationError("max_sticky_keys must be >= 1")
        if not math.isfinite(probe_timeout_seconds) or probe_timeout_seconds <= 0:
            raise ConfigurationError("probe_timeout_seconds must be a finite number > 0")

        self._primary = primary
        self._replicas = list(replicas)
        self._max_lag = max_replica_lag_seconds
        self._sticky_window = sticky_primary_seconds
        self._max_sticky_keys = max_sticky_keys
        self._probe_timeout_seconds = probe_timeout_seconds
        self._local_az = (local_availability_zone or "").strip() or None
        self._clock = clock
        self._metrics = metrics
        self._rr_cursor = 0
        # OrderedDict bounds sticky primary tracking with O(1) LRU eviction + TTL expiration.
        self._recent_writes: OrderedDict[str, float] = OrderedDict()

    def mark_write(self, sticky_key: str) -> None:
        if not sticky_key or self._sticky_window <= 0:
            return
        now = self._clock.monotonic()
        self._recent_writes[sticky_key] = now + self._sticky_window
        self._recent_writes.move_to_end(sticky_key)
        if len(self._recent_writes) > self._max_sticky_keys:
            # Drop expired entries first before LRU-evicting live keys.
            expired = [k for k, deadline in self._recent_writes.items() if deadline <= now]
            for ek in expired:
                self._recent_writes.pop(ek, None)
            while len(self._recent_writes) > self._max_sticky_keys:
                self._recent_writes.popitem(last=False)

    def _is_sticky_primary(self, sticky_key: str | None) -> bool:
        if not sticky_key:
            return False
        until = self._recent_writes.get(sticky_key)
        if until is None:
            return False
        if self._clock.monotonic() >= until:
            self._recent_writes.pop(sticky_key, None)
            return False
        self._recent_writes.move_to_end(sticky_key)
        return True

    async def probe_replicas(
        self,
        *,
        lag_probe: Callable[[AsyncSession], Awaitable[float]] | None = None,
    ) -> dict[str, bool]:
        status: dict[str, bool] = {}
        for replica in self._replicas:
            try:
                async with asyncio.timeout(self._probe_timeout_seconds):
                    async with replica.session_factory() as session:
                        if lag_probe is not None:
                            replica.lag_seconds = max(0.0, await lag_probe(session))
                        else:
                            await session.execute(text("SELECT 1"))
                replica.healthy = True
            except Exception:
                replica.healthy = False
            status[replica.name] = replica.healthy
        return status

    def select_read_factory(
        self,
        *,
        sticky_key: str | None = None,
    ) -> tuple[str, async_sessionmaker[AsyncSession]]:
        if self._is_sticky_primary(sticky_key):
            self._metrics.increment("db_route_total", tags={"target": "primary", "reason": "sticky"})
            return "primary", self._primary

        local_eligible: list[ReplicaEndpoint] = []
        remote_eligible: list[ReplicaEndpoint] = []
        for replica in self._replicas:
            if replica.healthy and replica.lag_seconds <= self._max_lag:
                if self._local_az is not None and replica.availability_zone == self._local_az:
                    local_eligible.extend([replica] * replica.weight)
                else:
                    remote_eligible.extend([replica] * replica.weight)

        eligible = local_eligible if local_eligible else remote_eligible
        if not eligible:
            # Fall back cleanly to primary if all replicas are unhealthy or lagging behind SLA.
            self._metrics.increment("db_route_total", tags={"target": "primary", "reason": "fallback"})
            return "primary", self._primary

        chosen = eligible[self._rr_cursor % len(eligible)]
        self._rr_cursor = (self._rr_cursor + 1) % len(eligible)
        self._metrics.increment("db_route_total", tags={"target": chosen.name, "reason": "replica"})
        return chosen.name, chosen.session_factory

    @asynccontextmanager
    async def write_session(
        self,
        *,
        isolation_level: IsolationLevel | None = None,
        sticky_key: str | None = None,
    ) -> AsyncIterator[AsyncSession]:
        self._metrics.increment("db_route_total", tags={"target": "primary", "reason": "write"})
        async with session_scope(self._primary, isolation_level=isolation_level, read_only=False) as session:
            yield session
        # Record stickiness only after clean commit so subsequent reads see the committed write.
        if sticky_key:
            self.mark_write(sticky_key)

    @asynccontextmanager
    async def read_session(
        self,
        *,
        sticky_key: str | None = None,
        isolation_level: IsolationLevel | None = None,
    ) -> AsyncIterator[AsyncSession]:
        _, factory = self.select_read_factory(sticky_key=sticky_key)
        async with session_scope(factory, isolation_level=isolation_level, read_only=True) as session:
            yield session


__all__ = [
    "ReadWriteRouter",
    "ReplicaEndpoint",
]
