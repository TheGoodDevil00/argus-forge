from __future__ import annotations

import asyncio
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum

# to freeze health details so shared metadata
# cant be mutatated concurrently across observers
from types import MappingProxyType
from typing import Any, Protocol, runtime_checkable

from .errors import ConfigurationError


class HealthStatus(StrEnum):
    # component is operating normally and ready to serve requests
    HEALTHY = "HEALTHY"
    # component is functional but impaired
    DEGRADED = "DEGRADED"
    # component is not functional and cannot serve requests
    UNHEALTHY = "UNHEALTHY"


@dataclass(frozen=True, slots=True)
class HealthReport:
    # to identify which specific dependency degraded
    name: str
    status: HealthStatus
    details: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        # setattr is required because frozen=True blocks normal attribute assignment
        # inside __post_init__ so copying + freezing will protect report if caller
        # last mutates the dict they passed in
        object.__setattr__(self, "details", MappingProxyType(dict(self.details)))


# runtime checkable so that lifecycle mananger can catch miswired comps early rather than at shutdown
@runtime_checkable
class Lifecycle(Protocol):
    @property
    def name(self) -> str: ...
    async def start(self) -> None: ...
    async def stop(self) -> None: ...
    async def health_check(self) -> HealthReport: ...


# coordinates startup, rollback, reverse order shutdown
# and health aggregation across all stateful systems
class LifecycleManager:
    def __init__(
        self,
        components: Sequence[Lifecycle] = (),
        *,
        stop_timeout_seconds: float | None = 30.0,
        health_timeout_seconds: float | None = 5.0,
    ) -> None:
        if stop_timeout_seconds is not None and (
            not math.isfinite(stop_timeout_seconds) or stop_timeout_seconds <= 0
        ):
            raise ConfigurationError("stop_timeout_seconds must be a finite number > 0")
        if health_timeout_seconds is not None and (
            not math.isfinite(health_timeout_seconds) or health_timeout_seconds <= 0
        ):
            raise ConfigurationError("health_timeout_seconds must be a finite number > 0")
        # _components is declared startup order
        # _started tracks what opened
        self._components: list[Lifecycle] = []
        self._started: list[Lifecycle] = []
        self._stop_timeout = stop_timeout_seconds
        self._health_timeout = health_timeout_seconds
        # route constructor args through register() so dupe name validation runs consistently
        for component in components:
            self.register(component)

    def register(self, component: Lifecycle) -> None:
        # Reject duplicate names upfront so health_check_all() never overwrites one component with another.
        if any(existing.name == component.name for existing in self._components):
            raise ConfigurationError(
                f"Lifecycle component {component.name!r} is already registered",
                details={"component": component.name},
            )
        self._components.append(component)

    async def start_all(self) -> None:
        for component in self._components:
            # makes repeat start_all() calls idempotent so partial retries dont double open pools
            if component in self._started:
                continue
            try:
                await component.start()
            # Catch BaseException so asyncio.CancelledError during startup still triggers LIFO rollback.
            except BaseException as exc:
                # Roll back already-started resources in reverse order without masking the root startup error.
                try:
                    await asyncio.shield(self.stop_all())
                except Exception as rollback_exc:
                    exc.add_note(f"Rollback error during stop_all: {rollback_exc}")
                raise
            self._started.append(component)

    async def stop_all(self) -> None:
        errors: list[Exception] = []
        # stop in reverse order like LIFO
        while self._started:
            component = self._started.pop()
            try:
                async with asyncio.timeout(self._stop_timeout):
                    await component.stop()
            except Exception as exc:
                # collect errors, not raising to allow graceful shutdown
                errors.append(exc)
        if errors:
            raise ExceptionGroup("One or more lifecycle components failed to stop", errors)

    async def _run_health_check(self, component: Lifecycle) -> HealthReport:
        async with asyncio.timeout(self._health_timeout):
            return await component.health_check()

    async def health_check_all(self) -> dict[str, HealthReport]:
        # snapshot the current list so conc registrations cant shift indices while gather() is awaiting
        components = list(self._components)
        # return_exceptions=True prevents one crashing probe from aborting visibility into other deps
        results = await asyncio.gather(
            *(self._run_health_check(component) for component in components),
            return_exceptions=True,
        )
        reports: dict[str, HealthReport] = {}
        for component, result in zip(components, results, strict=True):
            if isinstance(result, BaseException):
                if not isinstance(result, Exception):
                    raise result
                reports[component.name] = HealthReport(
                    name=component.name,
                    status=HealthStatus.UNHEALTHY,
                    details={"error": str(result)},
                )
            else:
                reports[component.name] = result
        return reports


__all__ = ["HealthReport", "HealthStatus", "Lifecycle", "LifecycleManager"]
