from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum

#to freeze health details so shared metadata 
#cant be mutatated concurrently across observers
from types import MappingProxyType
from typing import Any, Protocol, runtime_checkable

from .errors import ConfigurationError


class HealthStatus(StrEnum):
    #component is operating normally and ready to serve requests
    HEALTHY = "HEALTHY"
    #component is functional but impaired
    DEGRADED = "DEGRADED"
    #component is not functional and cannot serve requests
    UNHEALTHY = "UNHEALTHY"

@dataclass(frozen = True, slots = True)
class HealthReport:
    #to identify which specific dependency degraded 
    name: str
    status: HealthStatus
    details: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        #setattr is required because frozen=True blocks normal attribute assignment
        # inside __post_init__ so copying + freezing will protect report if caller
        # last mutates the dict they passed in
        object.__setattr__(self, "details", MappingProxyType(dict(self.details)))

#runtime checkable so that lifecycle mananger can catch miswired comps early rather than at shutdown
@runtime_checkable
class Lifecycle(Protocol):
    @property
    def name(self) -> str: ...
    async def start(self) -> None: ...
    async def stop(self) -> None: ...
    async def health_check(self) -> HealthReport: ...

#coordinates startup, rollback, reverse order shutdown
#and health aggregation across all stateful systems
class LifecycleManager:
    def __init__(self, components: Sequence[Lifecycle] = ()) -> None:
        #_components is declared startup order
        #_started tracks what opened
        self._components: list[Lifecycle] = []
        self._started: list[Lifecycle] = []
        #route constructor args through register() so dupe name validation runs consistently
        for component in components:
            self.register(component)

    def register(self, component: Lifecycle) -> None:
        #gotta reject dupe names upfront so health__check_all doesnt overwrites one comp with another
        if any(existing.name == component.name for existing in self._components):
            raise ConfigurationError(
                f"Lifecycle component {component.name!r} is already registered", details={"component": component.name}
            )
        self._components.append(component)

    async def start_all(self) -> None:
        for component in self._components:
            #makes repeat start_all() calls idempotent so partial retries dont double open pools
            if component in self._started:
                continue
            try:
                await component.start()
            except Exception:
                #roll back to already started resources in reverse order so booot failure doesnt leak open connections
                await self.stop_all()
                raise
            self._started.append(component)

    async def stop_all(self) -> None:
        errors: list[Exception] = [] 
        #stop in reverse order like LIFO
        while self._started:
            component = self._started.pop()
            try: 
                await component.stop()
            except Exception as exc:
                #collect errors, not raising to allow graceful shutdown
                errors.append(exc)
        if errors:
            raise ExceptionGroup("One or more lifecycle components failed to stop", errors)

    async def health_check_all(self) -> dict[str, HealthReport]:
        #snapshot the current list so conc registrations cant shift indices while gather() is awaiting
        components = list(self._components)
        #return_exceptions = True prevents one crashing probe from aborting visiblity into other deps
        results =  await asyncio.gather(
            *(component.health_check() for component in components),
            return_exceptions=True,
        )
        reports: dict[str, HealthReport] = {}
        for component, result in zip(components, results, strict=True):
            if isinstance(result, BaseException):
                if not isinstance(result, Exception):
                    raise result
                reports[component.name] = HealthReport(
                    name=component.name, status=HealthStatus.UNHEALTHY, details={"error": str(result)},
                )
            else:
                reports[component.name] = result
        return reports

__all__ = ["HealthReport", "HealthStatus", "Lifecycle", "LifecycleManager"]

