from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from typing import Protocol, runtime_checkable

from .clock import DEFAULT_CLOCK, Clock

Tags = Mapping[str, str]

@runtime_checkable
class Metrics(Protocol):
    #monotonically increasing totals(reqs, retries, failed emails) used 
    #to compute rates like errors/sec
    def increment(
        self,
        name: str, 
        value: float = 1.0,
        *, 
        tags: Tags | None = None) -> None: ...
    def gauge(
        self,
        name: str,
        value: float,
        *,
        tags: Tags | None = None) -> None: ...
    def observe(
        self,
        name: str,
        value: float,
        *,
        tags: Tags | None = None) -> None: ...

#zero overhead default so library components can stay instrumented 
#even when no metrics backend is wired up
class NoopMetrics:
    def increment(self, name: str, value: float = 1.0, *, tags: Tags | None = None) -> None: 
        return None
    def gauge(self, name: str, value: float, *, tags: Tags | None = None) -> None:
        return None
    def observe(self, name: str, value: float, *, tags: Tags | None = None) -> None:
        return None

NOOP_METRICS: Metrics = NoopMetrics()

@contextmanager
def measure_duration(
    metrics: Metrics,
    name: str,
    *,
    tags: Tags | None = None,
    clock: Clock = DEFAULT_CLOCK,
) -> Iterator[None]:
    start = clock.monotonic()
    try:
        yield
    finally:
        #record in finally because failing calls are usually the slowest
        #omitting erros from latency histograms would hide outages from p99 dashboards
        elapsed = max(0.0, clock.monotonic() - start)
        metrics.observe(name, elapsed, tags=tags)

__all__ = [
    "Metrics",
    "NOOP_METRICS",
    "NoopMetrics",
    "Tags",
    "measure_duration",
]
