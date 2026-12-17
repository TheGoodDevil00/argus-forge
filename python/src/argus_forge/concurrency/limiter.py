from __future__ import annotations

import asyncio
import math
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any, TypeVar

from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.context import OperationContext, get_current_context
from argus_forge.core.errors import (
    BackpressureError,
    ConfigurationError,
    OperationCanceledError,
    OperationTimeoutError,
)
from argus_forge.core.metrics import NOOP_METRICS, Metrics

T = TypeVar("T")


# isolating concurrency per downstream dep with bounded wait time and metrics
class ConcurrencyLimiter:
    def __init__(
        self,
        max_concurrency: int,
        *,
        name: str = "default",
        # None waits until a slot opens (or OperationContext expires); 0.0 would shed immediately when full
        wait_timeout_seconds: float | None = None,
        clock: Clock = DEFAULT_CLOCK,
        metrics: Metrics = NOOP_METRICS,
    ) -> None:
        if max_concurrency < 1:
            raise ConfigurationError(
                "max_concurrency must be >= 1",
                details={"max_concurrency": max_concurrency},
            )
        if wait_timeout_seconds is not None and (
            not math.isfinite(wait_timeout_seconds) or wait_timeout_seconds < 0
        ):
            raise ConfigurationError(
                "wait_timeout_seconds must be a finite number >= 0",
                details={"wait_timeout_seconds": wait_timeout_seconds},
            )
        self._name = name
        self._max_concurrency = max_concurrency
        self._wait_timeout_seconds = wait_timeout_seconds
        self._clock = clock
        self._metrics = metrics
        self._semaphore = asyncio.Semaphore(max_concurrency)
        self._in_flight = 0

    @property
    def name(self) -> str:
        return self._name

    @property
    def max_concurrency(self) -> int:
        return self._max_concurrency

    @property
    def wait_timeout_seconds(self) -> float | None:
        return self._wait_timeout_seconds

    @property
    def in_flight(self) -> int:
        return self._in_flight

    @property
    def available(self) -> int:
        # clamped at 0 so transient gauge reads never report negative capacity
        return max(0, self._max_concurrency - self._in_flight)

    async def _acquire_permit(self, *, ctx: OperationContext | None) -> None:
        # fast path when capacity is available, acquire immediately without spawning extra waiter tasks
        if not self._semaphore.locked():
            await self._semaphore.acquire()
            return

        effective_wait = self._wait_timeout_seconds
        if ctx is not None:
            remaining = ctx.remaining_seconds(clock=self._clock)
            if remaining is not None:
                # Never wait longer than the caller's remaining end-to-end request deadline.
                effective_wait = remaining if effective_wait is None else min(effective_wait, remaining)

        # shed load right away instead of racing asyncio.timeout(0.0) when 0 wait budget remains
        if effective_wait is not None and effective_wait <= 0:
            self._metrics.increment("limiter_rejected_total", tags={"limiter": self._name})
            raise BackpressureError(
                f"Concurrency limit reached for {self._name!r}",
                details={"limiter": self._name, "max_concurrency": self._max_concurrency},
            )

        acquired = False
        acquire_task = asyncio.create_task(self._semaphore.acquire())
        cancel_task = asyncio.create_task(ctx.wait_canceled()) if ctx is not None else None
        wait_set: set[asyncio.Task[Any]] = {acquire_task}
        if cancel_task is not None:
            wait_set.add(cancel_task)
        timer = asyncio.timeout(effective_wait)
        try:
            async with timer:
                await asyncio.wait(wait_set, return_when=asyncio.FIRST_COMPLETED)
            if acquire_task.done() and not acquire_task.cancelled() and acquire_task.exception() is None:
                acquired = True
                return
            if cancel_task is not None and cancel_task.done():
                raise OperationCanceledError(
                    "Operation canceled while waiting for concurrency slot",
                    details={
                        "limiter": self._name,
                        "correlation_id": ctx.correlation_id if ctx is not None else None,
                    },
                )
        except TimeoutError as exc:
            if timer.expired():
                self._metrics.increment("limiter_rejected_total", tags={"limiter": self._name})
                if ctx is not None and ctx.is_expired(clock=self._clock):
                    raise OperationTimeoutError(
                        "Operation deadline expired while waiting for concurrency slot",
                        details={"limiter": self._name, "correlation_id": ctx.correlation_id},
                    ) from exc
                raise BackpressureError(
                    f"Timed out waiting for concurrency slot on {self._name!r}",
                    details={"limiter": self._name, "max_concurrency": self._max_concurrency},
                ) from exc
            raise
        finally:
            for task in wait_set:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*wait_set, return_exceptions=True)
            # critical race guard: if acquire_task took a permit on the exact tick timeout/cancel fired
            # release it immediately so bulkhead capacity never leaks permanently
            if (
                not acquired
                and acquire_task.done()
                and not acquire_task.cancelled()
                and acquire_task.exception() is None
            ):
                self._semaphore.release()

    @asynccontextmanager
    async def acquire(self, *, context: OperationContext | None = None) -> AsyncIterator[None]:
        ctx = get_current_context() if context is None else context
        if ctx is not None:
            # fail fast before joining semaphore queue if already canceled or expired
            ctx.check_active(clock=self._clock)

        await self._acquire_permit(ctx=ctx)
        self._in_flight += 1
        self._metrics.gauge("limiter_in_flight", float(self._in_flight), tags={"limiter": self._name})
        try:
            yield
        finally:
            # always release permit and decrement gauge even if the guarded coroutine raises or gets cancelled
            self._in_flight -= 1
            self._metrics.gauge("limiter_in_flight", float(self._in_flight), tags={"limiter": self._name})
            self._semaphore.release()

    async def run(
        self,
        fn: Callable[[], Awaitable[T]],
        *,
        context: OperationContext | None = None,
    ) -> T:
        async with self.acquire(context=context):
            return await fn()


# central registry managing isolated bulkheads per dep like postgres, smtp, webhook
class BulkheadRegistry:
    def __init__(
        self,
        *,
        clock: Clock = DEFAULT_CLOCK,
        metrics: Metrics = NOOP_METRICS,
    ) -> None:
        self._clock = clock
        self._metrics = metrics
        self._limiters: dict[str, ConcurrencyLimiter] = {}

    def get_or_create(
        self,
        name: str,
        *,
        max_concurrency: int,
        wait_timeout_seconds: float | None = None,
    ) -> ConcurrencyLimiter:
        existing = self._limiters.get(name)
        if existing is not None:
            # fails fast if 2 modules declare different limits for the same dep name
            if (
                existing.max_concurrency != max_concurrency
                or existing.wait_timeout_seconds != wait_timeout_seconds
            ):
                raise ConfigurationError(
                    f"Bulkhead {name!r} already registered with different settings",
                    details={
                        "name": name,
                        "requested_max_concurrency": max_concurrency,
                        "existing_max_concurrency": existing.max_concurrency,
                        "requested_wait_timeout_seconds": wait_timeout_seconds,
                        "existing_wait_timeout_seconds": existing.wait_timeout_seconds,
                    },
                )
            return existing
        limiter = ConcurrencyLimiter(
            max_concurrency,
            name=name,
            wait_timeout_seconds=wait_timeout_seconds,
            clock=self._clock,
            metrics=self._metrics,
        )
        self._limiters[name] = limiter
        return limiter

    def snapshot(self) -> dict[str, dict[str, int]]:
        # exposes live saturation across all bulkheads for /health or debug endpoints
        return {
            name: {
                "max_concurrency": limiter.max_concurrency,
                "in_flight": limiter.in_flight,
                "available": limiter.available,
            }
            for name, limiter in self._limiters.items()
        }


__all__ = [
    "BulkheadRegistry",
    "ConcurrencyLimiter",
]
