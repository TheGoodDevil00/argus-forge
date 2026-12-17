# Defers annotation evaluation so generic TypeVars and Lifecycle types stay clean at import time.
from __future__ import annotations

import asyncio
import math
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, TypeVar

from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.context import OperationContext, get_current_context, use_context
from argus_forge.core.errors import (
    BackpressureError,
    ConfigurationError,
    OperationCanceledError,
    OperationTimeoutError,
)
from argus_forge.core.lifecycle import HealthReport, HealthStatus
from argus_forge.core.logging import get_logger
from argus_forge.core.metrics import NOOP_METRICS, Metrics

T = TypeVar("T")
_logger = get_logger(__name__)

# Unique sentinel object lets workers distinguish a shutdown signal from any legitimate queued payload.
_STOP = object()


@dataclass(slots=True)
class _WorkItem:
    fn: Callable[[], Awaitable[Any]]
    context: OperationContext | None
    future: asyncio.Future[Any] | None
    # Prevents a queued item from running if enqueue timed out/canceled on the exact tick put() succeeded.
    aborted: bool = False


class WorkerPool:
    def __init__(
        self,
        *,
        worker_count: int = 4,
        max_queue_size: int = 100,
        name: str = "worker_pool",
        # 0.0 sheds load immediately when full; > 0 waits briefly for queue space; None waits until deadline.
        enqueue_timeout_seconds: float | None = 0.0,
        # Bounds how long graceful shutdown waits for queued jobs before forcibly cancelling workers.
        drain_timeout_seconds: float | None = 30.0,
        clock: Clock = DEFAULT_CLOCK,
        metrics: Metrics = NOOP_METRICS,
    ) -> None:
        if worker_count < 1:
            raise ConfigurationError(
                "worker_count must be >= 1",
                details={"worker_count": worker_count},
            )
        if max_queue_size < 1:
            raise ConfigurationError(
                "max_queue_size must be >= 1",
                details={"max_queue_size": max_queue_size},
            )
        if enqueue_timeout_seconds is not None and (
            not math.isfinite(enqueue_timeout_seconds) or enqueue_timeout_seconds < 0
        ):
            raise ConfigurationError(
                "enqueue_timeout_seconds must be a finite number >= 0",
                details={"enqueue_timeout_seconds": enqueue_timeout_seconds},
            )
        if drain_timeout_seconds is not None and (
            not math.isfinite(drain_timeout_seconds) or drain_timeout_seconds < 0
        ):
            raise ConfigurationError(
                "drain_timeout_seconds must be a finite number >= 0",
                details={"drain_timeout_seconds": drain_timeout_seconds},
            )

        self._name = name
        self._worker_count = worker_count
        self._max_queue_size = max_queue_size
        self._enqueue_timeout_seconds = enqueue_timeout_seconds
        self._drain_timeout_seconds = drain_timeout_seconds
        self._clock = clock
        self._metrics = metrics

        # Created inside start() rather than __init__ so constructing pool outside a running event loop is safe.
        self._queue: asyncio.Queue[_WorkItem | object] | None = None
        self._workers: list[asyncio.Task[None]] = []
        self._stop_lock = asyncio.Lock()
        self._running = False
        self._accepting = False
        self._active_workers = 0

    @property
    def name(self) -> str:
        return self._name

    @property
    def is_running(self) -> bool:
        return self._running

    @property
    def queue_depth(self) -> int:
        return 0 if self._queue is None else self._queue.qsize()

    @property
    def active_workers(self) -> int:
        return self._active_workers

    async def start(self) -> None:
        # Idempotent start prevents spawning duplicate worker sets if start() is called twice.
        if self._running:
            return
        self._queue = asyncio.Queue(maxsize=self._max_queue_size)
        self._accepting = True
        self._running = True
        self._workers = [
            asyncio.create_task(self._worker_loop(), name=f"{self._name}-worker-{idx}")
            for idx in range(self._worker_count)
        ]

    async def _enqueue_item(self, item: _WorkItem) -> None:
        if not self._running or not self._accepting or self._queue is None:
            self._metrics.increment("worker_pool_rejected_total", tags={"pool": self._name})
            raise BackpressureError(
                f"Worker pool {self._name!r} is not accepting work",
                details={"pool": self._name},
            )

        ctx = item.context
        if ctx is not None:
            ctx.check_active(clock=self._clock)

        # Fast path avoids allocating waiter tasks whenever the bounded queue has spare room.
        if not self._queue.full():
            self._queue.put_nowait(item)
            self._metrics.gauge(
                "worker_pool_queue_depth", float(self._queue.qsize()), tags={"pool": self._name}
            )
            return

        effective_wait = self._enqueue_timeout_seconds
        if ctx is not None:
            remaining = ctx.remaining_seconds(clock=self._clock)
            if remaining is not None:
                effective_wait = remaining if effective_wait is None else min(effective_wait, remaining)

        if effective_wait is not None and effective_wait <= 0:
            self._metrics.increment("worker_pool_rejected_total", tags={"pool": self._name})
            raise BackpressureError(
                f"Worker pool {self._name!r} queue is full",
                details={"pool": self._name, "max_queue_size": self._max_queue_size},
            )

        enqueued = False
        put_task = asyncio.create_task(self._queue.put(item))
        cancel_task = asyncio.create_task(ctx.wait_canceled()) if ctx is not None else None
        wait_set: set[asyncio.Task[Any]] = {put_task}
        if cancel_task is not None:
            wait_set.add(cancel_task)

        timer = asyncio.timeout(effective_wait)
        try:
            async with timer:
                await asyncio.wait(wait_set, return_when=asyncio.FIRST_COMPLETED)
            if put_task.done() and not put_task.cancelled() and put_task.exception() is None:
                enqueued = True
                self._metrics.gauge(
                    "worker_pool_queue_depth", float(self._queue.qsize()), tags={"pool": self._name}
                )
                return
            if cancel_task is not None and cancel_task.done():
                raise OperationCanceledError(
                    "Operation canceled while waiting to enqueue job",
                    details={
                        "pool": self._name,
                        "correlation_id": ctx.correlation_id if ctx is not None else None,
                    },
                )
        except TimeoutError as exc:
            if timer.expired():
                self._metrics.increment("worker_pool_rejected_total", tags={"pool": self._name})
                if ctx is not None and ctx.is_expired(clock=self._clock):
                    raise OperationTimeoutError(
                        "Operation deadline expired while waiting for worker queue",
                        details={"pool": self._name, "correlation_id": ctx.correlation_id},
                    ) from exc
                raise BackpressureError(
                    f"Timed out waiting for worker queue on {self._name!r}",
                    details={"pool": self._name, "max_queue_size": self._max_queue_size},
                ) from exc
            raise
        finally:
            for task in wait_set:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*wait_set, return_exceptions=True)
            # If put() completed on the exact tick we raised an error, mark aborted so the worker skips it.
            if not enqueued and put_task.done() and not put_task.cancelled() and put_task.exception() is None:
                item.aborted = True

    async def submit(
        self,
        fn: Callable[[], Awaitable[T]],
        *,
        context: OperationContext | None = None,
    ) -> T:
        ctx = get_current_context() if context is None else context
        loop = asyncio.get_running_loop()
        future: asyncio.Future[T] = loop.create_future()
        item = _WorkItem(fn=fn, context=ctx, future=future)
        await self._enqueue_item(item)
        try:
            return await future
        except asyncio.CancelledError:
            # Mark aborted if the caller stops waiting before a worker picks up the queued item.
            item.aborted = True
            raise

    async def enqueue(
        self,
        fn: Callable[[], Awaitable[Any]],
        *,
        context: OperationContext | None = None,
    ) -> None:
        # Separate fire-and-forget entry point avoids creating Futures that would emit "exception never retrieved".
        ctx = get_current_context() if context is None else context
        await self._enqueue_item(_WorkItem(fn=fn, context=ctx, future=None))

    async def _run_item(self, item: _WorkItem) -> None:
        if item.aborted:
            return
        if item.future is not None and item.future.done():
            return

        if item.context is not None:
            # Re-bind producer's OperationContext inside the worker so logs/DB/retries inherit correlation_id & deadline.
            with use_context(item.context):
                item.context.check_active(clock=self._clock)
                result = await item.fn()
        else:
            result = await item.fn()

        if item.future is not None and not item.future.done():
            item.future.set_result(result)

    async def _worker_loop(self) -> None:
        assert self._queue is not None
        while True:
            entry = await self._queue.get()
            try:
                if entry is _STOP:
                    return
                assert isinstance(entry, _WorkItem)
                self._active_workers += 1
                self._metrics.gauge(
                    "worker_pool_active_workers", float(self._active_workers), tags={"pool": self._name}
                )
                try:
                    await self._run_item(entry)
                except Exception as exc:
                    self._metrics.increment("worker_pool_failed_total", tags={"pool": self._name})
                    if entry.future is not None:
                        if not entry.future.done():
                            entry.future.set_exception(exc)
                    else:
                        _logger.exception("Background worker job failed", extra={"pool": self._name})
                except asyncio.CancelledError:
                    # Forced shutdown (drain timeout expired): unblock any submit() caller rather than hanging forever.
                    if entry.future is not None and not entry.future.done():
                        entry.future.set_exception(
                            OperationCanceledError(
                                "Worker canceled during shutdown", details={"pool": self._name}
                            )
                        )
                    raise
                else:
                    self._metrics.increment("worker_pool_completed_total", tags={"pool": self._name})
                finally:
                    self._active_workers -= 1
                    self._metrics.gauge(
                        "worker_pool_active_workers", float(self._active_workers), tags={"pool": self._name}
                    )
            finally:
                # Always mark task_done() (even for _STOP/aborted/errors) so queue.join() never deadlocks.
                self._queue.task_done()
                self._metrics.gauge(
                    "worker_pool_queue_depth", float(self._queue.qsize()), tags={"pool": self._name}
                )

    async def stop(self) -> None:
        # Serialize concurrent stop() calls so one caller cannot clear _workers while another drains.
        async with self._stop_lock:
            if not self._running or self._queue is None:
                return
            # Stop admitting new work immediately so queued backlog can actually drain to zero.
            self._accepting = False

            try:
                async with asyncio.timeout(self._drain_timeout_seconds):
                    await self._queue.join()
            except TimeoutError:
                # Drain budget exhausted: discard unstarted queued items cleanly and cancel in-flight workers.
                while not self._queue.empty():
                    entry = self._queue.get_nowait()
                    if isinstance(entry, _WorkItem) and entry.future is not None and not entry.future.done():
                        entry.future.set_exception(
                            OperationCanceledError(
                                "Worker pool drain timeout exceeded",
                                details={"pool": self._name},
                            )
                        )
                    self._queue.task_done()
                for worker in self._workers:
                    worker.cancel()
            else:
                # Queue is drained; await put(_STOP) rather than put_nowait so max_queue_size < worker_count still works.
                for _ in self._workers:
                    await self._queue.put(_STOP)

            # Bound waiting on workers in case a task catches/suppresses CancelledError during forced shutdown.
            try:
                async with asyncio.timeout(5.0):
                    await asyncio.gather(*self._workers, return_exceptions=True)
            except TimeoutError:
                _logger.warning("Timed out waiting for worker tasks to exit", extra={"pool": self._name})
            self._workers.clear()
            self._queue = None
            self._running = False

    async def health_check(self) -> HealthReport:
        if not self._running or self._queue is None:
            return HealthReport(name=self._name, status=HealthStatus.UNHEALTHY, details={"running": False})
        status = HealthStatus.DEGRADED if self._queue.full() else HealthStatus.HEALTHY
        return HealthReport(
            name=self._name,
            status=status,
            details={
                "worker_count": self._worker_count,
                "active_workers": self._active_workers,
                "queue_depth": self._queue.qsize(),
                "max_queue_size": self._max_queue_size,
            },
        )


__all__ = ["WorkerPool"]
