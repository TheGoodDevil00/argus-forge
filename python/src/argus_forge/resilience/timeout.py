from __future__ import annotations

import asyncio
import math
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.context import OperationContext, get_current_context, use_context
from argus_forge.core.errors import ConfigurationError, OperationCanceledError, OperationTimeoutError
from argus_forge.core.metrics import NOOP_METRICS, Metrics

T = TypeVar("T")


async def _await_all_shielded(*tasks: asyncio.Task[Any]) -> None:
    pending = list(tasks)
    deferred_cancel: asyncio.CancelledError | None = None
    while any(not task.done() for task in pending):
        try:
            await asyncio.shield(asyncio.gather(*pending, return_exceptions=True))
        except asyncio.CancelledError as exc:
            deferred_cancel = exc
    await asyncio.gather(*pending, return_exceptions=True)
    if deferred_cancel is not None:
        raise deferred_cancel


async def run_with_timeout[T](
    fn: Callable[[], Awaitable[T]],
    *,
    timeout_seconds: float | None = None,
    context: OperationContext | None = None,
    clock: Clock = DEFAULT_CLOCK,
    metrics: Metrics = NOOP_METRICS,
) -> T:
    if timeout_seconds is not None and (not math.isfinite(timeout_seconds) or timeout_seconds < 0):
        raise ConfigurationError(
            "timeout_seconds should be a finite number >= 0",
            details={"timeout_seconds": timeout_seconds},
        )
    base_ctx = get_current_context() if context is None else context
    if base_ctx is None:
        # Ensure every timed operation gets an OperationContext and correlation_id even if called standalone.
        scoped_ctx = OperationContext.create(timeout_seconds=timeout_seconds, clock=clock)
    elif timeout_seconds is not None:
        # Shrinks the outer deadline so inner timeouts cannot exceed caller's budget.
        scoped_ctx = base_ctx.with_timeout(timeout_seconds, clock=clock)
    else:
        scoped_ctx = base_ctx

    # Fail fast before spawning tasks if the request is already canceled or its deadline already expired.
    scoped_ctx.check_active(clock=clock)
    remaining = scoped_ctx.remaining_seconds(clock=clock)

    async def _run() -> T:
        return await fn()

    # Create tasks inside use_context() because asyncio.create_task() snapshots ContextVars at creation time.
    with use_context(scoped_ctx):
        work_task: asyncio.Task[T] = asyncio.create_task(_run())
        cancel_task: asyncio.Task[None] = asyncio.create_task(scoped_ctx.wait_canceled())

    # Use virtual clock timer when injected clock supports manual virtual time (e.g., FakeClock(manual_advance=True)).
    use_virtual_timer = remaining is not None and bool(getattr(clock, "supports_virtual_timers", False))
    timeout_task: asyncio.Task[None] | None = (
        asyncio.create_task(clock.sleep(remaining)) if use_virtual_timer and remaining is not None else None
    )
    wait_set: set[asyncio.Task[Any]] = {work_task, cancel_task}
    if timeout_task is not None:
        wait_set.add(timeout_task)

    timer = asyncio.timeout(None if use_virtual_timer else remaining)
    try:
        async with timer:
            done, _ = await asyncio.wait(wait_set, return_when=asyncio.FIRST_COMPLETED)
        if timeout_task is not None and timeout_task in done and work_task not in done:
            metrics.increment("operation_timeout_total")
            raise OperationTimeoutError(
                "Operation timed out",
                details={
                    "correlation_id": scoped_ctx.correlation_id,
                    "timeout_seconds": timeout_seconds,
                },
            )
        if cancel_task in done and work_task not in done:
            metrics.increment("operation_canceled_total")
            raise OperationCanceledError(
                "Operation was canceled",
                details={"correlation_id": scoped_ctx.correlation_id},
            )
        return await work_task
    except TimeoutError as exc:
        if timer.expired():
            metrics.increment("operation_timeout_total")
            raise OperationTimeoutError(
                "Operation timed out",
                details={
                    "correlation_id": scoped_ctx.correlation_id,
                    "timeout_seconds": timeout_seconds,
                },
            ) from exc
        raise
    finally:
        for task in wait_set:
            if not task.done():
                task.cancel()
        await _await_all_shielded(*wait_set)


__all__ = ["run_with_timeout"]
