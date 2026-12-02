from __future__ import annotations

import asyncio
import math
from collections.abc import Awaitable, Callable
from typing import TypeVar

from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.context import OperationContext, get_current_context, use_context
from argus_forge.core.errors import ConfigurationError, OperationCanceledError, OperationTimeoutError
from argus_forge.core.metrics import NOOP_METRICS, Metrics

T = TypeVar("T")

async def run_with_timeout(
fn: Callable[[], Awaitable[T]],
    *,
    timeout_seconds: float | None = None,
    context: OperationContext | None = None,
    clock: Clock = DEFAULT_CLOCK,
    metrics: Metrics = NOOP_METRICS,
) -> T:
    if timeout_seconds is not None and (not math.isfinite(timeout_seconds) or timeout_seconds <0):
        raise ConfigurationError(
            "timeout_seconds should be a finite number >= 0",
            details={"timeout_seconds": timeout_seconds},
        )
    base_ctx = get_current_context() if context is None else context
    if base_ctx is None:
        #ensure every timed operation gets an OperationContext and correlation_id even if called standalone
        scoped_ctx = OperationContext.create(timeout_seconds=timeout_seconds,clock=clock)
    elif timeout_seconds is not None:
        #shrinks the outer deadline so inner timeouts cant exceed caller's budget
        scoped_ctx = base_ctx.with_timeout(timeout_seconds, clock=clock)
    else:
        scoped_ctx = base_ctx
    #fail quickly before spawing tasks if the request is already canceled or its deadline already expired
    scoped_ctx.check_active(clock=clock)
    remaining = scoped_ctx.remaining_seconds(clock=clock)

    async def _run() -> T:
        return await fn()

    #create both tasks inside use_context() because asyncio.create_task()
    #snapshots ContextVars at creation time
    with use_context(scoped_ctx):
        work_task: asyncio.Task[T] = asyncio.create_task(_run())
        cancel_task = asyncio.create_task(scoped_ctx.wait_canceled())

    timer = asyncio.timeout(remaining)
    try:
        async with timer:
            done, _ = await asyncio.wait(
                {work_task, cancel_task},
                return_when=asyncio.FIRST_COMPLETED,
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
                }
            ) from exc
        raise
    finally:
        #cancel and await both child tasks on every exit path so 
        #timeouts never orphan tasks holding db/smtp sockets
        for task in (work_task,cancel_task):
            if not task.done():
                task.cancel()
        await asyncio.gather(work_task,cancel_task, return_exceptions=True)

__all__ = ["run_with_timeout"]    

