from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import TypeVar

from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.context import OperationContext, get_current_context, use_context
from argus_forge.core.errors import (
    ArgusError,
    ConfigurationError,
    OperationTimeoutError,
    RetryExhaustedError,
)

# emitting structured retry warnings automatically carrying correlation_id from the active operation context
from argus_forge.core.logging import get_logger
from argus_forge.core.metrics import NOOP_METRICS, Metrics

from .backoff import BackoffStrategy, ExponentialBackoff

T = TypeVar("T")
_logger = get_logger(__name__)


def default_retry_predicate(exc: Exception) -> bool:
    if isinstance(exc, ArgusError):
        return exc.retryable
    return False


async def _sleep_with_context(
    delay: float,
    *,
    clock: Clock,
    ctx: OperationContext | None,
) -> None:
    if ctx is None:
        await clock.sleep(delay)
        return
    # race backoff sleep against cooperative cancellation so long backoffs dont block graceful shutdown
    sleep_task = asyncio.create_task(clock.sleep(delay))
    cancel_task = asyncio.create_task(ctx.wait_canceled())
    try:
        done, _ = await asyncio.wait(
            {sleep_task, cancel_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if sleep_task in done:
            await sleep_task
    finally:
        for task in (sleep_task, cancel_task):
            if not task.done():
                task.cancel()
        # Shield task cleanup from double-cancellation so child waiter tasks are never left orphaned.
        while True:
            try:
                await asyncio.shield(asyncio.gather(sleep_task, cancel_task, return_exceptions=True))
                break
            except asyncio.CancelledError:
                continue
    ctx.check_active(clock=clock)


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    max_attempts: int = 3
    backoff: BackoffStrategy = field(default_factory=ExponentialBackoff)
    retry_on: Callable[[Exception], bool] = default_retry_predicate
    clock: Clock = DEFAULT_CLOCK
    metrics: Metrics = NOOP_METRICS

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ConfigurationError("max_attempts must be >= 1", details={"max_attempts": self.max_attempts})

    async def execute(
        self,
        fn: Callable[[], Awaitable[T]],
        *,
        context: OperationContext | None = None,
    ) -> T:
        # fall back to implicit ContextVar scope so callers inside use_context()
        # get automatic deadline
        ctx = get_current_context() if context is None else context
        prev_delay: float | None = None

        for attempt in range(1, self.max_attempts + 1):
            if ctx is not None:
                # fail fast before starting an attempt if the deadline already expired or shutdown started
                ctx.check_active(clock=self.clock)
            try:
                if ctx is not None:
                    with use_context(ctx):
                        return await fn()
                return await fn()
            except Exception as exc:
                if not self.retry_on(exc):
                    raise

                if attempt >= self.max_attempts:
                    self.metrics.increment("retry_exhausted_total", tags={"attempts": str(attempt)})
                    # chain original cause with 'from exc' so production tracebacks
                    # still show why the last attempt failed
                    raise RetryExhaustedError(
                        f"Operation failed after {attempt} attempt(s)",
                        attempts=attempt,
                        details={"last_error": str(exc)},
                    ) from exc

                delay = self.backoff.next_delay(attempt, prev_delay=prev_delay)
                prev_delay = delay

                if ctx is not None:
                    ctx.check_active(clock=self.clock)
                    remaining = ctx.remaining_seconds(clock=self.clock)
                    if remaining is not None and delay >= remaining:
                        raise OperationTimeoutError(
                            "Remaining deadline too short for next retry backoff",
                            details={
                                "attempt": attempt,
                                "delay_seconds": delay,
                                "remaining_seconds": remaining,
                            },
                        ) from exc

                self.metrics.increment("retry_attempts_total", tags={"attempt": str(attempt)})
                _logger.warning(
                    "Operation failed: retrying after backoff",
                    extra={"attempt": attempt, "delay_seconds": delay, "error": str(exc)},
                )
                await _sleep_with_context(delay, clock=self.clock, ctx=ctx)

        raise AssertionError("Unreachable retry state")


async def retry_async(
    fn: Callable[[], Awaitable[T]],
    *,
    policy: RetryPolicy | None = None,
    context: OperationContext | None = None,
) -> T:
    # wrapper for one off calls without instantiating a policy manually
    active_policy = RetryPolicy() if policy is None else policy
    return await active_policy.execute(fn, context=context)


__all__ = [
    "RetryPolicy",
    "default_retry_predicate",
    "retry_async",
]
