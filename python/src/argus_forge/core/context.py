from __future__ import annotations

import asyncio
import math
import uuid  # uuid hex4 strings give every req/job a collision free trace id without a central generator
from collections.abc import Iterator
from contextlib import contextmanager  # ensures contextvar tokens are always reset in a finally block
from contextvars import (
    ContextVar,  # isolates per request state across concurrent coroutines sharing one os thread
)
from dataclasses import dataclass, field

from .clock import DEFAULT_CLOCK, Clock
from .errors import ConfigurationError, OperationCanceledError, OperationTimeoutError


# freeze so child tasks spawned wia gather/TaskGroup cnt accidentally
# mutate a siblings deadline or trace id
@dataclass(frozen=True, slots=True)
class OperationContext:
    # binds all logs, db queries and outbox work from one req under a single searchable id
    correlation_id: str
    deadline_at: float | None = None
    # repr=False because cancellation state at runtime is signaling and not context identity
    _cancel_event: asyncio.Event = field(default_factory=asyncio.Event, repr=False, compare=False)

    @classmethod
    def create(
        cls,
        *,
        correlation_id: str | None = None,
        timeout_seconds: float | None = None,
        clock: Clock = DEFAULT_CLOCK,
    ) -> OperationContext:
        # rejecting negative or non-finite budgets at create time rather than letting fail later
        if timeout_seconds is not None and (not math.isfinite(timeout_seconds) or timeout_seconds < 0):
            raise ConfigurationError(
                "timeout_seconds must be a finite number >= 0",
                details={"timeout_seconds": timeout_seconds},
            )
        # convert relative time budget to fixed monotonic deadline
        deadline_at = None if timeout_seconds is None else clock.monotonic() + timeout_seconds
        return cls(
            correlation_id=correlation_id or uuid.uuid4().hex,
            deadline_at=deadline_at,
        )

    def with_timeout(self, timeout_seconds: float, *, clock: Clock = DEFAULT_CLOCK) -> OperationContext:
        # Guard against negative or non-finite child budgets before computing deadline
        if not math.isfinite(timeout_seconds) or timeout_seconds < 0:
            raise ConfigurationError(
                "timeout_seconds must be a finite number >= 0",
                details={"timeout_seconds": timeout_seconds},
            )
        candidate = clock.monotonic() + timeout_seconds
        # a child scope may extent deadline but never extend beyond parent's deadline
        new_deadline = candidate if self.deadline_at is None else min(self.deadline_at, candidate)
        return OperationContext(
            correlation_id=self.correlation_id,
            deadline_at=new_deadline,
            _cancel_event=self._cancel_event,
        )

    def remaining_seconds(self, *, clock: Clock = DEFAULT_CLOCK) -> float | None:
        if self.deadline_at is None:
            return None
        # set to 0.0 so callers passing remaining time to asyncio.wait_for dont pass negative nums
        return max(0.0, self.deadline_at - clock.monotonic())

    def is_expired(self, *, clock: Clock = DEFAULT_CLOCK) -> bool:
        # checks >= 0 so a 0 sec timeout expires right away without giving extra tic
        return self.deadline_at is not None and clock.monotonic() >= self.deadline_at

    def cancel(self) -> None:
        # wakes up any coroutines awaiting wait_canceled() without holding direct task references
        self._cancel_event.set()

    @property
    def is_canceled(self) -> bool:
        return self._cancel_event.is_set()

    async def wait_canceled(self) -> None:
        # to allow worker wrappers to complete work against cancellation instead of polling bool flag
        await self._cancel_event.wait()

    def check_active(self, *, clock: Clock = DEFAULT_CLOCK) -> None:
        # check cancellation before expiration so shutdown not classified as retryable timeout
        if self.is_canceled:
            raise OperationCanceledError(
                "Operation was canceled",
                details={"correlation_id": self.correlation_id},
            )
        if self.is_expired(clock=clock):
            raise OperationTimeoutError(
                "Operation timed out", details={"correlation_id": self.correlation_id}
            )


# Holds the active context implicitly per coroutine
_CURRENT_CONTEXT: ContextVar[OperationContext | None] = ContextVar(
    "argus_forge_current_context",
    default=None,
)


def get_current_context() -> OperationContext | None:
    # let metrics helpers read active correlation id
    return _CURRENT_CONTEXT.get()


@contextmanager
def use_context(ctx: OperationContext) -> Iterator[OperationContext]:
    # capture the reset token, nested scopes restore the exact previous context
    token = _CURRENT_CONTEXT.set(ctx)
    try:
        yield ctx
    finally:
        # always restore in finally so exceptions do not leake one corr id to another
        _CURRENT_CONTEXT.reset(token)


__all__ = [
    "OperationContext",
    "get_current_context",
    "use_context",
]
