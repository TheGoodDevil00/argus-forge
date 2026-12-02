# Retries entire database transactions on Postgres serialization failures (40001) and deadlocks (40P01).
from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import replace
from typing import TypeVar

from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.context import OperationContext
from argus_forge.core.errors import ArgusError
from argus_forge.core.metrics import NOOP_METRICS, Metrics
from argus_forge.resilience.backoff import ExponentialBackoff
from argus_forge.resilience.retry import RetryPolicy, default_retry_predicate

from .session import IsolationLevel, session_scope

T = TypeVar("T")

# 40001 = serialization_failure (REPEATABLE READ / SERIALIZABLE write skew/conflict)
# 40P01 = deadlock_detected (Postgres aborted one transaction to break a lock cycle)
TRANSIENT_PG_SQLSTATES: frozenset[str] = frozenset({"40001", "40P01"})


def extract_sqlstate(exc: BaseException) -> str | None:
    # Walk exception and SQLAlchemy DBAPIError.orig / __cause__ chain to inspect driver sqlstate.
    visited: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in visited:
        visited.add(id(current))
        sqlstate = getattr(current, "sqlstate", None)
        if isinstance(sqlstate, str) and sqlstate:
            return sqlstate
        if isinstance(current, DBAPIError) and current.orig is not None:
            orig_state = getattr(current.orig, "sqlstate", None)
            if isinstance(orig_state, str) and orig_state:
                return orig_state
            current = current.orig
            continue
        current = current.__cause__
    return None


def is_retryable_db_error(exc: Exception) -> bool:
    if isinstance(exc, ArgusError):
        return exc.retryable
    sqlstate = extract_sqlstate(exc)
    return sqlstate in TRANSIENT_PG_SQLSTATES


async def run_in_tx_with_retry(
    session_factory: async_sessionmaker[AsyncSession],
    fn: Callable[[AsyncSession], Awaitable[T]],
    *,
    isolation_level: IsolationLevel | None = None,
    read_only: bool = False,
    policy: RetryPolicy | None = None,
    context: OperationContext | None = None,
    clock: Clock = DEFAULT_CLOCK,
    metrics: Metrics = NOOP_METRICS,
) -> T:
    if policy is None:
        active_policy = RetryPolicy(
            max_attempts=4,
            backoff=ExponentialBackoff(base_seconds=0.02, max_seconds=1.0),
            retry_on=is_retryable_db_error,
            clock=clock,
            metrics=metrics,
        )
    else:
        # Ensure custom RetryPolicy instances using the default predicate still match Postgres SQLSTATE 40001/40P01.
        retry_fn = is_retryable_db_error if policy.retry_on is default_retry_predicate else policy.retry_on
        active_policy = replace(
            policy,
            retry_on=retry_fn,
            clock=clock if policy.clock is DEFAULT_CLOCK else policy.clock,
            metrics=metrics if policy.metrics is NOOP_METRICS else policy.metrics,
        )

    async def _attempt() -> T:
        # Each retry opens a brand-new transaction so no dirty ORM/snapshot state carries across attempts.
        async with session_scope(
            session_factory,
            isolation_level=isolation_level,
            read_only=read_only,
        ) as session:
            return await fn(session)

    return await active_policy.execute(_attempt, context=context)


__all__ = [
    "TRANSIENT_PG_SQLSTATES",
    "extract_sqlstate",
    "is_retryable_db_error",
    "run_in_tx_with_retry",
]
