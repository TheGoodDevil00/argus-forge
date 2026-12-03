from __future__ import annotations

import asyncio
import math
from collections import OrderedDict
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.context import OperationContext, get_current_context
from argus_forge.core.errors import ConfigurationError, ErrorCode, OperationTimeoutError, TransientError
from argus_forge.core.metrics import NOOP_METRICS, Metrics


class RateLimitExceededError(TransientError):
    default_code = ErrorCode.RATE_LIMIT

    def __init__(
        self,
        message: str = "Rate limit exceeded",
        *,
        retry_after_seconds: float,
        key: str = "default",
    ) -> None:
        #surfaces exact wait hint for retry-after headers or upstream schedulers
        self.retry_after_seconds = retry_after_seconds
        self.key = key
        super().__init__(
            message,
            details={"key": key, "retry_after_seconds": retry_after_seconds},
        )

@dataclass(frozen=True, slots=True)
class RateLimitDecision:
    allowed: bool
    remaining: float
    retry_after_seconds: float

@runtime_checkable
class RateLimiter(Protocol):
    #non blocking check-and-consume: ideal for API gateways returning 429 immediately
    async def allow(self, key: str = "default", *, tokens: float = 1.0) -> RateLimitDecision: ...

    #optionally waits until tokens refill or fails fast if deadline is too short
    async def acquire(
        self,
        key: str = "default",
        *,
        tokens: float = 1.0,
        wait: bool = True,
        context: OperationContext | None = None,
    ) -> RateLimitDecision: ...

@dataclass(slots=True)
class _Bucket:
    tokens: float
    last_refill: float

class TokenBucketRateLimiter:
    def __init__(
        self,
        *,
        rate_per_second: float,
        capacity: float,
        name: str = "default",
        max_keys: int | None = 10_000,
        clock: Clock = DEFAULT_CLOCK,
        metrics: Metrics = NOOP_METRICS,
    ) -> None:
        if not math.isfinite(rate_per_second) or rate_per_second <= 0:
            raise ConfigurationError(
                "rate_per_second must be a finite number > 0",
                details={"rate_per_second": rate_per_second},
            )
        if not math.isfinite(capacity) or capacity <= 0:
            raise ConfigurationError(
                "capacity must be a finite number > 0",
                details={"capacity": capacity},
            )
        if max_keys is not None and max_keys < 1:
            raise ConfigurationError(
                "max_keys must be >= 1 when set",
                details={"max_keys": max_keys},
            )
        self._rate = rate_per_second
        self._capacity = capacity
        self._name = name
        self._max_keys = max_keys
        self._clock = clock
        self._metrics = metrics
        # OrderedDict bounds per-key state with O(1) LRU eviction so arbitrary dynamic keys cannot OOM the process.
        self._buckets: OrderedDict[str, _Bucket] = OrderedDict()

    def _validate_tokens(self, tokens: float) -> None:
        if not math.isfinite(tokens) or tokens <= 0:
            raise ConfigurationError(
                "tokens must be a finite number > 0",
                details={"tokens": tokens},
            )
        #reject upfront rather than looping forever in acquire(wait=True) when a req asks for > capacity
        if tokens > self._capacity:
            raise ConfigurationError(
                "Requested tokens cannot exceed bucket capacity",
                details={"tokens": tokens, "capacity": self._capacity},
            )

    def _refill(self, key: str, now: float) -> _Bucket:
        if not key:
            raise ConfigurationError("Rate limiter key must be non-empty")
        bucket = self._buckets.get(key)
        if bucket is None:
            if self._max_keys is not None and len(self._buckets) >= self._max_keys:
                self._buckets.popitem(last=False)
            #start with new key with a full burst capacity rather than throttling cold callers immediately
            bucket = _Bucket(tokens=self._capacity, last_refill=now)
            self._buckets[key] = bucket
            return bucket

        self._buckets.move_to_end(key)
        elapsed = max(0.0, now - bucket.last_refill)
        if elapsed > 0:
            bucket.tokens = min(self._capacity, bucket.tokens + elapsed * self._rate)
            bucket.last_refill = now 
        return bucket

    async def allow(self, key: str = "default", *, tokens: float = 1.0) -> RateLimitDecision:
        self._validate_tokens(tokens)
        #synchronous refill + deduct between awaits is atomic on the single threaded asyncio loop
        bucket = self._refill(key, self._clock.monotonic())
        # Tolerate tiny IEEE-754 rounding error so sleeping the exact retry_after
        # never leaves a sub-ULP deficit that spins acquire(wait=True) forever.
        if bucket.tokens + tokens * 1e-9 >= tokens:
            bucket.tokens = max(0.0, bucket.tokens - tokens)
            self._metrics.increment("rate_limiter_allowed_total",
                tags={"limiter": self._name})
            return RateLimitDecision(allowed=True, remaining=bucket.tokens, retry_after_seconds=0.0)

        deficit = max(0.0, tokens - bucket.tokens)
        retry_after = deficit / self._rate
        self._metrics.increment("rate_limiter_throttled_total",
            tags={"limiter": self._name})
        return RateLimitDecision(allowed=False, remaining=bucket.tokens, retry_after_seconds=retry_after)

    async def _sleep_wait(self, seconds: float, *, ctx: OperationContext | None) -> None:
        if ctx is None:
            await self._clock.sleep(seconds)
            return
        sleep_task = asyncio.create_task(self._clock.sleep(seconds))
        cancel_task = asyncio.create_task(ctx.wait_canceled())
        wait_set: set[asyncio.Task[None]] = {sleep_task, cancel_task}
        try:
            done, _ = await asyncio.wait(wait_set, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in wait_set:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*wait_set, return_exceptions=True)
        if sleep_task in done and not sleep_task.cancelled():
            await sleep_task
        ctx.check_active(clock=self._clock)

    async def acquire(
        self,
        key: str = "default",
        *,
        tokens: float = 1.0,
        wait: bool = True,
        context: OperationContext | None = None,
    ) -> RateLimitDecision:
        ctx = get_current_context() if context is None else context
        while True:
            if ctx is not None:
                ctx.check_active(clock=self._clock)

            decision = await self.allow(key, tokens=tokens)
            if decision.allowed:
                return decision
            if not wait:
                raise RateLimitExceededError(
                    f"Rate limit exceeded for key {key!r}",
                    retry_after_seconds=decision.retry_after_seconds,
                    key=key,
                )

            if ctx is not None:
                remaining = ctx.remaining_seconds(clock=self._clock)
                #fail fast instead of sleeping past the caller's request deadline
                if remaining is not None and decision.retry_after_seconds >= remaining:
                    raise OperationTimeoutError(
                        "Operation Deadline too short to wait for rate-limit refill",
                        details={
                            "key": key,
                            "retry_after_seconds": decision.retry_after_seconds,
                            "remaining_seconds": remaining,
                        }
                    )
            #re-loop after sleeping because competing waiters may consume the refilled tokens first
            await self._sleep_wait(decision.retry_after_seconds, ctx = ctx)

__all__ =[
    "RateLimitDecision",
    "RateLimitExceededError",
    "RateLimiter",
    "TokenBucketRateLimiter"
]

