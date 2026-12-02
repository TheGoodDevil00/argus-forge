from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime
from typing import Protocol, runtime_checkable  #enables structured typing 


#runtime_checkable allows defenisve isinstance(obj, Clock) checks 
@runtime_checkable
class Clock(Protocol):
    #be used for elapsed time, deadlines, rate-limiters, refilling math or ckt breaker timers
    def monotonic(self) -> float: ...

    def utc_now(self) -> datetime: ...

    async def sleep(self, seconds: float) -> None: ...

#production clock implementation to remain stateless so a single instance can be shared across the app
class SystemClock:
    def monotonic(self) -> float:
        return time.monotonic()
    def utc_now(self) -> datetime:
        return datetime.now(UTC)
    async def sleep(self, seconds: float) -> None:
        if seconds <= 0:
            await asyncio.sleep(0)
            return
        await asyncio.sleep(seconds)
        
DEFAULT_CLOCK: Clock = SystemClock()

__all__ = [
    "Clock",
    "DEFAULT_CLOCK",
    "SystemClock",
]
