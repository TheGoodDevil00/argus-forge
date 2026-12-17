from __future__ import annotations

import math
import random
from dataclasses import dataclass, field
from typing import Protocol, runtime_checkable

from argus_forge.core.errors import ConfigurationError


def _validate_positive_finite(value: float, name: str) -> None:
    if not math.isfinite(value) or value <= 0:
        raise ConfigurationError(
            f"{name} must be a finite number > 0",
            details={name: value},
        )


def _validate_attempt(attempt: int) -> None:
    # 1-based attempt indexing avoids off-by one bugs where attempt=0 would multiply by 2^n-1
    if attempt < 1:
        raise ConfigurationError(
            "attempt must be >= 1",
            details={"attempt": attempt},
        )


@runtime_checkable
class BackoffStrategy(Protocol):
    # prev_delay is optional so stateless strategies (Fixed/Exponential) and stateful ones (DecorrelatedJitter)
    # share one uniform call site inside retry.py without isinstance branching.
    def next_delay(self, attempt: int, *, prev_delay: float | None = None) -> float: ...


@dataclass(frozen=True, slots=True)
class FixedBackoff:
    delay_seconds: float

    def __post_init__(self) -> None:
        # allow 0.0 here (since it is usefull for in memory test retries)
        # while still blocking Negative/NaN values
        if not math.isfinite(self.delay_seconds) or self.delay_seconds < 0:
            raise ConfigurationError(
                "delay_seconds must be finite number >= 0",
                details={"delay_seconds": self.delay_seconds},
            )

    def next_delay(self, attempt: int, *, prev_delay: float | None = None) -> float:
        _validate_attempt(attempt)
        return self.delay_seconds


@dataclass(frozen=True, slots=True)
class ExponentialBackoff:
    base_seconds: float = 0.1
    # capping wait times to a reasonable time of 30 s
    # such that queued tasks dont consume resources for too long
    max_seconds: float = 30.0
    multiplier: float = 2.0
    # full jitter is enabled by default because deterministic exp backoff
    # still causes thundering herds
    jitter: bool = True
    rng: random.Random = field(default_factory=random.Random, repr=False, compare=False)

    def __post_init__(self) -> None:
        _validate_positive_finite(self.base_seconds, "base_seconds")
        _validate_positive_finite(self.max_seconds, "max_seconds")
        if self.max_seconds < self.base_seconds:
            raise ConfigurationError(
                "max_seconds must be >= base_seconds",
                details={"base_seconds": self.base_seconds, "max_seconds": self.max_seconds},
            )
        # if multiplier < 1, it would shrink delays don later attempts instead of backing off
        if not math.isfinite(self.multiplier) or self.multiplier < 1.0:
            raise ConfigurationError(
                "multiplier must be >= 1",
                details={"multiplier": self.multiplier},
            )

    def next_delay(self, attempt: int, *, prev_delay: float | None = None) -> float:
        _validate_attempt(attempt)
        try:
            raw = self.base_seconds * (self.multiplier ** (attempt - 1))
        except OverflowError:
            # safety fallback to max_seconds
            raw = self.max_seconds
        capped = min(self.max_seconds, raw)
        if not self.jitter:
            return capped
        return self.rng.uniform(0.0, capped)


@dataclass(frozen=True, slots=True)
class DecorrelatedJitterBackoff:
    base_seconds: float = 0.1
    max_seconds: float = 30.0
    rng: random.Random = field(default_factory=random.Random, repr=False, compare=False)

    def __post_init__(self) -> None:
        _validate_positive_finite(self.base_seconds, "base_seconds")
        _validate_positive_finite(self.max_seconds, "max_seconds")
        if self.max_seconds < self.base_seconds:
            raise ConfigurationError(
                "max_seconds must be >= base_seconds",
                details={"base_seconds": self.base_seconds, "max_seconds": self.max_seconds},
            )

    def next_delay(self, attempt: int, *, prev_delay: float | None = None) -> float:
        _validate_attempt(attempt)
        previous = self.base_seconds if prev_delay is None else max(self.base_seconds, prev_delay)
        upper = min(self.max_seconds, previous * 3.0)
        return self.rng.uniform(self.base_seconds, upper)


__all__ = [
    "BackoffStrategy",
    "DecorrelatedJitterBackoff",
    "ExponentialBackoff",
    "FixedBackoff",
]
