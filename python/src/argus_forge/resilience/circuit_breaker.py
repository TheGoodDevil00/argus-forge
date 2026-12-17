from __future__ import annotations

import math
from collections.abc import Awaitable, Callable
from enum import StrEnum
from typing import TypeVar

from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.errors import ArgusError, CircuitOpenError, ConfigurationError
from argus_forge.core.logging import get_logger
from argus_forge.core.metrics import NOOP_METRICS, Metrics

T = TypeVar("T")
_logger = get_logger(__name__)


class CircuitState(StrEnum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


def default_trip_predicate(exc: Exception) -> bool:
    # only count retryable transient infra failures, client or validation bugs(perm)
    # must not trip the breaker and cause an outage for unrelated callers
    if isinstance(exc, ArgusError):
        return exc.retryable and not isinstance(exc, CircuitOpenError)
    return False


class CircuitBreaker:
    def __init__(
        self,
        *,
        name: str = "default",
        failure_threshold: int = 5,
        recovery_timeout_seconds: float = 30.0,
        success_threshold: int = 2,
        half_open_max_calls: int = 1,
        trip_on: Callable[[Exception], bool] = default_trip_predicate,
        clock: Clock = DEFAULT_CLOCK,
        metrics: Metrics = NOOP_METRICS,
    ) -> None:
        if failure_threshold < 1:
            raise ConfigurationError(
                "failure_threshold must be >= 1",
                details={"failure_threshold": failure_threshold},
            )
        if not math.isfinite(recovery_timeout_seconds) or recovery_timeout_seconds <= 0:
            raise ConfigurationError(
                "recovery_timeout seconds must be a finite number > 0",
                details={"recovery_timeout_seconds": recovery_timeout_seconds},
            )
        if success_threshold < 1:
            raise ConfigurationError(
                "success_threshold must be >= 1", details={"success_threshold": success_threshold}
            )
        if half_open_max_calls < 1:
            raise ConfigurationError(
                "half_open_max_calls must be >= 1",
                details={"half_open_max_calls": half_open_max_calls},
            )

        self._name = name
        self._failure_threshold = failure_threshold
        self._recovery_timeout_seconds = recovery_timeout_seconds
        self._success_threshold = success_threshold
        self._half_open_max_calls = half_open_max_calls
        self._trip_on = trip_on
        self._clock = clock
        self._metrics = metrics
        self._state = CircuitState.CLOSED
        self._generation = 0
        self._failure_count = 0
        self._opened_at: float | None = None
        self._half_open_successes = 0
        self._half_open_in_flight = 0

    def _refresh_state(self) -> CircuitState:
        # lazily promote open -> half_open on read/call instead of running a bg task per breaker
        if self._state == CircuitState.OPEN and self._opened_at is not None:
            elapsed = self._clock.monotonic() - self._opened_at
            if elapsed >= self._recovery_timeout_seconds:
                self._transition(CircuitState.HALF_OPEN)
        return self._state

    @property
    def state(self) -> CircuitState:
        return self._refresh_state()

    def _transition(self, new_state: CircuitState) -> None:
        old_state = self._state
        if old_state == new_state:
            return
        self._state = new_state
        # Epoch counter prevents stale in-flight probes from an earlier HALF_OPEN cycle affecting a newer cycle.
        self._generation += 1
        # reset per state counters on every transitions so that
        # stale counters dont carry over into a new cycle
        self._failure_count = 0
        self._half_open_successes = 0
        self._half_open_in_flight = 0
        self._opened_at = self._clock.monotonic() if new_state == CircuitState.OPEN else None
        self._metrics.increment(
            "circuit_breaker_transitions_total",
            tags={
                "breaker": self._name,
                "from": str(old_state),
                "to": str(new_state),
            },
        )
        _logger.warning(
            "Circuit breaker state changed",
            extra={"breaker": self._name, "from": str(old_state), "to": str(new_state)},
        )

    def _before_call(self) -> tuple[bool, int]:
        current = self._refresh_state()
        if current == CircuitState.OPEN:
            remaining = 0.0
            if self._opened_at is not None:
                remaining = max(
                    0.0, self._recovery_timeout_seconds - (self._clock.monotonic() - self._opened_at)
                )
            self._metrics.increment("circuit_breaker_rejected_total", tags={"breaker": self._name})
            raise CircuitOpenError(
                f"Circuit breaker {self._name!r} is open",
                retry_after_seconds=remaining,
                details={"breaker": self._name},
            )
        if current == CircuitState.HALF_OPEN:
            # cap concurrent probes so a recovering dep doesnt get hammered by every waiting caller at once
            if self._half_open_in_flight >= self._half_open_max_calls:
                self._metrics.increment("circuit_breaker_rejected_total", tags={"breaker": self._name})
                raise CircuitOpenError(
                    f"Circuit breaker {self._name!r} is half open and probe capacity is full",
                    retry_after_seconds=0.0,
                    details={"breaker": self._name},
                )

            self._half_open_in_flight += 1
            return True, self._generation
        return False, self._generation

    def _on_success(self, *, is_probe: bool, generation: int) -> None:
        if generation != self._generation:
            return
        if is_probe:
            self._half_open_in_flight = max(0, self._half_open_in_flight - 1)
        if self._state == CircuitState.HALF_OPEN:
            self._half_open_successes += 1
            if self._half_open_successes >= self._success_threshold:
                self._transition(CircuitState.CLOSED)
        elif self._state == CircuitState.CLOSED:
            # Reset consecutive failure streak on any success so infrequent blips don't accumulate
            self._failure_count = 0

    def _on_failure(self, exc: Exception, *, is_probe: bool, generation: int) -> None:
        if generation != self._generation:
            return
        if is_probe:
            self._half_open_in_flight = max(0, self._half_open_in_flight - 1)
        if not self._trip_on(exc):
            return
        if self._state == CircuitState.HALF_OPEN:
            # one failed proves the dep isnt healthy yet, reopen right away to protect it
            self._transition(CircuitState.OPEN)
        elif self._state == CircuitState.CLOSED:
            self._failure_count += 1
            if self._failure_count >= self._failure_threshold:
                self._transition(CircuitState.OPEN)

    async def call(self, fn: Callable[[], Awaitable[T]]) -> T:
        is_probe, generation = self._before_call()
        try:
            result = await fn()
        except Exception as exc:
            self._on_failure(exc, is_probe=is_probe, generation=generation)
            raise
        except BaseException:
            # always free the HALF_OPEN probe slot on asyncio.CancelledError
            # so cancellation does not wedge breaker
            if is_probe and generation == self._generation:
                self._half_open_in_flight = max(0, self._half_open_in_flight - 1)
            raise
        else:
            self._on_success(is_probe=is_probe, generation=generation)
            return result


__all__ = ["CircuitBreaker", "CircuitState", "default_trip_predicate"]
