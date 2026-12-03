# Unit tests for argus_forge.core modules.
from __future__ import annotations

import asyncio
import io
import json
import math

import pytest

from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.context import OperationContext, get_current_context, use_context
from argus_forge.core.errors import (
    CircuitOpenError,
    ConfigurationError,
    OperationCanceledError,
    OperationTimeoutError,
    RetryExhaustedError,
)
from argus_forge.core.lifecycle import HealthReport, HealthStatus, LifecycleManager
from argus_forge.core.logging import configure_async_logging, configure_logging, get_logger
from argus_forge.core.metrics import NOOP_METRICS, measure_duration
from argus_forge.core.settings import CoreSettings, EnvReader, SecretStr
from argus_forge.testing.fakes import FakeClock, FakeMetrics


def test_errors_and_clock() -> None:
    err = CircuitOpenError("open", retry_after_seconds=-5.0)
    assert err.retryable is True
    assert err.retry_after_seconds == 0.0
    assert err.to_dict()["error_code"] == "CIRCUIT_OPEN"

    exhausted = RetryExhaustedError("done", attempts=3)
    assert exhausted.retryable is False
    assert isinstance(DEFAULT_CLOCK, Clock)


def test_context_deadlines_and_cancellation() -> None:
    clock = FakeClock(monotonic_start=10.0)
    parent = OperationContext.create(correlation_id="req-1", timeout_seconds=5.0, clock=clock)
    child = parent.with_timeout(20.0, clock=clock)
    assert child.deadline_at == parent.deadline_at

    with pytest.raises(ConfigurationError):
        OperationContext.create(timeout_seconds=math.nan)

    with use_context(parent):
        assert get_current_context() == parent
        clock.advance(5.0)
        with pytest.raises(OperationTimeoutError):
            parent.check_active(clock=clock)

    parent.cancel()
    with pytest.raises(OperationCanceledError):
        parent.check_active(clock=clock)


async def test_lifecycle_rollback_cancellation_and_health_timeout() -> None:
    events: list[str] = []

    class Comp:
        def __init__(self, name: str, *, hang_start: bool = False, hang_health: bool = False) -> None:
            self._name = name
            self._hang_start = hang_start
            self._hang_health = hang_health

        @property
        def name(self) -> str:
            return self._name

        async def start(self) -> None:
            events.append(f"start:{self._name}")
            if self._hang_start:
                await asyncio.sleep(5.0)

        async def stop(self) -> None:
            events.append(f"stop:{self._name}")

        async def health_check(self) -> HealthReport:
            if self._hang_health:
                await asyncio.sleep(5.0)
            return HealthReport(name=self._name, status=HealthStatus.HEALTHY)

    # CancelledError during boot must still roll back already-started components.
    mgr = LifecycleManager([Comp("db"), Comp("worker", hang_start=True)])
    boot_task = asyncio.create_task(mgr.start_all())
    await asyncio.sleep(0.02)
    boot_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await boot_task
    assert events == ["start:db", "start:worker", "stop:db"]

    # Hung health checks must time out cleanly into UNHEALTHY instead of blocking forever.
    mgr2 = LifecycleManager([Comp("ok"), Comp("stuck", hang_health=True)], health_timeout_seconds=0.02)
    reports = await mgr2.health_check_all()
    assert reports["ok"].status == HealthStatus.HEALTHY
    assert reports["stuck"].status == HealthStatus.UNHEALTHY


def test_settings_logging_async_filter_and_metrics() -> None:
    sec = SecretStr("top-secret")
    assert str(sec) == "***"
    assert repr(sec) == "SecretStr('***')"

    with pytest.raises(ConfigurationError):
        EnvReader({"ARGUS_T": "nan"}).get_float("T", 1.0)

    cfg = CoreSettings.from_env({"ARGUS_LOG_LEVEL": "debug"})
    assert cfg.log_level == "DEBUG"

    buf = io.StringIO()
    configure_logging(level="INFO", stream=buf, clock=FakeClock())
    with use_context(OperationContext.create(correlation_id="c-42")):
        get_logger("unit").info("hello", extra={"n": 1})
    row = json.loads(buf.getvalue().strip())
    assert row["correlation_id"] == "c-42"
    assert row["fields"] == {"n": 1}

    # Async QueueListener runs formatting on a background thread; correlation_id must still be preserved.
    async_buf = io.StringIO()
    async_logger, listener = configure_async_logging(level="INFO", stream=async_buf, clock=FakeClock())
    try:
        with use_context(OperationContext.create(correlation_id="bg-99")):
            async_logger.info("queued")
    finally:
        listener.stop()
    async_row = json.loads(async_buf.getvalue().strip())
    assert async_row["correlation_id"] == "bg-99"

    NOOP_METRICS.increment("noop")
    fm = FakeMetrics()
    clock = FakeClock()
    with measure_duration(fm, "op", clock=clock):
        clock.advance(0.5)
    assert fm.observations == [("op", 0.5, {})]


async def test_lifecycle_rollback_preserves_original_startup_exception() -> None:
    class RollingBack:
        def __init__(self, name: str, *, fail_start: bool = False, fail_stop: bool = False) -> None:
            self._name = name
            self._fail_start = fail_start
            self._fail_stop = fail_stop

        @property
        def name(self) -> str:
            return self._name

        async def start(self) -> None:
            if self._fail_start:
                raise RuntimeError("original startup failure")

        async def stop(self) -> None:
            if self._fail_stop:
                raise OSError("secondary rollback failure")

        async def health_check(self) -> HealthReport:
            return HealthReport(name=self._name, status=HealthStatus.HEALTHY)

    mgr = LifecycleManager(
        [
            RollingBack("a", fail_stop=True),
            RollingBack("b", fail_start=True),
        ]
    )
    with pytest.raises(RuntimeError, match="original startup failure") as exc_info:
        await mgr.start_all()
    assert any("Rollback error during stop_all" in note for note in exc_info.value.__notes__)
