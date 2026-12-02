# Unit tests for argus_forge.core modules.
from __future__ import annotations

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
from argus_forge.core.logging import configure_logging, get_logger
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


async def test_lifecycle_rollback_and_lifo_stop() -> None:
    events: list[str] = []

    class Comp:
        def __init__(self, name: str, *, fail_start: bool = False, fail_stop: bool = False) -> None:
            self._name = name
            self._fail_start = fail_start
            self._fail_stop = fail_stop

        @property
        def name(self) -> str:
            return self._name

        async def start(self) -> None:
            events.append(f"start:{self._name}")
            if self._fail_start:
                raise RuntimeError("boom")

        async def stop(self) -> None:
            events.append(f"stop:{self._name}")
            if self._fail_stop:
                raise RuntimeError("stop boom")

        async def health_check(self) -> HealthReport:
            return HealthReport(name=self._name, status=HealthStatus.HEALTHY)

    mgr = LifecycleManager([Comp("db"), Comp("worker", fail_start=True)])
    with pytest.raises(RuntimeError):
        await mgr.start_all()
    assert events == ["start:db", "start:worker", "stop:db"]


def test_settings_logging_and_metrics() -> None:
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

    NOOP_METRICS.increment("noop")
    fm = FakeMetrics()
    clock = FakeClock()
    with measure_duration(fm, "op", clock=clock):
        clock.advance(0.5)
    assert fm.observations == [("op", 0.5, {})]
