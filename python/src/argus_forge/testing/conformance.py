# Loads language-neutral spec/conformance/*.vectors.json files and verifies Python parity.
from __future__ import annotations

import asyncio
import contextlib
import json
import random
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

from argus_forge.concurrency.idempotency import compute_request_hash as concurrency_request_hash
from argus_forge.concurrency.rate_limiter import TokenBucketRateLimiter
from argus_forge.core.errors import (
    ArgusError,
    BackpressureError,
    CircuitOpenError,
    ConfigurationError,
    ConflictError,
    ErrorCode,
    ExternalDependencyError,
    IdempotencyConflictError,
    NotFoundError,
    OperationCanceledError,
    OperationTimeoutError,
    PermanentError,
    RetryExhaustedError,
    TransientError,
    http_status_for_error,
)
from argus_forge.core.idempotency import compute_request_hash
from argus_forge.db.pagination import CursorDirection, decode_cursor, encode_cursor
from argus_forge.mail.classify import classify_smtp_reply
from argus_forge.resilience.backoff import (
    BackoffStrategy,
    DecorrelatedJitterBackoff,
    ExponentialBackoff,
    FixedBackoff,
)
from argus_forge.resilience.circuit_breaker import CircuitBreaker

from .fakes import FakeClock


def default_conformance_dir() -> Path:
    # Resolves <repo>/spec/conformance from python/src/argus_forge/testing/conformance.py.
    return Path(__file__).resolve().parents[4] / "spec" / "conformance"


def load_vectors(filename: str, *, conformance_dir: Path | None = None) -> dict[str, Any]:
    root = default_conformance_dir() if conformance_dir is None else conformance_dir
    path = root / filename
    return dict(json.loads(path.read_text(encoding="utf-8")))


def verify_retry_backoff_vectors(*, conformance_dir: Path | None = None) -> None:
    data = load_vectors("retry-backoff.vectors.json", conformance_dir=conformance_dir)
    for vec in data["vectors"]:
        cfg = vec["config"]
        strategy: BackoffStrategy
        if vec["strategy"] == "fixed":
            strategy = FixedBackoff(delay_seconds=float(cfg["delay_seconds"]))
        elif vec["strategy"] == "exponential":
            rng = random.Random(cfg["seed"]) if "seed" in cfg else random.Random()
            strategy = ExponentialBackoff(
                base_seconds=float(cfg["base_seconds"]),
                max_seconds=float(cfg["max_seconds"]),
                multiplier=float(cfg["multiplier"]),
                jitter=bool(cfg["jitter"]),
                rng=rng,
            )
        elif vec["strategy"] == "decorrelated_jitter":
            rng = random.Random(cfg["seed"]) if "seed" in cfg else random.Random()
            strategy = DecorrelatedJitterBackoff(
                base_seconds=float(cfg["base_seconds"]),
                max_seconds=float(cfg["max_seconds"]),
                rng=rng,
            )
        else:
            raise AssertionError(f"Unknown strategy {vec['strategy']!r}")

        prev_delay: float | None = None
        for case in vec["cases"]:
            delay = strategy.next_delay(int(case["attempt"]), prev_delay=prev_delay)
            prev_delay = delay
            if "expected" in case:
                assert abs(delay - float(case["expected"])) < 1e-9, (vec["name"], case, delay)
            else:
                assert float(case["min"]) <= delay <= float(case["max"]), (vec["name"], case, delay)


async def _run_breaker_scenario(scenario: dict[str, Any]) -> None:
    cfg = scenario["config"]
    clock = FakeClock(monotonic_start=0.0)
    breaker = CircuitBreaker(
        name=str(scenario.get("name", "conformance")),
        failure_threshold=int(cfg["failure_threshold"]),
        recovery_timeout_seconds=float(cfg["recovery_timeout_seconds"]),
        success_threshold=int(cfg["success_threshold"]),
        half_open_max_calls=int(cfg["half_open_max_calls"]),
        clock=clock,
    )

    async def _outcome_fn(outcome: str) -> str:
        if outcome == "ok":
            return "ok"
        if outcome == "transient_error":
            raise TransientError("transient")
        raise PermanentError("permanent")

    probes: dict[str, tuple[asyncio.Task[str], asyncio.Event, dict[str, str]]] = {}
    try:
        for step in scenario["steps"]:
            action = step["action"]
            if action == "advance":
                clock.advance(float(step["seconds"]))
                assert str(breaker.state) == step["expected_state"], (scenario.get("name"), step)
            elif action == "call":
                allowed = True
                outcome_name = str(step["outcome"])

                async def _call_fn(outcome: str = outcome_name) -> str:
                    return await _outcome_fn(outcome)

                try:
                    await breaker.call(_call_fn)
                except CircuitOpenError:
                    allowed = False
                except (TransientError, PermanentError):
                    pass
                assert allowed is bool(step["expected_allowed"]), (scenario.get("name"), step)
                assert str(breaker.state) == step["expected_state"], (scenario.get("name"), step)
            elif action == "start_probe":
                probe_id = str(step["probe_id"])
                gate = asyncio.Event()
                outcome_box: dict[str, str] = {"outcome": "ok"}

                async def _held(g: asyncio.Event = gate, box: dict[str, str] = outcome_box) -> str:
                    await g.wait()
                    return await _outcome_fn(box["outcome"])

                task = asyncio.create_task(breaker.call(_held))
                await asyncio.sleep(0)
                await asyncio.sleep(0)
                allowed = True
                if task.done():
                    exc = task.exception()
                    if isinstance(exc, CircuitOpenError):
                        allowed = False
                else:
                    probes[probe_id] = (task, gate, outcome_box)
                assert allowed is bool(step["expected_allowed"]), (scenario.get("name"), step)
                assert str(breaker.state) == step["expected_state"], (scenario.get("name"), step)
            elif action == "cancel_probe":
                task, _, _ = probes.pop(str(step["probe_id"]))
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
                assert str(breaker.state) == step["expected_state"], (scenario.get("name"), step)
            elif action == "finish_probe":
                task, gate, outcome_box = probes.pop(str(step["probe_id"]))
                outcome_box["outcome"] = str(step["outcome"])
                gate.set()
                with contextlib.suppress(TransientError, PermanentError):
                    await task
                assert str(breaker.state) == step["expected_state"], (scenario.get("name"), step)
            else:
                raise ValueError(f"Unsupported circuit breaker conformance action: {action!r}")
    finally:
        for task, _, _ in probes.values():
            task.cancel()
        if probes:
            await asyncio.gather(*(t for t, _, _ in probes.values()), return_exceptions=True)


async def verify_circuit_breaker_vectors(*, conformance_dir: Path | None = None) -> None:
    data = load_vectors("circuit-breaker.vectors.json", conformance_dir=conformance_dir)
    scenarios = data["scenarios"] if "scenarios" in data else [data]
    for scenario in scenarios:
        await _run_breaker_scenario(scenario)


async def verify_rate_limiter_vectors(*, conformance_dir: Path | None = None) -> None:
    data = load_vectors("rate-limiter.vectors.json", conformance_dir=conformance_dir)
    cfg = data["config"]
    clock = FakeClock(monotonic_start=0.0)
    limiter = TokenBucketRateLimiter(
        rate_per_second=float(cfg["rate_per_second"]),
        capacity=float(cfg["capacity"]),
        clock=clock,
    )
    for step in data["steps"]:
        target_t = float(step["at"])
        clock.advance(target_t - clock.monotonic())
        decision = await limiter.allow(str(step["key"]), tokens=float(step["tokens"]))
        assert decision.allowed is bool(step["expected_allowed"]), (step, decision)
        assert abs(decision.remaining - float(step["expected_remaining"])) < 1e-6, (step, decision)
        assert abs(decision.retry_after_seconds - float(step["expected_retry_after"])) < 1e-6, (
            step,
            decision,
        )


def _hydrate_vector_value(raw: Any) -> Any:
    if isinstance(raw, dict):
        tag = raw.get("type")
        if tag == "datetime":
            return datetime.fromisoformat(raw["value"])
        if tag == "date":
            return date.fromisoformat(raw["value"])
        if tag == "uuid":
            return UUID(raw["value"])
        if tag == "decimal":
            return Decimal(raw["value"])
    return raw


def verify_keyset_pagination_vectors(*, conformance_dir: Path | None = None) -> None:
    data = load_vectors("keyset-pagination.vectors.json", conformance_dir=conformance_dir)
    for item in data["round_trips"]:
        direction = CursorDirection(item["direction"])
        raw_dirs = item.get("directions")
        directions = [CursorDirection(d) for d in raw_dirs] if raw_dirs is not None else None
        values = [_hydrate_vector_value(v) for v in item["values"]]
        encoded = encode_cursor(values, direction=direction, directions=directions)
        if "expected_cursor" in item:
            assert encoded == item["expected_cursor"], (item, encoded)
        decoded = decode_cursor(encoded)
        assert decoded.values == values
        assert decoded.direction == direction
        if directions is not None:
            assert decoded.directions == tuple(directions)

    for bad_cursor in data["invalid_cursors"]:
        try:
            decode_cursor(bad_cursor)
            raise AssertionError(f"Expected ConfigurationError for cursor {bad_cursor!r}")
        except ConfigurationError:
            pass


def verify_smtp_classify_vectors(*, conformance_dir: Path | None = None) -> None:
    data = load_vectors("smtp-classify.vectors.json", conformance_dir=conformance_dir)
    for case in data["cases"]:
        result = classify_smtp_reply(
            int(case["code"]),
            str(case["message"]),
            enhanced_code=case["enhanced"],
        )
        assert str(result.outcome) == case["expected"], (case, result)


def verify_idempotency_vectors(*, conformance_dir: Path | None = None) -> None:
    data = load_vectors("idempotency.vectors.json", conformance_dir=conformance_dir)
    for case in data["cases"]:
        digest = compute_request_hash(case["payload"])
        compat_digest = concurrency_request_hash(case["payload"])
        assert digest == case["expected_sha256"], (case["name"], digest)
        assert compat_digest == case["expected_sha256"], (case["name"], compat_digest)

    for bad in ({"bad": {1, 2}}, {"bad": float("nan")}):
        for fn in (compute_request_hash, concurrency_request_hash):
            try:
                fn(bad)
                raise AssertionError(f"Expected ConfigurationError for non-JSON payload {bad!r}")
            except ConfigurationError:
                pass


def verify_error_vectors(*, conformance_dir: Path | None = None) -> None:
    error_classes: dict[ErrorCode, type[ArgusError]] = {
        ErrorCode.UNKNOWN: PermanentError,
        ErrorCode.CONFIGURATION: ConfigurationError,
        ErrorCode.TIMEOUT: OperationTimeoutError,
        ErrorCode.CANCELED: OperationCanceledError,
        ErrorCode.BACKPRESSURE: BackpressureError,
        ErrorCode.RATE_LIMIT: TransientError,
        ErrorCode.CIRCUIT_OPEN: CircuitOpenError,
        ErrorCode.RETRY_EXHAUSTED: RetryExhaustedError,
        ErrorCode.CONFLICT: ConflictError,
        ErrorCode.NOT_FOUND: NotFoundError,
        ErrorCode.IDEMPOTENCY_CONFLICT: IdempotencyConflictError,
        ErrorCode.EXTERNAL_DEPENDENCY: ExternalDependencyError,
    }
    data = load_vectors("errors.vectors.json", conformance_dir=conformance_dir)
    seen: set[ErrorCode] = set()
    for case in data["cases"]:
        code = ErrorCode(case["code"])
        seen.add(code)
        assert error_classes[code].default_retryable is bool(case["default_retryable"]), case
        assert http_status_for_error(code) == int(case["http_status"]), case
    assert seen == set(ErrorCode)


__all__ = [
    "default_conformance_dir",
    "load_vectors",
    "verify_circuit_breaker_vectors",
    "verify_error_vectors",
    "verify_idempotency_vectors",
    "verify_keyset_pagination_vectors",
    "verify_rate_limiter_vectors",
    "verify_retry_backoff_vectors",
    "verify_smtp_classify_vectors",
]
