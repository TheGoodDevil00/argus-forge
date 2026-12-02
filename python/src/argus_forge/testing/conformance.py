# Loads language-neutral spec/conformance/*.vectors.json files and verifies Python parity.
from __future__ import annotations

import json
import random
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import UUID

from argus_forge.concurrency.idempotency import compute_request_hash
from argus_forge.concurrency.rate_limiter import TokenBucketRateLimiter
from argus_forge.core.errors import CircuitOpenError, ConfigurationError, PermanentError, TransientError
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
    base = default_conformance_dir() if conformance_dir is None else conformance_dir
    path = base / filename
    return json.loads(path.read_text(encoding="utf-8"))  # type: ignore[no-any-return]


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


async def verify_circuit_breaker_vectors(*, conformance_dir: Path | None = None) -> None:
    data = load_vectors("circuit-breaker.vectors.json", conformance_dir=conformance_dir)
    cfg = data["config"]
    clock = FakeClock(monotonic_start=0.0)
    breaker = CircuitBreaker(
        failure_threshold=int(cfg["failure_threshold"]),
        recovery_timeout_seconds=float(cfg["recovery_timeout_seconds"]),
        success_threshold=int(cfg["success_threshold"]),
        half_open_max_calls=int(cfg["half_open_max_calls"]),
        clock=clock,
    )

    async def _ok() -> str:
        return "ok"

    async def _transient() -> str:
        raise TransientError("transient")

    async def _permanent() -> str:
        raise PermanentError("permanent")

    for step in data["steps"]:
        if step["action"] == "advance":
            clock.advance(float(step["seconds"]))
            assert str(breaker.state) == step["expected_state"]
            continue

        outcome = step["outcome"]
        fn = {"ok": _ok, "transient_error": _transient, "permanent_error": _permanent}[outcome]
        allowed = True
        try:
            await breaker.call(fn)
        except CircuitOpenError:
            allowed = False
        except (TransientError, PermanentError):
            pass

        assert allowed is bool(step["expected_allowed"]), step
        assert str(breaker.state) == step["expected_state"], step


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
        assert abs(decision.retry_after_seconds - float(step["expected_retry_after"])) < 1e-6, (step, decision)


def _hydrate_vector_value(raw: Any) -> Any:
    if isinstance(raw, dict):
        if raw.get("type") == "datetime":
            return datetime.fromisoformat(raw["value"])
        if raw.get("type") == "uuid":
            return UUID(raw["value"])
    return raw


def verify_keyset_pagination_vectors(*, conformance_dir: Path | None = None) -> None:
    data = load_vectors("keyset-pagination.vectors.json", conformance_dir=conformance_dir)
    for item in data["round_trips"]:
        direction = CursorDirection(item["direction"])
        values = [_hydrate_vector_value(v) for v in item["values"]]
        encoded = encode_cursor(values, direction=direction)
        decoded = decode_cursor(encoded)
        assert decoded.values == values
        assert decoded.direction == direction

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
        assert digest == case["expected_sha256"], (case["name"], digest)


__all__ = [
    "default_conformance_dir",
    "load_vectors",
    "verify_circuit_breaker_vectors",
    "verify_idempotency_vectors",
    "verify_keyset_pagination_vectors",
    "verify_rate_limiter_vectors",
    "verify_retry_backoff_vectors",
    "verify_smtp_classify_vectors",
]
