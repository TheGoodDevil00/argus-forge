# Pure in-process idempotency coordinator + store protocol (DB adapter lives in db/idempotency.py).
from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import math
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any, Protocol, TypeVar, runtime_checkable

from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.errors import ConfigurationError, ConflictError, IdempotencyConflictError
from argus_forge.core.metrics import NOOP_METRICS, Metrics

T = TypeVar("T")


class IdempotencyStatus(StrEnum):
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED = "COMPLETED"


@runtime_checkable
class IdempotencyRecordLike(Protocol):
    @property
    def key(self) -> str: ...

    @property
    def request_hash(self) -> str: ...

    @property
    def status(self) -> str: ...

    @property
    def response_payload(self) -> Any: ...


@runtime_checkable
class AcquireOutcomeLike(Protocol):
    @property
    def acquired(self) -> bool: ...

    @property
    def record(self) -> IdempotencyRecordLike | None: ...


@dataclass(frozen=True, slots=True)
class IdempotencyRecord:
    key: str
    request_hash: str
    status: IdempotencyStatus
    response_payload: Any
    created_at: datetime
    expires_at: datetime


@dataclass(frozen=True, slots=True)
class AcquireOutcome:
    acquired: bool
    record: IdempotencyRecord | None = None


@runtime_checkable
class IdempotencyStore(Protocol):
    async def try_acquire(
        self,
        key: str,
        *,
        request_hash: str,
        ttl_seconds: float,
    ) -> AcquireOutcomeLike: ...

    async def complete(
        self,
        key: str,
        *,
        request_hash: str,
        response_payload: Any,
    ) -> None: ...

    async def release(self, key: str, *, request_hash: str) -> None: ...


def compute_request_hash(payload: Any) -> str:
    # Sort keys recursively with strict JSON primitives and unescaped UTF-8 so hashes match Go/Rust byte-for-byte.
    try:
        canonical = json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise ConfigurationError("Idempotency request_payload must be canonical JSON serializable") from exc
    return hashlib.sha256(canonical).hexdigest()


class InMemoryIdempotencyStore:
    def __init__(
        self,
        *,
        max_keys: int | None = 10_000,
        clock: Clock = DEFAULT_CLOCK,
    ) -> None:
        if max_keys is not None and max_keys < 1:
            raise ConfigurationError("max_keys must be >= 1 when set", details={"max_keys": max_keys})
        self._max_keys = max_keys
        self._clock = clock
        self._records: OrderedDict[str, IdempotencyRecord] = OrderedDict()

    def _evict_if_expired(self, key: str, now: datetime) -> IdempotencyRecord | None:
        record = self._records.get(key)
        if record is not None and record.expires_at <= now:
            self._records.pop(key, None)
            return None
        return record

    async def try_acquire(
        self,
        key: str,
        *,
        request_hash: str,
        ttl_seconds: float,
    ) -> AcquireOutcome:
        if not key:
            raise ConfigurationError("Idempotency key must be non-empty")
        if not math.isfinite(ttl_seconds) or ttl_seconds <= 0:
            raise ConfigurationError("ttl_seconds must be a finite number > 0", details={"ttl_seconds": ttl_seconds})
        now = self._clock.utc_now()
        existing = self._evict_if_expired(key, now)
        if existing is not None:
            self._records.move_to_end(key)
            return AcquireOutcome(acquired=False, record=existing)

        if self._max_keys is not None and len(self._records) >= self._max_keys:
            # Prefer evicting expired keys first; fall back to oldest LRU entry to cap memory.
            expired_keys = [k for k, v in self._records.items() if v.expires_at <= now]
            for ek in expired_keys:
                self._records.pop(ek, None)
            if len(self._records) >= self._max_keys:
                self._records.popitem(last=False)

        record = IdempotencyRecord(
            key=key,
            request_hash=request_hash,
            status=IdempotencyStatus.IN_PROGRESS,
            response_payload=None,
            created_at=now,
            expires_at=now + timedelta(seconds=ttl_seconds),
        )
        self._records[key] = record
        return AcquireOutcome(acquired=True, record=record)

    async def complete(
        self,
        key: str,
        *,
        request_hash: str,
        response_payload: Any,
        expected_created_at: datetime | None = None,
    ) -> None:
        existing = self._records.get(key)
        if (
            existing is None
            or existing.request_hash != request_hash
            or existing.status != IdempotencyStatus.IN_PROGRESS
            or (expected_created_at is not None and existing.created_at != expected_created_at)
        ):
            return
        self._records[key] = IdempotencyRecord(
            key=existing.key,
            request_hash=existing.request_hash,
            status=IdempotencyStatus.COMPLETED,
            response_payload=response_payload,
            created_at=existing.created_at,
            expires_at=existing.expires_at,
        )
        self._records.move_to_end(key)

    async def release(
        self,
        key: str,
        *,
        request_hash: str,
        expected_created_at: datetime | None = None,
    ) -> None:
        existing = self._records.get(key)
        if (
            existing is not None
            and existing.request_hash == request_hash
            and existing.status == IdempotencyStatus.IN_PROGRESS
            and (expected_created_at is None or existing.created_at == expected_created_at)
        ):
            self._records.pop(key, None)


class IdempotencyExecutor:
    def __init__(
        self,
        store: IdempotencyStore,
        *,
        ttl_seconds: float = 86_400.0,
        metrics: Metrics = NOOP_METRICS,
    ) -> None:
        if not math.isfinite(ttl_seconds) or ttl_seconds <= 0:
            raise ConfigurationError("ttl_seconds must be a finite number > 0", details={"ttl_seconds": ttl_seconds})
        self._store = store
        self._ttl_seconds = ttl_seconds
        self._metrics = metrics
        self._fenced_complete = "expected_created_at" in inspect.signature(store.complete).parameters
        self._fenced_release = "expected_created_at" in inspect.signature(store.release).parameters

    async def execute(
        self,
        key: str,
        *,
        request_payload: Mapping[str, Any] | Any,
        fn: Callable[[], Awaitable[T]],
    ) -> T:
        if not key:
            raise ConfigurationError("Idempotency key must be non-empty")

        request_hash = compute_request_hash(request_payload)
        outcome = await self._store.try_acquire(
            key,
            request_hash=request_hash,
            ttl_seconds=self._ttl_seconds,
        )
        if not outcome.acquired:
            assert outcome.record is not None
            if outcome.record.request_hash != request_hash:
                self._metrics.increment("idempotency_conflict_total")
                raise IdempotencyConflictError(
                    f"Idempotency key {key!r} already used with a different payload",
                    details={"key": key},
                )
            if str(outcome.record.status) == str(IdempotencyStatus.IN_PROGRESS):
                # Another worker is actively running this exact request right now; caller can retry shortly.
                raise ConflictError(
                    f"Request for idempotency key {key!r} is still in progress",
                    details={"key": key},
                )
            self._metrics.increment("idempotency_replayed_total")
            return outcome.record.response_payload  # type: ignore[no-any-return]

        acquired_at = getattr(outcome.record, "created_at", None) if outcome.record is not None else None

        try:
            result = await fn()
        except BaseException as exc:
            # Shield release so outer Task cancellation does not strand the IN_PROGRESS lock until TTL expiry.
            release_coro = (
                self._store.release(key, request_hash=request_hash, expected_created_at=acquired_at)  # type: ignore[call-arg]
                if self._fenced_release and acquired_at is not None
                else self._store.release(key, request_hash=request_hash)
            )
            release_task = asyncio.create_task(release_coro)
            while not release_task.done():
                try:
                    await asyncio.shield(release_task)
                except asyncio.CancelledError:
                    continue
            # Await cleanly to propagate any unexpected store error unless we're already unwinding BaseException.
            try:
                await release_task
            except Exception:
                if isinstance(exc, Exception):
                    pass
            raise

        if self._fenced_complete and acquired_at is not None:
            await self._store.complete(
                key,
                request_hash=request_hash,
                response_payload=result,
                expected_created_at=acquired_at,  # type: ignore[call-arg]
            )
        else:
            await self._store.complete(key, request_hash=request_hash, response_payload=result)
        self._metrics.increment("idempotency_executed_total")
        return result


__all__ = [
    "AcquireOutcome",
    "AcquireOutcomeLike",
    "IdempotencyExecutor",
    "IdempotencyRecord",
    "IdempotencyRecordLike",
    "IdempotencyStatus",
    "IdempotencyStore",
    "InMemoryIdempotencyStore",
    "compute_request_hash",
]
