# Ensures retried non-idempotent operations (charges, signups, emails) execute at most once per key.
from __future__ import annotations

import hashlib
import json
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any, Protocol, TypeVar, runtime_checkable

from sqlalchemy import Column, DateTime, MetaData, String, Table, delete, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.errors import ConfigurationError, ConflictError, IdempotencyConflictError
from argus_forge.core.metrics import NOOP_METRICS, Metrics

T = TypeVar("T")


class IdempotencyStatus(StrEnum):
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED = "COMPLETED"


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
    ) -> AcquireOutcome: ...

    async def complete(
        self,
        key: str,
        *,
        request_hash: str,
        response_payload: Any,
    ) -> None: ...

    async def release(self, key: str, *, request_hash: str) -> None: ...


def compute_request_hash(payload: Any) -> str:
    # Sort keys and use compact separators so semantically identical dicts hash identically regardless of order.
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


class InMemoryIdempotencyStore:
    def __init__(self, *, clock: Clock = DEFAULT_CLOCK) -> None:
        self._clock = clock
        self._records: dict[str, IdempotencyRecord] = {}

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
        now = self._clock.utc_now()
        existing = self._evict_if_expired(key, now)
        if existing is not None:
            return AcquireOutcome(acquired=False, record=existing)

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
    ) -> None:
        existing = self._records.get(key)
        if existing is None or existing.request_hash != request_hash:
            return
        self._records[key] = IdempotencyRecord(
            key=existing.key,
            request_hash=existing.request_hash,
            status=IdempotencyStatus.COMPLETED,
            response_payload=response_payload,
            created_at=existing.created_at,
            expires_at=existing.expires_at,
        )

    async def release(self, key: str, *, request_hash: str) -> None:
        existing = self._records.get(key)
        if existing is not None and existing.request_hash == request_hash and existing.status == IdempotencyStatus.IN_PROGRESS:
            self._records.pop(key, None)


_METADATA = MetaData()

idempotency_keys_table = Table(
    "argus_idempotency_keys",
    _METADATA,
    Column("key", String(255), primary_key=True),
    Column("request_hash", String(64), nullable=False),
    Column("status", String(32), nullable=False),
    Column("response_json", String, nullable=True),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("expires_at", DateTime(timezone=True), nullable=False),
)


class PostgresIdempotencyStore:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        clock: Clock = DEFAULT_CLOCK,
    ) -> None:
        self._session_factory = session_factory
        self._clock = clock

    async def try_acquire(
        self,
        key: str,
        *,
        request_hash: str,
        ttl_seconds: float,
    ) -> AcquireOutcome:
        now = self._clock.utc_now()
        expires_at = now + timedelta(seconds=ttl_seconds)
        async with self._session_factory() as session:
            async with session.begin():
                # Prune an expired row for this key first so expired keys can be safely reused.
                await session.execute(
                    delete(idempotency_keys_table).where(
                        idempotency_keys_table.c.key == key,
                        idempotency_keys_table.c.expires_at <= now,
                    )
                )
                stmt = (
                    pg_insert(idempotency_keys_table)
                    .values(
                        key=key,
                        request_hash=request_hash,
                        status=str(IdempotencyStatus.IN_PROGRESS),
                        response_json=None,
                        created_at=now,
                        expires_at=expires_at,
                    )
                    .on_conflict_do_nothing(index_elements=[idempotency_keys_table.c.key])
                    .returning(idempotency_keys_table.c.key)
                )
                inserted = (await session.execute(stmt)).scalar_one_or_none()
                if inserted is not None:
                    return AcquireOutcome(
                        acquired=True,
                        record=IdempotencyRecord(
                            key=key,
                            request_hash=request_hash,
                            status=IdempotencyStatus.IN_PROGRESS,
                            response_payload=None,
                            created_at=now,
                            expires_at=expires_at,
                        ),
                    )
                row = (
                    await session.execute(
                        select(idempotency_keys_table).where(idempotency_keys_table.c.key == key)
                    )
                ).mappings().one()
                return AcquireOutcome(
                    acquired=False,
                    record=IdempotencyRecord(
                        key=row["key"],
                        request_hash=row["request_hash"],
                        status=IdempotencyStatus(row["status"]),
                        response_payload=json.loads(row["response_json"]) if row["response_json"] is not None else None,
                        created_at=row["created_at"],
                        expires_at=row["expires_at"],
                    ),
                )

    async def complete(
        self,
        key: str,
        *,
        request_hash: str,
        response_payload: Any,
    ) -> None:
        encoded = json.dumps(response_payload, separators=(",", ":"))
        async with self._session_factory() as session:
            async with session.begin():
                await session.execute(
                    idempotency_keys_table.update()
                    .where(
                        idempotency_keys_table.c.key == key,
                        idempotency_keys_table.c.request_hash == request_hash,
                    )
                    .values(status=str(IdempotencyStatus.COMPLETED), response_json=encoded)
                )

    async def release(self, key: str, *, request_hash: str) -> None:
        async with self._session_factory() as session:
            async with session.begin():
                await session.execute(
                    delete(idempotency_keys_table).where(
                        idempotency_keys_table.c.key == key,
                        idempotency_keys_table.c.request_hash == request_hash,
                        idempotency_keys_table.c.status == str(IdempotencyStatus.IN_PROGRESS),
                    )
                )


class IdempotencyExecutor:
    def __init__(
        self,
        store: IdempotencyStore,
        *,
        ttl_seconds: float = 86_400.0,
        metrics: Metrics = NOOP_METRICS,
    ) -> None:
        if ttl_seconds <= 0:
            raise ConfigurationError("ttl_seconds must be > 0", details={"ttl_seconds": ttl_seconds})
        self._store = store
        self._ttl_seconds = ttl_seconds
        self._metrics = metrics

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
            if outcome.record.status == IdempotencyStatus.IN_PROGRESS:
                # Another worker is actively running this exact request right now; caller can retry shortly.
                raise ConflictError(
                    f"Request for idempotency key {key!r} is still in progress",
                    details={"key": key},
                )
            self._metrics.increment("idempotency_replayed_total")
            return outcome.record.response_payload  # type: ignore[no-any-return]

        try:
            result = await fn()
        except BaseException:
            # Release lock so a transient crash or cancellation allows the caller to safely retry with the same key.
            await self._store.release(key, request_hash=request_hash)
            raise

        await self._store.complete(key, request_hash=request_hash, response_payload=result)
        self._metrics.increment("idempotency_executed_total")
        return result


__all__ = [
    "AcquireOutcome",
    "IdempotencyExecutor",
    "IdempotencyRecord",
    "IdempotencyStatus",
    "IdempotencyStore",
    "InMemoryIdempotencyStore",
    "PostgresIdempotencyStore",
    "compute_request_hash",
    "idempotency_keys_table",
]
