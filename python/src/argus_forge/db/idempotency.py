# Postgres-backed IdempotencyStore adapter living cleanly inside db/ without cross-layer cycles.
from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, TypeVar

from sqlalchemy import (
    Column,
    DateTime,
    MetaData,
    RowMapping,
    String,
    Table,
    bindparam,
    delete,
    exists,
    func,
    literal,
    select,
    text,
    union_all,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from argus_forge.core.clock import DEFAULT_CLOCK, Clock
from argus_forge.core.errors import ConfigurationError, ConflictError, IdempotencyConflictError
from argus_forge.core.metrics import NOOP_METRICS, Metrics

from .session import IsolationLevel, session_scope

T = TypeVar("T")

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


@dataclass(frozen=True, slots=True)
class PgIdempotencyRecord:
    key: str
    request_hash: str
    status: str
    response_payload: Any
    created_at: datetime
    expires_at: datetime


@dataclass(frozen=True, slots=True)
class PgAcquireOutcome:
    acquired: bool
    record: PgIdempotencyRecord | None = None


def _canonical_request_hash(payload: Any) -> str:
    # Mirror concurrency/idempotency.compute_request_hash without breaking db/import-linter boundaries.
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


def _serialize_response_json(payload: Any) -> str:
    # Fail loudly with ConfigurationError instead of letting NaN/non-JSON Python objects fail unmapped.
    try:
        return json.dumps(
            payload,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise ConfigurationError("Idempotency response_payload must be strict JSON serializable") from exc


def _build_acquire_or_get_stmt(
    *,
    key: str,
    request_hash: str,
    now_expr: Any,
    expires_expr: Any,
) -> Any:
    """Build a single-statement Postgres CTE that inserts, reclaims expired rows, or reads active state."""
    t = idempotency_keys_table
    ins = pg_insert(t).values(
        key=key,
        request_hash=request_hash,
        status="IN_PROGRESS",
        response_json=None,
        created_at=now_expr,
        expires_at=expires_expr,
    )
    upsert = (
        ins.on_conflict_do_update(
            index_elements=[t.c.key],
            set_={
                "request_hash": ins.excluded.request_hash,
                "status": ins.excluded.status,
                "response_json": None,
                "created_at": ins.excluded.created_at,
                "expires_at": ins.excluded.expires_at,
            },
            where=(t.c.expires_at <= now_expr),
        )
        .returning(
            literal(True).label("acquired"),
            t.c.key,
            t.c.request_hash,
            t.c.status,
            t.c.response_json,
            t.c.created_at,
            t.c.expires_at,
        )
        .cte("upsert")
    )
    existing = select(
        literal(False).label("acquired"),
        t.c.key,
        t.c.request_hash,
        t.c.status,
        t.c.response_json,
        t.c.created_at,
        t.c.expires_at,
    ).where(t.c.key == key, ~exists(select(1).select_from(upsert)))
    return union_all(select(upsert), existing)


def _clock_bounds(clock: Clock, ttl_seconds: float) -> tuple[Any, Any]:
    """Use Postgres server clock_timestamp() for the default system clock to avoid cross-node skew."""
    if clock is DEFAULT_CLOCK:
        db_now = func.clock_timestamp()
        db_expires = db_now + text("make_interval(secs => :ttl_secs)").bindparams(
            bindparam("ttl_secs", float(ttl_seconds))
        )
        return db_now, db_expires
    now = clock.utc_now()
    return now, now + timedelta(seconds=ttl_seconds)


def _row_to_outcome(row: RowMapping, *, acquired_override: bool | None = None) -> PgAcquireOutcome:
    acquired = bool(row["acquired"]) if acquired_override is None else acquired_override
    return PgAcquireOutcome(
        acquired=acquired,
        record=PgIdempotencyRecord(
            key=str(row["key"]),
            request_hash=str(row["request_hash"]),
            status=str(row["status"]),
            response_payload=(
                json.loads(str(row["response_json"])) if row["response_json"] is not None else None
            ),
            created_at=row["created_at"],
            expires_at=row["expires_at"],
        ),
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
    ) -> PgAcquireOutcome:
        if not key:
            raise ConfigurationError("Idempotency key must be non-empty")

        # Retry loop handles MVCC snapshot races (or REPEATABLE READ contention) when a peer commits/releases mid-flight.
        for _ in range(5):
            now_expr, expires_expr = _clock_bounds(self._clock, ttl_seconds)
            stmt = _build_acquire_or_get_stmt(
                key=key,
                request_hash=request_hash,
                now_expr=now_expr,
                expires_expr=expires_expr,
            )
            async with session_scope(self._session_factory) as session:
                row = (await session.execute(stmt)).mappings().one_or_none()
                if row is not None:
                    return _row_to_outcome(row)
                # Under READ COMMITTED, a second SELECT in the same session refreshes the statement snapshot after peer commit.
                fallback_row = (
                    await session.execute(
                        select(idempotency_keys_table).where(idempotency_keys_table.c.key == key)
                    )
                ).mappings().one_or_none()
                if fallback_row is not None:
                    return _row_to_outcome(fallback_row, acquired_override=False)
        raise ConflictError(
            "Unable to acquire idempotency key after concurrent contention",
            details={"key": key},
        )

    async def complete(
        self,
        key: str,
        *,
        request_hash: str,
        response_payload: Any,
        expected_created_at: datetime | None = None,
    ) -> None:
        encoded = _serialize_response_json(response_payload)
        filters = [
            idempotency_keys_table.c.key == key,
            idempotency_keys_table.c.request_hash == request_hash,
            idempotency_keys_table.c.status == "IN_PROGRESS",
        ]
        if expected_created_at is not None:
            filters.append(idempotency_keys_table.c.created_at == expected_created_at)
        async with session_scope(self._session_factory) as session:
            await session.execute(
                idempotency_keys_table.update()
                .where(*filters)
                .values(status="COMPLETED", response_json=encoded)
            )

    async def release(
        self,
        key: str,
        *,
        request_hash: str,
        expected_created_at: datetime | None = None,
    ) -> None:
        filters = [
            idempotency_keys_table.c.key == key,
            idempotency_keys_table.c.request_hash == request_hash,
            idempotency_keys_table.c.status == "IN_PROGRESS",
        ]
        if expected_created_at is not None:
            filters.append(idempotency_keys_table.c.created_at == expected_created_at)
        async with session_scope(self._session_factory) as session:
            await session.execute(delete(idempotency_keys_table).where(*filters))

    async def cleanup_expired(self, *, batch_size: int = 1000) -> int:
        """Delete up to batch_size expired keys out-of-band so hot requests skip DELETE."""
        if batch_size < 1:
            raise ConfigurationError("batch_size must be >= 1", details={"batch_size": batch_size})
        now_expr = func.clock_timestamp() if self._clock is DEFAULT_CLOCK else self._clock.utc_now()
        stale_keys = select(idempotency_keys_table.c.key).where(idempotency_keys_table.c.expires_at <= now_expr).limit(
            batch_size
        )
        async with session_scope(self._session_factory) as session:
            res = await session.execute(
                delete(idempotency_keys_table).where(idempotency_keys_table.c.key.in_(stale_keys))
            )
            return int(res.rowcount or 0)  # type: ignore[attr-defined]


async def execute_idempotent_tx(
    session_factory: async_sessionmaker[AsyncSession],
    key: str,
    *,
    request_payload: Mapping[str, Any] | Any,
    fn: Callable[[AsyncSession], Awaitable[T]],
    ttl_seconds: float = 86_400.0,
    isolation_level: IsolationLevel | None = None,
    clock: Clock = DEFAULT_CLOCK,
    metrics: Metrics = NOOP_METRICS,
) -> T:
    """Execute DB-only work inside a single atomic transaction guarded by Postgres idempotency.

    Do NOT perform external network/HTTP/SMTP calls inside ``fn``; use ``IdempotencyExecutor``
    for workflows that span non-transactional I/O.
    """
    if not key:
        raise ConfigurationError("Idempotency key must be non-empty")
    if not math.isfinite(ttl_seconds) or ttl_seconds <= 0:
        raise ConfigurationError(
            "ttl_seconds must be a finite number > 0",
            details={"ttl_seconds": ttl_seconds},
        )

    request_hash = _canonical_request_hash(request_payload)
    can_reselect_in_tx = isolation_level in (None, IsolationLevel.READ_COMMITTED)

    for _ in range(5):
        now_expr, expires_expr = _clock_bounds(clock, ttl_seconds)
        stmt = _build_acquire_or_get_stmt(
            key=key,
            request_hash=request_hash,
            now_expr=now_expr,
            expires_expr=expires_expr,
        )
        async with session_scope(session_factory, isolation_level=isolation_level) as session:
            row = (await session.execute(stmt)).mappings().one_or_none()
            outcome: PgAcquireOutcome | None = None
            if row is not None:
                outcome = _row_to_outcome(row)
            elif can_reselect_in_tx:
                # Under READ COMMITTED, re-read immediately inside the same session after peer commit.
                fallback_row = (
                    await session.execute(
                        select(idempotency_keys_table).where(idempotency_keys_table.c.key == key)
                    )
                ).mappings().one_or_none()
                if fallback_row is not None:
                    outcome = _row_to_outcome(fallback_row, acquired_override=False)

            if outcome is None:
                continue

            if not outcome.acquired:
                assert outcome.record is not None
                if outcome.record.request_hash != request_hash:
                    metrics.increment("idempotency_conflict_total")
                    raise IdempotencyConflictError(
                        f"Idempotency key {key!r} already used with a different payload",
                        details={"key": key},
                    )
                if outcome.record.status == "IN_PROGRESS":
                    raise ConflictError(
                        f"Request for idempotency key {key!r} is still in progress",
                        details={"key": key},
                    )
                metrics.increment("idempotency_replayed_total")
                return outcome.record.response_payload  # type: ignore[no-any-return]

            result = await fn(session)
            encoded = _serialize_response_json(result)
            await session.execute(
                idempotency_keys_table.update()
                .where(
                    idempotency_keys_table.c.key == key,
                    idempotency_keys_table.c.request_hash == request_hash,
                )
                .values(status="COMPLETED", response_json=encoded)
            )
            metrics.increment("idempotency_executed_total")
            return result

    raise ConflictError(
        "Unable to acquire idempotency key after concurrent contention",
        details={"key": key},
    )


__all__ = [
    "PgAcquireOutcome",
    "PgIdempotencyRecord",
    "PostgresIdempotencyStore",
    "execute_idempotent_tx",
    "idempotency_keys_table",
]
