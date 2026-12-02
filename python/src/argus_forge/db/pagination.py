# Keyset (cursor) pagination with composite tie-breaking and documented offset fallback.
from __future__ import annotations

import base64
import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Generic, TypeVar

from sqlalchemy import Select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from argus_forge.core.errors import ConfigurationError

T = TypeVar("T")

_CURSOR_VERSION = 1


class CursorDirection(StrEnum):
    ASC = "asc"
    DESC = "desc"


@dataclass(frozen=True, slots=True)
class DecodedCursor:
    values: list[Any]
    direction: CursorDirection


@dataclass(frozen=True, slots=True)
class KeysetPage(Generic[T]):
    items: list[T]
    next_cursor: str | None
    has_more: bool


@dataclass(frozen=True, slots=True)
class OffsetPage(Generic[T]):
    items: list[T]
    offset: int
    limit: int
    has_more: bool


def encode_cursor(
    values: Sequence[Any],
    *,
    direction: CursorDirection = CursorDirection.ASC,
) -> str:
    payload = {"v": _CURSOR_VERSION, "values": list(values), "direction": str(direction)}
    raw = json.dumps(payload, separators=(",", ":"), default=str).encode("utf-8")
    # Strip '=' padding so cursors stay URL-safe in query strings without percent-encoding.
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def decode_cursor(cursor: str) -> DecodedCursor:
    if not cursor:
        raise ConfigurationError("Pagination cursor must be non-empty")
    try:
        padding = "=" * (-len(cursor) % 4)
        decoded_bytes = base64.urlsafe_b64decode(cursor + padding)
        payload = json.loads(decoded_bytes.decode("utf-8"))
    except Exception as exc:
        raise ConfigurationError("Invalid pagination cursor encoding") from exc

    if not isinstance(payload, dict) or payload.get("v") != _CURSOR_VERSION:
        raise ConfigurationError("Unsupported pagination cursor version")

    values = payload.get("values")
    direction_raw = payload.get("direction")
    if not isinstance(values, list) or not values:
        raise ConfigurationError("Pagination cursor values must be a non-empty list")
    if not isinstance(direction_raw, str):
        raise ConfigurationError("Invalid pagination cursor direction")
    try:
        direction = CursorDirection(direction_raw)
    except ValueError as exc:
        raise ConfigurationError("Invalid pagination cursor direction") from exc

    return DecodedCursor(values=values, direction=direction)


async def paginate_keyset(
    session: AsyncSession,
    stmt: Select[Any],
    *,
    order_columns: Sequence[ColumnElement[Any]],
    extract_cursor_values: Callable[[Any], Sequence[Any]],
    cursor: str | None = None,
    limit: int = 50,
    direction: CursorDirection = CursorDirection.ASC,
) -> KeysetPage[Any]:
    if limit < 1:
        raise ConfigurationError("limit must be >= 1", details={"limit": limit})
    if not order_columns:
        raise ConfigurationError("order_columns must include at least one column (and ideally a unique tie-breaker)")

    ordered_clauses = [col.asc() if direction == CursorDirection.ASC else col.desc() for col in order_columns]
    query = stmt

    if cursor is not None:
        decoded = decode_cursor(cursor)
        if decoded.direction != direction:
            raise ConfigurationError(
                "Cursor direction does not match query direction",
                details={"cursor_direction": str(decoded.direction), "query_direction": str(direction)},
            )
        if len(decoded.values) != len(order_columns):
            raise ConfigurationError(
                "Cursor arity does not match order_columns",
                details={"cursor_arity": len(decoded.values), "expected_arity": len(order_columns)},
            )
        lhs = tuple_(*order_columns)
        rhs = tuple_(*decoded.values)
        # Tuple comparison translates cleanly to Postgres row-value seek (a, b) > (x, y) over composite indexes.
        query = query.where(lhs > rhs if direction == CursorDirection.ASC else lhs < rhs)

    # Fetch limit + 1 to detect whether another page exists without running a separate COUNT(*) scan.
    query = query.order_by(*ordered_clauses).limit(limit + 1)
    rows = list((await session.scalars(query)).all())
    has_more = len(rows) > limit
    items = rows[:limit]
    next_cursor = encode_cursor(extract_cursor_values(items[-1]), direction=direction) if has_more and items else None
    return KeysetPage(items=items, next_cursor=next_cursor, has_more=has_more)


async def paginate_offset(
    session: AsyncSession,
    stmt: Select[Any],
    *,
    offset: int = 0,
    limit: int = 50,
) -> OffsetPage[Any]:
    # Documented fallback only: Postgres still scans and discards `offset` rows on every deep page.
    if offset < 0 or limit < 1:
        raise ConfigurationError("offset must be >= 0 and limit must be >= 1")
    rows = list((await session.scalars(stmt.offset(offset).limit(limit + 1))).all())
    has_more = len(rows) > limit
    return OffsetPage(items=rows[:limit], offset=offset, limit=limit, has_more=has_more)


__all__ = [
    "CursorDirection",
    "DecodedCursor",
    "KeysetPage",
    "OffsetPage",
    "decode_cursor",
    "encode_cursor",
    "paginate_keyset",
    "paginate_offset",
]
