# Keyset (cursor) pagination with typed datetime/UUID codecs, mixed sort directions, and offset fallback.
from __future__ import annotations

import base64
import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any, Generic, TypeVar
from uuid import UUID

from sqlalchemy import Select, and_, or_, tuple_
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from argus_forge.core.errors import ConfigurationError

T = TypeVar("T")

_CURSOR_VERSION = 1
_TYPE_TAG_KEY = "__argus_t__"


class CursorDirection(StrEnum):
    ASC = "asc"
    DESC = "desc"


@dataclass(frozen=True, slots=True)
class OrderSpec:
    column: ColumnElement[Any]
    direction: CursorDirection = CursorDirection.ASC


@dataclass(frozen=True, slots=True)
class DecodedCursor:
    values: list[Any]
    direction: CursorDirection
    directions: tuple[CursorDirection, ...] = ()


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


def _encode_value(value: Any) -> Any:
    if isinstance(value, datetime):
        return {_TYPE_TAG_KEY: "datetime", "v": value.isoformat()}
    if isinstance(value, date):
        return {_TYPE_TAG_KEY: "date", "v": value.isoformat()}
    if isinstance(value, UUID):
        return {_TYPE_TAG_KEY: "uuid", "v": str(value)}
    if isinstance(value, Decimal):
        return {_TYPE_TAG_KEY: "decimal", "v": str(value)}
    return value


def _decode_value(raw: Any) -> Any:
    if isinstance(raw, dict) and _TYPE_TAG_KEY in raw:
        tag = raw[_TYPE_TAG_KEY]
        val = raw.get("v")
        if not isinstance(val, str):
            raise ConfigurationError("Invalid typed cursor value")
        try:
            if tag == "datetime":
                return datetime.fromisoformat(val)
            if tag == "date":
                return date.fromisoformat(val)
            if tag == "uuid":
                return UUID(val)
            if tag == "decimal":
                return Decimal(val)
        except Exception as exc:
            raise ConfigurationError("Malformed typed cursor value") from exc
        raise ConfigurationError(f"Unsupported cursor value type tag {tag!r}")
    return raw


def encode_cursor(
    values: Sequence[Any],
    *,
    direction: CursorDirection = CursorDirection.ASC,
    directions: Sequence[CursorDirection] | None = None,
) -> str:
    encoded_values = [_encode_value(v) for v in values]
    payload: dict[str, Any] = {
        "v": _CURSOR_VERSION,
        "values": encoded_values,
        "direction": str(direction),
    }
    if directions is not None:
        if len(directions) != len(encoded_values):
            raise ConfigurationError("directions length must match values length")
        payload["directions"] = [str(d) for d in directions]

    raw = json.dumps(payload, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")
    # Strip '=' padding so cursors stay URL-safe in query strings without percent-encoding.
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def decode_cursor(cursor: str) -> DecodedCursor:
    if not cursor or not isinstance(cursor, str):
        raise ConfigurationError("Pagination cursor must be non-empty")
    if len(cursor) % 4 == 1:
        raise ConfigurationError("Invalid pagination cursor encoding")
    try:
        padding = "=" * (-len(cursor) % 4)
        # b64decode(..., altchars=b"-_", validate=True) strictly rejects non-Base64 trailing garbage (e.g., "!!!").
        decoded_bytes = base64.b64decode((cursor + padding).encode("ascii"), altchars=b"-_", validate=True)
        payload = json.loads(decoded_bytes.decode("utf-8"))
    except Exception as exc:
        raise ConfigurationError("Invalid pagination cursor encoding") from exc

    # Reject bools (`True == 1` in Python!) by requiring exact `int` type for version.
    version = payload.get("v") if isinstance(payload, dict) else None
    if not isinstance(payload, dict) or type(version) is not int or version != _CURSOR_VERSION:
        raise ConfigurationError("Unsupported pagination cursor version")

    raw_values = payload.get("values")
    direction_raw = payload.get("direction")
    if not isinstance(raw_values, list) or not raw_values:
        raise ConfigurationError("Pagination cursor values must be a non-empty list")
    if not isinstance(direction_raw, str):
        raise ConfigurationError("Invalid pagination cursor direction")
    try:
        direction = CursorDirection(direction_raw)
    except ValueError as exc:
        raise ConfigurationError("Invalid pagination cursor direction") from exc

    raw_dirs = payload.get("directions")
    parsed_dirs: tuple[CursorDirection, ...] = ()
    if raw_dirs is not None:
        if not isinstance(raw_dirs, list) or len(raw_dirs) != len(raw_values):
            raise ConfigurationError("Invalid per-column cursor directions")
        try:
            parsed_dirs = tuple(CursorDirection(str(d)) for d in raw_dirs)
        except ValueError as exc:
            raise ConfigurationError("Invalid per-column cursor direction") from exc

    values = [_decode_value(v) for v in raw_values]
    return DecodedCursor(values=values, direction=direction, directions=parsed_dirs)


def _build_lexicographic_seek(
    columns: Sequence[ColumnElement[Any]],
    values: Sequence[Any],
    directions: Sequence[CursorDirection],
) -> ColumnElement[bool]:
    # Uniform directions compile directly to Postgres row-value tuple comparisons (a, b) > (x, y).
    if len(set(directions)) == 1:
        lhs = tuple_(*columns)
        rhs = tuple_(*values)
        return lhs > rhs if directions[0] == CursorDirection.ASC else lhs < rhs

    # Mixed directions (e.g., created_at DESC, id ASC) require explicit lexicographic OR expansion:
    # (col0 < v0) OR (col0 = v0 AND col1 > v1) ...
    branches: list[ColumnElement[bool]] = []
    for idx, (col, val, direction) in enumerate(zip(columns, values, directions, strict=True)):
        eq_prefix = [columns[j] == values[j] for j in range(idx)]
        cmp_expr = col > val if direction == CursorDirection.ASC else col < val
        branches.append(and_(*eq_prefix, cmp_expr) if eq_prefix else cmp_expr)
    return or_(*branches)


async def paginate_keyset(
    session: AsyncSession,
    stmt: Select[Any],
    *,
    order_columns: Sequence[ColumnElement[Any] | OrderSpec],
    extract_cursor_values: Callable[[Any], Sequence[Any]],
    cursor: str | None = None,
    limit: int = 50,
    direction: CursorDirection = CursorDirection.ASC,
) -> KeysetPage[Any]:
    if limit < 1:
        raise ConfigurationError("limit must be >= 1", details={"limit": limit})
    if not order_columns:
        raise ConfigurationError(
            "order_columns must include at least one column (and ideally a unique tie-breaker)"
        )
    if getattr(stmt, "_order_by_clauses", ()):
        raise ConfigurationError(
            "stmt passed to paginate_keyset must not include an existing ORDER BY clause; pass order_columns instead"
        )

    specs = [
        item if isinstance(item, OrderSpec) else OrderSpec(column=item, direction=direction)
        for item in order_columns
    ]
    columns = [spec.column for spec in specs]
    directions = tuple(spec.direction for spec in specs)
    ordered_clauses = [
        spec.column.asc() if spec.direction == CursorDirection.ASC else spec.column.desc() for spec in specs
    ]
    query = stmt

    if cursor is not None:
        decoded = decode_cursor(cursor)
        if len(decoded.values) != len(columns):
            raise ConfigurationError(
                "Cursor arity does not match order_columns",
                details={"cursor_arity": len(decoded.values), "expected_arity": len(columns)},
            )
        if decoded.directions and decoded.directions != directions:
            raise ConfigurationError("Cursor directions do not match query order_columns")
        if not decoded.directions and decoded.direction != directions[0]:
            raise ConfigurationError(
                "Cursor direction does not match query direction",
                details={"cursor_direction": str(decoded.direction), "query_direction": str(directions[0])},
            )
        if any(val is None for val in decoded.values):
            raise ConfigurationError("Keyset cursor columns must be non-null")

        query = query.where(_build_lexicographic_seek(columns, decoded.values, directions))

    # Fetch limit + 1 to detect whether another page exists without running a separate COUNT(*) scan.
    query = query.order_by(*ordered_clauses).limit(limit + 1)
    rows = list((await session.scalars(query)).all())
    has_more = len(rows) > limit
    items = rows[:limit]
    next_cursor: str | None = None
    if has_more and items:
        next_values = list(extract_cursor_values(items[-1]))
        if any(val is None for val in next_values):
            raise ConfigurationError("Keyset cursor columns must be non-null")
        next_cursor = encode_cursor(
            next_values,
            direction=directions[0],
            directions=directions if len(set(directions)) > 1 else None,
        )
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
    "OrderSpec",
    "decode_cursor",
    "encode_cursor",
    "paginate_keyset",
    "paginate_offset",
]
