# Keyset (Cursor) Pagination Specification

## Why Keyset Over Offset
`OFFSET N` forces Postgres to scan and discard `N` rows on every page (`O(N)` per page) and drifts when concurrent inserts/deletes occur. Keyset pagination seeks directly via an index (`O(log N)`) and remains stable under concurrent writes.

## Cursor Format
- JSON payload: `{"v": 1, "values": [...], "direction": "asc" | "desc"}`.
- Serialized with compact JSON (`separators=(",", ":")`), UTF-8 encoded, and encoded with unpadded URL-safe Base64 (`urlsafe_b64encode` with `=` stripped).
- Decoding MUST validate version `v == 1`, `direction in {"asc", "desc"}`, and `isinstance(values, list)`. Invalid cursors MUST raise a `PermanentError` (`ConfigurationError`).

## Ordering & Tie-Breaking
- Every query MUST include a unique tie-breaker column (e.g., `(created_at DESC, id DESC)`) so identical timestamps never skip or duplicate rows across page boundaries.
- Fetch `limit + 1` rows: if `len(rows) > limit`, `has_more = true` and `items = rows[:limit]`; `next_cursor` is built from the last item in `items`.
