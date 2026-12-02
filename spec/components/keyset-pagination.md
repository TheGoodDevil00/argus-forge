# Keyset (Cursor) Pagination Specification

## Why Keyset Over Offset
`OFFSET N` forces Postgres to scan and discard `N` rows on every page (`O(N)` per page) and drifts when concurrent inserts/deletes occur. Keyset pagination seeks directly via an index (`O(log N)`) and remains stable under concurrent writes.

## Wire Cursor Format
- Canonical JSON object field order: `{"v": 1, "values": [...], "direction": "asc" | "desc"}`, plus optional `"directions": ["asc" | "desc", ...]` when per-column sort directions are specified (`len(directions) == len(values)`).
- Compact UTF-8 JSON (`separators=(",", ":")`, `ensure_ascii=False`, `allow_nan=False`) encoded with strict URL-safe Base64 with trailing `=` padding stripped.
- **Typed value tagging (`__argus_t__`):** Non-JSON scalar column types MUST be encoded as two-key objects in key order `{"__argus_t__": "<tag>", "v": "<string>"}`:
  - `datetime`: ISO-8601 string (preserving offset, e.g. `+00:00`)
  - `date`: ISO-8601 `YYYY-MM-DD`
  - `uuid`: Canonical lowercase hyphenated UUID string
  - `decimal`: Normalized decimal string representation
- Go / Rust parity note: configure JSON encoders with HTML escaping disabled (`SetEscapeHTML(false)` in Go) and exact field order matching `spec/conformance/keyset-pagination.vectors.json` `expected_cursor`.

## Strict Decoding & Validation Rules
Invalid cursors MUST raise `ConfigurationError` (`PermanentError`):
1. Reject empty strings, invalid lengths (`len % 4 == 1`), and non-URL-safe-Base64 characters using strict Base64 decoding (`validate=True`, rejecting trailing garbage such as `"!!!"`).
2. Require a JSON object with exact integer version `v == 1` (MUST reject booleans such as `"v": true`!).
3. Require `direction` in `{"asc", "desc"}` and `values` as a **non-empty** JSON array.
4. When `directions` is present, require an array of `"asc" | "desc"` with `len(directions) == len(values)`.
5. Reject unknown `__argus_t__` tags or malformed tagged `"v"` strings.
6. Reject `null` cursor column values before building SQL predicates (`tuple_(a, b) > (x, NULL)` evaluates to SQL `NULL` / false).

## Ordering, Mixed Directions, & Tie-Breaking
- Every query MUST include a unique tie-breaker column (e.g., `(created_at DESC, id DESC)` or `(created_at DESC, id ASC)`).
- Uniform directions MAY compile to row-value comparison `(col0, col1) > (v0, v1)` / `<`.
- Mixed per-column directions MUST expand lexicographically: `(col0 < v0) OR (col0 = v0 AND col1 > v1)`.
- Fetch `limit + 1` rows: if `len(rows) > limit`, `has_more = true` and `items = rows[:limit]`; `next_cursor` is built from the last item in `items`.
