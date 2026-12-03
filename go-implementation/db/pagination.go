package db

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/shopspring/decimal"
)

const (
	cursorVersion = 1
	typeTagKey    = "__argus_t__"
)

// CursorDirection defines sort order for keyset pagination.
type CursorDirection string

const (
	DirectionAsc  CursorDirection = "asc"
	DirectionDesc CursorDirection = "desc"
)

// DateValue distinguishes a calendar date (YYYY-MM-DD) from a full timestamp in keyset cursors.
type DateValue struct {
	Time time.Time
}

// NewDateValue creates a DateValue normalized to midnight UTC.
func NewDateValue(year int, month time.Month, day int) DateValue {
	return DateValue{Time: time.Date(year, month, day, 0, 0, 0, 0, time.UTC)}
}

// ParseDateValue parses an ISO-8601 YYYY-MM-DD date string.
func ParseDateValue(s string) (DateValue, error) {
	t, err := time.Parse("2006-01-02", s)
	if err != nil {
		return DateValue{}, err
	}
	return DateValue{Time: t}, nil
}

func (d DateValue) String() string {
	return d.Time.Format("2006-01-02")
}

// OrderSpec pairs a SQL column expression with its sort direction.
type OrderSpec struct {
	Column    string
	Direction CursorDirection
}

// DecodedCursor holds validated cursor values and sort directions.
type DecodedCursor struct {
	Values     []any
	Direction  CursorDirection
	Directions []CursorDirection
}

// KeysetPage holds a page of results and an opaque next cursor.
type KeysetPage[T any] struct {
	Items      []T
	NextCursor *string
	HasMore    bool
}

// OffsetPage holds an offset-paginated page of results.
type OffsetPage[T any] struct {
	Items   []T
	Offset  int
	Limit   int
	HasMore bool
}

// SelectQuery describes a SQL SELECT statement for direct index-friendly pagination.
type SelectQuery struct {
	Columns string
	From    string
	Where   string
	Args    []any
}

type wireCursor struct {
	V          int      `json:"v"`
	Values     []any    `json:"values"`
	Direction  string   `json:"direction"`
	Directions []string `json:"directions,omitempty"`
}

type taggedWireValue struct {
	Type string `json:"__argus_t__"`
	V    string `json:"v"`
}

func formatDateTimeISO(t time.Time) string {
	// Format UTC as +00:00 (matching Python datetime.isoformat()) rather than Z.
	return t.Format("2006-01-02T15:04:05.999999999-07:00")
}

func parseDateTimeISO(s string) (time.Time, error) {
	return time.Parse("2006-01-02T15:04:05.999999999Z07:00", s)
}

func encodeCursorValue(v any) (any, error) {
	if v == nil {
		return nil, core.ConfigurationError("Keyset cursor columns must be non-null", nil)
	}
	switch x := v.(type) {
	case time.Time:
		return taggedWireValue{Type: "datetime", V: formatDateTimeISO(x)}, nil
	case DateValue:
		return taggedWireValue{Type: "date", V: x.String()}, nil
	case uuid.UUID:
		return taggedWireValue{Type: "uuid", V: x.String()}, nil
	case decimal.Decimal:
		return taggedWireValue{Type: "decimal", V: x.String()}, nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, core.ConfigurationError("Keyset cursor float value must be finite", nil)
		}
		return x, nil
	case float32:
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return nil, core.ConfigurationError("Keyset cursor float value must be finite", nil)
		}
		return x, nil
	default:
		return v, nil
	}
}

func decodeCursorValue(raw any) (any, error) {
	if m, ok := raw.(map[string]any); ok {
		if tagRaw, hasTag := m[typeTagKey]; hasTag {
			tag, okTag := tagRaw.(string)
			valStr, okVal := m["v"].(string)
			if !okTag || !okVal {
				return nil, core.ConfigurationError("Invalid typed cursor value", nil)
			}
			switch tag {
			case "datetime":
				t, err := parseDateTimeISO(valStr)
				if err != nil {
					return nil, core.ConfigurationError("Malformed typed cursor value", map[string]any{"error": err.Error()})
				}
				return t, nil
			case "date":
				d, err := ParseDateValue(valStr)
				if err != nil {
					return nil, core.ConfigurationError("Malformed typed cursor value", map[string]any{"error": err.Error()})
				}
				return d, nil
			case "uuid":
				u, err := uuid.Parse(valStr)
				if err != nil {
					return nil, core.ConfigurationError("Malformed typed cursor value", map[string]any{"error": err.Error()})
				}
				return u, nil
			case "decimal":
				dec, err := decimal.NewFromString(valStr)
				if err != nil {
					return nil, core.ConfigurationError("Malformed typed cursor value", map[string]any{"error": err.Error()})
				}
				return dec, nil
			default:
				return nil, core.ConfigurationError(fmt.Sprintf("Unsupported cursor value type tag %q", tag), nil)
			}
		}
	}
	if num, ok := raw.(json.Number); ok {
		if i, err := num.Int64(); err == nil {
			return i, nil
		}
		if f, err := num.Float64(); err == nil {
			return f, nil
		}
		return nil, core.ConfigurationError("Invalid numeric cursor value", nil)
	}
	return raw, nil
}

// EncodeCursor encodes cursor values and sort direction(s) into a URL-safe unpadded base64 string.
func EncodeCursor(values []any, direction CursorDirection, directions []CursorDirection) (string, error) {
	if len(values) == 0 {
		return "", core.ConfigurationError("Cursor values must be non-empty", nil)
	}
	if direction == "" {
		direction = DirectionAsc
	}
	if direction != DirectionAsc && direction != DirectionDesc {
		return "", core.ConfigurationError("Invalid cursor direction", map[string]any{"direction": string(direction)})
	}

	encodedVals := make([]any, len(values))
	for i, v := range values {
		ev, err := encodeCursorValue(v)
		if err != nil {
			return "", err
		}
		encodedVals[i] = ev
	}

	wire := wireCursor{
		V:         cursorVersion,
		Values:    encodedVals,
		Direction: string(direction),
	}
	if len(directions) > 0 {
		if len(directions) != len(encodedVals) {
			return "", core.ConfigurationError("directions length must match values length", nil)
		}
		dirs := make([]string, len(directions))
		for i, d := range directions {
			if d != DirectionAsc && d != DirectionDesc {
				return "", core.ConfigurationError("Invalid cursor direction", map[string]any{"direction": string(d)})
			}
			dirs[i] = string(d)
		}
		wire.Directions = dirs
	}

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(wire); err != nil {
		return "", core.ConfigurationError("Failed to encode cursor", map[string]any{"error": err.Error()})
	}
	raw := bytes.TrimSuffix(buf.Bytes(), []byte{'\n'})
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

// DecodeCursor validates and decodes a keyset pagination cursor, rejecting malformed inputs with ConfigurationError.
func DecodeCursor(cursor string) (DecodedCursor, error) {
	if cursor == "" || len(cursor)%4 == 1 {
		return DecodedCursor{}, core.ConfigurationError("Invalid pagination cursor encoding", nil)
	}
	decodedBytes, err := base64.RawURLEncoding.Strict().DecodeString(cursor)
	if err != nil {
		return DecodedCursor{}, core.ConfigurationError("Invalid pagination cursor encoding", map[string]any{
			"error": err.Error(),
		})
	}

	dec := json.NewDecoder(bytes.NewReader(decodedBytes))
	dec.UseNumber()
	var rawMap map[string]json.RawMessage
	if err := dec.Decode(&rawMap); err != nil || rawMap == nil {
		return DecodedCursor{}, core.ConfigurationError("Invalid pagination cursor encoding", nil)
	}

	rawV, hasV := rawMap["v"]
	if !hasV {
		return DecodedCursor{}, core.ConfigurationError("Unsupported pagination cursor version", nil)
	}
	// Strict integer check: reject booleans like "true" or strings or floats.
	var version int
	if err := json.Unmarshal(rawV, &version); err != nil || version != cursorVersion {
		return DecodedCursor{}, core.ConfigurationError("Unsupported pagination cursor version", nil)
	}

	rawValuesMsg, hasValues := rawMap["values"]
	if !hasValues {
		return DecodedCursor{}, core.ConfigurationError("Pagination cursor values must be a non-empty list", nil)
	}
	valDec := json.NewDecoder(bytes.NewReader(rawValuesMsg))
	valDec.UseNumber()
	var rawValues []any
	if err := valDec.Decode(&rawValues); err != nil || len(rawValues) == 0 {
		return DecodedCursor{}, core.ConfigurationError("Pagination cursor values must be a non-empty list", nil)
	}

	rawDirMsg, hasDir := rawMap["direction"]
	if !hasDir {
		return DecodedCursor{}, core.ConfigurationError("Invalid pagination cursor direction", nil)
	}
	var dirStr string
	if err := json.Unmarshal(rawDirMsg, &dirStr); err != nil {
		return DecodedCursor{}, core.ConfigurationError("Invalid pagination cursor direction", nil)
	}
	dir := CursorDirection(dirStr)
	if dir != DirectionAsc && dir != DirectionDesc {
		return DecodedCursor{}, core.ConfigurationError("Invalid pagination cursor direction", nil)
	}

	var parsedDirs []CursorDirection
	if rawDirsMsg, hasDirs := rawMap["directions"]; hasDirs && string(rawDirsMsg) != "null" {
		var rawDirStrings []string
		if err := json.Unmarshal(rawDirsMsg, &rawDirStrings); err != nil || len(rawDirStrings) != len(rawValues) {
			return DecodedCursor{}, core.ConfigurationError("Invalid per-column cursor directions", nil)
		}
		parsedDirs = make([]CursorDirection, len(rawDirStrings))
		for i, ds := range rawDirStrings {
			cd := CursorDirection(ds)
			if cd != DirectionAsc && cd != DirectionDesc {
				return DecodedCursor{}, core.ConfigurationError("Invalid per-column cursor direction", nil)
			}
			parsedDirs[i] = cd
		}
	}

	values := make([]any, len(rawValues))
	for i, rv := range rawValues {
		dv, err := decodeCursorValue(rv)
		if err != nil {
			return DecodedCursor{}, err
		}
		values[i] = dv
	}

	return DecodedCursor{
		Values:     values,
		Direction:  dir,
		Directions: parsedDirs,
	}, nil
}

func sqlValue(v any) any {
	switch x := v.(type) {
	case DateValue:
		return x.Time
	default:
		return v
	}
}

func buildLexicographicSeek(specs []OrderSpec, values []any, startParamIdx int) (string, []any) {
	uniform := true
	firstDir := specs[0].Direction
	for _, s := range specs[1:] {
		if s.Direction != firstDir {
			uniform = false
			break
		}
	}

	args := make([]any, 0, len(values)*len(values))
	paramIdx := startParamIdx

	if uniform {
		cols := make([]string, len(specs))
		phs := make([]string, len(specs))
		for i, s := range specs {
			cols[i] = s.Column
			phs[i] = fmt.Sprintf("$%d", paramIdx)
			args = append(args, sqlValue(values[i]))
			paramIdx++
		}
		op := ">"
		if firstDir == DirectionDesc {
			op = "<"
		}
		if len(specs) == 1 {
			return fmt.Sprintf("%s %s %s", cols[0], op, phs[0]), args
		}
		return fmt.Sprintf("(%s) %s (%s)", strings.Join(cols, ", "), op, strings.Join(phs, ", ")), args
	}

	branches := make([]string, 0, len(specs))
	for i, s := range specs {
		parts := make([]string, 0, i+1)
		for j := 0; j < i; j++ {
			parts = append(parts, fmt.Sprintf("%s = $%d", specs[j].Column, paramIdx))
			args = append(args, sqlValue(values[j]))
			paramIdx++
		}
		op := ">"
		if s.Direction == DirectionDesc {
			op = "<"
		}
		parts = append(parts, fmt.Sprintf("%s %s $%d", s.Column, op, paramIdx))
		args = append(args, sqlValue(values[i]))
		paramIdx++
		if len(parts) == 1 {
			branches = append(branches, parts[0])
		} else {
			branches = append(branches, "("+strings.Join(parts, " AND ")+")")
		}
	}
	return "(" + strings.Join(branches, " OR ") + ")", args
}

// Querier abstracts *pgxpool.Pool, *pgx.Conn, and pgx.Tx.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func sanitizeColumnRef(col string) (string, error) {
	trimmed := strings.TrimSpace(col)
	if trimmed == "" || strings.ContainsRune(trimmed, 0) {
		return "", core.ConfigurationError("Pagination column reference must be non-empty", nil)
	}
	parts := strings.Split(trimmed, ".")
	if len(parts) > 3 {
		return "", core.ConfigurationError(fmt.Sprintf("Invalid pagination column reference %q", col), nil)
	}
	quoted := make([]string, len(parts))
	for i, part := range parts {
		if part == "" || strings.ContainsAny(part, " \t\r\n;()'\"-*/\\") {
			return "", core.ConfigurationError(fmt.Sprintf("Invalid pagination column identifier %q", col), nil)
		}
		quoted[i] = pgx.Identifier{part}.Sanitize()
	}
	return strings.Join(quoted, "."), nil
}

// PaginateKeyset executes keyset seek pagination using limit+1 lookahead and typed cursors.
func PaginateKeyset[T any](
	ctx context.Context,
	q Querier,
	query SelectQuery,
	orderSpecs []OrderSpec,
	cursor *string,
	limit int,
	defaultDirection CursorDirection,
	scanFn func(pgx.Rows) (T, error),
	extractCursorFn func(T) []any,
) (KeysetPage[T], error) {
	var zero KeysetPage[T]
	if limit < 1 {
		return zero, core.ConfigurationError("limit must be >= 1", map[string]any{"limit": limit})
	}
	if len(orderSpecs) == 0 {
		return zero, core.ConfigurationError("order_columns must include at least one column", nil)
	}
	if defaultDirection == "" {
		defaultDirection = DirectionAsc
	}

	specs := make([]OrderSpec, len(orderSpecs))
	dirs := make([]CursorDirection, len(orderSpecs))
	orderClauses := make([]string, len(orderSpecs))
	for i, s := range orderSpecs {
		safeCol, colErr := sanitizeColumnRef(s.Column)
		if colErr != nil {
			return zero, colErr
		}
		dir := s.Direction
		if dir == "" {
			dir = defaultDirection
		}
		specs[i] = OrderSpec{Column: safeCol, Direction: dir}
		dirs[i] = dir
		orderClauses[i] = fmt.Sprintf("%s %s", safeCol, strings.ToUpper(string(dir)))
	}

	args := append([]any(nil), query.Args...)
	whereParts := make([]string, 0, 2)
	if strings.TrimSpace(query.Where) != "" {
		whereParts = append(whereParts, "("+query.Where+")")
	}

	if cursor != nil {
		decoded, err := DecodeCursor(*cursor)
		if err != nil {
			return zero, err
		}
		if len(decoded.Values) != len(specs) {
			return zero, core.ConfigurationError("Cursor arity does not match order_columns", map[string]any{
				"cursor_arity":   len(decoded.Values),
				"expected_arity": len(specs),
			})
		}
		if len(decoded.Directions) > 0 {
			for i := range dirs {
				if decoded.Directions[i] != dirs[i] {
					return zero, core.ConfigurationError("Cursor directions do not match query order_columns", nil)
				}
			}
		} else if decoded.Direction != dirs[0] {
			return zero, core.ConfigurationError("Cursor direction does not match query direction", map[string]any{
				"cursor_direction": string(decoded.Direction),
				"query_direction":  string(dirs[0]),
			})
		}
		for _, val := range decoded.Values {
			if val == nil {
				return zero, core.ConfigurationError("Keyset cursor columns must be non-null", nil)
			}
		}
		seekSQL, seekArgs := buildLexicographicSeek(specs, decoded.Values, len(args)+1)
		whereParts = append(whereParts, seekSQL)
		args = append(args, seekArgs...)
	}

	limitParam := len(args) + 1
	args = append(args, limit+1)

	var sb strings.Builder
	sb.WriteString("SELECT ")
	sb.WriteString(query.Columns)
	sb.WriteString(" FROM ")
	sb.WriteString(query.From)
	if len(whereParts) > 0 {
		sb.WriteString(" WHERE ")
		sb.WriteString(strings.Join(whereParts, " AND "))
	}
	sb.WriteString(" ORDER BY ")
	sb.WriteString(strings.Join(orderClauses, ", "))
	fmt.Fprintf(&sb, " LIMIT $%d", limitParam)

	rows, err := q.Query(ctx, sb.String(), args...)
	if err != nil {
		return zero, err
	}
	defer rows.Close()

	items := make([]T, 0, limit+1)
	for rows.Next() {
		item, scanErr := scanFn(rows)
		if scanErr != nil {
			return zero, scanErr
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return zero, err
	}

	hasMore := len(items) > limit
	if hasMore {
		items = items[:limit]
	}

	var nextCursor *string
	if hasMore && len(items) > 0 {
		nextVals := extractCursorFn(items[len(items)-1])
		for _, v := range nextVals {
			if v == nil {
				return zero, core.ConfigurationError("Keyset cursor columns must be non-null", nil)
			}
		}
		uniform := true
		for _, d := range dirs[1:] {
			if d != dirs[0] {
				uniform = false
				break
			}
		}
		var perCol []CursorDirection
		if !uniform {
			perCol = dirs
		}
		enc, err := EncodeCursor(nextVals, dirs[0], perCol)
		if err != nil {
			return zero, err
		}
		nextCursor = &enc
	}

	return KeysetPage[T]{
		Items:      items,
		NextCursor: nextCursor,
		HasMore:    hasMore,
	}, nil
}

// PaginateOffset executes offset pagination (documented fallback only).
func PaginateOffset[T any](
	ctx context.Context,
	q Querier,
	query SelectQuery,
	orderBy string,
	offset int,
	limit int,
	scanFn func(pgx.Rows) (T, error),
) (OffsetPage[T], error) {
	var zero OffsetPage[T]
	if offset < 0 || limit < 1 {
		return zero, core.ConfigurationError("offset must be >= 0 and limit must be >= 1", nil)
	}

	args := append([]any(nil), query.Args...)
	limitParam := len(args) + 1
	offsetParam := len(args) + 2
	args = append(args, limit+1, offset)

	var sb strings.Builder
	sb.WriteString("SELECT ")
	sb.WriteString(query.Columns)
	sb.WriteString(" FROM ")
	sb.WriteString(query.From)
	if strings.TrimSpace(query.Where) != "" {
		sb.WriteString(" WHERE ")
		sb.WriteString(query.Where)
	}
	if strings.TrimSpace(orderBy) != "" {
		sb.WriteString(" ORDER BY ")
		sb.WriteString(orderBy)
	}
	fmt.Fprintf(&sb, " LIMIT $%d OFFSET $%d", limitParam, offsetParam)

	rows, err := q.Query(ctx, sb.String(), args...)
	if err != nil {
		return zero, err
	}
	defer rows.Close()

	items := make([]T, 0, limit+1)
	for rows.Next() {
		item, scanErr := scanFn(rows)
		if scanErr != nil {
			return zero, scanErr
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return zero, err
	}

	hasMore := len(items) > limit
	if hasMore {
		items = items[:limit]
	}
	return OffsetPage[T]{
		Items:   items,
		Offset:  offset,
		Limit:   limit,
		HasMore: hasMore,
	}, nil
}
