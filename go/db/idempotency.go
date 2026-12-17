package db

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sync"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// PgIdempotencyRecord aliases core.IdempotencyRecord so PostgresIdempotencyStore satisfies core/concurrency.IdempotencyStore.
type PgIdempotencyRecord = core.IdempotencyRecord

// PgAcquireOutcome aliases core.AcquireOutcome for PostgresIdempotencyStore.TryAcquire.
type PgAcquireOutcome = core.AcquireOutcome

func validateCanonicalJSON(v any) error {
	if v == nil {
		return nil
	}
	switch x := v.(type) {
	case bool, string, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return nil
	case float32:
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return core.ConfigurationError("Idempotency payload must be strict JSON serializable", nil)
		}
		return nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return core.ConfigurationError("Idempotency payload must be strict JSON serializable", nil)
		}
		return nil
	case json.Number:
		f, err := x.Float64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return core.ConfigurationError("Idempotency payload must be strict JSON serializable", nil)
		}
		return nil
	case map[string]any:
		for _, val := range x {
			if err := validateCanonicalJSON(val); err != nil {
				return err
			}
		}
		return nil
	case []any:
		for _, elem := range x {
			if err := validateCanonicalJSON(elem); err != nil {
				return err
			}
		}
		return nil
	}

	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Interface:
		if rv.IsNil() {
			return nil
		}
		return validateCanonicalJSON(rv.Elem().Interface())
	case reflect.Slice, reflect.Array:
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			return core.ConfigurationError("Idempotency payload must be strict JSON serializable", nil)
		}
		for i := 0; i < rv.Len(); i++ {
			if err := validateCanonicalJSON(rv.Index(i).Interface()); err != nil {
				return err
			}
		}
		return nil
	case reflect.Map:
		if rv.Type().Key().Kind() != reflect.String {
			return core.ConfigurationError("Idempotency payload must be strict JSON serializable", nil)
		}
		iter := rv.MapRange()
		for iter.Next() {
			if err := validateCanonicalJSON(iter.Value().Interface()); err != nil {
				return err
			}
		}
		return nil
	default:
		return core.ConfigurationError("Idempotency payload must be strict JSON serializable", nil)
	}
}

type pooledDBJSON struct {
	buf bytes.Buffer
	enc *json.Encoder
}

var dbJSONPool = sync.Pool{
	New: func() any {
		p := &pooledDBJSON{}
		p.enc = json.NewEncoder(&p.buf)
		p.enc.SetEscapeHTML(false)
		return p
	},
}

func canonicalRequestHash(payload any) (string, error) {
	if m, ok := payload.(map[string]any); ok && len(m) == 1 {
		if sku, ok2 := m["sku"].(string); ok2 {
			return CanonicalRequestHashSKU(sku), nil
		}
	}
	if err := validateCanonicalJSON(payload); err != nil {
		return "", err
	}
	p := dbJSONPool.Get().(*pooledDBJSON)
	p.buf.Reset()
	if err := p.enc.Encode(payload); err != nil {
		if p.buf.Cap() <= 64*1024 {
			dbJSONPool.Put(p)
		}
		return "", core.ConfigurationError("Idempotency request_payload must be canonical JSON serializable", map[string]any{
			"error": err.Error(),
		})
	}
	raw := bytes.TrimSuffix(p.buf.Bytes(), []byte{'\n'})
	sum := sha256.Sum256(raw)
	if p.buf.Cap() <= 64*1024 {
		dbJSONPool.Put(p)
	}
	var dst [64]byte
	hex.Encode(dst[:], sum[:])
	return string(dst[:]), nil
}

// CanonicalRequestHash validates and computes the canonical SHA-256 hex digest of payload.
func CanonicalRequestHash(payload any) (string, error) {
	return canonicalRequestHash(payload)
}

// CanonicalRequestHashSKU computes the canonical SHA-256 hex digest for {"sku": sku} without map or reflection allocations.
func CanonicalRequestHashSKU(sku string) string {
	p := dbJSONPool.Get().(*pooledDBJSON)
	p.buf.Reset()
	p.buf.WriteString(`{"sku":`)
	_ = p.enc.Encode(sku)
	// p.enc.Encode appends '\n'; overwrite it with '}'.
	b := p.buf.Bytes()
	if len(b) > 0 && b[len(b)-1] == '\n' {
		b[len(b)-1] = '}'
	} else {
		p.buf.WriteByte('}')
		b = p.buf.Bytes()
	}
	sum := sha256.Sum256(b)
	if p.buf.Cap() <= 64*1024 {
		dbJSONPool.Put(p)
	}
	var dst [64]byte
	hex.Encode(dst[:], sum[:])
	return string(dst[:])
}

func validateResponseFloats(v any) error {
	if v == nil {
		return nil
	}
	switch x := v.(type) {
	case float32:
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return core.ConfigurationError("Idempotency response_payload must be strict JSON serializable", nil)
		}
		return nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return core.ConfigurationError("Idempotency response_payload must be strict JSON serializable", nil)
		}
		return nil
	case map[string]any:
		for _, val := range x {
			if err := validateResponseFloats(val); err != nil {
				return err
			}
		}
		return nil
	case []any:
		for _, elem := range x {
			if err := validateResponseFloats(elem); err != nil {
				return err
			}
		}
		return nil
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Interface:
		if rv.IsNil() {
			return nil
		}
		return validateResponseFloats(rv.Elem().Interface())
	case reflect.Slice, reflect.Array:
		for i := 0; i < rv.Len(); i++ {
			if err := validateResponseFloats(rv.Index(i).Interface()); err != nil {
				return err
			}
		}
	case reflect.Map:
		iter := rv.MapRange()
		for iter.Next() {
			if err := validateResponseFloats(iter.Value().Interface()); err != nil {
				return err
			}
		}
	case reflect.Struct:
		for i := 0; i < rv.NumField(); i++ {
			f := rv.Field(i)
			if f.CanInterface() {
				if err := validateResponseFloats(f.Interface()); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func serializeResponseJSON(payload any) (string, error) {
	if err := validateResponseFloats(payload); err != nil {
		return "", err
	}
	p := dbJSONPool.Get().(*pooledDBJSON)
	p.buf.Reset()
	if err := p.enc.Encode(payload); err != nil {
		if p.buf.Cap() <= 64*1024 {
			dbJSONPool.Put(p)
		}
		return "", core.ConfigurationError("Idempotency response_payload must be strict JSON serializable", map[string]any{
			"error": err.Error(),
		})
	}
	out := string(bytes.TrimSuffix(p.buf.Bytes(), []byte{'\n'}))
	if p.buf.Cap() <= 64*1024 {
		dbJSONPool.Put(p)
	}
	return out, nil
}

const acquireOrGetIdempotencySQL = `
WITH upsert AS (
    INSERT INTO argus_idempotency_keys (key, request_hash, status, response_json, created_at, expires_at)
    VALUES ($1, $2, 'IN_PROGRESS', NULL, $3, $4)
    ON CONFLICT (key) DO UPDATE
    SET request_hash = EXCLUDED.request_hash,
        status = EXCLUDED.status,
        response_json = NULL,
        created_at = EXCLUDED.created_at,
        expires_at = EXCLUDED.expires_at
    WHERE argus_idempotency_keys.expires_at <= $3
    RETURNING true AS acquired, key, request_hash, status, response_json, created_at, expires_at
)
SELECT acquired, key, request_hash, status, response_json, created_at, expires_at FROM upsert
UNION ALL
SELECT false AS acquired, key, request_hash, status, response_json, created_at, expires_at
FROM argus_idempotency_keys
WHERE key = $1 AND NOT EXISTS (SELECT 1 FROM upsert)
`

const acquireOrGetIdempotencyDBClockSQL = `
WITH clock_bounds AS (
    SELECT clock_timestamp() AS now_ts
),
upsert AS (
    INSERT INTO argus_idempotency_keys (key, request_hash, status, response_json, created_at, expires_at)
    SELECT $1, $2, 'IN_PROGRESS', NULL, cb.now_ts, cb.now_ts + make_interval(secs => $3)
    FROM clock_bounds cb
    ON CONFLICT (key) DO UPDATE
    SET request_hash = EXCLUDED.request_hash,
        status = EXCLUDED.status,
        response_json = NULL,
        created_at = EXCLUDED.created_at,
        expires_at = EXCLUDED.expires_at
    WHERE argus_idempotency_keys.expires_at <= (SELECT now_ts FROM clock_bounds)
    RETURNING true AS acquired, key, request_hash, status, response_json, created_at, expires_at
)
SELECT acquired, key, request_hash, status, response_json, created_at, expires_at FROM upsert
UNION ALL
SELECT false AS acquired, key, request_hash, status, response_json, created_at, expires_at
FROM argus_idempotency_keys
WHERE key = $1 AND NOT EXISTS (SELECT 1 FROM upsert)
`

const selectIdempotencyKeySQL = `
SELECT key, request_hash, status, response_json, created_at, expires_at
FROM argus_idempotency_keys
WHERE key = $1
`

func populateDecodedPayload(rec *core.IdempotencyRecord) {
	if rec.ResponseJSON != nil {
		var decoded any
		if err := json.Unmarshal([]byte(*rec.ResponseJSON), &decoded); err == nil {
			rec.ResponsePayload = decoded
		}
	}
}

func acquireInTx(ctx context.Context, tx pgx.Tx, timeoutSQL, key, requestHash string, now, expiresAt *time.Time, ttlSeconds float64, canReselect bool) (*PgAcquireOutcome, error) {
	var acquired bool
	var rec PgIdempotencyRecord
	var statusStr string
	var err error
	querySQL := acquireOrGetIdempotencySQL
	var queryArgs []any
	if now == nil || expiresAt == nil {
		querySQL = acquireOrGetIdempotencyDBClockSQL
		queryArgs = []any{key, requestHash, ttlSeconds}
	} else {
		queryArgs = []any{key, requestHash, *now, *expiresAt}
	}
	if timeoutSQL != "" {
		// Pipeline PgBouncer per-tx set_config alongside the acquire CTE in 1 round-trip.
		var batch pgx.Batch
		batch.Queue(timeoutSQL)
		batch.Queue(querySQL, queryArgs...)
		br := tx.SendBatch(ctx, &batch)
		if _, tErr := br.Exec(); tErr != nil {
			_ = br.Close()
			return nil, tErr
		}
		err = br.QueryRow().Scan(
			&acquired,
			&rec.Key,
			&rec.RequestHash,
			&statusStr,
			&rec.ResponseJSON,
			&rec.CreatedAt,
			&rec.ExpiresAt,
		)
		closeErr := br.Close()
		if err == nil && closeErr != nil {
			err = closeErr
		}
	} else {
		err = tx.QueryRow(ctx, querySQL, queryArgs...).Scan(
			&acquired,
			&rec.Key,
			&rec.RequestHash,
			&statusStr,
			&rec.ResponseJSON,
			&rec.CreatedAt,
			&rec.ExpiresAt,
		)
	}
	if err == nil {
		rec.Status = core.IdempotencyStatus(statusStr)
		populateDecodedPayload(&rec)
		return &PgAcquireOutcome{Acquired: acquired, Record: &rec}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if !canReselect {
		return nil, nil
	}
	// Under READ COMMITTED, re-read immediately inside the same session after peer commit.
	var fb PgIdempotencyRecord
	var fbStatus string
	fbErr := tx.QueryRow(ctx, selectIdempotencyKeySQL, key).Scan(
		&fb.Key,
		&fb.RequestHash,
		&fbStatus,
		&fb.ResponseJSON,
		&fb.CreatedAt,
		&fb.ExpiresAt,
	)
	if fbErr == nil {
		fb.Status = core.IdempotencyStatus(fbStatus)
		populateDecodedPayload(&fb)
		return &PgAcquireOutcome{Acquired: false, Record: &fb}, nil
	}
	if errors.Is(fbErr, pgx.ErrNoRows) {
		return nil, nil
	}
	return nil, fbErr
}

// PostgresIdempotencyStore provides CTE-backed 2-phase idempotency storage in PostgreSQL.
type PostgresIdempotencyStore struct {
	engine   *DatabaseEngine
	clock    core.Clock
	useDBClk bool
}

// NewPostgresIdempotencyStore creates a PostgresIdempotencyStore (uses Postgres clock_timestamp when clock is nil).
func NewPostgresIdempotencyStore(engine *DatabaseEngine, clock core.Clock) (*PostgresIdempotencyStore, error) {
	if engine == nil {
		return nil, core.ConfigurationError("DatabaseEngine must be non-nil", nil)
	}
	useDBClk := clock == nil
	if clock == nil {
		clock = core.DefaultClock
	}
	return &PostgresIdempotencyStore{engine: engine, clock: clock, useDBClk: useDBClk}, nil
}

// TryAcquire attempts to acquire an idempotency key, reclaiming expired rows inline.
func (s *PostgresIdempotencyStore) TryAcquire(ctx context.Context, key, requestHash string, ttlSeconds float64) (PgAcquireOutcome, error) {
	if key == "" {
		return PgAcquireOutcome{}, core.ConfigurationError("Idempotency key must be non-empty", nil)
	}
	if math.IsNaN(ttlSeconds) || math.IsInf(ttlSeconds, 0) || ttlSeconds <= 0 {
		return PgAcquireOutcome{}, core.ConfigurationError("ttl_seconds must be a finite number > 0", map[string]any{
			"ttl_seconds": ttlSeconds,
		})
	}
	for range 5 {
		var nowPtr, expPtr *time.Time
		if !s.useDBClk {
			now := s.clock.UTCNow()
			exp := now.Add(time.Duration(ttlSeconds * float64(time.Second)))
			nowPtr = &now
			expPtr = &exp
		}
		outcome, err := sessionScopeWithTimeoutMode(ctx, s.engine, SessionOptions{}, false, func(c context.Context, tx pgx.Tx) (*PgAcquireOutcome, error) {
			return acquireInTx(c, tx, s.engine.PgBouncerTimeoutSQL(), key, requestHash, nowPtr, expPtr, ttlSeconds, true)
		})
		if err != nil {
			return PgAcquireOutcome{}, err
		}
		if outcome != nil {
			return *outcome, nil
		}
	}
	return PgAcquireOutcome{}, core.ConflictError("Unable to acquire idempotency key after concurrent contention", map[string]any{
		"key": key,
	})
}

// Complete persists the completed JSON response for an active IN_PROGRESS key + requestHash.
func (s *PostgresIdempotencyStore) Complete(ctx context.Context, key, requestHash string, responsePayload any) error {
	encoded, err := serializeResponseJSON(responsePayload)
	if err != nil {
		return err
	}
	_, err = SessionScope(ctx, s.engine, SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, execErr := tx.Exec(
			c,
			"UPDATE argus_idempotency_keys SET status = 'COMPLETED', response_json = $1 WHERE key = $2 AND request_hash = $3 AND status = 'IN_PROGRESS'",
			encoded,
			key,
			requestHash,
		)
		return struct{}{}, execErr
	})
	return err
}

// Release removes an IN_PROGRESS lock when the caller aborts/fails.
func (s *PostgresIdempotencyStore) Release(ctx context.Context, key, requestHash string) error {
	_, err := SessionScope(ctx, s.engine, SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, execErr := tx.Exec(
			c,
			"DELETE FROM argus_idempotency_keys WHERE key = $1 AND request_hash = $2 AND status = 'IN_PROGRESS'",
			key,
			requestHash,
		)
		return struct{}{}, execErr
	})
	return err
}

// CleanupExpired deletes up to batchSize expired keys out-of-band.
func (s *PostgresIdempotencyStore) CleanupExpired(ctx context.Context, batchSize int) (int64, error) {
	if batchSize < 1 {
		return 0, core.ConfigurationError("batch_size must be >= 1", map[string]any{"batch_size": batchSize})
	}
	if s.useDBClk {
		return SessionScope(ctx, s.engine, SessionOptions{}, func(c context.Context, tx pgx.Tx) (int64, error) {
			tag, err := tx.Exec(
				c,
				`DELETE FROM argus_idempotency_keys WHERE key IN (
					SELECT key FROM argus_idempotency_keys WHERE expires_at <= clock_timestamp() LIMIT $1
				)`,
				batchSize,
			)
			if err != nil {
				return 0, err
			}
			return tag.RowsAffected(), nil
		})
	}
	now := s.clock.UTCNow()
	return SessionScope(ctx, s.engine, SessionOptions{}, func(c context.Context, tx pgx.Tx) (int64, error) {
		tag, err := tx.Exec(
			c,
			`DELETE FROM argus_idempotency_keys WHERE key IN (
				SELECT key FROM argus_idempotency_keys WHERE expires_at <= $1 LIMIT $2
			)`,
			now,
			batchSize,
		)
		if err != nil {
			return 0, err
		}
		return tag.RowsAffected(), nil
	})
}

type pipelinedTx struct {
	conn *pgx.Conn
}

func (p *pipelinedTx) Begin(ctx context.Context) (pgx.Tx, error) {
	return p.conn.Begin(ctx)
}

func (p *pipelinedTx) Commit(_ context.Context) error {
	return nil
}

func (p *pipelinedTx) Rollback(_ context.Context) error {
	return nil
}

func (p *pipelinedTx) CopyFrom(ctx context.Context, tableName pgx.Identifier, columnNames []string, rowSrc pgx.CopyFromSource) (int64, error) {
	return p.conn.CopyFrom(ctx, tableName, columnNames, rowSrc)
}

func (p *pipelinedTx) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	return p.conn.SendBatch(ctx, b)
}

func (p *pipelinedTx) LargeObjects() pgx.LargeObjects {
	return pgx.LargeObjects{}
}

func (p *pipelinedTx) Prepare(ctx context.Context, name, sql string) (*pgconn.StatementDescription, error) {
	return p.conn.Prepare(ctx, name, sql)
}

func (p *pipelinedTx) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	return p.conn.Exec(ctx, sql, arguments...)
}

func (p *pipelinedTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return p.conn.Query(ctx, sql, args...)
}

func (p *pipelinedTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return p.conn.QueryRow(ctx, sql, args...)
}

func (p *pipelinedTx) Conn() *pgx.Conn {
	return p.conn
}

func beginSQLForIsolation(isolation IsolationLevel) (string, error) {
	switch isolation {
	case "":
		return "BEGIN", nil
	case IsolationReadCommitted:
		return "BEGIN ISOLATION LEVEL READ COMMITTED", nil
	case IsolationRepeatableRead:
		return "BEGIN ISOLATION LEVEL REPEATABLE READ", nil
	case IsolationSerializable:
		return "BEGIN ISOLATION LEVEL SERIALIZABLE", nil
	default:
		return "", core.ConfigurationError(fmt.Sprintf("Unsupported isolation level: %q", isolation), map[string]any{
			"isolation_level": string(isolation),
		})
	}
}

func acquireInConnPipelined(
	ctx context.Context,
	conn *pgx.Conn,
	beginSQL, timeoutSQL, key, requestHash string,
	now, expiresAt *time.Time,
	ttlSeconds float64,
	canReselect bool,
) (*PgAcquireOutcome, bool, error) {
	querySQL := acquireOrGetIdempotencySQL
	var queryArgs []any
	if now == nil || expiresAt == nil {
		querySQL = acquireOrGetIdempotencyDBClockSQL
		queryArgs = []any{key, requestHash, ttlSeconds}
	} else {
		queryArgs = []any{key, requestHash, *now, *expiresAt}
	}

	var batch pgx.Batch
	batch.Queue(beginSQL)
	hasTimeout := timeoutSQL != ""
	if hasTimeout {
		batch.Queue(timeoutSQL)
	}
	batch.Queue(querySQL, queryArgs...)

	br := conn.SendBatch(ctx, &batch)
	if _, bErr := br.Exec(); bErr != nil {
		_ = br.Close()
		return nil, false, bErr
	}
	// BEGIN succeeded, so connection is now inside an open transaction.
	if hasTimeout {
		if _, tErr := br.Exec(); tErr != nil {
			_ = br.Close()
			return nil, true, tErr
		}
	}

	var acquired bool
	var rec PgIdempotencyRecord
	var statusStr string
	err := br.QueryRow().Scan(
		&acquired,
		&rec.Key,
		&rec.RequestHash,
		&statusStr,
		&rec.ResponseJSON,
		&rec.CreatedAt,
		&rec.ExpiresAt,
	)
	closeErr := br.Close()
	if err == nil && closeErr != nil {
		err = closeErr
	}
	if err == nil {
		rec.Status = core.IdempotencyStatus(statusStr)
		populateDecodedPayload(&rec)
		return &PgAcquireOutcome{Acquired: acquired, Record: &rec}, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, true, err
	}
	if !canReselect {
		return nil, true, nil
	}

	var fb PgIdempotencyRecord
	var fbStatus string
	fbErr := conn.QueryRow(ctx, selectIdempotencyKeySQL, key).Scan(
		&fb.Key,
		&fb.RequestHash,
		&fbStatus,
		&fb.ResponseJSON,
		&fb.CreatedAt,
		&fb.ExpiresAt,
	)
	if fbErr == nil {
		fb.Status = core.IdempotencyStatus(fbStatus)
		populateDecodedPayload(&fb)
		return &PgAcquireOutcome{Acquired: false, Record: &fb}, true, nil
	}
	if errors.Is(fbErr, pgx.ErrNoRows) {
		return nil, true, nil
	}
	return nil, true, fbErr
}

// ExecuteIdempotentTx runs DB-only mutations + outbox writes in a single atomic transaction guarded by Postgres idempotency.
func ExecuteIdempotentTx[T any](
	ctx context.Context,
	engine *DatabaseEngine,
	key string,
	requestPayload any,
	ttlSeconds float64,
	isolation IsolationLevel,
	clock core.Clock,
	metrics core.Metrics,
	fn func(context.Context, pgx.Tx) (T, error),
) (T, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	if engine == nil || engine.Pool() == nil {
		return zero, core.ConfigurationError("DatabaseEngine is not started", nil)
	}
	if key == "" {
		return zero, core.ConfigurationError("Idempotency key must be non-empty", nil)
	}
	if math.IsNaN(ttlSeconds) || math.IsInf(ttlSeconds, 0) || ttlSeconds <= 0 {
		return zero, core.ConfigurationError("ttl_seconds must be a finite number > 0", map[string]any{
			"ttl_seconds": ttlSeconds,
		})
	}
	beginSQL, isoErr := beginSQLForIsolation(isolation)
	if isoErr != nil {
		return zero, isoErr
	}
	useDBClk := clock == nil
	if clock == nil {
		clock = core.DefaultClock
	}
	if metrics == nil {
		metrics = core.DefaultNoopMetrics
	}

	reqHash, err := canonicalRequestHash(requestPayload)
	if err != nil {
		return zero, err
	}
	canReselect := isolation == "" || isolation == IsolationReadCommitted
	timeoutSQL := engine.PgBouncerTimeoutSQL()
	acquireTimeout := engine.AcquireTimeout()

	for range 5 {
		var nowPtr, expPtr *time.Time
		if !useDBClk {
			now := clock.UTCNow()
			exp := now.Add(time.Duration(ttlSeconds * float64(time.Second)))
			nowPtr = &now
			expPtr = &exp
		}

		acqCtx := ctx
		var acqCancel context.CancelFunc
		if acquireTimeout > 0 {
			acqCtx, acqCancel = context.WithTimeout(ctx, acquireTimeout)
		}
		poolConn, acqErr := engine.Pool().Acquire(acqCtx)
		if acqCancel != nil {
			acqCancel()
		}
		if acqErr != nil {
			return zero, acqErr
		}

		var done bool
		var val T
		var attemptErr error
		func() {
			rawConn := poolConn.Conn()
			inTx := false
			committed := false
			defer func() {
				if inTx && !committed {
					if _, rbErr := rawConn.Exec(context.Background(), "ROLLBACK"); rbErr != nil {
						_ = rawConn.Close(context.Background())
					}
				}
				poolConn.Release()
			}()

			outcome, txOpened, pipeErr := acquireInConnPipelined(
				ctx, rawConn, beginSQL, timeoutSQL, key, reqHash, nowPtr, expPtr, ttlSeconds, canReselect,
			)
			inTx = txOpened
			if pipeErr != nil {
				attemptErr = pipeErr
				return
			}
			if outcome == nil {
				return
			}
			if !outcome.Acquired {
				if outcome.Record.RequestHash != reqHash {
					metrics.Increment("idempotency_conflict_total", 1, nil)
					attemptErr = core.IdempotencyConflictError(
						fmt.Sprintf("Idempotency key %q already used with a different payload", key),
						map[string]any{"key": key},
					)
					return
				}
				if outcome.Record.Status == core.IdempotencyInProgress {
					attemptErr = core.ConflictError(
						fmt.Sprintf("Request for idempotency key %q is still in progress", key),
						map[string]any{"key": key},
					)
					return
				}
				var replayed T
				if outcome.Record.ResponseJSON != nil {
					if unmErr := json.Unmarshal([]byte(*outcome.Record.ResponseJSON), &replayed); unmErr != nil {
						attemptErr = core.ConfigurationError("Failed to decode stored idempotency response", map[string]any{
							"error": unmErr.Error(),
						})
						return
					}
				}
				metrics.Increment("idempotency_replayed_total", 1, nil)
				val = replayed
				done = true
				return
			}

			outVal, fnErr := fn(ctx, &pipelinedTx{conn: rawConn})
			if fnErr != nil {
				attemptErr = fnErr
				return
			}
			encoded, serErr := serializeResponseJSON(outVal)
			if serErr != nil {
				attemptErr = serErr
				return
			}

			var commitBatch pgx.Batch
			commitBatch.Queue(
				"UPDATE argus_idempotency_keys SET status = 'COMPLETED', response_json = $1 WHERE key = $2 AND request_hash = $3 AND status = 'IN_PROGRESS'",
				encoded,
				key,
				reqHash,
			)
			commitBatch.Queue("COMMIT")
			br := rawConn.SendBatch(ctx, &commitBatch)
			_, updErr := br.Exec()
			_, comErr := br.Exec()
			closeErr := br.Close()
			if updErr != nil {
				attemptErr = updErr
				return
			}
			if comErr != nil {
				attemptErr = comErr
				return
			}
			if closeErr != nil {
				attemptErr = closeErr
				return
			}
			inTx = false
			committed = true
			metrics.Increment("idempotency_executed_total", 1, nil)
			val = outVal
			done = true
		}()

		if attemptErr != nil {
			return zero, attemptErr
		}
		if done {
			return val, nil
		}
	}

	return zero, core.ConflictError("Unable to acquire idempotency key after concurrent contention", map[string]any{
		"key": key,
	})
}
