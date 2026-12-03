package db

import (
	"context"
	"encoding/binary"
	"fmt"
	"sort"
	"strings"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/jackc/pgx/v5"
	"golang.org/x/crypto/blake2b"
)

// ForUpdateClause returns the SQL row-locking clause for SELECT statements.
func ForUpdateClause(skipLocked, nowait bool) (string, error) {
	if skipLocked && nowait {
		return "", core.ConfigurationError("skip_locked and nowait cannot both be True", nil)
	}
	if skipLocked {
		return "FOR UPDATE SKIP LOCKED", nil
	}
	if nowait {
		return "FOR UPDATE NOWAIT", nil
	}
	return "FOR UPDATE", nil
}

// AdvisoryLockID maps key to a deterministic signed 64-bit integer using blake2b (matching Python).
func AdvisoryLockID(key string) (int64, error) {
	if key == "" {
		return 0, core.ConfigurationError("Advisory lock key must be non-empty", nil)
	}
	h, err := blake2b.New(8, nil)
	if err != nil {
		return 0, err
	}
	_, _ = h.Write([]byte(key))
	digest := h.Sum(nil)
	return int64(binary.BigEndian.Uint64(digest)), nil
}

// AcquireAdvisoryXactLock acquires a transaction-scoped Postgres advisory lock (safe with PgBouncer transaction mode).
func AcquireAdvisoryXactLock(ctx context.Context, tx pgx.Tx, key string) error {
	lockID, err := AdvisoryLockID(key)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", lockID)
	return err
}

// TryAdvisoryXactLock attempts to acquire a transaction-scoped Postgres advisory lock without waiting.
func TryAdvisoryXactLock(ctx context.Context, tx pgx.Tx, key string) (bool, error) {
	lockID, err := AdvisoryLockID(key)
	if err != nil {
		return false, err
	}
	var acquired bool
	err = tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock($1)", lockID).Scan(&acquired)
	return acquired, err
}

// AdvisorySessionLock holds a session-level advisory lock for the duration of fn (not for PgBouncer transaction mode).
func AdvisorySessionLock(ctx context.Context, conn *pgx.Conn, key string, fn func(context.Context) error) error {
	lockID, err := AdvisoryLockID(key)
	if err != nil {
		return err
	}
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock($1)", lockID); err != nil {
		return err
	}
	defer func() {
		_, _ = conn.Exec(context.Background(), "SELECT pg_advisory_unlock($1)", lockID)
	}()
	return fn(ctx)
}

// OptimisticUpdate performs a versioned CAS update and returns the next version or ConflictError on mismatch.
func OptimisticUpdate(
	ctx context.Context,
	tx pgx.Tx,
	tableName string,
	pkColumn string,
	pkValue any,
	versionColumn string,
	expectedVersion int64,
	values map[string]any,
) (int64, error) {
	if tableName == "" || pkColumn == "" || versionColumn == "" {
		return 0, core.ConfigurationError("tableName, pkColumn, and versionColumn must be non-empty", nil)
	}
	nextVersion := expectedVersion + 1

	cols := make([]string, 0, len(values))
	for k := range values {
		cols = append(cols, k)
	}
	sort.Strings(cols)

	args := make([]any, 0, len(cols)+3)
	sets := make([]string, 0, len(cols)+1)
	idx := 1
	for _, col := range cols {
		sets = append(sets, fmt.Sprintf("%s = $%d", pgx.Identifier{col}.Sanitize(), idx))
		args = append(args, values[col])
		idx++
	}
	sets = append(sets, fmt.Sprintf("%s = $%d", pgx.Identifier{versionColumn}.Sanitize(), idx))
	args = append(args, nextVersion)
	idx++

	pkParam := idx
	args = append(args, pkValue)
	idx++
	verParam := idx
	args = append(args, expectedVersion)

	sql := fmt.Sprintf(
		"UPDATE %s SET %s WHERE %s = $%d AND %s = $%d",
		pgx.Identifier{tableName}.Sanitize(),
		strings.Join(sets, ", "),
		pgx.Identifier{pkColumn}.Sanitize(),
		pkParam,
		pgx.Identifier{versionColumn}.Sanitize(),
		verParam,
	)

	tag, err := tx.Exec(ctx, sql, args...)
	if err != nil {
		return 0, err
	}
	if tag.RowsAffected() == 0 {
		return 0, core.ConflictError(
			fmt.Sprintf("Optimistic lock conflict on %s(%v) at version %d", tableName, pkValue, expectedVersion),
			map[string]any{
				"table":            tableName,
				"pk":               pkValue,
				"expected_version": expectedVersion,
			},
		)
	}
	return nextVersion, nil
}
