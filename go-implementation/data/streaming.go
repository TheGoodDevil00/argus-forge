package data

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/jackc/pgx/v5"
)

func newCursorName() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "argus_cur_" + hex.EncodeToString(b[:])
}

// StreamBatches streams query results in constant memory using a PostgreSQL server-side cursor.
func StreamBatches[T any](
	ctx context.Context,
	tx pgx.Tx,
	querySQL string,
	args []any,
	batchSize int,
	scanFn func(pgx.Rows) (T, error),
	onBatch func([]T) error,
) error {
	if batchSize == 0 {
		batchSize = 500
	}
	if batchSize < 1 {
		return core.ConfigurationError("batch_size must be >= 1", map[string]any{"batch_size": batchSize})
	}
	if tx == nil {
		return core.ConfigurationError("pgx.Tx must be non-nil", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	curName := newCursorName()
	declareSQL := fmt.Sprintf("DECLARE %s NO SCROLL CURSOR FOR %s", curName, querySQL)
	if _, err := tx.Exec(ctx, declareSQL, args...); err != nil {
		return err
	}
	defer func() {
		_, _ = tx.Exec(context.Background(), fmt.Sprintf("CLOSE %s", curName))
	}()

	fetchSQL := fmt.Sprintf("FETCH %d FROM %s", batchSize, curName)
	for {
		rows, err := tx.Query(ctx, fetchSQL)
		if err != nil {
			return err
		}
		batch := make([]T, 0, batchSize)
		for rows.Next() {
			item, scanErr := scanFn(rows)
			if scanErr != nil {
				rows.Close()
				return scanErr
			}
			batch = append(batch, item)
		}
		rowsErr := rows.Err()
		rows.Close()
		if rowsErr != nil {
			return rowsErr
		}
		if len(batch) == 0 {
			return nil
		}
		if err := onBatch(batch); err != nil {
			return err
		}
		if len(batch) < batchSize {
			return nil
		}
	}
}

// StreamRows streams individual rows in constant memory via a PostgreSQL server-side cursor.
func StreamRows[T any](
	ctx context.Context,
	tx pgx.Tx,
	querySQL string,
	args []any,
	batchSize int,
	scanFn func(pgx.Rows) (T, error),
	onRow func(T) error,
) error {
	return StreamBatches(ctx, tx, querySQL, args, batchSize, scanFn, func(batch []T) error {
		for _, item := range batch {
			if err := onRow(item); err != nil {
				return err
			}
		}
		return nil
	})
}
