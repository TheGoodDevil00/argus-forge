package db

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/jackc/pgx/v5"
)

// Repository provides a thin generic CRUD helper over a pgx transaction.
type Repository[ModelT any, IdT any] struct {
	tx        pgx.Tx
	tableName string
	idColumn  string
	columns   []string
	scanFn    func(pgx.Row) (ModelT, error)
}

// NewRepository constructs a Repository for a single table.
func NewRepository[ModelT any, IdT any](
	tx pgx.Tx,
	tableName string,
	idColumn string,
	columns []string,
	scanFn func(pgx.Row) (ModelT, error),
) *Repository[ModelT, IdT] {
	if idColumn == "" {
		idColumn = "id"
	}
	return &Repository[ModelT, IdT]{
		tx:        tx,
		tableName: tableName,
		idColumn:  idColumn,
		columns:   append([]string(nil), columns...),
		scanFn:    scanFn,
	}
}

func (r *Repository[ModelT, IdT]) Tx() pgx.Tx { return r.tx }

// Get retrieves an entity by primary key, returning (zero, false, nil) when absent.
func (r *Repository[ModelT, IdT]) Get(ctx context.Context, id IdT) (ModelT, bool, error) {
	var zero ModelT
	cols := strings.Join(sanitizeColumns(r.columns), ", ")
	sql := fmt.Sprintf(
		"SELECT %s FROM %s WHERE %s = $1 LIMIT 1",
		cols,
		pgx.Identifier{r.tableName}.Sanitize(),
		pgx.Identifier{r.idColumn}.Sanitize(),
	)
	row := r.tx.QueryRow(ctx, sql, id)
	entity, err := r.scanFn(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return zero, false, nil
		}
		return zero, false, err
	}
	return entity, true, nil
}

// GetOrRaise retrieves an entity by primary key or returns NotFoundError.
func (r *Repository[ModelT, IdT]) GetOrRaise(ctx context.Context, id IdT) (ModelT, error) {
	entity, ok, err := r.Get(ctx, id)
	if err != nil {
		var zero ModelT
		return zero, err
	}
	if !ok {
		var zero ModelT
		return zero, core.NotFoundError(
			fmt.Sprintf("%s %v not found", r.tableName, id),
			map[string]any{"table": r.tableName, "id": id},
		)
	}
	return entity, nil
}

// Delete removes a row by primary key.
func (r *Repository[ModelT, IdT]) Delete(ctx context.Context, id IdT) error {
	sql := fmt.Sprintf(
		"DELETE FROM %s WHERE %s = $1",
		pgx.Identifier{r.tableName}.Sanitize(),
		pgx.Identifier{r.idColumn}.Sanitize(),
	)
	_, err := r.tx.Exec(ctx, sql, id)
	return err
}

// Exists checks whether a row with id exists.
func (r *Repository[ModelT, IdT]) Exists(ctx context.Context, id IdT) (bool, error) {
	sql := fmt.Sprintf(
		"SELECT 1 FROM %s WHERE %s = $1 LIMIT 1",
		pgx.Identifier{r.tableName}.Sanitize(),
		pgx.Identifier{r.idColumn}.Sanitize(),
	)
	var one int
	err := r.tx.QueryRow(ctx, sql, id).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// ListByIDs fetches all rows whose id is in ids.
func (r *Repository[ModelT, IdT]) ListByIDs(ctx context.Context, ids []IdT) ([]ModelT, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	cols := strings.Join(sanitizeColumns(r.columns), ", ")
	sql := fmt.Sprintf(
		"SELECT %s FROM %s WHERE %s = ANY($1)",
		cols,
		pgx.Identifier{r.tableName}.Sanitize(),
		pgx.Identifier{r.idColumn}.Sanitize(),
	)
	rows, err := r.tx.Query(ctx, sql, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []ModelT
	for rows.Next() {
		item, scanErr := r.scanFn(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, item)
	}
	return out, rows.Err()
}
