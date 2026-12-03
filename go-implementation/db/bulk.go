package db

import (
	"context"
	"fmt"
	"strings"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/jackc/pgx/v5"
)

const pgMaxBindParams = 32_767

func effectiveChunkSize(requested, numColumns int) (int, error) {
	if requested < 1 {
		return 0, core.ConfigurationError("chunk_size must be >= 1", map[string]any{"chunk_size": requested})
	}
	safeCols := numColumns
	if safeCols < 1 {
		safeCols = 1
	}
	maxRows := pgMaxBindParams / safeCols
	if maxRows < 1 {
		maxRows = 1
	}
	if requested < maxRows {
		return requested, nil
	}
	return maxRows, nil
}

func sanitizeColumns(columns []string) []string {
	out := make([]string, len(columns))
	for i, c := range columns {
		out[i] = pgx.Identifier{c}.Sanitize()
	}
	return out
}

// BulkInsertChunks inserts rows in multi-row INSERT batches respecting Postgres's 32,767 parameter limit.
func BulkInsertChunks(
	ctx context.Context,
	tx pgx.Tx,
	tableName string,
	columns []string,
	rows [][]any,
	chunkSize int,
) (int64, error) {
	if tableName == "" || len(columns) == 0 {
		return 0, core.ConfigurationError("tableName and columns must be non-empty", nil)
	}
	if len(rows) == 0 {
		return 0, nil
	}
	if chunkSize == 0 {
		chunkSize = 1000
	}
	eff, err := effectiveChunkSize(chunkSize, len(columns))
	if err != nil {
		return 0, err
	}

	sanitizedTable := pgx.Identifier{tableName}.Sanitize()
	sanitizedCols := strings.Join(sanitizeColumns(columns), ", ")

	var total int64
	for start := 0; start < len(rows); start += eff {
		end := start + eff
		if end > len(rows) {
			end = len(rows)
		}
		chunk := rows[start:end]

		var sb strings.Builder
		fmt.Fprintf(&sb, "INSERT INTO %s (%s) VALUES ", sanitizedTable, sanitizedCols)
		args := make([]any, 0, len(chunk)*len(columns))
		param := 1
		for rIdx, row := range chunk {
			if len(row) != len(columns) {
				return total, core.ConfigurationError("Row column count does not match columns", nil)
			}
			if rIdx > 0 {
				sb.WriteString(", ")
			}
			sb.WriteByte('(')
			for cIdx, val := range row {
				if cIdx > 0 {
					sb.WriteString(", ")
				}
				fmt.Fprintf(&sb, "$%d", param)
				args = append(args, val)
				param++
			}
			sb.WriteByte(')')
		}
		if _, err := tx.Exec(ctx, sb.String(), args...); err != nil {
			return total, err
		}
		total += int64(len(chunk))
	}
	return total, nil
}

// BulkUpsertChunks executes batched PostgreSQL INSERT ... ON CONFLICT DO UPDATE/NOTHING.
func BulkUpsertChunks(
	ctx context.Context,
	tx pgx.Tx,
	tableName string,
	columns []string,
	rows [][]any,
	conflictColumns []string,
	updateColumns []string,
	chunkSize int,
) (int64, error) {
	if tableName == "" || len(columns) == 0 || len(conflictColumns) == 0 {
		return 0, core.ConfigurationError("tableName, columns, and conflict_columns must be non-empty", nil)
	}
	if len(rows) == 0 {
		return 0, nil
	}
	if chunkSize == 0 {
		chunkSize = 1000
	}
	eff, err := effectiveChunkSize(chunkSize, len(columns))
	if err != nil {
		return 0, err
	}

	sanitizedTable := pgx.Identifier{tableName}.Sanitize()
	sanitizedCols := strings.Join(sanitizeColumns(columns), ", ")
	sanitizedConflict := strings.Join(sanitizeColumns(conflictColumns), ", ")

	var conflictClause string
	if len(updateColumns) > 0 {
		sets := make([]string, len(updateColumns))
		for i, uc := range updateColumns {
			sc := pgx.Identifier{uc}.Sanitize()
			sets[i] = fmt.Sprintf("%s = EXCLUDED.%s", sc, sc)
		}
		conflictClause = fmt.Sprintf(" ON CONFLICT (%s) DO UPDATE SET %s", sanitizedConflict, strings.Join(sets, ", "))
	} else {
		conflictClause = fmt.Sprintf(" ON CONFLICT (%s) DO NOTHING", sanitizedConflict)
	}

	var total int64
	for start := 0; start < len(rows); start += eff {
		end := start + eff
		if end > len(rows) {
			end = len(rows)
		}
		chunk := rows[start:end]

		var sb strings.Builder
		fmt.Fprintf(&sb, "INSERT INTO %s (%s) VALUES ", sanitizedTable, sanitizedCols)
		args := make([]any, 0, len(chunk)*len(columns))
		param := 1
		for rIdx, row := range chunk {
			if len(row) != len(columns) {
				return total, core.ConfigurationError("Row column count does not match columns", nil)
			}
			if rIdx > 0 {
				sb.WriteString(", ")
			}
			sb.WriteByte('(')
			for cIdx, val := range row {
				if cIdx > 0 {
					sb.WriteString(", ")
				}
				fmt.Fprintf(&sb, "$%d", param)
				args = append(args, val)
				param++
			}
			sb.WriteByte(')')
		}
		sb.WriteString(conflictClause)
		if _, err := tx.Exec(ctx, sb.String(), args...); err != nil {
			return total, err
		}
		total += int64(len(chunk))
	}
	return total, nil
}

// CopyRecordsPostgres streams rows using PostgreSQL's binary COPY protocol via pgx.CopyFrom.
func CopyRecordsPostgres(
	ctx context.Context,
	tx pgx.Tx,
	tableName string,
	columns []string,
	rows [][]any,
	schemaName string,
) (int64, error) {
	if len(columns) == 0 {
		return 0, core.ConfigurationError("columns must be non-empty for COPY", nil)
	}
	return CopyFromSourcePostgres(ctx, tx, tableName, columns, pgx.CopyFromRows(rows), schemaName)
}

// CopyFromSourcePostgres streams rows from an arbitrary pgx.CopyFromSource in constant memory.
func CopyFromSourcePostgres(
	ctx context.Context,
	tx pgx.Tx,
	tableName string,
	columns []string,
	source pgx.CopyFromSource,
	schemaName string,
) (int64, error) {
	if tableName == "" || len(columns) == 0 {
		return 0, core.ConfigurationError("tableName and columns must be non-empty for COPY", nil)
	}
	var ident pgx.Identifier
	if schemaName != "" {
		ident = pgx.Identifier{schemaName, tableName}
	} else {
		ident = pgx.Identifier{tableName}
	}
	return tx.CopyFrom(ctx, ident, columns, source)
}
