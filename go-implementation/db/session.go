package db

import (
	"context"
	"fmt"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/jackc/pgx/v5"
)

// IsolationLevel configures the PostgreSQL transaction isolation level.
type IsolationLevel string

const (
	IsolationReadCommitted  IsolationLevel = "READ COMMITTED"
	IsolationRepeatableRead IsolationLevel = "REPEATABLE READ"
	IsolationSerializable   IsolationLevel = "SERIALIZABLE"
)

func (l IsolationLevel) toPgx() (pgx.TxIsoLevel, error) {
	switch l {
	case "":
		return "", nil
	case IsolationReadCommitted:
		return pgx.ReadCommitted, nil
	case IsolationRepeatableRead:
		return pgx.RepeatableRead, nil
	case IsolationSerializable:
		return pgx.Serializable, nil
	default:
		return "", core.ConfigurationError(fmt.Sprintf("Unsupported isolation level: %q", l), map[string]any{
			"isolation_level": string(l),
		})
	}
}

// SessionOptions specifies isolation level and read-only mode for a transaction scope.
type SessionOptions struct {
	IsolationLevel IsolationLevel
	ReadOnly       bool
}

// SessionScope runs fn inside a PostgreSQL transaction with automatic commit/rollback and PgBouncer timeouts.
func SessionScope[T any](
	ctx context.Context,
	engine *DatabaseEngine,
	opts SessionOptions,
	fn func(context.Context, pgx.Tx) (T, error),
) (T, error) {
	return sessionScopeWithTimeoutMode(ctx, engine, opts, true, fn)
}

func sessionScopeWithTimeoutMode[T any](
	ctx context.Context,
	engine *DatabaseEngine,
	opts SessionOptions,
	applyTimeouts bool,
	fn func(context.Context, pgx.Tx) (T, error),
) (T, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	if engine == nil || engine.Pool() == nil {
		return zero, core.ConfigurationError("DatabaseEngine is not started", nil)
	}

	iso, err := opts.IsolationLevel.toPgx()
	if err != nil {
		return zero, err
	}
	txOpts := pgx.TxOptions{
		IsoLevel: iso,
	}
	if opts.ReadOnly {
		txOpts.AccessMode = pgx.ReadOnly
	} else {
		txOpts.AccessMode = pgx.ReadWrite
	}

	beginCtx := ctx
	var beginCancel context.CancelFunc
	if acquireTimeout := engine.AcquireTimeout(); acquireTimeout > 0 {
		beginCtx, beginCancel = context.WithTimeout(ctx, acquireTimeout)
	}
	tx, err := engine.Pool().BeginTx(beginCtx, txOpts)
	if beginCancel != nil {
		beginCancel()
	}
	if err != nil {
		return zero, err
	}

	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.Background())
		}
	}()

	if applyTimeouts {
		if timeoutSQL := engine.PgBouncerTimeoutSQL(); timeoutSQL != "" {
			if _, err := tx.Exec(ctx, timeoutSQL); err != nil {
				return zero, err
			}
		}
	}

	res, fnErr := fn(ctx, tx)
	if fnErr != nil {
		return zero, fnErr
	}

	if err := tx.Commit(ctx); err != nil {
		return zero, err
	}
	committed = true
	return res, nil
}

// UnitOfWork provides transaction scoping bound to a DatabaseEngine.
type UnitOfWork struct {
	engine *DatabaseEngine
}

// NewUnitOfWork constructs a UnitOfWork for engine.
func NewUnitOfWork(engine *DatabaseEngine) *UnitOfWork {
	return &UnitOfWork{engine: engine}
}

// Begin executes fn inside a transaction scope.
func (u *UnitOfWork) Begin(ctx context.Context, opts SessionOptions, fn func(context.Context, pgx.Tx) error) error {
	_, err := SessionScope(ctx, u.engine, opts, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		return struct{}{}, fn(c, tx)
	})
	return err
}
