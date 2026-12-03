package db

import (
	"context"
	"errors"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/TheGoodDevil00/argus-forge/go/resilience"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// TransientPGSQLStates lists PostgreSQL SQLSTATE codes safe for whole-transaction retry.
var TransientPGSQLStates = map[string]bool{
	"40001": true, // serialization_failure
	"40P01": true, // deadlock_detected
}

// ExtractSQLState extracts the PostgreSQL 5-character SQLSTATE from an error chain if present.
func ExtractSQLState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code != "" {
		return pgErr.Code
	}
	return ""
}

// IsRetryableDBError reports whether err is a retryable ArgusError or Postgres 40001/40P01 error.
func IsRetryableDBError(err error) bool {
	if err == nil {
		return false
	}
	if core.IsRetryable(err) {
		return true
	}
	return TransientPGSQLStates[ExtractSQLState(err)]
}

// RunInTxWithRetry executes fn inside a fresh database transaction per retry attempt on 40001/40P01 or retryable errors.
func RunInTxWithRetry[T any](
	ctx context.Context,
	engine *DatabaseEngine,
	opts SessionOptions,
	policy *resilience.RetryPolicy,
	op *core.OperationContext,
	clock core.Clock,
	metrics core.Metrics,
	fn func(context.Context, pgx.Tx) (T, error),
) (T, error) {
	if clock == nil {
		clock = core.DefaultClock
	}
	if metrics == nil {
		metrics = core.DefaultNoopMetrics
	}

	var activePolicy *resilience.RetryPolicy
	if policy == nil {
		backoff, err := resilience.NewExponentialBackoff(0.02, 1.0, 2.0, true, nil)
		if err != nil {
			var zero T
			return zero, err
		}
		activePolicy, err = resilience.NewRetryPolicy(4, backoff, IsRetryableDBError, clock, metrics, nil)
		if err != nil {
			var zero T
			return zero, err
		}
	} else {
		copied := *policy
		if copied.RetryOn == nil {
			copied.RetryOn = IsRetryableDBError
		}
		if copied.Clock == nil {
			copied.Clock = clock
		}
		if copied.Metrics == nil {
			copied.Metrics = metrics
		}
		activePolicy = &copied
	}

	return resilience.RetryExecute(ctx, activePolicy, op, func(attemptCtx context.Context) (T, error) {
		return SessionScope(attemptCtx, engine, opts, fn)
	})
}
