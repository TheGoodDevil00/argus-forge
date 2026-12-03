package resilience

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/TheGoodDevil00/argus-forge/go/core"
)

// RetryPredicate decides whether a failed attempt error should be retried.
type RetryPredicate func(error) bool

// DefaultRetryPredicate retries only retryable ArgusErrors.
func DefaultRetryPredicate(err error) bool {
	return core.IsRetryable(err)
}

// RetryPolicy configures bounded, deadline-aware retries with backoff.
type RetryPolicy struct {
	MaxAttempts int
	Backoff     BackoffStrategy
	RetryOn     RetryPredicate
	Clock       core.Clock
	Metrics     core.Metrics
	Logger      *core.JsonLogger
}

// NewRetryPolicy validates and builds a RetryPolicy with sensible defaults.
func NewRetryPolicy(maxAttempts int, backoff BackoffStrategy, retryOn RetryPredicate, clock core.Clock, metrics core.Metrics, logger *core.JsonLogger) (*RetryPolicy, error) {
	if maxAttempts == 0 {
		maxAttempts = 3
	}
	if maxAttempts < 1 {
		return nil, core.ConfigurationError("max_attempts must be >= 1", map[string]any{
			"max_attempts": maxAttempts,
		})
	}
	if backoff == nil {
		b, err := NewExponentialBackoff(0.1, 30.0, 2.0, true, nil)
		if err != nil {
			return nil, err
		}
		backoff = b
	}
	if retryOn == nil {
		retryOn = DefaultRetryPredicate
	}
	if clock == nil {
		clock = core.DefaultClock
	}
	if metrics == nil {
		metrics = core.DefaultNoopMetrics
	}
	return &RetryPolicy{
		MaxAttempts: maxAttempts,
		Backoff:     backoff,
		RetryOn:     retryOn,
		Clock:       clock,
		Metrics:     metrics,
		Logger:      logger,
	}, nil
}

// Execute runs fn with retries according to the policy and active OperationContext.
func (p *RetryPolicy) Execute(ctx context.Context, op *core.OperationContext, fn func(context.Context) error) error {
	_, err := RetryExecute(ctx, p, op, func(c context.Context) (struct{}, error) {
		return struct{}{}, fn(c)
	})
	return err
}

// RetryExecute runs a typed fn with retries according to policy and OperationContext.
func RetryExecute[T any](
	ctx context.Context,
	policy *RetryPolicy,
	op *core.OperationContext,
	fn func(context.Context) (T, error),
) (T, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	if policy == nil {
		var err error
		policy, err = NewRetryPolicy(3, nil, nil, nil, nil, nil)
		if err != nil {
			return zero, err
		}
	}
	clk := policy.Clock
	if clk == nil {
		clk = core.DefaultClock
	}
	metrics := policy.Metrics
	if metrics == nil {
		metrics = core.DefaultNoopMetrics
	}
	retryOn := policy.RetryOn
	if retryOn == nil {
		retryOn = DefaultRetryPredicate
	}
	activeOp := op
	if activeOp == nil {
		activeOp = core.FromContext(ctx)
	}
	callCtx := ctx
	if activeOp != nil {
		callCtx = core.WithOperationContext(ctx, activeOp)
	}

	var prevDelay *float64
	for attempt := 1; attempt <= policy.MaxAttempts; attempt++ {
		if activeOp != nil {
			if err := activeOp.CheckActive(clk); err != nil {
				return zero, err
			}
		}
		if err := ctx.Err(); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return zero, core.OperationTimeoutError("Operation timed out", nil, err)
			}
			return zero, core.OperationCanceledError("Operation was canceled", nil, err)
		}

		res, err := fn(callCtx)
		if err == nil {
			return res, nil
		}
		if errors.Is(err, context.Canceled) || core.HasCode(err, core.CodeCanceled) {
			return zero, err
		}
		if !retryOn(err) {
			return zero, err
		}
		if attempt >= policy.MaxAttempts {
			metrics.Increment("retry_exhausted_total", 1, core.Tags{"attempts": strconv.Itoa(attempt)})
			return zero, core.NewRetryExhaustedError(
				fmt.Sprintf("Operation failed after %d attempt(s)", attempt),
				attempt,
				map[string]any{"last_error": err.Error()},
				err,
			)
		}

		delay, delayErr := policy.Backoff.NextDelay(attempt, prevDelay)
		if delayErr != nil {
			return zero, delayErr
		}
		prevDelay = &delay

		if activeOp != nil {
			if activeErr := activeOp.CheckActive(clk); activeErr != nil {
				return zero, activeErr
			}
			if rem := activeOp.RemainingSeconds(clk); rem != nil && delay >= *rem {
				return zero, core.OperationTimeoutError(
					"Remaining deadline too short for next retry backoff",
					map[string]any{
						"attempt":           attempt,
						"delay_seconds":     delay,
						"remaining_seconds": *rem,
					},
					err,
				)
			}
		}

		metrics.Increment("retry_attempts_total", 1, core.Tags{"attempt": strconv.Itoa(attempt)})
		if policy.Logger != nil {
			policy.Logger.Warning(callCtx, "Operation failed: retrying after backoff", map[string]any{
				"attempt":       attempt,
				"delay_seconds": delay,
				"error":         err.Error(),
			})
		}

		if sleepErr := SleepWithContext(callCtx, delay, clk, activeOp); sleepErr != nil {
			return zero, sleepErr
		}
	}
	return zero, core.PermanentError("Unreachable retry state", nil)
}
