package resilience

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/core"
)

// RunWithTimeout executes fn under an OperationContext deadline shrunk by timeoutSeconds if provided.
func RunWithTimeout[T any](
	ctx context.Context,
	timeoutSeconds *float64,
	op *core.OperationContext,
	clock core.Clock,
	metrics core.Metrics,
	fn func(context.Context) (T, error),
) (T, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	if clock == nil {
		clock = core.DefaultClock
	}
	if metrics == nil {
		metrics = core.DefaultNoopMetrics
	}
	if timeoutSeconds != nil {
		t := *timeoutSeconds
		if math.IsNaN(t) || math.IsInf(t, 0) || t < 0 {
			return zero, core.ConfigurationError("timeout_seconds should be a finite number >= 0", map[string]any{
				"timeout_seconds": t,
			})
		}
	}

	baseOp := op
	if baseOp == nil {
		baseOp = core.FromContext(ctx)
	}
	var scopedOp *core.OperationContext
	var err error
	if baseOp == nil {
		scopedOp, err = core.CreateOperationContext("", timeoutSeconds, clock)
	} else if timeoutSeconds != nil {
		scopedOp, err = baseOp.WithTimeout(*timeoutSeconds, clock)
	} else {
		scopedOp = baseOp
	}
	if err != nil {
		return zero, err
	}

	if err := scopedOp.CheckActive(clock); err != nil {
		if core.HasCode(err, core.CodeTimeout) {
			metrics.Increment("operation_timeout_total", 1, nil)
		} else if core.HasCode(err, core.CodeCanceled) {
			metrics.Increment("operation_canceled_total", 1, nil)
		}
		return zero, err
	}
	select {
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			metrics.Increment("operation_timeout_total", 1, nil)
			return zero, core.OperationTimeoutError("Operation timed out", map[string]any{
				"correlation_id": scopedOp.CorrelationID,
			}, ctx.Err())
		}
		metrics.Increment("operation_canceled_total", 1, nil)
		return zero, core.OperationCanceledError("Operation was canceled", map[string]any{
			"correlation_id": scopedOp.CorrelationID,
		}, ctx.Err())
	default:
	}

	remaining := scopedOp.RemainingSeconds(clock)
	workCtx, workCancel := context.WithCancel(core.WithOperationContext(ctx, scopedOp))
	defer workCancel()

	type result struct {
		val T
		err error
	}
	resCh := make(chan result, 1)
	go func() {
		v, e := fn(workCtx)
		resCh <- result{val: v, err: e}
	}()

	var timeoutCh <-chan time.Time
	var virtualDone <-chan error
	if remaining != nil {
		if vt, ok := clock.(core.VirtualTimerClock); ok && vt.SupportsVirtualTimers() {
			ch := make(chan error, 1)
			go func() {
				ch <- clock.Sleep(workCtx, *remaining)
			}()
			virtualDone = ch
		} else {
			dur := time.Duration(*remaining * float64(time.Second))
			if dur < 0 {
				dur = 0
			}
			timer := time.NewTimer(dur)
			defer timer.Stop()
			timeoutCh = timer.C
		}
	}

	timeoutDetails := map[string]any{
		"correlation_id": scopedOp.CorrelationID,
	}
	if timeoutSeconds != nil {
		timeoutDetails["timeout_seconds"] = *timeoutSeconds
	}

	select {
	case res := <-resCh:
		return res.val, res.err
	case <-scopedOp.Done():
		workCancel()
		metrics.Increment("operation_canceled_total", 1, nil)
		return zero, core.OperationCanceledError("Operation was canceled", map[string]any{
			"correlation_id": scopedOp.CorrelationID,
		}, nil)
	case <-ctx.Done():
		workCancel()
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			metrics.Increment("operation_timeout_total", 1, nil)
			return zero, core.OperationTimeoutError("Operation timed out", timeoutDetails, ctx.Err())
		}
		metrics.Increment("operation_canceled_total", 1, nil)
		return zero, core.OperationCanceledError("Operation was canceled", map[string]any{
			"correlation_id": scopedOp.CorrelationID,
		}, ctx.Err())
	case <-timeoutCh:
		workCancel()
		metrics.Increment("operation_timeout_total", 1, nil)
		return zero, core.OperationTimeoutError("Operation timed out", timeoutDetails, nil)
	case sleepErr := <-virtualDone:
		if sleepErr == nil {
			workCancel()
			metrics.Increment("operation_timeout_total", 1, nil)
			return zero, core.OperationTimeoutError("Operation timed out", timeoutDetails, nil)
		}
		// Fallback if work completed concurrently with cancel.
		select {
		case res := <-resCh:
			return res.val, res.err
		default:
			return zero, core.OperationCanceledError("Operation was canceled", map[string]any{
				"correlation_id": scopedOp.CorrelationID,
			}, sleepErr)
		}
	}
}

// SleepWithContext sleeps for delay seconds, racing against OperationContext and ctx cancellation.
func SleepWithContext(ctx context.Context, delay float64, clock core.Clock, op *core.OperationContext) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if clock == nil {
		clock = core.DefaultClock
	}
	if op == nil {
		return clock.Sleep(ctx, delay)
	}
	if err := op.CheckActive(clock); err != nil {
		return err
	}
	sleepCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	doneCh := op.Done()
	if doneCh != nil {
		go func() {
			select {
			case <-doneCh:
				cancel()
			case <-sleepCtx.Done():
			}
		}()
	}
	if err := clock.Sleep(sleepCtx, delay); err != nil {
		if activeErr := op.CheckActive(clock); activeErr != nil {
			return activeErr
		}
		return core.OperationCanceledError(fmt.Sprintf("Sleep canceled: %v", err), map[string]any{
			"correlation_id": op.CorrelationID,
		}, err)
	}
	return op.CheckActive(clock)
}
