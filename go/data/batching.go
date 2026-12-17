package data

import (
	"context"
	"math"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/core"
)

// BatchChan groups items from in into slices of up to maxSize.
func BatchChan[T any](ctx context.Context, in <-chan T, maxSize int) (<-chan []T, error) {
	if maxSize < 1 {
		return nil, core.ConfigurationError("max_size must be >= 1", map[string]any{"max_size": maxSize})
	}
	if ctx == nil {
		ctx = context.Background()
	}
	out := make(chan []T)
	go func() {
		defer close(out)
		batch := make([]T, 0, maxSize)
		for {
			select {
			case <-ctx.Done():
				return
			case item, ok := <-in:
				if !ok {
					if len(batch) > 0 {
						select {
						case out <- batch:
						case <-ctx.Done():
						}
					}
					return
				}
				batch = append(batch, item)
				if len(batch) >= maxSize {
					select {
					case out <- batch:
					case <-ctx.Done():
						return
					}
					batch = make([]T, 0, maxSize)
				}
			}
		}
	}()
	return out, nil
}

// WindowedBatchChan emits batches when either maxSize is reached or maxWaitSeconds elapses since the first buffered item.
func WindowedBatchChan[T any](
	ctx context.Context,
	in <-chan T,
	maxSize int,
	maxWaitSeconds float64,
	clock core.Clock,
) (<-chan []T, error) {
	if maxSize < 1 {
		return nil, core.ConfigurationError("max_size must be >= 1", map[string]any{"max_size": maxSize})
	}
	if math.IsNaN(maxWaitSeconds) || math.IsInf(maxWaitSeconds, 0) || maxWaitSeconds <= 0 {
		return nil, core.ConfigurationError("max_wait_seconds must be a finite number > 0", map[string]any{
			"max_wait_seconds": maxWaitSeconds,
		})
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if clock == nil {
		clock = core.DefaultClock
	}

	out := make(chan []T)
	go func() {
		defer close(out)
		batch := make([]T, 0, maxSize)
		var timer *time.Timer
		var timerCh <-chan time.Time
		var virtualCh chan struct{}
		var virtualCancel context.CancelFunc

		stopTimers := func() {
			if timer != nil {
				timer.Stop()
				timer = nil
				timerCh = nil
			}
			if virtualCancel != nil {
				virtualCancel()
				virtualCancel = nil
				virtualCh = nil
			}
		}
		defer stopTimers()

		startWindowTimer := func() {
			if vt, ok := clock.(core.VirtualTimerClock); ok && vt.SupportsVirtualTimers() {
				vCtx, vCancel := context.WithCancel(ctx)
				vCh := make(chan struct{})
				virtualCancel = vCancel
				virtualCh = vCh
				go func() {
					if err := clock.Sleep(vCtx, maxWaitSeconds); err == nil {
						close(vCh)
					}
				}()
				return
			}
			dur := time.Duration(maxWaitSeconds * float64(time.Second))
			if dur <= 0 {
				dur = time.Nanosecond
			}
			timer = time.NewTimer(dur)
			timerCh = timer.C
		}

		flush := func() bool {
			if len(batch) == 0 {
				return true
			}
			stopTimers()
			select {
			case out <- batch:
				batch = make([]T, 0, maxSize)
				return true
			case <-ctx.Done():
				return false
			}
		}

		for {
			if len(batch) == 0 {
				select {
				case <-ctx.Done():
					return
				case item, ok := <-in:
					if !ok {
						return
					}
					batch = append(batch, item)
					if len(batch) >= maxSize {
						if !flush() {
							return
						}
					} else {
						startWindowTimer()
					}
				}
				continue
			}

			select {
			case <-ctx.Done():
				return
			case item, ok := <-in:
				if !ok {
					_ = flush()
					return
				}
				batch = append(batch, item)
				if len(batch) >= maxSize {
					if !flush() {
						return
					}
				}
			case <-timerCh:
				if !flush() {
					return
				}
			case <-virtualCh:
				if !flush() {
					return
				}
			}
		}
	}()
	return out, nil
}
