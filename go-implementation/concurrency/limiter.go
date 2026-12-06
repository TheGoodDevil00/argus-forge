package concurrency

import (
	"context"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/core"
)

// ConcurrencyLimiter isolates concurrency per downstream dependency with bounded wait time.
type ConcurrencyLimiter struct {
	name               string
	maxConcurrency     int
	waitTimeoutSeconds *float64
	clock              core.Clock
	metrics            core.Metrics
	tags               core.Tags

	sem      chan struct{}
	inFlight atomic.Int64
}

// NewConcurrencyLimiter validates configuration and creates a ConcurrencyLimiter.
func NewConcurrencyLimiter(
	maxConcurrency int,
	name string,
	waitTimeoutSeconds *float64,
	clock core.Clock,
	metrics core.Metrics,
) (*ConcurrencyLimiter, error) {
	if maxConcurrency < 1 {
		return nil, core.ConfigurationError("max_concurrency must be >= 1", map[string]any{
			"max_concurrency": maxConcurrency,
		})
	}
	if name == "" {
		name = "default"
	}
	if waitTimeoutSeconds != nil {
		w := *waitTimeoutSeconds
		if math.IsNaN(w) || math.IsInf(w, 0) || w < 0 {
			return nil, core.ConfigurationError("wait_timeout_seconds must be a finite number >= 0", map[string]any{
				"wait_timeout_seconds": w,
			})
		}
	}
	if clock == nil {
		clock = core.DefaultClock
	}
	if metrics == nil {
		metrics = core.DefaultNoopMetrics
	}
	return &ConcurrencyLimiter{
		name:               name,
		maxConcurrency:     maxConcurrency,
		waitTimeoutSeconds: waitTimeoutSeconds,
		clock:              clock,
		metrics:            metrics,
		tags:               core.Tags{"limiter": name},
		sem:                make(chan struct{}, maxConcurrency),
	}, nil
}

func (l *ConcurrencyLimiter) Name() string           { return l.name }
func (l *ConcurrencyLimiter) MaxConcurrency() int    { return l.maxConcurrency }
func (l *ConcurrencyLimiter) InFlight() int          { return int(l.inFlight.Load()) }
func (l *ConcurrencyLimiter) Available() int {
	avail := l.maxConcurrency - int(l.inFlight.Load())
	if avail < 0 {
		return 0
	}
	return avail
}

// Acquire takes a bulkhead permit or fails fast with BackpressureError / OperationTimeoutError / OperationCanceledError.
// Caller MUST invoke the returned release function when done.
func (l *ConcurrencyLimiter) Acquire(ctx context.Context, op *core.OperationContext) (func(), error) {
	if err := l.acquirePermit(ctx, op); err != nil {
		return nil, err
	}
	var once sync.Once
	return func() {
		once.Do(l.releasePermit)
	}, nil
}

func (l *ConcurrencyLimiter) acquirePermit(ctx context.Context, op *core.OperationContext) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if op == nil {
		op = core.FromContext(ctx)
	}
	if op != nil {
		if err := op.CheckActive(l.clock); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return core.OperationCanceledError("Operation canceled before acquiring concurrency slot", map[string]any{
			"limiter": l.name,
		}, err)
	}

	// Fast path: non-blocking acquire when capacity is available.
	select {
	case l.sem <- struct{}{}:
		l.markAcquiredNoWrap()
		return nil
	default:
	}

	effectiveWait := l.waitTimeoutSeconds
	if op != nil {
		if rem := op.RemainingSeconds(l.clock); rem != nil {
			if effectiveWait == nil || *rem < *effectiveWait {
				v := *rem
				effectiveWait = &v
			}
		}
	}

	if effectiveWait != nil && *effectiveWait <= 0 {
		l.metrics.Increment("limiter_rejected_total", 1, l.tags)
		return core.BackpressureError(fmt.Sprintf("Concurrency limit reached for %q", l.name), map[string]any{
			"limiter":         l.name,
			"max_concurrency": l.maxConcurrency,
		})
	}

	var timerCh <-chan time.Time
	if effectiveWait != nil {
		dur := time.Duration(*effectiveWait * float64(time.Second))
		timer := time.NewTimer(dur)
		defer timer.Stop()
		timerCh = timer.C
	}

	var opDone <-chan struct{}
	if op != nil {
		opDone = op.Done()
	}

	select {
	case l.sem <- struct{}{}:
		l.markAcquiredNoWrap()
		return nil
	case <-opDone:
		return core.OperationCanceledError("Operation canceled while waiting for concurrency slot", map[string]any{
			"limiter":        l.name,
			"correlation_id": op.CorrelationID,
		}, nil)
	case <-ctx.Done():
		return core.OperationCanceledError("Operation canceled while waiting for concurrency slot", map[string]any{
			"limiter": l.name,
		}, ctx.Err())
	case <-timerCh:
		l.metrics.Increment("limiter_rejected_total", 1, l.tags)
		if op != nil && op.IsExpired(l.clock) {
			return core.OperationTimeoutError("Operation deadline expired while waiting for concurrency slot", map[string]any{
				"limiter":        l.name,
				"correlation_id": op.CorrelationID,
			}, nil)
		}
		return core.BackpressureError(fmt.Sprintf("Timed out waiting for concurrency slot on %q", l.name), map[string]any{
			"limiter":         l.name,
			"max_concurrency": l.maxConcurrency,
		})
	}
}

func (l *ConcurrencyLimiter) markAcquiredNoWrap() {
	cur := l.inFlight.Add(1)
	l.metrics.Gauge("limiter_in_flight", float64(cur), l.tags)
}

func (l *ConcurrencyLimiter) releasePermit() {
	after := l.inFlight.Add(-1)
	l.metrics.Gauge("limiter_in_flight", float64(after), l.tags)
	<-l.sem
}

// Run executes fn inside a concurrency bulkhead permit.
func (l *ConcurrencyLimiter) Run(ctx context.Context, op *core.OperationContext, fn func(context.Context) error) error {
	_, err := RunLimited(ctx, l, op, func(c context.Context) (struct{}, error) {
		return struct{}{}, fn(c)
	})
	return err
}

// RunLimited executes a typed fn inside a concurrency bulkhead permit without closure/Once overhead.
func RunLimited[T any](ctx context.Context, l *ConcurrencyLimiter, op *core.OperationContext, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	if err := l.acquirePermit(ctx, op); err != nil {
		return zero, err
	}
	defer l.releasePermit()
	return fn(ctx)
}

// BulkheadRegistry manages named ConcurrencyLimiter instances consistently.
type BulkheadRegistry struct {
	mu       sync.Mutex
	clock    core.Clock
	metrics  core.Metrics
	limiters map[string]*ConcurrencyLimiter
}

// NewBulkheadRegistry creates a BulkheadRegistry.
func NewBulkheadRegistry(clock core.Clock, metrics core.Metrics) *BulkheadRegistry {
	if clock == nil {
		clock = core.DefaultClock
	}
	if metrics == nil {
		metrics = core.DefaultNoopMetrics
	}
	return &BulkheadRegistry{
		clock:    clock,
		metrics:  metrics,
		limiters: make(map[string]*ConcurrencyLimiter),
	}
}

// GetOrCreate returns an existing bulkhead or registers a new one, rejecting conflicting configs.
func (r *BulkheadRegistry) GetOrCreate(name string, maxConcurrency int, waitTimeoutSeconds *float64) (*ConcurrencyLimiter, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.limiters[name]; ok {
		sameWait := (existing.waitTimeoutSeconds == nil && waitTimeoutSeconds == nil) ||
			(existing.waitTimeoutSeconds != nil && waitTimeoutSeconds != nil && *existing.waitTimeoutSeconds == *waitTimeoutSeconds)
		if existing.maxConcurrency != maxConcurrency || !sameWait {
			return nil, core.ConfigurationError(fmt.Sprintf("Bulkhead %q already registered with different settings", name), map[string]any{
				"name":                       name,
				"requested_max_concurrency":  maxConcurrency,
				"existing_max_concurrency":   existing.maxConcurrency,
				"requested_wait_timeout":     waitTimeoutSeconds,
				"existing_wait_timeout":      existing.waitTimeoutSeconds,
			})
		}
		return existing, nil
	}
	limiter, err := NewConcurrencyLimiter(maxConcurrency, name, waitTimeoutSeconds, r.clock, r.metrics)
	if err != nil {
		return nil, err
	}
	r.limiters[name] = limiter
	return limiter, nil
}

// Snapshot returns live saturation metrics across all registered bulkheads.
func (r *BulkheadRegistry) Snapshot() map[string]map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]map[string]int, len(r.limiters))
	for name, l := range r.limiters {
		out[name] = map[string]int{
			"max_concurrency": l.MaxConcurrency(),
			"in_flight":       l.InFlight(),
			"available":       l.Available(),
		}
	}
	return out
}
