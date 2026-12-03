package concurrency

import (
	"context"
	"sync"

	"github.com/TheGoodDevil00/argus-forge/go/core"
)

// SingleFlightResult holds the result of a coalesced call and whether callers shared execution.
type SingleFlightResult[T any] struct {
	Value  T
	Shared bool
}

type flight struct {
	done         chan struct{}
	val          any
	err          error
	waiters      int
	totalCallers int
	cancelLeader context.CancelFunc
}

// SingleFlight coalesces concurrent identical work by key, with orphan cancellation.
type SingleFlight struct {
	name    string
	metrics core.Metrics
	mu      sync.Mutex
	flights map[string]*flight
}

// NewSingleFlight constructs a SingleFlight group.
func NewSingleFlight(name string, metrics core.Metrics) *SingleFlight {
	if name == "" {
		name = "single_flight"
	}
	if metrics == nil {
		metrics = core.DefaultNoopMetrics
	}
	return &SingleFlight{
		name:    name,
		metrics: metrics,
		flights: make(map[string]*flight),
	}
}

// InFlightKeys returns the number of currently active flights.
func (sf *SingleFlight) InFlightKeys() int {
	sf.mu.Lock()
	defer sf.mu.Unlock()
	return len(sf.flights)
}

// Call executes fn coalesced by key and returns the result value.
func CallSingleFlight[T any](ctx context.Context, sf *SingleFlight, key string, fn func(context.Context) (T, error)) (T, error) {
	res, err := CallSingleFlightDetailed(ctx, sf, key, fn)
	return res.Value, err
}

// CallSingleFlightDetailed executes fn coalesced by key and reports whether execution was shared.
func CallSingleFlightDetailed[T any](
	ctx context.Context,
	sf *SingleFlight,
	key string,
	fn func(context.Context) (T, error),
) (SingleFlightResult[T], error) {
	var zero SingleFlightResult[T]
	if key == "" {
		return zero, core.ConfigurationError("SingleFlight key must be non-empty", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	sf.mu.Lock()
	fl, exists := sf.flights[key]
	if !exists {
		callerOp := core.FromContext(ctx)
		var leaderOp *core.OperationContext
		if callerOp != nil {
			leaderOp, _ = core.CreateOperationContext(callerOp.CorrelationID, nil, nil)
		}
		leaderCtx, leaderCancel := context.WithCancel(context.Background())
		if leaderOp != nil {
			leaderCtx = core.WithOperationContext(leaderCtx, leaderOp)
		}
		fl = &flight{
			done:         make(chan struct{}),
			cancelLeader: leaderCancel,
		}
		sf.flights[key] = fl
		sf.metrics.Increment("single_flight_leaders_total", 1, core.Tags{"group": sf.name})

		go func(f *flight) {
			defer func() {
				leaderCancel()
				sf.mu.Lock()
				if sf.flights[key] == f {
					delete(sf.flights, key)
				}
				sf.mu.Unlock()
				close(f.done)
			}()
			v, err := fn(leaderCtx)
			f.val = v
			f.err = err
		}(fl)
	} else {
		sf.metrics.Increment("single_flight_coalesced_total", 1, core.Tags{"group": sf.name})
	}

	fl.waiters++
	fl.totalCallers++
	sf.mu.Unlock()

	defer func() {
		sf.mu.Lock()
		fl.waiters--
		if fl.waiters == 0 {
			if sf.flights[key] == fl {
				delete(sf.flights, key)
			}
			fl.cancelLeader()
		}
		sf.mu.Unlock()
	}()

	callerOp := core.FromContext(ctx)
	var opDone <-chan struct{}
	if callerOp != nil {
		opDone = callerOp.Done()
	}

	select {
	case <-fl.done:
		sf.mu.Lock()
		shared := fl.totalCallers > 1
		sf.mu.Unlock()
		if fl.err != nil {
			return SingleFlightResult[T]{Shared: shared}, fl.err
		}
		typedVal, _ := fl.val.(T)
		return SingleFlightResult[T]{Value: typedVal, Shared: shared}, nil
	case <-opDone:
		return zero, core.OperationCanceledError("Caller canceled while waiting on SingleFlight", map[string]any{
			"key": key,
		}, nil)
	case <-ctx.Done():
		return zero, core.OperationCanceledError("Caller canceled while waiting on SingleFlight", map[string]any{
			"key": key,
		}, ctx.Err())
	}
}
