package resilience

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/TheGoodDevil00/argus-forge/go/core"
)

// CircuitState represents the state of a CircuitBreaker.
type CircuitState string

const (
	StateClosed   CircuitState = "CLOSED"
	StateOpen     CircuitState = "OPEN"
	StateHalfOpen CircuitState = "HALF_OPEN"
)

// TripPredicate determines whether an error counts toward tripping the circuit breaker.
type TripPredicate func(error) bool

// DefaultTripPredicate trips only on retryable ArgusErrors (excluding CircuitOpenError itself).
func DefaultTripPredicate(err error) bool {
	if err == nil {
		return false
	}
	var co *core.CircuitOpenError
	if errors.As(err, &co) {
		return false
	}
	return core.IsRetryable(err)
}

// CircuitBreakerConfig configures a CircuitBreaker instance.
type CircuitBreakerConfig struct {
	Name                   string
	FailureThreshold       int
	RecoveryTimeoutSeconds float64
	SuccessThreshold       int
	HalfOpenMaxCalls       int
	TripOn                 TripPredicate
	Clock                  core.Clock
	Metrics                core.Metrics
	Logger                 *core.JsonLogger
}

// CircuitBreaker protects downstream dependencies with CLOSED/OPEN/HALF_OPEN state isolation.
type CircuitBreaker struct {
	name                   string
	failureThreshold       int
	recoveryTimeoutSeconds float64
	successThreshold       int
	halfOpenMaxCalls       int
	tripOn                 TripPredicate
	clock                  core.Clock
	metrics                core.Metrics
	logger                 *core.JsonLogger
	rejectTags             core.Tags

	mu                sync.Mutex
	state             CircuitState
	generation        uint64
	failureCount      int
	openedAt          *float64
	halfOpenSuccesses int
	halfOpenInFlight  int
}

// NewCircuitBreaker validates configuration and creates a CircuitBreaker.
func NewCircuitBreaker(cfg CircuitBreakerConfig) (*CircuitBreaker, error) {
	if cfg.Name == "" {
		cfg.Name = "default"
	}
	if cfg.FailureThreshold == 0 {
		cfg.FailureThreshold = 5
	}
	if cfg.FailureThreshold < 1 {
		return nil, core.ConfigurationError("failure_threshold must be >= 1", map[string]any{
			"failure_threshold": cfg.FailureThreshold,
		})
	}
	if cfg.RecoveryTimeoutSeconds == 0 {
		cfg.RecoveryTimeoutSeconds = 30.0
	}
	if math.IsNaN(cfg.RecoveryTimeoutSeconds) || math.IsInf(cfg.RecoveryTimeoutSeconds, 0) || cfg.RecoveryTimeoutSeconds <= 0 {
		return nil, core.ConfigurationError("recovery_timeout_seconds must be a finite number > 0", map[string]any{
			"recovery_timeout_seconds": cfg.RecoveryTimeoutSeconds,
		})
	}
	if cfg.SuccessThreshold == 0 {
		cfg.SuccessThreshold = 2
	}
	if cfg.SuccessThreshold < 1 {
		return nil, core.ConfigurationError("success_threshold must be >= 1", map[string]any{
			"success_threshold": cfg.SuccessThreshold,
		})
	}
	if cfg.HalfOpenMaxCalls == 0 {
		cfg.HalfOpenMaxCalls = 1
	}
	if cfg.HalfOpenMaxCalls < 1 {
		return nil, core.ConfigurationError("half_open_max_calls must be >= 1", map[string]any{
			"half_open_max_calls": cfg.HalfOpenMaxCalls,
		})
	}
	if cfg.TripOn == nil {
		cfg.TripOn = DefaultTripPredicate
	}
	if cfg.Clock == nil {
		cfg.Clock = core.DefaultClock
	}
	if cfg.Metrics == nil {
		cfg.Metrics = core.DefaultNoopMetrics
	}
	return &CircuitBreaker{
		name:                   cfg.Name,
		failureThreshold:       cfg.FailureThreshold,
		recoveryTimeoutSeconds: cfg.RecoveryTimeoutSeconds,
		successThreshold:       cfg.SuccessThreshold,
		halfOpenMaxCalls:       cfg.HalfOpenMaxCalls,
		tripOn:                 cfg.TripOn,
		clock:                  cfg.Clock,
		metrics:                cfg.Metrics,
		logger:                 cfg.Logger,
		rejectTags:             core.Tags{"breaker": cfg.Name},
		state:                  StateClosed,
	}, nil
}

func (cb *CircuitBreaker) refreshStateLocked() CircuitState {
	if cb.state == StateOpen && cb.openedAt != nil {
		elapsed := cb.clock.Monotonic() - *cb.openedAt
		if elapsed >= cb.recoveryTimeoutSeconds {
			cb.transitionLocked(StateHalfOpen)
		}
	}
	return cb.state
}

func (cb *CircuitBreaker) transitionLocked(newState CircuitState) {
	oldState := cb.state
	if oldState == newState {
		return
	}
	cb.state = newState
	cb.generation++
	cb.failureCount = 0
	cb.halfOpenSuccesses = 0
	cb.halfOpenInFlight = 0
	if newState == StateOpen {
		now := cb.clock.Monotonic()
		cb.openedAt = &now
	} else {
		cb.openedAt = nil
	}
	cb.metrics.Increment("circuit_breaker_transitions_total", 1, core.Tags{
		"breaker": cb.name,
		"from":    string(oldState),
		"to":      string(newState),
	})
	if cb.logger != nil {
		cb.logger.Warning(context.Background(), "Circuit breaker state changed", map[string]any{
			"breaker": cb.name,
			"from":    string(oldState),
			"to":      string(newState),
		})
	}
}

// State returns the current breaker state, lazily promoting OPEN -> HALF_OPEN when elapsed.
func (cb *CircuitBreaker) State() CircuitState {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.refreshStateLocked()
}

// BeginCall checks whether a call is allowed and returns (isProbe, generation, error).
func (cb *CircuitBreaker) BeginCall() (bool, uint64, error) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	current := cb.refreshStateLocked()
	if current == StateOpen {
		remaining := 0.0
		if cb.openedAt != nil {
			rem := cb.recoveryTimeoutSeconds - (cb.clock.Monotonic() - *cb.openedAt)
			if rem > 0 {
				remaining = rem
			}
		}
		cb.metrics.Increment("circuit_breaker_rejected_total", 1, cb.rejectTags)
		return false, cb.generation, core.NewCircuitOpenError(
			fmt.Sprintf("Circuit breaker %q is open", cb.name),
			&remaining,
			map[string]any{"breaker": cb.name},
		)
	}
	if current == StateHalfOpen {
		if cb.halfOpenInFlight >= cb.halfOpenMaxCalls {
			cb.metrics.Increment("circuit_breaker_rejected_total", 1, cb.rejectTags)
			zero := 0.0
			return false, cb.generation, core.NewCircuitOpenError(
				fmt.Sprintf("Circuit breaker %q is half open and probe capacity is full", cb.name),
				&zero,
				map[string]any{"breaker": cb.name},
			)
		}
		cb.halfOpenInFlight++
		return true, cb.generation, nil
	}
	return false, cb.generation, nil
}

// EndCall records call completion, failure, or cancellation under generation isolation.
func (cb *CircuitBreaker) EndCall(isProbe bool, generation uint64, err error, canceled bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if generation != cb.generation {
		return
	}
	if isProbe && cb.halfOpenInFlight > 0 {
		cb.halfOpenInFlight--
	}
	if canceled || errors.Is(err, context.Canceled) || core.HasCode(err, core.CodeCanceled) {
		return
	}
	if err == nil {
		if cb.state == StateHalfOpen {
			cb.halfOpenSuccesses++
			if cb.halfOpenSuccesses >= cb.successThreshold {
				cb.transitionLocked(StateClosed)
			}
		} else if cb.state == StateClosed {
			cb.failureCount = 0
		}
		return
	}
	if !cb.tripOn(err) {
		return
	}
	if cb.state == StateHalfOpen {
		cb.transitionLocked(StateOpen)
	} else if cb.state == StateClosed {
		cb.failureCount++
		if cb.failureCount >= cb.failureThreshold {
			cb.transitionLocked(StateOpen)
		}
	}
}

// Call executes fn protected by the circuit breaker.
func (cb *CircuitBreaker) Call(ctx context.Context, fn func(context.Context) error) error {
	_, err := ExecuteBreaker(ctx, cb, func(c context.Context) (struct{}, error) {
		return struct{}{}, fn(c)
	})
	return err
}

// ExecuteBreaker executes a typed function protected by the circuit breaker.
func ExecuteBreaker[T any](ctx context.Context, cb *CircuitBreaker, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	isProbe, gen, err := cb.BeginCall()
	if err != nil {
		return zero, err
	}
	res, callErr := fn(ctx)
	canceled := (ctx != nil && ctx.Err() == context.Canceled) || errors.Is(callErr, context.Canceled) || core.HasCode(callErr, core.CodeCanceled)
	cb.EndCall(isProbe, gen, callErr, canceled)
	return res, callErr
}
