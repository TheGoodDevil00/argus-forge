package core

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"sync"
	"time"
)

// HealthStatus represents the health state of a managed component.
type HealthStatus string

const (
	HealthHealthy   HealthStatus = "HEALTHY"
	HealthDegraded  HealthStatus = "DEGRADED"
	HealthUnhealthy HealthStatus = "UNHEALTHY"
)

// HealthReport describes a component's health status and diagnostic metadata.
type HealthReport struct {
	Name    string         `json:"name"`
	Status  HealthStatus   `json:"status"`
	Details map[string]any `json:"details,omitempty"`
}

// NewHealthReport creates a HealthReport with a defensive copy of details.
func NewHealthReport(name string, status HealthStatus, details map[string]any) HealthReport {
	var copied map[string]any
	if len(details) > 0 {
		copied = maps.Clone(details)
	} else {
		copied = map[string]any{}
	}
	return HealthReport{
		Name:    name,
		Status:  status,
		Details: copied,
	}
}

// Lifecycle is implemented by stateful infrastructure components (DB pools, relays, transports, worker pools).
type Lifecycle interface {
	Name() string
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	HealthCheck(ctx context.Context) HealthReport
}

// LifecycleManager coordinates startup, rollback on failure, LIFO shutdown, and health checks.
type LifecycleManager struct {
	mu            sync.Mutex
	components    []Lifecycle
	started       []Lifecycle
	stopTimeout   *time.Duration
	healthTimeout *time.Duration
}

// NewLifecycleManager creates a LifecycleManager with optional initial components and timeouts.
func NewLifecycleManager(
	components []Lifecycle,
	stopTimeoutSeconds *float64,
	healthTimeoutSeconds *float64,
) (*LifecycleManager, error) {
	var stopDur *time.Duration
	if stopTimeoutSeconds != nil {
		v := *stopTimeoutSeconds
		if math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
			return nil, ConfigurationError("stop_timeout_seconds must be a finite number > 0", map[string]any{
				"stop_timeout_seconds": v,
			})
		}
		d := time.Duration(v * float64(time.Second))
		stopDur = &d
	} else {
		d := 30 * time.Second
		stopDur = &d
	}

	var healthDur *time.Duration
	if healthTimeoutSeconds != nil {
		v := *healthTimeoutSeconds
		if math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
			return nil, ConfigurationError("health_timeout_seconds must be a finite number > 0", map[string]any{
				"health_timeout_seconds": v,
			})
		}
		d := time.Duration(v * float64(time.Second))
		healthDur = &d
	} else {
		d := 5 * time.Second
		healthDur = &d
	}

	lm := &LifecycleManager{
		stopTimeout:   stopDur,
		healthTimeout: healthDur,
	}
	for _, c := range components {
		if err := lm.Register(c); err != nil {
			return nil, err
		}
	}
	return lm, nil
}

// Register adds a component, rejecting duplicate component names upfront.
func (lm *LifecycleManager) Register(component Lifecycle) error {
	if component == nil {
		return ConfigurationError("Lifecycle component cannot be nil", nil)
	}
	lm.mu.Lock()
	defer lm.mu.Unlock()
	for _, existing := range lm.components {
		if existing.Name() == component.Name() {
			return ConfigurationError(
				fmt.Sprintf("Lifecycle component %q is already registered", component.Name()),
				map[string]any{"component": component.Name()},
			)
		}
	}
	lm.components = append(lm.components, component)
	return nil
}

// StartAll starts all registered components in order, rolling back already-started ones in reverse on error.
func (lm *LifecycleManager) StartAll(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	lm.mu.Lock()
	comps := append([]Lifecycle(nil), lm.components...)
	lm.mu.Unlock()

	for _, comp := range comps {
		if lm.isStarted(comp) {
			continue
		}
		if err := comp.Start(ctx); err != nil {
			// Roll back using Background context so parent cancellation doesn't leak open resources.
			_ = lm.StopAll(context.Background())
			return err
		}
		lm.mu.Lock()
		lm.started = append(lm.started, comp)
		lm.mu.Unlock()
	}
	return nil
}

func (lm *LifecycleManager) isStarted(target Lifecycle) bool {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	for _, s := range lm.started {
		if s.Name() == target.Name() {
			return true
		}
	}
	return false
}

// StopAll stops started components in LIFO order, collecting all errors via errors.Join.
func (lm *LifecycleManager) StopAll(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var errs []error
	for {
		lm.mu.Lock()
		n := len(lm.started)
		if n == 0 {
			lm.mu.Unlock()
			break
		}
		comp := lm.started[n-1]
		lm.started = lm.started[:n-1]
		lm.mu.Unlock()

		stopCtx := ctx
		var cancel context.CancelFunc
		if lm.stopTimeout != nil {
			stopCtx, cancel = context.WithTimeout(ctx, *lm.stopTimeout)
		}
		err := comp.Stop(stopCtx)
		if cancel != nil {
			cancel()
		}
		if err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// HealthCheckAll probes every registered component concurrently with bounded timeout.
func (lm *LifecycleManager) HealthCheckAll(ctx context.Context) map[string]HealthReport {
	if ctx == nil {
		ctx = context.Background()
	}
	lm.mu.Lock()
	comps := append([]Lifecycle(nil), lm.components...)
	lm.mu.Unlock()

	reports := make(map[string]HealthReport, len(comps))
	var repMu sync.Mutex
	var wg sync.WaitGroup

	for _, comp := range comps {
		wg.Add(1)
		go func(c Lifecycle) {
			defer wg.Done()
			hCtx := ctx
			var cancel context.CancelFunc
			if lm.healthTimeout != nil {
				hCtx, cancel = context.WithTimeout(ctx, *lm.healthTimeout)
			}
			defer func() {
				if cancel != nil {
					cancel()
				}
			}()

			var rep HealthReport
			func() {
				defer func() {
					if r := recover(); r != nil {
						rep = NewHealthReport(c.Name(), HealthUnhealthy, map[string]any{
							"error": fmt.Sprintf("health check panic: %v", r),
						})
					}
				}()
				rep = c.HealthCheck(hCtx)
			}()

			repMu.Lock()
			reports[c.Name()] = rep
			repMu.Unlock()
		}(comp)
	}
	wg.Wait()
	return reports
}
