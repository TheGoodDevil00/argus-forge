package resilience

import (
	"math"
	"math/rand/v2"
	"sync"

	"github.com/TheGoodDevil00/argus-forge/go/core"
)

// BackoffStrategy computes retry delays in seconds for 1-indexed attempts.
type BackoffStrategy interface {
	NextDelay(attempt int, prevDelay *float64) (float64, error)
}

func validatePositiveFinite(value float64, name string) error {
	if math.IsNaN(value) || math.IsInf(value, 0) || value <= 0 {
		return core.ConfigurationError(name+" must be a finite number > 0", map[string]any{
			name: value,
		})
	}
	return nil
}

func validateAttempt(attempt int) error {
	if attempt < 1 {
		return core.ConfigurationError("attempt must be >= 1", map[string]any{
			"attempt": attempt,
		})
	}
	return nil
}

// FixedBackoff always returns the configured non-negative delay.
type FixedBackoff struct {
	DelaySeconds float64
}

// NewFixedBackoff validates and creates a FixedBackoff.
func NewFixedBackoff(delaySeconds float64) (*FixedBackoff, error) {
	if math.IsNaN(delaySeconds) || math.IsInf(delaySeconds, 0) || delaySeconds < 0 {
		return nil, core.ConfigurationError("delay_seconds must be a finite number >= 0", map[string]any{
			"delay_seconds": delaySeconds,
		})
	}
	return &FixedBackoff{DelaySeconds: delaySeconds}, nil
}

func (b *FixedBackoff) NextDelay(attempt int, _ *float64) (float64, error) {
	if err := validateAttempt(attempt); err != nil {
		return 0, err
	}
	return b.DelaySeconds, nil
}

// ExponentialBackoff computes capped exponential delays with optional AWS Full Jitter.
type ExponentialBackoff struct {
	BaseSeconds float64
	MaxSeconds  float64
	Multiplier  float64
	Jitter      bool
	mu          sync.Mutex
	rng         *rand.Rand
}

// NewExponentialBackoff validates parameters and creates an ExponentialBackoff.
func NewExponentialBackoff(baseSeconds, maxSeconds, multiplier float64, jitter bool, seed *uint64) (*ExponentialBackoff, error) {
	if err := validatePositiveFinite(baseSeconds, "base_seconds"); err != nil {
		return nil, err
	}
	if err := validatePositiveFinite(maxSeconds, "max_seconds"); err != nil {
		return nil, err
	}
	if maxSeconds < baseSeconds {
		return nil, core.ConfigurationError("max_seconds must be >= base_seconds", map[string]any{
			"base_seconds": baseSeconds,
			"max_seconds":  maxSeconds,
		})
	}
	if math.IsNaN(multiplier) || math.IsInf(multiplier, 0) || multiplier < 1.0 {
		return nil, core.ConfigurationError("multiplier must be >= 1", map[string]any{
			"multiplier": multiplier,
		})
	}
	var rng *rand.Rand
	if seed != nil {
		rng = rand.New(rand.NewPCG(*seed, *seed^0x9e3779b97f4a7c15))
	}
	return &ExponentialBackoff{
		BaseSeconds: baseSeconds,
		MaxSeconds:  maxSeconds,
		Multiplier:  multiplier,
		Jitter:      jitter,
		rng:         rng,
	}, nil
}

func (b *ExponentialBackoff) uniform(low, high float64) float64 {
	if high <= low {
		return low
	}
	var u float64
	if b.rng != nil {
		b.mu.Lock()
		u = b.rng.Float64()
		b.mu.Unlock()
	} else {
		u = rand.Float64()
	}
	return low + u*(high-low)
}

func (b *ExponentialBackoff) NextDelay(attempt int, _ *float64) (float64, error) {
	if err := validateAttempt(attempt); err != nil {
		return 0, err
	}
	raw := b.BaseSeconds * math.Pow(b.Multiplier, float64(attempt-1))
	if math.IsInf(raw, 0) || math.IsNaN(raw) {
		raw = b.MaxSeconds
	}
	capped := math.Min(b.MaxSeconds, raw)
	if !b.Jitter {
		return capped, nil
	}
	return b.uniform(0.0, capped), nil
}

// DecorrelatedJitterBackoff implements AWS decorrelated jitter in [base, min(max, prev*3)].
type DecorrelatedJitterBackoff struct {
	BaseSeconds float64
	MaxSeconds  float64
	mu          sync.Mutex
	rng         *rand.Rand
}

// NewDecorrelatedJitterBackoff validates parameters and creates a DecorrelatedJitterBackoff.
func NewDecorrelatedJitterBackoff(baseSeconds, maxSeconds float64, seed *uint64) (*DecorrelatedJitterBackoff, error) {
	if err := validatePositiveFinite(baseSeconds, "base_seconds"); err != nil {
		return nil, err
	}
	if err := validatePositiveFinite(maxSeconds, "max_seconds"); err != nil {
		return nil, err
	}
	if maxSeconds < baseSeconds {
		return nil, core.ConfigurationError("max_seconds must be >= base_seconds", map[string]any{
			"base_seconds": baseSeconds,
			"max_seconds":  maxSeconds,
		})
	}
	var rng *rand.Rand
	if seed != nil {
		rng = rand.New(rand.NewPCG(*seed, *seed^0x9e3779b97f4a7c15))
	}
	return &DecorrelatedJitterBackoff{
		BaseSeconds: baseSeconds,
		MaxSeconds:  maxSeconds,
		rng:         rng,
	}, nil
}

func (b *DecorrelatedJitterBackoff) uniform(low, high float64) float64 {
	if high <= low {
		return low
	}
	var u float64
	if b.rng != nil {
		b.mu.Lock()
		u = b.rng.Float64()
		b.mu.Unlock()
	} else {
		u = rand.Float64()
	}
	return low + u*(high-low)
}

func (b *DecorrelatedJitterBackoff) NextDelay(attempt int, prevDelay *float64) (float64, error) {
	if err := validateAttempt(attempt); err != nil {
		return 0, err
	}
	previous := b.BaseSeconds
	if prevDelay != nil && *prevDelay > previous {
		previous = *prevDelay
	}
	upper := math.Min(b.MaxSeconds, previous*3.0)
	return b.uniform(b.BaseSeconds, upper), nil
}
