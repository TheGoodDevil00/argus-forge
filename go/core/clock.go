package core

import (
	"context"
	"time"
)

// Clock abstracts monotonic and UTC wall-clock time plus context-aware sleeping.
type Clock interface {
	Monotonic() float64
	UTCNow() time.Time
	Sleep(ctx context.Context, seconds float64) error
}

// VirtualTimerClock can be implemented by deterministic test clocks that wake timers on manual Advance().
type VirtualTimerClock interface {
	Clock
	SupportsVirtualTimers() bool
}

// SystemClock is the stateless production Clock backed by Go's monotonic and UTC clocks.
type SystemClock struct {
	origin time.Time
}

// NewSystemClock creates a SystemClock anchored to the current monotonic reading.
func NewSystemClock() *SystemClock {
	return &SystemClock{origin: time.Now()}
}

func (c *SystemClock) Monotonic() float64 {
	return time.Since(c.origin).Seconds()
}

func (c *SystemClock) UTCNow() time.Time {
	return time.Now().UTC()
}

func (c *SystemClock) Sleep(ctx context.Context, seconds float64) error {
	if seconds <= 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	}
	dur := time.Duration(seconds * float64(time.Second))
	if dur <= 0 {
		dur = time.Nanosecond
	}
	timer := time.NewTimer(dur)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// DefaultClock is the shared production SystemClock instance.
var DefaultClock Clock = NewSystemClock()
