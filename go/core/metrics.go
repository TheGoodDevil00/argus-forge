package core

// Tags carries low-cardinality metric dimensions.
type Tags map[string]string

// Metrics abstracts counters, gauges, and observations (histograms/timers).
type Metrics interface {
	Increment(name string, value float64, tags Tags)
	Gauge(name string, value float64, tags Tags)
	Observe(name string, value float64, tags Tags)
}

// NoopMetrics is a zero-overhead Metrics implementation used by default.
type NoopMetrics struct{}

func (NoopMetrics) Increment(string, float64, Tags) {}
func (NoopMetrics) Gauge(string, float64, Tags)     {}
func (NoopMetrics) Observe(string, float64, Tags)   {}

// DefaultNoopMetrics is the shared NoopMetrics singleton.
var DefaultNoopMetrics Metrics = NoopMetrics{}

// MeasureDuration starts a timer and returns a closure suitable for defer to record elapsed seconds.
func MeasureDuration(metrics Metrics, name string, tags Tags, clock Clock) func() {
	if metrics == nil {
		metrics = DefaultNoopMetrics
	}
	if clock == nil {
		clock = DefaultClock
	}
	start := clock.Monotonic()
	return func() {
		elapsed := clock.Monotonic() - start
		if elapsed < 0 {
			elapsed = 0
		}
		metrics.Observe(name, elapsed, tags)
	}
}
