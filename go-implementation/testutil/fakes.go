package testutil

import (
	"container/heap"
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/TheGoodDevil00/argus-forge/go/mail"
)

type timerWaiter struct {
	wakeAt float64
	seq    uint64
	ch     chan struct{}
	done   bool
}

type waiterHeap []*timerWaiter

func (h waiterHeap) Len() int           { return len(h) }
func (h waiterHeap) Less(i, j int) bool {
	if h[i].wakeAt == h[j].wakeAt {
		return h[i].seq < h[j].seq
	}
	return h[i].wakeAt < h[j].wakeAt
}
func (h waiterHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *waiterHeap) Push(x any)   { *h = append(*h, x.(*timerWaiter)) }
func (h *waiterHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// FakeClock is a deterministic test clock supporting both auto-advance and manual virtual timers.
type FakeClock struct {
	mu            sync.Mutex
	monotonic     float64
	utc           time.Time
	manualAdvance bool
	seq           uint64
	waiters       waiterHeap
	SleepHistory  []float64
}

// NewFakeClock creates a FakeClock starting at monotonicStart and 2026-01-01T00:00:00Z.
func NewFakeClock(monotonicStart float64, manualAdvance bool) *FakeClock {
	return &FakeClock{
		monotonic:     monotonicStart,
		utc:           time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		manualAdvance: manualAdvance,
	}
}

func (c *FakeClock) SupportsVirtualTimers() bool {
	return c.manualAdvance
}

func (c *FakeClock) Monotonic() float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.monotonic
}

func (c *FakeClock) UTCNow() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.utc
}

// Advance moves monotonic and UTC clocks forward and wakes expired virtual timers.
func (c *FakeClock) Advance(seconds float64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.monotonic += seconds
	c.utc = c.utc.Add(time.Duration(seconds * float64(time.Second)))
	for len(c.waiters) > 0 && c.waiters[0].wakeAt <= c.monotonic {
		w := heap.Pop(&c.waiters).(*timerWaiter)
		if !w.done {
			w.done = true
			close(w.ch)
		}
	}
}

func (c *FakeClock) Sleep(ctx context.Context, seconds float64) error {
	c.mu.Lock()
	c.SleepHistory = append(c.SleepHistory, seconds)
	if !c.manualAdvance {
		if seconds > 0 {
			c.monotonic += seconds
			c.utc = c.utc.Add(time.Duration(seconds * float64(time.Second)))
		}
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	}

	if seconds <= 0 {
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	}

	c.seq++
	w := &timerWaiter{
		wakeAt: c.monotonic + seconds,
		seq:    c.seq,
		ch:     make(chan struct{}),
	}
	heap.Push(&c.waiters, w)
	c.mu.Unlock()

	select {
	case <-ctx.Done():
		c.mu.Lock()
		if !w.done {
			w.done = true
		}
		c.mu.Unlock()
		return ctx.Err()
	case <-w.ch:
		return nil
	}
}

// MetricRecord captures a single recorded counter, gauge, or observation.
type MetricRecord struct {
	Name  string
	Value float64
	Tags  map[string]string
}

// FakeMetrics captures emitted metrics for assertions.
type FakeMetrics struct {
	mu           sync.Mutex
	Counters     []MetricRecord
	Gauges       []MetricRecord
	Observations []MetricRecord
}

func NewFakeMetrics() *FakeMetrics { return &FakeMetrics{} }

func cloneTags(tags core.Tags) map[string]string {
	out := make(map[string]string, len(tags))
	for k, v := range tags {
		out[k] = v
	}
	return out
}

func (m *FakeMetrics) Increment(name string, value float64, tags core.Tags) {
	m.mu.Lock()
	m.Counters = append(m.Counters, MetricRecord{Name: name, Value: value, Tags: cloneTags(tags)})
	m.mu.Unlock()
}

func (m *FakeMetrics) Gauge(name string, value float64, tags core.Tags) {
	m.mu.Lock()
	m.Gauges = append(m.Gauges, MetricRecord{Name: name, Value: value, Tags: cloneTags(tags)})
	m.mu.Unlock()
}

func (m *FakeMetrics) Observe(name string, value float64, tags core.Tags) {
	m.mu.Lock()
	m.Observations = append(m.Observations, MetricRecord{Name: name, Value: value, Tags: cloneTags(tags)})
	m.mu.Unlock()
}

// FakeMailTransport records sent emails and replays scripted errors.
type FakeMailTransport struct {
	mu             sync.Mutex
	SentMessages   []mail.EmailMessageData
	scriptedErrors []error
}

func NewFakeMailTransport() *FakeMailTransport { return &FakeMailTransport{} }

func (t *FakeMailTransport) FailNext(err error) {
	t.mu.Lock()
	t.scriptedErrors = append(t.scriptedErrors, err)
	t.mu.Unlock()
}

func (t *FakeMailTransport) Send(_ context.Context, msg mail.EmailMessageData) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.scriptedErrors) > 0 {
		err := t.scriptedErrors[0]
		t.scriptedErrors = t.scriptedErrors[1:]
		return "", err
	}
	t.SentMessages = append(t.SentMessages, msg)
	return fmt.Sprintf("250 OK fake-msg-%d", len(t.SentMessages)), nil
}
