package core

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"math"
	mrand "math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

var uuidChaChaPool = sync.Pool{
	New: func() any {
		var seed [32]byte
		_, _ = crand.Read(seed[:])
		return mrand.NewChaCha8(seed)
	},
}

func newUUIDHex() string {
	rng := uuidChaChaPool.Get().(*mrand.ChaCha8)
	var b [16]byte
	binary.LittleEndian.PutUint64(b[:8], rng.Uint64())
	binary.LittleEndian.PutUint64(b[8:], rng.Uint64())
	uuidChaChaPool.Put(rng)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	var dst [32]byte
	hex.Encode(dst[:], b[:])
	return string(dst[:])
}

var closedSignalCh = func() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}()

type cancelCallback struct {
	id uint64
	fn context.CancelFunc
}

type cancelSignal struct {
	canceled atomic.Bool
	mu       sync.Mutex
	done     chan struct{}
	nextID   uint64
	cbs      []cancelCallback
}

func newCancelSignal() *cancelSignal {
	return &cancelSignal{}
}

func (s *cancelSignal) cancel() {
	if s.canceled.Load() {
		return
	}
	s.mu.Lock()
	if s.canceled.Swap(true) {
		s.mu.Unlock()
		return
	}
	done := s.done
	if done != nil {
		close(done)
	}
	cbs := s.cbs
	s.cbs = nil
	s.mu.Unlock()
	for _, cb := range cbs {
		if cb.fn != nil {
			cb.fn()
		}
	}
}

func (s *cancelSignal) Done() <-chan struct{} {
	if s.canceled.Load() {
		return closedSignalCh
	}
	s.mu.Lock()
	if s.canceled.Load() {
		s.mu.Unlock()
		return closedSignalCh
	}
	if s.done == nil {
		s.done = make(chan struct{})
	}
	ch := s.done
	s.mu.Unlock()
	return ch
}

func (s *cancelSignal) register(fn context.CancelFunc) uint64 {
	if fn == nil {
		return 0
	}
	if s.canceled.Load() {
		fn()
		return 0
	}
	s.mu.Lock()
	if s.canceled.Load() {
		s.mu.Unlock()
		fn()
		return 0
	}
	s.nextID++
	id := s.nextID
	s.cbs = append(s.cbs, cancelCallback{id: id, fn: fn})
	s.mu.Unlock()
	return id
}

func (s *cancelSignal) unregister(id uint64) {
	if id == 0 || s.canceled.Load() {
		return
	}
	s.mu.Lock()
	for i, cb := range s.cbs {
		if cb.id == id {
			last := len(s.cbs) - 1
			s.cbs[i] = s.cbs[last]
			s.cbs[last] = cancelCallback{}
			s.cbs = s.cbs[:last]
			break
		}
	}
	s.mu.Unlock()
}

// OperationContext binds correlation ID, monotonic deadline, and cooperative cancellation.
type OperationContext struct {
	CorrelationID string
	DeadlineAt    *float64
	signal        *cancelSignal
}

// CreateOperationContext constructs an OperationContext with an optional correlation ID and timeout.
func CreateOperationContext(correlationID string, timeoutSeconds *float64, clock Clock) (*OperationContext, error) {
	if clock == nil {
		clock = DefaultClock
	}
	var deadlineAt *float64
	if timeoutSeconds != nil {
		t := *timeoutSeconds
		if math.IsNaN(t) || math.IsInf(t, 0) || t < 0 {
			return nil, ConfigurationError("timeout_seconds must be a finite number >= 0", map[string]any{
				"timeout_seconds": t,
			})
		}
		d := clock.Monotonic() + t
		deadlineAt = &d
	}
	if correlationID == "" {
		correlationID = newUUIDHex()
	}
	return &OperationContext{
		CorrelationID: correlationID,
		DeadlineAt:    deadlineAt,
		signal:        newCancelSignal(),
	}, nil
}

// WithTimeout returns a derived context whose deadline is never later than the parent's deadline.
func (c *OperationContext) WithTimeout(timeoutSeconds float64, clock Clock) (*OperationContext, error) {
	if clock == nil {
		clock = DefaultClock
	}
	if math.IsNaN(timeoutSeconds) || math.IsInf(timeoutSeconds, 0) || timeoutSeconds < 0 {
		return nil, ConfigurationError("timeout_seconds must be a finite number >= 0", map[string]any{
			"timeout_seconds": timeoutSeconds,
		})
	}
	candidate := clock.Monotonic() + timeoutSeconds
	newDeadline := candidate
	if c.DeadlineAt != nil && *c.DeadlineAt < newDeadline {
		newDeadline = *c.DeadlineAt
	}
	return &OperationContext{
		CorrelationID: c.CorrelationID,
		DeadlineAt:    &newDeadline,
		signal:        c.signal,
	}, nil
}

// RemainingSeconds returns remaining budget clamped at >= 0.0, or nil if no deadline is set.
func (c *OperationContext) RemainingSeconds(clock Clock) *float64 {
	if c.DeadlineAt == nil {
		return nil
	}
	if clock == nil {
		clock = DefaultClock
	}
	rem := *c.DeadlineAt - clock.Monotonic()
	if rem < 0 {
		rem = 0
	}
	return &rem
}

// IsExpired reports whether the monotonic deadline has elapsed.
func (c *OperationContext) IsExpired(clock Clock) bool {
	if c.DeadlineAt == nil {
		return false
	}
	if clock == nil {
		clock = DefaultClock
	}
	return clock.Monotonic() >= *c.DeadlineAt
}

// Cancel triggers cooperative cancellation for this OperationContext and any derived scopes.
func (c *OperationContext) Cancel() {
	if c != nil && c.signal != nil {
		c.signal.cancel()
	}
}

// IsCanceled reports whether Cancel has been called.
func (c *OperationContext) IsCanceled() bool {
	return c != nil && c.signal != nil && c.signal.canceled.Load()
}

// Done returns a channel that closes when the OperationContext is canceled.
func (c *OperationContext) Done() <-chan struct{} {
	if c == nil || c.signal == nil {
		return nil
	}
	return c.signal.Done()
}

// CheckActive returns OperationCanceledError or OperationTimeoutError if inactive.
func (c *OperationContext) CheckActive(clock Clock) error {
	if c.IsCanceled() {
		return OperationCanceledError("Operation was canceled", map[string]any{
			"correlation_id": c.CorrelationID,
		}, nil)
	}
	if c.IsExpired(clock) {
		return OperationTimeoutError("Operation timed out", map[string]any{
			"correlation_id": c.CorrelationID,
		}, nil)
	}
	return nil
}

type opContextKey struct{}

// WithOperationContext stores op inside ctx.
func WithOperationContext(ctx context.Context, op *OperationContext) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, opContextKey{}, op)
}

// FromContext retrieves the active OperationContext from ctx, or nil if absent.
func FromContext(ctx context.Context) *OperationContext {
	if ctx == nil {
		return nil
	}
	op, _ := ctx.Value(opContextKey{}).(*OperationContext)
	return op
}

// BindStdContext returns a child context.Context bound to op's cancellation and deadline without spawning goroutines.
func BindStdContext(parent context.Context, op *OperationContext, clock Clock) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	if op == nil {
		return context.WithCancel(parent)
	}
	ctx := WithOperationContext(parent, op)
	if clock == nil {
		clock = DefaultClock
	}
	var cancel context.CancelFunc
	if rem := op.RemainingSeconds(clock); rem != nil {
		if _, isVirtual := clock.(VirtualTimerClock); !isVirtual {
			dur := time.Duration(*rem * float64(time.Second))
			ctx, cancel = context.WithTimeout(ctx, dur)
		} else {
			ctx, cancel = context.WithCancel(ctx)
		}
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}

	if op.signal != nil {
		regID := op.signal.register(cancel)
		return ctx, func() {
			op.signal.unregister(regID)
			cancel()
		}
	}
	return ctx, cancel
}
