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

// WorkerPoolConfig configures a bounded WorkerPool.
type WorkerPoolConfig struct {
	WorkerCount           int
	MaxQueueSize          int
	Name                  string
	EnqueueTimeoutSeconds *float64
	DrainTimeoutSeconds   *float64
	Clock                 core.Clock
	Metrics               core.Metrics
	Logger                *core.JsonLogger
}

type workResult struct {
	val any
	err error
}

type workItem struct {
	fn      func(context.Context) (any, error)
	op      *core.OperationContext
	resCh   chan workResult
	aborted atomic.Bool
}

var workItemPool = sync.Pool{
	New: func() any {
		return &workItem{resCh: make(chan workResult, 1)}
	},
}

// WorkerPool executes bounded concurrent work with backpressure and graceful drain shutdown.
type WorkerPool struct {
	name                  string
	workerCount           int
	maxQueueSize          int
	enqueueTimeoutSeconds *float64
	drainTimeoutSeconds   *float64
	clock                 core.Clock
	metrics               core.Metrics
	logger                *core.JsonLogger
	tags                  core.Tags

	mu            sync.RWMutex
	queue         chan *workItem
	stopAcceptCh  chan struct{}
	running       bool
	accepting     bool
	activeWorkers atomic.Int64
	queueDepth    atomic.Int64

	enqueueWG    sync.WaitGroup
	workerCtx    context.Context
	workerCancel context.CancelFunc
	workerWG     sync.WaitGroup
	stopMu       sync.Mutex
}

// NewWorkerPool validates settings and creates a WorkerPool (call Start to run workers).
func NewWorkerPool(cfg WorkerPoolConfig) (*WorkerPool, error) {
	if cfg.WorkerCount == 0 {
		cfg.WorkerCount = 4
	}
	if cfg.WorkerCount < 1 {
		return nil, core.ConfigurationError("worker_count must be >= 1", map[string]any{
			"worker_count": cfg.WorkerCount,
		})
	}
	if cfg.MaxQueueSize == 0 {
		cfg.MaxQueueSize = 100
	}
	if cfg.MaxQueueSize < 1 {
		return nil, core.ConfigurationError("max_queue_size must be >= 1", map[string]any{
			"max_queue_size": cfg.MaxQueueSize,
		})
	}
	if cfg.Name == "" {
		cfg.Name = "worker_pool"
	}
	enqueueTimeout := cfg.EnqueueTimeoutSeconds
	if enqueueTimeout == nil {
		z := 0.0
		enqueueTimeout = &z
	} else if math.IsNaN(*enqueueTimeout) || math.IsInf(*enqueueTimeout, 0) || *enqueueTimeout < 0 {
		return nil, core.ConfigurationError("enqueue_timeout_seconds must be a finite number >= 0", map[string]any{
			"enqueue_timeout_seconds": *enqueueTimeout,
		})
	}
	drainTimeout := cfg.DrainTimeoutSeconds
	if drainTimeout == nil {
		d := 30.0
		drainTimeout = &d
	} else if math.IsNaN(*drainTimeout) || math.IsInf(*drainTimeout, 0) || *drainTimeout < 0 {
		return nil, core.ConfigurationError("drain_timeout_seconds must be a finite number >= 0", map[string]any{
			"drain_timeout_seconds": *drainTimeout,
		})
	}
	if cfg.Clock == nil {
		cfg.Clock = core.DefaultClock
	}
	if cfg.Metrics == nil {
		cfg.Metrics = core.DefaultNoopMetrics
	}
	return &WorkerPool{
		name:                  cfg.Name,
		workerCount:           cfg.WorkerCount,
		maxQueueSize:          cfg.MaxQueueSize,
		enqueueTimeoutSeconds: enqueueTimeout,
		drainTimeoutSeconds:   drainTimeout,
		clock:                 cfg.Clock,
		metrics:               cfg.Metrics,
		logger:                cfg.Logger,
		tags:                  core.Tags{"pool": cfg.Name},
	}, nil
}

func (wp *WorkerPool) Name() string       { return wp.name }
func (wp *WorkerPool) ActiveWorkers() int { return int(wp.activeWorkers.Load()) }
func (wp *WorkerPool) QueueDepth() int    { return int(wp.queueDepth.Load()) }
func (wp *WorkerPool) IsRunning() bool {
	wp.mu.RLock()
	defer wp.mu.RUnlock()
	return wp.running
}

// Start spawns the worker goroutines (idempotent).
func (wp *WorkerPool) Start(_ context.Context) error {
	wp.mu.Lock()
	defer wp.mu.Unlock()
	if wp.running {
		return nil
	}
	wp.queue = make(chan *workItem, wp.maxQueueSize)
	wp.stopAcceptCh = make(chan struct{})
	wp.workerCtx, wp.workerCancel = context.WithCancel(context.Background())
	wp.accepting = true
	wp.running = true
	wp.queueDepth.Store(0)

	for i := 0; i < wp.workerCount; i++ {
		wp.workerWG.Add(1)
		go wp.workerLoop(wp.queue, wp.workerCtx)
	}
	return nil
}

func (wp *WorkerPool) enqueueItem(ctx context.Context, item *workItem) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if item.op != nil {
		if err := item.op.CheckActive(wp.clock); err != nil {
			return err
		}
	}

	wp.mu.RLock()
	if !wp.running || !wp.accepting || wp.queue == nil {
		wp.mu.RUnlock()
		wp.metrics.Increment("worker_pool_rejected_total", 1, wp.tags)
		return core.BackpressureError(fmt.Sprintf("Worker pool %q is not accepting work", wp.name), map[string]any{
			"pool": wp.name,
		})
	}
	q := wp.queue
	stopAcceptCh := wp.stopAcceptCh

	// Fast path while holding RLock: avoids closing queue race and avoids timer allocations.
	select {
	case q <- item:
		depth := wp.queueDepth.Add(1)
		wp.mu.RUnlock()
		wp.metrics.Gauge("worker_pool_queue_depth", float64(depth), wp.tags)
		return nil
	default:
	}

	effectiveWait := wp.enqueueTimeoutSeconds
	if item.op != nil {
		if rem := item.op.RemainingSeconds(wp.clock); rem != nil {
			if effectiveWait == nil || *rem < *effectiveWait {
				v := *rem
				effectiveWait = &v
			}
		}
	}
	if effectiveWait != nil && *effectiveWait <= 0 {
		wp.mu.RUnlock()
		wp.metrics.Increment("worker_pool_rejected_total", 1, wp.tags)
		return core.BackpressureError(fmt.Sprintf("Worker pool %q queue is full", wp.name), map[string]any{
			"pool":           wp.name,
			"max_queue_size": wp.maxQueueSize,
		})
	}
	// Track active slow-path enqueuers so Stop() only closes q after all slow-path senders finish.
	wp.enqueueWG.Add(1)
	wp.mu.RUnlock()
	defer wp.enqueueWG.Done()

	var timerCh <-chan time.Time
	if effectiveWait != nil {
		timer := time.NewTimer(time.Duration(*effectiveWait * float64(time.Second)))
		defer timer.Stop()
		timerCh = timer.C
	}
	var opDone <-chan struct{}
	if item.op != nil {
		opDone = item.op.Done()
	}

	select {
	case <-stopAcceptCh:
		wp.metrics.Increment("worker_pool_rejected_total", 1, wp.tags)
		return core.BackpressureError(fmt.Sprintf("Worker pool %q is shutting down", wp.name), map[string]any{
			"pool": wp.name,
		})
	case q <- item:
		depth := wp.queueDepth.Add(1)
		wp.metrics.Gauge("worker_pool_queue_depth", float64(depth), wp.tags)
		return nil
	case <-opDone:
		return core.OperationCanceledError("Operation canceled while waiting to enqueue job", map[string]any{
			"pool":           wp.name,
			"correlation_id": item.op.CorrelationID,
		}, nil)
	case <-ctx.Done():
		return core.OperationCanceledError("Operation canceled while waiting to enqueue job", map[string]any{
			"pool": wp.name,
		}, ctx.Err())
	case <-timerCh:
		wp.metrics.Increment("worker_pool_rejected_total", 1, wp.tags)
		if item.op != nil && item.op.IsExpired(wp.clock) {
			return core.OperationTimeoutError("Operation deadline expired while waiting for worker queue", map[string]any{
				"pool":           wp.name,
				"correlation_id": item.op.CorrelationID,
			}, nil)
		}
		return core.BackpressureError(fmt.Sprintf("Timed out waiting for worker queue on %q", wp.name), map[string]any{
			"pool":           wp.name,
			"max_queue_size": wp.maxQueueSize,
		})
	}
}

func (wp *WorkerPool) workerLoop(q chan *workItem, wCtx context.Context) {
	defer wp.workerWG.Done()
	for item := range q {
		depth := wp.queueDepth.Add(-1)
		wp.metrics.Gauge("worker_pool_queue_depth", float64(depth), wp.tags)
		if item == nil {
			return
		}
		if item.aborted.Load() {
			if item.resCh != nil {
				item.resCh <- workResult{err: core.OperationCanceledError("Queued item aborted", map[string]any{"pool": wp.name}, nil)}
			}
			continue
		}

		active := wp.activeWorkers.Add(1)
		wp.metrics.Gauge("worker_pool_active_workers", float64(active), wp.tags)

		runCtx := wCtx
		if item.op != nil {
			runCtx = core.WithOperationContext(runCtx, item.op)
		}
		var val any
		var err error
		if wCtx.Err() != nil {
			err = core.OperationCanceledError("Worker pool stopped before dequeued item executed", map[string]any{"pool": wp.name}, wCtx.Err())
		} else if item.op != nil {
			err = item.op.CheckActive(wp.clock)
		}
		if err == nil {
			val, err = item.fn(runCtx)
		}

		if err != nil {
			wp.metrics.Increment("worker_pool_failed_total", 1, wp.tags)
			if item.resCh == nil && wp.logger != nil {
				wp.logger.Error(runCtx, "Background worker job failed", map[string]any{"pool": wp.name}, err)
			}
		} else {
			wp.metrics.Increment("worker_pool_completed_total", 1, wp.tags)
		}
		if item.resCh != nil {
			item.resCh <- workResult{val: val, err: err}
		} else {
			item.fn = nil
			item.op = nil
			item.aborted.Store(false)
			workItemPool.Put(item)
		}

		after := wp.activeWorkers.Add(-1)
		wp.metrics.Gauge("worker_pool_active_workers", float64(after), wp.tags)
	}
}

// Submit enqueues a typed job and awaits its result or error.
func SubmitWorkerJob[T any](
	ctx context.Context,
	wp *WorkerPool,
	op *core.OperationContext,
	fn func(context.Context) (T, error),
) (T, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	if op == nil {
		op = core.FromContext(ctx)
	}
	item := workItemPool.Get().(*workItem)
	item.aborted.Store(false)
	item.op = op
	item.fn = func(c context.Context) (any, error) {
		return fn(c)
	}
	// Ensure resCh is empty before enqueueing.
	select {
	case <-item.resCh:
	default:
	}

	if err := wp.enqueueItem(ctx, item); err != nil {
		item.fn = nil
		item.op = nil
		workItemPool.Put(item)
		return zero, err
	}
	var opDone <-chan struct{}
	if op != nil {
		opDone = op.Done()
	}
	select {
	case res := <-item.resCh:
		item.fn = nil
		item.op = nil
		workItemPool.Put(item)
		if res.err != nil {
			return zero, res.err
		}
		typed, _ := res.val.(T)
		return typed, nil
	case <-opDone:
		item.aborted.Store(true)
		return zero, core.OperationCanceledError("Caller canceled waiting for worker result", map[string]any{
			"pool":           wp.name,
			"correlation_id": op.CorrelationID,
		}, nil)
	case <-ctx.Done():
		item.aborted.Store(true)
		return zero, core.OperationCanceledError("Caller canceled waiting for worker result", map[string]any{
			"pool": wp.name,
		}, ctx.Err())
	}
}

// Submit runs a void job and awaits completion.
func (wp *WorkerPool) Submit(ctx context.Context, op *core.OperationContext, fn func(context.Context) error) error {
	_, err := SubmitWorkerJob(ctx, wp, op, func(c context.Context) (struct{}, error) {
		return struct{}{}, fn(c)
	})
	return err
}

// Enqueue submits a fire-and-forget job without waiting for completion.
func (wp *WorkerPool) Enqueue(ctx context.Context, op *core.OperationContext, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if op == nil {
		op = core.FromContext(ctx)
	}
	item := &workItem{
		fn: func(c context.Context) (any, error) {
			return nil, fn(c)
		},
		op: op,
	}
	return wp.enqueueItem(ctx, item)
}

// Stop stops accepting new jobs, drains queued work up to drainTimeoutSeconds, and cancels workers on timeout.
func (wp *WorkerPool) Stop(ctx context.Context) error {
	wp.stopMu.Lock()
	defer wp.stopMu.Unlock()

	wp.mu.Lock()
	if !wp.running || wp.queue == nil {
		wp.mu.Unlock()
		return nil
	}
	wp.accepting = false
	close(wp.stopAcceptCh)
	q := wp.queue
	cancel := wp.workerCancel
	wp.mu.Unlock()

	// Wait for any concurrent slow-path enqueueItem goroutines before closing q.
	wp.enqueueWG.Wait()
	close(q)

	doneCh := make(chan struct{})
	go func() {
		wp.workerWG.Wait()
		close(doneCh)
	}()

	var timeoutDur time.Duration
	if wp.drainTimeoutSeconds != nil {
		timeoutDur = time.Duration(*wp.drainTimeoutSeconds * float64(time.Second))
	} else {
		timeoutDur = 30 * time.Second
	}
	timer := time.NewTimer(timeoutDur)
	defer timer.Stop()

	select {
	case <-doneCh:
	case <-timer.C:
		if cancel != nil {
			cancel()
		}
		for item := range q {
			if item != nil && item.resCh != nil {
				item.resCh <- workResult{err: core.OperationCanceledError("Worker pool drain timeout exceeded", map[string]any{"pool": wp.name}, nil)}
			}
		}
		select {
		case <-doneCh:
		case <-time.After(5 * time.Second):
			if wp.logger != nil {
				wp.logger.Warning(ctx, "Timed out waiting for worker goroutines to exit", map[string]any{"pool": wp.name})
			}
		}
	}

	wp.mu.Lock()
	wp.queue = nil
	wp.running = false
	wp.queueDepth.Store(0)
	wp.mu.Unlock()
	return nil
}

// HealthCheck reports pool saturation and running state.
func (wp *WorkerPool) HealthCheck(_ context.Context) core.HealthReport {
	wp.mu.RLock()
	running := wp.running
	q := wp.queue
	wp.mu.RUnlock()
	if !running || q == nil {
		return core.NewHealthReport(wp.name, core.HealthUnhealthy, map[string]any{"running": false})
	}
	depth := len(q)
	status := core.HealthHealthy
	if depth >= wp.maxQueueSize {
		status = core.HealthDegraded
	}
	return core.NewHealthReport(wp.name, status, map[string]any{
		"worker_count":   wp.workerCount,
		"active_workers": wp.ActiveWorkers(),
		"queue_depth":    depth,
		"max_queue_size": wp.maxQueueSize,
	})
}
