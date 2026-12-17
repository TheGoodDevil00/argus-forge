package httpadapter

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/TheGoodDevil00/argus-forge/go/db"
)

// OrderBatcherConfig configures adaptive micro-batching of order mutations into argus_create_orders_batch.
type OrderBatcherConfig struct {
	TableName      string
	Workers        int
	MaxBatchSize   int
	BatchWindow    time.Duration
	QueueCapacity  int
	OutboxTopic    string
	MaxAttempts    int
	BurstThreshold int64
}

type batchedOrderResp struct {
	responseJSON string
	err          error
}

type batchedOrderReq struct {
	ctx           context.Context
	idemKey       string
	reqHash       string
	sku           string
	ttlSeconds    float64
	sendEmail     bool
	outboxPayload string
	correlationID string
	respCh        chan batchedOrderResp
}

// OrderBatcher coalesces concurrent POST /orders requests into single Postgres batch transactions
// while strictly committing before responding to any caller.
type OrderBatcher struct {
	engine *db.DatabaseEngine
	cfg    OrderBatcherConfig

	queue        chan batchedOrderReq
	stopAcceptCh chan struct{}
	inFlight     atomic.Int64

	mu        sync.RWMutex
	started   bool
	closed    bool
	enqueueWG sync.WaitGroup
	wg        sync.WaitGroup
}

// NewOrderBatcher creates a lifecycle-managed OrderBatcher.
func NewOrderBatcher(engine *db.DatabaseEngine, cfg OrderBatcherConfig) (*OrderBatcher, error) {
	if engine == nil {
		return nil, core.ConfigurationError("DatabaseEngine must be non-nil", nil)
	}
	if cfg.TableName != "hetzner_bench_orders" && cfg.TableName != "example_http_orders" {
		return nil, core.ConfigurationError("Unsupported OrderBatcher table name: "+cfg.TableName, nil)
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 12
	}
	if cfg.MaxBatchSize <= 0 {
		cfg.MaxBatchSize = 32
	}
	if cfg.BatchWindow < 0 {
		cfg.BatchWindow = 0
	}
	if cfg.QueueCapacity <= 0 {
		cfg.QueueCapacity = 2048
	}
	if cfg.OutboxTopic == "" {
		cfg.OutboxTopic = "order.created"
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 5
	}
	if cfg.BurstThreshold <= 0 {
		cfg.BurstThreshold = 4
	}
	return &OrderBatcher{
		engine:       engine,
		cfg:          cfg,
		queue:        make(chan batchedOrderReq, cfg.QueueCapacity),
		stopAcceptCh: make(chan struct{}),
	}, nil
}

func (b *OrderBatcher) Name() string { return "order_batcher" }

// Start launches the flusher worker goroutines (idempotent).
func (b *OrderBatcher) Start(_ context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.started && !b.closed {
		return nil
	}
	if b.closed {
		b.queue = make(chan batchedOrderReq, b.cfg.QueueCapacity)
		b.stopAcceptCh = make(chan struct{})
		b.closed = false
	}
	b.started = true
	q := b.queue
	b.wg.Add(b.cfg.Workers)
	for range b.cfg.Workers {
		go b.runWorker(q)
	}
	return nil
}

// Stop closes the queue and waits for all queued orders to commit cleanly.
func (b *OrderBatcher) Stop(ctx context.Context) error {
	b.mu.Lock()
	if !b.started || b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	close(b.stopAcceptCh)
	q := b.queue
	b.mu.Unlock()

	// Wait for any slow-path tryEnqueue goroutines before closing q so sends never race close(q).
	b.enqueueWG.Wait()
	close(q)

	done := make(chan struct{})
	go func() {
		b.wg.Wait()
		close(done)
	}()

	if ctx == nil {
		<-done
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *OrderBatcher) HealthCheck(_ context.Context) core.HealthReport {
	b.mu.RLock()
	started := b.started
	closed := b.closed
	queued := len(b.queue)
	b.mu.RUnlock()
	status := core.HealthUnhealthy
	if started && !closed {
		status = core.HealthHealthy
	}
	return core.NewHealthReport(b.Name(), status, map[string]any{
		"running":   started && !closed,
		"in_flight": b.inFlight.Load(),
		"queued":    queued,
	})
}

// Submit enqueues an order request and blocks until Postgres commits its outcome or ctx expires.
func (b *OrderBatcher) Submit(
	ctx context.Context,
	idemKey, reqHash, sku string,
	ttlSeconds float64,
	sendEmail bool,
	outboxPayload, corrID string,
) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", core.OperationCanceledError("Operation canceled before batch submit", nil, err)
	}

	b.mu.RLock()
	running := b.started && !b.closed
	b.mu.RUnlock()
	if !running {
		return CreateOrderSingleRT(
			ctx, b.engine, b.cfg.TableName, idemKey, reqHash, sku,
			ttlSeconds, sendEmail, b.cfg.OutboxTopic, outboxPayload, corrID, b.cfg.MaxAttempts,
		)
	}

	req := batchedOrderReq{
		ctx:           ctx,
		idemKey:       idemKey,
		reqHash:       reqHash,
		sku:           sku,
		ttlSeconds:    ttlSeconds,
		sendEmail:     sendEmail,
		outboxPayload: outboxPayload,
		correlationID: corrID,
		respCh:        make(chan batchedOrderResp, 1),
	}

	b.inFlight.Add(1)
	defer b.inFlight.Add(-1)

	if err := b.tryEnqueue(ctx, req); err != nil {
		return "", err
	}

	select {
	case resp := <-req.respCh:
		return resp.responseJSON, resp.err
	case <-ctx.Done():
		if ctx.Err() == context.DeadlineExceeded {
			return "", core.OperationTimeoutError("Request deadline expired waiting for batch commit", nil, ctx.Err())
		}
		return "", core.OperationCanceledError("Request canceled waiting for batch commit", nil, ctx.Err())
	}
}

func (b *OrderBatcher) tryEnqueue(ctx context.Context, req batchedOrderReq) error {
	b.mu.RLock()
	if !b.started || b.closed {
		b.mu.RUnlock()
		return core.BackpressureError("OrderBatcher is shutting down", nil)
	}
	q := b.queue
	stopAcceptCh := b.stopAcceptCh

	// Fast path under RLock: Stop() cannot close q while RLock is held.
	select {
	case q <- req:
		b.mu.RUnlock()
		return nil
	default:
	}

	b.enqueueWG.Add(1)
	b.mu.RUnlock()
	defer b.enqueueWG.Done()

	waitTimer := time.NewTimer(25 * time.Millisecond)
	defer waitTimer.Stop()
	select {
	case <-stopAcceptCh:
		return core.BackpressureError("OrderBatcher is shutting down", nil)
	case q <- req:
		return nil
	case <-ctx.Done():
		if ctx.Err() == context.DeadlineExceeded {
			return core.OperationTimeoutError("Operation deadline expired while batch queue was full", nil, ctx.Err())
		}
		return core.OperationCanceledError("Operation canceled while batch queue was full", nil, ctx.Err())
	case <-waitTimer.C:
		return core.BackpressureError("Order batch queue capacity reached", map[string]any{
			"queue_capacity": b.cfg.QueueCapacity,
		})
	}
}

func (b *OrderBatcher) runWorker(q chan batchedOrderReq) {
	defer b.wg.Done()
	batch := make([]batchedOrderReq, 0, b.cfg.MaxBatchSize)

	for {
		first, ok := <-q
		if !ok {
			return
		}
		batch = append(batch[:0], first)

		// Drain any immediately ready items without waiting.
	drain:
		for len(batch) < b.cfg.MaxBatchSize {
			select {
			case next, ok2 := <-q:
				if !ok2 {
					break drain
				}
				batch = append(batch, next)
			default:
				break drain
			}
		}

		// Under active burst load, coalesce briefly up to BatchWindow.
		if len(batch) < b.cfg.MaxBatchSize && b.cfg.BatchWindow > 0 && b.inFlight.Load() >= b.cfg.BurstThreshold {
			timer := time.NewTimer(b.cfg.BatchWindow)
		collect:
			for len(batch) < b.cfg.MaxBatchSize {
				select {
				case next, ok2 := <-q:
					if !ok2 {
						break collect
					}
					batch = append(batch, next)
				case <-timer.C:
					break collect
				}
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}

		b.flushBatch(batch)
	}
}

func (b *OrderBatcher) flushBatch(raw []batchedOrderReq) {
	live := make([]batchedOrderReq, 0, len(raw))
	for _, item := range raw {
		if err := item.ctx.Err(); err != nil {
			item.respCh <- batchedOrderResp{err: core.OperationCanceledError("Request canceled before batch flush", nil, err)}
			continue
		}
		live = append(live, item)
	}
	if len(live) == 0 {
		return
	}

	if len(live) == 1 {
		item := live[0]
		out, err := CreateOrderSingleRT(
			item.ctx,
			b.engine,
			b.cfg.TableName,
			item.idemKey,
			item.reqHash,
			item.sku,
			item.ttlSeconds,
			item.sendEmail,
			b.cfg.OutboxTopic,
			item.outboxPayload,
			item.correlationID,
			b.cfg.MaxAttempts,
		)
		item.respCh <- batchedOrderResp{responseJSON: out, err: err}
		return
	}

	// Ensure uniform TTL in this batch; if mixed (rare test case), run individually for exact TTL fidelity.
	ttl := live[0].ttlSeconds
	for _, item := range live[1:] {
		if item.ttlSeconds != ttl {
			b.flushIndividually(live)
			return
		}
	}

	n := len(live)
	keys := make([]string, n)
	hashes := make([]string, n)
	skus := make([]string, n)
	sendEmails := make([]bool, n)
	outboxPayloads := make([]string, n)
	corrIDs := make([]string, n)
	for i, item := range live {
		keys[i] = item.idemKey
		hashes[i] = item.reqHash
		skus[i] = item.sku
		sendEmails[i] = item.sendEmail
		outboxPayloads[i] = item.outboxPayload
		corrIDs[i] = item.correlationID
	}

	const batchQ = `SELECT idx, outcome, order_id, response_json
FROM argus_create_orders_batch($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`

	dbCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	rows, err := b.engine.Pool().Query(
		dbCtx,
		batchQ,
		b.cfg.TableName,
		keys,
		hashes,
		skus,
		ttl,
		sendEmails,
		b.cfg.OutboxTopic,
		outboxPayloads,
		corrIDs,
		b.cfg.MaxAttempts,
	)
	if err != nil {
		cancel()
		b.flushIndividually(live)
		return
	}

	results := make([]batchedOrderResp, n)
	seen := make([]bool, n)
	for rows.Next() {
		var idx int
		var outcome string
		var orderID int64
		var respJSON *string
		if scanErr := rows.Scan(&idx, &outcome, &orderID, &respJSON); scanErr != nil {
			rows.Close()
			cancel()
			b.flushIndividually(live)
			return
		}
		if idx < 1 || idx > n {
			continue
		}
		pos := idx - 1
		seen[pos] = true
		item := live[pos]
		switch outcome {
		case "CONFLICT":
			results[pos] = batchedOrderResp{
				err: core.IdempotencyConflictError("Idempotency key already used with a different payload", map[string]any{"key": item.idemKey}),
			}
		case "IN_PROGRESS":
			results[pos] = batchedOrderResp{
				err: core.ConflictError("Request for idempotency key is still in progress", map[string]any{"key": item.idemKey}),
			}
		case "CREATED", "REPLAYED":
			rawJSON := ""
			if respJSON != nil && *respJSON != "" {
				rawJSON = *respJSON
			} else {
				rawJSON = BuildOrderResponseJSON(orderID, item.sku)
			}
			results[pos] = batchedOrderResp{responseJSON: rawJSON}
		default:
			results[pos] = batchedOrderResp{
				err: core.ConfigurationError("Unexpected batch procedure outcome: "+outcome, nil),
			}
		}
	}
	rowsErr := rows.Err()
	rows.Close()
	cancel()
	if rowsErr != nil {
		b.flushIndividually(live)
		return
	}

	for i, item := range live {
		if !seen[i] {
			out, singleErr := CreateOrderSingleRT(
				item.ctx, b.engine, b.cfg.TableName, item.idemKey, item.reqHash, item.sku,
				item.ttlSeconds, item.sendEmail, b.cfg.OutboxTopic, item.outboxPayload, item.correlationID, b.cfg.MaxAttempts,
			)
			item.respCh <- batchedOrderResp{responseJSON: out, err: singleErr}
			continue
		}
		item.respCh <- results[i]
	}
}

func (b *OrderBatcher) flushIndividually(live []batchedOrderReq) {
	for _, item := range live {
		if err := item.ctx.Err(); err != nil {
			item.respCh <- batchedOrderResp{err: core.OperationCanceledError("Request canceled during fallback", nil, err)}
			continue
		}
		out, err := CreateOrderSingleRT(
			item.ctx,
			b.engine,
			b.cfg.TableName,
			item.idemKey,
			item.reqHash,
			item.sku,
			item.ttlSeconds,
			item.sendEmail,
			b.cfg.OutboxTopic,
			item.outboxPayload,
			item.correlationID,
			b.cfg.MaxAttempts,
		)
		item.respCh <- batchedOrderResp{responseJSON: out, err: err}
	}
}
