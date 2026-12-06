package db

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/TheGoodDevil00/argus-forge/go/resilience"
	"github.com/jackc/pgx/v5"
)

// OutboxStatus represents the lifecycle state of an outbox event row.
type OutboxStatus string

const (
	OutboxPending    OutboxStatus = "PENDING"
	OutboxProcessing OutboxStatus = "PROCESSING"
	OutboxSent       OutboxStatus = "SENT"
	OutboxDeadLetter OutboxStatus = "DEAD_LETTER"
)

// OutboxEvent represents a claimed outbox row dispatched to registered handlers.
type OutboxEvent struct {
	ID            int64
	Topic         string
	PayloadJSON   string
	Payload       map[string]any
	CorrelationID *string
	Attempts      int
	MaxAttempts   int
	ClaimVersion  int
	AvailableAt   time.Time
}

// OutboxHandler processes a claimed OutboxEvent outside any DB transaction.
type OutboxHandler func(context.Context, OutboxEvent) error

// OutboxWriter enqueues events inside the caller's active PostgreSQL transaction.
type OutboxWriter struct {
	clock core.Clock
}

// NewOutboxWriter constructs an OutboxWriter.
func NewOutboxWriter(clock core.Clock) *OutboxWriter {
	if clock == nil {
		clock = core.DefaultClock
	}
	return &OutboxWriter{clock: clock}
}

// EnqueueOptions customizes outbox enqueue behavior.
type EnqueueOptions struct {
	MaxAttempts   int
	AvailableAt   *time.Time
	CorrelationID *string
}

const insertOutboxSQL = `
INSERT INTO argus_outbox_events (
    topic, payload_json, correlation_id, status, attempts, max_attempts,
    available_at, lease_until, claim_version, last_error, created_at, sent_at
) VALUES ($1, $2, $3, 'PENDING', 0, $4, $5, NULL, 0, NULL, $6, NULL)
RETURNING id
`

// Enqueue inserts an outbox event into tx and returns its generated event ID.
func (w *OutboxWriter) Enqueue(
	ctx context.Context,
	tx pgx.Tx,
	topic string,
	payload any,
	opts EnqueueOptions,
) (int64, error) {
	if topic == "" {
		return 0, core.ConfigurationError("Outbox topic must be non-empty", nil)
	}
	maxAttempts := opts.MaxAttempts
	if maxAttempts == 0 {
		maxAttempts = 5
	}
	if maxAttempts < 1 {
		return 0, core.ConfigurationError("max_attempts must be >= 1", map[string]any{"max_attempts": maxAttempts})
	}

	var corrID *string
	if opts.CorrelationID != nil {
		corrID = opts.CorrelationID
	} else if op := core.FromContext(ctx); op != nil && op.CorrelationID != "" {
		cid := op.CorrelationID
		corrID = &cid
	}

	now := w.clock.UTCNow()
	avail := now
	if opts.AvailableAt != nil {
		avail = *opts.AvailableAt
	}

	p := dbJSONPool.Get().(*pooledDBJSON)
	p.buf.Reset()
	if err := p.enc.Encode(payload); err != nil {
		if p.buf.Cap() <= 64*1024 {
			dbJSONPool.Put(p)
		}
		return 0, core.ConfigurationError(fmt.Sprintf("Failed to serialize outbox payload: %v", err), nil)
	}
	payloadJSON := string(bytes.TrimSuffix(p.buf.Bytes(), []byte{'\n'}))
	if p.buf.Cap() <= 64*1024 {
		dbJSONPool.Put(p)
	}

	var id int64
	if err := tx.QueryRow(ctx, insertOutboxSQL, topic, payloadJSON, corrID, maxAttempts, avail, now).Scan(&id); err != nil {
		return 0, err
	}
	return id, nil
}

// OutboxRelayConfig configures a 3-phase SKIP LOCKED outbox relay.
type OutboxRelayConfig struct {
	Name                   string
	BatchSize              int
	PollIntervalSeconds    float64
	MaxPollIntervalSeconds float64
	LeaseSeconds           float64
	HandlerConcurrency     int
	Backoff                resilience.BackoffStrategy
	Clock                  core.Clock
	Metrics                core.Metrics
	Logger                 *core.JsonLogger
}

// OutboxRelay implements the 3-phase Claim / Dispatch / Finalize transactional outbox worker.
type OutboxRelay struct {
	engine             *DatabaseEngine
	name               string
	batchSize          int
	pollInterval       float64
	maxPollInterval    float64
	leaseSeconds       float64
	handlerConcurrency int
	backoff            resilience.BackoffStrategy
	clock              core.Clock
	metrics            core.Metrics
	logger             *core.JsonLogger

	handlersMu sync.RWMutex
	handlers   map[string]OutboxHandler

	mu      sync.Mutex
	running bool
	cancel  context.CancelFunc
	done    chan struct{}
}

// NewOutboxRelay validates settings and creates an OutboxRelay.
func NewOutboxRelay(engine *DatabaseEngine, cfg OutboxRelayConfig) (*OutboxRelay, error) {
	if engine == nil {
		return nil, core.ConfigurationError("DatabaseEngine must be non-nil", nil)
	}
	if cfg.Name == "" {
		cfg.Name = "outbox_relay"
	}
	if cfg.BatchSize == 0 {
		cfg.BatchSize = 50
	}
	if cfg.BatchSize < 1 {
		return nil, core.ConfigurationError("batch_size must be >= 1", nil)
	}
	if cfg.PollIntervalSeconds == 0 {
		cfg.PollIntervalSeconds = 0.5
	}
	if math.IsNaN(cfg.PollIntervalSeconds) || math.IsInf(cfg.PollIntervalSeconds, 0) || cfg.PollIntervalSeconds <= 0 {
		return nil, core.ConfigurationError("poll_interval_seconds must be > 0", nil)
	}
	maxPoll := cfg.MaxPollIntervalSeconds
	if maxPoll == 0 {
		maxPoll = cfg.PollIntervalSeconds
	}
	if math.IsNaN(maxPoll) || math.IsInf(maxPoll, 0) || maxPoll < cfg.PollIntervalSeconds {
		return nil, core.ConfigurationError("max_poll_interval_seconds must be >= poll_interval_seconds", nil)
	}
	if cfg.LeaseSeconds == 0 {
		cfg.LeaseSeconds = 30.0
	}
	if math.IsNaN(cfg.LeaseSeconds) || math.IsInf(cfg.LeaseSeconds, 0) || cfg.LeaseSeconds <= 0 {
		return nil, core.ConfigurationError("lease_seconds must be > 0", nil)
	}
	if cfg.HandlerConcurrency == 0 {
		cfg.HandlerConcurrency = 10
	}
	if cfg.HandlerConcurrency < 1 {
		return nil, core.ConfigurationError("handler_concurrency must be >= 1", nil)
	}
	if cfg.Backoff == nil {
		b, err := resilience.NewExponentialBackoff(1.0, 300.0, 2.0, true, nil)
		if err != nil {
			return nil, err
		}
		cfg.Backoff = b
	}
	if cfg.Clock == nil {
		cfg.Clock = core.DefaultClock
	}
	if cfg.Metrics == nil {
		cfg.Metrics = core.DefaultNoopMetrics
	}
	return &OutboxRelay{
		engine:             engine,
		name:               cfg.Name,
		batchSize:          cfg.BatchSize,
		pollInterval:       cfg.PollIntervalSeconds,
		maxPollInterval:    maxPoll,
		leaseSeconds:       cfg.LeaseSeconds,
		handlerConcurrency: cfg.HandlerConcurrency,
		backoff:            cfg.Backoff,
		clock:              cfg.Clock,
		metrics:            cfg.Metrics,
		logger:             cfg.Logger,
		handlers:           make(map[string]OutboxHandler),
	}, nil
}

func (r *OutboxRelay) Name() string { return r.name }

// RegisterHandler registers an OutboxHandler for topic.
func (r *OutboxRelay) RegisterHandler(topic string, handler OutboxHandler) error {
	if topic == "" {
		return core.ConfigurationError("Outbox topic must be non-empty", nil)
	}
	if handler == nil {
		return core.ConfigurationError("Outbox handler must be non-nil", nil)
	}
	r.handlersMu.Lock()
	r.handlers[topic] = handler
	r.handlersMu.Unlock()
	return nil
}

const claimOutboxBatchSQL = `
WITH picked AS (
    SELECT id
    FROM argus_outbox_events
    WHERE (status = 'PENDING' AND available_at <= $1)
       OR (status = 'PROCESSING' AND lease_until <= $1)
    ORDER BY available_at ASC, id ASC
    LIMIT $2
    FOR UPDATE SKIP LOCKED
)
UPDATE argus_outbox_events e
SET status = 'PROCESSING',
    lease_until = $3,
    claim_version = e.claim_version + 1
FROM picked
WHERE e.id = picked.id
RETURNING e.id, e.topic, e.payload_json, e.correlation_id, e.attempts, e.max_attempts, e.claim_version, e.available_at
`

func (r *OutboxRelay) claimBatch(ctx context.Context) ([]OutboxEvent, error) {
	now := r.clock.UTCNow()
	leaseUntil := now.Add(time.Duration(r.leaseSeconds * float64(time.Second)))

	events, err := SessionScope(ctx, r.engine, SessionOptions{}, func(c context.Context, tx pgx.Tx) ([]OutboxEvent, error) {
		rows, qErr := tx.Query(c, claimOutboxBatchSQL, now, r.batchSize, leaseUntil)
		if qErr != nil {
			return nil, qErr
		}
		defer rows.Close()

		var claimed []OutboxEvent
		for rows.Next() {
			var ev OutboxEvent
			if scanErr := rows.Scan(
				&ev.ID,
				&ev.Topic,
				&ev.PayloadJSON,
				&ev.CorrelationID,
				&ev.Attempts,
				&ev.MaxAttempts,
				&ev.ClaimVersion,
				&ev.AvailableAt,
			); scanErr != nil {
				return nil, scanErr
			}
			var decoded map[string]any
			if unmErr := json.Unmarshal([]byte(ev.PayloadJSON), &decoded); unmErr == nil {
				ev.Payload = decoded
			}
			claimed = append(claimed, ev)
		}
		if rowsErr := rows.Err(); rowsErr != nil {
			return nil, rowsErr
		}
		return claimed, nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(events, func(i, j int) bool {
		if !events[i].AvailableAt.Equal(events[j].AvailableAt) {
			return events[i].AvailableAt.Before(events[j].AvailableAt)
		}
		return events[i].ID < events[j].ID
	})
	return events, nil
}

type outboxOutcome struct {
	event    OutboxEvent
	errorMsg *string
}

func (r *OutboxRelay) dispatchOne(ctx context.Context, ev OutboxEvent) outboxOutcome {
	r.handlersMu.RLock()
	handler := r.handlers[ev.Topic]
	r.handlersMu.RUnlock()

	if handler == nil {
		msg := fmt.Sprintf("No handler registered for topic %q", ev.Topic)
		return outboxOutcome{event: ev, errorMsg: &msg}
	}

	corrID := ""
	if ev.CorrelationID != nil {
		corrID = *ev.CorrelationID
	}
	op, _ := core.CreateOperationContext(corrID, nil, r.clock)
	dispatchCtx := core.WithOperationContext(ctx, op)

	if err := handler(dispatchCtx, ev); err != nil {
		msg := err.Error()
		if r.logger != nil {
			r.logger.Warning(dispatchCtx, "Outbox event delivery failed", map[string]any{
				"event_id": ev.ID,
				"topic":    ev.Topic,
				"attempt":  ev.Attempts + 1,
				"error":    msg,
			})
		}
		return outboxOutcome{event: ev, errorMsg: &msg}
	}
	return outboxOutcome{event: ev, errorMsg: nil}
}

func (r *OutboxRelay) finalizeBatch(ctx context.Context, outcomes []outboxOutcome) error {
	if len(outcomes) == 0 {
		return nil
	}
	sort.Slice(outcomes, func(i, j int) bool {
		return outcomes[i].event.ID < outcomes[j].event.ID
	})

	var sent []OutboxEvent
	var failed []outboxOutcome
	for _, o := range outcomes {
		if o.errorMsg == nil {
			sent = append(sent, o.event)
		} else {
			failed = append(failed, o)
		}
	}
	now := r.clock.UTCNow()

	_, err := SessionScope(ctx, r.engine, SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		if len(sent) == 1 {
			ev := sent[0]
			tag, execErr := tx.Exec(
				c,
				`UPDATE argus_outbox_events
				 SET status = 'SENT', lease_until = NULL, sent_at = $1, last_error = NULL
				 WHERE id = $2 AND status = 'PROCESSING' AND claim_version = $3`,
				now, ev.ID, ev.ClaimVersion,
			)
			if execErr != nil {
				return struct{}{}, execErr
			}
			if tag.RowsAffected() > 0 {
				r.metrics.Increment("outbox_sent_total", 1, core.Tags{"topic": ev.Topic})
			}
		} else if len(sent) > 1 {
			ids := make([]int64, len(sent))
			versions := make([]int32, len(sent))
			for i, ev := range sent {
				ids[i] = ev.ID
				versions[i] = int32(ev.ClaimVersion)
			}
			rows, qErr := tx.Query(
				c,
				`UPDATE argus_outbox_events e
				 SET status = 'SENT', lease_until = NULL, sent_at = $1, last_error = NULL
				 FROM UNNEST($2::bigint[], $3::int[]) AS v(id, claim_version)
				 WHERE e.id = v.id AND e.status = 'PROCESSING' AND e.claim_version = v.claim_version
				 RETURNING e.topic`,
				now, ids, versions,
			)
			if qErr != nil {
				return struct{}{}, qErr
			}
			var topics []string
			for rows.Next() {
				var topic string
				if scanErr := rows.Scan(&topic); scanErr != nil {
					rows.Close()
					return struct{}{}, scanErr
				}
				topics = append(topics, topic)
			}
			rowsErr := rows.Err()
			rows.Close()
			if rowsErr != nil {
				return struct{}{}, rowsErr
			}
			for _, topic := range topics {
				r.metrics.Increment("outbox_sent_total", 1, core.Tags{"topic": topic})
			}
		}

		if len(failed) > 0 {
			var failBatch pgx.Batch
			type failMeta struct {
				topic      string
				deadLetter bool
			}
			metas := make([]failMeta, 0, len(failed))
			for _, item := range failed {
				ev := item.event
				nextAttempt := ev.Attempts + 1
				if nextAttempt >= ev.MaxAttempts {
					failBatch.Queue(
						`UPDATE argus_outbox_events
						 SET status = 'DEAD_LETTER', lease_until = NULL, attempts = $1, last_error = $2
						 WHERE id = $3 AND status = 'PROCESSING' AND claim_version = $4`,
						nextAttempt, *item.errorMsg, ev.ID, ev.ClaimVersion,
					)
					metas = append(metas, failMeta{topic: ev.Topic, deadLetter: true})
				} else {
					delay, delayErr := r.backoff.NextDelay(nextAttempt, nil)
					if delayErr != nil {
						delay = 1.0
					}
					availAt := now.Add(time.Duration(delay * float64(time.Second)))
					failBatch.Queue(
						`UPDATE argus_outbox_events
						 SET status = 'PENDING', lease_until = NULL, attempts = $1, available_at = $2, last_error = $3
						 WHERE id = $4 AND status = 'PROCESSING' AND claim_version = $5`,
						nextAttempt, availAt, *item.errorMsg, ev.ID, ev.ClaimVersion,
					)
					metas = append(metas, failMeta{topic: ev.Topic, deadLetter: false})
				}
			}
			br := tx.SendBatch(c, &failBatch)
			for _, m := range metas {
				tag, execErr := br.Exec()
				if execErr != nil {
					_ = br.Close()
					return struct{}{}, execErr
				}
				if tag.RowsAffected() > 0 {
					if m.deadLetter {
						r.metrics.Increment("outbox_dead_letter_total", 1, core.Tags{"topic": m.topic})
					} else {
						r.metrics.Increment("outbox_retried_total", 1, core.Tags{"topic": m.topic})
					}
				}
			}
			if closeErr := br.Close(); closeErr != nil {
				return struct{}{}, closeErr
			}
		}
		return struct{}{}, nil
	})
	return err
}

// ProcessOnce claims one batch, dispatches outside any DB transaction, and finalizes outcomes as they complete.
func (r *OutboxRelay) ProcessOnce(ctx context.Context) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	claimed, err := r.claimBatch(ctx)
	if err != nil {
		return 0, err
	}
	if len(claimed) == 0 {
		return 0, nil
	}

	sem := make(chan struct{}, r.handlerConcurrency)
	outCh := make(chan outboxOutcome, len(claimed))
	var wg sync.WaitGroup

	for _, ev := range claimed {
		wg.Add(1)
		go func(event OutboxEvent) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			outCh <- r.dispatchOne(ctx, event)
		}(ev)
	}

	go func() {
		wg.Wait()
		close(outCh)
	}()

	maxFlush := r.handlerConcurrency
	if maxFlush < 32 {
		maxFlush = 32
	}
	if maxFlush > len(claimed) {
		maxFlush = len(claimed)
	}

	var batch []outboxOutcome
	for first := range outCh {
		if len(claimed) == 1 {
			if finErr := r.finalizeBatch(context.Background(), []outboxOutcome{first}); finErr != nil {
				if r.logger != nil {
					r.logger.Error(ctx, "Failed to finalize outbox batch", map[string]any{"count": 1}, finErr)
				}
			}
			continue
		}
		batch = append(batch[:0], first)
		coalesceTimer := time.NewTimer(5 * time.Millisecond)
	collect:
		for len(batch) < maxFlush {
			select {
			case more, ok := <-outCh:
				if !ok {
					break collect
				}
				batch = append(batch, more)
			case <-coalesceTimer.C:
				break collect
			}
		}
		if !coalesceTimer.Stop() {
			select {
			case <-coalesceTimer.C:
			default:
			}
		}
		if finErr := r.finalizeBatch(context.Background(), batch); finErr != nil {
			if r.logger != nil {
				r.logger.Error(ctx, "Failed to finalize outbox batch", map[string]any{"count": len(batch)}, finErr)
			}
		}
	}
	return len(claimed), nil
}

func (r *OutboxRelay) runLoop(ctx context.Context, done chan struct{}) {
	defer close(done)
	currentInterval := r.pollInterval
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		count, err := r.ProcessOnce(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if r.logger != nil {
				r.logger.Error(ctx, "Outbox relay poll cycle failed", nil, err)
			}
			count = 0
		}

		if count > 0 {
			currentInterval = r.pollInterval
			if count >= r.batchSize {
				continue
			}
		}

		timer := time.NewTimer(time.Duration(currentInterval * float64(time.Second)))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if count == 0 {
			nextInterval := currentInterval * 2.0
			if nextInterval > r.maxPollInterval {
				nextInterval = r.maxPollInterval
			}
			currentInterval = nextInterval
		}
	}
}

// CleanupSent deletes up to batchSize SENT outbox rows older than olderThanSeconds.
func (r *OutboxRelay) CleanupSent(ctx context.Context, olderThanSeconds float64, batchSize int) (int64, error) {
	if math.IsNaN(olderThanSeconds) || math.IsInf(olderThanSeconds, 0) || olderThanSeconds < 0 {
		return 0, core.ConfigurationError("older_than_seconds must be a finite number >= 0", map[string]any{
			"older_than_seconds": olderThanSeconds,
		})
	}
	if batchSize < 1 {
		return 0, core.ConfigurationError("batch_size must be >= 1", map[string]any{"batch_size": batchSize})
	}
	cutoff := r.clock.UTCNow().Add(-time.Duration(olderThanSeconds * float64(time.Second)))
	return SessionScope(ctx, r.engine, SessionOptions{}, func(c context.Context, tx pgx.Tx) (int64, error) {
		tag, err := tx.Exec(
			c,
			`DELETE FROM argus_outbox_events WHERE id IN (
				SELECT id FROM argus_outbox_events WHERE status = 'SENT' AND sent_at <= $1 LIMIT $2
			)`,
			cutoff,
			batchSize,
		)
		if err != nil {
			return 0, err
		}
		return tag.RowsAffected(), nil
	})
}

// Start launches the background polling relay loop (idempotent).
func (r *OutboxRelay) Start(_ context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.running {
		return nil
	}
	loopCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	r.cancel = cancel
	r.done = done
	r.running = true
	go r.runLoop(loopCtx, done)
	return nil
}

// Stop signals the relay loop to stop and waits for in-flight batches to finish.
func (r *OutboxRelay) Stop(ctx context.Context) error {
	r.mu.Lock()
	if !r.running {
		r.mu.Unlock()
		return nil
	}
	cancel := r.cancel
	done := r.done
	r.running = false
	r.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		if ctx == nil {
			<-done
		} else {
			select {
			case <-done:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return nil
}

// HealthCheck reports relay running state and registered topics.
func (r *OutboxRelay) HealthCheck(_ context.Context) core.HealthReport {
	r.mu.Lock()
	running := r.running
	r.mu.Unlock()

	r.handlersMu.RLock()
	topics := make([]string, 0, len(r.handlers))
	for k := range r.handlers {
		topics = append(topics, k)
	}
	r.handlersMu.RUnlock()
	sort.Strings(topics)

	status := core.HealthUnhealthy
	if running {
		status = core.HealthHealthy
	}
	return core.NewHealthReport(r.name, status, map[string]any{
		"running": running,
		"topics":  topics,
	})
}
