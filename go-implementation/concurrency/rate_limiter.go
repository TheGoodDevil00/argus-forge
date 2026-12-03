package concurrency

import (
	"container/list"
	"context"
	"fmt"
	"hash/fnv"
	"math"
	"sync"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/TheGoodDevil00/argus-forge/go/resilience"
)

// RateLimitDecision represents the outcome of a token-bucket allow/acquire check.
type RateLimitDecision struct {
	Allowed           bool
	Remaining         float64
	RetryAfterSeconds float64
}

// RateLimiter abstracts rate-limiting check/acquire policies.
type RateLimiter interface {
	Allow(ctx context.Context, key string, tokens float64) (RateLimitDecision, error)
	Acquire(ctx context.Context, key string, tokens float64, wait bool, op *core.OperationContext) (RateLimitDecision, error)
}

type bucketEntry struct {
	key        string
	tokens     float64
	lastRefill float64
}

type rateShard struct {
	mu      sync.Mutex
	order   *list.List
	buckets map[string]*list.Element
	maxKeys *int
}

// TokenBucketRateLimiter implements sharded, LRU-bounded per-key token buckets per spec/components/rate-limiter.md.
type TokenBucketRateLimiter struct {
	rate     float64
	capacity float64
	name     string
	maxKeys  *int
	clock    core.Clock
	metrics  core.Metrics
	tags     core.Tags

	shards []rateShard
}

// NewTokenBucketRateLimiter validates parameters and constructs a TokenBucketRateLimiter.
func NewTokenBucketRateLimiter(
	ratePerSecond float64,
	capacity float64,
	name string,
	maxKeys *int,
	clock core.Clock,
	metrics core.Metrics,
) (*TokenBucketRateLimiter, error) {
	if math.IsNaN(ratePerSecond) || math.IsInf(ratePerSecond, 0) || ratePerSecond <= 0 {
		return nil, core.ConfigurationError("rate_per_second must be a finite number > 0", map[string]any{
			"rate_per_second": ratePerSecond,
		})
	}
	if math.IsNaN(capacity) || math.IsInf(capacity, 0) || capacity <= 0 {
		return nil, core.ConfigurationError("capacity must be a finite number > 0", map[string]any{
			"capacity": capacity,
		})
	}
	if maxKeys == nil {
		v := 10_000
		maxKeys = &v
	}
	if *maxKeys < 1 {
		return nil, core.ConfigurationError("max_keys must be >= 1 when set", map[string]any{
			"max_keys": *maxKeys,
		})
	}
	if name == "" {
		name = "default"
	}
	if clock == nil {
		clock = core.DefaultClock
	}
	if metrics == nil {
		metrics = core.DefaultNoopMetrics
	}

	numShards := 64
	var perShardMax *int
	if maxKeys != nil {
		if *maxKeys < 64 {
			numShards = 1
			v := *maxKeys
			perShardMax = &v
		} else {
			v := (*maxKeys + numShards - 1) / numShards
			perShardMax = &v
		}
	}

	shards := make([]rateShard, numShards)
	for i := range shards {
		shards[i] = rateShard{
			order:   list.New(),
			buckets: make(map[string]*list.Element),
			maxKeys: perShardMax,
		}
	}

	return &TokenBucketRateLimiter{
		rate:     ratePerSecond,
		capacity: capacity,
		name:     name,
		maxKeys:  maxKeys,
		clock:    clock,
		metrics:  metrics,
		tags:     core.Tags{"limiter": name},
		shards:   shards,
	}, nil
}

func (tb *TokenBucketRateLimiter) shardFor(key string) *rateShard {
	if len(tb.shards) == 1 {
		return &tb.shards[0]
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return &tb.shards[h.Sum32()%uint32(len(tb.shards))]
}

func (tb *TokenBucketRateLimiter) validateTokens(tokens float64) error {
	if math.IsNaN(tokens) || math.IsInf(tokens, 0) || tokens <= 0 {
		return core.ConfigurationError("tokens must be a finite number > 0", map[string]any{
			"tokens": tokens,
		})
	}
	if tokens > tb.capacity {
		return core.ConfigurationError("Requested tokens cannot exceed bucket capacity", map[string]any{
			"tokens":   tokens,
			"capacity": tb.capacity,
		})
	}
	return nil
}

func (tb *TokenBucketRateLimiter) refillLocked(s *rateShard, key string, now float64) *bucketEntry {
	elem, ok := s.buckets[key]
	if !ok {
		if s.maxKeys != nil && len(s.buckets) >= *s.maxKeys {
			oldest := s.order.Front()
			if oldest != nil {
				s.order.Remove(oldest)
				delete(s.buckets, oldest.Value.(*bucketEntry).key)
			}
		}
		entry := &bucketEntry{
			key:        key,
			tokens:     tb.capacity,
			lastRefill: now,
		}
		s.buckets[key] = s.order.PushBack(entry)
		return entry
	}
	s.order.MoveToBack(elem)
	entry := elem.Value.(*bucketEntry)
	elapsed := now - entry.lastRefill
	if elapsed < 0 {
		elapsed = 0
	}
	if elapsed > 0 {
		entry.tokens = math.Min(tb.capacity, entry.tokens+elapsed*tb.rate)
		entry.lastRefill = now
	}
	return entry
}

func (tb *TokenBucketRateLimiter) allowKey(key string, tokens float64) RateLimitDecision {
	s := tb.shardFor(key)
	s.mu.Lock()
	bucket := tb.refillLocked(s, key, tb.clock.Monotonic())
	if bucket.tokens+tokens*1e-9 >= tokens {
		bucket.tokens = math.Max(0.0, bucket.tokens-tokens)
		remaining := bucket.tokens
		s.mu.Unlock()
		tb.metrics.Increment("rate_limiter_allowed_total", 1, tb.tags)
		return RateLimitDecision{
			Allowed:           true,
			Remaining:         remaining,
			RetryAfterSeconds: 0.0,
		}
	}
	deficit := math.Max(0.0, tokens-bucket.tokens)
	retryAfter := deficit / tb.rate
	remaining := bucket.tokens
	s.mu.Unlock()
	tb.metrics.Increment("rate_limiter_throttled_total", 1, tb.tags)
	return RateLimitDecision{
		Allowed:           false,
		Remaining:         remaining,
		RetryAfterSeconds: retryAfter,
	}
}

// Allow performs a non-blocking check-and-consume against key's token bucket.
func (tb *TokenBucketRateLimiter) Allow(_ context.Context, key string, tokens float64) (RateLimitDecision, error) {
	if tokens == 0 {
		tokens = 1.0
	}
	if err := tb.validateTokens(tokens); err != nil {
		return RateLimitDecision{}, err
	}
	if key == "" {
		key = "default"
	}
	return tb.allowKey(key, tokens), nil
}

// AllowStrict validates non-empty key explicitly (without defaulting "" to "default"), used by spec checks.
func (tb *TokenBucketRateLimiter) AllowStrict(key string, tokens float64) (RateLimitDecision, error) {
	if key == "" {
		return RateLimitDecision{}, core.ConfigurationError("Rate limiter key must be non-empty", nil)
	}
	if err := tb.validateTokens(tokens); err != nil {
		return RateLimitDecision{}, err
	}
	return tb.allowKey(key, tokens), nil
}

// Acquire consumes tokens, optionally waiting for refill within OperationContext budget.
func (tb *TokenBucketRateLimiter) Acquire(
	ctx context.Context,
	key string,
	tokens float64,
	wait bool,
	op *core.OperationContext,
) (RateLimitDecision, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if op == nil {
		op = core.FromContext(ctx)
	}
	if key == "" {
		key = "default"
	}
	if tokens == 0 {
		tokens = 1.0
	}

	for {
		if op != nil {
			if err := op.CheckActive(tb.clock); err != nil {
				return RateLimitDecision{}, err
			}
		}
		if err := ctx.Err(); err != nil {
			return RateLimitDecision{}, core.OperationCanceledError("Operation canceled while acquiring rate limit", nil, err)
		}

		decision, err := tb.Allow(ctx, key, tokens)
		if err != nil {
			return RateLimitDecision{}, err
		}
		if decision.Allowed {
			return decision, nil
		}
		if !wait {
			return RateLimitDecision{}, core.RateLimitError(
				fmt.Sprintf("Rate limit exceeded for key %q", key),
				decision.RetryAfterSeconds,
				key,
			)
		}
		if op != nil {
			if rem := op.RemainingSeconds(tb.clock); rem != nil && decision.retryAfterExceeded(*rem) {
				return RateLimitDecision{}, core.OperationTimeoutError(
					"Operation Deadline too short to wait for rate-limit refill",
					map[string]any{
						"key":                 key,
						"retry_after_seconds": decision.RetryAfterSeconds,
						"remaining_seconds":   *rem,
					},
					nil,
				)
			}
		}
		if sleepErr := resilience.SleepWithContext(ctx, decision.RetryAfterSeconds, tb.clock, op); sleepErr != nil {
			return RateLimitDecision{}, sleepErr
		}
	}
}

func (d RateLimitDecision) retryAfterExceeded(rem float64) bool {
	return d.RetryAfterSeconds >= rem
}
