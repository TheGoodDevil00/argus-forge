package concurrency

import (
	"bytes"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"sync"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/core"
)

// IdempotencyStatus represents the lifecycle state of an idempotency record.
type IdempotencyStatus = core.IdempotencyStatus

const (
	IdempotencyInProgress = core.IdempotencyInProgress
	IdempotencyCompleted  = core.IdempotencyCompleted
)

// IdempotencyRecord stores key ownership, request hash, and cached response payload.
type IdempotencyRecord = core.IdempotencyRecord

// AcquireOutcome reports whether the caller acquired the idempotency lock or found an existing record.
type AcquireOutcome = core.AcquireOutcome

// IdempotencyStore abstracts durable or in-memory idempotency lock persistence.
type IdempotencyStore = core.IdempotencyStore

func validateCanonicalJSONValue(v any) error {
	if v == nil {
		return nil
	}
	switch x := v.(type) {
	case bool, string, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return nil
	case float32:
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return core.ConfigurationError("Idempotency request_payload must be canonical JSON serializable", nil)
		}
		return nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return core.ConfigurationError("Idempotency request_payload must be canonical JSON serializable", nil)
		}
		return nil
	case json.Number:
		f, err := x.Float64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return core.ConfigurationError("Idempotency request_payload must be canonical JSON serializable", nil)
		}
		return nil
	case map[string]any:
		for _, val := range x {
			if err := validateCanonicalJSONValue(val); err != nil {
				return err
			}
		}
		return nil
	case []any:
		for _, elem := range x {
			if err := validateCanonicalJSONValue(elem); err != nil {
				return err
			}
		}
		return nil
	}

	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Interface:
		if rv.IsNil() {
			return nil
		}
		return validateCanonicalJSONValue(rv.Elem().Interface())
	case reflect.Slice, reflect.Array:
		// Reject []byte because JSON encodes it as base64 string, not an array of numbers.
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			return core.ConfigurationError("Idempotency request_payload must be canonical JSON serializable", nil)
		}
		for i := 0; i < rv.Len(); i++ {
			if err := validateCanonicalJSONValue(rv.Index(i).Interface()); err != nil {
				return err
			}
		}
		return nil
	case reflect.Map:
		if rv.Type().Key().Kind() != reflect.String {
			return core.ConfigurationError("Idempotency request_payload must be canonical JSON serializable", nil)
		}
		iter := rv.MapRange()
		for iter.Next() {
			if err := validateCanonicalJSONValue(iter.Value().Interface()); err != nil {
				return err
			}
		}
		return nil
	default:
		return core.ConfigurationError("Idempotency request_payload must be canonical JSON serializable", nil)
	}
}

type pooledHashEncoder struct {
	buf bytes.Buffer
	enc *json.Encoder
}

var hashEncoderPool = sync.Pool{
	New: func() any {
		p := &pooledHashEncoder{}
		p.enc = json.NewEncoder(&p.buf)
		p.enc.SetEscapeHTML(false)
		return p
	},
}

// ComputeRequestHash serializes payload as compact unescaped canonical JSON and returns lowercase SHA-256 hex.
func ComputeRequestHash(payload any) (string, error) {
	if err := validateCanonicalJSONValue(payload); err != nil {
		return "", err
	}
	p := hashEncoderPool.Get().(*pooledHashEncoder)
	p.buf.Reset()
	if err := p.enc.Encode(payload); err != nil {
		if p.buf.Cap() <= 64*1024 {
			hashEncoderPool.Put(p)
		}
		return "", core.ConfigurationError("Idempotency request_payload must be canonical JSON serializable", map[string]any{
			"error": err.Error(),
		})
	}
	raw := bytes.TrimSuffix(p.buf.Bytes(), []byte{'\n'})
	sum := sha256.Sum256(raw)
	if p.buf.Cap() <= 64*1024 {
		hashEncoderPool.Put(p)
	}
	return hex.EncodeToString(sum[:]), nil
}

// InMemoryIdempotencyStore is an LRU-bounded in-process IdempotencyStore for tests and single-instance use.
type InMemoryIdempotencyStore struct {
	maxKeys *int
	clock   core.Clock
	mu      sync.Mutex
	order   *list.List
	records map[string]*list.Element
}

const defaultMaxIdempotencyKeys = 10_000

// NewInMemoryIdempotencyStore constructs an InMemoryIdempotencyStore (defaults to 10,000 max keys when maxKeys is nil).
func NewInMemoryIdempotencyStore(maxKeys *int, clock core.Clock) (*InMemoryIdempotencyStore, error) {
	resolvedMax := defaultMaxIdempotencyKeys
	if maxKeys != nil {
		if *maxKeys < 1 {
			return nil, core.ConfigurationError("max_keys must be >= 1 when set", map[string]any{
				"max_keys": *maxKeys,
			})
		}
		resolvedMax = *maxKeys
	}
	if clock == nil {
		clock = core.DefaultClock
	}
	return &InMemoryIdempotencyStore{
		maxKeys: &resolvedMax,
		clock:   clock,
		order:   list.New(),
		records: make(map[string]*list.Element),
	}, nil
}

func (s *InMemoryIdempotencyStore) evictIfExpiredLocked(key string, now time.Time) *list.Element {
	elem, ok := s.records[key]
	if !ok {
		return nil
	}
	rec := elem.Value.(*IdempotencyRecord)
	if !rec.ExpiresAt.After(now) {
		s.order.Remove(elem)
		delete(s.records, key)
		return nil
	}
	return elem
}

func (s *InMemoryIdempotencyStore) TryAcquire(_ context.Context, key, requestHash string, ttlSeconds float64) (AcquireOutcome, error) {
	if key == "" {
		return AcquireOutcome{}, core.ConfigurationError("Idempotency key must be non-empty", nil)
	}
	if math.IsNaN(ttlSeconds) || math.IsInf(ttlSeconds, 0) || ttlSeconds <= 0 {
		return AcquireOutcome{}, core.ConfigurationError("ttl_seconds must be a finite number > 0", map[string]any{
			"ttl_seconds": ttlSeconds,
		})
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.clock.UTCNow()
	if elem := s.evictIfExpiredLocked(key, now); elem != nil {
		s.order.MoveToBack(elem)
		rec := *elem.Value.(*IdempotencyRecord)
		return AcquireOutcome{Acquired: false, Record: &rec}, nil
	}

	if s.maxKeys != nil && len(s.records) >= *s.maxKeys {
		// Evict expired entries first, then oldest LRU entry.
		for elem := s.order.Front(); elem != nil; {
			next := elem.Next()
			rec := elem.Value.(*IdempotencyRecord)
			if !rec.ExpiresAt.After(now) {
				s.order.Remove(elem)
				delete(s.records, rec.Key)
			}
			elem = next
		}
		if len(s.records) >= *s.maxKeys {
			if oldest := s.order.Front(); oldest != nil {
				rec := oldest.Value.(*IdempotencyRecord)
				s.order.Remove(oldest)
				delete(s.records, rec.Key)
			}
		}
	}

	rec := &IdempotencyRecord{
		Key:         key,
		RequestHash: requestHash,
		Status:      IdempotencyInProgress,
		CreatedAt:   now,
		ExpiresAt:   now.Add(time.Duration(ttlSeconds * float64(time.Second))),
	}
	s.records[key] = s.order.PushBack(rec)
	cp := *rec
	return AcquireOutcome{Acquired: true, Record: &cp}, nil
}

func (s *InMemoryIdempotencyStore) Complete(_ context.Context, key, requestHash string, responsePayload any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	elem, ok := s.records[key]
	if !ok {
		return nil
	}
	rec := elem.Value.(*IdempotencyRecord)
	if rec.RequestHash != requestHash || rec.Status != IdempotencyInProgress {
		return nil
	}
	rec.Status = IdempotencyCompleted
	rec.ResponsePayload = responsePayload
	s.order.MoveToBack(elem)
	return nil
}

func (s *InMemoryIdempotencyStore) Release(_ context.Context, key, requestHash string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	elem, ok := s.records[key]
	if !ok {
		return nil
	}
	rec := elem.Value.(*IdempotencyRecord)
	if rec.RequestHash == requestHash && rec.Status == IdempotencyInProgress {
		s.order.Remove(elem)
		delete(s.records, key)
	}
	return nil
}

// IdempotencyExecutor coordinates 2-phase idempotent execution across external I/O boundaries.
type IdempotencyExecutor struct {
	store      IdempotencyStore
	ttlSeconds float64
	metrics    core.Metrics
}

// NewIdempotencyExecutor validates parameters and constructs an IdempotencyExecutor.
func NewIdempotencyExecutor(store IdempotencyStore, ttlSeconds float64, metrics core.Metrics) (*IdempotencyExecutor, error) {
	if store == nil {
		return nil, core.ConfigurationError("IdempotencyStore must be non-nil", nil)
	}
	if math.IsNaN(ttlSeconds) || math.IsInf(ttlSeconds, 0) || ttlSeconds <= 0 {
		return nil, core.ConfigurationError("ttl_seconds must be a finite number > 0", map[string]any{
			"ttl_seconds": ttlSeconds,
		})
	}
	if metrics == nil {
		metrics = core.DefaultNoopMetrics
	}
	return &IdempotencyExecutor{
		store:      store,
		ttlSeconds: ttlSeconds,
		metrics:    metrics,
	}, nil
}

// ExecuteIdempotent runs fn once per key+payload, replaying cached results or rejecting conflicts.
func ExecuteIdempotent[T any](
	ctx context.Context,
	exec *IdempotencyExecutor,
	key string,
	requestPayload any,
	fn func(context.Context) (T, error),
) (T, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	if key == "" {
		return zero, core.ConfigurationError("Idempotency key must be non-empty", nil)
	}
	reqHash, err := ComputeRequestHash(requestPayload)
	if err != nil {
		return zero, err
	}

	outcome, err := exec.store.TryAcquire(ctx, key, reqHash, exec.ttlSeconds)
	if err != nil {
		return zero, err
	}
	if !outcome.Acquired {
		if outcome.Record.RequestHash != reqHash {
			exec.metrics.Increment("idempotency_conflict_total", 1, nil)
			return zero, core.IdempotencyConflictError(
				fmt.Sprintf("Idempotency key %q already used with a different payload", key),
				map[string]any{"key": key},
			)
		}
		if outcome.Record.Status == IdempotencyInProgress {
			return zero, core.ConflictError(
				fmt.Sprintf("Request for idempotency key %q is still in progress", key),
				map[string]any{"key": key},
			)
		}
		exec.metrics.Increment("idempotency_replayed_total", 1, nil)
		if typed, ok := outcome.Record.ResponsePayload.(T); ok {
			return typed, nil
		}
		if outcome.Record.ResponseJSON != nil {
			var decoded T
			if unmErr := json.Unmarshal([]byte(*outcome.Record.ResponseJSON), &decoded); unmErr != nil {
				return zero, core.ConfigurationError("Failed to decode stored idempotency response", map[string]any{
					"error": unmErr.Error(),
				})
			}
			return decoded, nil
		}
		if outcome.Record.ResponsePayload != nil {
			raw, marErr := json.Marshal(outcome.Record.ResponsePayload)
			if marErr == nil {
				var decoded T
				if unmErr := json.Unmarshal(raw, &decoded); unmErr == nil {
					return decoded, nil
				}
			}
		}
		return zero, nil
	}

	res, fnErr := fn(ctx)
	if fnErr != nil {
		// Shield release with Background context so caller cancellation does not strand IN_PROGRESS locks.
		_ = exec.store.Release(context.Background(), key, reqHash)
		return zero, fnErr
	}

	if compErr := exec.store.Complete(context.Background(), key, reqHash, res); compErr != nil {
		return zero, compErr
	}
	exec.metrics.Increment("idempotency_executed_total", 1, nil)
	return res, nil
}
