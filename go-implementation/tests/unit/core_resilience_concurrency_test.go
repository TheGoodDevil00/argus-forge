package unit_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/concurrency"
	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/TheGoodDevil00/argus-forge/go/resilience"
	"github.com/TheGoodDevil00/argus-forge/go/testutil"
)

func TestCoreContextLifecycleLoggingAndSettings(t *testing.T) {
	clk := testutil.NewFakeClock(10.0, true)
	timeout := 5.0
	op, err := core.CreateOperationContext("req-123", &timeout, clk)
	if err != nil {
		t.Fatalf("CreateOperationContext: %v", err)
	}
	child, err := op.WithTimeout(10.0, clk)
	if err != nil {
		t.Fatalf("WithTimeout: %v", err)
	}
	if *child.RemainingSeconds(clk) != 5.0 {
		t.Fatalf("child deadline should stay clamped to parent 5.0, got %v", *child.RemainingSeconds(clk))
	}
	child2, _ := op.WithTimeout(2.0, clk)
	if *child2.RemainingSeconds(clk) != 2.0 {
		t.Fatalf("child2 deadline should shrink to 2.0, got %v", *child2.RemainingSeconds(clk))
	}

	var buf strings.Builder
	logger := core.NewJsonLogger(core.LoggerConfig{
		Name:        "test",
		Level:       core.LevelInfo,
		Service:     "svc",
		Environment: "test",
		Writer:      &buf,
		Clock:       clk,
	})
	ctx := core.WithOperationContext(context.Background(), op)
	logger.Error(ctx, "boom", map[string]any{"k": "v"}, core.NotFoundError("missing", map[string]any{"id": 7}))

	var decoded map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(buf.String())), &decoded); err != nil {
		t.Fatalf("invalid json log: %v", err)
	}
	if decoded["correlation_id"] != "req-123" || decoded["level"] != "ERROR" {
		t.Fatalf("unexpected log record: %#v", decoded)
	}
	errMap := decoded["error"].(map[string]any)
	if errMap["error_code"] != "NOT_FOUND" {
		t.Fatalf("expected NOT_FOUND error_code, got %#v", errMap)
	}

	sec := core.NewSecretStr("top-secret")
	if sec.String() != "***" || sec.SecretValue() != "top-secret" {
		t.Fatalf("SecretStr masking broken")
	}

	env := map[string]string{
		"ARGUS_SERVICE_NAME":            "orders",
		"ARGUS_ENVIRONMENT":             "prod",
		"ARGUS_LOG_LEVEL":               "warning",
		"ARGUS_DEFAULT_TIMEOUT_SECONDS": "12.5",
	}
	cfg, err := core.CoreSettingsFromEnv(env, "")
	if err != nil || cfg.LogLevel != "WARNING" || cfg.DefaultTimeoutSeconds != 12.5 {
		t.Fatalf("CoreSettingsFromEnv failed: %#v, %v", cfg, err)
	}
}

type fakeLifecycle struct {
	name      string
	startErr  error
	started   bool
	stopped   bool
	stopOrder *[]string
}

func (f *fakeLifecycle) Name() string { return f.name }
func (f *fakeLifecycle) Start(context.Context) error {
	if f.startErr != nil {
		return f.startErr
	}
	f.started = true
	return nil
}
func (f *fakeLifecycle) Stop(context.Context) error {
	f.stopped = true
	*f.stopOrder = append(*f.stopOrder, f.name)
	return nil
}
func (f *fakeLifecycle) HealthCheck(context.Context) core.HealthReport {
	return core.NewHealthReport(f.name, core.HealthHealthy, nil)
}

func TestLifecycleManagerRollbackAndLIFO(t *testing.T) {
	var order []string
	a := &fakeLifecycle{name: "a", stopOrder: &order}
	b := &fakeLifecycle{name: "b", stopOrder: &order}
	c := &fakeLifecycle{name: "c", startErr: errors.New("boot fail"), stopOrder: &order}

	lm, err := core.NewLifecycleManager([]core.Lifecycle{a, b, c}, nil, nil)
	if err != nil {
		t.Fatalf("NewLifecycleManager: %v", err)
	}
	if err := lm.StartAll(context.Background()); err == nil {
		t.Fatalf("expected startup failure")
	}
	if len(order) != 2 || order[0] != "b" || order[1] != "a" {
		t.Fatalf("expected LIFO rollback [b, a], got %v", order)
	}
}

func TestRetryAndTimeoutAndSingleFlightAndIdempotency(t *testing.T) {
	clk := testutil.NewFakeClock(0, false)
	metrics := testutil.NewFakeMetrics()
	backoff, _ := resilience.NewFixedBackoff(0.1)
	policy, _ := resilience.NewRetryPolicy(3, backoff, nil, clk, metrics, nil)

	attempts := 0
	res, err := resilience.RetryExecute(context.Background(), policy, nil, func(context.Context) (string, error) {
		attempts++
		if attempts < 3 {
			return "", core.TransientError("blip", nil)
		}
		return "ok", nil
	})
	if err != nil || res != "ok" || attempts != 3 {
		t.Fatalf("RetryExecute failed: res=%q err=%v attempts=%d", res, err, attempts)
	}

	// SingleFlight coalescing
	sf := concurrency.NewSingleFlight("sf", metrics)
	var execs atomic.Int32
	gate := make(chan struct{})
	done := make(chan concurrency.SingleFlightResult[int], 5)
	for range 5 {
		go func() {
			r, _ := concurrency.CallSingleFlightDetailed(context.Background(), sf, "k", func(context.Context) (int, error) {
				execs.Add(1)
				<-gate
				return 42, nil
			})
			done <- r
		}()
	}
	time.Sleep(15 * time.Millisecond)
	close(gate)
	for range 5 {
		r := <-done
		if r.Value != 42 || !r.Shared {
			t.Fatalf("unexpected SingleFlightResult: %#v", r)
		}
	}
	if execs.Load() != 1 {
		t.Fatalf("expected 1 leader execution, got %d", execs.Load())
	}

	// In-memory 2-phase IdempotencyExecutor
	store, _ := concurrency.NewInMemoryIdempotencyStore(nil, clk)
	exec, _ := concurrency.NewIdempotencyExecutor(store, 60.0, metrics)
	var calls int
	out1, err := concurrency.ExecuteIdempotent(context.Background(), exec, "k1", map[string]any{"a": 1}, func(context.Context) (int, error) {
		calls++
		return 99, nil
	})
	out2, err2 := concurrency.ExecuteIdempotent(context.Background(), exec, "k1", map[string]any{"a": 1}, func(context.Context) (int, error) {
		calls++
		return 100, nil
	})
	if err != nil || err2 != nil || out1 != 99 || out2 != 99 || calls != 1 {
		t.Fatalf("idempotency replay failed: out1=%d out2=%d calls=%d err=%v %v", out1, out2, calls, err, err2)
	}
	_, errConflict := concurrency.ExecuteIdempotent(context.Background(), exec, "k1", map[string]any{"a": 2}, func(context.Context) (int, error) {
		return 0, nil
	})
	if !core.HasCode(errConflict, core.CodeIdempotencyConflict) {
		t.Fatalf("expected IdempotencyConflictError, got %v", errConflict)
	}
}

func TestSingleFlightFollowerIsolationAndOrphanCancel(t *testing.T) {
	sf := concurrency.NewSingleFlight("sf-iso", nil)
	started := make(chan struct{})
	canceledCh := make(chan struct{})
	gate := make(chan struct{})

	ctx1, cancel1 := context.WithCancel(context.Background())
	ctx2 := context.Background()

	res1Ch := make(chan error, 1)
	res2Ch := make(chan int, 1)

	go func() {
		_, err := concurrency.CallSingleFlight(ctx1, sf, "k-iso", func(c context.Context) (int, error) {
			close(started)
			<-gate
			return 7, nil
		})
		res1Ch <- err
	}()
	<-started
	go func() {
		v, err := concurrency.CallSingleFlight(ctx2, sf, "k-iso", func(context.Context) (int, error) {
			return 99, nil
		})
		if err == nil {
			res2Ch <- v
		}
	}()

	time.Sleep(15 * time.Millisecond)
	cancel1()
	if err := <-res1Ch; !core.HasCode(err, core.CodeCanceled) {
		t.Fatalf("expected CANCELED for caller1, got %v", err)
	}
	close(gate)
	if v := <-res2Ch; v != 7 {
		t.Fatalf("expected follower2 to still receive leader value 7, got %d", v)
	}

	// Orphan cancellation: when sole caller cancels, leader context must be canceled.
	ctxOrphan, cancelOrphan := context.WithCancel(context.Background())
	started2 := make(chan struct{})
	go func() {
		_, _ = concurrency.CallSingleFlight(ctxOrphan, sf, "k-orphan", func(c context.Context) (int, error) {
			close(started2)
			<-c.Done()
			close(canceledCh)
			return 0, c.Err()
		})
	}()
	<-started2
	cancelOrphan()
	select {
	case <-canceledCh:
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("expected orphaned SingleFlight leader to be canceled")
	}
}

func TestRateLimiterAndIdempotencyDefaultsAndWorkerStopCancel(t *testing.T) {
	// Default maxKeys (nil -> 10_000) works safely without panic, and ttl <= 0 fails loudly.
	clk := testutil.NewFakeClock(0, false)
	rl, err := concurrency.NewTokenBucketRateLimiter(1000.0, 10.0, "default-bounded", nil, clk, nil)
	if err != nil {
		t.Fatalf("NewTokenBucketRateLimiter(nil): %v", err)
	}
	for range 50 {
		dec, err := rl.Allow(context.Background(), "hot-key", 0.1)
		if err != nil || !dec.Allowed {
			t.Fatalf("rl.Allow failed: dec=%#v err=%v", dec, err)
		}
	}

	memStore, err := concurrency.NewInMemoryIdempotencyStore(nil, clk)
	if err != nil {
		t.Fatalf("NewInMemoryIdempotencyStore(nil): %v", err)
	}
	if _, err := memStore.TryAcquire(context.Background(), "k", "h", 0); !core.HasCode(err, core.CodeConfiguration) {
		t.Fatalf("expected ConfigurationError on ttl=0, got %v", err)
	}
	if _, err := concurrency.NewIdempotencyExecutor(memStore, 0, nil); !core.HasCode(err, core.CodeConfiguration) {
		t.Fatalf("expected ConfigurationError on executor ttl=0, got %v", err)
	}

	// Stopping WorkerPool after drain timeout cancels remaining dequeued jobs instead of running them.
	drain := 0.02
	wp, err := concurrency.NewWorkerPool(concurrency.WorkerPoolConfig{
		Name:                "cancel-queued",
		WorkerCount:         1,
		MaxQueueSize:        4,
		DrainTimeoutSeconds: &drain,
	})
	if err != nil {
		t.Fatalf("NewWorkerPool: %v", err)
	}
	if err := wp.Start(context.Background()); err != nil {
		t.Fatalf("wp.Start: %v", err)
	}
	job1Started := make(chan struct{})
	var job2Ran atomic.Bool
	_ = wp.Enqueue(context.Background(), nil, func(c context.Context) error {
		close(job1Started)
		<-c.Done()
		return c.Err()
	})
	<-job1Started
	_ = wp.Enqueue(context.Background(), nil, func(context.Context) error {
		job2Ran.Store(true)
		return nil
	})
	_ = wp.Stop(context.Background())
	if job2Ran.Load() {
		t.Fatalf("queued job ran after WorkerPool Stop canceled worker context")
	}
}

type blockingWriter struct {
	gate chan struct{}
}

func (b *blockingWriter) Write(p []byte) (int, error) {
	<-b.gate
	return len(p), nil
}

func TestGoLoggerStackTraceGatingAndNonBlockingAsyncWriter(t *testing.T) {
	var buf strings.Builder
	logger := core.NewJsonLogger(core.LoggerConfig{
		Name:   "log-gate",
		Level:  core.LevelInfo,
		Writer: &buf,
	})
	logger.Error(context.Background(), "not found", nil, core.NotFoundError("missing", nil))
	var expectedRec map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(buf.String())), &expectedRec); err != nil {
		t.Fatalf("invalid json: %v", err)
	}
	errObj := expectedRec["error"].(map[string]any)
	tb, _ := errObj["traceback"].(string)
	if strings.Contains(tb, "goroutine ") {
		t.Fatalf("expected ArgusError NotFound traceback to omit runtime stack by default, got %q", tb)
	}

	buf.Reset()
	logger.Error(context.Background(), "raw err", nil, errors.New("unexpected failure"))
	var rawRec map[string]any
	_ = json.Unmarshal([]byte(strings.TrimSpace(buf.String())), &rawRec)
	rawTb, _ := rawRec["error"].(map[string]any)["traceback"].(string)
	if !strings.Contains(rawTb, "goroutine ") {
		t.Fatalf("expected non-Argus error to include stack trace, got %q", rawTb)
	}

	buf.Reset()
	stackLogger := core.NewJsonLogger(core.LoggerConfig{
		Name:              "log-stack",
		Level:             core.LevelInfo,
		Writer:            &buf,
		IncludeStackTrace: true,
	})
	stackLogger.Error(context.Background(), "forced stack", nil, core.NotFoundError("missing", nil))
	var forcedRec map[string]any
	_ = json.Unmarshal([]byte(strings.TrimSpace(buf.String())), &forcedRec)
	forcedTb, _ := forcedRec["error"].(map[string]any)["traceback"].(string)
	if !strings.Contains(forcedTb, "goroutine ") {
		t.Fatalf("expected IncludeStackTrace=true to include stack trace, got %q", forcedTb)
	}

	gate := make(chan struct{})
	aw := core.NewAsyncLogWriter(&blockingWriter{gate: gate}, 1)
	for range 10 {
		if _, err := aw.Write([]byte("line\n")); err != nil {
			t.Fatalf("AsyncLogWriter.Write failed: %v", err)
		}
	}
	if aw.Dropped() == 0 {
		t.Fatalf("expected non-blocking AsyncLogWriter to drop overflowed writes when sink is stalled")
	}
	close(gate)
	_ = aw.Close()
}
