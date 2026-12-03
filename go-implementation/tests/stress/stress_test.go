package stress_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/concurrency"
	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/TheGoodDevil00/argus-forge/go/testutil"
)

func TestRateLimiterAccuracyUnderContention(t *testing.T) {
	clk := testutil.NewFakeClock(1000.0, false)
	lim, err := concurrency.NewTokenBucketRateLimiter(20.0, 5.0, "stress", nil, clk, nil)
	if err != nil {
		t.Fatalf("NewTokenBucketRateLimiter: %v", err)
	}

	var allowed atomic.Int32
	var wg sync.WaitGroup
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dec, err := lim.Allow(context.Background(), "shared-key", 1.0)
			if err == nil && dec.Allowed {
				allowed.Add(1)
			}
		}()
	}
	wg.Wait()
	if allowed.Load() != 5 {
		t.Fatalf("expected 5 burst tokens allowed, got %d", allowed.Load())
	}

	var secondWave atomic.Int32
	for range 4 {
		clk.Advance(0.25)
		for range 25 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				dec, err := lim.Allow(context.Background(), "shared-key", 1.0)
				if err == nil && dec.Allowed {
					secondWave.Add(1)
				}
			}()
		}
		wg.Wait()
	}
	if secondWave.Load() != 20 {
		t.Fatalf("expected 20 sustained tokens allowed, got %d", secondWave.Load())
	}
}

func TestWorkerPoolNoLostOrDuplicatedJobsOnDrain(t *testing.T) {
	enq := 1.0
	drain := 10.0
	pool, err := concurrency.NewWorkerPool(concurrency.WorkerPoolConfig{
		WorkerCount:           8,
		MaxQueueSize:          200,
		EnqueueTimeoutSeconds: &enq,
		DrainTimeoutSeconds:   &drain,
	})
	if err != nil {
		t.Fatalf("NewWorkerPool: %v", err)
	}
	if err := pool.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	var mu sync.Mutex
	processed := make(map[int]int)
	accepted := make(map[int]int)

	var prodWG sync.WaitGroup
	for i := 0; i < 150; i++ {
		prodWG.Add(1)
		go func(idx int) {
			defer prodWG.Done()
			res, err := concurrency.SubmitWorkerJob(context.Background(), pool, nil, func(context.Context) (int, error) {
				time.Sleep(2 * time.Millisecond)
				mu.Lock()
				processed[idx]++
				mu.Unlock()
				return idx, nil
			})
			if err == nil {
				mu.Lock()
				accepted[res]++
				mu.Unlock()
			} else if !core.HasCode(err, core.CodeBackpressure) {
				t.Errorf("unexpected submit error: %v", err)
			}
		}(i)
	}

	time.Sleep(10 * time.Millisecond)
	if err := pool.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	prodWG.Wait()

	if len(processed) == 0 || len(processed) != len(accepted) {
		t.Fatalf("mismatch processed=%d accepted=%d", len(processed), len(accepted))
	}
	for k, cnt := range processed {
		if cnt != 1 || accepted[k] != 1 {
			t.Fatalf("job %d processed=%d accepted=%d", k, cnt, accepted[k])
		}
	}
	if pool.IsRunning() {
		t.Fatalf("pool still running after Stop")
	}
}
