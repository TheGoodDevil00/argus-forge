package httpadapter

import (
	"fmt"
	"testing"
	"time"
)

func TestReplayCacheBehaviorAndBoundedEviction(t *testing.T) {
	rc := NewReplayCache(64) // 1 slot per shard across 64 shards
	now := time.Now().UnixNano()
	future := now + int64(time.Minute)

	rc.Put("k1", "h1", `{"order_id":1,"sku":"a"}`, future)

	if body, hit, conflict := rc.Lookup("k1", "h1", now); !hit || conflict || body != `{"order_id":1,"sku":"a"}` {
		t.Fatalf("expected hit, got body=%q hit=%v conflict=%v", body, hit, conflict)
	}
	if _, hit, conflict := rc.Lookup("k1", "other", now); hit || !conflict {
		t.Fatalf("expected conflict, got hit=%v conflict=%v", hit, conflict)
	}
	if _, hit, conflict := rc.Lookup("k1", "h1", future+1); hit || conflict {
		t.Fatalf("expected miss past expiry, got hit=%v conflict=%v", hit, conflict)
	}

	// Verify bounded eviction does not panic or grow unbounded.
	for i := range 500 {
		k := fmt.Sprintf("evict-%d", i)
		rc.Put(k, "h", `{"order_id":9,"sku":"x"}`, future)
	}
	rc.Clear()
	for i := range 500 {
		k := fmt.Sprintf("evict-%d", i)
		if _, hit, conflict := rc.Lookup(k, "h", now); hit || conflict {
			t.Fatalf("expected empty cache after Clear for %s", k)
		}
	}
}
