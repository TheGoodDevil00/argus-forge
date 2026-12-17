package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/core"
)

func TestValidTenantID(t *testing.T) {
	cases := []struct {
		id   string
		want bool
	}{
		{"t00001", true},
		{"c000001", true},
		{"a-b", true},
		{"0", true},
		{"123456789012345678901234", true},   // 24 chars
		{"1234567890123456789012345", false}, // 25 chars
		{"", false},
		{"T1", false},
		{"a_b", false},
		{"a%b", false},
		{"a b", false},
		{"a:b", false},
		{"a|b", false},
	}
	for _, tc := range cases {
		if got := validTenantID(tc.id); got != tc.want {
			t.Errorf("validTenantID(%q) = %v, want %v", tc.id, got, tc.want)
		}
	}
}

func TestTenantGovernorRateAndDefault(t *testing.T) {
	cfg := loadTenancyConfig()
	cfg.InflightWaitSec = 0
	gov := newTenantGovernor(cfg)
	gov.setQuotas(&quotaTable{
		Tenants: map[string]quotaSpec{
			"t1": {Rate: 1, Burst: 1},
		},
	})
	ctx := context.Background()

	// Unknown tenant uses empty Default (unlimited).
	for i := 0; i < 5; i++ {
		rel, err := gov.admit(ctx, "unknown")
		if err != nil {
			t.Fatalf("expected unlimited default for unknown tenant, got %v", err)
		}
		rel()
	}

	// Configured tenant: first admit succeeds, immediate second fails with 429.
	rel, err := gov.admit(ctx, "t1")
	if err != nil {
		t.Fatalf("first admit for t1 failed: %v", err)
	}
	rel()

	_, err = gov.admit(ctx, "t1")
	if err == nil {
		t.Fatalf("expected second immediate admit for t1 to be rate limited")
	}
	if status := core.HTTPStatusForError(err); status != http.StatusTooManyRequests {
		t.Fatalf("expected HTTP 429, got %d (%v)", status, err)
	}
	if gov.rejectedRate.Load() != 1 {
		t.Fatalf("expected rejectedRate=1, got %d", gov.rejectedRate.Load())
	}

	// Non-empty default applies to unknown tenants.
	gov.setQuotas(&quotaTable{
		Default: quotaSpec{Rate: 1, Burst: 1},
		Tenants: map[string]quotaSpec{},
	})
	rel, err = gov.admit(ctx, "t-def")
	if err != nil {
		t.Fatalf("first default admit failed: %v", err)
	}
	rel()
	if _, err = gov.admit(ctx, "t-def"); core.HTTPStatusForError(err) != http.StatusTooManyRequests {
		t.Fatalf("expected default quota 429, got %v", err)
	}
}

func TestTenantGovernorInflightAndForget(t *testing.T) {
	cfg := loadTenancyConfig()
	cfg.InflightWaitSec = 0
	gov := newTenantGovernor(cfg)
	gov.setQuotas(&quotaTable{
		Tenants: map[string]quotaSpec{
			"t2": {Inflight: 1},
			"t3": {Inflight: 1},
		},
	})
	ctx := context.Background()

	rel1, err := gov.admit(ctx, "t2")
	if err != nil {
		t.Fatalf("first inflight admit failed: %v", err)
	}
	if _, err := gov.admit(ctx, "t2"); core.HTTPStatusForError(err) != http.StatusTooManyRequests {
		t.Fatalf("expected 429 BACKPRESSURE while slot held, got %v", err)
	}
	rel1()

	rel2, err := gov.admit(ctx, "t2")
	if err != nil {
		t.Fatalf("admit after release failed: %v", err)
	}
	rel2()

	rel3, err := gov.admit(ctx, "t3")
	if err != nil {
		t.Fatalf("admit for t3 failed: %v", err)
	}
	rel3()

	if gov.bulkCount.Load() != 2 {
		t.Fatalf("expected bulkCount=2, got %d", gov.bulkCount.Load())
	}
	gov.forget("t2")
	if gov.bulkCount.Load() != 1 {
		t.Fatalf("expected bulkCount=1 after forgetting t2, got %d", gov.bulkCount.Load())
	}
	if _, ok := gov.bulkheads.Load("t3#1"); !ok {
		t.Fatalf("expected t3 bulkhead to remain after forgetting t2")
	}
}

func TestStatBucketAndTenantStatsOverflow(t *testing.T) {
	if got := statBucket(0.5); got != 0 {
		t.Fatalf("statBucket(0.5)=%d, want 0", got)
	}
	if got := statBucket(1.0); got != 0 {
		t.Fatalf("statBucket(1.0)=%d, want 0", got)
	}
	if got := statBucket(1.01); got != 1 {
		t.Fatalf("statBucket(1.01)=%d, want 1", got)
	}
	if got := statBucket(6000); got != nStatBuckets-1 {
		t.Fatalf("statBucket(6000)=%d, want %d", got, nStatBuckets-1)
	}

	ts := newTenantStats(2)
	ts.observe("a", false, 201, 2*time.Millisecond)
	ts.observe("b", true, 200, 3*time.Millisecond)
	ts.observe("c", false, 201, 4*time.Millisecond)
	ts.observe("d", false, 500, 5*time.Millisecond)

	snap := ts.snapshot(1, false)
	tenants := snap["tenants"].(map[string]any)
	for _, k := range []string{"a", "b", "_overflow"} {
		if _, ok := tenants[k]; !ok {
			t.Fatalf("expected key %q in tenant stats snapshot, got %v", k, tenants)
		}
	}
	if _, ok := tenants["c"]; ok {
		t.Fatalf("unexpected non-overflow key 'c' in snapshot")
	}
}

func TestTenancyIndexDDLAndPurgeBatchSize(t *testing.T) {
	if purgeBatchSize != 5000 {
		t.Fatalf("purgeBatchSize=%d, want 5000", purgeBatchSize)
	}
	joined := strings.Join(tenancyIndexDDL, "\n")
	for _, want := range []string{
		"ix_orders_sku_pattern",
		"ix_idem_key_pattern",
		"ix_outbox_corr_done_pattern",
		"varchar_pattern_ops",
		"WHERE status IN ('SENT', 'DEAD_LETTER')",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("tenancyIndexDDL missing %q", want)
		}
	}
}

func TestMetricsEndpoint(t *testing.T) {
	mux := http.NewServeMux()
	cfg := loadTenancyConfig()
	cfg.MultiTenant = false
	gov := newTenantGovernor(cfg)
	stats := newTenantStats(10)
	stats.observe("t1", false, 201, time.Millisecond)
	var idemPruned, outboxPruned atomic.Int64
	idemPruned.Store(42)
	outboxPruned.Store(17)

	registerTenancyRoutes(mux, tenancyDeps{
		cfg:          cfg,
		gov:          gov,
		stats:        stats,
		idemPruned:   &idemPruned,
		outboxPruned: &outboxPruned,
		writeJSON:    func(http.ResponseWriter, *http.Request, int, any) {},
		writeErr:     func(http.ResponseWriter, *http.Request, error) {},
	})

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"argus_go_up 1",
		"argus_go_goroutines ",
		"argus_go_process_resident_memory_bytes ",
		"argus_idem_pruned_total 42",
		"argus_outbox_pruned_total 17",
		"argus_tenant_stats_tenants_seen 1",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("GET /metrics missing %q in:\n%s", want, body)
		}
	}
}
