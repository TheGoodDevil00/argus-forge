package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/concurrency"
	"github.com/TheGoodDevil00/argus-forge/go/db"
	"github.com/TheGoodDevil00/argus-forge/go/examples/httpadapter"
	"github.com/TheGoodDevil00/argus-forge/go/mail"
	"github.com/jackc/pgx/v5"
)

// ---------- configuration ----------

type tenancyConfig struct {
	MultiTenant     bool
	Stats           bool
	Governor        bool
	TruncateOnStart bool
	IdemPrune       bool
	IdemPruneBatch  int
	IdemPruneEvery  time.Duration
	InflightWaitSec float64
	MaxKeys         int
	MaxStatsTenants int
}

func loadTenancyConfig() tenancyConfig {
	return tenancyConfig{
		MultiTenant:     envBool("ARGUS_MULTI_TENANT", false),
		Stats:           envBool("ARGUS_TENANT_STATS", false),
		Governor:        envBool("ARGUS_TENANT_GOVERNOR", false),
		TruncateOnStart: envBool("ARGUS_TRUNCATE_ON_START", true),
		IdemPrune:       envBool("ARGUS_IDEM_PRUNE", false),
		IdemPruneBatch:  envInt("ARGUS_IDEM_PRUNE_BATCH", 5000),
		IdemPruneEvery:  time.Duration(envInt("ARGUS_IDEM_PRUNE_INTERVAL_MS", 2000)) * time.Millisecond,
		InflightWaitSec: float64(envInt("ARGUS_TENANT_INFLIGHT_WAIT_MS", 50)) / 1000.0,
		MaxKeys:         envInt("ARGUS_TENANT_MAX_KEYS", 20000),
		MaxStatsTenants: envInt("ARGUS_TENANT_STATS_MAX", 20000),
	}
}

// validTenantID accepts 1-24 chars of [a-z0-9-]. No '_' or '%' so LIKE patterns are safe.
func validTenantID(s string) bool {
	if len(s) == 0 || len(s) > 24 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-') {
			return false
		}
	}
	return true
}

// ---------- governor (per-tenant quotas) ----------

type quotaSpec struct {
	Rate     float64 `json:"rate"`
	Burst    float64 `json:"burst"`
	Inflight int     `json:"inflight"`
}

type quotaTable struct {
	Default quotaSpec            `json:"default"`
	Tenants map[string]quotaSpec `json:"tenants"`
}

type tenantGovernor struct {
	cfg              tenancyConfig
	quotas           atomic.Pointer[quotaTable]
	limMu            sync.Mutex
	limiters         map[[2]float64]*concurrency.TokenBucketRateLimiter
	bulkheads        sync.Map // "tenant#cap" -> *concurrency.ConcurrencyLimiter
	bulkCount        atomic.Int64
	rejectedRate     atomic.Int64
	rejectedInflight atomic.Int64
}

func newTenantGovernor(cfg tenancyConfig) *tenantGovernor {
	g := &tenantGovernor{cfg: cfg, limiters: map[[2]float64]*concurrency.TokenBucketRateLimiter{}}
	g.quotas.Store(&quotaTable{Tenants: map[string]quotaSpec{}})
	return g
}

func (g *tenantGovernor) setQuotas(q *quotaTable) {
	if q.Tenants == nil {
		q.Tenants = map[string]quotaSpec{}
	}
	g.quotas.Store(q)
}

func (g *tenantGovernor) spec(tenant string) quotaSpec {
	q := g.quotas.Load()
	if s, ok := q.Tenants[tenant]; ok {
		return s
	}
	return q.Default
}

func (g *tenantGovernor) limiterFor(rate, burst float64) (*concurrency.TokenBucketRateLimiter, error) {
	if burst < 1 {
		burst = rate
		if burst < 1 {
			burst = 1
		}
	}
	k := [2]float64{rate, burst}
	g.limMu.Lock()
	defer g.limMu.Unlock()
	if l, ok := g.limiters[k]; ok {
		return l, nil
	}
	maxKeys := g.cfg.MaxKeys
	l, err := concurrency.NewTokenBucketRateLimiter(rate, burst, "tenant-quota", &maxKeys, nil, nil)
	if err != nil {
		return nil, err
	}
	g.limiters[k] = l
	return l, nil
}

// admit enforces the tenant's rate quota (non-waiting -> RATE_LIMIT 429) and in-flight cap
// (short wait -> BACKPRESSURE 429). The returned release func must always be called.
func (g *tenantGovernor) admit(ctx context.Context, tenant string) (func(), error) {
	s := g.spec(tenant)
	if s.Rate > 0 {
		lim, err := g.limiterFor(s.Rate, s.Burst)
		if err != nil {
			return nil, err
		}
		if _, err := lim.Acquire(ctx, tenant, 1.0, false, nil); err != nil {
			g.rejectedRate.Add(1)
			return nil, err
		}
	}
	if s.Inflight > 0 {
		key := tenant + "#" + strconv.Itoa(s.Inflight)
		v, ok := g.bulkheads.Load(key)
		if !ok {
			wait := g.cfg.InflightWaitSec
			l, err := concurrency.NewConcurrencyLimiter(s.Inflight, "tenant:"+tenant, &wait, nil, nil)
			if err != nil {
				return nil, err
			}
			var loaded bool
			v, loaded = g.bulkheads.LoadOrStore(key, l)
			if !loaded {
				g.bulkCount.Add(1)
			}
		}
		release, err := v.(*concurrency.ConcurrencyLimiter).Acquire(ctx, nil)
		if err != nil {
			g.rejectedInflight.Add(1)
			return nil, err
		}
		return release, nil
	}
	return func() {}, nil
}

func (g *tenantGovernor) forget(tenant string) {
	prefix := tenant + "#"
	g.bulkheads.Range(func(k, _ any) bool {
		if strings.HasPrefix(k.(string), prefix) {
			g.bulkheads.Delete(k)
			g.bulkCount.Add(-1)
		}
		return true
	})
}

// ---------- per-tenant stats ----------

var statBucketsMs = [...]float64{1, 2, 3, 5, 7.5, 10, 15, 20, 30, 50, 75, 100, 150, 250, 500, 1000, 2500, 5000}

const nStatBuckets = len(statBucketsMs) + 1

type tenantCounters struct {
	Req, S2xx, S400, S404, S409, S429, S4xx, S5xx, LatSumUs atomic.Int64
	W                                                       [nStatBuckets]atomic.Int64
	R                                                       [nStatBuckets]atomic.Int64
}

type tenantStats struct {
	max int
	mu  sync.RWMutex
	m   map[string]*tenantCounters
}

func newTenantStats(max int) *tenantStats {
	return &tenantStats{max: max, m: map[string]*tenantCounters{}}
}

func (s *tenantStats) get(t string) *tenantCounters {
	s.mu.RLock()
	c, ok := s.m[t]
	s.mu.RUnlock()
	if ok {
		return c
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if c, ok = s.m[t]; ok {
		return c
	}
	if len(s.m) >= s.max {
		t = "_overflow"
		if c, ok = s.m[t]; ok {
			return c
		}
	}
	c = &tenantCounters{}
	s.m[t] = c
	return c
}

func (s *tenantStats) size() int { s.mu.RLock(); defer s.mu.RUnlock(); return len(s.m) }

func (s *tenantStats) reset() { s.mu.Lock(); s.m = map[string]*tenantCounters{}; s.mu.Unlock() }

func statBucket(ms float64) int {
	for i, b := range statBucketsMs {
		if ms <= b {
			return i
		}
	}
	return nStatBuckets - 1
}

func (s *tenantStats) observe(t string, read bool, status int, d time.Duration) {
	c := s.get(t)
	c.Req.Add(1)
	switch {
	case status >= 200 && status < 300:
		c.S2xx.Add(1)
	case status == 400:
		c.S400.Add(1)
	case status == 404:
		c.S404.Add(1)
	case status == 409:
		c.S409.Add(1)
	case status == 429:
		c.S429.Add(1)
	case status >= 400 && status < 500:
		c.S4xx.Add(1)
	default:
		c.S5xx.Add(1)
	}
	c.LatSumUs.Add(d.Microseconds())
	b := statBucket(float64(d.Microseconds()) / 1000.0)
	if read {
		c.R[b].Add(1)
	} else {
		c.W[b].Add(1)
	}
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) { r.status = code; r.ResponseWriter.WriteHeader(code) }

func (s *tenantStats) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/orders") {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		t := r.Header.Get("X-Tenant-Id")
		if !validTenantID(t) {
			t = "_invalid"
		}
		s.observe(t, r.Method == http.MethodGet, rec.status, time.Since(start))
	})
}

func countersMap(c *tenantCounters) map[string]any {
	w := make([]int64, nStatBuckets)
	rr := make([]int64, nStatBuckets)
	for i := 0; i < nStatBuckets; i++ {
		w[i] = c.W[i].Load()
		rr[i] = c.R[i].Load()
	}
	return map[string]any{
		"req": c.Req.Load(), "s2xx": c.S2xx.Load(), "s400": c.S400.Load(), "s404": c.S404.Load(),
		"s409": c.S409.Load(), "s429": c.S429.Load(), "s4xx": c.S4xx.Load(), "s5xx": c.S5xx.Load(),
		"lat_sum_us": c.LatSumUs.Load(), "w": w, "r": rr,
	}
}

func (s *tenantStats) snapshot(minReq int64, totalsOnly bool) map[string]any {
	s.mu.RLock()
	defer s.mu.RUnlock()
	tot := &tenantCounters{}
	tenants := make(map[string]any, len(s.m))
	for id, c := range s.m {
		tot.Req.Add(c.Req.Load())
		tot.S2xx.Add(c.S2xx.Load())
		tot.S400.Add(c.S400.Load())
		tot.S404.Add(c.S404.Load())
		tot.S409.Add(c.S409.Load())
		tot.S429.Add(c.S429.Load())
		tot.S4xx.Add(c.S4xx.Load())
		tot.S5xx.Add(c.S5xx.Load())
		tot.LatSumUs.Add(c.LatSumUs.Load())
		for i := 0; i < nStatBuckets; i++ {
			tot.W[i].Add(c.W[i].Load())
			tot.R[i].Add(c.R[i].Load())
		}
		if !totalsOnly && c.Req.Load() >= minReq {
			tenants[id] = countersMap(c)
		}
	}
	out := map[string]any{
		"ts_ms": time.Now().UnixMilli(), "buckets_ms": statBucketsMs[:],
		"totals": countersMap(tot), "tenants_seen": len(s.m), "purges": purgeLogSnapshot(),
	}
	if !totalsOnly {
		out["tenants"] = tenants
	}
	return out
}

// ---------- purge log ----------

var (
	purgeMu  sync.Mutex
	purgeLog []map[string]any
)

func purgeLogAdd(rec map[string]any) {
	purgeMu.Lock()
	purgeLog = append(purgeLog, rec)
	if len(purgeLog) > 5000 {
		purgeLog = purgeLog[len(purgeLog)-5000:]
	}
	purgeMu.Unlock()
}

func purgeLogSnapshot() []map[string]any {
	purgeMu.Lock()
	defer purgeMu.Unlock()
	return append([]map[string]any(nil), purgeLog...)
}

func purgeLogReset() { purgeMu.Lock(); purgeLog = nil; purgeMu.Unlock() }

const purgeBatchSize = 5000

var tenancyIndexDDL = []string{
	`CREATE INDEX IF NOT EXISTS ix_orders_sku_pattern ON hetzner_bench_orders (sku varchar_pattern_ops, id)`,
	`CREATE INDEX IF NOT EXISTS ix_idem_key_pattern ON argus_idempotency_keys (key varchar_pattern_ops)`,
	`CREATE INDEX IF NOT EXISTS ix_outbox_corr_done_pattern ON argus_outbox_events (correlation_id varchar_pattern_ops, id) WHERE status IN ('SENT', 'DEAD_LETTER') AND correlation_id IS NOT NULL`,
}

// ensureTenancyIndexes creates targeted prefix/partial indexes so tenant purges avoid full-table scans.
func ensureTenancyIndexes(ctx context.Context, engine *db.DatabaseEngine) error {
	_, err := db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		for _, stmt := range tenancyIndexDDL {
			if _, e := tx.Exec(c, stmt); e != nil {
				return struct{}{}, e
			}
		}
		return struct{}{}, nil
	})
	return err
}

func runPurge(engine *db.DatabaseEngine, tenant string, gov *tenantGovernor) {
	rec := map[string]any{"tenant": tenant, "started_ms": time.Now().UnixMilli()}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	stmts := []struct{ name, sql, arg string }{
		{
			"orders",
			`WITH doomed AS (
				SELECT id FROM hetzner_bench_orders WHERE sku LIKE $1 ORDER BY id LIMIT $2
			)
			DELETE FROM hetzner_bench_orders o USING doomed d WHERE o.id = d.id`,
			tenant + "|%",
		},
		{
			"idempotency",
			`WITH doomed AS (
				SELECT key FROM argus_idempotency_keys WHERE key LIKE $1 ORDER BY key LIMIT $2
			)
			DELETE FROM argus_idempotency_keys k USING doomed d WHERE k.key = d.key`,
			tenant + ":%",
		},
		{
			"outbox",
			`WITH doomed AS (
				SELECT id FROM argus_outbox_events
				WHERE correlation_id LIKE $1 AND status IN ('SENT', 'DEAD_LETTER')
				ORDER BY id LIMIT $2
			)
			DELETE FROM argus_outbox_events e USING doomed d WHERE e.id = d.id`,
			tenant + ":%",
		},
	}
	for _, st := range stmts {
		t0 := time.Now()
		var totalRows int64
		var batches int
		var batchErr error
		for {
			n, err := db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (int64, error) {
				if _, e := tx.Exec(c, "SET LOCAL statement_timeout = '15s'"); e != nil {
					return 0, e
				}
				tag, e := tx.Exec(c, st.sql, st.arg, purgeBatchSize)
				if e != nil {
					return 0, e
				}
				return tag.RowsAffected(), nil
			})
			totalRows += n
			batches++
			if err != nil {
				batchErr = err
				break
			}
			if n < purgeBatchSize {
				break
			}
			select {
			case <-ctx.Done():
				batchErr = ctx.Err()
			case <-time.After(10 * time.Millisecond):
			}
			if batchErr != nil {
				break
			}
		}
		rec[st.name+"_rows"] = totalRows
		rec[st.name+"_batches"] = batches
		rec[st.name+"_ms"] = time.Since(t0).Milliseconds()
		if batchErr != nil {
			rec[st.name+"_error"] = batchErr.Error()
		}
	}
	rec["ended_ms"] = time.Now().UnixMilli()
	if gov != nil {
		gov.forget(tenant)
	}
	purgeLogAdd(rec)
}

// ---------- idempotency pruner (P3 only) ----------

func startIdemPruner(engine *db.DatabaseEngine, cfg tenancyConfig, pruned *atomic.Int64) func() {
	store, err := db.NewPostgresIdempotencyStore(engine, nil) // nil clock -> DB clock_timestamp()
	if err != nil {
		panic(err)
	}
	stop := make(chan struct{})
	go func() {
		t := time.NewTicker(cfg.IdemPruneEvery)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				for i := 0; i < 20; i++ {
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					n, err := store.CleanupExpired(ctx, cfg.IdemPruneBatch)
					cancel()
					pruned.Add(n)
					if err != nil || n < int64(cfg.IdemPruneBatch) {
						break
					}
				}
			}
		}
	}()
	return func() { close(stop) }
}

// ---------- routes ----------

type tenancyDeps struct {
	cfg          tenancyConfig
	engine       *db.DatabaseEngine
	gov          *tenantGovernor
	stats        *tenantStats
	limiter      *concurrency.ConcurrencyLimiter
	batcher      *httpadapter.OrderBatcher
	relay        *db.OutboxRelay
	transport    *mail.SmtpTransport
	smtpHost     string
	idemPruned   *atomic.Int64
	outboxPruned *atomic.Int64
	writeJSON    func(http.ResponseWriter, *http.Request, int, any)
	writeErr     func(http.ResponseWriter, *http.Request, error)
}

func registerTenancyRoutes(mux *http.ServeMux, d tenancyDeps) {
	registerMetricsRoute(mux, d)
	mux.HandleFunc("GET /admin/runtime", func(w http.ResponseWriter, r *http.Request) {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		ps := d.engine.Pool().Stat()
		var idemPruned, outboxPruned int64
		if d.idemPruned != nil {
			idemPruned = d.idemPruned.Load()
		}
		if d.outboxPruned != nil {
			outboxPruned = d.outboxPruned.Load()
		}
		out := map[string]any{
			"ts_ms": time.Now().UnixMilli(), "goroutines": runtime.NumGoroutine(),
			"heap_alloc": ms.HeapAlloc, "heap_inuse": ms.HeapInuse, "heap_objects": ms.HeapObjects,
			"sys": ms.Sys, "num_gc": ms.NumGC, "pause_total_ns": ms.PauseTotalNs, "gc_cpu_fraction": ms.GCCPUFraction,
			"pool": map[string]any{
				"acquire_count": ps.AcquireCount(), "acquire_duration_ns": ps.AcquireDuration().Nanoseconds(),
				"acquired": ps.AcquiredConns(), "idle": ps.IdleConns(), "total": ps.TotalConns(), "max": ps.MaxConns(),
				"empty_acquire": ps.EmptyAcquireCount(), "canceled_acquire": ps.CanceledAcquireCount(),
				"new_conns": ps.NewConnsCount(),
			},
			"limiter_inflight": d.limiter.InFlight(),
			"idem_pruned":      idemPruned,
			"outbox_pruned":    outboxPruned,
		}
		if d.batcher != nil {
			out["batcher"] = d.batcher.HealthCheck(r.Context()).Details
		}
		if d.relay != nil {
			out["relay"] = d.relay.HealthCheck(r.Context()).Details
		}
		if d.transport != nil {
			out["mail"] = d.transport.HealthCheck(r.Context()).Details
		}
		if d.gov != nil {
			out["governor"] = map[string]any{
				"bulkheads": d.gov.bulkCount.Load(), "rejected_rate": d.gov.rejectedRate.Load(),
				"rejected_inflight": d.gov.rejectedInflight.Load(),
			}
		}
		if d.stats != nil {
			out["tenants_seen"] = d.stats.size()
		}
		d.writeJSON(w, r, http.StatusOK, out)
	})

	mux.HandleFunc("GET /admin/tenant-stats", func(w http.ResponseWriter, r *http.Request) {
		if d.stats == nil {
			d.writeJSON(w, r, http.StatusNotFound, map[string]any{"error": "stats disabled"})
			return
		}
		minReq, _ := strconv.ParseInt(r.URL.Query().Get("min_req"), 10, 64)
		d.writeJSON(w, r, http.StatusOK, d.stats.snapshot(minReq, r.URL.Query().Get("totals_only") == "1"))
	})

	mux.HandleFunc("POST /admin/quotas", func(w http.ResponseWriter, r *http.Request) {
		if d.gov == nil {
			d.writeJSON(w, r, http.StatusConflict, map[string]any{"error": "governor disabled"})
			return
		}
		var q quotaTable
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<20)).Decode(&q); err != nil {
			d.writeJSON(w, r, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		d.gov.setQuotas(&q)
		d.writeJSON(w, r, http.StatusOK, map[string]any{"ok": true, "tenants": len(q.Tenants)})
	})

	mux.HandleFunc("POST /admin/tenants/{id}/purge", func(w http.ResponseWriter, r *http.Request) {
		tenant := r.PathValue("id")
		if !validTenantID(tenant) {
			d.writeJSON(w, r, http.StatusBadRequest, map[string]any{"error": "invalid tenant"})
			return
		}
		go runPurge(d.engine, tenant, d.gov)
		d.writeJSON(w, r, http.StatusAccepted, map[string]any{"tenant": tenant, "accepted": true})
	})

	if !d.cfg.MultiTenant {
		return
	}
	mux.HandleFunc("GET /orders/{id}", func(w http.ResponseWriter, r *http.Request) {
		tenant := r.Header.Get("X-Tenant-Id")
		if !validTenantID(tenant) {
			d.writeJSON(w, r, http.StatusBadRequest, map[string]any{"error": "Missing or invalid X-Tenant-Id header"})
			return
		}
		id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
		if err != nil || id <= 0 {
			d.writeJSON(w, r, http.StatusBadRequest, map[string]any{"error": "invalid id"})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		if d.gov != nil {
			release, gErr := d.gov.admit(ctx, tenant)
			if gErr != nil {
				httpadapter.WriteRetryAfterHeaders(w.Header(), gErr)
				d.writeErr(w, r, gErr)
				return
			}
			defer release()
		}
		var sku string
		err = d.engine.Pool().QueryRow(ctx, "SELECT sku FROM hetzner_bench_orders WHERE id = $1", id).Scan(&sku)
		prefix := tenant + "|"
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && !strings.HasPrefix(sku, prefix)) {
			// Same body for "missing" and "other tenant" so existence is not leaked.
			d.writeJSON(w, r, http.StatusNotFound, map[string]any{"error": "not found"})
			return
		}
		if err != nil {
			d.writeJSON(w, r, http.StatusServiceUnavailable, map[string]any{"error": "database unavailable"})
			return
		}
		d.writeJSON(w, r, http.StatusOK, map[string]any{"order_id": id, "sku": sku[len(prefix):]})
	})
}
