package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"runtime"
	"strconv"
	"sync"
	"time"
)

var (
	processStartSec = float64(time.Now().UnixNano()) / 1e9
	mailpitClient   = &http.Client{Timeout: 400 * time.Millisecond}
)

type mailpitInfoResp struct {
	Messages     int64 `json:"Messages"`
	RuntimeStats struct {
		SMTPAccepted int64 `json:"SMTPAccepted"`
		Uptime       int64 `json:"Uptime"`
	} `json:"RuntimeStats"`
}

func fetchMailpitMetrics(ctx context.Context, smtpHost string) (accepted int64, uptime int64, messages int64, ok bool) {
	if smtpHost == "" {
		return 0, 0, 0, false
	}
	qCtx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(qCtx, http.MethodGet, "http://"+smtpHost+":8025/api/v1/info", nil)
	if err != nil {
		return 0, 0, 0, false
	}
	resp, err := mailpitClient.Do(req)
	if err != nil {
		return 0, 0, 0, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, 0, 0, false
	}
	var info mailpitInfoResp
	if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
		return 0, 0, 0, false
	}
	return info.RuntimeStats.SMTPAccepted, info.RuntimeStats.Uptime, info.Messages, true
}

func healthDetailInt(details map[string]any, key string) (int64, bool) {
	if details == nil {
		return 0, false
	}
	v, ok := details[key]
	if !ok || v == nil {
		return 0, false
	}
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int64:
		return n, true
	case uint64:
		return int64(n), true
	case float64:
		return int64(n), true
	default:
		return 0, false
	}
}

var metricsBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 4096)
		return &b
	},
}

func promGauge(b []byte, name string, val any) []byte {
	b = append(b, "# TYPE "...)
	b = append(b, name...)
	b = append(b, " gauge\n"...)
	b = append(b, name...)
	b = append(b, ' ')
	b = appendPromVal(b, val)
	return append(b, '\n')
}

func promCounter(b []byte, name string, val any) []byte {
	b = append(b, "# TYPE "...)
	b = append(b, name...)
	b = append(b, " counter\n"...)
	b = append(b, name...)
	b = append(b, ' ')
	b = appendPromVal(b, val)
	return append(b, '\n')
}

func appendPromVal(b []byte, val any) []byte {
	switch v := val.(type) {
	case int:
		return strconv.AppendInt(b, int64(v), 10)
	case int32:
		return strconv.AppendInt(b, int64(v), 10)
	case int64:
		return strconv.AppendInt(b, v, 10)
	case uint32:
		return strconv.AppendUint(b, uint64(v), 10)
	case uint64:
		return strconv.AppendUint(b, v, 10)
	case float64:
		return strconv.AppendFloat(b, v, 'g', -1, 64)
	default:
		return append(b, fmt.Sprint(v)...)
	}
}

// registerMetricsRoute exposes low-cardinality Prometheus metrics at GET /metrics.
func registerMetricsRoute(mux *http.ServeMux, d tenancyDeps) {
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		rssBytes, openFDs, maxFDs := readProcStats()

		bp := metricsBufPool.Get().(*[]byte)
		buf := (*bp)[:0]
		defer func() {
			if cap(buf) <= 64*1024 {
				*bp = buf
				metricsBufPool.Put(bp)
			}
		}()

		buf = promGauge(buf, "argus_go_up", 1)
		buf = promGauge(buf, "argus_go_start_time_seconds", processStartSec)
		buf = promGauge(buf, "argus_go_goroutines", runtime.NumGoroutine())
		buf = promGauge(buf, "argus_go_heap_alloc_bytes", ms.HeapAlloc)
		buf = promGauge(buf, "argus_go_heap_inuse_bytes", ms.HeapInuse)
		buf = promGauge(buf, "argus_go_heap_objects", ms.HeapObjects)
		buf = promGauge(buf, "argus_go_sys_bytes", ms.Sys)
		buf = promCounter(buf, "argus_go_gc_cycles_total", ms.NumGC)
		buf = promCounter(buf, "argus_go_gc_pause_seconds_total", float64(ms.PauseTotalNs)/1e9)
		buf = promGauge(buf, "argus_go_gc_cpu_fraction", ms.GCCPUFraction)
		buf = promGauge(buf, "argus_go_process_resident_memory_bytes", rssBytes)
		buf = promGauge(buf, "argus_go_process_open_fds", openFDs)
		buf = promGauge(buf, "argus_go_process_max_fds", maxFDs)

		if d.engine != nil && d.engine.Pool() != nil {
			ps := d.engine.Pool().Stat()
			buf = promCounter(buf, "argus_db_pool_acquire_total", ps.AcquireCount())
			buf = promCounter(buf, "argus_db_pool_acquire_duration_seconds_total", ps.AcquireDuration().Seconds())
			buf = promCounter(buf, "argus_db_pool_empty_acquire_total", ps.EmptyAcquireCount())
			buf = promCounter(buf, "argus_db_pool_canceled_acquire_total", ps.CanceledAcquireCount())
			buf = promCounter(buf, "argus_db_pool_new_conns_total", ps.NewConnsCount())
			buf = promGauge(buf, "argus_db_pool_acquired_conns", ps.AcquiredConns())
			buf = promGauge(buf, "argus_db_pool_idle_conns", ps.IdleConns())
			buf = promGauge(buf, "argus_db_pool_total_conns", ps.TotalConns())
			buf = promGauge(buf, "argus_db_pool_max_conns", ps.MaxConns())
		}

		if d.limiter != nil {
			buf = promGauge(buf, "argus_limiter_inflight", d.limiter.InFlight())
		}
		if d.idemPruned != nil {
			buf = promCounter(buf, "argus_idem_pruned_total", d.idemPruned.Load())
		}
		if d.outboxPruned != nil {
			buf = promCounter(buf, "argus_outbox_pruned_total", d.outboxPruned.Load())
		}
		if d.gov != nil {
			buf = promGauge(buf, "argus_governor_bulkheads", d.gov.bulkCount.Load())
			buf = promCounter(buf, "argus_governor_rejected_rate_total", d.gov.rejectedRate.Load())
			buf = promCounter(buf, "argus_governor_rejected_inflight_total", d.gov.rejectedInflight.Load())
		}
		if d.stats != nil {
			buf = promGauge(buf, "argus_tenant_stats_tenants_seen", d.stats.size())
		}
		if d.relay != nil {
			det := d.relay.HealthCheck(r.Context()).Details
			if v, ok := healthDetailInt(det, "processed_count"); ok {
				buf = promCounter(buf, "argus_outbox_relay_processed_total", v)
			}
			if v, ok := healthDetailInt(det, "failed_count"); ok {
				buf = promCounter(buf, "argus_outbox_relay_failed_total", v)
			}
		}
		if acc, up, msgs, ok := fetchMailpitMetrics(r.Context(), d.smtpHost); ok {
			buf = promGauge(buf, "argus_mailpit_up", 1)
			buf = promCounter(buf, "argus_mailpit_messages_accepted_total", acc)
			buf = promGauge(buf, "argus_mailpit_uptime_seconds", up)
			buf = promGauge(buf, "argus_mailpit_messages", msgs)
		} else if d.smtpHost != "" {
			buf = promGauge(buf, "argus_mailpit_up", 0)
		}

		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(buf)
	})
}
