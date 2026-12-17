package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/TheGoodDevil00/argus-forge/go/concurrency"
	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/TheGoodDevil00/argus-forge/go/db"
	"github.com/TheGoodDevil00/argus-forge/go/db/migrations"
	"github.com/TheGoodDevil00/argus-forge/go/examples/httpadapter"
	"github.com/TheGoodDevil00/argus-forge/go/mail"
	"github.com/jackc/pgx/v5"
)

func pct(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)) * p)
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func runWorkerPoolBench() {
	const totalJobs = 2000
	const ioDelay = 1 * time.Millisecond
	for _, workers := range []int{1, 4, 16, 64} {
		enqTimeout := 5.0
		pool, err := concurrency.NewWorkerPool(concurrency.WorkerPoolConfig{
			WorkerCount:           workers,
			MaxQueueSize:          totalJobs,
			EnqueueTimeoutSeconds: &enqTimeout,
		})
		if err != nil {
			log.Fatal(err)
		}
		if err := pool.Start(context.Background()); err != nil {
			log.Fatal(err)
		}
		start := time.Now()
		var wg sync.WaitGroup
		wg.Add(totalJobs)
		for i := 0; i < totalJobs; i++ {
			go func() {
				defer wg.Done()
				err := pool.Submit(context.Background(), nil, func(context.Context) error {
					time.Sleep(ioDelay)
					return nil
				})
				if err != nil {
					log.Fatal(err)
				}
			}()
		}
		wg.Wait()
		_ = pool.Stop(context.Background())
		elapsed := time.Since(start).Seconds()
		rate := float64(totalJobs) / elapsed
		fmt.Printf("workers=%3d jobs=%d elapsed=%.3fs throughput=%.0f jobs/s\n", workers, totalJobs, elapsed, rate)
	}
}

func newBenchDB(ctx context.Context, dsn string, pgbouncer bool, poolSize, maxOverflow int) *db.DatabaseEngine {
	settings := db.DefaultDatabaseSettings(core.NewSecretStr(dsn))
	settings.PgBouncerTransactionMode = pgbouncer
	useNull := false
	settings.UseNullPool = &useNull
	if poolSize > 0 {
		settings.PoolSize = poolSize
		minConns := poolSize
		settings.MinConns = &minConns
	}
	if maxOverflow >= 0 {
		settings.MaxOverflow = maxOverflow
	}
	if raw := strings.TrimSpace(os.Getenv("ARGUS_DB_STATEMENT_TIMEOUT_MS")); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v >= 0 {
			settings.StatementTimeoutMS = v
		}
	}
	if raw := strings.TrimSpace(os.Getenv("ARGUS_DB_LOCK_TIMEOUT_MS")); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v >= 0 {
			settings.LockTimeoutMS = v
		}
	}
	if envBool("ARGUS_DB_PGBOUNCER_PREPARED_STATEMENTS", false) {
		settings.PgBouncerPreparedStatements = true
	}
	engine, err := db.NewDatabaseEngine(settings, "bench-pg", nil, nil, nil)
	if err != nil {
		log.Fatal(err)
	}
	if err := engine.Start(ctx); err != nil {
		log.Fatal(err)
	}
	return engine
}

func runBulkBench(dsn string) {
	ctx := context.Background()
	engine := newBenchDB(ctx, dsn, false, 10, 10)
	defer func() { _ = engine.Stop(context.Background()) }()

	_, err := db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, e := tx.Exec(c, `CREATE TABLE IF NOT EXISTS bench_bulk_rows (id INTEGER PRIMARY KEY, payload VARCHAR(64) NOT NULL)`)
		return struct{}{}, e
	})
	if err != nil {
		log.Fatal(err)
	}

	const total = 5000
	// 1. Row-by-row (500 rows)
	_, _ = db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, e := tx.Exec(c, "TRUNCATE TABLE bench_bulk_rows")
		return struct{}{}, e
	})
	t0 := time.Now()
	_, err = db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		for i := 0; i < 500; i++ {
			if _, e := tx.Exec(c, "INSERT INTO bench_bulk_rows (id, payload) VALUES ($1, $2)", i, fmt.Sprintf("row-%d", i)); e != nil {
				return struct{}{}, e
			}
		}
		return struct{}{}, nil
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("row_by_row (500):   %.3fs\n", time.Since(t0).Seconds())

	// 2. Chunked insert (5000 rows)
	rows := make([][]any, total)
	for i := 0; i < total; i++ {
		rows[i] = []any{i, fmt.Sprintf("row-%d", i)}
	}
	_, _ = db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, e := tx.Exec(c, "TRUNCATE TABLE bench_bulk_rows")
		return struct{}{}, e
	})
	t1 := time.Now()
	_, err = db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (int64, error) {
		return db.BulkInsertChunks(c, tx, "bench_bulk_rows", []string{"id", "payload"}, rows, 1000)
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("chunked_insert (%d): %.3fs\n", total, time.Since(t1).Seconds())

	// 3. Postgres COPY (5000 rows)
	_, _ = db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		_, e := tx.Exec(c, "TRUNCATE TABLE bench_bulk_rows")
		return struct{}{}, e
	})
	t2 := time.Now()
	_, err = db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (int64, error) {
		return db.CopyRecordsPostgres(c, tx, "bench_bulk_rows", []string{"id", "payload"}, rows, "")
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("postgres_copy (%d):  %.3fs\n", total, time.Since(t2).Seconds())
}

func runPaginationBench(dsn string) {
	ctx := context.Background()
	engine := newBenchDB(ctx, dsn, false, 10, 10)
	defer func() { _ = engine.Stop(context.Background()) }()

	const total = 50_000
	rows := make([][]any, total)
	for i := 1; i <= total; i++ {
		rows[i-1] = []any{i, fmt.Sprintf("item-%d", i)}
	}
	_, err := db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		if _, e := tx.Exec(c, `CREATE TABLE IF NOT EXISTS bench_pagination_items (id INTEGER PRIMARY KEY, label VARCHAR(64) NOT NULL)`); e != nil {
			return struct{}{}, e
		}
		if _, e := tx.Exec(c, "TRUNCATE TABLE bench_pagination_items"); e != nil {
			return struct{}{}, e
		}
		_, e := db.CopyRecordsPostgres(c, tx, "bench_pagination_items", []string{"id", "label"}, rows, "")
		return struct{}{}, e
	})
	if err != nil {
		log.Fatal(err)
	}

	scanID := func(r pgx.Rows) (int64, error) {
		var id int64
		return id, r.Scan(&id)
	}
	extractID := func(id int64) []any { return []any{id} }

	for _, depth := range []int{100, 10_000, 45_000} {
		_, err := db.SessionScope(ctx, engine, db.SessionOptions{ReadOnly: true}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
			t0 := time.Now()
			_, e := db.PaginateOffset(c, tx, db.SelectQuery{Columns: "id", From: "bench_pagination_items"}, "id ASC", depth, 50, scanID)
			if e != nil {
				return struct{}{}, e
			}
			offsetMS := float64(time.Since(t0).Microseconds()) / 1000.0

			cur, _ := db.EncodeCursor([]any{depth}, db.DirectionAsc, nil)
			t1 := time.Now()
			_, e = db.PaginateKeyset(
				c, tx,
				db.SelectQuery{Columns: "id", From: "bench_pagination_items"},
				[]db.OrderSpec{{Column: "id", Direction: db.DirectionAsc}},
				&cur, 50, db.DirectionAsc, scanID, extractID,
			)
			if e != nil {
				return struct{}{}, e
			}
			keysetMS := float64(time.Since(t1).Microseconds()) / 1000.0
			fmt.Printf("depth=%5d: offset=%.2fms  keyset=%.2fms\n", depth, offsetMS, keysetMS)
			return struct{}{}, nil
		})
		if err != nil {
			log.Fatal(err)
		}
	}
}

func runSMTPBench(host string, port int) {
	settings := mail.DefaultSmtpSettings(host, port)
	settings.StartTLS = false
	settings.MaxConnections = 10
	transport, err := mail.NewSmtpTransport(settings, "bench-smtp", nil, nil)
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	if err := transport.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer func() { _ = transport.Stop(context.Background()) }()

	from, _ := mail.NewEmailAddress("bench@argus-forge.local", nil)
	to, _ := mail.NewEmailAddress("sink@example.com", nil)
	body := "Hello"
	msg := mail.EmailMessageData{
		Sender:   from,
		To:       []mail.EmailAddress{to},
		Subject:  "Benchmark",
		TextBody: &body,
	}

	const count = 100
	start := time.Now()
	var wg sync.WaitGroup
	wg.Add(count)
	for i := 0; i < count; i++ {
		go func() {
			defer wg.Done()
			if _, e := transport.Send(ctx, msg); e != nil {
				log.Fatal(e)
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	fmt.Printf("pooled (10 conns, %d msgs): %.3fs (%.1f msg/s)\n", count, elapsed, float64(count)/elapsed)
}

func runE2EServer(host string, port int, dsn string, pgbouncer bool, smtpHost string, smtpPort int) {
	ctx := context.Background()
	engine := newBenchDB(ctx, dsn, pgbouncer, 24, 12)
	defer func() { _ = engine.Stop(context.Background()) }()

	if err := migrations.EnsureCanonicalSchema(ctx, engine); err != nil {
		log.Fatal(err)
	}
	_, err := db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
		if _, e := tx.Exec(c, `CREATE TABLE IF NOT EXISTS hetzner_bench_orders (
			id  INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
			sku VARCHAR(64) NOT NULL
		)`); e != nil {
			return struct{}{}, e
		}
		_, e := tx.Exec(c, "TRUNCATE TABLE hetzner_bench_orders, argus_idempotency_keys, argus_outbox_events RESTART IDENTITY")
		return struct{}{}, e
	})
	if err != nil {
		log.Fatal(err)
	}

	smtpCfg := mail.DefaultSmtpSettings(smtpHost, smtpPort)
	smtpCfg.StartTLS = false
	smtpCfg.MaxConnections = 10
	transport, err := mail.NewSmtpTransport(smtpCfg, "bench-smtp", nil, nil)
	if err != nil {
		log.Fatal(err)
	}
	if err := transport.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer func() { _ = transport.Stop(context.Background()) }()

	waitLimit := 10.0
	limiter, _ := concurrency.NewConcurrencyLimiter(64, "db-write", &waitLimit, nil, nil)
	rateLimiter, _ := concurrency.NewTokenBucketRateLimiter(10_000.0, 2_000.0, "ingress", nil, nil, nil)
	writer := db.NewOutboxWriter(nil)
	sender, _ := mail.NewMailSender(transport, mail.MailSenderConfig{})
	mailQueue := mail.NewMailDeliveryQueue(writer, sender, "")
	relay, err := db.NewOutboxRelay(engine, db.OutboxRelayConfig{
		BatchSize:           50,
		PollIntervalSeconds: 0.05,
		HandlerConcurrency:  10,
	})
	if err != nil {
		log.Fatal(err)
	}
	_ = mailQueue.RegisterWithRelay(relay)
	if err := relay.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer func() { _ = relay.Stop(context.Background()) }()

	fromAddr, _ := mail.NewEmailAddress("noreply@argus-forge.local", nil)
	toAddr, _ := mail.NewEmailAddress("bench@example.com", nil)

	ln, err := net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(port)))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("GO_BACKEND_READY %s:%d\n", host, port)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		_ = ln.Close()
	}()

	type reqMsg struct {
		Action    string `json:"action"`
		ID        string `json:"id"`
		SKU       string `json:"sku"`
		SendEmail bool   `json:"send_email"`
	}

	for {
		conn, err := ln.Accept()
		if err != nil {
			break
		}
		go func(c net.Conn) {
			defer c.Close()
			scanner := bufio.NewScanner(c)
			scanner.Buffer(make([]byte, 64*1024), 1024*1024)
			bw := bufio.NewWriter(c)
			for scanner.Scan() {
				var req reqMsg
				if err := json.Unmarshal(scanner.Bytes(), &req); err != nil {
					continue
				}
				var resp any
				switch req.Action {
				case "reset_stats":
					resp = map[string]any{"ok": true}
				case "get_stats":
					st := engine.Pool().Stat()
					resp = map[string]any{
						"total_conns": st.TotalConns(),
						"idle_conns":  st.IdleConns(),
						"acquired":    st.AcquiredConns(),
					}
				default:
					_, _ = rateLimiter.Acquire(ctx, "ingress", 1.0, true, nil)
					out, execErr := concurrency.RunLimited(ctx, limiter, nil, func(lCtx context.Context) (map[string]any, error) {
						return db.ExecuteIdempotentTx(
							lCtx,
							engine,
							req.ID,
							map[string]any{"sku": req.SKU},
							300.0,
							"",
							nil,
							nil,
							func(txCtx context.Context, tx pgx.Tx) (map[string]any, error) {
								var orderID int64
								if e := tx.QueryRow(txCtx, "INSERT INTO hetzner_bench_orders (sku) VALUES ($1) RETURNING id", req.SKU).Scan(&orderID); e != nil {
									return nil, e
								}
								if req.SendEmail {
									body := fmt.Sprintf("Confirmed %s", req.SKU)
									_, e := mailQueue.EnqueueEmail(txCtx, tx, mail.EmailMessageData{
										Sender:   fromAddr,
										To:       []mail.EmailAddress{toAddr},
										Subject:  fmt.Sprintf("Order %d", orderID),
										TextBody: &body,
									}, 5, nil)
									if e != nil {
										return nil, e
									}
								}
								return map[string]any{"order_id": orderID}, nil
							},
						)
					})
					if execErr != nil {
						resp = map[string]any{"error": execErr.Error()}
					} else {
						resp = out
					}
				}
				b, _ := json.Marshal(resp)
				_, _ = bw.Write(b)
				_ = bw.WriteByte('\n')
				_ = bw.Flush()
			}
		}(conn)
	}
}

func envInt(name string, def int) int {
	if raw := strings.TrimSpace(os.Getenv(name)); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil {
			return v
		}
	}
	return def
}

func envFloat(name string, def float64) float64 {
	if raw := strings.TrimSpace(os.Getenv(name)); raw != "" {
		if v, err := strconv.ParseFloat(raw, 64); err == nil {
			return v
		}
	}
	return def
}

func envBool(name string, def bool) bool {
	if raw := strings.TrimSpace(os.Getenv(name)); raw != "" {
		switch strings.ToLower(raw) {
		case "1", "true", "yes", "on":
			return true
		case "0", "false", "no", "off":
			return false
		}
	}
	return def
}

func runHTTPE2EServer(host string, port int, dsn string, pgbouncer bool, smtpHost string, smtpPort int) {
	ctx := context.Background()
	poolSize := envInt("ARGUS_POOL_SIZE", 24)
	maxOverflow := envInt("ARGUS_MAX_OVERFLOW", 12)
	limiterCap := envInt("ARGUS_LIMITER_CAP", 64)
	ratePerSec := envFloat("ARGUS_RATE_PER_SEC", 10_000.0)
	rateCap := envFloat("ARGUS_RATE_CAP", 2_000.0)
	relayConc := envInt("ARGUS_RELAY_CONCURRENCY", 10)
	relayBatchSize := envInt("ARGUS_RELAY_BATCH_SIZE", 200)
	relayPollMS := envFloat("ARGUS_RELAY_POLL_MS", 25.0)
	smtpMaxConns := envInt("ARGUS_SMTP_MAX_CONNS", 20)
	enableRelay := envBool("ARGUS_ENABLE_OUTBOX_RELAY", true)
	batchCoalesce := envBool("ARGUS_BATCH_COALESCE", true)
	batchWorkers := envInt("ARGUS_BATCH_WORKERS", 12)
	batchMaxSize := envInt("ARGUS_BATCH_MAX_SIZE", 32)
	batchWindowUS := envInt("ARGUS_BATCH_WINDOW_US", 1500)
	enableReplayCache := envBool("ARGUS_REPLAY_CACHE", true)
	replayCacheMax := envInt("ARGUS_REPLAY_CACHE_MAX", 100_000)
	tcfg := loadTenancyConfig()

	engine := newBenchDB(ctx, dsn, pgbouncer, poolSize, maxOverflow)
	defer func() { _ = engine.Stop(context.Background()) }()

	if err := migrations.EnsureCanonicalSchema(ctx, engine); err != nil {
		log.Fatal(err)
	}
	if err := migrations.EnsureOrderProcedures(ctx, engine); err != nil {
		log.Fatal(err)
	}

	var batcher *httpadapter.OrderBatcher
	if batchCoalesce {
		var bErr error
		batcher, bErr = httpadapter.NewOrderBatcher(engine, httpadapter.OrderBatcherConfig{
			TableName:    "hetzner_bench_orders",
			Workers:      batchWorkers,
			MaxBatchSize: batchMaxSize,
			BatchWindow:  time.Duration(batchWindowUS) * time.Microsecond,
			OutboxTopic:  mail.EmailOutboxTopic,
			MaxAttempts:  5,
		})
		if bErr != nil {
			log.Fatal(bErr)
		}
		if err := batcher.Start(ctx); err != nil {
			log.Fatal(err)
		}
		defer func() { _ = batcher.Stop(context.Background()) }()
	}
	var replayCache *httpadapter.ReplayCache
	if enableReplayCache {
		replayCache = httpadapter.NewReplayCache(replayCacheMax)
	}
	truncateTables := func(c context.Context) error {
		_, err := db.SessionScope(c, engine, db.SessionOptions{}, func(txCtx context.Context, tx pgx.Tx) (struct{}, error) {
			if _, e := tx.Exec(txCtx, `CREATE TABLE IF NOT EXISTS hetzner_bench_orders (
				id  INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
				sku VARCHAR(64) NOT NULL
			)`); e != nil {
				return struct{}{}, e
			}
			_, e := tx.Exec(txCtx, "TRUNCATE TABLE hetzner_bench_orders, argus_idempotency_keys, argus_outbox_events RESTART IDENTITY")
			return struct{}{}, e
		})
		return err
	}
	if tcfg.TruncateOnStart {
		if err := truncateTables(ctx); err != nil {
			log.Fatal(err)
		}
	} else {
		if _, err := db.SessionScope(ctx, engine, db.SessionOptions{}, func(c context.Context, tx pgx.Tx) (struct{}, error) {
			_, e := tx.Exec(c, `CREATE TABLE IF NOT EXISTS hetzner_bench_orders (
				id  INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
				sku VARCHAR(64) NOT NULL
			)`)
			return struct{}{}, e
		}); err != nil {
			log.Fatal(err)
		}
	}
	if tcfg.MultiTenant {
		if err := ensureTenancyIndexes(ctx, engine); err != nil {
			log.Fatal(err)
		}
	}

	smtpCfg := mail.DefaultSmtpSettings(smtpHost, smtpPort)
	smtpCfg.StartTLS = false
	smtpCfg.MaxConnections = smtpMaxConns
	transport, err := mail.NewSmtpTransport(smtpCfg, "bench-smtp", nil, nil)
	if err != nil {
		log.Fatal(err)
	}
	if err := transport.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer func() { _ = transport.Stop(context.Background()) }()

	waitLimit := 10.0
	limiter, _ := concurrency.NewConcurrencyLimiter(limiterCap, "db-write", &waitLimit, nil, nil)
	rateLimiter, _ := concurrency.NewTokenBucketRateLimiter(ratePerSec, rateCap, "ingress", nil, nil, nil)
	var gov *tenantGovernor
	if tcfg.MultiTenant && tcfg.Governor {
		gov = newTenantGovernor(tcfg)
	}
	var tstats *tenantStats
	if tcfg.Stats {
		tstats = newTenantStats(tcfg.MaxStatsTenants)
	}
	var idemPruned atomic.Int64
	if tcfg.IdemPrune {
		stopPrune := startIdemPruner(engine, tcfg, &idemPruned)
		defer stopPrune()
	}
	writer := db.NewOutboxWriter(nil)
	sender, _ := mail.NewMailSender(transport, mail.MailSenderConfig{})
	mailQueue := mail.NewMailDeliveryQueue(writer, sender, "")
	pollSec := relayPollMS / 1000.0
	if pollSec <= 0 {
		pollSec = 0.025
	}
	relay, err := db.NewOutboxRelay(engine, db.OutboxRelayConfig{
		BatchSize:              relayBatchSize,
		PollIntervalSeconds:    pollSec,
		MaxPollIntervalSeconds: 1.0,
		HandlerConcurrency:     relayConc,
	})
	if err != nil {
		log.Fatal(err)
	}
	_ = mailQueue.RegisterWithRelay(relay)
	var outboxPruned atomic.Int64
	if enableRelay {
		if err := relay.Start(ctx); err != nil {
			log.Fatal(err)
		}
		defer func() { _ = relay.Stop(context.Background()) }()

		pruneStop := make(chan struct{})
		defer close(pruneStop)
		go func() {
			ticker := time.NewTicker(5 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-pruneStop:
					return
				case <-ticker.C:
					for i := 0; i < 10; i++ {
						pCtx, pCancel := context.WithTimeout(context.Background(), 10*time.Second)
						n, err := relay.CleanupSent(pCtx, 60.0, 5000)
						pCancel()
						outboxPruned.Add(n)
						if err != nil || n < 5000 {
							break
						}
						time.Sleep(10 * time.Millisecond)
					}
				}
			}
		}()
	}

	var (
		hdrContentTypeJSON   = []string{"application/json"}
		hdrCacheControlNoStr = []string{"no-store"}
		hdrContentEncGzip    = []string{"gzip"}
		hdrVaryAcceptEnc     = []string{"Accept-Encoding"}
		bodyBufPool          = sync.Pool{
			New: func() any {
				return bytes.NewBuffer(make([]byte, 0, 512))
			},
		}
		gzipWriterPool = sync.Pool{
			New: func() any {
				return gzip.NewWriter(io.Discard)
			},
		}
	)

	writeRawJSON := func(w http.ResponseWriter, r *http.Request, status int, raw []byte) {
		h := w.Header()
		h["Content-Type"] = hdrContentTypeJSON
		h["Cache-Control"] = hdrCacheControlNoStr
		if len(raw) > 1024 && r != nil && strings.Contains(strings.ToLower(r.Header.Get("Accept-Encoding")), "gzip") {
			gzBuf := bodyBufPool.Get().(*bytes.Buffer)
			gzBuf.Reset()
			gz := gzipWriterPool.Get().(*gzip.Writer)
			gz.Reset(gzBuf)
			if _, err := gz.Write(raw); err == nil {
				if err := gz.Close(); err == nil {
					h["Content-Encoding"] = hdrContentEncGzip
					h["Vary"] = hdrVaryAcceptEnc
					h.Set("Content-Length", strconv.Itoa(gzBuf.Len()))
					w.WriteHeader(status)
					_, _ = w.Write(gzBuf.Bytes())
					gz.Reset(io.Discard)
					gzipWriterPool.Put(gz)
					if gzBuf.Cap() <= 64*1024 {
						bodyBufPool.Put(gzBuf)
					}
					return
				}
			}
			gz.Reset(io.Discard)
			gzipWriterPool.Put(gz)
			if gzBuf.Cap() <= 64*1024 {
				bodyBufPool.Put(gzBuf)
			}
		}
		h.Set("Content-Length", strconv.Itoa(len(raw)))
		w.WriteHeader(status)
		_, _ = w.Write(raw)
	}

	writeJSON := func(w http.ResponseWriter, r *http.Request, status int, payload any) {
		buf := bodyBufPool.Get().(*bytes.Buffer)
		buf.Reset()
		enc := json.NewEncoder(buf)
		enc.SetEscapeHTML(false)
		_ = enc.Encode(payload)
		raw := bytes.TrimRight(buf.Bytes(), "\n")
		writeRawJSON(w, r, status, raw)
		if buf.Cap() <= 64*1024 {
			bodyBufPool.Put(buf)
		}
	}

	writeArgusError := func(w http.ResponseWriter, r *http.Request, err error) {
		var ae *core.ArgusError
		if errors.As(err, &ae) {
			writeJSON(w, r, core.HTTPStatusForError(err), ae.ToMap())
			return
		}
		writeJSON(w, r, core.HTTPStatusForError(err), map[string]any{"error": err.Error()})
	}

	type orderReq struct {
		SKU       string `json:"sku"`
		SendEmail bool   `json:"send_email"`
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeRawJSON(w, r, http.StatusOK, []byte(`{"healthy":true}`))
	})
	mux.HandleFunc("POST /admin/reset", func(w http.ResponseWriter, r *http.Request) {
		if replayCache != nil {
			replayCache.Clear()
		}
		if err := truncateTables(r.Context()); err != nil {
			writeJSON(w, r, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		if replayCache != nil {
			replayCache.Clear()
		}
		if tstats != nil {
			tstats.reset()
		}
		purgeLogReset()
		// Best-effort clear of Mailpit between reset tests so message store stays lean.
		mpCtx, mpCancel := context.WithTimeout(r.Context(), 2*time.Second)
		if mpReq, mpErr := http.NewRequestWithContext(mpCtx, http.MethodDelete, fmt.Sprintf("http://%s:8025/api/v1/messages", smtpHost), nil); mpErr == nil {
			if mpResp, doErr := http.DefaultClient.Do(mpReq); doErr == nil {
				_ = mpResp.Body.Close()
			}
		}
		mpCancel()
		writeRawJSON(w, r, http.StatusOK, []byte(`{"ok":true}`))
	})
	mux.HandleFunc("POST /orders", func(w http.ResponseWriter, r *http.Request) {
		idemKey := r.Header.Get("Idempotency-Key")
		if idemKey == "" {
			writeRawJSON(w, r, http.StatusBadRequest, []byte(`{"error":"Missing Idempotency-Key header"}`))
			return
		}
		tenant := ""
		if tcfg.MultiTenant {
			tenant = r.Header.Get("X-Tenant-Id")
			if !validTenantID(tenant) {
				writeRawJSON(w, r, http.StatusBadRequest, []byte(`{"error":"Missing or invalid X-Tenant-Id header"}`))
				return
			}
		}
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
		bodyBuf := bodyBufPool.Get().(*bytes.Buffer)
		bodyBuf.Reset()
		_, err := bodyBuf.ReadFrom(r.Body)
		if err != nil {
			if bodyBuf.Cap() <= 64*1024 {
				bodyBufPool.Put(bodyBuf)
			}
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				writeRawJSON(w, r, http.StatusRequestEntityTooLarge, []byte(`{"error":"Payload too large"}`))
				return
			}
			writeRawJSON(w, r, http.StatusBadRequest, []byte(`{"error":"Failed to read body"}`))
			return
		}
		var req orderReq
		unmErr := json.Unmarshal(bodyBuf.Bytes(), &req)
		if bodyBuf.Cap() <= 64*1024 {
			bodyBufPool.Put(bodyBuf)
		}
		if unmErr != nil || req.SKU == "" {
			writeRawJSON(w, r, http.StatusBadRequest, []byte(`{"error":"Invalid JSON body or missing sku"}`))
			return
		}
		if tenant != "" {
			idemKey = tenant + ":" + idemKey
			req.SKU = tenant + "|" + req.SKU
			if len(req.SKU) > 64 || len(idemKey) > 255 {
				writeRawJSON(w, r, http.StatusBadRequest, []byte(`{"error":"sku or Idempotency-Key too long"}`))
				return
			}
		}

		corrID := r.Header.Get("X-Request-Id")
		timeout := 5.0
		op, opErr := core.CreateOperationContext(corrID, &timeout, nil)
		if opErr != nil {
			writeJSON(w, r, http.StatusInternalServerError, map[string]any{"error": opErr.Error()})
			return
		}
		opCtx, cancel := core.BindStdContext(r.Context(), op, nil)
		defer cancel()
		w.Header().Set("X-Request-Id", op.CorrelationID)

		if _, rlErr := rateLimiter.Acquire(opCtx, "ingress", 1.0, true, nil); rlErr != nil {
			httpadapter.WriteRetryAfterHeaders(w.Header(), rlErr)
			writeArgusError(w, r, rlErr)
			return
		}
		if gov != nil {
			release, gErr := gov.admit(opCtx, tenant)
			if gErr != nil {
				httpadapter.WriteRetryAfterHeaders(w.Header(), gErr)
				writeArgusError(w, r, gErr)
				return
			}
			defer release()
		}
		reqHash := db.CanonicalRequestHashSKU(req.SKU)
		const benchOrderTTL = 300.0
		now := time.Now()
		if replayCache != nil {
			if cachedJSON, hit, conflict := replayCache.Lookup(idemKey, reqHash, now.UnixNano()); conflict {
				ce := core.IdempotencyConflictError("Idempotency key already used with a different payload", map[string]any{"key": idemKey})
				writeArgusError(w, r, ce)
				return
			} else if hit {
				writeRawJSON(w, r, http.StatusCreated, []byte(cachedJSON))
				return
			}
		}

		expNano := now.Add(time.Duration(benchOrderTTL * float64(time.Second))).UnixNano()
		var outboxPayload string
		if req.SendEmail {
			to := "bench@example.com"
			if tenant != "" {
				to = "bench+" + tenant + "@example.com"
			}
			outboxPayload = httpadapter.BuildEmailOutboxPayload("noreply@argus-forge.local", to, "Confirmed "+req.SKU)
		}
		outboxCorrID := op.CorrelationID
		if tenant != "" {
			outboxCorrID = tenant + ":" + outboxCorrID
			if len(outboxCorrID) > 64 {
				outboxCorrID = outboxCorrID[:64]
			}
		}
		rawResp, execErr := concurrency.RunLimited(opCtx, limiter, nil, func(lCtx context.Context) (string, error) {
			if batcher != nil {
				return batcher.Submit(
					lCtx,
					idemKey,
					reqHash,
					req.SKU,
					benchOrderTTL,
					req.SendEmail,
					outboxPayload,
					outboxCorrID,
				)
			}
			return httpadapter.CreateOrderSingleRT(
				lCtx,
				engine,
				"hetzner_bench_orders",
				idemKey,
				reqHash,
				req.SKU,
				benchOrderTTL,
				req.SendEmail,
				mail.EmailOutboxTopic,
				outboxPayload,
				outboxCorrID,
				5,
			)
		})
		if execErr != nil {
			httpadapter.WriteRetryAfterHeaders(w.Header(), execErr)
			writeArgusError(w, r, execErr)
			return
		}
		if replayCache != nil {
			replayCache.Put(idemKey, reqHash, rawResp, expNano)
		}
		writeRawJSON(w, r, http.StatusCreated, []byte(rawResp))
	})

	registerTenancyRoutes(mux, tenancyDeps{
		cfg: tcfg, engine: engine, gov: gov, stats: tstats, limiter: limiter, batcher: batcher,
		relay: relay, transport: transport, smtpHost: smtpHost, idemPruned: &idemPruned, outboxPruned: &outboxPruned,
		writeJSON: writeJSON, writeErr: writeArgusError,
	})
	var handler http.Handler = mux
	if tstats != nil {
		handler = tstats.middleware(mux)
	}

	addr := net.JoinHostPort(host, strconv.Itoa(port))
	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		fmt.Printf("GO_HTTP_BACKEND_READY %s\n", addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	if pprofAddr := strings.TrimSpace(os.Getenv("ARGUS_PPROF_ADDR")); pprofAddr != "" {
		go func() {
			log.Printf("pprof listening on %s", pprofAddr)
			if err := http.ListenAndServe(pprofAddr, nil); err != nil {
				log.Printf("pprof stopped: %v", err)
			}
		}()
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}

func runLoadgen(host string, port, concurrencyLevel, totalRequests int, durationSeconds, emailRatio float64, keyPrefix string, reuseKeys int) {
	addr := net.JoinHostPort(host, strconv.Itoa(port))
	var mu sync.Mutex
	latencies := make([]float64, 0, totalRequests)
	var errorsCount atomic.Int64
	var counter atomic.Int64
	deadline := time.Time{}
	if durationSeconds > 0 {
		deadline = time.Now().Add(time.Duration(durationSeconds * float64(time.Second)))
	}

	start := time.Now()
	var wg sync.WaitGroup
	wg.Add(concurrencyLevel)
	for w := 0; w < concurrencyLevel; w++ {
		go func() {
			defer wg.Done()
			conn, err := net.Dial("tcp", addr)
			if err != nil {
				errorsCount.Add(1)
				return
			}
			defer conn.Close()
			scanner := bufio.NewScanner(conn)
			bw := bufio.NewWriter(conn)
			for {
				var idx int64
				if durationSeconds > 0 {
					if time.Now().After(deadline) {
						return
					}
					idx = counter.Add(1) - 1
				} else {
					idx = counter.Add(1) - 1
					if int(idx) >= totalRequests {
						return
					}
				}
				keyIdx := idx
				if reuseKeys > 0 {
					keyIdx = idx % int64(reuseKeys)
				}
				payload := map[string]any{
					"id":         fmt.Sprintf("%s-%d", keyPrefix, keyIdx),
					"sku":        fmt.Sprintf("plan-%d", keyIdx%5),
					"send_email": float64(idx%10) < emailRatio*10.0,
				}
				raw, _ := json.Marshal(payload)
				t0 := time.Now()
				_, _ = bw.Write(raw)
				_ = bw.WriteByte('\n')
				if err := bw.Flush(); err != nil {
					errorsCount.Add(1)
					continue
				}
				if !scanner.Scan() {
					errorsCount.Add(1)
					return
				}
				if strings.Contains(scanner.Text(), `"error"`) {
					errorsCount.Add(1)
					continue
				}
				dt := float64(time.Since(t0).Microseconds()) / 1000.0
				mu.Lock()
				latencies = append(latencies, dt)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	sort.Float64s(latencies)
	summary := map[string]any{
		"concurrency":     concurrencyLevel,
		"completed":       len(latencies),
		"errors":          errorsCount.Load(),
		"elapsed_seconds": elapsed,
		"throughput_rps":  float64(len(latencies)) / elapsed,
		"p50_ms":          pct(latencies, 0.50),
		"p95_ms":          pct(latencies, 0.95),
		"p99_ms":          pct(latencies, 0.99),
	}
	out, _ := json.Marshal(summary)
	fmt.Println(string(out))
}

func main() {
	mode := flag.String("mode", "worker_pool", "Benchmark mode: worker_pool|bulk|pagination|smtp|e2e_server|http_e2e_server|loadgen")
	dsn := flag.String("dsn", os.Getenv("ARGUS_DB_DSN"), "PostgreSQL DSN")
	pgbouncer := flag.Bool("pgbouncer", os.Getenv("ARGUS_PGBOUNCER") == "1", "PgBouncer transaction mode")
	smtpHost := flag.String("smtp-host", "localhost", "SMTP host")
	smtpPort := flag.Int("smtp-port", 1025, "SMTP port")
	host := flag.String("host", "127.0.0.1", "Server/loadgen host")
	port := flag.Int("port", 9001, "Server/loadgen port")
	conc := flag.Int("concurrency", 32, "Loadgen concurrency")
	reqs := flag.Int("requests", 1200, "Loadgen total requests")
	duration := flag.Float64("duration", 0, "Loadgen duration seconds")
	emailRatio := flag.Float64("email-ratio", 0.2, "Email ratio")
	keyPrefix := flag.String("key-prefix", "go-order", "Idempotency key prefix")
	reuseKeys := flag.Int("reuse-keys", 0, "If > 0, mod key index for replay tests")
	flag.Parse()

	if *dsn == "" {
		*dsn = "postgresql://argus:argus@localhost:5432/argus_forge"
	}

	switch *mode {
	case "worker_pool":
		runWorkerPoolBench()
	case "bulk":
		runBulkBench(*dsn)
	case "pagination":
		runPaginationBench(*dsn)
	case "smtp":
		runSMTPBench(*smtpHost, *smtpPort)
	case "e2e_server":
		runE2EServer(*host, *port, *dsn, *pgbouncer, *smtpHost, *smtpPort)
	case "http_e2e_server":
		runHTTPE2EServer(*host, *port, *dsn, *pgbouncer, *smtpHost, *smtpPort)
	case "loadgen":
		runLoadgen(*host, *port, *conc, *reqs, *duration, *emailRatio, *keyPrefix, *reuseKeys)
	default:
		log.Fatalf("unknown mode: %s", *mode)
	}
}
